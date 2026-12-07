package workflow

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sjawhar/legion/daemon/internal/api"
	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/classify"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/plan"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/runtime"
	"github.com/sjawhar/legion/daemon/internal/runtime/fake"
	"github.com/sjawhar/legion/daemon/internal/store"
	"github.com/sjawhar/legion/daemon/internal/supervise"
)

// heldParent is LEGION-208 held for its children on one line: the rig its record stands in and the
// phases its task walks (Walk.Line).
type heldParent struct {
	r    *retroRig
	line []phase.Phase
}

// parentInReviewOn is the rig heldParentOn holds its parent in, as it stands before the pass that
// holds it: LEGION-208 on `implementer reviewer` stands in reviewing, its task's last step, while
// heldParentChild is in the workflow beneath it, on the line of the retro beside the merge, and
// where oldLine marks its run as one whose row of run_retros holds retro_beside_merge false
// (walksTodaysLine), on that line.
func parentInReviewOn(t *testing.T, oldLine bool) *retroRig {
	t.Helper()
	const key = "LEGION-208"
	r := newRetroRig(t)
	r.root(t, phase.Admitted)
	seedStepsPlan(t, r.pool, key, 1, "implementer", "reviewer")
	firstStep(t, r.pool, r.engine, key)
	if oldLine {
		walksTodaysLine(t, r.pool, key, 1)
	}
	r.walkTo(t, key, phase.Reviewing)
	stepChild(t, r.pool, heldParentChild, phase.Implementing, nil)
	r.at(time.Hour)
	return r
}

// heldParentOn is LEGION-208 on `implementer reviewer`, whose review passes while heldParentChild
// is in the workflow beneath it (parentInReviewOn), so the pass holds it for its children: from
// merging on the line of the retro beside the merge, and from retro where oldLine marks its run as
// one whose row of run_retros holds retro_beside_merge false (walksTodaysLine).
func heldParentOn(t *testing.T, oldLine bool) heldParent {
	t.Helper()
	const key = "LEGION-208"
	r := parentInReviewOn(t, oldLine)
	from := phase.Merging
	if oldLine {
		from = phase.Retro
	}
	approvesReviewOf(t, r.pool, r.engine, key)
	want := &record.Hold{From: from, Reason: record.HoldForChildren, Since: new(r.engine.now())}
	if held := issueRecord(t, r.pool, key); held.Phase != phase.Held || !reflect.DeepEqual(held.Hold, want) {
		t.Fatalf("%s after its review stands in %s with hold %+v, want held %+v", key, held.Phase, held.Hold, want)
	}
	return heldParent{r: r, line: readOnlyWalk(t, r.pool, r.engine, key).Line}
}

// issue is LEGION-208 as the rig's store holds it now.
func (h heldParent) issue(t *testing.T) record.Issue {
	t.Helper()
	return *issueRecord(t, h.r.pool, "LEGION-208")
}

// pr is LEGION-208's pull request #42 as the rig's store holds it now.
func (h heldParent) pr(t *testing.T) record.PullRequest {
	t.Helper()
	return recordedPR(t, h.r.pool, "LEGION-208")
}

// errReaderRolledBack ends the transaction of a reader the table runs (rolledBack).
var errReaderRolledBack = errors.New("the reader's transaction is rolled back")

// rolledBack is what read answers of LEGION-208, as the rig's store holds it, in a fact's
// transaction that is then rolled back, so nothing the reader writes stays for the next reader.
func (h heldParent) rolledBack(t *testing.T, read func(ctx context.Context, tx pgx.Tx, issue record.Issue) (any, error)) any {
	t.Helper()
	var got any
	err := store.Transact(t.Context(), h.r.pool, func(ctx context.Context, tx pgx.Tx) error {
		ctx = h.r.engine.OpenFact(ctx)
		issue, err := h.r.engine.store.Issue(ctx, tx, "LEGION-208")
		if err != nil {
			return err
		}
		if issue == nil {
			return errors.New("LEGION-208 is not recorded")
		}
		if got, err = read(ctx, tx, *issue); err != nil {
			return err
		}
		return errReaderRolledBack
	})
	if !errors.Is(err, errReaderRolledBack) {
		t.Fatalf("the reader's transaction: %v", err)
	}
	return got
}

// outboxReader is what reads the outbox (queuedSince, lastOutboxID): the pool, or a transaction,
// which reads the rows it queued itself.
type outboxReader interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// queuedSince is each outbox row q reads queued after mark, of any issue, oldest first, decoded as
// the outbox decodes it.
func queuedSince(ctx context.Context, q outboxReader, mark int64) ([]heldRow, error) {
	rows, err := q.Query(ctx, `select id, kind, issue, payload from outbox where id > $1 order by id`, mark)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var queued []heldRow
	for rows.Next() {
		var row record.OutboxRow
		if err := rows.Scan(&row.ID, &row.Kind, &row.Issue, &row.Payload); err != nil {
			return nil, err
		}
		payload, err := record.DecodeOutboxPayload(row)
		if err != nil {
			return nil, fmt.Errorf("decode outbox row %d: %w", row.ID, err)
		}
		queued = append(queued, heldRow{issue: row.Issue, payload: payload})
	}
	return queued, rows.Err()
}

// queuedOn is the payload of each of queued that is queued on LEGION-208 and is a P, oldest first.
func queuedOn[P record.OutboxPayload](queued []heldRow) []P {
	var on []P
	for _, row := range queued {
		if payload, ok := row.payload.(P); ok && row.issue == "LEGION-208" {
			on = append(on, payload)
		}
	}
	return on
}

// roleMessagesSince is each role message queued on LEGION-208 after mark, as "role: body".
func roleMessagesSince(t *testing.T, pool *pgxpool.Pool, mark int64) []string {
	t.Helper()
	queued, err := queuedSince(t.Context(), pool, mark)
	if err != nil {
		t.Fatalf("read the outbox rows queued since row %d: %v", mark, err)
	}
	told := []string{}
	for _, message := range queuedOn[record.RoleMessage](queued) {
		told = append(told, message.Role+": "+message.Body)
	}
	return told
}

// mergeForwardRowsSince is each merge-forward message queued on LEGION-208 after mark in tx, as
// "role step".
func mergeForwardRowsSince(ctx context.Context, tx pgx.Tx, mark int64) ([]string, error) {
	queued, err := queuedSince(ctx, tx, mark)
	if err != nil {
		return nil, err
	}
	rows := []string{}
	for _, message := range queuedOn[record.MergeForwardMessage](queued) {
		rows = append(rows, fmt.Sprintf("%s %s", message.Role, message.Step))
	}
	return rows, nil
}

// noticesSince is each notice queued on LEGION-208 after mark in tx, as "kind role phase: reason".
func noticesSince(ctx context.Context, tx pgx.Tx, mark int64) ([]string, error) {
	queued, err := queuedSince(ctx, tx, mark)
	if err != nil {
		return nil, err
	}
	notices := []string{}
	for _, notice := range queuedOn[record.Notice](queued) {
		notices = append(notices, fmt.Sprintf("%s %s %s: %s", notice.Kind, notice.Role, notice.Phase, notice.Reason))
	}
	return notices, nil
}

// heldChildParent is the parent heldChildOn holds for its children: a child of LEGION-208.
const heldChildParent = "LEGION-209"

// heldChildOn is heldChildParent held for its children on one line, in a rig of its own, as
// heldParentOn holds LEGION-208, but as a child of the root LEGION-208: on `implementer reviewer`,
// its review passes while LEGION-210 is in the workflow beneath it, so the pass holds it from
// merging on the line of the retro beside the merge, and from retro where oldLine marks its run as
// one whose row of run_retros holds retro_beside_merge false. It is where the writes of a held
// parent that is a child run: a person's todo, which re-enters it, and a person's backlog or done,
// which is its leave.
func heldChildOn(t *testing.T, oldLine bool) *retroRig {
	t.Helper()
	const key, generation = heldChildParent, 3
	r := newRetroRig(t)
	r.root(t, phase.Implementing)
	r.member(t, key, "LEGION-208", phase.Admitted, 43)
	seedStepsPlan(t, r.pool, key, generation, "implementer", "reviewer")
	firstStep(t, r.pool, r.engine, key)
	from := phase.Merging
	if oldLine {
		walksTodaysLine(t, r.pool, key, generation)
		from = phase.Retro
	}
	r.walkTo(t, key, phase.Reviewing)
	r.member(t, "LEGION-210", key, phase.Implementing, 0)
	r.at(time.Hour)
	approvesReviewOf(t, r.pool, r.engine, key)
	want := &record.Hold{From: from, Reason: record.HoldForChildren, Since: new(r.engine.now())}
	if held := issueRecord(t, r.pool, key); held.Phase != phase.Held || !reflect.DeepEqual(held.Hold, want) {
		t.Fatalf("%s after its review stands in %s with hold %+v, want held %+v", key, held.Phase, held.Hold, want)
	}
	return r
}

// onOldLine says whether h's parent walks the line of a run whose run_retros row holds
// retro_beside_merge false, whose retro is a phase of its line (Walk.Line), so a row can hold a
// parent of its own on the same line (heldParentOn, heldChildOn).
func (h heldParent) onOldLine() bool {
	return slices.Contains(h.line, phase.Retro)
}

// rigWrite is one write a row of the table makes in a fact's transaction (retroRig.written).
type rigWrite func(ctx context.Context, tx pgx.Tx) (intake.Result, error)

// applying is the write of fact as the engine applies it (Engine.Apply), its request judged on the
// record as the fact reads it (requestRefusal).
func (r *retroRig) applying(fact intake.Fact) rigWrite {
	return func(ctx context.Context, tx pgx.Tx) (intake.Result, error) { return r.engine.Apply(ctx, tx, fact) }
}

// written is what writes, made in order, each in a fact of its own that settles once it is made
// (Engine.SettleFact), leave of key in r's store, in one transaction that is then rolled back, so
// nothing they write stays for the next row: the refusal code of each; where key then stands
// (record.StandsAt), in which phase, held for which reason, at which generation and status, and
// the status Dispatch shows it in; and each outbox row they queued, of any issue (comparedRows). The
// rows' texts are no part of it: the text that names what a held parent waits before names the
// phase its hold is from (intake.HeldParentWaitsBefore), which is the one difference of the lines.
func (r *retroRig) written(t *testing.T, key string, writes ...rigWrite) string {
	t.Helper()
	var got string
	err := store.Transact(t.Context(), r.pool, func(ctx context.Context, tx pgx.Tx) error {
		mark := lastOutboxID(t, tx)
		refused := []string{}
		for _, write := range writes {
			fact := r.engine.OpenFact(ctx)
			result, err := write(fact, tx)
			if err != nil {
				return err
			}
			if err := r.engine.SettleFact(fact, tx); err != nil {
				return err
			}
			refused = append(refused, refusalCode(result))
		}
		after, err := r.engine.store.Issue(ctx, tx, key)
		if err != nil || after == nil {
			return fmt.Errorf("read %s after the writes: %+v, %w", key, after, err)
		}
		hold := "none"
		if after.Hold != nil {
			hold = fmt.Sprintf("%q", after.Hold.Reason)
		}
		queued, err := queuedSince(ctx, tx, mark)
		if err != nil {
			return err
		}
		got = fmt.Sprintf("refused %q; %s, stands at %s, hold %s, generation %d, status %s, Dispatch shows %q; queued %v", refused,
			after.Phase, record.StandsAt(*after), hold, after.Generation, after.Status, after.DispatchStatus, comparedRows(queued))
		return errReaderRolledBack
	})
	if !errors.Is(err, errReaderRolledBack) {
		t.Fatalf("the writes' transaction: %v", err)
	}
	return got
}

// comparedRows is each of queued as the rows of two writes are compared (retroRig.written):
// its issue and kind, then, for a notice, its kind, role and phase; for a supervise row, its op,
// role, phase and the run of the retro it starts; for a Dispatch status, the status it writes; for
// a step record, its place and role and whether it ends the step, with how; for a role message, its
// role; and for a merge-forward message, its role and step.
func comparedRows(queued []heldRow) []string {
	compared := make([]string, 0, len(queued))
	for _, row := range queued {
		compared = append(compared, comparedRow(row))
	}
	return compared
}

func comparedRow(queued heldRow) string {
	row := fmt.Sprintf("%s %s", queued.issue, queued.payload.OutboxKind())
	switch p := queued.payload.(type) {
	case record.Notice:
		return fmt.Sprintf("%s %s %s %s", row, p.Kind, p.Role, p.Phase)
	case record.SuperviseRequest:
		return fmt.Sprintf("%s %s %s %s retro run %d", row, p.Op, p.Role, p.Phase, p.RetroRun)
	case record.StatusWrite:
		return fmt.Sprintf("%s %s", row, p.Status)
	case record.StepRecord:
		ended := "starts"
		if p.EndedAt != nil && p.Result != nil {
			ended = "ends " + *p.Result
		}
		return fmt.Sprintf("%s %s %d %s %s", row, p.Kind, p.Step, p.Role, ended)
	case record.RoleMessage:
		return fmt.Sprintf("%s to %s", row, p.Role)
	case record.MergeForwardMessage:
		return fmt.Sprintf("%s %s %s", row, p.Role, p.Step)
	}
	return row
}

// laterPlan is version 3 of the owner's plan of LEGION-208's run at generation, the version after
// the one seedStepsPlan seeds, giving task, as register_plan's route records it (planGiven).
func laterPlan(t *testing.T, generation uint64, task plan.Task) intake.PlanGiven {
	t.Helper()
	return intake.PlanGiven{Issue: "LEGION-208", Generation: generation, GivenBy: claim.Token(treeRoleToken(t, "LEGION-208", claim.RoleArchitect)),
		Plan: plan.Plan{ArtifactID: "plan-artifact", Version: 3, Tasks: []plan.Task{task}}}
}

// heldParentAsks are the three kinds of merge-forward ask the record can hold of #42's head while
// LEGION-208 is held for its children: the merger's, made in merging; the implementer's, made in
// implementing; and the implementer's, made in a later phase.
var heldParentAsks = []record.MergeForward{
	{Head: "head", Base: "main", Role: claim.RoleMerger, Phase: phase.Merging, Why: record.ConflictMergeNext},
	{Head: "head", Base: "main", Role: claim.RoleImplementer, Phase: phase.Implementing, Why: record.ConflictRequiresCurrent},
	{Head: "head", Base: "main", Role: claim.RoleImplementer, Phase: phase.Reviewing, Why: record.ConflictCheckNotGreen},
}

// withAsk is pr holding ask as its record's merge forward.
func withAsk(pr record.PullRequest, ask record.MergeForward) record.PullRequest {
	pr.MergeForward = &ask
	return pr
}

// askNamed names ask, nil for none, as a row's answer names the ask it was given.
func askNamed(ask *record.MergeForward) string {
	if ask == nil {
		return "no ask"
	}
	return fmt.Sprintf("%s ask of %s", ask.Role, ask.Phase)
}

// mergeForwardLeft is what run leaves of LEGION-208's merge forward, run where #42's head
// conflicts with its base main (ConflictingHead) and its record holds ask, nil for none, in a
// fact's transaction that is then rolled back (rolledBack): each outbox row run queued, of any
// issue (comparedRows), and the ask the record then holds.
func (h heldParent) mergeForwardLeft(t *testing.T, ask *record.MergeForward, run func(ctx context.Context, tx pgx.Tx, issue record.Issue, pr *record.PullRequest) error) string {
	t.Helper()
	return h.rolledBack(t, func(ctx context.Context, tx pgx.Tx, issue record.Issue) (any, error) {
		pr, err := h.r.engine.store.PullRequest(ctx, tx, issue.Key)
		if err != nil || pr == nil {
			return nil, fmt.Errorf("read #42: %+v, %w", pr, err)
		}
		pr.Base, pr.ConflictingHead, pr.MergeForward = "main", pr.HeadSHA, nil
		if ask != nil {
			// A copy, so nothing the engine does to the record's ask reaches the ask the row gives the other line.
			asked := *ask
			pr.MergeForward = &asked
		}
		if err := h.r.engine.store.PutPullRequest(ctx, tx, *pr); err != nil {
			return nil, err
		}
		mark := lastOutboxID(t, tx)
		if err := run(ctx, tx, issue, pr); err != nil {
			return nil, err
		}
		queued, err := queuedSince(ctx, tx, mark)
		if err != nil {
			return nil, err
		}
		after, err := h.r.engine.store.PullRequest(ctx, tx, issue.Key)
		if err != nil || after == nil {
			return nil, fmt.Errorf("read #42 after the merge forward: %+v, %w", after, err)
		}
		left := "the record holds no ask"
		if mf := after.MergeForward; mf != nil {
			left = fmt.Sprintf("the %s's ask of %s at %s, landed %q, withdrawn %t, sent at launch %d", mf.Asked(), mf.Phase, mf.Head, mf.Landed,
				mf.Withdrawn, mf.SentLaunch)
		}
		return fmt.Sprintf("%s: queued %v; %s", askNamed(ask), comparedRows(queued), left), nil
	}).(string)
}

// handedFacts keeps each fact the API hands the workflow (intake.Handler), and changes nothing.
type handedFacts struct{ facts []intake.Fact }

func (h *handedFacts) Apply(_ context.Context, _ pgx.Tx, fact intake.Fact) (intake.Result, error) {
	h.facts = append(h.facts, fact)
	return intake.Result{}, nil
}

// retriedClaims is the claims the API's retry route reaches (api.Supervisor): the machine of each
// claim operatorsRetries admits, over the rig's store. The route creates no claim.
type retriedClaims struct {
	store    *store.Store
	machines map[claim.Token]*supervise.Machine
}

func (c retriedClaims) Machine(token claim.Token) (*supervise.Machine, bool) {
	m, ok := c.machines[token]
	return m, ok
}

func (c retriedClaims) Create(_ context.Context, created supervise.Claim, _ string) (*supervise.Machine, bool, error) {
	return nil, false, fmt.Errorf("the retry route creates no claim, and it created %s", created.Token)
}

func (c retriedClaims) Claims(ctx context.Context) ([]supervise.Claim, error) {
	return c.store.Claims(ctx)
}

func (c retriedClaims) Step(ctx context.Context, token claim.Token) (supervise.StepRecord, error) {
	return c.store.ClaimStep(ctx, token)
}

// stillClock is time that never moves (supervise.Clock): a machine's timers are armed and never
// fire, so a machine does only what the retry asked of it.
type stillClock struct{}

func (stillClock) Now() time.Time { return retroOpened }

func (stillClock) AfterFunc(time.Duration, func()) supervise.Cancel { return unarmedTimer{} }

func (stillClock) At(time.Time, func()) supervise.Cancel { return unarmedTimer{} }

func (stillClock) Sleep(ctx context.Context, _ time.Duration) error { return ctx.Err() }

// unarmedTimer is the timer stillClock arms: it never fires.
type unarmedTimer struct{}

func (unarmedTimer) Stop() bool { return true }

// relaunchSpecs is a launch the fake runtime accepts (supervise.Specs): the machine fills in whom
// it is for.
type relaunchSpecs struct{}

func (relaunchSpecs) SpawnSpec(context.Context, supervise.Claim) (runtime.SpawnSpec, error) {
	return runtime.SpawnSpec{Prompt: runtime.PromptParts{RolePromptPaths: []string{"/dev/null"}}}, nil
}

// operatorsRetries is what the operator's retry answers of the claim of each of roles on
// LEGION-208, each failed, through the daemon's API over h's rig (api.NewServer), whose facts the
// rig's engine applies: `POST /legion/v1/operator/claims/{token}/retry`, for each role the status
// it answers and each fact the route handed the workflow. A claim whose role works a step of the
// issue where it stands (api's worksPhase) has the issue's held phase retried, which the workflow
// refuses for a parent held for its children, and every other claim is its machine's to relaunch
// on the fake runtime (api's restartWorkedPhase, machineRetry). The refusal's text is no part of
// it: it names what the held parent waits before, which names the phase its hold is from
// (intake.HeldParentWaitsBefore), the one difference of the lines. It commits what it writes, the
// claims and a relaunch's start, so its row runs it in a rig of its own.
func (h heldParent) operatorsRetries(t *testing.T, roles []claim.Role) []string {
	t.Helper()
	const key, operator = "LEGION-208", "operator-bearer"
	st, err := store.Open(context.Background(), h.r.pool.Config().ConnString())
	if err != nil {
		t.Fatalf("open the store over the rig's pool: %v", err)
	}
	t.Cleanup(st.Close)
	// The test's context bounds each machine's work: it ends before the store closes.
	ctx := t.Context()
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	deps := supervise.Deps{
		Runtime: fake.NewRuntime(), Conns: fake.NewConns(), Store: st, Specs: relaunchSpecs{}, Clock: stillClock{}, Log: quiet,
		Limits: supervise.Limits{LaunchFailures: 3, PromptFailures: 3, PromptRetires: 2},
		Timeouts: supervise.Timeouts{Boot: time.Minute, RegistrationIntervals: 3, RPC: 5 * time.Second, Probe: 30 * time.Second,
			Stop: 10 * time.Second, LaunchBackoff: time.Millisecond},
		PluginContract: api.DaemonAPIVersion(),
		RefreshGate:    supervise.NewRefreshGate(0),
	}
	claims := retriedClaims{store: st, machines: map[claim.Token]*supervise.Machine{}}
	generation := h.issue(t).Generation
	for _, role := range roles {
		token := claim.Token(treeRoleToken(t, key, role))
		failed, err := st.AdmitClaim(ctx, supervise.Claim{Token: token, Project: "legion", Tree: key, Issue: key, Role: role,
			Generation: generation, State: supervise.StateFailed})
		if err != nil {
			t.Fatalf("admit the failed claim of the %s: %v", role, err)
		}
		if claims.machines[token], err = supervise.NewMachine(ctx, deps, failed); err != nil {
			t.Fatalf("build the machine of the %s's claim: %v", role, err)
		}
	}
	handed := &handedFacts{}
	server := api.NewServer("127.0.0.1", 8437, api.Options{Supervisor: claims, Project: "legion", DispatchProject: "LEGION",
		OperatorToken: operator, Pool: st.Pool(), Record: h.r.engine.store, Handlers: []intake.Handler{handed, h.r.engine, admissionStub{}},
		Log: quiet})
	answers := make([]string, 0, len(roles))
	for _, role := range roles {
		handed.facts = nil
		request := httptest.NewRequest(http.MethodPost, "/legion/v1/operator/claims/"+treeRoleToken(t, key, role)+"/retry", nil)
		request.Header.Set("Authorization", "Bearer "+operator)
		answer := httptest.NewRecorder()
		server.Handler.ServeHTTP(answer, request)
		answers = append(answers, fmt.Sprintf("the %s: %d, handed the workflow %#v", role, answer.Code, handed.facts))
	}
	return answers
}

// heldParentReader is one reader that decides from the phase where an issue stands, from its
// running steps, or from the phase a hold is from, or one write that can move a held parent: the
// site its row calls, and its answer for a held parent (answer).
type heldParentReader struct {
	reader string
	answer func(t *testing.T, h heldParent) any
}

// heldParentReaders is a row for each reader that decides from where a held parent stands, or from
// the steps it runs there (record.Issue.Running), each answering for one parent, and for each
// write that can move such a parent, each answering what it leaves of it (retroRig.written); each
// row calls the site its label names. No row leaves anything in the parent's rig for a later row
// or the release to read: a row reads the record, writes in a transaction that is then rolled back
// (rolledBack, written), or commits what it writes in a rig of its own (heldParentOn, heldChildOn).
func heldParentReaders() []heldParentReader {
	const key = "LEGION-208"
	roles := []claim.Role{claim.RolePlanner, claim.RoleImplementer, claim.RoleTester, claim.RoleReviewer, claim.RoleMerger}
	steps := []record.MergeForwardStep{record.MergeForwardAsk, record.MergeForwardHold, record.MergeForwardLanded, record.MergeForwardReview, record.MergeForwardWithdrawn}
	noneAndEachAsk := []*record.MergeForward{nil}
	for _, ask := range heldParentAsks {
		noneAndEachAsk = append(noneAndEachAsk, &ask)
	}
	return []heldParentReader{
		{"record/project.go StandsAt", func(t *testing.T, h heldParent) any {
			return record.StandsAt(h.issue(t))
		}},
		{"record/project.go StandsIn of merging", func(t *testing.T, h heldParent) any {
			return record.StandsIn(h.issue(t), phase.Merging)
		}},
		{"workflow/linger.go awaitsMerge and waitsToCloseOnMerge", func(t *testing.T, h heldParent) any {
			issue := h.issue(t)
			return [2]bool{awaitsMerge(issue), waitsToCloseOnMerge(issue)}
		}},
		{"record/run_retro.go RetroTaskHolds of an open retro of the run", func(t *testing.T, h heldParent) any {
			issue := h.issue(t)
			return record.RetroTaskHolds(issue, issue.Generation)
		}},
		{"record/project.go Accepted", func(t *testing.T, h heldParent) any {
			return record.Accepted(h.issue(t))
		}},
		{"record/project.go KeepsSlot and NeedsSlot, slot_rule.go InSlotlessPhase of MainRule, and children_first.go StartedParents", func(t *testing.T, h heldParent) any {
			issue := h.issue(t)
			return fmt.Sprintf("keeps %t, needs %t, slotless %t, started parents %v", record.KeepsSlot(issue), record.NeedsSlot(issue, issue, true),
				record.MainRule.InSlotlessPhase(issue), record.StartedParents([]record.Issue{issue}, nil))
		}},
		{"classify ConflictNeedsMerge, MergeComesNext, MergeForwardStands (at the place the workflow hands it, placeIn of PlacedAt) and ConflictDefersForRound on the issue's own line", func(t *testing.T, h heldParent) any {
			issue, pr := h.issue(t), h.pr(t)
			pr.ConflictingHead = pr.HeadSHA
			rules := &record.BaseRules{Required: []string{"ci"}, Strict: true}
			place, _ := readOnlyWalk(t, h.r.pool, h.r.engine, key).placeIn(record.PlacedAt(issue))
			return fmt.Sprintf("needs %q, comes next %t, stands %t, defers %t", classify.ConflictNeedsMerge(issue, h.line, &pr, nil, rules, nil),
				classify.MergeComesNext(issue, h.line), classify.MergeForwardStands(h.line, place), classify.ConflictDefersForRound(issue))
		}},
		{"classify MergeStateReadOnce, and basePush's batch of reads of a push onto the held parent's base (Config.ReadBaseMergeStates), in a rig of its own (heldParentOn)", func(t *testing.T, h heldParent) any {
			p := heldParentOn(t, h.onOldLine())
			seedRecord(t, p.r.pool, func(tx pgx.Tx) error {
				pr, err := p.r.engine.store.PullRequest(t.Context(), tx, key)
				if err != nil || pr == nil {
					return fmt.Errorf("read #42: %+v, %w", pr, err)
				}
				pr.Base = basePushOntoMain.Branch
				return p.r.engine.store.PutPullRequest(t.Context(), tx, *pr)
			})
			var batch []BaseRead
			p.r.engine.cfg.ReadBaseMergeStates = func(_, _ string, reads []BaseRead) { batch = append(batch, reads...) }
			if result := p.r.apply("base-push", basePushOntoMain); result.Refusal != nil {
				t.Fatalf("the push onto %s was refused: %+v", basePushOntoMain.Branch, result.Refusal)
			}
			return fmt.Sprintf("read once %t; the push's batch %+v", classify.MergeStateReadOnce(p.issue(t)), batch)
		}},
		{"workflow mergeForward: the ask of a conflict of the head, with no ask and with each kind of ask on record", func(t *testing.T, h heldParent) any {
			var answers []string
			for _, ask := range noneAndEachAsk {
				answers = append(answers, h.mergeForwardLeft(t, ask, func(ctx context.Context, tx pgx.Tx, issue record.Issue, pr *record.PullRequest) error {
					s, err := h.r.engine.mergingScope(ctx, tx, issue)
					if err != nil {
						return err
					}
					return h.r.engine.mergeForward(ctx, tx, issue, s.walk, pr, record.ConflictMergeNext, nil)
				}))
			}
			return answers
		}},
		{"workflow mergeForwardOnEntry: the merge policy of an entry at a confirmed conflict, with no ask and with each kind of ask on record", func(t *testing.T, h heldParent) any {
			var answers []string
			for _, ask := range noneAndEachAsk {
				answers = append(answers, h.mergeForwardLeft(t, ask, func(ctx context.Context, tx pgx.Tx, issue record.Issue, _ *record.PullRequest) error {
					s, err := h.r.engine.mergingScope(ctx, tx, issue)
					if err != nil {
						return err
					}
					return h.r.engine.mergeForwardOnEntry(ctx, tx, s)
				}))
			}
			return answers
		}},
		{"workflow mergeForwardLanded: the landing of each kind of ask at a new head", func(t *testing.T, h heldParent) any {
			var answers []string
			for _, ask := range noneAndEachAsk[1:] {
				answers = append(answers, h.mergeForwardLeft(t, ask, func(ctx context.Context, tx pgx.Tx, issue record.Issue, pr *record.PullRequest) error {
					pr.HeadSHA = "merged-head"
					s, err := h.r.engine.mergingScope(ctx, tx, issue)
					if err != nil {
						return err
					}
					return h.r.engine.mergeForwardLanded(ctx, tx, s, pr)
				}))
			}
			return answers
		}},
		{"workflow heldWorker, for each kind of ask", func(t *testing.T, h heldParent) any {
			issue, pr := h.issue(t), h.pr(t)
			var answers []string
			for _, ask := range heldParentAsks {
				worker, held := heldWorker(issue, withAsk(pr, ask))
				answers = append(answers, fmt.Sprintf("%s ask of %s: held worker %q %t", ask.Role, ask.Phase, worker, held))
			}
			return answers
		}},
		{"workflow leftMergeForwardAt, for each role, step and kind of ask", func(t *testing.T, h heldParent) any {
			issue, pr := h.issue(t), h.pr(t)
			var answers []string
			for _, ask := range heldParentAsks {
				asked := withAsk(pr, ask)
				for _, role := range roles {
					for _, step := range steps {
						answers = append(answers, fmt.Sprintf("%s ask of %s, %s %s: %q", ask.Role, ask.Phase, role, step,
							leftMergeForwardAt(issue, false, &asked, h.r.engine.Deployment(), role, step, ask.Head)))
					}
				}
			}
			return answers
		}},
		{"workflow conflictNoticeOwed and the phase of the conflict notice (conflictNoticePayload), with no ask and with each kind of ask", func(t *testing.T, h heldParent) any {
			issue, pr := h.issue(t), h.pr(t)
			pr.ConflictingHead = pr.HeadSHA
			answers := []string{fmt.Sprintf("no ask: owed %t, phase %s", conflictNoticeOwed(issue, &pr), conflictNoticePayload(issue, &pr).Phase)}
			for _, ask := range heldParentAsks {
				asked := withAsk(pr, ask)
				answers = append(answers, fmt.Sprintf("%s ask of %s: owed %t", ask.Role, ask.Phase, conflictNoticeOwed(issue, &asked)))
			}
			return answers
		}},
		{"workflow HeldNotice", func(t *testing.T, h heldParent) any {
			return h.rolledBack(t, func(ctx context.Context, tx pgx.Tx, issue record.Issue) (any, error) {
				return HeldNotice(ctx, h.r.engine.store, tx, issue)
			})
		}},
		{"workflow StoppedStepRole, planHold and stopRefusal", func(t *testing.T, h heldParent) any {
			return h.rolledBack(t, func(ctx context.Context, tx pgx.Tx, issue record.Issue) (any, error) {
				role, err := StoppedStepRole(ctx, h.r.engine.store, tx, issue)
				return fmt.Sprintf("stopped step %q, plan holds %t, stop refused %v", role, planHold(issue, true), stopRefusal(issue, "default")), err
			})
		}},
		{"workflow Stranded: the phase workers whose claims, suspended by an operator, it reports stranded", func(t *testing.T, h heldParent) any {
			return h.rolledBack(t, func(ctx context.Context, tx pgx.Tx, issue record.Issue) (any, error) {
				claims := make([]supervise.Claim, 0, len(roles))
				for _, role := range roles {
					claims = append(claims, supervise.Claim{Token: claim.Token(treeRoleToken(t, key, role)), Project: "legion", Tree: key, Issue: key,
						Role: role, Generation: issue.Generation, State: supervise.StateSuspended, SuspendedBy: supervise.SuspendedByOperator,
						Session: "ses-" + string(role)})
				}
				stranded, err := Stranded(ctx, tx, h.r.engine.store, "LEGION", nil, claims, nil, h.r.engine.now())
				if err != nil {
					return nil, err
				}
				reported := []claim.Role{}
				for _, c := range stranded {
					reported = append(reported, c.Role)
				}
				return reported, nil
			})
		}},
		{"record/store.go PutIssue's observed_step_role: the role of the step the held parent stands at, as a write of it as it stands records it (WriteIssue)", func(t *testing.T, h heldParent) any {
			return h.rolledBack(t, func(ctx context.Context, tx pgx.Tx, issue record.Issue) (any, error) {
				if err := h.r.engine.WriteIssue(ctx, tx, issue); err != nil {
					return nil, err
				}
				var observed string
				err := tx.QueryRow(ctx, `select coalesce(observed_step_role, '') from issues where key = $1`, key).Scan(&observed)
				return observed, err
			})
		}},
		{"workflow leftItsPhase and pastReportOf of each role's completion, the latter of each phase it can report", func(t *testing.T, h heldParent) any {
			return h.rolledBack(t, func(ctx context.Context, tx pgx.Tx, issue record.Issue) (any, error) {
				s, err := h.r.engine.mergingScope(ctx, tx, issue)
				if err != nil {
					return nil, err
				}
				w := s.walk
				var answers []string
				for _, role := range roles {
					token := claim.Token(treeRoleToken(t, key, role))
					row, err := h.r.engine.phaseRowOn(ctx, tx, issue, w, role)
					if err != nil {
						return nil, err
					}
					left, err := h.r.engine.leftItsPhase(ctx, tx, issue, row, role, token)
					if err != nil {
						return nil, err
					}
					answer := fmt.Sprintf("%s left %t, past report of", role, left)
					for _, reported := range []phase.Phase{phase.Implementing, phase.Reviewing, phase.Retro, phase.Merging} {
						past, err := h.r.engine.pastReportOf(ctx, tx, s, row, intake.HandoffComplete{Issue: key, Role: role, Claim: token}, reported)
						if err != nil {
							return nil, err
						}
						answer += fmt.Sprintf(" %s %d", reported, past)
					}
					answers = append(answers, answer)
				}
				return answers, nil
			})
		}},
		{"workflow restartPhase and retryOrEscalate: the refusal of the operator's restart of each role and of the architect's retry", func(t *testing.T, h heldParent) any {
			return h.rolledBack(t, func(ctx context.Context, tx pgx.Tx, issue record.Issue) (any, error) {
				var answers []string
				for _, role := range roles {
					result, err := h.r.engine.restartPhase(ctx, tx, intake.RestartPhase{Issue: key, Role: role})
					if err != nil {
						return nil, err
					}
					answers = append(answers, fmt.Sprintf("restart of the %s: %q", role, refusalCode(result)))
				}
				result, err := h.r.engine.retryOrEscalate(ctx, tx, intake.RetryOrEscalate{Issue: key, Decision: intake.RetryDecision})
				if err != nil {
					return nil, err
				}
				return append(answers, fmt.Sprintf("the architect's retry: %q", refusalCode(result))), nil
			})
		}},
		{"workflow claimFailed: the notices of the failure of each worker's claim", func(t *testing.T, h heldParent) any {
			return h.rolledBack(t, func(ctx context.Context, tx pgx.Tx, issue record.Issue) (any, error) {
				answers := map[claim.Role][]string{}
				for _, role := range roles {
					mark := lastOutboxID(t, tx)
					if _, err := h.r.engine.claimFailed(ctx, tx, intake.ClaimFailed{Issue: key, Role: role, Reason: "the process exited"}); err != nil {
						return nil, err
					}
					var err error
					if answers[role], err = noticesSince(ctx, tx, mark); err != nil {
						return nil, err
					}
				}
				return answers, nil
			})
		}},
		{"workflow askAgain, MergeForwardAskEnded, owedAskClause, MergeForwardAt and holdSentWorker of the merger, for each kind of ask", func(t *testing.T, h heldParent) any {
			var answers []string
			for _, ask := range heldParentAsks {
				answers = append(answers, h.rolledBack(t, func(ctx context.Context, tx pgx.Tx, issue record.Issue) (any, error) {
					pr, err := h.r.engine.store.PullRequest(ctx, tx, key)
					if err != nil || pr == nil {
						return nil, fmt.Errorf("read #42: %+v, %w", pr, err)
					}
					if err := h.r.engine.store.PutPullRequest(ctx, tx, withAsk(*pr, ask)); err != nil {
						return nil, err
					}
					mark := lastOutboxID(t, tx)
					role := ask.Asked()
					s, err := h.r.engine.mergingScope(ctx, tx, issue)
					if err != nil {
						return nil, err
					}
					workers, err := h.r.engine.workersOf(ctx, tx, issue)
					if err != nil {
						return nil, err
					}
					token, err := workers.of(role)
					if err != nil {
						return nil, err
					}
					again, err := askAgain(ctx, h.r.engine.store, tx, issue, s.plan, role, token, 7, h.r.engine.now(), &workers)
					if err != nil {
						return nil, err
					}
					ended, err := MergeForwardAskEnded(ctx, h.r.engine.store, tx, key, record.MergeForwardMessage{Role: role, Step: record.MergeForwardAsk,
						Head: ask.Head, Base: ask.Base, Phase: ask.Phase, PullRequest: 42, Why: ask.Why}, token, false, 0, 8, h.r.engine.now())
					if err != nil {
						return nil, err
					}
					clause, err := h.r.engine.owedAskClause(ctx, tx, s, role)
					if err != nil {
						return nil, err
					}
					_, _, fence, err := MergeForwardAt(ctx, h.r.engine.store, tx, h.r.engine.Deployment(), key, h.pr(t).Number, role, record.MergeForwardAsk, ask.Head)
					if err != nil {
						return nil, err
					}
					if err := h.r.engine.holdSentWorker(ctx, tx, issue, s.plan, claim.RoleMerger, &workers); err != nil {
						return nil, err
					}
					rows, err := mergeForwardRowsSince(ctx, tx, mark)
					if err != nil {
						return nil, err
					}
					return fmt.Sprintf("%s ask of %s: asked again %t, asked at the row's end %t, clause %q, fence %q, rows %v",
						role, ask.Phase, again != nil, ended, clause, fence, rows), nil
				}).(string))
			}
			return answers
		}},
		{"workflow taskStopped and stopTask: the owner's stop_task of the held parent, the hold it writes, where the stopped parent then stands, and what it tells", func(t *testing.T, h heldParent) any {
			return h.rolledBack(t, func(ctx context.Context, tx pgx.Tx, issue record.Issue) (any, error) {
				mark := lastOutboxID(t, tx)
				result, err := h.r.engine.taskStopped(ctx, tx, intake.TaskStopped{Issue: key, Task: "a",
					By: claim.Token(treeRoleToken(t, key, claim.RoleArchitect)), Generation: issue.Generation})
				if err != nil {
					return nil, err
				}
				stopped, err := h.r.engine.store.Issue(ctx, tx, key)
				if err != nil || stopped == nil {
					return nil, fmt.Errorf("read %s after the stop: %+v, %w", key, stopped, err)
				}
				notices, err := noticesSince(ctx, tx, mark)
				if err != nil {
					return nil, err
				}
				role, err := StoppedStepRole(ctx, h.r.engine.store, tx, *stopped)
				if err != nil {
					return nil, err
				}
				return fmt.Sprintf("refused %q; %s held %+v, stands at %s, stands in merging %t, retro task holds %t, stopped step %q; notices %v",
					refusalCode(result), stopped.Phase, *stopped.Hold, record.StandsAt(*stopped), record.StandsIn(*stopped, phase.Merging),
					record.RetroTaskHolds(*stopped, 1), role, notices), nil
			})
		}},
		{"workflow retryOrEscalate: the architect's retry of the hold and its escalation, and where each leaves the held parent", func(t *testing.T, h heldParent) any {
			by, generation := claim.Token(treeRoleToken(t, key, claim.RoleArchitect)), h.issue(t).Generation
			var answers []string
			for _, decision := range []intake.RetryOrEscalateDecision{intake.RetryDecision, intake.EscalateDecision} {
				answers = append(answers, fmt.Sprintf("%s: %s", decision, h.r.written(t, key, h.r.applying(intake.RetryOrEscalate{Issue: key,
					Decision: decision, Reason: "the runner is back", By: by, Generation: generation}))))
			}
			return answers
		}},
		{"workflow restartPhase: the operator's restart of each role, and where it leaves the held parent", func(t *testing.T, h heldParent) any {
			var answers []string
			for _, role := range roles {
				answers = append(answers, fmt.Sprintf("the %s: %s", role, h.r.written(t, key, h.r.applying(intake.RestartPhase{Issue: key, Role: role}))))
			}
			return answers
		}},
		{"workflow backward: each requester's move back of the held parent (request_backward_move) to each phase before the merge of either line, and where it leaves it", func(t *testing.T, h heldParent) any {
			by, generation := claim.Token(treeRoleToken(t, key, claim.RoleArchitect)), h.issue(t).Generation
			var answers []string
			for _, requester := range append([]claim.Role{claim.RoleArchitect}, roles...) {
				for _, to := range []phase.Phase{phase.Planning, phase.Implementing, phase.Reviewing, phase.Retro} {
					move := intake.BackwardMove{Issue: key, Requester: requester, To: to, Reason: "the head drops the migration"}
					if requester == claim.RoleArchitect {
						move.By, move.Generation = by, generation
					}
					answers = append(answers, fmt.Sprintf("the %s's to %s: %s", requester, to, h.r.written(t, key, h.r.applying(move))))
				}
			}
			return answers
		}},
		{"workflow transition: a failed step's move of the held parent, the tester's fail and a review's request for changes, whose task stops where no earlier step takes its work back (stopUnreturned)", func(t *testing.T, h heldParent) any {
			var answers []string
			for _, trigger := range []TriggerKind{TriggerTesterFailed, TriggerReviewRejected} {
				answers = append(answers, fmt.Sprintf("%s: %s", trigger, h.r.written(t, key, func(ctx context.Context, tx pgx.Tx) (intake.Result, error) {
					issue, err := h.r.engine.store.Issue(ctx, tx, key)
					if err != nil || issue == nil {
						return intake.Result{}, fmt.Errorf("read %s: %+v, %w", key, issue, err)
					}
					pr, err := h.r.engine.store.PullRequest(ctx, tx, key)
					if err != nil {
						return intake.Result{}, err
					}
					s, err := h.r.engine.mergingScope(ctx, tx, *issue)
					if err != nil {
						return intake.Result{}, err
					}
					return intake.Result{}, h.r.engine.transition(ctx, tx, s, trigger, record.TaskPlace{}, record.PhaseRow{}, pr, "the head drops the migration")
				})))
			}
			return answers
		}},
		{"workflow pullRequestOpened and askAtReopen: a reopen of the held parent's closed pull request at the same head, with each kind of ask on record, and what it asks and holds", func(t *testing.T, h heldParent) any {
			var answers []string
			for _, ask := range heldParentAsks {
				closedWith := func(ctx context.Context, tx pgx.Tx) (intake.Result, error) {
					pr, err := h.r.engine.store.PullRequest(ctx, tx, key)
					if err != nil || pr == nil {
						return intake.Result{}, fmt.Errorf("read #42: %+v, %w", pr, err)
					}
					closed := withAsk(*pr, ask)
					closed.State = record.PullRequestClosed
					return intake.Result{}, h.r.engine.store.PutPullRequest(ctx, tx, closed)
				}
				reopen := intake.PullRequestOpened{Repo: "sjawhar/legion", Number: 42, Branch: "legion/" + key, Base: "main", HeadSHA: "head",
					UpdatedAt: h.r.engine.now().Add(time.Hour), Reopened: true}
				answers = append(answers, fmt.Sprintf("%s ask of %s: %s", ask.Role, ask.Phase, h.r.written(t, key, closedWith, h.r.applying(reopen))))
			}
			return answers
		}},
		{"workflow dispatchIssue and releaseHeldRoot: a person's todo on the held root", func(t *testing.T, h heldParent) any {
			return h.r.written(t, key, h.r.applying(h.r.moved(t, key, "todo", "")))
		}},
		{"workflow dispatchIssue, leave and beginLinger: a person's backlog and done on the held root", func(t *testing.T, h heldParent) any {
			var answers []string
			for _, status := range []string{"backlog", "done"} {
				answers = append(answers, status+": "+h.r.written(t, key, h.r.applying(h.r.moved(t, key, status, ""))))
			}
			return answers
		}},
		{"workflow dispatchIssue and ReenterChild: a person's todo on a held parent that is a child (heldChildOn)", func(t *testing.T, h heldParent) any {
			c := heldChildOn(t, h.onOldLine())
			return c.written(t, heldChildParent, c.applying(c.moved(t, heldChildParent, "todo", "")))
		}},
		{"workflow dispatchIssue and leave: a person's backlog and done on a held parent that is a child (heldChildOn)", func(t *testing.T, h heldParent) any {
			c := heldChildOn(t, h.onOldLine())
			var answers []string
			for _, status := range []string{"backlog", "done"} {
				answers = append(answers, status+": "+c.written(t, heldChildParent, c.applying(c.moved(t, heldChildParent, status, ""))))
			}
			return answers
		}},
		{"workflow planGiven and afterVersion: a later version of the plan that changes only the text of the held parent's running task, and one that changes its steps", func(t *testing.T, h heldParent) any {
			generation := h.issue(t).Generation
			return []string{
				h.r.written(t, key, h.r.applying(laterPlan(t, generation, givenTask(t, "Build the widget and its tests.", "implementer", "reviewer")))),
				h.r.written(t, key, h.r.applying(laterPlan(t, generation, givenTask(t, "Build the widget.", "implementer", "tester", "reviewer")))),
			}
		}},
		{"workflow restartTask: the owner's stop of the held parent, then a person's todo on the stopped root (releaseHeldRoot) or a later version of the plan that changes the stopped task (afterVersion)", func(t *testing.T, h heldParent) any {
			issue := h.issue(t)
			stop := h.r.applying(ownersStop(t, issue, "a"))
			return []string{
				h.r.written(t, key, stop, h.r.applying(h.r.moved(t, key, "todo", ""))),
				h.r.written(t, key, stop, h.r.applying(laterPlan(t, issue.Generation, givenTask(t, "Build the widget.", "implementer", "tester", "reviewer")))),
			}
		}},
		{"workflow merged and closeMerged: GitHub's merge of the held parent's pull request, and of the pull request of the parent its owner then stopped", func(t *testing.T, h heldParent) any {
			merged := h.r.applying(intake.PullRequestMerged{Repo: "sjawhar/legion", Number: 42, MergeSHA: "merge-42"})
			return []string{
				h.r.written(t, key, merged),
				h.r.written(t, key, h.r.applying(ownersStop(t, h.issue(t), "a")), merged),
			}
		}},
		{"workflow tellChecks: the roles a settlement of the head's checks tells, in a rig of its own (heldParentOn)", func(t *testing.T, h heldParent) any {
			p := heldParentOn(t, h.onOldLine())
			mark := lastOutboxID(t, p.r.pool)
			applyRefusingNothing(t, p.r.pool, p.r.engine, settledAt("head", 1, "unit"))
			return roleMessagesSince(t, p.r.pool, mark)
		}},
		{"workflow tellConfirmedConflict: the recipient of the conflict notice of two conflicting reads, and ConflictNoticeAt, the daemon's conflict-notice fence, in a rig of its own (heldParentOn)", func(t *testing.T, h heldParent) any {
			p := heldParentOn(t, h.onOldLine())
			mark := lastOutboxID(t, p.r.pool)
			read := intake.PullRequestMergeability{Repo: "sjawhar/legion", Number: 42, Base: "main", HeadSHA: "head",
				Mergeable: record.MergeabilityConflicting, MergeState: record.MergeStateDirty, HeadChecks: record.HeadChecksConcluded}
			for i, at := range []time.Duration{3 * time.Hour, 3*time.Hour + conflictConfirmWait + time.Second} {
				p.r.at(at)
				if result := p.r.apply(fmt.Sprintf("conflicting-read-%d", i+1), read); result.Refusal != nil {
					t.Fatalf("conflicting read %d was refused: %+v", i+1, result.Refusal)
				}
			}
			answers := roleMessagesSince(t, p.r.pool, mark)
			queued, err := queuedSince(t.Context(), p.r.pool, mark)
			if err != nil {
				t.Fatal(err)
			}
			for _, message := range queuedOn[record.RoleMessage](queued) {
				if message.Conflict == nil {
					continue
				}
				answers = append(answers, fmt.Sprintf("the fence delivers it: %t", p.rolledBack(t, func(ctx context.Context, tx pgx.Tx, _ record.Issue) (any, error) {
					issue, _, err := ConflictNoticeAt(ctx, p.r.engine.store, tx, key, *message.Conflict, claim.Token(message.Role))
					return issue != nil, err
				})))
			}
			return answers
		}},
		{"record/record.go Issue.Running as the record reads it, and RunningAt, RolesAt, WorkerAt, RunsAt of each role and StepOfAgent of each role's agent, at record.StandsAt and at merging", func(t *testing.T, h heldParent) any {
			issue := h.issue(t)
			answers := []string{fmt.Sprintf("running %+v", issue.Running)}
			for _, at := range []phase.Phase{record.StandsAt(issue), phase.Merging} {
				answer := fmt.Sprintf("at %s: running %+v, roles %v, worker %q, runs", at, issue.RunningAt(at), issue.RolesAt(at), issue.WorkerAt(at))
				for _, role := range roles {
					answer += fmt.Sprintf(" %s %t", role, issue.RunsAt(at, role))
				}
				answers = append(answers, answer)
			}
			for _, role := range roles {
				step, runs := issue.StepOfAgent(claim.Agent(role))
				answers = append(answers, fmt.Sprintf("the agent %s runs %+v %t", role, step, runs))
			}
			return answers
		}},
		{"record/store.go WorkingRoles, and WorksAt of each role, at record.StandsAt and at merging", func(t *testing.T, h heldParent) any {
			return h.rolledBack(t, func(ctx context.Context, tx pgx.Tx, issue record.Issue) (any, error) {
				var answers []string
				for _, at := range []phase.Phase{record.StandsAt(issue), phase.Merging} {
					working, err := record.WorkingRoles(ctx, h.r.engine.store, tx, issue, at)
					if err != nil {
						return nil, err
					}
					answer := fmt.Sprintf("at %s: working %v, works", at, working)
					for _, role := range roles {
						works, err := record.WorksAt(ctx, h.r.engine.store, tx, issue, at, role)
						if err != nil {
							return nil, err
						}
						answer += fmt.Sprintf(" %s %t", role, works)
					}
					answers = append(answers, answer)
				}
				return answers, nil
			})
		}},
		{"workflow/plan_stop.go heldStepRole", func(t *testing.T, h heldParent) any {
			return h.rolledBack(t, func(ctx context.Context, tx pgx.Tx, issue record.Issue) (any, error) {
				return heldStepRole(ctx, h.r.engine.store, tx, issue)
			})
		}},
		{"workflow readyStep of each role, and OpenStepsOf, OpenRoleSteps, record.Issue.FirstOpenStep, OpenWorkers and PromotedOwners", func(t *testing.T, h heldParent) any {
			issue := h.issue(t)
			first, opens := issue.FirstOpenStep()
			answers := []string{fmt.Sprintf("open steps %+v, one for each role %+v, first %+v %t, workers %v, promoted owners %v",
				OpenStepsOf(issue), OpenRoleSteps(issue), first, opens, OpenWorkers(issue), PromotedOwners(issue))}
			for _, role := range roles {
				step, ready := readyStep(issue, role)
				answers = append(answers, fmt.Sprintf("the %s's ready step %+v %t", role, step, ready))
			}
			return answers
		}},
		{"workflow arrive: the running steps the move that holds a parent for its children leaves on the issue in hand (holdBeforeRetro's move), and those a fresh read of it gives in the same transaction, in a rig of its own (parentInReviewOn)", func(t *testing.T, h heldParent) any {
			// The parent this row's own move holds, in a transaction that is then rolled back.
			p := heldParent{r: parentInReviewOn(t, h.onOldLine())}
			return p.rolledBack(t, func(ctx context.Context, tx pgx.Tx, issue record.Issue) (any, error) {
				s, err := p.r.engine.mergingScope(ctx, tx, issue)
				if err != nil {
					return nil, err
				}
				w := s.walk
				pr, err := p.r.engine.store.PullRequest(ctx, tx, key)
				if err != nil {
					return nil, err
				}
				handoff, err := p.r.engine.phaseRowOn(ctx, tx, issue, w, claim.RoleReviewer)
				if err != nil {
					return nil, err
				}
				into := w.afterSteps()
				place, ok := w.PlaceOf(into)
				if !ok {
					return nil, fmt.Errorf("the line %v of %s holds no place of %s", w.Line, key, into)
				}
				if _, _, err := p.r.engine.arrive(ctx, tx, &s, TriggerReviewApproved, into, place,
					&record.Hold{Reason: record.HoldForChildren}, handoff, pr, ""); err != nil {
					return nil, err
				}
				issue = s.issue
				fresh, err := p.r.engine.store.Issue(ctx, tx, key)
				if err != nil || fresh == nil {
					return nil, fmt.Errorf("read %s after the move that holds it: %+v, %w", key, fresh, err)
				}
				if !record.HeldForChildren(issue) || !record.HeldForChildren(*fresh) {
					return nil, fmt.Errorf("the move left %s with hold %+v in hand and %+v in the store, want it held for its children in both", key, issue.Hold, fresh.Hold)
				}
				if !reflect.DeepEqual(issue.Running, fresh.Running) {
					t.Errorf("the move that holds %s leaves the running steps %+v on the issue in hand, and a fresh read of it gives %+v, want the same steps",
						key, issue.Running, fresh.Running)
				}
				return fmt.Sprintf("in hand %+v; a fresh read %+v", issue.Running, fresh.Running), nil
			})
		}},
		{"api retryClaim, restartWorkedPhase and worksPhase: the operator's retry of each role's failed claim on the held parent (POST /legion/v1/operator/claims/{token}/retry), in a rig of its own (heldParentOn)", func(t *testing.T, h heldParent) any {
			return heldParentOn(t, h.onOldLine()).operatorsRetries(t, roles)
		}},
	}
}

// A parent held from merging for its children, on the line of the retro beside the merge, is read
// by every reader that decides from where an issue stands, from its running steps, or from the
// phase a hold is from, as a parent held from retro for its children is on the line of a run whose
// row of run_retros holds retro_beside_merge false: each reader gives the two the same answer,
// since both stand at their retro (record.StandsAt) and run the implementer's step of it there
// (record.RunningOf), and each write that can move such a parent while its hold stands leaves it
// where the same write leaves the other. The one difference is the release of the hold
// (StartHeldRetro): it starts the merger and the retro together where the hold is from merging,
// and the retro alone where it is from retro, and the texts that name what the release starts say
// so.
func TestAParentHeldForItsChildrenIsReadAsOnTheOldLine(t *testing.T) {
	t.Parallel()
	newLine, oldLine := heldParentOn(t, false), heldParentOn(t, true)
	for _, row := range heldParentReaders() {
		t.Run(row.reader, func(t *testing.T) {
			if n, o := row.answer(t, newLine), row.answer(t, oldLine); !reflect.DeepEqual(n, o) {
				t.Errorf("held from merging for its children it answers\n%+v\nand held from retro for its children\n%+v\nwant the same answer", n, o)
			}
		})
	}

	t.Run("the release of the hold, the one difference", func(t *testing.T) {
		const key = "LEGION-208"
		if got := intake.HeldParentWaitsBefore(record.PlacedAt(newLine.issue(t))); got != "its merge and its retro" {
			t.Errorf("the parent held from merging waits before %q, want its merge and its retro", got)
		}
		if got := intake.HeldParentWaitsBefore(record.PlacedAt(oldLine.issue(t))); got != "its retro" {
			t.Errorf("the parent held from retro waits before %q, want its retro", got)
		}
		newMark, oldMark := lastOutboxID(t, newLine.r.pool), lastOutboxID(t, oldLine.r.pool)
		childLeavesDone(t, newLine.r.pool, newLine.r.engine)
		childLeavesDone(t, oldLine.r.pool, oldLine.r.engine)

		issueStandsIn(t, newLine.r.pool, key, phase.Merging)
		released := supervisesSince(t, newLine.r.pool, key, newMark)
		if mergers := phaseStartsOf(released, phase.Merging); len(mergers) != 1 || mergers[0].Role != claim.RoleMerger {
			t.Errorf("the release of the parent held from merging starts the merges %+v, want the merger's one", mergers)
		}
		if retros := retroStartsOf(released); len(retros) != 1 || retros[0].Role != claim.RoleImplementer || retros[0].RetroRun != 1 {
			t.Errorf("the release of the parent held from merging starts the retros %+v, want the implementer's one, of run 1, beside the merger", retros)
		}

		issueStandsIn(t, oldLine.r.pool, key, phase.Retro)
		released = supervisesSince(t, oldLine.r.pool, key, oldMark)
		if retros := phaseStartsOf(released, phase.Retro); len(retros) != 1 || retros[0].Role != claim.RoleImplementer {
			t.Errorf("the release of the parent held from retro starts the retros %+v, want the implementer's one", retros)
		}
		if mergers := phaseStartsOf(released, phase.Merging); len(mergers) != 0 {
			t.Errorf("the release of the parent held from retro starts the merges %+v, want none before its retro ends", mergers)
		}
	})
}
