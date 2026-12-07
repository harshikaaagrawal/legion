//go:build e2e

package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sjawhar/legion/daemon/internal/api"
	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/config"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/store"
	"github.com/sjawhar/legion/daemon/internal/supervise"
	"github.com/sjawhar/legion/daemon/internal/testbuild"
	"github.com/sjawhar/legion/daemon/internal/testport"
	"github.com/sjawhar/legion/daemon/internal/testwait"
	"github.com/sjawhar/legion/daemon/internal/treelifecycle"
)

const (
	rankPriority = string(record.PriorityFirst)
	rankBoard    = string(record.BoardRankAlone)
)

type deliveryRankProof struct {
	liveProof
	root, broker, legion, baseRoot, baseLegion, baseDispatch string
	baseStandin, baseContract, seedRepo, seedSHA             string
	daemonLog, dispatchLog                                   io.Writer
}

type rankStep struct {
	name string
	base bool
	cli  bool
	run  func(*deliveryRankProof)
}

// TestDeliveryRankLive runs each selected step with a fresh line, and stops at the first failure.
func TestDeliveryRankLive(t *testing.T) {
	// Not parallel: it is a live proof on the one NATS server LEGION_E2E_NATS_URL names, and each selected step owns its daemons until that step's cleanup completes.
	broker := os.Getenv(liveNATSURLEnv)
	if broker == "" {
		t.Skip("scripts/e2e/delivery-rank.sh starts the proof's broker")
	}
	root := os.Getenv(testbuild.RootEnv)
	if root == "" {
		t.Fatal("the script must name its repository root")
	}
	p := deliveryRankProof{liveProof: liveProof{t: t}, root: root, broker: broker}
	if log := os.Getenv(liveDaemonLogEnv); log != "" {
		p.daemonLog = evidenceFile(t, log)
		p.dispatchLog = evidenceFile(t, filepath.Join(filepath.Dir(log), "dispatch.log"))
	}
	steps := []rankStep{
		{"c-order-case-1", false, false, func(p *deliveryRankProof) { p.orderCase(rankPriority, 2, 2, true) }},
		{"c-order-case-2", false, false, func(p *deliveryRankProof) { p.orderCase(rankPriority, 3, 1, false) }},
		{"c-order-case-3", false, false, func(p *deliveryRankProof) { p.orderCase(rankBoard, 3, 1, true) }},
		{"c-order-case-4-priority-first", false, false, func(p *deliveryRankProof) { p.oldestReturn(rankPriority) }},
		{"c-order-case-4-board-rank-alone", false, false, func(p *deliveryRankProof) { p.oldestReturn(rankBoard) }},
		{"c-order-holders-priority-first", false, true, func(p *deliveryRankProof) { p.orderHolders(rankPriority) }},
		{"c-order-holders-board-rank-alone", false, true, func(p *deliveryRankProof) { p.orderHolders(rankBoard) }},
		{"c-own-place-priority-first", false, false, func(p *deliveryRankProof) { p.ownPlace(rankPriority) }},
		{"c-own-place-board-rank-alone", false, false, func(p *deliveryRankProof) { p.ownPlace(rankBoard) }},
		{"c-chain-priority-first", false, false, func(p *deliveryRankProof) { p.chain(rankPriority) }},
		{"c-chain-board-rank-alone", false, false, func(p *deliveryRankProof) { p.chain(rankBoard) }},
		{"c-chain-p0", false, false, (*deliveryRankProof).p0},
		{"c-event-upgrade", true, false, (*deliveryRankProof).upgrade},
		{"c-event-own-project", false, false, (*deliveryRankProof).ownEvent},
		{"c-event-lender", false, false, (*deliveryRankProof).lenderEvent},
		{"c-event-lender-during-read", false, false, (*deliveryRankProof).lenderDuringRead},
		{"c-unread-refusal", false, true, (*deliveryRankProof).refusal},
		{"c-unread-move", false, false, (*deliveryRankProof).moveDuringRead},
		{"c-unread-return", false, false, (*deliveryRankProof).returnDuringRead},
		{"c-unread-link", false, true, (*deliveryRankProof).linkDuringRead},
		{"c-unread-holder", false, true, (*deliveryRankProof).holderDuringRead},
		{"c-unread-waiting", false, true, (*deliveryRankProof).waitingDuringRead},
		{"c-compat-mixed", true, false, (*deliveryRankProof).mixed},
		{"c-compat-first-read", false, true, (*deliveryRankProof).firstRead},
		{"c-compat-old-dispatch", true, false, (*deliveryRankProof).oldDispatch},
		{"c-compat-write", false, false, (*deliveryRankProof).projectWrite},
		{"c-scope-refused", false, false, (*deliveryRankProof).scopeRefused},
		{"c-scope-hidden", false, false, (*deliveryRankProof).scopeHidden},
		{"c-scope-expiry", false, true, (*deliveryRankProof).scopeExpiry},
		{"c-release-read-mixed", true, true, func(p *deliveryRankProof) { p.releaseRead("mixed") }},
		{"c-release-read-omitted", true, true, func(p *deliveryRankProof) { p.releaseRead("omitted") }},
		{"c-release-read-stale", false, true, func(p *deliveryRankProof) { p.releaseRead("stale") }},
		{"c-release-read-clear", false, true, func(p *deliveryRankProof) { p.releaseRead("clear") }},
		{"c-release-read-no-list", false, true, func(p *deliveryRankProof) { p.releaseRead("no-list") }},
	}
	if filter := os.Getenv("DELIVERY_RANK_STEPS"); filter != "" {
		picks := strings.Split(filter, ",")
		matches := func(name, pick string) bool { return name == pick || strings.HasPrefix(name, pick+"-") }
		for _, pick := range picks {
			if !slices.ContainsFunc(steps, func(step rankStep) bool { return matches(step.name, strings.TrimSpace(pick)) }) {
				t.Fatalf("FAIL step selection: no delivery-rank step matches %q", pick)
			}
		}
		steps = slices.DeleteFunc(steps, func(step rankStep) bool {
			return !slices.ContainsFunc(picks, func(pick string) bool { return matches(step.name, strings.TrimSpace(pick)) })
		})
	}
	if slices.ContainsFunc(steps, func(s rankStep) bool { return s.cli }) {
		p.legion = filepath.Join(t.TempDir(), "legion")
		rankRun(t, filepath.Join(root, "packages/daemon"), "env", "GOFLAGS=", "go", "build", "-p=1", "-o", p.legion, "./cmd/legion")
	}
	if slices.ContainsFunc(steps, func(s rankStep) bool { return s.base }) {
		p.buildBase()
	}
	for _, step := range steps {
		ok := t.Run(step.name, func(t *testing.T) {
			run := p
			run.liveProof = liveProof{t: t}
			run.step(step.name, func() { step.run(&run) })
		})
		if !ok {
			t.Fatalf("FAIL %s: see the step's assertions and the daemon and Dispatch logs", step.name)
		}
	}
}

type rankBoardRig struct {
	*deliveryRankProof
	server *scratchDispatch
	pool   *pgxpool.Pool
}

func (p *deliveryRankProof) board(env ...string) *rankBoardRig {
	return p.withBoard(startScratchDispatchOn(p.t, scratchDispatchOptions{root: p.root, natsURL: p.broker, log: p.dispatchLog, env: env}))
}

func (p *deliveryRankProof) withBoard(server *scratchDispatch) *rankBoardRig {
	pool, err := pgxpool.New(p.t.Context(), server.database)
	if err != nil {
		p.t.Fatal(err)
	}
	p.t.Cleanup(pool.Close)
	return &rankBoardRig{p, server, pool}
}

// rankProject uses the handover rig's API calls, on this step's shared Dispatch and its own daemon database.
type rankProject struct {
	*personHandoverRig
	board *rankBoardRig
}

func (b *rankBoardRig) project(letter, setting string, cap int) *rankProject {
	t := b.t
	cfg := workflowConfigOn(t, b.broker, func(*testing.T, string) string { return b.server.base })
	cfg.Project = letter + randomSuffix(t)[:8]
	cfg.Projects = map[string]config.Project{cfg.Project: {}}
	cfg.PostgresDSN = blockersDatabase(t)
	cfg.AdmissionCap = cap
	cfg.ControllerWakeInterval = time.Hour
	p0Bound := 1
	cfg.AdmissionP0Bound = &p0Bound
	cfg.EnvoyURL = "http://" + testport.Refused(t)
	if err := os.WriteFile(cfg.DispatchTokenFile, []byte(b.server.token+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	dispatchCall(t, b.server.base, http.MethodPost, "/api/v1/projects", map[string]any{"key": cfg.Project, "name": "Delivery rank " + letter}, nil)
	dispatchCall(t, b.server.base, http.MethodPut, "/api/v1/projects/"+cfg.Project+"/default-repository", map[string]string{"repo": "acme/widgets"}, nil)
	raw, err := pgxpool.New(t.Context(), cfg.PostgresDSN)
	if err != nil {
		t.Fatal(err)
	}
	pool := store.NewPool(raw)
	t.Cleanup(pool.Close)
	r := &rankProject{personHandoverRig: &personHandoverRig{t: t, baseURL: b.server.base, cfg: cfg, pool: pool, logs: &syncBuffer{}, github: admissionIssuesGitHub(t), architects: map[string]rigArchitect{}, daemonLog: b.daemonLog}, board: b}
	if setting == rankBoard {
		r.setOrder(setting)
	}
	b.note("project %s: cap %d, setting %s, its own daemon database", cfg.Project, cap, setting)
	return r
}

// setOrder stores the project's delivery-rank setting in Dispatch's project_rank_orders, as no
// route writes it. The table has no foreign key to projects, so the insert reads the setting's
// project from projects and stores no row for a key no project holds.
func (r *rankProject) setOrder(setting string) {
	tag, err := r.board.pool.Exec(r.t.Context(), `
		insert into project_rank_orders (project_key, rank_order)
		select key, $1::text from projects where key = $2
		on conflict (project_key) do update set rank_order = excluded.rank_order`, setting, r.cfg.Project)
	if err != nil || tag.RowsAffected() != 1 {
		r.t.Fatalf("set rank_order of %s: %s %v", r.cfg.Project, tag, err)
	}
}

func (r *rankProject) file(title string, priority int, fields map[string]any) scratchIssue {
	if fields == nil {
		fields = map[string]any{}
	}
	// These are independent fixture issues, even when they use the same template spec.
	fields["force"] = true
	if priority != 0 {
		fields["priority"] = priority
	}
	if _, ok := fields["parent"]; !ok {
		fields["labels"] = []string{"legion"}
	}
	issue := r.create(asSession, title, fields)
	// The shared fixture token cannot set P0; the dashboard person can. A priority-only
	// patch does not hand the new root to the daemon before the proof sets it todo.
	if priority == 0 {
		issue = r.patch(issue.Key, asPerson, map[string]any{"priority": 0})
	}
	r.board.note("filed %s (%s), P%d", issue.Key, title, priority)
	return issue
}

func (r *rankProject) before(key, neighbor string) scratchIssue {
	r.board.note("moved %s immediately before %s on the board", key, neighbor)
	return r.patch(key, asPerson, map[string]any{"rank": map[string]string{"before": neighbor}})
}

func (r *rankProject) todo(issues ...scratchIssue) {
	for _, issue := range issues {
		r.setStatus(issue.Key, "todo")
		r.board.note("set %s todo", issue.Key)
	}
}

func (r *rankProject) wait(what string, want func(api.State) bool) api.State {
	r.t.Helper()
	var s api.State
	if !testwait.Holds(testwait.Bounded(r.t, 25*time.Second, 5*time.Second), 50*time.Millisecond, func() bool { s = r.d.state(); return want(s) }) {
		r.t.Fatalf("waited for %s: %s, active %v, waiting %v, blocked %v", what, rankStateText(s), s.Admission.Active, s.Admission.Waiting, s.Admission.Blocked)
	}
	r.board.note("%s: active %v, waiting %v, %s", what, s.Admission.Active, s.Admission.Waiting, rankStateText(s))
	return s
}

func rankStateText(s api.State) string {
	if s.Admission.Rank == nil {
		return "no rank object"
	}
	rank := s.Admission.Rank
	return fmt.Sprintf("setting %q order %v readAt %v unread %+v", rank.Setting, rank.Order, rank.ReadAt, rank.Unread)
}

func rankCurrent(s api.State, setting string, order ...string) bool {
	rank := s.Admission.Rank
	return rank != nil && string(rank.Setting) == setting && rank.ReadAt != nil && rank.Unread == nil && slices.Equal(rank.Order, order)
}

func (r *rankProject) line(setting string, issues ...scratchIssue) api.State {
	var keys []string
	for _, issue := range issues {
		keys = append(keys, issue.Key)
	}
	return r.wait("current rank line "+fmt.Sprint(keys), func(s api.State) bool { return rankCurrent(s, setting, keys...) })
}

func (r *rankProject) slot(winner scratchIssue, other ...string) api.State {
	want := append(append([]string{}, other...), winner.Key)
	slices.Sort(want)
	return r.wait("slot for "+winner.Key, func(s api.State) bool { return slices.Equal(holders(s), want) })
}

func (r *rankProject) putHolder(title string) scratchIssue {
	issue := r.file(title, 2, nil)
	r.todo(issue)
	r.newWinner(issue)
	return issue
}

func (r *rankProject) free(holder scratchIssue, status string) {
	r.setStatus(holder.Key, status)
	r.board.note("freed %s's slot by moving it to %s in Dispatch", holder.Key, status)
}

func (r *rankProject) newWinner(issue scratchIssue, other ...string) {
	r.slot(issue, other...)
	awaitDispatchStatus(r.t, r.baseURL, issue.Key, "in_progress")
	r.board.note("Dispatch shows %s in_progress", issue.Key)
}

// seedTree leaves a live root with its architect due a launch, as admission_issues_live_test.go does.
func (r *rankProject) seedTree(issue scratchIssue, at phase.Phase) {
	t := r.t
	t.Helper()
	status := "in_progress"
	if at == phase.Accepting {
		status = "needs_review"
	}
	shown := r.setStatus(issue.Key, status)
	var dispatchRow struct {
		Rank     string `json:"rank"`
		Priority *int   `json:"priority"`
	}
	dispatchCall(t, r.baseURL, http.MethodGet, "/api/v1/issues/"+issue.Key, nil, &dispatchRow)
	priority, _ := record.DispatchPriority(dispatchRow.Priority)
	if at == phase.Admitted {
		r.approve(issue.PrimaryArtifactID)
	}
	st, err := store.Open(t.Context(), r.cfg.PostgresDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if _, err := st.Migrate(t.Context()); err != nil {
		t.Fatalf("migrate the daemon store before seeding: %v", err)
	}
	p, err := claim.ProjectToken(r.cfg.Project)
	if err != nil {
		t.Fatal(err)
	}
	records := record.NewStore()
	ctx := t.Context()
	if err := store.Transact(ctx, st.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		if err := records.PutIssue(ctx, tx, record.Issue{Key: issue.Key, Tree: issue.Key, Project: r.cfg.Project, Title: issue.Key, Repo: liveRepo, GitHubRepo: liveRepo, DefaultBranch: "main", Phase: at, Generation: 1, Status: status, DispatchStatus: status, Rank: dispatchRow.Rank, Priority: priority, LastDispatchSeq: shown.LastSeq, HandedOver: true}); err != nil {
			return err
		}
		if at == phase.Admitted {
			approved := 1
			return records.PutGate(ctx, tx, record.DesignGate{
				Issue: issue.Key, ArtifactID: issue.PrimaryArtifactID,
				LatestVersion: 1, ApprovedVersion: &approved, EverOpened: true,
			})
		}
		if at != phase.Accepting {
			return nil
		}
		_, suffix, _ := strings.Cut(issue.Key, "-")
		number, err := strconv.Atoi(suffix)
		if err != nil {
			return err
		}
		if err := records.PutPullRequest(ctx, tx, record.PullRequest{State: record.PullRequestOpen, Issue: issue.Key, Repo: liveRepo, Number: number, Branch: "legion/" + issue.Key, HeadSHA: admissionIssuesHead, CheckedHead: admissionIssuesHead, CheckRuns: []record.AttemptRun{{Name: admissionIssuesCheck, ID: 1}}}); err != nil {
			return err
		}
		if err := records.PutPhase(ctx, tx, record.PhaseRow{Issue: issue.Key, Role: claim.RoleImplementer, Claim: "seeded-implementer", HandoffCommit: "implement-1"}); err != nil {
			return err
		}
		return records.PutPhase(ctx, tx, record.PhaseRow{Issue: issue.Key, Role: claim.RoleReviewer, Claim: "seeded-reviewer", HandoffRecord: "review-1", HandoffVersion: 1, Summary: "reviewed", Decision: &record.ReviewDecision{State: "approved", Head: admissionIssuesHead}})
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.OpenTreeLifecycle(ctx, p, issue.Key, treelifecycle.AuthorityWorkflow); err != nil {
		t.Fatal(err)
	}
	token := r.architectToken(issue.Key)
	if _, err := st.AdmitClaim(ctx, supervise.Claim{Token: token, Project: p, Tree: issue.Key, Issue: issue.Key, Role: claim.RoleArchitect, Generation: 1, State: supervise.StateLaunching, BootTokenHash: supervise.HashBootToken("interrupted-" + randomSuffix(t))}); err != nil {
		t.Fatal(err)
	}
	writePrompt(t, r.cfg, token)
	r.board.note("seeded %s at %s through the daemon's store, with no slot", issue.Key, at)
}

func (r *rankProject) launch(key string, role claim.Role) (string, string) {
	token := r.roleToken(key, role)
	r.wait("launch of "+string(token), func(api.State) bool {
		return r.launches(string(token)) > 0
	})
	launch := lastLaunch(r.t, r.rt, token)
	// Registration checks that the worker shim reached the daemon with this launch's boot token.
	dialShim(r.t, "unix://"+filepath.Join(r.cfg.StateDir, streamSocket), launch.BootToken)
	session, secret := registerLaunch(r.t, r.d, launch)
	status, body := r.d.request(http.MethodPost, "/legion/v1/claims/ready", claim.ReadyRequest{ClaimToken: token, SessionID: session, Secret: secret, Generation: launch.Generation}, false)
	if status != http.StatusNoContent {
		r.t.Fatalf("ready %s: %d %s", token, status, body)
	}
	return session, secret
}

func (r *rankProject) sendBack(issue scratchIssue) {
	r.wait(issue.Key+" at accepting without a slot", func(s api.State) bool {
		return s.Issues[issue.Key].Phase == phase.Accepting && s.Issues[issue.Key].Slot == nil
	})
	session, secret := r.launch(issue.Key, claim.RoleArchitect)
	grant := sessionGrants(r.t, r.d, session, secret, issue.Key)
	code, body := r.d.request(http.MethodPost, "/legion/v1/phase/backward", api.PhaseBackwardRequest{GrantID: grant(), Issue: issue.Key, To: phase.Implementing, Reason: "Acceptance asks for one more change"}, false)
	if code != http.StatusOK {
		r.t.Fatalf("return %s: %d %s", issue.Key, code, body)
	}
	r.wait(issue.Key+" returned to implementing without a slot", func(s api.State) bool {
		issue := s.Issues[issue.Key]
		return issue.Phase == phase.Implementing && issue.Slot == nil && issue.WaitingLine != nil && issue.WaitingLine.Kind == "returning"
	})
	r.board.note("architect's backward request for %s answered 200; waitingLine.kind=returning", issue.Key)
}

func (r *rankProject) returnedWinner(issue scratchIssue) {
	r.slot(issue)
	r.workerTask(issue, claim.RoleImplementer, phase.Implementing)
}

func (r *rankProject) workerTask(issue scratchIssue, role claim.Role, at phase.Phase) {
	session, _ := r.launch(issue.Key, role)
	r.wait(fmt.Sprintf("%s's ready %s has its %s task", issue.Key, role, at), func(s api.State) bool {
		worker := s.Issues[issue.Key].Workers[role].Claim
		return worker.Session == session && worker.PendingTask != nil && worker.PendingTask.Phase == at
	})
}

func (p *deliveryRankProof) orderCase(setting string, rPriority, nPriority int, returnWins bool) {
	r := p.board().project("A", setting, 1)
	returned := r.file("Returning implementation", rPriority, nil)
	r.seedTree(returned, phase.Accepting)
	r.boot()
	holder := r.putHolder("Slot owner")
	newRoot := r.file("New start", nPriority, nil)
	r.before(newRoot.Key, returned.Key)
	r.todo(newRoot)
	r.sendBack(returned)
	r.wait("both the returned issue and the new root waiting", func(s api.State) bool {
		return slices.Contains(s.Admission.Waiting, returned.Key) && slices.Contains(s.Admission.Waiting, newRoot.Key)
	})
	r.free(holder, "backlog")
	if returnWins {
		r.returnedWinner(returned)
	} else {
		r.newWinner(newRoot)
	}
}

func (p *deliveryRankProof) oldestReturn(setting string) {
	r := p.board().project("A", setting, 1)
	older := r.file("First return", 2, nil)
	newer := r.file("Second return", 2, nil)
	r.before(newer.Key, older.Key)
	r.seedTree(older, phase.Accepting)
	r.seedTree(newer, phase.Accepting)
	r.boot()
	holder := r.putHolder("Slot custodian")
	r.sendBack(older)
	r.sendBack(newer)
	r.free(holder, "backlog")
	r.returnedWinner(older)
}

func (p *deliveryRankProof) orderHolders(setting string) {
	board := p.board()
	r := board.project("A", setting, 2)
	proxy := newRankProxy(p.t, board.server.base, nil)
	r.cfg.DispatchURL = proxy.url
	r.boot()
	h := r.putHolder("H: prerequisite holding a slot")
	g := r.file("G: independent holder", 2, nil)
	r.before(h.Key, g.Key)
	r.todo(g)
	r.newWinner(g, h.Key)

	z := r.file("Z: P0 blocked by H", 0, map[string]any{"blocked_by": []string{h.Key}})
	w := r.file("W: first issue waiting for a slot", 1, nil)
	r.before(w.Key, h.Key)
	r.before(z.Key, w.Key)
	r.todo(z, w)
	r.line(setting, z, w)
	cli := p.checkHolderSlots(r, w.Key, 1, h.Key, g.Key)
	if !slices.Equal(blockedBy(cli, z.Key), []string{h.Key}) {
		p.t.Fatalf("Z (%s) does not wait on H (%s): %v", z.Key, h.Key, cli.Admission.Blocked)
	}
	// Dispatch assigns rank strings, so assert the relative board places 30 < 50 < 60 < 90.
	zRank, wRank, hRank, gRank := cli.Issues[z.Key].Rank, cli.Issues[w.Key].Rank, cli.Issues[h.Key].Rank, cli.Issues[g.Key].Rank
	if zRank == "" || !(zRank < wRank && wRank < hRank && hRank < gRank) {
		p.t.Fatalf("board order is not Z < W < H < G: %q, %q, %q, %q", zRank, wRank, hRank, gRank)
	}
	decision := p.rankAt(proxy, *cli.Admission.Rank.ReadAt)
	if decision.First != w.Key || !belowFirst(decision, g.Key) || belowFirst(decision, h.Key) {
		p.t.Fatalf("Dispatch answers first %q and holders %+v, want first W (%s), G (%s) below it and H (%s) not",
			decision.First, decision.Holders, w.Key, g.Key, h.Key)
	}
	p.note("Dispatch's answer at %s names %s first, %s below it, and %s not below it", decision.ReadAt, w.Key, g.Key, h.Key)
}

// belowFirst says whether Dispatch's decision puts holder below its first waiting key.
func belowFirst(decision record.RankDecision, holder string) bool {
	i := slices.IndexFunc(decision.Holders, func(h record.RankHolder) bool { return h.Issue == holder })
	return i >= 0 && decision.Holders[i].BelowFirst
}

// checkHolderSlots checks the CLI's summary and the individual slots it reports in JSON.
// JSON identifies the holders and the waiter, but does not say which holders it counted below.
func (p *deliveryRankProof) checkHolderSlots(r *rankProject, first string, below int, holding ...string) api.State {
	p.t.Helper()
	url := "LEGION_DAEMON_URL=" + r.d.base
	out := rankRun(p.t, p.root, "env", url, p.legion, "state", "--json")
	var state api.State
	if err := json.Unmarshal([]byte(out), &state); err != nil {
		p.t.Fatalf("legion state --json: %v", err)
	}
	slots := state.Admission.Slots
	want := record.BelowFirstWaiting{Count: below, First: first}
	if slots == nil || slots.BelowFirstWaiting == nil || *slots.BelowFirstWaiting != want || slots.P0 != 0 ||
		slots.Cap != len(holding) || slots.InUse != len(holding) {
		p.t.Fatalf("legion state --json slots = %+v, want %+v and %d of %d in use (0 P0)", slots, want, len(holding), len(holding))
	}
	if got := holders(state); !slices.Equal(got, slices.Sorted(slices.Values(holding))) {
		p.t.Fatalf("legion state --json active = %v, want %v", got, holding)
	}
	for _, key := range holding {
		if slot := state.Issues[key].Slot; slot == nil || slot.State == "" {
			p.t.Fatalf("legion state --json: %s has no slot entry with a state: %+v", key, slot)
		}
	}
	if issue := state.Issues[first]; issue.Slot != nil || issue.WaitingLine == nil ||
		!strings.Contains(issue.WaitingLine.Reason, "in Dispatch's delivery rank") {
		p.t.Fatalf("legion state --json: %s's slot = %+v and waiting line = %+v, want a slotless start in Dispatch's delivery rank", first, issue.Slot, issue.WaitingLine)
	}
	reason := fmt.Sprintf("%d holders rank below %s, which waits for a slot.", below, first)
	if below == 1 {
		reason = fmt.Sprintf("1 holder ranks below %s, which waits for a slot.", first)
	}
	text := rankRun(p.t, p.root, "env", url, p.legion, "state")
	prefix := fmt.Sprintf("slots: %d of %d in use (0 P0): ", len(holding), len(holding))
	for line := range strings.SplitSeq(text, "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, prefix) && strings.HasSuffix(line, reason) && line == slots.Line {
			p.note("legion state: %s", line)
			p.note("legion state --json: %s: %q", first, state.Issues[first].WaitingLine.Reason)
			return state
		}
	}
	p.t.Fatalf("legion state did not print the JSON slots line with prefix %q and reason %q:\n%s", prefix, reason, text)
	return api.State{}
}

// checkUncountedSlots checks that with no current decision the slots line of `legion state` gives
// no count of holders below a first waiter and says that the count waits for Dispatch's decision,
// and that `legion state --json` names no first waiter.
func (p *deliveryRankProof) checkUncountedSlots(r *rankProject) {
	p.t.Helper()
	url := "LEGION_DAEMON_URL=" + r.d.base
	var state api.State
	if err := json.Unmarshal([]byte(rankRun(p.t, p.root, "env", url, p.legion, "state", "--json")), &state); err != nil {
		p.t.Fatalf("legion state --json: %v", err)
	}
	slots := state.Admission.Slots
	if slots == nil || slots.BelowFirstWaiting != nil {
		p.t.Fatalf("legion state --json slots = %+v, want no first waiter and no count without a current decision", slots)
	}
	const waits = "The count of holders below the first waiting issue waits for Dispatch's delivery rank decision."
	text := rankRun(p.t, p.root, "env", url, p.legion, "state")
	for line := range strings.SplitSeq(text, "\n") {
		if line = strings.TrimSpace(line); !strings.HasPrefix(line, "slots: ") {
			continue
		}
		if line != slots.Line || !strings.HasSuffix(line, ". "+waits) || strings.Contains(line, "which waits for a slot") {
			p.t.Fatalf("legion state slots line = %q, want the JSON line %q, with no count and ending %q", line, slots.Line, waits)
		}
		p.note("legion state: %s", line)
		return
	}
	p.t.Fatalf("legion state printed no slots line:\n%s", text)
}

func (p *deliveryRankProof) ownPlace(setting string) {
	r := p.board().project("A", setting, 1)
	parent := r.file("Parent tree", 2, nil)
	child := r.file("Released child", 2, map[string]any{"parent": parent.Key})
	r.setStatus(child.Key, "backlog")
	r.seedTree(parent, phase.Admitted)
	r.boot()
	holder := r.putHolder("Filling capacity")
	other := r.file("Middle root", 2, nil)
	r.before(other.Key, child.Key)
	session, secret := r.launch(parent.Key, claim.RoleArchitect)
	grant := sessionGrants(r.t, r.d, session, secret, parent.Key)
	code, body := r.d.request(http.MethodPost, "/legion/v1/waves/release", api.WaveReleaseRequest{GrantID: grant(), Issues: []string{child.Key}}, false)
	if code != http.StatusOK {
		r.t.Fatalf("release %s: %d %s", child.Key, code, body)
	}
	p.note("architect of %s released %s: HTTP %d", parent.Key, child.Key, code)
	r.todo(other)
	r.wait("both starts waiting", func(s api.State) bool {
		return slices.Contains(s.Admission.Waiting, child.Key) && slices.Contains(s.Admission.Waiting, other.Key)
	})
	r.free(holder, "backlog")
	state := r.slot(other)
	awaitDispatchStatus(r.t, r.baseURL, other.Key, "in_progress")
	if !slices.Contains(state.Admission.Waiting, child.Key) {
		r.t.Fatalf("%s did not stay in the line", child.Key)
	}
}

func (p *deliveryRankProof) chain(setting string) {
	r := p.board().project("A", setting, 1)
	r.boot()
	holder := r.putHolder("Occupant")
	c := r.file("Last prerequisite", 2, nil)
	b := r.file("Middle dependency", 2, map[string]any{"blocked_by": []string{c.Key}})
	d := r.file("High-ranked dependent", 2, map[string]any{"blocked_by": []string{b.Key}})
	x := r.file("Independent contender", 2, nil)
	r.before(b.Key, c.Key)
	r.before(d.Key, b.Key)
	r.before(x.Key, b.Key)
	r.todo(d, b, c, x)
	r.wait("chain and independent root waiting", func(s api.State) bool {
		return slices.Equal(blockedBy(s, d.Key), []string{b.Key}) && slices.Equal(blockedBy(s, b.Key), []string{c.Key}) && slices.Contains(s.Admission.Waiting, c.Key) && slices.Contains(s.Admission.Waiting, x.Key)
	})
	r.free(holder, "backlog")
	r.newWinner(c)
	s := r.d.state()
	if !slices.Equal(blockedBy(s, b.Key), []string{c.Key}) || !slices.Equal(blockedBy(s, d.Key), []string{b.Key}) {
		p.t.Fatalf("prerequisites did not hold B and D: %v", s.Admission.Blocked)
	}
	r.free(c, "done")
	r.newWinner(b)
	r.free(b, "done")
	r.newWinner(d)
}

func (p *deliveryRankProof) p0() {
	r := p.board().project("A", rankPriority, 1)
	r.boot()
	holder := r.putHolder("Ordinary slot owner")
	b := r.file("Borrowing prerequisite", 2, nil)
	q := r.file("Priority lender", 0, map[string]any{"blocked_by": []string{b.Key}})
	q2 := r.file("Urgent unblocked", 0, nil)
	r.before(q.Key, b.Key)
	r.before(q2.Key, b.Key)
	r.todo(q, b, q2)
	r.newWinner(q2, holder.Key)
	s := r.wait("borrowed P0 band without a slot", func(s api.State) bool {
		line := s.Issues[b.Key].WaitingLine
		return line != nil && line.Priority != nil && record.Priority(*line.Priority) == record.P0 && s.Issues[b.Key].Slot == nil
	})
	p.note("%s waitingLine: %+v", b.Key, s.Issues[b.Key].WaitingLine)
	r.free(holder, "backlog")
	r.newWinner(b, q2.Key)
}
