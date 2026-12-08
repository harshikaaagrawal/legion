package daemon

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/store"
	"github.com/sjawhar/legion/daemon/internal/store/migrations"
	"github.com/sjawhar/legion/daemon/internal/workflow"
)

// signOffWakeMigration is the store migration whose backfill reads the sign-offs an earlier
// release made.
const signOffWakeMigration = 20261206053940

// errMoveRolledBack is what rollsBack answers, which rolls back the fact it is applied beside.
var errMoveRolledBack = errors.New("a later write of the move failed")

// rollsBack is a handler that fails after the engine has applied the fact, so the fact's whole
// transaction rolls back.
type rollsBack struct{}

func (rollsBack) Apply(context.Context, pgx.Tx, intake.Fact) (intake.Result, error) {
	return intake.Result{}, errMoveRolledBack
}

// The backfill of store migration 20261206053940_sign_off_wake reads the sign-offs an earlier
// release made from the daemon's own records, and the engine and the boot act on what it proved.
// Six issues with no plan rows are signed off in their acceptance and moved into the retro; five
// of them then enter merging and are sent back to the retro by their merger. The migration's way
// back then leaves the records as the release before it left them, as a rollback does, and the
// roll forward runs the backfill.
//
//   - The issue that never entered merging stands in a retro its sign-off entered: the sign-off is
//     proved owed, and the merger's start of its move into merging is marked.
//   - One sent back stands in a retro entered back from the merge: the sign-off is proved used, and
//     that start is unmarked, with no line.
//   - The other four stand in a retro whose entry orders nothing against the merge of their
//     generation: the records prove neither. Each start is unmarked, and once its move has
//     committed the engine names it, Warn, with the issue, the generation, the merger's claim, the
//     reason the store holds and the count of such starts since the engine was built. A move
//     whose transaction rolls back names nothing and leaves the sign-off to the next move. A
//     sign-off this release records over one of them makes that one owed: its start is marked and
//     unnamed. One is then done, closed with its flag standing: it owes no merger start.
//
// The boot logs the count of unproved sign-offs at every boot, 0 before the backfill, 3 after it
// at two boots in a row, the done issue's not among them, and 0 once each was taken; neither a
// later move of an issue whose sign-off was taken nor the done issue names anything. Negative
// controls: a backfill that marks every issue past the owner's acceptance marks the used and the
// unproved issues' starts, and one that marks none leaves the owed start unmarked; either fails
// here, and so does a count that reads the done issue's flag.
func TestTheSignOffBackfillMarksOnlyWhatTheRecordsProve(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	r := newSignOffWakeRig(t)
	logged := &syncBuffer{}
	log := slog.New(slog.NewJSONHandler(logged, nil))
	tables, err := r.st.PodRecordsOf("LEGION")
	if err != nil {
		t.Fatal(err)
	}
	engine := workflow.New(r.records, workflow.Config{Project: "LEGION", Repositories: testRepositories, Pods: tables,
		ReviewAppLogin: reviewReadApp, Clock: r.clock.Now}, log)
	boot := func(what string, want float64) {
		t.Helper()
		w := &workflowRuntime{pool: r.pool, records: r.records, engine: engine, dispatchProject: "LEGION", log: log}
		if err := w.openUncountedRuns(ctx); err != nil {
			t.Fatalf("the boot %s: %v", what, err)
		}
		lines := loggedMessages(t, logged.String(), unprovedSignOffsLine)
		if len(lines) == 0 || lines[len(lines)-1]["count"] != want {
			t.Fatalf("the boot %s logged the unproved sign-offs %v; want a last count of %v", what, lines, want)
		}
	}
	named := func() []map[string]any {
		t.Helper()
		return loggedMessages(t, logged.String(), workflow.UnprovedStartLine)
	}
	// intoRetro is the rig's next issue, at its owner's acceptance, signed off into the retro.
	intoRetro := func() string {
		t.Helper()
		key := r.rootIn(phase.Accepting)
		if _, err := r.pool.Exec(ctx, `insert into step_starts (issue, task, kind, place, starts, agent, run, started_at, record)
			values ($1, 'default', 'step', 5, 1, $2, 'open', $3, jsonb_build_object('role', 'acceptance', 'generation', 1))`,
			key, string(mustClaimToken(t, key, claim.RoleArchitect)), r.clock.Now()); err != nil {
			t.Fatalf("open the acceptance of %s: %v", key, err)
		}
		r.signOff(key, engine)
		r.wantPhase(key, phase.Retro, "the owner's sign-off")
		return key
	}
	retroEnds := func(key, id string, handlers ...intake.Handler) (intake.Result, error) {
		return intake.ApplyFact(ctx, r.pool, "api", id, intake.HandoffComplete{Generation: 1, Issue: key, Role: claim.RoleImplementer,
			Claim: mustClaimToken(t, key, claim.RoleImplementer), Summary: "retro done: " + id, Commit: "sha-" + key}, handlers...)
	}
	intoMerging := func(key, id string) record.SuperviseRequest {
		t.Helper()
		if result, err := retroEnds(key, id, engine); err != nil || result.Refusal != nil {
			t.Fatalf("the retro's end %s of %s = %+v, %v; want it applied", id, key, result.Refusal, err)
		}
		r.wantPhase(key, phase.Merging, "the retro's end "+id)
		starts := r.queuedStarts(key, claim.RoleMerger)
		if len(starts) == 0 {
			t.Fatalf("the move of %s into merging queued no merger's start", key)
		}
		decoded, err := record.DecodeOutboxPayload(starts[len(starts)-1])
		start, ok := decoded.(record.SuperviseRequest)
		if err != nil || !ok || start.Phase != phase.Merging {
			t.Fatalf("the newest merger's start of %s is %+v, %v; want one of merging", key, decoded, err)
		}
		return start
	}
	backs := 0
	sentBack := func(key string) {
		t.Helper()
		backs++
		applyFact(t, r.pool, "api", fmt.Sprintf("back-%d", backs), intake.BackwardMove{Issue: key,
			Requester: claim.RoleMerger, To: phase.Retro, Reason: "the retro missed a finding"}, engine)
		r.wantPhase(key, phase.Retro, "the merger's move back")
	}
	unprovedOf := func(key string) string {
		t.Helper()
		var reason string
		if err := r.pool.QueryRow(ctx, `select coalesce(sign_off_unproved, '') from step_starts
			where issue = $1 and kind = 'step' and place = 5`, key).Scan(&reason); err != nil {
			t.Fatalf("read the acceptance of %s: %v", key, err)
		}
		return reason
	}

	boot("before the backfill", 0)
	owed := intoRetro()
	used := intoRetro()
	unproved := []string{intoRetro(), intoRetro(), intoRetro(), intoRetro()}
	for _, key := range append([]string{used}, unproved...) {
		intoMerging(key, "retro-"+key)
		sentBack(key)
	}
	// The retro the merger's move back raised reads as one a held parent's release raised, which
	// orders nothing against the merge of the generation.
	for _, key := range unproved {
		if _, err := r.pool.Exec(ctx, `update phases set entry_from = 'held', entry_moved_back = false
			where issue = $1 and role = 'implementer'`, key); err != nil {
			t.Fatal(err)
		}
	}
	wayBack, err := migrations.WayBack(signOffWakeMigration)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.pool.Exec(ctx, wayBack); err != nil {
		t.Fatalf("the way back: %v", err)
	}
	if applied, err := r.st.Migrate(ctx); err != nil || applied != 1 {
		t.Fatalf("the roll forward applied %d migrations, %v; want the backfill's", applied, err)
	}
	reasons := map[string]string{}
	for _, key := range unproved {
		if reasons[key] = unprovedOf(key); reasons[key] == "" {
			t.Fatalf("the backfill proved %s's sign-off, whose retro orders nothing against its merge; want it unproved", key)
		}
	}
	if got := unprovedOf(used) + unprovedOf(owed); got != "" {
		t.Fatalf("the backfill could not prove the sign-off of %s or %s (%q); want both proved", used, owed, got)
	}
	finished := unproved[3]
	if _, err := r.pool.Exec(ctx, `update issues set phase = 'done', status = 'done' where key = $1`, finished); err != nil {
		t.Fatalf("close %s: %v", finished, err)
	}
	boot("after the backfill", 3)
	boot("again after the backfill", 3)
	if lines := named(); len(lines) != 0 {
		t.Fatalf("the boots named the starts %v; want none named before a move into merging", lines)
	}

	if start := intoMerging(owed, "retro-"+owed); !start.AfterSignOff {
		t.Fatalf("the merger's start after a sign-off the records prove owed = %+v, want afterSignOff", start)
	}
	if start := intoMerging(used, "retro-again-"+used); start.AfterSignOff {
		t.Fatalf("the merger's start after a sign-off the records prove used = %+v, want no afterSignOff", start)
	}
	if lines := named(); len(lines) != 0 {
		t.Fatalf("the moves of proved sign-offs named the starts %v; want none", lines)
	}

	first, rolled, signed := unproved[0], unproved[1], unproved[2]
	if start := intoMerging(first, "retro-again-"+first); start.AfterSignOff {
		t.Fatalf("the merger's start after an unproved sign-off = %+v, want no afterSignOff", start)
	}
	if _, err := retroEnds(rolled, "retro-rolled-back-"+rolled, engine, rollsBack{}); !errors.Is(err, errMoveRolledBack) {
		t.Fatalf("the move of %s whose transaction rolls back = %v, want %v", rolled, err, errMoveRolledBack)
	}
	r.wantPhase(rolled, phase.Retro, "a move into merging that rolled back")
	if got := unprovedOf(rolled); got != reasons[rolled] {
		t.Fatalf("a move into merging that rolled back left %s's sign-off as %q; want it unproved as before", rolled, got)
	}
	if start := intoMerging(rolled, "retro-again-"+rolled); start.AfterSignOff {
		t.Fatalf("the merger's start after an unproved sign-off a rolled-back move left = %+v, want no afterSignOff", start)
	}
	if err := store.Transact(ctx, r.pool, func(ctx context.Context, tx pgx.Tx) error {
		return r.records.MarkSignedOff(ctx, tx, signed, record.StepPlace{Task: "default", Kind: "step", Place: 5}, 1)
	}); err != nil {
		t.Fatalf("record a sign-off of %s: %v", signed, err)
	}
	if start := intoMerging(signed, "retro-again-"+signed); !start.AfterSignOff {
		t.Fatalf("the merger's start after a sign-off recorded over an unproved one = %+v, want afterSignOff", start)
	}

	lines := named()
	if len(lines) != 2 {
		t.Fatalf("the moves named the starts %v; want %s's and %s's, once each", lines, first, rolled)
	}
	for i, key := range []string{first, rolled} {
		line, merger := lines[i], mustClaimToken(t, key, claim.RoleMerger)
		if line["level"] != "WARN" || line["issue"] != key || line["generation"] != float64(1) || line["claim"] != string(merger) ||
			line["reason"] != reasons[key] || line["sinceBoot"] != float64(i+1) {
			t.Errorf("the start of %s was named %v; want a warning naming the issue, generation 1, the claim %s, the reason %q and the count %d",
				key, line, merger, reasons[key], i+1)
		}
	}

	boot("after every unproved sign-off was taken or replaced", 0)
	sentBack(first)
	if start := intoMerging(first, "retro-third-"+first); start.AfterSignOff {
		t.Fatalf("a later merger's start of %s = %+v, want no afterSignOff", first, start)
	}
	if got := named(); !slices.EqualFunc(got, lines, func(a, b map[string]any) bool { return a["issue"] == b["issue"] }) {
		t.Fatalf("a later move into merging named the starts %v; want the two named before alone", got)
	}
}
