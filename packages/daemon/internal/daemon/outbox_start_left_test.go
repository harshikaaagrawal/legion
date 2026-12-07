package daemon

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/store"
	"github.com/sjawhar/legion/daemon/internal/supervise"
	"github.com/sjawhar/legion/daemon/internal/testlog"
	"github.com/sjawhar/legion/daemon/internal/testwait"
	"github.com/sjawhar/legion/daemon/internal/workspace"
)

// startLeftLine is the line the outbox writes when the machine refuses to bring a claim back for a
// start whose work the issue has left (supervise.ErrStartLeft).
const startLeftLine = "outbox start serves a phase or a run the issue left before its claim was brought back; it starts no process for it"

// startLeftBound is the real time each wait of the test is given: the outbox's run of the row,
// which hands the claim's machine its request and waits for its decision, and the machine's own
// waits (Machine.Wait, Machine.Claim, which waits for the decision in flight). Each ends in well
// under a second against the test's database, so one that has not ended in this much real time is
// a machine that hung: the test fails there, naming what it waited for, rather than holding the
// test binary to its deadline.
const startLeftBound = 30 * time.Second

// startLeftWithin runs wait on a goroutine of its own and answers what it returned, failing t if
// it has not returned within startLeftBound, or what is left of the binary's deadline less a second
// where that is sooner (testwait.Bounded).
func startLeftWithin[T any](t *testing.T, what string, wait func() T) T {
	t.Helper()
	done := make(chan T, 1)
	go func() { done <- wait() }()
	return testwait.ReceiveWithin(t, testwait.Bounded(t, startLeftBound, time.Second), what, "the claim's machine has not ended its decision", done)
}

// The outbox judges a start on its own read of the issue, which the workflow's move of the issue
// does not wait on, and the machine judges the start's phase and run again under its own lock
// (supervise.StartWork). Here the move commits after the outbox's read and before the machine's
// judge: the judge, wired as the daemon wires it, first moves the issue from implementing to
// testing and then answers as the daemon does, so the machine answers supervise.ErrStartLeft to
// the spawn of a queued claim, the resume by rule of a claim the daemon suspended, and the retry
// of a failed or a retired claim alike. Each start row then ends once, with the outbox's one line
// saying so: the row is not kept to run again, no error is kept on it and no "outbox row failed"
// line is written, no process starts, and the claim is left as it was. The negative control is
// an outbox that hands the machine's refusal back to the row: it keeps the row with the error, to
// run again at its backoff.
func TestAStartRowWhoseClaimTheMachineFindsLeftEndsOnceWithoutARetry(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		claim supervise.Claim
	}{
		{"a spawn of a queued claim", supervise.Claim{State: supervise.StateQueued}},
		{"a resume by rule of a claim the daemon suspended", supervise.Claim{State: supervise.StateSuspended, Generation: 1,
			Session: "ses-implementer", SessionFile: "/tmp/implementer.jsonl", SuspendedBy: supervise.SuspendedByDaemon}},
		{"a retry of a failed claim", supervise.Claim{State: supervise.StateFailed, Generation: 1,
			Session: "ses-implementer", SessionFile: "/tmp/implementer.jsonl",
			Failure: "launch failures ran out", FailureCause: supervise.CauseNeverRegistered, FailedAt: time.Now().UTC()}},
		{"a retry of a retired claim", supervise.Claim{State: supervise.StateRetired, Generation: 1,
			Session: "ses-implementer", SessionFile: "/tmp/implementer.jsonl"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			pool := isolatedOutboxPool(t)
			records := record.NewStore()
			issue := record.Issue{Key: "LEGION-208", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets",
				Project: "LEGION", Tree: "LEGION-208", Title: "Workflow", Phase: phase.Implementing, Generation: 1, Status: "in_progress"}
			putOutboxIssue(t, pool, records, issue)
			openTree(t, pool, "LEGION", issue.Tree)
			holdSlot(t, pool, issue.Key)
			sup, rt := newOutboxSupervisor(t, "legion", t.TempDir())

			// The judge as the daemon wires it, whose first call commits the issue's move to testing
			// before it answers: the move lands after the outbox's read and before the machine's own.
			daemonHolds := (&workflowRuntime{pool: pool, records: records}).phaseHolds
			var mu sync.Mutex
			var judged []supervise.Delivery
			sup.deps.PhaseHolds = func(ctx context.Context, c supervise.Claim, d supervise.Delivery) (bool, error) {
				mu.Lock()
				first := len(judged) == 0
				judged = append(judged, d)
				mu.Unlock()
				if first {
					moved := issue
					moved.Phase = phase.Testing
					if err := store.Transact(context.Background(), pool, func(ctx context.Context, tx pgx.Tx) error {
						return records.PutIssue(ctx, tx, moved)
					}); err != nil {
						return false, err
					}
				}
				return daemonHolds(ctx, c, d)
			}

			token := mustClaimToken(t, issue.Key, claim.RoleImplementer)
			before := tc.claim
			before.Token, before.Project, before.Tree, before.Issue, before.Role = token, "legion", issue.Tree, issue.Key, claim.RoleImplementer
			machine, _, err := sup.Create(ctx, before, "")
			if err != nil {
				t.Fatalf("create the implementer claim %s: %v", before.State, err)
			}

			var logged testlog.Buffer
			runner := &outbox{log: slog.New(slog.NewTextHandler(&logged, nil)), pool: pool, dispatchProject: "LEGION", records: records,
				supervisor: sup, tokens: outboxTokens{}, project: "legion", stateDir: t.TempDir(), now: time.Now,
				provision: func(context.Context, workspace.Request) (workspace.Workspace, error) {
					return workspace.Workspace{Dir: t.TempDir(), Bookmark: "legion/LEGION-208"}, nil
				},
				remove: func(context.Context, workspace.Workspace, sync.Locker) error { return nil },
			}
			enqueueOutbox(t, pool, records, mustOutboxRow(t, issue.Key, record.SuperviseRequest{Op: "start", Tree: issue.Tree,
				Role: claim.RoleImplementer, Generation: issue.Generation, Phase: issue.Phase, Task: "Implement LEGION-208."}, time.Now()))

			if err := startLeftWithin(t, "the outbox's run of the start row", func() error { return runner.RunOnce(ctx) }); err != nil {
				t.Fatalf("run the start row: %v", err)
			}
			startLeftWithin(t, "the end of the implementer machine's decisions", func() struct{} {
				machine.Wait()
				return struct{}{}
			})

			mu.Lock()
			asked := append([]supervise.Delivery(nil), judged...)
			mu.Unlock()
			if len(asked) == 0 || asked[0].Phase != phase.Implementing || asked[0].Generation != issue.Generation {
				t.Fatalf("the machine judged %+v, want the start judged first for implementing on run %d", asked, issue.Generation)
			}
			kept, attempts, lastError := superviseRowsOf(t, pool, issue.Key)
			lines := logged.String()
			if kept != 0 || strings.Count(lines, startLeftLine) != 1 || strings.Contains(lines, "outbox row failed") ||
				strings.Contains(lines, "cyber_policy") {
				t.Fatalf("the start row the machine refused left %d start rows (attempts %d, last error %q), wrote the finish line %d times and a failure line %t; "+
					"want the row ended once with its line, kept for no retry and recorded as no refused retry. Log:\n%s",
					kept, attempts, lastError, strings.Count(lines, startLeftLine), strings.Contains(lines, "outbox row failed"), lines)
			}
			if started := len(rt.CallsOf("Spawn")) + len(rt.CallsOf("Resume")); started != 0 {
				t.Fatalf("the runtime started %d processes for a start the issue left, want none", started)
			}
			got := startLeftWithin(t, "the implementer's claim, read through its machine's lock", machine.Claim)
			if got.State != before.State || got.SuspendedBy != before.SuspendedBy || got.Failure != before.Failure || got.Session != before.Session {
				t.Fatalf("the claim after the refused start = %s by %q, failure %q, session %q; want it as it was: %s by %q, failure %q, session %q",
					got.State, got.SuspendedBy, got.Failure, got.Session, before.State, before.SuspendedBy, before.Failure, before.Session)
			}
		})
	}
}

// superviseRowsOf is how many supervise rows of issue the outbox still holds, and the attempts and
// last error of the newest one where it holds any.
func superviseRowsOf(t *testing.T, pool *store.Pool, issue string) (int, int, string) {
	t.Helper()
	ctx := context.Background()
	var kept int
	if err := pool.QueryRow(ctx, "select count(*) from outbox where issue = $1 and kind = $2", issue, string(record.OutboxKindSupervise)).Scan(&kept); err != nil {
		t.Fatalf("count the supervise rows of %s: %v", issue, err)
	}
	if kept == 0 {
		return 0, 0, ""
	}
	var attempts int
	var lastError *string
	if err := pool.QueryRow(ctx, "select attempts, last_error from outbox where issue = $1 and kind = $2 order by id desc limit 1",
		issue, string(record.OutboxKindSupervise)).Scan(&attempts, &lastError); err != nil {
		t.Fatalf("read the supervise row of %s: %v", issue, err)
	}
	if lastError == nil {
		return kept, attempts, ""
	}
	return kept, attempts, *lastError
}
