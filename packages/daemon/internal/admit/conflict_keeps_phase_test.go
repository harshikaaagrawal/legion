package admit

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/config"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/projection"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/workflow"
)

// A confirmed conflict moves no phase and writes no start, so it changes nothing of what the cap
// counts. The issues in accepting, retro and merging have no live binding and take no slot.
// The issue in testing keeps the slot it already held (record.KeepsSlot). The workflow engine
// reads two CONFLICTING results for the head a minute apart, as it does in production. The base
// requires a check the head has not passed and a current head (rules.Strict) for every issue
// here. Only merging asks for the merge forward, of the merger.
// Testing asks nobody and holds nobody whatever the base's rules: the tester's round goes on in
// the slot it held. In accepting and retro of these default steps the daemon asks nobody either,
// because the conflict waits for merging. The cap has room for every issue here, so a merge
// forward that owed a worker a start would put the issue in the waiting line and the pass would
// grant it a slot. None does. The active set in projection.Project's Admission.Active agrees with
// the slot rows.
func TestAConflictKeepsPhaseAndTakesNoSlot(t *testing.T) {
	t.Parallel()
	pool := migratedPool(t)
	ctx := context.Background()
	engine := workflow.New(record.NewStore(), workflow.Config{Project: testProject, Repositories: testRepositories,
		Steps: config.DesignGateRootIssues.Steps(), Linger: time.Hour, Clock: func() time.Time { return fixedNow }}, nil)
	cases := []struct {
		row    rowRuleCase
		number int
	}{
		{rowRuleCase{key: "LEGION-450", stands: phase.Accepting, status: "needs_review",
			why: "the architect reads the head the step before its acceptance passed (in the default steps, a reviewed head), and the merge forward starts nobody"}, 450},
		{rowRuleCase{key: "LEGION-451", stands: phase.Retro, status: "retro",
			why: "the retro writes no more of the change, and the merge forward starts nobody"}, 451},
		{rowRuleCase{key: "LEGION-452", stands: phase.Merging, status: "retro",
			why: "the merger merges work already reviewed, and the merge forward starts nobody"}, 452},
		{rowRuleCase{key: "LEGION-453", stands: phase.Testing, status: "testing", seeded: true, holds: true,
			why: "a worker is testing the change, and the conflict asks nobody and leaves it the slot it held"}, 453},
	}
	for index, tc := range cases {
		rowRuleRoot(t, pool, tc.row, string(rune('a'+index)))
		inTx(t, pool, func(tx pgx.Tx) {
			if err := record.NewStore().PutPullRequest(ctx, tx, record.PullRequest{State: record.PullRequestOpen, Issue: tc.row.key,
				Repo: "acme/widgets", Number: tc.number, Branch: "legion/" + tc.row.key, HeadSHA: "head", Base: "main", Failing: []string{}}); err != nil {
				t.Fatalf("seed the pull request of %s: %v", tc.row.key, err)
			}
		})
	}
	admission := quiet(t, len(cases)+2)

	for _, tc := range cases {
		for _, after := range []time.Duration{0, time.Minute} {
			read := intake.PullRequestMergeability{Repo: "acme/widgets", Number: tc.number, Base: "main", HeadSHA: "head",
				Mergeable: record.MergeabilityConflicting, MergeState: record.MergeStateDirty, ReadAt: fixedNow.Add(after),
				Rules: &record.BaseRules{Required: []string{"ci"}, Strict: true}}
			if result, err := applyRankedFact(t, ctx, pool, "github", "conflict-"+tc.row.key+"-"+after.String(), read, engine, admission); err != nil || result.Refusal != nil {
				t.Fatalf("apply the conflicting read of %s %s after the first = %+v, %v", tc.row.key, after, result.Refusal, err)
			}
		}
	}
	tick(t, pool, admission, "the pass after the confirmed conflicts")

	var active []string
	inTx(t, pool, func(tx pgx.Tx) {
		state, err := projection.Project(ctx, projection.Inputs{Tx: tx, Store: record.NewStore(), Project: testProject, Cap: admission.cap, Now: fixedNow})
		if err != nil {
			t.Fatalf("project the state: %v", err)
		}
		active = state.Admission.Active
	})
	for _, tc := range cases {
		key := tc.row.key
		if got := issue(t, pool, key).Phase; got != tc.row.stands {
			t.Fatalf("%s is in %s after the confirmed conflict, want it still in %s", key, got, tc.row.stands)
		}
		var pr *record.PullRequest
		inTx(t, pool, func(tx pgx.Tx) {
			var err error
			if pr, err = record.NewStore().PullRequest(ctx, tx, key); err != nil {
				t.Fatalf("read the pull request of %s: %v", key, err)
			}
		})
		if asks, asked := tc.row.stands == phase.Merging, pr.MergeForward; !asks && asked != nil {
			t.Fatalf("the merge forward of %s = %+v, want none asked in %s: only merging asks for the merge forward", key, asked, tc.row.stands)
		} else if asks && (asked == nil || asked.Head != "head" || asked.Phase != phase.Merging || asked.Asked() != claim.RoleMerger ||
			asked.Why != record.ConflictMergeNext) {
			t.Fatalf("the merge forward of %s = %+v, want the merger asked of head in merging, because the merge comes next", key, asked)
		}
		var starts, messages int
		if err := pool.QueryRow(ctx, "select count(*) from outbox where kind = 'supervise' and issue = $1", key).Scan(&starts); err != nil {
			t.Fatalf("count the starts of %s: %v", key, err)
		}
		if starts != 0 {
			t.Fatalf("%s holds %d supervise rows after the confirmed conflict, want none: a conflict starts no phase", key, starts)
		}
		if err := pool.QueryRow(ctx, "select count(*) from outbox where kind = $1 and issue = $2",
			string(record.OutboxKindMergeForward), key).Scan(&messages); err != nil {
			t.Fatalf("count the merge-forward messages of %s: %v", key, err)
		}
		if tc.row.stands != phase.Merging && messages != 0 {
			t.Fatalf("%s holds %d merge-forward messages after the confirmed conflict in %s, want no ask and no hold", key, messages, tc.row.stands)
		}
		if held := holdsSlot(t, pool, key); held != tc.row.holds {
			t.Fatalf("after the pass %s in %s holds a slot = %t, want %t: %s", key, tc.row.stands, held, tc.row.holds, tc.row.why)
		}
		if shown := slices.Contains(active, key); shown != tc.row.holds {
			t.Fatalf("the state's active set %v holds %s = %t, want %t: %s", active, key, shown, tc.row.holds, tc.row.why)
		}
	}
}
