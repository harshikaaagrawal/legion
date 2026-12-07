package mergewindow_test

import (
	"context"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow/mergewindowtest"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/logtest"
)

// A pass-state read failure keeps the snapshot's give-way deadline, so recovery before the
// bound lets the next pass post the give-way there. Negative control: replacing that deadline
// with the minute retry schedules the next pass 58 seconds after the bound.
func TestEvaluatorGivesWayAtTheBoundAfterAPassStateReadFails(t *testing.T) {
	t.Parallel()
	requireDatabaseInCI(t)
	g := newGapWindow(t, mergewindow.GitHubReadBound-3*time.Second)
	h := g.h
	h.Pass()
	requireHeads(t, "failure before the read gap bound", g.w, g.held+" failure")
	h.Clock.Advance(time.Second)
	var logged logtest.Buffer
	h.Evaluator.Log = slog.New(slog.NewJSONHandler(&logged, nil))
	publicationSQL(t, h, `alter table merge_window_passes rename to reviewer_pass_rows;
		create function reviewer_unread_pass() returns text language plpgsql volatile as $$
		begin raise exception 'reviewer injected pass-state read failure'; end $$;
		create view merge_window_passes as
		select repo, reviewer_unread_pass() as completed, pending, retry_at, failures,
		       watched_at, mint_retry_at, mint_give_way_since
		from reviewer_pass_rows`)
	next := h.Pass()
	publicationSQL(t, h, `drop view merge_window_passes;
		drop function reviewer_unread_pass();
		alter table reviewer_pass_rows rename to merge_window_passes`)
	if !strings.Contains(logged.String(), "reviewer injected pass-state read failure") {
		t.Fatalf("the pass did not reach the injected pass-state read failure:\n%s", logged.String())
	}
	requireHeads(t, "the pass whose pass-state read failed", g.w)
	if next.After(g.bound) {
		t.Fatalf("recovered Postgres before bound, but next pass is %s after give-way bound %s", next.Format(time.RFC3339Nano), g.bound.Format(time.RFC3339Nano))
	}
	h.Clock.Set(g.bound)
	h.Pass()
	g.w.require(t, "the recovered pass at the bound", create(g.held, "success", gaveWayPrefix+"GitHub not read since "+g.read.Format(time.RFC3339)))
}

// A read of published runs under a queue cap keeps the snapshot's give-way deadline even
// when PostgreSQL refuses it. Negative control: replacing that deadline with the minute retry
// schedules the next pass 58 seconds after the bound, although the read has recovered.
func TestEvaluatorGivesWayAtTheBoundAfterAPublishedReadFails(t *testing.T) {
	t.Parallel()
	requireDatabaseInCI(t)
	g := newGapWindow(t, mergewindow.GitHubReadBound-3*time.Second)
	h := g.h
	h.Evaluator.QueueCaps = mergewindow.QueueCaps{mergewindowtest.Repo: 1}
	h.Pass()
	requireHeads(t, "failure before the read gap bound", g.w, g.held+" failure")
	g.prs[0].Unread = []string{mergewindow.UnreadQueue}
	release := refuseVerdictReads(t, h, mergewindowtest.Repo)
	var logged logtest.Buffer
	h.Evaluator.Log = slog.New(slog.NewJSONHandler(&logged, nil))
	h.Clock.Advance(time.Second)
	next := h.Pass()
	release()
	if !strings.Contains(logged.String(), "read the runs published at heads whose queue move waits") {
		t.Fatalf("the pass did not reach the injected published-run read failure:\n%s", logged.String())
	}
	requireHeads(t, "the pass whose published-run read failed", g.w)
	if next.After(g.bound) {
		t.Fatalf("recovered Postgres before bound, but next pass is %s after give-way bound %s", next.Format(time.RFC3339Nano), g.bound.Format(time.RFC3339Nano))
	}
	h.Clock.Set(g.bound)
	h.Pass()
	g.w.require(t, "the recovered pass at the bound", create(g.held, "success", gaveWayPrefix+"GitHub not read since "+g.read.Format(time.RFC3339)))
}

// A pass counts both the success withheld for a held sibling without a check token and the
// failure stopped by the installation's hourly cap. Negative control: assigning the remaining
// posts to deferred at the cap overwrites the withheld success and logs one instead of two.
func TestEvaluatorPostOrderCountsWithheldSuccessesAndCappedFailuresAsDeferred(t *testing.T) {
	t.Parallel()
	requireDatabaseInCI(t)
	h := mergewindowtest.NewHarness(t, storetest.Open(t))
	h.Clock = clocktest.New(time.Now().UTC().Truncate(time.Second))
	h.Evaluator.Clock = h.Clock
	w := &writes{h: h}
	base := h.Origin.SHA("main")
	held, free, failure := strings.Repeat("a", 40), strings.Repeat("b", 40), strings.Repeat("c", 40)
	prs := map[string][]mergewindow.PullRequest{
		"o/r": {pull(1, mergewindow.DeliveryRank{}, atHead(held), failedChecks)},
	}
	h.Evaluator.Repos = []string{"o/r", "o/q"}
	h.Evaluator.Load = func(_ context.Context, repo string, _ time.Time) (mergewindow.Snapshot, error) {
		return mergewindow.Snapshot{Repo: repo, DefaultBranch: "main", BaseSHA: base,
			RequiredChecks: []string{"ci-ok"}, PullRequests: prs[repo]}, nil
	}
	h.GitHub.RefuseCheckMints("o/r", http.StatusBadGateway, 1)
	h.Pass()
	requireHeads(t, "the pass that could not mint o/r's check token", w)
	prs["o/q"] = []mergewindow.PullRequest{
		pull(1, issueRank(1, "ACME", "A"), atHead(free), failedChecks),
		pull(2, mergewindow.DeliveryRank{}, atHead(failure), failedChecks),
	}
	if _, err := h.Store.Pool.Exec(t.Context(), `insert into merge_window_post_attempts (installation, attempted_at)
		select 'installation:1', $1 from generate_series(1, $2)`, h.Clock.Now().Add(-30*time.Minute), mergewindow.PostsPerHour); err != nil {
		t.Fatalf("spend the installation's hourly posts: %v", err)
	}
	var logged logtest.Buffer
	h.Evaluator.Log = slog.New(slog.NewJSONHandler(&logged, nil))
	h.Clock.Advance(time.Second)
	h.Pass()
	requireHeads(t, "the pass withholding o/q's success and capping its failure", w)
	if got := h.GitHub.CheckMints("o/r"); got != 1 {
		t.Fatalf("the held repository made %d check-token mints, want only its first refused mint", got)
	}
	passes := 0
	for _, record := range logtest.JSONLines(t, logged.String()) {
		if record["msg"] != "dispatch: merge window pass" || record["repository"] != "o/q" {
			continue
		}
		passes++
		if record["deferred"] != float64(2) {
			t.Fatalf("o/q's pass logged deferred=%v, want 2: one withheld success and one capped failure:\n%s", record["deferred"], logged.String())
		}
	}
	if passes != 1 {
		t.Fatalf("logged %d pass lines for o/q, want one:\n%s", passes, logged.String())
	}
}
