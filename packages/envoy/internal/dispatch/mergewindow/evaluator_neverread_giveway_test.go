package mergewindow_test

import (
	"context"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/mergewindow"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow/mergewindowtest"
)

// A repository never read whole takes its give-way moment from its stored watched_at, never from a
// zero time, also when the read of its posted verdicts fails after the snapshot loaded. Here that
// read fails two seconds before the bound and the database recovers: the next pass comes no later
// than just past the bound, never before now, and posts the give-way there. Negative controls: a
// one-minute retry that ignores watched_at answers the next pass 58 seconds past the bound, and a
// moment computed from the zero time answers one in year 1; either fails the test.
func TestEvaluatorGivesWayAtTheBoundAfterAPublishedReadFailsBeforeAnyCompleteRead(t *testing.T) {
	t.Parallel()
	requireDatabaseInCI(t)
	g := newGapWindow(t, 0)
	h := g.h
	h.Evaluator.QueueCaps = mergewindow.QueueCaps{mergewindowtest.Repo: 1}
	base := h.Origin.SHA("main")
	h.Evaluator.Load = func(_ context.Context, repo string, now time.Time) (mergewindow.Snapshot, error) {
		return mergewindow.BuildSnapshot(mergewindow.SnapshotInput{Repo: repo, DefaultBranch: "main", BaseSHA: base,
			RequiredChecks: []string{"ci-ok"}, PullRequests: g.prs}, now), nil
	}
	h.Pass()
	requireHeads(t, "the first pass of a repository never read", g.w, g.held+" failure")
	bound := g.start.Add(mergewindow.GitHubReadBound + time.Nanosecond)
	h.Clock.Set(bound.Add(-2 * time.Second))
	g.prs[0].Unread = []string{mergewindow.UnreadQueue}
	release := refuseVerdictReads(t, h, mergewindowtest.Repo)
	now := h.Clock.Now()
	next := h.Pass()
	release()
	if !next.After(now) {
		t.Fatalf("the pass at %s whose posted-verdict read failed answers its next pass at %s, not after now: a moment from a zero time", now.Format(time.RFC3339Nano), next.Format(time.RFC3339Nano))
	}
	if next.After(bound) {
		t.Fatalf("a repository never read whole: the pass at %s whose posted-verdict read failed answers its next pass at %s, after the give-way bound %s of its stored watched_at", now.Format(time.RFC3339Nano), next.Format(time.RFC3339Nano), bound.Format(time.RFC3339Nano))
	}
	h.Clock.Set(bound)
	h.Pass()
	g.w.require(t, "the recovered pass at the bound", create(g.held, "success", gaveWayPrefix+"GitHub not read since "+g.start.Format(time.RFC3339)))
}
