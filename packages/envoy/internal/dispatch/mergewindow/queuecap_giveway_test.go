package mergewindow_test

import (
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/mergewindow"
)

// The window gives way past GitHubReadBound before any rule that holds a head is read, the queue
// cap's among them: with the queue at its cap, a ready pull request that waited for a place gets
// the give-way success in the read gap, and no head waits for the cap there, whether the queue's
// own read is fresh or not. The queued pull requests stay queued. When the reads come back, every
// head is judged again: the ready pull request waits for the cap while the queue is at it, takes
// the one free place a larger cap leaves, and no queued entry leaves.
// Negative control: judging the head after the reads come back as in the gap frees a new entry
// while the queue is at its cap, and the test fails.
func TestWindowGivesWayUnderAQueueCap(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	stale, fresh, read := now.Add(-16*time.Minute), now.Add(-time.Minute), now.Add(-time.Hour)
	const why = "GitHub not read since 2026-11-29T11:44:00Z"
	// #1, #2 and #3 are in the merge queue, and #10, ready, is the new entry.
	build := func(readAt time.Time, limit int, queueUnread string) mergewindow.Snapshot {
		s := snapshotOf(readAt, now, linked(1, "ACME-2", &read, queued), linked(2, "ACME-2", &read, queued),
			linked(3, "ACME-2", &read, queued), linked(10, "ACME-1", &read))
		s.QueueCap, s.Queue, s.QueueUnread = limit, inQueue(1, 2, 3), queueUnread
		return s
	}
	requireQueued := func(t *testing.T, verdicts []mergewindow.HeadVerdict) {
		t.Helper()
		for n := 1; n <= 3; n++ {
			requireKind(t, verdicts, n, mergewindow.Queued, queuedTitle(n))
		}
	}
	requireGaveWay := func(t *testing.T, verdicts []mergewindow.HeadVerdict) {
		t.Helper()
		head, v := verdictOf(t, verdicts, 10)
		if head.Conclusion != "success" || head.Title != gaveWayPrefix+why || v.Kind != mergewindow.GivesWay {
			t.Fatalf("#10 = kind %d, head %s %q; want the give-way success %q", v.Kind, head.Conclusion, head.Title, gaveWayPrefix+why)
		}
		for _, h := range verdicts {
			for _, v := range h.PullRequests {
				if v.Kind == mergewindow.WaitsForCap || v.Kind == mergewindow.WaitsForLayer {
					t.Fatalf("#%d waits for the queue cap in the read gap: %+v", v.Number, v)
				}
			}
		}
	}
	t.Run("in the read gap, no head waits for the cap, and the queue is untouched", func(t *testing.T) {
		for _, queueUnread := range []string{"", "the merge queue of acme/widgets"} {
			verdicts := evaluate(build(stale, 3, queueUnread)).Heads
			requireGaveWay(t, verdicts)
			requireQueued(t, verdicts)
		}
	})
	t.Run("when the reads come back, a new entry waits while the queue is at its cap", func(t *testing.T) {
		verdicts := evaluate(build(fresh, 3, "")).Heads
		requireWait(t, verdicts, 10, 3, 3, 0)
		requireQueued(t, verdicts)
	})
	t.Run("when the reads come back, a new entry takes the one place a larger cap leaves", func(t *testing.T) {
		verdicts := evaluate(build(fresh, 4, "")).Heads
		requireKind(t, verdicts, 10, mergewindow.Free, freeTitle(10))
		requireQueued(t, verdicts)
	})
}
