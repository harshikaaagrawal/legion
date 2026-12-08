package cancel_test

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/sjawhar/envoy/internal/dispatch/mergewindow/cancel"
	"github.com/sjawhar/envoy/internal/testwait"
)

// A different event may leave an unknown attempt after this event read its call
// rows but before it records an attempt. Reconcile that current unknown result
// before repeating the POST, even when a lagging list still says in_progress.
func TestConcurrentEventReconcilesANewUnknownAttemptBeforeRepeating(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	a := groupRun(4101, 7, 1, 4101, ago(10))
	b := groupRun(4102, 7, 2, 4102, ago(8))
	c := groupRun(4103, 7, 3, 4103, ago(5))
	a.ReadStatus = "completed"
	r.gh.add(a, b, c)
	r.record(startedOf("guid-c", c))

	late := r.worker("late", r.db.Pool)
	held, release := make(chan struct{}, 1), make(chan struct{})
	var releaseOnce sync.Once
	unhold := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(unhold)
	var mints atomic.Int32
	r.gh.change(func(f *fakeGitHub) {
		f.hold = func(req request) bool {
			if req.Worker == "late" && req.Kind == "mint" && mints.Add(1) == 2 {
				held <- struct{}{}
				select {
				case <-release:
				case <-f.closing:
				}
			}
			return false
		}
	})
	ctx, stop := context.WithCancel(t.Context())
	t.Cleanup(stop)
	done := make(chan struct{})
	go func() {
		defer close(done)
		late.Pass(ctx)
	}()
	testwait.Receive(t, "late's write-token mint after its call-row read", held)

	r.record(startedOf("guid-b", b))
	r.stopMidRequest(r.worker("other", r.otherPool()), "other", func(req request) bool {
		return req.Kind == "cancel" && req.Run == a.ID
	})
	if rows := calls(t, r.db.Pool, a.ID); len(rows) != 1 || rows[0].State != cancel.CallUnknown {
		t.Fatalf("other event's call is %+v, want an unknown result before late resumes", rows)
	}
	unhold()
	testwait.Receive(t, "late's pass after another event left an unknown result", done)

	if reads := r.runReads("late"); !slices.Contains(reads, a.ID) {
		t.Errorf("late read runs %v, want run %d read before judging its newly unknown result", reads, a.ID)
	}
	for _, req := range r.gh.of("cancel") {
		if req.Worker == "late" && req.Run == a.ID {
			t.Errorf("late repeated the force-cancel of completed run %d without reconciling the unknown result: %s", a.ID, req)
		}
	}
}
