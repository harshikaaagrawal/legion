package cancel_test

import (
	"reflect"
	"testing"

	"github.com/sjawhar/envoy/internal/dispatch/mergewindow/cancel"
)

// Both processes remain alive while a destroyed event waits between its snapshots.
// The other process passes first at the second pass's due time and must take nothing
// from the healthy owner. Count every outgoing request, including JWT installation
// lookups and token mints, across both processes.
func TestDestroyedEventAcrossWorkersHasSingleWorkerRequestBudget(t *testing.T) {
	t.Parallel()
	prepare := func(r *rig) int64 {
		removed := groupRun(3103, 9, 1, 3103, ago(10))
		r.gh.add(removed, replacement(3104, removed, ago(8)))
		r.gh.change(func(f *fakeGitHub) { f.refs[removed.HeadBranch] = gone })
		return r.record(destroyedOf("guid-removed", removed, "dequeued"))
	}

	alone := newRig(t)
	aloneID := prepare(alone)
	alone.drain(alone.worker("alone", alone.db.Pool))
	alone.requirePosts(3103, 3104)
	alone.requireOutcome(aloneID, "guid-removed", cancel.OutcomeCancelled)
	alone.requireEveryRequestLogged()

	r := newRig(t)
	id := prepare(r)
	one := r.worker("one", r.db.Pool)
	two := r.worker("two", r.otherPool())
	next := one.Pass(t.Context())
	if next.IsZero() || !next.After(r.clock.Now()) {
		t.Fatalf("first snapshot returned %v, want a later due time", next)
	}
	r.requirePosts()
	// At the deferred due time the cold second worker passes first, and must claim and send
	// nothing; the owner then works its own event at that same time.
	r.clock.Set(next)
	waiting := due(t, r.db.Pool, next)
	two.Pass(t.Context())
	if after := due(t, r.db.Pool, next); len(waiting) != 1 || !reflect.DeepEqual(after, waiting) {
		t.Fatalf("the second worker's pass at the due time left the events %+v, want them as the owner left them: %+v", after, waiting)
	}
	for _, req := range r.gh.sent() {
		if req.Worker == "two" {
			t.Fatalf("the second worker sent %s while the owner held the event", req)
		}
	}
	r.drain(one)
	r.requirePosts(3103, 3104)
	r.requireOutcome(id, "guid-removed", cancel.OutcomeCancelled)
	r.requireEveryRequestLogged()

	got, want := kinds(r.gh.sent()), kinds(alone.gh.sent())
	t.Logf("combined calls: %v; one worker: %v", got, want)
	for kind, count := range got {
		if count > want[kind] {
			t.Errorf("two live workers sent %d %s requests, want no more than one worker's %d", count, kind, want[kind])
		}
	}
}
