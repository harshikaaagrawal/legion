package delivery

import (
	"sync"
	"sync/atomic"
	"testing"
)

// GitHub's mergeable answer decides whether a ready pull request holds the ones below it. #60
// (LINK-1, P1) and #61 (LINK-2, P2) conflict, both approved on main, so the window holds #61
// behind #60 while #60 is ready. Each complete pass reads #60's mergeable in the fields of its
// reviews (windowPullSelection) and writes it with its other facts, under their fence (writePull):
//
//   - CONFLICTING at #60's head and base makes #60 not ready, so it holds nothing and #61 is free;
//   - UNKNOWN, a null mergeable, or none, while GitHub computes the next answer, leaves the
//     conflict known at that head and base;
//   - a MERGEABLE read an event fenced off writes nothing, so it clears nothing either;
//   - a MERGEABLE read that follows the event clears the conflict, and #60 holds #61 again;
//   - a push no event reached, read at head-60b with UNKNOWN, takes nothing of the conflict at
//     head-60, so #60 holds #61 at its new head;
//   - nor does a retarget: once the head row is repaired back onto main, a conflict GitHub
//     answered while #60 was on release says nothing of #60 on main.
func TestAPullRequestGitHubAnswersConflictingHoldsNothing(t *testing.T) {
	t.Parallel()
	r, fake := newWindowTestReconcile(t, &windowTestCI{present: true})
	ctx := t.Context()
	seedRankedWindowPair(t, ctx, r.pool, 60, 61, "main")
	held := map[string]string{"head-60": windowFree(60), "head-61": "failure Held by #60"}
	free := map[string]string{"head-60": windowFree(60), "head-61": windowFree(61)}
	requireVerdicts(t, "before GitHub answers a conflict", windowVerdicts(t, ctx, r.pool), held)

	// at is GitHub's answer for #60 on base at head, approved there, with mergeable as its
	// mergeable field.
	at := func(base, head string, mergeable any) map[string]any {
		pull := windowTestPullAt(60, base, head)
		pull["mergeable"] = mergeable
		return pull
	}
	// pass runs a complete pass in which the list answers #61 MERGEABLE at its head and high
	// (none where it is nil), and a REST read of #60, which only a repair of its head row makes,
	// answers rest where it is not nil.
	pass := func(step string, high, rest map[string]any) {
		t.Helper()
		low := windowTestPull(61, "main")
		low["mergeable"] = "MERGEABLE"
		fake.mu.Lock()
		fake.pulls = []map[string]any{low}
		if high != nil {
			fake.pulls = append(fake.pulls, high)
		}
		if rest != nil {
			fake.rest[60] = rest
		}
		fake.mu.Unlock()
		if err := r.Pass(ctx); err != nil {
			t.Fatalf("%s: Pass: %v", step, err)
		}
	}

	noMergeable := windowTestPullAt(60, "main", "head-60")
	for _, step := range []struct {
		name string
		high map[string]any
	}{
		{"after GitHub answers #60 CONFLICTING", at("main", "head-60", "CONFLICTING")},
		{"after GitHub answers #60 UNKNOWN at the same head and base", at("main", "head-60", "UNKNOWN")},
		{"after GitHub answers #60's mergeable null", at("main", "head-60", nil)},
		{"after GitHub's answer for #60 holds no mergeable", noMergeable},
	} {
		pass(step.name, step.high, nil)
		requireVerdicts(t, step.name, windowVerdicts(t, ctx, r.pool), free)
	}

	// The list leaves #60 out, so the pass reads it directly, as a retained approval, and an
	// event reaches #60's facts while GitHub answers that read MERGEABLE.
	var fenced atomic.Bool
	fake.mu.Lock()
	fake.direct[60] = at("main", "head-60", "MERGEABLE")
	fake.beforeDirect = sync.OnceFunc(func() {
		if _, err := RecordWindowEnvelope(ctx, r.pool, []string{"acme/widgets"},
			`{"kind":"pr","action":"labeled","repo":"acme/widgets","number":"60","head_sha":"head-60","base_ref":"main","draft":"false","state":"open"}`); err != nil {
			t.Error(err)
		}
		fenced.Store(true)
	})
	fake.mu.Unlock()
	pass("a MERGEABLE read an event fenced off", nil, nil)
	if !fenced.Load() {
		t.Fatal("the pass did not read #60 directly, so no event fenced its read")
	}
	requireVerdicts(t, "after a MERGEABLE read an event fenced off", windowVerdicts(t, ctx, r.pool), free)
	fake.mu.Lock()
	fake.beforeDirect = nil
	delete(fake.direct, 60)
	fake.mu.Unlock()

	pass("MERGEABLE after the event", at("main", "head-60", "MERGEABLE"), nil)
	requireVerdicts(t, "after GitHub answers #60 MERGEABLE", windowVerdicts(t, ctx, r.pool), held)

	pass("CONFLICTING again", at("main", "head-60", "CONFLICTING"), nil)
	requireVerdicts(t, "after GitHub answers #60 CONFLICTING again", windowVerdicts(t, ctx, r.pool), free)

	pass("a push no event reached", at("main", "head-60b", "UNKNOWN"), windowRESTPullAt(60, "LINK-1: the work", "main", "head-60b"))
	if got := readHead(t, ctx, r.pool, "acme/widgets", 60); got.HeadSHA != "head-60b" || got.BaseRef != "main" {
		t.Fatalf("#60's head row after the push = %s on %s, want head-60b on main", got.HeadSHA, got.BaseRef)
	}
	requireVerdicts(t, "after a push to head-60b GitHub answers UNKNOWN", windowVerdicts(t, ctx, r.pool),
		map[string]string{"head-60b": windowFree(60), "head-61": "failure Held by #60"})

	pass("a retarget to release", at("release", "head-60b", "CONFLICTING"), windowRESTPullAt(60, "LINK-1: the work", "release", "head-60b"))
	if got := readHead(t, ctx, r.pool, "acme/widgets", 60); got.HeadSHA != "head-60b" || got.BaseRef != "release" {
		t.Fatalf("#60's head row after the retarget = %s on %s, want head-60b on release", got.HeadSHA, got.BaseRef)
	}
	requireVerdicts(t, "after GitHub answers #60 CONFLICTING on release", windowVerdicts(t, ctx, r.pool),
		map[string]string{"head-61": windowFree(61)})

	pass("a retarget back to main", at("main", "head-60b", "UNKNOWN"), windowRESTPullAt(60, "LINK-1: the work", "main", "head-60b"))
	if got := readHead(t, ctx, r.pool, "acme/widgets", 60); got.HeadSHA != "head-60b" || got.BaseRef != "main" {
		t.Fatalf("#60's head row after the retarget back = %s on %s, want head-60b on main", got.HeadSHA, got.BaseRef)
	}
	requireVerdicts(t, "after a retarget back to main GitHub answers UNKNOWN", windowVerdicts(t, ctx, r.pool),
		map[string]string{"head-60b": windowFree(60), "head-61": "failure Held by #60"})
}
