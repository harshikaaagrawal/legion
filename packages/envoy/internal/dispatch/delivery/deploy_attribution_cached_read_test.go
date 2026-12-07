package delivery

import (
	"maps"
	"testing"
	"time"
)

// TestARateLimitAfterACommitReadEndsTheRepositoryForThePass: in one pass, the compare of
// acme/widgets#1 with its first candidate deploy answers 404 while the repository holds that
// deploy's commit, so the pair's failure is the pull request's own: #1's turn ends and is recorded
// (attribution_tried_at). Then acme/widgets#2's first candidate is the same deploy, and its
// compare is refused for GitHub's rate limit, or answered a 422 that says nothing of the pair
// (GitHub's throttle of the endpoint). The pass already read the deploy's commit, but that read
// says nothing of a limit GitHub puts on the repository after it: the failure is the repository's,
// so #2's turn is not recorded and the pass asks nothing more about acme/widgets, not even #3,
// whose compare would answer. Both pull requests of acme/gadgets, the second listed after #2, are
// attributed in the same pass (requireACompareFailureEndsTheRepositoryForThePass).
func TestARateLimitAfterACommitReadEndsTheRepositoryForThePass(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		fail string
	}{
		{name: "GitHub's rate limit after the commit's read", fail: answerRateLimited},
		{name: "GitHub's throttle 422 after the commit's read", fail: answerThrottled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			requireACompareFailureEndsTheRepositoryForThePass(t, true, tc.fail)
		})
	}
}

// TestACompareThatFailsForTheRepositoryEndsItsWorkForThePass: a compare GitHub refuses for a
// reason of the repository ends the pass's work on the repository whatever the pass has read of
// the deploy's commit, and records no turn. A 403 that is no rate limit says the App cannot read
// the repository, though an earlier turn of the pass read the commit (acme/widgets#1's compare
// answered 404, a failure of the pair, and the read found the commit). A 502 is GitHub's own
// failure, and the pass reads no commit for it. Either way the pull request whose compare failed
// and the later one of acme/widgets are asked nothing more and not recorded, and both pull
// requests of acme/gadgets, the second listed after the failure, are attributed
// (requireACompareFailureEndsTheRepositoryForThePass).
func TestACompareThatFailsForTheRepositoryEndsItsWorkForThePass(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		readFirst bool
		fail      string
	}{
		{name: "a 403 that is no rate limit after the commit's read", readFirst: true, fail: answerRefused},
		{name: "a 502 before any read of the commit", readFirst: false, fail: answerFails},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			requireACompareFailureEndsTheRepositoryForThePass(t, tc.readFirst, tc.fail)
		})
	}
}

// requireACompareFailureEndsTheRepositoryForThePass runs one pass in which the compare of a pull
// request of acme/widgets with its first candidate deploy answers fail (compareAnswers), a failure
// of the repository's, and holds what must follow: that pull request's turn is not recorded, the
// pass asks nothing more about acme/widgets, not even the later pull request whose compare would
// answer, and stores no answer of the deploy, and both pull requests of acme/gadgets, the second
// listed after the failure, are attributed. With readFirst, acme/widgets#1's compare answers 404
// first while the repository holds the deploy's commit, a failure of the pair: #1's turn is
// recorded and the pass reads the commit once, before the compare that fails for the repository.
// Without it, the pass reads no commit.
func requireACompareFailureEndsTheRepositoryForThePass(t *testing.T, readFirst bool, fail string) {
	t.Helper()
	rig := newAttributionRig(t)
	held, later, gadgets := commitNumbered(1), commitNumbered(2), commitNumbered(3)
	pairFails, failing, answerable := commitNumbered(101), commitNumbered(102), commitNumbered(103)
	merged := time.Now().Add(-48 * time.Hour)
	failed := 1
	if readFirst {
		rig.merged(t, "acme/widgets", 1, pairFails, merged)
		rig.compares.answer(held, pairFails, answerNotFound)
		failed = 2
	}
	rig.merged(t, "acme/widgets", failed, failing, merged.Add(time.Second))
	rig.compares.answer(held, failing, fail)
	rig.merged(t, "acme/widgets", failed+1, answerable, merged.Add(2*time.Second))
	rig.compares.answer(held, answerable, answerBehind)
	rig.deployed(t, "acme/widgets", "renderer", held, merged.Add(time.Hour))
	rig.deployed(t, "acme/widgets", "renderer", later, merged.Add(2*time.Hour))
	rig.merged(t, "acme/gadgets", 1, commitNumbered(201), merged.Add(-time.Second))
	rig.merged(t, "acme/gadgets", 2, commitNumbered(202), merged.Add(3*time.Second))
	shipped := rig.deployed(t, "acme/gadgets", "renderer", gadgets, merged.Add(time.Hour))
	rig.compares.answer(gadgets, commitNumbered(201), answerBehind)
	rig.compares.answer(gadgets, commitNumbered(202), answerBehind)

	rig.pass(t)
	ended := turnsEnded(t, rig)
	if at, stamped := ended[failed]; stamped {
		t.Errorf("acme/widgets#%d's turn ended at %v with no holder, want no record: GitHub answered its compare %q, a failure of the repository", failed, at, fail)
	}
	wantEnded := 0
	if readFirst {
		wantEnded = 1
		if _, stamped := ended[1]; !stamped {
			t.Errorf("acme/widgets#1 has no attribution_tried_at: its compare answered 404 while the repository holds %s, a failure of the pull request's own", held)
		}
	}
	if len(ended) != wantEnded {
		t.Errorf("the turns of acme/widgets recorded are %v, want %d", ended, wantEnded)
	}
	want := map[[2]string]int{
		{held, failing}:                1,
		{gadgets, commitNumbered(201)}: 1,
		{gadgets, commitNumbered(202)}: 1,
	}
	wantReads := 0
	if readFirst {
		want[[2]string{held, pairFails}] = 1
		wantReads = 1
	}
	rig.compares.mu.Lock()
	asked := maps.Clone(rig.compares.asked)
	rig.compares.mu.Unlock()
	if !maps.Equal(asked, want) {
		t.Errorf("the pass asked the compares %v, want %v: nothing more of acme/widgets after a compare that failed for the repository", asked, want)
	}
	if reads, total := rig.commits.reads("acme/widgets", held); reads != wantReads || total != wantReads {
		t.Errorf("the pass read acme/widgets's %s %d times and the commits %d times in all, want %d: a compare that fails for the repository asks for no read", held, reads, total, wantReads)
	}
	for number := failed; number <= failed+1; number++ {
		if got := rig.deployOf(t, "acme/widgets", number); got != 0 {
			t.Errorf("acme/widgets#%d is deployed by %d after a compare that failed for the repository, want none", number, got)
		}
	}
	for number := 1; number <= 2; number++ {
		if got := rig.deployOf(t, "acme/gadgets", number); got != shipped {
			t.Errorf("acme/gadgets#%d is deployed by %d, want %d: a failure of acme/widgets holds back no other repository", number, got, shipped)
		}
	}
	var stored int
	if err := rig.pool.QueryRow(rig.ctx, `select count(*) from commit_holds where commit_sha = $1`, held).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if stored != 0 {
		t.Errorf("%d answers of the deploy at %s are stored, want none: GitHub answered no pair of it", stored, held)
	}
}
