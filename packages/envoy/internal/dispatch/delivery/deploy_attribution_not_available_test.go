package delivery

import (
	"testing"
	"time"
)

// TestADiffGitHubCannotBuildIsADeployThatDoesNotHold: GitHub's compare of a deploy's commit with a
// merge commit builds its diff from their merge base to the merge, and where the deploy holds the
// merge that base is the merge itself and the diff is empty, never too long to generate. So
// GitHub's 422 `not_available` ("this diff is taking too long to generate") is its answer that
// the deploy does not hold the merge. Where a pull request's first candidate answers it, the first
// pass stores that pair's no in commit_holds, reads no commit, goes on to the second candidate,
// which holds the merge, and attributes the pull request to it, recording no end of a turn
// (attribution_tried_at). The next pass asks GitHub nothing about the pull request.
func TestADiffGitHubCannotBuildIsADeployThatDoesNotHold(t *testing.T) {
	t.Parallel()
	rig := newAttributionRig(t)
	merged := time.Now().Add(-48 * time.Hour)
	merge, unbuilt, holding := commitNumbered(101), commitNumbered(1), commitNumbered(2)
	rig.merged(t, "acme/widgets", 1, merge, merged)
	rig.deployed(t, "acme/widgets", "renderer", unbuilt, merged.Add(time.Hour))
	holder := rig.deployed(t, "acme/widgets", "renderer", holding, merged.Add(2*time.Hour))
	rig.compares.answer(unbuilt, merge, answerNotAvailable)
	rig.compares.answer(holding, merge, answerBehind)

	rig.pass(t)
	if got := rig.deployOf(t, "acme/widgets", 1); got != holder {
		t.Fatalf("after the first pass acme/widgets#1 is deployed by %d, want %d: GitHub's 422 not_available says the first deploy does not hold the merge, and the second holds it", got, holder)
	}
	var holds bool
	if err := rig.pool.QueryRow(rig.ctx, `select holds from commit_holds where repo = 'acme/widgets' and commit_sha = $1 and merge_sha = $2`,
		unbuilt, merge).Scan(&holds); err != nil || holds {
		t.Errorf("commit_holds keeps %v (%v) for the first deploy's pair, want false: GitHub's 422 not_available is its answer that the deploy does not hold the merge", holds, err)
	}
	if _, total := rig.commits.reads("acme/widgets", unbuilt); total != 0 {
		t.Errorf("the first pass read commits %d times in all, want none: GitHub's 422 not_available is an answer, no failure of the pair", total)
	}
	if ended := turnsEnded(t, rig); len(ended) != 0 {
		t.Errorf("the first pass recorded the end of a turn (attribution_tried_at) of %v, want none: acme/widgets#1's turn found its holder", ended)
	}
	compares, _ := rig.compares.calls()
	if compares != 2 {
		t.Errorf("the first pass asked %d compares, want 2, one for each candidate", compares)
	}

	rig.pass(t)
	if total, _ := rig.compares.calls(); total != compares {
		t.Errorf("the next pass asked %d compares, want none: acme/widgets#1 is attributed", total-compares)
	}
	if _, total := rig.commits.reads("acme/widgets", unbuilt); total != 0 {
		t.Errorf("the two passes read commits %d times in all, want none", total)
	}
}
