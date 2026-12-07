package delivery

import (
	"slices"
	"testing"
	"time"
)

// TestAPullRequestNoDeployHoldsHoldsBackNoOtherPullRequest: acme/widgets#1 has 250 candidate
// deploys, and GitHub's compare answers for each that it does not hold the merge (ahead). A newer
// pull request of acme/widgets and the one pull request of acme/gadgets, both listed after #1, are
// attributed in the first pass: #1's turn spends at most attributionTurnCalls calls in each pass,
// and each turn of #1 ends with no holder and records when it ended (attribution_tried_at), the
// last one too, at which every candidate has answered no. The stored answers then make a pass
// cost nothing for #1, which is listed no more, until a new deploy lists it again, behind a pull
// request of its repository no turn has tried.
func TestAPullRequestNoDeployHoldsHoldsBackNoOtherPullRequest(t *testing.T) {
	t.Parallel()
	rig := newAttributionRig(t)
	merged := time.Now().Add(-48 * time.Hour)
	const candidates = 250
	unheld := commitNumbered(1001)
	rig.merged(t, "acme/widgets", 1, unheld, merged)
	rig.merged(t, "acme/gadgets", 1, commitNumbered(2001), merged.Add(time.Second))
	rig.merged(t, "acme/widgets", 2, commitNumbered(1002), merged.Add(2*time.Second))
	var widgetsHolder int64
	for n := 1; n <= candidates; n++ {
		id := rig.deployed(t, "acme/widgets", "renderer", commitNumbered(n), merged.Add(time.Duration(n)*time.Minute))
		if n == 1 {
			widgetsHolder = id
		}
		rig.compares.answer(commitNumbered(n), unheld, answerAhead)
	}
	rig.compares.answer(commitNumbered(1), commitNumbered(1002), answerBehind)
	gadgetsHolder := rig.deployed(t, "acme/gadgets", "renderer", commitNumbered(3001), merged.Add(time.Hour))
	rig.compares.answer(commitNumbered(3001), commitNumbered(2001), answerBehind)

	askedForUnheld := func() int {
		rig.compares.mu.Lock()
		defer rig.compares.mu.Unlock()
		asked := 0
		for pair, n := range rig.compares.asked {
			if pair[1] == unheld {
				asked += n
			}
		}
		return asked
	}

	rig.pass(t)
	if got := rig.deployOf(t, "acme/gadgets", 1); got != gadgetsHolder {
		t.Fatalf("after the first pass acme/gadgets#1 is deployed by %d, want %d: acme/widgets#1, whose deploys hold nothing, held it back", got, gadgetsHolder)
	}
	if got := rig.deployOf(t, "acme/widgets", 2); got != widgetsHolder {
		t.Fatalf("after the first pass acme/widgets#2 is deployed by %d, want %d: acme/widgets#1, whose deploys hold nothing, held it back", got, widgetsHolder)
	}
	asked, tried := 0, time.Time{}
	for pass := 1; ; pass++ {
		spent := askedForUnheld() - asked
		if spent < 1 || spent > attributionTurnCalls {
			t.Fatalf("pass %d asked %d compares for acme/widgets#1, want 1 to %d: a turn's bound", pass, spent, attributionTurnCalls)
		}
		asked += spent
		ended := turnsEnded(t, rig)[1]
		if !ended.After(tried) {
			t.Fatalf("after pass %d acme/widgets#1's attribution_tried_at is %v, not after %v: its turn ended with no holder", pass, ended, tried)
		}
		tried = ended
		if asked == candidates {
			break
		}
		rig.pass(t)
	}
	if _, most := rig.compares.calls(); most != 1 {
		t.Fatalf("a pair was asked %d times, want once: each answer is stored", most)
	}

	pending, err := listUnattributedPullRequests(rig.ctx, rig.pool, attributionPassPullRequests)
	if err != nil || len(pending) != 0 {
		t.Fatalf("with every candidate answered the listing holds %+v, %v: want nothing", pending, err)
	}
	total, _ := rig.compares.calls()
	rig.pass(t)
	if again, _ := rig.compares.calls(); again != total {
		t.Fatalf("a pass after every candidate answered asked %d compares, want none", again-total)
	}

	untried := 3
	rig.merged(t, "acme/widgets", untried, commitNumbered(1003), merged.Add((candidates+1)*time.Minute))
	rig.deployed(t, "acme/widgets", "renderer", commitNumbered(candidates+1), merged.Add((candidates+2)*time.Minute))
	pending, err = listUnattributedPullRequests(rig.ctx, rig.pool, attributionPassPullRequests)
	if err != nil {
		t.Fatal(err)
	}
	listed := make([]int, 0, len(pending))
	for _, pr := range pending {
		if pr.repo != "acme/widgets" {
			t.Fatalf("the listing holds %s#%d, want acme/widgets's alone", pr.repo, pr.number)
		}
		listed = append(listed, pr.number)
	}
	if want := []int{untried, 1}; !slices.Equal(listed, want) {
		t.Fatalf("after a new deploy the listing is acme/widgets %v, want %v: #1, whose last turn ended with no holder, behind #%d, which no turn has tried", listed, want, untried)
	}
}
