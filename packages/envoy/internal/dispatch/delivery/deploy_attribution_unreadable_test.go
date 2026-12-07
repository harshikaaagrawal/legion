package delivery

import (
	"net/http"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/events"
)

// TestARepositoryGitHubCannotReadStarvesNoOtherRepository: 101 merged pull requests of a
// repository the App cannot read (its installation answers 404), each a candidate of that
// repository's one deploy, are merged before a pull request of a readable repository. Every
// attribution pass lists them first, oldest merge first, and none of them can be answered. The
// readable repository's pull request is still deployed by its deploy within three passes, and the
// unreadable repository's pull requests stay listed for a later pass. This holds whatever an
// unanswerable pull request costs of a pass's allowance.
func TestARepositoryGitHubCannotReadStarvesNoOtherRepository(t *testing.T) {
	t.Parallel()
	pool, ctx := deliveryTestPool(t)
	seedDeliverySettings(t, ctx, pool)
	fake := newFakeGitHub(t)
	fake.answerInstallation("acme/gadgets", http.StatusNotFound)
	compares := newCompareAnswers(t, fake)
	rig := &attributionRig{ctx: ctx, pool: pool, compares: compares, r: NewReconcile(pool, fake.newTestClient(), events.NewBroker(), unrenamed())}

	merged := time.Now().Add(-48 * time.Hour)
	unreadable := attributionPassCalls + 1
	rig.deployed(t, "acme/gadgets", "renderer", commitNumbered(1), merged.Add(time.Hour))
	for number := 1; number <= unreadable; number++ {
		rig.merged(t, "acme/gadgets", number, commitNumbered(1000+number), merged.Add(time.Duration(number)*time.Second))
		rig.compares.answer(commitNumbered(1), commitNumbered(1000+number), answerFails)
	}
	rig.merged(t, "acme/widgets", 1, commitNumbered(2001), merged.Add(time.Hour))
	holder := rig.deployed(t, "acme/widgets", "renderer", commitNumbered(2), merged.Add(2*time.Hour))
	rig.compares.answer(commitNumbered(2), commitNumbered(2001), answerBehind)

	for range 3 {
		rig.pass(t)
	}
	if got := rig.deployOf(t, "acme/widgets", 1); got != holder {
		t.Fatalf("after three passes acme/widgets#1 is deployed by %d, want %d: the %d pull requests of acme/gadgets, which GitHub cannot answer for, spent each pass before it",
			got, holder, unreadable)
	}
	pending, err := listUnattributedPullRequests(rig.ctx, rig.pool, attributionPassPullRequests)
	if err != nil || len(pending) != unreadable {
		t.Fatalf("the pull requests left to attribute number %d, %v: want acme/gadgets's %d", len(pending), err, unreadable)
	}
}
