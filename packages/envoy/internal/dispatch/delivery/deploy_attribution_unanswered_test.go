package delivery

import (
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/events"
)

// TestADeployWhoseCommitTheRepositoryDoesNotHoldStallsNoPullRequest: a route deploy can be
// recorded at a commit the repository does not hold, since the route refuses only a proof of
// absence and records the deploy when its read of GitHub fails (recordDeploy). GitHub's compare
// of that commit answers 404 on every pass, and the repository proves the commit absent (422 No
// commit found for SHA). Neither the pull request merged before that deploy nor one merged after
// it may wait for ever: each is deployed by the first deploy whose commit holds its merge, here the
// later deploy.
func TestADeployWhoseCommitTheRepositoryDoesNotHoldStallsNoPullRequest(t *testing.T) {
	t.Parallel()
	pool, ctx := deliveryTestPool(t)
	seedDeliverySettings(t, ctx, pool)
	missing, holder := commitNumbered(1), commitNumbered(2)
	fake := newFakeGitHub(t)
	fake.handle("GET /repos/{owner}/{repo}/compare/{basehead}", func(w http.ResponseWriter, r *http.Request) {
		base, _, _ := strings.Cut(r.PathValue("basehead"), "...")
		switch base {
		case missing:
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"message":"Not Found"}`)
		case holder:
			body, err := os.ReadFile(filepath.Join("..", "githubapp", "testdata", answerBehind))
			if err != nil {
				t.Errorf("read %s: %v", answerBehind, err)
			}
			_, _ = w.Write(body)
		default:
			t.Errorf("the compare of %s was asked, which the test does not answer", r.PathValue("basehead"))
			w.WriteHeader(http.StatusNotFound)
		}
	})
	fake.handle("GET /repos/{owner}/{repo}/commits/{sha}", func(w http.ResponseWriter, r *http.Request) {
		if sha := r.PathValue("sha"); sha != missing {
			_, _ = io.WriteString(w, sha)
			return
		}
		w.WriteHeader(http.StatusUnprocessableEntity)
		_, _ = io.WriteString(w, `{"message":"No commit found for SHA: `+missing+`"}`)
	})
	rig := &attributionRig{ctx: ctx, pool: pool, r: NewReconcile(pool, fake.newTestClient(), events.NewBroker(), unrenamed())}

	merged := time.Now().Add(-48 * time.Hour)
	rig.merged(t, "acme/widgets", 1, commitNumbered(101), merged)
	unheld := rig.deployed(t, "acme/widgets", "renderer", missing, merged.Add(time.Hour))
	rig.merged(t, "acme/widgets", 2, commitNumbered(102), merged.Add(2*time.Hour))
	shipped := rig.deployed(t, "acme/widgets", "renderer", holder, merged.Add(3*time.Hour))

	for range 3 {
		rig.pass(t)
	}
	if got := rig.deployOf(t, "acme/widgets", 2); got != shipped {
		t.Errorf("after three passes acme/widgets#2 is deployed by %d, want %d: deploy %d, made before its merge, is no candidate of it, and the deploy after its merge holds it",
			got, shipped, unheld)
	}
	if got := rig.deployOf(t, "acme/widgets", 1); got != shipped {
		t.Errorf("after three passes acme/widgets#1 is deployed by %d, want %d: the repository does not hold deploy %d's commit %s, so the first deploy that holds the merge is %d",
			got, shipped, unheld, missing, shipped)
	}
}
