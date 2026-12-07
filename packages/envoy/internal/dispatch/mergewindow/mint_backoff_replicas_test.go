package mergewindow_test

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/dispatch/githubapp"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow/mergewindowtest"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
)

// The evaluator lease can pass between replicas. The repository's retry time must still hold
// its failed Checks write mint until that time, not only on the replica that met the failure.
func TestEvaluatorPostOrderKeepsMintBackoffAcrossReplicas(t *testing.T) {
	requireDatabaseInCI(t)
	h := mergewindowtest.NewHarness(t, storetest.Open(t))
	h.Clock = clocktest.New(time.Now().UTC().Truncate(time.Microsecond))
	h.Evaluator.Clock = h.Clock
	recorder := &requestRecorder{}
	h.Evaluator.GitHub = h.GitHubClient(githubapp.WithHTTPClient(&http.Client{Transport: recorder}))
	first, second := h.Evaluator, replica(h.Evaluator)
	h.GitHub.RefuseCheckMints(mergewindowtest.Repo, http.StatusBadGateway, 100)
	refusedMints := func() int {
		n := 0
		for _, request := range recorder.requests() {
			if request.method == http.MethodPost && strings.HasSuffix(request.path, "/access_tokens") && request.status == http.StatusBadGateway {
				n++
			}
		}
		return n
	}

	start := h.Clock.Now()
	first.Pass(t.Context())
	if got := refusedMints(); got != 1 {
		t.Fatalf("the first pass made %d refused Checks write mints, want 1", got)
	}
	var retryAt time.Time
	if err := h.Store.Pool.QueryRow(t.Context(), `select retry_at from merge_window_passes where repo = $1`, mergewindowtest.Repo).Scan(&retryAt); err != nil {
		t.Fatal(err)
	}
	if !retryAt.After(start.Add(time.Second)) {
		t.Fatalf("the first pass's retry time %s is not after the next replica's pass", retryAt)
	}
	h.Clock.Advance(time.Second)
	second.Pass(t.Context())
	if got := refusedMints(); got != 1 {
		t.Fatalf("two replicas inside the repository's stored retry backoff made %d refused Checks write mints, want 1", got)
	}

	h.Clock.Set(retryAt)
	second.Pass(t.Context())
	if got := refusedMints(); got != 2 {
		t.Fatalf("the pass at the stored retry time made %d refused Checks write mints in total, want 2", got)
	}
}
