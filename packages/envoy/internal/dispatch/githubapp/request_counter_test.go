package githubapp

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"testing"

	"github.com/sjawhar/envoy/internal/dispatch/auth"
	"github.com/sjawhar/envoy/internal/githubtest"
)

// One endpoint's attempts are one count, however their rate-limit headers move: GitHub answers
// each with what is left of the budget, and a reset can pass between two of them. The count keeps
// the fields a pass log names (endpoint, repository, installation and answer), and its JSON is the
// shape the merge window's pass logs carry, so a 304 is a count of its own and nothing else is.
func TestRequestCounterGroupsChangingRateHeaders(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	remaining := 4999
	base := githubtest.Server(t, githubtest.Spec{Handle: func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/repos/acme/web/actions/runs/5" {
			githubtest.Unexpected(t, w, r)
			return
		}
		mu.Lock()
		left := remaining
		remaining--
		mu.Unlock()
		// The third answer comes after a reset, and the fourth names no budget at all.
		reset := "1765000000"
		if left <= 4997 {
			reset = "1765003600"
		}
		if left != 4996 {
			w.Header().Set("X-RateLimit-Resource", "core")
			w.Header().Set("X-RateLimit-Limit", "5000")
			w.Header().Set("X-RateLimit-Remaining", strconv.Itoa(left))
			w.Header().Set("X-RateLimit-Used", strconv.Itoa(5000-left))
			w.Header().Set("X-RateLimit-Reset", reset)
		}
		w.Header().Set("ETag", `"run-5"`)
		if r.Header.Get("If-None-Match") == `"run-5"` {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		fmt.Fprint(w, `{"id":5}`)
	}})
	_, pemText := testKeyPEM(t)
	client, err := New(&auth.AppConfig{ID: cancelTestAppID, ClientID: cancelTestClientID, PEM: pemText}, base)
	if err != nil {
		t.Fatal(err)
	}
	var counter RequestCounter
	ctx := counter.Observe(t.Context(), "acme/web")
	// Every answer the counter was handed, read beside it.
	count, _ := ctx.Value(requestObserverKey{}).(func(RequestAnswer))
	var answers []RequestAnswer
	ctx = WithRequestObserver(ctx, func(answer RequestAnswer) {
		answers = append(answers, answer)
		count(answer)
	})
	for _, etag := range []string{"", "", "", "", `"run-5"`} {
		if _, _, _, err := client.ReadConditionalWithin(ctx, "ghs_unregistered", "/repos/acme/web/actions/runs/5", etag, responseLimit); err != nil {
			t.Fatalf("read run 5: %v", err)
		}
	}
	rates := map[RateHeaders]bool{}
	for _, answer := range answers {
		rates[answer.Rate] = true
	}
	if len(answers) != 5 || len(rates) != 5 {
		t.Fatalf("the counter was handed %d answers with %d distinct rate headers, want 5 of each: %+v", len(answers), len(rates), answers)
	}
	encoded, err := json.Marshal(counter.Counts())
	if err != nil {
		t.Fatal(err)
	}
	const want = `[` +
		`{"endpoint":"GET /repos/{owner}/{repo}/actions/runs/{id}","repository":"acme/web","installation":"","answer":200,"count":4},` +
		`{"endpoint":"GET /repos/{owner}/{repo}/actions/runs/{id}","repository":"acme/web","installation":"","answer":304,"count":1}` +
		`]`
	if string(encoded) != want {
		t.Fatalf("counts %s, want %s", encoded, want)
	}
}
