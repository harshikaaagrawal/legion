package mergewindow_test

import (
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/envoy/githubrate"
	"github.com/sjawhar/envoy/internal/dispatch/delivery"
	"github.com/sjawhar/envoy/internal/dispatch/githubapp"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow/mergewindowtest"
)

// windowCaller is the caller kind the rate reading's lines name the window's calls by: the value
// of core_own and graphql_own a log query reads, so the test holds it to its spelling.
const windowCaller = "merge_window"

// rateHeaders answers every answer of the fake GitHub with the headers of a counter GitHub names,
// one call used of 5,000 and a reset an hour away, the core counter's for a REST call and the
// graphql counter's for a query, as GitHub does: a githubrate.Counter counts only an answer that
// names its counter.
type rateHeaders struct {
	next  http.RoundTripper
	reset string
}

func (r rateHeaders) RoundTrip(request *http.Request) (*http.Response, error) {
	response, err := r.next.RoundTrip(request)
	if response != nil {
		resource := githubrate.Core
		if request.URL.Path == "/graphql" {
			resource = githubrate.GraphQL
		}
		response.Header.Set("X-RateLimit-Resource", resource)
		response.Header.Set("X-RateLimit-Used", "1")
		response.Header.Set("X-RateLimit-Limit", "5000")
		response.Header.Set("X-RateLimit-Reset", r.reset)
	}
	return response, err
}

// Every GitHub call of the window is counted in Dispatch's rate reading under the window's own
// caller, and none under githubrate.Other: a complete reconcile pass's queries and rules read, a
// refresh's direct read, the evaluator's scoped token mints (each reads the repository with the
// installation's token), its check-run writes and, after a write whose answer was lost, its
// check-run reads. Each step must make calls with a token the App minted, and the counts must
// add up to every such call GitHub saw, so a count of nothing proves nothing. A call under the
// App's own JWT is in no count (githubrate.Counter), so the window has none to name. Negative
// control: dropping the caller from one of the window's entries, the evaluator's pass, the
// reconcile's complete pass or its refresh, counts that entry's calls under other, and the test
// fails.
func TestWindowCallerCountsEveryGitHubCallOfTheWindow(t *testing.T) {
	t.Parallel()
	requireDatabaseInCI(t)
	x := newPair(t)
	h := x.h
	ctx := t.Context()
	recorder := &requestRecorder{}
	counter := githubrate.NewCounter()
	reset := strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 10)
	counted := h.GitHubClient(githubapp.WithHTTPClient(&http.Client{Transport: rateHeaders{next: recorder, reset: reset}}), githubapp.WithRateCounter(counter))

	// minted is the requests GitHub saw since seen that carried a token the App minted.
	minted := func(seen int) []seenRequest {
		return slices.DeleteFunc(recorder.requests()[seen:], func(r seenRequest) bool { return !h.GitHub.Minted(r.token) })
	}
	step := func(name string, run func()) []seenRequest {
		t.Helper()
		seen := len(recorder.requests())
		run()
		calls := minted(seen)
		if len(calls) == 0 {
			t.Fatalf("%s made no call with a token the App minted, so its count proves nothing", name)
		}
		return calls
	}
	reconcile := delivery.NewWindowReconcile(h.Store.Pool, counted, h.CI, []string{mergewindowtest.Repo}, nil)
	step("the reconcile's complete pass", func() {
		if err := reconcile.Pass(ctx); err != nil {
			t.Fatalf("the complete pass: %v", err)
		}
	})
	// bob's approval of Q, which a review event records and no writers-only read has answered.
	at := time.Now().UTC()
	h.GitHub.Edit(2, func(p *mergewindowtest.Pull) {
		p.Approvals = append(p.Approvals, mergewindowtest.Review{Reviewer: "bob", Commit: x.q, WriteAccess: true, ID: 99, SubmittedAt: at})
	})
	h.Deliver(map[string]any{"kind": "review", "action": "submitted", "number": "2", "author": "bob", "review_id": "99",
		"state": "approved", "commit_id": x.q, "head_sha": x.q, "submitted_at": at.Format(time.RFC3339Nano)})
	step("the reconcile's refresh", func() {
		if err := reconcile.Refresh(ctx); err != nil {
			t.Fatalf("the refresh: %v", err)
		}
	})
	evaluator := replica(h.Evaluator)
	evaluator.GitHub = counted
	h.GitHub.FaultNextCheckCreate(mergewindowtest.CheckCreateFault{Head: x.p, Conclusion: "failure", LoseResponse: true})
	posts := step("the evaluator's pass", func() { evaluator.Pass(ctx) })
	h.Clock.Advance(time.Minute)
	reads := step("the evaluator's pass after a lost answer", func() { evaluator.Pass(ctx) })
	for _, want := range []struct {
		what  string
		calls []seenRequest
		match func(seenRequest) bool
	}{
		{"a scoped token mint's read of the repository", posts, func(r seenRequest) bool {
			return r.method == http.MethodGet && r.path == "/repos/"+mergewindowtest.Repo
		}},
		{"a check-run write", posts, func(r seenRequest) bool {
			return r.method == http.MethodPost && strings.HasSuffix(r.path, "/check-runs")
		}},
		{"a check-run read", reads, func(r seenRequest) bool {
			return r.method == http.MethodGet && strings.HasSuffix(r.path, "/check-runs")
		}},
	} {
		if !slices.ContainsFunc(want.calls, want.match) {
			t.Fatalf("the evaluator made no %s with a token the App minted, so its count proves nothing; GitHub saw %+v", want.what, want.calls)
		}
	}

	core, graphql := counted.OwnCalls(1)
	total := 0
	for resource, kinds := range map[string]map[string]int{githubrate.Core: core, githubrate.GraphQL: graphql} {
		for kind, n := range kinds {
			total += n
			if kind != windowCaller {
				t.Errorf("the rate reading counts %d of the window's %s calls under %q, want every one under %q: %v", n, resource, kind, windowCaller, slices.Sorted(maps.Keys(kinds)))
			}
		}
	}
	if want := len(minted(0)); total != want {
		t.Errorf("the rate reading counts %d of the window's calls, GitHub saw %d made with a token the App minted", total, want)
	}
}
