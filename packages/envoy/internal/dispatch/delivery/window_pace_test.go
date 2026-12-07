package delivery

// The merge window reconcile's pace: each GraphQL query is followed by a wait that holds the
// reconcile to its share of GitHub's processing time.

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

// windowHeavyTook is the fake-clock duration of each query in windowHeavyPass: 11.1 s per 9 queries.
const windowHeavyTook = 11100 * time.Millisecond / 9

// At the window's share of 20 s a minute (WindowGraphQLTimePerMinute), each query of a pass is
// followed by a wait of twice its duration.
func TestEachWindowQueryWaitsTwiceItsDuration(t *testing.T) {
	t.Parallel()
	waits, _ := windowHeavyPass(t, WindowGraphQLTimePerMinute)
	if len(waits) != 55 {
		t.Fatalf("the pass made %d waits, want one after each of its 55 queries", len(waits))
	}
	for _, wait := range waits {
		if wait != 2*windowHeavyTook {
			t.Fatalf("a query of %s was followed by a wait of %s, want %s", windowHeavyTook, wait, 2*windowHeavyTook)
		}
	}
}

// The heavy complete pass takes no more than 204 s on the fake clock.
// Negative control: the same pass at a share of 5 s a minute runs past the 4-minute pass deadline.
func TestAHeavyCompletePassStaysWithinItsBound(t *testing.T) {
	t.Parallel()
	if _, pass := windowHeavyPass(t, WindowGraphQLTimePerMinute); pass > 204*time.Second {
		t.Fatalf("the complete pass took %s, want at most 204s", pass)
	}
	if _, pass := windowHeavyPass(t, 5*time.Second); pass <= windowPassTimeout {
		t.Fatalf("control: the same pass at a share of 5 s a minute took %s, want more than %s", pass, windowPassTimeout)
	}
}

// windowHeavyPass runs a heavy complete pass on a fake clock, with the reconcile paced to share,
// and answers each wait and the pass's time on that clock: each query takes windowHeavyTook, over
// 9 list pages of one repository and 8 of the other, 36 pages of direct reads of 720 retained
// approvals, and the two queue reads, 55 queries in all. It fails the test unless the pass made
// the 55 queries.
func windowHeavyPass(t *testing.T, share time.Duration) ([]time.Duration, time.Duration) {
	t.Helper()
	pool, ctx := deliveryTestPool(t)
	for _, repo := range []string{"acme/widgets", "acme/other"} {
		if _, err := pool.Exec(ctx, `insert into pull_request_heads (repo, number, head_sha, head_ref, base_ref, state) select $1, n, 'head-' || n, 'branch-' || n, 'main', 'open' from generate_series(1, 360) n`, repo); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `insert into pull_request_reviews (repo, number, reviewer, review_id, state, commit_sha, submitted_at) select $1, n, 'alice', n, 'APPROVED', 'head-' || n, now() from generate_series(1, 360) n`, repo); err != nil {
			t.Fatal(err)
		}
	}
	var mu sync.Mutex
	now := time.Now()
	queries := 0
	pages := map[string]int{}
	var waits []time.Duration
	fake := newFakeGitHub(t)
	fake.handle("POST /graphql", func(w http.ResponseWriter, req *http.Request) {
		var body struct {
			Query     string         `json:"query"`
			Variables map[string]any `json:"variables"`
		}
		if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		mu.Lock()
		defer mu.Unlock()
		queries++
		now = now.Add(windowHeavyTook)
		name := fmt.Sprintf("%v/%v", body.Variables["owner"], body.Variables["name"])
		data := map[string]any{"rateLimit": map[string]any{"cost": 1, "remaining": 4999}}
		switch {
		case strings.Contains(body.Query, "mergeQueue"):
			data["repository"] = map[string]any{"nameWithOwner": name, "defaultBranchRef": map[string]any{"name": "main", "target": map[string]any{"oid": "base"}}, "mergeQueue": nil}
		case strings.Contains(body.Query, "pullRequests(states:OPEN"):
			pages[name]++
			last := 9
			if name == "acme/other" {
				last = 8
			}
			data["repository"] = map[string]any{"nameWithOwner": name,
				"pullRequests": map[string]any{"pageInfo": map[string]any{"hasNextPage": pages[name] < last, "endCursor": fmt.Sprint(pages[name])}, "nodes": []any{}}}
		default:
			repository := map[string]any{"nameWithOwner": name}
			for i, n := range windowAliasNumbers(body.Variables) {
				pull := windowTestPull(n, "main")
				pull["latestOpinionatedReviews"] = map[string]any{"nodes": []any{}, "pageInfo": map[string]any{"hasNextPage": false}}
				repository[fmt.Sprintf("p%d", i)] = pull
			}
			data["repository"] = repository
		}
		mustEncode(t, w, map[string]any{"data": data})
	})
	fake.handle("GET /repos/{owner}/{repo}/rules/branches/main", func(w http.ResponseWriter, _ *http.Request) { mustEncode(t, w, []any{}) })
	r := NewWindowReconcile(pool, fake.newTestClient(), &windowTestCI{present: true}, []string{"acme/widgets", "acme/other"}, nil)
	r.share = share
	r.now = func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	r.wait = func(_ context.Context, d time.Duration) error {
		mu.Lock()
		defer mu.Unlock()
		waits = append(waits, d)
		now = now.Add(d)
		return nil
	}
	start := r.now()
	if err := r.Pass(ctx); err != nil {
		t.Fatalf("Pass at a share of %s: %v", share, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if queries != 55 {
		t.Fatalf("the pass at a share of %s made %d queries, want 55", share, queries)
	}
	return waits, now.Sub(start)
}
