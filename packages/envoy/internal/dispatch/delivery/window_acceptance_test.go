package delivery

import (
	"slices"
	"strings"
	"testing"

	"github.com/sjawhar/envoy/internal/dispatch/mergewindow"
)

// GitHub names a bot reviewer two ways: the pull_request_review webhook's review.user.login is
// "legion-reviewer[bot]" (REST spelling), and GraphQL's author.login is "legion-reviewer" (the
// reconcile's list; testdata/window_open.json holds such reviews of cybermonklabs/legion).
// The bot is one row whichever path wrote it, so its later request for changes replaces its
// approval, and the pull request is not ready.
func TestABotReviewerIsOneRowWhicheverPathWroteIt(t *testing.T) {
	t.Parallel()
	r, fake := newWindowTestReconcile(t, &windowTestCI{present: true})
	pull := windowTestPull(7, "main")
	pull["latestOpinionatedReviews"] = map[string]any{"pageInfo": map[string]any{"hasNextPage": false}, "nodes": []any{
		map[string]any{"databaseId": 100, "state": "APPROVED", "submittedAt": "2026-01-01T00:00:00Z",
			"author": map[string]any{"login": "legion-reviewer"}, "commit": map[string]any{"oid": "head-7"}},
	}}
	fake.mu.Lock()
	fake.pulls = []map[string]any{pull}
	fake.mu.Unlock()
	if err := r.Pass(t.Context()); err != nil {
		t.Fatalf("Pass: %v", err)
	}
	// The same bot then asks for changes at the same head, and GitHub's webhook names it as it
	// always does.
	if _, err := RecordWindowEnvelope(t.Context(), r.pool, []string{"acme/widgets"},
		`{"kind":"review","action":"submitted","repo":"acme/widgets","number":"7","head_sha":"head-7","author":"legion-reviewer[bot]","review_id":"101","state":"changes_requested","commit_id":"head-7","submitted_at":"2026-01-01T00:05:00Z"}`); err != nil {
		t.Fatal(err)
	}
	rows, err := r.pool.Query(t.Context(), `select reviewer || ' ' || state || ' ' || commit_sha from pull_request_reviews where repo = 'acme/widgets' and number = 7 order by reviewer`)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	var approvals []mergewindow.Approval
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatal(err)
		}
		got = append(got, line)
		if fields := strings.Fields(line); fields[1] == "APPROVED" {
			approvals = append(approvals, mergewindow.Approval{Reviewer: fields[0], Commit: fields[2]})
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	ready := mergewindow.Ready(mergewindow.PullRequest{Number: 7, Head: "head-7", FactsHead: "head-7", ChecksHead: "head-7", Approvals: approvals}, []string{"ci-ok"})
	if len(got) != 1 || !strings.Contains(got[0], "CHANGES_REQUESTED") || ready.Ready {
		t.Fatalf("#7's reviews = %q and Ready = %+v; want the bot's one row, CHANGES_REQUESTED, and #7 not ready", got, ready)
	}
}

// A review GitHub answers with no author is no opinion: GraphQL's PullRequestReview.author is
// nullable, and an account deleted since it reviewed is answered null, holds no write access and
// so cannot approve. The list records no facts or reviews for #8, which has no other approval,
// and #8 is no subject of ReadWindow; #7, beside it, is read as ever.
func TestAReviewWithNoAuthorIsNoOpinion(t *testing.T) {
	t.Parallel()
	r, fake := newWindowTestReconcile(t, &windowTestCI{present: true})
	seedWindowHead(t, t.Context(), r.pool, "acme/widgets", 8, "main")
	authorless := windowTestPull(8, "main")
	authorless["latestOpinionatedReviews"] = map[string]any{"pageInfo": map[string]any{"hasNextPage": false}, "nodes": []any{
		map[string]any{"databaseId": 80, "state": "APPROVED", "submittedAt": "2026-01-01T00:00:00Z", "author": nil, "commit": map[string]any{"oid": "head-8"}},
	}}
	fake.mu.Lock()
	fake.pulls = []map[string]any{windowTestPull(7, "main"), authorless}
	fake.mu.Unlock()
	for range 2 {
		if err := r.Pass(t.Context()); err != nil {
			t.Fatalf("a pull request's authorless review failed the read of the repository: %v", err)
		}
	}
	read, err := ReadWindow(t.Context(), r.pool, "acme/widgets")
	if err != nil || read.Repository == nil {
		t.Fatalf("the repository after the pass = %+v, %v; want its complete read recorded", read.Repository, err)
	}
	if got := factsRow(t, r, 8); got != "" {
		t.Fatalf("#8's facts = %q, want no row: the list records no pull request nobody approved", got)
	}
	var reviews int
	if err := r.pool.QueryRow(t.Context(), `select count(*) from pull_request_reviews where repo = 'acme/widgets' and number = 8`).Scan(&reviews); err != nil || reviews != 0 {
		t.Fatalf("#8 keeps %d reviews (%v), want none: an authorless review is no opinion", reviews, err)
	}
	if slices.ContainsFunc(read.PullRequests, func(p WindowPullRequest) bool { return p.Head.Number == 8 }) {
		t.Fatal("ReadWindow answered #8, want no subject from an authorless approval")
	}
	if p := windowFactsOf(t, r, 7); len(p.Reviews) != 1 || slices.Contains(p.Facts.Unread, mergewindow.UnreadReviews) {
		t.Fatalf("#7 = %+v; want alice's approval read beside #8", p)
	}
}

// A settlement's running and queued checks are no failed checks: the pull request stays ready
// while its required checks run.
func TestASettlementsRunningChecksAreNoFailedChecks(t *testing.T) {
	t.Parallel()
	pool, ctx := deliveryTestPool(t)
	seedApprovedSeven(t, ctx, pool, "h1")
	if _, err := RecordWindowEnvelope(ctx, pool, []string{"acme/widgets"},
		`{"kind":"checks","repo":"acme/widgets","number":"7","sha":"h1","failed":{"count":1,"checks":["lint"]},"running":{"count":1,"checks":["ci-ok"]},"queued":{"count":1,"checks":["pr-title"]}}`); err != nil {
		t.Fatal(err)
	}
	p := windowCurrentChecks(t, ctx, pool)
	if want := "checks=h1 failed=[lint] unread=false"; p != want {
		t.Fatalf("the current check observation = %s, want %s", p, want)
	}
}

// GitHub does not deliver webhooks in order, and Dispatch's redelivery sweep sends a failed one
// again minutes later. A push whose before is not the base the row holds is not the next move of
// that base, so a push of b1 delivered after the push of b2 leaves the base at b2; the reconcile,
// not the event, settles a base no push extends.
func TestALatePushDoesNotMoveTheBaseBack(t *testing.T) {
	t.Parallel()
	pool, ctx := deliveryTestPool(t)
	if _, err := pool.Exec(ctx, `
		insert into merge_window_repositories (repo, default_branch, base_sha, required_checks, read_at)
		values ('acme/widgets', 'main', 'b1', '{}', now())`); err != nil {
		t.Fatal(err)
	}
	for _, push := range []string{
		`{"kind":"push","repo":"acme/widgets","ref":"refs/heads/main","before":"b1","after":"b2"}`,
		`{"kind":"push","repo":"acme/widgets","ref":"refs/heads/main","before":"b0","after":"b1"}`, // the push of b1, delivered late
	} {
		if _, err := RecordWindowEnvelope(ctx, pool, []string{"acme/widgets"}, push); err != nil {
			t.Fatal(err)
		}
	}
	var base string
	if err := pool.QueryRow(ctx, `select base_sha from merge_window_repositories where repo = 'acme/widgets'`).Scan(&base); err != nil {
		t.Fatal(err)
	}
	if base != "b2" {
		t.Fatalf("base_sha = %s after the push of b2 and a late push of b1, want b2", base)
	}
}
