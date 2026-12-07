package delivery

import (
	"slices"
	"testing"

	"github.com/sjawhar/envoy/internal/dispatch/mergewindow"
)

// A newly discovered approved pull request still gets a Not judged verdict when
// its review list exceeds the bound. No review event has created its facts row.
func TestAReviewPageBoundKeepsANewSubjectWithUnreadReviews(t *testing.T) {
	t.Parallel()
	r, fake := newWindowTestReconcile(t, &windowTestCI{present: true})
	pull := windowTestPull(7, "main")
	pull["latestOpinionatedReviews"].(map[string]any)["pageInfo"] = map[string]any{"hasNextPage": true, "endCursor": "page-0"}
	fake.mu.Lock()
	fake.pulls, fake.endlessReviews = []map[string]any{pull}, true
	fake.mu.Unlock()
	if err := r.Pass(t.Context()); err != nil {
		t.Fatalf("the complete pass over the new subject: %v", err)
	}
	read, err := ReadWindow(t.Context(), r.pool, "acme/widgets")
	if err != nil {
		t.Fatal(err)
	}
	i := slices.IndexFunc(read.PullRequests, func(p WindowPullRequest) bool { return p.Head.Number == 7 })
	if i < 0 || read.PullRequests[i].Facts == nil || !slices.Contains(read.PullRequests[i].Facts.Unread, mergewindow.UnreadReviews) {
		t.Fatalf("the approved pull request whose reviews exceeded the bound vanished: ReadWindow=%+v, facts=%q; want #7 with unread reviews", read.PullRequests, factsRow(t, r, 7))
	}
}
