package delivery_test

import (
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/delivery"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow/mergewindowtest"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
)

// An approval no writers-only read has settled leaves a pull request's reviews unread, and that
// state ranks below the two facts the window judges before any review: a queue place and the
// repository's read bound. #1 is queued when a review event makes its reviews unread, and keeps
// its Queued success. Once it leaves the queue, it is Not judged on its reviews. Past
// GitHubReadBound with no complete read, #1 gets the verdict of #2, whose approval a writers-only
// read returned: the same kind, conclusion and title, which names the read and never the reviews.
// Negative control: a window.judge that judges unread reviews before the queue place gives the
// queued head "Not judged: the reviews of #1"; one that judges them before the read bound names
// the reviews of #1 past the bound, where #2's verdict names the read.
func TestAnUnsettledApprovalKeepsQueueAndStaleReadPrecedence(t *testing.T) {
	h := mergewindowtest.NewHarness(t, storetest.Open(t))
	h.Issue("ACME-1", "ACME", 1, "A")
	h.Issue("ACME-2", "ACME", 2, "A")
	base := h.Origin.SHA("main")
	one := h.Commit(base, "change one", map[string]string{"one.txt": "one\n"})
	two := h.Commit(base, "change two", map[string]string{"two.txt": "two\n"})
	h.Open(1, "ACME-1", one, "one", "main")
	h.Open(2, "ACME-2", two, "two", "main")
	for _, p := range []struct {
		n    int
		head string
	}{{1, one}, {2, two}} {
		h.Approve(p.n, p.head)
		h.Settle(p.n, p.head)
	}
	// verdict is the window's verdict of head, judged from the snapshot the evaluator loads.
	verdict := func(when, head string) mergewindow.HeadVerdict {
		t.Helper()
		snapshot, err := delivery.LoadWindowSnapshot(t.Context(), h.Store.Pool, mergewindowtest.Repo, h.Clock.Now())
		if err != nil {
			t.Fatal(err)
		}
		verdicts := mergewindow.Evaluate(snapshot, nil).Heads
		i := slices.IndexFunc(verdicts, func(v mergewindow.HeadVerdict) bool { return v.Head == head })
		if i < 0 || len(verdicts[i].PullRequests) != 1 {
			t.Fatalf("%s: no verdict of one pull request at %s in %+v", when, head, verdicts)
		}
		return verdicts[i]
	}
	// posted runs one pass of the evaluator and answers the run it posted at head.
	posted := func(when, head string) mergewindowtest.PostedCheckRun {
		t.Helper()
		h.Pass()
		run, ok := h.GitHub.LatestCheckRun(head)
		if !ok {
			t.Fatalf("%s: the window posted no run at %s", when, head)
		}
		return run
	}
	// reviewsUnread is whether ReadWindow answers pull request n with its reviews unread.
	reviewsUnread := func(when string, n int) bool {
		t.Helper()
		read, err := delivery.ReadWindow(t.Context(), h.Store.Pool, mergewindowtest.Repo)
		if err != nil {
			t.Fatal(err)
		}
		i := slices.IndexFunc(read.PullRequests, func(p delivery.WindowPullRequest) bool { return p.Head.Number == n })
		if i < 0 {
			t.Fatalf("%s: ReadWindow answered no #%d: %+v", when, n, read.PullRequests)
		}
		return read.PullRequests[i].Facts != nil && slices.Contains(read.PullRequests[i].Facts.Unread, mergewindow.UnreadReviews)
	}
	// unsettle delivers a later approval of alice's at #1's head. Its event proves no write
	// access, so #1's reviews are unread until a writers-only read returns it; no read runs here.
	reviewID := 900
	unsettle := func(when string) {
		t.Helper()
		reviewID++
		h.Deliver(map[string]any{"kind": "review", "action": "submitted", "number": "1", "author": "alice", "review_id": strconv.Itoa(reviewID),
			"state": "approved", "commit_id": one, "head_sha": one, "submitted_at": time.Now().UTC().Add(time.Hour).Format(time.RFC3339Nano)})
		if !reviewsUnread(when, 1) {
			t.Fatalf("%s: #1's reviews are read after an approval no writers-only read returned", when)
		}
	}

	h.Enqueue(1)
	if run := posted("queued", one); run.Conclusion != "success" || run.Title != "In the merge queue: #1 lands" {
		t.Fatalf("#1's run once queued = %+v, want success In the merge queue: #1 lands", run)
	}
	unsettle("queued")
	if v := verdict("queued, its reviews unread", one); v.Conclusion != "success" || v.PullRequests[0].Kind != mergewindow.Queued {
		t.Fatalf("#1 queued with its reviews unread = %+v, want Queued and success", v)
	}
	if run := posted("queued, its reviews unread", one); run.Conclusion != "success" || run.Title != "In the merge queue: #1 lands" {
		t.Fatalf("#1's run queued with its reviews unread = %+v, want success In the merge queue: #1 lands", run)
	}

	// The dequeue's refresh reads the writers' reviews, which settles the approval; a later one
	// leaves them unread again.
	h.Dequeue(1)
	unsettle("dequeued")
	if run := posted("dequeued, its reviews unread", one); run.Conclusion != "failure" || run.Title != "Not judged: the reviews of #1" {
		t.Fatalf("#1's run out of the queue with its reviews unread = %+v, want failure Not judged: the reviews of #1", run)
	}

	h.Clock.Advance(mergewindow.GitHubReadBound + time.Second)
	if !reviewsUnread("past the read bound", 1) || reviewsUnread("past the read bound", 2) {
		t.Fatal("past the read bound, want #1's reviews unread and #2's approval read")
	}
	unsettled, settled := verdict("past the read bound", one), verdict("past the read bound", two)
	if unsettled.Conclusion != settled.Conclusion || unsettled.Title != settled.Title || unsettled.PullRequests[0].Kind != settled.PullRequests[0].Kind {
		t.Fatalf("past the read bound, #1 with its reviews unread = %+v, want the verdict of #2, whose approval was read: %+v", unsettled, settled)
	}
	if !strings.Contains(unsettled.Title, "GitHub not read since ") || strings.Contains(unsettled.Title, "reviews") {
		t.Fatalf("past the read bound, #1's title = %q, want the repository's unread read and not its reviews", unsettled.Title)
	}
	runOne, runTwo := posted("past the read bound", one), posted("past the read bound", two)
	if runOne.Conclusion != runTwo.Conclusion || runOne.Title != runTwo.Title || runOne.Title != unsettled.Title {
		t.Fatalf("past the read bound, #1's run = %+v, want #2's run %+v, titled %q", runOne, runTwo, unsettled.Title)
	}
}
