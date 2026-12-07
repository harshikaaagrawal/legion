package delivery_test

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"github.com/sjawhar/envoy/internal/dispatch/delivery"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow/mergewindowtest"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/logtest"
)

// TestWindowReconcileFindsEveryOpenPullRequest proves that one reconcile pass finds the window's
// subjects in GitHub's list of open pull requests, two pages of it here, where none of them is in
// the search (StaleSearch) or in Dispatch's review rows: each approval is GitHub's alone
// (GitHub.Edit), and no review event brought it. #1, approved at its head, gets a verdict, is
// ready and holds the lower-ranked #2, whose change to s.txt conflicts with its own. #102, which
// the list answers on its second page behind 98 pull requests that no one approved and Dispatch
// holds no row of, is approved only at an earlier commit that its head does not carry, since the
// change after it is no merge of the base: it gets a verdict and is not ready, so it holds nothing
// of #2, whose change to u.txt conflicts with its own. #3, open and no draft, with its reviews read,
// no approval at any commit and no queue place, gets no verdict. The pass's log line names the two
// pages of the list it read.
// Negative control: each break below fails the subtest that names what it breaks. A reconcile
// that finds its subjects in the search and the review rows alone gives #1 no verdict
// and no hold on #2 (and #102 no verdict, and it reads no page of the list); an approval at an
// earlier commit counted as one at the head makes #102 ready and a holder of #2; a reconcile that
// reads only the list's first page (and logs that one page) and one that records from the list
// only the pull requests approved at their head give #102 no verdict; and a window that takes
// every open pull request as a subject, in ReadWindow's rule and in mergewindow's together,
// gives #3 one.
func TestWindowReconcileFindsEveryOpenPullRequest(t *testing.T) {
	t.Parallel()
	h := mergewindowtest.NewHarness(t, storetest.Open(t))
	h.Issue("ACME-1", "ACME", 1, "A")
	h.Issue("ACME-2", "ACME", 3, "A")
	h.Issue("ACME-3", "ACME", 1, "C")
	h.Issue("ACME-4", "ACME", 1, "B")
	base := h.Origin.SHA("main")
	head1 := h.Commit(base, "head 1", map[string]string{"s.txt": "one\n"})
	head2 := h.Commit(base, "head 2", map[string]string{"s.txt": "two\n", "u.txt": "two\n"})
	head3 := h.Commit(base, "head 3", map[string]string{"w.txt": "three\n"})
	earlier := h.Commit(base, "head 102, approved", map[string]string{"x.txt": "one hundred and two\n"})
	head102 := h.Commit(earlier, "head 102, after its approval", map[string]string{"u.txt": "one hundred and two\n"})
	// approve is alice's approval of pull request n at commit as GitHub holds it, alice an account
	// that can write to the repository; no review event reaches Dispatch.
	approve := func(n int, commit string) {
		h.GitHub.Edit(n, func(p *mergewindowtest.Pull) {
			p.Approvals = []mergewindowtest.Review{{Reviewer: "alice", Commit: commit, WriteAccess: true}}
		})
	}
	h.Open(1, "ACME-1", head1, "b1", "main")
	approve(1, head1)
	h.Settle(1, head1)
	h.Open(2, "ACME-2", head2, "b2", "main")
	approve(2, head2)
	h.Settle(2, head2)
	h.Open(3, "ACME-3", head3, "b3", "main")
	h.Settle(3, head3)
	for n := 4; n <= 101; n++ {
		h.GitHub.SetPull(mergewindowtest.Pull{Number: n, Head: fmt.Sprintf("%040x", n), HeadRef: fmt.Sprintf("b%d", n), BaseRef: "main"})
	}
	h.Open(102, "ACME-4", head102, "b102", "main")
	approve(102, earlier)
	h.Settle(102, head102)
	h.GitHub.StaleSearch()

	var logs logtest.Buffer
	reconcile := delivery.NewWindowReconcile(h.Store.Pool, h.GitHubClient(), h.CI, []string{mergewindowtest.Repo}, slog.New(slog.NewJSONHandler(&logs, nil)))
	if err := reconcile.Pass(t.Context()); err != nil {
		t.Fatalf("the window reconcile: %v", err)
	}
	h.Pass()

	// verdict is the run the window posted at head, of the pull request name, which must be a
	// verdict: a run, and no "Not judged: " one.
	verdict := func(t *testing.T, name, head string) mergewindowtest.PostedCheckRun {
		t.Helper()
		run, ok := h.GitHub.LatestCheckRun(head)
		if !ok {
			t.Fatalf("%s got no verdict: the window posted no run at its head %s", name, head)
		}
		if strings.HasPrefix(run.Title, "Not judged: ") {
			t.Fatalf("%s got no verdict: its run is %q\n%s", name, run.Title, run.Summary)
		}
		return run
	}
	// lineOf is pull request n's line of run's summary, or "" where the summary has none.
	lineOf := func(run mergewindowtest.PostedCheckRun, n int) string {
		for line := range strings.SplitSeq(run.Summary, "\n\n") {
			if strings.HasPrefix(line, fmt.Sprintf("#%d (", n)) {
				return line
			}
		}
		return ""
	}
	// heldBy is the holders run's title names, none where it is no hold.
	heldBy := func(run mergewindowtest.PostedCheckRun) []string {
		names, held := strings.CutPrefix(run.Title, "Held by ")
		if !held {
			return nil
		}
		return strings.Split(names, ", ")
	}

	t.Run("a pull request approved at its head, which the search leaves out, gets a verdict and holds a lower-ranked one", func(t *testing.T) {
		run1 := verdict(t, "#1", head1)
		if line := lineOf(run1, 1); !strings.Contains(line, "; approved at "+head1[:7]+")") {
			t.Errorf("#1's line = %q; want #1 ready, approved at %s", line, head1[:7])
		}
		run2 := verdict(t, "#2", head2)
		if line := lineOf(run2, 2); run2.Conclusion != "failure" || !slices.Contains(heldBy(run2), "#1") || !strings.Contains(line, "would add a conflict to #1 (") {
			t.Errorf("#2's run = %s %q\n%s\nwant a failure held by #1, whose change to s.txt #2's conflicts with", run2.Conclusion, run2.Title, run2.Summary)
		}
	})
	t.Run("a second-page pull request approved only at an earlier commit gets a verdict and is not ready", func(t *testing.T) {
		run102 := verdict(t, "#102", head102)
		if line := lineOf(run102, 102); !strings.Contains(line, "; not ready)") {
			t.Errorf("#102's line = %q; want #102 not ready: its head %s does not carry its approval at %s", line, head102[:7], earlier[:7])
		}
		run2, ok := h.GitHub.LatestCheckRun(head2)
		if !ok {
			t.Fatalf("the window posted no run at #2's head %s", head2)
		}
		if slices.Contains(heldBy(run2), "#102") || strings.Contains(run2.Summary, "conflict to #102 (") {
			t.Errorf("#2's run = %s %q\n%s\nwant #102, which is not ready, to hold nothing of #2, though their changes to u.txt conflict", run2.Conclusion, run2.Title, run2.Summary)
		}
	})
	t.Run("an open pull request with no approval and no queue place gets no verdict", func(t *testing.T) {
		var state, factsHead string
		var draft *bool
		var queued, queueDue bool
		var unread []string
		var reviews int
		if err := h.Store.Pool.QueryRow(t.Context(), `
			select h.state, f.head_sha, f.draft, f.queued, f.queue_request is not null, f.unread,
				(select count(*) from pull_request_reviews r where r.repo = f.repo and r.number = f.number)
			from pull_request_window_facts f join pull_request_heads h on lower(h.repo) = lower(f.repo) and h.number = f.number
			where f.repo = $1 and f.number = 3`, mergewindowtest.Repo).Scan(&state, &factsHead, &draft, &queued, &queueDue, &unread, &reviews); err != nil {
			t.Fatalf("#3's head row and facts: %v", err)
		}
		if state != "open" || factsHead != head3 || draft == nil || *draft || queued || queueDue || slices.Contains(unread, mergewindow.UnreadReviews) || reviews != 0 {
			t.Fatalf("#3 is %s, its facts at %s, draft %v, queued %t, a queue read due %t, unread %v, with %d reviews; want it open, its facts at %s, no draft, out of the queue, its reviews read and none of them",
				state, factsHead, draft, queued, queueDue, unread, reviews, head3)
		}
		if run, ok := h.GitHub.LatestCheckRun(head3); ok {
			t.Errorf("#3 got a verdict: %s %q\n%s", run.Conclusion, run.Title, run.Summary)
		}
	})
	t.Run("the pass's cost names the list pages it read", func(t *testing.T) {
		const message = "dispatch: merge window reconcile pass"
		lines := strings.Split(strings.TrimSpace(logs.Lines(message)), "\n")
		if len(lines) != 1 {
			t.Fatalf("the reconcile logged %d lines %q, want one: %q", len(lines), message, lines)
		}
		var logged struct {
			OpenPages int `json:"open_pages"`
		}
		if err := json.Unmarshal([]byte(lines[0]), &logged); err != nil {
			t.Fatalf("the pass's line %q: %v", lines[0], err)
		}
		if logged.OpenPages != 2 {
			t.Errorf("the pass logged %d pages of the open pull request list, want 2: #1 to #100, then #101 and #102\n%s", logged.OpenPages, lines[0])
		}
	})
}
