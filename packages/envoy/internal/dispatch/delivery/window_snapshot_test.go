package delivery_test

import (
	"slices"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/delivery"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow/conflicts"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow/mergewindowtest"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
)

func TestWindowSnapshotConsumesSelectedLayer(t *testing.T) {
	h := mergewindowtest.NewHarness(t, storetest.Open(t))
	h.Issue("ACME-1", "ACME", 3, "A")
	h.Issue("ACME-2", "ACME", 1, "B")
	base := h.Origin.SHA("main")
	localHead := h.Commit(base, "local layer", map[string]string{"s.txt": "local\n"})
	h.OpenFrom(1, "ACME-1", base, "shared", "main", "")
	h.OpenFrom(2, "ACME-2", localHead, "shared", "main", mergewindowtest.Repo)
	h.Approve(1, base)
	h.Settle(1, base)
	h.Approve(2, localHead)
	h.Settle(2, localHead)
	snapshot, err := delivery.LoadWindowSnapshot(t.Context(), h.Store.Pool, mergewindowtest.Repo, h.Clock.Now())
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.PullRequests) != 2 {
		t.Fatalf("snapshot = %+v", snapshot)
	}
	unknown, local := snapshot.PullRequests[0], snapshot.PullRequests[1]
	if unknown.HeadRef != "" || local.HeadRef != "shared" {
		t.Fatalf("adapter independently selected a different branch: %+v", snapshot.PullRequests)
	}
	if !local.Rank.Known || local.Rank.IssueKey != "ACME-2" || local.Rank.Priority == nil || *local.Rank.Priority != 1 {
		t.Fatalf("selected layer's issue basis = %+v", local.Rank)
	}
}

// Negative control: a loader that drops pull_request_window_facts.queue_head gives QueueHead "".
func TestWindowSnapshotCarriesTheQueueHead(t *testing.T) {
	h := mergewindowtest.NewHarness(t, storetest.Open(t))
	h.Issue("ACME-1", "ACME", 1, "A")
	base := h.Origin.SHA("main")
	headA := h.Commit(base, "head A", map[string]string{"s.txt": "a\n"})
	headB := h.Commit(headA, "head B", map[string]string{"s.txt": "b\n"})
	h.Open(1, "ACME-1", headA, "b1", "main")
	h.Enqueue(1)
	// Deliver a push to headB with no queue read since, so the head row moves while the queue fact
	// still records the head the last queue read found queued.
	h.Deliver(map[string]any{
		"kind": "pr", "action": "synchronize", "number": "1",
		"head_sha": headB, "head_ref": "b1", "base_ref": "main",
		"draft": "false", "issue_key": "ACME-1", "title": "feat: pull request 1",
		"head_repo": mergewindowtest.Repo,
	})
	snapshot, err := delivery.LoadWindowSnapshot(t.Context(), h.Store.Pool, mergewindowtest.Repo, h.Clock.Now())
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.PullRequests) != 1 {
		t.Fatalf("snapshot = %+v", snapshot)
	}
	pr := snapshot.PullRequests[0]
	if pr.Head != headB || pr.QueueHead != headA || !slices.Contains(pr.Unread, mergewindow.UnreadQueue) {
		t.Fatalf("pr = %+v; want Head=%s QueueHead=%s Unread containing %q", pr, headB, headA, mergewindow.UnreadQueue)
	}
}

// TestTheSnapshotHoldsAPullRequestWithAPendingQueueMove proves that ReadWindow answers a pull
// request whose queue move no read has answered, though no writer approved it: #2's enqueued
// event leaves its queue place unread, so the evaluator asks the ready #1 and #3 about it at any
// rank, and #1, whose change conflicts with #2's, gets no new success while #3 passes.
// Negative control: with windowSubject keeping only an approved, queued or reviews-unread pull
// request, #2 is not in the snapshot, Needed asks nothing about it, and #1 passes.
func TestTheSnapshotHoldsAPullRequestWithAPendingQueueMove(t *testing.T) {
	h := mergewindowtest.NewHarness(t, storetest.Open(t))
	h.Issue("ACME-1", "ACME", 1, "A")
	h.Issue("ACME-2", "ACME", 3, "A")
	h.Issue("ACME-3", "ACME", 1, "B")
	base := h.Origin.SHA("main")
	head1 := h.Commit(base, "head 1", map[string]string{"s.txt": "one\n"})
	head2 := h.Commit(base, "head 2", map[string]string{"s.txt": "two\n"})
	head3 := h.Commit(base, "head 3", map[string]string{"t.txt": "three\n"})
	h.Open(1, "ACME-1", head1, "b1", "main")
	h.Approve(1, head1)
	h.Settle(1, head1)
	h.Open(3, "ACME-3", head3, "b3", "main")
	h.Approve(3, head3)
	h.Settle(3, head3)
	h.Open(2, "ACME-2", head2, "b2", "main")
	// GitHub queues #2 and sends its enqueued event. Deliver records the event and drives no
	// refresh (Enqueue, TryQueue, Push and Approve do), and nothing after it reads the queue, so
	// the move stays pending: queue_request set and queued false.
	h.GitHub.Edit(2, func(p *mergewindowtest.Pull) { p.Queued = true })
	h.Deliver(map[string]any{
		"kind": "pr", "action": "enqueued", "number": "2",
		"head_sha": head2, "head_ref": "b2", "base_ref": "main",
		"draft": "false", "issue_key": "ACME-2", "title": "feat: pull request 2",
		"head_repo": mergewindowtest.Repo,
	})
	snapshot, err := delivery.LoadWindowSnapshot(t.Context(), h.Store.Pool, mergewindowtest.Repo, h.Clock.Now())
	if err != nil {
		t.Fatal(err)
	}
	at := slices.IndexFunc(snapshot.PullRequests, func(p mergewindow.PullRequest) bool { return p.Number == 2 })
	if at < 0 {
		t.Fatalf("#2 is not in the snapshot: %+v", snapshot.PullRequests)
	}
	if pr := snapshot.PullRequests[at]; pr.Queued || len(pr.Approvals) != 0 || !slices.Contains(pr.Unread, mergewindow.UnreadQueue) {
		t.Fatalf("#2 = %+v; want Queued false, no approvals and Unread containing %q", pr, mergewindow.UnreadQueue)
	}
	needed := mergewindow.Needed(snapshot)
	conflicting := conflicts.Question{Head: head1, Protected: head2}
	for _, want := range []conflicts.Question{conflicting, {Head: head3, Protected: head2}} {
		if !slices.Contains(needed, want) {
			t.Fatalf("Needed = %+v; want it to ask %+v", needed, want)
		}
	}
	answers := mergewindow.Answers{}
	for _, q := range needed {
		answer := conflicts.Answer{Question: q, Verdict: conflicts.VerdictClean, Files: []string{}, Method: conflicts.MethodVersion}
		if q == conflicting {
			answer.Verdict, answer.Files = conflicts.VerdictConflict, []string{"s.txt"}
		}
		answers[mergewindow.ConflictKey{Base: snapshot.BaseSHA, Below: q.Below, Head: q.Head, Protected: q.Protected}] = answer
	}
	verdicts := mergewindow.Evaluate(snapshot, answers).Heads
	for _, want := range []mergewindow.HeadVerdict{
		{Head: head1, Conclusion: "failure", Title: "Not judged: the state of #2"},
		{Head: head3, Conclusion: "success", Title: "No ready pull request of higher delivery rank conflicts with #3"},
	} {
		k := slices.IndexFunc(verdicts, func(v mergewindow.HeadVerdict) bool { return v.Head == want.Head })
		if k < 0 || verdicts[k].Conclusion != want.Conclusion || verdicts[k].Title != want.Title {
			t.Fatalf("verdicts = %+v; want %s at %s titled %q", verdicts, want.Conclusion, want.Head, want.Title)
		}
	}
}

// A reviewer's later approval overwrites the one a writers-only read returned, and its event
// proves no write access, so until the refresh reads it again the pull request holds an approval
// no writers-only read has returned: #1 is still a subject of the window, with its reviews unread,
// and the head #1 shares with #2 is judged Not judged, never Free on #2's verdict alone; once the
// writers-only read returns the approval the head is Free again. The same holds for an approval
// of mallory, an account that cannot write, beside alice's approval a writers-only read returned:
// #1 and the shared head are Not judged until the refresh, whose writers-only read leaves
// mallory's review out, and then Free on alice's. #3, whose change to s.txt conflicts with #1's
// and which ranks below #1 and above #2, is held by #1 while #1 is ready, and Not judged on the
// state of #1 while #1's reviews are unread, as the window judges it with the real conflict
// worker: #2 ranks below #3 and holds nothing of it. Negative control: a window that leaves #1
// out while no counted approval stands judges the shared head Free on #2 alone, the success
// GitHub's queue can take #2 on, landing #1's change unjudged, and #3 Free; one that ignores
// mallory's approval judges #1 and the shared head Free before the refresh.
func TestAReapprovalNoWritersOnlyReadReturnedLeavesItsHeadNotJudged(t *testing.T) {
	h := mergewindowtest.NewHarness(t, storetest.Open(t))
	h.Issue("ACME-1", "ACME", 1, "A")
	h.Issue("ACME-2", "ACME", 2, "B")
	h.Issue("ACME-3", "ACME", 1, "B")
	base := h.Origin.SHA("main")
	head := h.Commit(base, "shared change", map[string]string{"s.txt": "shared\n"})
	lower := h.Commit(base, "lower change", map[string]string{"s.txt": "lower\n"})
	h.Open(1, "ACME-1", head, "one", "main")
	h.Open(2, "ACME-2", head, "two", "main")
	for _, n := range []int{1, 2} {
		h.Approve(n, head)
		h.Settle(n, head)
	}
	judge := func(when string) mergewindow.HeadVerdict {
		t.Helper()
		snapshot, err := delivery.LoadWindowSnapshot(t.Context(), h.Store.Pool, mergewindowtest.Repo, h.Clock.Now())
		if err != nil {
			t.Fatal(err)
		}
		verdicts := mergewindow.Evaluate(snapshot, nil).Heads
		i := slices.IndexFunc(verdicts, func(v mergewindow.HeadVerdict) bool { return v.Head == head })
		if i < 0 {
			t.Fatalf("%s: no verdict of the shared head in %+v", when, verdicts)
		}
		return verdicts[i]
	}
	kinds := func(v mergewindow.HeadVerdict) map[int]mergewindow.VerdictKind {
		kinds := map[int]mergewindow.VerdictKind{}
		for _, p := range v.PullRequests {
			kinds[p.Number] = p.Kind
		}
		return kinds
	}
	// refresh is the writers-only refresh a review event wakes (WindowReconcile.Refresh).
	refresh := func(when string) {
		t.Helper()
		if err := delivery.NewWindowReconcile(h.Store.Pool, h.GitHubClient(), h.CI, []string{mergewindowtest.Repo}, nil).Refresh(t.Context()); err != nil {
			t.Fatalf("%s: the writers-only refresh: %v", when, err)
		}
	}
	// posted runs one pass of the evaluator, which asks the real conflict worker, and requires the
	// run it posted at at.
	posted := func(when, at, conclusion, title string) {
		t.Helper()
		h.Pass()
		run, ok := h.GitHub.LatestCheckRun(at)
		if !ok || run.Conclusion != conclusion || run.Title != title {
			t.Fatalf("%s: the window's run at %s = %+v (posted %t), want %s %q", when, at, run, ok, conclusion, title)
		}
	}
	if v := judge("approved"); v.Conclusion != "success" || kinds(v)[1] != mergewindow.Free || kinds(v)[2] != mergewindow.Free {
		t.Fatalf("the shared head with both approvals read = %+v, want #1 and #2 Free", v)
	}

	// mallory, who cannot write to the repository, approves #1 beside alice's approval: GitHub
	// holds her review, which a writers-only read leaves out, and its event records it.
	nonWriterAt := time.Now().UTC()
	h.GitHub.Edit(1, func(p *mergewindowtest.Pull) {
		p.Approvals = append(slices.Clone(p.Approvals), mergewindowtest.Review{Reviewer: "mallory", Commit: head, ID: 98, SubmittedAt: nonWriterAt})
	})
	h.Deliver(map[string]any{"kind": "review", "action": "submitted", "number": "1", "author": "mallory", "review_id": "98",
		"state": "approved", "commit_id": head, "head_sha": head, "submitted_at": nonWriterAt.Format(time.RFC3339Nano)})
	if v := judge("approved by a non-writer"); v.Conclusion != "failure" || v.Title != "Not judged: the reviews of #1" || kinds(v)[1] != mergewindow.NotJudged {
		t.Fatalf("the shared head with a non-writer's approval of #1 not read = %+v, want it and #1 Not judged on #1's reviews", v)
	}
	refresh("the non-writer's approval")
	if v := judge("the non-writer's approval left out"); v.Conclusion != "success" || kinds(v)[1] != mergewindow.Free || kinds(v)[2] != mergewindow.Free {
		t.Fatalf("the shared head once the writers-only read left the non-writer's approval out = %+v, want #1 and #2 Free on alice's", v)
	}

	h.Open(3, "ACME-3", lower, "three", "main")
	h.Approve(3, lower)
	h.Settle(3, lower)
	posted("#3 beside a ready #1", lower, "failure", "Held by #1")

	// alice approves #1 again: GitHub holds her new review, and its event overwrites the row the
	// writers-only read wrote; the refresh it wakes has not run yet.
	at := time.Now().UTC().Add(time.Minute)
	h.GitHub.Edit(1, func(p *mergewindowtest.Pull) {
		p.Approvals = []mergewindowtest.Review{{Reviewer: "alice", Commit: head, WriteAccess: true, ID: 99, SubmittedAt: at}}
	})
	h.Deliver(map[string]any{"kind": "review", "action": "submitted", "number": "1", "author": "alice", "review_id": "99",
		"state": "approved", "commit_id": head, "head_sha": head, "submitted_at": at.Format(time.RFC3339Nano)})
	read, err := delivery.ReadWindow(t.Context(), h.Store.Pool, mergewindowtest.Repo)
	if err != nil {
		t.Fatal(err)
	}
	i := slices.IndexFunc(read.PullRequests, func(p delivery.WindowPullRequest) bool { return p.Head.Number == 1 })
	if i < 0 {
		t.Fatalf("ReadWindow after the re-approval answered no #1: %+v", read.PullRequests)
	}
	if f := read.PullRequests[i].Facts; f == nil || !slices.Contains(f.Unread, mergewindow.UnreadReviews) {
		t.Fatalf("#1's facts after the re-approval = %+v, want its reviews unread", f)
	}
	if v := judge("re-approved"); v.Conclusion == "success" || kinds(v)[1] != mergewindow.NotJudged {
		t.Fatalf("the shared head after the re-approval = %+v, want #1 Not judged and no success", v)
	}
	posted("#3 while #1's re-approval is not read", lower, "failure", "Not judged: the state of #1")

	refresh("the re-approval")
	if v := judge("read again"); v.Conclusion != "success" || kinds(v)[1] != mergewindow.Free || kinds(v)[2] != mergewindow.Free {
		t.Fatalf("the shared head once the writers-only read returned the approval = %+v, want #1 and #2 Free", v)
	}
	posted("#3 once #1's re-approval is read", lower, "failure", "Held by #1")
}
