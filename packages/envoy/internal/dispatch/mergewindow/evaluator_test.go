package mergewindow_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/dispatch/githubapp"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow/conflicts"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow/mergewindowtest"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/logtest"
)

// freeTitle is the title of a pass of pull request n.
func freeTitle(n int) string {
	return fmt.Sprintf("No ready pull request of higher delivery rank conflicts with #%d", n)
}

// write is one create or patch a test expects: its method, its head, and for a create its
// conclusion and title.
type write struct{ method, head, conclusion, title string }

func create(head, conclusion, title string) write {
	return write{http.MethodPost, head, conclusion, title}
}
func patch(head string) write { return write{method: http.MethodPatch, head: head} }

// writes reads what the harness's GitHub took since the last read.
type writes struct {
	h    *mergewindowtest.Harness
	seen int
}

// since is every create and patch since the last call.
func (w *writes) since() []mergewindowtest.PostedCheckRun {
	posted := w.h.Posted()
	fresh := posted[w.seen:]
	w.seen = len(posted)
	return fresh
}

// require fails the test unless the creates and patches since the last read are exactly want,
// in any order.
func (w *writes) require(t *testing.T, step string, want ...write) []mergewindowtest.PostedCheckRun {
	t.Helper()
	got := w.since()
	render := func(m, head, conclusion, title string) string {
		if m == http.MethodPatch {
			return "PATCH " + head
		}
		return strings.Join([]string{m, head, conclusion, title}, " ")
	}
	var gotLines, wantLines []string
	for _, p := range got {
		gotLines = append(gotLines, render(p.Method, p.Head, p.Conclusion, p.Title))
	}
	for _, p := range want {
		wantLines = append(wantLines, render(p.method, p.head, p.conclusion, p.title))
	}
	slices.Sort(gotLines)
	slices.Sort(wantLines)
	if !slices.Equal(gotLines, wantLines) {
		var summaries strings.Builder
		for _, p := range got {
			fmt.Fprintf(&summaries, "\n%s %s:\n%s", p.Method, p.Head, p.Summary)
		}
		t.Fatalf("%s: wrote\n  %s\nwant\n  %s%s", step, strings.Join(gotLines, "\n  "), strings.Join(wantLines, "\n  "), summaries.String())
	}
	return got
}

// pair is the harness with pull request #1 (P, issue ACME-1 at P2) and #2 (Q, issue ACME-2 at
// P1), whose changes conflict in s.txt, each opened on main with its checks settled clean; P is
// approved at its head and Q is not.
type pair struct {
	h          *mergewindowtest.Harness
	base, p, q string
	w          *writes
}

// qNotJudgedOnP is the failure Q gets while P's queue place is unread and their changes conflict.
func (x *pair) qNotJudgedOnP() write { return create(x.q, "failure", "Not judged: the state of #1") }

func newPair(t *testing.T) *pair { return newPairWith(t, "s.txt", true) }

// newPairWith is newPair with P's change to pFile, which conflicts with Q's only where it is
// s.txt, and with Q's checks settled only where settleQ says so.
func newPairWith(t *testing.T, pFile string, settleQ bool) *pair {
	h := mergewindowtest.NewHarness(t, storetest.Open(t))
	base := h.Origin.SHA("main")
	x := &pair{h: h, base: base, w: &writes{h: h}}
	x.p = h.Commit(base, "p edits "+pFile, map[string]string{pFile: "p\n"})
	x.q = h.Commit(base, "q edits s", map[string]string{"s.txt": "q\n"})
	h.Issue("ACME-1", "ACME", 2, "M")
	h.Issue("ACME-2", "ACME", 1, "A")
	h.Open(1, "ACME-1", x.p, "b1", "main")
	h.Approve(1, x.p)
	h.Settle(1, x.p)
	h.Open(2, "ACME-2", x.q, "b2", "main")
	if settleQ {
		h.Settle(2, x.q)
	}
	return x
}

func TestEventsRecomputeTouchedVerdicts(t *testing.T) {
	t.Parallel()
	requireDatabaseInCI(t)
	x := newPair(t)
	h, w := x.h, x.w
	h.Pass()
	w.require(t, "start", create(x.p, "success", freeTitle(1)))

	h.Approve(2, x.q)
	h.Pass()
	w.require(t, "1. Q's approval at its head", create(x.p, "failure", "Held by #2"), create(x.q, "success", freeTitle(2)))

	q2 := h.Commit(x.q, "q edits s again", map[string]string{"s.txt": "q2\n"})
	h.Push(2, q2)
	h.Settle(2, q2)
	h.Pass()
	w.require(t, "2. a push to Q", create(x.p, "success", freeTitle(1)), create(q2, "success", freeTitle(2)))

	h.Approve(2, q2)
	h.Pass()
	w.require(t, "3. Q approved again", create(x.p, "failure", "Held by #2"), patch(q2))

	// P stays held: its run's summary names Q's place in the queue, so only that patch is written.
	// The queue read that answers the move reports Q's merge group too, which gets its own success.
	group := h.Enqueue(2)
	h.Pass()
	w.require(t, "4. Q enqueued", patch(x.p), create(q2, "success", queuedTitle(2)),
		create(group, "success", mergeGroupTitle))

	h.Dequeue(2)
	h.Dismiss(2)
	h.Pass()
	w.require(t, "5. Q dequeued, its approval dismissed", create(x.p, "success", freeTitle(1)))

	h.Approve(2, q2)
	h.Pass()
	w.require(t, "6. Q approved again", create(x.p, "failure", "Held by #2"), create(q2, "success", freeTitle(2)))
	h.Issue("ACME-2", "ACME", 3, "A")
	h.Pass()
	// Q, now ranked below P, is held by P in its turn.
	w.require(t, "6. Q's issue moves to P3", create(x.p, "success", freeTitle(1)), create(q2, "failure", "Held by #1"))

	h.Issue("ACME-2", "ACME", 1, "A")
	h.Pass()
	w.require(t, "7. Q's issue back at P1", create(x.p, "failure", "Held by #2"), create(q2, "success", freeTitle(2)))
	// Main takes P's own change to s.txt, so landing P lands nothing Q does not already meet.
	main2 := h.Commit(x.base, "main takes p's s", map[string]string{"s.txt": "p\n"})
	h.PushMain(x.base, main2)
	h.Pass()
	w.require(t, "7. a push to main where the conflict is gone", create(x.p, "success", freeTitle(1)))

	r := h.Commit(x.base, "r adds a file", map[string]string{"r.txt": "r\n"})
	h.Issue("ACME-3", "ACME", 2, "Z")
	h.Open(3, "ACME-3", r, "b3", "main")
	h.Settle(3, r)
	h.Approve(3, r)
	h.Pass()
	w.require(t, "8. an unrelated approval", create(r, "success", freeTitle(3)))
}

func TestReconcileFindsALostEvent(t *testing.T) {
	t.Parallel()
	requireDatabaseInCI(t)
	x := newPair(t)
	h, w := x.h, x.w
	h.Pass()
	w.require(t, "before the reconcile, no approval of Q is known", create(x.p, "success", freeTitle(1)))
	h.GitHub.SetPull(mergewindowtest.Pull{Number: 1, Head: x.p, HeadRef: "b1", BaseRef: "main", Approvals: []mergewindowtest.Review{{Reviewer: "alice", Commit: x.p, WriteAccess: true}}})
	h.GitHub.SetPull(mergewindowtest.Pull{Number: 2, Head: x.q, HeadRef: "b2", BaseRef: "main", Approvals: []mergewindowtest.Review{{Reviewer: "bob", Commit: x.q, WriteAccess: true}}})
	h.Reconcile()
	h.Pass()
	w.require(t, "after the reconcile", create(x.p, "failure", "Held by #2"), create(x.q, "success", freeTitle(2)))
}

// P names a priority in its title, its branch and its label, and its issue is P3: it is held by
// Q, a P1, as any P3 would be.
func TestNoSignalPasses(t *testing.T) {
	t.Parallel()
	requireDatabaseInCI(t)
	h := mergewindowtest.NewHarness(t, storetest.Open(t))
	w := &writes{h: h}
	base := h.Origin.SHA("main")
	p := h.Commit(base, "p edits s", map[string]string{"s.txt": "p\n"})
	q := h.Commit(base, "q edits s", map[string]string{"s.txt": "q\n"})
	h.Issue("ACME-1", "ACME", 3, "M")
	h.Issue("ACME-2", "ACME", 1, "A")
	h.Open(1, "ACME-1", p, "priority/hotfix", "main")
	h.Retitle(1, "[P0] priority hotfix", "priority")
	h.Approve(1, p)
	h.Settle(1, p)
	h.Open(2, "ACME-2", q, "b2", "main")
	h.Approve(2, q)
	h.Settle(2, q)
	h.GitHub.SetPull(mergewindowtest.Pull{Number: 1, Head: p, HeadRef: "priority/hotfix", BaseRef: "main", Title: "[P0] priority hotfix", Labels: []string{"priority"},
		Approvals: []mergewindowtest.Review{{Reviewer: "alice", Commit: p, WriteAccess: true}}})
	h.GitHub.SetPull(mergewindowtest.Pull{Number: 2, Head: q, HeadRef: "b2", BaseRef: "main", Approvals: []mergewindowtest.Review{{Reviewer: "alice", Commit: q, WriteAccess: true}}})
	h.Reconcile()
	h.Pass()
	w.require(t, "a pull request that names a priority everywhere but Dispatch", create(p, "failure", "Held by #2"), create(q, "success", freeTitle(2)))
}

func TestASummaryChangePatchesTheRun(t *testing.T) {
	t.Parallel()
	x := newPair(t)
	h, w := x.h, x.w
	h.Approve(2, x.q)
	h.Pass()
	first := w.require(t, "P held by Q", create(x.p, "failure", "Held by #2"), create(x.q, "success", freeTitle(2)))
	q2 := h.Commit(x.q, "q edits s again", map[string]string{"s.txt": "q2\n"})
	h.Push(2, q2)
	h.Settle(2, q2)
	h.Approve(2, q2)
	h.Pass()
	got := w.require(t, "Q at a new head that still conflicts, approved again", patch(x.p), create(q2, "success", freeTitle(2)))
	held := first[slices.IndexFunc(first, func(p mergewindowtest.PostedCheckRun) bool { return p.Head == x.p })]
	patched := got[slices.IndexFunc(got, func(p mergewindowtest.PostedCheckRun) bool { return p.Head == x.p })]
	if patched.ID != held.ID || patched.Title != "Held by #2" || !strings.Contains(patched.Summary, q2[:7]) {
		t.Fatalf("the patch = %+v; want run %d, still Held by #2, naming Q's new head %s", patched, held.ID, q2[:7])
	}
}

func TestPostsAreBoundedPerPass(t *testing.T) {
	t.Parallel()
	h := mergewindowtest.NewHarness(t, storetest.Open(t))
	h.Clock = clocktest.New(time.Now().UTC().Truncate(time.Microsecond))
	h.Evaluator.Clock = h.Clock
	w := &writes{h: h}
	h.Evaluator.Worker = cleanWorker(t, conflicts.MethodVersion)
	// 61 pull requests with no issue, of equal rank, so no conflict question is asked.
	for n := 1; n <= 61; n++ {
		head := fmt.Sprintf("%040x", n)
		h.Open(n, "", head, fmt.Sprintf("b%d", n), "main")
		h.Approve(n, head)
		h.Settle(n, head)
	}
	before := h.Clock.Now()
	due := h.Pass()
	if got := len(w.since()); got != 60 {
		t.Fatalf("the first pass wrote %d check runs, want 60", got)
	}
	if want := before.Add(time.Minute); !due.Equal(want) {
		t.Fatalf("the first pass is due again at %v, want exactly %v", due, want)
	}
	h.Pass()
	if got := len(w.since()); got != 0 {
		t.Fatalf("a pass inside the same minute wrote %d check runs, want none", got)
	}
	h.Clock.Set(due.Add(-time.Nanosecond))
	if next := h.Pass(); !next.Equal(due) {
		t.Fatalf("just before the minute boundary the retry = %v, want %v", next, due)
	}
	if got := len(w.since()); got != 0 || h.GitHub.Attempts() != 60 {
		t.Fatalf("just before the minute boundary wrote %d runs, attempted %d, want 0 and 60", got, h.GitHub.Attempts())
	}
	h.Clock.Set(due)
	h.Pass()
	if got := w.since(); len(got) != 1 || got[0].Head != fmt.Sprintf("%040x", 61) || h.GitHub.Attempts() != 61 {
		t.Fatalf("at the minute boundary posted %+v, attempted %d, want the 61st head and 61 attempts", got, h.GitHub.Attempts())
	}
}

// Past the hourly cap, a pass posts every failure first and then the successes by delivery rank,
// never more than the hour leaves. #5 and #6 have no
// Dispatch issue and change s.txt, as #1 does, so #1 holds both; #1 to #4 change files of their
// own and are P0 to P3, ranked in the reverse of their heads' order, which is the order Evaluate
// answers and the order a pass without ranks posts in. With four posts left in the hour, the pass
// posts the two holds and then the P0 and the P1, and the pass an hour later the P2 and then the
// P3. Negative control: posting the successes in that arrival order posts the P3 and the P2 first,
// and the test fails.
// Its rows leave one or two posts in the hour for two merge groups, the front one at queue
// position 1 and the back one at 2, beside an ordinary success and a failure where a row has them:
// one post goes to the front group before the back group and before the ordinary success, and to
// a failure before either; two posts go to the failure and then the front group.
func TestEvaluatorPostOrderWithinTheHourlyCap(t *testing.T) {
	t.Parallel()
	requireDatabaseInCI(t)
	h := mergewindowtest.NewHarness(t, storetest.Open(t))
	w := &writes{h: h}
	base := h.Origin.SHA("main")
	heads := make([]string, 7)
	for n := 1; n <= 6; n++ {
		file := fmt.Sprintf("f%d.txt", n)
		if n == 1 || n >= 5 {
			file = "s.txt"
		}
		heads[n] = h.Commit(base, fmt.Sprintf("#%d edits %s", n, file), map[string]string{file: fmt.Sprintf("%d\n", n)})
	}
	// ranked is #1 to #4 from P0 to P3: the reverse of their heads' order.
	ranked := []int{1, 2, 3, 4}
	slices.SortFunc(ranked, func(a, b int) int { return strings.Compare(heads[b], heads[a]) })
	priority := map[int]int{}
	for p, n := range ranked {
		priority[n] = p
	}
	for n := 1; n <= 6; n++ {
		issue := ""
		if n <= 4 {
			issue = fmt.Sprintf("ACME-%d", n)
			h.Issue(issue, "ACME", priority[n], "M")
		}
		h.Open(n, issue, heads[n], fmt.Sprintf("b%d", n), "main")
		h.Approve(n, heads[n])
		h.Settle(n, heads[n])
	}
	if _, err := h.Store.Pool.Exec(t.Context(), `insert into merge_window_post_attempts (installation, attempted_at)
		select 'installation:1', $1 from generate_series(1, $2)`, h.Clock.Now().Add(-30*time.Minute), mergewindow.PostsPerHour-4); err != nil {
		t.Fatalf("spend all but four of the hour's posts: %v", err)
	}
	render := func(posted []mergewindowtest.PostedCheckRun) []string {
		var lines []string
		for _, p := range posted {
			lines = append(lines, p.Conclusion+" "+p.Head+" "+p.Title)
		}
		return lines
	}
	h.Pass()
	first := w.since()
	if len(first) != 4 {
		t.Fatalf("the pass with four posts left in the hour posted %d:\n%s", len(first), strings.Join(render(first), "\n"))
	}
	holds := []string{first[0].Head, first[1].Head}
	slices.Sort(holds)
	wantHolds := []string{heads[5], heads[6]}
	slices.Sort(wantHolds)
	if first[0].Conclusion != "failure" || first[1].Conclusion != "failure" || !slices.Equal(holds, wantHolds) {
		t.Fatalf("the pass posted\n%s\nwant #5's and #6's holds first", strings.Join(render(first), "\n"))
	}
	for k, n := range ranked[:2] {
		if p := first[2+k]; p.Head != heads[n] || p.Conclusion != "success" {
			t.Fatalf("post %d of the pass is %s %s, want #%d (P%d)'s success:\n%s", 3+k, p.Conclusion, p.Head, n, priority[n], strings.Join(render(first), "\n"))
		}
	}
	h.Clock.Advance(time.Hour)
	// The reconcile read the repository again meanwhile, so the window judges it as read.
	if _, err := h.Store.Pool.Exec(t.Context(), `update merge_window_repositories set read_at = $1`, h.Clock.Now()); err != nil {
		t.Fatalf("read the repository again: %v", err)
	}
	h.Pass()
	rest := w.since()
	if len(rest) != 2 || rest[0].Head != heads[ranked[2]] || rest[1].Head != heads[ranked[3]] {
		t.Fatalf("the pass an hour later posted\n%s\nwant #%d (P2) and then #%d (P3)", strings.Join(render(rest), "\n"), ranked[2], ranked[3])
	}

	for _, row := range []struct {
		name              string
		slots             int
		failure, ordinary bool
		want              []string
	}{
		{name: "groups_only_one_slot", slots: 1, want: []string{"front"}},
		{name: "group_before_ordinary_one_slot", slots: 1, ordinary: true, want: []string{"front"}},
		{name: "failure_takes_last_slot", slots: 1, failure: true, ordinary: true, want: []string{"failure"}},
		{name: "failure_then_front_group_two_slots", slots: 2, failure: true, ordinary: true, want: []string{"failure", "front"}},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			h := mergewindowtest.NewHarness(t, storetest.Open(t))
			w := &writes{h: h}
			front, back := strings.Repeat("f", 40), strings.Repeat("a", 40)
			ordinary, failure := strings.Repeat("b", 40), strings.Repeat("c", 40)
			s := mergewindow.Snapshot{
				Repo:           mergewindowtest.Repo,
				DefaultBranch:  "main",
				BaseSHA:        h.Origin.SHA("main"),
				RequiredChecks: []string{"ci-ok"},
				MergeGroups:    []string{front, back},
				Queue:          []mergewindow.QueueEntry{{Group: back, Position: 2}, {Group: front, Position: 1}},
			}
			if row.ordinary {
				s.PullRequests = append(s.PullRequests, pull(1, issueRank(0, "ACME", "A"), atHead(ordinary), failedChecks))
			}
			if row.failure {
				s.PullRequests = append(s.PullRequests, pull(2, mergewindow.DeliveryRank{Unread: "the Dispatch issue of #2"}, atHead(failure), failedChecks))
			}
			h.Evaluator.Load = func(context.Context, string, time.Time) (mergewindow.Snapshot, error) { return s, nil }
			h.Exec(`insert into merge_window_post_attempts (installation, attempted_at)
				select 'installation:1', $1 from generate_series(1, $2)`, h.Clock.Now().Add(-30*time.Minute), mergewindow.PostsPerHour-row.slots)
			h.Pass()
			label := map[string]string{front: "front", back: "back", ordinary: "ordinary", failure: "failure"}
			var got []string
			for _, post := range w.since() {
				got = append(got, label[post.Head])
				conclusion := "success"
				if post.Head == failure {
					conclusion = "failure"
				}
				if post.Method != http.MethodPost || post.Conclusion != conclusion {
					t.Fatalf("posted %+v, want a create concluding %s", post, conclusion)
				}
			}
			if !slices.Equal(got, row.want) || h.GitHub.Attempts() != row.slots {
				t.Fatalf("with %d slots posted %v in %d attempts, want %v", row.slots, got, h.GitHub.Attempts(), row.want)
			}
		})
	}
}

// A group destroyed while its acknowledgement waits for a budget slot is no longer a subject.
// The retry reloads live groups rather than publishing the old pass's success.
func TestEvaluatorDoesNotPostAGroupDestroyedDuringBudgetWait(t *testing.T) {
	t.Parallel()
	h := mergewindowtest.NewHarness(t, storetest.Open(t))
	h.Clock = clocktest.New(time.Now().UTC().Truncate(time.Microsecond))
	h.Evaluator.Clock = h.Clock
	w := &writes{h: h}
	group := strings.Repeat("f", 40)
	h.MergeGroup(group)
	start := h.Clock.Now()
	h.Exec(`insert into merge_window_post_attempts (installation, attempted_at)
		select 'installation:1', $1 from generate_series(1, $2)`, start, mergewindow.PostsPerMinute)
	due := h.Pass()
	if want := start.Add(time.Minute); !due.Equal(want) {
		t.Fatalf("the budget wait ends at %v, want %v", due, want)
	}
	w.require(t, "the group waiting for the minute's budget")
	h.Clock.Advance(30 * time.Second)
	h.Deliver(map[string]any{"kind": "merge_group", "action": "destroyed", "head_sha": group,
		"head_ref": "gh-readonly-queue/main/pr-1", "base_sha": h.Origin.SHA("main")})
	h.Clock.Set(due.Add(time.Microsecond))
	h.Pass()
	w.require(t, "the first pass after the destroyed group's budget retry")
	h.Clock.Advance(mergewindow.PassInterval)
	h.Pass()
	w.require(t, "a later pass after the group was destroyed")
	if latest, posted := h.GitHub.LatestCheckRun(group); posted || h.GitHub.Attempts() != 0 {
		t.Fatalf("the destroyed group received a late run %+v in %d attempts", latest, h.GitHub.Attempts())
	}
}

// Two repositories of one installation share its hourly cap, so a pass posts every failure of both
// before a success of either, and then their successes in one delivery-rank order. The pass's
// first repository, o/r, has only successes, at P1 and P2; its second, o/q, has two failures, pull
// requests whose Dispatch issue was not read, and successes at P0 and P3. No pull request is ready
// (ci-ok failed at each head), so none holds another and the conflict worker is asked nothing. The
// heads run against the ranks and o/q's name sorts before o/r's, so neither the heads' order, the
// repositories' order in the pass nor their names' order is the delivery order. With four posts
// left in the hour, the pass posts o/q's two failures, its P0 and o/r's P1, and the pass an hour
// later o/r's P2 and then o/q's P3. Negative control: posting each repository's own plan in turn
// posts o/r's P1 and P2 before o/q's failures, and the test fails.
func TestEvaluatorPostOrderAcrossRepositoriesOfOneInstallation(t *testing.T) {
	t.Parallel()
	requireDatabaseInCI(t)
	h := mergewindowtest.NewHarness(t, storetest.Open(t))
	w := &writes{h: h}
	base := h.Origin.SHA("main")
	head := func(digit string) string { return strings.Repeat(digit, 40) }
	holdA, holdB, p3, p2, p1, p0 := head("a"), head("b"), head("c"), head("d"), head("e"), head("f")
	label := map[string]string{holdA: "o/q #1", holdB: "o/q #2", p0: "o/q #3 (P0)", p1: "o/r #1 (P1)", p2: "o/r #2 (P2)", p3: "o/q #4 (P3)"}
	issue := func(p int) mergewindow.DeliveryRank {
		return mergewindow.DeliveryRank{Known: true, HasIssue: true, IssueKey: fmt.Sprintf("ACME-%d", p), Project: "ACME", Priority: &p, BoardRank: "M"}
	}
	unread := func(n int) mergewindow.DeliveryRank {
		return mergewindow.DeliveryRank{Unread: fmt.Sprintf("the Dispatch issue of #%d", n)}
	}
	failed := func(p *mergewindow.PullRequest) { p.FailedChecks = []string{"ci-ok"} }
	open := func(n int, rank mergewindow.DeliveryRank, at string) mergewindow.PullRequest {
		return pull(n, rank, atHead(at), failed)
	}
	prs := map[string][]mergewindow.PullRequest{
		"o/r": {open(1, issue(1), p1), open(2, issue(2), p2)},
		"o/q": {open(1, unread(1), holdA), open(2, unread(2), holdB), open(3, issue(0), p0), open(4, issue(3), p3)},
	}
	h.Evaluator.Repos = []string{"o/r", "o/q"}
	h.Evaluator.Load = func(_ context.Context, repo string, _ time.Time) (mergewindow.Snapshot, error) {
		return mergewindow.Snapshot{Repo: repo, DefaultBranch: "main", BaseSHA: base, RequiredChecks: []string{"ci-ok"}, PullRequests: prs[repo]}, nil
	}
	if _, err := h.Store.Pool.Exec(t.Context(), `insert into merge_window_post_attempts (installation, attempted_at)
		select 'installation:1', $1 from generate_series(1, $2)`, h.Clock.Now().Add(-30*time.Minute), mergewindow.PostsPerHour-4); err != nil {
		t.Fatalf("spend all but four of the hour's posts: %v", err)
	}
	// posts is each create since the last read, in order, as its conclusion and its pull request.
	posts := func() []string {
		var lines []string
		for _, p := range w.since() {
			lines = append(lines, p.Method+" "+p.Conclusion+" "+label[p.Head])
		}
		return lines
	}
	h.Pass()
	if got, want := posts(), []string{"POST failure o/q #1", "POST failure o/q #2", "POST success o/q #3 (P0)", "POST success o/r #1 (P1)"}; !slices.Equal(got, want) {
		t.Fatalf("the pass with four posts left in the hour posted\n  %s\nwant\n  %s", strings.Join(got, "\n  "), strings.Join(want, "\n  "))
	}
	h.Clock.Advance(time.Hour)
	h.Pass()
	if got, want := posts(), []string{"POST success o/r #2 (P2)", "POST success o/q #4 (P3)"}; !slices.Equal(got, want) {
		t.Fatalf("the pass an hour later posted\n  %s\nwant\n  %s", strings.Join(got, "\n  "), strings.Join(want, "\n  "))
	}
}

// An installation's posts wait for its own repositories and for the installations judged before
// it, never for those after it: a pass judges the repositories of one installation, posts their
// verdicts, and only then judges the next installation's. o/r is the pass's first repository, on
// installation 1, and x/r its second, on installation 2; o/r's one pull request is free and asks
// the worker nothing, and x/r's two ask it one question. When the worker is asked x/r's question,
// o/r's run is on GitHub already. Negative control: judging every repository of every
// installation before any post asks x/r's question before o/r's run is posted, and the test fails.
func TestEvaluatorPostOrderOfTwoInstallations(t *testing.T) {
	t.Parallel()
	requireDatabaseInCI(t)
	h := mergewindowtest.NewHarness(t, storetest.Open(t))
	h.GitHub.SetInstallation("x", 2)
	w := &writes{h: h}
	head := func(n int) string { return fmt.Sprintf("%040x", n) }
	first, lower, higher := head(1), head(2), head(3)
	label := map[string]string{first: "o/r #1", lower: "x/r #1 (P2)", higher: "x/r #2 (P1)"}
	var mu sync.Mutex
	asked := 0
	worker := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		var req conflicts.Request
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("a worker request that is no conflict request: %v", err)
		}
		if req.Repo == "x/r" {
			mu.Lock()
			asked++
			mu.Unlock()
			if _, posted := h.GitHub.LatestCheckRun(first); !posted {
				t.Errorf("the worker was asked x/r's question before o/r's run was posted")
			}
		}
		out := conflicts.Response{}
		for _, q := range req.Questions {
			out.Answers = append(out.Answers, conflicts.Answer{Question: q, Verdict: conflicts.VerdictClean, Files: []string{}, Method: conflicts.MethodVersion})
		}
		_ = json.NewEncoder(rw).Encode(out)
	}))
	t.Cleanup(worker.Close)
	h.Evaluator.Worker = conflicts.NewClient(worker.URL, worker.Client())
	h.Evaluator.Repos = []string{"o/r", "x/r"}
	windows := map[string]mergewindow.Snapshot{
		"o/r": window(pull(1, issueRank(1, "ACME", "A"), atHead(first))),
		"x/r": window(pull(1, issueRank(2, "ACME", "A"), atHead(lower)), pull(2, issueRank(1, "ACME", "A"), atHead(higher))),
	}
	h.Evaluator.Load = func(_ context.Context, repo string, _ time.Time) (mergewindow.Snapshot, error) {
		s := windows[repo]
		s.Repo = repo
		return s, nil
	}
	h.Pass()
	mu.Lock()
	questions := asked
	mu.Unlock()
	if questions == 0 {
		t.Fatal("the pass asked the worker nothing of x/r, so it proves nothing")
	}
	var got []string
	for _, p := range w.since() {
		got = append(got, p.Method+" "+p.Conclusion+" "+label[p.Head])
	}
	if want := []string{"POST success o/r #1", "POST success x/r #2 (P1)", "POST success x/r #1 (P2)"}; !slices.Equal(got, want) {
		t.Fatalf("the pass posted\n  %s\nwant\n  %s", strings.Join(got, "\n  "), strings.Join(want, "\n  "))
	}
	rows, err := h.Store.Pool.Query(t.Context(), `select repo || ' ' || installation from merge_window_post_attempts order by id`)
	if err != nil {
		t.Fatal(err)
	}
	var attempts []string
	for rows.Next() {
		var attempt string
		if err := rows.Scan(&attempt); err != nil {
			t.Fatal(err)
		}
		attempts = append(attempts, attempt)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if want := []string{"o/r installation:1", "x/r installation:2", "x/r installation:2"}; !slices.Equal(attempts, want) {
		t.Fatalf("the pass's check-write attempts were charged to\n  %s\nwant\n  %s", strings.Join(attempts, "\n  "), strings.Join(want, "\n  "))
	}
}

// While a retry backoff holds back one repository of an installation, no ordinary pull-request
// success of another of its repositories is posted until the held one is planned again, and then
// the held one's failure goes first; a repository the pass cannot read, or one its own judgement
// settles into a backoff, holds back those successes alike. o/r and o/q are of one installation.
// o/r's one verdict, a failure (#1's Dispatch issue is not read), meets a 502, so o/r waits out
// its pass backoff; o/q, empty until then, opens a pull request that is free a second later,
// before that backoff ends.
// The pass then judges o/r with o/q, once, before o/r's retry time, and posts o/r's failure before
// o/q's success. Where that pass's one load of o/r fails, it posts no success, and the pass after
// both backoffs posts the two, the failure first. Where o/r's failure was posted, and o/r, changed
// a second later, cannot have its posted verdicts read, the pass posts o/q's failure alone, and
// the pass after both backoffs posts o/r's new failure and then o/q's success. A repository whose
// check-token mint fails once GitHub has named its installation holds them back alike: with one
// place left in the installation's hour, o/r, whose mint fails at the first pass, keeps o/q's
// success from that place a second later, and once its mint works again, past its retry time, its
// failure takes the place; where o/q's success is already planned at that first pass, o/r keeps it
// back there too, and the pass after both backoffs posts the failure and then the success.
// Negative controls: skipping o/r until its retry time, as a repository that waits out its backoff
// is skipped where nothing else of its installation is planned, posts o/q's success while o/r's
// failure waits, and the first row fails; letting a repository the pass could not read, or one its
// judgement settled, hold back nothing posts o/q's success a second later, and the next two rows
// fail; putting a repository whose mint failed in a group of its own, as one whose installation
// lookup failed is, posts o/q's success in the last place, and the fourth row fails, and, at the
// pass that could not mint, posts it before o/r's failure can, and the last row fails.
func TestEvaluatorPostOrderWaitsForARepositoryInItsBackoff(t *testing.T) {
	t.Parallel()
	requireDatabaseInCI(t)
	const (
		first, second = "POST failure o/r #1", "POST success o/q #1"
	)
	for _, row := range []struct {
		name string
		// refused is whether GitHub answers o/r's first post 502, which leaves o/r in its backoff.
		refused bool
		// mintRefused is whether the first mint of o/r's check token fails, after GitHub named its
		// installation, and placesLeft how many posts the installation's hour has left (all at 0).
		mintRefused bool
		placesLeft  int
		// siblingFirst is whether o/q opens its free pull request before the first pass, not a
		// second after it.
		siblingFirst bool
		// fault is what fails of o/r in the pass a second later: "load", its one load, or
		// "verdicts", the read of its posted verdicts once o/r has changed.
		fault string
		// later and after are the posts of the pass a second later and of the pass after both
		// backoffs, which runs only where after names posts.
		later, after []string
	}{
		{name: "the held repository is planned with the other", refused: true, later: []string{first, second}},
		{name: "the held repository's first read fails", refused: true, fault: "load", after: []string{first, second}},
		{name: "a repository's posted verdicts cannot be read", fault: "verdicts",
			later: []string{"POST failure o/q #2"}, after: []string{"POST failure o/r #2", second}},
		{name: "a repository whose mint fails on its known installation", mintRefused: true, placesLeft: 1, after: []string{first}},
		{name: "a repository whose mint fails in the pass that plans its sibling's success", mintRefused: true, siblingFirst: true, after: []string{first, second}},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			h := mergewindowtest.NewHarness(t, storetest.Open(t))
			h.Clock = clocktest.New(time.Now().UTC().Truncate(time.Microsecond))
			h.Evaluator.Clock = h.Clock
			w := &writes{h: h}
			base := h.Origin.SHA("main")
			held, free, changed, unjudged := strings.Repeat("a", 40), strings.Repeat("b", 40), strings.Repeat("c", 40), strings.Repeat("d", 40)
			label := map[string]string{held: "o/r #1", free: "o/q #1", changed: "o/r #2", unjudged: "o/q #2"}
			failed := func(p *mergewindow.PullRequest) { p.FailedChecks = []string{"ci-ok"} }
			unreadIssue := func(n int) mergewindow.DeliveryRank {
				return mergewindow.DeliveryRank{Unread: fmt.Sprintf("the Dispatch issue of #%d", n)}
			}
			prs := map[string][]mergewindow.PullRequest{
				"o/r": {pull(1, unreadIssue(1), atHead(held), failed)},
			}
			// loads counts o/r's loads, and refuse is the one that fails (none at 0).
			loads, refuse := 0, 0
			h.Evaluator.Repos = []string{"o/r", "o/q"}
			h.Evaluator.Load = func(_ context.Context, repo string, _ time.Time) (mergewindow.Snapshot, error) {
				if repo == "o/r" {
					loads++
					if loads == refuse {
						return mergewindow.Snapshot{}, errors.New("the window could not be read")
					}
				}
				return mergewindow.Snapshot{Repo: repo, DefaultBranch: "main", BaseSHA: base, RequiredChecks: []string{"ci-ok"}, PullRequests: prs[repo]}, nil
			}
			// posts is each create since the last read, in order, as its conclusion and its pull request.
			posts := func() []string {
				var lines []string
				for _, p := range w.since() {
					lines = append(lines, p.Method+" "+p.Conclusion+" "+label[p.Head])
				}
				return lines
			}
			requirePosts := func(step string, want ...string) {
				t.Helper()
				if got := posts(); !slices.Equal(got, want) {
					t.Fatalf("%s posted\n  %s\nwant\n  %s", step, strings.Join(got, "\n  "), strings.Join(want, "\n  "))
				}
			}
			if row.placesLeft > 0 {
				if _, err := h.Store.Pool.Exec(t.Context(), `insert into merge_window_post_attempts (installation, attempted_at)
					select 'installation:1', $1 from generate_series(1, $2)`, h.Clock.Now().Add(-30*time.Minute), mergewindow.PostsPerHour-row.placesLeft); err != nil {
					t.Fatalf("spend all but %d of the hour's posts: %v", row.placesLeft, err)
				}
			}
			switch {
			case row.refused:
				h.GitHub.RefuseWrites(http.MethodPost, http.StatusBadGateway, 1)
				h.Pass()
				requirePosts("the pass whose post of o/r's failure GitHub answered 502")
				if n := h.GitHub.Attempts(); n != 1 {
					t.Fatalf("the first pass attempted %d check writes, want o/r's failure alone", n)
				}
			case row.mintRefused:
				if row.siblingFirst {
					prs["o/q"] = []mergewindow.PullRequest{pull(1, issueRank(1, "ACME", "A"), atHead(free), failed)}
				}
				h.GitHub.RefuseCheckMints("o/r", http.StatusBadGateway, 1)
				h.Pass()
				requirePosts("the pass that could not mint o/r's check token")
			default:
				h.Pass()
				requirePosts("the first pass", first)
			}
			prs["o/q"] = []mergewindow.PullRequest{pull(1, issueRank(1, "ACME", "A"), atHead(free), failed)}
			h.Clock.Advance(time.Second)
			release := func() {}
			switch row.fault {
			case "load":
				refuse = loads + 1
			case "verdicts":
				prs["o/r"] = append(prs["o/r"], pull(2, unreadIssue(2), atHead(changed), failed))
				prs["o/q"] = append(prs["o/q"], pull(2, unreadIssue(2), atHead(unjudged), failed))
				release = refuseVerdictReads(t, h, "o/r")
			}
			h.Pass()
			requirePosts("the pass a second later", row.later...)
			if row.after == nil {
				return
			}
			release()
			if row.fault == "verdicts" {
				var confirmed bool
				if err := h.Store.Pool.QueryRow(t.Context(), `select confirmed from merge_window_verdicts where repo = 'o/q' and head_sha = $1`, unjudged).Scan(&confirmed); err != nil || !confirmed {
					t.Fatalf("o/q's failure posted while o/r's verdicts could not be read is journaled confirmed %t (%v), want confirmed", confirmed, err)
				}
			}
			h.Clock.Advance(5 * time.Second)
			h.Pass()
			requirePosts("the pass after both backoffs", row.after...)
		})
	}
}

// refuseVerdictReads makes each read of repo's posted verdicts fail in h's database until the
// release it answers is called, which puts the table back as it was: merge_window_verdicts becomes
// a view of its rows whose filter raises at a row of repo, through which every other statement
// reads and writes the table's rows as before, and repo is given a row at a head no pull request
// has, so each read of repo's posted verdicts meets one.
func refuseVerdictReads(t *testing.T, h *mergewindowtest.Harness, repo string) (release func()) {
	t.Helper()
	publicationSQL(t, h, `alter table merge_window_verdicts rename to merge_window_verdict_rows;
		create table merge_window_unreadable (repo text primary key);
		create function merge_window_readable(subject text) returns boolean language plpgsql volatile as $$
		begin
			if exists (select 1 from merge_window_unreadable u where u.repo = subject) then
				raise exception 'injected refusal to read the posted verdicts of %', subject;
			end if;
			return true;
		end $$;
		create view merge_window_verdicts as select * from merge_window_verdict_rows where merge_window_readable(repo)`)
	const closedHead = `repeat('0', 40)`
	for _, statement := range []string{
		`insert into merge_window_verdict_rows (repo, head_sha, check_run_id, conclusion, title, summary_sha256, posted_at)
			values ($1, ` + closedHead + `, 1, 'failure', 'a run of a closed head', '', now())`,
		`insert into merge_window_unreadable (repo) values ($1)`,
	} {
		if _, err := h.Store.Pool.Exec(t.Context(), statement, repo); err != nil {
			t.Fatalf("refuse the reads of %s's posted verdicts: %v", repo, err)
		}
	}
	return func() {
		t.Helper()
		if _, err := h.Store.Pool.Exec(t.Context(), `delete from merge_window_verdict_rows where repo = $1 and head_sha = `+closedHead, repo); err != nil {
			t.Fatalf("delete %s's row of a closed head: %v", repo, err)
		}
		publicationSQL(t, h, `drop view merge_window_verdicts; drop function merge_window_readable(text);
			drop table merge_window_unreadable; alter table merge_window_verdict_rows rename to merge_window_verdicts`)
	}
}

// A failed check-token mint is retried at the repository's stored retry time, not at every pass.
// Five passes a second apart make one installation lookup and one refused mint; the pass at the
// retry time makes one more. A fresh replica asks GitHub nothing for a completed input, and an
// unread window mints nothing until it recovers. Minting before classification makes the completed
// and unread rows fail; minting held input makes the new-input row fail inside its backoff.
func TestEvaluatorPostOrderTriesAFailingMintOncePerBackoff(t *testing.T) {
	t.Parallel()
	requireDatabaseInCI(t)
	for _, row := range []struct {
		name string
		// complete is whether a pass whose mint works first completes the repository's input,
		// which then stands unchanged.
		complete bool
		// unreadable is whether every load of the repository's window fails until the retry time.
		unreadable bool
	}{
		{name: "a repository whose input is new"},
		{name: "a repository whose completed input stands", complete: true},
		{name: "a repository whose window cannot be read", unreadable: true},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			h := mergewindowtest.NewHarness(t, storetest.Open(t))
			h.Clock = clocktest.New(time.Now().UTC().Truncate(time.Microsecond))
			h.Evaluator.Clock = h.Clock
			if row.complete {
				h.Pass()
				var completed string
				if err := h.Store.Pool.QueryRow(t.Context(), `select completed from merge_window_passes where repo = $1`, mergewindowtest.Repo).Scan(&completed); err != nil || completed == "" {
					t.Fatalf("the pass whose mint worked left completed input %q, %v; want the input it completed", completed, err)
				}
				h.Clock.Advance(time.Second)
				// A fresh replica holds no check token and must skip the completed input whole.
				h.Evaluator = replica(h.Evaluator)
			}
			readable, load := !row.unreadable, h.Evaluator.Load
			h.Evaluator.Load = func(ctx context.Context, repo string, now time.Time) (mergewindow.Snapshot, error) {
				if !readable {
					return mergewindow.Snapshot{}, errors.New("the window could not be read")
				}
				return load(ctx, repo, now)
			}
			recorder := &requestRecorder{}
			h.Evaluator.GitHub = h.GitHubClient(githubapp.WithHTTPClient(&http.Client{Transport: recorder}))
			h.GitHub.RefuseCheckMints(mergewindowtest.Repo, http.StatusBadGateway, 100)
			requireAttempts := func(step string, want int) {
				t.Helper()
				lookups, mints := 0, 0
				for _, r := range recorder.requests() {
					switch {
					case r.method == http.MethodGet && r.path == "/repos/"+mergewindowtest.Repo+"/installation":
						lookups++
					case r.method == http.MethodPost && strings.HasSuffix(r.path, "/access_tokens") && r.status == http.StatusBadGateway:
						mints++
					}
				}
				if lookups != want || mints != want {
					t.Fatalf("%s: GitHub saw %d installation lookups and %d refused Checks write mints, want %d of each", step, lookups, mints, want)
				}
			}
			start := h.Clock.Now()
			for range 5 {
				h.Pass()
				h.Clock.Advance(time.Second)
			}
			want := 1
			if row.complete || row.unreadable {
				want = 0
			}
			requireAttempts("five passes a second apart inside the first backoff", want)
			// The first backoff is five seconds, and the second ten (passBackoff).
			h.Clock.Set(start.Add(5 * time.Second))
			h.Pass()
			requireAttempts("the pass at the retry time", 2*want)
			if !row.unreadable {
				return
			}
			readable = true
			h.GitHub.RefuseCheckMints(mergewindowtest.Repo, 0, 0)
			h.Clock.Set(start.Add(15 * time.Second))
			h.Pass()
			var completed string
			if err := h.Store.Pool.QueryRow(t.Context(), `select completed from merge_window_passes where repo = $1`, mergewindowtest.Repo).Scan(&completed); err != nil || completed == "" {
				t.Fatalf("the recovery pass left completed input %q, %v; want the input it completed", completed, err)
			}
			if got := h.GitHub.CheckMints(mergewindowtest.Repo); got != 1 {
				t.Fatalf("the unread phase and recovery made %d Checks write mints, want the recovery's one mint", got)
			}
		})
	}
}

// A replica without a held repository's token resolves its installation without minting and
// defers sibling ordinary pull-request successes until the held failures can be planned. A
// changed input still waits for the stored retry time when the replica has no token. Minting a
// held repository fails the mint count; omitting it from its installation posts the sibling
// success before the failure.
func TestEvaluatorPostOrderHoldsWithoutATokenAcrossReplicas(t *testing.T) {
	t.Parallel()
	requireDatabaseInCI(t)
	for _, row := range []struct {
		name                      string
		mintRefused, changedInput bool
	}{
		{name: "a refused post leaves its token on the first replica"},
		{name: "a refused mint leaves no token", mintRefused: true},
		{name: "changed input still waits after a refused mint", mintRefused: true, changedInput: true},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			h := mergewindowtest.NewHarness(t, storetest.Open(t))
			h.Clock = clocktest.New(time.Now().UTC().Truncate(time.Microsecond))
			h.Evaluator.Clock = h.Clock
			w := &writes{h: h}
			held, free, changed := strings.Repeat("a", 40), strings.Repeat("b", 40), strings.Repeat("c", 40)
			failed := func(p *mergewindow.PullRequest) { p.FailedChecks = []string{"ci-ok"} }
			unreadRank := mergewindow.DeliveryRank{Unread: "the Dispatch issue of #1"}
			prs := map[string][]mergewindow.PullRequest{
				"o/r": {pull(1, unreadRank, atHead(held), failed)},
			}
			h.Evaluator.Repos = []string{"o/r", "o/q"}
			base := h.Origin.SHA("main")
			h.Evaluator.Load = func(_ context.Context, repo string, _ time.Time) (mergewindow.Snapshot, error) {
				return mergewindow.Snapshot{Repo: repo, DefaultBranch: "main", BaseSHA: base,
					RequiredChecks: []string{"ci-ok"}, PullRequests: prs[repo]}, nil
			}
			if row.mintRefused {
				h.GitHub.RefuseCheckMints("o/r", http.StatusBadGateway, 100)
			} else {
				h.GitHub.RefuseWrites(http.MethodPost, http.StatusBadGateway, 1)
			}
			start := h.Clock.Now()
			h.Pass()
			w.require(t, "the first replica's failed pass")
			var pending string
			var retryAt time.Time
			if err := h.Store.Pool.QueryRow(t.Context(), `select pending, retry_at from merge_window_passes where repo='o/r'`).Scan(&pending, &retryAt); err != nil {
				t.Fatal(err)
			}
			if pending == "" || !retryAt.After(start.Add(2*time.Second)) {
				t.Fatalf("the first replica left pending %q and retry %s, want an input held past the next passes", pending, retryAt)
			}
			if got := h.GitHub.CheckMints("o/r"); got != 1 {
				t.Fatalf("the first replica made %d Checks write mints for o/r, want 1", got)
			}
			second := replica(h.Evaluator)
			recorder := &requestRecorder{}
			second.GitHub = h.GitHubClient(githubapp.WithHTTPClient(&http.Client{Transport: recorder}))
			prs["o/q"] = []mergewindow.PullRequest{pull(1, issueRank(1, "ACME", "A"), atHead(free), failed)}
			if row.changedInput {
				prs["o/r"] = append(prs["o/r"], pull(2, unreadRank, atHead(changed), failed))
			}
			h.GitHub.RefuseCheckMints("o/r", http.StatusBadGateway, 100)
			for pass := range 2 {
				if pass > 0 {
					prs["o/q"][0].Rank = issueRank(2, "ACME", "A")
				}
				h.Clock.Advance(time.Second)
				if next := second.Pass(t.Context()); !next.Equal(retryAt) {
					t.Fatalf("the second replica's next pass = %s, want the stored retry %s", next, retryAt)
				}
				w.require(t, "the second replica before o/r's retry time")
				if got := h.GitHub.CheckMints("o/r") - 1; got != 0 {
					t.Fatalf("the second replica made %d Checks write mints for held o/r, want 0", got)
				}
			}
			lookups := 0
			for _, request := range recorder.requests() {
				if request.method == http.MethodGet && request.path == "/repos/o/r/installation" {
					lookups++
				}
			}
			if lookups != 1 {
				t.Fatalf("the second replica made %d installation lookups for held o/r, want 1", lookups)
			}
			var heldPending string
			var heldRetry time.Time
			if err := h.Store.Pool.QueryRow(t.Context(), `select pending, retry_at from merge_window_passes where repo='o/r'`).Scan(&heldPending, &heldRetry); err != nil {
				t.Fatal(err)
			}
			if heldPending != pending || !heldRetry.Equal(retryAt) {
				t.Fatalf("the held repository changed pending or retry: %q at %s, want %q at %s", heldPending, heldRetry, pending, retryAt)
			}
			h.GitHub.RefuseCheckMints("o/r", 0, 0)
			h.Clock.Set(retryAt)
			second.Pass(t.Context())
			posted := w.since()
			want := []string{held + " failure", free + " success"}
			if row.changedInput {
				want = []string{held + " failure", changed + " failure", free + " success"}
			}
			var got []string
			for _, post := range posted {
				got = append(got, post.Head+" "+post.Conclusion)
			}
			if !slices.Equal(got, want) {
				t.Fatalf("the retry posted %v, want failures before the sibling success: %v", got, want)
			}
			var completed string
			if err := h.Store.Pool.QueryRow(t.Context(), `select completed from merge_window_passes where repo='o/r'`).Scan(&completed); err != nil {
				t.Fatal(err)
			}
			if completed == "" || row.changedInput && completed == pending {
				t.Fatalf("the retry completed input %q, want the current input (previously %q)", completed, pending)
			}
		})
	}
}

// Unavailable siblings defer ordinary successes, not live merge-group acknowledgements.
// Both creates and summary patches use the real evaluator's planning and publication path.
func TestEvaluatorGroupAcknowledgementsIgnoreUnavailableSiblings(t *testing.T) {
	t.Parallel()
	for _, sibling := range []string{"unread_sibling", "token_held_sibling"} {
		t.Run(sibling, func(t *testing.T) {
			for _, operation := range []string{"create", "patch"} {
				t.Run(operation, func(t *testing.T) {
					t.Parallel()
					h := mergewindowtest.NewHarness(t, storetest.Open(t))
					h.Clock = clocktest.New(time.Now().UTC().Truncate(time.Microsecond))
					h.Evaluator.Clock = h.Clock
					w := &writes{h: h}
					group, ordinary := strings.Repeat("f", 40), strings.Repeat("a", 40)
					s := mergewindow.Snapshot{
						Repo:           "o/q",
						DefaultBranch:  "main",
						BaseSHA:        h.Origin.SHA("main"),
						RequiredChecks: []string{"ci-ok"},
					}
					addHeads := func(priority int) {
						s.MergeGroups = []string{group}
						s.Queue = []mergewindow.QueueEntry{{Group: group, Position: 1}}
						s.PullRequests = []mergewindow.PullRequest{pull(1, issueRank(priority, "ACME", "A"), atHead(ordinary), failedChecks)}
					}
					if operation == "patch" {
						addHeads(1)
					}
					unavailable := false
					h.Evaluator.Repos = []string{"o/q"}
					h.Evaluator.Load = func(_ context.Context, repo string, _ time.Time) (mergewindow.Snapshot, error) {
						if repo == "o/r" {
							if unavailable && sibling == "unread_sibling" {
								return mergewindow.Snapshot{}, errors.New("the sibling snapshot could not be read")
							}
							return mergewindow.Snapshot{Repo: repo}, nil
						}
						return s, nil
					}
					h.Pass()
					var originalID int64
					if operation == "patch" {
						w.require(t, "the initial group and ordinary successes",
							create(group, "success", mergeGroupTitle), create(ordinary, "success", freeTitle(1)))
						original, found := h.GitHub.LatestCheckRun(group)
						if !found {
							t.Fatal("the initial pass posted no run at the group")
						}
						originalID = original.ID
					} else {
						w.require(t, "the initially empty repository")
					}
					h.Evaluator.Repos = []string{"o/r", "o/q"}
					unavailable = true
					if sibling == "token_held_sibling" {
						h.GitHub.RefuseCheckMints("o/r", http.StatusBadGateway, 1)
					}
					h.Pass()
					w.require(t, "the pass that discovers the unavailable sibling")
					second := replica(h.Evaluator)
					second.GitHub = h.GitHubClient()
					h.Clock.Advance(time.Second)
					addHeads(2)
					if operation == "patch" {
						h.Exec(`update merge_window_verdicts set summary_sha256 = '' where repo = 'o/q'`)
					}
					attempts, mints := h.GitHub.Attempts(), h.GitHub.CheckMints("o/r")
					second.Pass(t.Context())
					want := create(group, "success", mergeGroupTitle)
					if operation == "patch" {
						want = patch(group)
					}
					posted := w.require(t, "the live group beside an unavailable sibling", want)
					if h.GitHub.Attempts() != attempts+1 || h.GitHub.CheckMints("o/r") != mints {
						t.Fatalf("the pass attempted %d writes and %d sibling mints, want one group write and no sibling mint",
							h.GitHub.Attempts()-attempts, h.GitHub.CheckMints("o/r")-mints)
					}
					if operation == "patch" && posted[0].ID != originalID {
						t.Fatalf("the group's summary patch used run %d, want the original %d", posted[0].ID, originalID)
					}
					var completed, pending string
					var retryAt time.Time
					if err := h.Store.Pool.QueryRow(t.Context(), `select completed, pending, retry_at from merge_window_passes where repo='o/q'`).
						Scan(&completed, &pending, &retryAt); err != nil {
						t.Fatal(err)
					}
					if completed != "" || pending == "" || !retryAt.After(h.Clock.Now()) {
						t.Fatalf("the deferred ordinary post left completed=%q pending=%q retry=%v", completed, pending, retryAt)
					}
				})
			}
		})
	}
}

// An unread repository never mints. Its failed installation lookup waits out the pass backoff
// even when a sibling's changing input makes grouping necessary at every pass.
func TestEvaluatorPostOrderBoundsUnreadInstallationLookups(t *testing.T) {
	t.Parallel()
	requireDatabaseInCI(t)
	h := mergewindowtest.NewHarness(t, storetest.Open(t))
	h.Clock = clocktest.New(time.Now().UTC().Truncate(time.Microsecond))
	h.Evaluator.Clock = h.Clock
	recorder := &requestRecorder{}
	h.Evaluator.GitHub = h.GitHubClient(githubapp.WithHTTPClient(&http.Client{Transport: recorder}))
	h.Evaluator.Repos = []string{"o/r", "o/q"}
	revision := 0
	h.Evaluator.Load = func(_ context.Context, repo string, _ time.Time) (mergewindow.Snapshot, error) {
		if repo == "o/r" {
			return mergewindow.Snapshot{}, errors.New("the window could not be read")
		}
		return mergewindow.Snapshot{Repo: repo, DefaultBranch: fmt.Sprintf("main-%d", revision)}, nil
	}
	h.GitHub.RefuseInstallationLookups("o/r", http.StatusBadGateway, 100)
	requireLookups := func(want int) {
		t.Helper()
		lookups := 0
		for _, request := range recorder.requests() {
			if request.method == http.MethodGet && request.path == "/repos/o/r/installation" {
				lookups++
			}
		}
		if lookups != want {
			t.Fatalf("the unread repository made %d installation lookups, want %d", lookups, want)
		}
		if mints := h.GitHub.CheckMints("o/r"); mints != 0 {
			t.Fatalf("the unread repository made %d Checks write mints, want 0", mints)
		}
	}
	start := h.Clock.Now()
	for range 5 {
		h.Pass()
		revision++
		h.Clock.Advance(time.Second)
	}
	requireLookups(1)
	h.Pass()
	requireLookups(2)
	h.GitHub.RefuseInstallationLookups("o/r", 0, 0)
	revision++
	h.Clock.Set(start.Add(15 * time.Second))
	h.Pass()
	requireLookups(3)
	revision++
	h.Clock.Advance(time.Second)
	h.Pass()
	requireLookups(3)
}

// A remembered mint failure identifies an unread repository only until its backoff ends.
// After that bound, the installation lookup can discover a move; its cache avoids another read.
func TestEvaluatorPostOrderRefreshesExpiredMintFailureInstallation(t *testing.T) {
	t.Parallel()
	requireDatabaseInCI(t)
	h := mergewindowtest.NewHarness(t, storetest.Open(t))
	h.Clock = clocktest.New(time.Now().UTC().Truncate(time.Microsecond))
	h.Evaluator.Clock = h.Clock
	recorder := &requestRecorder{}
	h.Evaluator.GitHub = h.GitHubClient(githubapp.WithHTTPClient(&http.Client{Transport: recorder}))
	h.Evaluator.Repos = []string{"o/r", "o/q"}
	readable := true
	base := h.Origin.SHA("main")
	var sibling []mergewindow.PullRequest
	h.Evaluator.Load = func(_ context.Context, repo string, _ time.Time) (mergewindow.Snapshot, error) {
		if repo == "o/r" && !readable {
			return mergewindow.Snapshot{}, errors.New("the window could not be read")
		}
		s := mergewindow.Snapshot{Repo: repo, DefaultBranch: "main", BaseSHA: base, RequiredChecks: []string{"ci-ok"}}
		if repo == "o/q" {
			s.PullRequests = sibling
		}
		return s, nil
	}
	w := &writes{h: h}
	requireLookups := func(want int) {
		t.Helper()
		lookups := 0
		for _, request := range recorder.requests() {
			if request.method == http.MethodGet && request.path == "/repos/o/r/installation" {
				lookups++
			}
		}
		if lookups != want {
			t.Fatalf("the unread repository made %d installation lookups, want %d", lookups, want)
		}
		if mints := h.GitHub.CheckMints("o/r"); mints != 1 {
			t.Fatalf("the unread repository made %d Checks write mints in total, want its initial failed mint alone", mints)
		}
	}
	h.GitHub.RefuseCheckMints("o/r", http.StatusBadGateway, 1)
	h.Pass()
	w.require(t, "the pass whose mint failed")
	requireLookups(1)
	retryAt := h.Clock.Now()
	if err := h.Store.Pool.QueryRow(t.Context(), `select retry_at from merge_window_passes where repo='o/r'`).Scan(&retryAt); err != nil {
		t.Fatal(err)
	}
	readable = false
	free := strings.Repeat("b", 40)
	sibling = []mergewindow.PullRequest{pull(1, issueRank(1, "ACME", "A"), atHead(free), func(p *mergewindow.PullRequest) {
		p.FailedChecks = []string{"ci-ok"}
	})}
	h.GitHub.SetInstallation("o", 2)
	h.Clock.Set(retryAt.Add(-time.Second))
	h.Pass()
	w.require(t, "the unexpired failure still holds its original installation's success")
	requireLookups(1)
	sibling[0].Rank = issueRank(2, "ACME", "A")
	h.Clock.Set(retryAt)
	h.Pass()
	requireLookups(2)
	w.require(t, "the expired failure no longer holds its old installation", create(free, "success", freeTitle(1)))
	if id, err := h.Evaluator.GitHub.RepositoryInstallation(t.Context(), "o", "r"); err != nil || id != 2 {
		t.Fatalf("the refreshed installation = %d, %v; want 2, nil", id, err)
	}
	sibling[0].Rank = issueRank(3, "ACME", "A")
	h.Clock.Advance(time.Second)
	h.Pass()
	requireLookups(2)
	w.require(t, "the refreshed installation lookup is cached", patch(free))
}

// mintRefusalDelay makes a refused mint consume ten seconds on the evaluator's clock.
type mintRefusalDelay struct {
	requestRecorder
	clock *clocktest.Fake
}

func (d *mintRefusalDelay) RoundTrip(request *http.Request) (*http.Response, error) {
	response, err := d.requestRecorder.RoundTrip(request)
	if response != nil && response.StatusCode == http.StatusBadGateway && strings.HasSuffix(request.URL.Path, "/access_tokens") {
		d.clock.Advance(10 * time.Second)
	}
	return response, err
}

// A slow failed mint starts its local backoff when the refusal returns, not before HTTP.
// An unreadable pending write leaves no stored retry time, and changing input must not mint early.
func TestEvaluatorPostOrderStartsMintBackoffAfterTheRefusal(t *testing.T) {
	t.Parallel()
	requireDatabaseInCI(t)
	h := mergewindowtest.NewHarness(t, storetest.Open(t))
	h.Clock = clocktest.New(time.Now().UTC().Truncate(time.Microsecond))
	h.Evaluator.Clock = h.Clock
	h.Evaluator.GitHub = h.GitHubClient(githubapp.WithHTTPClient(&http.Client{Transport: &mintRefusalDelay{clock: h.Clock}}))
	revision := 0
	h.Evaluator.Load = func(_ context.Context, repo string, _ time.Time) (mergewindow.Snapshot, error) {
		revision++
		return mergewindow.Snapshot{Repo: repo, DefaultBranch: fmt.Sprintf("main-%d", revision)}, nil
	}
	publicationSQL(t, h, `alter table merge_window_passes add constraint refuse_pending check (false) not valid`)
	h.GitHub.RefuseCheckMints(mergewindowtest.Repo, http.StatusBadGateway, 100)
	requireMints := func(want int) {
		t.Helper()
		if got := h.GitHub.CheckMints(mergewindowtest.Repo); got != want {
			t.Fatalf("a slow refused mint with no stored retry time made %d Checks write mints, want %d", got, want)
		}
	}
	start := h.Clock.Now()
	h.Pass()
	if !h.Clock.Now().Equal(start.Add(10 * time.Second)) {
		t.Fatalf("the refusal returned at %s, want ten seconds after %s", h.Clock.Now(), start)
	}
	requireMints(1)
	h.Pass()
	requireMints(1)
	h.Clock.Set(start.Add(14 * time.Second))
	h.Pass()
	requireMints(1)
	h.Clock.Set(start.Add(15 * time.Second))
	h.Pass()
	requireMints(2)
	returned := h.Clock.Now()
	h.Clock.Set(returned.Add(9 * time.Second))
	h.Pass()
	requireMints(2)
	publicationSQL(t, h, `alter table merge_window_passes drop constraint refuse_pending`)
	h.GitHub.RefuseCheckMints(mergewindowtest.Repo, 0, 0)
	h.Clock.Set(returned.Add(10 * time.Second))
	h.Pass()
	requireMints(3)
	var completed string
	if err := h.Store.Pool.QueryRow(t.Context(), `select completed from merge_window_passes where repo=$1`, mergewindowtest.Repo).Scan(&completed); err != nil || completed == "" {
		t.Fatalf("the recovered pass completed %q, %v; want its current input", completed, err)
	}
}

// mintState is repository o/r's stored retry time of the same input's publication, of its next
// fresh check-token mint, and the start of the unread gap whose one give-way mint was tried.
func mintState(t *testing.T, h *mergewindowtest.Harness) (retryAt, mintRetryAt, giveWaySince *time.Time) {
	t.Helper()
	if err := h.Store.Pool.QueryRow(t.Context(), `select retry_at, mint_retry_at, mint_give_way_since from merge_window_passes where repo = $1`,
		mergewindowtest.Repo).Scan(&retryAt, &mintRetryAt, &giveWaySince); err != nil {
		t.Fatalf("read the repository's stored retry times: %v", err)
	}
	return retryAt, mintRetryAt, giveWaySince
}

// requireTime fails the test unless got holds want.
func requireTime(t *testing.T, what string, got *time.Time, want time.Time) {
	t.Helper()
	if got == nil || !got.Equal(want) {
		t.Fatalf("%s = %v, want %s", what, got, want.Format(time.RFC3339Nano))
	}
}

// requireHeads fails the test unless the creates and patches since the last read of w are
// exactly want, each as "<head> <conclusion>", in any order.
func requireHeads(t *testing.T, step string, w *writes, want ...string) {
	t.Helper()
	var got []string
	for _, p := range w.since() {
		got = append(got, p.Head+" "+p.Conclusion)
	}
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("%s wrote\n  %s\nwant\n  %s", step, strings.Join(got, "\n  "), strings.Join(want, "\n  "))
	}
}

// gapWindow is one repository, o/r, whose one pull request names no issue a read decided, so the
// window fails it as Not judged until the repository gives way. The repository's last complete
// read began readAge before the first pass, and bound is the first moment past
// mergewindow.GitHubReadBound, where the window gives way.
type gapWindow struct {
	h           *mergewindowtest.Harness
	w           *writes
	start, read time.Time
	bound       time.Time
	held        string
	prs         []mergewindow.SnapshotPullRequest
}

func newGapWindow(t *testing.T, readAge time.Duration) *gapWindow {
	t.Helper()
	h := mergewindowtest.NewHarness(t, storetest.Open(t))
	g := &gapWindow{h: h, w: &writes{h: h}, start: time.Now().UTC().Truncate(time.Second), held: strings.Repeat("a", 40)}
	g.read = g.start.Add(-readAge)
	g.bound = g.read.Add(mergewindow.GitHubReadBound + time.Nanosecond)
	h.Clock = clocktest.New(g.start)
	h.Evaluator.Clock = h.Clock
	base := h.Origin.SHA("main")
	g.prs = []mergewindow.SnapshotPullRequest{{PullRequest: pull(1, mergewindow.DeliveryRank{}, atHead(g.held), failedChecks)}}
	h.Evaluator.Load = func(_ context.Context, repo string, now time.Time) (mergewindow.Snapshot, error) {
		return mergewindow.BuildSnapshot(mergewindow.SnapshotInput{Repo: repo, ReadAt: &g.read, DefaultBranch: "main", BaseSHA: base,
			RequiredChecks: []string{"ci-ok"}, PullRequests: g.prs}, now), nil
	}
	return g
}

func failedChecks(p *mergewindow.PullRequest) { p.FailedChecks = []string{"ci-ok"} }

// A repository whose post GitHub refused holds only the same input's next publication back, at its
// stored retry time. Another replica, which holds no check token, mints and posts changed input in
// its first pass, however far off that retry time is. Negative control: holding a repository
// without a token to its publication retry time whatever its input makes the replica wait, and the
// test fails.
func TestEvaluatorPostOrderPostsChangedInputOnAFreshReplicaAfterARefusedPost(t *testing.T) {
	t.Parallel()
	requireDatabaseInCI(t)
	g := newGapWindow(t, 0)
	h := g.h
	changed := strings.Repeat("c", 40)
	h.GitHub.RefuseWrites(http.MethodPost, http.StatusBadGateway, 1)
	h.Pass()
	requireHeads(t, "the pass whose post GitHub answered 502", g.w)
	retryAt, mintRetryAt, _ := mintState(t, h)
	if !retryAt.After(g.start.Add(2*time.Second)) || mintRetryAt != nil {
		t.Fatalf("the refused post left retry %v and mint retry %v, want a retry time past the next pass and no mint retry", retryAt, mintRetryAt)
	}
	g.prs = append(g.prs, mergewindow.SnapshotPullRequest{PullRequest: pull(2, mergewindow.DeliveryRank{}, atHead(changed), failedChecks)})
	h.Clock.Advance(time.Second)
	replica(h.Evaluator).Pass(t.Context())
	requireHeads(t, "the fresh replica's first pass over changed input", g.w, g.held+" failure", changed+" failure")
	if got := h.GitHub.CheckMints(mergewindowtest.Repo); got != 2 {
		t.Fatalf("the two replicas made %d Checks write mints, want one each", got)
	}
}

// At the bound a repository's changed input is its give-way, and a fresh replica mints and posts it
// at that moment although a refused post's retry time is still ahead. Negative control: holding a
// repository without a token to its publication retry time whatever its input posts nothing at the
// bound, and the test fails.
func TestEvaluatorPostOrderGivesWayOnAFreshReplicaAfterARefusedPost(t *testing.T) {
	t.Parallel()
	requireDatabaseInCI(t)
	g := newGapWindow(t, mergewindow.GitHubReadBound-3*time.Second)
	h := g.h
	h.GitHub.RefuseWrites(http.MethodPost, http.StatusBadGateway, 1)
	h.Pass()
	requireHeads(t, "the pass whose post GitHub answered 502", g.w)
	retryAt, _, _ := mintState(t, h)
	if retryAt == nil || !retryAt.After(g.bound) {
		t.Fatalf("the refused post left retry %v, want a time after the bound %s", retryAt, g.bound.Format(time.RFC3339Nano))
	}
	h.Clock.Set(g.bound)
	replica(h.Evaluator).Pass(t.Context())
	requireHeads(t, "the fresh replica's pass at the bound", g.w, g.held+" success")
}

// A refused mint holds the next fresh mint on every replica, and the bound lets one more through
// although it is still held: GitHub has recovered by then, so a fresh replica mints and posts the
// give-way at the bound, and the mint's success ends the hold. Negative control: letting no mint
// through the hold at the bound posts nothing there, and the test fails.
func TestEvaluatorPostOrderGivesWayThroughAMintBackoff(t *testing.T) {
	t.Parallel()
	requireDatabaseInCI(t)
	g := newGapWindow(t, mergewindow.GitHubReadBound-3*time.Second)
	h := g.h
	h.GitHub.RefuseCheckMints(mergewindowtest.Repo, http.StatusBadGateway, 1)
	h.Pass()
	requireHeads(t, "the pass whose mint GitHub answered 502", g.w)
	_, mintRetryAt, _ := mintState(t, h)
	requireTime(t, "the refused mint's retry time", mintRetryAt, g.start.Add(5*time.Second))
	h.Clock.Set(g.bound)
	replica(h.Evaluator).Pass(t.Context())
	requireHeads(t, "the fresh replica's pass at the bound", g.w, g.held+" success")
	_, mintRetryAt, giveWaySince := mintState(t, h)
	requireTime(t, "the gap whose give-way mint was tried", giveWaySince, g.read)
	if mintRetryAt != nil {
		t.Fatalf("the mint that worked left the retry time %v, want none", mintRetryAt)
	}
}

// The give-way mint is one for each unread gap. When it is refused, the new retry time holds every
// replica again, changed input included, and no replica tries again until it passes. Negative
// control: not recording the gap's attempt lets the next replica through at once, and the test
// fails.
func TestEvaluatorPostOrderTriesTheGiveWayMintOncePerGap(t *testing.T) {
	t.Parallel()
	requireDatabaseInCI(t)
	g := newGapWindow(t, mergewindow.GitHubReadBound-3*time.Second)
	h := g.h
	h.GitHub.RefuseCheckMints(mergewindowtest.Repo, http.StatusBadGateway, 100)
	requireMints := func(step string, want int) {
		t.Helper()
		if got := h.GitHub.CheckMints(mergewindowtest.Repo); got != want {
			t.Fatalf("%s: %d Checks write mints in all, want %d", step, got, want)
		}
	}
	h.Pass()
	requireMints("the pass before the bound", 1)
	h.Clock.Set(g.bound)
	replica(h.Evaluator).Pass(t.Context())
	requireMints("the first replica at the bound", 2)
	requireHeads(t, "the pass whose give-way mint GitHub refused", g.w)
	_, mintRetryAt, giveWaySince := mintState(t, h)
	// PostgreSQL keeps microseconds, and the bound is a nanosecond past a whole second.
	newRetry := g.bound.Add(5 * time.Second).Truncate(time.Microsecond)
	requireTime(t, "the new mint retry time", mintRetryAt, newRetry)
	requireTime(t, "the gap whose give-way mint was tried", giveWaySince, g.read)

	g.prs = append(g.prs, mergewindow.SnapshotPullRequest{PullRequest: pull(2, mergewindow.DeliveryRank{}, atHead(strings.Repeat("c", 40)), failedChecks)})
	h.Clock.Set(g.bound.Add(time.Second))
	next := replica(h.Evaluator).Pass(t.Context())
	requireMints("another replica's pass over changed input inside the new backoff", 2)
	if !next.Equal(newRetry) {
		t.Fatalf("the held replica's next pass = %s, want the mint retry time %s", next.Format(time.RFC3339Nano), newRetry.Format(time.RFC3339Nano))
	}
	h.Clock.Set(newRetry)
	replica(h.Evaluator).Pass(t.Context())
	requireMints("a replica's pass at the new retry time", 3)
}

// A publication with a cached token neither ends nor moves another replica's mint cooldown, so a
// replica with no token still waits for it. Negative control: clearing the mint retry time where
// a pass completes lets the last replica mint at once, and the test fails.
func TestEvaluatorPostOrderKeepsAMintBackoffThroughAnotherReplicasPublication(t *testing.T) {
	t.Parallel()
	requireDatabaseInCI(t)
	g := newGapWindow(t, 0)
	h := g.h
	h.Pass()
	requireHeads(t, "the first pass", g.w, g.held+" failure")
	// A fresh replica's mint is refused, and a third replica holds no token either.
	h.GitHub.RefuseCheckMints(mergewindowtest.Repo, http.StatusBadGateway, 1)
	g.prs = append(g.prs, mergewindow.SnapshotPullRequest{PullRequest: pull(2, mergewindow.DeliveryRank{}, atHead(strings.Repeat("c", 40)), failedChecks)})
	h.Clock.Advance(time.Second)
	replica(h.Evaluator).Pass(t.Context())
	requireHeads(t, "the replica whose mint GitHub refused", g.w)
	_, mintRetryAt, _ := mintState(t, h)
	want := h.Clock.Now().Add(5 * time.Second)
	requireTime(t, "the refused mint's retry time", mintRetryAt, want)
	// The first replica still holds its token: it posts both heads, and the cooldown stands.
	g.prs = append(g.prs, mergewindow.SnapshotPullRequest{PullRequest: pull(3, mergewindow.DeliveryRank{}, atHead(strings.Repeat("d", 40)), failedChecks)})
	h.Clock.Advance(time.Second)
	h.Pass()
	requireHeads(t, "the pass with a cached token", g.w, strings.Repeat("c", 40)+" failure", strings.Repeat("d", 40)+" failure")
	_, mintRetryAt, _ = mintState(t, h)
	requireTime(t, "the mint retry time after another replica's publication", mintRetryAt, want)
	before := h.GitHub.CheckMints(mergewindowtest.Repo)
	g.prs = append(g.prs, mergewindow.SnapshotPullRequest{PullRequest: pull(4, mergewindow.DeliveryRank{}, atHead(strings.Repeat("e", 40)), failedChecks)})
	h.Clock.Advance(time.Second)
	replica(h.Evaluator).Pass(t.Context())
	if got := h.GitHub.CheckMints(mergewindowtest.Repo); got != before {
		t.Fatalf("a replica with no token made %d Checks write mints inside another replica's mint backoff, want none", got-before)
	}
}

// A refused mint is held for the wait GitHub names, or for the pass backoff when it names none,
// and never for longer than either: a wait shorter than the pass backoff is not stretched to it,
// and an App without Checks write is tried again at the pass backoff, not a minute on. Negative
// controls: the longer of the two, or a fixed minute for a missing grant, fails its row.
func TestEvaluatorPostOrderHoldsAMintForTheWaitGitHubNames(t *testing.T) {
	t.Parallel()
	requireDatabaseInCI(t)
	for _, row := range []struct {
		name string
		// refuse arranges the refusal; wait is how long the repository is held after it.
		refuse func(h *mergewindowtest.Harness)
		wait   time.Duration
	}{
		{"a rate limit that names two seconds", func(h *mergewindowtest.Harness) {
			h.GitHub.RefuseCheckMintsAfter(mergewindowtest.Repo, http.StatusTooManyRequests, 2*time.Second, 1)
		}, 2 * time.Second},
		{"a rate limit that names ten seconds", func(h *mergewindowtest.Harness) {
			h.GitHub.RefuseCheckMintsAfter(mergewindowtest.Repo, http.StatusTooManyRequests, 10*time.Second, 1)
		}, 10 * time.Second},
		{"a refusal that names none", func(h *mergewindowtest.Harness) {
			h.GitHub.RefuseCheckMints(mergewindowtest.Repo, http.StatusBadGateway, 1)
		}, 5 * time.Second},
		{"an App without Checks write", func(h *mergewindowtest.Harness) {
			h.GitHub.SetChecksPermission("read")
			h.Evaluator.GitHub = h.GitHubClient()
		}, 5 * time.Second},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			h := mergewindowtest.NewHarness(t, storetest.Open(t))
			h.Clock = clocktest.New(time.Now().UTC().Truncate(time.Microsecond))
			h.Evaluator.Clock = h.Clock
			row.refuse(h)
			start := h.Clock.Now()
			next := h.Pass()
			if want := start.Add(row.wait); !next.Equal(want) {
				t.Fatalf("the pass whose mint was refused answers its next pass at %s, want %s", next.Format(time.RFC3339Nano), want.Format(time.RFC3339Nano))
			}
			retryAt, mintRetryAt, _ := mintState(t, h)
			requireTime(t, "the stored retry time", retryAt, start.Add(row.wait))
			requireTime(t, "the stored mint retry time", mintRetryAt, start.Add(row.wait))
		})
	}
}

func TestATokenThatCannotWriteChecksPostsNothing(t *testing.T) {
	t.Parallel()
	x := newPair(t)
	var logged bytes.Buffer
	x.h.Evaluator.Log = slog.New(slog.NewJSONHandler(&logged, nil))
	x.h.GitHub.SetChecksPermission("read")
	x.h.Approve(2, x.q)
	// Setup reads cached the old grant. The evaluator must start with the read-only grant.
	x.h.Evaluator.GitHub = x.h.GitHubClient()
	x.h.Pass()
	if got := x.h.GitHub.Attempts(); got != 0 {
		t.Fatalf("a token that reads checks only: %d write attempts, want none", got)
	}
	var errorsNamingChecks int
	for line := range strings.Lines(logged.String()) {
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("a log line that is no JSON: %q", line)
		}
		if record["level"] == "ERROR" && record["permission"] == "checks" && record["repository"] == mergewindowtest.Repo {
			errorsNamingChecks++
		}
	}
	if errorsNamingChecks != 1 {
		t.Fatalf("logged %d errors naming the Checks permission of %s, want one:\n%s", errorsNamingChecks, mergewindowtest.Repo, logged.String())
	}
}

func replica(e *mergewindow.Evaluator) *mergewindow.Evaluator {
	return &mergewindow.Evaluator{Pool: e.Pool, Load: e.Load, GitHub: e.GitHub, Worker: e.Worker, Repos: e.Repos, Clock: e.Clock, Log: e.Log, Build: e.Build}
}

func TestCompleteSnapshotCannotHideStaleSuccess(t *testing.T) {
	for _, otherProcess := range []bool{false, true} {
		t.Run(fmt.Sprintf("another replica %t", otherProcess), func(t *testing.T) {
			x := newPair(t)
			h, w := x.h, x.w
			h.Approve(2, x.q)
			h.Pass()
			w.require(t, "complete F", create(x.p, "failure", "Held by #2"), create(x.q, "success", freeTitle(2)))
			first := h.Evaluator
			if otherProcess {
				h.Evaluator = replica(first)
			}
			h.GitHub.RefuseWrites(http.MethodPatch, http.StatusBadGateway, 1)
			h.Settle(2, x.q, "ci-ok")
			h.Pass()
			w.require(t, "partial G publishes P success", create(x.p, "success", freeTitle(1)))
			h.Evaluator = first
			h.Settle(2, x.q)
			h.Pass()
			got := w.since()
			if !slices.ContainsFunc(got, func(p mergewindowtest.PostedCheckRun) bool {
				return p.Head == x.p && p.Conclusion == "failure" && p.Title == "Held by #2"
			}) {
				t.Fatalf("return to F left the stale success: writes %+v", got)
			}
		})
	}
}

func TestSummaryPatchRetriesWithoutNewRun(t *testing.T) {
	for _, status := range []int{http.StatusBadGateway, http.StatusNotFound} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			x := newPair(t)
			h, w := x.h, x.w
			h.Pass()
			first := w.require(t, "initial run", create(x.p, "success", freeTitle(1)))[0]
			h.Issue("ACME-1", "ACME", 3, "M")
			h.GitHub.RefuseWrites(http.MethodPatch, status, 1)
			h.Pass()
			w.require(t, "refused patch")
			h.Clock.Advance(time.Minute)
			h.Pass()
			if status == http.StatusNotFound {
				w.require(t, "missing run is replaced", create(x.p, "success", freeTitle(1)))
			} else {
				got := w.require(t, "temporary refusal retries the same run", patch(x.p))
				if got[0].ID != first.ID {
					t.Fatalf("patched run %d, want %d", got[0].ID, first.ID)
				}
			}
		})
	}
}

func TestPostAttemptsShareInstallationBudget(t *testing.T) {
	for _, refused := range []bool{false, true} {
		t.Run(fmt.Sprintf("refused %t", refused), func(t *testing.T) {
			h := mergewindowtest.NewHarness(t, storetest.Open(t))
			h.Evaluator.Load = groupLoad(61)
			if refused {
				h.GitHub.RefuseWrites(http.MethodPost, http.StatusForbidden, 60)
			}
			h.Pass()
			if n := h.GitHub.Attempts(); n != 60 {
				t.Fatalf("first repository attempted %d writes, want 60", n)
			}
			other := replica(h.Evaluator)
			other.Repos = []string{"o/other"}
			other.Pass(t.Context())
			if n := h.GitHub.Attempts(); n != 60 {
				t.Fatalf("two repositories and replicas attempted %d writes inside one minute, want 60", n)
			}
			h.Clock.Advance(time.Minute)
			other.Pass(t.Context())
			if n := h.GitHub.Attempts(); n != 120 {
				t.Fatalf("minute boundary attempted %d writes total, want 120", n)
			}
		})
	}
}

func TestWorkerRepliesSurviveUnrelatedWakes(t *testing.T) {
	h := mergewindowtest.NewHarness(t, storetest.Open(t))
	carryCalls, conflictCalls := 0, 0
	refuse, changed := true, false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "forward-merges") {
			var req conflicts.ForwardMergeRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Error(err)
			}
			if req.FetchToken != "fake merge-window contents token" {
				t.Errorf("worker received posting token %q", req.FetchToken)
			}
			carryCalls++
			if refuse {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			out := conflicts.ForwardMergeResponse{}
			for _, pair := range req.Pairs {
				out.Answers = append(out.Answers, conflicts.ForwardMergeAnswer{Pair: pair, ForwardMergeOnly: true, ConflictMerges: []string{}})
			}
			_ = json.NewEncoder(w).Encode(out)
			return
		}
		var req conflicts.Request
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
		}
		if req.FetchToken != "fake merge-window contents token" {
			t.Errorf("worker received posting token %q", req.FetchToken)
		}
		conflictCalls++
		out := conflicts.Response{}
		for _, q := range req.Questions {
			out.Answers = append(out.Answers, conflicts.Answer{Question: q, Verdict: conflicts.VerdictClean, Method: conflicts.MethodVersion})
		}
		_ = json.NewEncoder(w).Encode(out)
	}))
	t.Cleanup(server.Close)
	h.Evaluator.Worker = conflicts.NewClient(server.URL, server.Client())
	h.Evaluator.Load = func(_ context.Context, _ string, _ time.Time) (mergewindow.Snapshot, error) {
		s := window(pull(1, issueRank(2, "ACME", "A"), atHead(fmt.Sprintf("%040x", 1)), approvedEarlier), pull(2, issueRank(1, "ACME", "A"), atHead(fmt.Sprintf("%040x", 2))))
		if changed {
			s.MergeGroups = []string{fmt.Sprintf("%040x", 99)}
		}
		return s, nil
	}
	h.Pass()
	var text string
	for _, run := range h.Posted() {
		text += run.Summary
	}
	if !strings.Contains(text, "the approval carry of #1") || strings.Contains(text, "the reviews of #1 not read") {
		t.Fatalf("refused carry reported the wrong fact: %s", text)
	}
	h.Pass()
	if carryCalls != 1 {
		t.Fatalf("an immediate wake retried %d carries", carryCalls)
	}
	refuse = false
	h.Clock.Advance(time.Minute)
	h.Pass()
	beforeCarry, beforeConflict := carryCalls, conflictCalls
	changed = true
	h.Pass()
	if carryCalls != beforeCarry || conflictCalls != beforeConflict {
		t.Fatalf("unrelated wake repeated answered work: carries %d -> %d, conflicts %d -> %d", beforeCarry, carryCalls, beforeConflict, conflictCalls)
	}
}

func TestWorkerDeadlineStillPostsNotJudged(t *testing.T) {
	h := mergewindowtest.NewHarness(t, storetest.Open(t))
	entered := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "forward-merges") {
			var req conflicts.ForwardMergeRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Error(err)
			}
			out := conflicts.ForwardMergeResponse{}
			for _, pair := range req.Pairs {
				out.Answers = append(out.Answers, conflicts.ForwardMergeAnswer{Pair: pair, ConflictMerges: []string{}})
			}
			_ = json.NewEncoder(w).Encode(out)
			return
		}
		var req conflicts.Request
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
		}
		close(entered)
		<-r.Context().Done()
	}))
	t.Cleanup(server.Close)
	h.Evaluator.Worker = conflicts.NewClient(server.URL, server.Client())
	h.Evaluator.Load = func(_ context.Context, _ string, _ time.Time) (mergewindow.Snapshot, error) {
		return window(pull(1, issueRank(2, "ACME", "A"), atHead(fmt.Sprintf("%040x", 1))), pull(2, issueRank(1, "ACME", "A"), atHead(fmt.Sprintf("%040x", 2)))), nil
	}
	done := make(chan struct{})
	go func() { defer close(done); h.Pass() }()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("worker request did not start")
	}
	h.Clock.Advance(5 * time.Minute)
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("pass did not end at the worker deadline")
	}
	if !slices.ContainsFunc(h.Posted(), func(p mergewindowtest.PostedCheckRun) bool {
		return p.Conclusion == "failure" && strings.HasPrefix(p.Title, "Not judged:")
	}) {
		t.Fatalf("worker deadline published no failure: %+v", h.Posted())
	}
}

// Source approvals join the worker's ancestry and conflict ranges with current linked actors.
// Refused reads and unsupported worker evidence remain unread; null account links are settled
// refusals. Immutable worker proofs survive new inputs, but GitHub account links are reread.
func TestHeadApprovalConflictMerges(t *testing.T) {
	t.Parallel()
	const head = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	const merge = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	const before = "cccccccccccccccccccccccccccccccccccccccc"
	const earlier = "dddddddddddddddddddddddddddddddddddddddd"
	const newer = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
	for _, row := range []struct {
		name, author, committer                                                string
		reviewers                                                              []string
		earlier                                                                []string
		refused, unread                                                        bool
		failAccounts, oldWorker, missingWorker, missingSource, missingBoundary bool
	}{
		{name: "author", author: "ALICE", committer: "carol", refused: true},
		{name: "committer app", author: "carol", committer: "Legion-Implementer[bot]", reviewers: []string{"legion-implementer"}, refused: true},
		{name: "another account", author: "bob", committer: "carol"},
		{name: "unlinked author", committer: "carol", refused: true},
		{name: "unlinked committer", author: "carol", refused: true},
		{name: "another head approval", author: "alice", committer: "carol", reviewers: []string{"alice", "bob"}},
		{name: "intersection excludes already reviewed merge", author: "bob", committer: "carol", earlier: []string{earlier, newer}},
		{name: "accounts read refused", author: "alice", committer: "carol", failAccounts: true, unread: true},
		{name: "older worker cannot prove independence", author: "alice", committer: "carol", earlier: []string{earlier, newer}, oldWorker: true, unread: true},
		{name: "an unread source does not suppress an independent head", author: "bob", committer: "carol", earlier: []string{earlier}, missingSource: true},
		{name: "an unread boundary does not suppress an independent head", author: "bob", committer: "carol", earlier: []string{earlier}, missingBoundary: true},
		{name: "unanswered worker", author: "alice", committer: "carol", missingWorker: true, unread: true},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			h := mergewindowtest.NewHarness(t, storetest.Open(t))
			h.GitHub.SetCommitAccounts(merge, row.author, row.committer)
			h.GitHub.SetCommitAccounts(before, "alice", "alice")
			if row.missingSource || row.missingBoundary {
				h.GitHub.SetCommitAccounts(before, "bob", "carol")
			}
			if row.failAccounts {
				h.GitHub.FailCommitAccountReads(1)
			}
			var logged logtest.Buffer
			h.Evaluator.Log = slog.New(slog.NewJSONHandler(&logged, nil))
			base, calls := h.Origin.SHA("main"), 0
			reviewers := row.reviewers
			if len(reviewers) == 0 {
				reviewers = []string{"alice"}
			}
			p := pull(1, issueRank(2, "ACME", "A"), atHead(head))
			p.Approvals = nil
			for _, reviewer := range reviewers {
				p.Approvals = append(p.Approvals, mergewindow.Approval{Reviewer: reviewer, Commit: head})
			}
			for i, commit := range row.earlier {
				p.Approvals = append(p.Approvals, mergewindow.Approval{Reviewer: fmt.Sprintf("reviewer%d", i), Commit: commit})
			}
			p.ApprovalReads = slices.Clone(p.Approvals)
			h.Evaluator.Load = func(_ context.Context, _ string, _ time.Time) (mergewindow.Snapshot, error) {
				p.FirstApproved = base
				if row.missingBoundary {
					p.FirstApproved = earlier
				}
				s := window(p)
				s.BaseSHA = base
				return s, nil
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if !strings.HasSuffix(r.URL.Path, "forward-merges") {
					t.Errorf("unexpected worker request: %s", r.URL.Path)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				var req conflicts.ForwardMergeRequest
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
					t.Error(err)
				}
				calls++
				wantCount := 1 + len(row.earlier)
				out := conflicts.ForwardMergeResponse{}
				for _, pair := range req.Pairs {
					a := conflicts.ForwardMergeAnswer{Pair: pair, ConflictMerges: []string{merge}}
					if len(row.earlier) > 0 && (pair.From == base || pair.From == earlier) {
						a.ConflictMerges = []string{before, merge}
					}
					if row.oldWorker {
						a.ConflictMerges = nil
						a.ForwardMergeOnly = true
					}
					if (row.missingSource || row.missingBoundary) && pair.From == earlier {
						a.Error = "source commit could not be read"
					}
					if row.missingWorker {
						a.Error = "commit could not be read"
					}
					out.Answers = append(out.Answers, a)
				}
				if len(req.Pairs) != wantCount || !slices.Contains(req.Pairs, conflicts.ForwardMergePair{From: base, To: head}) || req.FetchToken != "fake merge-window contents token" {
					t.Errorf("worker request = %+v, want %d proof ranges with contents token", req, wantCount)
				}
				_ = json.NewEncoder(w).Encode(out)
			}))
			t.Cleanup(server.Close)
			h.Evaluator.Worker = conflicts.NewClient(server.URL, server.Client())
			h.Pass()
			posts := h.Posted()
			if len(posts) != 1 {
				t.Fatalf("posted %+v, want one verdict", posts)
			}
			summary := posts[0].Summary
			switch {
			case row.unread:
				if !strings.Contains(summary, "the approval carry of #1") || posts[0].Conclusion != "failure" {
					t.Fatalf("unanswered proof posted %+v", posts[0])
				}
			case row.refused:
				if !strings.Contains(summary, "not ready: ") || !strings.Contains(summary, merge[:7]) || strings.Contains(summary, " not read)") {
					t.Fatalf("refused head approval posted %s", summary)
				}
			default:
				if !strings.Contains(summary, "approved at "+head[:7]) || strings.Contains(summary, "not ready") {
					t.Fatalf("independent head approval posted %s", summary)
				}
			}
			if row.oldWorker {
				lines := strings.Split(strings.TrimSpace(logged.Lines("an older conflict worker")), "\n")
				if len(lines) != 1 || !strings.Contains(lines[0], server.URL) {
					t.Fatalf("older worker warning = %v, want one naming %s", lines, server.URL)
				}
			}
			if row.unread {
				// An incomplete pass retries even with an unchanged snapshot. Worker proofs
				// survive an accounts failure, but an unsupported worker's answers never do.
				h.Clock.Advance(time.Minute)
				h.Pass()
				if row.failAccounts {
					posts = h.Posted()
					if calls != 1 || h.GitHub.CommitAccountReads() != 2 || !strings.Contains(posts[len(posts)-1].Summary, merge[:7]) {
						t.Fatalf("failed account read did not recover from its kept worker proof: calls=%d reads=%d posts=%+v", calls, h.GitHub.CommitAccountReads(), posts)
					}
				} else if calls != 2 {
					t.Fatalf("incomplete worker proof did not retry: %d calls", calls)
				}
				return
			}
			if h.GitHub.CommitAccountReads() != 1 {
				t.Fatalf("read accounts %d times, want once", h.GitHub.CommitAccountReads())
			}
			h.Pass()
			if calls != 1 || h.GitHub.CommitAccountReads() != 1 {
				t.Fatalf("unchanged input repeated proof work: worker calls=%d account reads=%d", calls, h.GitHub.CommitAccountReads())
			}
			base = "ffffffffffffffffffffffffffffffffffffffff"
			h.Pass()
			if calls != 2 || h.GitHub.CommitAccountReads() != 2 {
				t.Fatalf("base move: worker calls=%d account reads=%d, want 2 and 2", calls, h.GitHub.CommitAccountReads())
			}
		})
	}
	t.Run("new review IDs read current account associations", func(t *testing.T) {
		t.Parallel()
		h := mergewindowtest.NewHarness(t, storetest.Open(t))
		o := h.Origin
		work := o.Clone(t)
		start := o.SHA("main")
		base := o.Commit(t, work, start, "base edits s5", map[string]string{"s.txt": body("s", map[int]string{5: "s5 base"})})
		mine := o.Commit(t, work, start, "head edits s5", map[string]string{"s.txt": body("s", map[int]string{5: "s5 mine"})})
		resolved := mergeWithEdits(t, o, work, mine, map[string]string{"s.txt": body("s", map[int]string{5: "s5 resolved"})}, "resolve base merge", mine, base)
		h.PushMain(start, base)
		h.Issue("ACME-1", "ACME", 2, "A")
		h.Open(1, "ACME-1", mine, "b1", "main")
		h.Approve(1, mine)
		h.Push(1, resolved)
		h.Settle(1, resolved)
		for i, step := range []struct {
			author string
			ready  bool
		}{{"alice", false}, {"bob", true}, {"", false}, {"bob", true}, {"alice", false}} {
			h.GitHub.SetCommitAccounts(resolved, step.author, "bill")
			h.Approve(1, resolved)
			h.Pass()
			posts := h.Posted()
			got := posts[len(posts)-1]
			if got.Head != resolved || strings.Contains(got.Summary, "; approved at "+resolved[:7]) != step.ready {
				t.Fatalf("review %d, author %q: stale account evidence: %+v", i+1, step.author, got)
			}
			if !step.ready && (!strings.Contains(got.Summary, "merge "+resolved[:7]) || strings.Contains(got.Summary, " not read)")) {
				t.Fatalf("review %d: expected a settled refusal naming the merge: %s", i+1, got.Summary)
			}
			if reads := h.GitHub.CommitAccountReads(); reads != i+1 {
				t.Fatalf("review %d made %d account reads, want %d", i+1, reads, i+1)
			}
			count := len(posts)
			h.Pass()
			if h.GitHub.CommitAccountReads() != i+1 || len(h.Posted()) != count {
				t.Fatal("the unchanged review repeated completed work")
			}
		}
	})
	t.Run("a known base conflict needs no approval proof", func(t *testing.T) {
		t.Parallel()
		h := mergewindowtest.NewHarness(t, storetest.Open(t))
		h.Evaluator.Load = func(context.Context, string, time.Time) (mergewindow.Snapshot, error) {
			p := pull(1, issueRank(2, "ACME", "A"), atHead(head))
			p.Conflicting = true
			return window(p), nil
		}
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			t.Errorf("a known conflicting pull request asked for proof: %s", r.URL.Path)
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
		t.Cleanup(server.Close)
		h.Evaluator.Worker = conflicts.NewClient(server.URL, server.Client())
		h.Pass()
		posts := h.Posted()
		if h.GitHub.CommitAccountReads() != 0 || len(posts) != 1 || !strings.Contains(posts[0].Summary, "conflicts with main") {
			t.Fatalf("known conflict: account reads=%d posts=%+v", h.GitHub.CommitAccountReads(), posts)
		}
	})
}

// The account query's alias bound does not truncate the conflict merges a head approval must
// clear. The last of 51 merges was made by its reviewer, so both batches must reach readiness.
func TestHeadApprovalAccountsBatching(t *testing.T) {
	t.Parallel()
	h := mergewindowtest.NewHarness(t, storetest.Open(t))
	merges := make([]string, 51)
	for i := range merges {
		merges[i] = fmt.Sprintf("%07x%033x", i+1, 0)
		h.GitHub.SetCommitAccounts(merges[i], "bob", "carol")
	}
	h.GitHub.SetCommitAccounts(merges[50], "alice", "carol")
	h.Evaluator.Load = func(_ context.Context, _ string, _ time.Time) (mergewindow.Snapshot, error) {
		s := window(pull(1, issueRank(2, "ACME", "A"), atHead("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")))
		s.PullRequests[0].FirstApproved = s.BaseSHA
		return s, nil
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req conflicts.ForwardMergeRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
		}
		out := conflicts.ForwardMergeResponse{}
		for _, pair := range req.Pairs {
			out.Answers = append(out.Answers, conflicts.ForwardMergeAnswer{Pair: pair, ConflictMerges: merges})
		}
		_ = json.NewEncoder(w).Encode(out)
	}))
	t.Cleanup(server.Close)
	h.Evaluator.Worker = conflicts.NewClient(server.URL, server.Client())
	h.Pass()
	posts := h.Posted()
	if h.GitHub.CommitAccountReads() != 2 || len(posts) != 1 || !strings.Contains(posts[0].Summary, "merge "+merges[50][:7]) {
		t.Fatalf("account batches=%d, posts=%+v, want two queries and the last merge's refusal", h.GitHub.CommitAccountReads(), posts)
	}
}

// A mint refused when an expired token is renewed for patches must establish the same
// repository-wide mint cooldown as a mint refused at the beginning of a pass.
func TestEvaluatorPostOrderKeepsRenewalMintBackoffAcrossReplicas(t *testing.T) {
	requireDatabaseInCI(t)
	x := newTwoRepositories(t)
	h := x.h
	h.Clock = clocktest.New(time.Now().UTC().Truncate(time.Microsecond))
	h.Evaluator.Clock = h.Clock
	recorder := &requestRecorder{}
	h.Evaluator.GitHub = h.GitHubClient(githubapp.WithHTTPClient(&http.Client{Transport: recorder}))
	h.Pass()
	x.w.since()
	x.grow(mergewindowtest.Repo)
	x.loading = func(repo string) {
		if repo == "o/s" {
			// The fake GitHub dates token expiry on the wall clock.
			h.Clock.Set(time.Now().UTC().Add(59*time.Minute + 30*time.Second))
			h.GitHub.RefuseCheckMints(mergewindowtest.Repo, http.StatusBadGateway, 100)
			x.loading = nil
		}
	}
	refusedMints := func() int {
		n := 0
		for _, request := range recorder.requests() {
			if request.method == http.MethodPost && strings.HasSuffix(request.path, "/access_tokens") && request.status == http.StatusBadGateway {
				n++
			}
		}
		return n
	}
	h.Pass()
	if got := refusedMints(); got != 1 {
		t.Fatalf("the patch renewal made %d refused Checks write mints, want 1", got)
	}
	// Changed input bypasses only the publication retry, not a refused mint's cooldown.
	x.grow(mergewindowtest.Repo)
	h.Clock.Advance(time.Second)
	// A complete read after the long pass keeps this case outside the give-way exception.
	if _, err := h.Store.Pool.Exec(t.Context(), `update merge_window_repositories set read_at = $1`, h.Clock.Now()); err != nil {
		t.Fatal(err)
	}
	second := replica(h.Evaluator)
	second.QueueCaps = h.Evaluator.QueueCaps
	second.GitHub = h.GitHubClient(githubapp.WithHTTPClient(&http.Client{Transport: recorder}))
	second.Pass(t.Context())
	if got := refusedMints(); got != 1 {
		t.Fatalf("a fresh replica one second after a refused patch-renewal mint made %d refused Checks write mints, want 1 until the mint retry time", got)
	}
}
