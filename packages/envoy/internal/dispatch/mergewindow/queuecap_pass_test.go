package mergewindow_test

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/delivery"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow/mergewindowtest"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/logtest"
)

// newCapHarness is the harness with pull requests #1 (ACME-1 at P2), #2 (ACME-2 at P1) and #3
// (ACME-3 at P3), each on main with a change of its own, approved and settled, and setting, which
// gives the evaluator the queue caps DISPATCH_MERGE_WINDOW_QUEUE_CAPS's value names.
func newCapHarness(t *testing.T) (*mergewindowtest.Harness, *writes, map[int]string, func(string)) {
	t.Helper()
	h := mergewindowtest.NewHarness(t, storetest.Open(t))
	base := h.Origin.SHA("main")
	heads := map[int]string{}
	for n, issue := range map[int]string{1: "ACME-1", 2: "ACME-2", 3: "ACME-3"} {
		heads[n] = h.Commit(base, issue+" edits its own file", map[string]string{issue + ".txt": issue + "\n"})
	}
	h.Issue("ACME-1", "ACME", 2, "M")
	h.Issue("ACME-2", "ACME", 1, "M")
	h.Issue("ACME-3", "ACME", 3, "M")
	for n := 1; n <= 3; n++ {
		h.Open(n, []string{"", "ACME-1", "ACME-2", "ACME-3"}[n], heads[n], []string{"", "b1", "b2", "b3"}[n], "main")
		h.Approve(n, heads[n])
		h.Settle(n, heads[n])
	}
	setting := func(value string) {
		t.Helper()
		caps, err := mergewindow.ParseQueueCaps(value, []string{mergewindowtest.Repo})
		if err != nil {
			t.Fatalf("ParseQueueCaps(%q): %v", value, err)
		}
		h.Evaluator.QueueCaps = caps
	}
	return h, &writes{h: h}, heads, setting
}

// The evaluator's pass posts what the cap its setting names decides, from the queue the
// reconcile's read recorded: before a read of the queue, the queue is not read and no ready pull
// request is freed; at a cap of 1, the highest-ranked takes the place and the others wait; once it
// is in the queue, the others wait on a full queue, and since a wait's title names nothing that
// moves, the new numbers are a patch of each waiting head's summary, posted after every create of
// the pass, never a new run that would wake its merger; and a new value of the setting changes the
// next pass's verdicts.
func TestTheEvaluatorPostsWhatTheQueueCapSettingDecides(t *testing.T) {
	t.Parallel()
	requireDatabaseInCI(t)
	h, w, heads, setting := newCapHarness(t)
	setting("o/r=1")
	h.Pass()
	unread := "Not judged: the merge queue of o/r"
	w.require(t, "before a read of the queue", create(heads[1], "failure", unread), create(heads[2], "failure", unread), create(heads[3], "failure", unread))

	h.Reconcile()
	h.Pass()
	w.require(t, "an empty queue at a cap of 1", create(heads[2], "success", freeTitle(2)),
		create(heads[1], "failure", capTitle(1, 1)), create(heads[3], "failure", capTitle(3, 1)))

	group := h.Enqueue(2)
	h.Pass()
	posted := w.require(t, "#2 in the queue", create(heads[2], "success", queuedTitle(2)), create(group, "success", mergeGroupTitle),
		patch(heads[1]), patch(heads[3]))
	for k, p := range posted {
		if p.Method == http.MethodPatch && k < 2 {
			t.Fatalf("#2 in the queue: the pass patched %s before a create; posted %+v", p.Head, posted)
		}
		if p.Method == http.MethodPatch && !strings.Contains(p.Summary, "the queue holds 1 entry and its cap is 1") {
			t.Fatalf("#2 in the queue: the patch of %s says %q, want the queue's new length", p.Head, p.Summary)
		}
	}

	setting("o/r=3")
	h.Pass()
	w.require(t, "the cap raised to 3", create(heads[1], "success", freeTitle(1)), create(heads[3], "success", freeTitle(3)))
}

// A patch of a wait's numbers never spends the half of either post bound kept for creates: it
// reserves an attempt only while the installation's attempts of the last minute and hour stay under
// CapWaitPostsPerMinute and CapWaitPostsPerHour. With a backlog of attempts in this repository and
// another that leaves one attempt under the hour's share, the pass still creates every run it needs,
// and patches one waiting head, the one whose numbers were posted longest ago, not the first by
// head; the other's patch waits until the backlog leaves the hour, then posts.
func TestTheEvaluatorKeepsHalfOfEachPostBoundForCreates(t *testing.T) {
	t.Parallel()
	requireDatabaseInCI(t)
	h, w, heads, setting := newCapHarness(t)
	setting("o/r=1")
	h.Reconcile()
	h.Pass()
	w.require(t, "an empty queue at a cap of 1", create(heads[2], "success", freeTitle(2)),
		create(heads[1], "failure", capTitle(1, 1)), create(heads[3], "failure", capTitle(3, 1)))
	now := h.Clock.Now()
	backlog(t, h, 2)
	stale, fresh := heads[1], heads[3]
	if stale < fresh {
		stale, fresh = fresh, stale
	}
	if _, err := h.Store.Pool.Exec(t.Context(), `update merge_window_verdicts set posted_at = $2 where head_sha = $1`, stale, now.Add(-10*time.Minute)); err != nil {
		t.Fatal(err)
	}
	group := h.Enqueue(2)
	h.Pass()
	w.require(t, "creates beside a full patch backlog", create(heads[2], "success", queuedTitle(2)), create(group, "success", mergeGroupTitle), patch(stale))
	h.Clock.Advance(time.Minute + time.Second)
	h.Pass()
	w.require(t, "the backlog out of the hour", patch(fresh))
}

// A queue stay's patch keeps the run published at its head, title and all, but it is no patch of
// a wait's numbers even where that run is a wait for the queue cap: it posts on the whole of each
// bound, before the patches of a wait's numbers, as any other patch does. Here #1 waits for the
// cap and is enqueued, and a read of the queue then finds an entry that names no pull request, so
// #1's head keeps its wait's run and gets a stay's patch, while #3, whose run was posted longer
// ago, gets a patch of its wait's numbers. With a backlog that leaves the share of a wait's patches
// one attempt after the pass's creates, the stay's patch posts and #3's waits.
func TestTheEvaluatorPostsTheStayPatchOfAWaitsRunOnTheWholeBound(t *testing.T) {
	t.Parallel()
	requireDatabaseInCI(t)
	h, w, heads, setting := newCapHarness(t)
	setting("o/r=1")
	h.Reconcile()
	h.Pass()
	w.require(t, "an empty queue at a cap of 1", create(heads[2], "success", freeTitle(2)),
		create(heads[1], "failure", capTitle(1, 1)), create(heads[3], "failure", capTitle(3, 1)))
	now := h.Clock.Now()
	group := h.Enqueue(1)
	h.GitHub.HideQueuePulls()
	h.Reconcile()
	backlog(t, h, 2)
	if _, err := h.Store.Pool.Exec(t.Context(), `update merge_window_verdicts set posted_at = $2 where head_sha = $1`, heads[3], now.Add(-10*time.Minute)); err != nil {
		t.Fatal(err)
	}
	h.Pass()
	posted := w.require(t, "a stay at #1's waiting head beside #3's older wait", create(heads[2], "failure", capTitle(2, 1)),
		create(group, "success", mergeGroupTitle), patch(heads[1]))
	for _, p := range posted {
		if p.Method == http.MethodPatch && !strings.Contains(p.Summary, "keeps the result it was given at this commit") {
			t.Fatalf("the patch of #1's head says %q, want a stay's summary", p.Summary)
		}
	}
	if conclusion, title, _, ok := published(t, h, heads[1]); !ok || conclusion != "failure" || title != capTitle(1, 1) {
		t.Fatalf("#1's head holds %q %q (%t), want its wait's run kept", conclusion, title, ok)
	}
}

// backlog fills the installation's attempts of the last hour so that, after creates more attempts
// of the pass to come, the share of a wait's patches leaves exactly one. It was posted a minute
// short of an hour ago, so it leaves the hour a minute from now, well within the bound on GitHub's
// facts, which the next pass still needs read.
func backlog(t *testing.T, h *mergewindowtest.Harness, creates int) {
	t.Helper()
	now := h.Clock.Now()
	var spent int
	if err := h.Store.Pool.QueryRow(t.Context(), `select count(*) from merge_window_post_attempts where installation = 'installation:1' and attempted_at > $1`,
		now.Add(-time.Hour)).Scan(&spent); err != nil {
		t.Fatal(err)
	}
	if _, err := h.Store.Pool.Exec(t.Context(), `insert into merge_window_post_attempts (installation, attempted_at, repo, head_sha, unresolved, creates_run)
		select 'installation:1', $1, 'o/other', lpad(to_hex(n), 40, '0'), false, false from generate_series(1, $2) n`,
		now.Add(-59*time.Minute), mergewindow.CapWaitPostsPerHour-spent-creates-1); err != nil {
		t.Fatal(err)
	}
}

// twoRepositories is the harness judging two repositories, o/r with #1 and #2 and o/s with #3, #4
// and #5 once opened, each at a cap of 1 over a queue of one entry, read, so every pull request
// waits. Each window is o/r's facts with its own pull requests and its own queue; loading, where
// set, runs as a repository's window is loaded.
type twoRepositories struct {
	h       *mergewindowtest.Harness
	w       *writes
	heads   map[int]string
	queues  map[string][]mergewindow.QueueEntry
	loading func(repo string)
}

func newTwoRepositories(t *testing.T) *twoRepositories {
	t.Helper()
	h := mergewindowtest.NewHarness(t, storetest.Open(t))
	h.Origin.Serve(t, "o/s")
	repos := []string{mergewindowtest.Repo, "o/s"}
	x := &twoRepositories{h: h, w: &writes{h: h}, heads: map[int]string{}, queues: map[string][]mergewindow.QueueEntry{
		repos[0]: {{Number: 90, Head: headOf(90), Position: 1}},
		repos[1]: {{Number: 91, Head: headOf(91), Position: 1}},
	}}
	for n := 1; n <= 4; n++ {
		x.open(n)
	}
	members := map[string][]int{repos[0]: {1, 2}, repos[1]: {3, 4, 5}}
	caps, err := mergewindow.ParseQueueCaps("o/r=1,o/s=1", repos)
	if err != nil {
		t.Fatal(err)
	}
	h.Evaluator.Repos, h.Evaluator.QueueCaps = repos, caps
	h.Evaluator.Load = func(ctx context.Context, repo string, now time.Time) (mergewindow.Snapshot, error) {
		if x.loading != nil {
			x.loading(repo)
		}
		s, err := delivery.LoadWindowSnapshot(ctx, h.Store.Pool, mergewindowtest.Repo, now)
		if err != nil {
			return s, err
		}
		s.Repo, s.Queue, s.QueueUnread = repo, x.queues[repo], ""
		s.PullRequests = slices.DeleteFunc(s.PullRequests, func(p mergewindow.PullRequest) bool { return !slices.Contains(members[repo], p.Number) })
		return s, nil
	}
	return x
}

// open opens pull request #n on main with a change of its own, its issue ACME-n at P(n-1), at most
// P3, approved and settled.
func (x *twoRepositories) open(n int) {
	key := fmt.Sprintf("ACME-%d", n)
	base := x.h.Origin.SHA("main")
	x.heads[n] = x.h.Commit(base, key+" edits its own file", map[string]string{key + ".txt": key + "\n"})
	x.h.Issue(key, "ACME", min(n-1, 3), fmt.Sprintf("M%d", n))
	x.h.Open(n, key, x.heads[n], fmt.Sprintf("b%d", n), "main")
	x.h.Approve(n, x.heads[n])
	x.h.Settle(n, x.heads[n])
}

// grow adds an entry to each repository's queue.
func (x *twoRepositories) grow(repos ...string) {
	for _, repo := range repos {
		x.queues[repo] = append(x.queues[repo], mergewindow.QueueEntry{Number: 92, Head: headOf(92), Position: len(x.queues[repo]) + 1})
	}
}

// Within a pass, every create of every capped repository posts before any patch of a wait's
// numbers, and those patches go stalest first across the repositories, not one repository after
// another. Every pull request of both repositories waits; their runs were last posted #3 first,
// then #1, #4 and #2. When both queues grow and #5 opens in o/s, with a backlog that leaves the
// share one attempt, the pass creates #5's run first and gives the one attempt to o/s's #3, not to
// o/r's newer #1; once the backlog leaves the hour, #1, #4 and #2 are patched in that order, the two
// repositories' heads interleaved.
func TestTheEvaluatorPostsEveryCreateBeforeAnyPatchAndPatchesStalestFirstAcrossRepositories(t *testing.T) {
	t.Parallel()
	requireDatabaseInCI(t)
	x := newTwoRepositories(t)
	h, w, heads := x.h, x.w, x.heads
	h.Pass()
	w.require(t, "every pull request waiting", create(heads[1], "failure", capTitle(1, 1)), create(heads[2], "failure", capTitle(2, 1)),
		create(heads[3], "failure", capTitle(3, 1)), create(heads[4], "failure", capTitle(4, 1)))
	now := h.Clock.Now()
	for k, n := range []int{3, 1, 4, 2} {
		if _, err := h.Store.Pool.Exec(t.Context(), `update merge_window_verdicts set posted_at = $2 where head_sha = $1`, heads[n], now.Add(time.Duration(k*2-10)*time.Minute)); err != nil {
			t.Fatal(err)
		}
	}
	x.grow(mergewindowtest.Repo, "o/s")
	x.open(5)
	backlog(t, h, 1)
	h.Pass()
	posted := w.require(t, "both queues grown, #5 open, one attempt in the share", create(heads[5], "failure", capTitle(5, 1)), patch(heads[3]))
	if posted[0].Method != http.MethodPost {
		t.Fatalf("the pass patched %s before it created #5's run", posted[0].Head)
	}
	h.Clock.Advance(time.Minute + time.Second)
	h.Pass()
	posted = w.require(t, "the backlog out of the hour", patch(heads[1]), patch(heads[4]), patch(heads[2]))
	if order := []string{posted[0].Head, posted[1].Head, posted[2].Head}; !slices.Equal(order, []string{heads[1], heads[4], heads[2]}) {
		t.Fatalf("the pass patched %v, want #1, #4 and #2 in the order their runs were last posted", order)
	}
}

// A repository's patches post after every later repository is judged, so its check token is read
// again before them: a token with a minute or less of its life left is minted anew, as at the start
// of a repository's pass. Here o/s's judgement takes the clock 59.5 minutes past the mint of o/r's
// token, and o/r's patches post with a new one.
func TestTheEvaluatorReadsTheCheckTokenAgainBeforeARepositorysPatches(t *testing.T) {
	t.Parallel()
	requireDatabaseInCI(t)
	x := newTwoRepositories(t)
	h, w, heads := x.h, x.w, x.heads
	h.Pass()
	created := w.require(t, "every pull request waiting", create(heads[1], "failure", capTitle(1, 1)), create(heads[2], "failure", capTitle(2, 1)),
		create(heads[3], "failure", capTitle(3, 1)), create(heads[4], "failure", capTitle(4, 1)))
	first := created[slices.IndexFunc(created, func(p mergewindowtest.PostedCheckRun) bool { return p.Head == heads[1] })].Token
	x.grow(mergewindowtest.Repo)
	x.loading = func(repo string) {
		if repo == "o/s" {
			h.Clock.Advance(59*time.Minute + 30*time.Second)
			x.loading = nil
		}
	}
	h.Pass()
	for _, p := range w.require(t, "o/r's queue grown while o/s is judged", patch(heads[1]), patch(heads[2])) {
		if p.Token == first || !h.GitHub.Minted(p.Token) {
			t.Fatalf("o/r's patch of %s carried the token minted an hour ago (%t) or one the fake did not mint", p.Head, p.Token == first)
		}
	}
}

// The evaluator logs that the App cannot write check runs once for a repository until a pass of it
// starts with its check token, whichever mint finds Checks write gone. Here o/r's pass starts with
// its token, and while o/s is judged the clock comes within a minute of that token's end and the
// App loses Checks write, so the mint before o/r's patches (renew) is the one that finds it gone,
// and logs. A minute later the next pass's mint at o/r's start finds it gone too, and logs nothing
// more. The evaluator takes a client of its own then, as another process's would be, since the
// first one keeps the grant it read before.
func TestTheEvaluatorLogsAMissingChecksWriteOnceWhicheverMintFindsIt(t *testing.T) {
	t.Parallel()
	requireDatabaseInCI(t)
	x := newTwoRepositories(t)
	h := x.h
	var logged logtest.Buffer
	h.Evaluator.Log = slog.New(slog.NewJSONHandler(&logged, nil))
	noChecksWrite := func() int {
		t.Helper()
		logs := 0
		for _, record := range logtest.JSONLines(t, logged.String()) {
			if record["level"] == "ERROR" && record["permission"] == "checks" && record["repository"] == mergewindowtest.Repo {
				logs++
			}
		}
		return logs
	}
	h.Pass()
	x.grow(mergewindowtest.Repo)
	x.loading = func(repo string) {
		if repo == "o/s" {
			h.Clock.Advance(59*time.Minute + 30*time.Second)
			h.GitHub.SetChecksPermission("read")
			h.Evaluator.GitHub = h.GitHubClient()
			x.loading = nil
		}
	}
	h.Pass()
	if logs := noChecksWrite(); logs != 1 {
		t.Fatalf("the pass whose mint before o/r's patches found Checks write gone logged %d errors naming it for o/r, want one:\n%s", logs, logged.String())
	}
	h.Clock.Advance(time.Minute + time.Second)
	h.Pass()
	if logs := noChecksWrite(); logs != 1 {
		t.Fatalf("after the next pass's mint at o/r's start found Checks write gone too, o/r has %d errors naming it, want still one:\n%s", logs, logged.String())
	}
}

// The renewal of a repository's check token before its patches mints by the rule of a mint at
// the start of a pass: no replica mints it inside the stored mint retry time, not even one that
// judged the repository with its cached token. Here, fifty minutes after the pass that minted o/r's
// token, another replica with no token of its own is refused a mint of it, and GitHub names an
// hour. In the next pass the clock comes within a minute of that token's end while o/s is read, so
// o/r's patches need a new token: the pass mints none, and the patches wait for the stored retry
// time, when they post with a new one. Negative control: renew minting through repoToken at once,
// as it did before, mints o/r's token inside the other replica's retry time and posts the patches,
// and the test fails.
func TestEvaluatorPostOrderRenewsNoTokenInsideAnotherReplicasMintRetry(t *testing.T) {
	t.Parallel()
	requireDatabaseInCI(t)
	x := newTwoRepositories(t)
	h, w, heads := x.h, x.w, x.heads
	h.Pass()
	created := w.require(t, "every pull request waiting", create(heads[1], "failure", capTitle(1, 1)), create(heads[2], "failure", capTitle(2, 1)),
		create(heads[3], "failure", capTitle(3, 1)), create(heads[4], "failure", capTitle(4, 1)))
	first := created[slices.IndexFunc(created, func(p mergewindowtest.PostedCheckRun) bool { return p.Head == heads[1] })].Token
	// readNow stores a complete read of the window at the clock's time, so that no pass here is at
	// the give-way bound, whose one mint is the start of a pass's alone.
	readNow := func() {
		t.Helper()
		if _, err := h.Store.Pool.Exec(t.Context(), `update merge_window_repositories set read_at = $1`, h.Clock.Now()); err != nil {
			t.Fatal(err)
		}
	}
	h.Clock.Advance(50 * time.Minute)
	readNow()
	x.grow(mergewindowtest.Repo)
	other := replica(h.Evaluator)
	other.QueueCaps, other.GitHub = h.Evaluator.QueueCaps, h.GitHubClient()
	h.GitHub.RefuseCheckMintsAfter(mergewindowtest.Repo, http.StatusTooManyRequests, time.Hour, 1)
	other.Pass(t.Context())
	w.require(t, "the other replica's pass, whose mint GitHub refused")
	_, retry, _ := mintState(t, h)
	if retry == nil || !retry.After(h.Clock.Now().Add(10*time.Minute)) {
		t.Fatalf("the other replica's refused mint stored the mint retry time %v, want one past the next pass's renewal of o/r's token", retry)
	}

	x.grow(mergewindowtest.Repo)
	x.loading = func(repo string) {
		if repo == "o/s" {
			h.Clock.Advance(9*time.Minute + 30*time.Second)
			x.loading = nil
		}
	}
	before := h.GitHub.CheckMints(mergewindowtest.Repo)
	h.Pass()
	if mints := h.GitHub.CheckMints(mergewindowtest.Repo) - before; mints != 0 {
		t.Fatalf("the renewal of o/r's token before its patches made %d Checks write mints inside the other replica's mint retry time, want none", mints)
	}
	w.require(t, "o/r's queue grown again while o/s is read")
	retryAt, mintRetryAt, _ := mintState(t, h)
	requireTime(t, "o/r's mint retry time after the held renewal", mintRetryAt, *retry)
	requireTime(t, "o/r's retry time after the held renewal", retryAt, *retry)

	h.Clock.Set(*retry)
	readNow()
	h.Pass()
	for _, p := range w.require(t, "o/r at the mint retry time", patch(heads[1]), patch(heads[2])) {
		if p.Token == first || !h.GitHub.Minted(p.Token) {
			t.Fatalf("o/r's patch of %s carried the token minted before the refusal (%t) or one the fake did not mint", p.Head, p.Token == first)
		}
	}
}

// A repository's new runs post failures first: a failure holds a merge, so a hold is posted
// before a pass. Here the one pull request freed is the one whose head sorts first, so an order by
// head alone would post its success before the two failures.
func TestTheEvaluatorPostsEveryFailureBeforeAnySuccess(t *testing.T) {
	t.Parallel()
	requireDatabaseInCI(t)
	h := mergewindowtest.NewHarness(t, storetest.Open(t))
	w := &writes{h: h}
	base := h.Origin.SHA("main")
	heads := map[int]string{}
	for n := 1; n <= 3; n++ {
		key := fmt.Sprintf("ACME-%d", n)
		heads[n] = h.Commit(base, key+" edits its own file", map[string]string{key + ".txt": key + "\n"})
	}
	first := 1
	for n := 2; n <= 3; n++ {
		if heads[n] < heads[first] {
			first = n
		}
	}
	for n := 1; n <= 3; n++ {
		key := fmt.Sprintf("ACME-%d", n)
		priority := 2
		if n == first {
			priority = 0
		}
		h.Issue(key, "ACME", priority, fmt.Sprintf("M%d", n))
		h.Open(n, key, heads[n], fmt.Sprintf("b%d", n), "main")
		h.Approve(n, heads[n])
		h.Settle(n, heads[n])
	}
	caps, err := mergewindow.ParseQueueCaps("o/r=1", []string{mergewindowtest.Repo})
	if err != nil {
		t.Fatal(err)
	}
	h.Evaluator.QueueCaps = caps
	h.Reconcile()
	h.Pass()
	posted := w.since()
	var conclusions []string
	for _, p := range posted {
		conclusions = append(conclusions, p.Conclusion)
	}
	if !slices.Equal(conclusions, []string{"failure", "failure", "success"}) || posted[2].Head != heads[first] {
		t.Fatalf("the pass posted %v, the success at %s; want both failures before #%d's success", conclusions, posted[len(posted)-1].Head, first)
	}
}

// A pull request pushed to a new head while it was queued has no run at that head: whatever the
// recorded queue says, the window gives the new head its own verdict at once, since no run there
// can be kept, and a merger reads no run as permission to go on. Approved and settled at the new
// head, #3's verdict is one the cap alone decides, so only the missing run ends the keep: the cap
// judges #3, and with its own entry still counted it waits behind #2 and #1.
func TestTheEvaluatorPostsTheVerdictOfAPushedHeadWithNoRunWhileItsMoveWaits(t *testing.T) {
	t.Parallel()
	requireDatabaseInCI(t)
	h, w, heads, setting := newCapHarness(t)
	setting("o/r=1")
	h.Reconcile()
	group := h.Enqueue(3)
	h.Pass()
	w.require(t, "#3 in the queue", create(heads[3], "success", queuedTitle(3)), create(group, "success", mergeGroupTitle),
		create(heads[2], "failure", capTitle(2, 1)), create(heads[1], "failure", capTitle(1, 1)))
	pushed := h.Commit(heads[3], "ACME-3 edits its file again", map[string]string{"ACME-3.txt": "again\n"})
	// The approval's refresh reads the queue, so it comes before the push, whose move then waits.
	h.Approve(3, pushed)
	h.Settle(3, pushed)
	h.PushUnread(3, pushed)
	h.Pass()
	w.require(t, "#3 pushed, approved and settled before a read of the queue", create(pushed, "failure", capTitle(3, 1)))
}

// A pull request the recorded queue names keeps its published run while a dequeue of it waits for
// a read of the queue: the pass posts nothing, so it gets no success ahead of its rank and no wait,
// and its entry counts as the record says. Once the read answers, the cap judges it by rank: #2
// takes the free place, and #3 waits behind #1.
func TestTheEvaluatorKeepsTheRunOfADequeuedPullRequestUntilTheQueueIsRead(t *testing.T) {
	t.Parallel()
	requireDatabaseInCI(t)
	h, w, heads, setting := newCapHarness(t)
	setting("o/r=1")
	h.Reconcile()
	group := h.Enqueue(3)
	h.Pass()
	w.require(t, "#3 in the queue", create(heads[3], "success", queuedTitle(3)), create(group, "success", mergeGroupTitle),
		create(heads[2], "failure", capTitle(2, 1)), create(heads[1], "failure", capTitle(1, 1)))
	h.MoveUnread(3, false)
	h.Pass()
	w.require(t, "the dequeue of #3 before a read of the queue")
	h.Reconcile()
	h.Pass()
	w.require(t, "the queue read after the dequeue", create(heads[2], "success", freeTitle(2)), create(heads[3], "failure", capTitle(3, 1)), patch(heads[1]))
}

// A late delivery of an enqueue the queue read already found leaves the pull request in the
// queue with its run: the pass posts nothing while the delivery waits for a read, no wait for the
// cap on a pull request in the queue, and nothing after the read finds it queued again.
func TestTheEvaluatorKeepsTheRunOfAPullRequestInTheQueueWhileALateEnqueueWaitsForARead(t *testing.T) {
	t.Parallel()
	requireDatabaseInCI(t)
	h, w, heads, setting := newCapHarness(t)
	setting("o/r=1")
	h.Reconcile()
	group := h.Enqueue(2)
	h.Pass()
	w.require(t, "#2 in the queue", create(heads[2], "success", queuedTitle(2)), create(group, "success", mergeGroupTitle),
		create(heads[1], "failure", capTitle(1, 1)), create(heads[3], "failure", capTitle(3, 1)))
	h.MoveUnread(2, true)
	h.Pass()
	w.require(t, "a late enqueue of #2 before a read of the queue")
	h.Reconcile()
	h.Pass()
	w.require(t, "the queue read after the late enqueue")
}
