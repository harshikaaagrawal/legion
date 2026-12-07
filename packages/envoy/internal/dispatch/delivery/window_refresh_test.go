package delivery

// The merge window's refresh between complete passes (WindowReconcile.Refresh): what a failed,
// fenced or differently spelled read leaves, and that one lane's failure leaves the other to run.

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sjawhar/envoy/internal/cistore"
	"github.com/sjawhar/envoy/internal/dispatch/duty"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/testwait"
)

// windowKeyedCI is a fake of the listener's CI record bucket that keys each record as the bucket
// does (cistore.Key), so a read under another spelling of the repository finds nothing.
type windowKeyedCI map[string]cistore.State

func (c windowKeyedCI) Head(_ context.Context, owner, repo, number, sha string) (cistore.State, bool, error) {
	state, ok := c[cistore.Key(owner, repo, number, sha)]
	return state, ok, nil
}

// A writers-only read GitHub refuses leaves the approval it was to confirm unknown, not absent:
// ReadWindow answers #7 with its reviews unread, and Ready names them rather than finding #7
// approved by no writer. A refresh does not read #7 again while its reviews are unread, and the
// next complete pass reads them, after which alice's approval counts. Negative control: a refusal
// that marks nothing, or a ReadWindow that leaves out a pull request with its reviews unread,
// answers no #7.
func TestARefusedWritersOnlyReadLeavesTheReviewsUnread(t *testing.T) {
	t.Parallel()
	r, fake := newWindowTestReconcile(t, &windowTestCI{present: true})
	recordWindowPayload(t, t.Context(), r.pool, map[string]any{"kind": "pr", "action": "opened", "number": "7", "head_sha": "head-7", "base_ref": "main", "draft": "false"})
	recordWindowApproval(t, r, "alice", 7, 7)
	fake.mu.Lock()
	fake.pulls, fake.direct[7], fake.directRefused = nil, windowTestPull(7, "main"), true
	fake.mu.Unlock()
	if err := r.Refresh(t.Context()); err == nil {
		t.Fatal("a refused writers-only read returned no error")
	}
	p := windowFactsOf(t, r, 7)
	ready := mergewindow.Ready(mergewindow.PullRequest{Number: 7, Head: p.Head.HeadSHA, FactsHead: p.Facts.HeadSHA, Unread: p.Facts.Unread}, []string{"ci-ok"})
	if ready.Ready || ready.Unread != "the reviews of #7" {
		t.Fatalf("Ready(#7) after a refused read = %+v, want not ready with its reviews unread", ready)
	}
	if err := r.Refresh(t.Context()); err != nil {
		t.Fatalf("a refresh with #7's reviews unread: %v", err)
	}
	fake.mu.Lock()
	reads := fake.directReads
	fake.directRefused = false
	fake.mu.Unlock()
	if reads != 1 {
		t.Fatalf("two refreshes made %d direct reads, want 1: #7's reviews were unread for the second", reads)
	}
	if err := r.Pass(t.Context()); err != nil {
		t.Fatalf("Pass: %v", err)
	}
	if got, want := windowReviewLines(t, r), []string{"#7 alice APPROVED"}; !slices.Equal(got, want) {
		t.Fatalf("ReadWindow's reviews after the complete pass = %q, want %q", got, want)
	}
}

// A refused writers-only read leaves #7's reviews unread only until a read answers them, also once
// the approval it was to confirm is gone: alice's approval is dismissed, so the list does not
// record #7 and Dispatch holds no approval of it, and the complete pass still reads #7 directly.
// That read answers no opinion, which clears the mark, and ReadWindow then answers no #7, so #7
// holds no conflicting pull request below it as unknown. Negative control: a pass that reads
// directly only the pull requests with an approval or a queue place leaves #7's reviews unread,
// and ReadWindow answers #7.
func TestAnAnsweredReadClearsReviewsAWithdrawnApprovalLeftUnread(t *testing.T) {
	t.Parallel()
	r, fake := newWindowTestReconcile(t, &windowTestCI{present: true})
	recordWindowPayload(t, t.Context(), r.pool, map[string]any{"kind": "pr", "action": "opened", "number": "7", "head_sha": "head-7", "base_ref": "main", "draft": "false"})
	recordWindowApproval(t, r, "alice", 7, 7)
	fake.mu.Lock()
	fake.pulls, fake.directRefused = nil, true
	fake.mu.Unlock()
	if err := r.Refresh(t.Context()); err == nil {
		t.Fatal("a refused writers-only read returned no error")
	}
	if _, err := RecordWindowEnvelope(t.Context(), r.pool, []string{"acme/widgets"}, `{"kind":"review","action":"dismissed","repo":"acme/widgets","number":"7","head_sha":"head-7","author":"alice","review_id":"7","state":"dismissed","commit_id":"head-7","submitted_at":"2026-01-01T00:07:00Z"}`); err != nil {
		t.Fatal(err)
	}
	if p := windowFactsOf(t, r, 7); p.Facts == nil || !slices.Contains(p.Facts.Unread, mergewindow.UnreadReviews) {
		t.Fatalf("#7's facts after the refused read and the dismissal = %+v, want its reviews unread", p.Facts)
	}
	withdrawn := windowTestPull(7, "main")
	withdrawn["latestOpinionatedReviews"] = map[string]any{"pageInfo": map[string]any{"hasNextPage": false}, "nodes": []any{}}
	fake.mu.Lock()
	fake.pulls, fake.direct[7], fake.directRefused = []map[string]any{withdrawn}, withdrawn, false
	fake.mu.Unlock()
	if err := r.Pass(t.Context()); err != nil {
		t.Fatalf("Pass: %v", err)
	}
	read, err := ReadWindow(t.Context(), r.pool, "acme/widgets")
	if err != nil {
		t.Fatalf("ReadWindow: %v", err)
	}
	if i := slices.IndexFunc(read.PullRequests, func(p WindowPullRequest) bool { return p.Head.Number == 7 }); i >= 0 {
		t.Fatalf("ReadWindow after the complete pass answered #7 with facts %+v, want no #7: a direct read answered it with no opinion", read.PullRequests[i].Facts)
	}
}

// A complete pass due while another session holds the reconcile's lease, as a sibling replica's
// refresh holds it, stays owed: once the lease is free this process makes the pass, rather than
// leaving the period with none. The sibling is a second database session holding the lease's
// advisory lock, by its two keys (duty's lease namespace and the name's hashtext). Negative
// control: a Run that moved past the tick when its pass was refused would make no pass until the
// next period, five minutes on, and the wait below, which gives up after a minute, would end first.
func TestAPassDueWhileASiblingHoldsTheLeaseStillRuns(t *testing.T) {
	t.Parallel()
	r, _ := newWindowTestReconcile(t, &windowTestCI{present: true})
	var buffer lockedBuffer
	r.logger = slog.New(slog.NewJSONHandler(&buffer, nil))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	sibling, err := pgx.ConnectConfig(ctx, r.pool.Config().ConnConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer sibling.Close(context.Background())
	const leaseNamespace = int32(0x4C4F4F50)
	if _, err := sibling.Exec(ctx, `select pg_advisory_lock($1, hashtext($2))`, leaseNamespace, windowReconcileLease); err != nil {
		t.Fatal(err)
	}
	leases, err := r.pool.Leases()
	if err != nil {
		t.Fatal(err)
	}
	lease, err := leases.For(windowReconcileLease)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { defer close(done); r.Run(ctx, lease, nil) }()
	defer func() { cancel(); <-done }()
	testwait.Until(t, "a refused attempt at the boot pass", func() (bool, bool) {
		for _, record := range loggedRecords(&buffer) {
			if record["msg"] == "dispatch duty: leased pass skipped" {
				return true, true
			}
		}
		return false, false
	})
	passes := func() int {
		var n int
		if err := r.pool.QueryRow(ctx, `select count(*) from merge_window_repositories`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if n := passes(); n != 0 {
		t.Fatalf("%d repositories read while the sibling held the lease, want none", n)
	}
	if _, err := sibling.Exec(ctx, `select pg_advisory_unlock($1, hashtext($2))`, leaseNamespace, windowReconcileLease); err != nil {
		t.Fatal(err)
	}
	testwait.Eventually(t, "the owed pass once the sibling let the lease go", func() bool { return passes() > 0 })
}

// An event that reaches #7's facts row while the writers-only read of its approval is in flight
// fences that read off, so it writes nothing. While the approval is unconfirmed and its reviews
// read, the read asks for another refresh (MergeWindowRefreshChannel), and that refresh confirms
// the approval. Negative control: a fenced read that asks for nothing leaves no notification.
func TestAFencedWritersOnlyReadAsksForAnotherRefresh(t *testing.T) {
	t.Parallel()
	r, fake := newWindowTestReconcile(t, &windowTestCI{present: true})
	refresh := listenConn(t, t.Context(), r.pool, MergeWindowRefreshChannel)
	recordWindowApproval(t, r, "alice", 7, 7)
	if nextNotification(t, t.Context(), refresh, 2*time.Second) == nil {
		t.Fatal("the approval woke no refresh")
	}
	fake.mu.Lock()
	fake.pulls, fake.direct[7] = nil, windowTestPull(7, "main")
	fake.beforeDirect = sync.OnceFunc(func() {
		if _, err := RecordWindowEnvelope(t.Context(), r.pool, []string{"acme/widgets"}, `{"kind":"pr","action":"labeled","repo":"acme/widgets","number":"7","head_sha":"head-7","base_ref":"main"}`); err != nil {
			t.Error(err)
		}
	})
	fake.mu.Unlock()
	if err := r.Refresh(t.Context()); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	if got := windowReviewLines(t, r); len(got) != 0 {
		t.Fatalf("ReadWindow's reviews after a fenced read = %q, want none", got)
	}
	if nextNotification(t, t.Context(), refresh, 2*time.Second) == nil {
		t.Fatal("a fenced writers-only read asked for no other refresh")
	}
	if err := r.Refresh(t.Context()); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	if got, want := windowReviewLines(t, r), []string{"#7 alice APPROVED"}; !slices.Equal(got, want) {
		t.Fatalf("ReadWindow's reviews after the second refresh = %q, want %q", got, want)
	}
}

// A refresh reads a head's CI record under the repository's name as the direct read's own answer
// spells it, which can differ in case from the setting's lower-cased one. On a process that has
// made no complete pass, since another replica served every period, the record of Acme/Widgets#7
// at head-7 is found and #7's checks are read. Negative control: a key built from the setting's
// acme/widgets finds no record and leaves #7's checks unread.
func TestARefreshReadsTheCIRecordUnderGitHubsSpelling(t *testing.T) {
	t.Parallel()
	record := cistore.State{Owner: "Acme", Repo: "Widgets", Number: "7", SHA: "head-7", Generation: 1,
		Checks: map[string]cistore.Check{"ci-ok": {Name: "ci-ok", CheckRunID: 1, Status: "completed", Conclusion: "success"}}}
	r, fake := newWindowTestReconcile(t, windowKeyedCI{cistore.Key("Acme", "Widgets", "7", "head-7"): record})
	recordWindowApproval(t, r, "alice", 7, 7)
	fake.mu.Lock()
	fake.spelling, fake.pulls, fake.direct[7] = "Acme/Widgets", nil, windowTestPull(7, "main")
	fake.mu.Unlock()
	if err := r.Refresh(t.Context()); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	if got, want := factsRow(t, r, 7), "head=head-7 queued=false failed=[] checks=head-7 unread=[]"; got != want {
		t.Fatalf("#7's facts after the refresh = %s, want %s", got, want)
	}
}

// One lane's failure leaves the other to run: a refresh whose queue read GitHub refuses still
// reads the approval an event left due, and alice's approval counts.
func TestARefusedQueueReadLeavesTheApprovalReadToRun(t *testing.T) {
	t.Parallel()
	r, fake := newWindowTestReconcile(t, &windowTestCI{present: true})
	recordWindowApproval(t, r, "alice", 7, 7)
	if _, err := RecordWindowEnvelope(t.Context(), r.pool, []string{"acme/widgets"}, `{"kind":"pr","action":"enqueued","repo":"acme/widgets","number":"7","head_sha":"head-7"}`); err != nil {
		t.Fatal(err)
	}
	fake.mu.Lock()
	fake.pulls, fake.direct[7], fake.queueRefused = nil, windowTestPull(7, "main"), true
	fake.mu.Unlock()
	if err := r.Refresh(t.Context()); err == nil {
		t.Fatal("a refresh whose queue read GitHub refused returned no error")
	}
	if got, want := windowReviewLines(t, r), []string{"#7 alice APPROVED"}; !slices.Equal(got, want) {
		t.Fatalf("ReadWindow's reviews after the refresh = %q, want %q", got, want)
	}
}

// windowReviewsUnread is whether repo#number's facts row names its reviews unread.
func windowReviewsUnread(t *testing.T, r *WindowReconcile, repo string, number int) bool {
	t.Helper()
	var unread bool
	if err := r.pool.QueryRow(t.Context(), `
		select $3 = any(unread) from pull_request_window_facts where repo = $1 and number = $2`,
		repo, number, mergewindow.UnreadReviews).Scan(&unread); err != nil {
		t.Fatalf("the facts row of %s#%d: %v", repo, number, err)
	}
	return unread
}

// A refresh reads approvals before the queue. A rate limit at acme/widgets' queue read then ends
// acme/widgets' reads after #7's approval was read, and acme/gadgets, on the same installation, has
// its read of #8 held by that limit before it is sent, so #8 reads as unknown until a complete pass
// reads it. Negative control: reading the queue first meets the rate limit before #7's read, and
// leaves #8 an approval no writer gave rather than unknown.
func TestARateLimitedQueueReadLeavesUnreachedApprovalsUnread(t *testing.T) {
	t.Parallel()
	repos := []string{"acme/widgets", "acme/gadgets"}
	r, fake := newWindowTestReconcile(t, &windowTestCI{present: true}, repos...)
	seedWindowHead(t, t.Context(), r.pool, "acme/gadgets", 8, "main")
	recordWindowApproval(t, r, "alice", 7, 7)
	for _, payload := range []string{
		`{"kind":"pr","action":"enqueued","repo":"acme/widgets","number":"7","head_sha":"head-7"}`,
		`{"kind":"review","action":"submitted","repo":"acme/gadgets","number":"8","head_sha":"head-8","author":"bob","review_id":"8","state":"approved","commit_id":"head-8","submitted_at":"2026-01-01T00:08:00Z"}`,
	} {
		if _, err := RecordWindowEnvelope(t.Context(), r.pool, repos, payload); err != nil {
			t.Fatal(err)
		}
	}
	fake.mu.Lock()
	fake.pulls, fake.direct[7], fake.direct[8], fake.queueRateLimited = nil, windowTestPull(7, "main"), windowTestPull(8, "main"), true
	fake.mu.Unlock()
	if err := r.Refresh(t.Context()); err == nil {
		t.Fatal("a refresh whose queue read GitHub rate-limited returned no error")
	}
	if got, want := windowReviewLines(t, r), []string{"#7 alice APPROVED"}; !slices.Equal(got, want) {
		t.Fatalf("ReadWindow's reviews after the rate-limited queue read = %q, want %q", got, want)
	}
	if !windowReviewsUnread(t, r, "acme/gadgets", 8) {
		t.Fatal("the rate limit left acme/gadgets#8's unread approval absent, not unknown")
	}
	fake.mu.Lock()
	reads := fake.directReads
	fake.mu.Unlock()
	if reads != 1 {
		t.Fatalf("the refresh made %d direct reads, want 1: acme/gadgets#8 is left for the complete pass", reads)
	}
}

// A direct read that stops leaves unknown every approval it has not written: a refused first batch
// marks its batch and the batch after it, and a rate limit met after #20 was written marks the
// rest of #20's batch and the next batch, while #20 keeps the writer's approval GitHub returned.
// Negative control: marking only the failed batch leaves #40 absent, and returning at the first
// pull request's error leaves #21 to #40 absent.
func TestAStoppedDirectReadLeavesEveryApprovalItDidNotWriteUnread(t *testing.T) {
	t.Parallel()
	for _, row := range []struct {
		name    string
		stop    func(*windowTestGitHub)
		written int
	}{
		{"a refused first batch", func(fake *windowTestGitHub) { fake.directRefused = true }, 0},
		{"a rate limit after #20 is written", func(fake *windowTestGitHub) { fake.restRateLimited = true }, 20},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			r, fake := newWindowTestReconcile(t, &windowTestCI{present: true})
			for number := 20; number <= 40; number++ {
				recordWindowApproval(t, r, "alice", number, number)
			}
			fake.mu.Lock()
			fake.pulls = nil
			for number := 20; number <= 40; number++ {
				fake.direct[number] = windowTestPull(number, "main")
			}
			row.stop(fake)
			fake.mu.Unlock()
			if err := r.Refresh(t.Context()); err == nil {
				t.Fatal("a stopped direct read returned no error")
			}
			var absent []int
			for number := 20; number <= 40; number++ {
				if number != row.written && !windowReviewsUnread(t, r, "acme/widgets", number) {
					absent = append(absent, number)
				}
			}
			if len(absent) != 0 {
				t.Fatalf("the stopped read left unconfirmed approvals absent, not unknown: %v", absent)
			}
			if row.written != 0 {
				var verified bool
				if err := r.pool.QueryRow(t.Context(), `
					select write_access from pull_request_reviews where repo = 'acme/widgets' and number = $1 and reviewer = 'alice'`,
					row.written).Scan(&verified); err != nil || !verified || windowReviewsUnread(t, r, "acme/widgets", row.written) {
					t.Fatalf("#%d after its writers-only read was written: write access %t (%v), reviews unread %t; want a writer's approval and no unread reviews",
						row.written, verified, err, windowReviewsUnread(t, r, "acme/widgets", row.written))
				}
			}
			fake.mu.Lock()
			reads := fake.directReads
			fake.mu.Unlock()
			if reads != 1 {
				t.Fatalf("the stopped refresh made %d direct reads, want 1", reads)
			}
		})
	}
}

// A direct read GitHub answers null for #7 cannot mark #7 unread once an event reached #7's row
// after the read began. While #7's approval is unconfirmed, that fenced read asks for another
// refresh. The next null answer, with no event, marks #7's reviews unread and asks for nothing, so
// no refresh reads #7 again before the complete pass. Negative control: a fenced null answer that
// asks for nothing leaves #7's approval absent until the next pass.
func TestAFencedNullDirectReadAsksForAnotherRefresh(t *testing.T) {
	t.Parallel()
	r, fake := newWindowTestReconcile(t, &windowTestCI{present: true})
	refresh := listenConn(t, t.Context(), r.pool, MergeWindowRefreshChannel)
	recordWindowApproval(t, r, "alice", 7, 7)
	if nextNotification(t, t.Context(), refresh, 2*time.Second) == nil {
		t.Fatal("the approval woke no refresh")
	}
	fake.mu.Lock()
	fake.pulls = nil
	fake.beforeDirect = sync.OnceFunc(func() {
		if _, err := RecordWindowEnvelope(t.Context(), r.pool, []string{"acme/widgets"}, `{"kind":"pr","action":"labeled","repo":"acme/widgets","number":"7","head_sha":"head-7","base_ref":"main"}`); err != nil {
			t.Error(err)
		}
	})
	fake.mu.Unlock()
	if err := r.Refresh(t.Context()); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	if windowReviewsUnread(t, r, "acme/widgets", 7) {
		t.Fatal("a null direct read marked #7 over the event that reached #7 after the read began")
	}
	if nextNotification(t, t.Context(), refresh, 2*time.Second) == nil {
		t.Fatal("a fenced null direct read asked for no other refresh")
	}
	if err := r.Refresh(t.Context()); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	if !windowReviewsUnread(t, r, "acme/widgets", 7) {
		t.Fatal("an unfenced null direct read left #7's reviews read")
	}
	if notification := nextNotification(t, t.Context(), refresh, 500*time.Millisecond); notification != nil {
		t.Fatalf("an unfenced null direct read asked for another refresh: %q", notification.Payload)
	}
	if err := r.Refresh(t.Context()); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	fake.mu.Lock()
	reads := fake.directReads
	fake.mu.Unlock()
	if reads != 2 {
		t.Fatalf("three refreshes made %d direct reads, want 2: #7's reviews were unread for the third", reads)
	}
}

// windowReconcileLeaseOf is the reconcile lease's own pool, as the server reserves it.
func windowReconcileLeaseOf(t *testing.T, r *WindowReconcile) duty.Leases {
	t.Helper()
	leases, err := r.pool.Leases()
	if err != nil {
		t.Fatal(err)
	}
	lease, err := leases.For(windowReconcileLease)
	if err != nil {
		t.Fatal(err)
	}
	return lease
}

// windowPassesRead is how many repositories a complete pass has recorded.
func windowPassesRead(t *testing.T, r *WindowReconcile) int {
	t.Helper()
	var n int
	if err := r.pool.QueryRow(t.Context(), `select count(*) from merge_window_repositories`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// A failed scheduled pass is followed a gap later by a refresh, with no wake: the approval the
// failed pass did not reach counts. The pass fails at the open pull request list, so it records no
// repository. Negative control: a Run that waited for the next period after a failed pass would
// make no refresh within this wait.
func TestAFailedScheduledPassIsFollowedByARefresh(t *testing.T) {
	t.Parallel()
	r, fake := newWindowTestReconcile(t, &windowTestCI{present: true})
	recordWindowApproval(t, r, "alice", 7, 7)
	fake.mu.Lock()
	fake.failListOf, fake.direct[7] = "acme/widgets", windowTestPull(7, "main")
	fake.mu.Unlock()
	lease := windowReconcileLeaseOf(t, r)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); r.Run(ctx, lease, nil) }()
	defer func() { cancel(); <-done }()
	testwait.Eventually(t, "the refresh after the failed scheduled pass", func() bool {
		return slices.Equal(windowReviewLines(t, r), []string{"#7 alice APPROVED"})
	})
	if n := windowPassesRead(t, r); n != 0 {
		t.Fatalf("%d repositories recorded after a pass that failed its list, want none", n)
	}
}

// windowAwayFromPeriodEnd waits past the end of the current reconcile period when less than ten
// seconds remain, then answers now: a test that records this period and then starts Run reads
// Run's first due in the same period.
func windowAwayFromPeriodEnd() time.Time {
	for {
		now := time.Now()
		left := WindowReconcileInterval - time.Duration(now.UnixNano()%int64(WindowReconcileInterval))
		if left > 10*time.Second {
			return now
		}
		time.Sleep(left + time.Millisecond)
	}
}

// A period another process served lets the pending refresh run at once, with no pass of this
// process. The sibling is another PostgreSQL pool that serves the period through duty.Exclusive,
// whose record Run then reads. Negative control: a Run that tries the pass again while that period
// is served makes no refresh before the period ends, and then a pass reads the queue.
func TestAPeriodAnotherProcessServedRunsThePendingRefreshWithoutAPass(t *testing.T) {
	t.Parallel()
	r, fake := newWindowTestReconcile(t, &windowTestCI{present: true})
	recordWindowApproval(t, r, "alice", 7, 7)
	fake.mu.Lock()
	fake.pulls, fake.direct[7] = nil, windowTestPull(7, "main")
	fake.mu.Unlock()
	siblingLeases, err := pgxpool.NewWithConfig(t.Context(), r.pool.Config())
	if err != nil {
		t.Fatal(err)
	}
	defer siblingLeases.Close()
	if !duty.Exclusive(t.Context(), r.logger, siblingLeases, windowReconcileLease, windowAwayFromPeriodEnd(), WindowReconcileInterval, func(context.Context) {}) {
		t.Fatal("the sibling served no period")
	}
	lease := windowReconcileLeaseOf(t, r)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); r.Run(ctx, lease, nil) }()
	defer func() { cancel(); <-done }()
	testwait.Eventually(t, "the pending refresh after another process served the period", func() bool {
		return slices.Equal(windowReviewLines(t, r), []string{"#7 alice APPROVED"})
	})
	fake.mu.Lock()
	queueReads := fake.queueReads
	fake.mu.Unlock()
	if n := windowPassesRead(t, r); n != 0 || queueReads != 0 {
		t.Fatalf("Run made a pass after another process served its period: %d repositories recorded, %d queue reads", n, queueReads)
	}
}

// windowFirstBackend hands on pids, once, the backend of the first statement naming table on the
// pool it traces (storetest.Traced): the one connection the call under test waits on.
type windowFirstBackend struct {
	table string
	pids  chan uint32
}

func (b windowFirstBackend) TraceQueryStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if strings.Contains(data.SQL, b.table) {
		select {
		case b.pids <- conn.PgConn().PID():
		default:
		}
	}
	return ctx
}

func (windowFirstBackend) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

type windowPauseEventWrite struct {
	beforeWrite func()
}

func (p windowPauseEventWrite) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if strings.Contains(data.SQL, "insert into pull_request_window_facts") {
		p.beforeWrite()
	}
	return ctx
}

func (windowPauseEventWrite) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func TestAnEventWrittenAfterAReadStartsSurvivesThatRead(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, payload, wantHead, wantReview string
	}{
		{"synchronize", `{"kind":"pr","action":"synchronize","repo":"acme/widgets","number":"7","head_sha":"head-7b","base_ref":"main"}`, "head-7b", ""},
		{"submitted review", `{"kind":"review","action":"submitted","repo":"acme/widgets","number":"7","head_sha":"head-7","author":"alice","state":"CHANGES_REQUESTED","review_id":"8","commit_id":"head-7","submitted_at":"2025-01-01T00:00:00Z"}`, "head-7", "CHANGES_REQUESTED"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, _ := newWindowTestReconcile(t, &windowTestCI{})
			repo, err := settingRepo("acme/widgets")
			if err != nil {
				t.Fatal(err)
			}
			recordWindowPayload(t, t.Context(), r.pool, map[string]any{"kind": "pr", "action": "opened", "number": "7", "head_sha": "head-7", "base_ref": "main"})
			entered, release := make(chan struct{}), make(chan struct{})
			resume := sync.OnceFunc(func() { close(release) })
			t.Cleanup(resume)
			p := storetest.Traced(t, r.pool, windowPauseEventWrite{beforeWrite: sync.OnceFunc(func() {
				close(entered)
				<-release
			})}, nil)
			written := make(chan error, 1)
			go func() {
				_, err := RecordWindowEnvelope(t.Context(), p, []string{repo.full}, tc.payload)
				written <- err
			}()
			testwait.Receive(t, "event transaction before its first facts write", entered)
			started, err := r.windowClock(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			resume()
			if err := testwait.Receive(t, "committed event", written); err != nil {
				t.Fatal(err)
			}
			_, err = r.writePull(t.Context(), repo, windowGitHubPull{Number: 7, Head: "head-7", BaseRef: "main"}, true, started)
			if err != nil {
				t.Fatal(err)
			}
			var head, review string
			if err := r.pool.QueryRow(t.Context(), `select head_sha, coalesce((
				select state from pull_request_reviews where repo = $1 and number = 7 and review_id = 8), '')
				from pull_request_window_facts where repo = $1 and number = 7`, repo.full).Scan(&head, &review); err != nil {
				t.Fatal(err)
			}
			if head != tc.wantHead || review != tc.wantReview {
				t.Fatalf("event state after the overlapping read = (%s, %q), want (%s, %q)", head, review, tc.wantHead, tc.wantReview)
			}
		})
	}
}

// A mark a null answer for #7 asks for (markUnread) is fenced off by an event that reached #7's
// row after the read began, also when that event commits while the mark waits on the row. An
// event (writeWindowFacts) holds a newer version of #7's row uncommitted on one connection; the
// mark, on another, takes its statement snapshot and queues behind the event's row lock, a wait
// read from pg_locks; then the event commits. While #7's unconfirmed approval is due, the fenced
// mark writes no mark and asks for exactly one refresh. Reviews already unread, a confirmed
// approval and a pull request with no facts row ask for none, since a mark that changes nothing
// is no reason to read again. The unfenced mark of a row older than the read is the second read of
// TestAFencedNullDirectReadAsksForAnotherRefresh. Negative control: a mark that decides from its
// statement's snapshot reads #7's version before the event, which its update skips and its
// fence check still finds older than the read, so it neither marks nor asks for a refresh.
func TestAMarkAnEventFencesWhileItWaitsOnTheRowAsksForOneRefresh(t *testing.T) {
	t.Parallel()
	for _, row := range []struct {
		name                    string
		seed                    func(t *testing.T, r *WindowReconcile)
		held                    bool // an event holds a newer version of #7's row while the mark runs
		wakes                   int
		factsRow, reviewsUnread bool
	}{
		{"an unconfirmed approval", func(t *testing.T, r *WindowReconcile) {
			recordWindowApproval(t, r, "alice", 7, 7)
		}, true, 1, true, false},
		{"a confirmed approval", func(t *testing.T, r *WindowReconcile) {
			recordWindowPayload(t, t.Context(), r.pool, map[string]any{"kind": "pr", "action": "opened", "number": "7", "head_sha": "head-7", "base_ref": "main", "draft": "false"})
			seedWriterApproval(t, t.Context(), r.pool, 7, "alice", "head-7")
		}, true, 0, true, false},
		{"reviews already unread", func(t *testing.T, r *WindowReconcile) {
			recordWindowApproval(t, r, "alice", 7, 7)
			repo, err := settingRepo("acme/widgets")
			if err != nil {
				t.Fatal(err)
			}
			if err := r.markReviewsUnread(t.Context(), repo, 7); err != nil {
				t.Fatal(err)
			}
		}, true, 0, true, true},
		{"no facts row", func(t *testing.T, r *WindowReconcile) {
			recordWindowApproval(t, r, "alice", 7, 7)
			if _, err := r.pool.Exec(t.Context(), `delete from pull_request_window_facts where repo = 'acme/widgets' and number = 7`); err != nil {
				t.Fatal(err)
			}
		}, false, 0, false, false},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			r, _ := newWindowTestReconcile(t, &windowTestCI{present: true})
			row.seed(t, r)
			events := r.pool
			repo, err := settingRepo("acme/widgets")
			if err != nil {
				t.Fatal(err)
			}
			started, err := r.windowClock(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			olderThanTheRead := func() bool {
				t.Helper()
				var older bool
				if err := events.QueryRow(t.Context(), `
					select updated_at < $2 from pull_request_window_facts where repo = 'acme/widgets' and number = $1`, 7, started).Scan(&older); err != nil {
					t.Fatalf("#7's facts row: %v", err)
				}
				return older
			}
			refresh := listenConn(t, t.Context(), events, MergeWindowRefreshChannel)
			backend := windowFirstBackend{table: "pull_request_window_facts", pids: make(chan uint32, 1)}
			r.pool = storetest.Traced(t, events, backend, nil)
			marked := make(chan error, 1)
			mark := func() {
				marked <- r.markUnread(t.Context(), repo, 7, started, mergewindow.UnreadState, mergewindow.UnreadReviews)
			}
			if !row.held {
				mark()
			} else {
				if !olderThanTheRead() {
					t.Fatal("setup: #7's row is not older than the read")
				}
				held, release, committed := make(chan pgx.Tx, 1), make(chan struct{}), make(chan error, 1)
				releaseEvent := sync.OnceFunc(func() { close(release) })
				t.Cleanup(releaseEvent)
				go func() {
					_, err := writeWindowFacts(t.Context(), events, "acme/widgets", 7, "head-7", true, func(tx pgx.Tx) (bool, error) {
						held <- tx
						<-release
						return true, nil
					})
					committed <- err
				}()
				holder := testwait.Receive(t, "the event's open transaction on #7's row", held)
				go mark()
				pid := testwait.Receive(t, "the mark's backend", backend.pids)
				if err, early := storetest.WaitForQueuedBehind(t, holder, pid, marked); early {
					t.Fatalf("the mark answered %v before it queued behind the event's row lock", err)
				}
				releaseEvent()
				if err := testwait.Receive(t, "the event's commit", committed); err != nil {
					t.Fatalf("the event: %v", err)
				}
			}
			if err := testwait.Receive(t, "the mark", marked); err != nil {
				t.Fatalf("markUnread: %v", err)
			}
			if row.held && olderThanTheRead() {
				t.Fatal("setup: the event's version of #7's row is not newer than the read")
			}
			wait := 500 * time.Millisecond
			if row.wakes > 0 {
				wait = 2 * time.Second
			}
			var wakes []string
			for n := nextNotification(t, t.Context(), refresh, wait); n != nil; n = nextNotification(t, t.Context(), refresh, 500*time.Millisecond) {
				wakes = append(wakes, n.Payload)
			}
			if len(wakes) != row.wakes || slices.ContainsFunc(wakes, func(payload string) bool { return payload != "acme/widgets" }) {
				t.Fatalf("the mark asked for refreshes %q, want %d of acme/widgets", wakes, row.wakes)
			}
			var factsRow, reviewsUnread bool
			if err := events.QueryRow(t.Context(), `
				select count(*) > 0, coalesce(bool_or($2 = any(unread)), false)
				from pull_request_window_facts where repo = 'acme/widgets' and number = $1`, 7, mergewindow.UnreadReviews).Scan(&factsRow, &reviewsUnread); err != nil {
				t.Fatal(err)
			}
			if factsRow != row.factsRow || reviewsUnread != row.reviewsUnread {
				t.Fatalf("#7 after the mark: facts row %t, reviews unread %t; want %t, %t", factsRow, reviewsUnread, row.factsRow, row.reviewsUnread)
			}
		})
	}
}

// windowDueQueryFault is a pgx tracer on a reconcile's real store (storetest.Traced) that sees each
// due query of a refresh, the statement that selects a repository's queue move and unconfirmed
// approvals (Refresh), keeps the repository each names in order, and runs repo's on the context
// fault answers.
type windowDueQueryFault struct {
	repo  string
	fault func(context.Context) context.Context
	mu    sync.Mutex
	asked []string
}

func (f *windowDueQueryFault) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if !strings.Contains(data.SQL, "queue_retry_at > clock_timestamp()") || len(data.Args) == 0 {
		return ctx
	}
	repo, _ := data.Args[0].(string)
	f.mu.Lock()
	f.asked = append(f.asked, repo)
	f.mu.Unlock()
	if repo != f.repo {
		return ctx
	}
	return f.fault(ctx)
}

func (*windowDueQueryFault) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// repositories is every repository whose due query f saw, in order.
func (f *windowDueQueryFault) repositories() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.asked)
}

// windowTwoRepositoryApprovals is a reconcile of acme/widgets and acme/gadgets, each with an
// approval of alice's no writers-only read has answered, #7 and #8, which GitHub's direct read
// answers.
func windowTwoRepositoryApprovals(t *testing.T) (*WindowReconcile, *windowTestGitHub) {
	t.Helper()
	repos := []string{"acme/widgets", "acme/gadgets"}
	r, fake := newWindowTestReconcile(t, &windowTestCI{present: true}, repos...)
	seedWindowHead(t, t.Context(), r.pool, "acme/gadgets", 8, "main")
	recordWindowApproval(t, r, "alice", 7, 7)
	if _, err := RecordWindowEnvelope(t.Context(), r.pool, repos, `{"kind":"review","action":"submitted","repo":"acme/gadgets","number":"8","head_sha":"head-8","author":"alice","review_id":"8","state":"approved","commit_id":"head-8","submitted_at":"2026-01-01T00:08:00Z"}`); err != nil {
		t.Fatal(err)
	}
	fake.mu.Lock()
	fake.pulls, fake.direct[7], fake.direct[8] = nil, windowTestPull(7, "main"), windowTestPull(8, "main")
	fake.mu.Unlock()
	return r, fake
}

// windowWriterApproved is whether repo#number holds reviewer's approval as a writers-only read
// returned it.
func windowWriterApproved(t *testing.T, r *WindowReconcile, repo string, number int, reviewer string) bool {
	t.Helper()
	var approved bool
	if err := r.pool.QueryRow(t.Context(), `
		select exists (select from pull_request_reviews
			where repo = $1 and number = $2 and reviewer = $3 and state = 'APPROVED' and write_access)`,
		repo, number, reviewer).Scan(&approved); err != nil {
		t.Fatal(err)
	}
	return approved
}

// A due query that fails while the refresh goes on, as a database error fails it, leaves its
// repository's unconfirmed approvals unknown and lets the next repository's reads run. The fault
// is a tracer on the reconcile's store that runs acme/widgets' due query on a context of its own,
// already cancelled, while the refresh's own context stays live. Negative controls: a refresh
// that marks nothing at that failure leaves acme/widgets#7 absent, not unknown; one that stops
// there asks no due query of acme/gadgets and leaves #8 unread; and a tracer that matched no due
// query would see none, where the first check wants both.
func TestAFailedDueQueryMarksItsRepositorysApprovalsUnreadAndGoesOn(t *testing.T) {
	t.Parallel()
	r, fake := windowTwoRepositoryApprovals(t)
	injected := errors.New("an injected failure of acme/widgets' due query")
	fault := &windowDueQueryFault{repo: "acme/widgets", fault: func(ctx context.Context) context.Context {
		failed, cancel := context.WithCancelCause(ctx)
		cancel(injected)
		return failed
	}}
	r.pool = storetest.Traced(t, r.pool, fault, nil)
	if err := r.Refresh(t.Context()); err == nil {
		t.Fatal("a refresh whose due query failed returned no error")
	}
	if got, want := fault.repositories(), []string{"acme/widgets", "acme/gadgets"}; !slices.Equal(got, want) {
		t.Fatalf("the refresh asked the due queries of %q, want %q", got, want)
	}
	if !windowReviewsUnread(t, r, "acme/widgets", 7) {
		t.Fatal("the failed due query left acme/widgets#7's unconfirmed approval absent, not unknown")
	}
	if !windowWriterApproved(t, r, "acme/gadgets", 8, "alice") || windowReviewsUnread(t, r, "acme/gadgets", 8) {
		t.Fatal("after acme/widgets' due query failed, the refresh did not read acme/gadgets#8's approval")
	}
	fake.mu.Lock()
	reads := fake.directReads
	fake.mu.Unlock()
	if reads != 1 {
		t.Fatalf("the refresh made %d direct reads, want 1, of acme/gadgets", reads)
	}
}

// A refresh whose context ends at a due query stops there, and leaves the unconfirmed approvals of
// that repository and of every later one unknown. The fault is a tracer on the reconcile's store
// that cancels the refresh's own context as acme/widgets' due query starts. Negative controls: a
// stop that marks only the repositories after the one it stopped in leaves acme/widgets#7 absent;
// a refresh that takes the end for one repository's failure goes on to acme/gadgets' due query;
// and one that marks nothing at its stop leaves both absent.
func TestARefreshEndedAtItsDueQueryMarksThisAndLaterRepositoriesApprovalsUnread(t *testing.T) {
	t.Parallel()
	r, fake := windowTwoRepositoryApprovals(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	fault := &windowDueQueryFault{repo: "acme/widgets", fault: func(query context.Context) context.Context {
		cancel()
		return query
	}}
	r.pool = storetest.Traced(t, r.pool, fault, nil)
	if err := r.Refresh(ctx); err == nil {
		t.Fatal("a refresh whose context ended at its due query returned no error")
	}
	if got, want := fault.repositories(), []string{"acme/widgets"}; !slices.Equal(got, want) {
		t.Fatalf("the refresh asked the due queries of %q, want %q: it stops where its context ends", got, want)
	}
	for _, at := range []struct {
		repo   string
		number int
	}{{"acme/widgets", 7}, {"acme/gadgets", 8}} {
		if !windowReviewsUnread(t, r, at.repo, at.number) {
			t.Errorf("the refresh that ended at acme/widgets' due query left %s#%d's unconfirmed approval absent, not unknown", at.repo, at.number)
		}
	}
	fake.mu.Lock()
	reads := fake.directReads
	fake.mu.Unlock()
	if reads != 0 {
		t.Fatalf("the ended refresh made %d direct reads, want none", reads)
	}
}
