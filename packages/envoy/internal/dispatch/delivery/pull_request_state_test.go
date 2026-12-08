package delivery

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/dispatch/events"
	"github.com/sjawhar/envoy/internal/dispatch/store"
)

// statelessPullRequestActions is every action of GitHub's `pull_request` event whose name says
// nothing of whether the pull request is open: every action GitHub documents for the event but
// opened and reopened, which open it, and closed, which closes it
// (https://docs.github.com/en/webhooks/webhook-events-and-payloads#pull_request). Each of them can
// come after a close: a label, an edit, a lock and an unassignment all can, and closing a pull
// request with auto-merge on or in the merge queue sends auto_merge_disabled and dequeued too.
var statelessPullRequestActions = []string{
	"assigned", "auto_merge_disabled", "auto_merge_enabled", "converted_to_draft", "demilestoned",
	"dequeued", "edited", "enqueued", "labeled", "locked", "milestoned", "ready_for_review",
	"review_request_removed", "review_requested", "stacked", "synchronize", "unassigned",
	"unlabeled", "unlocked",
}

// pullRequestStateEvent is pullRequestWebhook's body for one `pull_request` event of issue's pull
// request, at the head fmt.Sprintf("%040x", number) on main and last updated at updatedAt, with
// the pull request's state as GitHub held it at that event: open, closed, or merged for one
// GitHub calls closed and merged, which merged at updatedAt.
func pullRequestStateEvent(issue, action, state string, number int, updatedAt string) map[string]any {
	body := pullRequestWebhook(issue, action, number, fmt.Sprintf("%040x", number), "main",
		fmt.Sprintf("%040x", 0xa0000+number), updatedAt, updatedAt)
	if state != "merged" {
		pullRequest := body["pull_request"].(map[string]any)
		pullRequest["state"], pullRequest["merged"], pullRequest["merged_at"], pullRequest["merge_commit_sha"] = state, false, nil, nil
	}
	return body
}

// stateIntake is an intake whose head writes the tests below drive one envelope at a time, as
// the `pull_request` envelope's handler makes them (handlePullRequestEnvelope).
type stateIntake struct {
	t     *testing.T
	ctx   context.Context
	pool  *store.Pool
	inner *Intake
}

func newStateIntake(t *testing.T) stateIntake {
	t.Helper()
	pool, ctx := deliveryTestPool(t)
	return stateIntake{t: t, ctx: ctx, pool: pool,
		inner: newIntake(tuningFor(t), nil, pool, nil, newFakeGitHub(t).newTestClient(), events.NewBroker(), nil, unrenamed())}
}

// deliver records the head of the envelope the listener's normalizer makes of body.
func (s stateIntake) deliver(number int, body map[string]any) {
	s.t.Helper()
	s.deliverPayload(number, envelopePayload(s.t, body))
}

// deliverPayload records the head of one envelope's payload as the intake decodes it.
func (s stateIntake) deliverPayload(number int, payload map[string]string) {
	s.t.Helper()
	if _, err := s.inner.recordPullRequestHead(s.ctx, payload, number); err != nil {
		s.t.Fatalf("record the %s envelope of #%d: %v", payload["action"], number, err)
	}
}

// subjects is the pull requests issue's head set holds (HeadsAttributedTo, which the results
// route reads): the subjects of its `before_merge` checks.
func (s stateIntake) subjects(issue string) []int {
	s.t.Helper()
	heads, err := unrenamed().HeadsAttributedTo(s.ctx, s.pool, issue, HeadAnswers{})
	if err != nil {
		s.t.Fatalf("HeadsAttributedTo(%s): %v", issue, err)
	}
	numbers := make([]int, 0, len(heads))
	for _, head := range heads {
		numbers = append(numbers, head.Number)
	}
	return numbers
}

// reconcileAnswering runs one pass of the reconcile's read of the heads
// (ListStalePullRequestHeads), with GitHub answering every pull request of acme/widgets as
// issue's, in state, last updated at updatedAt, and answers how many pull requests the pass read
// from GitHub. The pass's page reads wait between their tries on a fake the row moves past each
// wait once the read has armed it (movePastPageRetries), so a retry costs the row no time.
func (s stateIntake) reconcileAnswering(issue, state, updatedAt string) int32 {
	s.t.Helper()
	fake := newFakeGitHub(s.t)
	var reads atomic.Int32
	fake.handle("GET /repos/acme/widgets/pulls/{number}", func(w http.ResponseWriter, r *http.Request) {
		reads.Add(1)
		number, _ := strconv.Atoi(r.PathValue("number"))
		mustEncode(s.t, w, pullRequestStateEvent(issue, "", state, number, updatedAt)["pull_request"])
	})
	fake.handle("GET /repos/acme/widgets/pulls/{number}/commits", func(w http.ResponseWriter, _ *http.Request) {
		mustEncode(s.t, w, []any{})
	})
	reconcile := NewReconcile(s.pool, fake.newTestClient(), nil, unrenamed())
	// The pass's moment, read once: the stamp of each row it reads, and where the fake its page
	// reads wait on starts.
	now := time.Now()
	waits := clocktest.New(now)
	reconcile.clock = waits
	var err error
	movePastPageRetries(s.t, waits, func() { err = reconcile.reconcilePullRequestHeads(s.ctx, now) })
	if err != nil {
		s.t.Fatalf("reconcile the pull request heads: %v", err)
	}
	return reads.Load()
}

// A pull request that closed without merging stays closed whatever `pull_request` event comes
// after the close, and leaves its issue's head set: GitHub sends every action with the pull
// request as it stands, closed, and none of these actions reopens it. Each action closes a pull
// request of its own issue, opened at 21:39 and closed at 21:58, and then sends that action at
// 21:59, past the close, so the head write's event-time guard applies it.
func TestAClosedPullRequestStaysClosedWhateverEventFollows(t *testing.T) {
	t.Parallel()
	intake := newStateIntake(t)
	for i, action := range statelessPullRequestActions {
		number := 6400 + i
		issue := seedHeadIssue(t, intake.ctx, intake.pool, number)
		intake.deliver(number, pullRequestStateEvent(issue, "opened", "open", number, "2026-11-23T21:39:22Z"))
		intake.deliver(number, pullRequestStateEvent(issue, "closed", "closed", number, "2026-11-23T21:58:13Z"))
		if closed := readHead(t, intake.ctx, intake.pool, "acme/widgets", number); closed.State != "closed" {
			t.Fatalf("after the close #%d is stored %q, want closed", number, closed.State)
		}
		intake.deliver(number, pullRequestStateEvent(issue, action, "closed", number, "2026-11-23T21:59:00Z"))
		stored := readHead(t, intake.ctx, intake.pool, "acme/widgets", number)
		if subjects := intake.subjects(issue); stored.State != "closed" || len(subjects) != 0 {
			t.Errorf("a %q event after the close stores #%d %q, and %s's head set holds %v: a closed pull request is a subject again",
				action, number, stored.State, issue, subjects)
		}
	}
}

// A pull request reopened after a close is open again, and its issue's head set holds it again:
// the state comes from GitHub's word for it at each event, so a close never freezes a row. A
// label after the reopen keeps it open, and a second close closes it again.
func TestAReopenedPullRequestIsOpenAgain(t *testing.T) {
	t.Parallel()
	intake := newStateIntake(t)
	const number = 6457
	issue := seedHeadIssue(t, intake.ctx, intake.pool, number)
	step := func(action, state, updatedAt, want string, wantSubjects int) {
		t.Helper()
		intake.deliver(number, pullRequestStateEvent(issue, action, state, number, updatedAt))
		stored := readHead(t, intake.ctx, intake.pool, "acme/widgets", number)
		if subjects := intake.subjects(issue); stored.State != want || len(subjects) != wantSubjects {
			t.Fatalf("after the %s event #%d is stored %q and %s's head set holds %v, want %s and %d head(s)",
				action, number, stored.State, issue, subjects, want, wantSubjects)
		}
	}
	step("opened", "open", "2026-11-23T21:39:22Z", "open", 1)
	step("closed", "closed", "2026-11-23T21:58:13Z", "closed", 0)
	step("labeled", "closed", "2026-11-23T21:59:00Z", "closed", 0)
	step("reopened", "open", "2026-11-23T22:05:00Z", "open", 1)
	step("labeled", "open", "2026-11-23T22:06:00Z", "open", 1)
	step("closed", "closed", "2026-11-23T22:10:00Z", "closed", 0)
}

// Two events of one pull request in the same second can reach Dispatch in either order, and
// GitHub's updated_at, which counts whole seconds, cannot say which of their copies of the pull
// request is the newer; a copy with no updated_at cannot be ordered at all. An event whose copy is
// no newer than the row and says another state leaves the row open and due for the reconcile's
// next read (checked_at null), and that read stores the state GitHub answers. So a stale copy
// never closes an open pull request, whose row the reconcile would never read again, and keeps a
// closed one open only until that read. A copy no newer than the row is no read of it, so a
// redelivery of the same copy leaves the row due. GitHub's answer here is of the same second as
// the row, so where it says closed it disagrees with the open the conflict stored, and leaves the
// row unread as every read of the row's own second that disagrees with it does
// (UpsertPullRequestHead); a closed row is read no more, so that costs nothing. Each case delivers
// its events in the order listed.
func TestAStateConflictAnEventCannotOrderIsSettledByAReadOfGitHub(t *testing.T) {
	t.Parallel()
	type event struct{ action, state, updatedAt string }
	for i, tc := range []struct {
		name   string
		events []event
		github string
	}{
		{
			// A label applied just before a reopen carries the closed copy, and arrives last.
			name: "a label's copy from before a reopen, delivered after the reopen",
			events: []event{
				{"opened", "open", "2026-11-23T21:00:00Z"}, {"closed", "closed", "2026-11-23T21:05:00Z"},
				{"reopened", "open", "2026-11-23T21:10:00Z"}, {"labeled", "closed", "2026-11-23T21:10:00Z"},
			},
			github: "open",
		},
		{
			// A label applied just before a close carries the open copy, and arrives last.
			name: "a label's copy from before a close, delivered after the close",
			events: []event{
				{"opened", "open", "2026-11-23T21:00:00Z"},
				{"closed", "closed", "2026-11-23T21:10:00Z"}, {"labeled", "open", "2026-11-23T21:10:00Z"},
			},
			github: "closed",
		},
		{
			name:   "a close in the same second as the open, in order",
			events: []event{{"opened", "open", "2026-11-23T21:10:00Z"}, {"closed", "closed", "2026-11-23T21:10:00Z"}},
			github: "closed",
		},
		{
			name: "a label's copy with no event time from before a reopen, delivered after the reopen",
			events: []event{
				{"opened", "open", "2026-11-23T21:00:00Z"}, {"closed", "closed", "2026-11-23T21:05:00Z"},
				{"reopened", "open", "2026-11-23T21:10:00Z"}, {"labeled", "closed", ""},
			},
			github: "open",
		},
		{
			name: "a label's copy from before a close, delivered twice after the close",
			events: []event{
				{"opened", "open", "2026-11-23T21:00:00Z"}, {"closed", "closed", "2026-11-23T21:10:00Z"},
				{"labeled", "open", "2026-11-23T21:10:00Z"}, {"labeled", "open", "2026-11-23T21:10:00Z"},
			},
			github: "closed",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			intake := newStateIntake(t)
			number := 6480 + i
			issue := seedHeadIssue(t, intake.ctx, intake.pool, number)
			for _, e := range tc.events {
				intake.deliver(number, pullRequestStateEvent(issue, e.action, e.state, number, e.updatedAt))
			}
			unsettled := readHead(t, intake.ctx, intake.pool, "acme/widgets", number)
			if subjects := intake.subjects(issue); unsettled.State != "open" || unsettled.CheckedAt != nil || len(subjects) != 1 {
				t.Fatalf("after the same-second conflict #%d is stored %q checked at %v and %s's head set holds %v, want open, unchecked and #%d",
					number, unsettled.State, unsettled.CheckedAt, issue, subjects, number)
			}
			intake.reconcileAnswering(issue, tc.github, "2026-11-23T21:10:00Z")
			settled := readHead(t, intake.ctx, intake.pool, "acme/widgets", number)
			wantSubjects := map[string]int{"open": 1, "closed": 0}[tc.github]
			wantRead := tc.github == "open"
			if subjects := intake.subjects(issue); settled.State != tc.github || (settled.CheckedAt != nil) != wantRead || len(subjects) != wantSubjects {
				t.Fatalf("after the reconcile #%d is stored %q checked at %v and %s's head set holds %v, want %s as GitHub answers, read %v, and %d head(s)",
					number, settled.State, settled.CheckedAt, issue, subjects, tc.github, wantRead, wantSubjects)
			}
		})
	}
}

// A merge is final: an event whose copy of the pull request is from before its merge, delivered
// after the merge in the same second, changes nothing of the merged row — not its state, its
// final head, its read time or the rule that judged it, so a merged row an older rule judged is
// still offered to the reconcile (ListStalePullRequestHeads). A redelivered close of an earlier
// unmerged close is one such copy, of a pull request that closed, reopened and merged within a
// second; a label applied just before the merge, at an earlier head, is another.
func TestAMergedPullRequestStaysMerged(t *testing.T) {
	t.Parallel()
	intake := newStateIntake(t)
	const number = 6490
	issue := seedHeadIssue(t, intake.ctx, intake.pool, number)
	intake.deliver(number, pullRequestStateEvent(issue, "opened", "open", number, "2026-11-23T21:00:00Z"))
	intake.deliver(number, pullRequestStateEvent(issue, "closed", "merged", number, "2026-11-23T21:10:00Z"))
	stampLegacyAttributionRule(t, intake.ctx, intake.pool, "acme/widgets", number)
	merged := readHead(t, intake.ctx, intake.pool, "acme/widgets", number)
	earlierHead := pullRequestStateEvent(issue, "labeled", "open", number, "2026-11-23T21:10:00Z")
	earlierHead["pull_request"].(map[string]any)["head"].(map[string]any)["sha"] = "9b406e9cfc000000000000000000000000000000"
	intake.deliver(number, pullRequestStateEvent(issue, "closed", "closed", number, "2026-11-23T21:10:00Z"))
	intake.deliver(number, earlierHead)
	stored := readHead(t, intake.ctx, intake.pool, "acme/widgets", number)
	if stored.State != "merged" || stored.HeadSHA != merged.HeadSHA || stored.attributionRule != 0 ||
		stored.CheckedAt == nil || merged.CheckedAt == nil || !stored.CheckedAt.Equal(*merged.CheckedAt) {
		t.Fatalf("after copies from before the merge #%d is %q at %s, rule %d, checked at %v; want merged at %s, rule 0, checked at %v",
			number, stored.State, stored.HeadSHA, stored.attributionRule, stored.CheckedAt, merged.HeadSHA, merged.CheckedAt)
	}
	offered, err := ListStalePullRequestHeads(intake.ctx, intake.pool, PullRequestHeadBatch)
	if err != nil {
		t.Fatalf("list the stale heads: %v", err)
	}
	if len(offered) != 1 || offered[0].Number != number {
		t.Fatalf("the reconcile is offered %+v, want #%d, a merged row an older rule judged", offered, number)
	}
}

// A merge whose event shares its second with the row's is stored merged, with its merge commit:
// a merge is final, so a copy that says merged is newer than any that says otherwise, and no
// disagreement to leave for the reconcile. The merge queue's `dequeued` and then the merge in
// one second is one such pair.
func TestAMergeInTheRowsOwnSecondIsStoredMerged(t *testing.T) {
	t.Parallel()
	intake := newStateIntake(t)
	const number = 6495
	issue := seedHeadIssue(t, intake.ctx, intake.pool, number)
	intake.deliver(number, pullRequestStateEvent(issue, "opened", "open", number, "2026-11-23T21:00:00Z"))
	intake.deliver(number, pullRequestStateEvent(issue, "dequeued", "open", number, "2026-11-23T21:10:00Z"))
	intake.deliver(number, pullRequestStateEvent(issue, "closed", "merged", number, "2026-11-23T21:10:00Z"))
	stored := readHead(t, intake.ctx, intake.pool, "acme/widgets", number)
	merge := readMerge(t, intake.ctx, intake.pool, "acme/widgets", number)
	if want := fmt.Sprintf("%040x", 0xa0000+number); stored.State != "merged" || merge.mergeCommitSHA != want {
		t.Fatalf("a merge in the row's own second stores #%d %q with merge commit %q, want merged with %s",
			number, stored.State, merge.mergeCommitSHA, want)
	}
}

// An envelope a listener published before it carried the pull request's state names only the
// action, and the stream can still hold one when this build starts. Its close still stores the
// pull request closed and its reopen open, as the action says.
func TestAnEnvelopeWithNoStateStoresWhatItsActionSays(t *testing.T) {
	t.Parallel()
	intake := newStateIntake(t)
	const number = 6460
	issue := seedHeadIssue(t, intake.ctx, intake.pool, number)
	for _, event := range []struct{ action, state, updatedAt, want string }{
		{"opened", "open", "2026-11-23T21:39:22Z", "open"},
		{"closed", "closed", "2026-11-23T21:58:13Z", "closed"},
		{"reopened", "open", "2026-11-23T22:05:00Z", "open"},
	} {
		payload := envelopePayload(t, pullRequestStateEvent(issue, event.action, event.state, number, event.updatedAt))
		delete(payload, "state")
		intake.deliverPayload(number, payload)
		if stored := readHead(t, intake.ctx, intake.pool, "acme/widgets", number); stored.State != event.want {
			t.Fatalf("a %s envelope with no state stores #%d %q, want %s", event.action, number, stored.State, event.want)
		}
	}
}

// An envelope with no state whose action names no state either can only guess that the pull
// request is open, so its write is no read of the state: it leaves the row unread, however
// recently a read stamped it (UpsertPullRequestHead). So a guess after a close holds only until
// the reconcile's next pass, which reads the row once and closes it, and the pass after that does
// not read it again.
//
// The negative control is headLaidRules keeping the row's read time over a complete write that
// carries none (`coalesce(excluded.checked_at, stored.checked_at)` for a complete write): the guess
// then stays stamped with the close's read, and no pass reads it.
func TestAGuessedStateLeavesTheRowUnreadForTheNextPass(t *testing.T) {
	t.Parallel()
	intake := newStateIntake(t)
	const number = 6465
	issue := seedHeadIssue(t, intake.ctx, intake.pool, number)
	intake.deliver(number, pullRequestStateEvent(issue, "opened", "open", number, "2026-11-23T21:00:00Z"))
	intake.deliver(number, pullRequestStateEvent(issue, "closed", "closed", number, "2026-11-23T21:10:00Z"))
	if closed := readHead(t, intake.ctx, intake.pool, "acme/widgets", number); closed.State != "closed" || closed.CheckedAt == nil {
		t.Fatalf("after the close #%d is %q checked at %v, want closed and read", number, closed.State, closed.CheckedAt)
	}
	for _, at := range []string{"2026-11-23T21:11:00Z", "2026-11-23T21:12:00Z"} {
		payload := envelopePayload(t, pullRequestStateEvent(issue, "labeled", "closed", number, at))
		delete(payload, "state")
		intake.deliverPayload(number, payload)
	}
	guessed := readHead(t, intake.ctx, intake.pool, "acme/widgets", number)
	if guessed.State != "open" || guessed.CheckedAt != nil {
		t.Fatalf("after two labels with no state #%d is %q checked at %v, want the guess open and unread",
			number, guessed.State, guessed.CheckedAt)
	}
	if reads := intake.reconcileAnswering(issue, "closed", "2026-11-23T21:12:00Z"); reads != 1 {
		t.Fatalf("the pass after the guess read #%d %d times, want once", number, reads)
	}
	if stored := readHead(t, intake.ctx, intake.pool, "acme/widgets", number); stored.State != "closed" {
		t.Fatalf("after the reconcile's pass #%d is stored %q, want closed", number, stored.State)
	}
	if reads := intake.reconcileAnswering(issue, "closed", "2026-11-23T21:12:00Z"); reads != 0 {
		t.Fatalf("the pass after that read #%d %d times, want none: the read stamped the row", number, reads)
	}
}

// Two copies of one pull request in the same `updated_at` second, delivered in the other order,
// leave the row at the older head, since the event-time guard applies a copy of the row's own
// second (headWriteApplies). That copy cannot be ordered against the head the row held, so it
// leaves the row unread, and the next pass reads the head GitHub holds. GitHub's answer is of the
// same second and disagrees with the older head the row holds, so that read stores GitHub's head
// and leaves the row unread once more; the pass after it reads the row again, agrees with it and
// stamps it, and later passes read nothing. A copy that repeats the head the row holds is no such
// conflict and leaves the read time where it was.
//
// The negative control is headLaidRules without its `moved` term, so a copy no newer than the row
// keeps the row's read time whatever head it carries: the older head then stays stamped as read.
func TestAnOlderHeadInTheRowsOwnSecondLeavesTheRowUnread(t *testing.T) {
	t.Parallel()
	intake := newStateIntake(t)
	const number = 6475
	const at = "2026-11-23T21:10:00Z"
	issue := seedHeadIssue(t, intake.ctx, intake.pool, number)
	newer := fmt.Sprintf("%040x", number)
	intake.deliver(number, pullRequestStateEvent(issue, "synchronize", "open", number, at))
	if read := readHead(t, intake.ctx, intake.pool, "acme/widgets", number); read.HeadSHA != newer || read.CheckedAt == nil {
		t.Fatalf("after the newer copy #%d is at %s checked at %v, want %s and read", number, read.HeadSHA, read.CheckedAt, newer)
	}
	older := pullRequestStateEvent(issue, "synchronize", "open", number, at)
	older["pull_request"].(map[string]any)["head"].(map[string]any)["sha"] = "9b406e9cfc000000000000000000000000000000"
	intake.deliver(number, older)
	if stale := readHead(t, intake.ctx, intake.pool, "acme/widgets", number); stale.CheckedAt != nil {
		t.Fatalf("after the older copy of the same second #%d is at %s checked at %v, want it unread: its head cannot be ordered against the newer one",
			number, stale.HeadSHA, stale.CheckedAt)
	}
	if reads := intake.reconcileAnswering(issue, "open", at); reads != 1 {
		t.Fatalf("the pass after the older copy read #%d %d times, want once", number, reads)
	}
	if stored := readHead(t, intake.ctx, intake.pool, "acme/widgets", number); stored.HeadSHA != newer {
		t.Fatalf("after the first pass #%d is at %s, want GitHub's head %s", number, stored.HeadSHA, newer)
	}
	if reads := intake.reconcileAnswering(issue, "open", at); reads != 1 {
		t.Fatalf("the second pass read #%d %d times, want once: the first read disagreed with the older head in its own second", number, reads)
	}
	if stored := readHead(t, intake.ctx, intake.pool, "acme/widgets", number); stored.HeadSHA != newer || stored.CheckedAt == nil {
		t.Fatalf("after the second pass #%d is at %s checked at %v, want GitHub's head %s, read", number, stored.HeadSHA, stored.CheckedAt, newer)
	}
	if reads := intake.reconcileAnswering(issue, "open", at); reads != 0 {
		t.Fatalf("a third pass read #%d %d times, want none: the row settled at GitHub's head", number, reads)
	}
	intake.deliver(number, pullRequestStateEvent(issue, "labeled", "open", number, at))
	if again := readHead(t, intake.ctx, intake.pool, "acme/widgets", number); again.CheckedAt == nil {
		t.Fatalf("a copy of the same second at the head #%d holds left it unread, want the read kept", number)
	}
}

// A read of GitHub that lands in the row's own `updated_at` second may have been answered before
// the event the row holds: a close at 21:20:00, then a refresh answered just before it that still
// says open at 21:20:00. The read applies, since the event-time guard lets the row's own second
// through, but it cannot be ordered against the close, so it leaves the row unread and the next
// pass reads the state GitHub holds. A read never un-merges a merged row, whatever its second.
//
// The negative controls are headLaidRules without its readConflict term (headReadConflict), under
// which the stale read stands stamped as read, open, and in its issue's checks; and
// headWriteKeepsMerge held to an event's copy, under which a stale read over a merge stores the row
// open.
func TestAReadInTheRowsOwnSecondThatDisagreesLeavesTheRowUnread(t *testing.T) {
	t.Parallel()
	intake := newStateIntake(t)
	const number, merged = 6485, 6486
	const at = "2026-11-23T21:20:00Z"
	issue := seedHeadIssue(t, intake.ctx, intake.pool, number)
	for _, pull := range []int{number, merged} {
		intake.deliver(pull, pullRequestStateEvent(issue, "opened", "open", pull, "2026-11-23T21:00:00Z"))
	}
	intake.deliver(number, pullRequestStateEvent(issue, "closed", "closed", number, at))
	intake.deliver(merged, pullRequestStateEvent(issue, "closed", "merged", merged, at))
	second := time.Date(2026, 11, 23, 21, 20, 0, 0, time.UTC)
	readAt := time.Now()
	for _, pull := range []int{number, merged} {
		if err := UpsertPullRequestHead(intake.ctx, intake.pool, nil, PullRequestHead{
			Repo: "acme/widgets", Number: pull, HeadSHA: fmt.Sprintf("%040x", pull), HeadRef: "legion/" + issue,
			BaseRef: "main", State: "open", IssueKey: &issue, AttributionSource: "branch", AttributionComplete: true,
			EventAt: &second, CheckedAt: &readAt,
		}); err != nil {
			t.Fatalf("write the stale read of #%d: %v", pull, err)
		}
	}
	if stale := readHead(t, intake.ctx, intake.pool, "acme/widgets", number); stale.CheckedAt != nil {
		t.Fatalf("after a read of the close's own second that says open #%d is %q checked at %v, want it unread", number, stale.State, stale.CheckedAt)
	}
	if kept := readHead(t, intake.ctx, intake.pool, "acme/widgets", merged); kept.State != "merged" {
		t.Fatalf("after a read that says open #%d is stored %q, want merged: a merge is final", merged, kept.State)
	}
	// GitHub's answer is of the same second too and disagrees with the stale read the row now
	// holds, so the read stores the close and leaves the row unread; a closed row is read no more,
	// so no later pass reads it again.
	if reads := intake.reconcileAnswering(issue, "closed", at); reads != 1 {
		t.Fatalf("the pass after the stale read read %d pull requests, want #%d once", reads, number)
	}
	if stored := readHead(t, intake.ctx, intake.pool, "acme/widgets", number); stored.State != "closed" {
		t.Fatalf("after the pass #%d is %q, want closed", number, stored.State)
	}
	if subjects := intake.subjects(issue); slices.Contains(subjects, number) {
		t.Fatalf("%s's head set holds %v after the pass, want #%d gone", issue, subjects, number)
	}
	if reads := intake.reconcileAnswering(issue, "closed", at); reads != 0 {
		t.Fatalf("a second pass read %d pull requests, want none: a closed row is read no more", reads)
	}
}

// A read of GitHub in the row's own `updated_at` second that says the open pull request merged is
// no conflict: a merge is final, so no event of that second can be newer. The read stores the
// merge and stamps the row, and no pass reads it again.
//
// The negative control is headReadConflict without its `not merged` term: the read then leaves the
// row unread, and the next pass reads it.
func TestAReadInTheRowsOwnSecondThatSaysMergedStampsTheRow(t *testing.T) {
	t.Parallel()
	intake := newStateIntake(t)
	const number = 6487
	const at = "2026-11-23T21:30:00Z"
	issue := seedHeadIssue(t, intake.ctx, intake.pool, number)
	intake.deliver(number, pullRequestStateEvent(issue, "synchronize", "open", number, at))
	if open := readHead(t, intake.ctx, intake.pool, "acme/widgets", number); open.State != "open" || open.CheckedAt == nil {
		t.Fatalf("after the push #%d is %q checked at %v, want open and read", number, open.State, open.CheckedAt)
	}
	second := time.Date(2026, 11, 23, 21, 30, 0, 0, time.UTC)
	readAt := time.Now()
	if err := UpsertPullRequestHead(intake.ctx, intake.pool, nil, PullRequestHead{
		Repo: "acme/widgets", Number: number, HeadSHA: fmt.Sprintf("%040x", number), HeadRef: "legion/" + issue,
		BaseRef: "main", State: "merged", IssueKey: &issue, AttributionSource: "branch", AttributionComplete: true,
		EventAt: &second, CheckedAt: &readAt, MergeCommitSHA: "6487000000000000000000000000000000006487", MergedAt: &second,
	}); err != nil {
		t.Fatalf("write the read that says #%d merged: %v", number, err)
	}
	if stored := readHead(t, intake.ctx, intake.pool, "acme/widgets", number); stored.State != "merged" || stored.CheckedAt == nil {
		t.Fatalf("after a read of the push's own second that says merged #%d is %q checked at %v, want merged and read",
			number, stored.State, stored.CheckedAt)
	}
	if reads := intake.reconcileAnswering(issue, "closed", at); reads != 0 {
		t.Fatalf("the pass after the read read %d pull requests, want none: the merge is stamped", reads)
	}
}

// A row that holds a closed pull request as open, as an event before the state was read from
// GitHub's word could leave one, is closed at the reconcile's next pass once the row is unread,
// and its issue's head set lets it go. Such a row was stamped by the read that last decided it,
// and no pass reads an open row a read has stamped, so migration
// 20261129203708_pull_request_heads_open_unread leaves every open row unread once
// (store's TestTheOpenUnreadMigrationLeavesEveryOpenRowUnread): this is the row as it leaves it.
func TestTheReconcileClosesAClosedPullRequestStoredOpen(t *testing.T) {
	t.Parallel()
	intake := newStateIntake(t)
	const number = 6470
	issue := seedHeadIssue(t, intake.ctx, intake.pool, number)
	eventAt := time.Date(2026, 11, 23, 21, 59, 0, 0, time.UTC)
	if err := UpsertPullRequestHead(intake.ctx, intake.pool, nil, PullRequestHead{
		Repo: "acme/widgets", Number: number, HeadSHA: fmt.Sprintf("%040x", number), HeadRef: "legion/" + issue,
		BaseRef: "main", State: "open", IssueKey: &issue, AttributionSource: "branch", AttributionComplete: true,
		EventAt: &eventAt,
	}); err != nil {
		t.Fatalf("store #%d open: %v", number, err)
	}
	if subjects := intake.subjects(issue); len(subjects) != 1 {
		t.Fatalf("before the reconcile %s's head set holds %v, want #%d", issue, subjects, number)
	}
	intake.reconcileAnswering(issue, "closed", "2026-11-23T21:59:00Z")
	stored := readHead(t, intake.ctx, intake.pool, "acme/widgets", number)
	if subjects := intake.subjects(issue); stored.State != "closed" || len(subjects) != 0 {
		t.Fatalf("after the reconcile #%d is stored %q and %s's head set holds %v, want it closed and none", number, stored.State, issue, subjects)
	}
}

// The rule that leaves a same-second disagreement open and unread for the reconcile to settle
// (headLaidRules) holds only where the reconcile reads: an event's copy is stored by the intakes
// alone, and they are idle without the GitHub App client the reconcile reads with (startIntakes,
// Reconcile.HasApp; cmd/dispatch hands both the same one). So a deployment with no App key stores
// no event's copy at all, and leaves no row waiting for a read that never comes.
func TestTheIntakesStoreNoEventWithoutTheAppTheReconcileReadsWith(t *testing.T) {
	t.Parallel()
	connected := false
	stop, err := startIntakes(t.Context(), tuningFor(t), func(string) (*bus.Client, error) {
		connected = true
		return nil, errors.New("an intake connected with no GitHub App client")
	}, nil, IntakeLeases{}, nil, nil, nil, nil, unrenamed(), nil, nil)
	if err != nil || connected {
		t.Fatalf("startIntakes with no GitHub App client: connected %v, error %v; want it idle", connected, err)
	}
	stop()
	if NewReconcile(nil, nil, nil, unrenamed()).HasApp() {
		t.Fatalf("a reconcile with no GitHub App client says it has the App")
	}
}
