package delivery

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/events"
	"github.com/sjawhar/envoy/internal/dispatch/githubapp"
	"github.com/sjawhar/envoy/internal/dispatch/githubreads"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
	"github.com/sjawhar/envoy/internal/dispatch/store"
)

// A pull request's head is what a recorded check result is measured against: a `before_merge`
// result's commit is compared with the head of an open pull request, or the final head of a
// merged one, attributed to the check's own issue or linked from it in another repository
// (linkedPullRequestTerms). pull_request_heads holds that head for every pull request Dispatch
// has seen an event for, in any repository and by any author — not the merged population
// delivery_pull_requests keeps — and the issue Dispatch's own attribution picks for it
// (attribution.go): of the first of its ranked sources that names an issue, the first issue that
// resolves to the repository the pull request is in, nobody where that source names none, and
// only where the head branch is in that same repository, never a fork's (headAttribution). A
// child's pull request is attributed to the child, so it answers for the child's own checks alone
// and never for a check of an issue above it.
//
// Three writers keep it: the `pull_request` envelope (intake.go, every action), the read-through
// made for a commit that is no head Dispatch knows (ReadThroughCommitPulls) — by a recorded
// result, and by a writer's read of an issue's results for a `before_merge` result's commit, at
// most once every CommitPullReadStaleAfter — and the reconcile's pass (reconcile.go), which reads
// a row only while it is unread, and once per rule version (ListStalePullRequestHeads, which
// states the pass's limits). UpsertPullRequestHead says which writes leave a row unread; no timer
// does. A read-only caller's read of an issue's results reads GitHub the same way and writes
// nothing: it passes GitHub's answer to the rest of its own request alone (ReadCommitPulls,
// HeadAnswers), and each of the five reads of these rows on the results path runs its one
// statement over the stored rows with that request's answers laid on (headsStatement).
//
// A write that moves a row from one issue to another, or gives an unattributed row an issue, or
// takes one away, appends AttributionEventType on the issue the row left and on the issue it
// reached, in the transaction that writes the row (upsertHeadRow, UpsertPullRequestHead): what
// an issue's `before_merge` results are measured against is the heads attributed to it, so no
// issue's measurement changes without a record of it on its own timeline.

// PullRequestHead is one pull request's current head, as pull_request_heads stores it, and the
// one shape every writer of that row fills in (UpsertPullRequestHead).
type PullRequestHead struct {
	Repo              string
	Number            int
	HeadSHA           string
	HeadRef           string
	BaseRef           string
	State             string
	IssueKey          *string
	AttributionSource string
	// AttributionComplete is whether IssueKey and AttributionSource come from a read of every
	// source this pull request has, which is what decides whether the write may replace the
	// attribution the row already holds. Only attributeHead can answer it, so the zero value is
	// the careful one: a writer that does not set it deletes nobody's issue.
	AttributionComplete bool
	Title               string
	URL                 string
	EventAt             *time.Time
	CheckedAt           *time.Time
	// MergeCommitSHA is the commit GitHub made when this pull request merged, and MergedAt the
	// time it merged. Each is set only for a merged pull request, and only by a writer that read
	// it; one that did not read it leaves it empty, which keeps what the row holds
	// (upsertHeadRow). The row stores both (merge_commit_sha, merged_at), which is how a read
	// names the merge of the work and orders two merges by when each merged (MergeOfIssue), and
	// the merge commit also seeds branch_commits with the one fact the merge itself proves, that
	// the base branch held this commit (UpsertPullRequestHead).
	MergeCommitSHA string
	MergedAt       *time.Time
	// FromEvent is whether State is GitHub's copy of the pull request at one event (a
	// `pull_request` envelope), as against its answer to a read of the pull request now. Two
	// events in one second can arrive in either order, and EventAt, GitHub's updated_at, counts
	// whole seconds, so it cannot order their copies: such a copy no newer than the row settles
	// no state it disagrees with, and is no read of the pull request (headLaidRules). The zero
	// value is a read's. A read stores the state it read, except that one saying a merged row is
	// not merged stores nothing (headWriteKeepsMerge); and one in the row's own second whose head
	// or state differs from the row's leaves the row unread, unless it says merged
	// (headReadConflict).
	FromEvent bool
	// attributionCheck is an event's attribution inputs, for the database-only recheck under
	// the head row's publication lock. Other callers supply no check.
	attributionCheck *headAttributionCheck
	// windowAttributionPending fences incomplete refreshes without changing checked_at's
	// delivery reconcile semantics.
	windowAttributionPending bool
}

type headAttributionCheck struct {
	attributor *Attributor
	facts      attributionFacts
	headRepo   string
}

// PullRequestHeadState is the state a row stores for a pull request from GitHub's own word for
// it: state is GitHub's `state` of the pull request, open or closed, and merged whether it
// merged. A pull request that merged is merged, one that is closed without merging is closed,
// and any other is open. The merge is tested first because GitHub calls a merged pull request
// closed. Every writer passes GitHub's state, never an event's action (envelopeHeadState): GitHub
// sends a `pull_request` event with every action on a pull request already closed — a label, an
// edit, a lock, the auto-merge and merge-queue removals a close sets off — and an action names a
// state only for opened, reopened and closed, so a state read from the action stores a closed pull
// request as open again and makes it a subject of its issue's checks (headsAttributedQuery).
func PullRequestHeadState(state string, merged bool) string {
	if merged {
		return "merged"
	}
	if state == "closed" {
		return "closed"
	}
	return "open"
}

// envelopeHeadState is the state a `pull_request` envelope's head write stores
// (PullRequestHeadState), and whether the envelope says it: from the pull request's state the
// listener copied from the webhook (contracts' githubPayload). An envelope with no state is one
// a listener published before it copied the field, which the stream can still hold, or
// redeliver, when this build starts. Its merge, and its action where that is opened, reopened
// or closed, still say the state. Any other action says nothing of it, and the write stores
// open, as every build before this one did, without stating it: recordPullRequestHead stamps
// no read for it, which leaves the row unread (UpsertPullRequestHead), so the guess holds only
// until the reconcile's next pass reads the row.
func envelopeHeadState(payload map[string]string) (state string, stated bool) {
	merged := payload["merged"] == "true"
	if given := payload["state"]; given != "" || merged {
		return PullRequestHeadState(given, merged), true
	}
	switch payload["action"] {
	case "closed":
		return "closed", true
	case "opened", "reopened":
		return "open", true
	}
	return "open", false
}

// ErrHeadNotStored marks a failure that left a pull request's head row unwritten and that
// making the same attempt again may get past, as against a failure to attribute one: nothing
// else in Dispatch repairs a head row that write did not reach — the reconcile's passes read only
// the rows a write left unread (ListStalePullRequestHeads), so a row no write ever made is offered
// to nothing, and a row the write did not reach keeps the head of the write before it until the
// pull request's next event. The `pull_request` envelope's handler tests for it and hands the
// envelope back for redelivery rather than acking it (Intake.handlePullRequestEnvelope,
// Intake.deliver), up to headWriteMaxDeliveries deliveries of it, since both of the statements
// behind the write are `on conflict … do update` and a redelivery writes the same pair.
//
// It marks every database failure on the way to that write and not the write alone, because
// they all end the same way and a connection-level outage reaches the earlier ones first.
// recordPullRequestHead's path to the write is one read and the write: the attribution's own read
// of the issues its candidates name (headAttribution, through resolveAttributionCandidates). The
// canonical name of the repository is no read (refs.Renames.Canonical, over the pairs the boot
// read). A head row lost because Postgres refused that read is as lost as one lost at the insert,
// so recordPullRequestHead marks it (markHeadNotStored). Before it, for an `edited` envelope of a
// merged pull request, handlePullRequestEnvelope writes the forget of the delivery row's inputs
// (ForgetAttributionInputs), and marks its failure the same way, so the envelope is handed back
// before any head write and the redelivery makes both.
//
// A read of GitHub the App refused, a rate limit included, is no failure of that path at all:
// recordPullRequestHead writes the row from the envelope alone, as an incomplete write, which
// leaves it unread for the reconcile's own next pass (UpsertPullRequestHead). Handing a
// rate-limited envelope back instead would spend the limit over again on every redelivery.
var ErrHeadNotStored = errors.New("the pull request's head row was not stored")

// markHeadNotStored marks err, a failure of Postgres on the way to the head write, as
// ErrHeadNotStored.
func markHeadNotStored(err error) error {
	return fmt.Errorf("%w: %w", ErrHeadNotStored, err)
}

// UpsertPullRequestHead writes one pull request's head row. An event older than the one the row
// already holds changes nothing: GitHub redelivers and the reconcile reads concurrently, so the
// row keeps the newest `updated_at` either has seen rather than whichever write landed last.
// Every writer carries one — the envelope its own, the reconcile and the read-through the
// pull request's `updated_at` as GitHub answered it — so a write with no event time is only one
// whose envelope carried none; it always applies, as does one landing on a row that has none.
//
// Only a write that read every attribution source may replace the row's issue
// (AttributionComplete); an incomplete one leaves issue_key and attribution_source exactly as
// they stand. Three writes are incomplete: one whose payload named no head repository, which
// cannot tell a branch of this repository from a fork's and so attributes nobody; one whose
// commit-message read failed, which for an envelope includes a rate limit (recordPullRequestHead)
// and for the reconcile's refresh does not, since a rate limit stops its batch and writes nothing
// (attributeHead); and an envelope whose body the listener cut, which attributes nothing
// (recordPullRequestHead). Each saw less of the pull request than the read that stored the row's
// issue may have, so it never replaces that issue, and the issue's results at its head keep their
// basis until a full read decides. An incomplete write never carries an issue of its own, so
// keeping the stored pair costs it nothing.
// A write that did read every source and found nobody is complete, and clears: GitHub's answer is
// the whole truth about the row.
//
// Every write replaces the row's read time with its own: checked_at becomes the time of the read
// the write carries, and none where it carries none. A row with none is unread, and the reconcile
// reads it at its next pass, an open row and a merged one alike, whatever its issue
// (ListStalePullRequestHeads); no pass reads a row a read has stamped. This is the one list of
// what leaves a row unread, and every other passage cites this function:
//
//   - a write that carries no read: an envelope or a read-through that did not read every
//     attribution source (AttributionComplete above), and an envelope that does not say the
//     pull request's state (envelopeHeadState);
//   - an event's copy no newer than the row that says open where the row says closed, closed
//     where it says open, or another head: two copies of one second delivered in the other
//     order cannot be ordered (headLaidRules);
//   - a read of GitHub in the row's own second whose head or state differs from the row's, unless
//     it says merged: it may have been answered before the event the row holds (headReadConflict);
//   - an issue write that adds or removes a link to the pull request's URL, which no GitHub event
//     reports (LeaveLinkedHeadsUnread);
//   - a branch push that says an open pull request may have closed or merged without its
//     closed event reaching Dispatch (LeaveClosedHeadsUnread);
//   - an event or refresh whose attribution a change of what it reads from Dispatch, a link most
//     often, overtook before its write (UpsertPullRequestHead, leaveUnreadIfOvertaken).
//
// The reconcile's refresh (RefreshPullRequestHead) stamps every other read it makes, one whose
// commit messages could not be read included, which keeps such a row from coming back every pass.
// An event's copy no newer than the row that agrees with its state and its head keeps the row's
// read time, complete or not. Keeping an earlier read's time over a write that carried none
// instead kept that read's issue, or a state an envelope only guessed, on the row for good, since
// nothing offered it again. No write un-merges a merged row (headWriteKeepsMerge).
//
// attribution_rule follows checked_at, and it is the bound of the reconcile's rule arm: a
// write carrying no read time leaves the stored rule alone, while a refresh that did read GitHub
// ends the row's offer to the current rule whether or not it could attribute it. The rule
// written is AttributionRuleVersion, bound here and carried in no field of PullRequestHead, so
// every write stamps the rule this build judges by and no writer can leave a row claiming a
// rule that never judged it. An insert writes it outright: a row this build has just made was
// judged by this build's rule. A test that needs a row of an older rule sets attribution_rule
// itself, with one update.
//
// ci_read_sha is the head commit the CI reconcile last took up for the row (cireconcile's Pass,
// migration 20261130021129), and no write here touches it: every write that moves head_sha leaves
// the row's head unread for CI, since the two then differ, and a write that keeps the head keeps
// the head the reconcile took up. That difference is the one rule of which heads the CI reconcile
// takes up; it reads no other column of the row's freshness.
//
// A merged pull request's merge commit is recorded as on its base branch, for good, as soon as
// this row is written: GitHub completing the merge is itself the proof that the branch held
// that commit, and branch_commits keeps a yes for good (branch.go). Nothing can prove it
// later. In a repository that deletes a branch when its pull request merges and merges by
// squash, by the time an `after_merge` result of an issue that merged into an integration
// branch is measured — once the integration branch has itself landed on the default branch and
// been deleted — no compare read can show that commit on the base branch, because the branch is
// gone, and the default branch holds only a squash of it. Without the row written here such a
// result could never stand at its base branch. Only a merged row writes one: GitHub answers a
// test-merge commit for an open pull request too, and that commit is on no branch at all.
//
// The row is written whether or not the `where` guard above applied this write's facts. The
// guard is about which event's facts the row keeps, not about whether the merge happened, and
// GitHub's merge proves the fact whatever order the events arrive in. The time recorded is
// time.Now() rather than a clock threaded through every caller of this function, which would
// buy nothing: a yes never goes stale, so checked_at only records when the fact was learned
// and no reader measures a yes against it.
//
// The head row and that seed are written in one transaction, so the two land together or
// neither does and the caller is told. branch.go logs its own failed writes and carries on,
// which is right for every answer it writes: those are answers a compare read can earn again a
// moment later. This one can never be earned again — the paragraph above is the whole argument
// that nothing proves it once the base branch is gone — so a seed lost behind a Warn line
// leaves every `after_merge` result of that issue standing at no basis for good, with the
// merged head row stored beside it as if all was well. Failing the write instead puts that in
// front of the caller: the reconcile logs it and leaves the row for its next pass
// (reconcilePullRequestHeads), and the results read's read-through hands it back to the route
// (ReadThroughCommitPulls). Both statements are `on conflict … do update`, so a write made
// again writes the same pair and costs nothing.
//
// A write with a delivery id in ctx (deliveryIDOf: the intake's) claims its effect (claimEffect,
// effectPullRequestHead) in the same transaction, so a delivery seen again writes the head, its
// event and its branch commit no second time.
//
// broker is what the attribution's own events are appended through, and it may be nil: a nil
// broker writes the row and appends nothing, so a caller that holds none hands over nothing
// else. The two writers that hold one hand it over — the `pull_request` envelope the intake's
// (recordPullRequestHead) and the reconcile's refresh the reconcile's (RefreshPullRequestHead)
// — so every move either of them makes is recorded, and so does the results read's own
// read-through (api/results.go, api/results_comparison.go). A test is the caller that passes nil.
//
// The events are appended only where this write may replace the row's issue (AttributionComplete
// above), and only where it did: the row's issue is read under its own lock before the write, and
// the two are compared after it. An incomplete write cannot move an attribution, a write the
// event-time guard refused changed no row, and a write that stores the issue the row already
// held moved nothing — none of the three appends anything.
//
// An applied upsert batches the event appends with the unpark of the owed link read. An issue
// PATCH locks its owner before writing that same owed row, so the head write takes any owner
// locks before sending the batch.
//
// An event or a results read-through also supplies the attribution inputs it read. After taking
// the row lock, the write checks those inputs against Dispatch again, with no GitHub call. A
// changed answer cannot replace the row's issue: it leaves the row unread and owes only this
// pull request a new link read, in the same commit. Thus an older write cannot overwrite a link
// refresh that completed while its attribution waited. A link that commits after this check
// owes its own read; that read cannot publish its head row until this write releases the lock.
// The issue-link API still takes no head-row lock in its transaction.
//
// Every error this function answers is ErrHeadNotStored: nothing of the row, the seed and the
// events was written, and the caller may write all three again.
func UpsertPullRequestHead(ctx context.Context, pool *store.Pool, broker *events.Broker, head PullRequestHead) error {
	seedsBranch := head.seedsBranch()
	records := broker != nil && head.AttributionComplete
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return fmt.Errorf("%w: open the write of the head of %s#%d: %w", ErrHeadNotStored, head.Repo, head.Number, err)
	}
	defer rollbackOnItsOwnContext(ctx, tx)
	if claimed, err := claimEffect(ctx, tx, effectPullRequestHead); err != nil || !claimed {
		if err != nil {
			return fmt.Errorf("%w: record the delivery of the head of %s#%d: %w", ErrHeadNotStored, head.Repo, head.Number, err)
		}
		return nil
	}
	if _, err := tx.Exec(ctx, lockHeadLinkRead, head.Repo, head.Number); err != nil {
		return markHeadNotStored(err)
	}
	var left *string
	if records || head.attributionCheck != nil {
		var stored bool
		if left, stored, err = headIssueBefore(ctx, tx, head.Repo, head.Number); err != nil {
			return err
		}
		if !stored && head.attributionCheck != nil {
			// There is no row to lock yet. Insert an unattributed row, or wait for the
			// concurrent first writer, then take that row's lock before checking the inputs.
			if _, err := tx.Exec(ctx, insertHeadForAttribution,
				head.Repo, head.Number, head.HeadSHA, head.HeadRef, head.BaseRef, head.State,
				head.EventAt, head.CheckedAt, AttributionRuleVersion); err != nil {
				return markHeadNotStored(err)
			}
			if left, _, err = headIssueBefore(ctx, tx, head.Repo, head.Number); err != nil {
				return err
			}
		}
	}
	overtaken := false
	if check := head.attributionCheck; check != nil {
		again, err := check.attributor.headAttribution(ctx, silentLog, tx, check.facts, check.headRepo)
		if err != nil {
			return markHeadNotStored(err)
		}
		overtaken = !sameText(again.issueKey, head.IssueKey) || again.source != head.AttributionSource
		if overtaken {
			head.AttributionComplete, head.IssueKey = false, left
		}
	}
	applied, err := upsertHeadRow(ctx, tx, head)
	if err != nil {
		return err
	}
	var moved []model.Event
	if applied {
		recordMove := records && !sameText(left, head.IssueKey)
		if recordMove {
			if _, err := claimEffect(ctx, tx, effectAttribution); err != nil {
				return markHeadNotStored(err)
			}
		}
		if moved, err = writeHeadAttributionAndLinkRead(ctx, tx, broker, head, left, recordMove); err != nil {
			return markHeadNotStored(err)
		}
	}
	if head.windowAttributionPending && applied {
		if _, err := tx.Exec(ctx, incompleteWindowAttribution, head.Repo, head.Number, windowLinkRetryAfter, mergewindow.MergeWindowChannel); err != nil {
			return markHeadNotStored(err)
		}
	}
	if overtaken && applied {
		if unread, owed := head.attributionCheck.attributor.oweWindowReads(ctx, tx, head.Repo, head.Number, true); unread != nil || owed != nil {
			if unread != nil {
				return markHeadNotStored(unread)
			}
			return markHeadNotStored(owed)
		}
	}
	if seedsBranch {
		if err := writeBranchCommit(ctx, tx, head.Repo, head.BaseRef, head.MergeCommitSHA, true, time.Now()); err != nil {
			return fmt.Errorf("%w: %w", ErrHeadNotStored, err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("%w: store the head of %s#%d: %w", ErrHeadNotStored, head.Repo, head.Number, err)
	}
	for _, event := range moved {
		broker.Publish(event)
	}
	return nil
}

// seedsBranch is whether writing head records its merge commit as on its base branch, for good:
// the one rule UpsertPullRequestHead's doc comment argues, kept here so a read-only read that
// stores nothing reads the same yes a writer's store of the same head would have written
// (mergeLearnedOnBranch).
func (head PullRequestHead) seedsBranch() bool {
	return head.State == "merged" && head.BaseRef != "" && head.MergeCommitSHA != ""
}

// AttributionEventType is the event a head write appends when a pull request's issue changes:
// one on the issue the pull request left and one on the issue it reached, each carrying the
// same payload, so either issue's timeline shows the whole move. A pull request that reaches an
// issue from nobody appends one event, on the issue it reached, and one that is uncredited
// appends one on the issue it left.
const AttributionEventType = "issue.pull_request_attribution_changed"

// AttributionEventActor writes every issue.pull_request_attribution_changed: a system actor,
// since no person or session asked for the move — a link someone added, a branch GitHub
// reported, or this build's own ranking of the sources decided it. Broker.Notify is false for a
// system actor, which keeps the event out of inboxes and routed delivery; the outbox publishes
// it on the issue's subject as it does every unpublished event, and the event feed and the
// event log carry it.
var AttributionEventActor = model.Actor{Kind: "system", ID: "delivery-attribution"}

// IssuePullRequestAttributionEventPayload is an issue.pull_request_attribution_changed event's
// payload: the pull request (its repository, number and URL), the issue it left and the issue it
// reached — either is null, never both — and the attribution source that decided the new issue
// (attributionSource, "none" where the pull request is now credited to nobody).
type IssuePullRequestAttributionEventPayload struct {
	Repo   string  `json:"repo"`
	Number int     `json:"number"`
	URL    string  `json:"url"`
	From   *string `json:"from"`
	To     *string `json:"to"`
	Source string  `json:"source"`
}

// writeHeadAttributionAndLinkRead batches the move's event appends, if any, before the unpark.
// It returns the stored events for publication after commit.
//
// LockOwners sorts the owner locks in a separate call before the batch so that opposite moves
// take the locks in the same order. This also matches an issue PATCH's owner-before-owed-row
// lock order.
//
// The head row lock blocks a delete of the old issue from nulling the attribution. The upsert's
// foreign key check rejects an attribution to a missing destination issue.
func writeHeadAttributionAndLinkRead(
	ctx context.Context, tx pgx.Tx, broker *events.Broker, head PullRequestHead, left *string, recordMove bool,
) ([]model.Event, error) {
	var changes []model.Event
	if recordMove {
		changes = make([]model.Event, 0, 2)
		payload := IssuePullRequestAttributionEventPayload{
			Repo: head.Repo, Number: head.Number, URL: head.URL,
			From: left, To: head.IssueKey, Source: head.AttributionSource,
		}
		for _, issue := range []*string{left, head.IssueKey} {
			if issue != nil {
				changes = append(changes, model.Event{
					IssueKey: issue, Type: AttributionEventType, Actor: AttributionEventActor, Payload: payload,
				})
			}
		}
		if err := broker.LockOwners(ctx, tx, changes...); err != nil {
			return nil, fmt.Errorf("record the attribution of %s#%d: %w", head.Repo, head.Number, err)
		}
	}
	if err := store.RunWrite(ctx, tx, func(batch *store.WriteBatch) error {
		for i, event := range changes {
			if err := broker.QueueAppend(batch, event, func(written model.Event) {
				changes[i] = written
			}); err != nil {
				return fmt.Errorf("record the attribution of %s#%d: %w", head.Repo, head.Number, err)
			}
		}
		batch.Queue("unpark the linked read", unparkLinkedRead, head.Repo, head.Number)
		return nil
	}); err != nil {
		return nil, err
	}
	return changes, nil
}

// headIssueBefore is the issue the stored row credits the pull request to, read for no key
// update so that no other writer moves it between this read and the write that follows: the
// "from" of the move, and whether a row was stored. A stored row may credit nobody.
func headIssueBefore(ctx context.Context, tx pgx.Tx, repoFull string, number int) (*string, bool, error) {
	var issue *string
	err := tx.QueryRow(ctx, `
		select issue_key from pull_request_heads where repo = $1 and number = $2 for no key update
	`, repoFull, number).Scan(&issue)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("%w: read the issue of %s#%d: %w", ErrHeadNotStored, repoFull, number, err)
	}
	return issue, true, nil
}

// ownContextRollbackBound bounds a rollback rollbackOnItsOwnContext runs, which runs on a context
// of its own and so is bounded by nothing else. A rollback discards what its transaction wrote
// without undoing it statement by statement, and two seconds is far inside any caller's own
// patience.
const ownContextRollbackBound = 2 * time.Second

// rollbackOnItsOwnContext rolls tx back on a context of its own, not the caller's: the caller's
// is cancelled exactly when the rollback matters — a webhook consumer shutting down mid-write, a
// results read whose browser went away — and pgx answers a rollback on a cancelled context by
// destroying the connection instead of returning it to the pool, which leaves a backend on the
// database for as long as the process lives (api/duplicates.go makes the same argument for its
// own read). A commit that already ran absorbs this one (store.Pool's trackedTx).
func rollbackOnItsOwnContext(ctx context.Context, tx pgx.Tx) {
	rollback, cancel := context.WithTimeout(context.WithoutCancel(ctx), ownContextRollbackBound)
	defer cancel()
	_ = tx.Rollback(rollback)
}

// headLaidColumns is the columns of a pull_request_heads row that the reads of the results path
// read besides its key, (repo, number), in the order headLaidRules writes them.
const headLaidColumns = `head_sha, base_ref, state, issue_key, event_at, checked_at, head_ref, merge_commit_sha, merged_at, attribution_rule`

// headComparisons is how a caller of headLaidRules compares a write with the row it lands on, over
// its own columns, given once: headColumn and stateColumn are the columns both sides hold the head
// and the state in, never null, and merged is the state column's value for a merged pull request.
// The writer compares its own columns (upsertHeadQuery); the read-only caller, which carries its
// text columns by place, compares the codes it carries for the head and the state
// (answeredHeadsRelation, headStateCode).
type headComparisons struct {
	headColumn, stateColumn, merged string
}

// headLaidRules is upsertHeadRow's rule for each of headLaidColumns, one expression a column, in
// their order, and beside them the guard a write applies under: stored is the row a write lands on
// and excluded the row it writes, as `on conflict … do update` names them, and complete is the SQL
// that says whether the write read every attribution source (PullRequestHead.AttributionComplete).
// The commit and the base branch are the write's; the issue is the write's only where it read
// every source; the read time is the write's, none included, except where UpsertPullRequestHead's
// list of unread rows says otherwise: an event's copy no newer than the row that agrees with it
// keeps the row's, and a conflict the list names leaves none; and any other time the write carries
// none of keeps the row's. The guard is the event-time guard (headWriteApplies) and the refusal of
// an un-merge (headWriteKeepsMerge). upsertHeadRow's `do update set` runs the rules under the
// guard, and so does a read-only caller's read as it lays each answer of its request on the stored
// row (answeredHeadsRelation). Each builds them here from its own comparisons alone, compare, so
// the two lay one answer one way.
//
// The state is the write's, except where it is an event's copy of the pull request: fromEvent is
// the SQL that says so (PullRequestHead.FromEvent), and every write it does not say is one is a
// read of GitHub (headReadConflict). It is empty for a caller whose every write is a read — the
// read-only caller's, whose answers are reads, which carries the state by place and compares it
// through state_code. An event's copy is the pull request as it stood at that
// event, and its event time counts whole seconds, so a copy at the row's own event time, or one
// that carries no time or lands on a row that holds none, may be older than the copy the row
// holds. Such a copy no newer than the row that says open where the row says closed, or closed
// where it says open, cannot be ordered against the row's: that write stores open with no read
// time, and the reconcile reads the pull request at its next pass (ListStalePullRequestHeads) and
// stores GitHub's state. Of the two, open is the state the reconcile reads, and only while a write
// leaves the row unread: a closed row is never read again, so a stale copy that closed an open
// pull request would take it out of its issue's checks for good, while one left open holds those
// checks back only until that read. That read comes wherever such a write is made: the intakes
// alone store an event's copy, and they are idle without the GitHub App client the reconcile
// reads with (startIntakes, Reconcile.HasApp). A copy that says merged is no disagreement, since
// a merge is final and so newer than any copy that says otherwise. A copy no newer than the row
// that agrees with its state and its head is no read either, so it leaves the row's read time and
// the rule that judged it, and a row such a conflict left due stays due however often the copy is
// delivered again. One that names another head cannot be ordered against the row's head either:
// two copies of one second delivered in the other order write the older head over the newer one,
// since the event-time guard applies a copy of the row's own second (headWriteApplies). So it
// leaves the row unread, and the next pass reads the head GitHub holds; stamped, the older head
// would stand until the pull request's next event. A write that says a merged row is not merged
// changes nothing at all (headWriteKeepsMerge), so these rules never meet a merged row with
// another state.
func headLaidRules(complete, hasMerge, fromEvent string, compare headComparisons) (rules []string, guard string) {
	rowState, writeState := "stored."+compare.stateColumn, "excluded."+compare.stateColumn
	headDiffers := "excluded." + compare.headColumn + " <> stored." + compare.headColumn
	stateDiffers := writeState + " <> " + rowState
	writeMerged := writeState + " = " + compare.merged
	isRead := "true"
	if fromEvent != "" {
		isRead = "not " + fromEvent
	}
	readConflict := headReadConflict(isRead, writeMerged, headDiffers, stateDiffers)
	guard = headWriteApplies + " and " + headWriteKeepsMerge(rowState+" = "+compare.merged, writeMerged)
	state := "excluded.state"
	checked := "case when " + readConflict + " then null else excluded.checked_at end"
	rule := "case when excluded.checked_at is null then stored.attribution_rule else excluded.attribution_rule end"
	if fromEvent != "" {
		noNewer := "(" + fromEvent + " and not coalesce(excluded.event_at > stored.event_at, false))"
		unordered := "(" + noNewer + " and " + stateDiffers + " and " + writeState + " <> " + compare.merged + ")"
		state = "case when " + unordered + " then 'open' else excluded.state end"
		moved := "(" + noNewer + " and " + headDiffers + ")"
		checked = "case when " + unordered + " or " + moved + " or " + readConflict + " then null when " + noNewer + " then stored.checked_at else excluded.checked_at end"
		rule = "case when " + noNewer + " or excluded.checked_at is null then stored.attribution_rule else excluded.attribution_rule end"
	}
	return []string{
		"excluded.head_sha", "excluded.base_ref", state,
		"case when " + complete + " then excluded.issue_key else stored.issue_key end",
		"coalesce(excluded.event_at, stored.event_at)",
		checked,
		"excluded.head_ref",
		"case when " + hasMerge + " then excluded.merge_commit_sha else stored.merge_commit_sha end",
		"coalesce(excluded.merged_at, stored.merged_at)",
		rule,
	}, guard
}

// headReadConflict is the rule for a read of GitHub that lands in the row's own second, over stored
// and excluded as headLaidRules names them. GitHub's updated_at counts whole seconds, a read's as an
// event's, so such a read may have been answered before the event the row holds. Where its head or
// its state differs from the row's, it leaves the row unread, so the next pass reads the pull
// request again if the read left it open. A read that says merged is no conflict, since a merge is
// final.
//
// A read that says closed over an open row stores closed, and no pass reads a closed row: a refresh
// answered between a close and a reopen of one second leaves the row closed, out of its issue's
// checks, until the pull request's next event (ListStalePullRequestHeads states it among the
// limits). Storing open instead would read again, at every pass, a pull request GitHub keeps
// answering closed in that second.
//
// isRead is the SQL that the write is a read; merged is the SQL that it says merged; headDiffers
// and stateDiffers say whether its head and its state differ from the row's. headLaidRules builds
// all four from its caller's comparisons, and is its one caller.
func headReadConflict(isRead, merged, headDiffers, stateDiffers string) string {
	return "(" + isRead + " and excluded.event_at = stored.event_at and not " + merged +
		" and (" + headDiffers + " or " + stateDiffers + "))"
}

// headWriteKeepsMerge is the refusal of any write that says a merged row is not merged, which
// headLaidRules puts in the guard of both upsertHeadRow and a read-only caller's laying, beside the
// event-time guard (headWriteApplies); upsertHeadQuery says why. storedMerged and excludedMerged
// say whether the row and the write say merged, which headLaidRules builds from its caller's
// comparisons.
func headWriteKeepsMerge(storedMerged, excludedMerged string) string {
	return "not (" + storedMerged + " and not " + excludedMerged + ")"
}

// headWriteApplies is upsertHeadRow's event-time guard, over stored and excluded as headLaidRules
// names them: a write applies unless it carries an event older than the one the row holds. A
// write at the row's own event time applies, since GitHub's updated_at counts whole seconds and
// two events of one second are both news; headLaidRules says what such a write's state settles.
// A read-only caller's read tests it as it lays an answer of its request on the stored row, and
// keeps the row as it stands where it is false (answeredHeadsRelation).
const headWriteApplies = `(excluded.event_at is null or stored.event_at is null or excluded.event_at >= stored.event_at)`

// upsertHeadRules and upsertHeadGuard are headLaidRules over the writer's own columns, for
// upsertHeadQuery.
var upsertHeadRules, upsertHeadGuard = headLaidRules("$13::boolean", "excluded.merge_commit_sha <> ''", "$17::boolean",
	headComparisons{headColumn: "head_sha", stateColumn: "state", merged: "'merged'"})

const insertHeadForAttribution = `
	insert into pull_request_heads (repo, number, head_sha, head_ref, base_ref, state,
		event_at, checked_at, attribution_rule)
	values ($1, $2, $3, $4, $5, $6, $7, $8, $9) on conflict (repo, number) do nothing`

// The head write and the park use the same transaction advisory lock even when no head or
// owed row exists. Hash the lowercased repository and number in a namespace reserved for this
// lock, as lockDeployProgram does for deploys. Read in a statement after taking it.
const headLinkReadLockKey = `hashtextextended('pull-request-link-read:' || lower($1) || '#' || number::text, 0)`
const lockHeadLinkRead = `select pg_advisory_xact_lock(` + headLinkReadLockKey + `) from (values ($2::bigint)) pr(number)`

// A head in either state lets the window settle an owed read.
const linkReadHeadState = `h.state in ('open', 'merged')`

const unparkLinkedRead = `
	with made_due as (
		update pull_request_link_reads l set due_at = clock_timestamp()
		where l.repo = lower($1) and l.number = $2 and l.due_at = 'infinity'
			and exists (select from pull_request_heads h
				where h.repo = $1 and h.number = $2 and ` + linkReadHeadState + `)
		returning l.repo
	)
	select pg_notify('` + MergeWindowRefreshChannel + `', repo) from made_due`

// upsertHeadQuery is upsertHeadRow's statement: its parameters are the head's columns in the
// order of the insert, then $13 the attribution's completeness, $14 AttributionRuleVersion, $15
// and $16 the merge commit and time, and $17 whether the state is an event's copy (FromEvent).
//
// Besides the event-time guard, it refuses any write that says a merged row is not merged. A merge
// is final and every later event and read says merged, so such a write is from before the merge:
// an event's copy at the merge's own second (a redelivered unmerged close, a label applied just
// before the merge), or a read GitHub answered before it. None of its facts is the merged pull
// request's: its head is not the final head, and it judged nothing, so a merged row an older rule
// judged stays offered to the reconcile.
var upsertHeadQuery = `
	with written as (insert into pull_request_heads as stored (
		repo, number, head_sha, head_ref, base_ref, state, issue_key, attribution_source,
		title, url, event_at, checked_at, attribution_rule, merge_commit_sha, merged_at
	)
	values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $14, $15, $16)
	on conflict (repo, number) do update set
		(` + headLaidColumns + `) = (` + strings.Join(upsertHeadRules, ", ") + `),
		attribution_source = case when $13::boolean
			then excluded.attribution_source else stored.attribution_source end,
		title = excluded.title,
		url = excluded.url
	where ` + upsertHeadGuard + `
	returning 1)
	select exists (select from written)`

// upsertHeadRow writes the head. The caller makes a parked link read due separately.
//
// It answers whether the write applied: false where the event-time guard (headWriteApplies), or
// the refusal of a write that says a merged row is not merged (headWriteKeepsMerge), left the row
// exactly as it was, which are the ways this statement writes nothing and reports no error. Only
// an applied write can have moved the row's attribution, so that is what UpsertPullRequestHead
// tests before it appends an event.
//
// The merge commit and the merge time are written only for a merged row, and a write that
// carries neither keeps what the row holds: an envelope of the release before this one carries
// no merge time, and an edit of a merged pull request is a write too, so a write that carries
// none says nothing about the merge, which never changes once made. An open row stores neither:
// GitHub answers a merge_commit_sha for an open pull request too, its test merge (mergeCommitOf),
// which is no merge.
func upsertHeadRow(ctx context.Context, db Querier, head PullRequestHead) (bool, error) {
	mergeCommit, mergedAt := "", (*time.Time)(nil)
	if head.State == "merged" {
		mergeCommit, mergedAt = head.MergeCommitSHA, head.MergedAt
	}
	var applied bool
	err := db.QueryRow(ctx, upsertHeadQuery,
		head.Repo, head.Number, head.HeadSHA, head.HeadRef, head.BaseRef, head.State,
		head.IssueKey, head.AttributionSource, head.Title, head.URL, head.EventAt, head.CheckedAt,
		head.AttributionComplete, AttributionRuleVersion, mergeCommit, mergedAt, head.FromEvent,
	).Scan(&applied)
	if err != nil {
		return false, fmt.Errorf("%w: store the head of %s#%d: %w", ErrHeadNotStored, head.Repo, head.Number, err)
	}
	return applied, nil
}

// upsertHeadUnderCanonicalName writes head, which every caller has already keyed by the
// canonical name of its repository (refs.Renames.Canonical), and drops the row the same pull
// request is stored under as storedUnder when that is another name. A row keyed under a
// repository's old name can be read at all only under the canonical one — the App answers 404
// for the old name's installation, so nothing can refresh it and no issue is ever held to it
// (attributionHeld) — so one pull request keeps one row and one attribution.
//
// Where both rows exist, because the pull request arrived under both names, the canonical row
// wins and the old row goes: the write above lands on the canonical row and its own event-time
// rule decides which facts stand there (UpsertPullRequestHead keeps the newest event either has
// seen), and the old row's facts are dropped with it rather than merged, since they are the same
// pull request read at some earlier moment.
//
// The write comes before the delete, so a failure between them leaves two rows rather than
// none: the next pass is handed the old row's key again and re-keys it again, while losing the
// row would leave the pull request unknown until another event arrived.
func upsertHeadUnderCanonicalName(
	ctx context.Context, pool *store.Pool, broker *events.Broker, head PullRequestHead, storedUnder string,
) error {
	if err := UpsertPullRequestHead(ctx, pool, broker, head); err != nil {
		return err
	}
	if strings.EqualFold(storedUnder, head.Repo) {
		return nil
	}
	if _, err := pool.Exec(ctx, `
		delete from pull_request_heads where repo = $1 and number = $2
	`, storedUnder, head.Number); err != nil {
		return fmt.Errorf("drop the head of %s#%d, now %s#%d: %w", storedUnder, head.Number, head.Repo, head.Number, err)
	}
	return nil
}

// AttributedHead is one pull request Dispatch holds for an issue, as the results read names it
// among the heads a `before_merge` check compares its results with: the repository its row is
// stored under, the pull request's number, whether it is open, the commit its head is, and the
// two times Dispatch may have learned that head by. Repo is the row's own, as NewestHead.Repo is:
// the repository to read the head's check runs from, which for a pull request an issue links may
// be another than the issue's. CheckedAt is when Dispatch last read the pull request from GitHub
// and EventAt is the pull request's own update time as its newest webhook event carried it; each
// is nil where no writer has carried it. The reader shows the later of the two and names which it
// is (model.BasisLearnedReadAt, model.BasisLearnedUpdatedAt). LinkedRepo is the repository of a
// pull request the issue links in a repository it does not resolve to (linkedPullRequestTerms),
// under the canonical name those terms read, and "" for a pull request attributed to it: the
// reader names that repository beside the number, which alone would read as a pull request of
// the issue's own repository.
//
// MergedAt is when a merged pull request merged, as GitHub gave it (pull_request_heads.merged_at),
// and nil where Dispatch holds no time of its merge; AttributionRule is the rule that last judged
// the row (AttributionRuleVersion). The results read orders an issue's merged pull requests by the
// two (MergeTime): the newest is the one that merged last.
type AttributedHead struct {
	Repo    string
	Number  int
	HeadSHA string
	// Open is whether the pull request is open; a merged one's head is its final head.
	Open            bool
	CheckedAt       *time.Time
	EventAt         *time.Time
	LinkedRepo      string
	MergedAt        *time.Time
	AttributionRule int
	// NewestMerged is selected by SQL with newestMergeFirst, not a second Go ordering rule.
	NewestMerged bool
	// NewestMergedInRepo is NewestMerged among the rows of the row's own repository alone, the
	// repository's name compared without case: the same SQL merge order (newestMergeFirst), taken
	// in each repository apart, and not a second Go ordering rule. The results read of a check
	// that names the repository its CI runs in (`ci_repo`) reads it, so the merged pull request
	// that merged last there is told from the one that merged last in the whole issue.
	NewestMergedInRepo bool
}

// MergeTime is one merged pull request row as a read that orders merged pull requests by when
// each merged takes it: the row's repository and number, when it merged (nil where the row holds
// no time of its merge), and the rule that last judged the row (AttributionRuleVersion), which
// says whether a read of GitHub may still give it a time. An AttributedHead gives one (MergeTime).
type MergeTime struct {
	Repo            string
	Number          int
	MergedAt        *time.Time
	AttributionRule int
}

// MergeTime is head's row as a read orders merged pull requests by when each merged.
func (head AttributedHead) MergeTime() MergeTime {
	return MergeTime{Repo: head.Repo, Number: head.Number, MergedAt: head.MergedAt, AttributionRule: head.AttributionRule}
}

// The results path reads pull_request_heads in five places, each through one statement and one
// function that both of its callers call: headsAttributedQuery (Attributor.HeadsAttributedTo),
// headStoredAtQuery (HeadStoredAt), baseBranchMergedForQuery (BaseBranchMergedFor),
// baseBranchMergedInQuery (Attributor.BaseBranchMergedIn) and newestPullRequestHeadQuery
// (NewestPullRequestHead). Each function takes the answers GitHub gave the caller's own request
// (HeadAnswers). A writer's read passes none, and its statement reads the table; a read-only
// caller's read passes what its read-throughs learned and stored nowhere, and its statement reads
// the stored rows with those answers laid on (answeredHeadsRelation), as the rows would stand had
// a writer's read stored each answer when it learned it. The statement after the WITH list is one
// text, so a change to it reaches both callers, and no copy of a read in Go answers for either.
// The two that read the issue's linked pull requests read them through linkedPullRequestTerms
// over their Attributor's rename pairs in both forms, so a read-only caller's read names a linked
// repository under the canonical name a writer's read names it under.

// headsStatement is one of those reads whole, in its two forms: writer, over the stored rows, and
// answered, over the stored rows with one request's answers laid on.
type headsStatement struct {
	writer, answered string
}

// newHeadsStatement makes both forms of the read whose text after the WITH list is statement:
// `with recursive`, then terms, which is linkedPullRequestTerms over an Attributor's rename pairs
// for a statement that reads linked_pulls and "" for one that does not, then the relation
// pull_request_heads (storedHeadsRelation, or answeredHeadsRelation), then statement. args is how
// many parameters statement takes, and the answers' parameters are numbered after them. keeps is
// answeredHeadsRelation's: "" for a read that lays every answer of its request.
func newHeadsStatement(terms, statement string, args int, keeps string) headsStatement {
	with := "with recursive "
	if terms != "" {
		with += terms + ",\n\t"
	}
	return headsStatement{
		writer:   with + storedHeadsRelation + "\n" + statement,
		answered: with + answeredHeadsRelation(args+1, keeps) + "\n" + statement,
	}
}

// query is the form of the read to run with answers, and its arguments, args first: the writer's
// form where answers holds none, which is every writer's read, and else the answered form, with
// the answers' arrays after args.
func (s headsStatement) query(answers HeadAnswers, args ...any) (string, []any) {
	if answers.empty() {
		return s.writer, args
	}
	return s.answered, append(args, answers.args()...)
}

// storedHeadsRelation is the relation a writer's read of the results path reads its heads from:
// the table alone, named with its schema since the relation takes its name. `not materialized`
// inlines it at each reference, so the statement's own predicates reach the table's indexes as
// they would were the table read by name.
const storedHeadsRelation = `pull_request_heads (repo, number, ` + headLaidColumns + `) as not materialized (
		select repo, number, ` + headLaidColumns + ` from public.pull_request_heads)`

// answeredHeadsRelation is the relation a read-only caller's read of the results path reads its
// heads from: the stored rows with each answer of its request laid on (HeadAnswers), the arrays of
// HeadAnswers.args its parameters, numbered from first. keeps is "" where the read lays every
// answer, and else the SQL, over one answer named `answer` (its repo, number, head_sha and
// renamed_from), that names the answers of the pull requests the read lays (headStoredAtAnswers):
// a pull request one of whose answers it names is laid with all of its answers, and the answers of
// every other pull request are left out, as though the request had not read them. Its terms:
//
//   - answers is the arrays, one row: every other term reads them from it, so the statement names
//     each parameter once, and a plan made for the parameters' values holds one copy of each.
//   - answered_heads is the answers, one row an answer, numbered in the order the request read
//     them (place, the answer's place in the arrays), each numbered among its pull request's
//     answers in that order (step), with the place of its pull request's next answer (next_place,
//     0 for the last), over the answers alone. It reads only the arrays that name the pull request
//     and the name the read was asked under, so its rows stay narrow.
//   - kept_pulls, where keeps is given, is the pull requests the read lays, listed once.
//   - answer_places is next_place by place, one array made once, so each step of laid_heads
//     reaches its pull request's next answer by its place in the arrays and never scans
//     answered_heads again: a step that joined answered_heads would scan it once a step, and the
//     laying's time would grow with the square of the answers of one pull request.
//   - laid_heads lays each kept pull request's answers on its stored row in turn, by upsertHeadRow's
//     own rules: the row stored for the pull request under the canonical name its answers carry,
//     read once by its key, and then, with no row stored, the answer as the insert writes it, and
//     with a row, headLaidRules where the writer's guard holds (headWriteApplies and
//     headWriteKeepsMerge) and the row as it stands where it does not, each column in one
//     expression, so a step is one row made from the row before it. So two answers of one request
//     for one pull request give what the upsert gives when it stores both in turn. The guard and the
//     rule for a read of the row's own second (headReadConflict) compare heads and states, which a
//     step carries by place, so each row also carries head_code and state_code, the codes of its
//     head and its state (HeadAnswers.Add): the stored row's from its own head, looked up once
//     among the answers' heads, 0 where no answer names it, and from its state (storedStateCode).
//     Each row names the place of the answer it lays next
//     (next_place, 0 after the last). The rules carry each text column over and never read it, so
//     a row holds in each text column the place of the answer whose value it is, or 0 for the
//     stored row's (carried along beside it, as stored_head_sha and the like), and a step reads
//     from the arrays only the columns the rules read, each by its place. PostgreSQL finds an
//     element by its place at once only in an array of one-size elements that holds no null: in a
//     text array, or in any array that holds a null, it walks every element before it, and a step
//     that did so would make a long laying's time grow with the square of its answers. So the
//     arrays a step reads hold no null. An answer may carry no event time (headRow takes it from
//     pullRequestPayload.UpdatedAt, nil where GitHub's answer has no updated_at) and no read time
//     (ReadCommitPulls stamps none where the attribution was incomplete): event_at and checked_at
//     hold the zero time there, and has_event_at and has_checked_at, false there, give the step
//     back its null (answerArray.present). On the one path that makes answers today complete is
//     false exactly where checked_at is null, but the statement does not rely on that. Plan D33's
//     measure of the five reads, at 2,000 and 8,000 answers of one pull request: 9 to 14 ms and 35
//     to 59 ms with every tenth answer incomplete and every twentieth with no event time, 9 to 21
//     and 35 to 62 with one incomplete answer, and 9 to 14 and 38 to 66 with none. With
//     checked_at's null in the array, one incomplete answer took 83 to 117 ms at 8,000.
//   - pull_request_heads is two arms of a `union all`, the stored rows and each pull request's last
//     laid row, its text columns read at their places, less the stored rows an answer lands on or
//     drops. An answer of a read asked under a name its repository was renamed away from drops the
//     row kept under that name, as the store does (upsertHeadUnderCanonicalName). The arms carry no
//     predicate of their own, since PostgreSQL keeps a `union all` arm that has one as a subquery
//     that a join cannot drive by an index (a linked read then scanned the whole table, 95 ms on
//     60,000 rows): with none, the stored arm takes the statement's predicates, its joins' among
//     them, to the table's indexes. The rows an answer replaces are left out by a filter over both
//     arms, which the laid arm passes, `not in` the keys of the kept pull requests, each once, and
//     the names their reads were asked under: a list PostgreSQL hashes once and which holds no null.
func answeredHeadsRelation(first int, keeps string) string {
	parameters := make([]string, len(answerArrays))
	arrayOf := make(map[string]answerArray, len(answerArrays))
	for index, array := range answerArrays {
		parameters[index] = fmt.Sprintf("$%d::%s[] as %s", first+index, array.kind, array.name)
		arrayOf[array.name] = array
	}
	// Each of headLaidColumns as laid_heads' first row of a pull request holds it (started), as
	// the answer a step lays gives it (excluded), as the step lays it (laying), and as the last
	// laid row gives it to the read (laid): a text column by place, beside the stored row's value
	// (stored, carried), and every other by value.
	columns := strings.Split(headLaidColumns, ", ")
	rules, guard := headLaidRules("excluded.complete", "excluded.has_merge_commit", "", headComparisons{
		headColumn: "head_code", stateColumn: "state_code", merged: strconv.Itoa(int(headStateCode("merged"))),
	})
	applies := "(" + guard + ")"
	// lay is one column of a step's row: the answer's where no row is stored, rule where the guard
	// holds, and the row's as it stands where it does not.
	lay := func(column, rule string) string {
		return fmt.Sprintf("case when not stored.found then excluded.%s when %s then %s else stored.%s end",
			column, applies, rule, column)
	}
	started := make([]string, len(columns))
	excluded := make([]string, len(columns), len(columns)+4)
	laying := make([]string, len(columns))
	laid := make([]string, len(columns))
	var storedNames, stored, carried []string
	for index, column := range columns {
		laying[index] = lay(column, rules[index])
		if arrayOf[column].kind == "text" {
			started[index] = "0::bigint"
			excluded[index] = "stored.next_place as " + column
			laid[index] = fmt.Sprintf("case laid.%s when 0 then laid.stored_%s else %s end",
				column, column, arrayOf[column].at("laid."+column))
			storedNames = append(storedNames, "stored_"+column)
			stored = append(stored, "stored."+column)
			carried = append(carried, "stored.stored_"+column)
			continue
		}
		started[index] = "stored." + column
		excluded[index] = arrayOf[column].at("stored.next_place") + " as " + column
		laid[index] = "laid." + column
	}
	excluded = append(excluded, arrayOf["complete"].at("stored.next_place")+" as complete",
		arrayOf["has_merge_commit"].at("stored.next_place")+" as has_merge_commit",
		arrayOf["head_code"].at("stored.next_place")+" as head_code",
		arrayOf["state_code"].at("stored.next_place")+" as state_code")
	startedCodes := "coalesce((select code.head_code from unnest(" + arrayOf["head_sha"].sql() + ", " +
		arrayOf["head_code"].sql() + ") as code (head_sha, head_code) where code.head_sha = stored.head_sha limit 1), 0), " +
		storedStateCode("stored.state")
	// A code is laid by its column's rule, which for a read is the write's own value.
	if rules[slices.Index(columns, "head_sha")] != "excluded.head_sha" || rules[slices.Index(columns, "state")] != "excluded.state" {
		panic("answeredHeadsRelation: a read's head or state rule is no longer the write's own value, so head_code and state_code no longer follow it")
	}
	layingCodes := lay("head_code", "excluded.head_code") + ", " + lay("state_code", "excluded.state_code")
	// unnest is the answers as rows, with only the columns names lists, and their places.
	unnest := func(names ...string) string {
		arrays := make([]string, len(names))
		for index, column := range names {
			arrays[index] = arrayOf[column].sql()
		}
		return `unnest(` + strings.Join(arrays, ", ") + `) with ordinality as answer (` +
			strings.Join(names, ", ") + `, place)`
	}
	// kept is whether an answer's pull request is one the read lays, and keptPulls, where keeps
	// names some, the term that lists them, once for the statement.
	kept, keptPulls := "true", ""
	if keeps != "" {
		kept = "(answer.repo, answer.number) in (select pull.repo, pull.number from kept_pulls pull)"
		keptPulls = `kept_pulls as materialized (
		select distinct answer.repo, answer.number from ` + unnest("repo", "number", "head_sha", "renamed_from") + `
		where ` + keeps + `
	),
	`
	}
	return `answers as materialized (
		select ` + strings.Join(parameters, ", ") + `
	),
	answered_heads as (
		select answer.*,
			row_number() over pull as step,
			lead(answer.place, 1, 0::bigint) over pull as next_place
		from ` + unnest("repo", "number", "renamed_from") + `
		window pull as (partition by answer.repo, answer.number order by answer.place)
	),
	` + keptPulls + `answer_places as materialized (
		select array_agg(answer.next_place order by answer.place) as next_places from answered_heads answer
	),
	laid_heads (repo, number, next_place, found, head_code, state_code, ` + headLaidColumns + `, ` + strings.Join(storedNames, ", ") + `) as (
		select answer.repo, answer.number, answer.place, stored.repo is not null, ` + startedCodes + `,
			` + strings.Join(started, ", ") + `,
			` + strings.Join(stored, ", ") + `
		from answered_heads answer
		left join public.pull_request_heads stored on stored.repo = answer.repo and stored.number = answer.number
		where answer.step = 1 and ` + kept + `
		union all
		select stored.repo, stored.number, (select places.next_places from answer_places places)[stored.next_place],
			true, ` + layingCodes + `,
			` + strings.Join(laying, ",\n\t\t\t") + `,
			` + strings.Join(carried, ", ") + `
		from laid_heads stored
		cross join lateral (select ` + strings.Join(excluded, ", ") + `) excluded
		where stored.next_place <> 0
	),
	pull_request_heads (repo, number, ` + headLaidColumns + `) as not materialized (
		select repo, number, ` + headLaidColumns + ` from (
			select repo, number, ` + headLaidColumns + `, false as laid from public.pull_request_heads
			union all
			select laid.repo, laid.number, ` + strings.Join(laid, ", ") + `, true from laid_heads laid
			where laid.next_place = 0
		) heads
		where heads.laid or (heads.repo, heads.number) not in (
			select answer.repo, answer.number from answered_heads answer where answer.step = 1 and ` + kept + `
			union all
			select answer.renamed_from, answer.number from answered_heads answer
			where answer.renamed_from is not null and ` + kept + `)
	)`
}

// HeadAnswers is the pull request heads one read-only results read's read-throughs learned from
// GitHub and stored nowhere (ReadCommitPulls), as that request's reads of the results path take
// them: column by column, the parameters of answeredHeadsRelation, in the order the request read
// them, and the merges among them, each of whose merge commits is on its base branch by the yes a
// writer's store of it would have written (mergeLearnedOnBranch). The request's reader makes one
// and drops it with the request, so no answer reaches another request. Its zero value holds no
// answer, which is what a writer's read passes, and every read over it answers as a writer's read
// of the stored rows does.
type HeadAnswers struct {
	columns answerColumns
	merges  []PullRequestHead
	// runs is each pull request's heldRun (Add).
	runs map[pullRequestKey]heldRun
	// headCodes is the code of each head the answers name, 1 for the first named (Add).
	headCodes map[string]int32
}

// pullRequestKey is one pull request as pull_request_heads keys its row: the repository, as
// written, and the number.
type pullRequestKey struct {
	repo   string
	number int
}

// heldRun is the last answer HeadAnswers holds for one pull request, by its place in the columns,
// and how many answers the run of equal answers it ends holds, one to three (HeadAnswers.Add).
type heldRun struct {
	place, held int
}

// answerColumns is the answers column by column, in the order the request read them, as
// answeredHeadsRelation unnests them: the head's own columns, as the row its answer would write
// (ReadCommitPulls), and, as renamed_from, the name the read was asked under where the store would
// drop the row kept under it (CommitPulls.storedUnder), else null. eventAt and checkedAt are
// times an answer may carry none of, each held as moments, so that their arrays hold no null
// (answerArray.present).
type answerColumns struct {
	repo, headSHA, baseRef, state, headRef, mergeCommit []string
	number, attributionRule, headCode, stateCode        []int32
	issueKey, renamedFrom                               []*string
	complete, hasMerge                                  []bool
	eventAt, checkedAt, mergedAt                        moments
}

// answerArray is one array HeadAnswers.args answers: its name, which answeredHeadsRelation gives
// the parameter, the type of its elements, and, for an array of times an answer may carry none of,
// present, the name of the boolean array that is false for each answer that carries none.
// HeadAnswers.args passes the times and the present of each moments as such a pair: event_at with
// has_event_at, and checked_at with has_checked_at. The times array holds no null, so a step of
// answeredHeadsRelation finds its element at once by its place, and the step reads the null back
// from present (at).
type answerArray struct {
	name, kind, present string
}

// answerArrays is each array HeadAnswers.args answers, in its order.
var answerArrays = [...]answerArray{
	{"repo", "text", ""}, {"number", "integer", ""}, {"head_sha", "text", ""}, {"base_ref", "text", ""},
	{"state", "text", ""}, {"issue_key", "text", ""}, {"complete", "boolean", ""},
	{"event_at", "timestamptz", "has_event_at"}, {"checked_at", "timestamptz", "has_checked_at"},
	{"renamed_from", "text", ""}, {"has_event_at", "boolean", ""}, {"has_checked_at", "boolean", ""},
	{"head_ref", "text", ""}, {"merge_commit_sha", "text", ""},
	{"merged_at", "timestamptz", "has_merged_at"}, {"has_merged_at", "boolean", ""},
	{"attribution_rule", "integer", ""}, {"has_merge_commit", "boolean", ""},
	{"head_code", "integer", ""}, {"state_code", "integer", ""},
}

// headStates is each state a head row stores, its code its place plus one: the state codes
// answeredHeadsRelation compares states by (state_code), as HeadAnswers.Add codes an answer's
// state and storedStateCode a stored row's.
var headStates = [...]string{"open", "closed", "merged"}

// headStateCode is state's code (headStates), 0 for a state it does not name.
func headStateCode(state string) int32 {
	return int32(slices.Index(headStates[:], state) + 1)
}

// storedStateCode is the SQL of headStateCode over the state column, 0 for a state headStates does
// not name, a missing row's null included.
func storedStateCode(column string) string {
	code := "case " + column
	for index, state := range headStates {
		code += fmt.Sprintf(" when '%s' then %d", state, index+1)
	}
	return code + " else 0 end"
}

// sql is the array as answeredHeadsRelation's terms read it: from the one row of its answers
// term.
func (a answerArray) sql() string {
	return "(select answers." + a.name + " from answers)"
}

// at is the SQL of the array's element at place: the element, or null where the array names a
// present array and that array is false at place.
func (a answerArray) at(place string) string {
	element := a.sql() + "[" + place + "]"
	if a.present == "" {
		return element
	}
	return "case when " + answerArray{name: a.present}.sql() + "[" + place + "] then " + element + " end"
}

// Add lays pulls, the answer of one read-through of the request, after the answers the request
// read before it: each head GitHub named, in the order it named them, as the row StoreCommitPulls
// would write. A read that failed part-way is passed the part it attributed, which a writer's read
// stores all the same (ReadThroughCommitPulls).
//
// A head equal in every column but checked_at to the last answer held for its pull request
// (answerColumns.equalsButCheckedAt) repeats it. A writer's upserts of such a run leave the row's
// read time as the run's last answer leaves it, and its rule as AttributionRuleVersion where any
// answer of the run carried a read time (headLaidRules). The event-time guard and the refusal of
// an un-merge let each answer through, or refuse each, as they let the first; the first may meet a
// row of its own second that it disagrees with, which leaves the row unread (headReadConflict);
// every answer after it meets the first's own facts, so it disagrees with nothing, and its read
// time is its own. So the run is held as at most three answers: the first; then one answer whose
// read time each later repeat replaces, so it carries the last repeat's; and a third only where
// that second answer carries a read time and a repeat carries none, so the read time that raised
// the rule is not lost, after which each repeat replaces the third's. A run of equal answers,
// which every result commit behind one pull request's head makes, is so laid on as at most three,
// and the cost of laying a request's answers grows with its distinct answers alone (plan D33). The
// merge of each head is kept all the same, as a writer's store of it writes its branch answer.
// Each answer carries the code of its head, one code for each head the request's answers name, and
// of its state (headStateCode), which answeredHeadsRelation compares where a step carries the head
// and the state by place.
func (a *HeadAnswers) Add(pulls CommitPulls) {
	c := &a.columns
	for _, head := range pulls.Heads {
		if head.State != "merged" {
			head.MergeCommitSHA, head.MergedAt = "", nil
		}
		if head.seedsBranch() && !pulls.stamped {
			a.merges = append(a.merges, head)
		}
		var renamedFrom *string
		if !strings.EqualFold(pulls.storedUnder, head.Repo) {
			under := pulls.storedUnder
			renamedFrom = &under
		}
		pull := pullRequestKey{repo: head.Repo, number: head.Number}
		run, known := a.runs[pull]
		held := 1
		if known && c.equalsButCheckedAt(run.place, head, renamedFrom) {
			appends := run.held == 1 || (run.held == 2 && c.checkedAt.present[run.place] && head.CheckedAt == nil)
			if !appends {
				c.checkedAt.set(run.place, head.CheckedAt)
				continue
			}
			held = run.held + 1
		}
		if a.runs == nil {
			a.runs, a.headCodes = map[pullRequestKey]heldRun{}, map[string]int32{}
		}
		a.runs[pull] = heldRun{place: len(c.repo), held: held}
		headCode, coded := a.headCodes[head.HeadSHA]
		if !coded {
			headCode = int32(len(a.headCodes) + 1)
			a.headCodes[head.HeadSHA] = headCode
		}
		c.repo = append(c.repo, head.Repo)
		c.number = append(c.number, int32(head.Number))
		c.headSHA = append(c.headSHA, head.HeadSHA)
		c.baseRef = append(c.baseRef, head.BaseRef)
		c.state = append(c.state, head.State)
		c.issueKey = append(c.issueKey, head.IssueKey)
		c.complete = append(c.complete, head.AttributionComplete)
		c.eventAt.add(head.EventAt)
		c.checkedAt.add(head.CheckedAt)
		c.headRef = append(c.headRef, head.HeadRef)
		c.mergeCommit = append(c.mergeCommit, head.MergeCommitSHA)
		c.mergedAt.add(head.MergedAt)
		c.attributionRule = append(c.attributionRule, int32(AttributionRuleVersion))
		c.hasMerge = append(c.hasMerge, head.MergeCommitSHA != "")
		c.renamedFrom = append(c.renamedFrom, renamedFrom)
		c.headCode = append(c.headCode, headCode)
		c.stateCode = append(c.stateCode, headStateCode(head.State))
	}
}

// equalsButCheckedAt is whether the answer at place of c equals head, of a read asked under
// renamedFrom, in every column answeredHeadsRelation reads but checked_at: the commit, the base
// branch, the state, the issue, whether the attribution was complete, the event time and
// renamed_from. The pull request itself, repo and number, is the caller's to match.
func (c *answerColumns) equalsButCheckedAt(place int, head PullRequestHead, renamedFrom *string) bool {
	return c.headSHA[place] == head.HeadSHA && c.baseRef[place] == head.BaseRef && c.state[place] == head.State &&
		c.headRef[place] == head.HeadRef && c.mergeCommit[place] == head.MergeCommitSHA &&
		sameText(c.issueKey[place], head.IssueKey) && c.complete[place] == head.AttributionComplete &&
		sameMoment(c.mergedAt.at(place), head.MergedAt) &&
		sameMoment(c.eventAt.at(place), head.EventAt) && sameText(c.renamedFrom[place], renamedFrom)
}

// sameText is whether two nullable text columns hold one value, null equal to null.
func sameText(left, right *string) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	return *left == *right
}

// sameMoment is whether two nullable times are one moment, null equal to null.
func sameMoment(left, right *time.Time) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	return left.Equal(*right)
}

// moments is one column of times an answer may carry none of, as answeredHeadsRelation reads it:
// times, each answer's time, and present, whether the answer carries one. Where it carries none,
// times holds the zero time and present false, so times holds no null (answerArray.present).
type moments struct {
	times   []time.Time
	present []bool
}

// add appends moment, the time of one answer, nil where the answer carries none.
func (m *moments) add(moment *time.Time) {
	var held time.Time
	if moment != nil {
		held = *moment
	}
	m.times, m.present = append(m.times, held), append(m.present, moment != nil)
}

// set makes moment the time of the answer at place, nil where the answer carries none.
func (m *moments) set(place int, moment *time.Time) {
	m.times[place], m.present[place] = time.Time{}, moment != nil
	if moment != nil {
		m.times[place] = *moment
	}
}

// at is the time of the answer at place, and nil where it carries none.
func (m *moments) at(place int) *time.Time {
	if !m.present[place] {
		return nil
	}
	return &m.times[place]
}

// empty is whether a holds no answer.
func (a HeadAnswers) empty() bool {
	return len(a.columns.repo) == 0
}

// args is the columns in answerArrays' order, as answeredHeadsRelation numbers its
// parameters.
func (a HeadAnswers) args() []any {
	c := a.columns
	return []any{
		c.repo, c.number, c.headSHA, c.baseRef, c.state, c.issueKey, c.complete, c.eventAt.times, c.checkedAt.times,
		c.renamedFrom, c.eventAt.present, c.checkedAt.present,
		c.headRef, c.mergeCommit, c.mergedAt.times, c.mergedAt.present, c.attributionRule, c.hasMerge,
		c.headCode, c.stateCode,
	}
}

// headsAttributedQuery is HeadsAttributedTo's statement after its WITH list, its two arms
// HeadAttributedTo's: the attributed rows and the linked ones, the linked ones naming their
// repository. `distinct on` the four columns other than linked_repo drops a row both arms read,
// which a stale attribution can make — one judged while the issue resolved to the pull request's
// repository — and `linked_repo desc` keeps the linked arm's copy: the row is of a repository the
// issue does not resolve to, which is what the name says.
var headsAttributedQuery = `
	select repo, number, head_sha, is_open, checked_at, event_at, linked_repo, merged_at, attribution_rule,
		(not is_open and row_number() over (partition by is_open order by ` + newestMergeFirst + `) = 1) as newest_merged,
		(not is_open and row_number() over (partition by is_open, lower(repo) order by ` + newestMergeFirst + `) = 1)
			as newest_merged_in_repo from (
		select distinct on (number, head_sha, checked_at, event_at)
			repo, number, head_sha, is_open, checked_at, event_at, linked_repo, merged_at, attribution_rule
		from (
			select repo, number, head_sha, state = 'open' as is_open, checked_at, event_at, '' as linked_repo,
				merged_at, attribution_rule
			from pull_request_heads
			where issue_key = $1 and state in ('open', 'merged')
			union all
			select h.repo, h.number, h.head_sha, h.state = 'open', h.checked_at, h.event_at, l.repo,
				h.merged_at, h.attribution_rule
			from linked_pulls l
			` + linkedHeadJoin + `
			where h.state in ('open', 'merged')
		) arms
		order by number, head_sha, checked_at, event_at, linked_repo desc
	) heads
	order by greatest(checked_at, event_at) desc nulls last, number desc`

// headsAttributedRead is headsAttributedQuery whole, for both callers, its linked pull requests
// read over renames (linkedPullRequestTerms). NewAttributor builds it once from its rename pairs.
func headsAttributedRead(renames refs.Renames) headsStatement {
	return newHeadsStatement(linkedPullRequestTerms(renames), headsAttributedQuery, 1, "")
}

// HeadsAttributedTo is every open or merged pull request that is issueKey's — attributed to it,
// or linked from it in a repository it does not resolve to (linkedPullRequestTerms) — newest
// learned first: the whole list HeadAttributedTo answers one commit of, which the results read
// names as what a `before_merge` check's results are compared with (R3). The two reads keep one
// rule, so a commit HeadAttributedTo answers yes for is a commit this list holds.
//
// The order is by the later of the two times either way, with a row carrying neither last and
// the pull request's own number breaking a tie, so the list does not turn on whichever row the
// planner returned first. A reader taking the first head takes the one Dispatch learned last.
//
// The attributed rows are read through pull_request_heads_issue_head's leading column, as
// MergeOfIssue's are: the rows one issue's key holds are the handful of pull requests
// attributed to that issue. The linked rows are read through pull_request_heads_repo_head's
// leading column, one repository's rows for each linked pull request.
//
// answers is what the caller's own request learned from GitHub and stored nowhere (HeadAnswers): a
// writer's read passes none and reads the stored rows, and a read-only caller's read passes its
// own and reads the stored rows with them laid on.
func (a *Attributor) HeadsAttributedTo(ctx context.Context, q refs.Queryer, issueKey string, answers HeadAnswers) ([]AttributedHead, error) {
	query, args := a.headsRead.query(answers, issueKey)
	rows, err := q.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("read the pull request heads of %s: %w", issueKey, err)
	}
	defer rows.Close()
	var heads []AttributedHead
	for rows.Next() {
		var head AttributedHead
		if err := rows.Scan(&head.Repo, &head.Number, &head.HeadSHA, &head.Open, &head.CheckedAt, &head.EventAt,
			&head.LinkedRepo, &head.MergedAt, &head.AttributionRule, &head.NewestMerged, &head.NewestMergedInRepo); err != nil {
			return nil, fmt.Errorf("read the pull request heads of %s: %w", issueKey, err)
		}
		heads = append(heads, head)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read the pull request heads of %s: %w", issueKey, err)
	}
	return heads, nil
}

// NewestHead is the one pull request head the results read derives a check CI proves at: the
// repository the row is stored under, the pull request's number and its head commit.
type NewestHead struct {
	Repo    string
	Number  int
	HeadSHA string
}

// NewestPullRequestHead is the head of the open pull request of the highest number attributed
// to issueKey, or, where none is open, the final head of its merged pull request that merged
// last, and false where Dispatch holds neither. GitHub's numbers rise, so the highest is the
// newest open one; a merge's time is when GitHub merged it (merged_at), and among merged pull
// requests a row holding no time comes after every row that holds one, the higher number first
// between two of one time or of none. A read that must not take the newest of rows it cannot
// order asks first whether each holds a time (api's fillMergeTimes). Both are heads
// HeadsAttributedTo lists, so a result at the commit answered here stands at one of the heads a
// `before_merge` check compares its results with. A closed-unmerged pull request is no head. The
// repository is the row's own, which is the one to read the head's check runs from
// (api/results_ci.go).
//
// The read uses pull_request_heads_issue_head's leading column, as HeadsAttributedTo's does, and
// takes the caller's request's answers as HeadsAttributedTo takes them.
func NewestPullRequestHead(ctx context.Context, q refs.Queryer, issueKey string, answers HeadAnswers) (NewestHead, bool, error) {
	query, args := newestPullRequestHeadRead.query(answers, issueKey)
	var head NewestHead
	err := q.QueryRow(ctx, query, args...).Scan(&head.Repo, &head.Number, &head.HeadSHA)
	if errors.Is(err, pgx.ErrNoRows) {
		return NewestHead{}, false, nil
	}
	if err != nil {
		return NewestHead{}, false, fmt.Errorf("read the newest pull request head of %s: %w", issueKey, err)
	}
	return head, true, nil
}

// newestPullRequestHeadQuery is NewestPullRequestHead's statement after its WITH list.
var newestPullRequestHeadQuery = `
	select repo, number, head_sha from pull_request_heads
	where issue_key = $1 and state in ('open', 'merged')
	order by state = 'open' desc, ` + newestMergeFirst + `
	limit 1`

// newestPullRequestHeadRead is newestPullRequestHeadQuery whole, for both callers.
var newestPullRequestHeadRead = newHeadsStatement("", newestPullRequestHeadQuery, 1, "")

// HeadStoredAt reports whether sha is the head of an open or merged pull request stored for
// repoFull, whatever issue it is attributed to: whether Dispatch holds a pull request at that
// commit, a row the pull request's own events keep current and the reconcile reads whenever a
// write leaves it unread. It is a weaker question than HeadAttributedTo's and it is asked for
// another purpose — the results read asks it before it reads GitHub for a commit, since a read
// from there repairs nothing about a commit such a row already heads
// (api/results_comparison.go, comparisonReader.readThroughHead).
//
// A closed-unmerged row is counted for nothing, as HeadAttributedTo counts it for nothing: it
// is no basis a result stands at, the reconcile keeps no such row in its passes
// (ListStalePullRequestHeads takes the open and the merged), and a pull request closed at a
// commit does not stop another being opened from the same head. Counting one would leave every
// result at that commit standing at no basis for good.
//
// repoFull is the canonical name of the repository (refs.Renames.Canonical), compared without
// case, as every other comparison of a repository here is: a row written from a `pull_request`
// envelope carries GitHub's own spelling of the repository (`Acme/Widgets`), while the results
// read is passed the lowercased spelling an issue's own repository and a project's default
// repository are stored under (refs.ExternalRepo), so an exact comparison would answer "no row"
// for a repository whose owner writes their name with capitals. The read is one index lookup on
// pull_request_heads_repo_head (migration 20261105112616), which is built on
// `(lower(repo), head_sha)` for that reason: pull_request_heads_issue_head is partial on
// `issue_key is not null` and keyed on the issue, so it serves no lookup by repository and head
// commit.
//
// answers is the caller's request's, as HeadsAttributedTo takes them: a head an earlier
// read-through of a read-only caller's request learned holds that read off GitHub, as the row a
// writer's read-through stored holds the writer's off. Of them it lays only the answers of the
// pull requests that can change its answer (headStoredAtAnswers), so a learn that reads many
// commits through lays each commit's few pull requests and not every head learned before it. Each
// call still unnests, sorts and aggregates every answer of the request to pick those
// (answered_heads and answer_places in answeredHeadsRelation), so one learn of N commits costs N
// times the request's answers.
func HeadStoredAt(ctx context.Context, q refs.Queryer, repoFull, sha string, answers HeadAnswers) (bool, error) {
	query, args := headStoredAtRead.query(answers, repoFull, sha)
	var found bool
	if err := q.QueryRow(ctx, query, args...).Scan(&found); err != nil {
		return false, fmt.Errorf("read the stored pull request heads of %s at %s: %w", repoFull, sha, err)
	}
	return found, nil
}

// headStoredAtQuery is HeadStoredAt's statement after its WITH list.
var headStoredAtQuery = `
	select exists (
		select 1 from pull_request_heads
		where lower(repo) = lower($1) and head_sha = $2 and state in ('open', 'merged')
	)`

// headStoredAtRead is headStoredAtQuery whole, for both callers.
var headStoredAtRead = newHeadsStatement("", headStoredAtQuery, 2, headStoredAtAnswers)

// headStoredAtAnswers is the answers HeadStoredAt lays (answeredHeadsRelation's keeps), over one
// answer named `answer`, $1 the repository and $2 the commit: those of each pull request of the
// repository that an answer names at the commit, or whose row stored under the canonical name its
// answer carries, or under the name its read was asked under (renamed_from), heads the commit.
// Only these can change the answer: an answer can move a stored row's head off the commit, close
// it, or drop the row kept under the name its read was asked under, and a pull request none of
// whose rows or answers heads the commit lays no row that heads it. The stored rows at the commit
// are one lookup on pull_request_heads_repo_head, which PostgreSQL hashes once for the statement.
const headStoredAtAnswers = `lower(answer.repo) = lower($1) and answer.head_sha = $2
	or (answer.repo, answer.number) in (` + headsStoredAtCommit + `)
	or (answer.renamed_from, answer.number) in (` + headsStoredAtCommit + `)`

// headsStoredAtCommit is the key of each row stored for repository $1, compared without case, whose
// head is commit $2.
const headsStoredAtCommit = `select repo, number from public.pull_request_heads where lower(repo) = lower($1) and head_sha = $2`

// PullRequestHeadBatch is how many rows the reconcile reads in one pass.
const PullRequestHeadBatch = 200

// ListStalePullRequestHeads is at most limit rows for the reconcile to read: every open or merged
// row no read has reached since its last write, whatever its issue, and every open or merged row
// a rule older than this build's judged (AttributionRuleVersion).
//
// A row a read has stamped is read again only when a write leaves it unread (UpsertPullRequestHead
// lists them) or a raised rule offers it, never on a timer. GitHub's `pull_request` events carry
// each change GitHub makes to an open pull request — a push is `synchronize`, a close or a merge
// `closed`, a reopen `reopened`, a new base branch `edited`, and a rename of its head branch
// closes it — and the intake writes the row from each (recordPullRequestHead). A delivery the
// listener failed is sent again by the redelivery sweep (redeliver) for as long as GitHub keeps
// it, 72 hours, and the intake's durable keeps what reached the stream while no process consumed
// it.
//
// This list is the one statement of the pass's limits; every other passage cites it. Each of these
// reaches an open pull request's row only at the pull request's next event or its merge:
//
//   - a close or a merge whose delivery was lost and that no branch push carries
//     (LeaveClosedHeadsUnread): a close that keeps its head branch, a merge whose base-branch
//     push names no number in its head commit's subject (a rebase merge, or every pull request
//     but the last of a batch one push lands), and one whose push was lost too. Each leaves the
//     row open and its issue's checks held back;
//   - a delivery GitHub stopped keeping (72 hours), an envelope that aged out of the stream (72
//     hours) before Dispatch consumed it, and a head write Postgres refused on every one of its
//     headWriteMaxDeliveries deliveries (an outage of Postgres longer than about five minutes);
//   - an issue's move to another repository, a link to a GitHub issue the pull request's body
//     cites, and an issue created after the pull request named its key;
//   - a refresh whose read of the commit messages failed: it stamps the row, so the commit
//     messages wait for the next event;
//   - a process that stops between an issue write's commit and its link mark, and a read whose
//     attribution was made before a link committed and whose write lands after the mark;
//   - GitHub's own retarget of a pull request whose base branch was deleted after its merge or
//     renamed, which GitHub's documentation does not say sends `edited`;
//   - a read in the row's own second that says closed over an open row, as a refresh answered
//     between a close and a reopen of one second does: it stores the row closed, and no pass reads
//     a closed row, so the row stays out of its issue's checks (headReadConflict).
//
// A lost `synchronize` heals in part: a result recorded at the new head reads GitHub through,
// since no stored row heads that commit (HeadStoredAt). A read in the row's own second that
// differs from an open row it leaves open, or from a closed row, leaves it unread, and the row is
// read until a read agrees with it or closes it: twice more where the stale read moved the head,
// once where it reopened a closed row. The pass
// reads at most limit rows, in the order of their repository and number, so a burst of unread rows
// larger than that, as the migration that left every open row unread makes, is read over several
// passes.
//
// A merged row is revisited by nothing but this pass: a merged row is written once more at
// most, by an envelope or a read-through, and a recorded result reads through only for a commit
// no head Dispatch knows. So a merged row whose last write did not decide its issue stays as that
// write left it: a merge delivered by a `pull_request` envelope naming no head repository, or
// carrying a body the listener cut, is one such row (recordPullRequestHead attributes nothing
// from either), and so is every pull request merged under an older attribution rule — a title
// naming another repository's issue first was the whole of INFRA-1240. Such a row credited to
// nobody leaves every `before_merge` result at its head standing at no basis for ever, and one
// that kept the issue an earlier read credited keeps it for ever, though the pull request was
// edited to name another before it merged.
//
// The unread term takes a row whatever its issue for that second kind. An incomplete write keeps
// the row's issue and leaves the row unread (UpsertPullRequestHead), so `checked_at is null` is
// exactly a row whose issue no read has decided since it last changed. Holding the merged term to
// the rows credited to nobody, as it was before rule 10, left a merge whose cut or head-less
// envelope kept an earlier read's issue out of every pass.
//
// The rule half of the arm takes a row an older rule credited too, which is R8 of INFRA-1522:
// rule 2 ranks the head branch and the two links above the title and the body, so a child's
// pull request that rule 1 credited to the parent its title names belongs to the child, and
// only a read that judges the row again moves it. Under rule 1 that half was held to the rows
// credited to nobody, since nothing but the repository test could then pass a candidate over
// and a credited row would have kept its issue; a change of the ranking is exactly the change
// that can move one, so the rows already credited are read again with the rest. It takes an open
// row as well as a merged one, since no timer reads an open row a read has stamped. It leaves out
// a row the unread term takes: that term answered every unread row whenever it left room under
// limit, so the row would be read twice in one pass.
//
// The bound is one offer per write that left the row unread and one per rule version, and the
// read ends the offer whatever it concluded, but for a read that itself leaves the row unread
// (headReadConflict). Only a reader of GitHub stamps attribution_rule and checked_at — the
// reconcile's own refresh (RefreshPullRequestHead), MarkPullRequestHeadChecked for a row it could
// not read at all, the read-through, and an envelope only when its payload was a complete read
// that said the state. So the refresh stamps a row at AttributionRuleVersion
// whether or not GitHub's answer attributed it, or let it read every source, and the row comes
// back only when a later write leaves it unread or a later build raises that constant, which is
// how a change to the attribution reaches the rows already stored, and how a column a merged row
// gains is filled: rule 6's refresh stores each merged row's merge commit and merge time from
// GitHub's answer (headRow, upsertHeadRow). The `checked_at is null` of the unread term keeps
// that bound: without it every row would come back every pass for ever.
//
// Each term of each select below is a partial index: pull_request_heads_open_stale (checked_at)
// where `state = 'open'`, pull_request_heads_merged_unread, which 20261128191029 rebuilds on
// `state = 'merged' and checked_at is null`, and pull_request_heads_merged_rule, 20261111060005.
// So each select is a bitmap of the indexes its own terms name and never a read of every row of
// the table: the open rows are only the pull requests not yet merged or closed.
//
// The rule half is read in a pass of its own, bounded by RejudgedHeadsPerPass, and the rest of
// limit goes to the rows a reader meets now, the rows a write left unread, whose read decides a
// live result or ends an offer. Raising the rule offers every merged row of the
// deployment once, which on a production-shaped table measured for INFRA-1522 is 12,000 rows,
// about 12,000 GitHub reads and 2,400 an hour against an installation's 5,000 — half a
// deployment's budget for five hours, for a backfill nothing live waits on. At 50 a pass, and at
// most one pass in each 4.5-minute period of the reconcile's lease, it is about 600 to 670 an
// hour and about a day, and a table of a few hundred merged rows is still a few passes. The bound
// is applied to the sum of the two reads, so a pass never reads more rows than it did before. The
// rule half offers every open row once as well, within the same bound and before any merged row:
// an open row's head decides a live result and was stamped recently by its own events, so ordered
// by its read time alone it would wait behind the whole merged backlog, about a day of passes.
func ListStalePullRequestHeads(ctx context.Context, pool *store.Pool, limit int) ([]PullRequestHead, error) {
	heads, err := listStaleHeads(ctx, pool, `
		select repo, number from pull_request_heads
		where (state = 'open' and checked_at is null)
		   or (state = 'merged' and checked_at is null)
		order by repo, number
		limit $1
	`, limit)
	if err != nil {
		return nil, err
	}
	rejudge := min(RejudgedHeadsPerPass, limit-len(heads))
	if rejudge <= 0 {
		return heads, nil
	}
	rejudged, err := listStaleHeads(ctx, pool, `
		select repo, number from pull_request_heads
		where (state = 'open' and attribution_rule < $1 and checked_at is not null)
		   or (state = 'merged' and attribution_rule < $1 and checked_at is not null)
		order by state <> 'open', checked_at, repo, number
		limit $2
	`, AttributionRuleVersion, rejudge)
	if err != nil {
		return nil, err
	}
	return append(heads, rejudged...), nil
}

// RejudgedHeadsPerPass is how many rows one reconcile pass offers under the rule-version clause
// alone (ListStalePullRequestHeads). It bounds the one-off backfill a raised
// AttributionRuleVersion starts, which nothing live waits on, so the pass's own batch stays with
// the rows a reader meets now.
const RejudgedHeadsPerPass = 50

// listStaleHeads reads one of ListStalePullRequestHeads's two selects.
func listStaleHeads(ctx context.Context, pool *store.Pool, query string, args ...any) ([]PullRequestHead, error) {
	rows, err := pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list the stale pull request heads: %w", err)
	}
	defer rows.Close()
	var heads []PullRequestHead
	for rows.Next() {
		var head PullRequestHead
		if err := rows.Scan(&head.Repo, &head.Number); err != nil {
			return nil, fmt.Errorf("list the stale pull request heads: %w", err)
		}
		heads = append(heads, head)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list the stale pull request heads: %w", err)
	}
	return heads, nil
}

const stampPullRequestHeadChecked = `
	update pull_request_heads set checked_at = $3, attribution_rule = $4
	where repo = $1 and number = $2`

// MarkPullRequestHeadChecked stamps checked_at on a row the reconcile read but could not
// complete — the repository unreadable, the pull request gone — so one unreadable pull request
// does not hold the batch every pass. It stamps attribution_rule with it, from the constant and
// not from a parameter, since the row the caller could not read is one the current rule has now
// been offered: that is the same bound the refresh carries, and without it a merged row credited
// to nobody whose pull request is gone would come back to the merged arm every pass for ever.
func MarkPullRequestHeadChecked(ctx context.Context, pool *store.Pool, repoFull string, number int, now time.Time) error {
	_, err := pool.Exec(ctx, stampPullRequestHeadChecked, repoFull, number, now, AttributionRuleVersion)
	if err != nil {
		return fmt.Errorf("stamp the head of %s#%d: %w", repoFull, number, err)
	}
	return nil
}

// stampRefusedWindowHead preserves the delivery batch's stamp without changing
// an unread issue into a known lack of attribution in the merge window.
func stampRefusedWindowHead(ctx context.Context, pool *store.Pool, repoFull, canonical string, number int, now time.Time) error {
	_, err := pool.Exec(ctx, `
		with stamped as (`+stampPullRequestHeadChecked+`
			returning number, state, issue_key
		), owed as (
			insert into pull_request_link_reads (repo, number, generation, due_at)
			select lower($5), number, nextval('pull_request_link_read_generations'), clock_timestamp() + $6::interval
			from stamped where state = 'open' and issue_key is null
			on conflict (repo, number) do update set generation = excluded.generation
			returning repo
		)
		select pg_notify($7, '') from owed`,
		repoFull, number, now, AttributionRuleVersion, canonical, windowLinkRetryAfter, mergewindow.MergeWindowChannel)
	if err != nil {
		return fmt.Errorf("stamp the unread head of %s#%d: %w", repoFull, number, err)
	}
	return nil
}

// pullRequestLink is pullRequestURLPattern for Go, over a link lowercased: the first source of the
// attribution compares a link with a pull request's URL lowercased (attributionCandidates).
var pullRequestLink = regexp.MustCompile(pullRequestURLPattern)

// LeaveLinkedHeadsUnread leaves unread the open or merged head row of each pull request whose own
// URL is one of urls, the links an issue write added or removed (api's writeIssue). A link is the
// first source of a pull request's attribution
// (attributionCandidates), and no GitHub event reports one, while no pass reads a row a read has
// stamped (ListStalePullRequestHeads): without this a link would reach the row only at the pull
// request's next event. The delivery reconcile's next pass reads each such row once and judges it
// with the links as they now stand; until then the row keeps the issue its last read gave it. The
// merge window's read of such a pull request is owed by the write itself, in its transaction
// (QueueLinkedReads), not by this.
//
// A URL is matched as the attribution matches it, without case, and under the canonical name of
// its repository (refs.Renames.Canonical), which is the name every row is keyed by. A URL that is
// no pull request's own URL names no row. A closed row is left as it is, since no pass reads one,
// and so is a row already unread.
//
// The caller writes this after the issue write commits, not inside its transaction. That
// transaction holds the issue's owner lock, and a head write that moves an attribution locks the
// row first and the owners after it (UpsertPullRequestHead), so a row locked under the owner lock
// could make each wait for the other. A process that stops between the commit and this write
// loses the mark, and the link then reaches the row at the pull request's next event, as the
// attribution inputs no write reaches do; the window's read, owed in the transaction, is not lost.
func (a *Attributor) LeaveLinkedHeadsUnread(ctx context.Context, pool *store.Pool, urls []string) error {
	repos, numbers := a.linkedPulls(urls)
	if len(repos) == 0 {
		return nil
	}
	if err := leaveHeadsUnread(ctx, pool, repos, numbers); err != nil {
		return fmt.Errorf("leave the heads of %d linked pull requests unread: %w", len(repos), err)
	}
	return nil
}

// linkedPulls is the pull request each of urls is the own URL of: its repository's canonical name
// and its number, in urls' order, matched as the attribution matches a link, without case. A URL
// that is no pull request's own URL names none.
func (a *Attributor) linkedPulls(urls []string) (repos []string, numbers []int64) {
	repos = make([]string, 0, len(urls))
	numbers = make([]int64, 0, len(urls))
	for _, url := range urls {
		part := pullRequestLink.FindStringSubmatch(strings.ToLower(url))
		if part == nil || part[2] == "." || part[2] == ".." {
			continue
		}
		// The pattern holds the number to nine digits, so it always parses.
		number, _ := strconv.ParseInt(part[3], 10, 64)
		repos = append(repos, a.canonical(part[1]+"/"+part[2]))
		numbers = append(numbers, number)
	}
	return repos, numbers
}

// leaveHeadsUnread leaves unread the open or merged head row of each pull request repos[i] and
// numbers[i] name, a repository matched without case.
func leaveHeadsUnread(ctx context.Context, db refs.Execer, repos []string, numbers []int64) error {
	_, err := db.Exec(ctx, `
		update pull_request_heads h set checked_at = null
		from unnest($1::text[], $2::bigint[]) as linked(repo, number)
		where lower(h.repo) = lower(linked.repo) and h.number = linked.number
			and h.state in ('open', 'merged') and h.checked_at is not null
	`, repos, numbers)
	return err
}

// QueueLinkedReads queues on b, the batch of an issue write's transaction (api's writeIssue), the
// merge window's reads that the change of the links urls owes (linkedReadsOwed).
// A configured repository owes the read even before the first head is visible.
// The read is owed with the links in one commit, so neither a late head nor a
// process that dies after the commit loses the read.
// The caller queues it last in its batch: the statement reads heads without
// locking them and locks only the owed rows it writes.
// With no window it queues nothing.
func (a *Attributor) QueueLinkedReads(b *store.WriteBatch, urls []string) {
	if len(a.mergeWindow) == 0 {
		return
	}
	repos, numbers := a.linkedPulls(urls)
	if len(repos) == 0 {
		return
	}
	b.Queue("owe the merge window the reads of the linked pull requests", linkedReadsOwed,
		repos, numbers, a.mergeWindow, MergeWindowRefreshChannel, mergewindow.MergeWindowChannel)
}

// linkedReadsOwed records link changes for configured pull requests unless they
// have merged. An open head is required to spend a read, not to record the change.
// The new generation keeps earlier reads from settling the change.
// At commit it wakes the repository's refresh ($4) and the evaluator ($5).
// The evaluator treats the issue as unread while the debt exists.
// The statement reads heads without a lock
// and writes its own rows in (repo, number) order.
const linkedReadsOwed = `
	with owed as (
		select distinct lower(linked.repo) as repo, linked.number
		from unnest($1::text[], $2::bigint[]) as linked(repo, number)
		left join lateral (
			select h.state from pull_request_heads h
			where lower(h.repo) = lower(linked.repo) and h.number = linked.number
				and ` + linkReadHeadState + `
			order by (h.state = 'open') desc limit 1
		) h on true
		where lower(linked.repo) in (select lower(w) from unnest($3::text[]) w)
			and (h.state is null or h.state = 'open')
	), written as (
		insert into pull_request_link_reads (repo, number, generation, due_at)
		select repo, number, nextval('pull_request_link_read_generations'), clock_timestamp()
		from owed order by repo, number
		on conflict (repo, number) do update set generation = excluded.generation, due_at = excluded.due_at
		returning repo
	)
	select pg_notify($4, notified.repo), pg_notify($5, '') from (select distinct repo from written) notified`

// An older answer must not settle a failure that reached the canonical head after
// it. Keep an existing read's due time, including a link change due immediately.
const incompleteWindowAttribution = `
	with owed as (
		insert into pull_request_link_reads (repo, number, generation, due_at)
		values (lower($1), $2, nextval('pull_request_link_read_generations'), clock_timestamp() + $3::interval)
		on conflict (repo, number) do update set generation = excluded.generation
		returning repo
	)
	select pg_notify($4, '') from owed`

// oweWindowReads leaves a head unread and owes the window its link read when enabled.
// A transactional caller stops on the first error; the post-commit caller tries both writes.
func (a *Attributor) oweWindowReads(ctx context.Context, db refs.Execer, repo string, number int, stopOnError bool) (unread, owed error) {
	repos, numbers := []string{repo}, []int64{int64(number)}
	unread = leaveHeadsUnread(ctx, db, repos, numbers)
	if (stopOnError && unread != nil) || len(a.mergeWindow) == 0 {
		return unread, nil
	}
	_, owed = db.Exec(ctx, linkedReadsOwed, repos, numbers, a.mergeWindow, MergeWindowRefreshChannel, mergewindow.MergeWindowChannel)
	return unread, owed
}

// leaveUnreadIfOvertaken judges a refresh's pull request again once its write is in, from the
// facts its read of GitHub had and the database as it stands now (headAttribution, the rule the
// read's own attribution ran), and leaves the row unread where that answer differs from the one
// the write stored: something the attribution reads from Dispatch, an issue's links most often,
// changed between the read's attribution and its write. That change's own mark can find the row
// unread still, from the mark that asked for this read, and change nothing the delivery reconcile
// reads, and the write then stamps the row with what the change overtook; this check is what gets
// the row read again. For an open row of a repository the merge window runs for it also owes the
// window a new read (linkedReadsOwed), so the window's read that selected an older generation ends
// nothing. A change that commits after the check finds the row stamped, and its own mark leaves it
// unread, as its transaction owes the window its read. The row keeps what the write stored until
// the next read, which reads every source again, the commit messages included where the new
// answer wants them. A check that fails leaves the row unread too, since what it would have found
// is unknown. The check logs nothing: the read's own attribution logged what it passed over.
func (a *Attributor) leaveUnreadIfOvertaken(ctx context.Context, pool *store.Pool, read *headRead) error {
	again, err := a.headAttribution(ctx, silentLog, pool, read.facts, read.headRepo)
	if err == nil && sameText(again.issueKey, read.head.IssueKey) && again.source == read.head.AttributionSource {
		return nil
	}
	unread, owed := a.oweWindowReads(ctx, pool, read.head.Repo, read.head.Number, false)
	return errors.Join(errors.Join(err, unread), owed)
}

// silentLog is a logger that writes nothing, for a judgement whose lines another call has
// written already.
var silentLog = slog.New(slog.DiscardHandler)

// mergedPullRequestSubject is the pull request number a merge GitHub itself wrote names in its
// commit's subject, in the two shapes GitHub writes: a squash merge, the merge queue's included,
// ends its subject with ` (#123)`, and a merge commit, the merge queue's included where it merges,
// begins `Merge pull request #123 from `. A number named anywhere else in a subject (`the harness
// of #2402 lands`) is a mention, and names no merge. Nine digits at most, as a pull request's link
// is read.
var mergedPullRequestSubject = regexp.MustCompile(`^Merge pull request #([1-9][0-9]{0,8}) from |\(#([1-9][0-9]{0,8})\)$`)

// pushMergedNumber is the number of the pull request a merge GitHub wrote names in subject
// (mergedPullRequestSubject), and zero where the subject is no such merge's.
func pushMergedNumber(subject string) int64 {
	match := mergedPullRequestSubject.FindStringSubmatch(strings.TrimSpace(subject))
	if match == nil {
		return 0
	}
	// The pattern holds the number to nine digits, so it always parses.
	number, _ := strconv.ParseInt(match[1]+match[2], 10, 64)
	return number
}

// deletedRef is the `after` of a push that deleted its branch: GitHub's zero commit.
const deletedRef = "0000000000000000000000000000000000000000"

// LeaveClosedHeadsUnread leaves unread each open head row of repository whose close or merge a
// branch push says may have happened without its `pull_request` event reaching Dispatch, and
// answers how many rows it left unread:
//
//   - a push to branch whose head commit's subject is a merge GitHub wrote, naming a pull request
//     (pushMergedNumber), where that pull request's row is open with branch as its base;
//   - a push that deleted branch (after is GitHub's zero commit), where an open row has branch as
//     its head: a pull request's head branch is deleted once it has merged or closed.
//
// The `closed` event of such a pull request reaches the intake beside the push, in either order,
// and stamps the row with its state; so a row this leaves unread is read by the reconcile's next
// pass only where that event never came (ListStalePullRequestHeads), and a push whose pull request
// closed normally costs no GitHub call at all. A row that names the deleted branch but stays open
// -- a fork's branch of the same name, a branch pushed again -- costs one read of it, which stamps
// it open again.
//
// The repository is matched as every row is keyed, under its canonical name and without case. A
// row already unread is left as it is, and so is a closed or merged one.
func (a *Attributor) LeaveClosedHeadsUnread(ctx context.Context, pool *store.Pool, repository, branch, after, subject string) (int64, error) {
	merged := pushMergedNumber(subject)
	deleted := after == deletedRef
	if merged == 0 && !deleted {
		return 0, nil
	}
	tag, err := pool.Exec(ctx, `
		update pull_request_heads set checked_at = null
		where lower(repo) = lower($1) and state = 'open' and checked_at is not null
		  and ((number = $2 and base_ref = $3) or ($4 and head_ref = $3))
	`, a.canonical(repository), merged, branch, deleted)
	if err != nil {
		return 0, fmt.Errorf("leave the open heads a push to %s of %s names unread: %w", branch, repository, err)
	}
	return tag.RowsAffected(), nil
}

// headInOwnRepository reports whether a pull request's head branch lives in the repository the
// pull request is in, which is what GitHub's `head.repo.full_name` names. A head outside it is a
// fork's, and an answer that names no head repository at all — GitHub's null for a fork whose
// repository was deleted, or a `pull_request` envelope published before Dispatch carried the
// field — does not say that it is this repository, so neither one is.
func headInOwnRepository(repoFull, headRepo string) bool {
	return headRepo != "" && strings.EqualFold(headRepo, repoFull)
}

// headAttributionResult is one attribution attempt's answer: the issue it picked and the source
// that named it ("none" when none did), whether any source it read names an issue Dispatch holds
// (named, which ends the walk whether or not the issue is held), the commit messages it read (nil
// when it read none, which a merge that follows reuses rather than paging them again), whether
// the head is a branch of the pull request's own repository, and whether the attempt read every
// source there was. complete is the write's leave to replace a stored attribution: an attempt
// that could not read a source it wanted — a payload that named no head repository, a commit
// read GitHub refused — may add an attribution but never deletes one (UpsertPullRequestHead).
type headAttributionResult struct {
	issueKey *string
	source   string
	named    bool
	messages []string
	ownHead  bool
	complete bool
}

// headAttribution resolves the issue a pull request belongs to from what GitHub said about it,
// through the same ranked candidates every other attribution reads
// (resolveAttributionCandidates): of the first source that names an issue, the first candidate
// whose issue resolves to the repository the pull request is in (firstHeldCandidate). It holds
// the head to that repository too.
//
// Both holdings are what keep the results read honest. A pull request's title, body and branch
// are text any account that can open one writes, this row is written for any author and any
// repository the App watches, and an attributed row is exactly what a `before_merge` result's
// commit stands at (HeadAttributedTo), which is the reviewer's approval condition. So a pull
// request whose first source that names an issue names none that resolves here attributes
// nobody, rather than an issue a weaker source mentions; and neither does a pull request whose
// head is not in this repository, since on a public repository anyone may open one from a fork at
// any commit of their choosing — including an earlier one that already carries a recorded pass —
// and title it after an issue, which would make that commit a basis the recorded pass stands at
// again. Either way the row is still written, since the reconcile and the head itself are wanted
// either way, but with no issue and the source "none".
//
// The head is tested before any candidate is taken, since a fork's head attributes nobody
// whatever the title names. This is the one place it is tested (headInOwnRepository), and the
// answer rides back as ownHead, which with named tells attributeHead whether reading the commit
// messages could change anything, and as complete, since an answer naming no head repository at
// all left a source unread and so may attribute nobody but delete nobody either.
//
// A log line is written per call, not per attribution, to logger, the caller's: the fork's head
// names the first candidate it refused, and a pull request that passed candidates of its first
// source over names them and the issue it settled on, if any. attributeHead calls this a second
// time, after reading the commit messages, only when the first call found no candidate at all,
// so on that path a line names the candidates the commit messages added.
func (a *Attributor) headAttribution(ctx context.Context, logger *slog.Logger, db Querier, facts attributionFacts, headRepo string) (headAttributionResult, error) {
	attributed := headAttributionResult{
		source:   string(sourceNone),
		ownHead:  headInOwnRepository(facts.Repo, headRepo),
		complete: headRepo != "",
	}
	candidates, err := a.resolveAttributionCandidates(ctx, db, facts.Repo, facts.URL, a.attributionInputsFrom(facts))
	if err != nil || len(candidates) == 0 {
		return attributed, err
	}
	attributed.named = true
	if !attributed.ownHead {
		logger.Info("dispatch delivery: a pull request whose head is in another repository names an issue",
			"repo", facts.Repo, "head_repo", headRepo, "issue", candidates[0].key, "source", string(candidates[0].source))
		return attributed, nil
	}
	// passedOver is every candidate ranked above the one taken, and every candidate when none
	// was held: the keys the log line below names. The candidates are the first source's alone
	// (attributionCandidates), so a later source's are never named.
	passedOver := candidates
	if i := firstHeldCandidate(candidates); i >= 0 {
		attributed.issueKey, attributed.source = &candidates[i].key, string(candidates[i].source)
		passedOver = candidates[:i]
	}
	if len(passedOver) > 0 {
		keys := make([]string, 0, len(passedOver))
		for _, candidate := range passedOver {
			keys = append(keys, candidate.key)
		}
		settled := ""
		if attributed.issueKey != nil {
			settled = *attributed.issueKey
		}
		logger.Info("dispatch delivery: a pull request names an issue of another repository",
			"repo", facts.Repo, "passed_over", strings.Join(keys, " "), "issue", settled, "source", attributed.source)
	}
	return attributed, nil
}

// attributeHead is headAttribution plus the one source the caller's facts cannot carry: the
// commit messages, rank 5, which are read — one GitHub call, or one per page of 100 commits —
// only when the title, body, branch and links name no issue at all, as every source after the
// first is read only when the earlier ones name no issue (attribution.go). An issue of another
// repository among those four ends the walk with nobody credited, and no commit message is a
// reason to look past it. A pull request whose head is not this repository's is not read at all:
// it attributes nobody whatever its commits say, which is headAttribution's own ownHead and not a
// second test here.
//
// A read the App refuses leaves the attribution weaker than it could be, so the answer is not
// complete: the caller's write adds no issue, deletes none (UpsertPullRequestHead), and leaves
// the row unread where the caller carries no read time, for the reconcile to read again. A rate
// limit is returned rather than swallowed: the reconcile's refresh stops its batch on it, and the
// intake writes the envelope's row incomplete (recordPullRequestHead), so no caller persists a
// weaker attribution and then stamps the row read. The read given up is noted on the attempt ctx
// carries (githubreads), which only the reconcile's leased pass carries: the intakes and the
// results routes call this too, and their contexts carry none, so the note changes nothing there.
//
// Its lines go to logger, the caller's: the intake passes its own (intakeTuning.log), so they
// reach whoever reads that intake's lines; the readers below, which the reconcile and the results
// routes call, pass slog.Default(), where those callers write.
func (a *Attributor) attributeHead(ctx context.Context, logger *slog.Logger, pool *store.Pool, client *githubapp.Client, token func() (string, error), facts attributionFacts, headRepo string, number int) (headAttributionResult, error) {
	attributed, err := a.headAttribution(ctx, logger, pool, facts, headRepo)
	if err != nil || attributed.named || !attributed.ownHead {
		return attributed, err
	}
	owner, repo, err := refs.SplitGitHubRepo(facts.Repo)
	if err != nil {
		return headAttributionResult{source: string(sourceNone)}, err
	}
	read, _, readErr := fetchCommitMessagesWithToken(ctx, client, token, owner, repo, number)
	if readErr != nil {
		if limited, ok := githubapp.AsRateLimit(readErr); ok {
			return headAttributionResult{source: string(sourceNone)}, limited
		}
		logger.Debug("dispatch delivery: a pull request head is attributed without its commit messages",
			"repo", facts.Repo, "number", number, "error", readErr)
		githubreads.NoteFailuref(ctx, "attribute the head of %s PR #%d without its commit messages: %w", facts.Repo, number, readErr)
		attributed.complete = false
		return attributed, nil
	}
	facts.CommitMessages = read
	attributed, err = a.headAttribution(ctx, logger, pool, facts, headRepo)
	attributed.messages = read
	return attributed, err
}

// headRow is the row one pull request GitHub answered makes, with the attribution the read
// reached: the one builder both GitHub readers below write through, so the two cannot drift.
// The rule that judged it is the write's own (UpsertPullRequestHead binds
// AttributionRuleVersion). The list form of a pull request carries merged_at but not merged, so
// a merge is read from whichever of the two GitHub sent; merged_at is also the time the row
// stores for the merge, so the reconcile's refresh of a merged row fills it (upsertHeadRow).
func headRow(repoFull string, payload pullRequestPayload, attributed headAttributionResult, checkedAt *time.Time) PullRequestHead {
	return PullRequestHead{
		Repo: repoFull, Number: payload.Number, HeadSHA: payload.Head.SHA, HeadRef: payload.Head.Ref,
		BaseRef: payload.Base.Ref, State: PullRequestHeadState(payload.State, payload.Merged || payload.MergedAt != nil),
		IssueKey: attributed.issueKey, AttributionSource: attributed.source,
		AttributionComplete: attributed.complete, Title: payload.Title, URL: payload.HTMLURL,
		EventAt: payload.UpdatedAt, CheckedAt: checkedAt, MergeCommitSHA: mergeCommitOf(payload),
		MergedAt: payload.MergedAt,
	}
}

// headRepositoryOf is the repository a pull request's head branch lives in, as GitHub's answer
// names it, and "" when it names none (a deleted fork).
func headRepositoryOf(payload pullRequestPayload) string {
	if payload.Head.Repo == nil {
		return ""
	}
	return payload.Head.Repo.FullName
}

// mergeCommitOf is the commit GitHub made when a pull request merged, as its answer names it,
// and "" where it names none. GitHub answers this field for an open pull request too, with the
// test merge it keeps for the mergeability check, so only a merged pull request's value says
// anything about a branch (UpsertPullRequestHead tests the state before it believes it).
func mergeCommitOf(payload pullRequestPayload) string {
	if payload.MergeCommitSHA == nil {
		return ""
	}
	return *payload.MergeCommitSHA
}

// attributePayload attributes one pull request GitHub itself answered: the four facts its
// payload carries, the head repository it names (headRepositoryOf) and, when those four name no
// issue at all, its commit messages, read with the caller's installation token. The one place the
// two GitHub readers below build an attribution from a payload, so a sixth source, or a sixth fact
// a payload carries, is added in one.
func (a *Attributor) attributePayload(ctx context.Context, pool *store.Pool, client *githubapp.Client, token, repoFull string, payload pullRequestPayload) (headAttributionResult, error) {
	return a.attributeHead(ctx, slog.Default(), pool, client, func() (string, error) { return token, nil },
		payloadFacts(repoFull, payload), headRepositoryOf(payload), payload.Number)
}

// payloadFacts is the four facts of a pull request GitHub answered that the attribution reads.
func payloadFacts(repoFull string, payload pullRequestPayload) attributionFacts {
	return attributionFacts{
		Repo: repoFull, URL: payload.HTMLURL, Title: payload.Title, Body: payload.Body,
		HeadRef: payload.Head.Ref,
	}
}

// RefreshPullRequestHead reads one pull request through the App and writes its head row: the
// reconcile's per-row step. A pull request GitHub cannot find, and a repository the App cannot
// read (no installation, or a repository or resource its token is refused), leave the row as it
// is, stamped so the batch moves on and does not warn about the same row every pass. A canonical
// name GitHub does not allow (refs.SplitGitHubRepo's refs.ErrNotGitHubRepo) is stamped the same
// way, before any GitHub call, and comes back as that error, so the reconcile warns of the row on
// the pass that stamps it and not on every pass; a rate limit remains available through
// githubapp.AsRateLimit and stops the batch. The row is stamped even when the commit
// messages could not be read, so it is not read again at every pass, and that write, being
// incomplete, leaves any attribution the row already carries standing; the pull request's next
// event reads the commit messages again where its attribution needs them.
//
// repoFull is the key ListStalePullRequestHeads read off the row, which may be a name the
// repository has been renamed away from, and every step here but the stamp works on the
// canonical name instead (refs.Renames.Canonical): the token is minted for it, since GitHub
// answers 404 for the installation of a name no longer in use; the attribution holds the pull
// request's issue to it; and the row is written under it, with the row under the old key
// dropped in the same step (upsertHeadUnderCanonicalName). The stamp stays on the key the batch
// handed over, since that is the row the batch must stop offering: a canonical repository the
// App cannot read teaches this row nothing under either name.
//
// broker is the reconcile's own, so a row this pass re-judges under a newer attribution rule
// records the move on both issues (UpsertPullRequestHead).
//
// Once the row is written, the pull request is judged again from the same read
// (leaveUnreadIfOvertaken), and the row is left unread where a change in Dispatch, such as a
// link, overtook the read's attribution, so the next read applies it.
func (a *Attributor) RefreshPullRequestHead(
	ctx context.Context, pool *store.Pool, client *githubapp.Client, broker *events.Broker,
	repoFull string, number int, now time.Time,
) error {
	_, _, err := a.FreshPullRequestHead(ctx, pool, client, broker, repoFull, number, now)
	return err
}

// FreshHead is one pull request as a read of GitHub answered it a moment ago, after its row was stored.
type FreshHead struct {
	PullRequestHead
	// HeadRepository is the repository GitHub names for the head branch, "" where it names none (a deleted fork).
	HeadRepository string
	// Locked reports whether the pull request conversation is locked.
	Locked bool
	// BaseArchived reports whether the base repository is archived.
	BaseArchived bool
}

// FromFork reports whether the head is outside the pull request's own repository, including a deleted fork.
func (h FreshHead) FromFork() bool { return !headInOwnRepository(h.Repo, h.HeadRepository) }

// FreshPullRequestHead reads and stores a pull request with the App's read token.
// If it only stamps an existing row, it returns no head and false.
// Callers can recognize rate limits with githubapp.AsRateLimit.
func (a *Attributor) FreshPullRequestHead(
	ctx context.Context, pool *store.Pool, client *githubapp.Client, broker *events.Broker,
	repoFull string, number int, now time.Time,
) (FreshHead, bool, error) {
	return a.freshPullRequestHead(ctx, pool, client, broker, repoFull, number, now, false)
}

func (a *Attributor) servesWindow(repo string) bool {
	return slices.ContainsFunc(a.mergeWindow, func(configured string) bool { return strings.EqualFold(configured, repo) })
}

// refreshPullRequestHead also reports whether the read completed attribution.
// A stamp-only answer or a payload missing a required attribution input does not
// settle the merge window's pending link read.
// An owed read keeps the generation it already holds so its refusal can delay it.
func (a *Attributor) refreshPullRequestHead(
	ctx context.Context, pool *store.Pool, client *githubapp.Client, broker *events.Broker,
	repoFull string, number int, now time.Time, owedRead bool,
) (attributed bool, err error) {
	head, answered, err := a.freshPullRequestHead(ctx, pool, client, broker, repoFull, number, now, owedRead)
	return answered && head.AttributionComplete, err
}

// freshPullRequestHead shares the write and attribution recheck between fresh
// close-step reads and the window's owed reads, which keep their selected generation.
func (a *Attributor) freshPullRequestHead(
	ctx context.Context, pool *store.Pool, client *githubapp.Client, broker *events.Broker,
	repoFull string, number int, now time.Time, owedRead bool,
) (FreshHead, bool, error) {
	read, stamp, err := a.readPullRequestHead(ctx, pool, client, repoFull, number, now)
	if stamp {
		if !owedRead && len(a.mergeWindow) != 0 {
			canonical := a.canonical(repoFull)
			if a.servesWindow(canonical) {
				return FreshHead{}, false, errors.Join(err, stampRefusedWindowHead(ctx, pool, repoFull, canonical, number, now))
			}
		}
		return FreshHead{}, false, errors.Join(err, MarkPullRequestHeadChecked(ctx, pool, repoFull, number, now))
	}
	if err != nil {
		return FreshHead{}, false, err
	}
	head := &read.head
	head.windowAttributionPending = !owedRead && head.State == "open" && !head.AttributionComplete &&
		a.servesWindow(head.Repo)
	if err := upsertHeadUnderCanonicalName(ctx, pool, broker, *head, repoFull); err != nil {
		return FreshHead{}, false, err
	}
	if err := a.leaveUnreadIfOvertaken(ctx, pool, &read); err != nil {
		return FreshHead{}, false, err
	}
	return FreshHead{
		PullRequestHead: *head, HeadRepository: read.headRepo, Locked: read.locked, BaseArchived: read.baseArchived,
	}, true, nil
}

// headRead holds the row from one GitHub read and the inputs for the writer's
// attribution recheck (leaveUnreadIfOvertaken).
type headRead struct {
	head     PullRequestHead
	facts    attributionFacts
	headRepo string
	// locked is the conversation lock from the fresh GitHub answer.
	locked bool
	// baseArchived is the base repository's archive flag from the fresh GitHub answer.
	baseArchived bool
}

// readPullRequestHead is the shared GitHub read of a refresh. stamp means that the caller
// must mark the existing row checked, without replacing it or recording its merge again.
func (a *Attributor) readPullRequestHead(
	ctx context.Context, pool *store.Pool, client *githubapp.Client,
	repoFull string, number int, now time.Time,
) (headRead, bool, error) {
	canonical := a.canonical(repoFull)
	owner, repo, err := refs.SplitGitHubRepo(canonical)
	if err != nil {
		return headRead{}, true, err
	}
	token, err := client.RepositoryToken(ctx, owner, repo)
	if err != nil {
		if RepositoryUnreadable(err) {
			return headRead{}, true, nil
		}
		return headRead{}, false, fmt.Errorf("mint installation token for %s PR #%d: %w", canonical, number, err)
	}
	payload, err := fetchPullRequestPayload(ctx, client, token, owner, repo, number)
	if err != nil {
		if errors.Is(err, ErrPullRequestNotFound) || RepositoryUnreadable(err) {
			return headRead{}, true, nil
		}
		return headRead{}, false, err
	}
	attributed, err := a.attributePayload(ctx, pool, client, token, canonical, payload)
	if err != nil {
		return headRead{}, false, err
	}
	facts := payloadFacts(canonical, payload)
	facts.CommitMessages = attributed.messages
	return headRead{
		head:         headRow(canonical, payload, attributed, &now),
		facts:        facts,
		headRepo:     headRepositoryOf(payload),
		locked:       payload.Locked,
		baseArchived: payload.Base.Repo.Archived,
	}, false, nil
}

// ReadPullRequestHead reads exactly what RefreshPullRequestHead reads, but writes nothing.
// Its caller adds the answer to its request's HeadAnswers instead of the shared store.
func (a *Attributor) ReadPullRequestHead(
	ctx context.Context, pool *store.Pool, client *githubapp.Client,
	repoFull string, number int, now time.Time, answers HeadAnswers,
) (CommitPulls, error) {
	read, stamp, err := a.readPullRequestHead(ctx, pool, client, repoFull, number, now)
	if !stamp {
		if err != nil {
			return CommitPulls{}, err
		}
		return CommitPulls{Heads: []PullRequestHead{read.head}, storedUnder: repoFull}, nil
	}
	// Stamp the row the writer would now see, including this request's earlier answers.
	// No attribution, merge metadata or branch fact is replaced by a stale physical row.
	head, found, readErr := headForRefresh(ctx, pool, repoFull, number, answers)
	if readErr != nil || !found {
		return CommitPulls{}, errors.Join(err, readErr)
	}
	head.CheckedAt = &now
	return CommitPulls{Heads: []PullRequestHead{head}, storedUnder: repoFull, stamped: true}, err
}

// RepositoryUnreadable reports whether err is the App saying it cannot read a repository: it is
// installed on none that covers it (githubapp.ErrNoInstallation), or its token is refused the
// repository or the resource (githubapp.ErrRepositoryUnreadable, a 403 or 404 that
// githubapp.RateLimit does not read as a rate limit; the pull request read makes its own 404
// ErrPullRequestNotFound instead). Both are GitHub's answer about the repository and not a read
// that failed: no retry changes either until someone gives the App the repository, while a rate
// limit, a 5xx and a transport failure are reads to make again. So the reconcile stamps the row
// read rather than warning about it and reading it again at every pass, and the results route
// counts a pull request an issue links in such a repository for nothing, as it counts one GitHub
// answers 404 for (api/results_linked.go, linkedRepositoryHolds).
func RepositoryUnreadable(err error) bool {
	return errors.Is(err, githubapp.ErrNoInstallation) || errors.Is(err, githubapp.ErrRepositoryUnreadable)
}

// ReadThroughCommitPulls teaches Dispatch the pull requests GitHub names for one commit
// (`GET /repos/{o}/{r}/commits/{sha}/pulls`) and writes each one's head row, so a result
// recorded at the head of a pull request no event has reached Dispatch for stands at it at once.
// It is its two halves in turn: ReadCommitPulls asks GitHub and answers the rows, and
// StoreCommitPulls writes them. It answers how many rows it wrote and whether any pull request
// it saw has sha as its head (atHead). A repository the App cannot read writes nothing and comes
// back as the App's own error, which each caller logs at Info and carries on from (api/results.go's
// readThroughPullRequests, api/results_comparison.go's readThroughHead): the answer about that
// result stands as its stored rows leave it.
//
// A writer's read calls this. A read-only caller's read of an issue's results stores nothing, so
// it calls ReadCommitPulls alone and passes the answer to the rest of its own request
// (HeadAnswers.Add).
//
// atHead is the difference between the two answers GitHub gives about a commit no pull request
// of Dispatch's heads. GitHub naming nothing leaves the question wide open — the pull request
// may open at that commit a moment later, which is the whole of what this read repairs — while
// GitHub naming a pull request whose head is another commit has answered it for now: the commit
// is behind that pull request, and only a pull request opened later can put a head back on it.
// So the read-time caller holds the pair off for CommitPullSettledFor on that answer rather
// than asking again every CommitPullReadStaleAfter (delivery.CommitPullReads.Settle). The rows
// written say nothing of it on their own: the row of a pull request whose head has moved on is
// written at the head it has now, not at the commit that was asked about.
//
// An attribution that fails part-way leaves the rows attributed before it written, as it always
// has, and answers its error. A write that fails stops the store and answers its error; by then
// every pull request GitHub named has been attributed, since the read comes first, so that
// failure can cost the commit-message reads of the pull requests after the failed row, which
// change nothing stored.
//
// broker is the caller's own event broker, which a row this read re-attributes records its move
// through (UpsertPullRequestHead); a caller that holds none hands over nil and the move is
// written with no event.
func (a *Attributor) ReadThroughCommitPulls(
	ctx context.Context, pool *store.Pool, client *githubapp.Client, broker *events.Broker,
	repoFull, sha string, now time.Time,
) (written int, atHead bool, err error) {
	pulls, readErr := a.ReadCommitPulls(ctx, pool, client, repoFull, sha, now)
	written, err = StoreCommitPulls(ctx, pool, broker, pulls)
	if err == nil {
		err = readErr
	}
	return written, pulls.AtHead, err
}

// CommitPulls is what one read of GitHub found for one commit (Attributor.ReadCommitPulls): the
// head row each pull request GitHub named would be written as, in the order GitHub named them,
// and whether any of them has the commit as its head (AtHead). A writer's read stores it
// (StoreCommitPulls). A read-only caller's read passes it to the rest of its own request instead
// (HeadAnswers.Add), whose reads of the results path lay it on the stored rows
// (Branches.ReadCommitOnBranch among them), so both reads answer alike.
type CommitPulls struct {
	Heads  []PullRequestHead
	AtHead bool
	// storedUnder is the name of the repository the read was asked under, which may be one the
	// repository was renamed away from: the store drops the row a pull request is kept under by
	// that name where it is not the canonical one the heads are keyed by
	// (upsertHeadUnderCanonicalName).
	storedUnder string
	// stamped carries only the checked marker of an unreadable existing row, not a new merge.
	stamped bool
}

// ReadCommitPulls is the read half of ReadThroughCommitPulls, and writes nothing: it asks GitHub
// for the pull requests of one commit (`GET /repos/{o}/{r}/commits/{sha}/pulls`) and answers the
// head row each one would be written as. An attribution that fails answers the rows attributed
// before it with its error, so a writer's read still stores those.
//
// Each row is attributed through all five sources, the commit messages included (attributeHead),
// exactly as the envelope writer attributes one. Attributing from fewer and calling it complete
// would delete an attribution this read-through cannot make: the write carries the pull
// request's own updated_at, so it lands on a row a `pull_request` event or the reconcile
// attributed by its commit messages and would overwrite that issue with none.
// A row whose commit messages could not be read is answered incomplete and with no read time
// instead: it keeps the attribution the row holds and leaves the row unread
// (UpsertPullRequestHead), so the reconcile reads it again, a merged row included, rather than
// this read-through standing as the last word. A complete row is stamped read at now.
//
// repoFull comes from outside — the repository the check's issue resolves to — so it is
// canonicalised before anything is asked of GitHub (refs.Renames.Canonical), and no row is ever
// keyed under a name a repository was renamed away from. The read-time caller has canonicalised
// that name already, and so has the record-time caller, which resolves through the same helper
// (api/issue_repo.go, server.checkIssueRepository); the rule reaches the canonical name in one
// step, so this read changes nothing for either. It is here because this function's key is its
// argument's, not its caller's, and a caller that hands over a name it has not canonicalised
// must still have no row keyed under a name a repository was renamed away from.
func (a *Attributor) ReadCommitPulls(
	ctx context.Context, pool *store.Pool, client *githubapp.Client, repoFull, sha string, now time.Time,
) (CommitPulls, error) {
	canonical := a.canonical(repoFull)
	owner, repo, token, err := repositoryRead(ctx, client, canonical)
	if err != nil {
		return CommitPulls{}, err
	}
	payloads, err := fetchCommitPullPayloads(ctx, client, token, owner, repo, sha)
	if err != nil {
		return CommitPulls{}, err
	}
	pulls := CommitPulls{storedUnder: repoFull}
	for _, payload := range payloads {
		if payload.Head.SHA == sha {
			pulls.AtHead = true
		}
		attributed, err := a.attributePayload(ctx, pool, client, token, canonical, payload)
		if err != nil {
			return pulls, err
		}
		head := headRow(canonical, payload, attributed, nil)
		if attributed.complete {
			facts := payloadFacts(canonical, payload)
			facts.CommitMessages = attributed.messages
			head.CheckedAt = &now
			head.attributionCheck = &headAttributionCheck{attributor: a, facts: facts, headRepo: headRepositoryOf(payload)}
		}
		pulls.Heads = append(pulls.Heads, head)
	}
	return pulls, nil
}

// StoreCommitPulls is the store half of ReadThroughCommitPulls: it writes each head row pulls
// holds, in order, under the canonical name its read keyed it by, dropping the row the same pull
// request is kept under by the name the read was asked under where that is another
// (upsertHeadUnderCanonicalName). Each write records its attribution move through broker and a
// merge's branch answer with it (UpsertPullRequestHead). It answers how many rows it wrote, and
// stops at the first write that fails.
func StoreCommitPulls(ctx context.Context, pool *store.Pool, broker *events.Broker, pulls CommitPulls) (int, error) {
	written := 0
	for _, head := range pulls.Heads {
		if err := upsertHeadUnderCanonicalName(ctx, pool, broker, head, pulls.storedUnder); err != nil {
			return written, err
		}
		written++
	}
	return written, nil
}

// mergeLearnedOnBranch is whether StoreCommitPulls, storing the answers of the caller's request,
// would record sha as on branch of repoFull: the yes UpsertPullRequestHead writes for a merged pull
// request's merge commit on its base branch (seedsBranch), whether or not its event-time guard
// applies the head row, compared as branch_commits keys it, the repository without case and the
// branch and the commit exactly (readBranchCommit).
func mergeLearnedOnBranch(answers HeadAnswers, repoFull, branch, sha string) bool {
	for _, head := range answers.merges {
		if strings.EqualFold(head.Repo, repoFull) && head.BaseRef == branch && head.MergeCommitSHA == sha {
			return true
		}
	}
	return false
}

// recordPullRequestHead writes the head row one `pull_request` envelope reports, whatever its
// action, author or repository, and answers the commit messages it read, nil when it read none.
// It runs before the merge-only guard in handlePullRequestEnvelope, so an `opened`,
// `synchronize`, `reopened` or `edited` event — which the delivery timeline ignores — still
// moves the head a check result is measured against.
//
// The envelope carries the title, body, branch and head commit, which are four of the
// attribution's five sources and outrank the fifth; the fifth, the commit messages, is read only
// when those four name no issue at all (attributeHead), and a merge that follows reuses what was
// read rather than paging the same commits again (completePullRequest). A read the App refuses
// attributes the row from the envelope alone and makes the write an incomplete one, which deletes
// no attribution the row already carries and leaves the row unread (UpsertPullRequestHead), so the
// reconcile's own read decides it, a merged row included (ListStalePullRequestHeads). A rate limit
// is such a refusal too. The reconcile's refresh stops its batch on one; here the envelope is
// acknowledged rather than handed back, since every redelivery would spend the limit over again,
// and its write is not dropped, since a merged row would then keep the issue and the read time of
// the read before it, and no pass would offer it again.
//
// The envelope also carries the head's own repository (`head_repo`), which the attribution
// holds the head to. An envelope that does not name it — one a publisher older than this field
// made — attributes nobody, since a head that cannot be shown to be this repository's is a
// fork's as far as Dispatch knows. That write is incomplete too: it leaves any attribution an
// earlier, fuller read stored exactly where it is rather than clearing it on the way through, and
// it leaves the row unread, so the reconcile's own read of GitHub, which always names the head
// repository, decides the row on its next pass, a merged row included (ListStalePullRequestHeads).
//
// The envelope's own `repo` comes from outside — the topic a publisher built — so it is
// canonicalised before anything is read or written (refs.Renames.Canonical), and no row is ever
// written under a name a repository was renamed away from. It is also what the head is held to:
// an envelope keyed by an old name carries a `head_repo` GitHub spells under the new one, and
// comparing those two would make every such pull request a fork's (headInOwnRepository).
//
// The split, the attribution and the write can fail here, and each failure is marked, or left
// bare, by what a redelivery of the envelope would do with it (markHeadNotStored,
// ErrHeadNotStored). The attribution's read of Postgres comes before the head row is written, so
// its failure loses the head row exactly as a refused insert does and is marked. The split this
// function makes for itself is the one failure it returns bare: a name that is not `owner/repo` is
// malformed in the envelope, so the next delivery of the same envelope carries the same name and
// would fail on it again. The canonical name is no read at all (refs.Renames.Canonical), so it
// cannot fail.
func (in *Intake) recordPullRequestHead(ctx context.Context, payload map[string]string, number int) ([]string, error) {
	given := payload["repo"]
	repoFull := in.attributor.canonical(given)
	owner, repo, err := refs.SplitGitHubRepo(repoFull)
	if err != nil {
		return nil, err
	}
	// An envelope carries at most 2048 runes of the body and says so in body_truncated: a trailer
	// or a key past the cut is not in it, and a mention before the cut would decide the issue, the
	// row stamped read at this build's rule. So a cut body attributes nothing here: the write is
	// incomplete, which adds no issue to a new row, takes none from a stored one and leaves the row
	// unread whatever read stamped it before (UpsertPullRequestHead), and the reconcile's read of the
	// whole pull request decides at its next pass, an open row and a merged one alike
	// (ListStalePullRequestHeads, dispatch://INFRA-2181). The cost is that a pull request with a
	// long body is credited at that pass rather than at its event, and that the pass reads each
	// pull request a cut envelope reached since the pass before, one read however many envelopes
	// there were. Reading the pull request here instead would spend a GitHub call on every such
	// envelope, and a refused or rate-limited read would leave this same incomplete write.
	facts := attributionFacts{
		Repo: repoFull, URL: payload["url"], Title: payload["title"], Body: payload["body"],
		HeadRef: payload["head_ref"],
	}
	attributed := headAttributionResult{source: string(sourceNone)}
	if payload["body_truncated"] != "true" {
		attributed, err = in.attributor.attributeHead(ctx, in.tuning.log, in.pool, in.github,
			func() (string, error) { return in.github.RepositoryToken(ctx, owner, repo) },
			facts, payload["head_repo"], number)
		if limited, ok := githubapp.AsRateLimit(err); ok {
			in.tuning.log.Warn("dispatch delivery: a pull request head is written without its commit messages: rate limit",
				"repo", repoFull, "number", number, "error", limited)
			attributed, err = headAttributionResult{source: string(sourceNone)}, nil
		}
		if err != nil {
			return nil, markHeadNotStored(err)
		}
	}
	// The envelope is itself a fresh read of the head, so the row is stamped read and the
	// reconcile does not spend three GitHub calls re-reading what the event just delivered —
	// unless the read was incomplete, because the commit messages were wanted and could not be
	// had, the envelope named no head repository or its body was cut, which leaves the row unread
	// for the next pass to settle, or the envelope does not say the state (envelopeHeadState),
	// which leaves the row unread for the next pass too.
	state, stated := envelopeHeadState(payload)
	var checkedAt *time.Time
	if attributed.complete && stated {
		now := time.Now()
		checkedAt = &now
	}
	var check *headAttributionCheck
	if attributed.complete {
		facts.CommitMessages = attributed.messages
		check = &headAttributionCheck{attributor: in.attributor, facts: facts, headRepo: payload["head_repo"]}
	}
	return attributed.messages, upsertHeadUnderCanonicalName(ctx, in.pool, in.events, PullRequestHead{
		Repo: repoFull, Number: number, HeadSHA: payload["head_sha"], HeadRef: payload["head_ref"],
		BaseRef: payload["base_ref"], State: state,
		IssueKey: attributed.issueKey, AttributionSource: attributed.source,
		AttributionComplete: attributed.complete, Title: payload["title"], URL: payload["url"],
		EventAt: envelopeTime(payload["updated_at"]), CheckedAt: checkedAt,
		MergeCommitSHA: payload["merge_commit_sha"], MergedAt: envelopeTime(payload["merged_at"]),
		FromEvent: true, attributionCheck: check,
	}, given)
}

// envelopeTime reads an envelope's RFC3339 timestamp; an absent or malformed one is no time,
// which the upsert treats as "apply this write".
func envelopeTime(value string) *time.Time {
	if value == "" {
		return nil
	}
	at, err := time.Parse(time.RFC3339, value)
	if err != nil {
		return nil
	}
	return &at
}
