package workflow

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/classify"
	"github.com/sjawhar/legion/daemon/internal/ghrepo"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/notify"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
)

// putPullRequest records pr and marks its issue moved where the write is news of the pull
// request rather than the daemon reconciling what it already knew (pullRequestNews, and the rule
// in engine.go's dispatchIssue). Every write of a pull request row in this package goes through
// it but three, named below. It is written where a pull request is opened, reopened,
// synchronized, pushed to, closed or merged, a CI settlement, a mergeability read and the end of
// its second read (conflictConfirmDone), a review, a merge forward's ask (mergeForward), its
// withdrawal (withdrawUnowed), its landing (mergeForwardLanded) and its clearing
// (clearMergeForward) - and a write site added later would otherwise have to remember the mark.
// Routing them through one function is what makes forgetting it hard rather than easy.
//
// The three exceptions write the row through the store themselves, and each says why where it
// stands. The first is the listener's duplicate of a settlement the pass already built
// (review.go's checks), which writes the fence the daemon read with record.Store.PutPullRequest and
// decides nothing: the fence is part of the judgement, so the test below would read that write as
// news, and the daemon recording what it has read of GitHub is no movement of the work. The second
// is a push onto the base branch (base_push.go's basePush), which records the commit that push left
// the base at and nothing else (record.Store.SetPullRequestBaseMoved): a base that moved is no fact
// of the pull request, so the test below names that field nowhere and this helper would mark
// nothing for it either, and the walk the write sits in touches every pull request recorded on the
// base with each row in hand already, so a second read apiece would buy nothing. The third is the
// launch a merge forward's ask was last told (record.MergeForward.SentLaunch: recordAskEnd, from
// MergeForwardAskEnded), which the daemon's outbox executor writes with
// record.Store.PutPullRequest and no engine at the delivered end of an ask's row, and which changes
// the merge forward alone, a field the test below leaves out. A new write site that only records a
// read belongs with those three; every write that changes what the record knows of the pull
// request belongs here.
//
// The row the write replaces is read first, by its own key in the caller's transaction
// (record.Store.PullRequestRowOnBranch), so the test has both sides. That read is the cost of
// never mistaking a repeat for news: GitHub redelivers a webhook, and the daemon's own passes
// rebuild a push or a settlement whose webhook was lost, so the same fact reaches this code twice
// as a matter of course. It is read as its row alone, with none of what the pull request remembers
// of its settled heads: the test reads none of that, and the record written is pr, never this one.
//
// The issue and its branch are the row's own (record.PullRequest.Issue and Branch, the table's
// key), so the helper needs no second argument and cannot be handed the wrong key. The moment is
// the engine's clock, as every other site's is: the fact is being applied now, whatever clock
// GitHub stamped it with, and the mark says when the daemon saw the issue move.
func (e *Engine) putPullRequest(ctx context.Context, tx pgx.Tx, pr record.PullRequest) error {
	recorded, err := e.store.PullRequestRowOnBranch(ctx, tx, pr.Issue, pr.Branch)
	if err != nil {
		return err
	}
	// A conflict notice is of one head (record.PullRequest.ConflictNotice), and a write that moves
	// the head ends it: a head that moves away and comes back is told of its conflict afresh
	// (tellConfirmedConflict) rather than finding the old head's delivery standing. The move is
	// read here, between the head recorded and the head written, and not in classify, whose head
	// run replays its steps from an anchor at an older head. pr is passed by value, so a caller's
	// copy of a pull request this write moved still carries the old head's notice, and a later
	// write of that copy, at the new head, ends it again. The three writes that bypass this helper
	// move no head.
	if notice := pr.ConflictNotice; notice != nil && (notice.Head != pr.HeadSHA || (recorded != nil && recorded.HeadSHA != pr.HeadSHA)) {
		pr.ConflictNotice = nil
	}
	if recorded == nil || recorded.Number != pr.Number {
		issue, err := e.store.Issue(ctx, tx, pr.Issue)
		if err != nil {
			return err
		}
		if issue != nil && issue.SlotBinding != nil && issue.SlotBinding.PullRequest != pr.Number {
			if err := e.endSlotBinding(ctx, tx, issue); err != nil {
				return err
			}
		}
	}
	if err := e.store.PutPullRequest(ctx, tx, pr); err != nil {
		return err
	}
	if recorded != nil && !pullRequestNews(*recorded, pr) {
		return nil
	}
	return e.store.MarkIssueMoved(ctx, tx, pr.Issue, e.now())
}

// pullRequestNews says whether the write of after over before is news of the pull request: the
// daemon's judgement of it changed (classify.JudgementChanged — its head, the head it checked,
// its failing and cancelled checks, its check runs, the commit statuses of the head it checked,
// and the settlement fence those were read from), its head run opened or closed, the pushes it is
// still holding changed, or one of the facts GitHub reports about the pull request itself
// changed: its state, the branch it merges into, the newest deciding review, GitHub's
// mergeability verdict and the merge state beside it, the head the daemon holds conflicting, and
// the merge commit.
//
// GitHub's merge state is named for the reason its mergeability is, and the two are read from
// one answer: the state says whether GitHub would merge this head now, which the tri-state
// cannot, and it is what an approval standing on the head waits for (review.go's reviewRound). A
// read that moves it is GitHub answering something other than it answered last time — a check
// the base requires that has since run, a base that has moved under the head — and the ones that
// hold an approved head are told to the architect and the reviewer. So a read that changes the
// state alone and a read that changes the verdict beside it are one kind of fact, and are marked
// alike. The base the pull request merges into is named for the same reason: a pull request
// retargeted onto another branch, and the first read to fill the base of one opened before the
// record kept one, each leave the record holding something of GitHub's it did not hold before.
//
// What it leaves out is every part of the row that is the daemon's own bookkeeping of a fact it has
// already taken: the moves a push spends as it is reconciled (record.PullRequest.Moves,
// classify.ApplyPushDropping), GitHub's clock of its last change to the pull request
// (HeadUpdatedAt), and the commit the latest push left the base at (BaseMoved), which is a fact of
// the base branch and says only which base the recorded mergeability was read against — the push
// that writes it is no news of the pull request (basePush), and the read that clears it clears a
// note the daemon left itself. A redelivered webhook, and a webhook of a push or a settlement one
// of the daemon's own passes rebuilt first, write those and nothing else; marked as movements they
// would refresh the quiet time of a tree that has not moved since its work ended, and that tree
// would never be found (record.QuietTrees). The moment of the daemon's last answering read
// (StateReadAt) is left out too: a read that only confirms what is recorded writes that field
// alone, and it says how old the daemon's knowledge of the head is, never that the pull request
// moved. Clearing it is no news on its own account either: a write that clears it is judged by what
// else it changes (record.PullRequest.StateReadAt says what stamps, clears and carries it). The
// daemon's own suites hold that line: a late push webhook is asserted to change nothing of the
// issue record (internal/daemon's lateWebhookPushDecidesNothing), and a settlement that decides
// nothing — the listener's redelivery and its settlement of a commit that is not the head while a
// head run is open, the one that closes that run among them — is asserted to move no issue
// (internal/admit's TestTheRecordKeepsWhenAnIssueLastMoved, its case of the listener's settlement
// that decides nothing). The same test holds that a merge-state read that only confirms what is
// recorded moves no issue either.
//
// Two fields are left out because they are the daemon's bookkeeping of its own reads and asks, not
// news of the pull request: the first conflicting read still waiting for its second
// (record.PullRequest.ConflictRead) and the merge forward the daemon asked for (MergeForward). A
// read that writes or releases the first read writes GitHub's verdict with it, which is named
// above whenever it changed, and the confirmation writes the head the daemon holds conflicting,
// which is named too; the ask is the daemon's own act on a conflict it already recorded, its
// landing rides on the synchronize that moved the head, which is named above, its clearing on a
// move of the issue or its leave, each a movement of its own, and the end of a second read that
// decided nothing (workflow's conflictConfirmDone) is a note the daemon leaves itself, as
// clearing BaseMoved is.
//
// A field added to record.PullRequest later is not news to this test until it is named here. The
// direction that costs something is this one — an unnamed field that is news leaves a tree
// reading quieter than it is, which is one notice to a controller — while naming a field that is
// not news loses the stopped tree the measure exists to find.
func pullRequestNews(before, after record.PullRequest) bool {
	return classify.JudgementChanged(before, after) ||
		(before.Run == nil) != (after.Run == nil) ||
		!slices.Equal(before.Pushes, after.Pushes) ||
		before.State != after.State ||
		before.Base != after.Base ||
		before.ReviewSeen != after.ReviewSeen ||
		before.Mergeability != after.Mergeability ||
		before.MergeState != after.MergeState ||
		!classify.SameCount(before.ReviewsRequested, after.ReviewsRequested) ||
		before.HeadChecks != after.HeadChecks ||
		before.ConflictingHead != after.ConflictingHead ||
		before.MergeSHA != after.MergeSHA
}

// pullRequestOpened records the pull request a branch opened, and a reopen is the same pull
// request: it keeps its newest review, which orders every review it will have, and its pushes and
// head run, which are facts about commits. A reopen at
// another head than the recorded one - commits pushed while the pull request was closed, which no
// synchronize reports - is judged as a synchronize to that head would be
// (classify.AdvancePullRequestHead). A reopen keeps the record's merge forward too, and at a head
// its open ask was not made of records the merge landing, as that synchronize would
// (mergeForwardLanded). Where the merge of the head is still owed, it queues the ask for a launch
// it did not reach and the hold for the worker the merge keeps waiting (askAtReopen). A new generation
// deletes a pull request that is not open, and all of them with it. An issue that waits to close on
// its recorded merge (waitsToCloseOnMerge: one that awaits its merge, and a parent held for its
// children, whose release leads it into merging, which takes that merge), or that waits in
// verifying on it, keeps that merge: GitHub never sends the merge again, so a pull request opened
// from its branch is not recorded, while an issue set back to todo reruns and its branch's new pull
// request replaces the merged one. The pull request is the row of its branch
// (record.Store.PutPullRequest), so it is recorded for the task whose branch it is
// (record.PullRequest.Task), and the row it is judged against is the one it replaces, its branch's,
// read whole (record.Store.PullRequestOnBranch): the pull request of one task of an issue never
// takes the place of another's. Whether the issue waits on its merge, and whether the opened lets
// an implementation move, are read on that task's scope (pullRequestScope), never on the phase the
// issue's tasks derive: the merge it waits on is the task's, and the implementer's completion it
// moves on is the task's.
//
// It is recorded only on the issue's own branch (claim.IssueBranch) or on a branch that a task of
// the issue's plan at its generation holds (record.StoredPlan.TaskOfBranch). A branch of a task's
// shape that no task holds is still the issue's (issueForBranch), but a pull request on it is no
// task's: recorded, every later event of it would find the row by its number and act on the issue
// with it, a merge closing an issue of one task while its own pull request is open. So it is
// logged and records nothing, and no later event of it finds a row.
func (e *Engine) pullRequestOpened(ctx context.Context, tx pgx.Tx, fact intake.PullRequestOpened) (intake.Result, error) {
	issue, err := e.issueForBranch(ctx, tx, fact.Repo, fact.Branch)
	if err != nil || issue == nil {
		return intake.Result{}, err
	}
	stored, err := e.store.Plan(ctx, tx, issue.Key, issue.Generation)
	if err != nil {
		return intake.Result{}, err
	}
	if fact.Branch != claim.IssueBranch(issue.Key) {
		held := false
		if stored != nil {
			_, held = stored.TaskOfBranch(issue.Key, fact.Branch)
		}
		if !held {
			e.logOnCommit(ctx, "workflow: a pull request opened on a branch no task of its issue holds is not recorded",
				"issue", issue.Key, "generation", issue.Generation, "branch", fact.Branch, "pull_request", fact.Number)
			return intake.Result{}, nil
		}
	}
	pr := record.PullRequest{Issue: issue.Key, Repo: fact.Repo, Number: fact.Number, Branch: fact.Branch, Base: fact.Base, HeadSHA: fact.HeadSHA,
		HeadUpdatedAt: fact.UpdatedAt, Failing: []string{}, State: record.PullRequestOpen}
	s, err := pullRequestScopeIn(*issue, stored, pr)
	if err != nil {
		return intake.Result{}, err
	}
	recorded, err := e.store.PullRequestOnBranch(ctx, tx, issue.Key, fact.Branch)
	if err != nil {
		return intake.Result{}, err
	}
	// An opened or reopened older than the recorded pull request's clock is a late redelivery,
	// whichever pull request it names: a branch can carry a newer pull request after a merge or a
	// park and rerun, and an earlier one's late event must not replace it. The workflow keeps one
	// pull request per branch and assumes one is open at a time; two open at once from one branch,
	// on different bases, are not modelled, and this fence can then keep the earlier one, whose
	// close still tells the architect.
	if recorded != nil && classify.LateLifecycle(fact.UpdatedAt, recorded.HeadUpdatedAt) {
		return intake.Result{}, nil
	}
	// A new generation deletes a pull request that is not open and keeps its clock
	// (record.Store.ClearedPullRequestClock), so an opened or reopened of it no newer than that
	// clock - late, or replayed from a message the intake gave up on, however late - finds no row
	// for the fence above and would bring it back open at the head it had then. It records nothing.
	// A reopen newer than the clock is a person reopening it since, and applies. The clock is read
	// under the name the fact carries and then under the other name of a configured rename
	// (ghrepo.Under): its row keeps the name it was cleared under until the one-time rename pass
	// writes the pair's `to` over it with the issue's other rows (record.RenameIssueRepository). A
	// clock missing on either side fences nothing, as LateLifecycle's does.
	if recorded == nil {
		cleared, err := ghrepo.Under(e.cfg.RepositoryRenames, fact.Repo, func(name string) (time.Time, error) {
			return e.store.ClearedPullRequestClock(ctx, tx, name, fact.Number)
		})
		if err != nil {
			return intake.Result{}, err
		}
		if !fact.UpdatedAt.IsZero() && !cleared.IsZero() && !fact.UpdatedAt.After(cleared) {
			e.logOnCommit(ctx, "workflow: a late opened of a pull request a new generation cleared records nothing",
				"issue", issue.Key, "repo", fact.Repo, "pull_request", fact.Number, "updated_at", fact.UpdatedAt, "cleared_clock", cleared)
			return intake.Result{}, nil
		}
	}
	// A merge into another issue's branch (record.PullRequest.MergedIntoIssueBase) is no merge of
	// the issue, so the issue waits on no merge of it, and a later pull request from its branch is
	// recorded as any other. The merge and the wait are those of the task whose branch it is (s):
	// the copy of the task that merges stands in verifying while its issue does (scopeStanding). A
	// parent held for its children waits on the merge too (waitsToCloseOnMerge): the release of its
	// hold leads it into merging, which takes the merge already made.
	if record.IssueMerged(recorded) && recorded.Number != fact.Number &&
		(waitsToCloseOnMerge(s.issue) || s.issue.Phase == phase.Verifying) {
		e.logOnCommit(ctx, "workflow: a pull request opened from a branch whose issue waits to close on its merge is not recorded",
			"issue", issue.Key, "merged", recorded.Number, "opened", fact.Number)
		return intake.Result{}, nil
	}
	reopened := false
	if recorded != nil && e.sameRepository(recorded.Repo, fact.Repo) && recorded.Number == fact.Number {
		// GitHub sends opened once per pull request, so an opened for one already recorded is a
		// redelivery whatever its clock; a reopen's clock is left to the fence above. GitHub never
		// reopens a merged pull request, so a reopen of one is older than the merge, which carries
		// no clock to fence it. A reopen of the pull request the record holds open, at the record's
		// clock or before it, is the reopen that opened it delivered again - its webhook after the
		// pass applied its read, or a redelivery - since a close between the two would have closed
		// the record: applied again it would start the CI settlement afresh and disarm auto-merge
		// once more. A reopen newer than an open record follows a close that never arrived, and
		// applies.
		if !fact.Reopened || recorded.State == record.PullRequestMerged ||
			(recorded.State == record.PullRequestOpen && !fact.UpdatedAt.After(recorded.HeadUpdatedAt)) {
			return intake.Result{}, nil
		}
		// The reopen keeps the pushes - facts about commits - and the head run, so a push that
		// arrives after the reopen settles the move the reopen made as it would have had it
		// arrived first (classify.Reopen); the check fence is emptied. It keeps what the record
		// remembers of the heads settled before (record.PullRequest.SettledHeads), so the next
		// settlement of the head it reopens at is weighed against that head's fence as it stood
		// before the close, and an earlier one, delivered late, is still stale (classify's
		// SettlementFor). The head is the one the reopen leaves: the fact's, or the recorded one
		// where the fact names none, as a reopen the daemon applies from GitHub's REST answer can
		// (daemon's issuePullRequest, intake.OpenedRead), so the record stands where its run
		// replays to.
		carried := classify.Reopen(*recorded, fact.HeadSHA)
		pr.HeadSHA, pr.ReviewSeen = carried.HeadSHA, recorded.ReviewSeen
		pr.Pushes, pr.Moves, pr.Run, pr.SettledHeads = carried.Pushes, carried.Moves, carried.Run, carried.SettledHeads
		// Keep a delivered notice if the same head reopens. A queued notice may have ended
		// when the pull request closed, so a fresh conflict confirmation can assign it again.
		if notice := recorded.ConflictNotice; notice != nil && notice.Delivered && notice.Head == pr.HeadSHA {
			pr.ConflictNotice = notice
		}
		// The reopen keeps the base and the push onto it the next read still owes an answer for: a
		// pull request reopens onto the base it was opened on, and a fact that names none (a
		// listener that predates the field) must not forget the recorded one.
		pr.BaseMoved = recorded.BaseMoved
		if pr.Base == "" {
			pr.Base = recorded.Base
		}
		pr.HeadUpdatedAt = classify.LatestClock(recorded.HeadUpdatedAt, fact.UpdatedAt)
		// The reopen keeps the record's merge forward (record.PullRequest.MergeForward): the ask, the
		// merges that landed before it in the same stretch of work (Earlier), which the completion
		// fence reads, and the launch it was last told (SentLaunch), which the delivery of its next
		// row reads. A close does not stop a merge already running in the workspace. Dropping the
		// ask here would leave the next conflicting read to ask a second time.
		pr.MergeForward = recorded.MergeForward
		reopened = true
	}
	if err := e.putPullRequest(ctx, tx, pr); err != nil {
		return intake.Result{}, err
	}
	if reopened {
		// A head pushed while closed is the merge landing a synchronize would have recorded.
		// Record it first so the reopen only requeues an ask and hold for a merge still owed. Both
		// are read on the scope of the task whose branch the pull request is on
		// (pullRequestScopeIn), as every fact of a pull request is.
		if err := e.mergeForwardLanded(ctx, tx, s, &pr); err != nil {
			return intake.Result{}, err
		}
		if err := e.askAtReopen(ctx, tx, s.issue, pr); err != nil {
			return intake.Result{}, err
		}
	}
	if s.issue.Phase != phase.Implementing {
		// A reopen lands under whatever phase the task stands in, a reviewing round with an
		// approval standing among them, and GitHub recomputes the merge state of a pull request
		// it reopens; the read for it is asked for once, after this handler (Apply's
		// askMergeState).
		return intake.Result{}, nil
	}
	return intake.Result{}, e.heldImplementationReady(ctx, tx, s, &pr, !fact.ForCompletion)
}

// pullRequestSynchronized records the pull request's new head and what the move leaves standing
// (classify.AdvancePullRequestHead). It reads no CI result: a settlement moves nothing, in any
// phase, and the roles that work the issue were told what it said when it arrived (checks,
// dispatch://INFRA-714/spec R1). In reviewing the head's arrival re-asks the round (settleRound):
// any push may change code, so an approval of the previous head does not approve the new one
// (classify.ApprovalStands), whether the push that left it is known yet or not. The push's own
// handler re-asks it again when it arrives, and a round stuck the same way at the same head is
// told once (stuckAs). A synchronize that moves nothing - a redelivery, or one carrying no head -
// changes nothing the round reads, and applies and re-asks nothing. A synchronize of a pull
// request recorded merged changes nothing either: GitHub synchronizes only an open pull request,
// so one observed after the merge is older than it, a late redelivery the merge's missing clock
// cannot fence, as a close or a reopen of a merged pull request is (closed, pullRequestOpened). A
// synchronize that moves no head because it is older than the newest applied
// (classify.LateLifecycle, by GitHub's clock alone, as the release before), or because it returned
// the branch to the recorded head, still names the push its move took, by its sender, while a head
// run is open (classify.NameMove): an arrival whose synchronize said it moved from a head the
// record never held waits for it. Late, it records that alone, and moves and sets nothing else. In
// implementing a head that arrives at the commit the implementer's held completion reports is the
// pull request that completion waited for, and a head it moves to at any other commit moves
// nothing and is told to the architect (heldImplementationReady).
//
// A head that moves off the one a merge forward was asked of is that merge landing, in whatever
// phase the issue stands (mergeForwardLanded, dispatch://INFRA-4374 R1): the record keeps the new
// head as the merge's, and the phase's worker is told. It is recorded before the phase's own
// handling below, which goes on as it would for any move.
func (e *Engine) pullRequestSynchronized(ctx context.Context, tx pgx.Tx, fact intake.PullRequestSynchronized) (intake.Result, error) {
	pr, err := e.pullRequestByBranch(ctx, tx, fact.Repo, fact.Branch)
	if err != nil || pr == nil || pr.State == record.PullRequestMerged {
		return intake.Result{}, err
	}
	prior := *pr
	named := record.Named{Before: fact.Before, SHA: fact.HeadSHA, Sender: fact.Sender, At: fact.UpdatedAt}
	if classify.LateLifecycle(fact.UpdatedAt, pr.HeadUpdatedAt) {
		if *pr = classify.NameMove(*pr, named); pr.Run == prior.Run {
			return intake.Result{}, nil
		}
		return intake.Result{}, e.putPullRequest(ctx, tx, *pr)
	}
	// GitHub names the base on every pull-request event, so a synchronize is also where a base
	// retargeted on GitHub reaches the record; one that names none (a listener that predates the
	// field, or the daemon's own read of the head) leaves the recorded base as it is, for the
	// daemon's next read of the pull request to fill. A late synchronize - a redelivery, or one
	// replayed from a message the intake gave up on, however late - records no base, even where it
	// names the move a head run waits for above: the base it names is the one the pull request had
	// when it was sent, which a newer event may have retargeted since.
	if fact.Base != "" {
		pr.Base = fact.Base
	}
	arrival := classify.Arrival{Before: fact.Before, Sender: fact.Sender, At: fact.UpdatedAt}
	moved := classify.MovesBy(*pr, fact.HeadSHA)
	if moved {
		*pr = classify.AdvancePullRequestHead(*pr, arrival, fact.HeadSHA)
	} else {
		*pr = classify.NameMove(*pr, named)
	}
	pr.HeadUpdatedAt = classify.LatestClock(pr.HeadUpdatedAt, fact.UpdatedAt)
	if err := e.putPullRequest(ctx, tx, *pr); err != nil {
		return intake.Result{}, err
	}
	s, ok, err := e.issueOfPullRequest(ctx, tx, *pr)
	if err != nil || !ok {
		return intake.Result{}, err
	}
	issue := &s.issue
	if moved {
		if err := e.mergeForwardLanded(ctx, tx, s, pr); err != nil {
			return intake.Result{}, err
		}
	}
	switch issue.Phase {
	case phase.Reviewing:
		// A head that moved re-asks the round, whether its push is recorded yet or not: any push
		// may change code, so an approval of the head before it does not approve this one. GitHub
		// recomputes the merge state of a pull request whose head moved, and the read for it is
		// asked for after this handler (Apply's askMergeState).
		if !moved {
			return intake.Result{}, nil
		}
		return intake.Result{}, e.reaskRound(ctx, tx, s, pr, prior, byPush)
	case phase.Implementing:
		return intake.Result{}, e.heldImplementationReady(ctx, tx, s, pr, moved)
	}
	return intake.Result{}, nil
}

// push records a push to the pull request's branch (classify.ApplyPushDropping) and re-asks the
// review round (reaskRound). It records nothing for a push whose After is record.NoCommit: that is
// GitHub's deletion of the branch, which names no code. intake's decodePush makes no fact of a
// deletion, and this test holds for a Push from any other source too. It records nothing for a
// push to a pull request recorded merged either, since the merge has landed: a push after it is
// not code that merged, and once the merge named its head that head is final (merged). The limit
// is a merge that names no head, which no source sends in this release (intake's decodePullRequest
// and daemon's mergeQueueRead both name it): a push made before such a merge but delivered after
// it is not recorded, so it does not take back an approval of the head the record holds, although
// it may be the code that merged.
func (e *Engine) push(ctx context.Context, tx pgx.Tx, fact intake.Push) (intake.Result, error) {
	if fact.After == record.NoCommit {
		return intake.Result{}, nil
	}
	pr, err := e.pullRequestByBranch(ctx, tx, fact.Repo, fact.Branch)
	if err != nil || pr == nil || pr.State == record.PullRequestMerged {
		return intake.Result{}, err
	}
	prior := *pr
	var dropped classify.Dropped
	*pr, dropped = classify.ApplyPushDropping(*pr, record.ClassifiedPush{SHA: fact.After, Before: fact.Before,
		ByReviewApp: e.byReviewApp(fact.Pusher), Sender: fact.Sender})
	if err := e.putPullRequest(ctx, tx, *pr); err != nil {
		return intake.Result{}, err
	}
	// Past its bound the record lets the oldest push waiting for a link go (classify.ApplyPush): a
	// webhook behind it never arrived, and the move it would have linked into is judged without it.
	// A move past its bound on the pushes of its two heads made again lets the oldest go too: the
	// next arrival by that move takes the oldest kept. Past the bound on pushes of the same two heads
	// on their way, before their move is made, the oldest after the first goes.
	for _, gone := range dropped.Waiting {
		e.warnOnCommit(ctx, "workflow: a pull request holds the most pushes waiting for a link; the oldest is let go",
			"issue", pr.Issue, "pullRequest", pr.Number, "before", gone.Before, "after", gone.SHA)
	}
	if gone := dropped.Repeat; gone != nil {
		e.warnOnCommit(ctx, "workflow: a move holds the most pushes of its two heads made again; the oldest is let go",
			"issue", pr.Issue, "pullRequest", pr.Number, "before", gone.Before, "after", gone.SHA)
	}
	if gone := dropped.Copy; gone != nil {
		e.warnOnCommit(ctx, "workflow: a pull request holds the most pushes of the same two heads on their way; the oldest after the first is let go",
			"issue", pr.Issue, "pullRequest", pr.Number, "before", gone.Before, "after", gone.SHA)
	}
	// A push changes which settlement stands for the head, and that moves nothing: a CI result
	// moves no issue, and the roles that work it were told what the settlement said when it
	// arrived (checks, dispatch://INFRA-714/spec R1). In reviewing the push can be what shows the
	// head the reviewer approved is about to be replaced, so the round is settled again; the
	// round's re-ask is reviewing's alone.
	s, ok, err := e.issueOfPullRequest(ctx, tx, *pr)
	if err != nil || !ok {
		return intake.Result{}, err
	}
	return intake.Result{}, e.reaskRound(ctx, tx, s, pr, prior, byPush)
}

// reaskRound re-asks the review round of s's task (settleRound) after a fact that changed the pull
// request - a push, the head it left arriving, GitHub's merge state, the merge - with by the
// fact's summary. pr is the pull request as the fact left it, and prior is the pull request as
// the fact found it. The round as prior had it is the before a round stuck the same way is
// deduped against (stuckAs), so a fact at the head the round was already told stuck at tells
// nothing again. An issue outside reviewing has no round to re-ask, and nothing is read for it.
func (e *Engine) reaskRound(ctx context.Context, tx pgx.Tx, s TaskScope, pr *record.PullRequest, prior record.PullRequest, by string) error {
	issue := s.issue
	if issue.Phase != phase.Reviewing {
		return nil
	}
	reviewer, err := e.phaseRowOn(ctx, tx, issue, s.walk, claim.RoleReviewer)
	if err != nil {
		return err
	}
	_, err = e.settleRound(ctx, tx, s, reviewer, pr, e.reviewRound(issue, reviewer, &prior), by)
	return err
}

// merged records the pull request merged, with its merge commit, whatever the issue's phase, and,
// where it is the issue's merge, the pull request of its task that merges, the issue's merge
// snapshot on its own row (record.Store.PutMergeSnapshot: the pull request, its final head, the
// merge commit, the base it merged into, the repository the fact names and GitHub's merged_at),
// whichever row of the table the merge then takes. Every handler of a fact of a pull request reads
// the task whose branch it is on (pullRequestScope), so the merge is taken on that task's copy of
// the issue (awaitsMerge; closeMerged), which only the task that merges walks to merging: one in
// merging, where the merger merges and the
// merge is what ends that phase, and one held from merging, by a failed merger's claim, an
// escalation, its owner's stop of its task at its merge or the upgrade's data move, since the merge
// is the one fact GitHub never sends again. A merge before merging is the architect's to act on, as
// the shipped daemon routes it: it is told, and the merge is taken once the issue reaches merging
// (transition, through startMove). So is a merge while a parent is held from merging for its
// children, which awaits no merge (awaitsMerge): the release of that hold moves it into merging,
// which takes the merge (StartHeldRetro, through startMove). A merge into the branch of another
// issue's pull request (OtherIssueBase) is no merge of the issue: it records the pull request
// merged with that decision (record.PullRequest.MergedIntoIssueBase), writes no merge snapshot,
// and tells the owning architect once (otherIssueBaseReason). It takes no merge, here or at a
// later move into merging (mergeClosesAtMove), moves no phase and settles no review round. In
// each case, a merge advances production checks waiting for its branch: they open when a later
// merge reaches the default branch or a base that is not another issue's branch. A redelivered
// merge changes nothing.
//
// It records the head the merge names, as a close does (closed). A synchronize or a push of that
// head can be lost or wait behind a backlog, and after the merge nothing else moves the record's
// head: the synchronize handler drops a merged record, and the daemon's reads follow only an open
// pull request's head (daemon's followHead). It then drops the pushes the record holds, since the
// head the merge names is final and no push from it is code on its way (classify.CodeOnItsWay). A
// merge that names no head leaves the recorded head and its pushes.
//
// It then tells the architect of each open pull request that the record holds on the merged pull
// request's branch, whose issue is the daemon's own on that repository and project (tellBaseMerged,
// through ownPullRequest), that its base merged (record.BaseMergedNotice; validNoticeKinds says
// why), before the close or the pr-merged notice and in every phase, merging included. It tells
// them once for each merge: a redelivered merge finds the pull request recorded merged and tells
// nobody again.
//
// A merge during a parent's wait on its children leaves the held start where it stands: the
// return from that wait reads the merge and keeps the path of a merged pull request, back to the
// very start it held (ReturnFromChildren, dispatch://INFRA-3320 R12).
//
// In reviewing, after the architect's notice, the merge settles the review round (settleRound):
// an approval that stands on the head the pull request merged at ends the round and moves the
// issue to its task's next step (accepting, in the default steps), since a merged pull request
// leaves the round nothing to wait on (reviewRound). A person's approval
// (record.ReviewDecision.Person) still waits for the reviewer's completion at that head first.
// Without this, an approval that came before
// the merge would hold the issue in
// reviewing: no read of the merged pull request ever comes (mergeStateOwed), and once the
// reviewer has completed no other fact settles the round. An approval of a head other than the
// one the merge names ends no round: once its reviewer has completed, the round is stuck on other
// code (stuckApprovedOtherCode), and the architect is told once.
func (e *Engine) merged(ctx context.Context, tx pgx.Tx, fact intake.PullRequestMerged) (intake.Result, error) {
	pr, err := e.pullRequest(ctx, tx, fact.Repo, fact.Number)
	if err != nil || pr == nil || pr.State == record.PullRequestMerged {
		return intake.Result{}, err
	}
	prior := *pr
	if fact.HeadSHA != "" {
		if fact.HeadSHA != pr.HeadSHA {
			*pr = classify.AdvancePullRequestHead(*pr, classify.Arrival{}, fact.HeadSHA)
		}
		pr.Pushes = nil
	}
	pr.State, pr.MergeSHA, pr.MergedAt = record.PullRequestMerged, fact.MergeSHA, fact.MergedAt
	if fact.Base != "" {
		pr.Base = fact.Base
	}
	issue, err := e.store.Issue(ctx, tx, pr.Issue)
	if err != nil || issue == nil {
		return intake.Result{}, err
	}
	base, err := e.OtherIssueBase(ctx, tx, issue.DefaultBranch, pr)
	if err != nil {
		return intake.Result{}, err
	}
	pr.MergedIntoIssueBase = base != nil
	if err := e.putPullRequest(ctx, tx, *pr); err != nil {
		return intake.Result{}, err
	}
	if err := e.tellBaseMerged(ctx, tx, *pr); err != nil {
		return intake.Result{}, err
	}
	s, err := pullRequestScope(ctx, e.store, tx, *issue, *pr)
	if err != nil {
		return intake.Result{}, err
	}
	issue = &s.issue
	if pr.MergedIntoIssueBase {
		var path stackedCheckPath
		if issue.Phase != phase.Done {
			path, err = e.stackedMergePath(ctx, tx, pr, base)
			if err != nil {
				return intake.Result{}, err
			}
		}
		if err := e.notice(ctx, tx, issue.Key, record.Notice{Kind: record.PRMergedIntoBaseNotice, Role: claim.RoleArchitect,
			Reason: otherIssueBaseReason(*issue, pr, path, e.checkRole() != "")}); err != nil {
			return intake.Result{}, err
		}
		return intake.Result{}, e.openStackedChecks(ctx, tx, issue.Project, pr)
	}
	// The issue's merge is the pull request of its task that merges (Walk.Merges: the task of a run
	// with no plan rows, the one task of a plan of one, and the one task no task needs), which the
	// scope reads (pullRequestScope). This handler writes the issue's merge snapshot only for the
	// merge of that task, and takes only that merge (closeMerged): a merged pull request of a task
	// another task needs is no merge of the issue, and the architect is told of it below as of a
	// merge outside merging, since that task's line holds no merging. The store writes the snapshot
	// too, and filters no row by its task's merge (record.PullRequest.merges, which
	// record.Store.PullRequestsOf reads). record.Store.PutPullRequest saves the merge of the merged
	// row it replaces on a branch with another number, whatever that row's task. The clear saves the
	// merge of one merged row it deletes (record's clearPullRequests): clearedMerge prefers the row
	// of the task that merges among several, and takes a lone merged row of any task. Both save the
	// merge of the task that merges only because plan.Supported refuses a plan of more than one
	// task, so every merged row of an issue is that task's row. The take of a merge (closeMerged)
	// fills the fields the snapshot lacks too, the whole merge where the issue holds none, for a
	// merge a release before recorded on the pull request's row alone, which the move into merging
	// and the boot's sweep (sweepMerged) take: it fills them from the merged row of the task that
	// merges (completeSnapshotFromRow), and never from a row that merged into another issue's
	// branch (record.PullRequest.MergedIntoIssueBase).
	if s.walk.Merges {
		merge := record.Merge{Number: pr.Number, Head: pr.HeadSHA, SHA: fact.MergeSHA, Base: pr.Base, Repo: fact.Repo, MergedAt: fact.MergedAt.UTC()}
		written, err := e.store.PutMergeSnapshot(ctx, tx, pr.Issue, merge)
		if err != nil {
			return intake.Result{}, err
		}
		// The issue is read again, and the scope taken again on it, on the plan the scope above
		// read (pullRequestScopeIn): the snapshot is a field of the issue's row (record.Issue.Merge),
		// which the put of the pull request may also have written, and the move below reads it on
		// the scope's copy. The write of the snapshot writes no plan row.
		fresh, err := e.store.Issue(ctx, tx, pr.Issue)
		if err != nil || fresh == nil {
			return intake.Result{}, err
		}
		if s, err = pullRequestScopeIn(*fresh, s.plan, *pr); err != nil {
			return intake.Result{}, err
		}
		issue = &s.issue
		// The merge of the issue's current pull request is its newest (PutMergeSnapshot's one case),
		// so a snapshot that refuses it and names another merge is a record this release cannot
		// judge the close on: the close would read the checks at that other merge commit. Say so
		// rather than go on.
		if !written && (issue.Merge.Number != pr.Number || issue.Merge.SHA != fact.MergeSHA) {
			return intake.Result{}, fmt.Errorf("record the merge of %s's pull request #%d at %s: the snapshot of #%d at %s refused it",
				issue.Key, pr.Number, fact.MergeSHA, issue.Merge.Number, issue.Merge.SHA)
		}
	}
	if awaitsMerge(*issue) {
		if err := e.closeMerged(ctx, tx, s, pr); err != nil {
			return intake.Result{}, err
		}
	} else {
		if err := e.notice(ctx, tx, issue.Key, record.Notice{Kind: "pr-merged", Role: claim.RoleArchitect,
			Reason: fmt.Sprintf("pull request #%d merged while %s was in %s, not merging", pr.Number, issue.Key, issue.Phase)}); err != nil {
			return intake.Result{}, err
		}
		if err := e.reaskRound(ctx, tx, s, pr, prior, byMerge); err != nil {
			return intake.Result{}, err
		}
	}
	return intake.Result{}, e.openStackedChecks(ctx, tx, issue.Project, pr)
}

// OtherIssueBase returns the recorded pull request whose head is pr's non-default base and
// whose issue differs from pr's in the same repository, regardless of pull request state.
// It returns nil if either branch name is unknown or no such pull request is recorded. It is the
// one judge of whether a merge went into another issue's branch: merged records its answer on the
// merged pull request (record.PullRequest.MergedIntoIssueBase), which every later reader of that
// row reads, and the daemon's merge read asks it of each merged candidate GitHub answers.
func (e *Engine) OtherIssueBase(ctx context.Context, tx pgx.Tx, defaultBranch string, pr *record.PullRequest) (*record.PullRequest, error) {
	if pr.Base == "" || defaultBranch == "" || pr.Base == defaultBranch {
		return nil, nil
	}
	base, err := e.pullRequestRowByBranch(ctx, tx, pr.Repo, pr.Base)
	if err != nil || base == nil || base.Issue == pr.Issue {
		return nil, err
	}
	return base, nil
}

type stackedCheckPath struct {
	carrier   *record.PullRequest
	waitFor   string
	after     time.Time
	older     bool
	unordered bool
}

// stackedMergePath follows consecutive, later merges until one reaches a base that is not
// another issue's branch, or a branch still needs to merge. Strictly increasing merge times
// also stop a cycle.
// If the recorded merge is older or its time cannot order it after this merge, the change waits
// for that branch to merge again.
// If firstBase is non-nil, the first step uses that row instead of reading it again.
func (e *Engine) stackedMergePath(ctx context.Context, tx pgx.Tx, pr, firstBase *record.PullRequest) (stackedCheckPath, error) {
	for pr.Base != "" && !pr.MergedAt.IsZero() {
		if !pr.MergedIntoIssueBase {
			return stackedCheckPath{carrier: pr}, nil
		}
		next := firstBase
		firstBase = nil
		if next == nil {
			var err error
			next, err = e.pullRequestRowByBranch(ctx, tx, pr.Repo, pr.Base)
			if err != nil {
				return stackedCheckPath{}, err
			}
		}
		if next == nil || next.State != record.PullRequestMerged {
			return stackedCheckPath{waitFor: pr.Base, after: pr.MergedAt}, nil
		}
		if !next.MergedAt.IsZero() && next.MergedAt.Before(pr.MergedAt) {
			return stackedCheckPath{waitFor: pr.Base, after: pr.MergedAt, older: true}, nil
		}
		if !next.MergedAt.After(pr.MergedAt) {
			return stackedCheckPath{waitFor: pr.Base, after: pr.MergedAt, unordered: true}, nil
		}
		pr = next
	}
	return stackedCheckPath{}, nil
}

// openStackedChecks advances only closes waiting for the branch that merged. An intermediate
// merge can move the wait to another branch; a merge with no other issue's branch as its base
// spends it. Each wait is moved or spent on the row that holds it (StackedCheckWait.Branch),
// the issue's merged pull request, and on no other task's.
func (e *Engine) openStackedChecks(ctx context.Context, tx pgx.Tx, project string, merged *record.PullRequest) error {
	if merged.Branch == "" || merged.Base == "" || merged.MergedAt.IsZero() {
		return nil
	}
	waits, err := e.store.StackedCheckWaits(ctx, tx, project, merged.Repo, merged.Branch)
	if err != nil {
		return err
	}
	if other, ok := e.cfg.RepositoryRenames.Partner(merged.Repo); ok {
		also, err := e.store.StackedCheckWaits(ctx, tx, project, other.String(), merged.Branch)
		if err != nil {
			return err
		}
		waits = append(waits, also...)
	}
	for _, wait := range waits {
		if !merged.MergedAt.After(wait.After) {
			continue
		}
		issue, err := e.store.Issue(ctx, tx, wait.Issue)
		if err != nil {
			return err
		}
		if issue == nil || issue.Project != project || issue.Phase != phase.Done || issue.Status != record.DoneStatus ||
			!e.sameRepository(issue.GitHubRepo, merged.Repo) {
			continue
		}
		path, err := e.stackedMergePath(ctx, tx, merged, nil)
		if err != nil {
			return err
		}
		if path.carrier == nil && path.waitFor == "" {
			continue
		}
		if err := e.store.SetStackedCheckWait(ctx, tx, wait.Issue, wait.Branch, path.waitFor, path.after); err != nil {
			return err
		}
		if path.carrier == nil {
			continue
		}
		wake := false
		if !claim.IsTreeRoot(issue.Key, issue.Tree) {
			wake, err = record.TreeLingers(ctx, e.store, tx, issue.Tree)
			if err != nil {
				return err
			}
		}
		if err := e.openCheck(ctx, tx, *issue, carriedMerge(*issue, *path.carrier), wake); err != nil {
			return err
		}
	}
	return nil
}

// tellBaseMerged writes one base-merged notice (record.BaseMergedNotice; validNoticeKinds says why)
// on the issue of each open pull request that the record holds on the branch of merged, a pull
// request whose merge has just been recorded: the notice names both pull requests and their
// issues, the merge commit and the branch, and reaches that issue's architect by the walk every
// notice of that issue takes. The pull requests are those the record holds open on that branch
// under the record's name of the repository, with an exact match
// (record.Store.OpenPullRequestsOnBase), as a push onto a base is read (basePush). A pull request
// whose issue is recorded on another repository is no pull request of this branch (ownPullRequest)
// and is told nothing; ownPullRequest also drops a pull request of another project's issue, since
// the daemon's store answers no issue of another project (the daemon's projectRecords). A branch
// the record holds no open pull request on tells nobody. It moves no phase, slot or hold: what the
// merged base means for the stacked work is its architect's to judge.
func (e *Engine) tellBaseMerged(ctx context.Context, tx pgx.Tx, merged record.PullRequest) error {
	stacked, err := e.store.OpenPullRequestsOnBase(ctx, tx, merged.Repo, merged.Branch)
	if err != nil {
		return err
	}
	for _, open := range stacked {
		own, err := e.ownPullRequest(ctx, tx, &open, merged.Repo)
		if err != nil {
			return err
		}
		if own == nil {
			continue
		}
		if err := e.notice(ctx, tx, own.Issue, record.Notice{Kind: record.BaseMergedNotice, Role: claim.RoleArchitect,
			Reason: fmt.Sprintf("pull request #%d of %s merged at %s, and pull request #%d of %s is still based on its branch %s",
				merged.Number, merged.Issue, merged.MergeSHA, own.Number, own.Issue, merged.Branch)}); err != nil {
			return err
		}
	}
	return nil
}

// otherIssueBaseReason tells the architect what the merge means for the default branch and
// how the issue leaves the workflow. A child's departure does not depend on the base merging.
func otherIssueBaseReason(issue record.Issue, pr *record.PullRequest, path stackedCheckPath, checksProduction bool) string {
	reason := fmt.Sprintf("Pull request #%d merged into `%s`. This merge closes nothing and moves no phase.", pr.Number, pr.Base)
	if issue.Phase == phase.Done {
		return reason + fmt.Sprintf(" The change reaches the default branch `%s` only if `%s` carries it there, directly or through later base merges.", issue.DefaultBranch, pr.Base) +
			" The issue was already done before this merge. Do not write its status."
	}
	reason += stackedDefaultBranchClause(issue.DefaultBranch, path, checksProduction)
	if checksProduction {
		reason += stackedCheckClause(issue.DefaultBranch, path)
	}
	if claim.IsTreeRoot(issue.Key, issue.Tree) {
		return reason + " " + endRootWords
	}
	return reason + " " + endChildWords
}

// stackedDefaultBranchClause gives the facts that the check clause does not say.
func stackedDefaultBranchClause(defaultBranch string, path stackedCheckPath, checksProduction bool) string {
	switch {
	case path.carrier != nil && !checksProduction:
		return fmt.Sprintf(" The change reached `%s` through pull request #%d's merge.", path.carrier.Base, path.carrier.Number)
	case path.older:
		return fmt.Sprintf(" The change will not reach the default branch `%s` through the recorded merge of `%s`: that branch merged before it received the change.",
			defaultBranch, path.waitFor)
	case path.unordered:
		return fmt.Sprintf(" Legion does not count the recorded merge of `%s` as carrying the change to the default branch `%s`: Legion cannot tell whether its recorded merge came before or after this merge (both merged in the same second or no merge time was recorded).",
			path.waitFor, defaultBranch)
	case path.waitFor != "" && !checksProduction:
		return fmt.Sprintf(" A later merge of `%s` can carry the change to the default branch `%s`, directly or through later base merges.", path.waitFor, defaultBranch)
	case path.carrier == nil && path.waitFor == "":
		return fmt.Sprintf(" Legion cannot confirm that this change reaches the default branch `%s` through the recorded merges.", defaultBranch)
	}
	return ""
}

func stackedCheckClause(defaultBranch string, path stackedCheckPath) string {
	switch {
	case path.carrier != nil:
		return fmt.Sprintf(" The production check uses pull request #%d's merge into `%s`.", path.carrier.Number, path.carrier.Base)
	case path.older || path.unordered:
		return fmt.Sprintf(" The production check waits for a later merge of `%s` that reaches `%s` or a branch not recorded for another issue's pull request, directly or through later base merges.", path.waitFor, defaultBranch)
	case path.waitFor != "":
		return fmt.Sprintf(" The production check waits for `%s` to merge into `%s` or a branch not recorded for another issue's pull request, directly or through later base merges.", path.waitFor, defaultBranch)
	default:
		return ""
	}
}

// closeMerged takes the merge of s's task, the task that merges (Walk.Merges), whose copy of the
// issue awaits it in merging (or is held from merging, a hold the move clears: a failed merger's
// claim, an escalation, a stopped task's or the upgrade's data move's), on its merged pull request
// pr, the issue's merge. Only that task walks a merge (plan.Line), so a pull request of a task
// another task needs never reaches it: its copy never stands in merging. In a tree that does not
// linger the move is the table's: the merge's row into verifying, where the close waits for
// anything, which is every merge, since no read of the checks made before it counts
// (enterVerifying), and its row into done where it waits for nothing (transition). The issues
// beneath it are a term of what the close waits for (record.CloseFacts.Beneath, which reads
// record.OpenBeneath), so it waits for them in verifying and holds no slot there; a child that
// waits in verifying is among them, though it holds neither the sign-off nor a parent's hold
// before its retro, which read record.WorkBeneath. A merge is the one fact GitHub never sends
// again, so one that lands while the tree lingers, where no transition runs, still stands the
// member in verifying: it writes what the move would that a lingering tree allows — the task done
// at its merge, the phase, the status testing, the stored wait, its document's row and the first
// read — and tells nobody child-closed, since the member has not closed. It retires nobody and
// suspends nothing: the linger's own rows already did. Its next change, if one comes, waits until
// the tree runs again (D10), and its close on its checks comes from the judge, as in a running
// tree (judgeClose). The boot's sweep takes a migrated issue's merge the same way (sweepMerged).
// Its callers never pass a merge recorded as one into another issue's branch
// (record.PullRequest.MergedIntoIssueBase): that merge is no merge of the issue, which stays where
// it stands. It first completes an incomplete merge snapshot from pr (completeSnapshotFromRow), so
// every reading of the close at this merge reads the merge the close will read.
func (e *Engine) closeMerged(ctx context.Context, tx pgx.Tx, s TaskScope, pr *record.PullRequest) error {
	// An issue held from merging is awaiting its merge still (awaitsMerge, the one
	// predicate written over that wait), and the move goes on from the phase itself, so every
	// row below reads one shape.
	if !awaitsMerge(s.issue) {
		return nil
	}
	// Only the copy in hand leaves the hold here: the task keeps its place, its merge, which a hold
	// keeps too (moveTask), and the move below writes the move to verifying or done.
	s.issue.Phase, s.issue.Hold = phase.Merging, nil
	if err := e.completeSnapshotFromRow(ctx, tx, &s.issue, pr); err != nil {
		return err
	}
	lingers, err := record.TreeLingers(ctx, e.store, tx, s.issue.Tree)
	if err != nil {
		return err
	}
	if !lingers {
		return e.transition(ctx, tx, s, TriggerPullRequestMerged, record.TaskPlace{}, record.PhaseRow{}, pr, "")
	}
	w := s.walk
	now := e.now()
	ended, err := e.mergedEntry(ctx, tx, &s, pr, now)
	if err != nil {
		return err
	}
	entering := s.issue
	entering.Phase = phase.Verifying
	view, err := e.closeWaitFrom(ctx, tx, entering, now)
	if err != nil {
		return err
	}
	row, ok := w.row(s.issue.Phase, TriggerPullRequestMerged, record.TaskPlace{}, Snapshot{Phase: s.issue.Phase, CloseWaits: !view.wait.Done()})
	if !ok {
		return nil
	}
	// The move out of merging ends the slot binding of its approval (enterVerifying ends it on the
	// table's move, and leave on a move to done): verifying holds no slot (record.MainRule), and a
	// binding left live there would mark a start in retro, an implementer's phase while the issue
	// waits (phase.RoleFor), for a slot no pass gives.
	if err := e.endSlotBinding(ctx, tx, &s.issue); err != nil {
		return err
	}
	status := PhaseStatus(row.To)
	if err := e.status(ctx, tx, s.issue, status, ""); err != nil {
		return err
	}
	// The merge ends the merge step the linger left open, passed: no transition runs in a lingering
	// tree, so this move names that end itself, as a move of the table does (nameMoveEnd). The task
	// is done at the merge, the merge row's own place (Row.ToPlace, TableOf), whether the member
	// waits in verifying or closes.
	if err := e.nameMoveEnd(ctx, w, s.issue, TriggerPullRequestMerged, placeNamed(row.ToPlace, row.To), record.PhaseRow{}); err != nil {
		return err
	}
	if err := e.moveTask(ctx, tx, &s, row.To, row.ToPlace, record.TaskDone); err != nil {
		return err
	}
	s.issue.Hold = nil
	if status != "" {
		s.issue.Status = status
	}
	if err := e.enterWait(&s.issue, view, ended, now); err != nil {
		return err
	}
	// The issue is written where its tasks put it (putScope): its task that merges done at its
	// merge, and the issue in verifying over that done (derivedStanding).
	issue, err := e.putScope(ctx, tx, &s)
	if err != nil {
		return err
	}
	e.logOnCommit(ctx, "workflow: a lingering tree's member waits in verifying at its merge", "issue", issue.Key, "tree", issue.Tree, "pullRequest", pr.Number, "status", issue.Status)
	return e.waitEntered(ctx, tx, issue, view, pr)
}

// closed records the pull request closed unmerged, which a re-admitted generation drops, and tells
// the architect, whose decision it is whether the work is reopened, reassigned, or cancelled, as the
// shipped daemon routes it. It records the head the close carries, which every synchronize before
// it left, and keeps the close's clock when it is the later one, so a reopen or a synchronize older
// than the close, redelivered late, changes nothing. A close that finds the pull request already
// closed records its head and clock too. When it is newer than the record, it is a second close
// whose reopen has not been delivered yet, and the architect is told; at the record's clock or with
// no clock it is a redelivery, and it tells the architect nothing more. A close of a merged pull
// request changes nothing: GitHub never closes one, so the close is older than the merge, which
// carries no clock to fence it. The phase the notice names is the one the task whose branch the
// pull request is on stands in (issueOfPullRequest), not the one the issue's tasks derive.
func (e *Engine) closed(ctx context.Context, tx pgx.Tx, fact intake.PullRequestClosed) (intake.Result, error) {
	pr, err := e.pullRequest(ctx, tx, fact.Repo, fact.Number)
	if err != nil || pr == nil || pr.State == record.PullRequestMerged || classify.LateLifecycle(fact.UpdatedAt, pr.HeadUpdatedAt) {
		return intake.Result{}, err
	}
	repeated := classify.RepeatedClose(*pr, fact.UpdatedAt)
	if fact.HeadSHA != "" && fact.HeadSHA != pr.HeadSHA {
		*pr = classify.AdvancePullRequestHead(*pr, classify.Arrival{}, fact.HeadSHA)
	}
	pr.State = record.PullRequestClosed
	pr.HeadUpdatedAt = classify.LatestClock(pr.HeadUpdatedAt, fact.UpdatedAt)
	if err := e.putPullRequest(ctx, tx, *pr); err != nil || repeated {
		return intake.Result{}, err
	}
	s, ok, err := e.issueOfPullRequest(ctx, tx, *pr)
	if err != nil || !ok {
		return intake.Result{}, err
	}
	issue := s.issue
	return intake.Result{}, e.notice(ctx, tx, issue.Key, record.Notice{Kind: "pr-closed-unmerged", Role: claim.RoleArchitect,
		Reason: fmt.Sprintf("pull request #%d closed without merging while %s was in %s", pr.Number, issue.Key, issue.Phase)})
}

// dequeued writes the daemon's one read of a pull request that GitHub reports left the merge
// queue (intake.PullRequestDequeued, record.MergeQueueRead), while the issue stands in merging at
// the head the event names (MergingAt). The event names no reason for the removal, since the
// listener drops GitHub's, and GitHub's merge queue reports a removal in the same second as the
// merge it makes, so the read decides and the event does not: a merged answer applies the merge,
// and any other answer tells the merger (mergeQueueReadDone). The read is an outbox row, as every
// effect of a fact is, so the event is acknowledged without waiting for GitHub and a restart
// before the read loses nothing.
//
// It moves no phase, writes no slot and wakes no claim: what a removal means is the merger's to
// decide (dispatch://INFRA-3274/spec R1). A removal at a head other than the one the record holds,
// of an issue that has left merging, or of a pull request that is not open writes nothing and is
// logged, as a read of GitHub's merge state for a head the record has moved past is
// (mergeability): the record has moved on since GitHub reported it.
func (e *Engine) dequeued(ctx context.Context, tx pgx.Tx, fact intake.PullRequestDequeued) (intake.Result, error) {
	pr, err := e.pullRequestRow(ctx, tx, fact.Repo, fact.Number)
	if err != nil || pr == nil {
		return intake.Result{}, err
	}
	issue, _, why, err := MergingAt(ctx, e.store, tx, pr.Issue, fact.Number, fact.HeadSHA)
	if err != nil || issue == nil {
		return intake.Result{}, err
	}
	if why != "" {
		e.logOnCommit(ctx, "workflow: a pull request left the merge queue where its issue does not merge at that head; nothing is read",
			"issue", issue.Key, "pullRequest", fact.Number, "head", fact.HeadSHA, "why", why)
		return intake.Result{}, nil
	}
	if err := e.enqueue(ctx, tx, issue.Key, record.MergeQueueRead{Number: fact.Number, Head: fact.HeadSHA}); err != nil {
		return intake.Result{}, err
	}
	e.logOnCommit(ctx, "workflow: a pull request in merging left the merge queue; the daemon reads it from GitHub once",
		"issue", issue.Key, "pullRequest", fact.Number, "head", fact.HeadSHA)
	return intake.Result{}, nil
}

// mergeQueueReadDone writes the message that tells the issue's merger its pull request left the
// merge queue (record.MergeQueueRemoval), once the daemon's read of the pull request found no
// merge (intake.MergeQueueReadDone): GitHub answered it open or closed unmerged, or no read
// succeeded (Unread), which the message then says. The read ran outside any transaction, for up
// to two minutes while GitHub failed it, so the issue is judged again here by the rule the read
// row judged it by before it read (MergingAt): an issue that has left merging at that head
// since writes nothing, and is logged. The message is a row of its own rather than a publish of
// the read row's, because it waits until the merger's session holds its role, and a row that
// waited there would read GitHub again at each try (record.MergeQueueRead).
//
// It moves no phase, writes no slot and wakes no claim: the message's own row wakes a released
// merger when it runs (the daemon's merge-queue removal executor).
func (e *Engine) mergeQueueReadDone(ctx context.Context, tx pgx.Tx, fact intake.MergeQueueReadDone) (intake.Result, error) {
	issue, _, why, err := MergingAt(ctx, e.store, tx, fact.Issue, fact.Number, fact.Head)
	if err != nil || issue == nil {
		return intake.Result{}, err
	}
	if why != "" {
		e.logOnCommit(ctx, "workflow: the merge-queue read finished after the issue left merging at that head; the merger is not told",
			"issue", issue.Key, "pullRequest", fact.Number, "head", fact.Head, "unread", fact.Unread, "why", why)
		return intake.Result{}, nil
	}
	if err := e.enqueue(ctx, tx, issue.Key, record.MergeQueueRemoval{Number: fact.Number, Head: fact.Head, Unread: fact.Unread}); err != nil {
		return intake.Result{}, err
	}
	e.logOnCommit(ctx, "workflow: the merger is owed word that its pull request left the merge queue",
		"issue", issue.Key, "pullRequest", fact.Number, "head", fact.Head, "unread", fact.Unread)
	return intake.Result{}, nil
}

// MergingAt reads in tx what the merging rule judges issue key by: the issue, whether its tree
// lingers (record.TreeLingers) and the pull request of its merge, the task that merges, which the
// merger merges and the merge queue holds. It returns the issue and that pull request, with why the
// workflow no longer works the issue's merging phase at head of pull request number
// (leftMergingAt), "" while it does. An issue the record does not hold is a nil issue, no pull
// request and no reason. The facts that write the read and the merger's message (dequeued,
// mergeQueueReadDone) and the daemon's outbox rows that read the pull request and deliver the
// message read the issue through this one read, so all four judge it from the same records. It is
// exported for those outbox rows (the daemon's mergingAt). The pull request is its row alone
// (record.Store.MergePullRequestRow): no caller writes it back, and none reads what it remembers of
// its settled heads.
func MergingAt(ctx context.Context, store record.Store, tx pgx.Tx, key string, number int, head string) (*record.Issue, *record.PullRequest, string, error) {
	issue, err := store.Issue(ctx, tx, key)
	if err != nil || issue == nil {
		return nil, nil, "", err
	}
	lingers, err := record.TreeLingers(ctx, store, tx, issue.Tree)
	if err != nil {
		return nil, nil, "", err
	}
	pr, err := store.MergePullRequestRow(ctx, tx, key)
	if err != nil {
		return nil, nil, "", err
	}
	return issue, pr, leftMergingAt(*issue, lingers, pr, number, head), nil
}

// leftMergingAt says why the workflow no longer works issue's merging phase at head of pull
// request number, or "" while it does: the issue stands in merging itself, not held from it; it
// is in the workflow; its tree does not linger (lingers, record.TreeLingers); and the pull request
// the record holds for it (pr, nil for none) is number, open, at head. In each other state no
// merger is told of a removal from the merge queue at head: the workflow no longer works that
// phase at that head, and the merger of a lingering tree is suspended by its close and would
// never hold its role to hear it. The facts that write the read and the merger's message
// (dequeued, mergeQueueReadDone) and the daemon's outbox rows that read the pull request and
// deliver the message all judge by this one rule, through MergingAt, so no two of them disagree
// about an issue that left merging.
func leftMergingAt(issue record.Issue, lingers bool, pr *record.PullRequest, number int, head string) string {
	switch {
	case issue.Phase != phase.Merging:
		return fmt.Sprintf("the issue stands in %s, not merging", issue.Phase)
	case record.OutOfWorkflow(issue.Status):
		return fmt.Sprintf("the issue is out of the workflow at status %s", issue.Status)
	case lingers:
		return "the issue's tree lingers or has closed"
	case pr == nil:
		return "the record holds no pull request for the issue"
	case pr.Number != number:
		return fmt.Sprintf("the record holds pull request #%d for the issue", pr.Number)
	case pr.State != record.PullRequestOpen:
		return fmt.Sprintf("the pull request is %s", pr.State)
	case pr.HeadSHA != head:
		return fmt.Sprintf("the record holds the pull request at %s", pr.HeadSHA)
	}
	return ""
}

// pullRequestMissing tells the architect that the issue's implementer completed and GitHub shows
// no open pull request on its branch (intake.PullRequestMissing, the daemon's per-issue read of
// GitHub): the issue waits in implementing for a pull request recorded open at the handoff commit
// (heldImplementationReady), and nothing else tells anybody it is missing - the implementer's
// completion was applied with GitHub unread, or the pull request it read was closed without
// merging since. The notice names the issue, the repository, the branch and the handoff commit,
// and the topic of the implementer to tell: the claim that works the implementer's step
// (implementerWorker, over the implementer's row read here). It says what to do. It tells
// nothing when the issue has left implementing, its implementer's handoff is another commit, or an
// open or merged pull request is recorded: the read asked GitHub before the record changed, or the
// merge told the architect (merged) and a completion moves the issue on it. A pull request
// recorded open at another head than the handoff commit is told where the workflow records it
// (tellPullRequestAtAnotherHead). The fact is of the task whose branch it names
// (issueOfPullRequest), read on that task's copy of the issue, so a held task, whose copy stands
// held, is told nothing; the pull request that lets it move is the row of that branch, the task's
// own.
func (e *Engine) pullRequestMissing(ctx context.Context, tx pgx.Tx, fact intake.PullRequestMissing) (intake.Result, error) {
	s, ok, err := e.issueOfPullRequest(ctx, tx, record.PullRequest{Issue: fact.Issue, Repo: fact.Repo, Branch: fact.Branch})
	if err != nil || !ok || s.issue.Phase != phase.Implementing {
		return intake.Result{}, err
	}
	issue := s.issue
	row, err := e.phaseRowOn(ctx, tx, issue, s.walk, claim.RoleImplementer)
	if err != nil || row.HandoffCommit != fact.HandoffCommit {
		return intake.Result{}, err
	}
	pr, err := e.store.PullRequestRowOnBranch(ctx, tx, issue.Key, fact.Branch)
	if err != nil || record.LetsImplementationMove(pr) {
		return intake.Result{}, err
	}
	worker, err := implementerWorker(issue, row)
	if err != nil {
		return intake.Result{}, err
	}
	return intake.Result{}, e.notice(ctx, tx, issue.Key, record.Notice{Kind: "pull-request-missing", Role: claim.RoleArchitect,
		Reason: fmt.Sprintf("%s's implementer completed at %s, and GitHub shows no open pull request on %s %s, so %s stays in implementing. "+
			"Tell its implementer (envoy_publish to `%s%s`) to open the pull request from %s; the daemon records it and moves %s to the next step of its task once it is open at %s. "+
			"When the work should not go on, decide %s's phase as for a pull request closed without merging.",
			issue.Key, fact.HandoffCommit, fact.Repo, fact.Branch, issue.Key, notify.RoleTopicPrefix, worker, fact.Branch, issue.Key, fact.HandoffCommit, issue.Key)})
}

// tellPullRequestAtAnotherHead tells issue's architect, under pullRequestMissing's kind, that the
// completion its implementer's row holds waits on a pull request at its own commit while pr, the
// pull request the record holds open for the issue, stands at another head: the issue stays in
// implementing (heldImplementationReady, and handoff's hold of a completion applied with GitHub
// unread). The reason names both heads and the topic of the implementer to tell
// (implementerWorker), and says what moves the issue on in a way the `legion` tool takes, which
// holds an implementing round's record to the commit the workspace stands on, `@-`, and that
// commit to the branch at origin: where the pull request's head holds the completion's commit,
// the implementer stands on that head and completes there; where the completion's commit is newer,
// GitHub did not move the pull request onto the push, and the implementer carries it with an empty
// commit of its own, pushes it and completes there.
func (e *Engine) tellPullRequestAtAnotherHead(ctx context.Context, tx pgx.Tx, issue record.Issue, row record.PhaseRow, pr record.PullRequest) error {
	worker, err := implementerWorker(issue, row)
	if err != nil {
		return err
	}
	return e.notice(ctx, tx, issue.Key, record.Notice{Kind: "pull-request-missing", Role: claim.RoleArchitect,
		Reason: fmt.Sprintf("%s's implementer completed at %s, and its pull request #%d on %s %s is open at %s as the daemon records it, so %s stays in implementing: the daemon moves it on only on a pull request at the commit the completion reports. "+
			"Tell its implementer (envoy_publish to `%s%s`): if %s holds %s, to stand on it (`jj -R \"$LEGION_WORKSPACE\" git fetch`, then `jj -R \"$LEGION_WORKSPACE\" new %s@origin`), write its handoff record with `head` set to %s and complete again; "+
			"if %s is newer, GitHub did not move the pull request onto the push, so to carry it with an empty commit of its own (`jj -R \"$LEGION_WORKSPACE\" new --no-edit --insert-after @- -m '%s: carry the pull request to the pushed commit'`), push it, and complete at that new `@-` with a handoff record that names it. "+
			"The daemon moves %s to the next step of its task once the pull request's head is the commit its completion reports. "+
			"When the work should not go on, decide %s's phase as for a pull request closed without merging.",
			issue.Key, row.HandoffCommit, pr.Number, pr.Repo, pr.Branch, pr.HeadSHA, issue.Key, notify.RoleTopicPrefix, worker,
			pr.HeadSHA, row.HandoffCommit, pr.Branch, pr.HeadSHA, row.HandoffCommit, issue.Key, issue.Key, issue.Key)})
}

// implementerWorker is the claim that works issue's implementer step, whose phases row is row
// (record.WorkerClaim): the topic a notice tells the architect to reach the implementer on, not a
// topic spelled from the role.
func implementerWorker(issue record.Issue, row record.PhaseRow) (claim.Token, error) {
	project, err := claim.ProjectToken(issue.Project)
	if err != nil {
		return "", err
	}
	return record.WorkerClaim(project, issue.Key, claim.RoleImplementer, []record.PhaseRow{row})
}
