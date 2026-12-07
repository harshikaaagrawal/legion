package workflow

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/classify"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/plan"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/supervise"
)

// mergeForward is the daemon's act on a confirmed conflict that R0 found a reason to act on, why
// (dispatch://INFRA-4374 R0, R1; classify.ConflictNeedsMerge): the issue keeps the phase it stands
// in (record.StandsAt), no phase entry starts and no supervise row is written, so an issue past
// its review takes no admission slot for the merge, and the role the phase asks
// (record.MergeForwardAsker) is asked, on its own role topic, to merge the base forward onto the
// head and push (record.MergeForwardAsk): the implementer before merging, and in merging the
// merger, whose merge it is (cybermonklabs/legion#4979). Outside implementing it also tells the
// worker of that phase (mergeForwardWorker, record.MergeForwardWorker: the planner, the tester,
// the reviewer, the merger or, at step, the role of the running step) that is not the role asked
// to stop writing the workspace the roles share while the merge runs (record.MergeForwardHold),
// and the architect that owns the issue one checks-red notice whose phase is the phase the issue
// stays in and whose reason names the head, the base, why, the role asked and that the issue stays
// in its phase; the outbox routes that notice to the owning architect, as every notice of the
// issue is routed. In implementing only the ask goes: the implementer's own assignment and its
// completion stand, and the architect is told nothing, since the work the conflict needs is
// already where the issue stands.
//
// An owed request is not repeated on another read. Entry to testing or reviewing can withdraw
// it, and a later phase can reconsider the conflict (mergeForwardOnEntry). A merger that still
// owes its request receives it again only if its current launch has not been told.
//
// So one merge of one head has one asked role at a time, and two roles are never asked to merge
// one base forward onto one head. Where the merger is asked for a head the record holds an
// implementer's ask of that has not landed - the ask of implementing, which the move into merging
// does not keep - the merger's ask replaces it on the record, an ask row of the implementer's still
// queued is delivered no more (leftMergeForwardAt), and the implementer, which may already hold
// that ask, is told once that the merge is no longer its work (record.MergeForwardWithdrawn). A
// merge the implementer pushes after that is a new head, which the merger's ask follows as any
// landing does (mergeForwardLanded).
//
// The ask replaces the one the record holds, and keeps what that one kept of the merge forwards
// that landed before it in the same stretch of work (record.MergeForward.Earlier), with that ask
// itself added once it landed: when the head a merge left conflicts in its turn and is merged
// forward again, a completion at the head the first merge replaced is still refused
// (mergedForwardRefusal). That holds for an ask of a new head and for the same head asked again
// on a phase entry alike.
//
// The roles are addressed as every role message of the daemon is (addressRoles), each once, and
// a pull request that is not open, an issue where no merge forward stands at the place its task
// stands at on w's line (classify.MergeForwardStands of the place record.PlacedAt names there,
// Walk.placeIn: the implementer's place or a place after it, read by the place, since every step
// of a role the deployment defines runs as step), and a tree that lingers (record.TreeLingers,
// where every role is suspended) are asked nothing.
//
// checks is the required checks with no pass on the head (classify.RequiredWithNoPass) where why
// is record.ConflictCheckNotGreen, which mergeability gives, and nil for every other why: the
// record's ask keeps them (record.MergeForward.Checks), and the ask and the hold queued here name
// them, as each row of the ask that states its reason does later (mergeForwardMessageOf), so the
// role reads which checks the merge is asked for. The move into a phase
// decides with no rules, which never answers that why, and passes none (mergeForwardOnEntry).
func (e *Engine) mergeForward(ctx context.Context, tx pgx.Tx, issue record.Issue, w Walk, pr *record.PullRequest, why record.ConflictWhy, checks []string) error {
	at := record.StandsAt(issue)
	place, _ := w.placeIn(record.PlacedAt(issue))
	if pr.State != record.PullRequestOpen || !classify.MergeForwardStands(w.Line, place) {
		return nil
	}
	asker := record.MergeForwardAsker(at)
	if _, owed := record.OwedMergeForward(*pr, at); owed {
		return nil
	}
	if lingers, err := record.TreeLingers(ctx, e.store, tx, issue.Tree); err != nil || lingers {
		return err
	}
	steps := map[claim.Role]record.MergeForwardStep{asker: record.MergeForwardAsk}
	recipients := []roleRecipient{{issue: issue.Key, role: asker, row: issue.Key}}
	if worker, held := e.mergeForwardWorker(issue, at, record.MergeForwardHold); held && worker != asker {
		steps[worker] = record.MergeForwardHold
		recipients = append(recipients, roleRecipient{issue: issue.Key, role: worker, row: issue.Key})
	}
	if withdrawnBy(*pr, asker) {
		steps[claim.RoleImplementer] = record.MergeForwardWithdrawn
		recipients = append(recipients, roleRecipient{issue: issue.Key, role: claim.RoleImplementer, row: issue.Key})
	}
	addressed, err := e.addressRoles(ctx, tx, issue.Project, recipients, nil, nil)
	if err != nil {
		return err
	}
	next := &record.MergeForward{Head: pr.HeadSHA, Base: pr.Base, Role: asker, Phase: at, Why: why, Checks: checks, AskedAt: e.now()}
	if before := pr.MergeForward; before != nil {
		next.Earlier = before.Earlier
		if before.Landed != "" {
			// Clipped, so the append writes a new array: a copy of the pull request shares the old one.
			next.Earlier = append(slices.Clip(before.Earlier), record.LandedMergeForward{Head: before.Head, Landed: before.Landed})
		}
	}
	pr.MergeForward = next
	for _, to := range addressed {
		if err := e.enqueue(ctx, tx, to.issue, mergeForwardMessageOf(issue, *pr, to.role, steps[to.role])); err != nil {
			return err
		}
	}
	if at != phase.Implementing {
		// A held issue stands in held, not in the phase its hold came from (StandsAt), such as an
		// issue held from testing whose conflict a read confirms (mergeability).
		stays := "stays in " + string(at)
		if issue.Phase == phase.Held {
			stays = "stays held from " + string(at)
		}
		reason := fmt.Sprintf("the head %s conflicts with %s (%s): the %s is asked to merge %s forward, and the issue %s",
			pr.HeadSHA, pr.Base, why, asker, pr.Base, stays)
		if err := e.notice(ctx, tx, issue.Key, record.Notice{Kind: "checks-red", Role: claim.RoleArchitect, Phase: at, Reason: reason}); err != nil {
			return err
		}
	}
	if err := e.putPullRequest(ctx, tx, *pr); err != nil {
		return err
	}
	// The production check reads the daemon's asks from this line and the outbox rows, so the
	// line names the checks the ask names too.
	e.logOnCommit(ctx, "workflow: merge forward asked", "issue", issue.Key, "tree", issue.Tree, "phase", at,
		"pullRequest", pr.Number, "head", pr.HeadSHA, "base", pr.Base, "why", why, "checks", checks)
	return nil
}

// mergeForwardOnEntry applies the merge policy of the phase the transition of s's task just
// entered, on the pull request of that task (record.Store.PullRequestOfTask), whatever the plan's
// count of tasks. Implementing owns changes to the branch and clears the old ask. Testing and
// reviewing withdraw an earlier implementer ask before it can hold the new round. Other phases
// keep an ask their role still owes. Without an owed ask, a move into merging (record.StandsIn)
// asks the merger about a recorded conflict. An outstanding ask carried to another phase is
// reconsidered with no fresh rules.
func (e *Engine) mergeForwardOnEntry(ctx context.Context, tx pgx.Tx, s TaskScope) error {
	issue, w := s.issue, s.walk
	pr, err := e.store.PullRequestOfTask(ctx, tx, issue.Key, s.pullRequestTask())
	if err != nil || pr == nil {
		return err
	}
	if issue.Phase == phase.Implementing {
		if err := e.dropMergeForward(ctx, tx, pr); err != nil {
			return err
		}
		return e.tellConfirmedConflict(ctx, tx, issue, pr)
	}
	if classify.ConflictDefersForRound(issue) {
		if err := e.withdrawUnowed(ctx, tx, issue, pr); err != nil {
			return err
		}
		if classify.ConflictRound(*pr) {
			return e.tellConfirmedConflict(ctx, tx, issue, pr)
		}
		return nil
	}
	asked, open := record.OpenMergeForward(*pr)
	if open && record.MergeForwardOwedAt(asked, record.StandsAt(issue)) {
		if asked.Asked() == claim.RoleMerger {
			if err := e.askMergerAtEntry(ctx, tx, s); err != nil {
				return err
			}
		}
		return e.holdStartedWorker(ctx, tx, issue, pr, nil)
	}
	if classify.ConflictRound(*pr) && (open || record.StandsIn(issue, phase.Merging)) {
		// With no rules the decision never answers required-check-not-green, so the ask names no
		// check.
		if why := classify.ConflictNeedsMerge(issue, w.Line, pr, nil, nil, nil); why != "" {
			if err := e.mergeForward(ctx, tx, issue, w, pr, why, nil); err != nil {
				return err
			}
		}
	}
	if err := e.withdrawUnowed(ctx, tx, issue, pr); err != nil {
		return err
	}
	return e.tellConfirmedConflict(ctx, tx, issue, pr)
}

// heldWorker is the worker of the phase issue stands at that the merge owed at the head pr stands
// at keeps waiting, and whether there is one: that worker (record.MergeForwardWorker: at step the
// role of the running step) where record.MergeForwardHolds holds it, the one statement of the
// rule (dispatch://INFRA-2746 R1), which the owed route (api's owedBy) and the idle view
// (record.FillIdleClaims) read too. So the implementer's ask of implementing holds nobody, and
// neither does the merger's ask, each owed only in its role's own phase. A worker that starts
// there while the merge is owed is held (holdStartedWorker), and one that works there when the
// ask is made is held by the ask itself (mergeForward), so it is the one rule of which worker a
// hold has told to wait, which the completion fence reads too (mergedForwardRefusal), and a worker
// it holds is one the owed route tells it owes no completion.
func heldWorker(issue record.Issue, pr record.PullRequest) (claim.Role, bool) {
	at := record.StandsAt(issue)
	worker, _ := record.MergeForwardWorker(record.MergeForwardHold, issue, at)
	if !record.MergeForwardHolds(&pr, issue, at, worker) {
		return "", false
	}
	return worker, true
}

// withdrawnBy says whether an ask of asker ends the record's open ask: the merger asked where the
// record holds the implementer's open ask that was never withdrawn, the ask of implementing, which
// is all that reaches the merger's ask (mergeForward asks nobody while a merge is owed). One merge
// of one head has one asked role at a time, so the implementer is told that the merge is no longer
// its work (record.MergeForwardWithdrawn).
func withdrawnBy(pr record.PullRequest, asker claim.Role) bool {
	before, open := record.OpenMergeForward(pr)
	return asker == claim.RoleMerger && open && !before.Withdrawn && before.Asked() == claim.RoleImplementer
}

// withdrawUnowed tells the implementer once that an earlier merge request no longer applies.
// A move into testing or reviewing withdraws it even if the old request would otherwise stand.
// The record keeps the withdrawn request for the completion fence. A tree that lingers tells nobody.
func (e *Engine) withdrawUnowed(ctx context.Context, tx pgx.Tx, issue record.Issue, pr *record.PullRequest) error {
	asked, open := record.OpenMergeForward(*pr)
	if !open || asked.Withdrawn || asked.Asked() != claim.RoleImplementer {
		return nil
	}
	if !classify.ConflictDefersForRound(issue) && record.MergeForwardOwedAt(asked, record.StandsAt(issue)) {
		return nil
	}
	if lingers, err := record.TreeLingers(ctx, e.store, tx, issue.Tree); err != nil || lingers {
		return err
	}
	if err := e.tellRole(ctx, tx, issue, pr, claim.RoleImplementer, record.MergeForwardWithdrawn, nil); err != nil {
		return err
	}
	withdrawn := asked
	withdrawn.Withdrawn = true
	pr.MergeForward = &withdrawn
	return e.putPullRequest(ctx, tx, *pr)
}

// askAgainAtLaunch sends the record's ask again at the ready of a launch of the asked role's claim
// (askAgain). The ready is a fact (intake.ClaimReady) the daemon applies once for each launch of a
// claim (claimReady), and it names the role the claim's step has now. token is the claim of the
// worker on the role the ready names (record.WorkerClaim), which claimReady reads. askAgain sends
// the ask only where token is also the claim of the asked role's worker, so the ready of a claim
// no merge forward asks sends nothing.
//
// The asked role's claim can end while the ask is owed: it fails (claimFailed), an operator stops
// it, or its agent reports its own exit (supervise's stop and exit, which write no workflow fact).
// A row of the ask queued for that claim then ends undelivered (the daemon's deliverHeld), and the
// next launch of the role holds no ask, so the ready of every later launch asks again, one rule for
// every cause: the merger's retry in merging, the implementer's next start in its retro, or an
// operator's retry of either. The held workers stay held meanwhile, since the merge stays owed.
// Each launch is told the ask once. While a row of the ask is still queued the ready sends nothing
// and leaves the ask to that row - the row that woke a released role among them, whose wake is
// that launch, and the row the move into merging sent the merger at the launch before it
// (askMergerAtEntry) - and the row's end, delivered or not, settles under the fact lock with the
// claim's launch read again (MergeForwardAskEnded): it records the launch the row reached, so the
// ready of that launch, where it comes after the delivery, sends nothing either, and it sends the
// ask to a later launch the row did not reach, whose ready left the ask to the row. A launch that
// resumes the session an earlier launch was told the ask in is asked once more at its ready: the
// workflow cannot tell that session from a new one, and an owed ask is still true when it is told
// again. An ask that landed or was withdrawn, the ask of implementing outside implementing and
// the merger's ask outside merging are owed to nobody, so a ready that comes there sends nothing;
// the merger's launch whose ready came while the issue stood outside merging is told at the move
// back into merging (askMergerAtEntry). A pull request that is not open or a tree that lingers
// tells nobody. stored is the plan of issue's run, which the ready's fact read once (claimReady).
func (e *Engine) askAgainAtLaunch(ctx context.Context, tx pgx.Tx, issue record.Issue, stored *record.StoredPlan, fact intake.ClaimReady, token claim.Token, workers *stepWorkers) error {
	pr, err := askAgain(ctx, e.store, tx, issue, stored, fact.Role, token, fact.Launch, e.now(), workers)
	if err != nil || pr == nil {
		return err
	}
	e.logOnCommit(ctx, "workflow: a merge forward still owed is asked again at its role's new launch", "issue", issue.Key,
		"tree", issue.Tree, "role", fact.Role, "asked", pr.MergeForward.Asked(), "launch", fact.Launch, "phase", record.StandsAt(issue),
		"pullRequest", pr.Number, "head", pr.MergeForward.Head, "askedIn", pr.MergeForward.Phase)
	return nil
}

// mergerAskedAtEntryLine is the line askMergerAtEntry logs where the move into merging tells the
// merger's launch the merge forward it owes. The production check of that send (c-production-ask
// of dispatch://INFRA-5792) reads the line whole, so it must not change.
const mergerAskedAtEntryLine = "workflow: a merge forward still owed is asked again at the move into merging"

// askMergerAtEntry sends the record's ask again to the merger's current launch at a move into
// merging where the merger owes it (mergeForwardOnEntry), by the rule a launch's ready and a row's
// end send it by (askAgain): only to a launch later than the one the record names as told
// (record.MergeForward.SentLaunch), and nothing while a row of it is queued. The merger owes its
// ask in merging alone (record.MergeForwardOwedAt), so a row of it that ended while the issue
// stood outside merging sent nothing (MergeForwardAskEnded), and neither did a ready that came there
// (askAgainAtLaunch); a move back at the same launch brings no ready, and this send is what tells
// that launch. The implementer's asks are not sent here: they stay owed in every phase until the
// daemon withdraws them, so their rows do not end for this cause.
//
// The launch is the merger's claim as the claim store holds it (record.RoleClaim.Launch,
// claims.generation), under the claim of the worker on the merger's step (Engine.workerClaim), the
// one the daemon addresses the merger by (addressRoles), and it is the launch whose session gets
// the row. The move runs in a fact's transaction, which holds
// the fact lock (intake.SerializeFacts) at READ COMMITTED, so the read sees every claim write
// committed before the move. The claim's machine publishes a launch before it stores it
// (supervise's putClaim) and a claim's generation only grows, so the launch read is never later
// than the one the executor publishes to, which publishes only once the launch its view names
// registered its session and credits that launch (the daemon's deliverHeld): the record never
// names a launch later than one a row reached (recordAskEnd). The machine reports a ready only
// once that ready's claim write landed (supervise's durableWrite), so the launch read is never
// earlier than one whose ready came before the move, the ready that sent nothing outside merging
// among them. A launch whose ready comes after the move finds this row queued and leaves the ask
// to it, and the row's end sends the ask to a later launch the row did not reach
// (MergeForwardAskEnded). Where the launch read is behind the live one - a relaunch in flight, or
// a claim write still owed - the row waits for the later launch's session and is credited to the
// launch it reaches. A claim the store holds failed or retired, and one it holds none of, read as
// launch 0, as the executor reads them (the daemon's claimEnded), so nothing is sent and the ready
// of the next launch asks; a released claim reads as its launch, and the row wakes it.
//
// As with every row of a merge-forward ask (the daemon's deliverHeld), a launch may be told
// twice, never zero times. For example, where the launch read before the publish is behind a
// relaunch in flight and the listener names no holder, the delivery credits the launch it read,
// and the row's end sends the later launch another row. The first ask's row carries no launch
// (record.MergeForwardMessage.SentLaunch), but its delivery also credits the launch read
// before the publish. s is the scope of the move (mergeForwardOnEntry), whose plan the ask's task
// is read on (agentTask), from the one read of the issue's phases rows the merger's claim is read
// from here.
func (e *Engine) askMergerAtEntry(ctx context.Context, tx pgx.Tx, s TaskScope) error {
	issue := s.issue
	workers, err := e.workersOf(ctx, tx, issue)
	if err != nil {
		return err
	}
	token, err := workers.of(claim.RoleMerger)
	if err != nil {
		return err
	}
	held, err := e.store.RoleClaims(ctx, tx, []claim.Token{token})
	if err != nil {
		return err
	}
	var launch uint64
	if merger := held[token]; merger != nil && !supervise.FailedOrRetired(merger.State) {
		launch = merger.Launch
	}
	pr, err := askAgain(ctx, e.store, tx, issue, s.plan, claim.RoleMerger, token, launch, e.now(), &workers)
	if err != nil || pr == nil {
		return err
	}
	e.logOnCommit(ctx, mergerAskedAtEntryLine, "issue", issue.Key, "tree", issue.Tree, "role", claim.RoleMerger,
		"launch", launch, "sentLaunch", pr.MergeForward.SentLaunch, "phase", record.StandsAt(issue), "pullRequest", pr.Number,
		"head", pr.MergeForward.Head, "askedIn", pr.MergeForward.Phase)
	return nil
}

// holdSentWorker holds role, where it is the worker of the phase issue stands at that the merge of
// the head owed to another role keeps waiting (heldWorker), by the rule that holds a worker a move
// or a retry starts (holdStartedWorker). Its callers are every other way the daemon brings a worker
// back to its phase's work: the ready of each launch of the worker's claim (claimReady), which the
// daemon makes on its own - a process that died and is relaunched within its budgets, a released
// pod a message wakes, a session the runtime cannot resume and replaces with a fresh one in the
// same launch (supervise's startFresh) - and whose fresh session holds none of its predecessor's
// messages, the hold among them; the silence repair's send of the work to a worker up between
// turns with no task (repairSilence), which a held worker that stopped as its hold says is; and
// admission's send of the entry a worker is behind (SendOwedEntry). A worker that already holds
// the hold reads it again, which changes nothing it does: a launch that resumes the session an
// earlier hold reached, and a worker a move starts, which the move's hold (mergeForwardOnEntry) and
// its launch's ready each hold once, both reaching the launch's one session. The asked role is
// never held (heldWorker), and a pull request that is not open holds nobody
// (record.OpenMergeForward). workers is the issue's phases rows where the caller read them (the
// ready's, claimReady), nil for none, which the hold then reads where it needs them: the claim of
// the worker on role's step, the task its agent holds (agentTask) and the hold (holdStartedWorker)
// each take that one read. The pull request is that of the task whose running step role's agent
// holds (agentTask, over the claim of the worker on role's step, on stored, the plan of issue's
// run: the plan of the scope of the task its caller sends, and claimReady's one read), not that of
// the task that merges, read as its row alone among each task's (record.Store.TaskPullRequestRows),
// since nothing here writes it back.
func (e *Engine) holdSentWorker(ctx context.Context, tx pgx.Tx, issue record.Issue, stored *record.StoredPlan, role claim.Role, workers *stepWorkers) error {
	if !record.InWorkflow(issue) {
		return nil
	}
	// Only the worker a hold of the phase reaches can be held, which the issue alone says, so the
	// pull request is read for that worker alone.
	if worker, reaches := e.mergeForwardWorker(issue, record.StandsAt(issue), record.MergeForwardHold); !reaches || worker != role {
		return nil
	}
	var token claim.Token
	if stored != nil {
		if workers == nil {
			read, err := e.workersOf(ctx, tx, issue)
			if err != nil {
				return err
			}
			workers = &read
		}
		var err error
		if token, err = workers.of(role); err != nil {
			return err
		}
	}
	task, err := agentTask(ctx, e.store, tx, issue, stored, role, token, workers)
	if err != nil {
		return err
	}
	prs, err := e.store.TaskPullRequestRows(ctx, tx, issue.Key)
	if err != nil {
		return err
	}
	return e.holdStartedWorker(ctx, tx, issue, pullRequestOfTaskIn(prs, task), workers)
}

// askAgain sends the record's ask of issue's pull request again at launch, a launch of the claim
// token later than the one the ask was last told (record.MergeForward.SentLaunch), while the merge
// of the head is still owed to the asked role where issue stands (record.OwedMergeForward) and no
// row of that ask is queued for that role and head (queueAsk). token is
// the claim of role's worker. Where role is the role asked, that is the claim the ask goes to.
// Where role is another, the ask goes only where token is also the claim of the worker on the
// asked role's step (record.ReadWorkerClaim): one agent works both steps, so a launch of that
// claim is a launch of the asked role's. The row names the asked role and carries launch
// (record.MergeForwardMessage.SentLaunch), and the record's ask is left as it is: the launch is
// recorded only once a row of the ask is delivered (MergeForwardAskEnded), and while the row is
// queued no second one is written. It answers the pull request of the task whose running step
// role's agent holds (agentTask, on stored, the plan of issue's run) as its row alone among each
// task's (record.Store.TaskPullRequestRows), which no caller writes back, nil where it sent nothing. Launch
// 0 is no launch: a claim that failed or retired, or one the daemon holds none of, is asked at the
// ready of its next launch. A pull request that is not open and a tree that lingers tell nobody.
// Its callers are a launch's ready (askAgainAtLaunch) and the move into merging
// (askMergerAtEntry), each with the claim of the worker on role's step (record.WorkerClaim) and
// the issue's phases rows that claim was read from (workers), which the task its agent holds
// (agentTask) and the asked role's worker are read from too, and the end of a row of the ask
// (MergeForwardAskEnded), with the row's role and the claim the executor's row reached and no
// rows, which agentTask and askAgain then each read where they need them; the executor makes that
// end without an engine, so askAgain writes the row through store (queueAsk, queuedRow).
func askAgain(ctx context.Context, store record.Store, tx pgx.Tx, issue record.Issue, stored *record.StoredPlan, role claim.Role, token claim.Token,
	launch uint64, now time.Time, workers *stepWorkers) (*record.PullRequest, error) {
	if launch == 0 || !record.InWorkflow(issue) {
		return nil, nil
	}
	task, err := agentTask(ctx, store, tx, issue, stored, role, token, workers)
	if err != nil {
		return nil, err
	}
	prs, err := store.TaskPullRequestRows(ctx, tx, issue.Key)
	if err != nil {
		return nil, err
	}
	pr := pullRequestOfTaskIn(prs, task)
	if pr == nil {
		return nil, nil
	}
	asked, owed := record.OwedMergeForward(*pr, record.StandsAt(issue))
	if !owed || launch <= asked.SentLaunch {
		return nil, nil
	}
	if asked.Asked() != role {
		if workers == nil {
			read, err := readStepWorkers(ctx, store, tx, issue)
			if err != nil {
				return nil, err
			}
			workers = &read
		}
		if owner, err := workers.of(asked.Asked()); err != nil || owner != token {
			return nil, err
		}
	}
	if queued, err := queueAsk(ctx, store, tx, issue, *pr, asked, launch, now); err != nil || !queued {
		return nil, err
	}
	return pr, nil
}

// queueAsk queues a row of asked, the record's ask of pr's head, to its asked role
// (mergeForwardMessageOf), unless a row of that ask is still queued for that role and head
// (record.Store.QueuedMergeForwardAsk), which reaches the role by its own delivery, or issue's tree
// lingers (record.TreeLingers), where every role is suspended. It answers whether it queued one.
// The row names the asked role, whichever role's launch brought the send (askAgain), and carries
// launch (record.MergeForwardMessage.SentLaunch), and its delivery tells no launch below that one.
// Its callers are askAgain, which sends at a known launch of the claim of the worker on the asked
// role's step, and askAtReopen, which sends at the launch after the one last told. It writes
// through store, as askAgain must.
func queueAsk(ctx context.Context, store record.Store, tx pgx.Tx, issue record.Issue, pr record.PullRequest, asked record.MergeForward, launch uint64, now time.Time) (bool, error) {
	role := asked.Asked()
	if queued, err := store.QueuedMergeForwardAsk(ctx, tx, issue.Key, role, asked.Head); err != nil || queued {
		return false, err
	}
	if lingers, err := record.TreeLingers(ctx, store, tx, issue.Tree); err != nil || lingers {
		return false, err
	}
	ask := mergeForwardMessageOf(issue, pr, role, record.MergeForwardAsk)
	ask.SentLaunch = launch
	row, err := queuedRow(ctx, tx, store, issue.Key, ask, now)
	if err != nil {
		return false, err
	}
	if err := store.Enqueue(ctx, tx, row); err != nil {
		return false, err
	}
	return true, nil
}

// askAtReopen tells again, at a reopen of pr (pullRequestOpened), which keeps the record's ask,
// what the close may have kept from the roles while the merge of the head is still owed
// (record.OwedMergeForward). While the pull request was closed the ask may have reached no live
// launch of the asked role: the re-send at a launch's ready sends nothing to a pull request that
// is not open (askAgain), and the delivery of a row of the ask refuses one (leftMergeForwardAt).
// So the ask is queued once for the asked role (queueAsk). The workflow knows no launch of the
// role's claim, so the row is sent at the launch after the one the record's ask was last delivered
// to (record.MergeForward.SentLaunch): the first launch it may tell. Its delivery, which reads the
// launch, tells no launch below it (the daemon's mergeForwardMessage). A live launch told before
// the close is told nothing again, and a launch the close kept the ask from is told. A row of the
// ask still queued for the role and head is not doubled (queueAsk), and a ready that comes while
// this row is queued leaves the ask to it (askAgainAtLaunch). The worker of the phase the merge
// keeps waiting is held again (holdStartedWorker), since no hold reached a worker while the pull
// request was closed, unless its claim is the asked role's, one agent on both steps, whom the ask
// covers (holdOf). A worker its hold already reached reads it again, which changes nothing it
// does. The ask of implementing reopened outside implementing is owed to nobody and gets neither
// message. An issue out of the workflow and a tree that lingers tell nobody.
func (e *Engine) askAtReopen(ctx context.Context, tx pgx.Tx, issue record.Issue, pr record.PullRequest) error {
	asked, owed := record.OwedMergeForward(pr, record.StandsAt(issue))
	if !owed || !record.MergeForwardReaches(record.MergeForwardAsk, asked.Asked()) || !record.InWorkflow(issue) {
		return nil
	}
	queued, err := queueAsk(ctx, e.store, tx, issue, pr, asked, asked.SentLaunch+1, e.now())
	if err != nil {
		return err
	}
	if err := e.holdStartedWorker(ctx, tx, issue, &pr, nil); err != nil {
		return err
	}
	if queued {
		e.logOnCommit(ctx, "workflow: a merge forward still owed is asked again at the reopen of its pull request", "issue", issue.Key,
			"tree", issue.Tree, "role", asked.Asked(), "phase", record.StandsAt(issue), "pullRequest", pr.Number, "head", asked.Head,
			"askedIn", asked.Phase, "sentLaunch", asked.SentLaunch)
	}
	return nil
}

// MergeForwardAskEnded settles the end of ask, a row of the merge-forward ask of its head to its
// role on issue key, which the daemon's executor deletes in tx under the fact lock tx holds
// (intake.SerializeFacts), so the end is ordered with every fact, the ready of each launch of the
// role's claim among them (askAgainAtLaunch). token is the claim the executor's row reached: the
// executor of this release builds it from the row's role, that role's own token (the daemon's
// roleToken), whatever claim works the role's step. delivered says whether the row was delivered;
// told is the launch of that claim the delivery reached, which the executor reads before the
// publish, and 0 for a row that ends undelivered; launch is the claim's launch as the executor
// reads it in tx, 0 where the claim has failed or retired or the daemon holds none. It answers
// whether it sent the ask again.
//
// Where the record's ask is the row's own - of its head, naming its role, not landed - a delivered
// row records on it (record.MergeForward.SentLaunch) the latest of the launch it names, told, and
// the launch the row was sent at (record.MergeForwardMessage.SentLaunch), so the ready of told,
// which can come after the delivery, sends nothing again. A delivered row whose end names no
// launch told is still taken as told to the launch it was sent at, or the ask would be sent to
// that launch at every end. A row that ends undelivered records nothing, a row a close of the pull
// request refused among them. No launch is recorded before a row reaches it, so the row a reopen
// queues can tell the launch the refused row did not reach (askAtReopen).
// A newer ask, of another head or to another role, is not the row's own and is left as it is; one
// of the same head and role takes the row's delivery as its own, since the row tells the same merge
// of the same head.
//
// Then, delivered or not, the ask is sent again at launch (askAgain): a launch whose ready came
// while the row was still queued sent nothing and left the ask to the row, which reached an earlier
// launch or none. So each launch is told the ask once, whichever of the row's end and the launch's
// ready comes first. told is the launch the executor read before the publish: the listener stored
// the message for that launch's own session, or named no holder, which names no other session
// either. The executor publishes the ask only once the launch it reads has registered its session,
// and does not end the row as delivered where the listener stored it for another session (the
// daemon's deliverHeld), so a copy an earlier launch's session took credits no later launch, and a
// launch that came up and took the publish between that read and the publish is told the ask again
// here. No launch is left untold.
func MergeForwardAskEnded(ctx context.Context, store record.Store, tx pgx.Tx, key string, ask record.MergeForwardMessage, token claim.Token,
	delivered bool, told, launch uint64, now time.Time) (bool, error) {
	issue, err := store.Issue(ctx, tx, key)
	if err != nil || issue == nil {
		return false, err
	}
	if err := recordAskEnd(ctx, store, tx, key, ask, delivered, told); err != nil {
		return false, err
	}
	stored, err := store.Plan(ctx, tx, key, issue.Generation)
	if err != nil {
		return false, err
	}
	pr, err := askAgain(ctx, store, tx, *issue, stored, ask.Role, token, launch, now, nil)
	return pr != nil, err
}

// launchReached is the shared accounting rule for a merge request and a conflict notice.
// If the listener named no holder, use the launch the row targeted. A first row targets
// no launch, so it leaves the current launch eligible for replay. An undelivered row never
// credits a launch.
func launchReached(delivered bool, told, targeted uint64) uint64 {
	if !delivered {
		return 0
	}
	return max(told, targeted)
}

// recordAskEnd records the launch a delivered row reached if the request is still for the
// same head and role (MergeForwardAskEnded). The ask is the one on the pull request the row names
// (mergeForwardPullRequest), so the end of an ask of one task's pull request writes that row and
// no other task's, whose head may be the same commit.
func recordAskEnd(ctx context.Context, store record.Store, tx pgx.Tx, key string, ask record.MergeForwardMessage, delivered bool, told uint64) error {
	reached := launchReached(delivered, told, ask.SentLaunch)
	if reached == 0 {
		return nil
	}
	pr, err := mergeForwardPullRequest(ctx, tx, store.TaskPullRequests, key, ask.PullRequest)
	if err != nil || pr == nil || pr.MergeForward == nil {
		return err
	}
	own := *pr.MergeForward
	if own.Head != ask.Head || own.Landed != "" || own.Asked() != ask.Role {
		return nil
	}
	if reached <= own.SentLaunch {
		return nil
	}
	own.SentLaunch = reached
	pr.MergeForward = &own
	return store.PutPullRequest(ctx, tx, *pr)
}

// owedAskClause is the clause the notice of role's failed claim names the merge owed to role with
// (claimFailed): the merge of the head, owed to role, which is asked again at the ready of role's
// next launch (askAgainAtLaunch), and the worker held for it, which stays held, since the head
// still conflicts and the merge is still owed; "" where no merge is owed to role. So the
// architect, who can start the role again, is told once, in that notice. The hold it names is the
// hold decision every start makes (holdOf): where the claim of the worker held is role's own, one
// agent on both steps, nobody is held (holdStartedWorker), and the clause says the merge is that
// agent's own to make. The pull request is that of the task whose running step role's own agent
// holds (agentTask, on the plan of s, the scope the failure is read on), not that of the task that
// merges.
func (e *Engine) owedAskClause(ctx context.Context, tx pgx.Tx, s TaskScope, role claim.Role) (string, error) {
	issue := s.issue
	task, err := agentTask(ctx, e.store, tx, issue, s.plan, role, "", nil)
	if err != nil {
		return "", err
	}
	pr, err := e.store.PullRequestOfTask(ctx, tx, issue.Key, task)
	if err != nil || pr == nil {
		return "", err
	}
	asked, owed := record.OwedMergeForward(*pr, record.StandsAt(issue))
	if !owed || asked.Asked() != role {
		return "", nil
	}
	clause := fmt.Sprintf(". The merge of %s forward onto head %s is owed to the %s, and its ask is sent again when the %s starts again",
		asked.Base, asked.Head, role, role)
	hold, _, err := e.holdOf(ctx, tx, issue, *pr, nil)
	switch {
	case err != nil:
		return "", err
	case hold.own:
		clause += fmt.Sprintf("; the %s's step is that agent's too, so the merge is its own to make and no worker is held for it", hold.worker)
	case hold.holds():
		clause += fmt.Sprintf("; the %s is held for it", hold.worker)
	}
	return clause, nil
}

// mergeHold is the hold decision of a merge forward where an issue stands (holdOf): worker is the
// worker of that phase a hold of the record's ask reaches (heldWorker), "" for none, and own
// whether that worker's claim is the asked role's (oneAgent), one agent on both steps, whose merge
// is its own to make, so nobody is held.
type mergeHold struct {
	worker claim.Role
	own    bool
}

// holds is whether the decision holds a worker.
func (h mergeHold) holds() bool { return h.worker != "" && !h.own }

// holdOf is the hold decision of pr's merge forward where issue stands, the one the start's hold
// (holdStartedWorker) and the notice of the asked role's failure (owedAskClause) are built from.
// A step whose role the engine's deployment no longer defines (lostRole) holds nobody, as
// mergeForwardWorker tells it nothing. workers is the issue's phases rows where the caller read
// them in this fact, nil for none, which it then reads only where the hold reaches a worker. It
// answers the rows beside the decision: workers, or its own read where it read them, so the
// start's hold is addressed from one read.
func (e *Engine) holdOf(ctx context.Context, tx pgx.Tx, issue record.Issue, pr record.PullRequest, workers *stepWorkers) (mergeHold, *stepWorkers, error) {
	worker, held := heldWorker(issue, pr)
	if !held || lostRole(worker, e.cfg.Deployment) {
		return mergeHold{}, workers, nil
	}
	if workers == nil {
		read, err := e.workersOf(ctx, tx, issue)
		if err != nil {
			return mergeHold{}, nil, err
		}
		workers = &read
	}
	own, err := oneAgent(*workers, worker, pr.MergeForward.Asked())
	return mergeHold{worker: worker, own: own}, workers, err
}

// tellRole queues the merge-forward message of step to role about the record's ask of pr's head
// (mergeForwardMessageOf).
// workers is the issue's phases rows where the caller read them in this fact, nil for none
// (addressRoles).
func (e *Engine) tellRole(ctx context.Context, tx pgx.Tx, issue record.Issue, pr *record.PullRequest, role claim.Role, step record.MergeForwardStep,
	workers *stepWorkers) error {
	addressed, err := e.addressRoles(ctx, tx, issue.Project, []roleRecipient{{issue: issue.Key, role: role, row: issue.Key}}, nil, workers)
	if err != nil {
		return err
	}
	for _, to := range addressed {
		if err := e.enqueue(ctx, tx, to.issue, mergeForwardMessageOf(issue, *pr, role, step)); err != nil {
			return err
		}
	}
	return nil
}

// mergeForwardMessageOf is the merge-forward message of step to role about the record's ask of pr's
// head (record.PullRequest.MergeForward), naming the phase issue stands at and the ask's why: what
// mergeForward, tellRole and queueAsk queue. The ask and the hold, which state the reason
// (record.MergeForwardMessage.Message), name the checks the record's ask names
// (record.MergeForward.Checks: the required checks with no pass on the head, for
// required-check-not-green), so an ask sent again and a hold at a later start name what the first
// ask named, and an ask a release before the checks made names none. A withdrawal states no
// reason and names none.
func mergeForwardMessageOf(issue record.Issue, pr record.PullRequest, role claim.Role, step record.MergeForwardStep) record.MergeForwardMessage {
	asked := pr.MergeForward
	message := record.MergeForwardMessage{Role: role, Step: step, Head: asked.Head, Base: asked.Base,
		Phase: record.StandsAt(issue), PullRequest: pr.Number, Why: asked.Why}
	if step == record.MergeForwardAsk || step == record.MergeForwardHold {
		message.Checks = asked.Checks
	}
	return message
}

// holdStartedWorker holds the worker that has just started in the phase issue stands at, where
// the merge of the head pr stands at is owed to another role (heldWorker). It is the one rule of
// every start of a phase's worker: a move's (mergeForwardOnEntry), the
// architect's retry of a held phase and the operator's restart of a phase's worker (retryPhase),
// and every other way the daemon brings that worker back to its phase's work (holdSentWorker), whose
// worker the first hold may never have reached, since a hold to a claim that failed ends
// undelivered, or reached in a session the new launch does not keep. The hold
// (record.MergeForwardHold) names the phase the issue stands at and has the worker stop writing
// the workspace, merge nothing where it is the merger, and wait for the landed message, which
// mergeForwardLanded sends it as the worker of that phase. The record's ask is left as it is. A
// tree that lingers tells nobody, and neither does a step whose role the engine's deployment no
// longer defines (lostRole, which the hold decision reads: holdOf), as mergeForwardWorker tells
// it nothing. Nor is a worker held whose claim is the asked role's, one agent on both steps
// (oneAgent): the ask covers the hold, which would tell that agent to wait for a merge that is
// its own to make, as mergeForward names that claim once, with the ask (addressRoles), and the
// ready of each launch of that claim asks it again (askAgainAtLaunch). workers is the issue's
// phases rows where the caller read them, nil for none, which the hold then reads only where it
// would hold a worker (holdOf), and addresses the worker from.
func (e *Engine) holdStartedWorker(ctx context.Context, tx pgx.Tx, issue record.Issue, pr *record.PullRequest, workers *stepWorkers) error {
	if pr == nil {
		return nil
	}
	if _, held := heldWorker(issue, *pr); !held {
		return nil
	}
	if lingers, err := record.TreeLingers(ctx, e.store, tx, issue.Tree); err != nil || lingers {
		return err
	}
	asked := pr.MergeForward
	hold, workers, err := e.holdOf(ctx, tx, issue, *pr, workers)
	if err != nil || !hold.holds() {
		return err
	}
	worker := hold.worker
	if err := e.tellRole(ctx, tx, issue, pr, worker, record.MergeForwardHold, workers); err != nil {
		return err
	}
	e.logOnCommit(ctx, "workflow: a worker waits for a merge forward another role was asked", "issue", issue.Key, "tree", issue.Tree,
		"role", worker, "phase", record.StandsAt(issue), "pullRequest", pr.Number, "head", asked.Head, "asked", asked.Asked(), "askedIn", asked.Phase)
	return nil
}

// oneAgent says whether one agent works the steps of the roles a and b of an issue now: the claim
// of the worker on each one's step (record.WorkerClaim, over workers, one read of the issue's
// phases rows) is one claim. Three readers of a merge forward's hold decide by it, as the ask does
// (askAgain): the hold decision of a start and of the asked role's failure notice (holdOf, which
// holdStartedWorker and owedAskClause read) and the completion's fence (mergedForwardRefusalOf).
// The owed answer (api's owedBy) and the idle view's record of each claim (record.FillIdleClaims)
// still read the hold by role (record.MergeForwardHolds).
func oneAgent(workers stepWorkers, a, b claim.Role) (bool, error) {
	first, err := workers.of(a)
	if err != nil {
		return false, err
	}
	second, err := workers.of(b)
	return err == nil && first == second, err
}

// clearMergeForward drops the merge forward the record holds for the pull request of each task of
// issue (record.PullRequest.MergeForward, record.Store.TaskPullRequests), on a move into
// awaiting_children (awaitChildren), where the issue waits on its open children, and when the
// issue leaves the workflow (leave), which ends the work of every task: the ask and its landing
// are of a stretch of work that is over, and a later conflict is asked about afresh. A record that
// holds none is not written. It answers each pull request it cleared as the record held it before
// the clear, in task order, none where it held no merge forward, so a reader of the dropped asks
// reads them by the one rule every reader of the record's ask reads (record.OpenMergeForward).
func (e *Engine) clearMergeForward(ctx context.Context, tx pgx.Tx, issue string) ([]record.PullRequest, error) {
	prs, err := e.store.TaskPullRequests(ctx, tx, issue)
	if err != nil {
		return nil, err
	}
	var cleared []record.PullRequest
	for _, pr := range prs {
		if pr.MergeForward == nil {
			continue
		}
		before := pr
		if err := e.dropMergeForward(ctx, tx, &pr); err != nil {
			return nil, err
		}
		cleared = append(cleared, before)
	}
	return cleared, nil
}

func (e *Engine) dropMergeForward(ctx context.Context, tx pgx.Tx, pr *record.PullRequest) error {
	if pr.MergeForward == nil {
		return nil
	}
	pr.MergeForward = nil
	return e.putPullRequest(ctx, tx, *pr)
}

// mergeForwardLanded records that a merge forward landed (dispatch://INFRA-4374 R1): pr's head,
// just moved by a synchronize (pullRequestSynchronized) or by a reopen at a head pushed while the
// pull request was closed (pullRequestOpened), is the first head off the one the merge forward was
// asked of. It runs in whatever phase issue stands in, and once for each ask: the
// record keeps the new head as the one the merge left (record.MergeForward.Landed), which is a
// new value rather than a change of the one the record holds, since a copy of the pull request
// shares it.
//
// The worker of the phase the issue stands in, when the landed reaches it - the planner, the
// tester, the reviewer, the merger or, at step, the role of the running step (mergeForwardWorker,
// record.MergeForwardWorker) - is told the old head and the new one and to read what the merge
// changed before it goes on (record.MergeForwardLanded). The reviewer is asked for no review of
// the new head: a forward merge after the reviewer's approval needs none. Before the sign-off the
// architect reads the head the merge left, and after it the merger merges that head once the
// checks the repository requires pass, as the landed tells it in merging and its task says
// (task). A reviewer step still to come reviews the head the issue stands at when it runs.
// The architect and the role asked are told nothing more: the architect's checks-red notice
// already said the merge was asked for, and the role asked pushed it; in merging that role is the
// merger, which the landed reaches as the worker of merging. A tree that lingers
// (record.TreeLingers, where every role is suspended) records and tells nothing.
func (e *Engine) mergeForwardLanded(ctx context.Context, tx pgx.Tx, s TaskScope, pr *record.PullRequest) error {
	issue := s.issue
	asked := pr.MergeForward
	if asked == nil || asked.Landed != "" || asked.Head == pr.HeadSHA {
		return nil
	}
	if lingers, err := record.TreeLingers(ctx, e.store, tx, issue.Tree); err != nil || lingers {
		return err
	}
	at := record.StandsAt(issue)
	var recipients []roleRecipient
	worker, told := e.mergeForwardWorker(issue, at, record.MergeForwardLanded)
	if told && record.MergeForwardOwedAt(*asked, at) {
		recipients = append(recipients, roleRecipient{issue: issue.Key, role: worker, row: issue.Key})
	}
	addressed, err := e.addressRoles(ctx, tx, issue.Project, recipients, nil, nil)
	if err != nil {
		return err
	}
	for _, to := range addressed {
		if err := e.enqueue(ctx, tx, to.issue, record.MergeForwardMessage{Role: to.role, Step: record.MergeForwardLanded, Head: asked.Head,
			Landed: pr.HeadSHA, Base: asked.Base, Phase: at, PullRequest: pr.Number, Why: asked.Why}); err != nil {
			return err
		}
	}
	landed := *asked
	landed.Landed = pr.HeadSHA
	pr.MergeForward = &landed
	if err := e.putPullRequest(ctx, tx, *pr); err != nil {
		return err
	}
	e.logOnCommit(ctx, "workflow: the merge forward landed", "issue", issue.Key, "tree", issue.Tree, "phase", at,
		"pullRequest", pr.Number, "head", asked.Head, "landed", pr.HeadSHA)
	return nil
}

// mergeForwardWorker is the worker of the phase issue stands at (at) that a merge forward's
// message of step reaches (record.MergeForwardWorker: at step, the role of the running step), and
// false where none does: a phase whose role is told nothing, and a step whose role the engine's
// deployment no longer defines (lostRole). Such a role's task is stopped (stopLostRole), and the
// owner's next version of the plan, or a person who defines the role again and sets the root back
// to todo, starts it again; so a hold or a landed message to the role is no work of the issue's,
// and a message held for its released claim would bring that claim back (the daemon's
// deliverHeld). The messages a merge forward sends the step's role all read it: its hold when the
// ask is made (mergeForward) and at each start (holdSentWorker, and holdStartedWorker through the
// same lostRole, which the hold decision reads: holdOf), and its landed (mergeForwardLanded). A
// row of such a message already queued ends undelivered (leftMergeForwardAt).
func (e *Engine) mergeForwardWorker(issue record.Issue, at phase.Phase, step record.MergeForwardStep) (claim.Role, bool) {
	worker, reaches := record.MergeForwardWorker(step, issue, at)
	if !reaches || lostRole(worker, e.cfg.Deployment) {
		return "", false
	}
	return worker, true
}

// lostRole says whether deployment lost role: whether role is a role of a deployment's own
// (claim.IsDeploymentRole) that deployment does not define, so no role may start a step of it and
// no message may wake its claim. It is the one rule of a lost role, for a step and a message
// alike. Legion's six roles (claim.Roles) are never lost, whatever deployment is read: the merger
// and the architect, which a merge forward can tell, name no step, so no deployment's table holds
// them, and the other four are in every deployment an engine holds (config.Config.Deployment, and
// New's default). acceptance, the step of Legion's own that the architect works, has the shape of
// a role of a deployment's own, and every such deployment defines it too.
func lostRole(role claim.Role, deployment plan.Deployment) bool {
	return claim.IsDeploymentRole(role) && !deployment.Defines(string(role))
}

// MergeForwardAt reads in tx what a merge-forward message (record.MergeForwardMessage) of issue
// key to role about its pull request number is judged by: the issue, whether its tree lingers
// (record.TreeLingers) and the pull request the message is about (mergeForwardPullRequest). It
// returns the issue and that pull request, with why a message of step to role about the merge
// forward asked of head is no longer to be delivered (leftMergeForwardAt), "" while it is.
// deployment is the roles of a step the running engine holds (Engine.Deployment), which the
// daemon's outbox takes from that engine, so a row a daemon wrote before a restart is judged by
// the deployment of the daemon that runs now. An issue the record does not hold is a nil issue, no
// pull request and no reason.
// The daemon's executor is its one caller: it reads the rule in one transaction at each attempt of
// a row, just before it delivers (the daemon's mergeForwardMessage), so the executor judges each
// queued row by this rule, and no row outlives the state it was written for. The workflow calls
// neither this nor leftMergeForwardAt: it writes these rows only in states the rule accepts. The
// rule is kept beside mergeForward and mergeForwardLanded, which write the rows,
// mergeForwardWorker, which picks the worker they tell, and clearMergeForward, which drops the ask
// they are about, since it restates their states for a row already queued. It is exported for that
// executor. The pull request is its row alone (record.Store.TaskPullRequestRows): the executor
// names its repository and writes nothing of it.
func MergeForwardAt(ctx context.Context, store record.Store, tx pgx.Tx, deployment plan.Deployment, key string, number int, role claim.Role, step record.MergeForwardStep, head string) (*record.Issue, *record.PullRequest, string, error) {
	issue, err := store.Issue(ctx, tx, key)
	if err != nil || issue == nil {
		return nil, nil, "", err
	}
	lingers, err := record.TreeLingers(ctx, store, tx, issue.Tree)
	if err != nil {
		return nil, nil, "", err
	}
	pr, err := mergeForwardPullRequest(ctx, tx, store.TaskPullRequestRows, key, number)
	if err != nil {
		return nil, nil, "", err
	}
	return issue, pr, leftMergeForwardAt(*issue, lingers, pr, deployment, role, step, head), nil
}

// mergeForwardPullRequest is the pull request of issue key a merge-forward message about pull
// request number is about (record.MergeForwardMessage.PullRequest): the issue's row of that number
// among each task's (rows, pullRequestNumbered), nil for none. A pull request has one head branch,
// so one row of the issue holds its number, while two tasks whose heads are one commit can each
// hold an ask of that head, so the number and not the head finds the row. A reader that writes the
// row back reads the rows whole (record.Store.TaskPullRequests: recordAskEnd); one that only
// judges the message reads them alone (TaskPullRequestRows: MergeForwardAt).
func mergeForwardPullRequest(ctx context.Context, tx pgx.Tx, rows func(context.Context, pgx.Tx, string) ([]record.PullRequest, error),
	key string, number int) (*record.PullRequest, error) {
	prs, err := rows(ctx, tx, key)
	if err != nil {
		return nil, err
	}
	return pullRequestNumbered(prs, number), nil
}

// pullRequestNumbered is the pull request of prs numbered number, nil for none.
func pullRequestNumbered(prs []record.PullRequest, number int) *record.PullRequest {
	if at := slices.IndexFunc(prs, func(pr record.PullRequest) bool { return pr.Number == number }); at >= 0 {
		return &prs[at]
	}
	return nil
}

// pullRequestOfTaskIn is the pull request of prs, each task's of an issue in task order
// (record.Store.TaskPullRequests, TaskPullRequestRows), whose task is task
// (record.PullRequest.Task), nil for none: the first, as record.Store.PullRequestOfTask reads it,
// which for the task "" of a run with no plan rows is the row on the issue's own branch.
func pullRequestOfTaskIn(prs []record.PullRequest, task string) *record.PullRequest {
	if at := slices.IndexFunc(prs, func(pr record.PullRequest) bool { return pr.Task == task }); at >= 0 {
		return &prs[at]
	}
	return nil
}

// agentTask is the task of issue's run whose pull request a reader of the merge forward owed to or
// holding role's agent reads (holdSentWorker, askAgain, owedAskClause), and the conflict notices a
// phase worker's launch is told (conflictNoticesAtLaunch) are of, as record.PullRequest.Task
// keys it: the task whose running step the agent of token holds (record.Issue.StepOfAgent, the
// agent read as factAgent reads a fact's claim of role, a held step among them). An agent that
// holds no running step - an implementer whose ask is owed, or whose claim failed, while its task
// stands at a later step - is read on the task of the step whose entry wrote its claim on role's
// phases row (record.PhaseRow.StepTask, the step record.WorkerClaim reads that claim from), else
// on the task that merges (record.StoredPlan.MergingTask). workers is the issue's phases rows
// where the caller read them: the ready's (claimReady), which the conflict notice and the ask take
// from it, the hold's (holdSentWorker) and the move into merging's (askMergerAtEntry). It is nil
// for none, from the failure's clause (owedAskClause) and the end of a row of the ask
// (MergeForwardAskEnded), and agentTask then reads the rows itself, only for an agent that holds
// no running step. stored is the plan of issue's run, which the caller read: the plan of the scope
// it holds (TaskScope.plan), or its own read where it holds none. A run with no plan rows (stored
// nil) reads "", whose row is the issue's own, and each reading of a plan of one task reads its one
// task, which holds the issue's branch (record.StoredPlan.TaskOfBranch), so either reads the
// issue's own pull request. It reads through store, since askAgain runs in the daemon's executor
// with no engine (MergeForwardAskEnded).
func agentTask(ctx context.Context, store record.Store, tx pgx.Tx, issue record.Issue, stored *record.StoredPlan, role claim.Role, token claim.Token,
	workers *stepWorkers) (string, error) {
	if stored == nil {
		return "", nil
	}
	if step, ok := issue.StepOfAgent(factAgent(role, token)); ok {
		return step.Task, nil
	}
	var rows []record.PhaseRow
	if workers != nil {
		rows = workers.rows
	} else {
		read, err := store.Phases(ctx, tx, issue.Key)
		if err != nil {
			return "", err
		}
		rows = read
	}
	if row := record.PhaseRowOf(rows, role); row.StepTask != "" && row.Claim == factClaim(issue, role, token) {
		return row.StepTask, nil
	}
	merging, _ := stored.MergingTask()
	return merging, nil
}

// leftMergeForwardAt says why a merge-forward message of step to role about the merge forward
// asked of head is no longer to be delivered, or "" while it is: the issue is in the workflow, its
// tree does not linger (lingers, record.TreeLingers), role is not a role of the deployment that
// deployment no longer defines (lostRole), and the pull request the record holds for it (pr, nil
// for none) is open and holds a merge forward of head (record.PullRequest.MergeForward) that, for
// an ask or a hold, has not landed. In each other state the message would tell its role of work
// nobody wants any more. The roles of a tree that lingers are suspended. A role the deployment no
// longer defines is one a restart dropped after the row was queued: mergeForwardWorker writes no
// row to it, the boot stopped its task (stopLostRoles), and a delivery would wake its released
// claim, whose launch then fails for want of the role. The workflow drops the ask on a move into
// implementing or awaiting_children and when the issue leaves the workflow (clearMergeForward),
// and a merge forward of another head is a newer ask, which has its own messages. A pull request
// that is not open ends every step: mergeForward asks nothing for one, and no ask, hold or review
// is delivered while it is closed or merged. A same-head reopen queues the ask and the hold again
// where the merge is still owed (askAtReopen). The ask and the hold end at the landing
// (record.MergeForward.Landed): role-message rows run in no order of the issue's, so a hold still
// queued would reach the worker after its landed and tell it to wait for a head that already
// came, and an ask would ask for a merge already pushed. A message to the merger ends when the
// issue no longer stands in merging (record.StandsIn): a backward move gives the workspace to an
// earlier phase, where the merger must not be woken to write or merge. An ask and a hold end once
// the merge of their head is owed to nobody where the issue stands (record.MergeForwardOwedAt), the
// one rule the hold at a start, the fence and the landed message read too, and an ask ends once the
// record's ask of its head names another role (record.MergeForward.Asked): one merge of one head
// has one asked role at a time, and the merger asked in merging ends an implementer's ask of the
// same head made in implementing, which the withdrawal tells it (record.MergeForwardWithdrawn). An
// ask to a claim that ended is the daemon's to end (its deliverHeld), and the ready of the role's
// next launch asks again (askAgainAtLaunch). The record keeps the ask and its earlier landings, so
// their completion fences still stand. The landed is the landing's own message, and it still goes
// after it while its role applies; so does a queued review (record.MergeForwardReview), which
// nothing writes, since a merger task composed with it waits for that review's approval; and so
// does the withdrawal while the record holds an ask of its head that the implementer does not owe
// again.
func leftMergeForwardAt(issue record.Issue, lingers bool, pr *record.PullRequest, deployment plan.Deployment, role claim.Role, step record.MergeForwardStep, head string) string {
	switch {
	case !record.InWorkflow(issue):
		return fmt.Sprintf("the issue has left the workflow, at status %s in %s", issue.Status, issue.Phase)
	case lingers:
		return "the issue's tree lingers or has closed"
	case lostRole(role, deployment):
		return fmt.Sprintf("the deployment no longer defines the role %s", role)
	case pr == nil:
		return "the record holds no pull request for the issue"
	case pr.State != record.PullRequestOpen:
		return fmt.Sprintf("the pull request is %s", pr.State)
	case role == claim.RoleMerger && !record.StandsIn(issue, phase.Merging):
		return fmt.Sprintf("the issue no longer stands in merging, at phase %s", record.StandsAt(issue))
	case pr.MergeForward == nil:
		return "the record holds no merge forward"
	case pr.MergeForward.Head != head:
		return fmt.Sprintf("the merge forward the record holds is of head %s", pr.MergeForward.Head)
	case (step == record.MergeForwardAsk || step == record.MergeForwardHold) && pr.MergeForward.Landed != "":
		return fmt.Sprintf("the merge forward landed at head %s", pr.MergeForward.Landed)
	case step == record.MergeForwardAsk && role != pr.MergeForward.Asked():
		return fmt.Sprintf("the merge forward of head %s is asked of the %s", head, pr.MergeForward.Asked())
	case (step == record.MergeForwardAsk || step == record.MergeForwardHold) && !record.MergeForwardOwedAt(*pr.MergeForward, record.StandsAt(issue)):
		return fmt.Sprintf("the merge of head %s is owed to no role while the issue stands at phase %s", head, record.StandsAt(issue))
	case step == record.MergeForwardWithdrawn && pr.MergeForward.Asked() == claim.RoleImplementer && record.MergeForwardOwedAt(*pr.MergeForward, record.StandsAt(issue)):
		return fmt.Sprintf("the implementer is asked for head %s again", head)
	}
	return ""
}

// mergedForwardHead says whether pr stands at the head a landed merge forward left
// (mergeForwardLanded): the record's ask landed, and the head is still the one the merge left. The
// merger's task reads it (task), so a merger started at that head is told to merge it once the
// checks the repository requires pass, with no new review.
func mergedForwardHead(pr record.PullRequest) bool {
	asked := pr.MergeForward
	return asked != nil && asked.Landed != "" && asked.Landed == pr.HeadSHA
}

// mergedForwardRefusal is the completion fence of a merge forward (dispatch://INFRA-4374 R1): a
// completion of planning, testing, reviewing, step or retro whose commit is the head a merge
// forward was asked of, once that merge landed and the pull request stands at another head,
// reports work on code the issue no longer stands on, and is refused with
// HANDOFF_HEAD_MERGED_FORWARD (handoff), which moves nothing. The workflow keeps that refusal
// under the completion's key (intake.ApplyFact), so a completion at the new head, its handoff
// record naming that head where its phase writes one, is a new key and is applied. The merge
// forward is the record's landed ask (record.MergeForward.Landed) or any that landed before it in
// the same stretch of work (record.MergeForward.Earlier, mergedForwardOf), so a head the first
// merge replaced stays fenced after the head that merge left conflicts in its turn and is merged
// forward again. The refusal names the head that merge replaced, the head it left and the head the
// pull request stands at now, and tells the role to read what the merge changed and complete again
// at that head.
//
// A completion that names no commit is refused the same way once a merge forward of the record's
// stretch of work landed: the tester and the reviewer take their commit from the head their
// handoff record names, and a record that holds no head that parses reports none
// (packages/pi-shared/src/handoff-record.ts), so such a completion says nothing about which head
// its work judged, as the completion route's entry fence holds of a completion behind its entry
// (intake.BehindEntryClause), and the head it judged may be the one the merge replaced. That
// refusal names the head the pull request stands at now and the head the newest merge forward
// that landed left, whose merge the role can read, and tells the role to do the phase's work at
// the head the pull request stands at and complete again at it.
//
// Neither refusal sends the role to the head the pull request stands at while the record's ask of
// that head has not landed and its hold told that role to wait (heldWorker, by
// record.MergeForwardHolds) - the head an earlier merge left conflicts in its turn, its merge
// forward is asked in the phase the completion reports or before the move that started that phase,
// and the hold reaches the role that completes it (record.MergeForwardWorker) - since that hold
// tells the role not to complete at that head (record.MergeForwardHold). At step that role is the
// role of the running step (record.Issue.WorkerAt), the one mergeForwardLanded tells at the landing,
// whichever role of the deployment the hold first reached. Then the refusal names the head the
// pull request stands at, says its merge forward is asked and has not landed, and tells the role
// to wait for the daemon's landed message (record.MergeForwardLanded) and do the phase's work at
// the head that message names (mergedForwardFence.Wait). That wait is told only to a role the
// ask's hold was sent to: every other completion is answered as above, at the head the pull
// request stands at, since no hold told its role not to complete there. The implementer, whose
// completion of retro is fenced, is sent no hold, the merge being its own to make; and an ask made
// in implementing sends none, and stands into the next phase when the move there does not ask
// again (mergeForwardOnEntry), as at a head the record no longer holds in a confirmed conflict.
// The owed route reads the same rule (api's owedBy), so a role this answers with the wait is one
// that route tells it owes no completion.
//
// A phase that ends with a handoff record is told to write it again, with its `head` set to the
// head the role is told to complete at, since a completion naming the record it already named is
// the one the route answers as received (api/handoff.go) and the commit the completion reports is
// the head the record names.
//
// The fence is the merge forward's alone, not every push's: a completion at the current head, at
// a head no merge forward replaced, naming no commit while no merge forward has landed, or of any
// other phase passes it. handoff asks it only of a completion of the phase the issue stands in,
// so a completion of a phase the issue has left passes it too: that completion moves nothing, and
// its handoff is the report of the work the role did before the move, which the next phase reads
// (leftItsPhase). The reviewer whose approval moved the issue on completes reviewing after the
// move, at the head it reviewed, and a landed merge forward asks it for no new review, so a
// refusal would lose the report of that review for good.
//
// The fence knows a head by its name alone, which leaves one completion it cannot judge. A role of
// the deployment reports the commit its workspace stands on (`@-`, pi-shared's handoff-record.ts),
// so where that role made a commit of its own above a head a merge forward replaced, its
// completion names that commit: neither the replaced head nor the head the pull request stands at,
// it passes. Refusing it would take the commit's ancestry, which the daemon does not hold: the
// record keeps each merge forward's replaced head and the head it left, not a commit graph, and a
// commit the role did not push is on no remote that GitHub could be asked about.
//
// It answers false where it does not refuse.
func mergedForwardRefusal(issue record.Issue, role claim.Role, reported phase.Phase, commit string, pr *record.PullRequest) (mergedForwardFence, bool) {
	switch reported {
	case phase.Planning, phase.Testing, phase.Reviewing, phase.Step, phase.Retro:
	default:
		return mergedForwardFence{}, false
	}
	if pr == nil || pr.MergeForward == nil || commit == pr.HeadSHA {
		return mergedForwardFence{}, false
	}
	asked := pr.MergeForward
	fence := mergedForwardFence{Issue: issue.Key, Role: role, Reported: reported, Number: pr.Number, Head: pr.HeadSHA, Base: asked.Base}
	if commit == "" {
		fence.Landed = asked.Landed
		if fence.Landed == "" && len(asked.Earlier) > 0 {
			fence.Landed = asked.Earlier[len(asked.Earlier)-1].Landed
		}
		if fence.Landed == "" {
			return mergedForwardFence{}, false
		}
	} else {
		replaced, ok := mergedForwardOf(asked, commit)
		if !ok {
			return mergedForwardFence{}, false
		}
		fence.Replaced, fence.Landed = replaced.Head, replaced.Landed
	}
	held, holds := heldWorker(issue, *pr)
	fence.Wait = holds && held == role
	return fence, true
}

// mergedForwardRefusalOf is mergedForwardRefusal as the completion route judges it (handoff), with
// the issue's phases rows read in tx: where the fence tells role to wait for the open merge of the
// head the pull request stands at (mergedForwardFence.Wait), and the claim of role's worker is the
// claim of the worker on the asked role's step, one agent on both steps (oneAgent), that merge is
// the completing agent's own to make, and no hold told it to wait (holdStartedWorker holds no such
// worker): the fence tells it to make the merge (mergedForwardFence.Own) in place of the wait.
func (e *Engine) mergedForwardRefusalOf(ctx context.Context, tx pgx.Tx, issue record.Issue, role claim.Role, reported phase.Phase, commit string,
	pr *record.PullRequest) (mergedForwardFence, bool, error) {
	fence, fenced := mergedForwardRefusal(issue, role, reported, commit, pr)
	if !fenced || !fence.Wait {
		return fence, fenced, nil
	}
	workers, err := e.workersOf(ctx, tx, issue)
	if err != nil {
		return mergedForwardFence{}, false, err
	}
	asked := pr.MergeForward.Asked()
	one, err := oneAgent(workers, role, asked)
	if err != nil {
		return mergedForwardFence{}, false, err
	}
	if one {
		fence.Wait, fence.Own = false, asked
	}
	return fence, true, nil
}

// mergedForwardFence is a refusal of mergedForwardRefusal as the values its sentence is composed
// of (Message), so what the refusal tells its role is a value, not a reading of its words: the role
// whose completion is refused, which the refusal answers; the phase it reported; the pull request
// and the head it stands at; the base of the record's merge forward; the head the completion is
// at, which a merge forward replaced, "" for a completion that names none; the head that merge
// left, or the newest one that landed for a completion naming none, whose merge the role can read;
// and the instruction. Wait is the instruction to wait for the daemon's message that the open
// merge of Base onto Head landed and then do the phase's work at the new head that message names,
// told only to the role the ask's hold told to wait (heldWorker). Own is the role that open merge
// was asked of where the completing agent works that role's step too (mergedForwardRefusalOf),
// "" otherwise: that agent is told to make the merge itself and push it, and do the phase's work
// at the head it leaves. Otherwise the role is told to do the phase's work at Head now.
type mergedForwardFence struct {
	Issue    string
	Role     claim.Role
	Reported phase.Phase
	Number   int
	Head     string
	Base     string
	Replaced string
	Landed   string
	Wait     bool
	Own      claim.Role
}

// Message is the refusal's sentence: what the completion reports, the merge forward that replaced
// that head or the newest that landed, and the instruction Wait or Own names. A phase that ends with a
// handoff record is told to write it again, its `head` set to the head it completes at.
func (f mergedForwardFence) Message() string {
	var clause string
	if f.Replaced == "" {
		clause = fmt.Sprintf("names no head, so it says nothing about which head its work judged, and a merge of %s forward landed at head %s",
			f.Base, f.Landed)
	} else {
		clause = fmt.Sprintf("is at head %s, and a merge of %s forward replaced that head with head %s", f.Replaced, f.Base, f.Landed)
	}
	again := "complete again at that head"
	if word, _, ok := phase.Handoff(f.Reported); ok {
		again = fmt.Sprintf("write this phase's handoff again with `dispatch handoff-write --issue %s --phase %s --body-file <file>`, its `head` set to that head, and complete again naming it",
			f.Issue, word)
	}
	var next string
	switch {
	case f.Wait:
		next = fmt.Sprintf("Pull request #%d stands at head %s now, and the merge of %s forward onto head %s is asked and has not landed. Wait for the daemon's message that this merge landed, do the phase's work at the new head that message names, then %s; this completion changed nothing",
			f.Number, f.Head, f.Base, f.Head, again)
	case f.Own != "":
		next = fmt.Sprintf("Pull request #%d stands at head %s now, and the merge of %s forward onto head %s is asked of you, as the %s, and has not landed: the merge is yours to make. Merge %s forward and push it, do the phase's work at the head that merge leaves, then %s; this completion changed nothing",
			f.Number, f.Head, f.Base, f.Head, f.Own, f.Base, again)
	default:
		next = fmt.Sprintf("Pull request #%d stands at head %s now. Read what the merge changed with `git show --remerge-diff %s`, do the phase's work at head %s, then %s; this completion changed nothing",
			f.Number, f.Head, f.Landed, f.Head, again)
	}
	return fmt.Sprintf("the %s's completion of phase %s of %s %s. %s", f.Role, f.Reported, f.Issue, clause, next)
}

// Result is the refusal as the completion route answers it: HANDOFF_HEAD_MERGED_FORWARD with
// Message.
func (f mergedForwardFence) Result() intake.Result {
	return refused("HANDOFF_HEAD_MERGED_FORWARD", f.Message())
}

// mergedForwardOf is the merge forward of the record's stretch of work that replaced commit: the
// ask the record holds, when it landed and commit is its head, or else the newest of the merge
// forwards that landed before it (record.MergeForward.Earlier) whose head commit is. It answers
// false where no merge forward the record keeps replaced commit.
func mergedForwardOf(asked *record.MergeForward, commit string) (record.LandedMergeForward, bool) {
	if asked.Landed != "" && asked.Head == commit {
		return record.LandedMergeForward{Head: asked.Head, Landed: asked.Landed}, true
	}
	for i := len(asked.Earlier) - 1; i >= 0; i-- {
		if asked.Earlier[i].Head == commit {
			return asked.Earlier[i], true
		}
	}
	return record.LandedMergeForward{}, false
}

// conflictConfirmDone releases a first conflicting read that no second read confirmed or
// released (intake.ConflictConfirmDone): the second read's row (record.ConflictConfirm) read
// GitHub's UNKNOWN up to its last attempt, or no read of it succeeded (Unread). The first read is
// cleared while the record still holds the row's own, of the fact's head and made at its
// FirstReadAt, so the next read that finds the head conflicting starts the two reads again
// (mergeability), and the release is logged with both reads as a MERGEABLE release is. A record
// that holds no first read of that head and time - a later read already confirmed or released
// it, the head moved and a read of the new head made one of its own, or a MERGEABLE read released
// it and a later CONFLICTING read of the same head made a newer one, whose own row reads it - is
// left as it is. It acts on nothing and moves nothing. The record is the pull request the fact
// names, among each task's of the issue (record.Store.TaskPullRequests), so the release writes
// that row and no other task's.
func (e *Engine) conflictConfirmDone(ctx context.Context, tx pgx.Tx, fact intake.ConflictConfirmDone) (intake.Result, error) {
	prs, err := e.store.TaskPullRequests(ctx, tx, fact.Issue)
	if err != nil {
		return intake.Result{}, err
	}
	pr := pullRequestNumbered(prs, fact.Number)
	if pr == nil || pr.ConflictRead == nil || pr.ConflictRead.Head != fact.Head || !pr.ConflictRead.At.Equal(fact.FirstReadAt) {
		return intake.Result{}, nil
	}
	first := *pr.ConflictRead
	pr.ConflictRead = nil
	if err := e.putPullRequest(ctx, tx, *pr); err != nil {
		return intake.Result{}, err
	}
	e.logOnCommit(ctx, "workflow: a second read did not confirm the conflict",
		"issue", pr.Issue, "pullRequest", pr.Number, "head", first.Head, "base", first.Base,
		"firstReadAt", first.At, "readAt", e.now(), "unread", fact.Unread)
	return intake.Result{}, nil
}
