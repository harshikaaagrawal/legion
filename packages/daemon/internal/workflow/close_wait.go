package workflow

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/dispatch"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
)

// closeView is one reading of what a merged issue's close waits for: the facts the predicate
// judged (record.CloseFacts), its answer (record.CloseWaitOf), the newest read's answer where it
// decodes, and the issue's tree as the reading found it, which the stored wait names the items
// beneath by.
type closeView struct {
	facts   record.CloseFacts
	wait    record.CloseWait
	answer  *record.CheckReadAnswer
	members []record.Issue
}

// closeWait is the one reader of the predicate's inputs: it reads each of them for issue in tx and
// judges them (record.CloseWaitOf), counting a read only after the issue's newest entry into
// verifying, which the stored wait keeps (record.StoredWait.Entered).
func (e *Engine) closeWait(ctx context.Context, tx pgx.Tx, issue record.Issue) (closeView, error) {
	stored, err := storedWaitOf(issue)
	if err != nil {
		return closeView{}, err
	}
	return e.closeWaitFrom(ctx, tx, issue, stored.Entered)
}

// closeWaitFrom is closeWait with entered as the issue's newest entry into verifying: the moment
// of a merge that enters it now, at which no read made before counts. The tree is read as the
// store holds it, with issue in place of the issue's own row: a merge that enters verifying reads
// the issues beneath it with the issue already there, so a child the daemon held at admitted under
// it in merging counts as beneath it once it is no longer accepted (record.Accepted).
func (e *Engine) closeWaitFrom(ctx context.Context, tx pgx.Tx, issue record.Issue, entered time.Time) (closeView, error) {
	members, err := e.treeMembers(ctx, tx, issue)
	if err != nil {
		return closeView{}, err
	}
	for i := range members {
		if members[i].Key == issue.Key {
			members[i] = issue
		}
	}
	read, err := e.store.NewestCheckRead(ctx, tx, issue.Key)
	if err != nil {
		return closeView{}, err
	}
	checks, err := e.store.ProductionChecksOf(ctx, tx, issue.Key, issue.Generation)
	if err != nil {
		return closeView{}, err
	}
	defects, err := e.store.OpenDefects(ctx, tx, issue.Key)
	if err != nil {
		return closeView{}, err
	}
	facts := record.CloseFacts{
		Repo: issue.Repo, Merge: issue.Merge, Entered: entered, Beneath: record.OpenBeneath(issue, members), Read: read,
		Generation: issue.Generation, Production: checks, ProductionOn: e.checkRole() != "", Defects: defects,
		OpenChange: record.OnNextChange(issue),
	}
	view := closeView{facts: facts, members: members}
	if read != nil && read.Failure == "" && len(read.Answer) > 0 {
		var answer record.CheckReadAnswer
		if err := json.Unmarshal(read.Answer, &answer); err == nil {
			view.answer = &answer
			if view.facts.OpenChildren, err = e.openChildren(ctx, tx, answer.Children, members); err != nil {
				return closeView{}, err
			}
		}
	}
	view.wait = record.CloseWaitOf(view.facts)
	return view, nil
}

// openChildren is each child of the read's Dispatch issue that the children-first rule reads as
// open (record.ChildOpen) and that the issues beneath do not already count: a child the record
// holds in the workflow as a member of this tree is an issue beneath (record.OpenBeneath), whose
// own record judges it. A child that is a tree of its own is no member, so OpenBeneath never
// counts it, and it is kept here as ChildOpen answers, its record read from the store whatever
// tree holds it. So no close comes past such a child while its work has still to land; once it
// stands in verifying it holds the close no longer, since its checks are its own tree's (D10).
func (e *Engine) openChildren(ctx context.Context, tx pgx.Tx, children []dispatch.IssueChild, members []record.Issue) ([]string, error) {
	byKey := make(map[string]record.Issue, len(members))
	for _, member := range members {
		byKey[member.Key] = member
	}
	var open []string
	for _, child := range children {
		member, beneath := byKey[child.Key]
		recorded := &member
		if !beneath {
			read, err := e.store.Issue(ctx, tx, child.Key)
			if err != nil {
				return nil, err
			}
			recorded = read
		}
		if !record.ChildOpen(record.DispatchIssueRow{Key: child.Key, Status: child.Status}, recorded) {
			continue
		}
		if beneath && record.InWorkflow(member) {
			continue
		}
		open = append(open, child.Key)
	}
	slices.Sort(open)
	return open, nil
}

// storedWaitOf is the stored wait the issue's row holds (issues.close_wait), the zero wait where
// none was stored.
func storedWaitOf(issue record.Issue) (record.StoredWait, error) {
	var stored record.StoredWait
	if len(issue.CloseWait) == 0 {
		return stored, nil
	}
	if err := json.Unmarshal(issue.CloseWait, &stored); err != nil {
		return record.StoredWait{}, fmt.Errorf("read the stored wait of %s: %w", issue.Key, err)
	}
	return stored, nil
}

// putStoredWait sets the issue's stored wait to stored, as the row's JSON.
func putStoredWait(issue *record.Issue, stored record.StoredWait) error {
	encoded, err := json.Marshal(stored)
	if err != nil {
		return fmt.Errorf("store the wait of %s: %w", issue.Key, err)
	}
	issue.CloseWait = encoded
	return nil
}

// waitOf is the stored wait of view: each item the close waits for, with since when it stands.
// An item that stood in old in the same state keeps its since. Every other item stands from now.
// Entered is old's: only an entry into verifying sets it (enterVerifying, endChange). Ended and
// Closed are set by the change's end and the close alone, so each is said in one version.
//
// Withdrawn is old's, whole: a withdrawal stays in the wait until a version of close-wait.md
// holding it is uploaded, which is what says it once (daemon's closeWaitPublish clears exactly
// what its version showed). Every writer of the wait goes through this, the entry into verifying
// and a lingering tree's merge among them, so a withdrawal made before a merge reaches the first
// version written after it. A caller with one to add appends it to this.
func (e *Engine) waitOf(issue record.Issue, view closeView, old record.StoredWait, now time.Time) record.StoredWait {
	wait := view.wait
	stored := record.StoredWait{Entered: old.Entered, Withdrawn: slices.Clone(old.Withdrawn)}
	blocks := map[string]dispatch.CheckBlock{}
	if view.answer != nil {
		for _, block := range view.answer.Results.Checks {
			blocks[block.BlockID] = block
		}
	}
	for _, check := range wait.Checks {
		item := record.WaitCheck{ID: check.Check, When: blocks[check.Check].When, Answer: check.Answer, Reason: check.Reason, Since: now}
		for _, was := range old.Checks {
			if was.ID == item.ID && was.Answer == item.Answer && was.Reason == item.Reason {
				item.Since = was.Since
			}
		}
		stored.Checks = append(stored.Checks, item)
	}
	// The singular term carries an opening exactly when it copies a real blocker from the list.
	// Opening and awaiting_change name a check that does not exist yet, so they carry no opening.
	if wait.Production != "" {
		oldHolds := old.ProductionHolds()
		for _, check := range view.facts.Production {
			state := record.ProductionCheckState(check)
			if state == "" || check.Generation == 0 {
				continue
			}
			item := record.WaitProduction{State: state, Generation: check.Generation, MergeSHA: check.MergeSHA, OpenedAt: &check.OpenedAt, Since: now}
			if check.Open() {
				item.NextLookAt = check.WakeAt
			} else {
				item.Outcome = check.Outcome
			}
			for _, was := range oldHolds {
				if sameProductionHold(was, item) {
					item.Since = was.Since
					break
				}
			}
			stored.ProductionChecks = append(stored.ProductionChecks, item)
		}
		if wait.Production == record.ProductionOpening || wait.Production == record.ProductionAwaitingChange {
			item := record.WaitProduction{State: wait.Production, Generation: issue.Generation, MergeSHA: issue.Merge.SHA, Since: now}
			if was := old.Production; was != nil && sameProductionHold(*was, item) {
				item.Since = was.Since
			}
			stored.Production = &item
		} else {
			stored.Production = &stored.ProductionChecks[0]
		}
	}
	statuses := map[string]string{}
	for _, member := range view.members {
		statuses[member.Key] = member.Status
	}
	stored.Beneath = waitIssues(wait.Beneath, statuses, old.Beneath, now)
	children := map[string]string{}
	if view.answer != nil {
		for _, child := range view.answer.Children {
			children[child.Key] = child.Status
		}
	}
	stored.OpenChildren = waitIssues(wait.OpenChildren, children, old.OpenChildren, now)
	for _, id := range wait.Defects {
		for _, defect := range view.facts.Defects {
			if strconv.FormatInt(defect.ID, 10) == id {
				stored.Defects = append(stored.Defects, waitReason(defect))
			}
		}
	}
	if wait.OpenChange {
		change := record.WaitChange{Generation: issue.NextChange, Reasons: []record.WaitReason{}, Since: now}
		for _, defect := range view.facts.Defects {
			if defect.CarriedBy == issue.NextChange {
				change.Reasons = append(change.Reasons, waitReason(defect))
			}
		}
		if was := old.NextChange; was != nil && was.Generation == change.Generation {
			change.Since = was.Since
		}
		stored.NextChange = &change
	}
	if wait.Unread {
		cause := unreadCause(issue, view)
		item := record.WaitUnread{Cause: cause, Since: now}
		if was := old.Unread; was != nil && was.Cause == cause {
			item.Since = was.Since
		}
		stored.Unread = &item
	}
	if wait.Unapproved && view.answer != nil {
		item := record.WaitUnapproved{Checks: record.UnapprovedChecks(view.answer.Approval), Since: now}
		if was := old.Unapproved; was != nil && slices.Equal(was.Checks, item.Checks) {
			item.Since = was.Since
		}
		stored.Unapproved = &item
	}
	return stored
}

// waitIssues is the issues keys name, each with its status in statuses and since when it stands:
// since its entry in old where it stood there in the same status, now otherwise.
func waitIssues(keys []string, statuses map[string]string, old []record.WaitIssue, now time.Time) []record.WaitIssue {
	var issues []record.WaitIssue
	for _, key := range keys {
		item := record.WaitIssue{Key: key, Status: statuses[key], Since: now}
		for _, was := range old {
			if was.Key == key && was.Status == item.Status {
				item.Since = was.Since
			}
		}
		issues = append(issues, item)
	}
	return issues
}

// waitReason is a reason of a next change, or a reported defect, as the stored wait names it: a
// reported defect with the role that reported it and the head it saw it at.
func waitReason(defect record.Defect) record.WaitReason {
	return record.WaitReason{ID: defect.ID, Kind: defect.Kind, Text: defect.Text, Check: defect.Check, Role: defect.Role, Head: defect.Head,
		Since: defect.ReportedAt}
}

// The causes of a newest read of an issue's checks that holds no answer to read, as a look's task
// (lookChecksOf) and the close's wait (unreadCause) both give them: no read stored, a read that
// failed (readFailedCause, with why), and an answer that does not decode. The close's wait
// appends " since the merge" to noReadCause.
const (
	noReadCause        = "no read of the checks"
	undecodedReadCause = "the read's answer does not decode"
)

// readFailedCause is the cause of a stored read that failed, with what the read said of why.
func readFailedCause(failure string) string { return "the read failed: " + failure }

// unreadCause is why the newest read does not count: none since the entry, a failed one, one in
// flight across the entry, an answer that does not decode, or checks whose bases name no merge
// commit of the newest merge, with what Dispatch said of each where it said anything.
func unreadCause(issue record.Issue, view closeView) string {
	read := view.facts.Read
	switch {
	case read == nil:
		return noReadCause + " since the merge"
	case read.Failure != "":
		return readFailedCause(read.Failure)
	case !read.ReadAt.After(view.facts.Entered):
		return "the read began before the entry into verifying"
	case view.answer == nil:
		return undecodedReadCause
	}
	var said []string
	for _, check := range view.answer.Results.Checks {
		if check.ComparedNothing != "" {
			said = append(said, fmt.Sprintf("%s: %s", check.BlockID, check.ComparedNothing))
		}
	}
	cause := fmt.Sprintf("no basis of the read names the merge commit %s", issue.Merge.SHA)
	if len(said) > 0 {
		cause += ". Dispatch said:" + bulleted(said)
	}
	return cause
}

// askCloseRead queues the read of issue's checks (record.CloseRead) where none waits to run: one
// row waits for an issue at a time, and the read it makes when it runs answers every event before
// it. A row that runs already may have read Dispatch before this event, and the read it carries
// back is applied while its row is claimed, so only a row no runner has claimed counts, and that
// row is held until tx ends, so no runner claims it before this event commits
// (record.Store.OutboxWaiting).
func (e *Engine) askCloseRead(ctx context.Context, tx pgx.Tx, issue record.Issue) error {
	return e.askCloseReadAt(ctx, tx, issue, e.now())
}

// askCloseReadAt is askCloseRead due at at: now for an event that asks for a read, later for the
// backoff of a read that did not count. A row of the issue that waits is made due at the earlier
// of its own time and at (record.Store.ExpediteOutbox) rather than left where it stands, since a
// backoff can have left it an hour out and an event's read would wait that hour for it. So a
// later ask moves no nearer row out, and no ask queues a second row: the issue keeps one read.
func (e *Engine) askCloseReadAt(ctx context.Context, tx pgx.Tx, issue record.Issue, at time.Time) error {
	waiting, found, err := e.store.OutboxWaiting(ctx, tx, issue.Key, record.OutboxKindCloseRead)
	if err != nil {
		return err
	}
	if found {
		_, err := e.store.ExpediteOutbox(ctx, tx, waiting, at)
		return err
	}
	return e.enqueueAt(ctx, tx, issue.Key, record.CloseRead{Generation: issue.Generation}, at)
}

// publishWait makes the row that writes issue's stored wait onto close-wait.md due now: the row of
// the issue that waits to run is made due now where it was due later (record.Store.ExpediteOutbox),
// and one is queued where none waits, so the issue keeps one row. The row renders the wait the
// record holds when it runs, so one waiting row stands for every change before it runs, once it is
// due: a row on the backoff of a failed attempt would carry this change to Dispatch only when the
// backoff ran out (D11). A row that runs already may have rendered the wait before this change, so
// it does not count, and the waiting row is held until tx ends, so no lane claims it before this
// change commits (record.Store.OutboxWaiting).
func (e *Engine) publishWait(ctx context.Context, tx pgx.Tx, issue record.Issue) error {
	waiting, found, err := e.store.OutboxWaiting(ctx, tx, issue.Key, record.OutboxKindCloseWaitPublish)
	if err != nil {
		return err
	}
	if found {
		_, err := e.store.ExpediteOutbox(ctx, tx, waiting, e.now())
		return err
	}
	return e.enqueue(ctx, tx, issue.Key, record.CloseWaitPublish{Generation: issue.Generation})
}

// closeReadAgain is when a read that did not decide is made again (readAgainSince): one whose
// basis named no merge commit of the newest merge, or one with a check Dispatch could not place
// or read. It is as long after now as the wait has stood so, between a minute and an hour, so a
// merge Dispatch orders soon is read soon and one it never orders costs a read an hour.
func closeReadAgain(now time.Time, unreadSince time.Time) time.Time {
	wait := min(max(now.Sub(unreadSince), time.Minute), time.Hour)
	return now.Add(wait)
}

// enterVerifying is the move of s's task, the task that merges, into verifying on trigger, the
// merge, where its close waits (D1), at place, the merge row's own place (Row.ToPlace): the move
// itself (arrive, which writes the status testing and no message, the task done at its merge and
// the issue in verifying over it), the stored wait with the moment of the entry, since when the
// issue waits (GitHub's merged_at of the merge), the row that writes close-wait.md, the first read
// of the checks, and one close-waits notice to the owning architect. It starts nobody and suspends
// nothing: no role works the wait, the claims and the pod stand, and the idle release frees the
// pod.
//
// The merge ends the change it merged (changeMerged), whose reasons it marks merged, and it records
// whether the merger's completion of the generation that merged is still owed
// (Issue.MergerCompletionOwed), which a next change waits for (changeDue) and which lets the merger
// report a defect in verifying until it lands (mayReportDefect). The move out of merging also ends
// the slot binding of the approval (endSlotBinding): verifying holds no slot (record.MainRule), and
// a binding left live there would mark a start in retro, an implementer's phase while the issue
// waits (phase.RoleFor), for a slot no pass gives.
func (e *Engine) enterVerifying(ctx context.Context, tx pgx.Tx, s TaskScope, trigger TriggerKind, place record.TaskPlace, handoff record.PhaseRow, pr *record.PullRequest) error {
	if err := e.endSlotBinding(ctx, tx, &s.issue); err != nil {
		return err
	}
	now := e.now()
	ended, err := e.mergedEntry(ctx, tx, &s, pr, now)
	if err != nil {
		return err
	}
	entering := s.issue
	entering.Phase, entering.Hold = phase.Verifying, nil
	view, err := e.closeWaitFrom(ctx, tx, entering, now)
	if err != nil {
		return err
	}
	if err := e.enterWait(&s.issue, view, ended, now); err != nil {
		return err
	}
	_, issue, err := e.arrive(ctx, tx, &s, trigger, phase.Verifying, place, nil, handoff, pr, "")
	if err != nil {
		return err
	}
	if _, err := e.clearMergeForward(ctx, tx, issue.Key); err != nil {
		return err
	}
	return e.waitEntered(ctx, tx, issue, view, pr)
}

// enterWait writes issue's stored wait as a merge's entry into verifying leaves it: the wait of
// view (waitOf, over the wait the issue stored), entered at now and ended as the merge ended its
// change (ended, mergedEntry), and, where the issue names no time since which its close waits, the
// time of its merge snapshot (GitHub's merged_at). Both entries into verifying from a merge write
// it, the table's (enterVerifying) and a lingering tree's (closeMerged).
func (e *Engine) enterWait(issue *record.Issue, view closeView, ended *record.WaitChangeEnd, now time.Time) error {
	old, err := storedWaitOf(*issue)
	if err != nil {
		return err
	}
	stored := e.waitOf(*issue, view, old, now)
	stored.Entered, stored.Ended = now, ended
	if err := putStoredWait(issue, stored); err != nil {
		return err
	}
	if issue.CloseWaitSince == nil && !issue.Merge.MergedAt.IsZero() {
		since := issue.Merge.MergedAt.UTC()
		issue.CloseWaitSince = &since
	}
	return nil
}

// waitEntered is what every entry into verifying queues after its write: the row that writes
// close-wait.md, the first read of the checks, and the close-waits notice.
func (e *Engine) waitEntered(ctx context.Context, tx pgx.Tx, issue record.Issue, view closeView, pr *record.PullRequest) error {
	if err := e.publishWait(ctx, tx, issue); err != nil {
		return err
	}
	if err := e.askCloseRead(ctx, tx, issue); err != nil {
		return err
	}
	number := issue.Merge.Number
	if pr != nil {
		number = pr.Number
	}
	e.logOnCommit(ctx, "workflow: a merged issue waits in verifying for the checks of its goal", "issue", issue.Key, "tree", issue.Tree,
		"pullRequest", number, "beneath", view.wait.Beneath)
	return e.notice(ctx, tx, issue.Key, record.Notice{Kind: "close-waits", Role: claim.RoleArchitect, Reason: closeWaitsReason(issue, number, view.wait)})
}

// closeWaitsReason is the close-waits notice of an entry into verifying: the merge, that the issue
// waits there with the status testing, each issue beneath it the close waits for, and where the
// wait is read.
func closeWaitsReason(issue record.Issue, number int, wait record.CloseWait) string {
	reason := fmt.Sprintf("Pull request #%d of %s merged. %s now waits in verifying for the checks of its goal, with the status testing.", number, issue.Key, issue.Key)
	if len(wait.Beneath) > 0 {
		reason += " Its close also waits for these issues beneath it:" + bulleted(wait.Beneath) + "\n"
	} else {
		reason += " "
	}
	return reason + "Read what the close waits for in close-wait.md and in legion state."
}

// bulleted is items one to a line, each after a dash, so a notice that names many items keeps each
// sentence short: the sentence before it ends in a colon.
func bulleted(items []string) string {
	var text strings.Builder
	for _, item := range items {
		text.WriteString("\n- " + item)
	}
	return text.String()
}

// closeChecksRead applies the read of an issue's checks (intake.CloseChecksRead): it stores the
// read as the issue's newest (record.Store.PutCheckRead), which keeps a read only where no later
// one stands, and judges the close of an issue in verifying on it.
func (e *Engine) closeChecksRead(ctx context.Context, tx pgx.Tx, fact intake.CloseChecksRead) (intake.Result, error) {
	issue, err := e.store.Issue(ctx, tx, fact.Issue)
	if err != nil || issue == nil {
		return intake.Result{}, err
	}
	read := record.CheckRead{Issue: fact.Issue, Generation: fact.Generation, ReadAt: fact.ReadAt.UTC(), Failure: fact.Failure, RecordedAt: e.now()}
	if fact.Answer != nil && fact.Failure == "" {
		encoded, err := json.Marshal(fact.Answer)
		if err != nil {
			return intake.Result{}, fmt.Errorf("store the read of %s's checks: %w", fact.Issue, err)
		}
		read.Answer = encoded
	} else if read.Failure == "" {
		read.Failure = "the read carried no answer"
	}
	kept, err := e.store.PutCheckRead(ctx, tx, read)
	if err != nil || !kept {
		return intake.Result{}, err
	}
	if issue.Phase != phase.Verifying {
		if record.OnNextChange(*issue) {
			return intake.Result{}, e.judgeOpenChange(ctx, tx, *issue, nil)
		}
		return intake.Result{}, nil
	}
	if err := e.openCheckAtRead(ctx, tx, *issue); err != nil {
		return intake.Result{}, err
	}
	if err := e.lookAfterNotRunRead(ctx, tx, *issue, read); err != nil {
		return intake.Result{}, err
	}
	return intake.Result{}, e.judgeClose(ctx, tx, *issue)
}

// openCheckAtRead opens the production check of issue, which waits in verifying, at a fresh read
// (D6): a read that counts, made after the issue's newest entry into verifying with each check's
// basis at the newest merge (record.CloseWait.Unread), with nothing beneath it in the workflow, no
// reason of a next change waiting, a reported one or a check Dispatch computes as failed, and no
// change open, where no check stands for the issue's merge (checkStands, openCheck): in verifying,
// only a check the close's production term counts, of the issue's generation and merge
// (record.ProductionCheck.CountsFor), since the opening and the term read one rule, or the close
// would wait for an opening that nothing makes. So the bound never counts from a read that names an
// earlier merge, and a fail's next change opens the check of its own merge. A merged root whose
// children still run opens its check at the read its last child's leave queues, so its bound
// counts from that open. A project that runs no production check opens nothing.
func (e *Engine) openCheckAtRead(ctx context.Context, tx pgx.Tx, issue record.Issue) error {
	if e.checkRole() == "" {
		return nil
	}
	view, err := e.closeWait(ctx, tx, issue)
	if err != nil {
		return err
	}
	if view.wait.Unread {
		return nil
	}
	failed := slices.ContainsFunc(view.wait.Checks, func(check record.CheckWait) bool { return check.State == record.CheckStateFail })
	if len(view.wait.Beneath) > 0 || len(changeReasons(issue, view)) > 0 || failed || view.facts.OpenChange {
		return nil
	}
	if slices.ContainsFunc(view.facts.Production, func(check record.ProductionCheck) bool {
		return e.checkStands(issue, check, issue.Merge)
	}) {
		return nil
	}
	lingers, err := record.TreeLingers(ctx, e.store, tx, issue.Tree)
	if err != nil {
		return err
	}
	return e.openCheck(ctx, tx, issue, issue.Merge, lingers)
}

// resultChanged is a change of what Dispatch computes for an issue's checks
// (intake.DispatchResultChanged): a result recorded or retracted, a pull request's move, or a
// deploy. It reads the issue once and takes one path. An issue in verifying has its checks read
// again, since none of these decides a check, and a result recorded after the production check
// closed as not run opens one more look (lookAfterNotRun). A done issue that this release closed
// on its checks tells the controller of a fail (tellClosedCheckFailed).
func (e *Engine) resultChanged(ctx context.Context, tx pgx.Tx, fact intake.DispatchResultChanged) (intake.Result, error) {
	issue, err := e.store.Issue(ctx, tx, fact.Key)
	if err != nil || issue == nil {
		return intake.Result{}, err
	}
	switch issue.Phase {
	case phase.Done:
		return intake.Result{}, e.tellClosedCheckFailed(ctx, tx, *issue, fact)
	case phase.Verifying:
		if err := e.lookAfterNotRun(ctx, tx, *issue, fact); err != nil {
			return intake.Result{}, err
		}
		return intake.Result{}, e.askCloseRead(ctx, tx, *issue)
	}
	// An open next change ends when each of its reasons is resolved, a check's by its pass, so a
	// result's event reads the checks for it as for an issue in verifying (judgeOpenChange).
	if record.OnNextChange(*issue) {
		return intake.Result{}, e.askCloseRead(ctx, tx, *issue)
	}
	return intake.Result{}, nil
}

// lookAfterNotRun opens one more look when a result is recorded for a Verification check
// without a pass in the newest read. A result at a merge commit of the current generation
// selects only that merge's check. A result at any other commit selects every check of the
// current generation that closed not_run. This includes results recorded at a later build
// commit or a pull request's final head.
// No timer or deploy opens such a look. The check opens in place, with Last set and the look
// counted on. Earlier rows and reports remain fenced by OpenedAt and look number. RelookSeq
// records the event per check so a redelivery cannot reopen it again.
func (e *Engine) lookAfterNotRun(ctx context.Context, tx pgx.Tx, issue record.Issue, fact intake.DispatchResultChanged) error {
	if fact.Verdict == "" || fact.Check == "" {
		return nil
	}
	var candidates []record.ProductionCheck
	if fact.Commit != "" {
		check, err := e.productionCheckOfMerge(ctx, tx, issue, record.Merge{SHA: fact.Commit})
		if err != nil {
			return err
		}
		if check != nil {
			candidates = []record.ProductionCheck{*check}
		}
	}
	if len(candidates) == 0 {
		var err error
		candidates, err = e.store.ProductionChecksOf(ctx, tx, issue.Key, issue.Generation)
		if err != nil || len(candidates) == 0 || issue.Generation == 0 {
			return err
		}
	}
	read, err := e.store.NewestCheckRead(ctx, tx, issue.Key)
	if err != nil || read == nil || len(read.Answer) == 0 {
		return err
	}
	var answer record.CheckReadAnswer
	if err := json.Unmarshal(read.Answer, &answer); err != nil {
		return nil
	}
	withoutPass := false
	for _, block := range answer.Results.Checks {
		if block.BlockID == fact.Check && block.PassStands.Answer != dispatch.PassStandsYes {
			withoutPass = true
		}
	}
	if !withoutPass {
		return nil
	}
	for _, check := range candidates {
		if check.Open() || check.Outcome != record.CheckNotRun || fact.Seq <= check.RelookSeq {
			continue
		}
		check.ClosedAt, check.Outcome, check.RelookSeq = nil, "", fact.Seq
		e.logOnCommit(ctx, "workflow: a result after the production check closed as not run opens one more look", "issue", issue.Key,
			"mergeCommit", check.MergeSHA, "check", fact.Check, "result", fact.ResultID, "seq", fact.Seq)
		if err := e.startLook(ctx, tx, issue, &check, wakeResult, fmt.Sprintf("%s, recorded after the check closed as not run", fact.Check), true); err != nil {
			return err
		}
	}
	return nil
}

// lookAfterNotRunRead opens one more look, the last, on each check of the issue's generation
// that closed not_run before the read, if that read shows a pass for each Verification check (D6).
// A look whose checking agent recorded each check's pass and ended before it reported
// closes the check not_run with every check passing, so no result after the close is one for a
// check without a pass, and the issue would wait in verifying until a person's done. It opens one
// look after each look something else woke. The look that closed is read from the record
// (ProductionCheck.LastWakeKind), and where this door woke it, the close is that look's own: a
// look that reopens because of its own close is no new look, and opening it again would run close,
// read, look, pending, close without end, every check of each turn already passing. A later look a
// result wakes (lookAfterNotRun) sets LastWakeKind again, so this door may open one more look after
// that one closes: the looks it opens are bounded by the results that arrive, never by reads alone.
// The bound is that fact of the record, not a count.
// The open look fences every read after it. A read in which a check has no pass opens nothing: a
// result for that check opens the look (lookAfterNotRun).
func (e *Engine) lookAfterNotRunRead(ctx context.Context, tx pgx.Tx, issue record.Issue, read record.CheckRead) error {
	if e.checkRole() == "" || read.Failure != "" || len(read.Answer) == 0 {
		return nil
	}
	if issue.Generation == 0 {
		return nil
	}
	var answer record.CheckReadAnswer
	if err := json.Unmarshal(read.Answer, &answer); err != nil || len(answer.Results.Checks) == 0 {
		return nil
	}
	for _, block := range answer.Results.Checks {
		if block.PassStands.Answer != dispatch.PassStandsYes {
			return nil
		}
	}
	checks, err := e.store.ProductionChecksOf(ctx, tx, issue.Key, issue.Generation)
	if err != nil {
		return err
	}
	for _, check := range checks {
		if check.Outcome != record.CheckNotRun || check.ClosedAt == nil || !read.ReadAt.After(*check.ClosedAt) || check.LastWakeKind == wakeRead {
			continue
		}
		check.ClosedAt, check.Outcome = nil, ""
		e.logOnCommit(ctx, "workflow: a read in which each check passes, after the production check closed as not run, opens one more look",
			"issue", issue.Key, "mergeCommit", check.MergeSHA, "read_at", read.ReadAt)
		if err := e.startLook(ctx, tx, issue, &check, wakeRead, "in which each check passes, made after the check closed as not run", true); err != nil {
			return err
		}
	}
	return nil
}

func (e *Engine) productionCheckOfMerge(ctx context.Context, tx pgx.Tx, issue record.Issue, merge record.Merge) (*record.ProductionCheck, error) {
	if issue.Generation == 0 {
		return nil, nil
	}
	checks, err := e.store.ProductionChecksOf(ctx, tx, issue.Key, issue.Generation)
	if err != nil {
		return nil, err
	}
	for i := range slices.Backward(checks) {
		if checks[i].OfMerge(merge) {
			return &checks[i], nil
		}
	}
	return nil, nil
}

// sameProductionHold matches a stored production term to its successor. A legacy term with no opening
// matches by state, generation and merge, the identity fields it carried.
func sameProductionHold(was, item record.WaitProduction) bool {
	return was.State == item.State && was.Generation == item.Generation && was.MergeSHA == item.MergeSHA &&
		(was.OpenedAt == nil || (item.OpenedAt != nil && was.OpenedAt.Equal(*item.OpenedAt)))
}

// closeWaitNoResult tells the owning architect once, at the close of the production check of issue,
// which waits in verifying, where the check closed as not run or a check still has no pass in the
// newest read: each such check with its answer and reason, and the check's outcome (D5, D6).
func (e *Engine) closeWaitNoResult(ctx context.Context, tx pgx.Tx, issue record.Issue, check record.ProductionCheck) error {
	var without []string
	read, err := e.store.NewestCheckRead(ctx, tx, issue.Key)
	if err != nil {
		return err
	}
	if read != nil && read.Failure == "" && len(read.Answer) > 0 {
		var answer record.CheckReadAnswer
		if err := json.Unmarshal(read.Answer, &answer); err == nil {
			for _, block := range answer.Results.Checks {
				if block.PassStands.Answer != dispatch.PassStandsYes {
					without = append(without, fmt.Sprintf("%s (%s)", block.BlockID, strings.Trim(block.PassStands.Answer+", "+block.PassStands.Reason, ", ")))
				}
			}
		}
	}
	if check.Outcome != record.CheckNotRun && len(without) == 0 {
		return nil
	}
	reason := fmt.Sprintf("The production check of %s closed as %s, at generation %d and merge commit %s.", issue.Key, check.Outcome, check.Generation, check.MergeSHA)
	if len(without) > 0 {
		reason += " These checks have no pass:" + bulleted(without) + "\n"
	} else {
		reason += " "
	}
	reason += fmt.Sprintf("%s stays open in verifying. Read what its close waits for in close-wait.md.", issue.Key)
	return e.notice(ctx, tx, issue.Key, record.Notice{Kind: "close-wait-no-result", Role: claim.RoleArchitect, Reason: reason})
}

// askAncestorsRead queues a read of the checks of each issue above issue that stands in
// verifying: a change of what stands beneath an issue changes what its close waits for, and the
// read is what reads its children from Dispatch after the change.
func (e *Engine) askAncestorsRead(ctx context.Context, tx pgx.Tx, issue record.Issue) error {
	members, err := e.treeMembers(ctx, tx, issue)
	if err != nil {
		return err
	}
	for _, ancestor := range record.Above(issue, members) {
		if ancestor.Phase != phase.Verifying {
			continue
		}
		if err := e.askCloseRead(ctx, tx, ancestor); err != nil {
			return err
		}
	}
	return nil
}

// judgeClose is the one judge of a merged issue's close: every door that can write done for a
// merged issue reaches it, and so does every event that changes an input of the predicate. It
// acts on issue as the store holds it in verifying, and on no other issue. Where the close waits
// for nothing it closes the issue (closeOnChecks). Otherwise it writes the stored wait where an
// item came, went or changed its state, makes its one close-wait.md row due (publishWait), tells
// the owning architect at once of a check newly failed, newly unknown for a pass and a fail at one
// commit, or newly changed without approval, and reads again later a read that did not decide: a
// basis named no merge commit of the newest merge, or Dispatch could not place or read a check.
func (e *Engine) judgeClose(ctx context.Context, tx pgx.Tx, issue record.Issue) error {
	return e.judgeCloseNoting(ctx, tx, issue, nil)
}

// judgeCloseNoting is judgeClose for an event that close-wait.md names once, in a version it
// writes: withdrawn, the defects a withdrawal ended (defectWithdrawal), which the stored wait it
// writes holds as its Withdrawn beside every withdrawal the wait already held (waitOf carries
// those). The wait keeps a withdrawal until a version of the document holding it is uploaded,
// whatever writes the wait first; the row that uploads it takes it out (daemon's
// closeWaitPublish).
//
// Where the close still waits, the wait is stored first, with the notices that come at once, and
// then a reason that waits starts the next change where its moment has come (startChangeIfDue):
// a check Dispatch computes as a fail, a production check's fail, or a reported defect (D2, D7).
func (e *Engine) judgeCloseNoting(ctx context.Context, tx pgx.Tx, issue record.Issue, withdrawn []record.WaitWithdrawal) error {
	if issue.Phase != phase.Verifying {
		return nil
	}
	view, err := e.closeWait(ctx, tx, issue)
	if err != nil {
		return err
	}
	if view.wait.Done() {
		return e.closeOnChecks(ctx, tx, issue, view, withdrawn)
	}
	if err := e.storeWait(ctx, tx, issue, view, withdrawn); err != nil {
		return err
	}
	_, err = e.startChangeIfDue(ctx, tx, issue.Key)
	return err
}

// storeWait writes the stored wait of view where it differs from the one the row holds, with the
// row that publishes it, the notices of D11 that come at once, and the read again on the backoff
// of a read that did not decide (readAgainSince). withdrawn is what judgeCloseNoting names once.
func (e *Engine) storeWait(ctx context.Context, tx pgx.Tx, issue record.Issue, view closeView, withdrawn []record.WaitWithdrawal) error {
	now := e.now()
	old, err := storedWaitOf(issue)
	if err != nil {
		return err
	}
	stored := e.waitOf(issue, view, old, now)
	stored.Withdrawn = append(stored.Withdrawn, withdrawn...)
	if err := e.tellAtOnce(ctx, tx, issue, old, stored, view.wait); err != nil {
		return err
	}
	if since, again := readAgainSince(view, stored); again {
		if err := e.askCloseReadAt(ctx, tx, issue, closeReadAgain(now, since)); err != nil {
			return err
		}
	}
	before, err := json.Marshal(old)
	if err != nil {
		return err
	}
	after, err := json.Marshal(stored)
	if err != nil {
		return err
	}
	if string(before) == string(after) {
		return nil
	}
	issue.CloseWait = after
	if err := e.WriteIssue(ctx, tx, issue); err != nil {
		return err
	}
	return e.publishWait(ctx, tx, issue)
}

// readAgainSince is since when stored, the stored wait of view, has waited for what only a read
// again decides, and false where it waits for nothing of the kind (D4). That is a read that
// counts after the entry with a basis naming no merge commit of the newest merge (Unread), and
// each check Dispatch answers unknown because it could not place a result or could not make the
// read (not_placed, read_failed). The earliest of their since sets the backoff (closeReadAgain).
func readAgainSince(view closeView, stored record.StoredWait) (time.Time, bool) {
	var since time.Time
	found := false
	take := func(at time.Time) {
		if !found || at.Before(since) {
			since, found = at, true
		}
	}
	if read := view.facts.Read; stored.Unread != nil && read != nil && read.Failure == "" && read.ReadAt.After(view.facts.Entered) {
		take(stored.Unread.Since)
	}
	for _, check := range stored.Checks {
		if check.Answer == dispatch.PassStandsUnknown && (check.Reason == dispatch.PassStandsReasonNotPlaced || check.Reason == dispatch.PassStandsReasonReadFailed) {
			take(check.Since)
		}
	}
	return since, found
}

// tellAtOnce tells the owning architect at once of each item of stored that old did not hold in
// that state: a check Dispatch computes as failed, naming its deciding result and its commit; a
// check unknown for a pass and a fail at one commit; and checks changed since the approved version,
// which a person must approve. Under `production_check: off` it also tells, at the first read that
// counts after the entry, each check with no pass, which an eligible agent must run (D5). A read
// before it that counted only in part, some checks at no merge commit of the newest merge, told
// nothing, since it left the wait unread.
func (e *Engine) tellAtOnce(ctx context.Context, tx pgx.Tx, issue record.Issue, old, stored record.StoredWait, wait record.CloseWait) error {
	stood := func(check record.WaitCheck) bool {
		for _, was := range old.Checks {
			if was.ID == check.ID && was.Answer == check.Answer && was.Reason == check.Reason {
				return true
			}
		}
		return false
	}
	for _, check := range stored.Checks {
		if stood(check) {
			continue
		}
		switch {
		case check.Answer == dispatch.PassStandsNo && check.Reason == dispatch.PassStandsReasonFail:
			if err := e.notice(ctx, tx, issue.Key, record.Notice{Kind: "check-failed", Role: claim.RoleArchitect,
				Reason: checkFailedReason(issue, check.ID, wait)}); err != nil {
				return err
			}
		case check.Answer == dispatch.PassStandsUnknown && check.Reason == dispatch.PassStandsReasonPassAndFail:
			if err := e.notice(ctx, tx, issue.Key, record.Notice{Kind: "check-unknown", Role: claim.RoleArchitect,
				Reason: fmt.Sprintf("Check %s of %s has a pass and a fail at one commit. Dispatch counts no pass of it, and no later pass at that commit ends it.", check.ID, issue.Key)}); err != nil {
				return err
			}
		}
	}
	if e.checkRole() == "" && old.Unread != nil && stored.Unread == nil && len(stored.Checks) > 0 {
		var ids []string
		for _, check := range stored.Checks {
			ids = append(ids, fmt.Sprintf("%s (%s)", check.ID, strings.Trim(check.Answer+", "+check.Reason, ", ")))
		}
		if err := e.notice(ctx, tx, issue.Key, record.Notice{Kind: "close-wait-no-result", Role: claim.RoleArchitect, Reason: fmt.Sprintf(
			"No role of this project runs a check after the merge of %s. These checks have no pass:%s\nHave an eligible agent run each check and record its result.",
			issue.Key, bulleted(ids))}); err != nil {
			return err
		}
	}
	if stored.Unapproved != nil && (old.Unapproved == nil || !slices.Equal(old.Unapproved.Checks, stored.Unapproved.Checks)) {
		return e.notice(ctx, tx, issue.Key, record.Notice{Kind: "checks-unapproved", Role: claim.RoleArchitect,
			Reason: fmt.Sprintf("These checks of %s changed since the approved Verification document:%s\nA person must approve its current version before %s closes.",
				issue.Key, bulleted(stored.Unapproved.Checks), issue.Key)})
	}
	return nil
}

// checkFailedReason is the check-failed notice of a check Dispatch computes as failed: the check,
// its deciding result and the commit it was recorded at, as the newest read answers them (wait).
func checkFailedReason(issue record.Issue, check string, wait record.CloseWait) string {
	for _, failed := range wait.Checks {
		if failed.Check == check && failed.Result != "" {
			return fmt.Sprintf("Dispatch computes check %s of %s as failed after its merge. Its deciding result is %s, at commit %s.",
				check, issue.Key, failed.Result, failed.Commit)
		}
	}
	return fmt.Sprintf("Dispatch computes check %s of %s as failed after its merge. Read its deciding result with dispatch results %s.", check, issue.Key, issue.Key)
}

// closeOnChecks closes issue, which waits in verifying for nothing any more (judgeClose): the
// stored wait says that it closed and when, and its row is made due, or queued, before the status
// write of done (publishWait). The done write waits behind every older publish row of its issue
// (record's outboxInOrder), so a row the close left on its backoff would hold the done write for
// the backoff, and a row older than the done write is what lets close-wait.md say the close while
// the issue is still open in Dispatch, which refuses an upload to a closed issue. The issue is
// marked closed on its checks (issues.closed_on_checks_at). In a tree that does not linger the
// table's row out of verifying writes done and the issue leaves the workflow (leave), which
// suspends a merged child's pod where its production check closed while it stood in verifying. In
// a lingering tree no transition runs, so the close writes the member's done directly, as a merge
// in a lingering tree did before the wait. withdrawn is what judgeCloseNoting names once: the
// withdrawal that left the close waiting for nothing. The move is that of the task that merges
// (mergingScope), whose merge the issue waited on and whose copy stands in verifying over its done
// (scopeStanding): the issue's every other task is done already. That task is done already too, and
// stays where it stands (Walk.Place), as a leave's task does (endTasks): at its merge, or where the
// end of a next change with no pull request left it (endChange).
func (e *Engine) closeOnChecks(ctx context.Context, tx pgx.Tx, issue record.Issue, view closeView, withdrawn []record.WaitWithdrawal) error {
	now := e.now()
	s, err := e.mergingScope(ctx, tx, issue)
	if err != nil {
		return err
	}
	old, err := storedWaitOf(s.issue)
	if err != nil {
		return err
	}
	stored := e.waitOf(s.issue, view, old, now)
	stored.Withdrawn = append(stored.Withdrawn, withdrawn...)
	stored.Closed = &now
	if err := putStoredWait(&s.issue, stored); err != nil {
		return err
	}
	closedAt := now
	s.issue.ClosedOnChecksAt = &closedAt
	if err := e.publishWait(ctx, tx, s.issue); err != nil {
		return err
	}
	row, ok := s.walk.row(s.issue.Phase, TriggerChecksPassed, record.TaskPlace{}, Snapshot{Phase: s.issue.Phase})
	if !ok {
		return fmt.Errorf("close %s on its checks: its table holds no row out of %s", issue.Key, s.issue.Phase)
	}
	e.logOnCommit(ctx, "workflow: a merged issue closes on the checks of its goal", "issue", issue.Key, "tree", issue.Tree, "generation", issue.Generation)
	lingers, err := record.TreeLingers(ctx, e.store, tx, issue.Tree)
	if err != nil {
		return err
	}
	if lingers {
		return e.closeLingeringMember(ctx, tx, s, row)
	}
	_, written, err := e.arrive(ctx, tx, &s, TriggerChecksPassed, row.To, s.walk.Place, nil, record.PhaseRow{}, nil, "")
	if err != nil {
		return err
	}
	return e.leave(ctx, tx, written, "done")
}

// closeLingeringMember writes the close of the issue of s, its task that merges, a member of a
// lingering tree, on row, the table's row out of verifying: the status done, the move's end named
// at its task's own place (placeNamed), where no step ends, since an issue in verifying runs no
// step and no reader reads that end (standingStep), its task done where it stands (closeOnChecks),
// the issue written where its tasks put it (putScope), and child-closed to the architect above a
// child. It retires nobody and suspends nothing: the linger's own rows already did, and the tree's
// close retires every member's claims.
func (e *Engine) closeLingeringMember(ctx context.Context, tx pgx.Tx, s TaskScope, row Row) error {
	status := PhaseStatus(row.To)
	if err := e.status(ctx, tx, s.issue, status, ""); err != nil {
		return err
	}
	if err := e.nameMoveEnd(ctx, s.walk, s.issue, TriggerChecksPassed, placeNamed(s.walk.Place, row.To), record.PhaseRow{}); err != nil {
		return err
	}
	if err := e.moveTask(ctx, tx, &s, row.To, s.walk.Place, record.TaskDone); err != nil {
		return err
	}
	s.issue.Hold = nil
	if status != "" {
		s.issue.Status = status
	}
	issue, err := e.putScope(ctx, tx, &s)
	if err != nil {
		return err
	}
	e.logOnCommit(ctx, "workflow: a lingering tree's member closed on its checks", "issue", issue.Key, "tree", issue.Tree, "status", issue.Status)
	if claim.IsTreeRoot(issue.Key, issue.Tree) {
		return nil
	}
	return e.notice(ctx, tx, issue.Key, record.Notice{Kind: "child-closed", Role: claim.RoleArchitect, Reason: fmt.Sprintf("%s is done", issue.Key)})
}

// judgeEachVerifying reads again and judges the close of each live issue of the project in
// verifying: the backstop of every event that judges a close (D15), on the controller's tick and at
// the boot. A read is queued only where none stands.
func (e *Engine) judgeEachVerifying(ctx context.Context, tx pgx.Tx, issues []record.Issue) error {
	for _, listed := range issues {
		if listed.Phase != phase.Verifying {
			continue
		}
		issue, err := e.store.Issue(ctx, tx, listed.Key)
		if err != nil {
			return err
		}
		if issue == nil || issue.Phase != phase.Verifying {
			continue
		}
		if err := e.askCloseRead(ctx, tx, *issue); err != nil {
			return err
		}
		if err := e.judgeClose(ctx, tx, *issue); err != nil {
			return err
		}
	}
	return nil
}

// tellEachStanding tells the owning architect of each live issue of the project in verifying, once
// each UTC day at the first controller tick of the day, each term that still holds its close
// (D11, close-wait-standing): the turn's own read is queued by judgeEachVerifying, and its answer
// opens a production check of the issue's generation where none stands (openCheckAtRead). An
// issue that waits for nothing is not told, and a term that stands no more is not named.
func (e *Engine) tellEachStanding(ctx context.Context, tx pgx.Tx, issues []record.Issue) error {
	now := e.now()
	for _, live := range issues {
		if live.Phase != phase.Verifying {
			continue
		}
		issue, err := e.store.Issue(ctx, tx, live.Key)
		if err != nil {
			return err
		}
		if issue == nil || issue.Phase != phase.Verifying {
			continue
		}
		if told := issue.StandingToldAt; told != nil && told.UTC().Format(time.DateOnly) == now.UTC().Format(time.DateOnly) {
			continue
		}
		view, err := e.closeWait(ctx, tx, *issue)
		if err != nil {
			return err
		}
		if view.wait.Done() {
			continue
		}
		stored, err := storedWaitOf(*issue)
		if err != nil {
			return err
		}
		lingers, err := record.TreeLingers(ctx, e.store, tx, issue.Tree)
		if err != nil {
			return err
		}
		terms := standingTerms(*issue, stored, lingers)
		if len(terms) == 0 {
			continue
		}
		if err := e.notice(ctx, tx, issue.Key, record.Notice{Kind: "close-wait-standing", Role: claim.RoleArchitect,
			Reason: fmt.Sprintf("%s still waits in verifying for its close. Each term that holds it:", issue.Key) + bulleted(terms) + "\nRead the whole wait in close-wait.md."}); err != nil {
			return err
		}
		toldAt := now
		issue.StandingToldAt = &toldAt
		if err := e.WriteIssue(ctx, tx, *issue); err != nil {
			return err
		}
	}
	return nil
}

// standingTerms is one sentence for each term of stored, the issue's stored wait, that holds its
// close, with its cause and since when it stands (D11): the read that does not count, the checks
// changed without approval, each issue beneath and each open child, each check without a pass,
// the production check where it holds the close with its way out, each reported reason, and a
// reason that waits in a tree that does not run.
func standingTerms(issue record.Issue, stored record.StoredWait, lingers bool) []string {
	since := func(at time.Time) string { return at.UTC().Format(time.RFC3339) }
	var terms []string
	if unread := stored.Unread; unread != nil {
		terms = append(terms, fmt.Sprintf("Its checks are unread since %s: %s.", since(unread.Since), unread.Cause))
	}
	if unapproved := stored.Unapproved; unapproved != nil {
		terms = append(terms, fmt.Sprintf("Since %s these checks changed without a person's approval: %s.", since(unapproved.Since), strings.Join(unapproved.Checks, ", ")))
	}
	for _, beneath := range stored.Beneath {
		terms = append(terms, fmt.Sprintf("%s beneath it is in the workflow at %s since %s.", beneath.Key, beneath.Status, since(beneath.Since)))
	}
	for _, child := range stored.OpenChildren {
		terms = append(terms, fmt.Sprintf("Its child %s is open in Dispatch at %s since %s.", child.Key, child.Status, since(child.Since)))
	}
	for _, check := range stored.Checks {
		terms = append(terms, fmt.Sprintf("Check %s has no pass since %s: %s.", check.ID, since(check.Since), strings.Trim(check.Answer+", "+check.Reason, ", ")))
	}
	for _, production := range stored.ProductionHolds() {
		state := production.State
		switch {
		case production.Outcome != "":
			state = "closed as " + string(production.Outcome)
		case production.NextLookAt != nil:
			state = "open, its next look at " + since(*production.NextLookAt)
		}
		terms = append(terms, fmt.Sprintf("Its production check of generation %d at merge commit %s is %s since %s.", production.Generation, production.MergeSHA, state, since(production.Since)),
			"Its way out is a pass at its look, one more look after a late result or after a read in which each check passes, or the next change of a fail.")
	}
	for _, defect := range stored.Defects {
		terms = append(terms, fmt.Sprintf("Reason %d waits since %s: %s.", defect.ID, since(defect.Since), defect.Text))
	}
	if lingers && len(stored.Defects) > 0 {
		terms = append(terms, fmt.Sprintf("The tree of %s does not run while its root lingers, so no next change starts.", issue.Key))
	}
	return terms
}

// waitedFor is what a person's done on an issue in verifying closed past: each item of its stored
// wait, in the words of close-wait.md's headings, for the close's message.
func waitedFor(issue record.Issue) []string {
	stored, err := storedWaitOf(issue)
	if err != nil {
		return nil
	}
	var items []string
	for _, check := range stored.Checks {
		items = append(items, fmt.Sprintf("check %s (%s)", check.ID, strings.Trim(check.Answer+", "+check.Reason, ", ")))
	}
	for _, production := range stored.ProductionHolds() {
		items = append(items, fmt.Sprintf("the production check, %s (merge %s)", production.State, production.MergeSHA))
	}
	for _, beneath := range stored.Beneath {
		items = append(items, fmt.Sprintf("%s beneath it (%s)", beneath.Key, beneath.Status))
	}
	for _, child := range stored.OpenChildren {
		items = append(items, fmt.Sprintf("its open child %s (%s)", child.Key, child.Status))
	}
	for _, defect := range stored.Defects {
		items = append(items, fmt.Sprintf("defect %d", defect.ID))
	}
	if stored.Unread != nil {
		items = append(items, "a read of its checks")
	}
	if stored.Unapproved != nil {
		items = append(items, "a person's approval of its Verification document")
	}
	return items
}

// personClosedPast is a person's done on issue, which waits in verifying (D16, door 6): the close
// stands, as a person's close does. Its message names what the close waited for, since a closed
// issue still takes a message and Dispatch refuses close-wait.md's next version. The stored wait
// says that the issue closed, and each open reason of a next change is marked closed by the
// person. An open production check goes on as for any closed issue (leave). A merged child whose
// check closed while it waited has its pod suspended by the leave, since no check runs on.
func (e *Engine) personClosedPast(ctx context.Context, tx pgx.Tx, issue *record.Issue) error {
	now := e.now()
	members, err := e.treeMembers(ctx, tx, *issue)
	if err != nil {
		return err
	}
	items := waitedFor(*issue)
	for _, member := range record.Beneath(*issue, members) {
		named := fmt.Sprintf("%s beneath it (%s)", member.Key, member.Status)
		if member.Status != record.DoneStatus && !slices.ContainsFunc(items, func(item string) bool { return strings.HasPrefix(item, member.Key+" ") }) {
			items = append(items, named)
		}
	}
	body := fmt.Sprintf("A person closed %s before the checks of its goal closed it.", issue.Key)
	if len(items) > 0 {
		body += " Its close waited for:" + bulleted(items)
	}
	if err := e.enqueue(ctx, tx, issue.Key, record.MessagePost{Body: body}); err != nil {
		return err
	}
	if _, err := e.store.CloseDefectsByPerson(ctx, tx, issue.Key, now); err != nil {
		return err
	}
	stored, err := storedWaitOf(*issue)
	if err != nil {
		return err
	}
	stored.Closed = &now
	if err := putStoredWait(issue, stored); err != nil {
		return err
	}
	e.logOnCommit(ctx, "workflow: a person closed an issue whose close waited for its checks", "issue", issue.Key, "waited", items)
	return e.WriteIssue(ctx, tx, *issue)
}

// closesByChecks says whether issue, a child, closes by its checks and not by its owning
// architect's done: the work of its current generation merged (mergedThisGeneration), so its
// checks or a person close it (D16, door 7). A root is answered false: its own architect closes it
// through close_root, which asks the same rule.
func (e *Engine) closesByChecks(ctx context.Context, tx pgx.Tx, issue record.Issue) (bool, error) {
	if claim.IsTreeRoot(issue.Key, issue.Tree) {
		return false, nil
	}
	return e.mergedThisGeneration(ctx, tx, issue)
}

// mergedThisGeneration says whether the work of issue's current generation merged, so it closes by
// the checks of its goal or by a person. It reads the generation, not the merge snapshot alone: an
// issue run again keeps the snapshot of an earlier generation's merge (Issue.Merge), which no clear
// touches, and its own work has not merged. The current generation's work merged where the issue
// waits in verifying, where a next change of it runs (record.OnNextChange), or where its pull
// request row merged: each clear of a generation deletes every row that is not open
// (clearPullRequests), so a merged row is this generation's, as it is for an issue whose pull
// request merged before it reached merging. A row whose merge was recorded as one into another
// issue's branch (record.PullRequest.MergedIntoIssueBase) is no merge of the issue: it moved no
// phase, and its architect ends the issue with done (otherIssueBaseReason). It is the one
// statement of the rule for a child's architect's done (closesByChecks) and a root's close_root
// (closeRootRefusal, which closeRoot and the route's CloseRootRefusal both call).
func (e *Engine) mergedThisGeneration(ctx context.Context, tx pgx.Tx, issue record.Issue) (bool, error) {
	if issue.Phase == phase.Verifying || record.OnNextChange(issue) {
		return true, nil
	}
	rows, err := e.store.PullRequestsOf(ctx, tx, []string{issue.Key})
	if err != nil {
		return false, err
	}
	row, ok := rows[issue.Key]
	return ok && record.IssueMerged(&row), nil
}

// architectsDoneSetBack tells the architect whose session wrote done on issue, a merged child, that
// the done was set back, and judges the child's close, which its checks decide. The notice is told
// on that architect's own issue (record.Store.ArchitectIssueOfSession), whose notices reach it: the
// child's own notices reach the child's own architect while it holds its role, which is not the
// writer where an architect above the child wrote the done. A session that holds no architect claim
// of the tree is named to the architect that the child's notices reach.
func (e *Engine) architectsDoneSetBack(ctx context.Context, tx pgx.Tx, key, session string) error {
	issue, err := e.store.Issue(ctx, tx, key)
	if err != nil || issue == nil {
		return err
	}
	writer, held, err := e.store.ArchitectIssueOfSession(ctx, tx, issue.Tree, session)
	if err != nil {
		return err
	}
	told, set := issue.Key, fmt.Sprintf("Session %s set %s to done, and the daemon set it back.", session, issue.Key)
	if held {
		told, set = writer, fmt.Sprintf("The daemon set your done on %s back.", issue.Key)
	}
	if err := e.notice(ctx, tx, told, record.Notice{Kind: "close-waits", Role: claim.RoleArchitect,
		Reason: set + " Its pull request merged, so its checks or a person close it. Read what its close waits for in close-wait.md."}); err != nil {
		return err
	}
	return e.judgeClose(ctx, tx, *issue)
}

// verificationChanged is a version or an approval of an issue's document (intake.DispatchArtifact)
// where that document is the Verification document the issue's newest read names
// (dispatch.IssueResults.VerificationArtifactID) and the issue waits in verifying: a new version
// can reword or add a check, and an approval can approve a rewording, so the checks are read again
// (D9, D15). A version of close-wait.md, or of any other document, judges nothing.
func (e *Engine) verificationChanged(ctx context.Context, tx pgx.Tx, fact intake.DispatchArtifact) error {
	if fact.Kind != intake.DispatchArtifactVersion && fact.Kind != intake.DispatchArtifactApproved {
		return nil
	}
	issue, err := e.store.Issue(ctx, tx, fact.Key)
	if err != nil || issue == nil || issue.Phase != phase.Verifying {
		return err
	}
	read, err := e.store.NewestCheckRead(ctx, tx, issue.Key)
	if err != nil || read == nil || len(read.Answer) == 0 {
		return err
	}
	var answer record.CheckReadAnswer
	if err := json.Unmarshal(read.Answer, &answer); err != nil || answer.Results.VerificationArtifactID != fact.ArtifactID {
		return nil
	}
	return e.askCloseRead(ctx, tx, *issue)
}
