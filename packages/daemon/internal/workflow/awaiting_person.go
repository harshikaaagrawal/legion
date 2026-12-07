package workflow

import (
	"context"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/dispatch"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/record"
)

// Unresumable is the one rule for whether a root that waits on a person, holding the admission
// slot it took when the daemon started it, may run again in its own architect session: it
// returns why it may not, or "" when it may.
// Its hand-over label gone, or its leaving the workflow, ends that, and so does a Dispatch claim
// held by a person or by a session outside its tree, which owns the issue instead; the daemon's own
// session and a session of its tree are legitimate holders. The daemon's own session is the
// session of project, the daemon's own Dispatch project (dispatch.DaemonSession). A session of its
// tree is one a claim of the tree names now or one it left behind (record.Store.SessionOfTree),
// the read the claim release executor judges a holder by: the daemon queued a left session's claim
// release when it left the session, so the root keeps its row until that release takes the claim,
// rather than being removed for a claim of its own tree's.
// The claim is the one the daemon's mirror of Dispatch's issues shows (record.Store.DispatchClaim).
// ReconcileAwaiting keeps a root it answers no for at admitted, where it holds its slot unless it
// waits on another issue (blockers.waitsOf), and admission removes an awaiting root, and skips an
// answered one, that it answers no for.
func Unresumable(ctx context.Context, store record.Store, tx pgx.Tx, project string, issue record.Issue) (string, error) {
	switch {
	case !issue.HandedOver:
		return "the legion label was removed", nil
	case issue.Lingers() || !record.InWorkflow(issue):
		return "it left the workflow", nil
	}
	claimedBy, err := store.DispatchClaim(ctx, tx, issue.Key)
	if err != nil || claimedBy == "" {
		return "", err
	}
	kind, id, found := strings.Cut(claimedBy, ":")
	if !found || kind == "" || id == "" {
		return fmt.Sprintf("its Dispatch claim is held by %q", claimedBy), nil
	}
	if kind == "session" && id == dispatch.DaemonSession(project) {
		return "", nil
	}
	if kind == "session" {
		ofTree, err := store.SessionOfTree(ctx, tx, issue.Tree, id)
		if err != nil || ofTree {
			return "", err
		}
	}
	return fmt.Sprintf("its Dispatch claim is held by %s", claimedBy), nil
}

// armed says whether the design gate is armed: the deployment gates at least one step. With no
// step gated, no approval is asked for.
func (e *Engine) armed() bool { return len(e.cfg.Steps) > 0 }

// declare records a hand-back of root's architect to the person at mark (its sequence and
// Dispatch's time of it, where the wait it starts begins), fresh for its ask: one at or below the
// root's last handout belongs to work the daemon already handed out again, and declares nothing.
func (e *Engine) declare(ctx context.Context, tx pgx.Tx, root record.Issue, mark record.EventMark, what string) error {
	if mark.Seq <= root.HandoutSeq {
		e.logOnCommit(ctx, "workflow: a hand-back at or below the root's last handout declares nothing", "issue", root.Key,
			"what", what, "seq", mark.Seq, "handout_seq", root.HandoutSeq)
		return nil
	}
	return e.store.Declare(ctx, tx, root.Key, mark)
}

// personAnswered answers root's wait with a person's act on ask at mark, which is their decline of
// it where decline is set. The architect is the tree's only agent while it waits, so a person's
// act on any ask of the root counts — an act on another question, which the architect may have
// asked in place of the one the wait names, among them. The act answers only a wait it follows: one
// Dispatch recorded at or before the wait's start (record.EventMark.After against Awaiting.Since)
// is an answer the person gave before the architect handed the work back to them, and the root
// waits on their next act.
//
// A decline is the answer whichever ask it is, and the detail is that ask, so the resume names the
// question the person would not answer even where the wait names another. It is read from the act
// in hand and never from the ask's mirror row: the row's decline is a fact of the ask that nothing
// takes back (askChange.apply), so a later reply of the person's in that same thread, which
// answers the next wait as a reply, would be named a decline again and the resume would point at
// the old note instead of what they just wrote. Admission's own pass has no act to read and reads
// the row's sequences instead (answeredSince).
func (e *Engine) personAnswered(ctx context.Context, tx pgx.Tx, root record.Issue, ask string, mark record.EventMark, decline *record.AskDecline) error {
	if !root.AwaitingPerson() || root.Awaiting.AnsweredAt != nil {
		return nil
	}
	answer, by := "workflow: a person acted on an ask of a root waiting on them", record.AnsweredByReply
	switch {
	case decline != nil:
		answer, by = "workflow: a person declined to answer an ask of a root waiting on them", record.AnsweredByDecline
	case root.Awaiting.Ask == ask:
		answer, by = "workflow: an architect ask was answered", record.AnsweredByAsk
	}
	if !placedAfter(root, mark) {
		e.logOnCommit(ctx, "workflow: a person's act recorded before the wait began answers no wait", "issue", root.Key,
			"ask", ask, "act_seq", mark.Seq, "since_seq", root.Awaiting.Since.Seq)
		return nil
	}
	e.logOnCommit(ctx, answer, "issue", root.Key, "ask", ask)
	return e.answerWait(ctx, tx, root, waitAnswer{by: by, detail: ask})
}

// itemLeft applies an act that is nobody's answer and takes an item of root's wait away from the
// person: a close by anyone who is not a person, Dispatch's settlement restoring an earlier
// answer, or a session's reply handing the item back to the agent's turn. An item is a question of
// the root's tree, or an approval request of its closed, armed design gate's document. before and after are
// that ask's mirror row around the act. Nobody will answer what is no longer with the person, so
// the wait moves to what still is (withHuman: the gate when its request is, else the oldest
// question), keeping where it began, and is answered — by what took the item away, which the
// resume task names — only once nothing is. A gate wait whose request left with nothing else still
// with the person is answered on that request, so the resume names the ask it was. An act on an ask
// the root could not wait on, and one that leaves the ask with the person, change no wait.
func (e *Engine) itemLeft(ctx context.Context, tx pgx.Tx, root record.Issue, before, after record.RootAsk, by record.Answer, detail string) error {
	if !root.AwaitingPerson() || root.Awaiting.AnsweredAt != nil || !before.WithHuman() || after.WithHuman() {
		return nil
	}
	gates, err := e.store.GatesOf(ctx, tx, root.Key)
	if err != nil {
		return err
	}
	isRequest := after.GateRequestOf(gateRequestArtifact(e.cfg.Steps, gates))
	if !isRequest && (!before.ByTree || !before.Question()) {
		return nil
	}
	asks, err := e.store.RootAsks(ctx, tx, []string{root.Key})
	if err != nil {
		return err
	}
	onSubject := root.Awaiting.Ask == before.Ask || isRequest && root.Awaiting.GateVersion != 0
	if next, ok := waitSubject(asks[root.Key], e.cfg.Steps, gates, root.Awaiting.Since); ok {
		if !onSubject {
			return nil
		}
		e.logOnCommit(ctx, "workflow: the item a root waits on left the person, and its wait moves to what is still with them",
			"issue", root.Key, "ask", before.Ask, "next_ask", next.Ask, "next_version", next.GateVersion, "left_by", by)
		root.Awaiting.Ask, root.Awaiting.GateVersion, root.Awaiting.Artifact = next.Ask, next.GateVersion, next.Artifact
		return e.WriteIssue(ctx, tx, root)
	}
	e.logOnCommit(ctx, "workflow: an item of a root's wait left the person, and nothing else is with them", "issue", root.Key,
		"ask", before.Ask, "left_by", by, "detail", detail)
	if root.Awaiting.GateVersion != 0 {
		root.Awaiting = &record.Awaiting{Ask: before.Ask, Since: root.Awaiting.Since}
	}
	return e.answerWait(ctx, tx, root, waitAnswer{by: by, detail: detail})
}

// catchUpApplied records that the boot catch-up applied root's Dispatch event log through
// fact.Through (record.Store.SetCaughtUp), so the next boot reads only the events after it. It
// changes nothing else: admission, which held the root out of its decision while that window was
// applied, decides it on this fact.
func (e *Engine) catchUpApplied(ctx context.Context, tx pgx.Tx, fact intake.CatchUpApplied) (intake.Result, error) {
	if fact.Through <= 0 {
		return intake.Result{}, nil
	}
	issue, err := e.store.Issue(ctx, tx, fact.Issue)
	if err != nil || issue == nil {
		return intake.Result{}, err
	}
	return intake.Result{}, e.store.SetCaughtUp(ctx, tx, issue.Key, fact.Through)
}

// waitAnswer is the act that answered a root's wait, as answerWait records it: what answered (by);
// the act's own detail — the ask a person acted on, the version and reason of the review that
// answered, or who took the question away — so a later act of the same kind does not rename it;
// and for an act of a document — a person's review, or a newer version — what it was of
// (document: the document, the step of the gate row that held it at the answer, "" where no row
// held it, and the version of a review — the version a changes request reviewed or an approval
// approved — 0 for a newer version), the zero value for an act of no document.
type waitAnswer struct {
	by       record.Answer
	detail   string
	document record.AnsweredDocument
}

// answerWait records that the act a (waitAnswer) answered root's wait now, which puts the root in
// the waiting line (record.Waiting) — within its band of Dispatch's delivery rank, among the
// issues whose work came back, oldest first — and names the act in the resume task (resumeTask). The
// document the act was of is recorded beside the detail (record.Awaiting.AnsweredDocument, nil for
// an act of none), so the resume names that document and asks whether that review is still the
// person's word (SupersedingApproval) of the gate of its step and of a number, and not of the step
// it speaks of or the detail's words, whatever document the step holds by then.
func (e *Engine) answerWait(ctx context.Context, tx pgx.Tx, root record.Issue, a waitAnswer) error {
	at := e.now()
	root.Awaiting.AnsweredAt, root.Awaiting.AnsweredBy, root.Awaiting.AnsweredDetail = &at, a.by, a.detail
	root.Awaiting.AnsweredDocument = nil
	if a.document != (record.AnsweredDocument{}) {
		root.Awaiting.AnsweredDocument = &a.document
	}
	return e.WriteIssue(ctx, tx, root)
}
