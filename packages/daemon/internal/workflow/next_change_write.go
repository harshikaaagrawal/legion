package workflow

import (
	"context"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/store"
)

// ownNextChangeWrite takes the event of a next change's own todo write (record.NextChangeStatusRow)
// and answers whether it consumed it, so dispatchIssue does nothing more with it. The outbox
// commits the write's UUID before it sends the write (record.StatusWriteID), and Dispatch stores
// it on the write's own event and on no other (intake.DispatchIssue.WriteID), so the event is
// known by the write that made it, never by its fields: a route's todo, a hand-over's todo and a
// person's todo carry no UUID, and take dispatchIssue's path. By the time the event comes back, the
// record may have moved on from the todo the change started at: admission promoted the issue, a
// read of its checks ended the change, a stop held the root, or a later change started. Matched, it
// moves nothing.
//
// A fact carries two sequences: Seq, the observation's, which the record's sequence is compared
// with, and WriteSeq, the sequence of the status event that held the UUID, which the identity is
// matched at (record.StatusWriteID.MatchedSeq). For an event the two are one; a listed fact the
// boot listing's preparation names the write on carries the listing's sequence and the sequence
// of the write's status change, which a comment after it leaves below the listing's. Dispatch
// stores a given UUID on at most one event: its route refuses a write whose UUID an event already
// carries (409 WRITE_ID_TAKEN), so a fact that carries the UUID of an identity of this issue is that
// write's own status event or a listing of it, and only the status event at the matched sequence is
// taken as the write's once it is matched. The write's own event can reach the workflow after a
// later event of the issue, or never (a delivery the intake retries or gives up on, a consumer
// created fresh, a message the stream dropped), and a route's own write or a listing can carry the
// record past it.
//
// It runs after the repository's follow and the telling of a reparented root, which act on any
// event of the issue whatever wrote it, and before rejectStaleHandover and the sequence fence. Of
// the facts the record has already applied, only a redelivery of the matched event (row 3) and an
// event whose identity the sweep retired (row 4) are consumed before that fence, so they delete no
// hand-over fence and queue no re-assert; where the identity is not matched yet and the record has
// already passed the write's own event, that event takes row 5 and dispatchIssue's path, as a fact
// with no write id does. Its table, by the fact's write id, the identity that UUID names and the
// record:
//
//  1. no write id: not matched, the fact takes dispatchIssue's path;
//  2. the identity of this issue, not yet matched, and an observation the record has not applied:
//     the ancestors in verifying are asked to read their checks where the fact changes what
//     Dispatch shows (askAncestorsReadOnShownChange, dispatchIssue's own condition); the
//     observation is recorded with the record's status kept (keepStatus), which records the todo
//     Dispatch shows, so admission stops at its sequence fence and a later edit that still shows
//     todo is an edit; the identity is matched at WriteSeq; consumed;
//  3. the identity of this issue, matched at the fact's WriteSeq (the write's own event delivered
//     again or replayed, the event of a write the boot listing matched, or a listing of the write
//     whose event the consumer matched): an observation the record has not applied, a listing a
//     comment after the write took past the record, is recorded as in row 2, the ancestors asked
//     alike and the match left at WriteSeq; one the record has applied records nothing; consumed;
//  4. no identity of this issue (the sweep retired it, which it does only once the record passed
//     its write) and an observation the record has applied: consumed, with nothing recorded;
//  5. no identity of this issue and an observation the record has not applied: a store that lost
//     its identities, with a Warn line for an event (a listing names no event); or the identity of
//     this issue, matched at another sequence than the fact's WriteSeq, or not yet matched with an
//     observation the record has applied, with a Warn line: not matched, and the fact takes
//     dispatchIssue's path, as a fact with no write id does.
//
// It deletes no identity and moves no match: a match is kept on it (record.Store.MatchStatusWrite),
// so the outbox's retry of a request whose reply was lost still finds its write landed.
func (e *Engine) ownNextChangeWrite(ctx context.Context, tx pgx.Tx, issue record.Issue, fact intake.DispatchIssue) (bool, error) {
	if fact.WriteID == "" {
		return false, nil
	}
	id, err := e.store.StatusWriteByID(ctx, tx, fact.WriteID)
	if err != nil {
		return false, err
	}
	applied := issue.Outdates(record.EventSeq, fact.Seq)
	if id == nil || id.Issue != issue.Key {
		if applied {
			store.OnCommit(ctx, func() {
				e.log.Debug("workflow: an applied event of a next change's own todo write whose identity the daemon no longer keeps moves nothing",
					"issue", issue.Key, "write", fact.WriteID, "seq", fact.Seq, "recorded", issue.LastDispatchSeq)
			})
			return true, nil
		}
		if fact.Type != "" {
			e.warnOnCommit(ctx, "workflow: the event of a next change's own todo write names a write the daemon keeps no identity of; it acts as any todo",
				"issue", issue.Key, "write", fact.WriteID, "seq", fact.Seq, "status", issue.Status)
		}
		return false, nil
	}
	switch {
	case id.MatchedSeq == 0 && !applied:
		if err := e.recordOwnWrite(ctx, tx, issue, fact); err != nil {
			return false, err
		}
		if err := e.store.MatchStatusWrite(ctx, tx, id.WriteID, fact.WriteSeq); err != nil {
			return false, err
		}
		e.logOnCommit(ctx, "workflow: the event of a next change's own todo write moves nothing", "issue", issue.Key, "write", id.WriteID,
			"seq", fact.Seq, "write_seq", fact.WriteSeq, "generation", issue.Generation, "phase", issue.Phase, "status", issue.Status)
		return true, nil
	case id.MatchedSeq != 0 && fact.WriteSeq == id.MatchedSeq:
		if applied {
			return true, nil
		}
		if err := e.recordOwnWrite(ctx, tx, issue, fact); err != nil {
			return false, err
		}
		e.logOnCommit(ctx, "workflow: a listing of a next change's own todo write past its matched event moves nothing", "issue", issue.Key,
			"write", id.WriteID, "seq", fact.Seq, "matched_seq", id.MatchedSeq, "status", issue.Status)
		return true, nil
	}
	e.warnOnCommit(ctx, "workflow: a fact carries the UUID of a next change's own todo write and is not that write's matched event; it acts as a fact with no write id",
		"issue", issue.Key, "write", id.WriteID, "matched_seq", id.MatchedSeq, "write_seq", fact.WriteSeq, "seq", fact.Seq, "status", issue.Status)
	return false, nil
}

// recordOwnWrite records fact, an observation of the status of a next change's own todo write the
// record has not applied, with no move: the ancestors in verifying are asked to read their checks
// where it changes what Dispatch shows (askAncestorsReadOnShownChange), and the observation is
// written with the record's status kept (keepStatus).
func (e *Engine) recordOwnWrite(ctx context.Context, tx pgx.Tx, issue record.Issue, fact intake.DispatchIssue) error {
	if err := e.askAncestorsReadOnShownChange(ctx, tx, issue, fact); err != nil {
		return err
	}
	return e.keepStatus(ctx, tx, issue, fact)
}
