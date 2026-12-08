package daemon

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/dispatch"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/store"
)

// nextChangeRule judges the todo that starts an issue's next change (record.NextChangeStatusRow).
// What sets the kind apart is how its write is sent (nextChangeWrite), not whether the write is
// owed: it is a move inside the workflow, so each of its three decisions is the ordinary rule's.
// nextChangeWrite.first asks stillWanted too where an earlier run's request can no longer land
// (writeDead), since the issue changed after that request's read. refused leaves the identity the
// row kept in place: the outbox never deletes one, so a request of the row that can still commit
// keeps its attribution.
type nextChangeRule struct{ ordinaryRule }

// writeOutcome is what the events after a request's sequence say of that request of a next
// change's todo (nextChangeWrite.recover). Where Dispatch refused the request's UUID as taken,
// answer reads the issue's whole log, after 0, and only writeLanded says anything there.
type writeOutcome int

const (
	// writeOpen is no event after the request's sequence: the request may still land, and a
	// request at that sequence is the only other one that can, since the fence lets one through.
	writeOpen writeOutcome = iota
	// writeLanded is the request's write committed: the consumer met its event (MatchedSeq), or an
	// event recover read carries its UUID.
	writeLanded
	// writeDead is events after the request's sequence, none carrying its UUID: the sequence moved
	// past the request's fence, so it can never land.
	writeDead
)

// nextChangeWrite sends the todo that starts an issue's next change (record.NextChangeStatusRow)
// for one run of its row. The write goes marked with a UUID (dispatch.Client.SetStatusMarked),
// which Dispatch stores on the write's own event, so the consumer tells that event from every other
// todo by it, however far the record has moved on by the time the event comes back.
//
// writeStatus calls send for each request after its "already at its status" return, so no identity
// is kept for a write that is never sent, and it reads the issue again and judges the row by its
// rule where send says the issue changed under the request, as it does for every kind. The rules
// that make at most one of the row's requests land, and take no other writer's event for the row's:
//
//   - The UUID is made at the row's first request and kept for every later one, with the sequence
//     of the row's newest request and the round of its key (record.StatusWriteID). It is never in
//     the payload, and the outbox never deletes it.
//   - Each request's identity commits before the request goes (record.Store.PutStatusWriteAttempt),
//     under the row's lease: the consumer never meets an event whose identity is not kept, and a
//     row dropped or leased by another lane sends nothing.
//   - A request after one whose outcome is unknown goes only once the events after that request's
//     sequence settled it (recover): landed, the row is done; dead, it cannot land; open, the new
//     request goes at the same sequence under the same key, so one of the two at most passes the
//     fence. One UUID, sequence and round always go under one key, and a round moves only after a
//     refusal that wrote nothing.
//   - The answer is read for the router's 404 first (dispatch.NoRouteAtV2), whose answer names no
//     key and would read as unsettled, and then as the keyed layer's verdict (dispatch.VerdictOf),
//     before the outbox's permanent-refusal rule sees it: that rule takes every coded 409 but two
//     as permanent, KEY_IN_FLIGHT and KEY_COMMITTED among them, so an answer that settles nothing
//     goes back as text alone, carrying no *dispatch.Error, and the row retries on its backoff.
//     ISSUE_CHANGED and WRITE_ID_TAKEN (dispatch.WriteIDTaken) are settled by the issue's events
//     before that rule too: the events after the request's sequence for the first, and the issue's
//     whole log for the second, since Dispatch stores the UUID on at most one event and judged the
//     request's fence before it found the UUID taken.
type nextChangeWrite struct {
	r    *outbox
	rule statusRowRule
	// id is the identity the row keeps, as the run's newest request left it: nil until the run's
	// first request reads it (first).
	id *record.StatusWriteID
	// patch is whether the rest of the run writes on PATCH (outbox.patchStatus), with no UUID, as
	// every other kind writes: Dispatch's router answered the marked write 404, so the Dispatch
	// that took it does not serve the route, and the row waits for no deploy. Its event then
	// carries no UUID and takes the path of every other todo. The row's next run, if there is one,
	// tries the marked write again after the events have settled the request before it.
	patch bool
}

// send makes the row's next request at read, the issue as the row read it last, and says whether
// the issue changed under it, for writeStatus to read the issue again and judge the row by its
// rule: Dispatch refused the request at that sequence, or the events after it settled the request
// as one that cannot land, and the row's write is not known to have landed.
func (w *nextChangeWrite) send(ctx context.Context, row record.OutboxRow, payload record.StatusWrite, read dispatch.Issue) (bool, error) {
	if w.id == nil {
		proceed, err := w.first(ctx, row, payload, &read)
		if err != nil || !proceed {
			return false, err
		}
	}
	if w.patch {
		return w.r.patchStatus(ctx, row, payload, read)
	}
	attempt := *w.id
	attempt.ReadSeq = read.LastSeq
	var kept bool
	if err := store.Transact(ctx, w.r.pool, func(ctx context.Context, tx pgx.Tx) error {
		var err error
		kept, err = w.r.records.PutStatusWriteAttempt(ctx, tx, attempt, row.LeaseToken)
		return err
	}); err != nil {
		return false, fmt.Errorf("keep the identity of %s's next change todo write %s at sequence %d before sending it: %w",
			row.Issue, attempt.WriteID, attempt.ReadSeq, err)
	}
	if !kept {
		w.r.log.Info("outbox next change's todo finished without writing: its row was dropped, or another lane leased it, before its marked write",
			"row", row.ID, "issue", row.Issue, "write_id", attempt.WriteID, "seq", attempt.ReadSeq)
		return false, nil
	}
	w.id = &attempt
	_, err := w.r.dispatch.SetStatusMarked(ctx, read, payload.Status, attempt.WriteID, attempt.KeyRound)
	return w.answer(ctx, row, payload, read, err)
}

// first reads the identity the row kept before this run. With none, the row has sent nothing, and
// its first request makes the UUID. With one, a request of an earlier run may still land or may
// have landed, so its outcome decides before anything is sent (recover): landed, the row is done
// and writes nothing more, whatever the issue shows now; open, the request goes again at that
// request's sequence and under its key; dead, the issue changed after that request's read, so the
// row writes, at read's sequence, only where its rule still wants the write.
func (w *nextChangeWrite) first(ctx context.Context, row record.OutboxRow, payload record.StatusWrite, read *dispatch.Issue) (bool, error) {
	var id *record.StatusWriteID
	if err := store.TransactWith(ctx, w.r.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		var err error
		id, err = w.r.records.StatusWriteOfRow(ctx, tx, row.ID)
		return err
	}); err != nil {
		return false, fmt.Errorf("read the identity of %s's next change todo write, outbox row %d: %w", row.Issue, row.ID, err)
	}
	if id == nil {
		w.id = &record.StatusWriteID{WriteID: uuid.NewString(), Issue: row.Issue, OutboxRow: row.ID}
		return true, nil
	}
	w.id = id
	outcome, err := w.recover(ctx, row, w.id.ReadSeq)
	if err != nil {
		return false, err
	}
	switch outcome {
	case writeLanded:
		return false, nil
	case writeOpen:
		read.LastSeq = id.ReadSeq
		return true, nil
	default:
		return w.rule.stillWanted(ctx, w.r, row, payload, *read)
	}
}

// answer settles the marked request made at read, which err answered (the router's 404 first, then
// the keyed verdict, as nextChangeWrite says), and says whether the issue changed under it:
//
//   - the router's 404: the request wrote nothing, and the rest of the run writes on PATCH; the
//     events after read's sequence decide: landed (an earlier request of the row), done; open, a
//     PATCH at read's sequence; dead, the issue changed;
//   - landed: done;
//   - unsettled (no answer, a 5xx, a 2xx that names no key, KEY_IN_FLIGHT): an error that carries
//     no code, so the row retries on its backoff, and its next run reads the events first;
//   - KEY_COMMITTED: the events decide: landed, done; dead, the issue changed; open, an error that
//     carries no code;
//   - refused ISSUE_CHANGED: the events decide: landed, done; otherwise the issue changed;
//   - refused WRITE_ID_TAKEN: the issue's whole log decides (recover after 0), since Dispatch
//     judged the request's fence before it found the UUID taken: an event that carries the row's
//     UUID is its write, done; with none, Dispatch's refusal, which the next case takes;
//   - refused in a way dispatch.PermanentRefusal takes as permanent: Dispatch's refusal, which the
//     row is finished refused on (finishRefused, nextChangeRule.refused);
//   - refused in a way it does not (a credential's 403 such as LEGION_STATUS_SCOPE_REQUIRED, which
//     the keyed layer stores, or PARENT_CONTENDED): the request wrote nothing, so the row's key moves
//     to its next round (record.Store.BumpStatusWriteKey), and an error that carries no code. Its
//     retry goes under the new key, and is not answered with the refusal stored under the old one
//     for the key's whole life, as an unkeyed PATCH would take a fixed credential at once.
func (w *nextChangeWrite) answer(ctx context.Context, row record.OutboxRow, payload record.StatusWrite, read dispatch.Issue, err error) (bool, error) {
	if dispatch.NoRouteAtV2(err) {
		w.patch = true
		w.r.log.Info("outbox next change's todo met a Dispatch that does not serve the marked status write; the row writes on PATCH, with no UUID, for the rest of this run",
			"row", row.ID, "issue", row.Issue, "write_id", w.id.WriteID, "seq", read.LastSeq)
		return w.settle(ctx, row, func() (bool, error) { return w.r.patchStatus(ctx, row, payload, read) })
	}
	switch dispatch.VerdictOf(err) {
	case dispatch.Landed:
		return false, nil
	case dispatch.Unsettled:
		return false, fmt.Errorf("set Dispatch issue %s to %s with its marked write %s at sequence %d: the answer settles nothing, so the row's next run reads the events after that sequence before it writes: %v",
			row.Issue, payload.Status, w.id.WriteID, read.LastSeq, err)
	case dispatch.Committed:
		return w.settle(ctx, row, func() (bool, error) {
			return false, fmt.Errorf("set Dispatch issue %s to %s with its marked write %s at sequence %d: Dispatch committed part of the request and no event after that sequence shows the write yet: %v",
				row.Issue, payload.Status, w.id.WriteID, read.LastSeq, err)
		})
	}
	var refusal *dispatch.Error
	if errors.As(err, &refusal) && refusal.Code == "ISSUE_CHANGED" {
		return w.settle(ctx, row, func() (bool, error) { return true, nil })
	}
	if errors.As(err, &refusal) && refusal.Code == dispatch.WriteIDTaken {
		outcome, readErr := w.recover(ctx, row, 0)
		if readErr != nil {
			return false, readErr
		}
		if outcome == writeLanded {
			return false, nil
		}
	}
	if _, permanent := dispatch.PermanentRefusal(err); permanent {
		return false, fmt.Errorf("set Dispatch issue %s to %s: %w", row.Issue, payload.Status, err)
	}
	var bumped bool
	if bumpErr := store.Transact(ctx, w.r.pool, func(ctx context.Context, tx pgx.Tx) error {
		var err error
		bumped, err = w.r.records.BumpStatusWriteKey(ctx, tx, row.ID, row.LeaseToken)
		return err
	}); bumpErr != nil {
		return false, fmt.Errorf("set Dispatch issue %s to %s with its marked write %s: Dispatch refused it without writing (%v), and the key's round did not move: %v",
			row.Issue, payload.Status, w.id.WriteID, err, bumpErr)
	}
	if !bumped {
		return false, fmt.Errorf("set Dispatch issue %s to %s with its marked write %s: Dispatch refused it without writing (%v), and the row's lease no longer holds to move the key's round",
			row.Issue, payload.Status, w.id.WriteID, err)
	}
	return false, fmt.Errorf("set Dispatch issue %s to %s with its marked write %s: Dispatch refused it without writing, so its retry goes under the key's round %d: %v",
		row.Issue, payload.Status, w.id.WriteID, w.id.KeyRound+1, err)
}

// settle answers a request of the row whose outcome the events after its sequence decide (recover),
// for answer: a read that fails is the row's error; landed, the row is done; dead, the issue changed
// under the request; open, what onOpen answers, which each case of answer gives as its own.
func (w *nextChangeWrite) settle(ctx context.Context, row record.OutboxRow, onOpen func() (bool, error)) (bool, error) {
	outcome, err := w.recover(ctx, row, w.id.ReadSeq)
	switch {
	case err != nil:
		return false, err
	case outcome == writeLanded:
		return false, nil
	case outcome == writeDead:
		return true, nil
	default:
		return onOpen()
	}
}

// recover reads what the events of the row's issue after the sequence after say of the row's
// newest request. Every caller passes that request's sequence (w.id.ReadSeq) but answer's for
// WRITE_ID_TAKEN, which passes 0 and so reads the issue's whole log: Dispatch judged the request's
// fence before it found the UUID taken, so the request stood at its issue's last event, and an
// event of the issue that carries the UUID stands at or below the request's sequence, where a read
// after that sequence never looks. Every event is read, a comment's and a message's included, since
// any event moves the sequence the fence compares, so it cannot use intake.FirstStatusChange, which
// passes over them. Each event is read for its write's UUID (intake.StatusChangeOf), which only
// Dispatch's write of one of the row's requests stores, since Dispatch stores a given UUID on at
// most one event, so no other writer's todo, at whatever sequence, is taken for the row's. A write
// the consumer already matched has landed with no read. A write that has landed is logged (landed)
// where it is found, once for each outcome. A read that fails is the row's error, and the row
// retries on its backoff, as setBackOwed's read does.
func (w *nextChangeWrite) recover(ctx context.Context, row record.OutboxRow, after int64) (writeOutcome, error) {
	if w.id.MatchedSeq != 0 {
		w.landed(row)
		return writeLanded, nil
	}
	events, err := w.r.dispatch.EventsAfter(ctx, row.Issue, after)
	if err != nil {
		return writeOpen, fmt.Errorf("read the Dispatch events of %s after %d to settle its next change todo write %s: %w",
			row.Issue, after, w.id.WriteID, err)
	}
	for _, raw := range events {
		change, err := intake.StatusChangeOf(raw)
		if err != nil {
			return writeOpen, fmt.Errorf("read a Dispatch event of %s after %d to settle its next change todo write %s: %w",
				row.Issue, after, w.id.WriteID, err)
		}
		if change.WriteID == w.id.WriteID {
			w.landed(row)
			return writeLanded, nil
		}
	}
	if len(events) > 0 {
		return writeDead, nil
	}
	return writeOpen, nil
}

// landed logs that the row's write is known to have landed, so the row finishes writing nothing
// more, whatever the issue shows now.
func (w *nextChangeWrite) landed(row record.OutboxRow) {
	w.r.log.Info("outbox next change's todo found its marked write landed and writes nothing more",
		"row", row.ID, "issue", row.Issue, "write_id", w.id.WriteID, "seq", w.id.ReadSeq)
}
