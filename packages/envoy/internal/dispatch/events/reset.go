package events

import (
	"context"
	"time"
)

// EventCursorCheck reads the newest event's id (0 when the log is empty) and the created_at of the
// event at cursor (nil when no row holds it): a reader of the log by a global id cursor compares
// them with what it read for its cursor to tell an event log that was reset (EventLogWasReset).
// Its readers are the event stream relay (api's resetCursor), an events subscription (api's
// feedEvents, through eventSubscriptionCheck, which reads the same two in a statement of its own),
// the keyword fill (textversions) and the block-index tick (docs'
// startAgainIfTheEventLogWasReset), each with its own cursor.
//
// Both come from one statement, so they describe one log. A `truncate events restart identity`
// (e2e/seed.ts) takes an ACCESS EXCLUSIVE lock. This read holds ACCESS SHARE on events until its
// transaction ends (the statement's end for an implicit transaction), so the reset lands wholly
// before or after the read. The block-index tick uses an explicit transaction to retain that lock
// through horizon validation, timestamp capture and its queued writes. Read as two statements,
// a reset between them could pair the old log's newest id with no event at the cursor.
func EventCursorCheck(ctx context.Context, q Queryer, cursor int64) (maxID int64, cursorAt *time.Time, err error) {
	if err := q.QueryRow(ctx, `
		select coalesce((select max(id) from events), 0), (select created_at from events where id = $1)
	`, cursor).Scan(&maxID, &cursorAt); err != nil {
		return 0, nil, err
	}
	return maxID, cursorAt, nil
}

// EventLogWasReset is whether the event log was reset under a reader's cursor, from what
// EventCursorCheck read for it (maxID, cursorAt) and what the reader read when it moved there (at):
// a log whose newest id is below the cursor, or whose row at the cursor is gone or carries another
// created_at: a log reset and refilled past it, as e2e/seed.ts does between browser scenarios by
// deleting its rows and restarting its ids (`truncate events restart identity` does the same). The
// cursor is always an existing row's id, or 0 before the first, so until a reset the row at it
// carries the created_at the reader read.
func EventLogWasReset(cursor int64, at time.Time, maxID int64, cursorAt *time.Time) bool {
	return maxID < cursor || (cursor > 0 && (cursorAt == nil || !cursorAt.Equal(at)))
}
