package api

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/accesslog"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/store"
)

// directPersonLogin returns the canonical login of a person acting for themselves.
func directPersonLogin(actor model.Actor) string {
	if actor.Kind != "user" || actor.Act != nil {
		return ""
	}
	return model.CanonicalLogin(actor.ID)
}

// Queue this after the write's user_threads trigger, under the same owner lock. The
// trigger advances the writer's read mark using the write's timestamp. An answer or issue
// message can have an older timestamp than a reply that committed while it waited for
// the lock, so dismiss only if another actor replied and the row is no longer unread.
// It answers how many threads it dismissed, 0 or 1: a row it updated that was already dismissed
// (a reply sent from the Dismissed view) was not in the Inbox, so it is not counted. The count
// reads the row as the statement's snapshot holds it, from before the update, and that snapshot
// is current: the write took the thread's owner lock exclusively before this statement, and a
// dismissal or a restore of the thread holds that lock until it commits (lockInboxReadOwners,
// lockMarkThreads), so a restore of the row either committed before this statement started or
// waits for this write to end.
const ownReplyDismissal = `
	with dismissed as (
		update user_threads set dismissed_at = $3
		where login = $1 and thread_id = $2 and replied_at is not null and not unread
		returning thread_id
	)
	select count(*) from dismissed d
	join user_threads prior on prior.login = $1 and prior.thread_id = d.thread_id
	where prior.dismissed_at is null`

// queueOwnDismissal queues sql with args on b, as what: an own write's dismissal, which answers
// one row, how many threads it dismissed. It notes that count on ctx's request line
// (accesslog.NoteInboxDismissed) as the write phase runs, before the commit: a transaction that
// then fails answers outside 2xx, and the line writes no Inbox field for it.
func queueOwnDismissal(ctx context.Context, b *store.WriteBatch, what, sql string, args ...any) {
	b.Queue(what, sql, args...).QueryRow(func(row pgx.Row) error {
		var dismissed int64
		if err := row.Scan(&dismissed); err != nil {
			return err
		}
		accesslog.NoteInboxDismissed(ctx, int(dismissed))
		return nil
	})
}

// queueOwnReplyDismissal queues ownReplyDismissal of login's thread on b, as what, and notes how
// many threads it dismissed, 0 or 1 (queueOwnDismissal).
func queueOwnReplyDismissal(ctx context.Context, b *store.WriteBatch, what, login, thread string, at time.Time) {
	queueOwnDismissal(ctx, b, what, ownReplyDismissal, login, thread, at)
}

const ownAgentDismissalLockRoot = `select 1 from messages where id = $1 for update`

// Run in its own statement after the root lock, with a fresh snapshot. A session reply
// that held the root first is visible here; a later session reply clears the mark.
// The Inbox's own root filter and row facts require a one-off thread with a session
// reply and supply its unread replies, so no session-wide read mark needs to move.
// It answers how many roots it dismissed, 0 or 1: the roots whose mark the upsert inserted, which
// it returns with xmax 0. The replies it marks read are rows of user_agent_reply_read, a thread's
// unread replies and not threads, so they are not counted, and a root that already carried a mark
// (a reply sent from the Dismissed view) was not in the Inbox: the upsert updates that mark, so
// it is not counted either. The count is read off the upsert's rows, not off the statement's
// snapshot: a restore of the thread can hold the person's marks lock shared, as this write does,
// and takes no root lock (dismissInboxThreadsIn), so it can delete the mark and commit while the
// upsert waits on that row, and the snapshot taken before the wait still holds the deleted mark
// that the upsert then inserts anew.
var ownAgentDismissal = myAgentMarks + `
	roots as (
		select m.id as root_id from messages m
		where m.id = $4 and ` + myAgentRootFilter("m") + `
	), eligible as materialized (
		select r.root_id, agent.session_id, agent.unread_reply_ids` + myAgentRootsWithFacts + `
	), marked as (
		insert into user_agent_thread_dismissed (login, message_id, dismissed_at)
		select $1, root_id, $5::timestamptz from eligible
		on conflict (login, message_id) do update set dismissed_at = excluded.dismissed_at
		returning message_id, xmax = 0 as inserted
	), read_replies as (
		insert into user_agent_reply_read (login, session_id, reply_id)
		select $1, e.session_id, unread.reply_id
		from marked m join eligible e on e.root_id = m.message_id
		cross join lateral unnest(e.unread_reply_ids::uuid[]) as unread(reply_id)
		order by unread.reply_id
		on conflict do nothing
	)
	select count(*) filter (where inserted) from marked`

// queueOwnAgentDismissal queues ownAgentDismissal of the Agent thread root that login (whose
// actor id is actorID) replied under at at, and notes how many threads it dismissed, 0 or 1
// (queueOwnDismissal).
func queueOwnAgentDismissal(ctx context.Context, b *store.WriteBatch, login, actorID, root string, at time.Time) {
	queueOwnDismissal(ctx, b, "dismiss the writer's Agent thread", ownAgentDismissal, login, actorID, nil, root, at)
}
