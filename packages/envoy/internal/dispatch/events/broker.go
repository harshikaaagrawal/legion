// Package events owns Dispatch's durable event log and its in-process fan-out.
package events

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/store"
)

// Broker appends owner-scoped events transactionally and fans committed events
// to local subscribers. NATS publication is an outbox concern owned by A5.
//
// Its fan-out is a Stream of its own (stream.go), so the one implementation of the overflow
// contract serves both it and the reader's live feed. A Broker's subscriber is the one that wants
// this process's own writes as it commits them: the outbox's local wake (outbox/publisher.go).
// Neither an events subscription nor the delivery hub is one; both read the event stream relay's
// stream (api/event_stream_relay.go), which carries the other process's events too.
type Broker struct {
	stream *Stream[model.Event]
}

// brokerBuffer is how far behind a Broker subscriber may fall before the stream drops it: 64
// events, more than any one request commits. A dropped subscriber (the outbox's wake) subscribes
// again and catches up from the database.
const brokerBuffer = 64

// NewBroker creates an empty in-process broker.
func NewBroker() *Broker {
	return &Broker{stream: NewStream[model.Event]()}
}

// LockOwners takes the owner locks of every event owner (store.LockOwners), sorted by lock key. A
// transaction that appends events for more than one owner must call this before its first Append.
// Append takes each owner's lock as it reaches it, so two transactions that share owners and
// reached them in opposite orders (a child patch locks the child and then appends the parent's
// child.status; a parent patch locks the parent and then the child) would each hold the lock the
// other waits for, until Postgres killed one. Taking every owner up front in one order leaves no
// cycle to wait in: each Append then takes its owner's lock again, which returns at once, and its
// owner's row, which no other writer holds without that lock. An ownerless event, addressed to a
// session or a priority's write, has no owner lock and adds none; its Append takes the
// transaction id itself. LockOwners locks no row, so the transaction holds no transaction id on
// its account.
func (b *Broker) LockOwners(ctx context.Context, tx pgx.Tx, owners ...model.Event) error {
	if b == nil {
		return fmt.Errorf("event broker required")
	}
	locks := make([]store.Owner, 0, len(owners))
	for _, owner := range owners {
		if _, err := eventOwnerKey(owner); err != nil {
			return err
		}
		if lock, ok := eventOwnerLock(owner); ok {
			locks = append(locks, lock)
		}
	}
	return store.LockOwners(ctx, tx, locks...)
}

// Append assigns the next sequence of the event's owner, writes e in tx, and returns the appended
// event with its database-assigned ID, sequence and time. Its statements go to the server as one
// batch (QueueAppend). The caller must call Publish only after tx commits.
//
// The transaction holds its transaction id before the insert draws e's id from events_id_seq:
// lockEventOwner takes it with pg_current_xact_id in the statement that locks the owner row,
// queued before the insert, or in a statement of its own for an ownerless event. That is the
// writer invariant the safe horizon's proof rests on (horizon.go): a transaction that drew an id
// g holds an xid below that of any observer that saw a later id commit.
//
// Append takes no lock beyond its owner's: the owner lock (store.LockOwner) and the owner row,
// and those are all the order event ids carry:
//
//   - One owner's events commit in id order. The owner lock is taken and the owner row locked
//     for no key update before the id is drawn, and both stay held until the transaction ends,
//     so a second write on the same owner allocates its id only after it gets the owner lock,
//     which the first holds until it commits: its id and its seq are above the first's.
//   - Different owners' writes do not wait for each other and may commit out of id order: the
//     write that drew id 7 can still be open after the write that drew id 8 has committed. A
//     reader that pages the log by a global id cursor reads through a Horizon, only up to the
//     safe horizon, never up to max(id).
//   - An ownerless (session-addressed or priority) event takes no lock of its own: its seq is 0,
//     so there is no sequence to allocate, and two transactions that touch no common row have no
//     defined order, so either commit order is a valid serialization. Order matters only between
//     writes that conflict, and every ownerless append follows its transaction's own lock on the
//     row it changes, which orders it against every write that changes that row. A message create
//     (api/messages.go createStoredMessage) and a broadcast (api/broadcasts.go writeBroadcast)
//     append after inserting the new message row, a reply's insert taking its parent message
//     row for key share through the foreign key, and a broadcast's new broadcasts and
//     idempotency-key rows before it. An accept (api/message_delivery.go acceptDelivery) and a
//     pending delivery's supersede receipt (recordPendingMessageDelivery) append after locking
//     the message row for no key update and writing the attempt's message_deliveries row. The
//     reply route's failure receipt and a session's reply (replyMessage, insertSessionReply)
//     append after locking the attempt row for update. A viewer's state (api/state.go
//     putUserAgentState) appends only after it wrote a user_agent_state, user_agent_read or
//     user_agent_reply_read row. A delivery settle (api/envoy_resolve.go settleDeliveryAttempt)
//     appends after its update writes the attempt row it claimed; on the branch where that
//     update finds the row already settled by the session's committed reply, it only reads the
//     row, which no transaction writes a receipt for again. A priority's write (api/priorities.go
//     createPriority, patchPriority, deletePriority) appends `priority.updated` after writing
//     its priority_nodes row: a create's insert, which a second create of the same id waits on
//     through the row's (kind, id) key and then finds written, and the update of a rename, a
//     rank move or a delete, which holds the row locked until the transaction ends. A
//     per-session or per-priority lock would add no order these row locks do not give, only
//     deadlock cycles: the accept path would take it before the message row and a pending
//     delivery after, and a broadcast one per recipient in no sorted order.
func (b *Broker) Append(ctx context.Context, tx pgx.Tx, e model.Event) (model.Event, error) {
	var appended model.Event
	if err := store.RunWrite(ctx, tx, func(batch *store.WriteBatch) error {
		return b.QueueAppend(batch, e, func(written model.Event) { appended = written })
	}); err != nil {
		return model.Event{}, err
	}
	return appended, nil
}

// nextOwnerSeq is the sequence an append takes: one past its owner row's last_seq, and 0 for an
// event with no owner row (a session-addressed message or a priority's write). The insert names
// it for the event's own seq and, for a payload that carries the owner row (ownerLastSeqPayload),
// for the last_seq that payload stores; both read the one snapshot the statement runs in, so they
// are the same number.
const nextOwnerSeq = `coalesce(
				(select last_seq from issues where key = $1) + 1,
				(select last_seq from artifacts where id = $2) + 1,
				(select last_seq from projects where key = $3) + 1,
				0)`

// ownerLastSeqPayload is an event payload that carries its owner's row, last_seq included: an
// issue event's issue (model.IssueEventPayload). The row's last_seq once the event is appended is
// the event's own sequence, so the insert derives it rather than taking it from a caller, which
// would have to count the events queued before its own - the ones a document write queued among
// them, which it never sees (INFRA-636).
type ownerLastSeqPayload interface {
	WithOwnerLastSeq(seq int) any
}

// ownerClosedAtPayload is an issue.closed payload that carries its issue's row
// (model.IssueEventPayload). A close stamps the row's closed_at again in its write phase, after it
// read the row back and so after its payload was built (api/issue_patch.go). That stamp is the
// database's clock when the statement runs, which no writer knows in Go before the batch has run.
// So the insert takes closed_at from the row as the close's earlier statements left it
// (ownerClosedAtJSON), as it takes last_seq, and the payload records the stamp that the row keeps.
type ownerClosedAtPayload interface {
	WithOwnerClosedAt(closedAt *time.Time) any
}

// ownerClosedAtJSON is the closed_at of the event's issue row, as the insert reads it, as a JSON
// value: JSON null where the row holds none, and else the time as encoding/json writes a
// time.Time in UTC (time.RFC3339Nano). That is the fraction without its trailing zeros, no
// fraction for a whole second, and the zone as Z. A reader that compares the payload's text with
// a time that Dispatch wrote in Go, as a client compares two stamps, so reads the same text.
const ownerClosedAtJSON = `coalesce((
				select to_jsonb(to_char(c.at, 'YYYY-MM-DD"T"HH24:MI:SS') || rtrim(rtrim(to_char(c.at, '.US'), '0'), '.') || 'Z')
				from (select closed_at at time zone 'UTC' as at from issues where key = $1) c),
				'null'::jsonb)`

// QueueAppend queues e's append on a write phase's batch: its owner's lock and row
// (lockEventOwner), which take the transaction's id, and the insert, which takes the next sequence
// from the owner row as it stands when the insert runs and advances the row's last_seq (and an
// issue's updated_at) to the row it inserted, in the same statement. An ask.opened event's payload
// then records the event's own id (opened_event_id) through the id sequence's currval, the id the
// insert just took, and an issue.closed's payload takes closed_at from its issue's row
// (ownerClosedAtPayload). So no value of one statement is read in Go before the next one is sent.
// appended receives the event as written - its id, sequence, time, the owner's project and the
// payload as stored - once the batch has read those statements' results, before any statement
// queued after them is read. A statement queued right after these may name the event's id as
// store.LatestEventID.
//
// A caller with several events to write queues each of them here: the batch sends them all in one
// round trip, so the transaction's statements grow with the events but its round trips do not.
func (b *Broker) QueueAppend(batch *store.WriteBatch, e model.Event, appended func(model.Event)) error {
	return b.QueueAppendWithLogins(batch, e, nil, appended)
}

// QueueAppendWithLogins is QueueAppend for an event whose payload names thread_logins: the insert
// itself reads them (logins) and writes them into the payload it stores, so they are what the
// transaction's earlier statements, and the user_threads triggers those fired, left - what the
// writer would read after its write - with no read in Go between the write and the event. The
// appended event carries them too. A nil logins is QueueAppend.
func (b *Broker) QueueAppendWithLogins(batch *store.WriteBatch, e model.Event, logins *Logins, appended func(model.Event)) error {
	if b == nil {
		return fmt.Errorf("event broker required")
	}
	if _, err := eventOwnerKey(e); err != nil {
		return err
	}
	if logins != nil {
		if _, err := withThreadLogins(e.Payload, nil); err != nil {
			return err
		}
	}
	e.Notify = b.Notify(e)
	actor, err := json.Marshal(e.Actor)
	if err != nil {
		return fmt.Errorf("encode event actor: %w", err)
	}
	payload, err := json.Marshal(e.Payload)
	if err != nil {
		return fmt.Errorf("encode event payload: %w", err)
	}
	var opened model.AskEventPayload
	if e.Type == "ask.opened" {
		var ok bool
		if opened, ok = e.Payload.(model.AskEventPayload); !ok {
			return fmt.Errorf("ask.opened payload must be model.AskEventPayload")
		}
	}
	event := &e
	lockEventOwner(batch, event)
	// One statement takes the next sequence from the owner row and advances the row to the event
	// it inserted. Every statement of a data-modifying CTE reads one snapshot, so the insert reads
	// last_seq as the statements before it left it, and the owner's update writes the very
	// sequence the insert took. Only the owner the event names matches a row: the other two keys
	// are null, and an ownerless event (a session-addressed message or a priority's write) takes
	// sequence 0 and advances nothing. The thread_logins the payload names are read in the same
	// snapshot, which holds every write the transaction made before it, and so is the last_seq a
	// payload that carries the owner row names (ownerLastSeqPayload): it reads nextOwnerSeq, the
	// expression the event's own seq reads, so the payload records the sequence the event took.
	// An issue's update also writes the event's created_at and seq as the row's last_event_at and
	// last_event_at_seq (20261125143901), in the same statement, so the pair names last_seq's own
	// event wherever this release wrote last_seq, and the priorities read takes its newest event
	// from the row (api's priorityReadQuery). It takes no statement and no lock of its own.
	// An issue.closed that carries its issue's row takes closed_at from that row in the same
	// snapshot too (ownerClosedAtPayload), and reads back the value its payload stores.
	storedPayload, storedLogins, storedClosedAt := `$6`, `null::jsonb`, `null::timestamptz`
	args := []any{e.IssueKey, e.ArtifactID, e.ProjectKey, e.Type, actor, payload, e.Notify}
	if logins != nil {
		loginsSQL, loginsArgs := logins.SQL(8)
		storedPayload = `$6::jsonb || jsonb_build_object('thread_logins', (` + loginsSQL + `))`
		storedLogins = `payload->'thread_logins'`
		args = append(args, loginsArgs...)
	}
	if _, carriesOwnerSeq := e.Payload.(ownerLastSeqPayload); carriesOwnerSeq {
		storedPayload = `jsonb_set(` + storedPayload + `, '{last_seq}', to_jsonb(` + nextOwnerSeq + `))`
	}
	_, takesClosedAt := e.Payload.(ownerClosedAtPayload)
	takesClosedAt = takesClosedAt && e.Type == "issue.closed"
	if takesClosedAt {
		storedPayload = `jsonb_set(` + storedPayload + `, '{closed_at}', ` + ownerClosedAtJSON + `)`
		storedClosedAt = `(payload->>'closed_at')::timestamptz`
	}
	// A withdrawal is for Dispatch readers only. It must not appear owed to an older
	// outbox lease holder during a roll, so settle it in the insert without a destination.
	batch.Queue("", `
		with appended as (
			insert into events (issue_key, artifact_id, project_key, seq, type, actor, payload, notify, published_at)
			values ($1, $2, $3, `+nextOwnerSeq+`, $4, $5, `+storedPayload+`, $7,
				case when $4 = 'message.withdrawn' then now() end)
			returning id, seq, created_at, `+storedLogins+` as thread_logins, `+storedClosedAt+` as closed_at
		), issue as (
			update issues set last_seq = appended.seq, last_event_at = appended.created_at, last_event_at_seq = appended.seq,
				updated_at = greatest(issues.updated_at, appended.created_at)
			from appended where issues.key = $1
		), artifact as (
			update artifacts set last_seq = appended.seq from appended where artifacts.id = $2
		), project as (
			update projects set last_seq = appended.seq from appended where projects.key = $3
		)
		select id, seq, created_at, thread_logins, closed_at from appended
	`, args...).QueryRow(func(row pgx.Row) error {
		var threadLogins []string
		var closedAt *time.Time
		if err := row.Scan(&event.ID, &event.Seq, &event.CreatedAt, &threadLogins, &closedAt); err != nil {
			return fmt.Errorf("insert event: %w", err)
		}
		if logins != nil {
			withLogins, err := withThreadLogins(event.Payload, threadLogins)
			if err != nil {
				return err
			}
			event.Payload = withLogins
			opened.ThreadLogins = threadLogins
		}
		// The appended event carries the last_seq its stored payload records: the sequence this
		// insert took, read back from the row (ownerLastSeqPayload). The logins swap above keeps
		// the payload's type, so it is read here after it.
		if carrier, ok := event.Payload.(ownerLastSeqPayload); ok {
			event.Payload = carrier.WithOwnerLastSeq(event.Seq)
		}
		// And an issue.closed carries the closed_at its stored payload records, read back from
		// that payload (ownerClosedAtPayload), after the two swaps above, which keep its type.
		if carrier, ok := event.Payload.(ownerClosedAtPayload); ok && takesClosedAt {
			event.Payload = carrier.WithOwnerClosedAt(closedAt)
		}
		if event.Type != "ask.opened" {
			appended(*event)
		}
		return nil
	})
	if e.Type == "ask.opened" {
		batch.Queue("record ask.opened event identity", `
			update events set payload = jsonb_set(payload, '{opened_event_id}', to_jsonb(id))
			where id = `+store.LatestEventID+`
		`).Exec(func(pgconn.CommandTag) error {
			opened.OpenedEventID = &event.ID
			event.Payload = opened
			appended(*event)
			return nil
		})
	}
	return nil
}

// SessionAccessChannel is the Postgres channel each write of what the session content rule reads
// (access.SessionContentClause) notifies inside its own statement, when the statement wrote a row,
// so every Dispatch process hears it once the write commits and none hears a write that did not:
// the tie and the reached projects a broker-issued token is to record (access.TieSession,
// access.RecordListedReach, which no code in this tree calls yet), and the writes later slices
// add, of a session's tie to a person or a project it wrote in and of a stored listener answer. It
// carries no payload. A later slice moves each process's document access epoch on it, so a
// document socket asks its rule again before its next frame; a project's owner, visibility or
// access list and a group announce on store.AccessChangedChannel instead.
const SessionAccessChannel = "dispatch_session_access_changed"

// AnnounceSessionAccess is the notification on SessionAccessChannel as an SQL expression, for the
// select list of a statement over the rows it wrote: Postgres sends one notification however many
// rows select it in a transaction, none when no row does, and none when the transaction does not
// commit.
const AnnounceSessionAccess = `pg_notify('` + SessionAccessChannel + `', '')`

// eventOwnerKey requires at most one of IssueKey/ArtifactID/ProjectKey, and an event naming none
// of them is one of exactly three kinds, each told by its payload: a session-addressed message or
// viewer state (agentEventSessionID), keyed "agent:<session>"; a priority's write
// (model.PriorityEventPayload, `priority.updated`), keyed "priority:<id>"; and a group's write
// (model.AccessGroupEventPayload, `access_group.changed`), keyed "access_group:<name>", since a
// group belongs to no project. Any other ownerless event is refused, so there is still no
// ownerless event for a plain configuration change: a cross-project singleton settings table (no
// project, issue, or artifact of its own) has nothing valid to pass here. See
// api/settings_delivery.go's putDeliverySettings doc comment for a worked example of a route that
// checked this directly and deliberately skips appending an event rather than inventing an owner.
//
// The key of an ownerless event locks nothing: eventOwnerLock names no owner lock for it, so
// LockOwners takes none and lockEventOwner takes only the transaction id, and QueueAppend's
// insert takes sequence 0 for it and advances no owner row. What orders two writes of one
// priority is the priority_nodes row each wrote before it appended (Append's doc). Two writes of
// different priorities share no row, so the broker adds no wait between them; they wait on each
// other only where their own writes do, as a create and a rank move both take the order's
// allocation lock (prioritystore.RankAt).
func eventOwnerKey(e model.Event) (string, error) {
	owners := 0
	if e.IssueKey != nil {
		owners++
	}
	if e.ArtifactID != nil {
		owners++
	}
	if e.ProjectKey != nil {
		owners++
	}
	if owners == 0 {
		switch payload := e.Payload.(type) {
		case model.PriorityEventPayload:
			if e.Type != "priority.updated" || payload.ID == "" {
				return "", fmt.Errorf("ownerless priority event requires type priority.updated and a priority id")
			}
			return "priority:" + payload.ID, nil
		case model.AccessGroupEventPayload:
			if e.Type != "access_group.changed" || payload.Name == "" {
				return "", fmt.Errorf("ownerless group event requires type access_group.changed and a group name")
			}
			return "access_group:" + payload.Name, nil
		}
		sessionID, err := agentEventSessionID(e)
		if err != nil {
			return "", err
		}
		return "agent:" + sessionID, nil
	}
	if owners != 1 {
		return "", fmt.Errorf("event requires at most one owner")
	}
	if e.IssueKey != nil {
		return issueOwnerPrefix + *e.IssueKey, nil
	}
	if e.ArtifactID != nil {
		return artifactOwnerPrefix + *e.ArtifactID, nil
	}
	return "project:" + *e.ProjectKey, nil
}

func agentEventSessionID(e model.Event) (string, error) {
	var target string
	switch payload := e.Payload.(type) {
	case model.Message:
		if payload.Target != nil {
			target = *payload.Target
		}
	case model.MessageEventPayload:
		if payload.Target != nil {
			target = *payload.Target
		}
	case model.MessageDeliveryEventPayload:
		target = payload.Target
	case model.MessageAcceptedEventPayload:
		target = payload.Target
	case model.MessageWithdrawnEventPayload:
		target = payload.Target
	case model.UserAgentStateEventPayload:
		target = "session:" + payload.SessionID
	}
	route, err := model.ParseRoute(target)
	if err != nil || route.Kind != "session" {
		return "", fmt.Errorf("ownerless event requires session target")
	}
	return route.ID, nil
}

// eventOwnerLock is the owner lock of e's owner, false for an ownerless event (a session-addressed
// message or a priority's write), which has no owner row and no lock. An event on an issue or a
// document names its owner as every other row of that collaboration does (store.OwnerOf); a
// project event, which no such row has, names the project.
func eventOwnerLock(e model.Event) (store.Owner, bool) {
	if owner := store.OwnerOf(e.IssueKey, e.ArtifactID); owner != nil {
		return *owner, true
	}
	if e.ProjectKey != nil {
		return store.ProjectOwner(*e.ProjectKey), true
	}
	return store.Owner{}, false
}

// lockEventOwner queues e's owner lock (store.QueueLockOwner), which returns at once when the
// transaction took it in its read phase, as every writer does, and then its owner's row `for no
// key update`, whose callback records the owner's project on e. The row lock is a write-phase lock:
// every Dispatch writer of an owner row takes the owner lock first, so the row is never contended
// among them. The two stay two statements: the row's read takes its snapshot once the lock is
// granted.
//
// Every branch also takes the transaction's id (pg_current_xact_id, scanned and discarded) in a
// statement queued before the insert draws an event id: the writer invariant Append documents.
// Inside a savepoint pg_current_xact_id assigns and returns the top-level transaction's id, which
// is the one snapshots list. An ownerless event has no lock and no row and takes only the id.
func lockEventOwner(batch *store.WriteBatch, e *model.Event) {
	owner, ok := eventOwnerLock(*e)
	if !ok {
		batch.Queue("take transaction id for event", `select pg_current_xact_id()`)
		return
	}
	var what, row string
	switch owner.Kind {
	case store.OwnerIssue:
		what = "issue"
		row = `select project_key, pg_current_xact_id() from issues where key = $1 for no key update`
	case store.OwnerArtifact:
		what = "unlinked artifact"
		row = `
			select project_key, pg_current_xact_id()
			from artifacts
			where id = $1 and issue_key is null
			for no key update
		`
	default:
		what = "project"
		row = `select key, pg_current_xact_id() from projects where key = $1 for no key update`
	}
	store.QueueLockOwner(batch, owner)
	batch.Queue("", row, owner.Key).QueryRow(func(row pgx.Row) error {
		if err := row.Scan(&e.Project, nil); err != nil {
			return fmt.Errorf("lock %s for event: %w", what, err)
		}
		return nil
	})
}

// Quiet reports whether an event carries nothing for a reader that follows its owner topic: a
// delivery receipt, an anchor refresh, settings or per-viewer bookkeeping, a targeted message the
// session it names already had through the synchronous listener send, an ask edit that only moved
// the version it names, a document version nobody named, or an issue update that moved only the
// priority the issue resolves to or the issue that priority comes from: a write to another issue
// above it appends that one, which asks nobody anything and which one write appends on every issue
// under it that takes its priority from it.
//
// It is the half of Notify that does not depend on who acted, and it is what the outbox puts on
// the wire (`quiet`), because the two answer different questions. Notify answers whether to wake
// the route, the claimant and the authors, so an agent's own comment is not a wake. Quiet answers
// whether the event is worth showing at all, so an agent's comment, document or ask is not quiet:
// a session that subscribed to `notifications.dispatch.issue.<KEY>.>` asked for exactly that
// activity (skills/dispatch/SKILL.md), and a reader that skipped every non-notifying frame saw
// none of it.
func Quiet(e model.Event) bool {
	if e.Type == "message.delivery" || e.Type == "comment.delivery" || e.Type == "message.withdrawn" {
		return true
	}
	if e.Type == "message.created" || e.Type == "message.answered" {
		if targetedMessage(e.Payload) {
			return true
		}
	}
	switch e.Type {
	case "issue.updated":
		// A write to one issue that moves what it passes down to the issues under it that take
		// their priority from it - a change or a clear of its own priority, a move, a detach -
		// appends one issue.updated on each of them whose changed names resolved_priority,
		// priority_from or both, and nothing else (J3 of dispatch://INFRA-5793). Nobody asked those
		// issues anything and nobody on them did anything, and one write can append thousands of
		// them, so they wake no route, claimant or author and no follower is shown them. The
		// readers that keep an issue's resolved priority, the Legion daemon and the delivery live
		// hub, read every event whatever Quiet says, and the daemon tells this event apart by the
		// same test (resolvedOnly in packages/daemon/internal/intake/decode.go). No other
		// issue.updated names only those fields: the written issue's own event names at least the
		// field its write moved, and one whose write moved no value names none, which is not quiet.
		if resolvedPriorityOnly(e.Payload) {
			return true
		}
	case "comment.anchor_refreshed", "ask.anchor_refreshed":
		// Refresh is a document mutation side effect, not a human addressing its
		// author. Retain it for every stream consumer without waking anyone.
		return true
	case "ask.rewriting", "ask.rewrite_failed":
		// A person's Rewrite of an ask that runs, and one that failed or was not applied: an open
		// page follows the rewrite on them, and no session is told of either as a card. Its
		// ask.edited is quiet by its payload (quietAskEdit).
		return true
	case "project.created", "settings.repo_project.updated", "settings.architecture_source.updated",
		"settings.project_default_assignee.updated", "settings.spec_source.updated",
		"architecture.synced", "architecture.sync_failed", "user_state.updated", "user_agent_state.updated",
		"user_thread_state.updated", "decision.kept", "priority.updated",
		"project.access_changed", "access_group.changed", "issue.role_holders_changed", "project.controller_changed":
		// Settings, importer and per-viewer bookkeeping: retained on their log and carried by
		// the event feed, but nobody is woken by them. A Keep records that a person read a
		// decision and agreed with it, which asks its agent for nothing. A priority's write is
		// the deployment's own configuration of what work advances, which open pages refetch on
		// and nobody is asked anything by. A change of a project's access list, owner or
		// visibility, or of a group, is who may see what: every reader resolves its viewer again
		// on it, and nobody is asked anything by it. A change of an issue's role holders is the
		// Legion daemon's own record of which session it gave each role: a reader of the issue's
		// log reads it to learn who held a role at a past time, and it asks nobody anything. This
		// build writes no settings.repo_project.updated; the case stays for the events and outbox
		// rows an earlier build wrote (outbox/publisher.go).
		return true
	case "ask.edited":
		// A version move of an approval request that an earlier version already moved since it was
		// opened or last handed back changes only the version it names, and a settlement's move
		// that keeps the request waiting on the human (a settlement's version byte for byte the
		// text the request names, docs.MoveApprovalAsk) changes only the number that text is
		// stored under. A rewrite's edit (model.AskEditEventPayload.Rewrite) asks no agent anything
		// either.
		if quietAskEdit(e.Payload) {
			return true
		}
	case "artifact.version":
		// An unnamed version is a document's autosave: every writer makes them constantly, and
		// neither a wake nor a card is owed for one, whoever wrote it.
		return !namedVersion(e.Payload)
	}
	return false
}

// Notify reports whether an event should wake agents and receive routed delivery.
// The issue topic, event log, and event feed carry every event regardless of this value.
// A message reply (`message.answered`) follows the same rule as a fresh message: a targeted
// one reached its session through the synchronous listener send and stays quiet; a human's
// reply on a plain agent message must wake the route and the message's author.
func (b *Broker) Notify(e model.Event) bool {
	if Quiet(e) {
		return false
	}
	switch e.Type {
	case "child.status", "child.added", "child.removed":
		// A child status flip or a reparent changes the parent's Children set whoever
		// the actor is; the parent's watchers always hear about it.
		return true
	}
	return e.Actor.Kind == "user"
}

func namedVersion(payload any) bool {
	values, ok := payload.(map[string]any)
	if !ok {
		return false
	}
	switch version := values["version"].(type) {
	case model.Version:
		return version.Named
	case *model.Version:
		return version != nil && version.Named
	case map[string]any:
		named, _ := version["named"].(bool)
		return named
	default:
		return false
	}
}

// targetedMessage reports whether a message event names the session the message was aimed at.
//
// Quiet is asked of one event from two payload shapes, and must answer the same for both: at
// append time (Broker.Notify) the payload is the typed value the caller built, and at publish
// time it is the event the outbox scanned out of Postgres, whose payload JSON decodes into a
// map[string]any (outbox/batch_read.go, readRows). quietAskEdit, namedVersion and
// resolvedPriorityOnly read their field the same way.
func targetedMessage(payload any) bool {
	switch message := payload.(type) {
	case model.MessageEventPayload:
		return message.Target != nil
	case map[string]any:
		// Target is a *string, so the decoded field is a string on a targeted message and
		// nil ("target": null) on every other.
		_, targeted := message["target"].(string)
		return targeted
	default:
		return false
	}
}

// quietAskEdit reports whether an ask edit marks itself quiet (model.AskEditEventPayload.Quiet): a
// quiet version move of an approval request, or a rewrite's edit, from either payload shape.
func quietAskEdit(payload any) bool {
	switch edit := payload.(type) {
	case model.AskEditEventPayload:
		return edit.Quiet
	case map[string]any:
		// Quiet is omitempty, so the decoded field is absent unless the edit set it.
		quiet, _ := edit["quiet"].(bool)
		return quiet
	default:
		return false
	}
}

// resolvedPriorityOnly reports whether an issue event's changed is not empty and names only
// resolved_priority and priority_from, from either payload shape, as targetedMessage reads its
// field: the typed model.IssueEventPayload at append time and the map the outbox decodes at
// publish time.
func resolvedPriorityOnly(payload any) bool {
	switch update := payload.(type) {
	case model.IssueEventPayload:
		if len(update.Changed) == 0 {
			return false
		}
		for _, field := range update.Changed {
			if !resolvedPriorityField(field) {
				return false
			}
		}
		return true
	case map[string]any:
		// Changed is omitzero, so the decoded field is absent from an event that names none, and a
		// list of strings otherwise. An entry that is no string matches neither field.
		names, _ := update["changed"].([]any)
		if len(names) == 0 {
			return false
		}
		for _, name := range names {
			if field, _ := name.(string); !resolvedPriorityField(field) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// resolvedPriorityField reports whether field is one of the two an issue event names where the
// priority the issue resolves to, or the issue it comes from, moved.
func resolvedPriorityField(field string) bool {
	return field == "resolved_priority" || field == "priority_from"
}

// Subscribe returns a committed-event stream and a cancellation function.
func (b *Broker) Subscribe() (<-chan model.Event, func()) { return b.stream.Subscribe(brokerBuffer) }

// SubscriberCount reports the active local fan-out subscriptions.
func (b *Broker) SubscriberCount() int { return b.stream.SubscriberCount() }

// Publish fans a committed event out to local subscribers, which the caller does only once the
// appending transaction has committed. An overflowed subscriber is dropped and its channel
// closed (Stream.Publish).
func (b *Broker) Publish(e model.Event) { b.stream.Publish(e) }

// CloseAll disconnects every active local subscriber. Test-only.
func (b *Broker) CloseAll() { b.stream.CloseAll() }
