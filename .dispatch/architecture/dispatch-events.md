---
title: Event broker and outbound Envoy client
parent: dispatch-platform
depends_on: [contracts, dispatch-model, dispatch-store]
paths: [packages/envoy/internal/dispatch/events, packages/envoy/internal/dispatch/envoy]
---
The append-only event log nearly every Dispatch write lands in (a settings write such as `putDeliverySettings` is a bare pool write with no event).
An append (`Broker.QueueAppend`) puts its statements on the write phase's batch (`store.WriteBatch`):
the event owner's advisory lock (`store.QueueLockOwner`, which returns at once when the transaction took it in its read phase), then the owner's row `for no key update`, which takes the transaction id (`pg_current_xact_id`) in the same statement, so the transaction holds an id before the insert draws an event id whether or not an earlier write gave it one, then one insert that takes the next sequence from the owner row and, in the same statement, advances the row's `last_seq` (and an issue's `updated_at`) to the row it inserted.
It takes no other lock (an ownerless, session-addressed event takes neither, only its transaction id, in a statement of its own queued before the insert), so one owner's events commit in id order while two owners' writes never wait for each other and can commit out of id order.
An `ask.opened` payload records its own event id through the events id sequence's `currval` (`store.LatestEventID`), the same expression a stamp of the source's references uses right after its event.
So nothing is read back in Go between the statements, and the whole append goes to Postgres with the rest of the write phase in one round trip;
the appended event (id, sequence, time, project) reaches the caller through a callback once the batch has run.
`Broker.Append` is the same statements sent at once as a batch of their own.
`LockOwners` takes the locks of several owners up front, sorted and deduplicated by lock key (`store.LockOwners`), so two transactions never take shared owners in opposite orders.

`message.withdrawn` is a receipt with no message body.
It names the message, attempt, stopped session, original target and turn.
The caller who requested the stop is its actor.
The message's issue owns an issue receipt. A direct receipt has no sequence owner.
Dispatch keeps the receipt in the event log and live feed with `notify=false`.
The insert sets `published_at` without a destination, so even an older outbox lease holder cannot send the receipt to Envoy during a roll.
The stop handler locks all owners before locking message rows and appending the receipts.

An append a document ledger queues runs in the transaction's write phase, in the order the transaction made it.
The broker writes through the transaction its caller hands it and imports `dispatch-store` for the owner lock and the write batch.
`internal/dispatch/envoy` is the small outbound client that calls the Envoy listener's API;
it carries broker-produced events onward and is the client of the listener's control API (sessions, roles, interests), which only `api` calls.
Each session answer, a registry read (`Session`, `SessionIncludingStopped`) or a row of the list (`Sessions`), decodes as `listenerwire.SessionInfo`, and a role lookup's answer as `listenerwire.RoleHolder`.
Unless its caller hands it an HTTP client (`WithHTTPClient`), the client builds its own transport (`listenerTransport`): Go's default transport, keeping 32 idle connections to the listener (`listenerIdleConnections`) rather than Go's default of 2 per host, since one comment request makes up to 11 listener lookups at once.

Every `ask.*` payload a write appends names `scope_artifact_id`, the document whose question map the event changes: the ask's scope at the write, as refs reads it for no reader, the document its block is on, else the one its anchor names, else the one that owns it, else its issue's primary spec.
It rides `model.AskEventPayload` (and so `model.AskAnsweredEventPayload`, which embeds it), `model.AskEditEventPayload`, `model.AskFollowerEventPayload` and `model.AskRewriteEventPayload`, each with `omitempty`, and each writer passes it in: read with the ask's row its write already reads (`refs.AskScopeColumn` over `refs.AskScopeJoin`), taken from the fields of an ask the write has only queued or read without it (`refs.AskScopeOf`), or, for a settlement's event of a block ask, the document of the block it settles.
It is one id, the ask's own document, not every document whose map holds a copy of the ask, and a stored payload keeps the scope of its write after the ask moves or its document is removed.
Readers take it as optional: an event written before the field, or by a process of the release before during a rollout, holds none, and neither does an event of an ask on no document (an issue's ask whose issue holds no spec, which only raw SQL makes).
`model.Ask`, `/api/v1`'s ask answer, never carries it.

`Stream[T]` is the in-process fan-out: `Subscribe(buffer)` gives each subscriber a channel of the size it chooses, and a subscriber whose channel is full is dropped and its channel closed rather than waited for.
`Broker` fans this process's committed events out to the outbox through one, and the API's event stream relay publishes every committed event, with its encoded frame, through another.
The relay's is the process's one reader of the event log for live readers:
every events subscription on a page's live socket and the Delivery page's hub take it, so the hub reads no event log of its own.

Since a lower id can still be open after a higher one has committed, every reader that pages the log by a global id cursor (the event stream relay, an events subscription's bounded replay and its catch-up after an overflow, `GET /api/v1/events/log`, `GET /api/v1/references?since=`, the keyword fill) reads only up to the safe horizon of the server's one `events.Horizon`, and delivers in id order.
An observation is one transaction of its own that runs two statements: the first reads A, the newest id its snapshot sees, and X, its own transaction id, assigned after that snapshot; the second reads the oldest transaction id held by an event writer of Dispatch's database, a backend of the database that holds a lock on `events` of a mode an insert takes or a prepared transaction of the database (`oldestEventWriterSQL`).
An observation whose own read finds no event writer below its X proves itself, and a later observation whose read finds no event writer below an earlier one's X proves that one, so every id at or below its A is final;
the horizon is the A of the newest observation proven so.
The proof rests on two writer invariants:
an append takes its transaction id (`pg_current_xact_id`) before the insert draws the event id, and `events_id_seq` keeps `CACHE 1`, so a transaction holding an id at or below A holds a transaction id below X.
The insert also locks `events` (`RowExclusiveLock`) before its default draws the id and keeps that lock until its transaction ends, and Postgres releases a transaction's locks only once its commit is visible or it has rolled back, so a read that finds no event writer below X shows every such transaction had ended.
The read of the writers first takes the oldest `backend_xid` of the database's backends and its prepared transactions, and reads `pg_locks`, the instance's whole lock table, only when that id is not above X: any older transaction of the database makes it go on, whether it writes events or not, and that second read's cost grows with every lock held on the instance.

Only an event write of Dispatch's own database holds the horizon back: a transaction in another database on the Postgres instance, or one of Dispatch's database that writes no event, such as a `SELECT ... FOR UPDATE`, holds no event id and delays no live reader. An event write delays events to live readers until it ends, and it never blocks a writer.
An event waits for every event writer that took its transaction id before the first observation that sees the event took its own, which is after the event's commit (the relay reads 2 ms after the event's notification, the window that collapses one commit's notifications into one read):
so it also waits for event writes that began after it committed and before that observation.
A read whose own observation proved itself publishes in that same read (`Horizon.Gap` reports `GapNone`), so a read taken while no event writer of the database older than the observer is open costs one observation, not two;
otherwise a reader whose read leaves only its own observation unproven (`GapUnproven`) observes again at once, which proves it unless an older event writer is still open (`Horizon.Await` every time, the relay when the gap is new or the horizon moved since its last read);
a gap an older event writer holds (`GapHeld`) the relay reads again on the next commit notification (without that window on the first read after the gap is found held or the horizon moved, through it after that), or after a fallback of 10 ms doubling to 250 ms for a holder that ends without notifying, and `Horizon.Await` after that backoff alone, each only while such a gap is open, so an idle process observes nothing.
A Dispatch write transaction is to hold its id only in its write phase, the statements from its first write to its commit, so its document work and write advice never delay a live event.
The writers that join a document ledger (`Docs.Join`) send the writes and events they queue on it as one pipelined batch (`Ledger.Commit`), after the row writes the issue create and the issue patch make inline, and the claim and message create put their writes and their event on one batch they send themselves (`store.RunWrite`);
most other writers send that phase a statement at a time, each row write on its own and each append a batch of its own, and a writer's append call shows which it does: `queueEvent`, `queueStampedEvent`, `queueLoggedEvent` or `Broker.QueueAppend` puts the event on a batch, while `appendEvent` and `Broker.Append` send it at once.
Some writers do not yet hold the rule: they make a write or take a row lock before they wait on the owner lock of the event they append, so they hold an id while another writer's document work holds that lock.
dispatch://INFRA-3397 converts them and keeps the list of them;
at commit `9e578bcc` of sjawhar/legion#2468 it was `keepDecision`, `putArchitectureSource`, `deleteArchitectureSource`, `putAskSnooze`, `deleteAskSnooze`, `markInboxReadThreads`, `dismissInboxThreads`, the architecture importer's `Importer.project` and `Importer.recordFailure`, and delivery's `UpsertPullRequestHead`, which locks and upserts the pull request's head row before it locks the issues the head moved between.
Main's `patchPriority` is one more, of another lock: a priority has no owner, but a rename with a move writes the priority's row (`prioritystore.SetAttributes`) before the move takes the order's allocation lock and reads the order (`prioritystore.Move`, `RankAt`), so it holds an id while it waits for that lock. The issue create is another, of the rank-allocation lock: its first write, the project's `next_number`, comes before `lockProjectRankAllocation`, which a patch that moves a rank holds through its read phase.
A pending observation older than five seconds logs the oldest event writer (`events.StallHolderSQL`).
A live event stream, resumed or cold, sends its `events_start` once its relay subscription is in place, which waits on the horizon only when that subscription starts the relay's generation (`firstRelayCursor`); its socket heartbeats meanwhile, and shutdown ends a stream still waiting.
A cold stream starts at the relay's published cursor.
The relay runs only while someone subscribes:
the first subscription of a process, and the first after the last one was cancelled, starts a generation, and each generation reads its first cursor afresh.
That cursor is the log's newest id when the generation starts, or the last event below the lowest gap among the ids that filled while the start waited for every id to be final, so an event that commits while the generation starts still reaches the stream, and it may be sent the few events that committed just before it connected above that gap.
The start reads only the ids written since a mark:
the newest of the marks the process keeps (one at boot, and the recent ones its readers take) that is older than every transaction holding a write lock on events, so its cost follows recent writes, not the size of the log.
A transaction that holds a transaction id but has inserted no event holds no event id, so it keeps no mark from counting, however long it stays open;
only an event insert open since before every mark does, and then the start reads the log above the horizon this process proved or the newest one any process persisted (the one-row event_horizon table, written at most once a second as the horizon advances, with the created_at of the event at it so a value from before a reset of the log is passed over):
on a deploy under load, the horizon the process before it proved.
Only with neither, a first boot or a reset log, does it read the whole log, which it logs.
GET /auth/whoami's event_head, which a page resumes its first feed from, comes from the same marks or those horizons and waits on nothing, except on a process with no mark counting and no horizon proven or persisted, which waits up to 2 s and then answers 503 EVENT_HEAD_UNAVAILABLE rather than an event_head of 0, and the page asks again while it does.
After the event log is reset, the relay forgets the horizon the old log proved and ends the generation with every subscription on it;
a cold stream that finds the relay still on the old log's cursor opens once that reset has run, replayed from the newest id below which the new log has no gap.
Package `events` holds the check that tells a reset log from a quiet one, for each reader of the log by a global id cursor.
`events.EventCursorCheck` reads, in one statement, the newest event's id and the `created_at` of the event at the reader's cursor.
`events.EventLogWasReset` answers from those two values whether the log was reset under that cursor: the newest id is below the cursor, or the row at the cursor is gone or carries another `created_at` than the reader read.
Three callers use it, each with its own cursor:
the event stream relay (`resetCursor` in `api/event_stream_relay.go`, both functions), an events subscription (`api/live_events.go`, `EventLogWasReset` over its own `eventSubscriptionCheck`, which reads the same two values beside its replay count), and the keyword fill (`textversions`, both functions, in each batch's transaction).
The delivery hub is ready and takes delivery changes while the horizon is held, because its relay subscription is taken on a goroutine of its own, and it acts on events once that subscription stands.
Each observation uses one transaction id; concurrent callers share one, and an idle process takes none.
The server observes through a two-connection pool of its own (`store.Pool.Horizon`), so the horizon does not wait behind requests for a shared connection; a process whose horizon pool cannot open observes through the shared pool until it restarts, and logs that once.
A failed observation is logged, and a reader waiting on the horizon gets the error back once every observation has failed for ten seconds, so a horizon that cannot be read never stalls a reader silently.
Observations and every read capped at the horizon run on the primary.

A read at a past time, the cut, reads the log through the `events` shadow (`internal/dispatch/asof`): the events whose transaction began at or before the cut, each with its payload as its write stored it.
The three event logs at a cut, an issue's, a document's and `GET /api/v1/events/log`, run their present statements under the cut (`api/events_as_of.go`).
Ids are not commit order, so a page of the whole log at a cut ends its id range at the largest id of the events at the cut (`asof.NewestEventIDStatement`).
A page of an issue's or a document's log pages by `seq`, and the shadow alone holds it to the cut.
`attachPostMarks` runs over a page at a cut as over a present page and reads each post's present `deleted_at`, so a post deleted after the cut answers its own events with no body, and a reply's event keeps the preview that it holds of that post.
Twelve indexes on `events` serve the reads at a cut.
A separate migration builds each index with `CREATE INDEX CONCURRENTLY IF NOT EXISTS`.
Each partial index that serves a shadow uses the shadow's list of types in its predicate.
The twelve indexes are `events_issue_state` (`20261120004315`, the newest state of each issue), `events_issue_parent` (`20261205233000`, the issues whose state events name a parent), `events_issue_blocked_by` (`20261205233001`, the issues whose state events name a target in `blocked_by`), `events_ask_state` (`20261120004316`, the newest state of each ask), `events_created_at` (`20261120004317`, the newest id at the cut), `events_issue_claim` (`20261120140001`, an issue's claim), `events_issue_activity` (`20261120140002`, an issue's `updated_at` and `last_seq`), `events_comment_state` (`20261120140003`, a comment's events), `events_message_state` (`20261120140004`, a message's events), `events_ask_follower` (`20261120140006`, an ask's follows), `events_artifact_renamed` (`20261120140007`, a document's name) and `events_project_setting` (`20261120140008`, a project's settings).
The two candidate indexes let a read at a cut by an issue's parent or by a link's target take the issues whose state events name it, before it builds the state of those issues alone (`asof.IssuesNamingParent`, `asof.IssuesNamingBlocker`).
`events_repo_project` (`20261120140005`) serves no read in this release.
The index stays with the table `repo_projects`, which this release still holds: the release that drops the table can drop the index too.
`internal/dispatch/store/README.md` gives each index's key and the read that it serves.
