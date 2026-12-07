// # Safe horizon
//
// Event ids come from one sequence, events_id_seq, and a transaction draws its id when it inserts
// its row, which becomes visible only when the transaction commits. Two writes that do not wait
// for each other can therefore commit out of id order: the write that drew id 7 can still be open
// after the write that drew id 8 has committed. A reader that pages the log by a global id cursor
// (id > cursor), read 8 and moved its cursor there would never read 7. Such a reader reads only
// up to the safe horizon H, the highest id at or below which every event is final: committed and
// visible to every later statement, or rolled back for good. A Horizon computes H from Postgres's
// own bookkeeping of the transactions of Dispatch's database that write the event log.
//
// An observation is one transaction of its own, sent as one batch, that runs two statements. The
// first (markSQL) reads A, the newest id visible to its snapshot S, the created_at of the event at
// A (which persisting H stamps it with), and X, the observer's own transaction id, which
// pg_current_xact_id assigns while the statement runs, after S was taken. The second
// (oldestEventWriterSQL), which runs after S, reads the oldest transaction id held by an event
// writer: a transaction of this database that holds a lock on events of a mode an insert takes,
// or a prepared transaction of this database. It finds none when no such transaction is open.
//
// A is final once no event writer holds a transaction id below X. Take any transaction T that
// owns an id g <= A and had not committed when S was taken. T held its transaction id before
// nextval handed it g: that is the writer invariant, which Broker.Append must keep by taking its
// transaction id before it inserts. nextval handed out g before it handed out A, because
// events_id_seq has CACHE 1, so every backend draws from the one shared counter in time order.
// A's row had committed before S was taken, and X was assigned after S. So xid(T) < X. T's insert
// also locked events, RowExclusiveLock, before its default drew g, and holds that lock until T
// ends, so T has been an event writer since before S. Postgres releases a transaction's locks only
// after its commit is visible to every later snapshot, or after it has rolled back. So a read of
// the event writers, run after S, that finds none below X shows T had ended: its row is visible
// to every later statement, or it rolled back and g is a gap for good.
//
// The proof comes from such a read: the observation's own second statement, or a later
// observation's. An observation whose own read finds no event writer below its X proves itself,
// and records H = A at once. One whose read finds one waits for a later observation, which proves
// every pending observation whose X is below the oldest event writer its own read found. H is the
// A of the newest observation so proven, and it only grows until Reset. The check holds whatever
// order observations ran in: an event writer that held an earlier observation back stays in every
// later read until it ends.
//
// X, not the snapshot, bounds the writers that can matter, and the xmax hole is why. A snapshot's
// xmax is one past the newest transaction id that had completed, and a transaction holding an id
// at or above xmax is not listed in its in-progress list at all (Postgres documents that "there
// might be in-progress IDs higher than xmax"). Say T2 takes transaction id 100, T takes 101 and
// inserts event 7, then T2 inserts event 8 and commits. A snapshot taken now has xmin = xmax =
// 101, lists nothing in progress and sees 8, while T is still open holding 7. The observer's own
// X, assigned after the snapshot, is at least 102, so the read finds T, an event writer holding
// 101, below it, and no observation proves 8 until T ends.
//
// # Cadence
//
// An observation whose own read proves it needs no other, so an id a reader sees commit while no
// event write of this database is open is final in the read that saw it. Otherwise it is proven by
// the next observation at the earliest, and only by one whose read found every event writer older
// than the first observer ended. Gap tells a reader which of the two it waits for. When the
// newest observation is the only one unproven (GapUnproven), every event writer that held back the
// ones before it had ended when its read ran, so observing again at once proves it unless an event
// writer older than its observer is still open: the reader observes again at once rather than
// after a delay. When an older observation is still unproven (GapHeld), an event writer older than
// that observation's observer was still open when the newest read ran, and observing again proves
// nothing until that writer ends: the reader waits for a commit to be announced, which every
// event write does (pg_notify on dispatch_events), with a bounded fallback for one that ends
// unannounced, as a rollback does. Await runs the same cadence with its backoff as that fallback.
//
// # Costs
//
// Only Dispatch's own event writes hold H back. A transaction in another database on the Postgres
// instance (another service's on the same Cloud SQL instance, an operator's open psql session, a
// database being dropped) holds no event id, and neither does a transaction of this database that
// only reads or writes other tables: none of them holds H back, whatever transaction id it holds.
// So H trails the longest event write open in Dispatch's database. That delays live readers only;
// it blocks no writer. A pending observation older than five seconds logs a warning naming the
// oldest event writer, so a stall can be found. An observation that fails logs its error, and an
// Await whose every observation has failed for ten seconds returns that error to its caller
// rather than wait on.
//
// Each observation consumes one transaction id, which brings anti-wraparound vacuum sooner. Its
// read of the event writers (oldestEventWriterSQL) first reads pg_stat_activity, one row per
// backend of the instance, for the transaction ids this database's backends hold; when none is
// older than the observer, that is the whole read. Any transaction of this database that took
// its transaction id before the observer's and is still open makes the read go on to pg_locks,
// whether it writes the event log or not: a write to any table, a row lock, an open session that
// wrote. That second read copies the whole instance's lock table, each lock-manager partition's
// lock held in shared mode while it does, so its cost grows with every lock held on the instance:
// on PostgreSQL 18.6, with 5,000 locks held in another database, the whole observation took 2 to
// 6.4 ms with that read and under 0.9 ms without it (pull request #4913). A Horizon observes only
// when a caller asks it to (Safe, Await): the relay on each dispatch_events
// notification and, while a gap is open, at once (GapUnproven) or every 10 to 250 ms (GapHeld);
// a references read since a cursor, the suggestion outcome sweep and the keyword fill on their
// own reads. It runs no timer of its own, so a process whose readers are idle observes nothing,
// and concurrent callers share one observation.
//
// # Primary only
//
// Observations, and every read capped at H, run on the primary. A hot standby refuses
// pg_current_xact_id, and a standby that has not yet replayed a committed row would serve a read
// at or below H without it.
//
// # A read at a past time
//
// A Horizon is machinery: it reads the event log as it stands now, also for a read at a past
// time (asof), which bounds its page by H and by the newest event at its cut. So each statement
// here names the log with its schema, public.events, as each deliberate read of the present log
// at a cut does (asof.AsksWordingUnknownStatement, store.TextVersionsAt): the name shows that the
// read is of the present. A shadow is a WITH member of the same name that the store puts in
// front of a statement under a cut (asof.Bind), which a schema-qualified name does not read. The
// caller of a read at a cut waits for H under no cut (asof.WithoutCut): where H observes through
// the shared request pool, that pool binds each statement under a cut and refuses the begin of
// an observation.
package events

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"strconv"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
)

const (
	// horizonPendingLimit bounds the observations waiting for a later one to prove them safe. An
	// entry is 48 bytes, so the list stays under 48 KiB. Writes that overlap without a break keep
	// every observation unproven for D, the length of the open transactions they overlap. While
	// fewer than horizonPendingLimit observations come in D, every one is kept, and H reaches each
	// as soon as a later snapshot proves it. Past that, thinPending spreads the kept observations
	// evenly over D rather than starve the newest, so H trails by at most about
	// 4D/horizonPendingLimit more.
	horizonPendingLimit = 1024
	// Await's re-observation backoff while an older observation is held (GapHeld): 10 ms doubling
	// to 250 ms. An unproven newest observation alone (GapUnproven) is observed again at once.
	horizonBackoffMin = 10 * time.Millisecond
	horizonBackoffMax = 250 * time.Millisecond
	// horizonAwaitFailFor is how long Await keeps re-observing while every observation fails
	// before it returns the last one's error; one observation that succeeds starts it again. Its
	// long-lived caller (the event relay, at the start of each generation of it) waits on a
	// lifetime, not a request, so without it an observation that never succeeds (a
	// horizon pool that cannot dial, say) would leave it waiting for ever with no error to log
	// or retry on. Ten seconds is forty retries at Await's longest backoff: long enough to ride
	// out a redial, short enough that the caller's own warning and retry come soon.
	horizonAwaitFailFor = 10 * time.Second
	// A pending observation older than horizonStallAfter logs a warning, at most once every
	// horizonWarnEvery, so a transaction held open for minutes names itself without flooding
	// the log.
	horizonStallAfter = 5 * time.Second
	horizonWarnEvery  = 30 * time.Second
	// StallWarning is the message warnStall logs. A test in another package (cmd/dispatch)
	// matches it to tell "the server is waiting on a transaction" from "the server is wedged",
	// so rewording it is a contract change, which that test catches.
	StallWarning = "dispatch: event horizon held back by an open transaction; live event readers wait for it"
	// horizonDiagnosisTimeout bounds the stall warning's query of pg_stat_activity, which runs
	// after the observation and must never hold up a reader for long.
	horizonDiagnosisTimeout = 2 * time.Second
	// horizonPersistEvery bounds how often a Horizon that persists (PersistProven) tries to write
	// its H to event_horizon: at most once a second, by the observation that finds H above what it
	// wrote, whether the last try succeeded or failed.
	horizonPersistEvery = time.Second
	// horizonPersistTimeout bounds one such write.
	horizonPersistTimeout = 2 * time.Second
)

// persistHorizonSQL writes H ($1) to event_horizon with $2, the created_at of the event at H as the
// observation that saw it read it, keeping the higher value, unless the row holds a value of a log
// since reset (no event at its safe carries its safe_at), which H replaces. It writes only while
// the event at H still carries $2: after a reset of the log, the row at that id, if any, is a new
// log's, whose created_at is not the one observed, and an H of the old log is never stamped as a
// value of the new one.
const persistHorizonSQL = `
	insert into event_horizon (id, safe, safe_at)
	select 1, e.id, e.created_at from public.events e where e.id = $1 and e.created_at = $2
	on conflict (id) do update set safe = excluded.safe, safe_at = excluded.safe_at, updated_at = now()
	where event_horizon.safe < excluded.safe
		or not exists (select 1 from public.events e where e.id = event_horizon.safe and e.created_at = event_horizon.safe_at)
`

// persistedHorizonSQL reads the persisted H when it is a value of the log as it stands now.
const persistedHorizonSQL = `
	select coalesce((select h.safe from event_horizon h
		join public.events e on e.id = h.safe and e.created_at = h.safe_at
		where h.id = 1), 0)
`

// eventWritersSQL lists the backends of this database that hold a lock on events of a mode an
// insert takes (RowExclusiveLock or stronger), each with a transaction id it holds, read from its
// granted ExclusiveLock on that id: one row for each id, so a backend whose insert ran in a
// savepoint is listed with its top-level id and the savepoint's. The backend reading it is left
// out. It reads pg_locks once, so both locks of a backend come from one copy of the lock table:
// that copy reads each backend's fast-path locks before the main table, and a fast-path lock only
// ever moves into the main table, so a lock held throughout is never missed. pg_locks shows every
// backend's locks to every role.
const eventWritersSQL = `
	select pid, transactionid from (
		select pid, locktype, transactionid, bool_or(locktype = 'relation') over (partition by pid) as writes
		from pg_locks
		where granted and pid <> pg_backend_pid() and (
			locktype = 'transactionid' and mode = 'ExclusiveLock'
			or locktype = 'relation' and database = (select oid from pg_database where datname = current_database())
				and relation = 'public.events'::regclass
				and mode in ('RowExclusiveLock', 'ShareUpdateExclusiveLock', 'ShareLock', 'ShareRowExclusiveLock', 'ExclusiveLock', 'AccessExclusiveLock'))
	) l
	where writes and locktype = 'transactionid'
`

// StallHolderSQL names the oldest event writer of this database, a backend's or a prepared
// transaction's, by the transaction id it holds: the transactions oldestEventWriterSQL reads, so
// the oldest is the one whose end a pending observation waits for. warnStall reads it, and a
// test's wait on the horizon reads it too (internal/dispatch/horizontest), when the warning is
// late.
const StallHolderSQL = `
	select kind, pid, started, state, application_name, database, query from (
		select 'backend' as kind, a.pid, a.xact_start as started, coalesce(a.state, '') as state,
			coalesce(a.application_name, '') as application_name, coalesce(a.datname::text, '') as database,
			left(coalesce(a.query, ''), 90) as query, age(writer.transactionid) as age
		from (` + eventWritersSQL + `) writer
		join pg_stat_activity a on a.pid = writer.pid
		union all
		select 'prepared', 0, prepared, 'prepared', '', database::text,
			left('prepared transaction ' || gid || ' owned by ' || owner::text, 90), age(transaction)
		from pg_prepared_xacts
		where database = current_database()
	) holder
	order by age desc
	limit 1
`

// HorizonDB is what a Horizon needs from the store: the shared pool satisfies it.
type HorizonDB interface {
	SendBatch(ctx context.Context, b *pgx.Batch) pgx.BatchResults
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row // the stall diagnosis, WriterFloor and Persisted
}

// Horizon tracks the safe horizon of the event log (see the package documentation's "Safe
// horizon" section): one per process, shared by every reader that pages the log by a global id
// cursor. It is safe for concurrent use.
type Horizon struct {
	db HorizonDB

	// now, stallAfter, warnEvery and logger are the stall and failure warnings' clock, thresholds
	// and sink, and now is also the clock Await measures horizonAwaitFailFor by; NewHorizon sets
	// the production values and a test replaces them. A nil logger is slog.Default at the time of
	// the warning.
	now        func() time.Time
	stallAfter time.Duration
	warnEvery  time.Duration
	logger     *slog.Logger
	// pause is Await's backoff wait, which returns once d has passed or ctx has ended; NewHorizon
	// sets pauseFor and a test replaces it to see the waits Await takes.
	pause func(ctx context.Context, d time.Duration)
	// afterObservationParked runs, outside the lock, each time a caller finds an observation
	// already in flight and parks on it rather than running one of its own, before it waits on
	// it. Nothing in production sets it; the package's tests wait on it instead of sleeping for
	// callers to arrive, and some hold a caller in it, so that it waits only once later
	// observations have ended.
	afterObservationParked func()
	// afterObservationBoundary runs, outside the lock, each time Safe or Await has read the count
	// of observations started at its call (observationBoundary), before it looks for one. Nothing
	// in production sets it; the package's tests hold a caller in it to have it look only after
	// another caller has run an observation to its end.
	afterObservationBoundary func()

	mu sync.Mutex
	// generation counts Resets. An observation records only into the generation it started in,
	// so one in flight across a Reset cannot bring back what the Reset forgot; it never stands as
	// h.ended, and Safe answers no H from it.
	generation uint64
	// started counts observations ever started and is never reset: an observation's number is
	// its order, and Safe and Await each wait for one numbered above the count when called.
	started  uint64
	inFlight *horizonFlight
	// ended is the newest observation of this generation to have ended that its runner's
	// cancellation did not abandon, nil before the first: observations run one at a time, so it is
	// the highest numbered of those. Reset clears it, and run sets it only to one that ended in the
	// generation it started in. A caller takes it when it is numbered above the count the caller
	// waits past (observe).
	ended *horizonFlight
	// safe is H. safeThrough is the number of the newest observation H covers: proven safe, or
	// with an A at or below H when recorded or later. Both are this generation's.
	safe        int64
	safeThrough uint64
	// safeAt is the created_at of the event at safe, as the observation that saw it read it.
	safeAt time.Time
	// newest is the highest A observed this generation (Gap), and recorded the number of the newest
	// observation recorded this generation, which tells GapUnproven from GapHeld.
	newest   int64
	recorded uint64
	// pending holds the observations still waiting for a later one to prove them safe, oldest
	// first, each with an A above safe.
	pending []horizonObservation
	// warnedAt is when the last stall warning was logged, and failWarnedAt when the last failed
	// observation was.
	warnedAt     time.Time
	failWarnedAt time.Time
	// diagnosing is whether a warnStall is in flight. Its pg_stat_activity scan runs on h.db,
	// which for a server is the horizon pool (horizonPoolSize, store/pool.go): the two
	// connections the horizon's own observations use. One diagnosis is bounded by
	// horizonDiagnosisTimeout and cannot overlap the next at the production warnEvery, but a
	// test process runs warnEvery an order of magnitude below that bound, and several
	// diagnoses at once would queue for those two connections, each queued acquire burning
	// its context into a diagnosis_error warning that names no holder, with the horizon's own
	// observation - the one the waiting reader needs - behind them. So one at a time.
	diagnosing bool
	// persist is whether H is written to event_horizon as it advances (PersistProven);
	// persistedSafe is the H last written this generation, persistedAt when the last write was
	// tried, succeeded or failed, and persisting whether a write is under way. persistWarnedAt is
	// when a failed write was last logged.
	persist         bool
	persistedSafe   int64
	persistedAt     time.Time
	persisting      bool
	persistWarnedAt time.Time
}

// horizonObservation is one observation: its number, A, X, whether its own read of the event
// writers proved it (see the package documentation's "Safe horizon" section: no event writer
// below X) and when it was recorded.
type horizonObservation struct {
	number uint64
	newest int64
	// newestAt is the created_at of the event at newest as the observation read it, zero when the
	// log was empty: what persisting an H of it stamps (persistHorizonSQL).
	newestAt   time.Time
	xid        uint64
	selfProven bool
	at         time.Time
}

// NewHorizon returns a Horizon observing the event log through db, with H at 0.
func NewHorizon(db HorizonDB) *Horizon {
	return &Horizon{
		db:         db,
		now:        time.Now,
		stallAfter: horizonStallAfter,
		warnEvery:  horizonWarnEvery,
		pause:      pauseFor,
	}
}

// pauseFor waits for d, or until ctx ends.
func pauseFor(ctx context.Context, d time.Duration) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}

// Gap is what a reader whose read left an observed id above H waits for (Horizon.Gap).
type Gap int

const (
	// GapNone: every observed id is at or below H, and there is nothing to re-read for.
	GapNone Gap = iota
	// GapUnproven: an observed id stands above H, and the newest observation, which saw it, is
	// the only one unproven: the read of the event writers it took proved every observation before
	// it. Observing again at once proves it unless an event writer older than its observer is
	// still open.
	GapUnproven
	// GapHeld: an observation older than the newest is still unproven, so an event writer older
	// than that observation's observer was still open when the newest read ran. Observing again
	// proves nothing until that writer ends.
	GapHeld
)

// PersistProven has the Horizon write its H to event_horizon as it advances, at most once every
// horizonPersistEvery, so a process that starts later can read the log above it (Persisted). Call it
// before the Horizon is shared.
func (h *Horizon) PersistProven() { h.persist = true }

// SetStallWarning replaces two thresholds: stallAfter, how long a pending observation waits
// before warnStall logs it, and warnEvery, how often every warning this Horizon logs repeats -
// the stall warning while the stall stands, the failed-observation warning of run, and the
// failed-persist warning of writePersisted, which hold their own last-warned times but share
// this one rate. A zero argument leaves that threshold as it is, so a caller may set either
// alone and one that sets neither keeps horizonStallAfter and horizonWarnEvery. Call it before
// the Horizon is shared.
//
// A test process needs shorter ones: warnedAt is one field of the one Horizon per process, shared
// with the delivery hub's event seed, so at the production horizonWarnEvery a warning logged for
// the hub can hold the next one back for 30 s, and a test that keys on the warning would then see
// no signal while a transaction genuinely held the horizon.
func (h *Horizon) SetStallWarning(stallAfter, warnEvery time.Duration) {
	if stallAfter > 0 {
		h.stallAfter = stallAfter
	}
	if warnEvery > 0 {
		h.warnEvery = warnEvery
	}
}

// Persisted answers the H some process persisted (PersistProven), when it is a value of the event
// log as it stands now, and 0 when none is. Every event at or below it is final: finality is
// permanent, whichever process proved it. It runs one statement and waits on no transaction.
func (h *Horizon) Persisted(ctx context.Context) (int64, error) {
	var safe int64
	if err := h.db.QueryRow(ctx, persistedHorizonSQL).Scan(&safe); err != nil {
		return 0, fmt.Errorf("read the persisted event horizon: %w", err)
	}
	return safe, nil
}

// Safe runs one observation that starts after the call (shared with concurrent callers), checks
// the pending observations against it and returns H, the highest id at or below which every
// event is final (0 before any observation has been proven safe).
//
// Like Await, Safe never settles for an observation already in flight when it is called: that
// one took its snapshot before the call and can miss an id committed just before it, and if its
// A were at or below H it would leave no gap (Gap), so the reader would arm no re-read for that
// id. Safe waits it out, then joins one in flight, takes one that ended after the call, or runs
// one. Its own observation saw every id committed before the call, so each such id is at or below
// H, or stands above it and keeps a gap open until H reaches it.
//
// It answers H only from an observation recorded in the generation that H is of. A Reset during
// the call discards an observation that started before it, and the H of 0 the Reset leaves has no
// gap above it, so Safe returns no H from that observation: it takes another, numbered above the
// one discarded, until it takes one that no Reset has discarded. An observation that failed
// answers its error, whichever generation it started in.
func (h *Horizon) Safe(ctx context.Context) (int64, error) {
	after := h.observationBoundary()
	for {
		number, generation, err := h.observe(ctx, after)
		if err != nil {
			return 0, err
		}
		h.mu.Lock()
		current, safe := generation == h.generation, h.safe
		h.mu.Unlock()
		if current {
			return safe, nil
		}
		after = number
	}
}

// Await returns H once an observation taken during this call is proven safe, so H is at or
// above every id committed before the call. It returns early with ctx's error, or with an
// observation's error once every observation has failed for horizonAwaitFailFor.
//
// It re-observes on the reader's cadence (see the package documentation's "Cadence" section),
// which it runs only for an observation its own read of the event writers did not prove: one that
// proved itself is proven as it is recorded, and the call returns on it. The cadence observes
// again at once while the newest observation is the only one unproven (GapUnproven), which the
// next one proves unless an event writer older than its observer is still open, and otherwise
// after a backoff of 10 ms doubling to 250 ms, which runs only while the caller waits. An
// immediate observation either proves the one before it, which this call took or followed, and so
// returns, or finds an older event writer open and backs off: two never follow each other without
// a proof.
//
// The observation has to start after the call: one already in flight took its snapshot before
// the call and can miss an id committed just before it, so Await waits that one out rather than
// share it. Each observation it takes after its first is numbered above the one it took before,
// and above every one that had ended when it last read the gap, since that read already counted
// them; it may be one another caller ran meanwhile. An observation error is retried after the
// backoff, like a held observation, until observations have failed for horizonAwaitFailFor with
// no success between, measured from the first failure since the last success, and is then
// returned; if ctx ends first, the last one is reported with ctx's error. A failure the caller's
// own ctx caused counts for neither.
func (h *Horizon) Await(ctx context.Context) (int64, error) {
	after := h.observationBoundary()
	taken := after
	wait := horizonBackoffMin
	var failed error
	var failingSince time.Time
	for {
		number, _, err := h.observe(ctx, taken)
		taken = max(taken, number)
		again := false
		if err == nil {
			failed = nil
			h.mu.Lock()
			proven, safe, gap := h.safeThrough > after, h.safe, h.gapLocked()
			if h.ended != nil {
				taken = max(taken, h.ended.number)
			}
			h.mu.Unlock()
			if proven {
				return safe, nil
			}
			again = gap == GapUnproven
		} else if ctx.Err() == nil {
			now := h.now()
			if failed == nil {
				failingSince = now
			}
			failed = err
			if failingFor := now.Sub(failingSince); failingFor >= horizonAwaitFailFor {
				return 0, fmt.Errorf("await event horizon: every observation failed for %s: %w", failingFor, err)
			}
		}
		if !again && ctx.Err() == nil {
			h.pause(ctx, wait)
			wait = min(2*wait, horizonBackoffMax)
		}
		if ctx.Err() != nil {
			if failed != nil {
				return 0, fmt.Errorf("await event horizon: %w (last observation: %v)", ctx.Err(), failed)
			}
			return 0, fmt.Errorf("await event horizon: %w", ctx.Err())
		}
	}
}

// SafeOrAwait is H as Safe reads it, or as Await takes it where Safe answers 0. A Safe of 0 is a
// horizon that has proven nothing yet: a process's first pass reads it whenever the observation
// Safe ran was not proven by its own read of the event writers (an event writer older than its
// observer was still open when that read ran, see the package documentation's "Safe horizon"
// section), however much the log holds. A pass that reads the events up to H takes one this way
// rather than read no event at all.
func (h *Horizon) SafeOrAwait(ctx context.Context) (int64, error) {
	safe, err := h.Safe(ctx)
	if err != nil {
		return 0, fmt.Errorf("read the event log's safe horizon: %w", err)
	}
	if safe > 0 {
		return safe, nil
	}
	if safe, err = h.Await(ctx); err != nil {
		return 0, fmt.Errorf("await the event log's safe horizon: %w", err)
	}
	return safe, nil
}

// Gap reports what a gap above H waits for, as the observations recorded so far leave it: none
// when every observed id is at or below H, GapUnproven when only the newest observation is
// unproven, GapHeld when an older one is too.
func (h *Horizon) Gap() Gap {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.gapLocked()
}

// gapLocked is Gap with h.mu held. The pending list keeps the newest observation whenever its A
// stands above H (thinPending never drops it), so a gap whose list holds that observation alone
// waits on nothing older.
func (h *Horizon) gapLocked() Gap {
	switch {
	case h.newest <= h.safe:
		return GapNone
	case len(h.pending) == 1 && h.pending[0].number == h.recorded:
		return GapUnproven
	}
	return GapHeld
}

// Proven returns H as already proven, running no observation: 0 before any observation has been
// proven safe, and again after a Reset. The proof that set it ran before the call, so every event
// at or below the id it returns was final before the call too. Safe and Await answer an
// observation taken during the call, so an id at or below theirs may have committed during it; a
// reader that must miss nothing committed after the call, and may be sent some of what committed
// just before it, starts at or below Proven instead.
func (h *Horizon) Proven() int64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.safe
}

// ProvenEvent returns H and its event's created_at as one coherent pair, without observing.
// Both are zero before a proof or after Reset. A reader can validate the pair against events
// while holding the log's ACCESS SHARE lock, even after a peer has repaired a shared cursor.
func (h *Horizon) ProvenEvent() (int64, time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.safe, h.safeAt
}

// HeldBack reports whether a reader that read the log up to safe, the H a Safe, Await or
// SafeOrAwait of this Horizon answered it, may have left an event unread: one that committed
// while a lower id was still open, which the reader's pages stopped below. Such a reader asks for
// another pass a gap of its own away, because the end of those open writes need not wake it: an
// event writer older than the observation holds H back until it ends, and one that ends
// unannounced, as a rollback does, wakes no pass, so the event would wait for an unrelated wake
// (the package documentation's "Cadence" section). A gap rather than at once, so a horizon held
// back costs one pass per gap rather than a loop re-reading as fast as it can. A pass that finds
// nothing new when it comes reads nothing and writes nothing.
//
// Two answers say an id stands above safe, and the reader needs both: an observation having seen
// an id above H (a Gap other than GapNone), and H now proven past safe, which is what Gap reads as
// closed once another reader of the one Horizon - the event relay, the delivery hub - proves that
// observation while this reader's pages run. Without the second, a reader whose held-back ids
// another reader proved meanwhile would ask for nothing and leave those events to the next wake.
func (h *Horizon) HeldBack(safe int64) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.gapLocked() != GapNone || h.safe > safe
}

// Mark is one observation of the event log that a reader keeps for itself: Newest, the newest id
// its snapshot saw, NewestAt, that event's created_at (zero for an empty log), and Xid, the
// transaction id the observation took after that snapshot.
type Mark struct {
	Newest   int64
	NewestAt time.Time
	Xid      uint64
}

// markSQL is one mark's statement: the newest event and its created_at, as the statement's
// snapshot sees them, and the transaction id pg_current_xact_id assigns while the statement runs,
// after that snapshot was taken.
const markSQL = `
	select coalesce(newest.id, 0), newest.created_at, pg_current_xact_id()::text
	from (select 1) one
	left join lateral (select id, created_at from public.events order by id desc limit 1) newest on true
`

// Mark takes one observation now and answers it, without recording it among the observations H is
// proven from, and without waiting on any transaction. It consumes one transaction id.
//
// A mark bounds the ids a writer can still hold open (WriterFloor): a transaction whose own id
// came after Xid drew every event id it holds after the mark's snapshot, by the writer invariant,
// and so above Newest. That holds only while the log the mark saw stands: a reset restarts the ids
// at 1, and a writer of the new log draws ids at or below Newest after the mark. NewestAt is what
// tells the two logs apart (WriterFloor).
func (h *Horizon) Mark(ctx context.Context) (Mark, error) {
	batch := &pgx.Batch{}
	batch.Queue(`begin`)
	batch.Queue(`set local synchronous_commit = off`)
	batch.Queue(markSQL)
	batch.Queue(`commit`)
	results := h.db.SendBatch(ctx, batch)
	var mark Mark
	var newestAt *time.Time
	var xidText string
	_, err := results.Exec()
	if err == nil {
		_, err = results.Exec()
	}
	if err == nil {
		err = results.QueryRow().Scan(&mark.Newest, &newestAt, &xidText)
	}
	if err == nil {
		_, err = results.Exec()
	}
	if closeErr := results.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return Mark{}, fmt.Errorf("mark the event log: %w", err)
	}
	if newestAt != nil {
		mark.NewestAt = *newestAt
	}
	if mark.Xid, err = strconv.ParseUint(xidText, 10, 64); err != nil {
		return Mark{}, fmt.Errorf("mark the event log: parse transaction id %q: %w", xidText, err)
	}
	return mark, nil
}

// oldestEventWriterSQL answers the oldest transaction id held in this database by a transaction
// that can hold an event id not yet final: a backend that holds a lock on events of a mode an
// insert takes (eventWritersSQL), or a prepared transaction of this database; null when there is
// none. It is widened to the 64-bit id marks and observations carry.
//
// An insert into events locks the table, RowExclusiveLock, before it draws the row's id from
// events_id_seq, and keeps that lock until its transaction ends, and Broker.Append takes its
// transaction id before the insert (the writer invariant). So a transaction holding an event id
// that is not yet final holds both now, and one that holds a transaction id alone (a read in a
// transaction, a write to another table, an operator's open session, a transaction in another
// database) holds no event id: any it draws later is drawn after this read's snapshot, above
// every id that snapshot sees. That is what lets an observation (take) and WriterFloor pass such a
// transaction.
//
// $1 is the highest transaction id its caller compares the answer with (as text, or null for the
// observer's own id, pg_current_xact_id_if_assigned). The read first takes the oldest transaction
// id any backend of this database holds, from pg_stat_activity's backend_xid, which every role
// can read, and any prepared transaction of this database. Every event writer holds an id at or
// above it, so when it is above $1 it answers that: every comparison the caller makes with it then
// comes out as it would with the oldest event writer's own id. Only otherwise does it read the
// event writers (eventWritersSQL), and pg_locks with them, the one part of the read whose cost
// grows with the locks held on the whole instance, and then the prepared transactions again. Each
// step reads the backends before the prepared transactions (a union all reads its branches in
// order): a transaction that prepares is listed in pg_prepared_xacts before it leaves its backend,
// since Postgres marks the prepared transaction valid before it moves the transaction's locks to
// it (pg_locks shows those with no pid, so eventWritersSQL leaves them out) and clears its
// transaction id from the backend. An event writer that prepares while a step runs is therefore
// in that step's read of the backends or in its read of the prepared transactions after it. The
// second step reads them afresh rather than reuse the first step's copy: an event writer that
// prepared after that copy was read and before pg_locks was is in neither of those two reads.
// pg_stat_activity is read fresh here: a transaction caches its first read of it, and neither
// caller reads it earlier in the transaction. A backend that has taken its transaction id has
// stored it where pg_stat_activity reads it before any later transaction id is handed out, so an
// event writer whose id is below the observer's is listed. Ids are 32-bit in every view; each is
// widened against the snapshot's xmax, which no running id is more than 2^31 from.
const oldestEventWriterSQL = `
	with next as (
		select pg_snapshot_xmax(pg_current_snapshot())::text::numeric as nx
	), prepared as (
		select transaction::text::numeric as x from pg_prepared_xacts where database = current_database()
	), holder as (
		select min(` + xidWidenedSQL + `) as oldest
		from (
			select backend_xid::text::numeric as x from pg_stat_activity
			where datid = (select oid from pg_database where datname = current_database())
				and pid <> pg_backend_pid() and backend_xid is not null
			union all
			select x from prepared
		) held, next
	), writer as (
		select min(` + xidWidenedSQL + `) as oldest
		from (
			select w.transactionid::text::numeric as x from (` + eventWritersSQL + `) w
			union all
			select transaction::text::numeric from pg_prepared_xacts where database = current_database()
		) held, next
	)
	select (case
		when holder.oldest is null
			or holder.oldest > coalesce($1::text::numeric, pg_current_xact_id_if_assigned()::text::numeric)
			then holder.oldest
		else (select oldest from writer)
	end)::text
	from holder
`

// xidWidenedSQL widens x, a 32-bit transaction id, to the 64-bit id it stands for, against nx, the
// 64-bit xmax of the statement's snapshot.
const xidWidenedSQL = `x + 4294967296 * (floor(nx / 4294967296)
		+ case
			when x - mod(nx, 4294967296) > 2147483648 then -1
			when mod(nx, 4294967296) - x > 2147483648 then 1
			else 0
		end)`

// noEventWriter is what parseOldestEventWriter answers when no event writer is open: above every
// transaction id, so "every event writer is newer than x" reads oldest > x either way.
const noEventWriter = math.MaxUint64

// parseOldestEventWriter reads oldestEventWriterSQL's answer: the oldest transaction id an event
// writer of this database holds, or noEventWriter when it answered null.
func parseOldestEventWriter(text *string) (uint64, error) {
	if text == nil {
		return noEventWriter, nil
	}
	oldest, err := strconv.ParseUint(*text, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse the oldest event writer's transaction id %q: %w", *text, err)
	}
	return oldest, nil
}

// WriterFloor answers the highest id at or below which no event can still be open, read from the
// marks given, the newest first, and from H: the Newest of the first mark older than every
// transaction that holds a write lock on events in this database now (oldestEventWriterSQL), or H
// when no mark is, so H is the floor too when no mark is given. A transaction holding an event id
// that is not yet final drew it after it took its transaction id and holds its lock on events
// until it ends. If it drew that id before a mark's snapshot, at or below the mark's Newest, it
// took its transaction id before the mark, below the mark's Xid, and holds its lock now; so once
// no such transaction is older than the mark, every id at or below the mark's Newest is final.
// ok is false when no mark qualified, so the floor is H alone.
//
// A mark counts only while the log it saw stands: the row at its Newest still carries its
// NewestAt, or it saw an empty log. A mark from before a reset of the log is passed over. So is H
// when it stands above the first mark's Newest, which only a reset the horizon has not yet
// forgotten (Reset) leaves it: the first mark is the newest, and ids only grow until a reset.
func (h *Horizon) WriterFloor(ctx context.Context, marks ...Mark) (floor int64, ok bool, err error) {
	var newestMark uint64
	for _, mark := range marks {
		newestMark = max(newestMark, mark.Xid)
	}
	var compared any
	if newestMark > 0 {
		compared = strconv.FormatUint(newestMark, 10)
	}
	var oldestText *string
	if err := h.db.QueryRow(ctx, oldestEventWriterSQL, compared).Scan(&oldestText); err != nil {
		return 0, false, fmt.Errorf("read the oldest transaction that can write the event log: %w", err)
	}
	oldest, err := parseOldestEventWriter(oldestText)
	if err != nil {
		return 0, false, fmt.Errorf("read the oldest transaction that can write the event log: %w", err)
	}
	floor = h.Proven()
	if len(marks) > 0 && floor > marks[0].Newest {
		floor = 0
	}
	for _, mark := range marks {
		if mark.Xid == 0 || oldest <= mark.Xid {
			continue
		}
		if mark.Newest > 0 {
			var stands bool
			if err := h.db.QueryRow(ctx, `select exists (select 1 from public.events where id = $1 and created_at = $2)`, mark.Newest, mark.NewestAt).Scan(&stands); err != nil {
				return 0, false, fmt.Errorf("check a mark's log against the event log: %w", err)
			}
			if !stands {
				continue
			}
		}
		return max(floor, mark.Newest), true, nil
	}
	return floor, false, nil
}

// Reset forgets every observation and H; called when a reader detects a reset event log.
func (h *Horizon) Reset() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.generation++
	h.safe, h.safeThrough, h.newest, h.recorded = 0, 0, 0, 0
	h.safeAt = time.Time{}
	h.pending = nil
	h.ended = nil
	h.persistedSafe = 0
}

// run takes flight's observation and records it, unless a Reset came between. It leaves flight as
// h.ended only when no Reset came between and its runner's cancellation did not abandon it. A
// stall warning it finds due runs on a goroutine of its own: its diagnosis query can take up to
// horizonDiagnosisTimeout, which would otherwise hold up the relay, the hub or the handler that
// ran the observation. stalled has already marked the warning logged and the diagnosis started,
// so the rate limit and the one-diagnosis-at-a-time rule both hold however long the diagnosis
// takes.
//
// An observation that failed while ctx was still live logs its error, at most once every
// warnEvery: Await retries it every 250 ms for up to horizonAwaitFailFor, and its long-lived
// callers retry after that, so without the warning readers would wait with nothing in the log to
// say why. One that failed because ctx ended is the caller's own doing, and logs nothing.
func (h *Horizon) run(ctx context.Context, flight *horizonFlight) {
	observation, oldest, err := h.take(ctx)
	h.mu.Lock()
	h.inFlight = nil
	flight.err = err
	flight.abandoned = err != nil && ctx.Err() != nil
	current := flight.generation == h.generation
	if current && !flight.abandoned {
		h.ended = flight
	}
	var stalled *horizonObservation
	var safe, toPersist int64
	var toPersistAt time.Time
	var generation uint64
	if err == nil && current {
		observation.number, observation.at = flight.number, h.now()
		h.record(observation, oldest)
		stalled, safe = h.stalled(observation.at), h.safe
		if h.persist && !h.persisting && h.safe > h.persistedSafe && observation.at.Sub(h.persistedAt) >= horizonPersistEvery {
			h.persisting, toPersist, toPersistAt, generation = true, h.safe, h.safeAt, h.generation
		}
	}
	warnFailure := false
	if err != nil && ctx.Err() == nil {
		now := h.now()
		if h.failWarnedAt.IsZero() || now.Sub(h.failWarnedAt) >= h.warnEvery {
			h.failWarnedAt, warnFailure = now, true
		}
	}
	h.mu.Unlock()
	close(flight.done)
	if warnFailure {
		h.log().Warn("dispatch: event horizon observation failed; live event readers cannot advance until one succeeds",
			"error", err)
	}
	if stalled != nil {
		go h.warnStall(*stalled, observation.at.Sub(stalled.at), safe)
	}
	if toPersist > 0 {
		h.writePersisted(toPersist, toPersistAt, generation)
	}
}

// writePersisted writes safe to event_horizon (persistHorizonSQL) with safeAt, the created_at of
// its event as observed, on the observer's goroutine after the observation's waiters have their
// answer. It writes nothing once a Reset has moved the generation past the one safe was proven in,
// checked under h.mu just before the write, and the statement itself writes nothing once the event
// at safe is another log's, which covers a reset of the log after that check. A try, successful or
// not, is the last one for horizonPersistEvery. A failed write is logged at most once every
// warnEvery and leaves the row as it was: a later process then reads the log above an older value.
func (h *Horizon) writePersisted(safe int64, safeAt time.Time, generation uint64) {
	h.mu.Lock()
	if generation != h.generation {
		h.persisting = false
		h.mu.Unlock()
		return
	}
	h.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), horizonPersistTimeout)
	defer cancel()
	batch := &pgx.Batch{}
	batch.Queue(persistHorizonSQL, safe, safeAt)
	results := h.db.SendBatch(ctx, batch)
	_, err := results.Exec()
	if closeErr := results.Close(); err == nil {
		err = closeErr
	}
	h.mu.Lock()
	now := h.now()
	h.persisting, h.persistedAt = false, now
	warn := false
	if err == nil && generation == h.generation {
		h.persistedSafe = safe
	} else if err != nil && (h.persistWarnedAt.IsZero() || now.Sub(h.persistWarnedAt) >= h.warnEvery) {
		h.persistWarnedAt, warn = now, true
	}
	h.mu.Unlock()
	if warn {
		h.log().Warn("dispatch: could not persist the event horizon; a process that starts later may read more of the event log", "error", err)
	}
}

// take runs one observation: A with its event's created_at and X, the observer's own transaction
// id (markSQL), then, after A's snapshot and in the same transaction, the oldest transaction id an
// event writer of this database holds (oldestEventWriterSQL, noEventWriter for none), which it
// answers beside the observation; and whether that read proved A itself, which it did when it
// found no event writer below X (see the package documentation's "Safe horizon" section).
// synchronous_commit is off for it alone, since the observer writes nothing a crash could lose,
// and its commit need not wait for a WAL flush to end its transaction id.
func (h *Horizon) take(ctx context.Context) (horizonObservation, uint64, error) {
	batch := &pgx.Batch{}
	batch.Queue(`begin`)
	batch.Queue(`set local synchronous_commit = off`)
	batch.Queue(markSQL)
	batch.Queue(oldestEventWriterSQL, nil)
	batch.Queue(`commit`)
	results := h.db.SendBatch(ctx, batch)
	var newest int64
	var newestAt *time.Time
	var xidText string
	var oldestText *string
	_, err := results.Exec()
	if err == nil {
		_, err = results.Exec()
	}
	if err == nil {
		err = results.QueryRow().Scan(&newest, &newestAt, &xidText)
	}
	if err == nil {
		err = results.QueryRow().Scan(&oldestText)
	}
	if err == nil {
		_, err = results.Exec()
	}
	if closeErr := results.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return horizonObservation{}, 0, fmt.Errorf("observe event horizon: %w", err)
	}
	xid, err := strconv.ParseUint(xidText, 10, 64)
	if err != nil {
		return horizonObservation{}, 0, fmt.Errorf("observe event horizon: parse transaction id %q: %w", xidText, err)
	}
	oldest, err := parseOldestEventWriter(oldestText)
	if err != nil {
		return horizonObservation{}, 0, fmt.Errorf("observe event horizon: %w", err)
	}
	observation := horizonObservation{newest: newest, xid: xid, selfProven: oldest > xid}
	if newestAt != nil {
		observation.newestAt = *newestAt
	}
	return observation, oldest, nil
}

// record checks every pending observation against oldest, the oldest transaction id an event
// writer held when the new observation read them (noEventWriter for none): one whose observer's
// X is below it is proven, since every event writer older than that observer had ended. It raises
// H to the A of each it proves, and to the new one's A when its own read proved it, and keeps the
// new observation if its A still stands above H. h.mu is held.
//
// An observation its own read proved also proves every pending one: a pending observation's X is
// below this one's, which was assigned later, and the read found no event writer below this
// one's own X, so the check above passes for each of them too.
func (h *Horizon) record(observation horizonObservation, oldest uint64) {
	for _, pending := range h.pending {
		if oldest > pending.xid && pending.newest > h.safe {
			h.safe, h.safeAt = pending.newest, pending.newestAt
		}
	}
	kept := h.pending[:0]
	for _, pending := range h.pending {
		if oldest > pending.xid || pending.newest <= h.safe {
			h.safeThrough = max(h.safeThrough, pending.number)
			continue
		}
		kept = append(kept, pending)
	}
	h.pending = kept
	h.newest, h.recorded = max(h.newest, observation.newest), observation.number
	if observation.selfProven && observation.newest > h.safe {
		h.safe, h.safeAt = observation.newest, observation.newestAt
	}
	if observation.newest <= h.safe {
		h.safeThrough = max(h.safeThrough, observation.number)
		return
	}
	if len(h.pending) >= horizonPendingLimit {
		h.thinPending()
	}
	h.pending = append(h.pending, observation)
}

// thinPending makes room in the full pending list. Any later observation can prove any earlier
// one, so dropping one costs only latency: when a snapshot proves a dropped observation, H stops
// at the A of the kept one before it. The kept observations are therefore spread evenly in time,
// not by position. Walking from the oldest, which it keeps (the stall warning reports its age),
// it keeps an observation only when the next one was recorded more than step after the last one
// kept, and it always keeps the newest. step is four times the list's span per slot,
// 4·span/horizonPendingLimit, rounded up to at least a nanosecond.
//
// Two observations it keeps next to each other were then recorded at most step apart, unless
// they were next to each other already. So any two neighbours in the list are at most the
// largest step any thinning used, or the time between two observations, apart, and each step is
// at most 4/horizonPendingLimit of the oldest observation's wait, the length of the open
// transactions holding H back. Of any three observations it keeps in a row, the third was
// recorded more than step after the first, so at most 2·span/step + 2, about half the limit,
// survive, and the newest observation always gets a slot. h.mu is held.
func (h *Horizon) thinPending() {
	last := len(h.pending) - 1
	span := h.pending[last].at.Sub(h.pending[0].at)
	step := max((4*span+horizonPendingLimit-1)/horizonPendingLimit, 1)
	kept := h.pending[:1]
	for i := 1; i < last; i++ {
		if h.pending[i+1].at.Sub(kept[len(kept)-1].at) > step {
			kept = append(kept, h.pending[i])
		}
	}
	h.pending = append(kept, h.pending[last])
}

// stalled returns the oldest pending observation when it has waited stallAfter, no warning has
// been logged within warnEvery and no diagnosis is in flight, and marks the warning logged and
// the diagnosis started. h.mu is held.
func (h *Horizon) stalled(now time.Time) *horizonObservation {
	if len(h.pending) == 0 || now.Sub(h.pending[0].at) < h.stallAfter {
		return nil
	}
	if h.diagnosing {
		return nil
	}
	if !h.warnedAt.IsZero() && now.Sub(h.warnedAt) < h.warnEvery {
		return nil
	}
	h.warnedAt, h.diagnosing = now, true
	oldest := h.pending[0]
	return &oldest
}

// warnStall logs that oldest has waited pendingFor to be proven safe, naming the oldest event
// writer of this database (StallHolderSQL). It runs on a goroutine of its own (see run), and the
// diagnosis runs on a context of its own under a short deadline, never one derived from the
// caller's: that one carries the caller's store hold mark (store.WithTransactionTracking,
// store.ForConcurrentRead), with which a Horizon on the shared pool (the fallback when the
// horizon pool cannot open) would have the diagnosis's QueryRow refused as a nested acquire. A
// failed diagnosis is logged in the warning, never returned.
func (h *Horizon) warnStall(oldest horizonObservation, pendingFor time.Duration, safe int64) {
	// The clear is deferred so that it happens however this function ends, and under h.mu
	// because stalled reads the flag: a path that left diagnosing set would have stalled
	// return nil for ever and silence the stall warning for the rest of the process's life.
	defer func() {
		h.mu.Lock()
		h.diagnosing = false
		h.mu.Unlock()
	}()
	attrs := []any{
		"pending_for", pendingFor, "observed_id", oldest.newest, "safe_horizon", safe,
		"observer_xid", oldest.xid,
	}
	diagnosis, cancel := context.WithTimeout(context.Background(), horizonDiagnosisTimeout)
	defer cancel()
	var kind, state, application, database, query string
	var pid int32
	var started *time.Time
	err := h.db.QueryRow(diagnosis, StallHolderSQL).
		Scan(&kind, &pid, &started, &state, &application, &database, &query)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		attrs = append(attrs, "holder", "none open now")
	case err != nil:
		attrs = append(attrs, "diagnosis_error", err)
	default:
		attrs = append(attrs, "holder", kind, "pid", pid)
		if started != nil {
			attrs = append(attrs, "xact_start", *started)
		}
		attrs = append(attrs, "state", state, "application_name", application, "database", database, "query", query)
	}
	h.log().Warn(StallWarning, attrs...)
}

// log is the warnings' sink: logger, or slog.Default at the time of the warning when it is nil.
func (h *Horizon) log() *slog.Logger {
	if h.logger == nil {
		return slog.Default()
	}
	return h.logger
}
