package duty

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sjawhar/envoy/internal/clock"
)

// Leases is the slice of a connection pool a lease needs, named here so this package depends on no
// store: *pgxpool.Pool satisfies it, and the one the server passes is store.Pool.Leases, a pool of
// its own so a pass that runs for minutes holds none of the shared pool's connections.
type Leases interface {
	// Acquire takes one connection the caller holds until it releases it: where a leased pass
	// keeps its advisory lock, which Postgres scopes to the session that took it.
	Acquire(ctx context.Context) (*pgxpool.Conn, error)
}

// trackedLeases is implemented by the serving store's lease pool. It may detach a session
// while the callback runs, when the callback has no access to the connection with its lock.
type trackedLeases interface {
	StartLeasePass(context.Context, *pgxpool.Conn) bool
	FinishLeasePass(*pgxpool.Conn) *pgx.Conn
}

// leaseNamespace is the first key of every loop lease ("LOOP"), and the reason a lease is taken in
// the two-key form at all: Postgres keeps the two-key space apart from the single-key one, which
// internal/dispatch/docs already fills - a document's room, a project's rank allocation, an agent's
// artifacts and the migration runner are each a single key (the enumeration in docs/copied_asks.go,
// at lockProjectCopies) - so a lease can never collide with one of those, whatever its name hashes
// to. Within the two-key space the other namespaces are the copy locks'
// (docs.copiedAsksLockNamespace, "COPY"), the owner locks' (store.OwnerLockNamespace, "OWNR"),
// the owner lock gate's (store.OwnerLockGateNamespace, "OWNG"), the test hooks' (the api
// package's testHookLockNamespace, "HOOK", taken only under
// DISPATCH_TEST_HOOKS), a person's marks' (the api package's personMarksLockNamespace, "MARK"),
// a conditional edit's admission's
// (docs.conditionalEditQueueLockNamespace), the issue dependencies' (api's
// lockProjectIssueDependencies), the deployment's own issue dependencies' (api's
// lockDeploymentIssueDependencies) and the boot's repository rename pass's
// (store.repoRenameLockNamespace, "RNAM"), each a first key of its own, so a lease's second key,
// its name's hashtext, separates the leases from each other and from nothing else.
const leaseNamespace int32 = 0x4C4F4F50

// takeLease tries for a lease without queueing behind its holder, and freeLease gives it back. Both
// are session-level - not the pg_advisory_xact_lock the copy locks take - because a pass holds its
// lease outside any transaction; see Exclusive.
const (
	takeLease = `select pg_try_advisory_lock($1, hashtext($2))`
	freeLease = `select pg_advisory_unlock($1, hashtext($2))`
)

// LeaseReader is what LeaseHeld reads through: the shared pool, or a transaction its caller
// already holds. It is named here, as Leases is and for the same reason, so this package depends
// on no store; *store.Pool satisfies it.
type LeaseReader interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// leaseHeld answers whether any session of this database holds the lease named $1, this process's
// own session included. A lease is a session-level two-key advisory lock (takeLease), and
// Postgres shows the two keys of such a lock as classid and objid with objsubid 2, where a
// single-key lock's one key spans both and reads objsubid 1. hashtext answers an int4, which can
// be negative, while objid is an oid: the cast is the same reinterpretation Postgres makes of the
// key itself, so a name whose hash is negative is found rather than missed.
//
// pg_locks holds every lock of every database of the server, so the read is kept to this
// database's own, as every other advisory-lock read of this repository is: an advisory lock is
// taken within one database, and two deployments on one server -- a test's database beside the
// one the tests of another package run on -- would otherwise each read the other's lease as its
// own.
const leaseHeld = `
	select exists (
		select 1 from pg_locks
		where locktype = 'advisory' and granted and objsubid = 2
		  and database = (select oid from pg_database where datname = current_database())
		  and classid = $1::oid and objid = hashtext($2)::oid)`

// LeaseHeld reports whether some session of the database holds name's lease right now. It is the
// read a diagnostic makes of a loop that holds its lease for as long as its pass runs: the CI
// reconcile's record of its passes reads a row with no end time as a pass still running only
// while this answers true, among other things (cireconcile.RecentPasses).
//
// It is a snapshot and never a guard. The lease can be taken or given back the moment after the
// read, and nothing here reserves it: a caller that needs the lease takes it with Exclusive,
// which is the only way two processes are kept out of one pass.
func LeaseHeld(ctx context.Context, db LeaseReader, name string) (bool, error) {
	var held bool
	if err := db.QueryRow(ctx, leaseHeld, leaseNamespace, name).Scan(&held); err != nil {
		return false, fmt.Errorf("read whether the lease %s is held: %w", name, err)
	}
	return held, nil
}

// readPeriod answers whether a pass has already served the period the tick about to run was due
// in, given that period's aligned start, its boundary (periodBoundary). recordPass stores that
// boundary, with the period it was computed from, in the lease's row for that period once the
// pass has run (migration 0115).
//
// Boundaries rather than a window measured back from now, because a loop whose period is its
// ticker's interval skipped about a third of its ticks under one: the ticker fires every
// interval, the row is stamped a few milliseconds later when the lease is taken, and
// "began_at > now() - period" then reduces to a comparison of this tick's lease-acquire delay
// against the previous tick's, which is a coin toss (measured on a lone process against real
// Postgres: ran 7 skipped 3, ran 6 skipped 4, ran 6 skipped 4 over ten one-second ticks).
//
// The boundary is the one the tick was due in - floor(due / period) * period, from the Unix epoch,
// the value its ticker delivered (RunLeased) or its timer delivered (RunJittered,
// RunLeasedAfterEachPass) - and nothing measured after that moment enters it. A boundary read at
// the moment the gate runs carries every delay before it in: a tick due just before a boundary
// whose lease took longer than the time left lands in the next period, and the next tick, on time
// one period later, finds that period served and is refused - a lone loop losing a period
// (measured: ran 9 skipped 1 over ten one-second ticks). The database's now() less a duration
// measured before the query has the same fault, narrowed to whatever stalls between the measure
// and the database reading its clock (a descheduled or paused process, a slow socket write): a
// tick due within that stall of a boundary lands in the next period
// (TestExclusiveCountsATickStalledAfterItsMeasureInThePeriodItWasDueIn). Taken from due alone, a
// lone loop's ticks at least one period apart are always in different periods, whatever any
// tick's delay, and no tolerance constant has to be chosen to make that true.
//
// The period is stored and compared beside the boundary because a boundary means nothing on
// another period's scale, and each period a lease runs at keeps a row of its own, keyed
// <name>/<period_ns> (passKey). Many processes of two builds serve one database during a release,
// and a loop's period can differ between the two builds. With one row per lease, each build's pass
// overwrote the other's, so every tick after a pass at the other period ran. With one row per
// period, the processes at one period make one pass per period between them, whatever the
// processes at another period do. A two-second boundary lies at or after the current five-minute
// one for all but the first two seconds of every five-minute bucket, so a comparison that ignored
// the scale would refuse a five-minute tick after a two-second record about 149 times in 150
// (measured; and under the bucket-number form this replaces, which was scale-dependent in the same
// way, it refused every later tick for ever). A lease's period changes when a release changes its
// loop's interval, or the period it hands for that interval, and runs beside the release before it
// during a roll. A record made at another period therefore serves nothing, so a change of period
// costs at most one pass. That is the direction to err in - the other direction is a loop that
// stops.
//
// The previous build keeps one row per lease, keyed by the name alone, and reads and writes only
// that row. A process counts that row as serving its tick when the row's period is its own. It
// writes that row, beside its own, only when the row is absent or carries its own period. So the
// processes of two builds at one period make one pass per period between them, as one build does.
// And no process overwrites the previous build's record of another period, which would make the
// previous build run on every tick after it.
//
// The boundary is on this process's clock, the clock the tick's own timer runs on, so two
// processes judge the same period by their hosts' clocks, which NTP keeps within milliseconds of
// each other. While both run, every period gets its pass, and an offset between the clocks costs
// at most one extra pass, when the process behind made the last pass and the next tick of the one
// ahead lands in a later period by its own clock (measured: one process 300 ms behind ticking at
// x.1 s, the other at x.2 s, a one-second period - six passes over five periods, both at 20.1 s
// and 20.2 s, then only the second). What an offset can cost is a skipped pass once the process
// ahead stops: its last record names the period its own clock was in, which can be the whole of
// the other's next period, so with a chance of about offset/period that period's tick is refused
// and two passes stand up to two periods apart, once (measured against Postgres: one process
// 300 ms ahead ticking at x.7 s, the other at x.9 s, a one-second period - the first's last pass
// at 19.7 s recorded period 20, and the other's tick at 20.9 s was refused). A clock stepped back
// by X skips at most ceil(X / period) ticks. The database's clock, read at the gate, would hold
// the clocks equal but let the gate's own delay decide the period, which costs a lone loop a
// period on any host. The boundary crosses as a timestamp and the period as the whole number of
// nanoseconds a Go duration is, stored and compared as that integer: a scale equality decided by a
// float's rounding would be the scale defect above in a new coat.
//
// readPeriod takes the period's row key ($1), the period ($2), the tick's boundary ($3) and the
// lease's name ($4), the key of the previous build's row. recordPass takes the period's row key
// ($1), the boundary ($2), the period ($3) and the lease's name ($4). It writes both rows in one
// statement.
const (
	readPeriod = `select exists (
			select 1 from duty_passes
			where lease in ($1, $4) and period_ns = $2 and boundary >= $3)`
	recordPass = `with own as (
			insert into duty_passes (lease, boundary, period_ns) values ($1, $2, $3)
			on conflict (lease) do update set boundary = excluded.boundary)
		insert into duty_passes (lease, boundary, period_ns) values ($4, $2, $3)
		on conflict (lease) do update set boundary = excluded.boundary
			where duty_passes.period_ns = excluded.period_ns`
)

// passKey is the duty_passes row that records name's passes at period: <name>/<period_ns>. No
// lease name holds a slash, so a period's key is never another lease's name.
func passKey(name string, period time.Duration) string {
	return name + "/" + strconv.FormatInt(period.Nanoseconds(), 10)
}

// periodBoundary is the aligned start of the period due falls in, floor(due / period) * period
// counted from the Unix epoch: the alignment the database's floor(epoch / period) * period gave
// before (a period of a day starts at UTC midnight), so a process of either release reads the
// other's record on the same scale.
func periodBoundary(due time.Time, period time.Duration) time.Time {
	ns, p := due.UnixNano(), period.Nanoseconds()
	start := ns - ns%p
	if ns%p < 0 {
		start -= p
	}
	return time.Unix(0, start)
}

// leaseCallTimeout bounds every statement Exclusive sends on the lease's own connection: the take,
// the period read, the record of the pass, the unlock that gives the lease back, and the close of a
// connection whose unlock failed. None runs on the pass's context. pgx ends a connection when the
// context of its statement in flight is cancelled, and a lease connection ended that way cannot run
// the unlock: the lease goes only when Postgres ends that session. Exclusive reads the pass's
// context after the take and after the period read instead, and starts no pass when either check
// finds it ended.
//
// A context that cannot be cancelled must still have a deadline. On a half-open connection, one
// whose network path has gone away without an RST, a send draws neither an answer nor an error, so
// an unbounded call waits for ever: it wedges the goroutine of the loop that called Exclusive,
// which makes these calls on its own stack, and the Hijack and Close that exist precisely to
// destroy a connection that may still hold the session lease never run, leaving the lease with a
// session this process can no longer reach.
//
// Five seconds is each call's whole budget, a wait behind another session's lock included. On a
// connection that works, the take and the unlock answer at once, since they touch Postgres's
// in-memory lock table and no relation; the period read reads and the record writes the lease's
// rows of duty_passes by their primary key (lease, migration 0115), at most two apiece and the
// record's two in one statement, and wait only behind a lock another session holds on them; and
// the close is a Terminate message and a socket close. It is the same five seconds
// pglisten.DefaultPingTimeout gives the keepalive ping and the close of a connection that listener
// gives up on (internal/pglisten/listener.go), chosen there against this same half-open
// connection. A call that reaches the bound fails, and a lock whose unlock fails is given back by
// closing its connection (FreeSessionLock, which gives every session lock's unlock this bound).
const leaseCallTimeout = 5 * time.Second

// LeaseCall is the context of one statement on a session lock's own connection: a lease's, any
// lock FreeSessionLock gives back, the unlock of the migration key the store's runner sends on a
// concurrent build's connection before it closes it (internal/dispatch/store, freeKeyThenClose),
// and the rollback a room's batch of browser updates sends on its lock's connection before its
// unlock (internal/dispatch/docs, appendRoomTx), which must be bounded for the same reason the
// unlock is (leaseCallTimeout). Three statements outside that set also use it to run detached and
// bounded by leaseCallTimeout: a CI reconcile pass's start write
// (internal/dispatch/cireconcile, beginPass), and its end write and the prune of old rows that
// follows it on the same context (endPass). None may run on the pass's context, which a shutdown
// cancels. Its timeout runs on clock.Real().
func LeaseCall() (context.Context, context.CancelFunc) {
	return LeaseCallOn(clock.Real())
}

// LeaseCallOn is LeaseCall with its timeout on c, independent of the pass's context.
// A nil c means clock.Real().
func LeaseCallOn(c clock.Clock) (context.Context, context.CancelFunc) {
	return orReal(c).WithTimeout(context.Background(), leaseCallTimeout)
}

// ExclusiveFunc is Exclusive's signature. A loop that gates its passes on a lease takes one of
// these and is handed Exclusive itself (RunLeased, RunWoken, the webhook redelivery sweep's
// Run), and a test of that loop's schedule hands it a lease of its own making instead: the
// schedule is then a loop, a fake clock and nothing else, which is what lets it run inside a
// synctest bubble, where a Postgres connection may not go (a bubbled goroutine blocked on a
// socket never blocks durably, so the clock never advances past the statement it waits on).
type ExclusiveFunc func(ctx context.Context, logger *slog.Logger, leases Leases, name string, due time.Time, period time.Duration, pass func(context.Context)) bool

// Exclusive runs pass exactly when this process takes the lease named name and that loop's period
// is not already served, and reports whether it ran. It is the once-per-period guard a periodic
// maintenance loop needs once two envoy-dispatch processes serve one database: each process fires
// a pass of its own on a timer of its own, and the two timers are out of phase - each draws its
// phase at boot (RunJittered), and a rolling update starts the second process minutes after the
// first - so their passes almost never overlap and a guard that only excluded concurrent passes
// would let every process run the whole pass every period.
//
// period is the span one pass serves, and due is the moment this tick was scheduled for - the
// value its ticker delivered (RunLeased) or its timer delivered (RunJittered,
// RunLeasedAfterEachPass), not the moment the pass got round to running. A loop hands a period no
// longer than the least time it leaves between two of its due times, so that its own previous pass
// never refuses its tick: RunLeased's ticks are its interval apart, and it hands the interval;
// RunLeasedAfterEachPass hands the wait before the tick; and a RunJittered loop's due times are
// more than LeasePeriod(interval) apart, so it hands that, and not the interval its waits are
// drawn under.
// The tick is placed in the period-aligned bucket due falls in, and that bucket is compared
// against the database's record of the bucket this lease's last pass at that period served
// (duty_passes, migration 0115; readPeriod). A period of zero or less is no period at all -
// mutual exclusion and nothing else - which is what a delivery intake's take-over of its durable
// wants (delivery.consumerLease): it is not a periodic loop but a step a process makes only while
// it holds the durable's Hold and the durable does not deliver to it yet. Such a pass reads and
// records nothing, and due is not read.
//
// The lease is a session-level two-key advisory lock, leaseNamespace and the name's hashtext, taken
// on a connection of its own with pg_try_advisory_lock: a lease the database reports held elsewhere
// is a skip and not a queue, because the other process is running that very pass and waiting for it
// would only run the same work again, late. The lease's own statements run under LeaseCall, never
// ctx, so a shutdown ends no statement on that connection. A shutdown that Exclusive sees after the
// take or after the period read starts no pass; one that comes later is the pass's own to see. The
// pass is called on ctx, and the lease is given back when it returns, however it returns.
//
// Everything the period decides happens under the lease: the record is read after the lease is
// taken and written before it is given back, so the two processes' passes are ordered by the one
// thing both wait on. A pass skipped because the period is already served reports itself with the
// same line as one skipped because the lease was held - both are this tick doing no work another
// pass has not already done. Nothing here is leadership: no process holds the loop, and a process
// that dies mid-pass costs that loop one period rather than a hand-over.
//
// It opens no transaction. A pass runs for as long as its work takes, and the pre-deploy census
// refuses a session holding a lock on a table a pending migration touches whose transaction has
// been open a minute (cmd/dispatch/README.md, "Pre-deploy census"), so a pass that held its lease
// inside a transaction would fail a deploy taken while it ran.
//
// Because the lock belongs to the session, Postgres drops it when that session's backend exits: a
// process killed in the middle of a pass - a task replaced by a deploy, an out-of-memory kill -
// leaves no lease behind, and the surviving process takes it on its next tick. A lease row in a
// table would instead have to be waited out.
//
// Every line it writes - a skip, a pass that ran or was cut short, a failure to take, read, record
// or give back the lease - goes to logger. A nil logger is the default logger as it is when the
// line is written.
//
// The bound of each lease statement (LeaseCall) runs on the wall clock, clock.Real().
func Exclusive(ctx context.Context, logger *slog.Logger, leases Leases, name string, due time.Time, period time.Duration, pass func(context.Context)) bool {
	return exclusiveOn(ctx, clock.Real(), logger, leases, name, due, period, pass)
}

// exclusiveOn is Exclusive with the bound of each lease statement - the take, the period read,
// the record and the free - on c (LeaseCallOn, FreeSessionLockOn), so a test can hold those
// bounds still on a clocktest.Fake while it holds a lock the statements wait on.
func exclusiveOn(ctx context.Context, c clock.Clock, logger *slog.Logger, leases Leases, name string, due time.Time, period time.Duration, pass func(context.Context)) bool {
	conn, err := leases.Acquire(ctx)
	if err != nil {
		reportFailure(logger, name, "dispatch duty: take the lease", err)
		return false
	}
	var held bool
	takeCtx, cancelTake := LeaseCallOn(c)
	err = conn.QueryRow(takeCtx, takeLease, leaseNamespace, name).Scan(&held)
	cancelTake()
	if err != nil {
		conn.Release()
		reportFailure(logger, name, "dispatch duty: take the lease", err)
		return false
	}
	if !held {
		conn.Release()
		logTo(logger).Info("dispatch duty: leased pass skipped", "lease", name)
		return false
	}
	// Panic still gives the lease back. A detached session stays locked until the callback
	// has returned or unwound; it then closes without touching the former pooled connection.
	var detached *pgx.Conn
	defer func() {
		if detached == nil {
			freeLeaseOn(c, logger, conn, name)
			return
		}
		closeCtx, cancel := LeaseCallOn(c)
		defer cancel()
		if err := detached.Close(closeCtx); err != nil {
			reportFailure(logger, name, "dispatch duty: close the detached lease session", err)
		}
	}()
	// Shutdown came while the lease was being taken: the period read would only delay giving the
	// lease back.
	if ctx.Err() != nil {
		return false
	}
	readCtx, cancelRead := LeaseCallOn(c)
	boundary, served, err := periodServed(readCtx, conn, name, due, period)
	cancelRead()
	if err != nil {
		// The record could not be read, so whether this period is served is unknown. The pass
		// does not run: a tick that runs on no answer is the duplicate work the record is here
		// to stop, and the next tick is one period away at most.
		reportFailure(logger, name, "dispatch duty: read the loop's last pass", err)
		return false
	}
	if ctx.Err() != nil {
		return false
	}
	if served {
		// The line a lease held elsewhere writes too, and for the same reason: this tick would be
		// the pass some process has already made of this period, and the loops' tests count one
		// skip either way. It carries the period as well, which the skip above cannot: that one
		// has no lease and so no boundary read. Those tests only count these lines and read
		// neither the period nor the due off them (countLease, cmd/dispatch/multiprocess_test.go);
		// the period is on the line for a person reading two processes' logs, who can then tell a
		// skip of this period from a skip of the next.
		//
		// It carries the tick's own due beside the period, which the period alone cannot give:
		// the period is periodBoundary of this very due, so it already tells a tick of one
		// period from a tick of the next, but it says nothing about where inside that period
		// the tick fell. Two processes ticking minutes apart inside one period write the same
		// period, and the stagger between them is what a person comparing two processes' logs
		// needs. The test over this attribute, TestTheLinesAboutATickNameItsDueAndItsPeriod
		// (exclusive_test.go), holds its format rather than that need. Neither line is
		// written at the moment its tick was due - this one after the lease and the period
		// read, the line below after the whole pass - so the moment the line carries is not
		// that stagger either (INFRA-1492).
		logTo(logger).Info("dispatch duty: leased pass skipped", "lease", name, tickDue(due, boundary), servedPeriod(boundary))
		return false
	}
	if tracked, ok := leases.(trackedLeases); ok && ctx.Done() != nil {
		if !tracked.StartLeasePass(ctx, conn) {
			return false
		}
		func() {
			defer func() { detached = tracked.FinishLeasePass(conn) }()
			pass(ctx)
		}()
	} else {
		pass(ctx)
	}
	if detached != nil || ctx.Err() != nil {
		// Shutdown cut this pass short, so what it did is a part of a pass and not one: the
		// period is left unserved deliberately, and whichever process is up at the next tick
		// makes the pass. A record here would be a period served by work that did not finish -
		// for the webhook sweep, a window of failed deliveries nobody lists; for the document
		// compaction sweep, an hour of documents no process's queue compacts - and a rolling
		// update, which sends SIGTERM, is how that would ordinarily happen rather than rarely.
		// The line says so, so the tick that looks like a skip is findable afterwards.
		//
		// A pass that finished microseconds before the cancellation arrived is read as cut short
		// too, and costs one early pass next period. That is the safe direction of the two and
		// is deliberately not tightened: the reverse error is the silent gap above.
		logTo(logger).Info("dispatch duty: leased pass cut short by shutdown; its period is left unserved", "lease", name)
		return false
	}
	recordPassOn(c, logger, conn, name, boundary, period)
	// The boundary is the period this pass served. A row whose own run time passes its period
	// leaves the next honest pass in the next period, so a reader counting passes over a whole
	// run cannot tell two passes of one period - which the lease forbids - from one pass each of
	// two periods, which it allows; the period here is what tells them apart
	// (requireLeasedOncePerPeriod, cmd/dispatch/multiprocess_test.go). The tick's own due is
	// beside it for where inside that period the tick fell, which the period cannot say: two
	// processes ticking minutes apart inside one period write the same period, and the stagger
	// between them is what a person comparing two processes' logs needs. The test over this
	// attribute, TestTheLinesAboutATickNameItsDueAndItsPeriod (exclusive_test.go), holds its
	// format rather than that need. This line is written when the pass ends rather than when
	// the tick was due, so its own moment does not say that stagger either (INFRA-1492).
	logTo(logger).Info("dispatch duty: leased pass ran", "lease", name, tickDue(due, boundary), servedPeriod(boundary))
	return true
}

// logTo is the logger a line of this package is written to: logger, or the default logger as it
// is now when logger is nil, so a caller that hands no logger writes exactly where slog.Info would.
// It answers the logger rather than writing the line itself, so each line still names its own
// call site as its source.
func logTo(logger *slog.Logger) *slog.Logger {
	if logger == nil {
		return slog.Default()
	}
	return logger
}

// servedPeriod is the log attribute naming the period a pass served or skipped, and nothing at
// all for a loop that has no period (periodServed answers the zero time for one): a loop called
// with a period of zero serves no period, and a line reading period=0001-01-01T00:00:00Z would
// say it served the zero instant. The zero Attr is the one every handler drops (log/slog,
// Handler).
func servedPeriod(boundary time.Time) slog.Attr {
	if boundary.IsZero() {
		return slog.Attr{}
	}
	return slog.String("period", boundary.UTC().Format(time.RFC3339Nano))
}

// tickDue is the log attribute naming the moment a tick was due, and nothing at all for a pass
// with no period, which is also a pass with no due: Exclusive's periodless callers pass the zero
// time for it (duty.WokenLoop.attempt, delivery's consumer bind), so a line would read
// due=0001-01-01T00:00:00Z and say the tick was due at the zero instant. It is judged by the
// same boundary servedPeriod is, so the two attributes are always written together or not at
// all, and formatted as that one is, so a reader compares them without converting a zone.
func tickDue(due time.Time, boundary time.Time) slog.Attr {
	if boundary.IsZero() {
		return slog.Attr{}
	}
	return slog.String("due", due.UTC().Format(time.RFC3339Nano))
}

// periodServed answers the aligned start of the period this tick was due in (periodBoundary of
// due) and whether a pass has already served that period, whichever process ran it. A period of
// zero or less has no period to serve and reads nothing.
//
// Both sides of the comparison are boundaries, never an instant, and the tick's boundary is its
// due time's alone: any moment read later - the query's, or the query's less a duration measured
// before it - lets a delay decide the period (readPeriod). And a stored boundary counts only
// against a tick of the same period, since a boundary carries no record of the scale that produced
// it: the period's own row, or the previous build's row when it carries this period (readPeriod).
func periodServed(ctx context.Context, conn *pgxpool.Conn, name string, due time.Time, period time.Duration) (boundary time.Time, served bool, err error) {
	if period <= 0 {
		return time.Time{}, false, nil
	}
	boundary = periodBoundary(due, period)
	err = conn.QueryRow(ctx, readPeriod, passKey(name, period), period.Nanoseconds(), boundary, name).Scan(&served)
	return boundary, served, err
}

// PeriodServed reports whether a pass of the lease name has served the period of period that due
// falls in, whichever process ran it: the record Exclusive reads before a pass and writes after
// one (readPeriod). It is the evidence a loop whose Exclusive answered false reads to tell a period
// another process served from a lease another process holds for other work under the same name,
// which serves no period. A period of zero or less is never served. The read ends with ctx or at
// leaseCallTimeout, the bound of Exclusive's own read of the record: a woken loop's context has no
// deadline, and a read with none waits on a half-open connection until TCP gives up.
func PeriodServed(ctx context.Context, db LeaseReader, name string, due time.Time, period time.Duration) (bool, error) {
	if period <= 0 {
		return false, nil
	}
	ctx, cancel := context.WithTimeout(ctx, leaseCallTimeout)
	defer cancel()
	var served bool
	err := db.QueryRow(ctx, readPeriod, passKey(name, period), period.Nanoseconds(), periodBoundary(due, period), name).Scan(&served)
	return served, err
}

// recordPassOn records that this pass served its period, as the boundary the gate judged and the
// period that produced it, in the period's own row and in the previous build's row when that row
// is absent or carries this period (readPeriod).
//
// It runs on the lease's own connection and before the lease is given back, on a context of its
// own because the pass's own may already be cancelled - a context that is cancelled is also the
// one case this is never called in, since a pass shutdown cut short serves no period (Exclusive).
// This comment said the opposite until INFRA-66's second round: that a pass cut short by shutdown
// still ran and still served its period, which was the behaviour and was wrong both times it was
// written. A record that never lands only costs one early pass, which is why its failure is
// logged and not returned - and why it runs under LeaseCallOn, bounded as well as detached,
// since an upsert that never answers costs this loop its goroutine and the lease behind it rather
// than one record. A pass with no period records nothing. Its failure goes to logger (logTo).
func recordPassOn(c clock.Clock, logger *slog.Logger, conn *pgxpool.Conn, name string, boundary time.Time, period time.Duration) {
	if period <= 0 {
		return
	}
	ctx, cancel := LeaseCallOn(c)
	defer cancel()
	if _, err := conn.Exec(ctx, recordPass, passKey(name, period), boundary, period.Nanoseconds(), name); err != nil {
		logTo(logger).Error("dispatch duty: record the pass", "lease", name, "error", err)
	}
}

// reportFailure logs to logger (logTo) a lease this process could not take, or a record it could
// not read - no connection, or a statement that failed. A cancelled context is the process
// shutting down rather than a fault, and says nothing: every loop ends that way.
//
// context.Canceled is the only error silenced here, and context.DeadlineExceeded is deliberately
// not kept beside it: a call that got no answer inside a bound is the fault worth seeing, not a
// shutdown. errors.Is already keeps the two apart - a context that reaches its deadline wraps
// DeadlineExceeded and never Canceled - so the check below logs a deadline rather than swallowing
// it, and the two are not to be tidied into one condition. The record, the unlock and the close log
// their own failures directly rather than through here. The acquire runs on the pass's own context;
// the take and the period read run under LeaseCallOn, so neither is cancelled by shutdown.
func reportFailure(logger *slog.Logger, name, message string, err error) {
	if errors.Is(err, context.Canceled) {
		return
	}
	logTo(logger).Error(message, "lease", name, "error", err)
}

// freeLeaseOn gives name's lease back on the connection that took it, and that connection back to
// the lease pool (FreeSessionLockOn). It logs every failure to logger (logTo), ErrSessionClosed
// included: a lease connection is closed before its unlock only by a statement under LeaseCallOn
// that failed, so the line says the lease went with its session rather than by its unlock.
func freeLeaseOn(c clock.Clock, logger *slog.Logger, conn *pgxpool.Conn, name string) {
	if err := FreeSessionLockOn(c, conn, freeLease, leaseNamespace, name); err != nil {
		logTo(logger).Error("dispatch duty: free the lease", "lease", name, "error", err)
	}
}
