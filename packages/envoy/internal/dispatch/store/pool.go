package store

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/sync/errgroup"

	"github.com/sjawhar/envoy/internal/clock"
	"github.com/sjawhar/envoy/internal/dispatch/asof"
)

// ErrNestedAcquire is the shared pool refusing a second connection to a caller that already
// holds one of its connections.
//
// One caller, one connection, is the rule the pool cannot survive without. A transaction
// holds its connection until it commits; a caller that asks for a second one while it holds a
// row or advisory lock waits for a connection only the callers queued behind that lock can
// release, and they are waiting for the lock. Two anchored writes and two document
// settlements on one issue closed that cycle on a four-connection pool, and nothing but
// pg_terminate_backend recovered it. Rationing connections cannot fix it, and neither can
// sharedPoolSize's size: the queue behind one writer's issue lock is unbounded - a
// settlement per document, every issue-owned event append, the architecture importer - so a
// bigger pool only moves the number of callers it takes.
//
// So work that genuinely needs a connection of its own while a transaction is open takes it
// from a pool of its own - the rooms pool (Pool.Rooms) for a document load, the health pool
// (Pool.Healthy) for the load balancer's probe - not from here. Everything else reads through
// the transaction it is already inside.
//
// This error makes the rule enforce itself. Every entry point that opens one of this pool's
// transactions marks its context (api.Register marks every route; settlement, the architecture
// importer, the outbox publisher, the CLI backfills, the startup seeds and the migrations mark
// their own goroutines), and an acquisition that arrives under a held connection fails here,
// loudly, instead of wedging production.
var ErrNestedAcquire = errors.New(
	"this caller already holds a connection of the pool: a second one would deadlock it",
)

// holding records whether the context's caller holds a connection of this pool: its
// transaction, or one it acquired directly. One writer sets it and one reader tests it, so a
// flag is the whole state - a transaction never opens a second transaction of its own. wrote
// records that a test's statement tracer saw the transaction write (OpenXidWindow), which is what
// gives it its transaction id; the release that clears connection clears it too.
type holding struct {
	connection atomic.Bool
	wrote      atomic.Bool
}

type holdingKey struct{}

// WithTransactionTracking marks ctx so the pool can refuse a second connection while one of its
// transactions is open. API requests are marked by middleware; every background entry point
// that opens a transaction - settlement, the architecture importer, the outbox publisher, the
// CLI backfills, startup seeding and the migrations - marks its own context.
func WithTransactionTracking(ctx context.Context) context.Context {
	if ctx.Value(holdingKey{}) != nil {
		return ctx
	}
	return context.WithValue(ctx, holdingKey{}, &holding{})
}

// HoldsConnection marks ctx as already holding a pooled connection until the returned release
// runs, so an acquisition under it is refused like one inside a transaction. The durable
// document appends hold their connection directly, outside any transaction of this pool's.
func HoldsConnection(ctx context.Context) (context.Context, func()) {
	ctx = WithTransactionTracking(ctx)
	return ctx, hold(ctx)
}

// hold records that ctx's caller now holds a connection of this pool and returns the release
// that clears it, or nil for a context the pool cannot see, which has no mark to clear. The
// release runs at most once: a holder that releases twice - a transaction that commits and
// then runs its deferred rollback, a cursor drained and then closed - must not clear the mark
// of whatever holds a connection by then.
func hold(ctx context.Context) func() {
	state, ok := ctx.Value(holdingKey{}).(*holding)
	if !ok {
		return nil
	}
	state.connection.Store(true)
	return sync.OnceFunc(func() {
		state.connection.Store(false)
		state.wrote.Store(false)
	})
}

func holdsConnection(ctx context.Context) bool {
	state, ok := ctx.Value(holdingKey{}).(*holding)
	return ok && state.connection.Load()
}

// HoldsPooledConnection reports whether ctx's caller already holds one of this pool's connections:
// its transaction, an open cursor, or a connection it acquired. Work that may be skipped asks
// before it takes one of its own - storing a display tree beside a write (texttrees) is the one
// such caller - because a second connection taken while one is held is the deadlock
// ErrNestedAcquire refuses, and for optional work a quiet skip is better than that refusal, whose
// stack names a call site that is working as intended.
func HoldsPooledConnection(ctx context.Context) bool { return holdsConnection(ctx) }

// InXidWindow reports whether ctx's caller holds one of this pool's connections and its
// transaction is inside its xid window: a test's statement tracer saw a statement of it write
// (OpenXidWindow), so it holds a transaction id from there until it ends. storetest.XidTracer's
// openWindow reads it before it opens a window (store.OpenXidWindow), and a rig that wraps a
// collaborator can read it to refuse a call made inside the window; no rig wraps one today.
// Nothing in production opens a window, so there it is always false, and nothing in production
// reads it.
func InXidWindow(ctx context.Context) bool {
	state, ok := ctx.Value(holdingKey{}).(*holding)
	return ok && state.connection.Load() && state.wrote.Load()
}

// OpenXidWindow is the xid window rigs' hook: storetest.XidTracer, a pgx tracer a test installs on
// its pool, calls it with the context of the first statement whose own result says it wrote, inline
// or in a batch, and from then until the transaction ends InXidWindow answers true for that context
// and every context derived from it. It reports whether it marked anything: a context the pool
// cannot see, or one that holds no connection, has nothing to mark. No production code calls it.
func OpenXidWindow(ctx context.Context) bool {
	state, ok := ctx.Value(holdingKey{}).(*holding)
	if !ok || !state.connection.Load() {
		return false
	}
	state.wrote.Store(true)
	return true
}

// ForConcurrentRead returns a context for one of a caller's reads that run side by side: ctx's
// deadline, cancellation and values, with a hold mark of its own, so that read takes one
// connection and the pool still refuses it a second. Reads sharing one mark would refuse each
// other, since one read's open cursor marks the context they share. A caller already holding a
// connection (its transaction, a cursor, an acquired connection) is refused with
// ErrNestedAcquire, because each of its reads would be a second connection taken while it holds
// one.
func ForConcurrentRead(ctx context.Context) (context.Context, error) {
	if holdsConnection(ctx) {
		logRefusal()
		return nil, ErrNestedAcquire
	}
	return context.WithValue(ctx, holdingKey{}, &holding{}), nil
}

// ReadSideBySide runs reads at once and answers the first error. Each runs on a hold mark of its
// own (ForConcurrentRead), so it takes at most one connection of the pool and one read's open
// cursor refuses no other; a read holds no lock past its own statements and waits on no other
// read, so none waits on another: a read opens no transaction, or one of its own that only reads
// and commits once its statements end (the board's reads of its stored facts,
// legionfacts.ReadOpen and ReadShownClosed), or reads in one that only reads, which its caller
// opened before the group on a hold mark of its own and the read commits once its statements end
// (legion/metrics' read opens it, and readSampled reads in it and commits it). A caller that holds
// a connection is refused (ErrNestedAcquire) before any read starts.
func ReadSideBySide(ctx context.Context, reads ...func(ctx context.Context) error) error {
	group, groupCtx := errgroup.WithContext(ctx)
	for _, read := range reads {
		readCtx, err := ForConcurrentRead(groupCtx)
		if err != nil {
			_ = group.Wait()
			return err
		}
		group.Go(func() error { return read(readCtx) })
	}
	return group.Wait()
}

// ForConcurrentWorker returns a context for one of a caller's goroutines that run side by side
// for as long as the caller lives: ctx's deadline, cancellation and values, with a hold mark of
// its own, always a fresh one. A worker that takes a connection - a transaction, a cursor - marks
// only itself, so its siblings are still free to take theirs, and the pool still refuses each
// worker a second connection of its own.
//
// It differs from the other two marks by never reusing ctx's: WithTransactionTracking hands back
// the mark ctx already carries, which siblings sharing it would set and clear under each other,
// and ForConcurrentRead refuses a caller that holds a connection. A worker's mark is its own
// whatever the parent carries, so the caller must start these goroutines outside any transaction
// or connection of this pool's: a process-lifetime context, as room sync's lanes run off
// (docs.Service.RegisterRoomSync), or a request's once its write has committed, as a broadcast's
// detached delivery runs on (api.server.deliverBroadcast). A fresh mark cannot see a connection
// the parent holds.
func ForConcurrentWorker(ctx context.Context) context.Context {
	return context.WithValue(ctx, holdingKey{}, &holding{})
}

// loggedSites remembers the call sites that have already logged a refusal, so a caller that
// trips the guard in a loop reports its stack once instead of flooding the log. The error
// itself is returned to every caller, every time.
var loggedSites sync.Map

func logRefusal() {
	var caller [1]uintptr
	// Skip runtime.Callers, logRefusal, guard, and the pool method that called it.
	if runtime.Callers(4, caller[:]) == 0 {
		return
	}
	if _, seen := loggedSites.LoadOrStore(caller[0], struct{}{}); seen {
		return
	}
	slog.Error("dispatch: second pooled connection requested while one is held",
		"error", ErrNestedAcquire, "stack", string(debug.Stack()))
}

// Pool is the shared Dispatch connection pool. Every way it hands out a connection refuses one
// asked for while the caller already holds one; see ErrNestedAcquire. The pgx pool is private
// so no caller can reach past the refusal.
//
// Under a context that carries a cut (asof.WithCut), the pool binds each statement that it
// sends to the cut (asof.Bind) before it sends it: a statement of Query, QueryRow, Exec or
// SendBatch, and each statement of a transaction that Begin or BeginTx opens and of its
// savepoints. Each of them runs in a read-only transaction, so the database refuses a write that
// Bind cannot see, such as a read that calls nextval: a transaction that Begin or BeginTx opens is
// read-only, and a statement of Query, QueryRow or Exec, and a batch, run in a read-only
// transaction of their own (pool_cut.go says what that costs). A statement that Bind refuses is
// not sent, and the call returns the refusal. The pool refuses a connection that it hands out
// (Acquire, AcquireFunc, Listener, Dedicated) and a copy (RefusedAtCutError). The separate pools
// that Rooms, RoomAppends, Compaction and Horizon hand out check no cut: a statement sent through
// one of them goes as the caller wrote it. Under a context with no cut, the pool sends each
// statement as the caller wrote it.
type Pool struct {
	pool *pgxpool.Pool
	// mu guards each separate pool's creation against this pool's close: one lock, so a
	// caller that loses the race is told the pool is closed rather than opening one nothing
	// will ever close.
	mu          sync.Mutex
	rooms       *pgxpool.Pool
	roomAppends *pgxpool.Pool
	health      *pgxpool.Pool
	listen      *pgxpool.Pool
	leases      *pgxpool.Pool
	// leaseCallers is the registry Leases hands out, holding the reservations of the lease
	// pool above: one registry per pool, so every caller's reservation is counted together.
	leaseCallers *LeaseCallers
	leaseExit    time.Time
	outbox       *pgxpool.Pool
	compaction   *pgxpool.Pool
	textTrees    *pgxpool.Pool
	horizon      *pgxpool.Pool
	// closed refuses every separate pool but the health probe's from the moment Close begins
	// (separate); healthClosed refuses that one too, once Close has closed every other pool
	// (healthPool).
	closed       bool
	healthClosed bool
}

// NewPool wraps an open pgx pool.
func NewPool(pool *pgxpool.Pool) *Pool {
	return &Pool{pool: pool}
}

// sharedPoolSize bounds the shared pool, deliberately and in code. pgx's default,
// max(4, NumCPU), is four on production's one Fargate task at cpu="512", and a connection per
// blocked writer is all it takes to starve everything else: with four writers parked on one
// issue's row lock, a read of an unrelated issue waited the whole seventeen seconds the lock
// was held, where sixteen connections served 3,853 such reads at a four-millisecond median.
// The ceiling is picked here rather than derived from the task's CPU allotment or read out of
// the DSN another repository's URL builder writes. It is 64, from 16, since 2026-10-27: a
// request takes a connection per statement one after another (an issue read once took six
// statements, two more when the issue had documents, two more when it had open asks, and one per
// artifact; it now takes two batches),
// so under ~240 agent requests a minute the API held all sixteen and every other request waited
// seconds for one. The database bounds it from above. Dispatch's database is the gcp:Dispatch
// component's Cloud SQL Postgres instance, whose default max_connections follows its tier's
// memory (https://cloud.google.com/sql/docs/postgres/flags, max_connections), and every server
// pod opens up to ConnectionsPerProcess. During a roll, every pod that holds connections (the
// replicas, the surge pod and pods still terminating, for up to their grace period) times that
// sum must fit in max_connections less PostgreSQL's 3 superuser-reserved slots, so raising a pool
// or the pod count is checked against it: read SHOW max_connections on the instance before
// raising either. A new pool, or a new permanent Listener caller, goes into
// ConnectionsPerProcess with it.
const sharedPoolSize = 64

// RoomsPoolSize bounds the connections document loads use. Loading takes no lock and always
// finishes, so one is enough for the pool to be deadlock-free; a few let cold rooms load
// concurrently. Measured on the real server, eight cold rooms loading at once are no faster at
// eight connections than at one, so this is small on purpose.
const RoomsPoolSize = 4

// roomsApplicationName is how a connection of the rooms pool (Pool.Rooms) names itself in
// pg_stat_activity, so a reader of the database's sessions can tell a document load from a request.
const roomsApplicationName = "dispatch-rooms"

// roomAppendsPoolSize bounds the connections the document rooms' browser updates are stored on
// (Pool.RoomAppends). The docs package's appendRoomTx takes one for each transaction it runs, a
// room's batch of browser updates and the append of its parked bytes among them, and a room's load
// can open one ahead of its first batch (warmRoomAppends). A room's queued browser updates are
// stored together, in one transaction, so a room holds a connection for its batch's few round
// trips, and a handful of connections serve many rooms writing at once. Eight is twice the rooms
// pool and an eighth of the shared one: every connection here is one more in the server's total
// against the database's limit, so it is small on purpose, and a room that finds all eight held
// waits until one is given back.
//
// It cannot deadlock. A batch holds its connection and the document's advisory lock and takes no
// other connection (store.HoldsConnection stays on its context, so a read of the shared pool under
// it is refused), and no holder of a document lock ever waits for a connection of this pool:
// settlements, live writes and the other withRoomLock callers take theirs where they always have,
// so every holder of a lock a batch can wait on finishes without one of these connections.
const roomAppendsPoolSize = 8

// roomAppendsApplicationName is how a connection of the room-appends pool (Pool.RoomAppends) names
// itself in pg_stat_activity.
const roomAppendsApplicationName = "dispatch-room-appends"

// healthPoolSize bounds the connections the health probe uses. The probe answers one question -
// is Postgres reachable, and at which schema - and asks it on a connection nothing else can take,
// so one is not a ration but the whole design.
const healthPoolSize = 1

// healthApplicationName is how a connection of the health pool names itself in pg_stat_activity.
const healthApplicationName = "dispatch-health"

// healthProbeTimeout bounds the health probe's own wait, dial and query together, and owns the
// argument for why the probe is bounded at all. Every prober treats silence as a dead process:
// the ALB fails a poll at five seconds and three consecutive failures replace the task,
// cancelling every in-flight request of every other client, and the compose healthcheck and
// the deploy script are tighter still at three (deploy/compose/dispatch.compose.yml,
// deploy/scripts/autodeploy.sh). Two seconds fits inside the tightest of them, so a database
// that has stopped answering comes back as a 503 they can read.
//
// Nothing else bounds it usefully. A cold dial is floored at two minutes, not unbounded -
// pgxpool sets ConnectTimeout to two minutes whenever the config leaves it at zero, under
// pgx's own "ensure that a connect won't hang forever", and pgconn applies that to the whole
// connection process - but two minutes is forty times the tightest deadline above. Once the
// connection is up nothing bounds the query at all, because an http.Server request context
// carries no deadline, and warm is production's normal state: the probe runs every few seconds
// and an idle connection lives for half an hour. A link that drops packets - a security-group
// change, an availability-zone partition, an endpoint that accepts and then stalls - is the
// unbounded case whenever the connection was already open.
const healthProbeTimeout = 2 * time.Second

// HealthProbeTimeout is healthProbeTimeout, for cmd/dispatch: its shutdown's health probes each
// run within it (shutdownProbes), its boot refuses a test process's
// DISPATCH_TEST_SHUTDOWN_PROBE_TIMEOUT longer than it, and a row of its tests
// (TestAHealthProbeOverAnOpenConnectionToAFrozenDatabaseEndsAtTheStoresBound) holds that it ends a
// probe over an open connection, the warm case above.
const HealthProbeTimeout = healthProbeTimeout

// ErrPoolClosed is a connection asked for after the pool was released.
var ErrPoolClosed = errors.New("connection pool is closed")

// Rooms is where a document load takes its connection. A load runs while the request that
// triggered it holds an open transaction on this pool - it happens when an anchored write
// stamps its mark in a room nobody has opened yet - and it is deliberately not part of that
// transaction, because the loaded room outlives the request and must not roll back with it. A
// second connection from the shared pool is exactly what deadlocks it (ErrNestedAcquire), so
// the loads have their own, opened on demand and closed with this pool: one per store, not one
// per caller who wants to read a document.
func (p *Pool) Rooms() (*pgxpool.Pool, error) {
	return p.separate(&p.rooms, RoomsPoolSize, "document rooms", roomsApplicationName)
}

// RoomAppends is where a document room stores its browser updates: a batch of one room's queued
// updates takes a connection here, holds it and the document's advisory lock for one transaction,
// and gives it back (roomAppendsPoolSize says why that cannot deadlock). On a pool of their own
// the appends wait for no request and hold no connection a request could use, and a request
// waits for none of them.
func (p *Pool) RoomAppends() (*pgxpool.Pool, error) {
	return p.separate(&p.roomAppends, roomAppendsPoolSize, "document room appends", roomAppendsApplicationName)
}

// Healthy reports the highest schema migration Postgres has applied, read within
// healthProbeTimeout on a connection of a pool nothing else uses; the read is the reachability
// probe too, so an error means the database did not answer. /healthz asks it, and it must never
// queue behind a writer: proving the shared pool has a free connection is the wrong question,
// because during a busy period it legitimately has none. Like the rooms pool this one is outside
// the nested-acquire guard, because a separate pool cannot close the cycle the guard prevents.
//
// The version is read from schema_migrations on every call rather than remembered from this
// process's own Migrate, so it reports what the database holds: a deploy check compares it with
// the highest migration in the commit the image was built from.
//
// It answers while Close waits for the connections still in use, so a caller waiting on Close
// (cmd/dispatch's shutdown) can tell a database still finishing work from one that has stopped
// answering; once Close has closed every other pool it closes this one and Healthy refuses
// (ErrPoolClosed).
func (p *Pool) Healthy(ctx context.Context) (int, error) {
	return p.HealthyOn(ctx, clock.Real())
}

// HealthyOn is Healthy with healthProbeTimeout armed on c, for a caller whose own waits run on a
// clock a test moves, such as a shutdown that counts failed probes toward its decision to exit
// and whose test ends each probe by moving a clocktest.Fake to the bound. The bound is the read's,
// armed on c alone with no wall-clock bound beneath it, so a read on a fake ends when the test
// moves the fake there and never because the test was slow to: on a fake, the read's context
// reports no deadline of its own (TestHealthyOnEndsItsProbeAtTheBoundArmedOnItsClock). It is not a
// cold dial's: pgxpool's two-minute ConnectTimeout bounds a dial on the wall clock
// (healthProbeTimeout). Healthy is HealthyOn on clock.Real, and a nil c is clock.Real.
func (p *Pool) HealthyOn(ctx context.Context, c clock.Clock) (int, error) {
	return p.HealthyOnBy(ctx, c, clock.Deadline{})
}

// HealthyOnBy is HealthyOn with its bound the end a test process gave it (d, a clock.Deadline) in
// healthProbeTimeout's place, armed on c as d.WithTimeout arms it: the zero value keeps
// healthProbeTimeout, a moment bounds the read there on c, and no end arms nothing, so only the
// caller's context bounds the read. A deployment passes the zero value.
func (p *Pool) HealthyOnBy(ctx context.Context, c clock.Clock, d clock.Deadline) (int, error) {
	if c == nil {
		c = clock.Real()
	}
	health, err := p.healthPool()
	if err != nil {
		return 0, err
	}
	// Derived from the caller's context, as HealthyWithin's bound is.
	ctx, cancel := d.WithTimeout(c, ctx, healthProbeTimeout)
	defer cancel()
	return readSchemaVersion(ctx, health)
}

// HealthyWithin is Healthy with a bound the caller names, for the one caller whose read is not
// the serving process's: it reads the highest schema migration Postgres has applied, within
// bound, on a connection of a pool nothing else uses, and an error means the database did not
// answer. healthProbeTimeout is argued for a warm process - /healthz runs every few seconds on a
// connection this pool already holds open - and it must stay tight, because the probers that
// read a slow answer as a dead process are tighter still. The boot's one probe
// (cmd/dispatch/registry.go) is the opposite case: the health pool opens on its first read
// (healthPool), so that read always pays a fresh dial, and two seconds bounds the query where it
// has to bound the dial as well. A caller that is always cold names a bound that covers one.
func (p *Pool) HealthyWithin(ctx context.Context, bound time.Duration) (int, error) {
	health, err := p.healthPool()
	if err != nil {
		return 0, err
	}
	// Derived from the caller's context, so a request the client already gave up on ends with
	// it instead of holding the probe's one connection for the full bound.
	ctx, cancel := context.WithTimeout(ctx, bound)
	defer cancel()
	return readSchemaVersion(ctx, health)
}

// readSchemaVersion is the health probe's read on health, under the bound ctx carries: the highest
// schema migration Postgres has applied.
func readSchemaVersion(ctx context.Context, health *pgxpool.Pool) (int, error) {
	// The cast holds the result at bigint whichever type the column has: a connection that
	// prepared this read while schema_migrations.version was an integer would otherwise fail it
	// once after a boot widens the column ("cached plan must not change result type").
	var version int
	if err := health.QueryRow(ctx, "select coalesce(max(version), 0)::bigint from schema_migrations").Scan(&version); err != nil {
		return 0, err
	}
	return version, nil
}

// listenerPoolSize bounds the pool Listener and Dedicated take their connections from. Five
// connections dial through it - the delivery hub's and the event stream relay's listeners, each
// held only while something subscribes to them, the events outbox's listener, the process's shared
// listener hub (pglisten.Hub, on which the document rooms' room sync and cmd/dispatch's woken
// background loops are registered, one connection for all of their channels) and the document
// rooms' NOTIFY sender - and a sixth, the
// test hooks' (api/test_hooks_fanout.go), under DISPATCH_TEST_HOOKS alone, which production never
// sets. Each connection is hijacked as soon as it is opened, so it leaves with its caller and the
// pool holds none between dials: what one bounds is dials in flight, not connections held. A
// caller redialling while another dials waits that dial out, which is what a loop that dials and
// then waits for notifications for the life of the process can afford, and what the sender's
// first send after a failure can afford too.
const listenerPoolSize = 1

// Listener returns one connection of its own for LISTEN, from a one-connection pool opened from the
// shared pool's configuration and hijacked, so it holds no shared connection. The caller closes it.
// The events outbox (outbox/lease.go) holds one for the life of the process, as does the test
// hooks' fan-out (api/test_hooks_fanout.go) under DISPATCH_TEST_HOOKS; the delivery hub
// (api/delivery_live_hub.go) and the event stream relay (api/event_stream_relay.go) each hold one
// while something subscribes to them, and close it when the last subscriber leaves. A connection
// of the shared pool held that long would be one fewer for every request, and a LISTEN on a
// pooled connection would end when the pool recycled it.
func (p *Pool) Listener(ctx context.Context) (*pgx.Conn, error) {
	if err := refuseAtCut(ctx, "Listener"); err != nil {
		return nil, err
	}
	listen, err := p.separate(&p.listen, listenerPoolSize, "listener", "")
	if err != nil {
		return nil, err
	}
	conn, err := listen.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	return conn.Hijack(), nil
}

// Dedicated returns one connection of its own, as Listener does, that pg_stat_activity names
// applicationName. The caller closes it. It is outside the nested-acquire guard
// (ErrNestedAcquire) for the reason the other separate pools are: a connection that belongs to no
// shared-pool caller cannot close the cycle the guard prevents, so a request holding one of the
// shared pool's transactions may use one. Two such connections are held per process: the shared
// listener hub that cmd/dispatch dials, whose name is how every Dispatch process reads which
// processes are listening (docs.ListenerApplicationPrefix), and the document rooms' NOTIFY sender
// (docs/room_sync.go), which a request inside a transaction sends through.
func (p *Pool) Dedicated(ctx context.Context, applicationName string) (*pgx.Conn, error) {
	if err := refuseAtCut(ctx, "Dedicated"); err != nil {
		return nil, err
	}
	conn, err := p.Listener(ctx)
	if err != nil {
		return nil, err
	}
	if _, err := conn.Exec(ctx, `select set_config('application_name', $1, false)`, applicationName); err != nil {
		// Bounded, so a connection that went half-open between its dial and this statement
		// cannot hold the caller in its Terminate.
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = conn.Close(closeCtx)
		return nil, fmt.Errorf("name the connection %s: %w", applicationName, err)
	}
	return conn, nil
}

// LeasePoolSize bounds the pool the once-overall leases (duty.Exclusive), the intakes' holds
// (duty.Hold: the two delivery intakes' and the Legion state intake's) and the keyword fill's hold
// are taken on, and the keyword fill's batches run on. The requirement is one connection per
// caller that can be using one at the same moment, and it is a caller and not a lease or a hold
// that needs one.
//
// Exclusive takes its connection before it learns whether the lease is held, so a pass that skips
// because the other process holds the lease holds a connection for that round trip too. These
// names are leased - the document compaction, the keyed writes' maintenance sweep
// (api.RunMaintenanceSweep, which keeps the lease name suggestion-outcomes the suggestion sweep
// carried that work under), the reference-excerpt reconciliation, the block-index reconciliation,
// the reference forms drain (docs.RefsFormsLease, beside the block index on a goroutine of its
// own, one lease for its four queues), the term-statistics refresh, the GitHub webhook
// redelivery sweep, the CI reconcile pass
// (cireconcile.Lease), the CI verify loop (cireconcile.VerifyLease, taken only by a pass with a
// verify request to answer, beside a reconcile pass that holds its own for minutes), the
// architecture import, the delivery reconcile, the edit-notice sweep, the
// document settlement resumption (docs.Service.RunSettlementResumption), the repair of closed and
// reopened issues' asks (api.RunIssueAskRepair), the per-issue Legion facts (legionfacts.Lease, a
// pass on each of its three feeds' wakes, one PassRetry after a pass that failed and one soon
// after a pass whose safe horizon held an event back), one per durable for its intake's take-over
// (delivery.consumerLease, a name each for delivery-events, delivery-jobs and the Legion state
// intake's legion-state-events) and the server process registry's prune (processes.RunPrune), the
// embeddings project_key fill (api.RunEmbeddingProjectKeyFill), the search items fill
// (api.RunSearchItemsFill, lease search-items-fill), the display tree fill
// (texttreefill.fillLease), the merge window reconcile (delivery.WindowReconcile, lease
// merge-window-reconcile), the merge window's evaluator (mergewindow.Run, lease merge-window) and
// R25's one-time fix of parents' statuses at boot
// (api.RunParentStatusFixAtBoot, lease parent-status-fix) - one caller each, since each intake
// takes its own durable's name from its own goroutine, so each of them can be inside Exclusive
// at once. The two fills are the ones that are no loop of a cadence: the embeddings fill labels
// in a single pass of one to two hours and the search items fill writes the row of every
// searchable item in a single pass, each holds its connection for the whole of its pass, tries
// for its lease again every five minutes while another process makes that pass, and gives the
// connection back for good once its record reads done, so each is counted here like any other
// caller. The search items worker (api.RunSearchItemsWorker) is not among them: it takes no
// lease, since the transaction lock each of its batches and each of the fill's batches takes
// serialises them by itself. Nor is the suggestion outcome sweep: it takes no lease, since the
// cursor row each of its pages holds for update serialises two processes by itself
// (api/suggestion_outcomes.go).
//
// Each of the three intakes also holds its durable's hold, whose every statement is one statement
// on a connection of this pool for that statement alone. Two can be in flight per intake at once:
// the hold's renewal goroutine (duty.Hold's renew, every 5 s, each bounded by the renew interval),
// and the intake's own goroutine (duty.HoldToken, duty.TryHold, SetToken, Release, one at a time),
// whose SetToken runs inside the take-over and so needs a connection beside the one its lease is
// held on. That is six more callers.
//
// The keyword fill (textversions.Run) holds a hold of its own, search-text-versions-fill, for as
// long as its process fills the keyword table. Its own goroutine takes and releases the hold and
// runs the fill's batches and reads on this pool, one statement or one batch's transaction at a
// time, and the hold's renewal goroutine renews it beside them, so a renewal never waits behind a
// batch: that is two more callers (textversions.ReserveLeases).
//
// LeasePoolSize is exactly those callers: the headroom is zero. A renewal that waited
// for a connection behind a compaction pass, which holds its lease for minutes, would see its hold
// reported lost at the loss deadline and the durable's delivery stop, so the next caller added
// here - a leased loop, or another hold - takes a connection of its own in this count. They
// cannot come from the shared pool: a lease is held for the whole pass, which is minutes for the
// compaction, and the shared pool's sharedPoolSize connections are what every request reads
// through. The document compaction holds only its lease here: each document it compacts reads and
// writes on the compaction pool (Pool.Compaction).
//
// The Legion state intake (legion.Intake) is three of those callers - its durable's consumer
// lease, its hold's statements and its hold's renewal (legion.ReserveLeases) - the keyword fill's
// hold two more, the CI verify loop one more, R25's boot fix one more, the reference forms drain
// one more, the per-issue Legion facts one more, the merge window reconcile one more, the merge
// window's evaluator one more and the search items fill one more, and that is what they cost the
// instance: a serving process opens at most 124 (ConnectionsPerProcess), where it opened 112
// without them, and the default tier's 500 connections less PostgreSQL's 3 reserved slots still
// admit four app pods holding connections at once (496 of 497) and still refuse five (620), exactly
// as they did at 112 (448 and 560), so none of them moves a replica boundary. A deployment on
// another tier reads SHOW max_connections against its own roll, as sharedPoolSize's note says.
//
// Nothing counts the callers by hand. Each of them reserves one of these connections by name
// before the server starts any of its loops, whether or not this configuration runs that loop
// (LeaseCallers.For, cmd/dispatch/startup_leases.go), and the server refuses to serve unless the
// reservations are exactly LeasePoolSize (LeaseCallers.Complete). So a leased loop or a hold
// added without a connection here, and a connection added here without a caller, stops the
// process at its start rather than leaving a renewal to wait behind a pass that runs for
// minutes.
//
// The check sees only callers that reserve a name. For hands every name the same pool, so a
// goroutine added inside a caller that has reserved already, and one reservation passed to a
// second consumer, take a connection nothing counted, and the count still matches: each caller
// that can hold a connection while another does needs a reservation of its own.
const LeasePoolSize = 33

// Leases is the registry of the lease pool's callers. A periodic maintenance loop takes the
// connection it holds its lease on here, so that only one process runs each pass
// (duty.Exclusive): the lease is a session-level advisory lock, so it lives on one connection for
// the length of the pass and dies with it; a connection of the shared pool held that long would
// be one fewer for every request, and a pass that then read through the shared pool - which is
// what a pass does - would be a caller holding two of its connections (ErrNestedAcquire). The
// intakes - the delivery intakes and the Legion state intake - and the keyword fill take and renew
// their holds here too (duty.Hold), so a renewal never waits behind a request for a shared
// connection, and the keyword fill writes its batches here beside its hold.
//
// The pool itself is not handed out: a caller reaches a connection only through the reservation
// it takes by name (For), which is what ties LeasePoolSize to the callers the process really
// wires. Every call returns the one registry this pool keeps, so every caller counts in the same
// place.
func (p *Pool) Leases() (*LeaseCallers, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, ErrPoolClosed
	}
	if p.leaseCallers == nil {
		leases, err := p.openSeparateLocked(&p.leases, LeasePoolSize, "loop leases", "")
		if err != nil {
			return nil, err
		}
		p.leaseCallers = &LeaseCallers{pool: LeasePool{pool: leases}}
	}
	return p.leaseCallers, nil
}

// LeaseCallers is the lease pool handed out as reservations, one per caller that can be inside a
// lease or a hold statement at the same moment. LeasePoolSize is one connection per such caller,
// and a reservation is how a caller says it is one of them.
//
// What it counts is the reservations taken, not the goroutines that use them: For hands every
// name the same pool, so a caller that reserves once and then runs a second goroutine on the
// reservation, and a reservation passed to a second consumer, are both outside what Complete can
// see.
type LeaseCallers struct {
	pool LeasePool
	// mu guards the reserved names: the server takes them one at a time from the goroutine
	// that wires it, and a caller reserving from a goroutine of its own must not be lost from
	// the count.
	mu       sync.Mutex
	reserved []string
}

// For reserves a connection of the lease pool for name and returns the pool it comes from.
// Each caller that can hold a connection while another does reserves its own name. The pool
// tracks callbacks run under duty.Exclusive so serving shutdown can stop waiting for them.
func (c *LeaseCallers) For(name string) (*LeasePool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if slices.Contains(c.reserved, name) {
		return nil, fmt.Errorf("%q has reserved a connection of the lease pool already: each caller that can hold one while another does reserves a name of its own", name)
	}
	c.reserved = append(c.reserved, name)
	return &c.pool, nil
}

// ForAll reserves a connection of the lease pool for each caller of names, in order (For), and
// returns the pool they take them from: a group of callers that work together, such as a hold's
// holder and its renewal goroutine, reserves them here at once. The error of a name For refuses
// names that caller, and the names before it stay reserved. No name at all is refused too, since
// a caller reaches the pool only through a reservation.
//
// These callers use the underlying pool directly: shutdown joins the intakes and keyword fill
// before closing the pool, and hold statements are not leased callbacks.
func (c *LeaseCallers) ForAll(names ...string) (*pgxpool.Pool, error) {
	if len(names) == 0 {
		return nil, errors.New("reserve the lease pool: no caller named")
	}
	for _, name := range names {
		if _, err := c.For(name); err != nil {
			return nil, fmt.Errorf("reserve the lease pool for %s: %w", name, err)
		}
	}
	return c.pool.pool, nil
}

// Reserved is the names that have reserved a connection, in the order they took it.
func (c *LeaseCallers) Reserved() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.reserved)
}

// Complete answers whether the callers reserved are exactly the connections the lease pool has,
// and names them when they are not. The server calls it once every reservation is taken and
// before it starts any loop, and refuses to serve on its error: a caller short of a connection
// waits for one for as long as the longest pass, which is minutes for the compaction, and a
// connection short of a caller is one the process opens and nothing uses.
func (c *LeaseCallers) Complete() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.reserved) == LeasePoolSize {
		return nil
	}
	return fmt.Errorf("%d callers reserved a connection of the lease pool and it has %d: it holds one connection per caller that can be inside a lease or a hold statement at the same moment, so a caller added here is a connection added in store.LeasePoolSize; reserved: %s",
		len(c.reserved), LeasePoolSize, strings.Join(c.reserved, ", "))
}

// LeasePool is the pool handed to a named lease caller. SQL runs on an acquired connection;
// duty.Exclusive registers that connection while running its pass.
type LeasePool struct {
	pool *pgxpool.Pool

	mu         sync.Mutex
	exitPassed bool
	active     map[*pgxpool.Conn]leasePass
}

type leasePass struct {
	ctx      context.Context
	detached *pgx.Conn
}

func (p *LeasePool) Acquire(ctx context.Context) (*pgxpool.Conn, error) {
	return p.pool.Acquire(ctx)
}

func (p *LeasePool) Stat() *pgxpool.Stat { return p.pool.Stat() }

// StartLeasePass registers the session only for the callback, which does not use conn.
// A cancelled callback that has not started by the exit deadline must not start one now.
func (p *LeasePool) StartLeasePass(ctx context.Context, conn *pgxpool.Conn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.exitPassed && ctx.Err() != nil {
		return false
	}
	if p.active == nil {
		p.active = make(map[*pgxpool.Conn]leasePass)
	}
	p.active[conn] = leasePass{ctx: ctx}
	return true
}

// FinishLeasePass stops tracking conn before the caller can touch it again. A non-nil return
// hands the caller the detached session to close instead of recording or unlocking through conn.
func (p *LeasePool) FinishLeasePass(conn *pgxpool.Conn) *pgx.Conn {
	p.mu.Lock()
	defer p.mu.Unlock()
	pass := p.active[conn]
	delete(p.active, conn)
	return pass.detached
}

func (p *LeasePool) detachStoppedPasses() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.exitPassed = true
	for conn, pass := range p.active {
		if pass.ctx.Err() == nil {
			continue
		}
		// Hijack removes the session from pgxpool's close wait without using the socket or
		// unlocking. Only the callback's return (or process exit) may end the session.
		pass.detached = conn.Hijack()
		p.active[conn] = pass
	}
}

// outboxPoolSize bounds the pool the events outbox reads and records events through, and takes
// and renews its publisher hold on (duty.Hold). The outbox's scan is one goroutine that runs one
// statement at a time and closes each cursor before its next statement, and the hold's renewal
// runs beside it on a goroutine of its own, so two connections are every connection it can use: a
// renewal never waits behind a batch's statement, which may take up to the five seconds a batch's
// record is allowed, five times the hold's one second between renewals.
const outboxPoolSize = 2

// registryPoolSize bounds the pool the registry of live server processes stamps this process's row
// through: processes.Register opens it from this pool's configuration with MaxConns 1, outside the
// pools above, so it is counted here rather than by a method of Pool.
const registryPoolSize = 1

// listenerConnections is how many connections the listener pool dials and hands off at once in
// production: the events outbox's LISTEN on dispatch_events and dispatch_duty_holds
// (outbox/lease.go) and the document rooms' two (Dedicated) - the shared listener hub that room
// sync and cmd/dispatch's woken background loops are registered on, and the NOTIFY sender, which
// opens at the first send and then stays open - each held for the life of the process, and the
// delivery hub's and the event stream relay's, each held only while something subscribes to them.
// A process nobody streams from and no Delivery page is open on holds three of the five; the
// count is what it may hold at once, which is why it is no longer named for permanence. The
// outbox's LISTEN is its own rather than a registration on the hub, as the delivery hub's and the
// relay's are: cmd/dispatch builds the outbox only with NATS, and the LISTEN starts and stops
// inside outbox.Outbox.Run, while the hub takes no registration once it runs. The test hooks'
// fan-out (api/test_hooks_fanout.go) holds a sixth under DISPATCH_TEST_HOOKS alone, which
// production never sets, so it is not counted here.
const listenerConnections = 5

// ConnectionsPerProcess is the most connections one Dispatch server process opens to Postgres:
// every pool's size - the shared, rooms, room-appends, health, lease, outbox, compaction and
// display-tree-fill pools, the registry's own pool (processes.Register) and the event horizon's
// (Horizon) - and one
// connection per listener it may hold at once, which the listener pool dials and hands off rather
// than holds.
const ConnectionsPerProcess = sharedPoolSize + RoomsPoolSize + roomAppendsPoolSize + healthPoolSize + LeasePoolSize + outboxPoolSize + compactionPoolSize + textTreePoolSize + registryPoolSize + horizonPoolSize + listenerConnections

// Outbox is the pool the events outbox reads and records events through, reads the
// followers and authors a publish routes to, and holds its publisher hold on. Under load the API's
// requests queue for the shared pool's connections, and an outbox statement queued behind them
// holds back every event behind it, or lets the hold lapse; on a pool of its own it waits for none
// of them, and holds no connection a request could use.
func (p *Pool) Outbox() (*Pool, error) {
	opened, err := p.separate(&p.outbox, outboxPoolSize, "events outbox", "")
	if err != nil {
		return nil, err
	}
	return NewPool(opened), nil
}

// compactionPoolSize bounds the pool a document's compaction reads and writes through. A
// compaction holds one connection at a time - its read transaction, then, after a fold that holds
// none, its write under the document's lock - so one would serve one compaction; two let a second
// compaction (a room closing while another compacts) read while the first writes.
const compactionPoolSize = 2

// Compaction is where a document's compaction takes its connections: the repeatable-read
// transaction it reads the rows to fold in, and the connection it holds the document's advisory
// lock on while it writes the fold back. Compaction is housekeeping. On the shared pool its write
// would hold a connection every request reads through while it waits for the document's lock, and
// on the rooms pool its read would queue a room's load behind a log it is folding; on a pool of
// its own it takes neither. Like the rooms pool it is outside the nested-acquire guard, because a
// separate pool cannot close the cycle the guard prevents.
func (p *Pool) Compaction() (*pgxpool.Pool, error) {
	return p.separate(&p.compaction, compactionPoolSize, "document compaction", compactionApplicationName)
}

// compactionApplicationName is how a connection of the compaction pool (Pool.Compaction) names
// itself in pg_stat_activity, as the room pools' do, so a reader of the database's sessions - the
// load harness's count of the shared pool's share among them - tells a compaction from a request.
const compactionApplicationName = "dispatch-compaction"

// textTreePoolSize bounds the pool the background display tree fill reads and writes through
// (texttreefill). A pass reads its next batch of texts only once the batch before it has been
// stored, and stores a batch with at most two readings in flight (texttreefill.fillWorkers,
// which is fewer on a pod with fewer than three cores), so two connections are every connection
// it can use.
const textTreePoolSize = 2

// TextTrees is where the background display tree fill takes its connections: the two scans that
// choose a batch, the reads that take its texts back by key, and the inserts of the trees. The
// fill is housekeeping that runs for hours - its first pass of a version ends only once every
// stored text has a tree - so on the shared pool it would hold a connection every request reads
// through for that whole time, and on the compaction pool it would queue a document's fold
// behind a batch of markdown readings. Unlike the rooms and compaction pools it is inside the
// nested-acquire guard, because the fill reaches it through this type and stores its trees
// through texttrees.Table, which takes a *Pool: the fill drains each batch's cursor before it
// stores anything, so it never asks for a second connection while it holds one.
func (p *Pool) TextTrees() (*Pool, error) {
	opened, err := p.separate(&p.textTrees, textTreePoolSize, "display tree fill", "")
	if err != nil {
		return nil, err
	}
	return NewPool(opened), nil
}

// horizonPoolSize bounds the pool the event log's safe horizon (events.Horizon) works through. The
// server keeps one Horizon, whose concurrent callers share the one observation in flight, so one
// connection serves every observation. The other statements the Horizon runs share both
// connections with it: the stall diagnosis and the write of the proven horizon (event_horizon),
// which run after an observation has released its waiters, and the reads every GET /auth/whoami and
// the relay's first start make (a mark, the oldest transaction that can write the event log, the
// persisted horizon), each one statement.
const horizonPoolSize = 2

// Horizon is the pool the event log's safe horizon (events.Horizon) takes its observations, its
// marks and the reads beside them, its stall diagnosis and its persist write through. Every reader that pages the event log by a global id cursor - the
// event stream relay, the delivery hub, a references read since a cursor - reads only up to what
// an observation has proven safe. Under load the API's requests queue for the shared pool's
// connections, and an observation queued behind them holds back every live reader of the event
// log; on a pool of its own it waits for none of them, and holds no connection a request could
// use. Like the rooms pool it is outside the nested-acquire guard, because a separate pool cannot
// close the cycle the guard prevents: none of those statements (each one batch or one row) asks
// for a second connection while it holds one.
func (p *Pool) Horizon() (*pgxpool.Pool, error) {
	return p.separate(&p.horizon, horizonPoolSize, "event horizon", "")
}

// separate opens the pool held at field on demand (openSeparateLocked) and closes it with the
// shared pool. It refuses from the moment Close begins (ErrPoolClosed). Each caller holds mu for
// the whole check-and-open so two of them cannot open two pools, and one opened after Close would
// be a pool nobody closes.
func (p *Pool) separate(field **pgxpool.Pool, size int32, name, applicationName string) (*pgxpool.Pool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, ErrPoolClosed
	}
	return p.openSeparateLocked(field, size, name, applicationName)
}

// healthPool is separate for the health probe's pool, whose close rule is its own: it opens and
// is handed out while Close waits for the other pools' connections, and refuses once Close has
// closed every other pool (healthClosed), so Healthy answers for as long as Close waits.
func (p *Pool) healthPool() (*pgxpool.Pool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.healthClosed {
		return nil, ErrPoolClosed
	}
	return p.openSeparateLocked(&p.health, healthPoolSize, "health probe", healthApplicationName)
}

// openSeparateLocked is the pool held at field, opened when there is none, sized at size and
// copied from the shared pool's configuration. Its connections name themselves applicationName in
// pg_stat_activity, or keep the shared pool's name when it is empty. The copy keeps the shared
// pool's tracer, so its connections give back a large statement's arguments on release too
// (argumentReleaser). Its caller holds mu and has checked the pool is not closed for it.
func (p *Pool) openSeparateLocked(field **pgxpool.Pool, size int32, name, applicationName string) (*pgxpool.Pool, error) {
	if *field != nil {
		return *field, nil
	}
	config := p.pool.Config().Copy()
	config.MaxConns = size
	// Both minimums, not just MinConns: a floor inherited from the shared pool's DSN would be
	// a target these pools cannot reach - pool_min_idle_conns=2 on a one-connection health
	// pool - which pgxpool re-attempts, and puddle refuses as full, every health-check period.
	config.MinConns = 0
	config.MinIdleConns = 0
	if applicationName != "" {
		if config.ConnConfig.RuntimeParams == nil {
			config.ConnConfig.RuntimeParams = make(map[string]string)
		}
		config.ConnConfig.RuntimeParams["application_name"] = applicationName
	}
	opened, err := pgxpool.NewWithConfig(context.Background(), config)
	if err != nil {
		return nil, fmt.Errorf("open %s pool: %w", name, err)
	}
	*field = opened
	return opened, nil
}

// ArmLeaseExit gives serving shutdown's deadline to Close. It bounds only Close's wait for
// cancelled callbacks still running under duty.Exclusive, not its wait for database statements.
func (p *Pool) ArmLeaseExit(deadline time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.leaseExit = deadline
}

// Close closes the shared pool and its separate pools. It waits for acquired connections to
// come back, except for cancelled lease callbacks still running at the armed exit deadline.
// Healthy answers while Close waits, because Close closes the health probe's pool last. Use
// keeps counting the closing pools' connections. No other separate pool opens or is handed
// out once Close has begun.
func (p *Pool) Close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	separates := []*pgxpool.Pool{p.rooms, p.roomAppends, p.listen, p.leases, p.outbox, p.compaction, p.textTrees, p.horizon}
	leaseCallers, leaseExit := p.leaseCallers, p.leaseExit
	// The registry goes with the pool its reservations were on: a caller after the close is
	// told the pool is closed rather than handed a reservation on a pool nothing serves.
	p.leaseCallers = nil
	p.mu.Unlock()
	if leaseCallers != nil && !leaseExit.IsZero() {
		timer := time.AfterFunc(time.Until(leaseExit), leaseCallers.pool.detachStoppedPasses)
		defer timer.Stop()
	}
	for _, separate := range separates {
		if separate != nil {
			separate.Close()
		}
	}
	p.pool.Close()
	p.mu.Lock()
	p.healthClosed = true
	health := p.health
	p.mu.Unlock()
	if health != nil {
		health.Close()
	}
}

// Config returns a copy of the pool's configuration.
func (p *Pool) Config() *pgxpool.Config { return p.pool.Config() }

// Stat reports the pool's current connection counts.
func (p *Pool) Stat() *pgxpool.Stat { return p.pool.Stat() }

// ConnectionUse is how many connections of the shared, document-rooms and room-appends pools are
// in use, and how many those pools have taken back since they opened, whether returned or
// discarded. The health probe's pool is left out: it is how a caller asks whether the database
// answers.
type ConnectionUse struct {
	InUse    int32
	Returned int64
}

// Use reports the shared, document-rooms and room-appends pools' ConnectionUse.
func (p *Pool) Use() ConnectionUse {
	p.mu.Lock()
	rooms, roomAppends := p.rooms, p.roomAppends
	p.mu.Unlock()
	var use ConnectionUse
	for _, pool := range []*pgxpool.Pool{p.pool, rooms, roomAppends} {
		if pool == nil {
			continue
		}
		stat := pool.Stat()
		use.InUse += stat.AcquiredConns()
		use.Returned += stat.AcquireCount() - int64(stat.AcquiredConns())
	}
	return use
}

// RoomPoolStats is the document-rooms and the room-appends pools' Stat, each nil while its pool
// has not been opened: reading them opens neither, so a reader of the room figures costs no
// connection.
func (p *Pool) RoomPoolStats() (rooms, roomAppends *pgxpool.Stat) {
	p.mu.Lock()
	roomsPool, appendsPool := p.rooms, p.roomAppends
	p.mu.Unlock()
	if roomsPool != nil {
		rooms = roomsPool.Stat()
	}
	if appendsPool != nil {
		roomAppends = appendsPool.Stat()
	}
	return rooms, roomAppends
}

func (p *Pool) guard(ctx context.Context) error {
	if !holdsConnection(ctx) {
		return nil
	}
	logRefusal()
	return ErrNestedAcquire
}

// Query runs a query on a pooled connection. The rows hold that connection until they close,
// so the caller counts as holding one for as long as they are open. A cursor is one of this
// pool's three connection-holders - a transaction, an open cursor, and a connection taken
// with Acquire (the durable append's withRoomLock, marked with HoldsConnection) - and work
// done inside the loop - a publish, a follower lookup, a write per row - is exactly the shape
// that wedges the pool.
func (p *Pool) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	if err := p.guard(ctx); err != nil {
		return nil, err
	}
	if cut, ok := asof.CutFrom(ctx); ok {
		return p.queryAtCut(ctx, cut, sql, args)
	}
	rows, err := p.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	release := hold(ctx)
	if release == nil {
		return rows, nil
	}
	return &trackedRows{Rows: rows, release: release}, nil
}

// trackedRows clears the caller's mark when pgx hands the cursor's connection back: an
// explicit Close, a Next that runs out of rows, or a Scan or Values error, which pgx treats as
// fatal and closes the rows on.
type trackedRows struct {
	pgx.Rows
	release func()
}

func (r *trackedRows) Close() {
	defer r.release()
	r.Rows.Close()
}

func (r *trackedRows) Next() bool {
	if r.Rows.Next() {
		return true
	}
	r.release()
	return false
}

func (r *trackedRows) Scan(dest ...any) error {
	err := r.Rows.Scan(dest...)
	if err != nil {
		r.release()
	}
	return err
}

func (r *trackedRows) Values() ([]any, error) {
	values, err := r.Rows.Values()
	if err != nil {
		r.release()
	}
	return values, err
}

// QueryRow runs a single-row query on a pooled connection.
func (p *Pool) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	if err := p.guard(ctx); err != nil {
		return errRow{err: err}
	}
	if cut, ok := asof.CutFrom(ctx); ok {
		return p.queryRowAtCut(ctx, cut, sql, args)
	}
	return p.pool.QueryRow(ctx, sql, args...)
}

// Exec runs a statement on a pooled connection.
func (p *Pool) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	if err := p.guard(ctx); err != nil {
		return pgconn.CommandTag{}, err
	}
	if cut, ok := asof.CutFrom(ctx); ok {
		return p.execAtCut(ctx, cut, sql, args)
	}
	return p.pool.Exec(ctx, sql, args...)
}

// Acquire takes a pooled connection the caller holds until it releases it.
func (p *Pool) Acquire(ctx context.Context) (*pgxpool.Conn, error) {
	if err := p.guard(ctx); err != nil {
		return nil, err
	}
	if err := refuseAtCut(ctx, "Acquire"); err != nil {
		return nil, err
	}
	return p.pool.Acquire(ctx)
}

// AcquireFunc runs fn with a pooled connection.
func (p *Pool) AcquireFunc(ctx context.Context, fn func(*pgxpool.Conn) error) error {
	if err := p.guard(ctx); err != nil {
		return err
	}
	if err := refuseAtCut(ctx, "AcquireFunc"); err != nil {
		return err
	}
	return p.pool.AcquireFunc(ctx, fn)
}

// AcquireAllIdle takes every idle connection the pool holds. Under a cut it takes none, as
// Acquire refuses one: its only caller is a test with no cut.
func (p *Pool) AcquireAllIdle(ctx context.Context) []*pgxpool.Conn {
	if err := p.guard(ctx); err != nil {
		return nil
	}
	if _, atCut := asof.CutFrom(ctx); atCut {
		return nil
	}
	return p.pool.AcquireAllIdle(ctx)
}

// CopyFrom streams rows into a table on a pooled connection.
func (p *Pool) CopyFrom(
	ctx context.Context,
	table pgx.Identifier,
	columns []string,
	source pgx.CopyFromSource,
) (int64, error) {
	if err := p.guard(ctx); err != nil {
		return 0, err
	}
	if err := refuseAtCut(ctx, "CopyFrom"); err != nil {
		return 0, err
	}
	return p.pool.CopyFrom(ctx, table, columns, source)
}

// SendBatch runs a batch on a pooled connection.
func (p *Pool) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	if err := p.guard(ctx); err != nil {
		return errBatchResults{err: err}
	}
	if cut, ok := asof.CutFrom(ctx); ok {
		return p.sendBatchAtCut(ctx, cut, batch)
	}
	return p.pool.SendBatch(ctx, batch)
}

// QueueExec queues sql with args into b; its error, wrapped in what as a statement sent alone
// would wrap it, is what b's Close returns when the statement is the first of b's to fail. One
// helper for every caller that pipelines statements, so a batch's statements report their errors
// alike.
func QueueExec(b *pgx.Batch, what, sql string, args ...any) {
	b.Queue(sql, args...).Fn = func(results pgx.BatchResults) error {
		if _, err := results.Exec(); err != nil {
			return fmt.Errorf("%s: %w", what, err)
		}
		return nil
	}
}

// Begin opens a transaction and marks the request as holding one.
func (p *Pool) Begin(ctx context.Context) (pgx.Tx, error) {
	if err := p.guard(ctx); err != nil {
		return nil, err
	}
	return p.begin(ctx, pgx.TxOptions{})
}

// BeginTx opens a transaction with options and marks the request as holding one.
func (p *Pool) BeginTx(ctx context.Context, options pgx.TxOptions) (pgx.Tx, error) {
	if err := p.guard(ctx); err != nil {
		return nil, err
	}
	return p.begin(ctx, options)
}

// begin is the guarded body both transaction entry points share: guard runs in the exported
// method, as it does in every exported method that hands out one of this pool's connections,
// so a refusal records the caller that asked for the transaction rather than one of this
// pool's own frames. A transaction with nothing to do at either end - no hold mark to clear and no
// BeforeCommit step to take - is handed on as pgx opened it: a trackedTx around it would only
// forward its Commit and Rollback. A transaction opened under a cut is read-only, whatever access
// mode options name, and binds its statements to that cut (cutTx), around whatever begin would
// hand on without one. A begin query that options name (pgx.TxOptions.BeginQuery) sets its own
// access mode, so under a cut the pool refuses it.
func (p *Pool) begin(ctx context.Context, options pgx.TxOptions) (pgx.Tx, error) {
	cut, atCut := asof.CutFrom(ctx)
	if atCut {
		if options.BeginQuery != "" {
			return nil, &RefusedAtCutError{Method: "BeginTx with BeginQuery", Cut: cut}
		}
		options.AccessMode = pgx.ReadOnly
	}
	tx, err := p.pool.BeginTx(ctx, options)
	if err != nil {
		return nil, err
	}
	release := hold(ctx)
	beforeCommit, _ := ctx.Value(beforeCommitKey{}).(BeforeCommit)
	if release != nil || beforeCommit != nil {
		tx = &trackedTx{Tx: tx, release: release, beforeCommit: beforeCommit}
	}
	if atCut {
		tx = &cutTx{Tx: tx, cut: cut}
	}
	return tx, nil
}

// BeforeCommit is a step every transaction a request opens takes just before its COMMIT, inside
// that transaction, so what it writes commits with the request's own write or not at all. An
// error from it rolls the transaction back, and Commit returns that error.
type BeforeCommit func(ctx context.Context, tx pgx.Tx) error

type beforeCommitKey struct{}

// WithBeforeCommit returns ctx carrying step, which every transaction this pool opens under ctx,
// or a context derived from it, takes before it commits (BeforeCommit). A keyed write marks its
// Idempotency-Key committed this way, in the transaction of the write itself (api/request_keys.go).
// A transaction already failed when its caller commits it skips the step: pgx answers that commit
// with its own rollback error, as it would without one.
func WithBeforeCommit(ctx context.Context, step BeforeCommit) context.Context {
	return context.WithValue(ctx, beforeCommitKey{}, step)
}

// WithoutBeforeCommit returns ctx with the step taken off, for a transaction of a request's that
// writes none of the request's own work: the document rooms' conditional-edit queue takes its
// bookkeeping transaction this way (docs.Service.admitConditionalEdit), since it commits before
// the request's write and a crash between the two must leave the key for the repeat to run rather
// than answer it KEY_COMMITTED for a write nobody made. The writing check's events log opens the
// transaction of each row with it (Store.InsertWritingCheckEvent): the row is the check's record
// of the request's write and no part of that write, so its transaction must not take the step
// that marks the request's key committed.
func WithoutBeforeCommit(ctx context.Context) context.Context {
	return context.WithValue(ctx, beforeCommitKey{}, BeforeCommit(nil))
}

// trackedTx clears the caller's mark however the transaction ends, and takes the caller's
// BeforeCommit step before it commits. Callers commit and then run a deferred rollback; the
// release absorbs that second call. Either part may be absent: a context the pool does not track
// has no mark, and one with no step commits as it is.
type trackedTx struct {
	pgx.Tx
	release      func()
	beforeCommit BeforeCommit
}

func (t *trackedTx) Commit(ctx context.Context) error {
	defer t.end()
	if t.beforeCommit != nil && t.Tx.Conn().PgConn().TxStatus() == 'T' {
		if err := t.beforeCommit(ctx, t.Tx); err != nil {
			_ = t.Tx.Rollback(ctx)
			return err
		}
	}
	return t.Tx.Commit(ctx)
}

func (t *trackedTx) Rollback(ctx context.Context) error {
	defer t.end()
	return t.Tx.Rollback(ctx)
}

// end clears the caller's mark, when the pool tracks one.
func (t *trackedTx) end() {
	if t.release != nil {
		t.release()
	}
}

type errRow struct {
	err error
}

func (r errRow) Scan(...any) error { return r.err }

// errBatchResults carries a refusal through the batch surface, which has no error return of
// its own: every result the caller reads is the refusal, and the refused batch begins no
// transaction.
type errBatchResults struct {
	err error
}

func (b errBatchResults) Exec() (pgconn.CommandTag, error) { return pgconn.CommandTag{}, b.err }
func (b errBatchResults) Query() (pgx.Rows, error)         { return nil, b.err }
func (b errBatchResults) QueryRow() pgx.Row                { return errRow{err: b.err} }
func (b errBatchResults) Close() error                     { return b.err }
func (b errBatchResults) Tx() pgx.Tx                       { return nil }
