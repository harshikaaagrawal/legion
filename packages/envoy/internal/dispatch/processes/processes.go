// Package processes is the registry of live envoy-dispatch server processes (INFRA-555, migration
// 0135): one server_processes row per process that serves requests, written once the process has
// bound its port and before it serves anything, kept alive by a heartbeat, and deleted once its
// HTTP drain has ended. Which rows are live is measured on the database's clock, never a process's
// own, since two hosts' clocks differ by whatever theirs do.
//
// The registry is also where a process refuses to start beside a live process whose signing key
// set does not share its own both ways (Register, ErrKeySetMismatch): a session cookie minted by
// one process is presented to another on the next request, and a key one of them does not hold
// signs that person out. A process with no DISPATCH_SIGNING_KEY signs with a key it minted in its
// own data dir, which no other process holds, so it is refused beside any live peer, and so is a
// pod rolled with a changed secret beside pods that hold only the old one. A refusal stands only
// beside a process that stays live: Register waits up to LiveWindow and one HeartbeatInterval for
// the refusing process to stop heartbeating, so a process restarted after a kill, whose dead row
// still counts as live for up to LiveWindow, starts once that row lapses.
//
// Each row also records what the decisions over the fleet read (migration 20261101030537): the
// document schema numbers the process reads and creates, which the document socket's admission
// takes (docs.Service.authorize), its embedder's identity, and whether it stores files in a bucket;
// and the owner lock protocol it serialises an owner's writers by (migration 20261115100924),
// which every owner lock's fleet read takes (store.LockOwner): a row at 0 counts there until it is
// deregistered or pruned (store.OwnerLockLegacyWindow, PruneAge), and its insert, an earlier
// build's registration or the return of its lapsed row, takes the owner lock gate (migration
// 20261115200014). It records too whether the process takes the Legion daemons' observations from
// their state events (LegionStateIntake, migration 20261118212431), which the Legion intake reads
// before it takes a project's starting point (EarlierLegionIntake), whether it reads an issue
// version that stores its spec's vector once whole (KeywordSpecVectors, migration 20261202072449),
// which the keyword table's pass reads before it narrows one (EarlierKeywordSpecVectors) and the
// pass's restore reads before it writes one whole again (NarrowingKeywordVersions), and whether it
// reads the excerpts a document owes from the document's owed row (ExcerptsOwedByDocument,
// migration 20261205112557), which a version write that owes its document reads
// (ExcerptsOwedByRow).
package processes

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sjawhar/envoy/internal/clock"
	"github.com/sjawhar/envoy/internal/dispatch/duty"
	"github.com/sjawhar/envoy/internal/dispatch/store"
)

// The registry's intervals. Variables rather than constants only so this package's serial tests,
// and cmd/dispatch's boot under DISPATCH_TEST_PROCESS_HEARTBEAT before anything reads them, can
// shorten them; nothing else sets them. A test of another package runs beside tests that read
// them, so a reader it needs on another window takes the window as a value of its own, as the API
// server's CI reconcile passes routes do (cireconcile.RecentPasses, cireconcile.Passes).
var (
	// HeartbeatInterval is how often a registered process stamps its row's heartbeat_at.
	HeartbeatInterval = 5 * time.Second
	// LiveWindow is how recent a heartbeat must be, by the database's now(), for its process to
	// count as live: three heartbeats, so one slow or lost update does not drop a process that
	// still serves.
	LiveWindow = 15 * time.Second
	// PruneAge is how old a heartbeat must be before the prune loop deletes its row: a process
	// that died without deregistering (killed, out of memory, its node lost) leaves its row
	// behind, and long past LiveWindow nothing reads it but the owner lock's fleet read, which
	// counts a row of an earlier build until it is pruned (store.OwnerLockLegacyWindow, the same
	// ten minutes).
	PruneAge = 10 * time.Minute
	// PruneInterval is the prune loop's period, and the period of its lease (duty.Exclusive).
	PruneInterval = time.Minute
)

// heartbeatTimeout bounds one heartbeat's transaction, well inside HeartbeatInterval so that a
// database that has stopped answering costs a heartbeat and not the loop: the next tick tries
// again. It runs on the wall clock whatever the registration's clock is (Instance.Clock), since
// what it bounds is a round trip to the database.
const heartbeatTimeout = 2 * time.Second

// registryLock is the transaction advisory lock Register takes before it reads the live rows, so
// two processes booting at once are serialised and the second one's read sees the first one's row.
// Every heartbeat takes it too, so a process whose heartbeat lapsed and a process registering
// meanwhile are serialised the same way (Registration.renew).
// It is a single 64-bit key ("DPROCREG"): every other single-key advisory lock of the server is
// either a hashtext, which Postgres widens from 32 bits and so never reaches this value, or one of
// three fixed keys of their own (the migration runner's 8150001 in store/store.go, the events'
// commit order "DISPATCH" in events/broker.go and the file backfill's "LEGION52" in
// files/backfill.go), and the two-key form other locks take is a key space of its own.
const registryLock int64 = 0x4450524F43524547

// pruneLease is the duty.Exclusive lease the prune loop runs under, so one process prunes per
// PruneInterval however many serve the database.
const pruneLease = "server-processes"

// ErrKeySetMismatch is Register refusing to start a process beside a live process whose signing
// key set does not share this process's both ways, or a heartbeat refusing to count a process that
// had dropped out of Live as live again beside one (Registration.Lost). The error wraps it and
// names the other process.
var ErrKeySetMismatch = errors.New("this process's signing key set does not match a live server process's")

// Instance is what a process registers: the build it serves, the keys it signs and verifies with,
// and what the decisions over the fleet read (migration 20261101030537); and the clock its own
// timers in the registry run on, which no row holds.
type Instance struct {
	// Commit is the legion commit the binary was stamped with, "" for an unstamped build.
	Commit string
	// DashboardBuild names the dashboard the process serves (routes.DashboardBuild), "" for none.
	DashboardBuild string
	// SigningKeys is the fingerprint of each key of the process's DISPATCH_SIGNING_KEY set
	// (auth.SigningKeys.Fingerprints), the current key first. It holds at least that one.
	SigningKeys []string
	// SchemaVersion is the document manifest version the process reads (pmdoc.SchemaVersion),
	// and SchemaCreatable the highest since among the elements it may create
	// (pmdoc.SchemaCreatable).
	SchemaVersion   int
	SchemaCreatable int
	// EmbedderIdentity is the identity of the process's embedder (embed.Embedder.Identity), ""
	// when it has none.
	EmbedderIdentity string
	// FileStore is whether the process stores uploaded files in a bucket.
	FileStore bool
	// Clock is the clock Register's wait between two admissions and the heartbeat's ticks run on;
	// nil means clock.Real(). Which rows are live is measured on the database's clock whatever it
	// is, so a test hands a clocktest.Fake and moves it past Register's give-up while a live peer
	// stays live by the database's now().
	Clock clock.Clock
}

// Process is one row of the registry.
type Process struct {
	// ID is the process's instance id, the row's primary key.
	ID             string
	Commit         string
	DashboardBuild string
	// SigningKeys is the process's key fingerprints, its current key first.
	SigningKeys []string
	StartedAt   time.Time
	HeartbeatAt time.Time
	// SchemaVersion, SchemaCreatable, EmbedderIdentity and FileStore are as the process
	// registered them (Instance). A process of a build that predates these columns writes none of
	// them, and its row holds each column's default: 0, 0, "" and null, which reads as false
	// (PredatesFleetColumns).
	SchemaVersion    int
	SchemaCreatable  int
	EmbedderIdentity string
	FileStore        bool
	// KeywordSpecVectors is how the process's build reads the keyword table's issue versions, as
	// admit wrote it: KeywordSpecVectors for this build, and 0, the column's default, for a build
	// before migration 20261202072449, which writes none.
	KeywordSpecVectors int
	// ExcerptsOwedByDocument is as the process registered it: ExcerptsOwedByDocument for a process
	// of this build. A process of a build before migration 20261205112557 writes no such column,
	// and its row holds null, which reads as false (ExcerptsOwedByRow).
	ExcerptsOwedByDocument bool
}

// PredatesFleetColumns reports whether p is a process of a build that predates the columns migration
// 20261101030537_server_processes_schema added, whose row holds their defaults: no build that
// registers them reads schema version 0. It names such a process where a decision reads it as one
// that registers nothing: the file store's, which counts it as having no bucket (Bucketless,
// cmd/dispatch's bucketlessProcesses). The document socket's admission reads its schema numbers
// as they stand, 0 and 0, so no page creates at or under what it reads and every page is
// read-only while it lives (docs.readSchemaFleet).
func (p Process) PredatesFleetColumns() bool { return p.SchemaVersion == 0 }

// Build names the build p serves: "commit " and its commit, "unstamped" for an unstamped build.
func (p Process) Build() string { return "commit " + cmp.Or(p.Commit, "unstamped") }

// Querier is what Live reads through: the shared pool, or a transaction its caller already holds.
type Querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// selectLive reads every row whose heartbeat is within the live window of the database's now(),
// the oldest process first.
const selectLive = `
	select instance::text, commit, dashboard_build, signing_keys, started_at, heartbeat_at,
		schema_version, schema_creatable, embedder_identity, coalesce(file_store, false), keyword_spec_vectors,
		coalesce(excerpts_owed_by_document, false)
	from server_processes
	where heartbeat_at > now() - make_interval(secs => $1)
	order by started_at, instance`

// LegionStateIntake is the Legion state intake this build registers in server_processes
// (legion_state_intake, migration 20261118212431_legion_events; admit): 1, a build that writes the
// Legion observations from each daemon's state events (legion.Intake) and reads a daemon's state
// whole only for a reason it logs. A row at 0, the column's default, is written by a build before
// this one, whose sampler reads each daemon's state whole every minute and writes its rows at its
// own clock. What the intake does while such a row is in the fleet (EarlierLegionIntake) is the
// rule of legion's startBlocked.
const LegionStateIntake = 1

// ExcerptsOwedByDocument is what this build registers in server_processes
// (excerpts_owed_by_document, migration 20261205112557_reference_excerpt_owed; admit): true, a
// build that reads the excerpts a document owes from the document's owed row
// (reference_excerpt_owed) as well as from each of its refs rows. A row at null, the column's
// default, is written by a build before this one, which reads them from each refs row alone; while
// one is live, a version that owes its document also sets each of its mention rows null
// (ExcerptsOwedByRow).
const ExcerptsOwedByDocument = true

// selectEarlierLegionIntake is the owner lock's fleet read of an earlier build
// (public.owner_lock_fleet_read, migration 20261115200014) on legion_state_intake: a row at 0 whose
// heartbeat is within $1 seconds of the database's now().
const selectEarlierLegionIntake = `
	select exists (
		select from server_processes
		where legion_state_intake = 0
			and heartbeat_at > now() - make_interval(secs => $1))`

// EarlierLegionIntake reports whether a process of a build before LegionStateIntake is in the
// fleet: a server_processes row at legion_state_intake 0 that has heartbeated within
// store.OwnerLockLegacyWindow of the database's now(), the window in which the owner lock counts a
// row of an earlier build, so until that row is deregistered or pruned (PruneAge).
func EarlierLegionIntake(ctx context.Context, pool *store.Pool) (bool, error) {
	return earlierInFleet(ctx, pool, selectEarlierLegionIntake, "read whether a Dispatch process of an earlier build is in the fleet")
}

// KeywordSpecVectors is how this build reads the keyword table's issue versions, which it
// registers in server_processes (keyword_spec_vectors, migration
// 20261202072449_search_text_versions_spec; admit): 1, a build that reads an issue version whose
// row stores its spec's vector once (a row search_text_versions_spec marks 'version') whole,
// through store.TextVersions.SQL(). A row at 0, the column's default, is written by a build before
// this one, which reads each row's stored search as the version's whole vector: it would rank a
// narrowed row's spec words at 0 and miss its phrases. So the keyword table's pass narrows no row
// while such a row is in the fleet (EarlierKeywordSpecVectors).
const KeywordSpecVectors = 1

// selectEarlierKeywordSpecVectors is the owner lock's fleet read of an earlier build
// (public.owner_lock_fleet_read, migration 20261115200014) on keyword_spec_vectors: a row at 0
// whose heartbeat is within $1 seconds of the database's now().
const selectEarlierKeywordSpecVectors = `
	select exists (
		select from server_processes
		where keyword_spec_vectors = 0
			and heartbeat_at > now() - make_interval(secs => $1))`

// RowQuerier is what EarlierKeywordSpecVectors reads through: the shared pool, or a transaction
// its caller already holds, as each batch of the keyword table's pass reads the fleet in its own
// transaction, after the lock on the fill's cursor row. earlierInFleet reads through it for
// EarlierLegionIntake's pool too.
type RowQuerier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// EarlierKeywordSpecVectors reports whether a process of a build before KeywordSpecVectors is in
// the fleet: a server_processes row at keyword_spec_vectors 0 that has heartbeated within
// store.OwnerLockLegacyWindow of the database's now(), the window in which the owner lock counts a
// row of an earlier build, so until that row is deregistered or pruned (PruneAge).
func EarlierKeywordSpecVectors(ctx context.Context, db RowQuerier) (bool, error) {
	return earlierInFleet(ctx, db, selectEarlierKeywordSpecVectors,
		"read whether a Dispatch process of a build that reads no narrowed keyword version is in the fleet")
}

// earlierInFleet answers query, an owner lock's fleet read of an earlier build on one column of
// server_processes (selectEarlierLegionIntake, selectEarlierKeywordSpecVectors), over
// store.OwnerLockLegacyWindow, through db; a failed read's error starts with what, which names
// the read.
func earlierInFleet(ctx context.Context, db RowQuerier, query, what string) (bool, error) {
	var earlier bool
	if err := db.QueryRow(ctx, query, store.OwnerLockLegacyWindow.Seconds()).Scan(&earlier); err != nil {
		return false, fmt.Errorf("%s: %w", what, err)
	}
	return earlier, nil
}

// Live returns the live processes: those whose last heartbeat is within LiveWindow of the
// database's now(), the oldest first.
func Live(ctx context.Context, db Querier) ([]Process, error) {
	rows, err := db.Query(ctx, selectLive, LiveWindow.Seconds())
	if err != nil {
		return nil, fmt.Errorf("read the live server processes: %w", err)
	}
	defer rows.Close()
	var live []Process
	for rows.Next() {
		var p Process
		if err := rows.Scan(&p.ID, &p.Commit, &p.DashboardBuild, &p.SigningKeys, &p.StartedAt, &p.HeartbeatAt,
			&p.SchemaVersion, &p.SchemaCreatable, &p.EmbedderIdentity, &p.FileStore, &p.KeywordSpecVectors,
			&p.ExcerptsOwedByDocument); err != nil {
			return nil, fmt.Errorf("read the live server processes: %w", err)
		}
		live = append(live, p)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read the live server processes: %w", err)
	}
	return live, nil
}

// Bucketless returns the live processes (Live) with no bucket: each one started without
// DISPATCH_FILE_STORE_BUCKET, or of a build that predates the fleet columns (PredatesFleetColumns),
// which registers no file_store and so reads as having none. The oldest comes first.
func Bucketless(ctx context.Context, db Querier) ([]Process, error) {
	live, err := Live(ctx, db)
	if err != nil {
		return nil, err
	}
	var bucketless []Process
	for _, process := range live {
		if !process.FileStore {
			bucketless = append(bucketless, process)
		}
	}
	return bucketless, nil
}

// NarrowingKeywordVersions returns the live processes (Live) of a build that reads a narrowed issue
// version of the keyword table whole, KeywordSpecVectors or later, whose keyword fill runs the pass
// that narrows them: the pass's restore (textversions.RestoreSpecVectors) names them when it
// refuses. A row of an earlier build, at the column's default 0, is not among them. The oldest
// comes first.
func NarrowingKeywordVersions(ctx context.Context, db Querier) ([]Process, error) {
	live, err := Live(ctx, db)
	if err != nil {
		return nil, err
	}
	var narrowing []Process
	for _, process := range live {
		if process.KeywordSpecVectors >= KeywordSpecVectors {
			narrowing = append(narrowing, process)
		}
	}
	return narrowing, nil
}

// selectExcerptsOwedByRow is ExcerptsOwedByRow's read: whether a row whose heartbeat is within $1
// seconds of the database's now(), the live window Live reads, holds excerpts_owed_by_document
// other than true.
const selectExcerptsOwedByRow = `
	select exists (
		select from server_processes
		where excerpts_owed_by_document is not true
			and heartbeat_at > now() - make_interval(secs => $1))`

// ExcerptsOwedByRow reports whether a live process (one Live returns) is of a build that reads
// the excerpts a document owes from each of its refs rows alone (a null excerpt_version), not from
// the document's owed row (reference_excerpt_owed): one that registers no
// excerpts_owed_by_document, a build before migration 20261205112557, whose row holds null. While
// one lives, a version that owes its document also sets each of its mention rows null (docs'
// replaceVersionRefs, refs.ClearExcerpts), so such a process serves no excerpt of an older version
// and its reconciliation finds the document.
func ExcerptsOwedByRow(ctx context.Context, db Querier) (bool, error) {
	rows, err := db.Query(ctx, selectExcerptsOwedByRow, LiveWindow.Seconds())
	if err != nil {
		return false, fmt.Errorf("read whether a live server process owes excerpts by row: %w", err)
	}
	byRow, err := pgx.CollectExactlyOneRow(rows, pgx.RowTo[bool])
	if err != nil {
		return false, fmt.Errorf("read whether a live server process owes excerpts by row: %w", err)
	}
	return byRow, nil
}

// Registration is this process's row in the registry, kept live by a heartbeat until Deregister.
type Registration struct {
	// ID is the row's instance id.
	ID string
	// instance is what the row holds, kept so a heartbeat that finds the row gone can write it
	// again: what it was registered with, and the schema numbers RefreshSchema last wrote. mu
	// guards it, since RefreshSchema runs on the schema installer's goroutine and the heartbeat
	// on its own.
	mu       sync.Mutex
	instance Instance
	// pool is the registry's own one-connection pool, which Register opens and Deregister closes
	// (Register says why it is not the shared pool).
	pool    *pgxpool.Pool
	stop    context.CancelFunc
	stopped chan struct{}
	// lost carries the heartbeat's refusal (Lost); it holds one value and is sent at most once.
	lost chan error
}

// Register records this process in the registry and starts its heartbeat, unless a live process's
// signing key set does not share this one's: then it records nothing and returns an error wrapping
// ErrKeySetMismatch. Sharing means both ways: the other process's current key (the one its new
// cookies are signed with) is among this process's keys, and this process's current key is among
// the other's, so a cookie either one mints verifies on the other. "K1 K0" beside "K0 K1" shares;
// a process that minted a key of its own beside any other does not.
//
// A refusal stands only beside a process that stays live. A process killed without deregistering
// (SIGKILL, out of memory, its node lost) leaves a row that counts as live for up to LiveWindow
// after its last heartbeat, and a process started in that window with another key set - a dev
// sign-in server restarted after a kill, since its key is minted per process, or a pod replaced
// with a changed secret - would be refused by a process that no longer runs. So Register waits
// (waitForAdmission): a refusal is logged at WARN, naming the refusing process, and the admission
// is tried again every HeartbeatInterval until it is admitted, once the refusing rows have
// lapsed, or until LiveWindow and one HeartbeatInterval have passed since the first refusal, which
// a live process outlasts by heartbeating every HeartbeatInterval: then Register returns that last
// refusal. The caller serves nothing meanwhile, since it serves only once Register returns, and
// ctx ending ends the wait with ctx's error.
//
// Each admission is one transaction under registryLock (admit), so two processes booting at once
// are serialised: the second reads the first's row and is refused if the two do not share. A row
// whose heartbeat is older than LiveWindow is a process gone, and refuses nothing; should that
// process resume, its heartbeat checks its keys against this one before it counts as live again
// (Registration.renew).
//
// The registry's statements, the heartbeat above all, run on a pool of one connection of its own,
// opened here from the shared pool's configuration and closed by Deregister. Not the shared pool,
// for two reasons. A heartbeat queued behind sixteen requests that wait on one writer's lock is a
// heartbeat that lands late, and three late ones make a process that still serves look gone. And
// cmd/dispatch's shutdown decides that the database has stopped answering from the shared pool's
// connections (store.Pool.Use): a heartbeat timing out there every few seconds hands a connection
// back each time, which reads as a database still answering, and the process would never exit.
func Register(ctx context.Context, pool *store.Pool, instance Instance) (*Registration, error) {
	if len(instance.SigningKeys) == 0 {
		return nil, errors.New("register this server process: it names no signing key")
	}
	config := pool.Config()
	config.MaxConns = 1
	config.MinConns = 0
	config.MinIdleConns = 0
	own, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("open the server process registry's pool: %w", err)
	}
	id := uuid.NewString()
	clk := cmp.Or[clock.Clock](instance.Clock, clock.Real())
	if err := waitForAdmission(ctx, clk, own, id, instance); err != nil {
		own.Close()
		return nil, err
	}
	beating, stop := context.WithCancel(context.Background())
	registration := &Registration{ID: id, instance: instance, pool: own, stop: stop, stopped: make(chan struct{}), lost: make(chan error, 1)}
	go registration.heartbeat(beating, clk)
	return registration, nil
}

// waitForAdmission is Register's wait: tryRegister every HeartbeatInterval until it admits the
// process, or until LiveWindow and one HeartbeatInterval have passed since its first refusal, when
// that last refusal is returned. Both spans are read on clk, the registration's clock
// (Instance.Clock); whether a refusing row is still live is the database's clock's to say. A
// refusal naming another process than the one before is logged again, so the log names every
// process the wait was on.
//
// ctx ending ends the wait with an error wrapping ctx's error, whether it ends between two tries
// or during one. A try's own error does not always carry it: when ctx ends while a statement is
// being written, pgx's context watcher sets a deadline on the socket and the statement fails with
// the write's error ("write failed: … i/o timeout", pgproto3's writeError), which wraps no context
// error (TestRegistersWaitEndsWithItsContext, CI run 43596122521). So a try
// that fails once ctx has ended returns an error wrapping both ctx's error and the try's: a caller
// tells a stop from a failure by ctx's error - cmd/dispatch logs a SIGTERM during the wait as a
// clean stop - and the log still reads what the statement hit.
func waitForAdmission(ctx context.Context, clk clock.Clock, pool *pgxpool.Pool, id string, instance Instance) error {
	var giveUp time.Time
	logged := ""
	for {
		refusal, err := tryRegister(ctx, pool, id, instance)
		if err != nil {
			if ctx.Err() != nil && !errors.Is(err, ctx.Err()) {
				return fmt.Errorf("register this server process: %w: %w", ctx.Err(), err)
			}
			return fmt.Errorf("register this server process: %w", err)
		}
		if refusal == nil {
			return nil
		}
		now := clk.Now()
		if giveUp.IsZero() {
			giveUp = now.Add(LiveWindow + HeartbeatInterval)
		}
		if !now.Before(giveUp) {
			return refusal
		}
		if refusal.Error() != logged {
			logged = refusal.Error()
			slog.Warn("dispatch: a live server process refuses this one's signing keys; waiting for its heartbeat to lapse, as a process killed without deregistering lets it, before this one refuses to start",
				"instance", id, "refusal", refusal, "gives_up_in", giveUp.Sub(now).Round(time.Millisecond))
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("register this server process: %w", ctx.Err())
		case <-clk.After(HeartbeatInterval):
		}
	}
}

// tryRegister is one admission of Register, in its own transaction under registryLock: admit's
// refusal, nil once the row is written, and an error when no decision was reached.
func tryRegister(ctx context.Context, pool *pgxpool.Pool, id string, instance Instance) (refusal error, err error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	// A no-op once the transaction has committed.
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(ctx, `select pg_advisory_xact_lock($1)`, registryLock); err != nil {
		return nil, err
	}
	if refusal, err := admit(ctx, tx, id, instance); refusal != nil || err != nil {
		return refusal, err
	}
	return nil, tx.Commit(ctx)
}

// admit is the registry's admission check, made in tx under registryLock, which its caller holds:
// against every live process but id itself, it returns the refusal of the first whose key set does
// not share instance's (keySetsShared) and writes nothing; when each shares, it writes id's row as
// instance, or, where the row is there already (a lapsed heartbeat, Registration.renew), stamps its
// heartbeat. The second result is a failure to reach a decision. The caller commits.
//
// The row names this build's owner lock protocol, store.OwnerLockProtocol, which no Instance
// carries: the column's default, 0, is an earlier build's, whose insert takes the owner lock gate
// and stamps the earlier build's mark (migration 20261115200014), which a registration of this
// build must never do. It names this build's Legion state intake, LegionStateIntake, as well: the
// column's default, 0, is an earlier build's, which legion's startBlocked reads
// (EarlierLegionIntake). So too this build's reading of the keyword table's issue versions,
// KeywordSpecVectors, whose default, 0, is an earlier build's (EarlierKeywordSpecVectors). And it
// names ExcerptsOwedByDocument, which no Instance carries either: the column's default, null, is
// an earlier build's, which a version that owes its document reads (ExcerptsOwedByRow).
func admit(ctx context.Context, tx pgx.Tx, id string, instance Instance) (refusal error, err error) {
	live, err := Live(ctx, tx)
	if err != nil {
		return nil, err
	}
	for _, peer := range live {
		if peer.ID == id {
			// A lapsed row Live still counts by the transaction's now() (Registration.renew).
			continue
		}
		if err := keySetsShared(peer, instance.SigningKeys); err != nil {
			return err, nil
		}
	}
	if _, err := tx.Exec(ctx, `
		insert into server_processes (instance, commit, dashboard_build, signing_keys,
			schema_version, schema_creatable, embedder_identity, file_store, owner_lock_protocol,
			legion_state_intake, keyword_spec_vectors, excerpts_owed_by_document)
		values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
		on conflict (instance) do update set heartbeat_at = now()`,
		id, instance.Commit, instance.DashboardBuild, instance.SigningKeys,
		instance.SchemaVersion, instance.SchemaCreatable, instance.EmbedderIdentity, instance.FileStore,
		store.OwnerLockProtocol, LegionStateIntake, KeywordSpecVectors, ExcerptsOwedByDocument); err != nil {
		return nil, err
	}
	return nil, nil
}

// rotationAdvice is what every refusal tells the operator to do.
const rotationAdvice = "give every server process the same DISPATCH_SIGNING_KEY (a process started without one " +
	"signs with a key of its own from its data dir, which no other process holds); to rotate the key, first add " +
	"the new key second to every process's setting and roll them all, then move it first and roll again"

// keySetsShared reports why peer and a process signing with mine (its current key first) cannot
// serve side by side, or nil when they can.
func keySetsShared(peer Process, mine []string) error {
	if len(peer.SigningKeys) == 0 || !slices.Contains(mine, peer.SigningKeys[0]) {
		return fmt.Errorf("%w: live server process %s (%s) signs its cookies with a key this process does not hold: %s",
			ErrKeySetMismatch, peer.ID, describe(peer), rotationAdvice)
	}
	if !slices.Contains(peer.SigningKeys, mine[0]) {
		return fmt.Errorf("%w: live server process %s (%s) does not hold the key this process would sign its cookies with: %s",
			ErrKeySetMismatch, peer.ID, describe(peer), rotationAdvice)
	}
	return nil
}

// describe is how a refusal names the other process beyond its id: its build and its start.
func describe(peer Process) string {
	return fmt.Sprintf("%s, started %s", peer.Build(), peer.StartedAt.UTC().Format(time.RFC3339))
}

// heartbeat stamps the row's heartbeat_at every HeartbeatInterval of clk, the registration's clock
// (Instance.Clock, clock.Real() where that is nil), until ctx ends. It runs for as long as the
// process serves, through its HTTP drain, so a draining process counts as live until its last
// request is answered and Deregister ends it. It ends early, once, when a beat refuses to count
// this process as live again (beat); Lost delivers that refusal. Its ticks are a clock.Ticker's,
// which come as a time.Ticker's do: a beat that overran its period is followed at once by the tick
// it overran, and only the ones after it are dropped.
func (r *Registration) heartbeat(ctx context.Context, clk clock.Clock) {
	defer close(r.stopped)
	ticks := clock.NewTicker(clk, HeartbeatInterval, false)
	defer ticks.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticks.C():
			ticks.Took()
			if refusal := r.beat(ctx); refusal != nil {
				r.lost <- refusal
				return
			}
			ticks.Next()
		}
	}
}

// Lost delivers, at most once, the error wrapping ErrKeySetMismatch with which a heartbeat refused
// to count this process as live again beside a live process whose key set it does not share
// (beat). The heartbeat has stopped by then and recorded nothing: the process no longer counts as
// live, and must stop serving, since each of the two would refuse the cookies the other mints.
func (r *Registration) Lost() <-chan error { return r.lost }

// beat is one heartbeat, bounded by heartbeatTimeout. It returns the refusal renew reports, and
// nil otherwise. A failure is logged and the next tick tries again; a process whose heartbeats
// keep failing for LiveWindow drops out of Live while it still serves, which is the cost of a
// registry measured on the database's clock, and renew checks its keys again before it counts as
// live once more.
func (r *Registration) beat(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, heartbeatTimeout)
	defer cancel()
	refusal, err := r.renew(ctx)
	if err != nil {
		if !errors.Is(err, context.Canceled) {
			slog.Error("dispatch: server process heartbeat", "instance", r.ID, "error", err)
		}
		return nil
	}
	return refusal
}

// renew is beat's transaction, under registryLock. A row still live is stamped and nothing else is
// read: the key check was made when it was registered or last rejoined, and every process that
// registered since has checked its keys against this one. A row that had dropped out of Live -
// the process frozen, or cut from the database, for longer than LiveWindow - or that is gone,
// pruned after PruneAge, is a process that any registrant meanwhile counted as gone, so renew
// makes Register's check again (admit) before it writes the row: against every live process, it
// rejoins (logged at WARN) when each shares this process's key set, and otherwise records nothing
// and returns the refusal, the first result. The second is a failure to reach a decision.
//
// Whether the row is live is measured with clock_timestamp() read after the lock is held, not the
// transaction's now(). A registrant measures liveness with its own transaction's now(), which is
// never later than the moment this transaction acquires the lock the registrant held, so a row the
// registrant counted as gone is one this transaction counts as lapsed too: a process never stamps
// itself live again past a registrant that did not check its keys against it.
//
// It takes the registry pool's one connection, for its transaction, and then r.mu, to read the
// instance it rejoins with. That is the one order the two are taken in, and RefreshSchema takes
// them in it as well.
func (r *Registration) renew(ctx context.Context) (refusal error, err error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	// A no-op once the transaction has committed.
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(ctx, `select pg_advisory_xact_lock($1)`, registryLock); err != nil {
		return nil, err
	}
	var live bool
	err = tx.QueryRow(ctx, `
		select heartbeat_at > clock_timestamp() - make_interval(secs => $2)
		from server_processes where instance = $1`, r.ID, LiveWindow.Seconds()).Scan(&live)
	gone := errors.Is(err, pgx.ErrNoRows)
	if err != nil && !gone {
		return nil, err
	}
	if live {
		if _, err := tx.Exec(ctx, `update server_processes set heartbeat_at = now() where instance = $1`, r.ID); err != nil {
			return nil, err
		}
		return nil, tx.Commit(ctx)
	}
	r.mu.Lock()
	instance := r.instance
	r.mu.Unlock()
	refusal, err = admit(ctx, tx, r.ID, instance)
	if err != nil {
		return nil, err
	}
	if refusal != nil {
		return fmt.Errorf("this server process's heartbeat lapsed, and it cannot count as live again: %w", refusal), nil
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	row := "lapsed"
	if gone {
		row = "gone"
	}
	slog.Warn("dispatch: this server process's heartbeat had lapsed; it shares its signing keys with every live server process and rejoined the registry",
		"instance", r.ID, "row", row)
	return nil, nil
}

// RefreshSchema writes the document schema numbers current answers - the version this process
// reads and the highest since among the elements it may create (pmdoc.SchemaVersion,
// pmdoc.SchemaCreatable) - into this process's row, where they differ from what the row holds.
// The row is written once at Register, and a reinstall of the store's schema can move either
// number while the process runs: a type migration the store takes, at or below this build's
// version, moves the version it installs, and a type the store adds or retires moves what it may
// create. Every process's document socket admission reads the rows (docs.readSchemaFleet), this
// process's own among them, so the server refreshes the row on each reinstall that moved the
// schema, before it closes its document sockets, and the reconnects are admitted against the
// numbers it serves now. current is called under the registration's lock, so of two refreshes
// that race the one that read last writes last.
//
// The registry's pool holds one connection, and this takes it before r.mu, which is the order
// renew takes the two: renew begins its transaction on that connection and only then reads
// r.instance under r.mu, so a refresh holding r.mu while it waited for the connection would
// wait on a heartbeat that waits on it. Both waits would then run out - the heartbeat at
// heartbeatTimeout, holding the registry's advisory lock all the while, so every other process
// misses a beat - and the numbers this writes would stay stale until the next switch.
func (r *Registration) RefreshSchema(ctx context.Context, current func() (version, creatable int)) error {
	conn, err := r.pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("refresh this server process's schema numbers: %w", err)
	}
	defer conn.Release()
	r.mu.Lock()
	defer r.mu.Unlock()
	version, creatable := current()
	if version == r.instance.SchemaVersion && creatable == r.instance.SchemaCreatable {
		return nil
	}
	if _, err := conn.Exec(ctx, `
		update server_processes set schema_version = $2, schema_creatable = $3 where instance = $1`,
		r.ID, version, creatable); err != nil {
		return fmt.Errorf("refresh this server process's schema numbers: %w", err)
	}
	r.instance.SchemaVersion, r.instance.SchemaCreatable = version, creatable
	return nil
}

// Deregister stops the heartbeat, deletes the row and closes the registry's pool. It is called
// once the process's HTTP drain has ended, and at most once.
func (r *Registration) Deregister(ctx context.Context) error {
	r.stop()
	<-r.stopped
	defer r.pool.Close()
	if _, err := r.pool.Exec(ctx, `delete from server_processes where instance = $1`, r.ID); err != nil {
		return fmt.Errorf("deregister server process %s: %w", r.ID, err)
	}
	return nil
}

// RunPrune deletes, every PruneInterval until ctx ends, the rows whose heartbeat is older than
// PruneAge by the database's clock: what processes that died without deregistering left behind.
// Each pass runs under pruneLease, so one process prunes per period however many serve the
// database. The ticks are duty.RunLeased's, a ticker's: the first one interval after the call,
// then one each interval; the first tick a pass overran comes at once with the moment it was due,
// and only the ones after it are dropped.
func RunPrune(ctx context.Context, pool *store.Pool, leases duty.Leases) {
	duty.RunLeased(ctx, leases, pruneLease, PruneInterval, duty.TickAfterInterval, func(ctx context.Context) {
		pruned, err := prune(ctx, pool)
		if err != nil {
			slog.Warn("dispatch: prune the server process registry", "error", err)
		} else if pruned > 0 {
			slog.Info("dispatch: pruned server processes gone without deregistering", "rows", pruned)
		}
	})
}

// prune is one pass of RunPrune.
func prune(ctx context.Context, pool *store.Pool) (int64, error) {
	tag, err := pool.Exec(ctx, `delete from server_processes where heartbeat_at < now() - make_interval(secs => $1)`,
		PruneAge.Seconds())
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}
