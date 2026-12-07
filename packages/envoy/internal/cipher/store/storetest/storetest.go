// Package storetest gives each Postgres-backed broker test a migrated database of its own on the
// BROKER_TEST_DATABASE_URL server, dropped when the test ends. Every broker package's tests run
// against one server at once, and the poller's passes act on every row of their tables, so tests
// that shared tables would act on each other's rows; with a database per test no test can see
// another's rows, in its own package, a sibling package, or a concurrent run of either.
//
// Each test's database is a file copy of a template migrated once per login and migration set on
// the server (template), so a test pays one create database, not the broker's whole migration set.
// A database of its own also gives each test its own copy of the broker's database-wide advisory
// locks: Migrate's lock (store.go's lockAndPin) and the serving beat's (enroll's servingLock). In
// one shared database, every test's migration, every broker's boot and every beat waited for those
// of every other test of every package of the run, and the tests of a package could not run at
// once.
//
// The daemon's testpg makes a template of the test binary's own and drops it, and its clones, in
// the package's TestMain. Dispatch's storetest does the same for a template its package makes of
// its own (OpenFrom's, a Filled's), but Open's template is its login's on the server, one per
// login and migration set, as this harness's is. This harness differs from Dispatch's in two
// ways:
//   - Nothing drops the template, where a process that builds Dispatch's Open template drops each
//     other dispatch_shared_v1_ template of its login that no running test process holds, and
//     never a broker_template_ one: every broker test binary of a run, and of every later run of
//     the same migration set on that server, that connects as one login copies that login's one
//     template, so no binary owns it, and none could drop it while another copies it. There is one
//     template per login and migration set, owned by that login, because Postgres copies a
//     database only for its owner, for a superuser, or where the database is marked a template,
//     and a copy keeps its template's owner of schema and tables: another login's template refuses
//     the copy, and even marked a template it hands the copy a schema and tables that login owns.
//     CI gives each job a server of its own. A server that outlives runs (a dev box's) keeps one
//     template per login and migration set, which drop database reclaims when no run is using it.
//     The name comes from the embedded migration files (store.MigrationsDigest) and the login
//     alone, so a change to how Migrate applies them that leaves the files as they are reuses the
//     template the earlier code built; drop it there to build it again.
//   - A test drops its own database in its own cleanup and waits for the drop's checkpoint, where
//     Dispatch's drops run in the background and its TestMain waits for them: no package of the
//     broker needs a TestMain for its databases, so nothing would wait for a drop left running.
//
// This harness owns one admin pool per test binary for BROKER_TEST_DATABASE_URL: that login and
// database outlive the binary. Calls to testdb.DatabaseOn use direct connections so they cannot
// keep a temporary login or admin database open.
//
// A test binary that -timeout ends leaves the databases of the tests it was running behind
// (broker_test_<hex>), as every harness here does on a kill; on a long-lived server they are
// dropped by hand when no run is going (docs/testing.md, "A database a Go test creates").
//
// It also writes the rows only a database writer other than the broker could (Exec,
// ForgeRequestSignature, CopyAsOtherKind), for the tests that pin what a release or an
// authentication refuses. It is an ordinary package rather than a _test.go file so every broker
// package can import it.
package storetest

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sjawhar/envoy/internal/cipher/record"
	"github.com/sjawhar/envoy/internal/cipher/store"
	"github.com/sjawhar/envoy/internal/testpg/testdb"
	"github.com/sjawhar/envoy/internal/testwait"
)

// DatabaseURLEnv names the Postgres server the broker's tests run against.
const DatabaseURLEnv = "BROKER_TEST_DATABASE_URL"

// serverURL is the DatabaseURLEnv server every database here is made on, skipping t when the
// variable is unset: a run with no server is skipped rather than failed, which is the contract
// URL, Open and DatabaseURL all state. Every connect to it, and to each URL made from it, waits
// until the test binary's deadline (testdb.WithConnectDeadline), not pgx's default, which is two
// minutes in a pool and no bound through pgx.Connect.
func serverURL(t testing.TB) string {
	t.Helper()
	return testdb.WithConnectDeadline(t, rawServerURL(t))
}

func rawServerURL(t testing.TB) string {
	t.Helper()
	raw := os.Getenv(DatabaseURLEnv)
	if raw == "" {
		t.Skip(DatabaseURLEnv + " must be set to run Postgres-backed broker tests")
	}
	return raw
}

var openAdminPool = sync.OnceValues(func() (*testdb.AdminPool, error) {
	return testdb.OpenAdminPool(os.Getenv(DatabaseURLEnv))
})

func adminPool(t testing.TB) *testdb.AdminPool {
	t.Helper()
	rawServerURL(t)
	pool, err := openAdminPool()
	if err != nil {
		t.Fatalf("open the broker test admin pool: %v", err)
	}
	return pool
}

// testSchema is the schema the template's tables are migrated into, and every clone's connection
// string names as its search_path.
const testSchema = "broker_test"

// templates holds, by the server's URL less its connect bound (testdb.ServerKey), which each
// test's URL carries a value of its own for, the one call (sync.OnceValues) that finds or makes
// the template of that URL's login and migration set, so a test process asks the server once. A
// URL of another login is another key, so each login's call finds that login's own template.
var templates sync.Map

// templateLockKey is the session advisory lock a process takes when it finds no valid template
// for its login (template). It looks again under the lock because another process may have
// finished the template in the meantime. If it is still missing or invalid, the process drops
// any invalid template, sweeps its login's unfinished builds, and builds the template. A database
// of the template's name appears only through the rename that ends a build, so a valid one is
// complete and is used without the lock.
// Every broker test binary of a run, and of every other run on the server, whatever its login,
// may ask at once.
// Postgres keeps an advisory lock per database, so the lock is taken on a connection to the
// server's postgres database (lockDatabase), whatever database the server's URL names, and under
// the same key for every login: two binaries that name the same server through different
// databases, or as different logins, take the one lock. Builds are swept per login: the sweep of
// unfinished builds below drops only builds of its own login. The sweep runs under the server's
// one template lock, which every build takes, so no other process starts a build while it runs.
// If a holder never releases the lock, the shared wait (takeTemplateLock) fails naming the lock
// 30 s before the test binary's deadline, not at go test's alarm.
const templateLockKey = "envoy broker storetest template"

// lockDatabase is the database of the server templateLockKey is taken in: one every Postgres
// server has, which the template is never copied from (a database a session is connected to
// cannot be a template's source, so template1 would be the wrong one).
const lockDatabase = "postgres"

// template is the name of the database every test's own database is copied from: the template of
// the server URL's login and migration set, broker_template_<16 hex digits of
// store.MigrationsDigest>_<loginKey of the login>, owned by that login (a copy of a database
// another login owns is refused, the package comment says why), migrated once by the first
// process of that login to ask and left on the server for the next run of the same migration set.
// It uses that database without the lock when it exists and is valid (datconnlimit <> -2).
// Otherwise it takes templateLockKey through the shared wait (takeTemplateLock), whose give-up
// fails t naming the lock, and looks again. If there is still no valid template, it drops any
// invalid template and sweeps the login's unfinished builds. It builds under a separate name,
// migrates it and closes it to connections (a database anyone is connected to cannot be copied).
// Only then does it rename the build to the template's name.
func template(t testing.TB, raw string) string {
	t.Helper()
	entry, _ := templates.LoadOrStore(testdb.ServerKey(raw), sync.OnceValues(func() (string, error) { return makeTemplate(raw) }))
	name, err := entry.(func() (string, error))()
	if err != nil {
		t.Fatalf("broker test template database: %v", err)
	}
	return name
}

// loginKey is the first 12 hex digits of the SHA-256 of login, the part of the template's name,
// and of its builds' names, that is the login's own. The login's name itself would not do: it may
// hold any character and run to 63 bytes, the most a Postgres identifier holds, where its hash
// keeps both names identifier-safe and bounded: broker_template_<16 hex>_<12 hex> is 45 bytes,
// and a build's broker_template_build_<12 hex>_<16 hex> (testdb.NewDatabaseName) is 51.
func loginKey(login string) string {
	sum := sha256.Sum256([]byte(login))
	return hex.EncodeToString(sum[:6])
}

// makeTemplate finds or makes the template of raw's login and migration set, as template says, and
// answers its name. It has no t: template calls it once per server URL (templates) for every test
// that asks, so it answers what failed as an error, which template fails its test with, the
// give-up of its wait for templateLockKey (takeTemplateLock) among them.
func makeTemplate(raw string) (string, error) {
	digest, err := store.MigrationsDigest()
	if err != nil {
		return "", err
	}
	server, err := url.Parse(raw)
	if err != nil {
		// url.Parse's error, and the error it wraps, can quote the URL's password, so none of it is printed.
		return "", fmt.Errorf("%s does not parse", DatabaseURLEnv)
	}
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, testdb.DatabaseURL(*server, lockDatabase))
	if err != nil {
		return "", fmt.Errorf("connect to the %s database of the template's server: %w", lockDatabase, err)
	}
	defer conn.Close(ctx)
	// The login is the one every database made below is owned by, and every copy is made as.
	var login string
	if err := conn.QueryRow(ctx, "select current_user").Scan(&login); err != nil {
		return "", fmt.Errorf("read the login of the template's server: %w", err)
	}
	key := loginKey(login)
	name := "broker_template_" + digest[:16] + "_" + key
	builds := "broker_template_build_" + key
	// An interrupted drop database leaves its row with datconnlimit = -2 (Postgres 16, and 15.4,
	// 14.9, 13.12, 12.16 and 11.21). find treats that invalid database as missing and returns "".
	find := func() (string, error) {
		var exists bool
		if err := conn.QueryRow(ctx, "select exists (select from pg_database where datname = $1 and datconnlimit <> -2)", name).Scan(&exists); err != nil {
			return "", fmt.Errorf("look for the template: %w", err)
		}
		if !exists {
			return "", nil
		}
		return name, nil
	}
	// A database of the template's name appears only through the rename that ends a build, so a
	// valid one is complete and is used without the lock. An interrupted drop leaves an invalid
	// one, which find skips and the build under the lock replaces.
	if found, err := find(); err != nil || found != "" {
		return found, err
	}
	if err := takeTemplateLock(conn); err != nil {
		return "", err
	}
	// The lock is the connection's: closing the connection releases it whatever happens below.
	// Another process of the login may have finished the template between the look above and the
	// lock.
	if found, err := find(); err != nil || found != "" {
		return found, err
	}
	drop := func(database string) error {
		_, err := conn.Exec(ctx, "drop database if exists "+pgx.Identifier{database}.Sanitize()+" with (force)")
		return err
	}
	// No valid template exists under the template lock, so any database of this name was left
	// invalid by an interrupted drop. Postgres refuses to copy it or connect to it, and its name
	// would block the final rename.
	if err := drop(name); err != nil {
		return "", fmt.Errorf("drop the invalid template %s: %w", name, err)
	}
	// A build can remain on the server if its process died before renaming it, a build step failed
	// while its process lived on, or the connection holding the lock was lost. Sweep only databases
	// this login owns that bear its builds' name. Only the owner or a superuser can drop a database,
	// and another login's leftover is that login's to drop when it next builds.
	rows, err := conn.Query(ctx, `select datname from pg_database
		where datdba = (select oid from pg_roles where rolname = current_user) and starts_with(datname, $1)`, builds+"_")
	if err != nil {
		return "", fmt.Errorf("list unfinished template builds: %w", err)
	}
	leftovers, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return "", fmt.Errorf("list unfinished template builds: %w", err)
	}
	// testdb.Drop tries again while a session keeps the build, until its context ends. makeTemplate
	// has no t, so the sweep's drops end where takeTemplateLock's wait gives up, at the test
	// binary's deadline less the margin (testwait.MainGiveUpAt), and a build a client never stops
	// reconnecting to fails the test that asked for the template, naming its backends, before go
	// test's alarm. Under -timeout 0 they have no end, as that wait has none.
	sweep, cancel := ctx, func() {}
	if end, bounded := testwait.MainGiveUpAt(); bounded {
		sweep, cancel = context.WithDeadline(ctx, end)
	}
	defer cancel()
	for _, leftover := range leftovers {
		if err := testdb.Drop(sweep, conn, leftover); err != nil {
			return "", fmt.Errorf("drop the unfinished template build %s: %w", leftover, err)
		}
	}
	build, err := testdb.NewDatabaseName(builds)
	if err != nil {
		return "", err
	}
	if _, err := conn.Exec(ctx, "create database "+build+" strategy file_copy"); err != nil {
		return "", fmt.Errorf("create the template build: %w", err)
	}
	// The migrations run as production's do, with JIT off. Each copy of the template takes the
	// setting itself (testdb.DatabaseOn), since a copy does not keep its template's settings.
	if _, err := conn.Exec(ctx, testdb.WithoutJIT(build)); err != nil {
		return "", fmt.Errorf("turn JIT off in the template build: %w", err)
	}
	if err := migrateTemplate(ctx, server, build); err != nil {
		return "", err
	}
	// The terminate ends only client sessions, since the login that builds can be one that is not a
	// superuser, and Postgres refuses such a login the end of an autovacuum worker, which has no role,
	// unless it holds pg_signal_autovacuum_worker ("permission denied to terminate process"): a worker
	// can visit the build its migrations have just filled. The rename below ends those workers itself:
	// it sends each autovacuum worker in the database SIGTERM and waits up to 5 s for it to end
	// (RenameDatabase, through CountOtherDBBackends).
	for _, statement := range []string{
		"select pg_terminate_backend(pid) from pg_stat_activity where datname = '" + build + "' and pid <> pg_backend_pid() and backend_type = 'client backend'",
		"alter database " + build + " with allow_connections false",
		"alter database " + build + " rename to " + name,
	} {
		if _, err := conn.Exec(ctx, statement); err != nil {
			return "", fmt.Errorf("finish the template (%s): %w; %s", statement, err, finishFailure(ctx, conn, build, err))
		}
	}
	return name, nil
}

// finishFailure is what makeTemplate adds to the error of a statement that finishes the build and
// fails, so that a refusal says whose session it was: Postgres's detail of failure, and each
// backend still in build other than conn's own, by its type and login, read on conn after the
// failure. A worker that the rename waited 5 s for and could not end is one such backend.
// pg_stat_activity shows a backend's type only to a login that has the privileges of its role or of
// pg_read_all_stats, and an autovacuum worker has no role, so to a login without the privileges of
// pg_read_all_stats such a worker's type is not visible.
func finishFailure(ctx context.Context, conn *pgx.Conn, build string, failure error) string {
	detail := "no detail"
	var postgres *pgconn.PgError
	if errors.As(failure, &postgres) && postgres.Detail != "" {
		detail = "detail: " + postgres.Detail
	}
	rows, err := conn.Query(ctx, `select format('%s (login %s)', coalesce(backend_type, 'type not visible'), coalesce(usename, '<none>'))
		from pg_stat_activity where datname = $1 and pid <> pg_backend_pid() order by pid`, build)
	if err != nil {
		return detail + "; the backends still in the build could not be read: " + err.Error()
	}
	backends, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return detail + "; the backends still in the build could not be read: " + err.Error()
	}
	if len(backends) == 0 {
		return detail + "; backends still in the build: none"
	}
	return detail + "; backends still in the build: " + strings.Join(backends, ", ")
}

// templateLockWait is what takeTemplateLock's wait waits for, as its give-up names it.
var templateLockWait = fmt.Sprintf("the template lock (session advisory lock hashtext('%s') on the server's %s database)", templateLockKey, lockDatabase)

// takeTemplateLock takes templateLockKey on conn, makeTemplate's connection to the server's
// lockDatabase, which then holds it until it closes. makeTemplate has no t, so the wait for the
// lock goes through the shared wait's form for a helper with none (testwait.ReceiveInHelper),
// whose one bound is the test binary's deadline less the margin: the lock statement runs on a
// goroutine of its own, and when the wait gives up the statement is cancelled, and its goroutine
// has returned, before the wait's give-up is returned. That text names the lock, so the failure of
// a test behind a process that holds the lock and never gives it back names the lock too, where a
// wait with no end would run into go test's alarm. A statement that took the lock as the wait
// gave up leaves it held until makeTemplate closes conn. The server ends a cancelled statement's
// wait on the cancel request pgx sends from a goroutine of its own once the statement has
// returned, so a process that exits at once can leave its backend waiting on the server until the
// holder lets the lock go.
func takeTemplateLock(conn *pgx.Conn) error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	taken := make(chan error, 1)
	go func() {
		_, err := conn.Exec(ctx, "select pg_advisory_lock(hashtext($1))", templateLockKey)
		taken <- err
	}()
	err, gaveUp := testwait.ReceiveInHelper("storetest", templateLockWait, taken)
	if gaveUp != nil {
		// A cancelled statement returns at once: pgx stops reading and closes conn, so this
		// receive waits on nothing the server holds.
		cancel()
		<-taken
		return gaveUp
	}
	if err != nil {
		return fmt.Errorf("take the template lock: %w", err)
	}
	return nil
}

// migrateTemplate makes testSchema in the database build and migrates it there, closing every
// connection it opened before it returns.
func migrateTemplate(ctx context.Context, server *url.URL, build string) error {
	conn, err := pgx.Connect(ctx, testdb.DatabaseURL(*server, build))
	if err != nil {
		return fmt.Errorf("connect to the template build: %w", err)
	}
	_, err = conn.Exec(ctx, "create schema "+testSchema)
	conn.Close(ctx)
	if err != nil {
		return fmt.Errorf("create the template's schema: %w", err)
	}
	st, err := store.Open(ctx, testdb.DatabaseURL(*server, build, "search_path="+testSchema))
	if err != nil {
		return fmt.Errorf("open the template build: %w", err)
	}
	defer st.Close()
	if err := st.Migrate(ctx); err != nil {
		return fmt.Errorf("migrate the template build: %w", err)
	}
	return nil
}

// URL creates a database of the test's own on the DatabaseURLEnv server, a file copy of the
// migrated template (template), drops it when t ends, and returns a connection string whose
// connections use its migrated schema (testdb.AdminPool.DatabaseOn). params are extra connection
// parameters as raw query pairs, key=value (e.g. "pool_max_conns=2"), replacing pairs of that key
// server's URL holds. It skips t when DatabaseURLEnv is unset. The server's login needs CREATEDB.
func URL(t testing.TB, params ...string) string {
	t.Helper()
	raw := serverURL(t)
	set := []string{"search_path=" + testSchema}
	for _, param := range params {
		if _, err := url.ParseQuery(param); err != nil {
			t.Fatalf("connection parameter %q: %v", param, err)
		}
		set = append(set, param)
	}
	name := template(t, raw)
	return adminPool(t).DatabaseOn(t, name, "broker_test", set...)
}

// Open is store.Open on a fresh URL(t, params...), closed when t ends.
func Open(t testing.TB, params ...string) *store.Store {
	t.Helper()
	st, err := store.Open(context.Background(), URL(t, params...))
	if err != nil {
		t.Fatalf("open test store: %v", err)
	}
	t.Cleanup(st.Close)
	return st
}

// RepeatableReadByDefault opens a second pool on st's database whose connections begin every
// transaction at REPEATABLE READ unless it names a level (default_transaction_isolation), closed
// when t ends. A transaction that asks for READ COMMITTED by name reads alike on either pool, so a
// test that runs the code under test on this one fails once the name is taken away, which on the
// server's own default, READ COMMITTED, it would not.
func RepeatableReadByDefault(t testing.TB, st *store.Store) *pgxpool.Pool {
	t.Helper()
	config := st.Pool.Config()
	config.ConnConfig.RuntimeParams["default_transaction_isolation"] = "repeatable read"
	pool, err := pgxpool.NewWithConfig(context.Background(), config)
	if err != nil {
		t.Fatalf("open a REPEATABLE READ pool: %v", err)
	}
	t.Cleanup(pool.Close)
	var level string
	if err := pool.QueryRow(context.Background(), `show transaction_isolation`).Scan(&level); err != nil || level != "repeatable read" {
		t.Fatalf("the REPEATABLE READ pool's transactions run at %q, %v; want repeatable read, or the test that uses it proves nothing", level, err)
	}
	return pool
}

// PerPodLoginSchema applies by hand the one statement the release after this one migrates:
// dropping launcher_credentials_live_subject, 0015's one-live-credential-per-subject index,
// which migration 0029 deliberately leaves in place so that a roll of the broker serves the
// previous generation and this one against one database (0029's own comment). Until it is
// dropped a subject holds one live credential whatever its pod, which is what this release
// ships; a test that drives the per-pod machine login calls this first, so it runs against the
// schema the next release leaves, which enroll.Service.IssueTokenLoginTx reads for itself.
func PerPodLoginSchema(t testing.TB, st *store.Store) {
	t.Helper()
	if _, err := st.Pool.Exec(context.Background(), `drop index if exists launcher_credentials_live_subject`); err != nil {
		t.Fatalf("drop launcher_credentials_live_subject: %v", err)
	}
}

// DatabaseURL creates a fresh, UNMIGRATED database on the DatabaseURLEnv server, drops it when t
// ends, and returns its DSN. URL gives each test a database of its own too, already migrated;
// DatabaseURL is for a test that needs one nothing has migrated: a LISTEN/NOTIFY test, which reads
// no table at all, and a test that starts two broker processes against a database neither has
// migrated yet, which is the race those two processes are there to settle. A caller that wants
// tables runs store.Migrate on it itself.
func DatabaseURL(t testing.TB) string {
	t.Helper()
	return adminPool(t).DatabaseOn(t, "", "broker_test")
}

// Querier is what AwaitLockWaiters and LockWaitersBehind read through: a pool, or a connection of
// its own when the pool's connections may all be waiting.
type Querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// AwaitLockWaiters waits until n backends wait on a lock behind holder's backend and answers their
// pids. It waits through testwait.Until, so its one bound is the test binary's deadline less
// testwait's margin, and a wait that gives up prints the waiters it read last. A backend counts
// when pg_blocking_pids names holder's backend for it, or a backend already counted: a second
// waiter for one row waits on the first waiter's tuple lock, and pg_blocking_pids names only that
// first waiter, never the holder. pg_blocking_pids reads the lock manager's queue, as pg_locks
// does (lockwaittest.Waiting, whose package comment says why not from the wait event). Waiters
// behind other holders, in other tests on the same server, never count.
func AwaitLockWaiters(t *testing.T, q Querier, holder pgx.Tx, n int) []uint32 {
	t.Helper()
	pid := holder.Conn().PgConn().PID()
	waiting := testwait.Until(t, fmt.Sprintf("%d backends to wait on a lock behind %d", n, pid), func() ([]int32, bool) {
		waiting := LockWaitersBehind(t, q, pid)
		return waiting, len(waiting) >= n
	})
	pids := make([]uint32, len(waiting))
	for i, w := range waiting {
		pids[i] = uint32(w)
	}
	return pids
}

// LockWaitersBehind is every backend that waits on a lock behind pid's backend, read once and in
// pid order: one waiting on a lock pid's backend holds, or on one a backend already counted holds
// or is ahead of it for, as AwaitLockWaiters counts them. It is the read AwaitLockWaiters polls,
// for a test whose other way out is the waiter returning, which AwaitLockWaiters would not see: it
// waits for its waiters through testwait.Until until the shared wait's bound.
func LockWaitersBehind(t testing.TB, q Querier, pid uint32) []int32 {
	t.Helper()
	var waiting []int32
	if err := q.QueryRow(context.Background(), `with recursive waiting(pid) as (
			select pid from pg_stat_activity where $1 = any(pg_blocking_pids(pid))
			union
			select a.pid from pg_stat_activity a, waiting w where w.pid = any(pg_blocking_pids(a.pid))
		)
		select coalesce(array_agg(pid order by pid), '{}') from waiting`, int32(pid)).Scan(&waiting); err != nil {
		t.Fatalf("read the backends waiting behind %d: %v", pid, err)
	}
	return waiting
}

// Exec is a tamper that runs statements as a writer other than the broker would: $1 is the
// record id wherever a statement names it, and an update must change exactly one row.
func Exec(statements ...string) func(t testing.TB, st *store.Store, recordID string) {
	return func(t testing.TB, st *store.Store, recordID string) {
		t.Helper()
		for _, statement := range statements {
			var args []any
			if strings.Contains(statement, "$1") {
				args = []any{recordID}
			}
			tag, err := st.Pool.Exec(context.Background(), statement, args...)
			if err != nil {
				t.Fatalf("%s: %v", statement, err)
			}
			if strings.HasPrefix(statement, "update") && tag.RowsAffected() != 1 {
				t.Fatalf("%s changed %d rows, want 1", statement, tag.RowsAffected())
			}
		}
	}
}

// ForgeRequestSignature writes a copy of record recordID whose embedded request object carries an
// altered signature, under the id its own body hashes to (the append-only trigger refuses updates,
// not inserts), with an approved event by the record's own approver, and returns the copy's id.
// Every link of that chain but the requester's signature holds, so only the request object's
// re-verification can refuse it.
func ForgeRequestSignature(t testing.TB, st *store.Store, recordID string) string {
	t.Helper()
	body, kind := readRecord(t, st, recordID)
	parts := strings.Split(body.Request, ".")
	if len(parts) != 3 {
		t.Fatalf("request object has %d parts, want 3", len(parts))
	}
	signature, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil || len(signature) == 0 {
		t.Fatalf("decode request object signature: %v", err)
	}
	signature[0] ^= 0xff
	parts[2] = base64.RawURLEncoding.EncodeToString(signature)
	body.Request = strings.Join(parts, ".")
	return insertApprovedCopy(t, st, recordID, body, kind)
}

// CopyAsOtherKind writes a copy of record recordID under the other record kind ('agent_secret'
// for a 'launcher_credential' record, and the reverse), its body differing only in an expiry one
// second later so it hashes to an id of its own, with an approved event by the record's own
// approver, and returns the copy's id. Every link of that chain holds but the kind, so only a
// chain verifier's scope to its own kind can refuse it.
func CopyAsOtherKind(t testing.TB, st *store.Store, recordID string) string {
	t.Helper()
	body, kind := readRecord(t, st, recordID)
	body.ExpiresAt = body.ExpiresAt.Add(time.Second)
	other := "agent_secret"
	if kind == other {
		other = "launcher_credential"
	}
	return insertApprovedCopy(t, st, recordID, body, other)
}

func readRecord(t testing.TB, st *store.Store, recordID string) (record.Body, string) {
	t.Helper()
	var canonical, kind string
	if err := st.Pool.QueryRow(context.Background(), `select body, kind from credential_requests where id=$1`, recordID).Scan(&canonical, &kind); err != nil {
		t.Fatalf("read record %s: %v", recordID, err)
	}
	body, err := record.ParseBody(canonical)
	if err != nil {
		t.Fatalf("parse record %s: %v", recordID, err)
	}
	return body, kind
}

// insertApprovedCopy writes body as a record of kind under the id it hashes to, its other columns
// copied from recordID, with an approved event by the body's approver, and returns the copy's id.
func insertApprovedCopy(t testing.TB, st *store.Store, recordID string, body record.Body, kind string) string {
	t.Helper()
	ctx := context.Background()
	copyID := body.ID()
	if _, err := st.Pool.Exec(ctx, `insert into credential_requests (id, body, kind, approver, enrollment_id, code, created_at, expires_at)
		select $2, $3, $4, approver, enrollment_id, code, created_at, expires_at from credential_requests where id=$1`,
		recordID, copyID, body.Canonical(), kind); err != nil {
		t.Fatalf("insert record copy: %v", err)
	}
	if _, err := st.Pool.Exec(ctx, `insert into credential_request_events (record_id, event, login, actor) values ($1, 'approved', $2, $3)`,
		copyID, body.Approver, record.HumanActor(body.Approver)); err != nil {
		t.Fatalf("insert record copy's approval: %v", err)
	}
	return copyID
}
