package pgmigrate

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/sjawhar/envoy/internal/clock"
)

// LockTimeout bounds every lock wait of every transactional migration a production runner applies,
// and of the runner's own statements: it is the zero Locking's Timeout (Locking), which the package
// functions Exec, ExecNonTransactional, Pin, PinSession and Census run under. A non-transactional
// migration's concurrent index build or drop, and the drop of a build's leftover, wait under
// IndexBuildLockTimeout instead. A migration's statements take locks production's reads and
// writes queue behind - ALTER TABLE takes ACCESS EXCLUSIVE, which conflicts with a plain read -
// and Postgres waits for a lock without limit unless lock_timeout says otherwise, so a migration
// queued behind one long transaction (a psql session left idle in its transaction, a stuck job)
// holds every caller of that table queued behind its own request for as long as the holder lives.
// Five seconds is far longer than any of the services' own transactions holds a table, so an
// ordinary deploy never trips it, and short enough that a deploy stalled behind a stray holder
// fails, and is noticed, instead of being absorbed by every request queued behind it. Exec sets it
// on every migration it runs; a migration that needs another bound sets its own with SET LOCAL
// lock_timeout, which lasts until its statements have run. Exec then sets LockTimeout again (Pin)
// for the runner's own statements after them, such as its insert of the migration's version.
const LockTimeout = 5 * time.Second

// FirstLockTimeout bounds the runner's SHARE UPDATE EXCLUSIVE first lock on each existing table a
// transactional migration locks in a mode an autovacuum blocks (firstLockTables), which
// Locking.Exec takes before the migration's own statements run, under its Locking's
// firstLockTimeout, min(Locking.Timeout, FirstLockTimeout): 2 s in production, shorter only under a
// test's shorter Timeout. Two seconds is longer than production's deadlock_timeout (1 s), so
// Postgres cancels a routine autovacuum that holds one of those tables, even when the migration's
// own statements set a 500 ms lock_timeout.
//
// Why the first lock is safe: SHARE UPDATE EXCLUSIVE conflicts with autovacuum's lock (and with
// VACUUM, ANALYZE, CREATE INDEX [CONCURRENTLY], some ALTER TABLE forms and another migration),
// never with ACCESS SHARE, ROW SHARE or ROW EXCLUSIVE, so a plain read or write never waits for
// the first lock and can never be in a deadlock cycle with it. Once it is held, no autovacuum holds
// up the migration's own statements, even under a lock_timeout shorter than deadlock_timeout, such
// as 0066's 500 ms: a routine autovacuum skips a table whose lock it cannot take at once
// (VACOPT_SKIP_LOCKED), and an anti-wraparound one, which waits for that lock instead, waits
// behind the first lock, and Postgres queues a stronger lock the runner then asks for on the table
// ahead of a waiter whose request conflicts with a lock the runner holds. The cost: while the
// migration runs, the first lock holds up Dispatch's own ANALYZE in
// internal/dispatch/graphcensus/backfill.go, a manual VACUUM or ANALYZE, and another session's DDL
// or index build on those tables. Postgres cancels none of those, nor an anti-wraparound
// autovacuum: the first lock waits for each FirstLockTimeout an attempt, whatever lock_timeout the
// migration sets for its own statements, and times out on one that outlasts it, as any wait does.
const FirstLockTimeout = 2 * time.Second

// IndexBuildLockTimeout bounds each lock wait of a non-transactional migration's concurrent index
// build or drop, and of the drop of the INVALID index an earlier build left
// (ExecNonTransactional): it is the zero Locking's IndexBuildTimeout. A concurrent build waits, as
// a ShareLock on a virtualxid, for every transaction in its database whose snapshot is older than
// its own, and a DROP INDEX CONCURRENTLY waits the same way for every transaction holding any lock
// on its table. Serving pods run search statements of up to 15 s all the time
// (searchStatementBound in internal/dispatch/api/search.go), and production records statements of
// up to 165.2 s (max_exec_time in pg_stat_statements), so the bound is five minutes, above both.
// It does not bound a transaction: one that runs several statements, or one of the serving
// process's loops whose transactions no statement_timeout bounds, can outlast it, and the build
// then gives up.
// It blocks no read or write: while it waits, a concurrent build or drop holds only SHARE
// UPDATE EXCLUSIVE on its table, which no plain read or write conflicts with, and the drop's last
// ACCESS EXCLUSIVE is on an index no session can use any more. The cost is that it holds SHARE
// UPDATE EXCLUSIVE longer, which holds up an autovacuum, an ANALYZE, another index build or DDL on
// that table, and that it delays the boot. Each wait is bounded, not the attempt: a build waits
// more than once (for the table's writers, then for older snapshots), and an attempt that follows
// a timed-out one first drops its leftover. Three attempts that each give up on their first wait
// take 15 min 6 s with the pauses (RetryLockTimeouts); waits that each run close to five minutes
// can pass Dispatch's startup probe of 30 minutes (180 tries 10 s apart,
// packages/envoy/infra/gcp/dispatch_kube.go), and the kubelet then restarts the pod.
const IndexBuildLockTimeout = 5 * time.Minute

// IndexBuildMaintenanceWorkMem is the maintenance_work_mem a non-transactional migration's
// concurrent index build runs with (ExecNonTransactional), set for its session alone and given
// back after it. A build reads the server's setting otherwise, and production's Cloud SQL instance
// holds the default, 64 MB (dispatch://INFRA-6601/artifact/infra6601-meaning-plans-out-txt). An HNSW
// build keeps its graph in that memory: a graph past it goes on to insert each further vector into
// the index on disk, which pgvector warns "takes significantly more time". Each vector of 1,536
// dimensions is about 6.5 kB of graph, so 64 MB holds about 9,800 of them, and the per-kind meaning
// indexes of dispatch://INFRA-6601 hold 21,947 to 75,079 (production's counts on 2026-12-06). On
// PostgreSQL 18.6 with pgvector 0.8.7, a build over 75,000 random vectors of 1,536 dimensions with
// two parallel maintenance workers took 10 min 51 s at 64 MB and 2 min 56 s at 1 GB, and with
// none took 2 min 51 s at 1 GB.
// The build takes this or the session's own maintenance_work_mem, whichever is larger, so an
// operator's larger setting stands. It runs with no parallel maintenance worker: a parallel HNSW
// build asks the host for one dynamic shared memory segment of nearly the whole allotment
// (pgvector's HnswBeginParallel), and a container holds /dev/shm to 64 MB by default, so a server
// in one refused a 1 GB segment ("could not resize shared memory segment ... No space left on
// device", a review's probe on PostgreSQL 18.6 and pgvector 0.8.7), where a serial build keeps its
// graph in the backend's own memory and asks the host for nothing (cmd/dispatch-seed's
// hnswBuildSettings says the same). Serial cost nothing measurable: the 75,000-vector build above
// took 2 min 51 s serial and 2 min 56 s with two workers. A build runs one at a time under the
// runner's advisory lock, so this is the one maintenance allotment a boot adds to the server.
const IndexBuildMaintenanceWorkMem = "1GB"

// indexBuildMemory sets a concurrent build's session to IndexBuildMaintenanceWorkMem ($1) or its
// own maintenance_work_mem, whichever is larger, and to no parallel maintenance worker.
const indexBuildMemory = `select set_config('maintenance_work_mem',
         case when pg_size_bytes(current_setting('maintenance_work_mem')) >= pg_size_bytes($1)
              then current_setting('maintenance_work_mem') else $1 end, false),
       set_config('max_parallel_maintenance_workers', '0', false)`

// diagnosisCleanupTimeout bounds the rollback and the close that end a diagnosis's connection,
// which run together on a context of their own once the diagnosis is done: the diagnosis's own
// context may have run out, and the one left by taking its cancellation off (context.WithoutCancel
// keeps the values and drops the deadline) carries no bound at all, so a transport that has failed
// without saying so would hold the runner for as long as that transport takes to notice - while
// the runner is already reporting a failed migration and someone is waiting on that report. The
// rollback and the close are one round trip each on a connection already open, so a second is far
// longer than either needs. The timer starts when the cleanup does, so diagnoseHolders returns
// within LockTimeout and a second however slow the diagnosis itself was. Both bounds run on the
// Locking's Clock, so a test that holds the cleanup open moves its fake clock past this one rather
// than waiting it out.
const diagnosisCleanupTimeout = 1 * time.Second

// lockNotAvailable is the SQLSTATE Postgres cancels a statement with when its lock_timeout runs
// out.
const lockNotAvailable = "55P03"

// Locking is the lock discipline a runner applies its migrations under and a census reads them
// under: Timeout, the lock_timeout each lock wait of a transactional migration and of the runner's
// own statements runs under; IndexBuildTimeout, the lock_timeout each lock wait of a
// non-transactional migration's concurrent index build or drop, and of the drop of a build's
// leftover, runs under; and Clock, which the runner's own timers run on (the pause between
// attempts, the lock watch's readings, and the bounds of a holder's diagnosis and of
// ExecNonTransactional's restore).
// Each function of the package that sets or reads the runner's lock_timeout is a method of Locking
// and reads its Timeout or its IndexBuildTimeout, and the exported package function of the same
// name runs the zero Locking, which is production's: LockTimeout and IndexBuildLockTimeout on
// clock.Real(). So a caller that holds one Locking gives its runner and its census the same
// bounds. A test gives a shorter Timeout or IndexBuildTimeout, which Postgres counts as it counts
// production's, and a clocktest.Fake, on which the runner's timers fire only where the test moves
// it: a lock watch on a fake that the test never moves never reads, so it never dials.
//
// A Timeout or an IndexBuildTimeout is zero, which is LockTimeout or IndexBuildLockTimeout, or else
// a whole number of milliseconds from 1 to 2147483647 (maxLockTimeout). Pin, PinSession, Exec,
// ExecNonTransactional and Census refuse a Locking that holds any other with an error before they
// set or start anything, and never round it or lower it (timeoutRefusal), because Postgres takes
// lock_timeout in whole milliseconds, reads 0 as no bound at all and refuses one above
// 2147483647 ms, and so that the lock_timeout Postgres runs under is the bound a LockTimeoutError
// and the census's refusal name. Written in whole milliseconds, as lock_timeout takes it, a bound
// under a millisecond would be 0, no bound on any lock wait at all, and one of 1.5 ms would have
// Postgres give up at 1 ms while its errors said 1.5ms. One above 2147483647 ms would fail only
// when Postgres refused it, after PinSession had already reset the session's search_path.
type Locking struct {
	// Timeout is the lock_timeout the runner sets for each transactional migration and for its own
	// statements, and the census for its own reads: zero is LockTimeout, and otherwise it is a
	// whole number of milliseconds from 1 to 2147483647. Every other Timeout is refused, never
	// rounded or lowered, as the type's doc says.
	Timeout time.Duration
	// IndexBuildTimeout is the lock_timeout ExecNonTransactional sets for a concurrent index build
	// or drop and for the drop of a build's INVALID leftover, and the bound the census judges a
	// non-transactional migration's lock holders against: zero is IndexBuildLockTimeout, and
	// otherwise it is a whole number of milliseconds from 1 to 2147483647. Every other
	// IndexBuildTimeout is refused exactly as a Timeout is.
	IndexBuildTimeout time.Duration
	// Clock is what the runner's timers run on; nil is clock.Real().
	Clock clock.Clock
	// firstLockMode is the mode Exec's first lock takes, as LOCK TABLE's IN … MODE clause writes
	// it; empty is share update exclusive, production's (FirstLockTimeout says why). A test sets
	// one that conflicts with a plain write, as the control of the rule that no plain write waits
	// for the first lock (TestAUserWriteIsNeverCancelledByTheFirstLock).
	firstLockMode string
}

// maxLockTimeout is the largest Timeout or IndexBuildTimeout a Locking takes, 2147483647 ms.
// Postgres keeps lock_timeout as an int of milliseconds whose largest value is INT_MAX, and
// refuses a larger one with SQLSTATE 22023 when it is set. That refusal would come only at the
// set_config of Pin, PinSession or ExecNonTransactional, after PinSession had already reset the
// session's session_authorization, role and search_path (resetSettings), so timeoutRefusal
// refuses a larger bound first, before anything is sent.
const maxLockTimeout = math.MaxInt32 * time.Millisecond

// errUnpinnableTimeout is what a Locking whose Timeout or IndexBuildTimeout Postgres cannot take as
// lock_timeout is refused with (timeoutRefusal), so the package's tests tell that refusal from a
// failure of the database.
var errUnpinnableTimeout = fmt.Errorf("a Locking's Timeout and IndexBuildTimeout are each zero, for LockTimeout and IndexBuildLockTimeout, or a whole number of milliseconds, at least one and at most %d", maxLockTimeout.Milliseconds())

// timeoutRefusal is why Postgres cannot take l's Timeout or l's IndexBuildTimeout as lock_timeout,
// nil where it can take both: each is zero, which is LockTimeout or IndexBuildLockTimeout, or a
// whole number of milliseconds from 1 to 2147483647 (maxLockTimeout). Every entry point that reads
// either (Pin, PinSession, Exec through Pin, ExecNonTransactional and Census) returns it first,
// before it sends a statement, begins a transaction, reads a setting or starts a watch, so a
// Locking with one bound Postgres cannot take is refused whichever bound the call would use. None
// of them rounds a bound instead: rounded down, a bound under a millisecond is 0, which Postgres
// reads as no bound at all, and a bound rounded either way would have Postgres wait under another
// bound than the one a LockTimeoutError and the census's refusal name. None of them lowers a bound
// above 2147483647 ms to it either, for that same reason.
func (l Locking) timeoutRefusal() error {
	name, refused := "Timeout", l.Timeout
	switch {
	case !pinnable(l.Timeout):
	case !pinnable(l.IndexBuildTimeout):
		name, refused = "IndexBuildTimeout", l.IndexBuildTimeout
	default:
		return nil
	}
	return fmt.Errorf("%w; its %s is %v: Postgres takes lock_timeout in whole milliseconds, reads 0 as no bound at all and refuses one above %d ms", errUnpinnableTimeout, name, refused, maxLockTimeout.Milliseconds())
}

// pinnable reports whether a Locking takes d as a Timeout or an IndexBuildTimeout: zero, for the
// package's default, or a whole number of milliseconds from 1 to 2147483647 (maxLockTimeout),
// which Postgres takes as lock_timeout exactly.
func pinnable(d time.Duration) bool {
	return d == 0 || (d > 0 && d <= maxLockTimeout && d%time.Millisecond == 0)
}

// timeout is l's Timeout, LockTimeout where it is zero.
func (l Locking) timeout() time.Duration { return cmp.Or(l.Timeout, LockTimeout) }

// clock is l's Clock, clock.Real() where it is nil.
func (l Locking) clock() clock.Clock { return cmp.Or[clock.Clock](l.Clock, clock.Real()) }

// timeoutSetting is l's timeout as lock_timeout takes it, 5000ms for the zero Locking. It is
// exact for each Timeout that timeoutRefusal takes, a whole number of milliseconds from 1 to
// 2147483647, and Postgres takes each such setting.
func (l Locking) timeoutSetting() string {
	return millisecondsSetting(l.timeout())
}

// indexBuildTimeout is l's IndexBuildTimeout, IndexBuildLockTimeout where it is zero: the
// lock_timeout of a concurrent index build or drop and of the drop of a build's leftover
// (ExecNonTransactional), and the bound the census judges a non-transactional migration's lock
// holders against.
func (l Locking) indexBuildTimeout() time.Duration {
	return cmp.Or(l.IndexBuildTimeout, IndexBuildLockTimeout)
}

// indexBuildTimeoutSetting is l's indexBuildTimeout as lock_timeout takes it, 300000ms for the zero
// Locking. It is exact for each IndexBuildTimeout that timeoutRefusal takes.
func (l Locking) indexBuildTimeoutSetting() string {
	return millisecondsSetting(l.indexBuildTimeout())
}

// firstLockTimeout is the lock_timeout Locking.Exec sets for its first lock (FirstLockTimeout says
// why): min(l.timeout(), FirstLockTimeout), so a test's shorter Locking.Timeout shortens it.
func (l Locking) firstLockTimeout() time.Duration { return min(l.timeout(), FirstLockTimeout) }

// firstLockTimeoutSetting is l's firstLockTimeout as lock_timeout takes it, 2000ms for the zero
// Locking.
func (l Locking) firstLockTimeoutSetting() string {
	return millisecondsSetting(l.firstLockTimeout())
}

// millisecondsSetting is d as a setting in milliseconds takes it, such as 5000ms: exact for a
// whole number of milliseconds, which is what timeoutRefusal takes for a Timeout.
func millisecondsSetting(d time.Duration) string {
	return strconv.FormatInt(d.Milliseconds(), 10) + "ms"
}

// setting is a run-time parameter and the value given to it.
type setting struct{ name, value string }

// textSettings are the settings under which Postgres reads a text as the census reads it. The
// census's parser, libpg_query, reads with standard_conforming_strings on, backslash_quote at its
// default and UTF-8 text, and offers no way to change any of them. Its scanner (scanSQL) reads
// with standard_conforming_strings on, and so does Load's check of a census (censusTokens). Each
// setting below changes, when it differs, how Postgres reads the same bytes:
//
//   - standard_conforming_strings on: off, a backslash in a plain '…' literal escapes the quote
//     after it, so the literal runs on to the next quote, and a text the census reads as one
//     statement can hold a second statement for the server;
//   - backslash_quote safe_encoding, the default: off, Postgres refuses the \' of an E'…' literal
//     (SQLSTATE 22P06), which the parser reads as an escaped quote;
//   - client_encoding UTF8: Postgres converts a text's bytes from the client encoding before it
//     scans them, and the census reads the text as UTF-8, as pgx sends it. In SJIS, the last byte
//     of a UTF-8 character and a backslash after it can be one character, so that backslash
//     escapes nothing.
//
// Postgres's scanner (scan.l) takes no other setting: escape_string_warning only warns. Exec,
// ExecNonTransactional and Census set the three before the text runs, transaction-local or for the
// session, so each applies whatever a session SET left on a pooled connection, a connection option
// or a database default says. Each site takes them from this list, so the sites cannot drift.
var textSettings = []setting{
	{"standard_conforming_strings", "on"},
	{"backslash_quote", "safe_encoding"},
	{"client_encoding", "UTF8"},
}

// withTextSettings is settings followed by textSettings, in a slice of its own.
func withTextSettings(settings ...setting) []setting {
	return append(settings, textSettings...)
}

// resetSettings are the settings by which Postgres resolves a name that a migration writes
// without its schema. search_path lists the schemas a lookup searches, and its default, "$user",
// public, starts with the schema named for the session user, which session_authorization sets.
// role sets the current user, whose privileges decide which of those schemas a lookup can use.
// A migration's text can change each of them with no SET that the census reads: stored code can
// call set_config(name, value, false) in a column default, a check constraint, a domain's check
// or default, a view's query, a rule and more places that the catalog holds, and the runner
// applies the next migration on the same pooled connection. On PostgreSQL 18.6 a column default
// that called set_config put a schema first in the search_path, and the next migration's added
// column took a domain of that schema in place of the enum that the census read, and Postgres
// rewrote the table. Pin and Census set each of them, transaction-local, and PinSession for the
// session, to the value that RESET gives it: the value of a connection option, the role's
// default or the database's default, and never of a session SET.
// So a migration resolves its names as the census resolved them, whatever an earlier migration
// did to the session, while the census and the runner sign in as one login with the same
// connection options. SET … TO DEFAULT gives each its value inside the server, so no value is
// written into the text, and pg_settings, where a select could read the values, does not list
// session_authorization or role. session_authorization comes first: setting it makes the session
// user the current user and ends a SET ROLE, and role and "$user" both depend on it. Each site
// takes them from this list, so the sites cannot drift.
var resetSettings = []string{"session_authorization", "role", "search_path"}

// resetLocal and resetSession are texts that set each of resetSettings, in the list's order, to
// the value that RESET gives it: resetLocal for the current transaction alone, and resetSession
// for the session. Each text holds one statement per setting. pgx sends a text with no argument
// through the simple protocol, which runs every statement of the text.
var resetLocal, resetSession = resetText("set local"), resetText("set")

// resetText is the text that runs set (SET or SET LOCAL) for each of resetSettings with the
// value DEFAULT.
func resetText(set string) string {
	var text strings.Builder
	for _, name := range resetSettings {
		fmt.Fprintf(&text, "%s %s to default;", set, name)
	}
	return text.String()
}

// pinSettings are the settings that Pin and PinSession give with set_config once resetSettings
// have their reset values: lock_timeout at l's Timeout, then the text settings.
func (l Locking) pinSettings() []setting {
	return withTextSettings(setting{"lock_timeout", l.timeoutSetting()})
}

// setConfig is a select that gives each of settings its value with set_config, for the current
// transaction alone when local is true and for the session when it is false, and the select's
// arguments. Each name and value is a parameter, so no value is written into the text.
func setConfig(local bool, settings []setting) (string, []any) {
	var query strings.Builder
	query.WriteString("select ")
	args := make([]any, 0, 2*len(settings))
	for i, s := range settings {
		if i > 0 {
			query.WriteString(", ")
		}
		fmt.Fprintf(&query, "set_config($%d, $%d, %t)", 2*i+1, 2*i+2, local)
		args = append(args, s.name, s.value)
	}
	return query.String(), args
}

// currentSettings reads the session's value of each setting that names holds, in the same order,
// so that a caller that sets them for the session can give each its value back.
func currentSettings(ctx context.Context, conn *pgx.Conn, names []string) ([]setting, error) {
	reads := make([]string, len(names))
	args := make([]any, len(names))
	current := make([]setting, len(names))
	values := make([]any, len(names))
	for i, name := range names {
		reads[i] = fmt.Sprintf("current_setting($%d)", i+1)
		args[i] = name
		current[i].name = name
		values[i] = &current[i].value
	}
	if err := conn.QueryRow(ctx, "select "+strings.Join(reads, ", "), args...).Scan(values...); err != nil {
		return nil, err
	}
	return current, nil
}

// LockTimeoutAttempts is how many times RetryLockTimeouts applies a migration whose lock wait
// outlasts its lock_timeout before the runner gives up and fails. LockTimeoutRetryPause is the
// base pause between attempts, on its Locking's Clock, holding nothing: the attempt's transaction
// has rolled back, so the reads and writes that queued behind the migration's lock request run.
// The pause doubles after each timed-out attempt: LockTimeoutRetryPause (2 s) after the first
// attempt, 4 s after the second (pause n = LockTimeoutRetryPause << (n-1)). A holder that ends
// within a pause, or soon after, lets the next attempt through; one that outlives every attempt
// fails the runner, after at most LockTimeoutAttempts waits of the Locking's Timeout (LockTimeout
// in production), of FirstLockTimeout for the first lock, or of its IndexBuildTimeout
// (IndexBuildLockTimeout in production) for a concurrent build or drop or the drop of a build's
// leftover, each of which is all the time the migration can hold up those reads and writes.
const (
	LockTimeoutAttempts   = 3
	LockTimeoutRetryPause = 2 * time.Second
)

// RetryLockTimeouts is the zero Locking's RetryLockTimeouts, production's: it pauses on the wall
// clock.
func RetryLockTimeouts(ctx context.Context, migration string, attempt func(context.Context) error) error {
	return Locking{}.RetryLockTimeouts(ctx, migration, attempt)
}

// RetryLockTimeouts runs attempt, which applies the migration named migration in a transaction of
// its own, until it succeeds, fails with anything but a *LockTimeoutError, or has timed out
// LockTimeoutAttempts times. It logs each timed-out attempt at WARN with its error, which names the
// lock, the sessions holding it and their diagnoses (LockTimeoutError), and pauses on l's Clock
// before the next, doubling from LockTimeoutRetryPause (2 s after the first attempt, 4 s after the
// second: LockTimeoutRetryPause << (n-1)). The last attempt's error comes back, wrapped with the
// number of attempts, so errors.As still finds the *LockTimeoutError. A runner that applies every
// migration in one transaction cannot use it: rolling back an attempt there would roll back the
// earlier migrations too, and retrying inside it would hold their locks across the pause.
func (l Locking) RetryLockTimeouts(ctx context.Context, migration string, attempt func(context.Context) error) error {
	return l.retryLockTimeouts(ctx, "a migration", "migration", migration, func(err error) bool {
		var lockTimeout *LockTimeoutError
		return errors.As(err, &lockTimeout)
	}, attempt)
}

// RetryVersionTableLockTimeouts is the zero Locking's RetryVersionTableLockTimeouts,
// production's: it pauses on the wall clock.
func RetryVersionTableLockTimeouts(ctx context.Context, table string, attempt func(context.Context) error) error {
	return Locking{}.RetryVersionTableLockTimeouts(ctx, table, attempt)
}

// RetryVersionTableLockTimeouts runs attempt, which readies a runner's version table table in a
// transaction of its own (the one-time ALTER TABLE that adds the identity columns, and the reads
// around it), as RetryLockTimeouts runs a migration: again after a doubling pause starting at
// LockTimeoutRetryPause (2 s then 4 s: LockTimeoutRetryPause << (n-1)) on l's Clock, while it
// fails with a lock timeout (SQLSTATE 55P03), up to LockTimeoutAttempts times. A boot that starts
// while a pg_dump or a census holds a lock on the table then waits the holder out, within the same
// bound a migration has, rather than fail on its first wait. The last attempt's error comes back,
// wrapped with the number of attempts, so a timeout that persists still reads as one and not as a
// refusal.
func (l Locking) RetryVersionTableLockTimeouts(ctx context.Context, table string, attempt func(context.Context) error) error {
	return l.retryLockTimeouts(ctx, "a runner's step on its version table", "table", table, func(err error) bool {
		var lockTimeout *LockTimeoutError
		var pgErr *pgconn.PgError
		return errors.As(err, &lockTimeout) || errors.As(err, &pgErr) && pgErr.Code == lockNotAvailable
	}, attempt)
}

// retryLockTimeouts is RetryLockTimeouts' loop for what, named name under the log key key, retried
// while timedOut says its error is a lock timeout. Each WARN it writes names, as lock_timeout, the
// bound the timed-out wait ran under: the Timeout of the *LockTimeoutError the attempt failed with
// (the first lock's, l's IndexBuildTimeout for a non-transactional migration's build or drop, or
// else l's Timeout, Pin's, which a migration that sets its own lock_timeout replaces for its own
// waits), or Pin's (l's timeoutSetting) for a version table step that Postgres cancelled with a
// bare SQLSTATE 55P03; and the doubling pause (LockTimeoutRetryPause << (n-1)) before the next
// attempt. Its pause runs on l's Clock, so a test moves a fake clock past it once it is armed
// rather than waiting it out.
func (l Locking) retryLockTimeouts(ctx context.Context, what, key, name string, timedOut func(error) bool, attempt func(context.Context) error) error {
	for n := 1; ; n++ {
		err := attempt(ctx)
		if err == nil || !timedOut(err) {
			return err
		}
		bound := l.timeoutSetting()
		var lockTimeout *LockTimeoutError
		if errors.As(err, &lockTimeout) {
			bound = millisecondsSetting(lockTimeout.Timeout)
		}
		if n == LockTimeoutAttempts {
			slog.Warn("pgmigrate: "+what+" gave up waiting for a lock on its last attempt; the runner fails", key, name, "attempt", n, "attempts", LockTimeoutAttempts, "lock_timeout", bound, "reason", err.Error())
			return fmt.Errorf("after %d attempts: %w", n, err)
		}
		pause := LockTimeoutRetryPause << (n - 1)
		slog.Warn("pgmigrate: "+what+" gave up waiting for a lock; the runner tries it again", key, name, "attempt", n, "attempts", LockTimeoutAttempts, "lock_timeout", bound, "pause", pause, "reason", err.Error())
		if l.clock().Sleep(ctx, pause) != nil {
			return fmt.Errorf("after %d attempts: %w", n, err)
		}
	}
}

// Pin is the zero Locking's Pin, production's: lock_timeout at LockTimeout.
func Pin(ctx context.Context, tx pgx.Tx) error {
	return Locking{}.Pin(ctx, tx)
}

// Pin gives tx, until it ends, the settings under which a runner applies a migration and records
// it: session_authorization, role and search_path at the values that RESET gives them
// (resetSettings), so a name resolves as the census resolves it, then, in one select,
// lock_timeout at l's Timeout and the text settings (textSettings). Exec pins the migration's own
// statements with it. A runner also pins its own statements on its version table with it, since
// the connection its transaction runs on can carry a session that an earlier migration's stored
// code changed: a check whether a migration is applied that resolved the version table under such
// a session could read another schema's table of that name.
func (l Locking) Pin(ctx context.Context, tx pgx.Tx) error {
	return l.pin(ctx, tx, true)
}

// PinSession is the zero Locking's PinSession, production's: lock_timeout at LockTimeout.
func PinSession(ctx context.Context, conn *pgx.Conn) error {
	return Locking{}.PinSession(ctx, conn)
}

// PinSession gives conn's session the settings that Pin gives a transaction, for a runner that
// applies a migration outside a transaction (ExecNonTransactional) and records it on the same
// connection. Nothing gives the session its earlier values back: a caller that keeps using conn
// reads them first, as ExecNonTransactional does, or closes conn when it is done, as Dispatch's
// runner does.
func (l Locking) PinSession(ctx context.Context, conn *pgx.Conn) error {
	return l.pin(ctx, conn, false)
}

// execer is what pin runs its statements on: a transaction or a connection.
type execer interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
}

// pin sets resetSettings to their reset values, then l's pinSettings, for the current transaction
// alone when local is true and for the session when it is false. It refuses a Timeout that
// Postgres cannot take (timeoutRefusal) before it sends anything, so a refused Pin or PinSession
// leaves the transaction or the session as it found it.
func (l Locking) pin(ctx context.Context, db execer, local bool) error {
	if err := l.timeoutRefusal(); err != nil {
		return err
	}
	reset := resetSession
	if local {
		reset = resetLocal
	}
	if _, err := db.Exec(ctx, reset); err != nil {
		return fmt.Errorf("set session_authorization, role and search_path to their reset values: %w", err)
	}
	set, args := setConfig(local, l.pinSettings())
	if _, err := db.Exec(ctx, set, args...); err != nil {
		return fmt.Errorf("set lock_timeout and text settings: %w", err)
	}
	return nil
}

// ResetSession returns conn's session to the state a new pooled connection has, so a connection a
// migration ran on goes back to the pool with nothing the migration's own text left on its
// session. A migration's text can run a SET without LOCAL, and stored code can call
// set_config(name, value, false). Either one leaves a run-time parameter, a SET ROLE, a temporary
// table or a prepared statement on the session, which the next caller of that pooled connection
// would then meet. DISCARD ALL gives all of that back at once. RESET ALL does not, so DISCARD ALL
// is the one run here: it also drops temporary tables and deallocates prepared statements that
// stored code left.
//
// DISCARD ALL runs outside a transaction block, so conn holds no open transaction when this runs.
// DISCARD ALL also releases the session's advisory locks, so a caller that holds an advisory lock
// on conn gives that lock back before this runs, never after.
//
// DeallocateAll follows because the pool runs its connections in cache-statement mode. DISCARD ALL
// deallocates the server's prepared statements while pgx still names them in its own cache, so the
// next cached query would fail with SQLSTATE 26000 ("prepared statement ... does not exist").
// DeallocateAll clears pgx's statement and description caches, so the next query prepares again.
// The pool's AfterConnect (scanTimestampsInUTC in internal/dispatch/store) registers type codecs
// on the connection and sets nothing on the server, so this reset takes nothing the pool set up.
func ResetSession(ctx context.Context, conn *pgx.Conn) error {
	if _, err := conn.Exec(ctx, "discard all"); err != nil {
		return fmt.Errorf("discard the session's state: %w", err)
	}
	if err := conn.DeallocateAll(ctx); err != nil {
		return fmt.Errorf("clear pgx's prepared-statement cache: %w", err)
	}
	return nil
}

// Exec is the zero Locking's Exec, production's: every lock wait of the migration bounded by
// LockTimeout, and the lock watch reading on the wall clock.
func Exec(ctx context.Context, tx pgx.Tx, migration Migration, signIn func(context.Context, *pgx.ConnConfig) error) error {
	return Locking{}.Exec(ctx, tx, migration, signIn)
}

// Exec is how a runner applies one migration's statements in tx. It first pins tx (Pin):
// session_authorization, role and search_path at the values that RESET gives them
// (resetSettings), so the migration resolves its names as the census resolved them, then tx's
// lock_timeout at l's Timeout, so every migration a runner applies is bounded whatever the
// migration's file says, and the text settings (textSettings), so Postgres reads the migration's
// text as the census read it. All seven are transaction-local: they end with tx, and they apply
// whatever the connection's session carries, a setting an earlier migration left on a pooled
// connection by a SET or through stored code that called set_config, a connection option or a
// database default. A setting the migration's own statements change takes effect only after
// Postgres has read the text, since Postgres reads a migration's whole text before it runs the
// first statement.
//
// Before running the migration's own statements, Exec takes a first lock (takeFirstLocks): SHARE
// UPDATE EXCLUSIVE on each table of firstLockTables, under l's firstLockTimeout. Why that wait
// outwaits a routine autovacuum, why no plain read or write can wait for it or deadlock with it,
// and what it costs are FirstLockTimeout's doc. Exec then sets lock_timeout back to l's Timeout
// and runs the migration's statements while a watch reads what tx's backend waits for, at the
// ticks of l's Clock (watch). Once they have run without an error, Exec pins tx again. Stored code
// that the migration ran can change a setting for the rest of tx, as set_config(name, value, true)
// does, and the runner's next statements in tx, its insert of the migration's version among them,
// must resolve the version table's name under the values that RESET gives. A runner calls Exec
// once it holds its own advisory lock, never before: a second process's runner waiting for that
// lock is waiting for the first to finish, which queues no read or write behind it, since nothing
// but a runner takes that lock.
//
// signIn is the BeforeConnect of the pool tx came from, nil when the pool has none: the watch's
// own connection signs in as the pool's new connections do. A pool that signs in with a token
// minted per connection needs it, because tx's connection may have signed in long before (up to
// the pool's connection lifetime, an hour by default, plus however long the runner's advisory
// lock and earlier migrations took), past a token's own life, so its configuration's password
// cannot sign the watch in.
//
// Postgres cancels a statement whose lock wait outlasts lock_timeout saying only "canceling
// statement due to lock timeout", so Exec reports that cancellation as a *LockTimeoutError naming
// the migration, the bound that ran out (the first lock's timeout for the first lock, or l's
// Timeout for the migration's statements), the lock it wanted and the sessions holding it, as the
// watch last saw them. Any other error comes back prefixed with the migration's file name, the
// refusal of a Timeout that Postgres cannot take among them: the first Pin returns it before it
// sets anything, so Exec runs no statement of the migration and starts no watch under such a
// Timeout.
func (l Locking) Exec(ctx context.Context, tx pgx.Tx, migration Migration, signIn func(context.Context, *pgx.ConnConfig) error) error {
	if migration.NonTransactional || nonTransactionalHeader(migration.SQL) {
		return fmt.Errorf("migration %s is non-transactional; this transactional runner cannot apply it", migration.Name)
	}
	if err := l.Pin(ctx, tx); err != nil {
		return fmt.Errorf("migration %s: %w", migration.Name, err)
	}
	if err := l.takeFirstLocks(ctx, tx, migration, signIn); err != nil {
		return err
	}
	if err := l.execWatched(ctx, tx.Conn(), migration, signIn); err != nil {
		return err
	}
	if err := l.Pin(ctx, tx); err != nil {
		return fmt.Errorf("migration %s: after its statements: %w", migration.Name, err)
	}
	return nil
}

// takeFirstLocks takes SHARE UPDATE EXCLUSIVE (l's firstLockMode where a test sets one) on each
// table of firstLockTables, in their order, in one LOCK TABLE, which Postgres takes table by table
// in the order given, each wait bounded by lock_timeout on its own. It reads the catalog's foreign
// keys only for a migration that drops a table, whose keys' tables firstLockNames adds. It waits
// under l's firstLockTimeout (FirstLockTimeout says why), watched and diagnosed by watchExec as
// the migration's own statements are, and sets tx's lock_timeout back to l's Timeout before
// returning.
func (l Locking) takeFirstLocks(ctx context.Context, tx pgx.Tx, migration Migration, signIn func(context.Context, *pgx.ConnConfig) error) error {
	code := readMigration(migration.SQL).code
	matches := matchedTouches(code)
	var keys []foreignKey
	if dropsTables(matches) {
		var err error
		if keys, err = foreignKeys(ctx, tx); err != nil {
			return fmt.Errorf("migration %s: %w", migration.Name, err)
		}
	}
	tables, err := firstLockTables(ctx, tx, migration, code, matches, keys)
	if err != nil {
		return fmt.Errorf("migration %s: %w", migration.Name, err)
	}
	if len(tables) == 0 {
		return nil
	}
	firstTimeout := l.firstLockTimeout()
	changedTimeout := firstTimeout != l.timeout()
	if changedTimeout {
		set, args := setConfig(true, []setting{{"lock_timeout", l.firstLockTimeoutSetting()}})
		if _, err := tx.Exec(ctx, set, args...); err != nil {
			return fmt.Errorf("migration %s: set first-lock lock_timeout: %w", migration.Name, err)
		}
	}
	qualified := make([]string, len(tables))
	for i, table := range tables {
		qualified[i] = table.Qualified
	}
	lock := "lock table " + strings.Join(qualified, ", ") + " in " + cmp.Or(l.firstLockMode, "share update exclusive") + " mode"
	err = l.watchExec(ctx, tx.Conn(), LockTimeoutError{Migration: migration.Name, FirstLock: true, Timeout: firstTimeout}, signIn, func(ctx context.Context) error {
		_, err := tx.Exec(ctx, lock)
		return err
	})
	if err != nil {
		return err
	}
	if changedTimeout {
		restore, args := setConfig(true, []setting{{"lock_timeout", l.timeoutSetting()}})
		if _, err := tx.Exec(ctx, restore, args...); err != nil {
			return fmt.Errorf("migration %s: restore lock_timeout after first lock: %w", migration.Name, err)
		}
	}
	return nil
}

// execWatched executes on the connection's current transaction, explicit or implicit. Both
// execution modes set their lock bound before starting the same diagnostic watch on l's Clock, and
// a lock timeout's error names that bound: l's Timeout for a transactional migration, and l's
// IndexBuildTimeout for a non-transactional one, its concurrent build or drop or the drop of a
// build's leftover (ExecNonTransactional). The watch reads every watchInterval of that bound.
func (l Locking) execWatched(ctx context.Context, conn *pgx.Conn, migration Migration, signIn func(context.Context, *pgx.ConnConfig) error) error {
	timeout := l.timeout()
	if migration.NonTransactional {
		timeout = l.indexBuildTimeout()
	}
	return l.watchExec(ctx, conn, LockTimeoutError{Migration: migration.Name, NonTransactional: migration.NonTransactional, Timeout: timeout}, signIn, func(ctx context.Context) error {
		var err error
		if migration.NonTransactional {
			// The extended protocol independently refuses a second statement, even if the server's
			// parser ever differs from the loader's reading.
			_, err = conn.Exec(ctx, migration.SQL, pgx.QueryExecModeExec)
		} else {
			_, err = conn.Exec(ctx, migration.SQL)
		}
		return err
	})
}

// watchExec runs fn on conn while a diagnostic watch reads what conn's backend waits for, every
// watchInterval of bound's Timeout on l's Clock. bound names the wait: its Migration, whether it
// is NonTransactional, whether it is the FirstLock, and its Timeout. A cancellation with SQLSTATE
// 55P03 returns bound as a *LockTimeoutError, with the last LockWait the watch observed, the
// watch's last error, Postgres's cancellation and each holder's diagnosis (diagnoseHolders); any
// other error comes back prefixed with bound's Migration.
func (l Locking) watchExec(ctx context.Context, conn *pgx.Conn, bound LockTimeoutError, signIn func(context.Context, *pgx.ConnConfig) error, fn func(context.Context) error) error {
	// The watch's own copy of the configuration (pgx.Conn.Config), which signIn may give a fresh
	// password before each dial.
	config := conn.Config()
	dial := func(ctx context.Context) (*pgx.Conn, error) {
		if signIn != nil {
			if err := signIn(ctx, config); err != nil {
				return nil, fmt.Errorf("sign the lock watch in: %w", err)
			}
		}
		dialed, err := pgx.ConnectConfig(ctx, config)
		if err != nil {
			return nil, fmt.Errorf("connect the lock watch: %w", err)
		}
		return dialed, nil
	}
	watch := startWatch(ctx, l.clock(), watchInterval(bound.Timeout), dial, conn.PgConn().PID())
	err := fn(ctx)
	wait, watchErr := watch.stop()
	if err == nil {
		return nil
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == lockNotAvailable {
		timedOut := &bound
		timedOut.Wait, timedOut.WatchErr, timedOut.Err = wait, watchErr, err
		if wait != nil {
			timedOut.Diagnoses = diagnoseHolders(ctx, l.clock(), dial, wait.Holders)
		}
		return timedOut
	}
	return fmt.Errorf("migration %s: %w", bound.Migration, err)
}

// diagnoseHolders reads holderDiagnosis for each of holders on a connection of its own, in a
// read-only transaction, within LockTimeout on c: the migration's own transaction is aborted by
// its cancellation, and a diagnosis that cannot be had must not hold the runner up. A connection
// that cannot be had is one diagnosis saying why. Rolling that transaction back and closing that
// connection run on a context of their own, bounded by diagnosisCleanupTimeout on c, so neither
// holds the runner up either. c is the runner's Locking's Clock. The bound is LockTimeout whatever
// that Locking's Timeout: it bounds the diagnosis's reads, not a lock wait, and a test's shorter
// Timeout would cut the diagnoses the test reads.
func diagnoseHolders(ctx context.Context, c clock.Clock, dial func(context.Context) (*pgx.Conn, error), holders []Session) []string {
	if len(holders) == 0 {
		return nil
	}
	ctx, cancel := c.WithTimeout(ctx, LockTimeout)
	defer cancel()
	conn, err := dial(ctx)
	if err != nil {
		return []string{"diagnosis not collected: " + err.Error()}
	}
	// The rollback goes first and the close second: the rollback needs the connection the close
	// ends. Both run on one context of their own (diagnosisCleanupTimeout), which bounds the two
	// together.
	var tx pgx.Tx
	defer func() {
		cleanupCtx, cancel := c.WithTimeout(context.WithoutCancel(ctx), diagnosisCleanupTimeout)
		defer cancel()
		if tx != nil {
			_ = tx.Rollback(cleanupCtx)
		}
		_ = conn.Close(cleanupCtx)
	}()
	tx, err = conn.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return []string{"diagnosis not collected: " + diagnosisFailure(err)}
	}
	diagnoses := make([]string, len(holders))
	for i, holder := range holders {
		diagnoses[i] = holderDiagnosis(ctx, tx, holder.PID)
	}
	return diagnoses
}

// LockWait is a lock a migration's backend was waiting for and the sessions ahead of it.
type LockWait struct {
	// LockType is pg_locks.locktype: relation for a table or index, transactionid for a row
	// another transaction has changed, and so on.
	LockType string
	// Mode is the lock mode it asked for, AccessExclusiveLock for most ALTER TABLE.
	Mode string
	// Object is the relation's name for a relation lock, and the lock type for any other.
	Object string
	// Holders are the sessions pg_blocking_pids named, oldest transaction first.
	Holders []Session
}

// Session is a database session a migration was queued behind or the census reports. It holds no
// query text: what names a session here goes to the service's or the deployment's logs, and the
// one place the census prints a session's query, a refusing lock holder's diagnosis, prints it
// redacted (holderDiagnosis). XactAge is how long its transaction had been open when it was read,
// to the microsecond Postgres keeps, nil when it was in no transaction or the census cannot see
// its transaction: pg_stat_activity shows another role's xact_start, and its state, only to a
// superuser, a member of that role or a member of pg_read_all_stats, records neither for a
// session with track_activities off (untrackedState), and never records a WAL sender's
// xact_start, to any role, though a replication=database connection runs SQL in transactions.
// The census takes only an idle session (idleState) that shows none for one in no transaction,
// and refuses any other lock holder whose age it cannot see, so a deployment that grants the
// census's role pg_read_all_stats lets it read the age of a holder of another role instead; a
// holder of the census's own role it sees, unless it is a WAL sender. Autovacuum is an autovacuum
// worker, which the census tells apart however much Postgres hides (lockHolders).
type Session struct {
	PID         uint32         `json:"pid"`
	User        string         `json:"user"`
	Application string         `json:"application"`
	State       string         `json:"state"`
	XactAge     *time.Duration `json:"xact_age"`
	Autovacuum  bool           `json:"autovacuum"`
}

// untrackedState is the state pg_stat_activity shows for a session with track_activities off,
// when the census's role may see that session: Postgres then records neither its activity text nor
// its transaction's start.
const untrackedState = "disabled"

// idleState is the state pg_stat_activity shows for a session waiting for its client outside a
// transaction, the one state in which the census takes a session that shows no transaction start
// for one in no transaction (holderRefusal says why).
const idleState = "idle"

// String is the session as every message names it, saying which fields Postgres hid.
func (s Session) String() string {
	user := "user " + s.User
	switch {
	case s.Autovacuum:
		user = "autovacuum worker"
	case s.User == "":
		user = "user not visible"
	}
	state := s.State
	age := "transaction age not visible"
	switch {
	case s.XactAge != nil:
		age = "transaction open " + s.XactAge.String()
	case state == idleState:
		age = "in no transaction when read"
	}
	if state == "" {
		state = "state not visible"
	}
	return fmt.Sprintf("pid %d (%s, application %q, %s, %s)", s.PID, user, s.Application, state, age)
}

// sessionList names the sessions for a sentence, or none.
func sessionList(sessions []Session) string {
	if len(sessions) == 0 {
		return "none"
	}
	parts := make([]string, len(sessions))
	for i, s := range sessions {
		parts[i] = s.String()
	}
	return strings.Join(parts, "; ")
}

// LockTimeoutError is a migration that gave up waiting for a lock. A transactional migration
// rolled back; a concurrent build or drop may have left an INVALID index, which the next attempt
// drops, and a build then builds again.
type LockTimeoutError struct {
	Migration        string
	NonTransactional bool
	// Drop reports that the timed-out statement was a marked migration's concurrent drop of an
	// index (ExecNonTransactional sets it), not a concurrent build or the drop of a build's leftover.
	Drop bool
	// FirstLock reports that the timeout ended the runner's SHARE UPDATE EXCLUSIVE first lock
	// (FirstLockTimeout) rather than one of the migration's own statements.
	FirstLock bool
	// Timeout is the lock_timeout the runner set for the timed-out wait: the first lock's
	// (FirstLockTimeout) when FirstLock is true, its Locking's IndexBuildTimeout when
	// NonTransactional is true, which bounded each wait of the concurrent build or drop and of the
	// drop of a build's leftover, or else its Locking's Timeout, which bounded each of the
	// migration's lock waits unless the migration set its own.
	Timeout time.Duration
	// Wait is the lock the watch last saw the migration waiting for, nil when it saw none.
	Wait *LockWait
	// WatchErr is the last error the watch's reads met, which is why Wait can be nil.
	WatchErr error
	// Diagnoses are the holders' diagnoses (holderDiagnosis), read just after the cancellation,
	// one for each of Wait.Holders.
	Diagnoses []string
	// Err is Postgres's own cancellation.
	Err error
}

func (e *LockTimeoutError) Error() string {
	var b strings.Builder
	effect := " and applied nothing"
	if e.NonTransactional {
		effect = "; a concurrent build or drop may have left an INVALID index, which the next attempt drops, and a build then builds again"
	}
	bound := fmt.Sprintf("%s unless the migration sets its own", e.Timeout)
	switch {
	case e.FirstLock:
		bound = fmt.Sprintf("the first lock's %s", e.Timeout)
	case e.NonTransactional && e.Drop:
		bound = fmt.Sprintf("the concurrent drop's %s", e.Timeout)
	case e.NonTransactional:
		bound = fmt.Sprintf("the index build's %s", e.Timeout)
	}
	if e.Wait == nil {
		fmt.Fprintf(&b, "migration %s gave up waiting for a lock when its lock_timeout ran out (%s)%s; the lock watch did not see which lock", e.Migration, bound, effect)
		if e.WatchErr != nil {
			fmt.Fprintf(&b, " (%v)", e.WatchErr)
		}
		fmt.Fprintf(&b, ". Find the transactions open longer than that: select pid, usename, application_name, state, xact_start, query from pg_stat_activity where xact_start < now() - interval '%d milliseconds' order by xact_start", e.Timeout.Milliseconds())
	} else {
		fmt.Fprintf(&b, "migration %s gave up waiting for %s on %s when its lock_timeout ran out (%s)%s", e.Migration, e.Wait.Mode, e.Wait.Object, bound, effect)
		if len(e.Wait.Holders) > 0 {
			fmt.Fprintf(&b, "; it was queued behind %s", sessionList(e.Wait.Holders))
		}
		switch {
		case e.Wait.LockType == "relation":
			fmt.Fprintf(&b, ". Find the sessions holding locks on %s: select a.pid, a.usename, a.application_name, a.state, a.xact_start, a.query from pg_locks l join pg_stat_activity a on a.pid = l.pid where l.granted and l.relation = '%s'::regclass order by a.xact_start", e.Wait.Object, strings.ReplaceAll(e.Wait.Object, "'", "''"))
		case len(e.Wait.Holders) > 0:
			pids := make([]string, len(e.Wait.Holders))
			for i, holder := range e.Wait.Holders {
				pids[i] = strconv.FormatUint(uint64(holder.PID), 10)
			}
			fmt.Fprintf(&b, ". Read them: select pid, usename, application_name, state, xact_start, query from pg_stat_activity where pid in (%s)", strings.Join(pids, ", "))
		default:
			fmt.Fprintf(&b, ". Find the transactions open longer than the timeout: select pid, usename, application_name, state, xact_start, query from pg_stat_activity where xact_start < now() - interval '%d milliseconds' order by xact_start", e.Timeout.Milliseconds())
		}
	}
	for _, diagnosis := range e.Diagnoses {
		b.WriteString("; " + diagnosis)
	}
	fmt.Fprintf(&b, "; end the holder or let it finish, then start the service again: %v", e.Err)
	return b.String()
}

func (e *LockTimeoutError) Unwrap() error { return e.Err }

// watchReadings is how many times a watch reads inside the lock_timeout of the wait it watches: it
// reads every watchInterval, a 25th of the wait's lock_timeout: 200 ms for the statements at
// LockTimeout, 80 ms for the first lock at FirstLockTimeout, 12 s for a concurrent build or its
// drop at IndexBuildLockTimeout.
const watchReadings = 25

// watchInterval is how often a watch reads what the migration waits for under the lock_timeout
// timeout: a 25th of the wait's lock_timeout: 200 ms for the statements at LockTimeout, 80 ms for
// the first lock at FirstLockTimeout, 12 s for a concurrent build or its drop at
// IndexBuildLockTimeout, so the last reading before Postgres gives up names the wait. The shortest
// Timeout or IndexBuildTimeout a Locking takes (timeoutRefusal), and so the shortest first-lock
// timeout, is a millisecond, so the interval is at least 40 µs, never the zero or negative
// interval that clock.NewTicker refuses with a panic.
func watchInterval(timeout time.Duration) time.Duration { return timeout / watchReadings }

// lockWaitQuery reads the lock backend $1 is waiting for, if any, and the sessions ahead of it, each
// transaction's age in nanoseconds, as Session's time.Duration decodes it.
const lockWaitQuery = `
	select w.locktype, w.mode, coalesce(w.relation::regclass::text, w.locktype),
		coalesce((
			select json_agg(json_build_object(
				'pid', a.pid, 'user', a.usename, 'application', a.application_name,
				'state', a.state, 'xact_age', (extract(epoch from now() - a.xact_start) * 1000000000)::bigint)
				order by a.xact_start)
			from pg_stat_activity a
			where a.pid = any(pg_blocking_pids(w.pid))
		), '[]')
	from pg_locks w
	where w.pid = $1 and not w.granted
	limit 1`

// watch reads what one backend is waiting for at each tick of a clock.Ticker on the runner's
// Locking's Clock until stopped, a watchInterval apart: on the real clock a 25th of the wait's
// lock_timeout: 200 ms for the statements at LockTimeout, 80 ms for the first lock at
// FirstLockTimeout; on a clocktest.Fake only at a tick the test moves the fake to. The ticker arms
// each tick only once the reading before it is done, so a test that sees the next tick armed
// knows that reading has returned. It reads on a connection of its own, since the backend's own
// connection is busy with the statement that waits: one dial opens, at the first reading, so a
// migration that finishes inside one interval dials nothing, and closed when the watch stops. A
// connection outside every pool keeps it clear of a shared pool whose callers the migration may be
// holding up.
type watch struct {
	cancel context.CancelFunc
	done   chan struct{}
	// wait and err are written by the watch's goroutine alone and read by stop once it has ended.
	wait *LockWait
	err  error
	// heldBack is true exactly when the latest reading observed was held back: an empty reading of
	// the recorded wait, taken just after a reading that was not held back.
	// Only the watch's goroutine touches it.
	heldBack bool
}

func startWatch(ctx context.Context, c clock.Clock, interval time.Duration, dial func(context.Context) (*pgx.Conn, error), pid uint32) *watch {
	ctx, cancel := context.WithCancel(ctx)
	w := &watch{cancel: cancel, done: make(chan struct{})}
	go w.run(ctx, c, interval, dial, pid)
	return w
}

func (w *watch) run(ctx context.Context, c clock.Clock, interval time.Duration, dial func(context.Context) (*pgx.Conn, error), pid uint32) {
	defer close(w.done)
	var conn *pgx.Conn
	// The close of the watch's own connection is bounded on the wall clock, not on c: it guards a
	// transport that has failed, which no test waits out, and on a fake that a test never moves it
	// would bound nothing.
	closeConn := func() {
		if conn == nil {
			return
		}
		closing, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		conn.Close(closing)
		conn = nil
	}
	defer closeConn()
	// read takes one reading, on the connection it dials first where the watch has none.
	read := func() {
		if conn == nil {
			dialed, err := dial(ctx)
			if err != nil {
				if ctx.Err() == nil {
					w.err = err
				}
				return
			}
			conn = dialed
		}
		var wait LockWait
		err := conn.QueryRow(ctx, lockWaitQuery, pid).Scan(&wait.LockType, &wait.Mode, &wait.Object, &wait.Holders)
		switch {
		case err == nil:
			w.observe(&wait)
		case errors.Is(err, pgx.ErrNoRows):
			w.observe(nil)
		case ctx.Err() == nil:
			// A failed read says nothing about the wait, so it is not observed at all: it neither
			// holds a reading back nor ends a run of empty ones. Do not call observe here, even with
			// nil: [named, empty, failed read, empty] would then name a holder that has left.
			w.err = err
			closeConn()
		}
	}
	ticks := clock.NewTicker(c, interval, false)
	defer ticks.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticks.C():
		}
		ticks.Took()
		read()
		ticks.Next()
	}
}

// observe records one reading of what the migration waits for; wait is nil when it was not
// waiting at that reading. pg_locks and pg_blocking_pids read the lock table in separate passes, so
// one reading taken as the cancellation dequeues the migration can list its ungranted lock with no
// blocker: an empty reading of the recorded wait's lock is held back rather than replacing it. A
// second empty reading in a row does replace it, since a holder that has left - or one
// pg_blocking_pids cannot name, such as a prepared transaction, which it reports as pid 0 - must
// not stay named.
func (w *watch) observe(wait *LockWait) {
	if wait == nil {
		// Not waiting at this reading: an earlier wait the migration got past stays recorded, since
		// only a later one it did not get past would replace it, and a later wait starts afresh.
		w.heldBack = false
		return
	}
	sameLock := w.wait != nil && w.wait.Mode == wait.Mode && w.wait.Object == wait.Object
	w.heldBack = len(wait.Holders) == 0 && sameLock && !w.heldBack
	if !w.heldBack {
		w.wait = wait
	}
}

// stop ends the watch and returns the last wait it saw and the last error its reads met.
func (w *watch) stop() (*LockWait, error) {
	w.cancel()
	<-w.done
	return w.wait, w.err
}
