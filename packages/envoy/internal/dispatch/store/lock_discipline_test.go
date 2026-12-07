package store

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/sjawhar/envoy/internal/clock"
	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/pgmigrate"
	"github.com/sjawhar/envoy/internal/testwait"
	"github.com/sjawhar/envoy/lockwaittest"
)

// shortLockTimeout is the Timeout a test gives the one store it runs (underLocking) where no
// verdict reads the lock watch, and the IndexBuildTimeout it gives such a store where a concurrent
// build must time out behind a holder within the test: Postgres's own lock_timeout, a timer of the
// server that no clock of the module reaches, which a test may shorten where no verdict depends on
// how short it is. A lock_timeout counts only the time a statement waits for a lock another session
// holds, and each such test runs on a database of its own, where the one lock its runner or census
// waits for is the lock the test holds until it has read the outcome. So a slow server only makes
// the timeout fire later: it neither lets the held wait through nor ends a wait the test did not
// set up, since none comes. Autovacuum, the one session the test does not start, takes no lock on
// these tables: a database copied from a template has no statistics, from which autovacuum reads
// what a table owes, and a table a test creates holds a few rows, short of autovacuum's
// thresholds. A row whose verdict reads the lock or the holder a *pgmigrate.LockTimeoutError names
// keeps production's Timeout (zero) instead (watchReadsTheWait says why), and so does a row whose
// verdict depends on the Timeout itself: under a shorter one, a wait that NOWAIT, a shorter
// lock_timeout set after the pin or another bound short of 5 s ends passes too, so such a row
// keeps the 5 s and reads that its wait lasted it, as
// TestMigrateBoundsTheWaitForALockAnotherTransactionHolds does.
const shortLockTimeout = 100 * time.Millisecond

// underLocking gives store the lock discipline a test runs it under (Store.locking): timeout as its
// Timeout, zero for production's, and a clocktest.Fake as its Clock, on which every timer
// Store.locking's doc lists runs. It keeps the IndexBuildTimeout the test set. It returns the fake,
// which moves only where the test moves it.
func underLocking(store *Store, timeout time.Duration) *clocktest.Fake {
	fake := clocktest.New(time.Unix(0, 0).UTC())
	store.locking.Clock = fake
	store.locking.Timeout = timeout
	return fake
}

// retryPause is the pause the runner arms after its attempt numbered attempt, from 1, has timed
// out: pgmigrate.LockTimeoutRetryPause, doubled after each attempt before it
// (pgmigrate.LockTimeoutRetryPause << (attempt-1)), 2 s after the first attempt and 4 s after the
// second.
func retryPause(attempt int) time.Duration {
	return pgmigrate.LockTimeoutRetryPause << (attempt - 1)
}

// awaitThePause waits until the runner, whose clock is fake, has armed its pause after attempt:
// retryPause(attempt) from the fake's moment. The runner arms it only once the attempt has
// returned a lock timeout (SQLSTATE 55P03) and rolled back, holding nothing, so the arming is the
// fact that the attempt gave up at the server's lock_timeout. A runner that never gives up, as one
// whose lock waits no lock_timeout bounds, fails this wait at the test binary's deadline less
// testwait's margin, naming the attempt.
func awaitThePause(t *testing.T, fake *clocktest.Fake, attempt int) {
	t.Helper()
	fake.AwaitArmedAt(t, fmt.Sprintf("the runner's pause after its attempt %d timed out", attempt), fake.Now().Add(retryPause(attempt)))
}

// movePastThePause waits for the runner's pause after attempt (awaitThePause) and moves fake past
// it, so the runner makes its next attempt.
func movePastThePause(t *testing.T, fake *clocktest.Fake, attempt int) {
	t.Helper()
	awaitThePause(t, fake, attempt)
	fake.Advance(retryPause(attempt))
}

// movePastEveryPause moves fake past the runner's pause after each attempt but the last
// (movePastThePause), so the runner makes every attempt pgmigrate.LockTimeoutAttempts allows.
func movePastEveryPause(t *testing.T, fake *clocktest.Fake) {
	t.Helper()
	for attempt := 1; attempt < pgmigrate.LockTimeoutAttempts; attempt++ {
		movePastThePause(t, fake, attempt)
	}
}

// watchReadsTheWait has the runner's lock watch, which runs on the store's fake clock, take a
// reading while the runner waits for mode on relation. The watch reads only at a tick the test
// moves the fake to, and arms its first tick as the attempt starts (pgmigrate.Locking), so this
// waits through testwait until pg_locks shows the statement queued (waitForQueuedLock), then moves
// the fake to that tick. The reading must land before Postgres ends the wait at the Locking's
// Timeout, so a row that calls this runs under production's Timeout (zero): a row whose verdict
// needs a step to finish inside a shortened server bound keeps production's value, which no slowed
// step outlasts. The steps inside it are the test's read of pg_locks, this move and the watch's one
// dial and query.
func watchReadsTheWait(t *testing.T, store *Store, fake *clocktest.Fake, relation, mode string) {
	t.Helper()
	waitForQueuedLock(t, store, relation, mode)
	armed := fake.AwaitArmed(t, "the lock watch's first tick", 1)
	fake.Set(armed[0])
}

// everyAttemptTimesOut drives the runner, under production's Timeout on fake, through each of its
// attempts at a migration that waits for mode on relation until Postgres's lock_timeout ends the
// wait: in each, the lock watch reads the wait (watchReadsTheWait), and after each but the last the
// test moves the clock past the runner's pause (movePastThePause). The runner's error after the
// last attempt is the caller's to read.
func everyAttemptTimesOut(t *testing.T, store *Store, fake *clocktest.Fake, relation, mode string) {
	t.Helper()
	for attempt := 1; attempt <= pgmigrate.LockTimeoutAttempts; attempt++ {
		watchReadsTheWait(t, store, fake, relation, mode)
		if attempt < pgmigrate.LockTimeoutAttempts {
			movePastThePause(t, fake, attempt)
		}
	}
}

// lockWaitBegan waits through testwait until a backend of store's database waits for a lock of
// locktype, a value of pg_locks' locktype column, and returns the moment that wait began, on the
// database's clock (pg_locks' waitstart). A test that holds the one lock of that type the code
// under test waits for sees that one wait. ended reports whether the wait the test expects is
// already over, as the runner's pause or the census's return says, and a wait that ended before a
// reading of pg_locks saw it fails the test at once: it lasted far less than the lock_timeout the
// test holds it to.
func lockWaitBegan(t *testing.T, store *Store, locktype string, ended func() bool) time.Time {
	t.Helper()
	ctx := context.Background()
	return testwait.Until(t, fmt.Sprintf("a backend of this database to wait for a %s lock, with the moment its wait began", locktype), func() (time.Time, bool) {
		var began *time.Time
		if err := store.Pool.QueryRow(ctx, `select min(l.waitstart) from pg_locks l join pg_stat_activity a on a.pid = l.pid
			where a.datname = current_database() and l.locktype = $1 and not l.granted`, locktype).Scan(&began); err != nil {
			t.Fatalf("read when a wait for a %s lock began: %v", locktype, err)
		}
		if began != nil {
			return *began, true
		}
		if ended() {
			t.Fatalf("the wait for a %s lock ended before a reading of pg_locks saw it, far short of the lock_timeout it was to wait out", locktype)
		}
		return time.Time{}, false
	})
}

// waitedSince is how long it is since since on the database's clock (clock_timestamp()). Read once
// a wait that began at since has ended, it is at least as long as that wait lasted.
func waitedSince(t *testing.T, store *Store, since time.Time) time.Duration {
	t.Helper()
	var waited time.Duration
	if err := store.Pool.QueryRow(context.Background(), "select clock_timestamp() - $1::timestamptz", since).Scan(&waited); err != nil {
		t.Fatalf("read how long it is since %s on the database's clock: %v", since, err)
	}
	return waited
}

// lockTimeoutPastTheGiveUp is a Timeout under which no lock wait ends before every shared wait of t
// gives up (testwait.GiveUpAt): the span from now to that moment, in the whole milliseconds a
// pgmigrate.Locking takes, and the largest lock_timeout Postgres takes, 2147483647 ms, under
// -timeout 0, where no wait gives up. A wait the test holds open under it can end only where the
// test ends it, or after the test has failed by name.
func lockTimeoutPastTheGiveUp(t *testing.T) time.Duration {
	t.Helper()
	const largest = math.MaxInt32 * time.Millisecond
	giveUp, bounded := testwait.GiveUpAt(t)
	if !bounded {
		return largest
	}
	return min(max(time.Until(giveUp).Truncate(time.Millisecond)+time.Millisecond, time.Millisecond), largest)
}

// migrationKeyHeld reports whether a session of store's database holds migrationLockKey: one
// reading of pg_locks, the granted rows of migrationKeyRows.
func migrationKeyHeld(t *testing.T, store *Store) bool {
	t.Helper()
	var held bool
	if err := store.Pool.QueryRow(context.Background(), "select exists (select 1 "+migrationKeyRows+" and granted)", migrationLockKey).Scan(&held); err != nil {
		t.Fatalf("read whether a session holds the migration key: %v", err)
	}
	return held
}

// awaitTheMigrationKeyFree waits through testwait until no session of store's database holds
// migrationLockKey (migrationKeyHeld). A test on a fake clock calls it before it lets the runner
// make a try for the key that a session the runner closed may still hold: before it moves the
// clock past the pause after an attempt at a concurrent build, whose connection the runner closes.
//
// The runner frees the key before each step returns, with pg_advisory_unlock (unlockMigrations,
// freeKeyThenClose). Where it cannot - an unlock that fails or answers false, a lock that failed
// after it may have been granted, a connection pgx closed when a context ended inside a statement -
// it closes the connection instead, and the key goes only once Postgres has ended that backend:
// pgx's Close sends Terminate, closes the socket and returns, with no wait for the backend, so the
// runner can go on and try the key while the server still holds it for a session whose client is
// gone. A try refused that way arms lockMigrations' pause on the store's clock. On the real clock
// that is one pause of migrationLockFirstPause; on a fake one the runner waits until the test moves
// the fake, and a test that never does hangs to the test binary's timeout. This wait gives up at
// testwait's give-up instead, naming the key.
func awaitTheMigrationKeyFree(t *testing.T, store *Store) {
	t.Helper()
	testwait.Until(t, fmt.Sprintf("no session of this database to hold the migration key %d", migrationLockKey), func() (string, bool) {
		if migrationKeyHeld(t, store) {
			return "a session holds the key", false
		}
		return "free", true
	})
}

// receiveMovingPastTheKeyPauses waits through testwait for the answer the runner sends on
// returned, and returns it, where the runner, on fake, applies a concurrent build and goes on to
// another migration. A session the runner closed without freeing the key on can still hold it when
// the next migration tries (awaitTheMigrationKeyFree says when that is), and the runner then waits
// in lockMigrations' pause on fake. No test can wait between two migrations of one run, so this
// moves the fake past that pause instead: each time the fake shows it armed,
// migrationLockFirstPause from the fake's moment, and pg_locks shows the key free, it moves the fake
// to it. The runner is in the pause and takes nothing, and no other session takes the key, so the
// try the move starts is granted and no longer pause follows. No other timer of the runner's falls
// due at that moment: the lock watch's tick is a 25th of the watched wait's lock_timeout ahead
// (200 ms for a migration's statements and 80 ms for the runner's first lock at production's
// Timeout, 4 ms for each at shortLockTimeout, 12 s for a concurrent build at
// pgmigrate.IndexBuildLockTimeout), the restore of a concurrent build's settings 1 s, the bounds of
// a holder's diagnosis 5 s and 1 s, the pause between two attempts 2 s then 4 s; and each but the
// last is armed while the runner holds the key, when this moves nothing. The one bound is
// testwait's give-up, whose failure names what was armed on the fake at the last reading and
// whether the key was held.
func receiveMovingPastTheKeyPauses(t *testing.T, store *Store, fake *clocktest.Fake, what string, returned <-chan error) error {
	t.Helper()
	var answer error
	testwait.Until(t, what+", the test moving the store's clock past each pause the runner arms between two tries for the migration key once no session holds the key", func() (string, bool) {
		select {
		case answer = <-returned:
			return "returned", true
		default:
		}
		now := fake.Now()
		armed := fake.Armed()
		if !slices.ContainsFunc(armed, now.Add(migrationLockFirstPause).Equal) {
			return fmt.Sprintf("the fake at %s, no pause of lockMigrations armed; armed: %v", now, armed), false
		}
		if migrationKeyHeld(t, store) {
			return fmt.Sprintf("the fake at %s, lockMigrations' pause armed, and a session holds the key; armed: %v", now, armed), false
		}
		fake.SetWhen(func(now time.Time, pending []time.Time) (time.Time, bool) {
			pause := now.Add(migrationLockFirstPause)
			return pause, slices.ContainsFunc(pending, pause.Equal)
		})
		return fmt.Sprintf("moved the fake past lockMigrations' pause at %s", now.Add(migrationLockFirstPause)), false
	})
	return answer
}

// keyRunner is one of the runners receiveEveryRunnerMovingPastTheKeyPauses waits for: the name its
// failure and the give-up give it, and the channel its migrate sends its one answer on.
type keyRunner struct {
	name     string
	returned <-chan error
}

// receiveEveryRunnerMovingPastTheKeyPauses waits through testwait for the answer of each of
// runners, which migrate at once, every one on a store whose clock is fake (Store.locking), on which
// a runner refused the migration key arms its pause between two tries (lockMigrations). Each answer
// that is an error fails the test as it comes, naming its runner.
//
// While a runner has not returned and no session holds the key (migrationKeyHeld), the test moves
// the fake to the earliest deadline armed on it, once one no further off than
// migrationLockMaxPause is, so no runner waits a pause out on the wall clock. While a session holds
// the key the fake stays where it is: a try for the key would be refused then wherever it landed,
// and the holder arms timers of its own on that clock while it holds the key - the lock watch's
// tick, 200 ms off for a migration's statements at production's Timeout, which is the key's third
// pause, and 80 ms off for the runner's first lock, and the bound on the restore of a concurrent
// build's settings, 1 s, which is migrationLockMaxPause. A move past a tick only has the watch read
// pg_locks; a move past the bound ends the restore's context while its statements run, and the
// boot fails on it: moved so whatever held the key, each of 20 races of
// TestTwoBootsAtOnceOverAnInvalidLeftoverNeverDeadlock on the pod failed in a restore ("restore
// session settings: timeout: context deadline exceeded", or the same of session_authorization or
// role). A runner that takes the key between the reading of pg_locks and the move has armed no more
// than its watch's first tick by then: the restore's bound is armed only once a build is over.
// The one bound is testwait's give-up, whose failure names the runners that have not returned and
// what was armed on the fake at the last reading.
func receiveEveryRunnerMovingPastTheKeyPauses(t *testing.T, store *Store, fake *clocktest.Fake, what string, runners []keyRunner) {
	t.Helper()
	returned := make([]bool, len(runners))
	testwait.Until(t, what+", the test moving the store's clock past each pause a runner arms between two tries for the migration key while no session holds the key", func() (string, bool) {
		var left []string
		for i, runner := range runners {
			if returned[i] {
				continue
			}
			select {
			case err := <-runner.returned:
				returned[i] = true
				if err != nil {
					t.Errorf("%s failed: %v", runner.name, err)
				}
			default:
				left = append(left, runner.name)
			}
		}
		if len(left) == 0 {
			return "every runner returned", true
		}
		if migrationKeyHeld(t, store) {
			return fmt.Sprintf("not returned: %s; a session holds the key; armed on the store's clock: %v", strings.Join(left, ", "), fake.Armed()), false
		}
		armed, _ := fake.SetWhen(func(now time.Time, pending []time.Time) (time.Time, bool) {
			if len(pending) == 0 {
				return now, false
			}
			return pending[0], pending[0].Sub(now) <= migrationLockMaxPause
		})
		return fmt.Sprintf("not returned: %s; no session holds the key; armed on the store's clock: %v", strings.Join(left, ", "), armed), false
	})
}

// A Store Open returns runs production's lock discipline, the zero pgmigrate.Locking: its Timeout
// and its IndexBuildTimeout are zero, which pgmigrate reads as LockTimeout and
// IndexBuildLockTimeout, and its Clock is nil, which pgmigrate reads as clock.Real(), the clock of
// the runner's pauses and lock watch, and which clk reads the same way for lockMigrations' pause
// and the held time a search items fill batch answers (fillSearchItemsBatch) alone. They are read
// from the store (locking) and from Postgres: a
// migration the store applies records the lock_timeout it ran under, 5s, and a census of the same
// database, the store's census under the zero Locking, counts a row wherever its own lock_timeout is
// not the one the migration recorded, so the runner and the census wait under one bound. The
// attempts and the pauses between them are pgmigrate's, the same for every Locking: three
// attempts, with pauses of 2 s then 4 s between them, doubling from LockTimeoutRetryPause. The row
// fails if Open gave the store another Timeout, another IndexBuildTimeout or another clock.
func TestAStoreOpenReturnsRunsProductionsLockDiscipline(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := openEmptyTestStore(t)
	if store.locking.Timeout != 0 {
		t.Errorf("the Timeout of a Store Open returned = %v, want zero, which pgmigrate reads as LockTimeout (%v)", store.locking.Timeout, pgmigrate.LockTimeout)
	}
	if store.locking.IndexBuildTimeout != 0 {
		t.Errorf("the IndexBuildTimeout of a Store Open returned = %v, want zero, which pgmigrate reads as IndexBuildLockTimeout (%v)", store.locking.IndexBuildTimeout, pgmigrate.IndexBuildLockTimeout)
	}
	if store.locking.Clock != nil || store.clk() != clock.Real() {
		t.Errorf("the lock discipline of a Store Open returned runs on %T, from a Clock of %T, want clock.Real() from a nil Clock", store.clk(), store.locking.Clock)
	}
	if pgmigrate.LockTimeout != 5*time.Second || pgmigrate.LockTimeoutAttempts != 3 || pgmigrate.LockTimeoutRetryPause != 2*time.Second {
		t.Errorf("the runner's discipline is LockTimeout %v, %d attempts and a first pause of %v that doubles, want production's 5s, 3 and 2s", pgmigrate.LockTimeout, pgmigrate.LockTimeoutAttempts, pgmigrate.LockTimeoutRetryPause)
	}
	set := fstest.MapFS{
		"migrations/0001_seen.up.sql":     {Data: []byte("create table seen as select current_setting('lock_timeout') as lock_timeout")},
		"migrations/0002_note.up.sql":     {Data: []byte("alter table seen add column note text")},
		"migrations/0002_note.census.sql": {Data: []byte("select count(*) from seen where lock_timeout <> current_setting('lock_timeout')")},
	}
	if err := store.migrateThrough(ctx, set, 1); err != nil {
		t.Fatalf("migrate through 0001: %v", err)
	}
	var seen string
	if err := store.Pool.QueryRow(ctx, "select lock_timeout from seen").Scan(&seen); err != nil {
		t.Fatalf("read the lock_timeout 0001 ran under: %v", err)
	}
	if seen != "5s" {
		t.Errorf("a migration of a Store Open returned ran under lock_timeout %q, want 5s", seen)
	}
	report, err := census(ctx, store.Pool.Config().ConnString(), set, pgmigrate.CensusOptions{})
	if err != nil {
		t.Fatalf("census: %v", err)
	}
	if len(report.Pending) != 1 || report.Pending[0].Count == nil || *report.Pending[0].Count != 0 {
		t.Errorf("the census's count of rows whose lock_timeout is not its own = %+v, want one pending migration counting 0: the census waits under the lock_timeout the runner waited under", report.Pending)
	}
}

// At the store's runner: a context that ends a migration after its lock wait ended,
// while the migration runs a statement that waits on no lock, cut no lock wait, so Migrate returns
// the context's error and no *pgmigrate.LockTimeoutError, and its error names no holder. One would
// name the lock the migration already holds and a holder that has left, and tell whoever reads the
// boot's log to end that holder. The lock watch keeps the wait it read after the migration got past
// it, so the wait it answers says nothing of whether the migration still waited when the context
// ended. (internal/pgmigrate's TestACancelAfterTheLockWaitEndedIsNoLockTimeout holds Locking.Exec
// to the same; this row holds the runner that applies it.)
//
// The store runs under production's Timeout on a fake clock, so the lock watch reads only where the
// test moves the fake to its tick: once while the runner waits on the holder's lock, which the
// watch records, and once after the runner holds it and sleeps, which reads no wait and keeps that
// record. The first reading must land inside the 5 s the runner waits before Postgres cancels it,
// the value no slowed step outlasts (watchReadsTheWait). The watch arms each tick only once the
// reading before it is done (clock.Ticker), so the test knows each reading has returned when it
// sees the next tick armed.
func TestACancelAfterTheRunnersLockWaitEndedIsNoLockTimeout(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := openEmptyTestStore(t)
	fake := underLocking(store, 0)
	start := fake.Now()
	if _, err := store.Pool.Exec(ctx, "create table things (kind text)"); err != nil {
		t.Fatal(err)
	}
	holderConn := connectForTest(t, ctx, store)
	holder, err := holderConn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = holder.Rollback(context.Background()) })
	if _, err := holder.Exec(ctx, "lock table things in access share mode"); err != nil {
		t.Fatal(err)
	}
	set := fstest.MapFS{
		// The sleep outlasts every step of the test; the test ends it once it has read the error.
		"migrations/0001_added.up.sql": {Data: []byte("alter table things add column added int; select pg_sleep(3600)")},
	}
	cut, cancel := context.WithCancel(ctx)
	defer cancel()
	migrated := make(chan error, 1)
	go func() { migrated <- store.migrate(cut, set) }()

	waitForQueuedLock(t, store, "things", "AccessExclusiveLock")
	var runner uint32
	if err := store.Pool.QueryRow(ctx, "select pid from pg_stat_activity where datname = current_database() and "+lockwaittest.Waiting).Scan(&runner); err != nil {
		t.Fatalf("read the runner's backend, which waits on the holder's lock: %v", err)
	}
	t.Cleanup(func() {
		// The sleep does not notice its client has gone; end it, and the lock and key it holds.
		_, _ = store.Pool.Exec(context.Background(), "select pg_terminate_backend($1)", runner)
	})
	first := fake.AwaitArmed(t, "the lock watch's first tick", 1)[0]
	interval := first.Sub(start)
	fake.Set(first)
	fake.AwaitArmedAt(t, "the lock watch's tick after its reading of the wait", first.Add(interval))
	if err := holder.Rollback(ctx); err != nil {
		t.Fatalf("end the holder: %v", err)
	}
	testwait.Until(t, "the runner to hold the lock and sleep", func() (bool, bool) {
		var sleeping bool
		if err := store.Pool.QueryRow(ctx, `select coalesce(bool_or(wait_event = 'PgSleep'), false) from pg_stat_activity where pid = $1`, runner).Scan(&sleeping); err != nil {
			t.Fatalf("read whether the runner sleeps: %v", err)
		}
		return sleeping, sleeping
	})
	fake.Set(first.Add(interval))
	fake.AwaitArmedAt(t, "the lock watch's tick after its reading of no wait", first.Add(2*interval))
	cancel()
	err = testwait.Receive(t, "migrate to return once its context is cancelled", migrated)
	var named *pgmigrate.LockTimeoutError
	if errors.As(err, &named) {
		t.Errorf("migrate = %v\nwant no *pgmigrate.LockTimeoutError: the migration held its lock and waited on none when the context ended, yet the error names the wait on %+v", err, named.Wait)
	}
	if !errors.Is(err, context.Canceled) {
		t.Errorf("migrate = %v, want errors.Is(context.Canceled) to hold", err)
	}
	if holderPID := "pid " + strconv.FormatUint(uint64(holderConn.PgConn().PID()), 10); err != nil && strings.Contains(err.Error(), holderPID) {
		t.Errorf("migrate = %v, which names the holder (%s) that had left before the context ended", err, holderPID)
	}
}
