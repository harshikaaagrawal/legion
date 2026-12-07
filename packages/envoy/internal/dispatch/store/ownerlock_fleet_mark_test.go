package store

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/testwait"
)

// The owner lock beside an earlier build (ownerlock_fleet_test.go): the earlier build's mark, as
// the migration stamps it from an earlier build's publish and as it expires under writers in
// flight.

// ───── the earlier build's mark: the migration's, and its expiry ───────────

// ownerLockLegacyGateVersion is migration 20261115200014_owner_lock_legacy_gate's version.
const ownerLockLegacyGateVersion = 20261115200014

// The migration stamps the earlier build's mark at the newest dashboard publish of a build before
// it, when that publish is within the mark's window. An earlier build whose publish committed just
// before the migration ran made no arrival, since the trigger was not there yet, and it is not
// registered yet: a write of this build that starts then reads the mark and takes the owner's row
// beside its advisory lock, so while it is held between its owner lock and its write phase, the
// earlier build's write of the same owner - the row first - waits for it, and lands after it: both
// increments are kept. A publish older than the window, and no publish at all, which is what every
// test database has, leave no mark, and the write takes the advisory lock alone; a publish a minute
// inside the window is marked, so the migration's window is OwnerLockMarkWindow on both sides.
// Without the migration's insert the earlier build's write goes through while this build's is
// held, and is lost under it. The write's mode is read as the process recorded it
// (lastOwnerLockMode) and as its own statement answered it (modeTx).
func TestTheMigrationMarksAnEarlierBuildThatPublishedBeforeIt(t *testing.T) {
	// Not parallel: it reads the mode the process's latest owner lock took (lastOwnerLockMode), which every owner lock of the test binary writes.
	cases := []struct {
		name    string
		publish bool
		age     time.Duration
		legacy  bool
	}{
		{name: "an earlier build's publish just before the migration", publish: true, legacy: true},
		{name: "an earlier build's publish inside the mark's window", publish: true, age: OwnerLockMarkWindow - time.Minute, legacy: true},
		{name: "an earlier build's publish before the mark's window", publish: true, age: OwnerLockMarkWindow + time.Minute},
		{name: "no publish before the migration"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx := context.Background()
			s := openMigratedTestStore(t, ownerLockLegacyGateVersion-1)
			if _, err := s.Pool.Exec(ctx, `
				insert into projects (key, name, default_assignee) values ('FLT', 'Fleet', 'alice@example.com');
				insert into issues (key, number, project_key, rank, title, created_by) values ('FLT-1', 1, 'FLT', 'a', 'One', '{}')`); err != nil {
				t.Fatalf("seed the owner: %v", err)
			}
			issue := IssueOwner("FLT-1")
			if c.publish {
				// The earlier build's publish as legion-envoy-v30.24.0's dashboard.Publish writes it.
				if _, err := s.Pool.Exec(ctx, `
					insert into dashboard_builds (build, entry, commit) values ('earlier', '/assets/index-earlier.js', 'earlier0build')
					on conflict (build) do update set last_started_at = now()`); err != nil {
					t.Fatalf("publish as an earlier build: %v", err)
				}
				if _, err := s.Pool.Exec(ctx, `update dashboard_builds set last_started_at = now() - make_interval(secs => $1)`, c.age.Seconds()); err != nil {
					t.Fatalf("age the earlier build's publish: %v", err)
				}
			}
			if err := s.migrate(ctx, migrationFiles); err != nil {
				t.Fatalf("migrate from %d: %v", ownerLockLegacyGateVersion, err)
			}
			if marked := hasLegacyMark(t, s); marked != c.legacy {
				t.Errorf("after the migration the earlier build's mark is stamped: %t, want %t", marked, c.legacy)
			}

			writer, err := s.Pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer writer.Rollback(ctx)
			lock := recordModes(writer)
			if err := LockOwner(ctx, lock, issue); err != nil {
				t.Fatal(err)
			}
			want := ownerLockAdvisory
			if c.legacy {
				want = ownerLockAdvisoryAndRow
			}
			if mode := lastOwnerLockMode(); mode != want {
				t.Errorf("this build's write after the migration took the %s mode, want %s", mode, want)
			}
			if mode := lock.mode(); mode != want {
				t.Errorf("this build's write after the migration answered the %s mode in its own fleet read, want %s", mode, want)
			}
			if !c.legacy {
				return
			}
			var seq int
			if err := writer.QueryRow(ctx, `select last_seq from issues where key = $1`, issue.Key).Scan(&seq); err != nil {
				t.Fatal(err)
			}
			writerPID := writer.Conn().PgConn().PID()
			wrote := make(chan error, 1)
			go func() {
				_, err := raceWriter(ctx, t, s, rowFirstWriter, []Owner{issue}, []Owner{issue})
				wrote <- err
			}()
			// The earlier build's write either queues behind this build's write, which Postgres
			// records as backend writerPID blocking it, or goes through, which is the defect. The
			// wait ends on whichever comes first, and gives up only 30 s before the test binary's
			// deadline (testwait.Until), so a write that is merely slow to start is no failure.
			type earlyWrite struct {
				ended bool
				err   error
			}
			early := testwait.Until(t, "the earlier build's write to queue behind this build's write, or to end", func() (earlyWrite, bool) {
				select {
				case err := <-wrote:
					return earlyWrite{ended: true, err: err}, true
				default:
				}
				var queued bool
				if err := s.Pool.QueryRow(ctx, `
					select exists (select from pg_stat_activity where datname = current_database() and $1::integer = any(pg_blocking_pids(pid)))`,
					writerPID).Scan(&queued); err != nil {
					t.Fatal(err)
				}
				return earlyWrite{}, queued
			})
			ended := early.ended
			if ended {
				if early.err != nil {
					t.Fatalf("the earlier build's write: %v", early.err)
				}
				t.Errorf("the earlier build's write went through while this build's write was between its owner lock and its write phase; want it to wait for the owner's row")
			}
			if _, err := writer.Exec(ctx, ownerLock, OwnerLockNamespace, issue.LockKey()); err != nil {
				t.Fatal(err)
			}
			if _, err := writer.Exec(ctx, `select 1 from issues where key = $1 for no key update`, issue.Key); err != nil {
				t.Fatal(err)
			}
			if _, err := writer.Exec(ctx, `update issues set last_seq = $2 where key = $1`, issue.Key, seq+1); err != nil {
				t.Fatal(err)
			}
			if err := writer.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			if !ended {
				if err := testwait.Receive(t, "the earlier build's write to end once this build's committed", wrote); err != nil {
					t.Fatalf("the earlier build's write after this build's committed: %v", err)
				}
			}
			if got := ownerSeqs(t, s, []Owner{issue})[issue]; got != seq+2 {
				t.Errorf("the issue's last_seq is %d after both writes from %d, want %d: the earlier build's write was lost under this build's", got, seq, seq+2)
			}
		})
	}
}

// markRaceEarlierCommits, markRaceBesideCommits and markRaceAdvisoryCommits are the counts the
// race across the mark's expiry below runs to: how many writes the earlier build's writers commit
// while this build's commit as many beside them, how many this build's writers commit beside the
// earlier build before the mark expires, and how many they commit in the advisory mode after it.
// They are the overlaps a race run for spans drove - its mark expired 2 s after its stamp, its
// earlier build wrote for the first second and this build for 4 s - which came to 87 to 135, 172 to
// 202 and 293 to 301 commits over three runs of it (-race, GOMAXPROCS=2). The race runs to counts
// rather than for spans, so a slow machine writes as much as a fast one.
const (
	markRaceEarlierCommits  = 100
	markRaceBesideCommits   = 200
	markRaceAdvisoryCommits = 300
)

// The earlier build's mark expires while writers of this build are in flight in both modes:
// those whose fleet read found the mark take the owners' rows beside their advisory locks, and
// those that start once it has expired take the advisory locks alone, behind the gate, while
// the first are still committing. The earlier build's own writers, the rows first, run only while
// the mark is young, as an earlier build that has stopped writes nothing more: an earlier build
// that still writes past the mark is in the fleet only by its registration, and "What the fleet
// does not see" (cmd/dispatch/README.md) names the three cases where it is not. No update is
// lost, nothing deadlocks and nothing else fails, and this build's writers commit in both modes.
//
// The mark is the one the publish's trigger stamped (owner_lock_legacy_arrival), never rewritten:
// its stamp is read and must lie between two readings of the database's clock either side of the
// publish, where the trigger's now() lies. It expires as production's does, by the window this
// build's writers give their fleet read (OwnerLockMarkWindow through ownerLockArgs, the
// mark_window_secs of public.owner_lock_fleet_read): while that is production's hour the stamp is
// inside it, and once the earlier build has stopped the window is moved to the stamp's age on the
// database's clock, past which every transaction begun later reads the mark, a later one further
// past. Each step runs to a count of commits (markRaceEarlierCommits), and a commit in the mode
// the step rules out fails the row at once: one in the advisory mode while the stamp is inside
// the window, or one beside the earlier build in a transaction begun after the window moved. The
// window moves under markWindowMoving, which this build's writers hold across their owner lock, so
// none of them reads it as it moves.
func TestTheMarkExpiresWhileWritersOfBothModesAreInFlight(t *testing.T) {
	// Not parallel: it moves the package variable OwnerLockMarkWindow, the window every owner lock of the test binary gives its fleet read (ownerLockArgs).
	s, owners := openFleetStore(t)
	window := OwnerLockMarkWindow
	t.Cleanup(func() { OwnerLockMarkWindow = window })
	ctx := context.Background()
	all := owners.all()
	start := ownerSeqs(t, s, all)
	ledger := newRaceLedger()
	before := databaseNow(t, s.Pool)
	publishAsAnEarlierBuild(t, s)
	after := databaseNow(t, s.Pool)
	stamp := legacyMarkStamp(t, s)
	if stamp.Before(before) || stamp.After(after) {
		t.Fatalf("the earlier build's publish stamped its mark at %s, want the start of the publish's own transaction, between %s and %s on the database's clock", stamp, before, after)
	}

	// Each build's writers have a stop and a join of their own (raceStop): the earlier build's stop,
	// and their writes in flight end, before the window moves; this build's once the advisory
	// step is done.
	earlierStop, earlier, stopEarlier := raceStop(t, "the earlier build's writers to end their writes in flight once stopped")
	stop, writers, stopThisBuild := raceStop(t, "this build's writers to end their writes in flight once stopped")

	for range gateRaceWriters {
		writers.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				ledger.write(ctx, t, s, fleetModeWriter, all)
			}
		})
	}
	for range 2 {
		earlier.Go(func() {
			for {
				select {
				case <-earlierStop:
					return
				default:
				}
				ledger.write(ctx, t, s, rowFirstWriter, all)
			}
		})
	}
	// The stamp inside the window: every write of this build commits beside the earlier build,
	// first while the earlier build writes too, then once it has stopped.
	besideTheEarlierBuild := func(what string, done func() bool) {
		t.Helper()
		testwait.Until(t, what, func() (string, bool) {
			return fmt.Sprintf("%d commits of the earlier build; %d of this build beside it and %d in the advisory mode",
				ledger.commitsOf(rowFirstWriter), ledger.commitsIn(true), ledger.commitsIn(false)), done() || ledger.commitsIn(false) > 0
		})
		if advisory := ledger.commitsIn(false); advisory > 0 {
			t.Fatalf("%d writes of this build committed in the advisory mode while the mark, stamped at %s, was inside the fleet read's window of %s; want every one beside the earlier build", advisory, stamp, window)
		}
	}
	besideTheEarlierBuild(fmt.Sprintf("the earlier build's writers to commit %d writes while this build's commit as many beside them", markRaceEarlierCommits), func() bool {
		return ledger.commitsOf(rowFirstWriter) >= markRaceEarlierCommits && ledger.commitsIn(true) >= markRaceEarlierCommits
	})
	stopEarlier()
	besideTheEarlierBuild(fmt.Sprintf("this build's writers to commit %d writes beside the earlier build", markRaceBesideCommits), func() bool {
		return ledger.commitsIn(true) >= markRaceBesideCommits
	})

	// The window moved to the stamp's age: a transaction begun from here on starts at or after
	// that reading of the clock, so its fleet read finds the mark at or past the window's edge, and
	// it commits in the advisory mode. One begun before may still find the mark inside the window.
	age := databaseNow(t, s.Pool).Sub(stamp)
	markWindowMoving.Lock()
	OwnerLockMarkWindow = age
	markWindowMoving.Unlock()
	expired := ledger.mark()
	testwait.Until(t, fmt.Sprintf("this build's writers to commit %d writes in the advisory mode, one of them begun after the window moved", markRaceAdvisoryCommits), func() (string, bool) {
		return fmt.Sprintf("%d commits of this build in the advisory mode and %d beside the earlier build", ledger.commitsIn(false), ledger.commitsIn(true)),
			ledger.committedSince(true, expired) || (ledger.committedSince(false, expired) && ledger.commitsIn(false) >= markRaceAdvisoryCommits)
	})
	if ledger.committedSince(true, expired) {
		t.Fatalf("a write of this build begun after the fleet read's window moved to %s, the age of the mark stamped at %s, committed beside the earlier build; want the mark read past the window", age, stamp)
	}
	stopThisBuild()

	lost, deadlocks, failures := ledger.settle(t, s, all, start)
	t.Logf("the window moved past the mark %s after its stamp: this build's writers committed %d in the mode beside an earlier build and %d in the advisory mode; %d increments lost",
		age, ledger.modes[true], ledger.modes[false], lost)
	if lost != 0 || deadlocks != 0 || failures != 0 {
		t.Errorf("%d increments lost, %d deadlocks, %d other failures; want none of each", lost, deadlocks, failures)
	}
	if ledger.modes[true] == 0 || ledger.modes[false] == 0 {
		t.Errorf("this build's writers committed %d beside an earlier build and %d in the advisory mode; want both modes across the mark's expiry", ledger.modes[true], ledger.modes[false])
	}
}
