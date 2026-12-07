package store

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/testwait"
)

// The two migrations of block_refs' index of targets: blockRefsSourceIndex builds
// block_refs_to_source on (to_kind, to_id, ((artifact_id)::text)), and dropBlockRefsTargetIndex
// drops block_refs_to on (to_kind, to_id), the index it replaces. beforeBlockRefsSourceIndex is a
// version before them, not the one just before: main's 20261120021308_search_text_versions sits
// between it and blockRefsSourceIndex, so a census from it reads that migration too, and each test
// reads only the entry of the migration it names.
const (
	beforeBlockRefsSourceIndex = 20261118020802
	blockRefsSourceIndex       = 20261120222732
	dropBlockRefsTargetIndex   = 20261120222733
)

// blockRefsDropBound is the drop's own lock_timeout, which dropBlockRefsTargetIndex's file sets
// with set local before its drop index.
const blockRefsDropBound = 120 * time.Second

// blockRefsReaderHold is how long the drop must have waited for block_refs, read on the database's
// clock, before TestTheBlockRefsTargetIndexDropWaitsOutAReaderPastTheRunnersAttempts has its reader
// commit: longer than the runner's attempts at production, and shorter than the drop's own
// lock_timeout (blockRefsDropBound).
const blockRefsReaderHold = 30 * time.Second

// blockRefsDropWait is a reading of the drop's wait for block_refs: the waiting backend, the moment
// its wait began, and how long it had waited, both on the database's clock.
type blockRefsDropWait struct {
	PID    uint32
	Since  *time.Time
	Waited time.Duration
}

// The drop of block_refs_to waits out a reader of block_refs that outlasts the runner's attempts.
// drop index takes ACCESS EXCLUSIVE on block_refs, which waits for every reader, and a read the
// stopped pod left can still run when the boot's drop asks for that lock. Under the runner's own
// bound, its lock_timeout for each of pgmigrate.LockTimeoutAttempts (3) with doubling pauses from
// pgmigrate.LockTimeoutRetryPause (2 s then 4 s) between, about 21 s at production's 5 s
// (runnerGivesUpAfter), the runner gives up and the boot exits; the migration's own set local
// lock_timeout of 120 s is what lets it wait the reader out.
//
// The store runs under shortLockTimeout on a fake clock. The reader holds ACCESS SHARE on
// block_refs, on a connection of its own, which the runner's first lock, SHARE UPDATE EXCLUSIVE on
// block_refs, does not wait for. The test reads the drop's wait for that lock on the database's
// clock (pg_locks' waitstart against clock_timestamp()). Once the drop has waited past the
// runner's lock_timeout, with no pause armed on the store's clock, the test moves that clock on by
// the drop's own 120 s. The reader then holds on until the drop has waited 30 s
// (blockRefsReaderHold), past the runner's 21 s of attempts at production, and commits. The runner
// arms its pause only once an attempt has given up at a lock_timeout, and the test never moves the
// clock past that pause, so the runner makes no attempt after one. Once the reader has committed,
// the runner applies the rest of the set, concurrent builds among it, and the test moves the clock
// past each pause lockMigrations arms between two tries for the migration key once no session
// holds the key (receiveMovingPastTheKeyPauses): a session the runner closed without freeing the
// key on can still hold it when the next migration tries.
//
// So the test catches every defect that a 30 s hold catches, and one more. A drop with no
// bound of its own is cancelled at the runner's lock_timeout, and the runner pauses. A bound under
// 30 s that ends the wait, on the server (a lock_timeout or a statement_timeout), on the wall clock
// or on the store's clock, ends it while the reader holds. A deadline on the store's clock up to
// 120 s ends it in the test's move of that clock. In each case the test fails at once and names
// what it read: the runner's pause, store.Migrate's return with its error, or the drop's wait gone
// from pg_locks or replaced by another, with how long the drop had waited. The test holds the
// reader about 30 s, because its subject is a wait that no bound under 30 s may end, and only a
// wait of 30 s shows that none ends it.
//
// Migrate runs on context.Background(), as the boot runs it on a context with no deadline. That
// nothing on the wall clock ends the wait between 30 s and the drop's own 120 s is read from the
// code. The boot's context is the one prepareStartup (cmd/dispatch/startup_preflight.go) makes with
// signal.NotifyContext, which carries no deadline, and openDatabase (cmd/dispatch/startup_database.go)
// hands it to database.Migrate(ctx) with none added. Migrate and migrate (store.go) add none. The
// one context.WithTimeout in store.go, closeBounded's, bounds only the close of a connection, and
// so does pgmigrate's one bound on the wall clock, on the close of the lock watch's own
// connection. Its other bounds run on the store's clock: a diagnosis of the holders after a lock
// timeout (diagnoseHolders) and the rollback and close after it, and the restore of a
// non-transactional migration's session settings, which the drop, a transactional migration, does
// not run.
func TestTheBlockRefsTargetIndexDropWaitsOutAReaderPastTheRunnersAttempts(t *testing.T) {
	t.Parallel()
	if shortLockTimeout >= blockRefsDropBound {
		t.Fatalf("the runner's lock_timeout of %s does not end before the drop's own %s, so a drop with no bound of its own would pass", shortLockTimeout, blockRefsDropBound)
	}
	if blockRefsReaderHold <= runnerGivesUpAfter {
		t.Fatalf("the reader commits once the drop has waited %s, which does not outlast the runner's %s of attempts and pauses at production, so a wait those attempts end would pass", blockRefsReaderHold, runnerGivesUpAfter)
	}
	if blockRefsReaderHold >= blockRefsDropBound {
		t.Fatalf("the reader commits once the drop has waited %s, which the drop's own lock_timeout of %s does not outlast, so that lock_timeout would end the wait and fail a drop that is right", blockRefsReaderHold, blockRefsDropBound)
	}
	ctx := context.Background()
	store := openMigratedTestStore(t, blockRefsSourceIndex)
	fake := underLocking(store, shortLockTimeout)
	reader, err := pgx.ConnectConfig(ctx, store.Pool.Config().ConnConfig)
	if err != nil {
		t.Fatalf("connect the reader: %v", err)
	}
	t.Cleanup(func() { reader.Close(context.Background()) })
	read, err := reader.Begin(ctx)
	if err != nil {
		t.Fatalf("begin the reader's transaction: %v", err)
	}
	t.Cleanup(func() { _ = read.Rollback(context.Background()) })
	if _, err := read.Exec(ctx, "select 1 from block_refs limit 1"); err != nil {
		t.Fatalf("read block_refs: %v", err)
	}

	migrated := make(chan error, 1)
	go func() { migrated <- store.Migrate(context.Background()) }()
	// pausing reports whether pending holds the runner's pause after an attempt that gave up, armed
	// at the fake's moment now: no other timer of the runner's is armed that far ahead.
	pausing := func(now time.Time, pending []time.Time) bool {
		return slices.ContainsFunc(pending, now.Add(retryPause(1)).Equal)
	}
	// dropWait reads the drop's wait for block_refs from pg_locks, and reports false when pg_locks
	// holds none.
	dropWait := func() (blockRefsDropWait, bool) {
		var wait blockRefsDropWait
		err := store.Pool.QueryRow(ctx, `select pid, waitstart, coalesce(clock_timestamp() - waitstart, interval '0') from pg_locks
			where relation = 'block_refs'::regclass and mode = 'AccessExclusiveLock' and not granted
				and database = (select oid from pg_database where datname = current_database())`).Scan(&wait.PID, &wait.Since, &wait.Waited)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			return wait, false
		case err != nil:
			t.Fatalf("read the drop's wait for block_refs: %v", err)
		}
		return wait, true
	}
	waited := testwait.Until(t, "the drop of block_refs_to to wait for block_refs past the runner's lock_timeout", func() (blockRefsDropWait, bool) {
		if pausing(fake.Now(), fake.Armed()) {
			t.Fatalf("the runner armed its pause after an attempt that gave up at its own lock_timeout of %s: the drop waited for the reader under the runner's bound, not its own", shortLockTimeout)
		}
		wait, _ := dropWait()
		return wait, wait.Waited > shortLockTimeout
	})
	// A timer of the runner's own on the store's clock, a deadline around the drop among them, ends
	// in this move, before the reader commits. The move is made only where no pause is armed, under
	// the one hold of the fake's lock it begins with, so it fires none: a pause the runner arms while
	// it runs is armed past it.
	if armed, moved := fake.SetWhen(func(now time.Time, pending []time.Time) (time.Time, bool) {
		return now.Add(blockRefsDropBound), !pausing(now, pending)
	}); !moved {
		t.Fatalf("the runner armed its pause after an attempt that gave up at its own lock_timeout of %s (armed: %v): the drop waited for the reader under the runner's bound, not its own", shortLockTimeout, armed)
	}
	// The reader holds block_refs until the drop has waited blockRefsReaderHold for it, on the
	// database's clock, so a bound shorter than that which ends the wait, on the server, on the wall
	// clock or on the store's clock, ends it here. Each reading fails the test at once, naming what
	// it read, when store.Migrate has returned, when the runner has armed its pause, or when the
	// drop's wait is gone from pg_locks or another wait has taken its place.
	last := waited
	held := testwait.Until(t, fmt.Sprintf("the drop of block_refs_to to wait %s for block_refs, on the database's clock", blockRefsReaderHold), func() (blockRefsDropWait, bool) {
		wait, found := dropWait()
		same := found && wait.PID == waited.PID && wait.Since != nil && wait.Since.Equal(*waited.Since)
		if same {
			last = wait
		}
		select {
		case err := <-migrated:
			t.Fatalf("store.Migrate returned %v while the reader still held block_refs, when the drop (pid %d) had waited %s for it at the last reading, short of %s: something ended the drop's wait", err, last.PID, last.Waited, blockRefsReaderHold)
		default:
		}
		if pausing(fake.Now(), fake.Armed()) {
			t.Fatalf("the runner armed its pause after an attempt that gave up, when the drop (pid %d) had waited %s for block_refs at the last reading: a lock_timeout shorter than %s ended the drop's wait", last.PID, last.Waited, blockRefsReaderHold)
		}
		switch {
		case !found:
			t.Fatalf("the drop's wait for block_refs (pid %d) is gone from pg_locks while the reader still holds block_refs, after the drop had waited %s at the last reading, short of %s: something ended the drop's wait", last.PID, last.Waited, blockRefsReaderHold)
		case !same:
			t.Fatalf("pg_locks shows a wait for block_refs by pid %d that began at %v, not the drop's wait (pid %d, begun at %v), which had waited %s at the last reading, short of %s: something ended the drop's wait and another began", wait.PID, wait.Since, waited.PID, waited.Since, last.Waited, blockRefsReaderHold)
		}
		return wait, wait.Waited >= blockRefsReaderHold
	})
	select {
	case err := <-migrated:
		t.Fatalf("store.Migrate returned %v while the reader still held block_refs, after the drop (pid %d) had waited %s for it: the drop did not wait for the reader", err, held.PID, held.Waited)
	default:
	}
	if err := read.Commit(ctx); err != nil {
		t.Fatalf("commit the reader: %v", err)
	}
	if err := receiveMovingPastTheKeyPauses(t, store, fake, "store.Migrate to return once the reader committed", migrated); err != nil {
		t.Fatalf("store.Migrate with a reader of block_refs held until the drop had waited %s, past the runner's lock_timeout of %s, while its clock passed the drop's own %s: %v", held.Waited, shortLockTimeout, blockRefsDropBound, err)
	}
	assertDatabaseObjectsAbsent(t, ctx, store.Pool, "select indexname from pg_indexes where schemaname = current_schema()", []string{"block_refs_to"})
	var recorded bool
	if err := store.Pool.QueryRow(ctx, "select exists (select from schema_migrations where version = $1)", dropBlockRefsTargetIndex).Scan(&recorded); err != nil {
		t.Fatalf("read schema_migrations: %v", err)
	}
	if !recorded {
		t.Errorf("schema_migrations does not record %d, the drop's version", dropBlockRefsTargetIndex)
	}
}
