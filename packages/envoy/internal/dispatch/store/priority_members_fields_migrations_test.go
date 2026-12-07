package store

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/sjawhar/envoy/internal/pgmigrate"
	"github.com/sjawhar/envoy/internal/testwait"
	"github.com/sjawhar/envoy/lockwaittest"
)

// The first and the last of the migrations of the fields priority_members stores: the columns
// and the recompute that writes them, then the triggers on issues with the title's lock, then the
// fill's progress row. priorityMembersTwinVersion is the first of the two migrations before them
// that twin the triggers on priority_tuples and on issue_components, so every twin exists by the
// commit that makes a trigger take the lock shared.
const (
	priorityMembersTwinVersion       = 20261206010000
	priorityMembersFieldsVersion     = 20261206010100
	priorityMembersFieldsFillVersion = 20261206010102
)

// priorityMembersFieldsMigrationFiles are the three migrations of the stored fields, in the order
// a runner applies them: the columns' migration takes ACCESS EXCLUSIVE on priority_members for its
// catalog write, the trigger's SHARE ROW EXCLUSIVE on issues, and the fill's progress row locks no
// existing table.
var priorityMembersFieldsMigrationFiles = []migrationLockSpec{
	{"20261206010100_priority_members_fields.up.sql", map[string][]string{"priority_members": {"AccessExclusiveLock"}},
		"set and alter table and create function", []string{"priority_members"}},
	{"20261206010101_priority_members_fields_trigger.up.sql", map[string][]string{"issues": {"ShareRowExclusiveLock"}},
		"set and create trigger and create function", []string{"issues"}},
	{"20261206010102_priority_members_fields_fill.up.sql", map[string][]string{}, "", []string{"priority_members_fields_fill"}},
}

// priorityMembersLockedMigrationFiles are the migrations of the twins on priority_tuples and on
// issue_components, which take SHARE ROW EXCLUSIVE on their one table each, and after them the
// three migrations of the stored fields, in the order a runner applies them.
var priorityMembersLockedMigrationFiles = append([]migrationLockSpec{
	{"20261206010000_priority_tuples_priority_members_exclusive.up.sql", map[string][]string{"priority_tuples": {"ShareRowExclusiveLock"}},
		"set and create function and create trigger", []string{"priority_tuples"}},
	{"20261206010001_issue_components_priority_members_exclusive.up.sql", map[string][]string{"issue_components": {"ShareRowExclusiveLock"}},
		"set and create trigger", []string{"issue_components"}},
}, priorityMembersFieldsMigrationFiles...)

// TestPriorityMembersFieldsMigrationsLockOneTableEach proves that the migrations of the twins on
// priority_tuples and on issue_components, and each of the three migrations of the fields
// priority_members stores after them, lock one existing table at most above ACCESS SHARE, and wait
// for no reader of issues, priority_tuples or issue_components, the tables every writer of
// priority_members and issue_resolved writes first: by reading pg_locks while a reader holds the
// three, and by pgmigrate's own census under a 1-byte table limit
// (requireMigrationsTakeNoAccessExclusiveLock says how). It holds the modes above ACCESS SHARE on
// each existing table to the migration's exact set: SHARE ROW EXCLUSIVE on priority_tuples for
// 20261206010000 and on issue_components for 20261206010001, ACCESS EXCLUSIVE on priority_members
// for 20261206010100, which adds its columns in the catalog alone and so holds it for that write,
// SHARE ROW EXCLUSIVE on issues for 20261206010101, whose replacement of events_session_title locks
// no table, and none for 20261206010102.
//
// Negative control: an `alter table issues add column zz int;` added to 20261206010100 asks ACCESS
// EXCLUSIVE on issues, which the reader holds, and the test fails naming issues and
// AccessExclusiveLock as soon as that request waits.
func TestPriorityMembersFieldsMigrationsLockOneTableEach(t *testing.T) {
	t.Parallel()
	requireMigrationsTakeNoAccessExclusiveLock(t, priorityMembersTwinVersion, priorityMembersFieldsFillVersion,
		priorityMembersLockedMigrationFiles, []string{"issues", "priority_tuples", "issue_components"})
}

// TestThePriorityMembersFieldsMigrationsApplyBesideIssueWrites proves that the three fields
// migrations apply beside an issue insertion and a status move without a wait cycle.
// Each migration must touch at most one of priority_members and issues (pgmigrate.TouchedTables).
// This static check rejects a migration that could hold one table while waiting for the other,
// regardless of the order in which PostgreSQL grants the locks.
//
// Both writes start on issues before the migrations start, and only their commits remain.
// requireMigrationsApplyBesideWritesInBothLockOrders requires opposite lock orders and a second
// statement in each write, so it does not fit this scenario. This test reuses openWriteTx,
// underLocking and theRunnersPause without adding statements to either write.
// The columns' migration takes priority_members, which neither write holds before its commit.
// The trigger migration waits behind both writes' holds on issues.
// The issue insertion's deferred recompute writes priority_members at commit, with no migration
// then holding that table.
//
// Every migration runs through Locking.RetryLockTimeouts around applyMigrationOnce.
// An attempt's lock timeout (55P03) is retried, not failed. The store uses production's Timeout
// on a clocktest.Fake, which moves only past an armed retry pause after both writes end.
// Every poll during the concurrent steps reads pg_blocking_pids in both directions.
// A wait cycle, a deadlock (40P01), a final runner error, or a missing application or version
// record fails the test. No verdict measures real time, and no wait has a bound of its own.
// Both writes must commit their effects. FillPriorityMembersFields then runs and checks each
// row's exact status, including the status move written before 20261206010101's trigger exists.
//
// Negative control: move 20261206010101's trigger into the columns migration 20261206010100.
// The two-table check rejects this independently of scheduling.
// The cycle check alone rejects it only when the cycle forms and is observed before the first
// attempt's 500 ms lock_timeout. If that timeout ends the attempt first, the runner retries after
// both writes end, when no cycle forms.
func TestThePriorityMembersFieldsMigrationsApplyBesideIssueWrites(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	wantMigrations := len(priorityMembersFieldsMigrationFiles)
	migrations := shippedMigrations(t)
	var set []pgmigrate.Migration
	for _, migration := range migrations {
		if migration.Version >= priorityMembersFieldsVersion && migration.Version <= priorityMembersFieldsFillVersion {
			set = append(set, migration)
		}
	}
	if len(set) != wantMigrations {
		t.Fatalf("the shipped set holds %d migrations from %d through %d, want the %d fields migrations",
			len(set), priorityMembersFieldsVersion, priorityMembersFieldsFillVersion, wantMigrations)
	}
	for _, migration := range set {
		tables := pgmigrate.TouchedTables(migration.SQL)
		t.Logf("%s touches %v", migration.Name, tables)
		if slices.Contains(tables, "priority_members") && slices.Contains(tables, "issues") {
			t.Errorf("%s locks both priority_members and issues: a migration that holds one while it waits for the other can wait on a writer that waits on it", migration.Name)
		}
	}

	db := openMigratedTestStore(t, migrationBefore(t, priorityMembersFieldsVersion))
	for _, statement := range []string{
		`insert into projects (key, name, default_assignee) values ('PMFF', 'Fields lock order', 'alice@d.example')`,
		`insert into issues (key, project_key, number, title, created_by, rank)
		 values ('PMFF-1', 'PMFF', 1, 'Parent', '{"kind":"user","id":"alice"}', '00000001')`,
		`insert into priority_tuples (from_kind, from_id, kind, to_kind, to_id, at, who, source_event, asserted)
		 values ('issue', 'PMFF-1', 'advances', 'priority', 'fields-a', now(), '{"kind":"user","id":"alice"}', 0, true)`,
	} {
		if _, err := db.Pool.Exec(ctx, statement); err != nil {
			t.Fatalf("seed the store: %v", err)
		}
	}

	statusConn, statusWrite := openWriteTx(t, ctx, db, "status move")
	if _, err := statusWrite.Exec(ctx, `update issues set status = 'in_progress' where key = 'PMFF-1'`); err != nil {
		t.Fatalf("the status move: %v", err)
	}
	issueConn, issueWrite := openWriteTx(t, ctx, db, "issue write")
	if _, err := issueWrite.Exec(ctx, `
		insert into issues (key, project_key, number, title, parent_key, status, created_by, rank)
		values ('PMFF-2', 'PMFF', 2, 'Child', 'PMFF-1', 'needs_review', '{"kind":"user","id":"alice"}', '00000002')
	`); err != nil {
		t.Fatalf("the issue write's issue: %v", err)
	}
	writers := []int32{int32(statusConn.PgConn().PID()), int32(issueConn.PgConn().PID())}
	writeNames := map[int32]string{writers[0]: "the status move", writers[1]: "the issue write"}
	cycles := map[[2]int32]bool{}
	readTheCycles := func() {
		t.Helper()
		rows, err := db.Pool.Query(ctx, `
			select w.pid, b.pid
			from unnest($1::int[]) as w(pid)
			cross join lateral unnest(pg_blocking_pids(w.pid)) as b(pid)
			where w.pid = any(pg_blocking_pids(b.pid))
		`, writers)
		if err != nil {
			t.Fatalf("read the wait cycles of the two writes: %v", err)
		}
		defer rows.Close()
		for rows.Next() {
			var waiter, blocker int32
			if err := rows.Scan(&waiter, &blocker); err != nil {
				t.Fatalf("scan a wait cycle of the two writes: %v", err)
			}
			if pair := [2]int32{waiter, blocker}; !cycles[pair] {
				cycles[pair] = true
				t.Errorf("%s (backend %d) waits on backend %d, which waits on it: a wait cycle between a write and a migration", writeNames[waiter], waiter, blocker)
			}
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("iterate the wait cycles of the two writes: %v", err)
		}
	}

	fake := underLocking(db, 0)
	type attempt struct {
		name   string
		number int
		err    error
	}
	attempted := make(chan attempt, len(set)*pgmigrate.LockTimeoutAttempts)
	type applied struct {
		name string
		err  error
	}
	migrated := make(chan []applied, 1)
	go func() {
		var results []applied
		for _, migration := range set {
			number := 0
			err := db.locking.RetryLockTimeouts(ctx, migration.Name, func(ctx context.Context) error {
				number++
				err := db.applyMigrationOnce(ctx, migrations, migration)
				attempted <- attempt{migration.Name, number, err}
				return err
			})
			results = append(results, applied{migration.Name, err})
			if err != nil {
				break
			}
		}
		migrated <- results
	}()

	migrationsEnded := false
	behindWrites := testwait.Until(t, "a migration to wait behind the writes of issues, or the runner to arm its retry pause after a lock timeout", func() (string, bool) {
		readTheCycles()
		if len(migrated) == 1 {
			migrationsEnded = true
			return "the migrations ended", true
		}
		if pause := theRunnersPause(fake, false); pause != 0 {
			return fmt.Sprintf("an attempt timed out behind the writes, and the runner armed its %s pause", pause), true
		}
		var waits bool
		if err := db.Pool.QueryRow(ctx, `
			select exists (select 1 from pg_stat_activity where `+lockwaittest.Waiting+` and pg_blocking_pids(pid) && $1::int[])
		`, writers).Scan(&waits); err != nil {
			t.Fatalf("read whether a migration waits behind the writes: %v", err)
		}
		if waits {
			return "a migration waits behind the writes of issues", true
		}
		return "no migration waits behind the writes, and the runner has armed no retry pause", false
	})
	t.Logf("while both writes are open: %s", behindWrites)
	if migrationsEnded {
		t.Fatalf("the migrations ended before any waited behind the writes of issues, so the writes no longer overlap them: %+v", <-migrated)
	}

	type step struct {
		name string
		err  error
	}
	var steps []step
	for _, write := range []struct {
		name string
		tx   pgx.Tx
	}{{"the status move's commit", statusWrite}, {"the issue write's commit", issueWrite}} {
		committed := make(chan error, 1)
		go func() { committed <- write.tx.Commit(ctx) }()
		err := testwait.Until(t, write.name+" to end while observing wait cycles", func() (error, bool) {
			readTheCycles()
			select {
			case err := <-committed:
				return err, true
			default:
				return nil, false
			}
		})
		steps = append(steps, step{write.name, err})
	}

	// Both commits have returned. Only a retry pause the runner has armed may move the fake.
	var results []applied
	testwait.Until(t, "the fields' migrations to end, moving only armed retry pauses after both writes end", func() (string, bool) {
		readTheCycles()
		select {
		case results = <-migrated:
			return "the migrations ended", true
		default:
		}
		if pause := theRunnersPause(fake, true); pause != 0 {
			return fmt.Sprintf("moved the store's clock past the runner's %s retry pause", pause), false
		}
		return fmt.Sprintf("the migrations still run; armed on the store's clock: %v", fake.Armed()), false
	})

	close(attempted)
	for a := range attempted {
		var pgErr *pgconn.PgError
		switch {
		case a.err == nil:
			t.Logf("%s applied on attempt %d beside the writes", a.name, a.number)
		case errors.As(a.err, &pgErr) && pgErr.Code == "40P01":
			t.Errorf("%s deadlocked (40P01) with the two writes on attempt %d: %v", a.name, a.number, a.err)
		case errors.As(a.err, &pgErr) && pgErr.Code == "55P03":
			t.Logf("%s gave up on its lock wait (55P03) on attempt %d, and the runner tried it again: %v", a.name, a.number, a.err)
		default:
			t.Logf("%s failed on attempt %d: %v", a.name, a.number, a.err)
		}
	}
	applies := 0
	for _, result := range results {
		if result.err != nil {
			t.Errorf("apply %s beside the two writes: %v", result.name, result.err)
			continue
		}
		applies++
	}
	if applies != wantMigrations {
		t.Errorf("%d of the %d fields migrations applied", applies, wantMigrations)
	}
	for _, s := range steps {
		var pgErr *pgconn.PgError
		switch {
		case errors.As(s.err, &pgErr) && pgErr.Code == "40P01":
			t.Errorf("%s deadlocked (40P01) with the migrations: %v", s.name, s.err)
		case s.err != nil:
			t.Errorf("%s: %v", s.name, s.err)
		}
	}
	for _, migration := range set {
		var recorded bool
		if err := db.Pool.QueryRow(ctx, `select exists (select from schema_migrations where version = $1)`, migration.Version).Scan(&recorded); err != nil {
			t.Fatalf("read schema_migrations: %v", err)
		}
		if !recorded {
			t.Errorf("schema_migrations does not record %d, %s's version", migration.Version, migration.Name)
		}
	}
	for _, write := range []struct{ name, committed string }{
		{"status move", `select exists (select from issues where key = 'PMFF-1' and status = 'in_progress')`},
		{"issue write", `select exists (select from issues where key = 'PMFF-2' and parent_key = 'PMFF-1' and status = 'needs_review')`},
	} {
		var there bool
		if err := db.Pool.QueryRow(ctx, write.committed).Scan(&there); err != nil {
			t.Fatalf("read what the %s committed: %v", write.name, err)
		}
		if !there {
			t.Errorf("the rows the %s commits are not there (%s): its transaction did not commit", write.name, write.committed)
		}
	}
	if _, err := db.FillPriorityMembersFields(ctx); err != nil {
		t.Fatalf("fill the fields after the migrations: %v", err)
	}
	for _, want := range []struct{ key, status string }{{"PMFF-1", "in_progress"}, {"PMFF-2", "needs_review"}} {
		var status *string
		if err := db.Pool.QueryRow(ctx, `select status from priority_members where issue_key = $1`, want.key).Scan(&status); err != nil {
			t.Fatalf("read the row of %s: %v", want.key, err)
		}
		if status == nil || *status != want.status {
			t.Errorf("after the fill, the row of %s stores status %v, want %s", want.key, status, want.status)
		}
	}
}

// inFlightIndexVersion is 20261206010103_issues_in_flight, the concurrent build of the partial index
// of the open issues in flight that the priorities read over the stored fields reads.
const inFlightIndexVersion = 20261206010103

// aboveShareUpdateExclusive are the table lock modes stronger than SHARE UPDATE EXCLUSIVE, the mode
// a concurrent index build takes on its table: each of them conflicts with the ROW EXCLUSIVE every
// write of the table takes, so a session that holds or asks one holds the table's writers off.
var aboveShareUpdateExclusive = map[string]bool{
	"ShareLock": true, "ShareRowExclusiveLock": true, "ExclusiveLock": true, "AccessExclusiveLock": true,
}

// TestTheInFlightIndexBuildHoldsOffNoWriteOfIssues applies 20261206010103_issues_in_flight as the
// runner applies a marked migration, in one attempt on a connection of its own and outside any
// transaction (applyMigrationOnce, applyNonTransactionalMigration), while a second session holds an
// uncommitted write of issues, as a request's transaction does. A concurrent build waits for every
// transaction that holds a lock on its table when it begins, so the build waits for that one.
//
// Once pg_blocking_pids says a backend of the test's database waits behind the second session, which
// is the build's, the test reads that backend's locks on issues in pg_locks, granted or not. It fails
// on each mode above SHARE UPDATE EXCLUSIVE (aboveShareUpdateExclusive), and unless the backend holds
// SHARE UPDATE EXCLUSIVE on issues, which a concurrent build holds while it waits. Then a third
// session writes another issue, outside any transaction, and the test holds that the write commits
// rather than queue behind the build (lockwaittest.Waiting), and that the build still waits behind
// the second session once it has. Last, it commits the second session's write and holds that the
// build's attempt ends without an error, that the runner recorded the migration, and that the index
// is valid and ready.
//
// A pass shows that the boot that applies this migration in production waits for a request's open
// write of issues and holds off no new one. It does not show how long the build waits.
//
// Negative control: the same statement without `concurrently`. Kept as a marked migration, the set
// does not load: every test that loads it fails with `load migrations: migration
// 20261206010103_issues_in_flight.up.sql: non-transactional migration must be CREATE INDEX
// CONCURRENTLY IF NOT EXISTS`, this one before it builds anything. Without the marker too, the
// runner applies it as an ordinary migration in its transaction, which asks SHARE on issues behind
// the second session's write, and the test fails naming ShareLock (granted false) and the third
// session's write, which waits behind the build.
func TestTheInFlightIndexBuildHoldsOffNoWriteOfIssues(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := openMigratedTestStore(t, migrationBefore(t, inFlightIndexVersion))
	for _, statement := range []string{
		`insert into projects (key, name, default_assignee) values ('PMIF', 'In-flight index build', 'alice@d.example')`,
		`insert into issues (key, project_key, number, title, status, created_by, rank)
		 values ('PMIF-1', 'PMIF', 1, 'Held by the older write', 'in_progress', '{"kind":"user","id":"alice"}', '00000001'),
		        ('PMIF-2', 'PMIF', 2, 'Written beside the build', 'todo', '{"kind":"user","id":"alice"}', '00000002')`,
	} {
		if _, err := db.Pool.Exec(ctx, statement); err != nil {
			t.Fatalf("seed the store: %v", err)
		}
	}

	olderConn, older := openWriteTx(t, ctx, db, "older write")
	if _, err := older.Exec(ctx, `update issues set status = 'testing' where key = 'PMIF-1'`); err != nil {
		t.Fatalf("the older write of PMIF-1: %v", err)
	}
	olderPID := int(olderConn.PgConn().PID())

	built := applyMigrationsAsync(t, ctx, db, inFlightIndexVersion, inFlightIndexVersion)
	buildPID := testwait.Until(t, "the build of the in-flight index to wait behind the older write of issues", func() (int, bool) {
		select {
		case attempts := <-built:
			t.Fatalf("the build of the in-flight index ended before it waited behind the older write of issues, so nothing of its locks beside a write was read: %+v", attempts)
		default:
		}
		var pid int
		if err := db.Pool.QueryRow(ctx, `
			select coalesce((select pid from pg_stat_activity
			                 where datname = current_database() and `+lockwaittest.Waiting+` and $1 = any(pg_blocking_pids(pid))
			                 limit 1), 0)`, olderPID).Scan(&pid); err != nil {
			t.Fatalf("read which backend waits behind the older write: %v", err)
		}
		return pid, pid != 0
	})

	rows, err := db.Pool.Query(ctx, `
		select locktype, mode, granted, relation = 'issues'::regclass
		from pg_locks
		where pid = $1 and (not granted or relation = 'issues'::regclass)
		order by granted desc, locktype, mode`, buildPID)
	if err != nil {
		t.Fatalf("read the build's locks: %v", err)
	}
	type buildLock struct {
		locktype, mode    string
		granted, onIssues bool
	}
	locks, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (buildLock, error) {
		var l buildLock
		var onIssues *bool
		err := row.Scan(&l.locktype, &l.mode, &l.granted, &onIssues)
		l.onIssues = onIssues != nil && *onIssues
		return l, err
	})
	if err != nil {
		t.Fatalf("read the build's locks: %v", err)
	}
	var read []string
	holdsShareUpdateExclusive := false
	for _, l := range locks {
		read = append(read, fmt.Sprintf("%s %s on issues=%t granted=%t", l.locktype, l.mode, l.onIssues, l.granted))
		if !l.onIssues {
			continue
		}
		if l.mode == "ShareUpdateExclusiveLock" && l.granted {
			holdsShareUpdateExclusive = true
		}
		if aboveShareUpdateExclusive[l.mode] {
			t.Errorf("the build of the in-flight index (backend %d) takes %s on issues (granted %t) while it waits behind the older write, above the SHARE UPDATE EXCLUSIVE a concurrent build takes, which holds off every write of issues",
				buildPID, l.mode, l.granted)
		}
	}
	t.Logf("the build of the in-flight index (backend %d) waits behind the older write (backend %d), with these locks on issues and these waits: %v", buildPID, olderPID, read)
	if !holdsShareUpdateExclusive {
		t.Errorf("the build of the in-flight index (backend %d) holds no SHARE UPDATE EXCLUSIVE on issues while it waits behind the older write, which a concurrent build holds: %v", buildPID, read)
	}

	writer, err := pgx.ConnectConfig(ctx, db.Pool.Config().ConnConfig)
	if err != nil {
		t.Fatalf("connect the third session: %v", err)
	}
	t.Cleanup(func() { writer.Close(context.Background()) })
	writerPID := int(writer.PgConn().PID())
	wrote := make(chan error, 1)
	go func() {
		_, err := writer.Exec(ctx, `update issues set status = 'in_progress' where key = 'PMIF-2'`)
		wrote <- err
	}()
	committed := testwait.Until(t, "the third session's write of PMIF-2 to commit or to wait on a lock", func() (bool, bool) {
		select {
		case err := <-wrote:
			if err != nil {
				t.Fatalf("the third session's write of PMIF-2: %v", err)
			}
			return true, true
		default:
		}
		var waits bool
		if err := db.Pool.QueryRow(ctx, `select exists (select 1 from pg_stat_activity where pid = $1 and `+lockwaittest.Waiting+`)`, writerPID).Scan(&waits); err != nil {
			t.Fatalf("read whether the third session's write waits: %v", err)
		}
		return false, waits
	})
	if committed {
		var stillWaits bool
		if err := db.Pool.QueryRow(ctx, `select $2::int = any(pg_blocking_pids($1))`, buildPID, olderPID).Scan(&stillWaits); err != nil {
			t.Fatalf("read whether the build still waits behind the older write: %v", err)
		}
		if !stillWaits {
			t.Errorf("the build of the in-flight index (backend %d) no longer waits behind the older write once the third session's write committed, so the write did not overlap the build's wait", buildPID)
		} else {
			t.Logf("the third session's write of PMIF-2 (backend %d) committed while the build waited behind the older write", writerPID)
		}
	} else {
		var blockers []int32
		if err := db.Pool.QueryRow(ctx, `select pg_blocking_pids($1)`, writerPID).Scan(&blockers); err != nil {
			t.Fatalf("read what the third session's write waits behind: %v", err)
		}
		t.Errorf("the third session's write of PMIF-2 (backend %d) waits on a lock while the build of the in-flight index waits behind the older write, behind backends %v (the build is %d): the build holds off a write of issues",
			writerPID, blockers, buildPID)
	}

	if err := older.Commit(ctx); err != nil {
		t.Fatalf("commit the older write: %v", err)
	}
	attempts := testwait.Receive(t, "the build of the in-flight index to end", built)
	if !committed {
		if err := testwait.Receive(t, "the third session's write of PMIF-2 to end", wrote); err != nil {
			t.Errorf("the third session's write of PMIF-2, after the older write committed: %v", err)
		}
	}
	requireMigrationsApplied(t, attempts, 1, "in-flight index migration")
	var recorded, valid, ready bool
	if err := db.Pool.QueryRow(ctx, `
		select exists (select from schema_migrations where version = $1),
		       coalesce((select indisvalid from pg_index where indexrelid = to_regclass('issues_in_flight')), false),
		       coalesce((select indisready from pg_index where indexrelid = to_regclass('issues_in_flight')), false)`,
		inFlightIndexVersion).Scan(&recorded, &valid, &ready); err != nil {
		t.Fatalf("read the in-flight index and the record of its migration: %v", err)
	}
	if !recorded || !valid || !ready {
		t.Errorf("after the older write committed, the migration is recorded %t and the index issues_in_flight is valid %t and ready %t, want all three", recorded, valid, ready)
	}
}
