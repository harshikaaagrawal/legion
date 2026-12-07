package store

import (
	"context"
	"maps"
	"slices"
	"testing"
	"testing/fstest"
	"time"
)

// The two migrations of a project's delivery-rank setting: the table project_rank_orders
// (rankOrderVersion), and the carry into it of what a database that ran that version's first text
// holds in projects.rank_order (rankOrderCarryVersion).
const (
	rankOrderVersion      = 20261201141645
	rankOrderCarryVersion = 20261206233626
)

// rankOrderFiles and rankOrderCarryFiles are the files of each of the two, as the embedded set
// names them, the forward migration first.
var (
	rankOrderFiles = []string{
		"migrations/20261201141645_project_rank_order.up.sql",
		"migrations/20261201141645_project_rank_order.census.sql",
	}
	rankOrderCarryFiles = []string{
		"migrations/20261206233626_project_rank_orders_carry.up.sql",
		"migrations/20261206233626_project_rank_orders_carry.census.sql",
	}
)

// rankOrderFirstText is the first text of 20261201141645, which added projects.rank_order, byte for
// byte as main held it before the file was edited in place. The runner accepts the row a database
// records of that text only while this tree's file of the version names the text's sha256 in its
// replaces line, so the Migrate that TestTheProjectRankOrderCarryKeepsEachSettingTheColumnHolds
// calls over a database that ran these bytes proves them: one changed here fails it.
const rankOrderFirstText = "-- 20261201141645_project_rank_order.up.sql — the project's delivery-rank setting.\n" +
	"--\n" +
	"-- priority_first uses an issue's resolved priority, then its board rank.\n" +
	"-- board_rank_alone uses only its board rank. Dispatch reads null as priority_first.\n" +
	"-- No route writes the setting in this release.\n" +
	"--\n" +
	"-- The release before this one still inserts projects by naming its own columns.\n" +
	"-- Existing rows take null without a rewrite, and the check accepts null.\n" +
	"alter table projects\n" +
	"  add column rank_order text\n" +
	"  check (rank_order in ('priority_first', 'board_rank_alone'));\n"

// openBeforeTheRankOrderSetting returns a store on a database of the test's own as a release that
// does not hold this tree's two migrations of the setting left it. It applies every embedded
// migration but the carry's and, of rankOrderVersion, either none (first false), as production
// holds it, having never run that version though it ran versions after it, or the first text
// (first true, rankOrderFirstText), as a database that ran the column holds it. A test writes the
// rows that release wrote, then calls Migrate, as the next release's boot does. The store is a
// clone of the template at the version before rankOrderVersion (openMigratedTestStore), to which
// it applies that set. It fails t when the embedded set holds no file of the two migrations to
// leave out or replace, since a set made from it would not be the one that release ran.
func openBeforeTheRankOrderSetting(t *testing.T, first bool) *Store {
	t.Helper()
	set := migrationsThrough(t, latestVersion)
	both := slices.Concat(rankOrderFiles, rankOrderCarryFiles)
	for _, name := range both {
		if set[name] == nil {
			t.Fatalf("the embedded set holds no %s", name)
		}
	}
	leftOut := rankOrderCarryFiles
	if !first {
		leftOut = both
	}
	for _, name := range leftOut {
		delete(set, name)
	}
	if first {
		set[rankOrderFiles[0]] = &fstest.MapFile{Data: []byte(rankOrderFirstText)}
	}
	database := openMigratedTestStore(t, rankOrderVersion-1)
	if err := database.migrate(context.Background(), set); err != nil {
		t.Fatalf("migrate the database as the release before left it: %v", err)
	}
	return database
}

// projectRowsAsStored is the row version (xmin) and every column of each project, as text, by the
// project's key, in one JSON object: a statement that writes a row gives it another xmin, even
// where it changes no column.
func projectRowsAsStored(t *testing.T, database *Store) string {
	t.Helper()
	return readText(t, database, "select jsonb_object_agg(p.key, p.xmin::text || ' ' || to_jsonb(p)::text)::text from projects p")
}

// rankOrdersStored is each row of project_rank_orders, the setting by the project's key. It fails t
// when the table does not exist.
func rankOrdersStored(t *testing.T, database *Store) map[string]string {
	t.Helper()
	rows, err := database.Pool.Query(context.Background(), `select project_key, rank_order from project_rank_orders`)
	if err != nil {
		t.Fatalf("read project_rank_orders: %v", err)
	}
	defer rows.Close()
	stored := map[string]string{}
	for rows.Next() {
		var key, setting string
		if err := rows.Scan(&key, &setting); err != nil {
			t.Fatalf("read a row of project_rank_orders: %v", err)
		}
		stored[key] = setting
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read project_rank_orders: %v", err)
	}
	return stored
}

// projectsHaveRankOrder says whether projects has the column rank_order, which only the first text
// of rankOrderVersion adds.
func projectsHaveRankOrder(t *testing.T, database *Store) bool {
	t.Helper()
	var has bool
	if err := database.Pool.QueryRow(context.Background(), `
		select exists (
			select from information_schema.columns
			where table_schema = current_schema() and table_name = 'projects' and column_name = 'rank_order'
		)
	`).Scan(&has); err != nil {
		t.Fatalf("read the columns of projects: %v", err)
	}
	return has
}

// requireRankOrderVersionsRecorded fails t unless schema_migrations records both migrations of the
// setting.
func requireRankOrderVersionsRecorded(t *testing.T, database *Store) {
	t.Helper()
	var recorded []int64
	if err := database.Pool.QueryRow(context.Background(),
		`select array(select version from schema_migrations where version = any($1) order by version)`,
		[]int64{rankOrderVersion, rankOrderCarryVersion}).Scan(&recorded); err != nil {
		t.Fatalf("read schema_migrations: %v", err)
	}
	if want := []int64{rankOrderVersion, rankOrderCarryVersion}; !slices.Equal(recorded, want) {
		t.Fatalf("schema_migrations records %v of the setting's migrations, want %v", recorded, want)
	}
}

// requireRankOrderTableShape fails t unless project_rank_orders has the shape a project create of
// this release writes its row into. Both creates of the table must give it that shape:
// 20261201141645's on a database that never ran that version's first text, and 20261206233626's
// `create table if not exists` on one that did. The catalog holds the table's columns as exactly
// project_key (text, not null, the primary key) and rank_order (text, nullable, with no default),
// so a create's row, which names only project_key, holds null, which reads priority_first. The
// check on rank_order admits priority_first, board_rank_alone and null, and refuses any other
// value with SQLSTATE 23514: each value is inserted under the key RANK, which the table must not
// hold, in a savepoint rolled back, in a transaction rolled back.
func requireRankOrderTableShape(t *testing.T, database *Store) {
	t.Helper()
	ctx := t.Context()
	var columns []string
	if err := database.Pool.QueryRow(ctx, `
		select array(
			select format('%s %s %s %s', column_name, data_type,
				case is_nullable when 'YES' then 'null' else 'not null' end,
				coalesce('default ' || column_default, 'no default'))
			from information_schema.columns
			where table_schema = current_schema() and table_name = 'project_rank_orders'
			order by ordinal_position
		)
	`).Scan(&columns); err != nil {
		t.Fatalf("read the columns of project_rank_orders: %v", err)
	}
	if want := []string{"project_key text not null no default", "rank_order text null no default"}; !slices.Equal(columns, want) {
		t.Errorf("project_rank_orders has the columns %q, want %q", columns, want)
	}
	var primaryKey []string
	if err := database.Pool.QueryRow(ctx, `
		select array(
			select pg_get_constraintdef(oid) from pg_constraint
			where conrelid = 'project_rank_orders'::regclass and contype = 'p'
		)
	`).Scan(&primaryKey); err != nil {
		t.Fatalf("read the primary key of project_rank_orders: %v", err)
	}
	if want := []string{"PRIMARY KEY (project_key)"}; !slices.Equal(primaryKey, want) {
		t.Errorf("project_rank_orders has the primary key %q, want %q", primaryKey, want)
	}

	// The check, by insert: each value goes in a savepoint that is rolled back, so each insert meets
	// the table as the caller left it, and the transaction holding them is rolled back too, so none
	// is stored.
	tx, err := database.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin the inserts into project_rank_orders: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	insert := func(value any) error {
		t.Helper()
		savepoint, err := tx.Begin(ctx)
		if err != nil {
			t.Fatalf("open a savepoint: %v", err)
		}
		_, err = savepoint.Exec(ctx, `insert into project_rank_orders (project_key, rank_order) values ('RANK', $1)`, value)
		if rollback := savepoint.Rollback(ctx); rollback != nil {
			t.Fatalf("roll back the savepoint: %v", rollback)
		}
		return err
	}
	for _, value := range []any{"priority_first", "board_rank_alone", nil} {
		if err := insert(value); err != nil {
			t.Errorf("project_rank_orders refused rank_order %#v: %v, want its check to admit it", value, err)
		}
	}
	for _, value := range []string{"", "PRIORITY_FIRST", "board_rank", "priority_first "} {
		if err := insert(value); !isSQLState(err, "23514") {
			t.Errorf("project_rank_orders answered rank_order %q with %v, want its check to refuse it (SQLSTATE 23514)", value, err)
		}
	}
}

// 20261201141645 leaves a project that the release before it created as that release wrote it,
// adds no column to projects, and creates project_rank_orders in the shape a project create of this
// release writes its row into (requireRankOrderTableShape). On a database at the version before
// it, a project inserted naming only the columns that release names keeps its row version and
// every column once the migrations through it have run, projects has no rank_order, and
// project_rank_orders exists and holds no row: the migration writes none for a project that exists
// already, so the project reads priority_first.
func TestTheProjectRankOrderMigrationKeepsAnExistingProject(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	database := openMigratedTestStore(t, rankOrderVersion-1)
	// Name only the columns the previous release inserts on project creation.
	if _, err := database.Pool.Exec(ctx, `
		insert into projects (key, name, default_assignee) values ('RANK', 'Ranked work', 'alice')
	`); err != nil {
		t.Fatalf("create the project before %d: %v", rankOrderVersion, err)
	}
	before := projectRowsAsStored(t, database)

	if err := database.migrate(ctx, migrationsThrough(t, rankOrderVersion)); err != nil {
		t.Fatalf("migrate through %d: %v", rankOrderVersion, err)
	}
	if after := projectRowsAsStored(t, database); after != before {
		t.Errorf("the migration changed the existing project:\n before %s\n after  %s", before, after)
	}
	if projectsHaveRankOrder(t, database) {
		t.Errorf("projects has rank_order after %d, want the setting in project_rank_orders alone", rankOrderVersion)
	}
	if stored := rankOrdersStored(t, database); len(stored) != 0 {
		t.Errorf("project_rank_orders holds %v after %d, want no row", stored, rankOrderVersion)
	}
	requireRankOrderTableShape(t, database)
}

// Both migrations of the setting run beside a session that holds projects in EXCLUSIVE mode, which
// conflicts with every lock mode but ACCESS SHARE, a reader's: neither takes more than a read's lock
// on projects, so neither waits behind the reads of the release that still serves while this one
// rolls, which hold projects almost always. The database is production's
// (openBeforeTheRankOrderSetting, first false), holding projects; the holder takes its lock before
// Migrate, as the next release's boot runs, and still holds it once Migrate has recorded both
// versions. The first text of 20261201141645, an ALTER TABLE of projects, waits on the holder
// instead, and fails here.
func TestTheProjectRankOrderMigrationsRunBesideAnExclusiveLockOnProjects(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	database := openBeforeTheRankOrderSetting(t, false)
	if _, err := database.Pool.Exec(ctx, `
		insert into projects (key, name, default_assignee) values ('CORE', 'Core', 'alice'), ('WEB', 'Web', 'bob')
	`); err != nil {
		t.Fatalf("create the projects: %v", err)
	}
	holder := holdLock(t, database, "projects", "exclusive")

	// The runner gives up on a lock wait after pgmigrate.LockTimeout (5 s), or after
	// pgmigrate.FirstLockTimeout (2 s) for its first lock on a table, and applies a migration up to
	// pgmigrate.LockTimeoutAttempts (3) times, pausing 2 s and then 4 s between attempts: a
	// migration that sets no lock_timeout of its own, as neither text of these does, and waits on
	// projects fails the runner after 12 s at the least. The deadline is below that, so such a
	// migration fails here on the test's own bound rather than on the runner's, and far above the
	// time the two migrations take when nothing waits.
	const deadline = 10 * time.Second
	bounded, cancel := context.WithTimeout(ctx, deadline)
	defer cancel()
	started := time.Now()
	if err := database.Migrate(bounded); err != nil {
		t.Fatalf("migrate while session %d holds projects in EXCLUSIVE mode, within %s: %v", holder, deadline, err)
	}
	t.Logf("Migrate applied both migrations of the setting in %s while session %d held projects in EXCLUSIVE mode", time.Since(started), holder)
	requireRankOrderVersionsRecorded(t, database)

	var held bool
	if err := database.Pool.QueryRow(ctx, `
		select exists (
			select from pg_locks l
			where l.pid = $1 and l.locktype = 'relation' and l.relation = 'projects'::regclass
				and l.mode = 'ExclusiveLock' and l.granted
				and l.database = (select oid from pg_database where datname = current_database())
		)
	`, holder).Scan(&held); err != nil {
		t.Fatalf("read pg_locks: %v", err)
	}
	if !held {
		t.Fatalf("session %d no longer holds projects in EXCLUSIVE mode after Migrate, want the lock held throughout", holder)
	}
	if projectsHaveRankOrder(t, database) {
		t.Errorf("projects has rank_order after Migrate, want the setting in project_rank_orders alone")
	}
	if stored := rankOrdersStored(t, database); len(stored) != 0 {
		t.Errorf("project_rank_orders holds %v on a database that never had the column, want no row", stored)
	}
}

// 20261206233626 carries each setting a database that ran the first text of 20261201141645 holds
// in projects.rank_order into project_rank_orders, and leaves each project as that release stored
// it. The database is one such a release left (openBeforeTheRankOrderSetting, first true), holding
// a project set to board_rank_alone, one set to priority_first and one with no setting. Once
// Migrate has run, as the next release's boot does, project_rank_orders has the shape
// 20261201141645 gives it (requireRankOrderTableShape) and holds the two settings by their
// projects' keys and nothing for the third, each project keeps its row version and every column,
// the old column is still there, and schema_migrations records both versions.
func TestTheProjectRankOrderCarryKeepsEachSettingTheColumnHolds(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	database := openBeforeTheRankOrderSetting(t, true)
	// The column's release wrote no setting through a route, so these rows set it in SQL, as a
	// test or a live proof did there.
	if _, err := database.Pool.Exec(ctx, `
		insert into projects (key, name, default_assignee, rank_order) values
			('BOARD', 'Board ranked', 'alice', 'board_rank_alone'),
			('PRIO', 'Priority ranked', 'alice', 'priority_first'),
			('UNSET', 'Never set', 'bob', null)
	`); err != nil {
		t.Fatalf("create the projects as the release holding the column stored them: %v", err)
	}
	before := projectRowsAsStored(t, database)

	if err := database.Migrate(ctx); err != nil {
		t.Fatalf("migrate the database as the next release's boot does: %v", err)
	}
	requireRankOrderTableShape(t, database)
	want := map[string]string{"BOARD": "board_rank_alone", "PRIO": "priority_first"}
	if stored := rankOrdersStored(t, database); !maps.Equal(stored, want) {
		t.Errorf("project_rank_orders holds %v after the carry, want %v", stored, want)
	}
	if after := projectRowsAsStored(t, database); after != before {
		t.Errorf("the migrations changed the projects stored before them:\n before %s\n after  %s", before, after)
	}
	if !projectsHaveRankOrder(t, database) {
		t.Errorf("projects lost rank_order, want the column kept: dropping it takes ACCESS EXCLUSIVE on projects")
	}
	requireRankOrderVersionsRecorded(t, database)
}
