package pgmigrate

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/testpg"
	"github.com/sjawhar/envoy/internal/testwait"
	"github.com/sjawhar/envoy/lockwaittest"
)

func TestLoadNonTransactionalMigration(t *testing.T) {
	t.Parallel()
	for name, sql := range map[string]string{
		"one index":         "create index concurrently if not exists things_kind on things (kind);",
		"literal semicolon": "create index concurrently if not exists things_kind on things ((kind || ';')); -- ;\n",
		"one dropped index": "drop index concurrently if exists things_kind;",
		"a dropped index qualified by its schema, restrict written out": "drop index concurrently if exists public.things_kind restrict;",
	} {
		t.Run(name, func(t *testing.T) {
			migrations, err := Load(fstest.MapFS{"migrations/0001_index.up.sql": {Data: []byte("-- pgmigrate:non-transactional\n" + sql)}}, "migrations")
			if err != nil {
				t.Fatal(err)
			}
			if !migrations[0].NonTransactional {
				t.Fatal("header did not select execution outside a transaction")
			}
		})
	}
}

// The marker's words inside a literal, or in prose of a longer comment, are text: the file is an
// ordinary migration. The marker as a comment of its own on any line but the first is refused
// (TestLoadRefusesTheNonTransactionalMarkerBelowTheFirstLine).
func TestLoadDoesNotReadAMarkerInsideSQLAsAnExecutionMode(t *testing.T) {
	t.Parallel()
	for _, sql := range []string{
		"-- see `-- pgmigrate:non-transactional` in the README\nselect 1; select 2;",
		"select $$\n-- pgmigrate:non-transactional\n$$;",
	} {
		migrations, err := Load(fstest.MapFS{"migrations/0001_normal.up.sql": {Data: []byte(sql)}}, "migrations")
		if err != nil || migrations[0].NonTransactional {
			t.Fatalf("ordinary migration = %+v, %v", migrations, err)
		}
	}
}

// A replaces line, or any other line, written above the non-transactional marker leaves the marker
// where nonTransactionalHeader does not read it, so the file would run in a transaction; the
// loader refuses it, naming the file and the marker's line. Before this rule the first case loaded
// as a transactional migration, and an earlier version of the test above accepted the second. The
// control is the same file with the marker first and the replaces line after it, which loads as
// non-transactional and declares the line.
func TestLoadRefusesTheNonTransactionalMarkerBelowTheFirstLine(t *testing.T) {
	t.Parallel()
	index := "create index concurrently if not exists things_kind on things (kind);\n"
	replaces := "-- replaces: 0001_index.up.sql sha256:" + strings.Repeat("0", 64) + "\n"
	for name, sql := range map[string]string{
		"below a replaces line":       replaces + "-- pgmigrate:non-transactional\n" + index,
		"below an ordinary comment":   "-- ordinary header\n-- pgmigrate:non-transactional\nselect 1; select 2;",
		"indented, with CRLF endings": "-- header\r\n  -- pgmigrate:non-transactional\r\n" + index,
	} {
		t.Run(name, func(t *testing.T) {
			got, err := Load(fstest.MapFS{"migrations/0001_index.up.sql": {Data: []byte(sql)}}, "migrations")
			if err == nil || len(got) != 0 || !strings.Contains(err.Error(), "migration 0001_index.up.sql line 2: the -- pgmigrate:non-transactional marker is read on the first line alone") {
				t.Fatalf("Load = %+v, %v; want a refusal naming the file and line 2", got, err)
			}
		})
	}
	t.Run("control: the marker first, the replaces line after it", func(t *testing.T) {
		got, err := Load(fstest.MapFS{"migrations/0001_index.up.sql": {Data: []byte("-- pgmigrate:non-transactional\n" + replaces + index)}}, "migrations")
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		if !got[0].NonTransactional || len(got[0].Replaces) != 1 {
			t.Errorf("non-transactional %v, replaces %v; want the marker read and the line declared", got[0].NonTransactional, got[0].Replaces)
		}
	})
}

// Load refuses, naming the file, every marked statement but the two shapes, a non-unique
// concurrent build and a concurrent drop of one index: each drop row below is a shape that can
// hold off the table's reads (a plain drop), fails a retry (no IF EXISTS), drops what the
// statement does not name (CASCADE), drops more than one object, drops no index, or stands beside
// a second statement.
func TestLoadRefusesUnsafeNonTransactionalMigrations(t *testing.T) {
	t.Parallel()
	for name, sql := range map[string]string{
		"two statements":           "create index concurrently if not exists i on things (kind); select 1;",
		"not idempotent":           "create index concurrently i on things (kind);",
		"not concurrent":           "create index if not exists i on things (kind);",
		"transaction control":      "begin;",
		"no statement":             "-- nothing\n",
		"invalid SQL":              "create index concurrently if not exists",
		"a plain drop":             "drop index if exists things_kind;",
		"a drop without if exists": "drop index concurrently things_kind;",
		"a drop with cascade":      "drop index concurrently if exists things_kind cascade;",
		"a drop of two indexes":    "drop index concurrently if exists things_kind, things_other;",
		"a drop of a table":        "drop table if exists things;",
		"a drop and a build":       "drop index concurrently if exists things_kind; create index concurrently if not exists i on things (kind);",
	} {
		t.Run(name, func(t *testing.T) {
			got, err := Load(fstest.MapFS{"migrations/0001_index.up.sql": {Data: []byte("-- pgmigrate:non-transactional\n" + sql)}}, "migrations")
			if err == nil || len(got) != 0 || !strings.Contains(err.Error(), "0001_index.up.sql") {
				t.Fatalf("Load = %v, %v; want whole-set refusal naming the file", got, err)
			}
		})
	}
}

func TestLoadRefusesUniqueConcurrentIndex(t *testing.T) {
	t.Parallel()
	set := fstest.MapFS{
		"migrations/0001_first.up.sql":  {Data: []byte("select 1")},
		"migrations/0002_unique.up.sql": {Data: []byte("-- pgmigrate:non-transactional\ncreate unique index concurrently if not exists things_kind on things (kind)")},
	}
	migrations, err := Load(set, "migrations")
	if err == nil || len(migrations) != 0 || !strings.Contains(err.Error(), "0002_unique.up.sql") {
		t.Fatalf("Load = %v, %v; want whole-set refusal of the unique concurrent index", migrations, err)
	}
}

// LoadBuilt keeps every check of Load's that reads no statement: a marker below the first line is
// refused there too, and a marker on the first line selects execution outside a transaction.
func TestLoadBuiltKeepsTheMarkerChecks(t *testing.T) {
	t.Parallel()
	index := "create index concurrently if not exists things_kind on things (kind);\n"
	got, err := LoadBuilt(fstest.MapFS{"migrations/0001_index.up.sql": {Data: []byte("-- ordinary header\n-- pgmigrate:non-transactional\n" + index)}}, "migrations")
	if err == nil || len(got) != 0 || !strings.Contains(err.Error(), "migration 0001_index.up.sql line 2") {
		t.Fatalf("LoadBuilt = %+v, %v; want the refusal Load gives a marker on line 2", got, err)
	}
	got, err = LoadBuilt(fstest.MapFS{"migrations/0001_index.up.sql": {Data: []byte("-- pgmigrate:non-transactional\n" + index)}}, "migrations")
	if err != nil || len(got) != 1 || !got[0].NonTransactional {
		t.Fatalf("LoadBuilt = %+v, %v; want one migration marked non-transactional", got, err)
	}
}

// A runner that reads its set with LoadBuilt reaches a marked migration's statement unchecked, so
// ExecNonTransactional is what refuses the statements Load refuses (the two tests above), before
// anything of them runs: each case's statement would build its relation, open a transaction, or
// drop an index the row made, on the table it names, and after the refusal the relation it would
// build is not there, the index it would drop still is, and the session is idle. The controls
// are the two statements Load admits, which the same call runs, so the check that a relation is
// absent can see one that is there, and the check that an index stands can see one dropped.
func TestExecNonTransactionalRefusesWhatLoadRefuses(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, sql string
		// relations are the relations the statement would make if it ran, and dropped the
		// indexes it would drop, which the row makes first.
		relations, dropped []string
	}{
		{"two statements", "create index concurrently if not exists things_kind on things (kind); create table leaked (id integer);", []string{"things_kind", "leaked"}, nil},
		{"not idempotent", "create index concurrently things_kind on things (kind);", []string{"things_kind"}, nil},
		{"not concurrent", "create index if not exists things_kind on things (kind);", []string{"things_kind"}, nil},
		{"unique", "create unique index concurrently if not exists things_kind on things (kind);", []string{"things_kind"}, nil},
		{"not an index", "create table leaked (id integer);", []string{"leaked"}, nil},
		{"transaction control", "begin;", nil, nil},
		{"no statement", "-- nothing\n", nil, nil},
		{"invalid SQL", "create index concurrently if not exists", nil, nil},
		{"a plain drop", "drop index things_kind;", nil, []string{"things_kind"}},
		{"a drop with cascade", "drop index concurrently if exists things_kind cascade;", nil, []string{"things_kind"}},
		{"a drop of two indexes", "drop index concurrently if exists things_kind, things_other;", nil, []string{"things_kind", "things_other"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			conn := connect(t, ctx, testpg.URL(t))
			if _, err := conn.Exec(ctx, "create table things (kind text)"); err != nil {
				t.Fatal(err)
			}
			for _, name := range tc.dropped {
				if _, err := conn.Exec(ctx, "create index "+name+" on things (kind)"); err != nil {
					t.Fatal(err)
				}
			}
			migration := Migration{Name: "0001_index.up.sql", SQL: tc.sql, NonTransactional: true}
			err := ExecNonTransactional(ctx, conn, migration, nil)
			if err == nil || !strings.Contains(err.Error(), "migration 0001_index.up.sql: ") || !strings.Contains(err.Error(), "non-transactional migration") {
				t.Fatalf("ExecNonTransactional(%q) = %v, want a refusal naming the migration", tc.sql, err)
			}
			for _, name := range tc.relations {
				if got := indexState(t, ctx, conn, name); got != (relation{}) {
					t.Errorf("after the refusal %s is %+v, want no relation of that name: the statement ran", name, got)
				}
			}
			for _, name := range tc.dropped {
				if got := indexState(t, ctx, conn, name); got != (relation{OID: got.OID, Index: true, Valid: true, Table: "things"}) || got.OID == 0 {
					t.Errorf("after the refusal %s is %+v, want the valid index on things the row made: the statement ran", name, got)
				}
			}
			if status := conn.PgConn().TxStatus(); status != 'I' {
				t.Errorf("after the refusal the session's transaction status is %q, want idle", status)
			}
		})
	}
	t.Run("control: the build Load admits is built", func(t *testing.T) {
		ctx := context.Background()
		conn := connect(t, ctx, testpg.URL(t))
		if _, err := conn.Exec(ctx, "create table things (kind text)"); err != nil {
			t.Fatal(err)
		}
		if err := ExecNonTransactional(ctx, conn, indexMigration(), nil); err != nil {
			t.Fatalf("ExecNonTransactional = %v, want the index built", err)
		}
		if got := indexState(t, ctx, conn, "things_kind"); !got.Index || !got.Valid {
			t.Fatalf("things_kind = %+v, want a valid index", got)
		}
	})
	t.Run("control: the drop Load admits drops", func(t *testing.T) {
		ctx := context.Background()
		conn := connect(t, ctx, testpg.URL(t))
		if _, err := conn.Exec(ctx, "create table things (kind text); create index things_kind on things (kind)"); err != nil {
			t.Fatal(err)
		}
		if err := ExecNonTransactional(ctx, conn, dropMigration(), nil); err != nil {
			t.Fatalf("ExecNonTransactional = %v, want the index dropped", err)
		}
		if got := indexState(t, ctx, conn, "things_kind"); got != (relation{}) {
			t.Fatalf("things_kind = %+v, want no relation of that name", got)
		}
	})
}

// connect opens one connection to url and closes it when t ends. The URL is the caller's, since
// testpg.URL makes a database of its own at each call and a test's two connections share one.
func connect(t *testing.T, ctx context.Context, url string) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close(context.Background()) })
	return conn
}

// ExecNonTransactional builds the index with lock_timeout at IndexBuildLockTimeout, five minutes,
// the build's bound and not LockTimeout's five seconds, each text setting at its value
// (textSettings), and session_authorization, role and search_path at the values that RESET gives
// them (resetSettings), whatever the session set, and gives the session each setting back after,
// its own lock_timeout of 123ms among them. The event trigger fails the build where one of them
// differs: it compares search_path, role, current_user and session_user with what the connection
// read when it was new, before the session set all seven to other values. The session sets
// session_authorization to the role other and role to group, a role that other is a member of.
// Each role takes the name of the test's own database, which is random, since a role spans the
// cluster that every test shares.
func TestExecNonTransactionalBuildsAnIndexAndRestoresTimeout(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	url := testpg.URL(t)
	config, err := pgx.ParseConfig(url)
	if err != nil {
		t.Fatalf("parse the test database's URL: %v", err)
	}
	admin := connect(t, ctx, url)
	group, other := config.Database+"_group", config.Database+"_other"
	if _, err := admin.Exec(ctx, "create role "+group+"; create role "+other+" in role "+group); err != nil {
		t.Fatal(err)
	}
	// Registered before conn connects, so conn closes first.
	t.Cleanup(func() {
		if _, err := admin.Exec(context.Background(), "drop role "+other+", "+group); err != nil {
			t.Errorf("drop the test's roles: %v", err)
		}
	})
	conn := connect(t, ctx, url)
	// format writes into the event trigger's body the values that conn reads now, when it is new.
	if _, err := conn.Exec(ctx, `create table things (kind text);
		create schema x;
		do $do$ begin
			execute format($f$create function check_build_settings() returns event_trigger language plpgsql as $fn$
			begin
				if current_setting('lock_timeout') <> '5min' or current_setting('standard_conforming_strings') <> 'on'
					or current_setting('backslash_quote') <> 'safe_encoding' or current_setting('client_encoding') <> 'UTF8'
					or current_setting('search_path') <> %L or current_setting('role') <> %L
					or current_user <> %L or session_user <> %L then
					raise exception 'build ran without its session settings: search_path %%, role %%, current_user %%, session_user %%',
						current_setting('search_path'), current_setting('role'), current_user, session_user;
				end if;
			end $fn$$f$, current_setting('search_path'), current_setting('role'), current_user, session_user);
		end $do$;
		create event trigger check_build_settings on ddl_command_start when tag in ('CREATE INDEX') execute function check_build_settings();
		set lock_timeout = '123ms'; set standard_conforming_strings = off; set backslash_quote = off; set client_encoding = 'SJIS';
		set session authorization `+other+`; set role `+group+`; set search_path = x`); err != nil {
		t.Fatal(err)
	}
	migration := Migration{Name: "0001_index.up.sql", SQL: "create index concurrently if not exists things_kind on things (kind)", NonTransactional: true}
	if err := ExecNonTransactional(ctx, conn, migration, nil); err != nil {
		t.Fatal(err)
	}
	if err := ExecNonTransactional(ctx, conn, migration, nil); err != nil {
		t.Fatalf("idempotent retry: %v", err)
	}
	// The session's search_path is x again, so the index's name carries its schema.
	var valid bool
	if err := conn.QueryRow(ctx, "select indisvalid from pg_index where indexrelid = 'public.things_kind'::regclass").Scan(&valid); err != nil || !valid {
		t.Fatalf("index valid = %v, %v", valid, err)
	}
	for _, restored := range []setting{
		{"lock_timeout", "123ms"},
		{"standard_conforming_strings", "off"},
		{"backslash_quote", "off"},
		{"client_encoding", "SJIS"},
		{"session_authorization", other},
		{"role", group},
		{"search_path", "x"},
	} {
		var value string
		if err := conn.QueryRow(ctx, "select current_setting($1)", restored.name).Scan(&value); err != nil || value != restored.value {
			t.Errorf("%s = %q, %v; want %q, as the session set it", restored.name, value, err, restored.value)
		}
	}
	var currentUser, sessionUser string
	if err := conn.QueryRow(ctx, "select current_user::text, session_user::text").Scan(&currentUser, &sessionUser); err != nil || currentUser != group || sessionUser != other {
		t.Errorf("current_user %q and session_user %q, %v; want %q and %q, as the session set them", currentUser, sessionUser, err, group, other)
	}
}

// ExecNonTransactional gives session_authorization and role back in that order, each as its own
// statement, so a caller that signed in as one login and then took a role of its own keeps both its
// session_user and its current_user. Setting session_authorization ends a SET ROLE, and a single
// select does not promise the order its set_config calls run in, so giving role back inside one
// select beside session_authorization could leave current_user at the login. Each role takes the
// name of the test's own database, which is random, since a role spans the cluster that every test
// shares, and the roles are dropped after.
//
// PostgreSQL 18 runs a select's set_config calls in the order they are listed, so this row also
// passes on a single select that lists session_authorization first: it checks the order of the
// restore, not its split into separate statements.
//
// Control: swap the restore to give role back before session_authorization (two separate statements
// with role first, or one select with role first) and this row fails: session_user stays the login,
// but current_user falls back to it.
func TestExecNonTransactionalRestoresSessionAuthorizationBeforeRole(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	url := testpg.URL(t)
	config, err := pgx.ParseConfig(url)
	if err != nil {
		t.Fatalf("parse the test database's URL: %v", err)
	}
	admin := connect(t, ctx, url)
	login, grp := config.Database+"_login", config.Database+"_grp"
	if _, err := admin.Exec(ctx, "create role "+login+" login; create role "+grp+"; grant "+grp+" to "+login); err != nil {
		t.Fatal(err)
	}
	// Registered before conn connects, so conn closes first.
	t.Cleanup(func() {
		if _, err := admin.Exec(context.Background(), "drop role "+login+", "+grp); err != nil {
			t.Errorf("drop the test's roles: %v", err)
		}
	})
	conn := connect(t, ctx, url)
	if _, err := conn.Exec(ctx, "create table things (kind text); set session authorization "+login+"; set role "+grp); err != nil {
		t.Fatal(err)
	}
	if err := ExecNonTransactional(ctx, conn, indexMigration(), nil); err != nil {
		t.Fatal(err)
	}
	var currentUser, sessionUser string
	if err := conn.QueryRow(ctx, "select current_user::text, session_user::text").Scan(&currentUser, &sessionUser); err != nil {
		t.Fatal(err)
	}
	if sessionUser != login || currentUser != grp {
		t.Errorf("current_user %q and session_user %q; want %q and %q: the restore did not give session_authorization back before role", currentUser, sessionUser, grp, login)
	}
}

// relation is one relation of pg_class as indexState read it: its oid, whether it is an index,
// whether that index is valid and the table it is on. The zero relation is no relation of that
// name at all, since pg_class never gives a relation oid 0.
type relation struct {
	OID   uint32
	Index bool
	Valid bool
	Table string
}

// indexState reads the one relation of the given name in the public schema, the zero relation
// when there is none.
func indexState(t *testing.T, ctx context.Context, conn *pgx.Conn, name string) relation {
	t.Helper()
	var got relation
	var kind string
	var indisvalid *bool
	var onTable *string
	err := conn.QueryRow(ctx, `select c.oid, c.relkind, i.indisvalid, t.relname from pg_class c
		left join pg_index i on i.indexrelid = c.oid
		left join pg_class t on t.oid = i.indrelid
		where c.relname = $1 and c.relnamespace = 'public'::regnamespace`, name).Scan(&got.OID, &kind, &indisvalid, &onTable)
	if errors.Is(err, pgx.ErrNoRows) {
		return relation{}
	}
	if err != nil {
		t.Fatalf("read relation %s: %v", name, err)
	}
	got.Index = kind == "i"
	if indisvalid != nil {
		got.Valid = *indisvalid
	}
	if onTable != nil {
		got.Table = *onTable
	}
	return got
}

func indexMigration() Migration {
	return Migration{Name: "0001_index.up.sql", SQL: "create index concurrently if not exists things_kind on things (kind)", NonTransactional: true}
}

// dropMigration is the marked concurrent drop of things_kind, the index indexMigration builds.
func dropMigration() Migration {
	return Migration{Name: "0002_drop.up.sql", SQL: "drop index concurrently if exists things_kind", NonTransactional: true}
}

// leaveInvalidIndex leaves a real INVALID index of the given name on the given table, the way a
// failed concurrent build does: a UNIQUE concurrent build over duplicate rows fails at once.
func leaveInvalidIndex(t *testing.T, ctx context.Context, conn *pgx.Conn, name, table, column string) relation {
	t.Helper()
	if _, err := conn.Exec(ctx, "create unique index concurrently "+name+" on "+table+" ("+column+")"); err == nil {
		t.Fatalf("unique index %s accepted duplicate rows", name)
	}
	got := indexState(t, ctx, conn, name)
	if want := (relation{OID: got.OID, Index: true, Table: table}); got.OID == 0 || got != want {
		t.Fatalf("fixture %s = %+v, want an INVALID index on %s", name, got, table)
	}
	t.Logf("fixture: pg_index %s = %+v", name, got)
	return got
}

// A build the runner itself started and lost to lock_timeout leaves an INVALID index of the
// migration's own name on the migration's own table. The next attempt must drop it and build again.
//
// The first attempt builds under a Locking whose Timeout and IndexBuildTimeout are 300 ms, so
// Postgres cancels the build behind the held write at 300 ms rather than at production's five
// minutes; the second builds under production's IndexBuildTimeout, since it waits on nothing the
// test holds. Both run on a fake clock, as the retry's pause does: the test moves the fake past
// the pause once RetryLockTimeouts has armed it LockTimeoutRetryPause past the fake's moment, so a
// pause of another length fails the row. The fake is never moved to a lock watch's tick, so no
// watch dials the test's database: a concurrent build waits for each backend there that holds an
// older snapshot, and a watch's would be one.
func TestExecNonTransactionalRebuildsAfterATimedOutBuild(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	url := testpg.URL(t)
	conn := connect(t, ctx, url)
	if _, err := conn.Exec(ctx, "create table things (kind text); insert into things values ('a'), ('b')"); err != nil {
		t.Fatal(err)
	}
	holder := connect(t, ctx, url)
	tx, err := holder.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// A write holds a snapshot the concurrent build must wait for, without conflicting with the
	// build's own SHARE UPDATE EXCLUSIVE: the build waits and is cancelled at lock_timeout.
	if _, err := tx.Exec(ctx, "insert into things values ('x')"); err != nil {
		t.Fatal(err)
	}
	migration := indexMigration()
	fake := clocktest.New(time.Unix(0, 0).UTC())
	start := fake.Now()
	// errs holds each attempt's error. The retry's goroutine appends to it, and this one reads it
	// once the armed pause, or the retry's return, says that attempt is done.
	var errs []error
	done := make(chan error, 1)
	go func() {
		done <- Locking{Clock: fake}.RetryLockTimeouts(ctx, migration.Name, func(ctx context.Context) error {
			locking := Locking{Clock: fake}
			if len(errs) == 0 {
				locking.Timeout, locking.IndexBuildTimeout = 300*time.Millisecond, 300*time.Millisecond
			}
			err := locking.ExecNonTransactional(ctx, conn, migration, nil)
			errs = append(errs, err)
			return err
		})
	}()
	awaitRetryPause(t, fake, done, "RetryLockTimeouts' pause after the first attempt", start.Add(LockTimeoutRetryPause))
	if len(errs) != 1 {
		t.Fatalf("attempts before the pause = %d, want 1", len(errs))
	}
	got := indexState(t, ctx, conn, "things_kind")
	// The oid is the leftover's, read here and compared after the rebuild.
	if want := (relation{OID: got.OID, Index: true, Table: "things"}); got != want {
		t.Fatalf("after attempt 1: things_kind = %+v, want %+v", got, want)
	}
	t.Logf("after attempt 1: things_kind = %+v; error %v", got, errs[0])
	leftover := got.OID
	if rollback := tx.Rollback(ctx); rollback != nil {
		t.Fatal(rollback)
	}
	fake.Advance(LockTimeoutRetryPause)
	runErr := testwait.Receive(t, "RetryLockTimeouts to return after the attempt that follows its pause", done)
	if runErr != nil {
		t.Fatalf("RetryLockTimeouts = %v, want nil after the leftover is dropped and the index built again", runErr)
	}
	if attempts := len(errs); attempts != 2 {
		t.Fatalf("attempts = %d, want 2", attempts)
	}
	got = indexState(t, ctx, conn, "things_kind")
	if want := (relation{OID: got.OID, Index: true, Valid: true, Table: "things"}); got != want {
		t.Fatalf("things_kind = %+v, want %+v", got, want)
	}
	if got.OID == leftover {
		t.Fatalf("things_kind oid %d is the leftover's: it was revalidated, not rebuilt", got.OID)
	}
}

// A concurrent build outwaits a transaction that holds an older snapshot for longer than
// LockTimeout, as a serving pod's search statement, of up to 15 s, does: under the zero Locking's
// build bound, IndexBuildLockTimeout, RetryLockTimeouts' first attempt waits the holder out and
// returns nil, leaving the index VALID, after more than LockTimeout and not before the holder
// ended. The holder is one statement that sleeps for holdFor, about 7 s, on a session of its own,
// so it holds its snapshot all that time; the build starts once pg_stat_activity shows the holder
// inside its sleep (wait_event PgSleep) with that snapshot (backend_xmin), and waits for it as a
// ShareLock on the holder's virtualxid, as it would for a search. The control is a second row
// under an IndexBuildTimeout of 5 s, LockTimeout's length and shorter than the holder's statement:
// its first attempt gives up on that virtualxid wait, queued behind the holder, with a
// *LockTimeoutError naming the index build's 5s, and leaves the build's INVALID index. Each row
// gets one attempt: an attempt that fails cancels the retry's context, so the retry returns in its
// pause rather than try again once the holder has ended, and the error that comes back is the
// first attempt's. The rows run in parallel, each on a database of its own, since a build waits
// for the older snapshots of its own database alone. Both run on the wall clock: the control's
// lock watch reads every 200 ms, a 25th of 5 s, and sees the wait, while the first row's would
// first read at 12 s, after the holder has ended.
func TestAConcurrentBuildOutwaitsASnapshotHeldPastLockTimeout(t *testing.T) {
	t.Parallel()
	const holdFor = 7 * time.Second
	for _, row := range []struct {
		name    string
		locking Locking
		// givesUp says the row's build bound is shorter than holdFor, so its attempt gives up.
		givesUp bool
	}{
		{"the zero Locking", Locking{}, false},
		{"control: an index build timeout of 5 s", Locking{IndexBuildTimeout: 5 * time.Second}, true},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			url := testpg.URL(t)
			conn := connect(t, ctx, url)
			if _, err := conn.Exec(ctx, "create table things (kind text); insert into things values ('a'), ('b')"); err != nil {
				t.Fatal(err)
			}
			holder := connect(t, ctx, url)
			holderPID := holder.PgConn().PID()
			held := make(chan error, 1)
			heldAt := time.Now()
			go func() {
				_, err := holder.Exec(context.Background(), "select pg_sleep($1)", holdFor.Seconds())
				held <- err
			}()
			// Registered after connect's, so it runs before the holder's connection closes.
			t.Cleanup(func() {
				if err := testwait.Receive(t, "the holder's statement to end", held); err != nil {
					t.Errorf("the holder's statement: %v", err)
				}
			})
			testwait.Until(t, "the holder's statement to sleep holding its snapshot", func() (string, bool) {
				var xmin *string
				err := conn.QueryRow(ctx, "select backend_xmin::text from pg_stat_activity where pid = $1 and wait_event = 'PgSleep'", holderPID).Scan(&xmin)
				if err != nil {
					return err.Error(), false
				}
				if xmin == nil {
					return "no backend_xmin", false
				}
				return *xmin, true
			})
			migration := indexMigration()
			retryCtx, endRetry := context.WithCancel(ctx)
			defer endRetry()
			var attempts []error
			started := time.Now()
			err := row.locking.RetryLockTimeouts(retryCtx, migration.Name, func(ctx context.Context) error {
				err := row.locking.ExecNonTransactional(ctx, conn, migration, nil)
				attempts = append(attempts, err)
				if err != nil {
					endRetry()
				}
				return err
			})
			returned := time.Now()
			waited := returned.Sub(started)
			t.Logf("RetryLockTimeouts returned after %s, %s after the holder began: %v", waited.Round(time.Millisecond), returned.Sub(heldAt).Round(time.Millisecond), err)
			if len(attempts) != 1 {
				t.Fatalf("%d attempts ran, want 1: %v", len(attempts), attempts)
			}
			got := indexState(t, ctx, conn, "things_kind")
			if !row.givesUp {
				if err != nil {
					t.Fatalf("RetryLockTimeouts = %v, want nil: a build under %v outwaits a snapshot held for %v", err, row.locking.indexBuildTimeout(), holdFor)
				}
				if want := (relation{OID: got.OID, Index: true, Valid: true, Table: "things"}); got != want {
					t.Errorf("things_kind = %+v, want %+v", got, want)
				}
				if waited <= LockTimeout {
					t.Errorf("the build returned after %s, want more than LockTimeout (%v): it did not wait for the holder's snapshot", waited, LockTimeout)
				}
				if since := returned.Sub(heldAt); since < holdFor {
					t.Errorf("the build returned %s after the holder began its %v statement, before the holder ended", since, holdFor)
				}
				return
			}
			var timedOut *LockTimeoutError
			if !errors.As(err, &timedOut) {
				t.Fatalf("RetryLockTimeouts = %v, want a *LockTimeoutError: a build under %v gives up on a snapshot held for %v", err, row.locking.IndexBuildTimeout, holdFor)
			}
			if timedOut.Timeout != row.locking.IndexBuildTimeout || !timedOut.NonTransactional || timedOut.FirstLock {
				t.Errorf("the error's Timeout is %v, NonTransactional %v and FirstLock %v, want %v, true and false", timedOut.Timeout, timedOut.NonTransactional, timedOut.FirstLock, row.locking.IndexBuildTimeout)
			}
			if wait := timedOut.Wait; wait == nil || wait.LockType != "virtualxid" || !slices.ContainsFunc(wait.Holders, func(s Session) bool { return s.PID == holderPID }) {
				t.Errorf("the error's wait is %+v (watch error %v), want a virtualxid wait queued behind the holder, pid %d", wait, timedOut.WatchErr, holderPID)
			}
			if want := "(the index build's 5s)"; !strings.Contains(err.Error(), want) {
				t.Errorf("error %q does not name the build's bound as %q", err, want)
			}
			if waited < row.locking.IndexBuildTimeout {
				t.Errorf("the build gave up after %s, want at least its %v", waited, row.locking.IndexBuildTimeout)
			}
			if want := (relation{OID: got.OID, Index: true, Table: "things"}); got.OID == 0 || got != want {
				t.Errorf("things_kind = %+v, want the INVALID index the timed-out build left", got)
			}
		})
	}
}

// A build killed outside the runner leaves the same INVALID index of the migration's own name;
// one ExecNonTransactional drops it and builds again.
func TestExecNonTransactionalDropsTheLeftoverOfAKilledBuild(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn := connect(t, ctx, testpg.URL(t))
	if _, err := conn.Exec(ctx, "create table things (kind text); insert into things values ('same'), ('same')"); err != nil {
		t.Fatal(err)
	}
	leftover := leaveInvalidIndex(t, ctx, conn, "things_kind", "things", "kind")
	if err := ExecNonTransactional(ctx, conn, indexMigration(), nil); err != nil {
		t.Fatalf("ExecNonTransactional = %v, want nil after dropping its own leftover", err)
	}
	got := indexState(t, ctx, conn, "things_kind")
	if want := (relation{OID: got.OID, Index: true, Valid: true, Table: "things"}); got != want {
		t.Fatalf("things_kind = %+v, want %+v", got, want)
	}
	if got.OID == leftover.OID {
		t.Fatalf("things_kind oid %d is the leftover's: it was revalidated, not rebuilt", got.OID)
	}
}

// The runner drops only an index that is its own: its name, on its own table. Anything else of
// that name is a relation it did not build, and it refuses, naming the relation and the way out
// that relation leaves: another table's index can be dropped concurrently, a table cannot.
func TestExecNonTransactionalRefusesAnIndexItDidNotBuild(t *testing.T) {
	t.Parallel()
	// Every refusal names the relation; the remedy is each case's own, so the subtest brings it.
	refusal := func(t *testing.T, conn *pgx.Conn, remedy ...string) {
		t.Helper()
		err := ExecNonTransactional(context.Background(), conn, indexMigration(), nil)
		if err == nil || !strings.Contains(err.Error(), "things_kind") {
			t.Fatalf("ExecNonTransactional = %v, want a refusal naming things_kind", err)
		}
		for _, want := range remedy {
			if !strings.Contains(err.Error(), want) {
				t.Fatalf("refusal %q does not carry %q", err, want)
			}
		}
	}
	t.Run("an INVALID index of the migration's name on another table", func(t *testing.T) {
		ctx := context.Background()
		conn := connect(t, ctx, testpg.URL(t))
		if _, err := conn.Exec(ctx, `create table things (kind text); insert into things values ('a');
			create table others (kind text); insert into others values ('same'), ('same')`); err != nil {
			t.Fatal(err)
		}
		before := leaveInvalidIndex(t, ctx, conn, "things_kind", "others", "kind")
		refusal(t, conn, "is an INVALID index on another table", `DROP INDEX CONCURRENTLY "public"."things_kind"`)
		if got := indexState(t, ctx, conn, "things_kind"); got != before {
			t.Fatalf("things_kind = %+v, want the INVALID index on others untouched (%+v)", got, before)
		}
	})
	t.Run("a valid index of the migration's name on another table", func(t *testing.T) {
		ctx := context.Background()
		conn := connect(t, ctx, testpg.URL(t))
		if _, err := conn.Exec(ctx, `create table things (kind text);
			create table others (kind text); create index things_kind on others (kind)`); err != nil {
			t.Fatal(err)
		}
		before := indexState(t, ctx, conn, "things_kind")
		if want := (relation{OID: before.OID, Index: true, Valid: true, Table: "others"}); before.OID == 0 || before != want {
			t.Fatalf("fixture things_kind = %+v, want a valid index on others", before)
		}
		refusal(t, conn, "is a VALID index on another table", `DROP INDEX CONCURRENTLY "public"."things_kind"`)
		if got := indexState(t, ctx, conn, "things_kind"); got != before {
			t.Fatalf("things_kind = %+v, want the valid index on others untouched (%+v)", got, before)
		}
	})
	t.Run("a non-index relation of the migration's name", func(t *testing.T) {
		ctx := context.Background()
		conn := connect(t, ctx, testpg.URL(t))
		if _, err := conn.Exec(ctx, "create table things (kind text); create table things_kind (x int)"); err != nil {
			t.Fatal(err)
		}
		before := indexState(t, ctx, conn, "things_kind")
		if want := (relation{OID: before.OID}); before.OID == 0 || before != want {
			t.Fatalf("fixture things_kind = %+v, want a plain table of its own oid", before)
		}
		refusal(t, conn, `relkind "r"`, "Rename or remove")
		if got := indexState(t, ctx, conn, "things_kind"); got != before {
			t.Fatalf("things_kind = %+v, want the table things_kind still there (%+v)", got, before)
		}
	})
}

// An INVALID index of another name is another migration's or another operator's business: the
// runner neither drops it nor refuses over it, and its own build goes through.
func TestExecNonTransactionalLeavesAnIndexOfAnotherNameAlone(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn := connect(t, ctx, testpg.URL(t))
	if _, err := conn.Exec(ctx, "create table things (kind text, other text); insert into things values ('a', 'same'), ('b', 'same')"); err != nil {
		t.Fatal(err)
	}
	other := leaveInvalidIndex(t, ctx, conn, "things_other", "things", "other")
	if err := ExecNonTransactional(ctx, conn, indexMigration(), nil); err != nil {
		t.Fatalf("ExecNonTransactional = %v, want nil: the INVALID index is not the migration's", err)
	}
	got := indexState(t, ctx, conn, "things_kind")
	if want := (relation{OID: got.OID, Index: true, Valid: true, Table: "things"}); got != want {
		t.Fatalf("things_kind = %+v, want %+v", got, want)
	}
	if left := indexState(t, ctx, conn, "things_other"); left != other {
		t.Fatalf("things_other = %+v, want the INVALID index untouched (%+v)", left, other)
	}
}

// The DROP of the runner's own leftover takes locks too. One that outlasts lock_timeout must come
// back as a *LockTimeoutError, which is what RetryLockTimeouts finds with errors.As and retries,
// and it must be the drop's own: the error carries the wrapping only the drop adds. The drop waits
// under the index build's bound, and the error names the IndexBuildTimeout of the Locking it ran
// under, here 300 ms, at which Postgres cancels the drop behind the holder rather than at
// production's five minutes. The Locking's clock is a fake the row never moves, so the lock watch
// never dials the test's database, whose backend would be one more that a concurrent drop waits
// for.
func TestExecNonTransactionalReportsADropTimeoutAsALockTimeoutError(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	url := testpg.URL(t)
	conn := connect(t, ctx, url)
	if _, err := conn.Exec(ctx, "create table things (kind text); insert into things values ('same'), ('same')"); err != nil {
		t.Fatal(err)
	}
	leaveInvalidIndex(t, ctx, conn, "things_kind", "things", "kind")
	holder := connect(t, ctx, url)
	tx, err := holder.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { tx.Rollback(context.Background()) })
	// DROP INDEX CONCURRENTLY needs SHARE UPDATE EXCLUSIVE on the table, which this holder has.
	if _, err := tx.Exec(ctx, "lock table things in share update exclusive mode"); err != nil {
		t.Fatal(err)
	}
	short := Locking{Timeout: 300 * time.Millisecond, IndexBuildTimeout: 300 * time.Millisecond, Clock: clocktest.New(time.Unix(0, 0).UTC())}
	err = short.ExecNonTransactional(ctx, conn, indexMigration(), nil)
	var timedOut *LockTimeoutError
	if !errors.As(err, &timedOut) {
		t.Fatalf("ExecNonTransactional = %v, want a *LockTimeoutError from the DROP of the leftover", err)
	}
	if !strings.HasPrefix(err.Error(), "drop the INVALID index") {
		t.Fatalf("error %q is not the one the DROP of the leftover wraps; it came from elsewhere", err)
	}
	if timedOut.Timeout != short.IndexBuildTimeout {
		t.Errorf("the error's Timeout is %v, want %v, the Locking's IndexBuildTimeout the drop ran under", timedOut.Timeout, short.IndexBuildTimeout)
	}
	if want := "(the index build's 300ms)"; !strings.Contains(err.Error(), want) {
		t.Errorf("error %q does not name the Locking's index build timeout as %q", err, want)
	}
}

// ExecNonTransactional runs a marked concurrent drop under the settings it runs a build under and
// gives the session each of them back. The session sets search_path to x, which holds no
// things_kind, so a drop that resolved its name under the session's search_path would drop
// nothing: the index is gone only because the drop ran under the search_path that RESET gives
// (resetSettings). A drop builds nothing, so the session's maintenance_work_mem and
// max_parallel_maintenance_workers are its own on return as well. The second run is the retry
// after a version record that failed: IF EXISTS finds no index of that name, so it drops nothing
// and returns nil, and things_other, the table's other index, stands through both runs.
func TestExecNonTransactionalDropsAnIndexAndRestoresTheSession(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn := connect(t, ctx, testpg.URL(t))
	if _, err := conn.Exec(ctx, `create table things (kind text, other text);
		create index things_kind on things (kind); create index things_other on things (other);
		create schema x;
		set lock_timeout = '123ms'; set standard_conforming_strings = off; set backslash_quote = off; set client_encoding = 'SJIS';
		set maintenance_work_mem = '7MB'; set max_parallel_maintenance_workers = 3; set search_path = x`); err != nil {
		t.Fatal(err)
	}
	other := indexState(t, ctx, conn, "things_other")
	for _, run := range []string{"the drop", "the drop again, once the index is gone"} {
		if err := ExecNonTransactional(ctx, conn, dropMigration(), nil); err != nil {
			t.Fatalf("%s: ExecNonTransactional = %v, want nil", run, err)
		}
		if got := indexState(t, ctx, conn, "things_kind"); got != (relation{}) {
			t.Errorf("after %s things_kind is %+v, want no relation of that name", run, got)
		}
		if got := indexState(t, ctx, conn, "things_other"); got.OID == 0 || got != other {
			t.Errorf("after %s things_other is %+v, want it untouched (%+v)", run, got, other)
		}
		for _, restored := range []setting{
			{"lock_timeout", "123ms"},
			{"standard_conforming_strings", "off"},
			{"backslash_quote", "off"},
			{"client_encoding", "SJIS"},
			{"maintenance_work_mem", "7MB"},
			{"max_parallel_maintenance_workers", "3"},
			{"search_path", "x"},
		} {
			var value string
			if err := conn.QueryRow(ctx, "select current_setting($1)", restored.name).Scan(&value); err != nil || value != restored.value {
				t.Errorf("after %s %s = %q, %v; want %q, as the session set it", run, restored.name, value, err, restored.value)
			}
		}
	}
}

// A concurrent drop marks its index INVALID, and commits that, before it waits for the
// transactions that hold a lock on its table. One that gives up in that wait leaves the index
// standing, INVALID, and the next attempt's drop, the same statement, finishes it. The holder's
// transaction has read things, as a request's does, so it holds ACCESS SHARE on the table, and the
// drop waits for it. The first attempt runs under a Locking whose Timeout is 30 s and whose
// IndexBuildTimeout is 300 ms, while the session's own lock_timeout is 0, no bound at all. The
// drop must give the wait up well before 30 s, a third of it at most: only the IndexBuildTimeout
// that ExecNonTransactional sets for the drop ends the wait there, so a drop that waited under
// Timeout, the bound PinSession sets first, takes 30 s and fails. The error is a
// *LockTimeoutError naming the IndexBuildTimeout, which RetryLockTimeouts tries again. The second
// attempt runs once the holder has ended. Both run on a fake clock the row never moves, so the
// lock watch never dials the row's database.
func TestExecNonTransactionalFinishesAConcurrentDropThatTimedOut(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	url := testpg.URL(t)
	conn := connect(t, ctx, url)
	if _, err := conn.Exec(ctx, "create table things (kind text); create index things_kind on things (kind); set lock_timeout = 0"); err != nil {
		t.Fatal(err)
	}
	holder := connect(t, ctx, url)
	tx, err := holder.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { tx.Rollback(context.Background()) })
	if _, err := tx.Exec(ctx, "select count(*) from things"); err != nil {
		t.Fatal(err)
	}
	fake := clocktest.New(time.Unix(0, 0).UTC())
	short := Locking{Timeout: 30 * time.Second, IndexBuildTimeout: 300 * time.Millisecond, Clock: fake}
	started := time.Now()
	err = short.ExecNonTransactional(ctx, conn, dropMigration(), nil)
	waited := time.Since(started)
	var timedOut *LockTimeoutError
	if !errors.As(err, &timedOut) || timedOut.Timeout != short.IndexBuildTimeout {
		t.Fatalf("ExecNonTransactional = %v, want a *LockTimeoutError whose Timeout is %v, the Locking's IndexBuildTimeout", err, short.IndexBuildTimeout)
	}
	if waited >= short.Timeout/3 {
		t.Fatalf("the drop gave up after %v, want well before the Locking's Timeout of %v: it waited under Timeout, not under the IndexBuildTimeout of %v", waited, short.Timeout, short.IndexBuildTimeout)
	}
	if want := "(the concurrent drop's 300ms)"; !timedOut.Drop || !strings.Contains(err.Error(), want) {
		t.Errorf("error %q, Drop %t, does not name the drop's bound as %q", err, timedOut.Drop, want)
	}
	left := indexState(t, ctx, conn, "things_kind")
	if want := (relation{OID: left.OID, Index: true, Table: "things"}); left.OID == 0 || left != want {
		t.Fatalf("after the timed-out drop things_kind = %+v, want the INVALID index on things it left", left)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err := (Locking{Clock: fake}).ExecNonTransactional(ctx, conn, dropMigration(), nil); err != nil {
		t.Fatalf("the next attempt: ExecNonTransactional = %v, want nil", err)
	}
	if got := indexState(t, ctx, conn, "things_kind"); got != (relation{}) {
		t.Fatalf("after the next attempt things_kind = %+v, want no relation of that name", got)
	}
}

// A marked concurrent drop waits for every transaction that holds a lock on its table, as a
// request's transaction that has read the table does, and holds off no new read while it waits:
// it holds SHARE UPDATE EXCLUSIVE on the table, which a read's ACCESS SHARE does not conflict
// with. Each row starts its drop while a holder's open transaction has read things, and waits
// until pg_blocking_pids says the drop waits behind the holder. Then a third session reads things,
// and the row reads whichever comes first: the read ends, or pg_locks shows it waiting on a lock
// (lockwaittest.Waiting). The concurrent drop, run by ExecNonTransactional, lets the read end
// while the drop still waits. The control is a plain drop index, which asks ACCESS EXCLUSIVE on
// the table: the read queues behind that request, which waits behind the holder. Then the holder
// ends, and each drop finishes and leaves no index of its name. The Locking's clock is a fake the
// row never moves, so the lock watch never dials the row's database.
func TestAConcurrentDropHoldsOffNoReadOfItsTable(t *testing.T) {
	t.Parallel()
	for _, row := range []struct {
		name string
		drop func(ctx context.Context, conn *pgx.Conn) error
		// readWaits says the third session's read waits behind the drop.
		readWaits bool
	}{
		{"a marked concurrent drop", func(ctx context.Context, conn *pgx.Conn) error {
			return Locking{Clock: clocktest.New(time.Unix(0, 0).UTC())}.ExecNonTransactional(ctx, conn, dropMigration(), nil)
		}, false},
		{"control: a plain drop index", func(ctx context.Context, conn *pgx.Conn) error {
			_, err := conn.Exec(ctx, "drop index things_kind")
			return err
		}, true},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			url := testpg.URL(t)
			conn := connect(t, ctx, url)
			if _, err := conn.Exec(ctx, "create table things (kind text); insert into things values ('a'); create index things_kind on things (kind)"); err != nil {
				t.Fatal(err)
			}
			watcher := connect(t, ctx, url)
			holder := connect(t, ctx, url)
			tx, err := holder.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { tx.Rollback(context.Background()) })
			if _, err := tx.Exec(ctx, "select count(*) from things"); err != nil {
				t.Fatal(err)
			}
			holderPID, dropPID := holder.PgConn().PID(), conn.PgConn().PID()
			dropped := make(chan error, 1)
			go func() { dropped <- row.drop(ctx, conn) }()
			testwait.Until(t, "the drop to wait behind the holder's read of things", func() (struct{}, bool) {
				select {
				case err := <-dropped:
					t.Fatalf("the drop ended (%v) before it waited behind the holder's read of things", err)
				default:
				}
				var waits bool
				if err := watcher.QueryRow(ctx, "select $2::int = any(pg_blocking_pids($1))", dropPID, holderPID).Scan(&waits); err != nil {
					t.Fatalf("read whether the drop waits behind the holder: %v", err)
				}
				return struct{}{}, waits
			})

			reader := connect(t, ctx, url)
			readerPID := reader.PgConn().PID()
			read := make(chan error, 1)
			go func() {
				_, err := reader.Exec(ctx, "select count(*) from things")
				read <- err
			}()
			ended := testwait.Until(t, "the third session's read of things to end or to wait on a lock", func() (bool, bool) {
				select {
				case err := <-read:
					if err != nil {
						t.Fatalf("the third session's read of things: %v", err)
					}
					return true, true
				default:
				}
				var waits bool
				if err := watcher.QueryRow(ctx, `select exists (select 1 from pg_stat_activity where pid = $1 and `+lockwaittest.Waiting+`)`, readerPID).Scan(&waits); err != nil {
					t.Fatalf("read whether the third session's read waits: %v", err)
				}
				return false, waits
			})
			var dropWaits, readBehindDrop bool
			if err := watcher.QueryRow(ctx, "select $2::int = any(pg_blocking_pids($1)), $4::int = any(pg_blocking_pids($3))",
				dropPID, holderPID, readerPID, dropPID).Scan(&dropWaits, &readBehindDrop); err != nil {
				t.Fatalf("read what the drop and the read wait behind: %v", err)
			}
			switch {
			case !dropWaits:
				t.Errorf("the drop (backend %d) no longer waits behind the holder (backend %d) once the read ended or queued, so the read did not overlap the drop's wait", dropPID, holderPID)
			case row.readWaits && (ended || !readBehindDrop):
				t.Errorf("the read (backend %d) ended %t and waits behind the drop (backend %d) %t, want it queued behind the plain drop's ACCESS EXCLUSIVE request", readerPID, ended, dropPID, readBehindDrop)
			case !row.readWaits && !ended:
				t.Errorf("the read (backend %d) waits on a lock while the concurrent drop (backend %d) waits behind the holder, behind the drop %t: the drop holds off a read of its table", readerPID, dropPID, readBehindDrop)
			}

			if err := tx.Rollback(ctx); err != nil {
				t.Fatal(err)
			}
			if err := testwait.Receive(t, "the drop to end once the holder ended", dropped); err != nil {
				t.Fatalf("the drop: %v", err)
			}
			if !ended {
				if err := testwait.Receive(t, "the third session's read to end once the drop ended", read); err != nil {
					t.Errorf("the third session's read of things: %v", err)
				}
			}
			if got := indexState(t, ctx, watcher, "things_kind"); got != (relation{}) {
				t.Errorf("after the drop things_kind = %+v, want no relation of that name", got)
			}
		})
	}
}

// A marked concurrent drop of an index on a table above the census limit is admitted, as the
// catalog-only drop index (catalogOnlyDrop) that reads no row of the table, and not as the
// concurrent build's exception (ConcurrentIndex). The census runs with the limit at one byte, so
// big, the table behind big_pad, is above it. The census judges the lock holders of big against
// the index build's bound, five minutes, the one ExecNonTransactional runs the drop under, and
// takes no first lock for it (firstLockTables); the control is the same drop unmarked, a plain
// drop index in the runner's transaction, whose holders of big are judged against the two
// seconds of the first lock the runner takes on big.
func TestCensusAdmitsAMarkedConcurrentDropAboveTheTableLimit(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn := catalogOnlyDatabase(t, ctx, 1)
	const marked = "-- pgmigrate:non-transactional\ndrop index concurrently if exists big_pad"
	entry := censusOf(t, ctx, conn, []string{marked})[0]
	if len(entry.Refusals) != 0 || entry.TableSizeExemption != "drop index" || entry.ConcurrentIndex {
		t.Fatalf("%s: refusals %q, exemption %q, concurrent index %v; want no refusal, exempt as drop index, and not a concurrent build", entry.Migration.Name, entry.Refusals, entry.TableSizeExemption, entry.ConcurrentIndex)
	}
	if _, ok := tableNamed(entry, "big"); !ok || !sizesATableAboveTheLimit(entry) {
		t.Fatalf("%s sized no big above the limit, so the admission proved nothing: %+v", entry.Migration.Name, entry.Tables)
	}

	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	var bigOID uint32
	if err := tx.QueryRow(ctx, "select 'big'::regclass::oid").Scan(&bigOID); err != nil {
		t.Fatal(err)
	}
	for _, row := range []struct {
		sql       string
		setting   string
		firstLock bool
	}{
		{marked, "300000ms", false},
		{"drop index big_pad", "2000ms", true},
	} {
		migration := Migration{Version: 2, Name: "0002_row.up.sql", SQL: row.sql, NonTransactional: nonTransactionalHeader(row.sql)}
		code := readMigration(row.sql).code
		bounds, err := (Locking{}).lockBoundsOf(ctx, tx, &MigrationCensus{Migration: migration}, code, matchedTouches(code), nil)
		if err != nil {
			t.Fatalf("lockBoundsOf(%q): %v", row.sql, err)
		}
		if bound := bounds.forTable(bigOID); bound.setting != row.setting || bound.ofFirstLock != row.firstLock {
			t.Errorf("the holders of big under %q are judged against %+v, want lock_timeout %s, of the first lock %t", row.sql, bound, row.setting, row.firstLock)
		}
	}
}

// concurrentIndex (called by Load and ExecNonTransactional) and concurrentIndexOf (called by
// Census on already-parsed statements) must preserve every refusal's exact error text and
// precedence: syntax errors wrap the parser diagnostic; empty or multi-statement files fail the
// single-statement check, and statements that are neither an IndexStmt nor a DropStmt fail the
// statement-kind check, each naming both admitted shapes; UNIQUE is refused before the
// CONCURRENTLY / IF NOT EXISTS checks, keeping the parsed indexStatement fields on post-read
// refusals; a drop of anything but one index, a drop with CASCADE and a drop without CONCURRENTLY
// or IF EXISTS are each refused naming the drop's shape; and a parser panic maps through
// concurrentIndexParseError to the panic refusal.
func TestConcurrentIndexKeepsEachRefusal(t *testing.T) {
	t.Parallel()

	const marker = "-- pgmigrate:non-transactional\n"
	makeIndex := func(name string, concurrent, ifNotExists, unique bool, schema, rel string) concurrentStatement {
		idx := indexStatement{
			Idxname:     name,
			Concurrent:  concurrent,
			IfNotExists: ifNotExists,
			Unique:      unique,
		}
		idx.Relation.Schemaname = schema
		idx.Relation.Relname = rel
		return concurrentStatement{Build: idx}
	}
	const (
		count       = "non-transactional migration must contain exactly one statement, CREATE INDEX CONCURRENTLY IF NOT EXISTS or DROP INDEX CONCURRENTLY IF EXISTS <one index>"
		kind        = "non-transactional migration must be CREATE INDEX CONCURRENTLY IF NOT EXISTS or DROP INDEX CONCURRENTLY IF EXISTS <one index>"
		buildFlags  = "non-transactional migration must be CREATE INDEX CONCURRENTLY IF NOT EXISTS"
		dropFlags   = "non-transactional migration must be DROP INDEX CONCURRENTLY IF EXISTS <one index>"
		dropKind    = "non-transactional migration may drop nothing but an index, as DROP INDEX CONCURRENTLY IF EXISTS <one index>"
		dropCount   = "non-transactional migration must drop exactly one index, as DROP INDEX CONCURRENTLY IF EXISTS <one index>"
		dropCascade = "non-transactional migration must drop with RESTRICT, the default, as DROP INDEX CONCURRENTLY IF EXISTS <one index>; CASCADE drops objects the statement does not name"
	)
	drop := concurrentStatement{Drop: true}

	for _, tc := range []struct {
		name      string
		sql       string
		syntaxErr bool
		want      concurrentStatement
		wantErr   string
	}{
		{
			name:      "syntax error near on",
			sql:       marker + "create index concurrently if not exists on",
			syntaxErr: true,
			wantErr:   `parse non-transactional migration: syntax error at or near "on"`,
		},
		{
			name:      "syntax error at end of input",
			sql:       marker + "create index concurrently if not exists i on t (",
			syntaxErr: true,
			wantErr:   "parse non-transactional migration: syntax error at end of input",
		},
		{name: "no statement", sql: marker + "-- only a comment\n", wantErr: count},
		{name: "two statements", sql: marker + "create index concurrently if not exists i on t (a); select 1;", wantErr: count},
		{name: "a drop and another statement", sql: marker + "drop index concurrently if exists i; select 1;", wantErr: count},
		{name: "neither an IndexStmt nor a DropStmt", sql: marker + "create table t (a int)", wantErr: kind},
		{
			name:    "unique index refused before concurrently",
			sql:     marker + "create unique index if not exists i on t (a)",
			want:    makeIndex("i", false, true, true, "", "t"),
			wantErr: "non-transactional migration must create a non-unique index; UNIQUE builds cannot bypass the census size limit",
		},
		{
			name:    "without concurrently",
			sql:     marker + "create index if not exists i on t (a)",
			want:    makeIndex("i", false, true, false, "", "t"),
			wantErr: buildFlags,
		},
		{
			name:    "without if not exists",
			sql:     marker + "create index concurrently i on t (a)",
			want:    makeIndex("i", true, false, false, "", "t"),
			wantErr: buildFlags,
		},
		{
			name: "admitted build",
			sql:  marker + "create index concurrently if not exists idx_t_a on s.t (a)",
			want: makeIndex("idx_t_a", true, true, false, "s", "t"),
		},
		{name: "a drop of a table", sql: marker + "drop table if exists t", want: drop, wantErr: dropKind},
		{name: "a drop of two indexes", sql: marker + "drop index concurrently if exists i, j", want: drop, wantErr: dropCount},
		{name: "a drop with cascade", sql: marker + "drop index concurrently if exists i cascade", want: drop, wantErr: dropCascade},
		{name: "a drop without concurrently", sql: marker + "drop index if exists i", want: drop, wantErr: dropFlags},
		{name: "a drop without if exists", sql: marker + "drop index concurrently i", want: drop, wantErr: dropFlags},
		{name: "admitted drop", sql: marker + "drop index concurrently if exists s.i", want: drop},
		{name: "admitted drop with restrict written out", sql: marker + "drop index concurrently if exists i restrict", want: drop},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := concurrentIndex(tc.sql)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("concurrentIndex = %+v, %v; want nil error", got, err)
				}
			} else if err == nil || err.Error() != tc.wantErr {
				t.Fatalf("concurrentIndex err = %v, want %q", err, tc.wantErr)
			}
			if got != tc.want {
				t.Errorf("concurrentIndex statement = %+v, want %+v", got, tc.want)
			}

			stmts, ok := parseStatements(tc.sql)
			if tc.syntaxErr {
				if stmts != nil || ok {
					t.Fatalf("parseStatements(%q) = %v, %v; want nil, false", tc.sql, stmts, ok)
				}
				if _, ofErr := concurrentIndexOf(nil); ofErr == nil {
					t.Errorf("concurrentIndexOf(nil) err = nil, want refusal")
				}
				return
			}
			if !ok {
				t.Fatalf("parseStatements(%q) ok=false, want true", tc.sql)
			}
			of, ofErr := concurrentIndexOf(stmts)
			if of != got {
				t.Errorf("concurrentIndexOf statement = %+v, concurrentIndex = %+v", of, got)
			}
			if (ofErr == nil) != (err == nil) || (ofErr != nil && ofErr.Error() != err.Error()) {
				t.Errorf("concurrentIndexOf err = %v, concurrentIndex err = %v", ofErr, err)
			}
		})
	}

	t.Run("parser panicked", func(t *testing.T) {
		err := concurrentIndexParseError(errParserPanicked)
		const want = "cannot parse non-transactional migration"
		if err == nil || err.Error() != want {
			t.Errorf("concurrentIndexParseError(errParserPanicked) = %v, want %q", err, want)
		}
	})
}
