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
)

func TestLoadNonTransactionalMigration(t *testing.T) {
	t.Parallel()
	for name, sql := range map[string]string{
		"one index":         "create index concurrently if not exists things_kind on things (kind);",
		"literal semicolon": "create index concurrently if not exists things_kind on things ((kind || ';')); -- ;\n",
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

func TestLoadRefusesUnsafeNonTransactionalMigrations(t *testing.T) {
	t.Parallel()
	for name, sql := range map[string]string{
		"two statements":      "create index concurrently if not exists i on things (kind); select 1;",
		"not idempotent":      "create index concurrently i on things (kind);",
		"not concurrent":      "create index if not exists i on things (kind);",
		"transaction control": "begin;",
		"no statement":        "-- nothing\n",
		"invalid SQL":         "create index concurrently if not exists",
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
// anything of them runs: each case's statement would build its relation, or open a transaction,
// on the table it names, and after the refusal the relation is not there and the session is idle.
// The control is the one statement Load admits, which the same call builds, so the check that
// the relation is absent can see one that is there.
func TestExecNonTransactionalRefusesWhatLoadRefuses(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, sql string
		// relations are the relations the statement would make if it ran.
		relations []string
	}{
		{"two statements", "create index concurrently if not exists things_kind on things (kind); create table leaked (id integer);", []string{"things_kind", "leaked"}},
		{"not idempotent", "create index concurrently things_kind on things (kind);", []string{"things_kind"}},
		{"not concurrent", "create index if not exists things_kind on things (kind);", []string{"things_kind"}},
		{"unique", "create unique index concurrently if not exists things_kind on things (kind);", []string{"things_kind"}},
		{"not an index", "create table leaked (id integer);", []string{"leaked"}},
		{"transaction control", "begin;", nil},
		{"no statement", "-- nothing\n", nil},
		{"invalid SQL", "create index concurrently if not exists", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			conn := connect(t, ctx, testpg.URL(t))
			if _, err := conn.Exec(ctx, "create table things (kind text)"); err != nil {
				t.Fatal(err)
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
			if status := conn.PgConn().TxStatus(); status != 'I' {
				t.Errorf("after the refusal the session's transaction status is %q, want idle", status)
			}
		})
	}
	t.Run("control: the statement Load admits is built", func(t *testing.T) {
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

// concurrentIndex (called by Load) and concurrentIndexOf (called by Census on already-parsed
// statements) must preserve every refusal's exact error text and precedence: syntax errors wrap the
// parser diagnostic; empty or multi-statement files fail the single-statement check; non-IndexStmt
// statements fail the statement-kind check; UNIQUE is refused before the CONCURRENTLY / IF NOT
// EXISTS checks, keeping the parsed indexStatement fields on post-read refusals; and a parser panic
// maps through concurrentIndexParseError to the panic refusal.
func TestConcurrentIndexKeepsEachRefusal(t *testing.T) {
	t.Parallel()

	const marker = "-- pgmigrate:non-transactional\n"
	makeIndex := func(name string, concurrent, ifNotExists, unique bool, schema, rel string) indexStatement {
		idx := indexStatement{
			Idxname:     name,
			Concurrent:  concurrent,
			IfNotExists: ifNotExists,
			Unique:      unique,
		}
		idx.Relation.Schemaname = schema
		idx.Relation.Relname = rel
		return idx
	}

	for _, tc := range []struct {
		name      string
		sql       string
		syntaxErr bool
		wantIndex indexStatement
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
		{
			name:    "no statement",
			sql:     marker + "-- only a comment\n",
			wantErr: "non-transactional migration must contain exactly one CREATE INDEX CONCURRENTLY IF NOT EXISTS or DROP INDEX CONCURRENTLY IF EXISTS statement",
		},
		{
			name:    "two statements",
			sql:     marker + "create index concurrently if not exists i on t (a); select 1;",
			wantErr: "non-transactional migration must contain exactly one CREATE INDEX CONCURRENTLY IF NOT EXISTS or DROP INDEX CONCURRENTLY IF EXISTS statement",
		},
		{
			name:    "not an IndexStmt",
			sql:     marker + "create table t (a int)",
			wantErr: "non-transactional migration must be CREATE INDEX CONCURRENTLY IF NOT EXISTS or DROP INDEX CONCURRENTLY IF EXISTS",
		},
		{
			name:      "unique index refused before concurrently",
			sql:       marker + "create unique index if not exists i on t (a)",
			wantIndex: makeIndex("i", false, true, true, "", "t"),
			wantErr:   "non-transactional migration must create a non-unique index; UNIQUE builds cannot bypass the census size limit",
		},
		{
			name:      "without concurrently",
			sql:       marker + "create index if not exists i on t (a)",
			wantIndex: makeIndex("i", false, true, false, "", "t"),
			wantErr:   "non-transactional migration must be CREATE INDEX CONCURRENTLY IF NOT EXISTS",
		},
		{
			name:      "without if not exists",
			sql:       marker + "create index concurrently i on t (a)",
			wantIndex: makeIndex("i", true, false, false, "", "t"),
			wantErr:   "non-transactional migration must be CREATE INDEX CONCURRENTLY IF NOT EXISTS",
		},
		{
			name:      "admitted build",
			sql:       marker + "create index concurrently if not exists idx_t_a on s.t (a)",
			wantIndex: makeIndex("idx_t_a", true, true, false, "s", "t"),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gotIdx, err := concurrentIndex(tc.sql)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("concurrentIndex = %+v, %v; want nil error", gotIdx, err)
				}
			} else if err == nil || err.Error() != tc.wantErr {
				t.Fatalf("concurrentIndex err = %v, want %q", err, tc.wantErr)
			}
			if gotIdx != tc.wantIndex {
				t.Errorf("concurrentIndex index = %+v, want %+v", gotIdx, tc.wantIndex)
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
			ofIdx, ofErr := concurrentIndexOf(stmts)
			if ofIdx != gotIdx {
				t.Errorf("concurrentIndexOf index = %+v, concurrentIndex = %+v", ofIdx, gotIdx)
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
