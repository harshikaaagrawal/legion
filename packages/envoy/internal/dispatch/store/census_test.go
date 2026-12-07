package store

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	neturl "net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sjawhar/envoy/internal/pgmigrate"
	"github.com/sjawhar/envoy/internal/pgmigrate/pgmigratetest"
	"github.com/sjawhar/envoy/internal/testpg/testdb"
	"github.com/sjawhar/envoy/internal/testwait"
)

var censusBase = fstest.MapFS{
	"migrations/0001_things.up.sql": {Data: []byte("create table things (id integer, kind text)")},
}

// withCheck is censusBase plus a pending 0002 that adds a check over things, declaring census as
// its census when census is not empty.
func withCheck(census string) fstest.MapFS {
	set := fstest.MapFS{}
	for name, file := range censusBase {
		set[name] = file
	}
	set["migrations/0002_things_kind_check.up.sql"] = &fstest.MapFile{Data: []byte("alter table things add constraint things_kind_check check (kind <> 'bad')")}
	if census != "" {
		set["migrations/0002_things_kind_check.census.sql"] = &fstest.MapFile{Data: []byte(census)}
	}
	return set
}

// migratedToOne is a fresh database at version 1 of censusBase, and its URL.
func migratedToOne(t *testing.T) (*Store, string) {
	t.Helper()
	store := openEmptyTestStore(t)
	if err := store.migrate(context.Background(), censusBase); err != nil {
		t.Fatalf("migrate to 0001: %v", err)
	}
	return store, store.Pool.Config().ConnString()
}

func schemaVersion(t *testing.T, store *Store) int {
	t.Helper()
	var version int
	if err := store.Pool.QueryRow(context.Background(), "select coalesce(max(version), 0) from schema_migrations").Scan(&version); err != nil {
		t.Fatalf("read schema_migrations: %v", err)
	}
	return version
}

func countThings(t *testing.T, store *Store) int {
	t.Helper()
	var rows int
	if err := store.Pool.QueryRow(context.Background(), "select count(*) from things").Scan(&rows); err != nil {
		t.Fatalf("count things: %v", err)
	}
	return rows
}

func reportText(report *pgmigrate.Report) string {
	var out strings.Builder
	report.Write(&out)
	return out.String()
}

// refusals is every refusal in the report as it prints them after "REFUSED ": the migration's
// name, a colon, and the reason.
func refusals(report *pgmigrate.Report) []string {
	var out []string
	for _, entry := range report.Pending {
		for _, reason := range entry.Refusals {
			out = append(out, entry.Migration.Name+": "+reason)
		}
	}
	return out
}

// A pending migration whose census counts rows is refused, naming the migration, the count and the
// census file, and the database is left as it was: the version table does not move and the rows
// are still there.
func TestCensusRefusesAPendingMigrationWhoseCensusCountsRowsAndWritesNothing(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, url := migratedToOne(t)
	if _, err := store.Pool.Exec(ctx, "insert into things (id, kind) values (1, 'bad'), (2, 'bad'), (3, 'bad'), (4, 'good')"); err != nil {
		t.Fatal(err)
	}
	report, err := census(ctx, url, withCheck("select count(*) from things where kind = 'bad'"), pgmigrate.CensusOptions{})
	if err != nil {
		t.Fatalf("census: %v", err)
	}
	if !report.Refused() || len(refusals(report)) != 1 {
		t.Fatalf("refusals = %v, want one", refusals(report))
	}
	for _, want := range []string{"0002_things_kind_check.up.sql", "counts 3", "0002_things_kind_check.census.sql"} {
		if !strings.Contains(refusals(report)[0], want) {
			t.Errorf("refusal %q lacks %q", refusals(report)[0], want)
		}
	}
	out := reportText(report)
	if !strings.Contains(out, "census: REFUSED 0002_things_kind_check.up.sql: its census counts 3") || !strings.HasSuffix(strings.TrimSpace(out), "census: REFUSED (1 reason)") {
		t.Errorf("report:\n%s", out)
	}
	if got := schemaVersion(t, store); got != 1 {
		t.Errorf("schema_migrations moved to %d", got)
	}
	if got := countThings(t, store); got != 4 {
		t.Errorf("things has %d rows, want the 4 that were there", got)
	}
}

// Zero violators pass, and the report names the table the migration touches with its count and size.
func TestCensusPassesAtZeroAndNamesTheTouchedTable(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, url := migratedToOne(t)
	if _, err := store.Pool.Exec(ctx, "insert into things (id, kind) values (1, 'good'), (2, 'good')"); err != nil {
		t.Fatal(err)
	}
	report, err := census(ctx, url, withCheck("select count(*) from things where kind = 'bad'"), pgmigrate.CensusOptions{})
	if err != nil {
		t.Fatalf("census: %v", err)
	}
	if report.Refused() {
		t.Fatalf("refused: %v", refusals(report))
	}
	out := reportText(report)
	for _, want := range []string{
		"census: schema version 1 (schema_migrations); pending: 0002_things_kind_check.up.sql",
		"census: 0002_things_kind_check.up.sql touches things: 2 rows, ",
		"census: 0002_things_kind_check.up.sql census (0002_things_kind_check.census.sql): 0",
		"census: ok",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("report lacks %q:\n%s", want, out)
		}
	}
}

// The census runs read-only, and its statement goes through the extended protocol whatever the
// connection string asks for: a write inside a CTE is refused by Postgres (25006, a class the
// report names by SQLSTATE alone), and a census of several statements ending the read-only
// transaction with its own `commit` is refused as more than one statement (42601) even over a
// URL that asks for the simple protocol, under which pgx would otherwise send it as one text and
// Postgres would run every statement. Either way the table is unchanged.
func TestCensusRefusesACensusThatWrites(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for name, tc := range map[string]struct{ census, urlSuffix, wantCode string }{
		"a write in a CTE": {
			census:   "with w as (insert into things (id, kind) values (9, 'x') returning id) select count(*) from w",
			wantCode: "SQLSTATE 25006",
		},
		// Without the pin, under the simple protocol pgx sends this as one Query message: `commit`
		// ends the read-only transaction and the insert lands. With the pin Postgres refuses the
		// text at Parse.
		"several statements over the simple protocol": {
			census:    "select 0; commit; insert into things (id, kind) values (9, 'x'); select 0",
			urlSuffix: "&default_query_exec_mode=simple_protocol",
			wantCode:  "SQLSTATE 42601",
		},
	} {
		t.Run(name, func(t *testing.T) {
			store, url := migratedToOne(t)
			if _, err := store.Pool.Exec(ctx, "insert into things (id, kind) values (1, 'good')"); err != nil {
				t.Fatal(err)
			}
			report, err := census(ctx, url+tc.urlSuffix, withCheck(tc.census), pgmigrate.CensusOptions{})
			if err != nil {
				t.Fatalf("census: %v", err)
			}
			if got := refusals(report); len(got) != 1 || !strings.Contains(got[0], tc.wantCode) || !strings.Contains(got[0], "0002_things_kind_check.census.sql") {
				t.Errorf("refusals = %v, want one naming %s and the census file", got, tc.wantCode)
			}
			if got := countThings(t, store); got != 1 {
				t.Errorf("things has %d rows, want the 1 that was there: the census wrote", got)
			}
			if got := schemaVersion(t, store); got != 1 {
				t.Errorf("schema_migrations moved to %d", got)
			}
		})
	}
}

// The census runs with standard_conforming_strings on whatever the connection sets, because
// pgmigrate.Load finds a census's string literals by that syntax: with it off a backslash escapes
// the quote after it, so a literal could run on where Load read code. Under off, '\\' is one
// backslash and this census answers -1.
func TestCensusReadsItsStringLiteralsWithStandardConformingStrings(t *testing.T) {
	t.Parallel()
	_, url := migratedToOne(t)
	report, err := census(context.Background(), url+"&standard_conforming_strings=off", withCheck(`select length('\\') - 2`), pgmigrate.CensusOptions{})
	if err != nil {
		t.Fatalf("census: %v", err)
	}
	if got := refusals(report); len(got) != 0 {
		t.Errorf("refusals = %v, want none: the census read '\\\\' as one backslash", got)
	}
}

// The census also runs with backslash_quote safe_encoding and client_encoding UTF8 whatever the
// connection sets, the other two settings under which Postgres reads a text as pgmigrate.Load
// reads it. With backslash_quote off, Postgres refuses the \' inside the census's E'…' literal
// (SQLSTATE 22P06), which Load reads as an escaped quote. In SJIS, the second byte of Á (C3 81 in
// UTF-8) and the backslash after it are one character, so the backslash escapes nothing, the two
// quotes after it are one quote inside the literal, and the literal never ends. Read as Load reads
// them, each census answers 0.
func TestCensusReadsItsTextWithBackslashQuoteSafeEncodingAndClientEncodingUTF8(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct{ urlSuffix, census string }{
		"backslash_quote off":  {"&backslash_quote=off", `select length(E'a\'') - 2`},
		"client_encoding SJIS": {"&client_encoding=SJIS", `select length(E'Á\'') - 2`},
	} {
		t.Run(name, func(t *testing.T) {
			_, url := migratedToOne(t)
			report, err := census(context.Background(), url+tc.urlSuffix, withCheck(tc.census), pgmigrate.CensusOptions{})
			if err != nil {
				t.Fatalf("census: %v", err)
			}
			if got := refusals(report); len(got) != 0 {
				t.Errorf("refusals = %v, want none: the census was read otherwise than pgmigrate.Load read it", got)
			}
		})
	}
}

// The census reads every pending migration with standard_conforming_strings on, and the runner
// applies each one on a connection of its pool, which keeps a session setting from the migration
// before (inMigrationLockTx gives the connection back with its settings as they are). After a
// pending set standard_conforming_strings = off, a backslash escapes the quote after it in a later
// migration's plain literal, so a text the census reads as one alter table with a constant default
// the server reads as that alter table and an update of every row. Two rules keep the census from
// exempting a migration that the runner then applies as a statement the census never read, and the
// test holds both. The census refuses 0003 on size, because a session SET of any setting but
// lock_timeout and statement_timeout turns off the catalog reads of every later migration, and
// without them 0003's added column is judged on size. And the runner applies 0003 as the census
// read it and updates no row, because it sets standard_conforming_strings on for each migration
// (textSettings). Each half fails on its own when its rule is undone. The control shows that the
// census exempts 0003 when no pending migration sets the strings off, so the refusal of the pair is
// the setting's doing. The runner's pool holds one connection, so 0003 runs on the connection 0002
// set.
func TestCensusExemptsNoMigrationTheRunnerReadsAsOtherStatements(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, url := migratedToOne(t)
	if _, err := store.Pool.Exec(ctx, "insert into things (id, kind) values (1, 'good'), (2, 'good'), (3, 'good')"); err != nil {
		t.Fatal(err)
	}
	note := &fstest.MapFile{Data: []byte(`alter table things add column note text default 'a\'';update things set id = -id;--'`)}
	noteOf := func(set fstest.MapFS) pgmigrate.MigrationCensus {
		t.Helper()
		report, err := census(ctx, url, set, pgmigrate.CensusOptions{TableLimit: 1})
		if err != nil {
			t.Fatalf("census: %v", err)
		}
		for _, entry := range report.Pending {
			if entry.Migration.Name == "0003_things_note.up.sql" {
				return entry
			}
		}
		t.Fatalf("the census has no entry for 0003_things_note.up.sql:\n%s", reportText(report))
		return pgmigrate.MigrationCensus{}
	}
	control := fstest.MapFS{"migrations/0003_things_note.up.sql": note}
	for name, file := range censusBase {
		control[name] = file
	}
	if entry := noteOf(control); entry.TableSizeExemption == "" || len(entry.Refusals) > 0 {
		t.Fatalf("control: 0003 alone is not exempt (exemption %q, refusals %v), so the pair proves nothing", entry.TableSizeExemption, entry.Refusals)
	}
	set := fstest.MapFS{"migrations/0002_strings_off.up.sql": {Data: []byte("set standard_conforming_strings = off")}}
	for name, file := range control {
		set[name] = file
	}
	entry := noteOf(set)
	if entry.TableSizeExemption != "" || !slices.ContainsFunc(entry.Refusals, func(refusal string) bool {
		return strings.Contains(refusal, "things is ") && strings.Contains(refusal, "above the 1 bytes a table a migration touches may be")
	}) {
		t.Errorf("after 0002 set standard_conforming_strings off for the session, the census answered 0003 with exemption %q and refusals %v; want no exemption and a refusal on the size of things", entry.TableSizeExemption, entry.Refusals)
	}
	config, err := PoolConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	config.MaxConns = 1
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		testwait.Returns(t, "every connection of the runner's one-connection pool to come back, so the pool closes", pool.Close)
	})
	runner := &Store{Pool: NewPool(pool)}
	if err := runner.migrate(ctx, set); err != nil {
		t.Fatalf("migrate the set the census exempted: %v", err)
	}
	var updated int
	if err := store.Pool.QueryRow(ctx, "select count(*) from things where id < 0").Scan(&updated); err != nil {
		t.Fatal(err)
	}
	if updated != 0 {
		t.Errorf("the runner updated %d rows of things: it read 0003 with standard_conforming_strings off, as an update the census never read", updated)
	}
}

// storedCodeFixture is what TestCensusAndTheRunnerResolveNamesAlikeAfterStoredCodeChangesTheSession
// adds to a database at version 1 of censusBase: the enum mood in public, the schema sp_1792 with
// a domain of the same name, mood, which has a check, and four tables whose stored code calls
// set_config to put sp_1792 first in the session's search_path. That code is the column default
// of sp_default, the check constraint of sp_check, the check of the domain sp_domain that
// sp_domained's column has, and the default of the domain sp_domdef that sp_domdefed's column
// has. sp_default holds a row whose value is given, so that its default does not run, for the row
// that sets that value to its default.
const storedCodeFixture = `
create type mood as enum ('calm', 'busy');
create schema sp_1792;
create domain sp_1792.mood as text check (value <> 'x');
create table sp_default (id int, sp text default set_config('search_path', 'sp_1792, public', false));
insert into sp_default (id, sp) values (0, 'given');
create table sp_check (id int, constraint sp_check_sets check (set_config('search_path', 'sp_1792, public', false) is not null));
create domain sp_domain as int check (set_config('search_path', 'sp_1792, public', false) is not null);
create table sp_domained (v sp_domain);
create domain sp_domdef as text default set_config('search_path', 'sp_1792, public', false);
create table sp_domdefed (id int, sp sp_domdef);
`

// Stored code that a migration runs can change the session that the runner applies the next
// migration on: a column default, a check constraint, or a domain's check or default that calls
// set_config(…, false). The census does not read that code, and the runner applies each migration
// on a connection of its pool. Each row is a pending 0002 that runs such code and a pending 0003
// that adds to things a column of type mood with a constant default. The census judges 0003 by the
// enum public.mood and exempts it as alter table. In five rows the code puts sp_1792 first in the
// search_path, and sp_1792 holds a domain mood with a check. In the sixth, a column default sets
// session_authorization to a role whose name is the name of a schema that holds such a domain, so
// "$user" in the search_path names that schema. Two resets of the runner each keep 0003 resolving
// mood as the census did, so that the column has the type public.mood and Postgres does not
// rewrite things: the reset of the connection's session after each migration
// (pgmigrate.ResetSession), and the values that RESET gives session_authorization, role and
// search_path at the start of each migration (resetSettings in internal/pgmigrate). This row
// passes while either reset holds, and fails only without both: then mood names the domain, and
// Postgres rewrites things under ACCESS EXCLUSIVE for a migration that the census exempted.
// TestExecResolvesNamesUnderTheValuesResetGives (internal/pgmigrate) checks the start-of-migration
// reset alone, and TestMigrateResetsSessionSettingsAMigrationLeftOnThePooledConnection checks the
// session reset alone. The runner's pool holds one connection, so 0003 runs on the connection that
// 0002 changed. The control applies 0002 alone to a second database of the same fixture, on a pool
// of one connection too. Its 0002 captures the setting the code changes into a table of its own,
// inside the migration's transaction after the write: so each row shows that the code changes the
// session. The capture reads the table, not the session through the pool, because the runner's
// reset clears the session before the connection goes back to the pool.
func TestCensusAndTheRunnerResolveNamesAlikeAfterStoredCodeChangesTheSession(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	// sessionUser is the role that the sixth row's default gives session_authorization. It is a
	// superuser, so that without the reset the runner goes on as that role and the column shows
	// the failure, not a refused privilege. Its name is random, since a role spans the cluster that
	// every test shares.
	sessionUser := "sa_" + randomDatabaseSuffix(t)
	const searchPathRead, searchPathChanged = "current_setting('search_path')", "sp_1792, public"
	for _, row := range []struct {
		name string
		// role, where it is not "", is a role the row creates before its databases and drops after.
		role string
		// fixture is SQL of the row's own that each database takes after storedCodeFixture.
		fixture string
		// write is 0002, which runs the stored code.
		write string
		// read is the scalar expression that reads the setting the stored code changes, and changed
		// is its value after 0002. The control captures read inside its own 0002, after the write.
		read, changed string
	}{
		{name: "an insert that runs a column default", write: "insert into sp_default (id) values (1)", read: searchPathRead, changed: searchPathChanged},
		{name: "an update that sets a column to its default", write: "update sp_default set sp = default", read: searchPathRead, changed: searchPathChanged},
		{name: "an insert that runs a check constraint", write: "insert into sp_check values (1)", read: searchPathRead, changed: searchPathChanged},
		{name: "an insert that runs a domain check", write: "insert into sp_domained values (1)", read: searchPathRead, changed: searchPathChanged},
		{name: "an insert that runs a domain default", write: "insert into sp_domdefed (id) values (1)", read: searchPathRead, changed: searchPathChanged},
		{
			name: "an insert that runs a column default that sets session_authorization",
			role: sessionUser,
			fixture: "create schema " + sessionUser + "; create domain " + sessionUser + ".mood as text check (value <> 'x'); " +
				"create table sp_session (id int, sp text default set_config('session_authorization', '" + sessionUser + "', false));",
			write: "insert into sp_session (id) values (1)", read: "session_user::text", changed: sessionUser,
		},
	} {
		t.Run(row.name, func(t *testing.T) {
			database := func() (*Store, string) {
				t.Helper()
				store, url := migratedToOne(t)
				if _, err := store.Pool.Exec(ctx, "insert into things (id, kind) values (1, 'good'), (2, 'good'), (3, 'good');"+storedCodeFixture+row.fixture); err != nil {
					t.Fatalf("load the fixture: %v", err)
				}
				return store, url
			}
			// runner is a store on a pool of one connection to url.
			runner := func(url string) *Store {
				t.Helper()
				config, err := PoolConfig(url)
				if err != nil {
					t.Fatal(err)
				}
				config.MaxConns = 1
				pool, err := pgxpool.NewWithConfig(ctx, config)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					testwait.Returns(t, "every connection of the runner's one-connection pool to come back, so the pool closes", pool.Close)
				})
				return &Store{Pool: NewPool(pool)}
			}
			store, url := database()
			if row.role != "" {
				if _, err := store.Pool.Exec(ctx, "create role "+row.role+" nologin superuser"); err != nil {
					t.Fatal(err)
				}
				// Registered before any runner connects, so every runner's pool closes first.
				t.Cleanup(func() {
					if _, err := store.Pool.Exec(context.Background(), "drop role "+row.role); err != nil {
						t.Errorf("drop role %s: %v", row.role, err)
					}
				})
			}
			base := censusBase["migrations/0001_things.up.sql"]
			write := &fstest.MapFile{Data: []byte(row.write)}
			set := fstest.MapFS{
				"migrations/0001_things.up.sql":      base,
				"migrations/0002_stored_code.up.sql": write,
				"migrations/0003_things_mood.up.sql": {Data: []byte("alter table things add column c mood default 'calm'")},
			}
			report, err := census(ctx, url, set, pgmigrate.CensusOptions{TableLimit: 1})
			if err != nil {
				t.Fatalf("census: %v", err)
			}
			i := slices.IndexFunc(report.Pending, func(entry pgmigrate.MigrationCensus) bool {
				return entry.Migration.Name == "0003_things_mood.up.sql"
			})
			if i < 0 {
				t.Fatalf("the census has no entry for 0003_things_mood.up.sql:\n%s", reportText(report))
			}
			if entry := report.Pending[i]; entry.TableSizeExemption != "alter table" || len(entry.Refusals) > 0 || !slices.ContainsFunc(entry.Tables, func(table pgmigrate.TableCensus) bool {
				return table.Name == "things" && table.Bytes > 1
			}) {
				t.Fatalf("the census answered 0003 with exemption %q, refusals %v and tables %+v; want it exempt as alter table, with no refusal, on things above the 1-byte limit", entry.TableSizeExemption, entry.Refusals, entry.Tables)
			}
			relfilenode := func() uint32 {
				t.Helper()
				var node uint32
				if err := store.Pool.QueryRow(ctx, "select relfilenode from pg_class where oid = 'public.things'::regclass").Scan(&node); err != nil {
					t.Fatalf("read the relfilenode of things: %v", err)
				}
				return node
			}
			before := relfilenode()

			if err := runner(url).migrate(ctx, set); err != nil {
				t.Fatalf("migrate the set the census exempted: %v", err)
			}
			if version := schemaVersion(t, store); version != 3 {
				t.Fatalf("schema version %d after the runner, want 3", version)
			}
			var columnType string
			if err := store.Pool.QueryRow(ctx, `select format('%I.%I', n.nspname, t.typname) from pg_attribute a
				join pg_type t on t.oid = a.atttypid join pg_namespace n on n.oid = t.typnamespace
				where a.attrelid = 'public.things'::regclass and a.attname = 'c'`).Scan(&columnType); err != nil {
				t.Fatalf("read the type of things.c: %v", err)
			}
			if columnType != "public.mood" {
				t.Errorf("things.c has the type %s, want public.mood, the type the census read", columnType)
			}
			if after := relfilenode(); after != before {
				t.Errorf("the relfilenode of things went from %d to %d: Postgres rewrote the table for a migration the census exempted", before, after)
			}

			// The control applies 0002 alone to a second database of the same fixture, on a pool of
			// one connection too. It cannot read the setting through the pool after migrate: the reset
			// the runner adds clears the connection's session before it goes back to the pool. So the
			// control's own 0002 captures the setting after the write, inside the transaction where
			// the stored code has already run, into a table of an explicit schema, and the control
			// reads that table after migrate. It still fails when the stored code changes nothing: the
			// capture would then read the pinned reset value, not changed.
			_, controlURL := database()
			control := runner(controlURL)
			controlWrite := &fstest.MapFile{Data: []byte(
				"create table public.sp_capture (value text); " + row.write +
					"; insert into public.sp_capture (value) select " + row.read)}
			if err := control.migrate(ctx, fstest.MapFS{"migrations/0001_things.up.sql": base, "migrations/0002_stored_code.up.sql": controlWrite}); err != nil {
				t.Fatalf("control: migrate 0002 alone: %v", err)
			}
			var value string
			if err := control.Pool.QueryRow(ctx, "select value from public.sp_capture").Scan(&value); err != nil {
				t.Fatalf("control: read the captured setting: %v", err)
			}
			if value != row.changed {
				t.Errorf("control: 0002 captured %q, want %q: the stored code did not change the session, so the row proves nothing", value, row.changed)
			}
		})
	}
}

// A failed census never prints a row's value. A data exception's message quotes the value that
// failed to cast (`invalid input syntax for type integer: "<value>"`), and Dispatch's tables hold
// plain-text secrets, so the report names the census file and the SQLSTATE and nothing of the
// message.
func TestCensusNeverPrintsRowContentWhenACensusFails(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, url := migratedToOne(t)
	const sentinel = "ghp_SENTINEL_NEVER_PRINTED_7f3a"
	if _, err := store.Pool.Exec(ctx, "insert into things (id, kind) values (1, $1)", sentinel); err != nil {
		t.Fatal(err)
	}
	report, err := census(ctx, url, withCheck("select (select kind from things limit 1)::int"), pgmigrate.CensusOptions{})
	if err != nil {
		t.Fatalf("census: %v", err)
	}
	out := reportText(report)
	if got := refusals(report); len(got) != 1 || !strings.Contains(got[0], "SQLSTATE 22P02") || !strings.Contains(got[0], "0002_things_kind_check.census.sql") {
		t.Errorf("refusals = %v, want one naming SQLSTATE 22P02 and the census file", got)
	}
	if strings.Contains(out, sentinel) || strings.Contains(out, "SENTINEL") {
		t.Fatalf("the report printed a row's value:\n%s", out)
	}
}

// A census that names a column the database lacks refuses, and since that error points into the
// census's own text (its position), the report prints Postgres's message, which names the column.
func TestCensusRefusesACensusNamingAMissingColumn(t *testing.T) {
	t.Parallel()
	_, url := migratedToOne(t)
	report, err := census(context.Background(), url, withCheck("select count(*) from things where colour = 'bad'"), pgmigrate.CensusOptions{})
	if err != nil {
		t.Fatalf("census: %v", err)
	}
	if got := refusals(report); len(got) != 1 || !strings.Contains(got[0], `SQLSTATE 42703: column "colour" does not exist`) {
		t.Errorf("refusals = %v, want one naming 42703 and the column, whose message points into the census", got)
	}
}

// A census that answers anything but one integer in one row is a defect and refuses.
func TestCensusRefusesAMalformedCensus(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct{ census, want string }{
		"two columns": {"select 1, 2", "answered 2 columns"},
		// A bare select answers one row of no columns; reading its first value would panic.
		"no column": {"select", "answered 0 columns"},
		"no row":    {"select 0 where false", "answered no row"},
		"text":      {"select 'x'", "answered a string, not an integer"},
		"null":      {"select null::integer", "answered NULL, not an integer"},
		"two rows":  {"select 0 union all select 0", "more than one row"},
		// Class 42 is the one class whose message is printed: it quotes the census's own text.
		"syntax": {"select count(*) frm things", `SQLSTATE 42601: syntax error at or near "things"`},
	} {
		t.Run(name, func(t *testing.T) {
			_, url := migratedToOne(t)
			report, err := census(context.Background(), url, withCheck(tc.census), pgmigrate.CensusOptions{})
			if err != nil {
				t.Fatalf("census: %v", err)
			}
			if got := refusals(report); len(got) != 1 || !strings.Contains(got[0], "0002_things_kind_check.census.sql") || !strings.Contains(got[0], tc.want) {
				t.Errorf("refusals = %v, want one naming the census file and %q", got, tc.want)
			}
		})
	}
}

// A census naming a table or column the database does not have refuses even behind an earlier
// pending migration that may be what creates it: the census cannot tell that from a typo without
// applying that migration, which takes the very locks it measures. Here the database is at 0001,
// 0002 creates others and 0003's census names it; the refusal says such a release cannot pass.
func TestCensusRefusesACensusNamingWhatOnlyAnEarlierPendingMigrationCreates(t *testing.T) {
	t.Parallel()
	_, url := migratedToOne(t)
	set := fstest.MapFS{
		"migrations/0001_things.up.sql":              censusBase["migrations/0001_things.up.sql"],
		"migrations/0002_others.up.sql":              {Data: []byte("create table others (id integer)")},
		"migrations/0003_others_id_check.up.sql":     {Data: []byte("alter table others add constraint others_id_check check (id > 0)")},
		"migrations/0003_others_id_check.census.sql": {Data: []byte("select count(*) from others where id <= 0")},
	}
	report, err := census(context.Background(), url, set, pgmigrate.CensusOptions{})
	if err != nil {
		t.Fatalf("census: %v", err)
	}
	if got := refusals(report); len(got) != 1 || !strings.Contains(got[0], "0003_others_id_check.up.sql") || !strings.Contains(got[0], "SQLSTATE 42P01") || !strings.Contains(got[0], "a release carrying that migration without this one deploys first") {
		t.Errorf("refusals = %v, want one for 0003 naming 42P01 and the release that must deploy first", got)
	}
	out := reportText(report)
	if report.SchemaVersion != 1 || len(report.Pending) != 2 || !strings.Contains(out, "touches others: not in the database yet") {
		t.Errorf("report:\n%s", out)
	}
}

// A fresh database, one that records no version and holds no table, has no row a migration could
// refuse and no session holding a lock on one, so the census passes it with one line: a new
// stack's first deploy takes the census like every later one.
func TestCensusPassesAFreshDatabase(t *testing.T) {
	t.Parallel()
	store := openEmptyTestStore(t)
	report, err := census(context.Background(), store.Pool.Config().ConnString(), migrationFiles, pgmigrate.CensusOptions{})
	if err != nil {
		t.Fatalf("census: %v", err)
	}
	if out := reportText(report); report.Refused() || out != "census: fresh database, nothing to check\ncensus: ok\n" {
		t.Errorf("refusals = %v, report:\n%s", refusals(report), out)
	}
}

// A database that records no version but holds tables is not fresh: the runner would apply every
// migration from the first over what it holds. The census refuses it on the first migration,
// naming the table, even where every census answers 0.
func TestCensusRefusesADatabaseHoldingTablesButRecordingNoVersion(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := openEmptyTestStore(t)
	if _, err := store.Pool.Exec(ctx, "create table things (id integer, kind text)"); err != nil {
		t.Fatal(err)
	}
	report, err := census(ctx, store.Pool.Config().ConnString(), withCheck("select count(*) from things where kind = 'bad'"), pgmigrate.CensusOptions{})
	if err != nil {
		t.Fatalf("census: %v", err)
	}
	if got := refusals(report); len(got) != 1 || !strings.HasPrefix(got[0], "0001_things.up.sql: ") || !strings.Contains(got[0], "schema_migrations records no version") || !strings.Contains(got[0], "things") {
		t.Errorf("refusals = %v, want one on 0001 naming schema_migrations and things", got)
	}
}

// A connection whose search_path names no schema that exists has a null current_schema(): it finds
// neither schema_migrations nor any table, so a database at 1 holding a row 0002's check refuses
// would read as fresh, and the runner cannot create anything on it either. The census cannot be
// taken there, and says why.
func TestCensusCannotBeTakenWhereTheSearchPathNamesNoSchema(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, url := migratedToOne(t)
	if _, err := store.Pool.Exec(ctx, "insert into things (id, kind) values (1, 'bad')"); err != nil {
		t.Fatal(err)
	}
	report, err := census(ctx, url+"&search_path=nosuch", withCheck("select count(*) from things where kind = 'bad'"), pgmigrate.CensusOptions{})
	if err == nil {
		t.Fatalf("census took a database whose search_path names no schema:\n%s", reportText(report))
	}
	if !strings.Contains(err.Error(), "search_path names no schema that exists") {
		t.Errorf("census error = %v, want it to say the search_path names no schema", err)
	}
}

// The same holds for a typo behind an earlier pending migration: 0002 adds a column, and 0003's
// census misspells the one it means. A census that let it pass would let 0003 fail at boot on the
// very row it exists to count.
func TestCensusRefusesAMissingColumnBehindAnEarlierPendingMigration(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, url := migratedToOne(t)
	if _, err := store.Pool.Exec(ctx, "insert into things (id, kind) values (1, 'bad')"); err != nil {
		t.Fatal(err)
	}
	set := fstest.MapFS{
		"migrations/0001_things.up.sql":                censusBase["migrations/0001_things.up.sql"],
		"migrations/0002_things_note.up.sql":           {Data: []byte("alter table things add column note text")},
		"migrations/0003_things_kind_check.up.sql":     {Data: []byte("alter table things add constraint things_kind_check check (kind <> 'bad')")},
		"migrations/0003_things_kind_check.census.sql": {Data: []byte("select count(*) from things where knd = 'bad'")},
	}
	report, err := census(ctx, url, set, pgmigrate.CensusOptions{})
	if err != nil {
		t.Fatalf("census: %v", err)
	}
	if got := refusals(report); len(got) != 1 || !strings.Contains(got[0], "0003_things_kind_check.up.sql") || !strings.Contains(got[0], "SQLSTATE 42703") {
		t.Errorf("refusals = %v, want one for 0003 naming 42703", got)
	}
}

// Pending is the runner's own rule: every version schema_migrations does not record, not every
// version above the highest it does. A database that recorded 3 out of order (by hand, or one that
// ran a branch) still applies 0002 at boot, so the census takes 0002's census too.
func TestCensusTakesEveryVersionTheRunnerHasNotRecordedAsPending(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, url := migratedToOne(t)
	if _, err := store.Pool.Exec(ctx, "create table others (id integer)"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Pool.Exec(ctx, "insert into schema_migrations (version) values (3)"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Pool.Exec(ctx, "insert into things (id, kind) values (1, 'bad')"); err != nil {
		t.Fatal(err)
	}
	set := withCheck("select count(*) from things where kind = 'bad'")
	set["migrations/0003_others.up.sql"] = &fstest.MapFile{Data: []byte("create table others (id integer)")}
	report, err := census(ctx, url, set, pgmigrate.CensusOptions{})
	if err != nil {
		t.Fatalf("census: %v", err)
	}
	out := reportText(report)
	if len(report.Pending) != 1 || report.Pending[0].Migration.Name != "0002_things_kind_check.up.sql" || !strings.Contains(out, "pending: 0002_things_kind_check.up.sql\n") {
		t.Errorf("pending is not exactly the unrecorded 0002:\n%s", out)
	}
	if got := refusals(report); len(got) != 1 || !strings.Contains(got[0], "counts 1") {
		t.Errorf("refusals = %v, want 0002's count", got)
	}
}

// A census that casts a row's text to a reg* type fails in the type's input function, which
// quotes the value it was given under a class-42 SQLSTATE. The census prints Postgres's message
// only for an error that points into the census's own text (a position), never this one. The name
// regclass misses is a row's, not one a migration creates, so the refusal gives no advice about an
// earlier pending migration.
func TestCensusNeverPrintsARowValueAnInputFunctionQuotes(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct{ census, code string }{
		"regclass": {"select count(*) from things where kind::regclass is not null", "SQLSTATE 42P01"},
		"regtype":  {"select count(*) from things where kind::regtype is not null", "SQLSTATE 42704"},
		"regproc":  {"select count(*) from things where kind::regproc is not null", "SQLSTATE 42883"},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			store, url := migratedToOne(t)
			if _, err := store.Pool.Exec(ctx, "insert into things (id, kind) values (1, 'ghp_SENTINEL_ROW_VALUE')"); err != nil {
				t.Fatal(err)
			}
			report, err := census(ctx, url, withCheck(tc.census), pgmigrate.CensusOptions{})
			if err != nil {
				t.Fatalf("census: %v", err)
			}
			out := reportText(report)
			if strings.Contains(strings.ToLower(out), "sentinel") {
				t.Fatalf("the report printed a row's value:\n%s", out)
			}
			if got := refusals(report); len(got) != 1 || !strings.Contains(got[0], tc.code) || strings.Contains(got[0], "pending migration") {
				t.Errorf("refusals = %v, want one naming %s and no pending migration", got, tc.code)
			}
		})
	}
}

// A lock holder of another role whose transaction's age Postgres hides from the census's role
// (no pg_read_all_stats) refuses: the census cannot rule out the long transaction it exists to
// catch, and it lists the holder with the long transactions, which it cannot rule it out of either.
// Granting that role pg_read_all_stats lets it read the age, and a young holder passes and is not
// listed. Only a login that holds pg_read_all_stats with ADMIN, as a superuser does, can make that
// grant: the server is asked by making it in a transaction that is rolled back, and a login that
// cannot skips the test, except on GitHub Actions, where it fails (testdb.SkipOutsideCI).
func TestCensusRefusesALockHolderWhoseAgeItCannotSee(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, base := migratedToOne(t)
	suffix := randomDatabaseSuffix(t)
	censusRole, otherRole := "census_"+suffix, "other_"+suffix
	for _, role := range []string{censusRole, otherRole} {
		if _, err := store.Pool.Exec(ctx, "create role "+role+" login password 'census-test'"); err != nil {
			t.Fatal(err)
		}
		// The role spans the cluster: its cleanup drops the test database first, which takes
		// the role's grants there with it, and then the role (dropRoleAfterTestDatabase).
		t.Cleanup(func() { dropRoleAfterTestDatabase(t, store, role) })
		// `drop owned by` needs the privileges of the role, which a login that is no superuser
		// does not have of a role it creates (Postgres 16 and later give such a creator ADMIN
		// alone): it grants the role to itself with INHERIT, so the cleanup can drop the role's
		// grants before the role when the test database's drop fails and leaves them standing.
		if _, err := store.Pool.Exec(ctx, "grant "+role+" to current_user with inherit true"); err != nil {
			t.Fatal(err)
		}
		if _, err := store.Pool.Exec(ctx, "grant select on all tables in schema public to "+role); err != nil {
			t.Fatal(err)
		}
	}
	// The grant the second census needs, made now in a transaction that is rolled back, so a
	// login that cannot make it is told so before anything is read.
	probe, err := store.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, err = probe.Exec(ctx, "grant pg_read_all_stats to "+censusRole)
	if rollbackErr := probe.Rollback(ctx); rollbackErr != nil {
		t.Fatalf("roll back the grant of pg_read_all_stats the server was asked about: %v", rollbackErr)
	}
	var pgErr *pgconn.PgError
	switch {
	case errors.As(err, &pgErr) && pgErr.Code == "42501":
		testdb.SkipOutsideCI(t, "the test server's login cannot grant pg_read_all_stats, which the census's role needs to read the age of another role's transaction (the login must be a superuser or hold pg_read_all_stats with ADMIN): %v", err)
	case err != nil:
		t.Fatalf("grant pg_read_all_stats to the census's role, in a transaction rolled back: %v", err)
	}
	holderConfig := store.Pool.Config().ConnConfig.Copy()
	holderConfig.User, holderConfig.Password = otherRole, "census-test"
	holder, err := pgx.ConnectConfig(ctx, holderConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { holder.Close(context.Background()) })
	held, err := holder.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { held.Rollback(context.Background()) })
	if _, err := held.Exec(ctx, "lock table things in access share mode"); err != nil {
		t.Fatal(err)
	}
	asCensus, err := neturl.Parse(base)
	if err != nil {
		// url.Parse's error, and the error it wraps, can quote the URL's password, so none of it is printed.
		t.Fatal("the test database URL does not parse")
	}
	asCensus.User = neturl.UserPassword(censusRole, "census-test")
	holderPID := holder.PgConn().PID()
	pid := "pid " + strconv.FormatUint(uint64(holderPID), 10)
	isHolder := func(s pgmigrate.Session) bool { return s.PID == holderPID }
	report, err := census(ctx, asCensus.String(), withCheck("select 0"), pgmigrate.CensusOptions{})
	if err != nil {
		t.Fatalf("census: %v", err)
	}
	if got := refusals(report); len(got) != 1 || !strings.Contains(got[0], pid) || !strings.Contains(got[0], "which is not the session's role") || !strings.Contains(got[0], "granting the census's role pg_read_all_stats lets the census read the age") {
		t.Errorf("refusals = %v, want one naming %s, that it runs as another role, and pg_read_all_stats", got, pid)
	}
	// The diagnosis rides on the refusal, and shows what Postgres hides from the census's role as
	// not visible; the holder's lock, from pg_locks, every role may read.
	if got := refusals(report); len(got) != 1 || !strings.Contains(got[0], "diagnosis of "+pid+", read when refused: state not visible, xact_start not visible, backend_xid none, wait_event not visible") || !strings.Contains(got[0], "relation things AccessShareLock granted") {
		t.Errorf("refusals = %v, want the holder's diagnosis with its hidden fields and its lock on things", got)
	}
	if !slices.ContainsFunc(report.LongTransactions, isHolder) {
		t.Errorf("long transactions = %v, want the holder whose age the census cannot see:\n%s", report.LongTransactions, reportText(report))
	}
	if _, err := store.Pool.Exec(ctx, "grant pg_read_all_stats to "+censusRole); err != nil {
		t.Fatal(err)
	}
	report, err = census(ctx, asCensus.String(), withCheck("select 0"), pgmigrate.CensusOptions{})
	if err != nil {
		t.Fatalf("census: %v", err)
	}
	if report.Refused() {
		t.Errorf("a young holder refused once the census could read its age: %v", refusals(report))
	}
	if slices.ContainsFunc(report.LongTransactions, isHolder) {
		t.Errorf("a young holder listed with the long transactions once the census could read its age: %v", report.LongTransactions)
	}
}

// A WAL sender holding a lock on a touched table in a transaction refuses, whatever the
// transaction's age, though it is of the census's own role and its state is visible: Postgres
// never records a WAL sender's transaction start, to any role, and a replication=database
// connection runs SQL, so the census cannot rule out the long transaction it exists to catch. So
// the census is taken at once, with no wait for the sender's transaction to pass the 1 s bound,
// whose passing the census cannot see. It is listed with the long transactions, and nothing names
// it as in no transaction. A replication=database connection needs a role with REPLICATION and a
// server with max_wal_senders above 0 (the default is 10), not wal_level=logical, which only
// logical decoding needs.
func TestCensusRefusesAWALSenderHoldingALockInATransaction(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, url := migratedToOne(t)
	config := store.Pool.Config().ConnConfig.Config.Copy()
	if config.RuntimeParams == nil {
		config.RuntimeParams = map[string]string{}
	}
	config.RuntimeParams["replication"] = "database"
	sender, err := pgconn.ConnectConfig(ctx, config)
	if err != nil {
		t.Fatalf("open a replication=database connection: %v", err)
	}
	t.Cleanup(func() { sender.Close(context.Background()) })
	// A WAL sender takes only the simple query protocol.
	if _, err := sender.Exec(ctx, "begin; lock table things in access share mode").ReadAll(); err != nil {
		t.Fatal(err)
	}
	senderPID := sender.PID()
	var backendType, state string
	var noStart bool
	if err := store.Pool.QueryRow(ctx, "select backend_type, state, xact_start is null from pg_stat_activity where pid = $1", senderPID).Scan(&backendType, &state, &noStart); err != nil {
		t.Fatal(err)
	}
	if backendType != "walsender" || state != "idle in transaction" || !noStart {
		t.Fatalf("the holder reads as backend_type %q, state %q, xact_start null %v; want a walsender idle in transaction with no xact_start", backendType, state, noStart)
	}
	// No wait for the sender's transaction to grow old: the census reads no age for it to judge.
	report, err := census(ctx, url, withCheck("select 0"), pgmigrate.CensusOptions{LongTransaction: time.Second})
	if err != nil {
		t.Fatalf("census: %v", err)
	}
	pid := "pid " + strconv.FormatUint(uint64(senderPID), 10)
	got := refusals(report)
	if len(got) != 1 || !strings.Contains(got[0], pid) || !strings.Contains(got[0], "Postgres records no transaction start for it though its state is idle in transaction (it records none for a WAL sender, to any role), so the census cannot rule out a transaction older than 1s") {
		t.Errorf("refusals = %v, want one naming %s as a holder whose transaction start Postgres records none of:\n%s", got, pid, reportText(report))
	}
	if len(got) == 1 && !strings.Contains(got[0], "diagnosis of "+pid+", read when refused: state idle in transaction, xact_start none") {
		t.Errorf("refusal lacks the WAL sender's diagnosis:\n%s", got[0])
	}
	if !slices.ContainsFunc(report.LongTransactions, func(s pgmigrate.Session) bool { return s.PID == senderPID }) {
		t.Errorf("long transactions = %v, want the WAL sender whose age the census cannot see:\n%s", report.LongTransactions, reportText(report))
	}
	if out := reportText(report); strings.Contains(out, "idle in transaction, in no transaction when read") {
		t.Errorf("the report names the WAL sender as in no transaction:\n%s", out)
	}
}

// A touched table above the limit refuses on its size and is not counted; the limit is injected so
// the test needs no gigabyte.
func TestCensusRefusesATouchedTableAboveTheLimit(t *testing.T) {
	t.Parallel()
	_, url := migratedToOne(t)
	report, err := census(context.Background(), url, withCheck("select 0"), pgmigrate.CensusOptions{TableLimit: 1})
	if err != nil {
		t.Fatalf("census: %v", err)
	}
	if got := refusals(report); len(got) != 1 || !strings.Contains(got[0], "things is ") || !strings.Contains(got[0], "above the 1 bytes") {
		t.Errorf("refusals = %v", got)
	}
	if out := reportText(report); !strings.Contains(out, ", above the 1 bytes limit, so its rows were not counted;") {
		t.Errorf("report:\n%s", out)
	}
}

// A migration whose every statement only changes the catalog is exempt from the table limit, and
// its table's size is still reported: the shipped 0122 (a function and a trigger on
// artifact_versions) passes over a database at 0121 with the limit at one byte, and the report
// prints artifact_versions above that limit with why the migration is exempt.
func TestCensusExemptsAMigrationOfOnlyCatalogStatementsFromTheTableLimit(t *testing.T) {
	t.Parallel()
	store := openMigratedTestStore(t, 121)
	report, err := census(context.Background(), store.Pool.Config().ConnString(), migrationsThrough(t, 122), pgmigrate.CensusOptions{TableLimit: 1})
	if err != nil {
		t.Fatalf("census: %v", err)
	}
	if report.Refused() {
		t.Errorf("0122 refused: %v", refusals(report))
	}
	if len(report.Pending) != 1 || report.Pending[0].TableSizeExemption != "create function and create trigger" {
		t.Errorf("pending = %+v, want 0122 alone, exempt as a function and a trigger", report.Pending)
	}
	if out := reportText(report); !strings.Contains(out, "touches artifact_versions: ") ||
		!strings.Contains(out, ", above the 1 bytes limit, from which the migration is exempt because its statements are only create function and create trigger, which change only the catalog or the transaction's own settings, or take a lock, and read no existing row, so its rows were not counted;") {
		t.Errorf("report:\n%s", out)
	}
}

// The shipped 20261103085452 adds four nullable columns with no default to artifact_versions, of
// types bigint, text, text and integer. PostgreSQL records each of them in the catalog alone and
// reads no stored row, so the migration is catalog-only. Until the census read an added column's
// type from the catalog, it admitted an added column only when its type was text, so it judged
// this migration on the size of artifact_versions, 26 GB in production, and refused it: production
// could not apply the migration. Here the census reads the shipped file over a database at
// 20261103085451 with the limit at one byte, where artifact_versions is above the limit. It
// exempts the migration as alter table, refuses nothing, and prints artifact_versions above the
// limit with why the migration is exempt.
func TestCensusAdmitsTheShippedRenderStampMigrationAboveTheLimit(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := openMigratedTestStore(t, 20261103085451)
	report, err := census(ctx, store.Pool.Config().ConnString(), migrationsThrough(t, 20261103085452), pgmigrate.CensusOptions{TableLimit: 1})
	if err != nil {
		t.Fatalf("census: %v", err)
	}
	const name = "20261103085452_artifact_versions_render_stamp.up.sql"
	if len(report.Pending) != 1 || report.Pending[0].Migration.Name != name {
		t.Fatalf("pending = %+v, want %s alone; report:\n%s", report.Pending, name, reportText(report))
	}
	entry := report.Pending[0]
	if entry.TableSizeExemption != "alter table" {
		t.Errorf("TableSizeExemption = %q, want %q", entry.TableSizeExemption, "alter table")
	}
	if report.Refused() {
		t.Errorf("%s refused: %v", name, refusals(report))
	}
	found := false
	for _, table := range entry.Tables {
		if table.Name != "artifact_versions" {
			continue
		}
		found = true
		if !table.Exists || table.Bytes <= 1 {
			t.Errorf("artifact_versions = %+v, want it in the database and above the 1 byte limit", table)
		}
	}
	if !found {
		t.Errorf("tables = %+v, want artifact_versions among them", entry.Tables)
	}
	if out := reportText(report); !strings.Contains(out, "touches artifact_versions: ") ||
		!strings.Contains(out, ", above the 1 bytes limit, from which the migration is exempt because its statements are only alter table, which change only the catalog or the transaction's own settings, or take a lock, and read no existing row, so its rows were not counted;") {
		t.Errorf("report:\n%s", out)
	}
}

// The four shipped migrations that drop an embedding trigger and the function only that trigger
// ran are exempt from the table limit whatever their tables hold. Over a database at
// 20261102122400, the version production's schema_migrations records before this release, the
// census of the whole shipped set runs with the limit at one byte: no table in the database is
// under it, so a migration the census does not refuse on a table's size is one the limit never
// applies to, at any size. Their later neighbour 20261105084017 is catalog-only too: nullable
// text columns, unvalidated CHECK constraints, functions and triggers read no existing row.
func TestCensusExemptsTheShippedEmbeddingTriggerDropsAtAnyTableSize(t *testing.T) {
	t.Parallel()
	store := openMigratedTestStore(t, 20261102122400)
	report, err := census(context.Background(), store.Pool.Config().ConnString(), migrationsThrough(t, 20261105084017), pgmigrate.CensusOptions{TableLimit: 1})
	if err != nil {
		t.Fatalf("census: %v", err)
	}
	pending := map[int]*pgmigrate.MigrationCensus{}
	for i := range report.Pending {
		pending[report.Pending[i].Migration.Version] = &report.Pending[i]
	}
	for _, version := range []int{20261102233626, 20261102233627, 20261102233628, 20261102233629} {
		entry := pending[version]
		if entry == nil {
			t.Fatalf("%d is not pending; report:\n%s", version, reportText(report))
		}
		if entry.TableSizeExemption != "drop trigger and drop function" {
			t.Errorf("%s: TableSizeExemption = %q, want %q", entry.Migration.Name, entry.TableSizeExemption, "drop trigger and drop function")
		}
		if len(entry.Refusals) != 0 {
			t.Errorf("%s refused: %v", entry.Migration.Name, entry.Refusals)
		}
	}
	entry := pending[20261105084017]
	if entry == nil || entry.TableSizeExemption != "create function and alter table and create trigger" || len(entry.Refusals) != 0 {
		t.Fatalf("catalog-only review migration not exempt: %+v", entry)
	}
}

// The one-byte limit is the existing size fixture: every nonempty table is over it, so admission
// proves the rule is independent of size, including a production embeddings table over 1 GiB.
func TestCensusAdmitsSplitWindowMigrationsAndRefusesTheOldIndexShape(t *testing.T) {
	t.Parallel()
	store := openMigratedTestStore(t, 20261102122400)
	set := migrationsThrough(t, 20261102233630)
	for _, oldShape := range []bool{false, true} {
		candidate := make(fstest.MapFS, len(set))
		for name, file := range set {
			candidate[name] = file
		}
		if oldShape {
			name := "migrations/20261102233625_block_embedding_windows.up.sql"
			candidate[name] = &fstest.MapFile{Data: append(append([]byte(nil), set[name].Data...), []byte("\ncreate index embeddings_window_owner on embeddings (kind, split_part(id, '#', 1)) where kind in ('document_block', 'comment_block', 'message_block', 'ask_part');")...)}
		}
		report, err := census(context.Background(), store.Pool.Config().ConnString(), candidate, pgmigrate.CensusOptions{TableLimit: 1})
		if err != nil {
			t.Fatal(err)
		}
		if report.Refused() != oldShape {
			t.Fatalf("old shape %v: unexpected verdict:\n%s", oldShape, reportText(report))
		}
		found := map[int]bool{20261102233625: false, 20261102233630: false}
		for _, entry := range report.Pending {
			if _, wanted := found[entry.Migration.Version]; wanted {
				found[entry.Migration.Version] = true
			}
			switch entry.Migration.Version {
			case 20261102233625:
				if oldShape {
					if len(entry.Refusals) != 1 || !strings.Contains(entry.Refusals[0], "embeddings is ") {
						t.Fatalf("old index did not refuse embeddings on size: %+v", entry)
					}
				} else if entry.TableSizeExemption != "alter table and create function" {
					t.Fatalf("catalog migration not exempt: %+v", entry)
				}
			case 20261102233630:
				if !entry.ConcurrentIndex || len(entry.Refusals) != 0 {
					t.Fatalf("concurrent migration not admitted: %+v", entry)
				}
			}
		}
		for version, present := range found {
			if !present {
				t.Fatalf("migration %d was not exercised by the census", version)
			}
		}
	}
}

// The same pair, one release later: the column and the index it is read through. 20261109120000
// adds embeddings.project_key and replaces the two functions that write the table, every
// statement of it catalog-only; 20261110155257 builds the index concurrently, marked
// non-transactional, which has the size exception of its own. Together they pass over a database
// at 20261108070100 with the limit at one byte, where embeddings is far over it.
//
// The old shape is the index back inside 20261109120000, which is where it was written first:
// a plain build inside that migration's transaction, under the ACCESS EXCLUSIVE lock its ALTER
// holds to the commit. It is not catalog-only, so the exemption goes and the census refuses the
// migration on embeddings' size - which is a refused deploy (cmd/dispatch/README.md). That is
// the whole reason the index is a migration of its own.
func TestCensusAdmitsTheSplitProjectKeyMigrationsAndRefusesTheOldIndexShape(t *testing.T) {
	t.Parallel()
	store := openMigratedTestStore(t, 20261108070100)
	set := migrationsThrough(t, 20261110155257)
	for _, oldShape := range []bool{false, true} {
		candidate := make(fstest.MapFS, len(set))
		for name, file := range set {
			candidate[name] = file
		}
		if oldShape {
			name := "migrations/20261109120000_embeddings_project_key.up.sql"
			candidate[name] = &fstest.MapFile{Data: append(append([]byte(nil), set[name].Data...),
				[]byte("\ncreate index embeddings_kind_project on embeddings (kind, project_key) where kind in ('issue', 'document_block', 'comment_block', 'message_block', 'ask_part');")...)}
		}
		report, err := census(context.Background(), store.Pool.Config().ConnString(), candidate, pgmigrate.CensusOptions{TableLimit: 1})
		if err != nil {
			t.Fatal(err)
		}
		// The verdict of the whole set is not this test's subject and must not be asserted: the
		// set holds every pending migration, and under a TableLimit of one byte any of them may
		// still refuse for a table of its own. What this test is about is the two entries below,
		// each read on its own.
		found := map[int]bool{20261109120000: false, 20261110155257: false}
		for _, entry := range report.Pending {
			if _, wanted := found[entry.Migration.Version]; wanted {
				found[entry.Migration.Version] = true
			}
			switch entry.Migration.Version {
			case 20261109120000:
				if oldShape {
					if len(entry.Refusals) != 1 || !strings.Contains(entry.Refusals[0], "embeddings is ") {
						t.Fatalf("the index inside the column's migration did not refuse embeddings on size: %+v", entry)
					}
				} else if entry.TableSizeExemption != "alter table and create function" {
					t.Fatalf("the column's migration is not exempt: %+v", entry)
				}
			case 20261110155257:
				if !entry.ConcurrentIndex || len(entry.Refusals) != 0 {
					t.Fatalf("the concurrent index migration was not admitted: %+v", entry)
				}
			}
		}
		for version, present := range found {
			if !present {
				t.Fatalf("migration %d was not exercised by the census", version)
			}
		}
	}
}

// pendingCensus is the census, under options, of the embedded set's migrations numbered up to
// through, over a copy of the template at base (pendingEntry).
func pendingCensus(t *testing.T, base, through, version int, options pgmigrate.CensusOptions) (*pgmigrate.Report, int, *pgmigrate.MigrationCensus) {
	t.Helper()
	return pendingEntry(t, openMigratedTestStore(t, base), through, version, options)
}

// pendingEntry is the census, under options, of the embedded set's migrations numbered up to
// through, over store's database. It answers the report, the index of version's entry in
// report.Pending, and that entry. It fails the test when the census returns an error, and when
// version is not pending. The census writes nothing, so two of them may read one database.
func pendingEntry(t *testing.T, store *Store, through, version int, options pgmigrate.CensusOptions) (*pgmigrate.Report, int, *pgmigrate.MigrationCensus) {
	t.Helper()
	report, err := census(context.Background(), store.Pool.Config().ConnString(), migrationsThrough(t, through), options)
	if err != nil {
		t.Fatalf("census: %v", err)
	}
	for i := range report.Pending {
		if report.Pending[i].Migration.Version == version {
			return report, i, &report.Pending[i]
		}
	}
	t.Fatalf("%d is not pending; report:\n%s", version, reportText(report))
	return nil, 0, nil
}

// queuedStateCensus is the census of INFRA-626's three migrations - the widened state checks and
// connected_only (20261114081434), the index over a session's taken deliveries (20261114081435)
// and the drop of the one it replaces (20261114081436) - over a database at 20261111212235, the
// version before them, with the limit at one byte: every table they touch is over it, so a
// migration of the three the census does not refuse on a table's size is one the limit never
// applies to, at any size. Only each entry is read, never the verdict of the whole set, for the
// reason TestCensusAdmitsTheSplitProjectKeyMigrationsAndRefusesTheOldIndexShape gives. It answers
// version's entry, and fails the test when that migration is not pending, refuses, or touches a
// table the limit would not have refused anyway.
func queuedStateCensus(t *testing.T, version int) *pgmigrate.MigrationCensus {
	t.Helper()
	report, _, entry := pendingCensus(t, 20261111212235, 20261114081436, version, pgmigrate.CensusOptions{TableLimit: 1})
	if len(entry.Refusals) != 0 {
		t.Fatalf("%s refused: %v", entry.Migration.Name, entry.Refusals)
	}
	if len(entry.Tables) == 0 {
		t.Fatalf("%s touches no table; report:\n%s", entry.Migration.Name, reportText(report))
	}
	for _, table := range entry.Tables {
		if !table.Exists || table.Bytes <= 1 {
			t.Fatalf("%s: %s is %d bytes, which leaves the limit nothing to exempt it from", entry.Migration.Name, table.Name, table.Bytes)
		}
	}
	return entry
}

// 20261114081434 drops both delivery state checks without cascade, adds each back with queued as
// a check not valid, and adds message_deliveries.connected_only as a nullable text column with no
// default and its own check not valid: every statement a catalog-only alter table, so the census
// exempts it from the table limit on both tables.
func TestCensusExemptsTheQueuedStateMigrationAtAnyTableSize(t *testing.T) {
	t.Parallel()
	entry := queuedStateCensus(t, 20261114081434)
	if entry.TableSizeExemption != "alter table" {
		t.Errorf("TableSizeExemption = %q, want %q", entry.TableSizeExemption, "alter table")
	}
	touched := map[string]bool{}
	for _, table := range entry.Tables {
		touched[table.Name] = true
	}
	if !touched["comment_deliveries"] || !touched["message_deliveries"] {
		t.Errorf("tables = %+v, want comment_deliveries and message_deliveries", entry.Tables)
	}
}

// 20261114081435 is one marked, non-unique CREATE INDEX CONCURRENTLY IF NOT EXISTS, which the
// census admits over message_deliveries at any size: its scans hold off no ordinary write.
func TestCensusAdmitsTheTakenDeliveriesIndexAtAnyTableSize(t *testing.T) {
	t.Parallel()
	entry := queuedStateCensus(t, 20261114081435)
	if !entry.ConcurrentIndex {
		t.Errorf("ConcurrentIndex = false, want the marked concurrent build admitted: %+v", entry)
	}
}

// 20261114081436 is a plain drop index, RESTRICT by default, which the census exempts from the
// table limit on message_deliveries, the table behind the index it drops.
func TestCensusExemptsTheDropOfTheSentDeliveriesIndexAtAnyTableSize(t *testing.T) {
	t.Parallel()
	entry := queuedStateCensus(t, 20261114081436)
	if entry.TableSizeExemption != "drop index" {
		t.Errorf("TableSizeExemption = %q, want %q", entry.TableSizeExemption, "drop index")
	}
	if len(entry.Tables) != 1 || entry.Tables[0].Name != "message_deliveries" {
		t.Errorf("tables = %+v, want message_deliveries alone", entry.Tables)
	}
}

// 20261204071104 and 20261204071105 build embeddings_vector_model and embeddings_dead_model, the
// two indexes the coverage pass's check for rows of another identity reads (embedqueue's
// foreignRows). Each is one marked, non-unique CREATE INDEX CONCURRENTLY IF NOT EXISTS, which the
// census admits over embeddings at any size: over a database at 20261203101734, the version before
// them, with the limit at one byte, both are pending, each touches embeddings alone, which is over
// the limit, and neither refuses, each carrying the concurrent index exemption. Only their entries
// are read, never the verdict of the whole set, for the reason
// TestCensusAdmitsTheSplitProjectKeyMigrationsAndRefusesTheOldIndexShape gives.
func TestCensusAdmitsTheForeignIdentityIndexesAtAnyTableSize(t *testing.T) {
	t.Parallel()
	const vectorModel, deadModel = 20261204071104, 20261204071105
	_, entries := indexCensus(t, "embeddings", 20261203101734, deadModel, vectorModel, deadModel)
	for _, version := range []int{vectorModel, deadModel} {
		if entry := entries[version]; len(entry.Refusals) != 0 || !entry.ConcurrentIndex {
			t.Errorf("%s at a table limit of 1 byte: refusals %q, concurrent index %v; want no refusal and the concurrent build admitted",
				entry.Migration.Name, entry.Refusals, entry.ConcurrentIndex)
		}
	}
}

// 20261206023335, 20261206023336 and 20261206023337 build embeddings_cosine_issue,
// embeddings_cosine_ask_part and embeddings_cosine_message_block, the HNSW indexes search's issue,
// ask and message arms order by (dispatch://INFRA-6601). Each is one marked, non-unique CREATE
// INDEX CONCURRENTLY IF NOT EXISTS, which the census admits over embeddings at any size: over a
// database at 20261205103102, a version before them, with the limit at one byte, all three are
// pending, each touches embeddings alone, which is over the limit, and none refuses, each carrying
// the concurrent index exemption. Only their entries are read, never the verdict of the whole set,
// for the reason TestCensusAdmitsTheSplitProjectKeyMigrationsAndRefusesTheOldIndexShape gives.
func TestCensusAdmitsTheMeaningArmIndexesAtAnyTableSize(t *testing.T) {
	t.Parallel()
	const issue, ask, message = 20261206023335, 20261206023336, 20261206023337
	_, entries := indexCensus(t, "embeddings", 20261205103102, message, issue, ask, message)
	for _, version := range []int{issue, ask, message} {
		if entry := entries[version]; len(entry.Refusals) != 0 || !entry.ConcurrentIndex {
			t.Errorf("%s at a table limit of 1 byte: refusals %q, concurrent index %v; want no refusal and the concurrent build admitted",
				entry.Migration.Name, entry.Refusals, entry.ConcurrentIndex)
		}
	}
}

// The census a deploy takes before the two migrations of a project's delivery-rank setting admits
// both and finds neither touching projects, whose reads production's serving release holds almost
// always, so a migration that locks projects above a reader's ACCESS SHARE waits behind them
// (TestTheProjectRankOrderMigrationsRunBesideAnExclusiveLockOnProjects). Over production's
// database (openBeforeTheRankOrderSetting, first false), holding projects, the census of the whole
// embedded set, under the options store.Census gives (pgmigrate.CensusOptions{}), holds exactly
// those two pending, neither refused, and no table any pending entry touches is projects. The
// first text of 20261201141645, an ALTER TABLE of projects, touches it.
func TestCensusAdmitsTheProjectRankOrderMigrationsTouchingNoProjects(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := openBeforeTheRankOrderSetting(t, false)
	if _, err := store.Pool.Exec(ctx, `
		insert into projects (key, name, default_assignee) values ('CORE', 'Core', 'alice'), ('WEB', 'Web', 'bob')
	`); err != nil {
		t.Fatalf("create the projects: %v", err)
	}
	report, err := census(ctx, store.Pool.Config().ConnString(), migrationFiles, pgmigrate.CensusOptions{})
	if err != nil {
		t.Fatalf("census: %v", err)
	}
	text := reportText(report)
	var pending []int
	for _, entry := range report.Pending {
		pending = append(pending, entry.Migration.Version)
		if len(entry.Refusals) != 0 {
			t.Errorf("the census refuses %s: %q; report:\n%s", entry.Migration.Name, entry.Refusals, text)
		}
		for _, table := range entry.Tables {
			if table.Name == "projects" {
				t.Errorf("%s touches projects (%+v), want no lock on it above ACCESS SHARE; report:\n%s", entry.Migration.Name, table, text)
			}
		}
	}
	if want := []int{rankOrderVersion, rankOrderCarryVersion}; !slices.Equal(pending, want) {
		t.Fatalf("the census holds %v pending, want exactly %v; report:\n%s", pending, want, text)
	}
}

// The carry of the old column's request keys, 20261206082611, leaves a later pending migration of
// its release the exemptions of the census. A statement that names a relation of pg_catalog takes
// every table-size exemption, a concurrent index build's among them, from each pending migration
// after it (pgmigrate's takesLaterExemptions), so a carry gated on a read of pg_attribute would
// have a later concurrent index build on a table above the limit refused, and the deploy stopped
// on it; its gate reads messages instead. Over a database at the version before the carry
// (migrationBefore), the census at a limit of one byte reads the embedded set through the carry
// and, after it, a marked, non-unique CREATE INDEX CONCURRENTLY IF NOT EXISTS on embeddings written
// here at 20261206082612: the carry is pending before it, and the index build is admitted with no
// refusal. Only those two entries are read, never the verdict of the whole set, for the reason
// TestCensusAdmitsTheSplitProjectKeyMigrationsAndRefusesTheOldIndexShape gives: at that limit the
// carry's own insert is refused for the size of message_send_request_keys.
func TestTheSendRequestKeysCarryLeavesALaterConcurrentIndexItsExemption(t *testing.T) {
	t.Parallel()
	const carry, later = 20261206082611, 20261206082612
	set := migrationsThrough(t, carry)
	set["migrations/20261206082612_embeddings_kind_after_carry.up.sql"] = &fstest.MapFile{Data: []byte(
		"-- pgmigrate:non-transactional\ncreate index concurrently if not exists embeddings_kind_after_carry on embeddings (kind);\n")}
	set["migrations/20261206082612_embeddings_kind_after_carry.census.sql"] = &fstest.MapFile{Data: []byte("select 0;\n")}
	store := openMigratedTestStore(t, migrationBefore(t, carry))
	report, err := census(context.Background(), store.Pool.Config().ConnString(), set, pgmigrate.CensusOptions{TableLimit: 1})
	if err != nil {
		t.Fatalf("census: %v", err)
	}
	carryAt, laterAt := -1, -1
	for i, entry := range report.Pending {
		switch entry.Migration.Version {
		case carry:
			carryAt = i
		case later:
			laterAt = i
		}
	}
	if carryAt < 0 || laterAt < carryAt {
		t.Fatalf("the carry is pending at %d and the later index build at %d, want both pending and the carry first; report:\n%s",
			carryAt, laterAt, reportText(report))
	}
	entry := report.Pending[laterAt]
	if len(entry.Tables) != 1 || entry.Tables[0].Name != "embeddings" || !entry.Tables[0].Exists || entry.Tables[0].Bytes <= 1 {
		t.Fatalf("%s touches %+v, want embeddings alone above the 1-byte limit; report:\n%s", entry.Migration.Name, entry.Tables, reportText(report))
	}
	if len(entry.Refusals) != 0 || !entry.ConcurrentIndex {
		t.Fatalf("%s after the carry at a table limit of 1 byte: refusals %q, concurrent index %v; want no refusal and the concurrent build admitted",
			entry.Migration.Name, entry.Refusals, entry.ConcurrentIndex)
	}
}

// btreeGinVersion is one create extension that names no table, so the census admits it at any size
// of every table: with the limit at one byte, its entry holds no table and no refusal, and its census
// counts 0. The database is at 20261121060636, so every migration from 20261121130000 to
// 20261125005337 is pending before it, 20261123080000, which writes graph_nodes and graph_tuples,
// among them. Only this migration's entry is read, never the verdict of the whole set, for the
// reason TestCensusAdmitsTheSplitProjectKeyMigrationsAndRefusesTheOldIndexShape gives.
func TestCensusAdmitsTheBtreeGinMigrationAtAnyTableSize(t *testing.T) {
	t.Parallel()
	report, i, entry := pendingCensus(t, 20261121060636, btreeGinVersion, btreeGinVersion, pgmigrate.CensusOptions{TableLimit: 1})
	if i == 0 {
		t.Fatalf("%s is the first pending migration, and the test needs another pending before it; report:\n%s", entry.Migration.Name, reportText(report))
	}
	if len(entry.Refusals) != 0 || len(entry.Tables) != 0 {
		t.Fatalf("%s at a table limit of 1 byte: refusals %q, tables %+v; want neither", entry.Migration.Name, entry.Refusals, entry.Tables)
	}
	if entry.Count == nil || *entry.Count != 0 {
		t.Fatalf("%s's census does not count 0; report:\n%s", entry.Migration.Name, reportText(report))
	}
}

// answersDestinationsIndexVersion builds events_person_words_destinations, the partial GIN index of
// (published_destinations, created_at) that the answers read (sessionanswers.List) finds a
// session's events in its window through on a database of production's size and shape; where the
// window holds far fewer of a person's events, the read takes events_person_words_with_declines
// instead. GIN indexes created_at by an operator class of btree_gin, which btreeGinVersion
// creates.
const answersDestinationsIndexVersion = 20261125131000

// backlogMovesIndexVersion builds events_backlog_moves, the partial index of (issue_key, seq) that
// the lateral of the second fault (backlogMoveLateral in package api) reads an issue's newest move
// into backlog or icebox through.
const backlogMovesIndexVersion = 20261125131100

// askTurnsIndexVersion builds events_issue_ask_turns, the partial index of
// (issue_key, created_at, id) that metrics.Population.readAskTurns reads an issue's ask-turn
// events through.
const askTurnsIndexVersion = 20261204124953

// statusMarksIndexVersion builds events_issue_status_marks, the partial index of
// (issue_key, created_at, id) that metrics.Population.readStatusMarks reads an issue's
// status-bearing issue events through.
const statusMarksIndexVersion = 20261204124954

// indexCensus is the census of the embedded migrations through `through` over a database at `at`,
// with the limit at one byte, and the entry of each version of versions (pendingCensus takes the
// census, and fails the test when the first of them is not pending). It fails the test when
// another of them is not pending, or when one touches another table than `table`, or `table` at
// one byte or less, which leaves the limit nothing to refuse or exempt. Only those entries are
// read, never the verdict of the whole set, for the reason
// TestCensusAdmitsTheSplitProjectKeyMigrationsAndRefusesTheOldIndexShape gives.
func indexCensus(t *testing.T, table string, at, through int, versions ...int) (*pgmigrate.Report, map[int]*pgmigrate.MigrationCensus) {
	t.Helper()
	report, _, _ := pendingCensus(t, at, through, versions[0], pgmigrate.CensusOptions{TableLimit: 1})
	entries := make(map[int]*pgmigrate.MigrationCensus, len(versions))
	for i := range report.Pending {
		entry := &report.Pending[i]
		if !slices.Contains(versions, entry.Migration.Version) {
			continue
		}
		if len(entry.Tables) != 1 || entry.Tables[0].Name != table {
			t.Fatalf("%s touches %+v, want %s alone; report:\n%s", entry.Migration.Name, entry.Tables, table, reportText(report))
		}
		if touched := entry.Tables[0]; !touched.Exists || touched.Bytes <= 1 {
			t.Fatalf("%s: %s is %d bytes, which leaves the limit nothing to refuse or exempt", entry.Migration.Name, table, touched.Bytes)
		}
		entries[entry.Migration.Version] = entry
	}
	for _, version := range versions {
		if entries[version] == nil {
			t.Fatalf("%d is not pending; report:\n%s", version, reportText(report))
		}
	}
	return report, entries
}

// Once btreeGinVersion is applied, the census admits both index migrations of events at any size
// of the table. Each is one marked, non-unique CREATE INDEX CONCURRENTLY IF NOT EXISTS, and no
// migration pending before it takes the concurrent index exemption away, so with the limit at one
// byte each has no refusal and carries the exemption. The database is at btreeGinVersion, so the
// two are the only pending migrations.
func TestCensusAdmitsTheAnswersAndBacklogIndexesOnceBtreeGinIsApplied(t *testing.T) {
	t.Parallel()
	_, entries := indexCensus(t, "events", btreeGinVersion, backlogMovesIndexVersion, answersDestinationsIndexVersion, backlogMovesIndexVersion)
	for _, version := range []int{answersDestinationsIndexVersion, backlogMovesIndexVersion} {
		if entry := entries[version]; len(entry.Refusals) != 0 || !entry.ConcurrentIndex {
			t.Errorf("%s at a table limit of 1 byte: refusals %q, concurrent index %v; want no refusal and the concurrent build admitted",
				entry.Migration.Name, entry.Refusals, entry.ConcurrentIndex)
		}
	}
}

// The census admits both partial index migrations of events for the facts reads at any size of
// the table. Each is one marked, non-unique CREATE INDEX CONCURRENTLY IF NOT EXISTS, and none of
// the pending issue_sessions migrations before them takes the concurrent index exemption away, so
// with the limit at one byte each has no refusal and carries the exemption.
func TestCensusAdmitsTheAskTurnsAndStatusMarksIndexesAtAnyTableSize(t *testing.T) {
	t.Parallel()
	_, entries := indexCensus(t, "events", migrationBefore(t, issueSessionsTable), statusMarksIndexVersion, askTurnsIndexVersion, statusMarksIndexVersion)
	for _, version := range []int{askTurnsIndexVersion, statusMarksIndexVersion} {
		if entry := entries[version]; len(entry.Refusals) != 0 || !entry.ConcurrentIndex {
			t.Errorf("%s at a table limit of 1 byte: refusals %q, concurrent index %v; want no refusal and the concurrent build admitted",
				entry.Migration.Name, entry.Refusals, entry.ConcurrentIndex)
		}
	}
}

// A deploy that applies btreeGinVersion and the answers index together is refused while events is
// above the limit. A pending create extension can create an event trigger that the census does not
// see, so it takes the concurrent index exemption from every pending migration after it
// (pgmigrate's takesLaterExemptions). The census then refuses the index on the size of events, with
// a reason that names the extension's migration. That is why the extension ships in a release
// before the index. The database is at 20261125005337, the version before btreeGinVersion, so the
// extension and the index are the only migrations pending through the index.
func TestCensusRefusesTheAnswersIndexBesideItsPendingExtension(t *testing.T) {
	t.Parallel()
	report, entries := indexCensus(t, "events", 20261125005337, answersDestinationsIndexVersion, answersDestinationsIndexVersion)
	extension := ""
	for _, entry := range report.Pending {
		if entry.Migration.Version == btreeGinVersion {
			extension = entry.Migration.Name
		}
	}
	if extension == "" {
		t.Fatalf("%d is not pending before the index; report:\n%s", btreeGinVersion, reportText(report))
	}
	entry := entries[answersDestinationsIndexVersion]
	want := []string{
		"events is ",
		"above the 1 bytes a table a migration touches may be",
		"the earlier pending migration " + extension + " creates or alters an extension",
		"which can run code of its own on the concurrent index build",
	}
	refusedOnSize := slices.ContainsFunc(entry.Refusals, func(reason string) bool {
		return !slices.ContainsFunc(want, func(text string) bool { return !strings.Contains(reason, text) })
	})
	if entry.ConcurrentIndex || !refusedOnSize {
		t.Fatalf("%s beside the pending %s: concurrent index %v, refusals %q; want no exemption and a refusal on the size of events that holds each of %q",
			entry.Migration.Name, extension, entry.ConcurrentIndex, entry.Refusals, want)
	}
}

// Neither index migration of events creates an extension. btree_gin, which the answers index needs,
// comes from btreeGinVersion alone, which a deploy applies before them: a create extension in
// either would take the census's concurrent index exemption from every pending migration after it,
// and would bring its extension in the release of the index instead of the one before it. The test
// reads the files themselves (MigrationText), and not the set pgmigrate.Load answers, so it fails
// on the words whatever the loader makes of a second statement. The words match in any case, with
// each comment read as a space (pgmigrate.WithoutComments) and white space folded.
func TestTheAnswersAndBacklogIndexMigrationsCreateNoExtension(t *testing.T) {
	t.Parallel()
	for _, version := range []int{answersDestinationsIndexVersion, backlogMovesIndexVersion} {
		migration, err := MigrationText(version)
		if err != nil {
			t.Error(err)
			continue
		}
		if text := strings.ToLower(strings.Join(strings.Fields(pgmigrate.WithoutComments(migration)), " ")); strings.Contains(text, "create extension") {
			t.Errorf("migration %d holds a create extension, comments aside: %q; want the one create index concurrently and nothing else", version, text)
		}
	}
}

// TestCensusAdmitsTheBackfillIndexes holds the census to admitting the four indexes envoy-dispatch
// backfill-graph-store reads through for each batch: two on events (20261119020700 on the document
// and the version an artifact.version event names, 20261119020800 on the comment a comment.created
// event names), and the two its walks read in their order (20261119020900 on the block rows naming
// no node, 20261119021000 on the block references naming no node), over production as the release
// before them leaves it (requireCensusAdmitsLateIndexes): production's events is above the table
// limit, so only a concurrent build's exemption admits an index on it, and so would a block table
// that grows past it.
func TestCensusAdmitsTheBackfillIndexes(t *testing.T) {
	t.Parallel()
	requireCensusAdmitsLateIndexes(t, 20261119020700, 20261119020800, 20261119020900, 20261119021000)
}

// requireCensusAdmitsLateIndexes holds the census to admitting each of versions, the ascending
// versions of migrations that each build one concurrent, non-unique index, over a database that
// holds every other migration of the shipped set. That is production once a release without them
// is deployed: they sort before versions that release applied, and the runner applies every
// version it has not recorded, so its next deploy census holds them alone pending. The limit is
// one byte, so every table is over it and each is admitted only by a concurrent build's
// exemption, which the limit never applies to at any size, but only while no earlier pending
// migration runs a DO block: one voids the exemption of every later pending migration
// (pgmigrate.Census, laterEventTrigger). Only each entry is read, never the verdict of the whole
// set, for the reason TestCensusAdmitsTheSplitProjectKeyMigrationsAndRefusesTheOldIndexShape gives.
//
// The database is a copy of the newest template, which many tests take, with each version's down
// file run and its row taken out of schema_migrations. Before it runs a version's down file, the
// test checks three things on the texts with their comments blanked (pgmigrate.WithoutComments):
// that the down file holds one statement (pgmigrate.Statements) and that statement is one drop
// index of one index (lateIndexDrop); that the version's own up migration builds an index of the
// name that statement drops (lateIndexBuild), each name read as Postgres reads it (sqlName) and
// the drop's schema left out; and that no other forward migration of the shipped set holds that
// name, in any case, with no ASCII letter, digit, _ or $ on either side. The other versions' down
// and census files are not read: no runner applies them. So the copy holds what applying every
// other migration in order holds. Applying them in order needed a template at the version before
// the first, which no other test asks for, and every migration above it, one at a time.
func requireCensusAdmitsLateIndexes(t *testing.T, versions ...int) {
	t.Helper()
	ctx := context.Background()
	late := map[int]bool{}
	for _, version := range versions {
		late[version] = true
	}
	migrations := shippedMigrations(t)
	texts := make([]string, len(migrations))
	for i, migration := range migrations {
		texts[i] = pgmigrate.WithoutComments(migration.SQL)
	}
	store := openMigratedTestStore(t, latestVersion)
	for _, version := range versions {
		names, err := fs.Glob(migrationFiles, fmt.Sprintf("migrations/%d_*.down.sql", version))
		if err != nil || len(names) != 1 {
			t.Fatalf("the down files of %d are %v (%v), want one", version, names, err)
		}
		down, err := migrationFiles.ReadFile(names[0])
		if err != nil {
			t.Fatal(err)
		}
		statements := pgmigrate.Statements(string(down))
		if len(statements) != 1 {
			t.Fatalf("migration %d: %s holds %d statements, comments aside, want one drop index: %q", version, names[0], len(statements), statements)
		}
		drop := lateIndexDrop.FindStringSubmatch(statements[0])
		if drop == nil {
			t.Fatalf("migration %d: %s holds %q, which is not one drop index of one index (lateIndexDrop)", version, names[0], statements[0])
		}
		index := sqlName(drop[1])
		mentions := regexp.MustCompile(`(?i)(?:^|[^a-z0-9_$])` + regexp.QuoteMeta(index) + `(?:[^a-z0-9_$]|$)`)
		built := false
		var namers []string
		for i, migration := range migrations {
			if migration.Version == version {
				for _, build := range lateIndexBuild.FindAllStringSubmatch(texts[i], -1) {
					built = built || sqlName(build[1]) == index
				}
				continue
			}
			if mentions.MatchString(texts[i]) {
				namers = append(namers, migration.Name)
			}
		}
		if !built {
			t.Fatalf("migration %d: %s builds no index %s, the index %s drops, comments aside", version, strings.TrimSuffix(names[0], ".down.sql")+".up.sql", index, names[0])
		}
		if len(namers) != 0 {
			t.Fatalf("migration %d: other forward migrations name %s, the index %s drops, comments aside: %s; so a copy of the newest template with that down file run does not hold what applying every other migration in order holds", version, index, names[0], strings.Join(namers, ", "))
		}
		if _, err := store.Pool.Exec(ctx, string(down)); err != nil {
			t.Fatalf("%s: %v", names[0], err)
		}
	}
	forgotten, err := store.Pool.Exec(ctx, "delete from schema_migrations where version = any($1)", versions)
	if err != nil {
		t.Fatalf("take %v out of schema_migrations: %v", versions, err)
	}
	if forgotten.RowsAffected() != int64(len(versions)) {
		t.Fatalf("took %d rows of %v out of schema_migrations, want %d: the newest template does not record each", forgotten.RowsAffected(), versions, len(versions))
	}
	report, err := census(ctx, store.Pool.Config().ConnString(), migrationFiles, pgmigrate.CensusOptions{TableLimit: 1})
	if err != nil {
		t.Fatalf("census: %v", err)
	}
	pending := make([]int, 0, len(report.Pending))
	for _, entry := range report.Pending {
		pending = append(pending, entry.Migration.Version)
		if !late[entry.Migration.Version] {
			continue
		}
		if !entry.ConcurrentIndex || len(entry.Refusals) != 0 {
			t.Errorf("the census did not admit migration %d as a concurrent index: %+v", entry.Migration.Version, entry)
		}
		if len(entry.Tables) == 0 {
			t.Errorf("%s touches no table, which leaves the limit nothing to exempt it from", entry.Migration.Name)
		}
		for _, table := range entry.Tables {
			if !table.Exists || table.Bytes <= 1 {
				t.Errorf("%s: %s is %d bytes, which leaves the limit nothing to exempt it from", entry.Migration.Name, table.Name, table.Bytes)
			}
		}
	}
	if !slices.Equal(pending, versions) {
		t.Errorf("pending = %v, want %v alone; report:\n%s", pending, versions, reportText(report))
	}
}

// lateIndexDrop matches one whole drop index statement as pgmigrate.Statements cuts it, with its
// comments blanked and no semicolon: drop index, then concurrently and if exists where it has
// them, then the index under its schema or not, and nothing after it, so a drop of a list of
// indexes, or with cascade or restrict, is no match. Each name is a SQL identifier, bare or quoted
// (sqlIdentifier, read through sqlName). It captures the index's own name, without its schema.
var lateIndexDrop = regexp.MustCompile(`(?i)^drop\s+index\s+(?:concurrently\s+)?(?:if\s+exists\s+)?` +
	`(?:` + sqlIdentifier + `\s*\.\s*)?(` + sqlIdentifier + `)$`)

// lateIndexBuild matches the head of a create index statement on text whose comments are blanked:
// create, then unique where it has it, then index, then concurrently and if not exists where it has
// them, then the name of the index it builds, which takes no schema (sqlIdentifier, read through
// sqlName), then on. It captures that name.
var lateIndexBuild = regexp.MustCompile(`(?i)\bcreate\s+(?:unique\s+)?index\s+(?:concurrently\s+)?(?:if\s+not\s+exists\s+)?` +
	`(` + sqlIdentifier + `)\s+on\b`)

// sqlIdentifier matches one SQL identifier: a bare one, or a quoted one, inside which a doubled
// quote stands for one.
const sqlIdentifier = `(?:[a-z_][a-z0-9_$]*|"(?:[^"]|"")+")`

// sqlName is the name an identifier sqlIdentifier matched names, as Postgres reads it: a bare
// one folded to lower case, a quoted one as written, without its quotes.
func sqlName(identifier string) string {
	if quoted, ok := strings.CutPrefix(identifier, `"`); ok {
		return strings.ReplaceAll(strings.TrimSuffix(quoted, `"`), `""`, `"`)
	}
	return strings.ToLower(identifier)
}

// blockRefsIndexCensus is the census of the two migrations of block_refs' index of targets - the
// build of block_refs_to_source (blockRefsSourceIndex) and the drop of block_refs_to, the index it
// replaces (dropBlockRefsTargetIndex) - over store's database, a copy of the template at
// beforeBlockRefsSourceIndex, a version before them, under options; every migration numbered
// between the two is pending there too, from 20261118115645 to 20261120122700,
// 20261120021308_search_text_versions and the backfill's four indexes (20261119020700 to
// 20261119021000) among them.
// Only version's entry is read, never the verdict of the whole set, for the reason
// TestCensusAdmitsTheSplitProjectKeyMigrationsAndRefusesTheOldIndexShape gives. It answers that
// entry, and fails the test when that migration is not pending or touches a table of one byte or
// less, which no limit the tests set could refuse.
func blockRefsIndexCensus(t *testing.T, store *Store, version int, options pgmigrate.CensusOptions) *pgmigrate.MigrationCensus {
	t.Helper()
	report, _, entry := pendingEntry(t, store, dropBlockRefsTargetIndex, version, options)
	if len(entry.Tables) == 0 {
		t.Fatalf("%s touches no table; report:\n%s", entry.Migration.Name, reportText(report))
	}
	for _, table := range entry.Tables {
		if !table.Exists || table.Bytes <= 1 {
			t.Fatalf("%s: %s is %d bytes, which leaves the limit nothing to refuse or exempt it from", entry.Migration.Name, table.Name, table.Bytes)
		}
	}
	return entry
}

// blockRefsSourceIndex is a plain create index on block_refs, in the runner's one transaction. The
// census admits it while block_refs, with its indexes and TOAST, is under the limit, which is
// pgmigrate.CensusTableLimit when the options name none, and refuses it on block_refs' size above
// the limit, as it refuses any index on such a table
// (TestCensusStillRefusesAnIndexOrAColumnDefaultOnATableAboveTheLimit): the build is then to take
// the concurrent form, which has the size exception of its own. Both censuses read one copy, which
// neither writes.
func TestCensusAdmitsTheBlockRefsSourceIndexUnderTheTableLimitAndRefusesItAbove(t *testing.T) {
	t.Parallel()
	store := openMigratedTestStore(t, beforeBlockRefsSourceIndex)
	under := blockRefsIndexCensus(t, store, blockRefsSourceIndex, pgmigrate.CensusOptions{})
	if len(under.Refusals) != 0 || under.TableSizeExemption != "" || under.ConcurrentIndex {
		t.Errorf("under the limit: refusals %q, exemption %q, concurrent index %v; want the plain build admitted, with no exemption", under.Refusals, under.TableSizeExemption, under.ConcurrentIndex)
	}
	if len(under.Tables) != 1 || under.Tables[0].Name != "block_refs" {
		t.Errorf("tables = %+v, want block_refs alone", under.Tables)
	}
	above := blockRefsIndexCensus(t, store, blockRefsSourceIndex, pgmigrate.CensusOptions{TableLimit: 1})
	if len(above.Refusals) != 1 || !strings.Contains(above.Refusals[0], "block_refs is ") || !strings.Contains(above.Refusals[0], "above the 1 bytes a table a migration touches may be") {
		t.Errorf("above the limit: refusals = %q, want block_refs refused on its size", above.Refusals)
	}
	if above.TableSizeExemption != "" || above.ConcurrentIndex {
		t.Errorf("above the limit: exemption %q, concurrent index %v; want neither", above.TableSizeExemption, above.ConcurrentIndex)
	}
}

// dropBlockRefsTargetIndex is set local lock_timeout, then a plain drop index, RESTRICT by default,
// which the census exempts from the table limit on block_refs, the table behind the index it
// drops, as it exempts 20261114081436's drop. A set is one of the exempt kinds, and one of
// lock_timeout keeps the census's catalog reads on (pgmigrate's exempt.go), so the exemption names
// both kinds.
func TestCensusExemptsTheDropOfTheBlockRefsTargetIndexAtAnyTableSize(t *testing.T) {
	t.Parallel()
	entry := blockRefsIndexCensus(t, openMigratedTestStore(t, beforeBlockRefsSourceIndex), dropBlockRefsTargetIndex, pgmigrate.CensusOptions{TableLimit: 1})
	if len(entry.Refusals) != 0 {
		t.Errorf("refusals = %q, want none", entry.Refusals)
	}
	if entry.TableSizeExemption != "set and drop index" {
		t.Errorf("TableSizeExemption = %q, want %q", entry.TableSizeExemption, "set and drop index")
	}
	if len(entry.Tables) != 1 || entry.Tables[0].Name != "block_refs" {
		t.Errorf("tables = %+v, want block_refs alone", entry.Tables)
	}
}

// An enabled event trigger on create trigger runs code of its own when the migration runs, so a
// migration of only a trigger is not exempt while one exists, and the size refusal names it. A
// disabled one changes nothing. A drop fires sql_drop as well as ddl_command_start and
// ddl_command_end, so an event trigger on that event takes a migration of only drops out of the
// exemption exactly as one on create trigger does.
func TestCensusDoesNotExemptACatalogMigrationAnEventTriggerRunsOn(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, url := migratedToOne(t)
	for _, statement := range []string{
		"create function noop_event() returns event_trigger language plpgsql as $$ begin end $$",
		"create function owe() returns trigger language plpgsql as $$ begin return null; end $$",
		"create event trigger on_create_trigger on ddl_command_end when tag in ('CREATE TRIGGER') execute function noop_event()",
	} {
		if _, err := store.Pool.Exec(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	set := fstest.MapFS{
		"migrations/0001_things.up.sql": censusBase["migrations/0001_things.up.sql"],
		"migrations/0002_owed.up.sql":   {Data: []byte("create trigger things_owed after insert on things for each row execute function owe()")},
	}
	report, err := census(ctx, url, set, pgmigrate.CensusOptions{TableLimit: 1})
	if err != nil {
		t.Fatalf("census: %v", err)
	}
	if got := refusals(report); len(got) != 1 || !strings.Contains(got[0], "above the 1 bytes a table a migration touches may be; its statements are only create trigger, which would exempt it from the limit, but the enabled event triggers on_create_trigger run code of their own on them") {
		t.Errorf("refusals = %v, want things refused on its size, naming the event trigger", got)
	}
	if _, err := store.Pool.Exec(ctx, "alter event trigger on_create_trigger disable"); err != nil {
		t.Fatal(err)
	}
	report, err = census(ctx, url, set, pgmigrate.CensusOptions{TableLimit: 1})
	if err != nil {
		t.Fatalf("census: %v", err)
	}
	if report.Refused() {
		t.Errorf("a disabled event trigger kept the exemption off: %v", refusals(report))
	}
	// A drop of the trigger the migration above created: an event trigger on sql_drop runs on it,
	// so the drop's own exemption goes the same way.
	if _, err := store.Pool.Exec(ctx, "create event trigger on_drop_trigger on sql_drop when tag in ('DROP TRIGGER') execute function noop_event()"); err != nil {
		t.Fatal(err)
	}
	drops := fstest.MapFS{
		"migrations/0001_things.up.sql": censusBase["migrations/0001_things.up.sql"],
		"migrations/0002_owed.up.sql":   {Data: []byte("drop trigger things_owed on things")},
	}
	report, err = census(ctx, url, drops, pgmigrate.CensusOptions{TableLimit: 1})
	if err != nil {
		t.Fatalf("census: %v", err)
	}
	if got := refusals(report); len(got) != 1 || !strings.Contains(got[0], "above the 1 bytes a table a migration touches may be; its statements are only drop trigger, which would exempt it from the limit, but the enabled event triggers on_drop_trigger run code of their own on them") {
		t.Errorf("refusals = %v, want things refused on its size, naming the event trigger on sql_drop", got)
	}
	if _, err := store.Pool.Exec(ctx, "alter event trigger on_drop_trigger disable"); err != nil {
		t.Fatal(err)
	}
	report, err = census(ctx, url, drops, pgmigrate.CensusOptions{TableLimit: 1})
	if err != nil {
		t.Fatalf("census: %v", err)
	}
	if report.Refused() {
		t.Errorf("a disabled event trigger on sql_drop kept the drop's exemption off: %v", refusals(report))
	}
}

// A migration holding any statement outside the catalog-only kinds still refuses a table above
// the limit: an index, a volatile column default, a validated check, an altered column type, a
// constraint validation, and a trigger beside an index. A trigger only a comment or a string
// literal names exempts nothing. A column with a default, a not-null column with a default and a
// default set on a column were refused here too, but none of them reads or rewrites a row, and
// the census now admits them: internal/pgmigrate's TestCensusAdmitsEveryCatalogOnlyForm tests
// them as `text default 'x'::text`, `bigint not null default 0` and
// `set default gen_random_uuid()`.
func TestCensusStillRefusesAnIndexOrAColumnDefaultOnATableAboveTheLimit(t *testing.T) {
	t.Parallel()
	for name, migration := range map[string]string{
		"an index":                    "create index things_kind on things (kind)",
		"a volatile column default":   "alter table things add column token uuid default gen_random_uuid()",
		"a validated check":           "alter table things add constraint c check (kind <> '')",
		"an altered column type":      "alter table things alter column kind type varchar",
		"constraint validation":       "alter table things validate constraint things_kind_check",
		"a trigger beside an index":   "create function owe() returns trigger language plpgsql as $$ begin return null; end $$; create trigger things_owed after insert on things for each row execute function owe(); create index things_kind on things (kind);",
		"a trigger only in a comment": "-- create trigger things_owed after insert on things for each row execute function owe();\ncreate index things_kind on things (kind)",
	} {
		t.Run(name, func(t *testing.T) {
			_, url := migratedToOne(t)
			set := fstest.MapFS{
				"migrations/0001_things.up.sql": censusBase["migrations/0001_things.up.sql"],
				"migrations/0002_change.up.sql": {Data: []byte(migration)},
			}
			report, err := census(context.Background(), url, set, pgmigrate.CensusOptions{TableLimit: 1})
			if err != nil {
				t.Fatalf("census: %v", err)
			}
			if got := refusals(report); len(got) != 1 || !strings.Contains(got[0], "things is ") || !strings.Contains(got[0], "above the 1 bytes a table a migration touches may be") {
				t.Errorf("refusals = %v, want things refused on its size", got)
			}
		})
	}
}

// A holder of the census's own role whose transaction began after the census first read
// pg_stat_activity is read with its age, so a young one neither refuses nor is named as an age
// Postgres hides. Postgres keeps a transaction's first read of pg_stat_activity for the rest of
// that transaction, and the census is one transaction over every pending migration: here 0002
// touches others, which reads pg_stat_activity while the holder is idle, and 0002's census then
// waits on a lock the test holds on blocker, during which the holder begins a transaction on
// things; the test then lets the census go on to 0003, which touches things. Read through the
// census's first copy, the holder showed "idle" with no transaction start and refused as hidden
// from the census's role, naming pg_read_all_stats, which changes nothing for its own role.
//
// The census pauses inside its one transaction only by waiting for a lock, and every lock wait of
// the census ends at its lock_timeout: its read-only transaction takes no row lock, and
// lock_timeout ends a wait for any heavyweight lock. So the census's wait on blocker is the only
// window for the holder's begin, its lock of things and the release of blocker. The census reads
// under the store's lock discipline (censusUnder) with a Timeout that does not end before the
// test's shared waits give up (lockTimeoutPastTheGiveUp), so its lock_timeout does not close that
// window while the test can still act: a step slowed past it fails the test where testwait gives
// up, naming the wait. The census's wait on blocker is a statement of the census, the migration's
// own census, so pgmigrate.CensusStatementTimeout bounds it too: production's minute, which bounds
// every statement of every deployment's census and which the three steps, a statement each, do not
// outlast. The load of the parallel tests can slow the steps but not make them miss the window,
// so the test runs beside them.
func TestCensusReadsTheAgeOfAHolderOfItsOwnRoleWhoseTransactionBeganDuringTheCensus(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, url := migratedToOne(t)
	store.locking.Timeout = lockTimeoutPastTheGiveUp(t)
	if _, err := store.Pool.Exec(ctx, "create table others (id integer); create table blocker (id integer)"); err != nil {
		t.Fatal(err)
	}
	set := fstest.MapFS{
		"migrations/0001_things.up.sql":     censusBase["migrations/0001_things.up.sql"],
		"migrations/0002_others.up.sql":     {Data: []byte("alter table others add column note text")},
		"migrations/0002_others.census.sql": {Data: []byte("select count(*) from blocker")},
		"migrations/0003_things.up.sql":     {Data: []byte("alter table things add column note text")},
	}
	holder, err := pgx.ConnectConfig(ctx, store.Pool.Config().ConnConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { holder.Close(context.Background()) })
	blocking, err := pgx.ConnectConfig(ctx, store.Pool.Config().ConnConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { blocking.Close(context.Background()) })
	blocked, err := blocking.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := blocked.Exec(ctx, "lock table blocker in access exclusive mode"); err != nil {
		t.Fatal(err)
	}
	type result struct {
		report *pgmigrate.Report
		err    error
	}
	done := make(chan result, 1)
	go func() {
		report, err := censusUnder(ctx, store.locking, url, set, pgmigrate.CensusOptions{})
		done <- result{report, err}
	}()
	// Wait until the census is queued on blocker, which it reaches only after reading others' holders.
	// The census's lock_timeout starts once it queues, so how long it takes to get there (its
	// connection, its catalog reads, a process still busy with what it started first) bounds
	// nothing under test. A wait of the lock timeout less a second, counted from the census's start
	// rather than from its queueing, failed this row when it ran first in its test binary, as the
	// first serial test of a group of the package's tests does: "the census never queued on
	// blocker" after 4.32 s.
	waitForQueuedLock(t, store, "blocker", "AccessShareLock")
	held, err := holder.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { held.Rollback(context.Background()) })
	if _, err := held.Exec(ctx, "lock table things in access share mode"); err != nil {
		t.Fatal(err)
	}
	if err := blocked.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	got := testwait.Receive(t, "the census to return once blocker was released", done)
	if got.err != nil {
		t.Fatalf("census: %v", got.err)
	}
	if got.report.Refused() {
		t.Errorf("a young holder of the census's own role refused: %v", refusals(got.report))
	}
	if out := reportText(got.report); strings.Contains(out, "pg_read_all_stats") {
		t.Errorf("the report names pg_read_all_stats for a holder of the census's own role:\n%s", out)
	}
	pid := holder.PgConn().PID()
	for _, entry := range got.report.Pending {
		for _, table := range entry.Tables {
			for _, session := range table.Holders {
				if table.Name == "things" && session.PID == pid && (session.XactAge == nil || session.State != "idle in transaction") {
					t.Errorf("holder of things read as %s, want it idle in transaction with its age", session)
				}
			}
		}
	}
}

// A read of a touched table that outlasts the statement timeout refuses that table, and the census
// still prints its report rather than exiting without one. Here the read waits on an ACCESS
// EXCLUSIVE holder under a statement timeout shorter than the lock timeout, so Postgres cancels it
// as a statement timeout (57014), as it cancels a slow count of a large table.
//
// The held read never ends while the holder holds its lock, which it does until the test ends, so
// it outlasts TableReadTimeout however long that is, and at 100 ms, under the census's 5 s
// lock_timeout, it ends as 57014 however loaded the machine is: the statement timeout starts with
// the statement, lock_timeout only once the read waits, and Postgres reports the one due first
// when both have run out. That 100 ms bounds the held read alone: the read fails, which aborts its
// savepoint, and Postgres gives the transaction back CensusStatementTimeout, a minute, for every
// other statement of the census. The migration's census shows it: it answers 0 only when the
// statement timeout it runs under is that minute. So a short bound that reached the census's other
// statements again adds a refusal on every machine, and not only on one too loaded to read
// pg_event_trigger within a second, as CI's was. The held read is the one statement the bound
// ends, and it outlasts any bound, so no verdict depends on how short the bound is, and the test
// waits out 100 ms rather than a second. LongTransaction is an hour, so the holder, opened just
// before the census, is never old enough to refuse.
func TestCensusRefusesATouchedTableWhoseReadOutlastsTheStatementTimeout(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, url := migratedToOne(t)
	pid := "pid " + strconv.FormatUint(uint64(holdLock(t, store, "things", "access exclusive")), 10)
	underTheCensusBound := "select case when current_setting('statement_timeout')::interval = interval '" +
		strconv.FormatInt(pgmigrate.CensusStatementTimeout.Milliseconds(), 10) + " milliseconds' then 0 else 1 end"
	report, err := census(ctx, url, withCheck(underTheCensusBound), pgmigrate.CensusOptions{TableReadTimeout: 100 * time.Millisecond, LongTransaction: time.Hour})
	if err != nil {
		t.Fatalf("census: %v", err)
	}
	if got := refusals(report); len(got) != 1 || !strings.Contains(got[0], "could not read things within the 100ms statement timeout (SQLSTATE 57014)") || !strings.Contains(got[0], pid) {
		t.Errorf("refusals = %v, want one naming the table, 57014 and %s", got, pid)
	}
	out := reportText(report)
	if !strings.Contains(out, "touches things: not read, its read outlasted the 100ms statement timeout;") || !strings.HasSuffix(out, "census: REFUSED (1 reason)\n") {
		t.Errorf("report:\n%s", out)
	}
}

// Every census the repository ships answers one integer at the schema just before its migration:
// a database migrated through N-1, and the set cut at N, so N is the one pending migration. The
// census refuses a census naming what its schema lacks, so a shipped one that did would refuse
// every deploy carrying it; this catches it at review instead.
//
// One database walking every census in turn took 111.6 s on CI and ended its leg alone, so the
// censuses are split into storeTestParallelism runs of consecutive ones, each
// a parallel subtest named by the versions of its first and last census. A run's database is a
// copy of the ladder's template migrated through its first census's version less one
// (openMigratedTestStore), and it walks as the one database did: before each census it applies the
// migrations below that census's version that it has not applied, so each census is still taken on
// a database carrying exactly the shipped migrations below its own. Every census is in exactly one
// run, and a run applies each migration once.
//
// Each census takes the shipped set as the test binary loaded it once (shippedMigrations), cut
// after the census's own migration (censusOf). Load reads each file alone and orders the set by
// version, so a load of the files through that version, what a binary built then carries
// (migrationsThrough), is exactly that cut; loaded again for each census, as a load of those files,
// it cost 1.09 ms per shipped migration through the census's version under -race, about 75 s of
// CPU over the walk.
//
// Each run holds as many censuses as the others, but the last, which holds the rest. With the runs
// at once, in an issue pod under -race, a step (a census and the migrations a run applies before
// it) took about a second at any version, so runs of as many censuses take about as long: the
// eight ended between 37 s and 43 s.
//
// Each run asks the ladder for its template before it waits for the others (t.Parallel), so the
// asks come in version order and each template is built from the one of the run before; asked
// once the runs start, in whatever order they start, a template could be built from an empty
// database, applying the history again. A set that declares no census fails before any run starts.
// answered counts the censuses of every run, and is read once they have all ended: when no run
// failed, it is every census the set declares, so a census no run took fails the test.
func TestEveryShippedCensusAnswersAtTheSchemaBeforeItsMigration(t *testing.T) {
	t.Parallel()
	shipped := shippedMigrations(t)
	// censused is the index in shipped of each migration that declares a census.
	var censused []int
	for i, migration := range shipped {
		if migration.Census != "" {
			censused = append(censused, i)
		}
	}
	if len(censused) == 0 {
		t.Fatal("the set declares no census")
	}
	var answered atomic.Int64
	t.Run("runs", func(t *testing.T) {
		for run := range slices.Chunk(censused, max(1, (len(censused)+storeTestParallelism-1)/storeTestParallelism)) {
			first, last := shipped[run[0]], shipped[run[len(run)-1]]
			t.Run(fmt.Sprintf("%d-%d", first.Version, last.Version), func(t *testing.T) {
				migratedTemplates.template(t, adminDatabaseURL(t), first.Version-1)
				t.Parallel()
				ctx := context.Background()
				store := openMigratedTestStore(t, first.Version-1)
				url := store.Pool.Config().ConnString()
				through := first.Version - 1
				for _, i := range run {
					migration := shipped[i]
					migrateAbove(t, store, through, migration.Version-1)
					through = migration.Version - 1
					report, err := censusOf(ctx, pgmigrate.Locking{}, url, shipped[:i+1:i+1], pgmigrate.CensusOptions{})
					if err != nil {
						t.Fatalf("census of %s: %v", migration.CensusName, err)
					}
					if len(report.Pending) != 1 || report.Pending[0].Count == nil || report.Refused() {
						t.Errorf("%s did not answer one integer at schema %d:\n%s", migration.CensusName, migration.Version-1, reportText(report))
					}
					answered.Add(1)
				}
			})
		}
	})
	if got := answered.Load(); !t.Failed() && got != int64(len(censused)) {
		t.Fatalf("the runs answered %d censuses, but the set declares %d", got, len(censused))
	}
}

// A census is taken before every migration of its release applies, so one that reads what an
// earlier migration of the same release creates refuses every deploy of that release. The test
// cannot know where releases split, so every census that reads what a migration from
// censusRequiredFrom on creates names that migration: the author's word that it ships first.
func TestEveryShippedCensusNamesTheNewMigrationsItReads(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := openEmptyTestStore(t)
	conn, err := pgx.ConnectConfig(ctx, store.Pool.Config().ConnConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close(context.Background()) })
	if err := pgmigratetest.CheckCensusNamesTheMigrationsItReads(ctx, conn, migrationFiles, "migrations", censusRequiredFrom); err != nil {
		t.Fatal(err)
	}
}

// The check finds the pair: 0002 adds things.note and 0003's census counts the rows its check on
// note would refuse. A release carrying both refuses every deploy, so the check names the column
// and both files until the census names 0002, and a census that reads only what 0001 made, older
// than the rule's first number, needs nothing.
func TestTheCensusPairCheckNamesACensusReadingWhatANewMigrationCreates(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	set := fstest.MapFS{
		"migrations/0001_things.up.sql":          censusBase["migrations/0001_things.up.sql"],
		"migrations/0002_things_note.up.sql":     {Data: []byte("alter table things add column note text")},
		"migrations/0002_things_note.census.sql": {Data: []byte("-- a new nullable column: no row can violate it\nselect count(*) from things where kind = 'never'")},
		"migrations/0003_note_check.up.sql":      {Data: []byte("alter table things add constraint note_check check (note <> '')")},
		"migrations/0003_note_check.census.sql":  {Data: []byte("select count(*) from things where note = ''")},
	}
	check := func() error {
		store := openEmptyTestStore(t)
		conn, err := pgx.ConnectConfig(ctx, store.Pool.Config().ConnConfig)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close(context.Background()) })
		return pgmigratetest.CheckCensusNamesTheMigrationsItReads(ctx, conn, set, "migrations", 2)
	}
	err := check()
	if err == nil || !strings.Contains(err.Error(), "census 0003_note_check.census.sql reads things.note, which 0002_things_note.up.sql creates") {
		t.Fatalf("CheckCensusNamesTheMigrationsItReads = %v, want it to name 0003's census, things.note and 0002", err)
	}
	set["migrations/0003_note_check.census.sql"] = &fstest.MapFile{Data: []byte("-- note is 0002_things_note's, which ships in an earlier release\nselect count(*) from things where note = ''")}
	if err := check(); err != nil {
		t.Errorf("with 0002 named: %v", err)
	}
}

// A migration that renames a table or a column, or gives a column a new type, keeps the catalog
// row it changes, but a census reading the new name or type reads what the database does not have
// before it, as surely as one reading what a migration creates: a release carrying both refuses
// every deploy. The check names the census, what it reads and the migration until the census
// names that migration.
func TestTheCensusPairCheckNamesACensusReadingWhatANewMigrationRenamesOrRetypes(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for name, tc := range map[string]struct{ change, check, census, want string }{
		"a renamed column": {
			change: "alter table things rename column kind to category",
			check:  "alter table things add constraint category_check check (category <> 'bad')",
			census: "select count(*) from things where category = 'bad'",
			want:   "census 0003_check.census.sql reads things.category, which 0002_change.up.sql renames from things.kind",
		},
		"a renamed table": {
			change: "alter table things rename to items",
			check:  "alter table items add constraint kind_check check (kind <> 'bad')",
			census: "select count(*) from items where kind = 'bad'",
			want:   "census 0003_check.census.sql reads items.kind, which 0002_change.up.sql renames from things.kind",
		},
		"a column given a new type": {
			change: "alter table things alter column id type text",
			check:  "alter table things add constraint id_check check (id <> 'x')",
			census: "select count(*) from things where id = 'x'",
			want:   "census 0003_check.census.sql reads things.id, which 0002_change.up.sql gives a new type",
		},
		"a renamed and retyped column": {
			change: "alter table things rename column kind to category; alter table things alter column category type varchar",
			check:  "alter table things add constraint category_check check (category <> 'bad')",
			census: "select count(*) from things where category = 'bad'",
			want:   "census 0003_check.census.sql reads things.category, which 0002_change.up.sql renames from things.kind and gives a new type",
		},
	} {
		t.Run(name, func(t *testing.T) {
			set := fstest.MapFS{
				"migrations/0001_things.up.sql":     censusBase["migrations/0001_things.up.sql"],
				"migrations/0002_change.up.sql":     {Data: []byte(tc.change)},
				"migrations/0002_change.census.sql": {Data: []byte("-- renames and retypes no row\nselect 0")},
				"migrations/0003_check.up.sql":      {Data: []byte(tc.check)},
				"migrations/0003_check.census.sql":  {Data: []byte(tc.census)},
			}
			check := func() error {
				store := openEmptyTestStore(t)
				conn, err := pgx.ConnectConfig(ctx, store.Pool.Config().ConnConfig)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { conn.Close(context.Background()) })
				return pgmigratetest.CheckCensusNamesTheMigrationsItReads(ctx, conn, set, "migrations", 2)
			}
			if err := check(); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("CheckCensusNamesTheMigrationsItReads = %v, want it to say %q", err, tc.want)
			}
			set["migrations/0003_check.census.sql"] = &fstest.MapFile{Data: []byte("-- reads what 0002_change leaves, which ships in an earlier release\n" + tc.census)}
			if err := check(); err != nil {
				t.Errorf("with 0002 named: %v", err)
			}
		})
	}
}

// migrationsThrough is the embedded set's files numbered up to version: what a binary built when
// version was the newest migration would carry.
func migrationsThrough(t *testing.T, version int) fstest.MapFS {
	t.Helper()
	entries, err := fs.ReadDir(migrationFiles, "migrations")
	if err != nil {
		t.Fatal(err)
	}
	set := fstest.MapFS{}
	for _, entry := range entries {
		digits, _, _ := strings.Cut(entry.Name(), "_")
		number, err := strconv.Atoi(digits)
		if err != nil {
			t.Fatalf("%s: %v", entry.Name(), err)
		}
		if number > version {
			continue
		}
		data, err := migrationFiles.ReadFile("migrations/" + entry.Name())
		if err != nil {
			t.Fatal(err)
		}
		set["migrations/"+entry.Name()] = &fstest.MapFile{Data: data}
	}
	return set
}

// holdLock opens a connection of its own to store's database and takes mode on table in a
// transaction that lasts until the test ends, returning the holder's backend pid.
func holdLock(t *testing.T, store *Store, table, mode string) uint32 {
	t.Helper()
	ctx := context.Background()
	holder, err := pgx.ConnectConfig(ctx, store.Pool.Config().ConnConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { holder.Close(context.Background()) })
	held, err := holder.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { held.Rollback(context.Background()) })
	if _, err := held.Exec(ctx, "lock table "+table+" in "+mode+" mode"); err != nil {
		t.Fatal(err)
	}
	return holder.PgConn().PID()
}

// oldTransaction is the LongTransaction of a census whose holder must be old. It is short because
// the test waits until the holder's transaction reads older than it on the database's clock
// (waitUntilOpenFor) before it takes the census, which reads that transaction older still: so no
// verdict that reads only the holders' refusals depends on how short it is. A verdict on every
// transaction the census lists keeps a longer bound
// (TestCensusRefusesALockHeldOnATouchedTableByAnOldTransaction says why).
const oldTransaction = 100 * time.Millisecond

// waitUntilOpenFor waits until the transaction of the backend pid has been open at least open on
// the database's clock, clock_timestamp() - xact_start, read afresh from pg_stat_activity, which is
// how the census reads a transaction's age. The transaction is open when it is called, so a pid
// that shows no transaction start, or no row, fails the test at once.
func waitUntilOpenFor(t *testing.T, store *Store, pid uint32, open time.Duration) {
	t.Helper()
	ctx := context.Background()
	testwait.Until(t, fmt.Sprintf("the transaction of pid %d to be open %s on the database's clock", pid, open), func() (time.Duration, bool) {
		var age *time.Duration
		if err := store.Pool.QueryRow(ctx, "select clock_timestamp() - xact_start from pg_stat_activity where pid = $1", pid).Scan(&age); err != nil {
			t.Fatalf("read the transaction start of pid %d: %v", pid, err)
		}
		if age == nil {
			t.Fatalf("pid %d shows no transaction start, so its transaction never reads old", pid)
		}
		return *age, *age >= open
	})
}

// waitUntilAloneAndOpenFor closes every connection of store's pool, each idle, and waits until the
// backend pid is the one client session of store's database and its transaction has been open at
// least open on the database's clock, read as waitUntilOpenFor reads it. It reads pg_stat_activity
// on a connection of its own to the server's admin database (adminDatabaseURL), a session of
// another database, which no census of store's database lists. Until the test uses the pool again,
// the pool holds no session of the database, so no idle connection of it can show a census a
// transaction of its own (TestCensusRefusesALockHeldOnATouchedTableByAnOldTransaction says how one
// can).
func waitUntilAloneAndOpenFor(t *testing.T, store *Store, pid uint32, open time.Duration) {
	t.Helper()
	ctx := context.Background()
	for _, conn := range store.Pool.AcquireAllIdle(ctx) {
		if err := conn.Hijack().Close(ctx); err != nil {
			t.Fatalf("close a connection of the store's pool: %v", err)
		}
	}
	admin := adminDatabaseURL(t)
	reader, err := pgx.Connect(ctx, admin.String())
	if err != nil {
		t.Fatalf("connect to the admin database: %v", err)
	}
	defer reader.Close(ctx)
	database := store.Pool.Config().ConnConfig.Database
	what := fmt.Sprintf("pid %d to be the one client session of its database, its transaction open %s on the database's clock", pid, open)
	testwait.Until(t, what, func() (string, bool) {
		var clients []uint32
		var age *time.Duration
		if err := reader.QueryRow(ctx, `select coalesce(array_agg(pid order by pid) filter (where backend_type = 'client backend'), '{}'),
				max(clock_timestamp() - xact_start) filter (where pid = $2)
			from pg_stat_activity where datname = $1`, database, pid).Scan(&clients, &age); err != nil {
			t.Fatalf("read the client sessions of the database: %v", err)
		}
		if !slices.Contains(clients, pid) || age == nil {
			t.Fatalf("pid %d shows no transaction start in its database (client sessions %v), so its transaction never reads old", pid, clients)
		}
		return fmt.Sprintf("client sessions %v, the transaction of pid %d open %s", clients, pid, *age), len(clients) == 1 && *age >= open
	})
}

// A session that has held a lock on a touched table for longer than the bound refuses, naming the
// session; the same hold on a table no pending migration touches does not, and the census lists
// that holder alone with the long transactions. Each census is taken once its holder reads older
// than its bound on the database's clock.
//
// Before the first census the test closes the connections of its store's pool and waits until the
// holder is the one client session of the database (waitUntilAloneAndOpenFor). An idle session runs
// a transaction of its own while it catches up on the shared invalidation messages that DDL in any
// database of the server queues (ProcessCatchupInterrupt, sinval.c), and pg_stat_activity shows
// that session idle with a transaction start at the start of its last statement (StartTransaction,
// xact.c). So, beside such a load, a census listed the pool's connection, idle since create table
// untouched, as a transaction open longer than the bound beside the holder. The census lists such
// a session by design, since an idle session can hold a transaction that a migration waits for
// (TestCensusListsAnIdleSessionHeldInATransactionByNotificationsItDoesNotRead), so the test leaves
// the database no client session but the holder.
//
// The first census keeps a bound of a second, since its verdict reads every transaction open on
// the test's database, and an autovacuum worker visits a database soon after it is created: at
// oldTransaction, 4 of 200 runs in an issue pod beside a load of DDL listed a worker that had been
// open 113 to 215 ms beside the holder. The second census reads only refusals, which
// an autovacuum worker's age does not cause, so it takes oldTransaction.
func TestCensusRefusesALockHeldOnATouchedTableByAnOldTransaction(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, url := migratedToOne(t)
	if _, err := store.Pool.Exec(ctx, "create table untouched (id integer)"); err != nil {
		t.Fatal(err)
	}
	untouched := holdLock(t, store, "untouched", "access share")
	waitUntilAloneAndOpenFor(t, store, untouched, time.Second)
	report, err := census(ctx, url, withCheck("select 0"), pgmigrate.CensusOptions{LongTransaction: time.Second})
	if err != nil {
		t.Fatalf("census: %v", err)
	}
	if report.Refused() {
		t.Fatalf("a hold on an untouched table refused: %v", refusals(report))
	}
	if len(report.LongTransactions) != 1 || report.LongTransactions[0].PID != untouched {
		t.Errorf("long transactions = %v, want the holder reported, pid %d, and no other", report.LongTransactions, untouched)
	}
	pid := holdLock(t, store, "things", "access share")
	waitUntilOpenFor(t, store, pid, oldTransaction)
	report, err = census(ctx, url, withCheck("select 0"), pgmigrate.CensusOptions{LongTransaction: oldTransaction})
	if err != nil {
		t.Fatalf("census: %v", err)
	}
	if got := refusals(report); len(got) != 1 || !strings.Contains(got[0], "pid "+strconv.FormatUint(uint64(pid), 10)) || !strings.Contains(got[0], "has held a lock on things for") {
		t.Errorf("refusals = %v, want one naming pid %d", got, pid)
	}
}

// A holder's refusal carries its diagnosis, read when the census refused: its state, transaction
// start, xid, wait and query from pg_stat_activity, and every lock it holds from pg_locks. The
// query is printed with its literals taken out, so a value it carries never reaches the report.
func TestCensusRefusesALockHolderWithItsDiagnosis(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, url := migratedToOne(t)
	holder, err := pgx.ConnectConfig(ctx, store.Pool.Config().ConnConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { holder.Close(context.Background()) })
	held, err := holder.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { held.Rollback(context.Background()) })
	const sentinel = "ghp_SENTINEL_IN_A_HOLDERS_QUERY_5d1c"
	if _, err := held.Exec(ctx, "select count(*) from things where kind = '"+sentinel+"'"); err != nil {
		t.Fatal(err)
	}
	waitUntilOpenFor(t, store, holder.PgConn().PID(), oldTransaction)
	report, err := census(ctx, url, withCheck("select 0"), pgmigrate.CensusOptions{LongTransaction: oldTransaction})
	if err != nil {
		t.Fatalf("census: %v", err)
	}
	pid := "pid " + strconv.FormatUint(uint64(holder.PgConn().PID()), 10)
	got := refusals(report)
	if len(got) != 1 {
		t.Fatalf("refusals = %v, want the one old holder", got)
	}
	for _, want := range []string{
		"has held a lock on things for ",
		"; diagnosis of " + pid + ", read when refused: state idle in transaction, xact_start 20",
		", backend_xid none, wait_event Client/ClientRead, query \"select count(*) from things where kind = ?\"; its locks: ",
		"relation things AccessShareLock granted",
		"virtualxid ExclusiveLock granted",
	} {
		if !strings.Contains(got[0], want) {
			t.Errorf("refusal lacks %q:\n%s", want, got[0])
		}
	}
	if out := reportText(report); strings.Contains(out, sentinel) {
		t.Errorf("the report prints a literal of the holder's query:\n%s", out)
	}
}

// A foreign key an earlier pending migration adds is not in the catalog yet, but the migrations
// apply in order at boot, so a later one's rows reach through it. Here 0002 gives things a key to
// parent that cascades, and 0003 deletes from parent: an old transaction holding things refuses
// 0003 as well as 0002, which names things itself. 0002 adds the key in each form a migration
// writes it: in an alter table, inside a DO block, and behind the usual guard on pg_constraint.
// Each form has a database of its own, so the three run at once.
func TestCensusFollowsAForeignKeyAnEarlierPendingMigrationAdds(t *testing.T) {
	t.Parallel()
	for name, adds := range map[string]string{
		"in an alter table": "alter table things add column parent_id integer references parent on delete cascade",
		"inside a DO block": "do $$ begin alter table things add column parent_id integer references parent on delete cascade; end $$",
		"behind a guard in a DO block": `alter table things add column parent_id integer;
			do $$ begin
				if not exists (select 1 from pg_constraint where conname = 'things_parent') then
					alter table things add constraint things_parent foreign key (parent_id) references parent on delete cascade;
				end if;
			end $$`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			store, url := migratedToOne(t)
			if _, err := store.Pool.Exec(ctx, "create table parent (id integer primary key)"); err != nil {
				t.Fatal(err)
			}
			set := fstest.MapFS{
				"migrations/0001_things.up.sql":        censusBase["migrations/0001_things.up.sql"],
				"migrations/0002_things_parent.up.sql": {Data: []byte(adds)},
				"migrations/0003_parent_purge.up.sql":  {Data: []byte("delete from parent where id < 0")},
			}
			holder := holdLock(t, store, "things", "access share")
			pid := "pid " + strconv.FormatUint(uint64(holder), 10)
			waitUntilOpenFor(t, store, holder, oldTransaction)
			report, err := census(ctx, url, set, pgmigrate.CensusOptions{LongTransaction: oldTransaction})
			if err != nil {
				t.Fatalf("census: %v", err)
			}
			if got := refusals(report); !slices.ContainsFunc(got, func(r string) bool {
				return strings.HasPrefix(r, "0003_parent_purge.up.sql: "+pid) && strings.Contains(r, "has held a lock on things")
			}) {
				t.Errorf("refusals = %v, want one for 0003 naming %s on things", got, pid)
			}
			if out := reportText(report); !strings.Contains(out, "census: 0003_parent_purge.up.sql touches things through a foreign key with parent: ") {
				t.Errorf("report:\n%s", out)
			}
		})
	}
}

// censusWaitingOnALock takes the census of set on url, under the zero Locking (census), on a
// goroutine of its own, while the test holds the one table lock it waits for. It reads when that
// wait began, on the database's clock (lockWaitBegan), and answers the census's report and how long
// that wait lasted at least: from its start to the census's return (waitedSince).
func censusWaitingOnALock(t *testing.T, store *Store, url string, set fs.FS) (*pgmigrate.Report, time.Duration) {
	t.Helper()
	type taken struct {
		report *pgmigrate.Report
		err    error
	}
	done := make(chan taken, 1)
	go func() {
		report, err := census(context.Background(), url, set, pgmigrate.CensusOptions{})
		done <- taken{report, err}
	}()
	began := lockWaitBegan(t, store, "relation", func() bool { return len(done) > 0 })
	got := testwait.Receive(t, "the census waiting on the lock the test holds to return", done)
	waited := waitedSince(t, store, began)
	if got.err != nil {
		t.Fatalf("census: %v (after its wait of %s)", got.err, waited.Round(time.Millisecond))
	}
	return got.report, waited
}

// A touched table the census cannot read within the lock timeout - another session holds ACCESS
// EXCLUSIVE on it, which every read of its size or rows waits behind - refuses naming the table,
// the SQLSTATE and the holder, and the census still finishes its report: the wait gave up inside a
// savepoint, so it left the transaction usable.
//
// The census reads under production's lock_timeout, 5 s, the zero Locking's that census gives it.
// Under a shorter one a census whose read gives up sooner passes - one that sets a
// shorter lock_timeout after its own, reads NOWAIT, or bounds the read by anything else short of
// 5 s - and no assertion that ends sooner fails on each of those. So the test waits out the 5 s:
// the refusal names 5s, and the census's wait for things lasts at
// least 5 s on the database's clock, from the start pg_locks gives it to the census's return
// (censusWaitingOnALock), which each of those fails. The wall clock from the census's start would
// not do: where the census is the test binary's first parse, it holds the compile of the census's
// WebAssembly parser (pgmigrate's TestMain describes it), which took 13 s under -race in this pod.
// The test holds the one lock the census waits for until the census has returned, so the refusal
// is the server's 55P03 at that bound however slowly the server runs.
func TestCensusRefusesATouchedTableItCannotReadWithinTheLockTimeout(t *testing.T) {
	t.Parallel()
	store, url := migratedToOne(t)
	pid := holdLock(t, store, "things", "access exclusive")
	report, waited := censusWaitingOnALock(t, store, url, withCheck("select 0"))
	if waited < pgmigrate.LockTimeout {
		t.Errorf("the census's wait for things lasted %s on the database's clock, short of the %s lock_timeout it waits under: something shorter ended that wait",
			waited.Round(time.Millisecond), pgmigrate.LockTimeout)
	}
	if got := refusals(report); len(got) != 1 || !strings.Contains(got[0], "could not read things within 5s (SQLSTATE 55P03)") || !strings.Contains(got[0], "pid "+strconv.FormatUint(uint64(pid), 10)) {
		t.Errorf("refusals = %v, want one naming the table, 55P03 and pid %d", got, pid)
	}
	out := reportText(report)
	if !strings.Contains(out, "touches things: not read, its lock was not granted within 5s") || !strings.Contains(out, "census: transactions open longer than 1m0s, or of an age the census cannot see: none") {
		t.Errorf("report:\n%s", out)
	}
}

// A migration that writes rows also locks the tables its foreign keys connect, though it names
// none of them: deleting an ask cascades into ask_followers and user_ask_snooze and checks
// comments and artifact_reviews for rows that still reference it. The census reads those tables
// from the catalog and checks them as it checks a table the migration names. Here a scratch 0056
// deletes an ask with a follower, against the real set at 0055: an old transaction holding a row
// of ask_followers refuses it, and so does a session holding ask_followers in ACCESS EXCLUSIVE,
// since at boot the migration's cascade would wait on either until its lock timeout.
func TestCensusChecksTheTablesAForeignKeyReachesFromARowTheMigrationWrites(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := openMigratedTestStore(t, 55)
	for _, statement := range []string{
		`insert into projects (key, name) values ('CORE', 'Core')`,
		`insert into issues (key, project_key, number, title, created_by, rank) values ('CORE-1', 'CORE', 1, 'Spec', '{"kind":"session","id":"s"}', 'U')`,
		`insert into asks (issue_key, author, question) values ('CORE-1', '{"kind":"session","id":"s"}', 'scratch?')`,
		`insert into ask_followers (ask_id, session_id) select id, 's' from asks`,
	} {
		if _, err := store.Pool.Exec(ctx, statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	set := migrationsThrough(t, 55)
	set["migrations/0056_scratch_delete.up.sql"] = &fstest.MapFile{Data: []byte("delete from asks where question = 'scratch?';")}
	set["migrations/0056_scratch_delete.census.sql"] = &fstest.MapFile{Data: []byte("select 0")}
	url := store.Pool.Config().ConnString()

	holder, err := pgx.ConnectConfig(ctx, store.Pool.Config().ConnConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { holder.Close(context.Background()) })
	held, err := holder.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := held.Exec(ctx, "update ask_followers set since = now()"); err != nil {
		t.Fatal(err)
	}
	waitUntilOpenFor(t, store, holder.PgConn().PID(), oldTransaction)
	report, err := census(ctx, url, set, pgmigrate.CensusOptions{LongTransaction: oldTransaction})
	if err != nil {
		t.Fatalf("census: %v", err)
	}
	pid := "pid " + strconv.FormatUint(uint64(holder.PgConn().PID()), 10)
	if got := refusals(report); len(got) != 1 || !strings.HasPrefix(got[0], "0056_scratch_delete.up.sql: "+pid) || !strings.Contains(got[0], "has held a lock on ask_followers for") {
		t.Errorf("refusals = %v, want one for 0056 naming %s on ask_followers", got, pid)
	}
	out := reportText(report)
	for _, table := range []string{"ask_followers", "user_ask_snooze", "comments", "artifact_reviews"} {
		if !strings.Contains(out, "census: 0056_scratch_delete.up.sql touches "+table+" through a foreign key with asks: ") {
			t.Errorf("report lacks %s, reached from asks:\n%s", table, out)
		}
	}
	if err := held.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	// The second census waits for the lock the test holds on ask_followers under production's
	// lock_timeout, 5 s, for the reason TestCensusRefusesATouchedTableItCannotReadWithinTheLockTimeout
	// gives: no assertion that ends sooner fails on every census whose read gives up sooner. So it
	// waits out the 5 s, and its wait lasts at least that on the
	// database's clock (censusWaitingOnALock). The test holds that one lock until the census has
	// returned, so the refusal is the server's 55P03 at that bound however slowly the server runs.
	// The first census waited for no lock: the row lock the old transaction held leaves every read
	// of the census through.
	exclusive := "pid " + strconv.FormatUint(uint64(holdLock(t, store, "ask_followers", "access exclusive")), 10)
	report, waited := censusWaitingOnALock(t, store, url, set)
	if waited < pgmigrate.LockTimeout {
		t.Errorf("the census's wait for ask_followers lasted %s on the database's clock, short of the %s lock_timeout it waits under: something shorter ended that wait",
			waited.Round(time.Millisecond), pgmigrate.LockTimeout)
	}
	if got := refusals(report); len(got) != 1 || !strings.Contains(got[0], "could not read ask_followers within 5s (SQLSTATE 55P03)") || !strings.Contains(got[0], exclusive) {
		t.Errorf("refusals = %v, want one naming ask_followers, 55P03 and %s", got, exclusive)
	}
}

// On a database carrying every migration the census has nothing pending and passes.
func TestCensusOnAMigratedDatabaseHasNothingPending(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := openMigratedTestStore(t, latestVersion)
	report, err := Census(ctx, store.Pool.Config().ConnString())
	if err != nil {
		t.Fatalf("census: %v", err)
	}
	out := reportText(report)
	if report.Refused() || len(report.Pending) != 0 || !strings.Contains(out, "no pending migration") || !strings.HasSuffix(strings.TrimSpace(out), "census: ok") {
		t.Errorf("report:\n%s", out)
	}
}
