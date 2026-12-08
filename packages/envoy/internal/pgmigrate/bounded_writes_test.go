package pgmigrate

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/sjawhar/envoy/internal/testpg/testdb"
	"github.com/sjawhar/envoy/internal/testwait"
)

// boundedWritesFixtureSQL is the database the bounded-write census tests judge their rows against.
// tuples is graph_tuples as 20261109013400 creates it, with the unique index on md5(to_id) that an
// attribute's insert names as its conflict target, a unique tag that tuple_tags references, and a
// trigger, tuples_noop, which is not on reviewedTriggers: the census refuses tuples for it unless
// a test reviews it for its own census (tuplesTriggerReviewed). nodes holds a two-column primary
// key, as graph_nodes does, and ruled a rule. Each holds rows, so each is above the one-byte limit
// the tests run the census under (censusOf).
const boundedWritesFixtureSQL = `
create table schema_migrations (version bigint primary key);
insert into schema_migrations (version) values (1);
create table tuples (
  seq bigserial primary key,
  from_kind text not null,
  from_id text not null,
  kind text not null,
  to_kind text not null,
  to_id text not null,
  at timestamptz not null,
  who jsonb not null,
  source_event bigint not null,
  legacy_source_seq bigint,
  asserted boolean not null default true,
  tag text unique
);
create unique index tuples_once on tuples (from_kind, from_id, kind, to_kind, to_id, source_event, asserted)
  where to_kind <> 'value' and source_event <> 0;
create unique index tuples_value_once on tuples (from_kind, from_id, kind, md5(to_id), source_event, asserted)
  where to_kind = 'value' and source_event <> 0;
create table tuple_tags (id int primary key, tag text references tuples (tag));
create function tuples_noop() returns trigger language plpgsql as $$ begin return null; end $$;
create trigger tuples_noop after insert or update on tuples for each row execute function tuples_noop();
create table nodes (kind text not null, id text not null, state text not null, made_at timestamptz, primary key (kind, id));
create table ruled (id int primary key, note text);
create rule ruled_also as on update to ruled do also select 1;
insert into tuples (from_kind, from_id, kind, to_kind, to_id, at, who, source_event)
  select 'issue', 'n' || g, 'part_of', 'issue', 'm' || g, now(), '{}', g from generate_series(1, 100) g;
insert into nodes select 'issue', 'n' || g, 'open', now() from generate_series(1, 100) g;
insert into ruled select g, 'x' from generate_series(1, 10) g;
`

// boundedWritesDatabase connects to a database of the test's own, loaded with
// boundedWritesFixtureSQL (fixtureDatabase).
func boundedWritesDatabase(t *testing.T, ctx context.Context) *pgx.Conn {
	t.Helper()
	return fixtureDatabase(t, ctx, "pgmigrate_bounded", "bounded-write tests", boundedWritesFixtureSQL)
}

// tupleColumns are the columns of tuples an insert of the tests gives, the rest taking their
// defaults.
const tupleColumns = "insert into tuples (from_kind, from_id, kind, to_kind, to_id, at, who, source_event) values "

// boundedInsert is an insert into tuples of one literal row, the statement a refused row sets
// beside what refuses it.
const boundedInsert = tupleColumns + "('issue', 's1', 'part_of', 'issue', 't1', '2026-11-21T00:00:00Z', '{}', 1)"

// tableNamed is the census of the table name among entry's tables, ok false where it read none.
func tableNamed(entry MigrationCensus, name string) (TableCensus, bool) {
	for _, table := range entry.Tables {
		if table.Name == name && table.Through == "" {
			return table, true
		}
	}
	return TableCensus{}, false
}

// tuplesTriggerReviewed is reviewedTriggers with the fixture's trigger on tuples added, the list a
// census that admits tuples beside that trigger is given (censusReviewing): tuples_noop returns
// null and reads nothing. The list is that census's own, so a census of another test that runs
// meanwhile still refuses tuples for the trigger.
func tuplesTriggerReviewed() []reviewedTrigger {
	return append(slices.Clone(reviewedTriggers), reviewedTrigger{table: "tuples", trigger: "tuples_noop", bounded: "it returns null and reads no table"})
}

// A table above the limit is admitted for bounded writes, of each shape a seed of a large table
// takes: an insert of literal rows, a constant, a negative one, NULL, a cast of a constant to
// jsonb, now() and current_timestamp among its values; an insert with ON CONFLICT DO NOTHING and
// no target, and one whose target is an expression index's elements and predicate; an update by a
// one-column primary key in (…), by a two-column one (a, b) in ((…), …), by a = … and b = …, and
// by a key cast to the key's own type; and several bounded writes in one migration beside a SET
// LOCAL lock_timeout. Each table is above the one-byte limit, the census admits it with no
// refusal, counts the statements that touch it, names its enabled trigger, which the test reviews
// for its own census (tuplesTriggerReviewed), and the report prints the admission. Each migration
// then runs on the fixture, in a transaction the test rolls back, so no shape admitted here is one
// Postgres refuses.
func TestCensusAdmitsATableAboveTheLimitForEachBoundedWriteShape(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn := boundedWritesDatabase(t, ctx)
	reviewed := tuplesTriggerReviewed()
	for _, row := range []struct {
		name, sql, table string
		statements       int
	}{
		{"an insert of literal rows", tupleColumns +
			`('issue', 'a1', 'part_of', 'issue', 'b1', '2026-11-21T00:00:00Z', '{"kind":"person","id":"p1"}'::jsonb, -1),
			('issue', 'a2', 'title', 'value', 'A title', now(), '{}', 2),
			('issue', 'a3', 'status', 'value', 'open', current_timestamp, '{}', 3)`, "tuples", 1},
		{"an insert with on conflict do nothing and no target", tupleColumns +
			"('issue', 'n1', 'part_of', 'issue', 'm1', now(), '{}', 1) on conflict do nothing", "tuples", 1},
		{"an insert with on conflict on an expression index's target and predicate do nothing", tupleColumns +
			"('issue', 'a4', 'title', 'value', 'A title', now(), '{}', 4) on conflict (from_kind, from_id, kind, md5(to_id), source_event, asserted) where to_kind = 'value' and source_event <> 0 do nothing", "tuples", 1},
		{"an update by a one-column primary key in a list", "update tuples set asserted = false, legacy_source_seq = 7 where seq in (1, 2, 3)", "tuples", 1},
		{"an update by a two-column primary key in a list of rows", "update nodes as n set state = 'closed', made_at = now() where (kind, id) in (('issue', 'n1'), ('issue', 'n2'))", "nodes", 1},
		{"an update by each column of a two-column primary key", "update nodes set state = 'held' where kind = 'issue' and id = 'n3'", "nodes", 1},
		{"an update by a key cast to the key's type", "update tuples set asserted = true where seq = '5'::bigint", "tuples", 1},
		{"bounded writes beside a set local lock_timeout", "set local lock_timeout = '5s'; " + boundedInsert + "; update tuples set legacy_source_seq = 9 where seq = 4;", "tuples", 2},
	} {
		t.Run(row.name, func(t *testing.T) {
			pending := censusReviewing(t, ctx, conn, []string{row.sql}, reviewed)
			entry := pending[0]
			table, ok := tableNamed(entry, row.table)
			if !ok || !table.Exists || table.Bytes <= 1 {
				t.Fatalf("the census read %s as %+v (found %v); want it in the database and above the one-byte limit", row.table, table, ok)
			}
			if entry.TableSizeExemption != "" || entry.ConcurrentIndex || len(entry.Refusals) != 0 || table.BoundedWrites != row.statements {
				t.Fatalf("exemption %q, concurrent index %v, refusals %q, bounded writes %d; want no other exemption, no refusal and %s admitted for %d bounded writes",
					entry.TableSizeExemption, entry.ConcurrentIndex, entry.Refusals, table.BoundedWrites, row.table, row.statements)
			}
			var wantTriggers []string
			if row.table == "tuples" {
				wantTriggers = []string{"tuples_noop"}
			}
			if !slices.Equal(table.Triggers, wantTriggers) {
				t.Errorf("triggers %q, want %q", table.Triggers, wantTriggers)
			}
			var out strings.Builder
			(&Report{VersionTable: "schema_migrations", SchemaVersion: 1, TableLimit: 1, LongTransaction: CensusLongTransaction, Pending: pending}).Write(&out)
			if !strings.Contains(out.String(), "touches "+row.table+": ") || !strings.Contains(out.String(), ", above the 1 bytes limit, admitted for bounded writes: ") ||
				!strings.Contains(out.String(), "each an insert of at most 1,000 literal rows or an update of at most 1,000 rows by their primary key, so its rows were not counted; reviewed enabled triggers: ") {
				t.Errorf("report:\n%s", out.String())
			}
			for _, line := range strings.Split(out.String(), "\n") {
				if strings.Contains(line, "admitted for bounded writes") {
					t.Log(line)
				}
			}
			tx, err := conn.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = tx.Rollback(ctx) }()
			if _, err := tx.Exec(ctx, row.sql); err != nil {
				t.Fatalf("the admitted migration failed on the fixture: %v", err)
			}
		})
	}
}

// A bounded write after an earlier pending concurrent index build of the same table is admitted:
// the build is one non-unique index, which changes none of the keys, rules, row-level security,
// children and triggers the census judges the write by, so it does not count as a change of the
// table (changedBy), as an alter table does (TestCensusRefusesATableAboveTheLimitForEveryWriteThatIsNotBounded).
// A store's index migration numbered before a type migration of the same release is this case.
func TestCensusAdmitsABoundedWriteAfterAPendingConcurrentIndexOfItsTable(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn := boundedWritesDatabase(t, ctx)
	reviewed := tuplesTriggerReviewed()
	pending := censusReviewing(t, ctx, conn, []string{
		nonTransactionalMarker + "\ncreate index concurrently if not exists tuples_from_id on tuples (from_id)",
		boundedInsert,
	}, reviewed)
	if !pending[0].ConcurrentIndex || len(pending[0].Refusals) != 0 {
		t.Fatalf("the index build: concurrent index %v, refusals %q; want a concurrent index build the census admits", pending[0].ConcurrentIndex, pending[0].Refusals)
	}
	entry := pending[1]
	table, ok := tableNamed(entry, "tuples")
	if !ok || !table.Exists || table.Bytes <= 1 {
		t.Fatalf("the census read tuples as %+v (found %v); want it in the database and above the one-byte limit", table, ok)
	}
	if len(entry.Refusals) != 0 || table.BoundedWrites != 1 {
		t.Fatalf("the bounded insert after the index build: refusals %q, bounded writes %d; want tuples admitted for 1 bounded write", entry.Refusals, table.BoundedWrites)
	}
}

// A bounded write after an earlier pending migration that only adds a plain column to the same
// table, nullable with no default and no constraint, beside a SET LOCAL lock_timeout, is
// admitted: the column changes none of the keys, rules, row-level security, children and triggers
// the census judges the write by, so it does not count as a change of the table (changedBy). A
// column with a DEFAULT does count: an insert that leaves the column out runs its default for each
// row, as a trigger does, and the census does not read it, so the bounded write after it is
// refused, and the refusal names the earlier migration. The census exempts the earlier migration
// of both rows from the limit as catalog-only, so the default is all that tells them apart.
func TestCensusAdmitsABoundedWriteAfterAPendingPlainColumnOfItsTable(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn := boundedWritesDatabase(t, ctx)
	reviewed := tuplesTriggerReviewed()
	for _, row := range []struct {
		name, column string
		admitted     bool
	}{
		{"a nullable column with nothing on it", "set local lock_timeout = '5s'; alter table tuples add column extra text", true},
		{"a column with a default", "set local lock_timeout = '5s'; alter table tuples add column extra text default 'x'", false},
	} {
		t.Run(row.name, func(t *testing.T) {
			pending := censusReviewing(t, ctx, conn, []string{row.column, boundedInsert}, reviewed)
			if pending[0].TableSizeExemption != "set and alter table" || len(pending[0].Refusals) != 0 {
				t.Fatalf("the added column: exemption %q, refusals %q; want it exempt as set and alter table, with no refusal", pending[0].TableSizeExemption, pending[0].Refusals)
			}
			entry := pending[1]
			table, ok := tableNamed(entry, "tuples")
			if !ok || !table.Exists || table.Bytes <= 1 {
				t.Fatalf("the census read tuples as %+v (found %v); want it in the database and above the one-byte limit", table, ok)
			}
			if row.admitted {
				if len(entry.Refusals) != 0 || table.BoundedWrites != 1 {
					t.Fatalf("the bounded insert after the added column: refusals %q, bounded writes %d; want tuples admitted for 1 bounded write", entry.Refusals, table.BoundedWrites)
				}
				return
			}
			const says = "and the earlier pending migration 0002_row.up.sql touches tuples with more than bounded writes"
			if table.BoundedWrites != 0 || !refusalSays(entry, "tuples is ", aboveTheLimit, boundedWritesRule, says) {
				t.Fatalf("the bounded insert after the added column: bounded writes %d, refusals %q; want tuples refused on its size, saying %q", table.BoundedWrites, entry.Refusals, says)
			}
			t.Logf("%s: %q", entry.Migration.Name, entry.Refusals)
		})
	}
}

// A bounded write after an earlier pending catalog-only migration that adds, to another table, a
// column and a NOT VALID foreign key referencing the written table's primary key, and a column
// whose REFERENCES names the table alone and so its primary key, is admitted: the earlier
// migration touches the table only as the table its keys reference, each by primary-key columns,
// which an update may not set anyway, and Postgres's triggers for the keys are internal, so it
// does not count as a change of the table (changedBy). A key that references a unique column
// outside the primary key does count, since an update may set such a column, so the bounded write
// after it is refused and the refusal names the earlier migration. A key added with its
// validation is no catalog-only migration, and it counts as it did before the census read keys.
func TestCensusAdmitsABoundedWriteAfterAPendingForeignKeyToItsPrimaryKey(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn := boundedWritesDatabase(t, ctx)
	reviewed := tuplesTriggerReviewed()
	for _, row := range []struct {
		name, earlier, exemption string
		admitted                 bool
	}{
		{"not valid keys to the primary key",
			"set local lock_timeout = '5s'; alter table nodes add column tuple_seq bigint, add constraint nodes_tuple foreign key (tuple_seq) references tuples (seq) not valid, add column first_seq bigint references tuples",
			"set and alter table", true},
		{"a not valid key to a unique column outside the primary key",
			"set local lock_timeout = '5s'; alter table nodes add column tuple_tag text, add constraint nodes_tuple_tag foreign key (tuple_tag) references tuples (tag) not valid",
			"set and alter table", false},
		{"a validated key to the primary key",
			"set local lock_timeout = '5s'; alter table nodes add column tuple_seq bigint, add constraint nodes_tuple foreign key (tuple_seq) references tuples (seq)",
			"", false},
	} {
		t.Run(row.name, func(t *testing.T) {
			pending := censusReviewing(t, ctx, conn, []string{row.earlier, boundedInsert}, reviewed)
			if pending[0].TableSizeExemption != row.exemption || row.exemption != "" && len(pending[0].Refusals) != 0 {
				t.Fatalf("the foreign key: exemption %q, refusals %q; want exemption %q, with no refusal where it is exempt", pending[0].TableSizeExemption, pending[0].Refusals, row.exemption)
			}
			entry := pending[1]
			table, ok := tableNamed(entry, "tuples")
			if !ok || !table.Exists || table.Bytes <= 1 {
				t.Fatalf("the census read tuples as %+v (found %v); want it in the database and above the one-byte limit", table, ok)
			}
			if row.admitted {
				if len(entry.Refusals) != 0 || table.BoundedWrites != 1 {
					t.Fatalf("the bounded insert after the foreign key: refusals %q, bounded writes %d; want tuples admitted for 1 bounded write", entry.Refusals, table.BoundedWrites)
				}
				return
			}
			const says = "and the earlier pending migration 0002_row.up.sql touches tuples with more than bounded writes"
			if table.BoundedWrites != 0 || !refusalSays(entry, "tuples is ", aboveTheLimit, boundedWritesRule, says) {
				t.Fatalf("the bounded insert after the foreign key: bounded writes %d, refusals %q; want tuples refused on its size, saying %q", table.BoundedWrites, entry.Refusals, says)
			}
			t.Logf("%s: %q", entry.Migration.Name, entry.Refusals)
		})
	}
}

// A table above the limit stays refused wherever a statement of the migration that touches it is
// no bounded write, and the refusal names the shape that refused it: an insert whose rows a query
// gives, an update with no WHERE, an update by a column outside the primary key, a lock table
// beside a bounded insert, an insert of one row more than BoundedWriteRows, an update that sets a
// column of the primary key or one a foreign key references, an insert of a value that is no
// literal, an upsert, an update by a key compared with a constant that would cast the key, an
// update of a table with a rule, a bounded insert beside a DO block or after the migration's own
// SET of search_path, a bounded insert after an earlier pending migration that changes the table,
// and a bounded insert into a table whose enabled trigger is not on reviewedTriggers. The census
// reads each table above the one-byte limit; a refusal says the size, the rule and why the
// migration's writes are not bounded, and the table is not admitted.
func TestCensusRefusesATableAboveTheLimitForEveryWriteThatIsNotBounded(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn := boundedWritesDatabase(t, ctx)
	oversized := tupleColumns + strings.Repeat("('issue', 'o', 'part_of', 'issue', 'p', now(), '{}', 1), ", BoundedWriteRows) +
		"('issue', 'o', 'part_of', 'issue', 'p', now(), '{}', 1)"
	for _, row := range []struct {
		name       string
		migrations []string
		table      string
		says       string
	}{
		{"an insert … select", []string{"insert into tuples (from_kind, from_id, kind, to_kind, to_id, at, who, source_event) select from_kind, from_id, 'title', to_kind, to_id, at, who, source_event from tuples where seq = 1"},
			"tuples", "and an insert whose rows come from a query, not from a VALUES list, is not one"},
		{"an update with no where clause", []string{"update tuples set asserted = false"}, "tuples", "and an update with no WHERE clause is not one"},
		{"an update by a column that is not the primary key", []string{"update tuples set asserted = false where from_id = 'n1'"},
			"tuples", "and an update by from_id, which is not its primary key (seq), is not one"},
		{"a lock table beside a bounded insert", []string{"lock table tuples in share row exclusive mode; " + boundedInsert}, "tuples", "and lock table is not one"},
		{"an insert of one row more than the bound", []string{oversized},
			"tuples", fmt.Sprintf("and an insert of %s rows, above the %s a bounded write may hold, is not one", Thousands(BoundedWriteRows+1), Thousands(BoundedWriteRows))},
		{"an update that sets a primary key column", []string{"update tuples set seq = 1000 where seq = 1"}, "tuples", "and an update that sets seq, a column of its primary key (seq), is not one"},
		{"an update that sets a column a foreign key references", []string{"update tuples set tag = 'x' where seq = 1"}, "tuples", "and an update that sets tag, which a foreign key references, is not one"},
		{"an insert of a value that is no literal", []string{tupleColumns + "('issue', 'a', 'part_of', 'issue', 'b', now(), jsonb_build_object('kind', 'person'), 1)"},
			"tuples", "and an insert whose values hold something other than a literal (a constant, a cast of one, a SQL value function or a call of no argument of a pg_catalog function) is not one (row 1, column who)"},
		{"an insert with on conflict do update", []string{boundedInsert + " on conflict (tag) do update set asserted = false"}, "tuples", "and an insert whose ON CONFLICT does anything but DO NOTHING is not one"},
		{"an update by a key compared with a numeric constant", []string{"update tuples set asserted = false where seq = 1.5"},
			"tuples", "and an update whose key values are not literals its primary key's index is searched by"},
		{"an update of a table with a rule", []string{"update ruled set note = 'y' where id = 1"}, "ruled", "and ruled has a rule, which can run any statement in place of a write or beside it"},
		{"a bounded insert beside a DO block", []string{"do $$ begin end $$; " + boundedInsert}, "tuples", "and the migration runs a DO block, and the census cannot read what such a statement changes of the table before the writes run"},
		{"a bounded insert after the migration's own set of search_path", []string{"set local search_path = public; " + boundedInsert},
			"tuples", "and a statement of the migration can change what its names resolve to"},
		{"a bounded insert after an earlier pending migration that alters the table", []string{"alter table tuples enable row level security", boundedInsert},
			"tuples", "and the earlier pending migration 0002_row.up.sql touches tuples with more than bounded writes"},
		{"a bounded insert into a table whose enabled trigger is not on the reviewed list", []string{boundedInsert},
			"tuples", "and tuples has the enabled trigger tuples_noop, which is not on the census's reviewed list (reviewedTriggers)"},
	} {
		t.Run(row.name, func(t *testing.T) {
			pending := censusOf(t, ctx, conn, row.migrations)
			entry := pending[len(pending)-1]
			table, ok := tableNamed(entry, row.table)
			if !ok || !table.Exists || table.Bytes <= 1 {
				t.Fatalf("the census read %s as %+v (found %v); want it in the database and above the one-byte limit", row.table, table, ok)
			}
			if entry.TableSizeExemption != "" || table.BoundedWrites != 0 || !refusalSays(entry, row.table+" is ", aboveTheLimit, boundedWritesRule, row.says) {
				t.Fatalf("exemption %q, bounded writes %d, refusals %q; want %s refused on its size, saying %q", entry.TableSizeExemption, table.BoundedWrites, entry.Refusals, row.table, row.says)
			}
			t.Logf("%s: %q", entry.Migration.Name, entry.Refusals)
		})
	}
}

// storeMigrationsThrough is the version of 20261203165025_question_revisions_graph_tuples_triggers.
// The fixture holds the store's catalog through it with 20261203111020 pending, as production's
// database holds it, leaving graph_tuples the three question triggers (questionTriggers).
const storeMigrationsThrough = 20261203165025

// askWaitsOnPersonVersion is the version of 20261203111020_graph_supertags_ask_waits_on_person,
// which productionCatalog leaves pending in the store's catalog through 20261203165025, as
// production's database holds it.
const askWaitsOnPersonVersion = 20261203111020

// questionTriggers are the enabled triggers 20261203165025 leaves on graph_tuples, in the order the
// census names a table's triggers (boundedTableQuery sorts them by name). None is on
// reviewedTriggers, and each runs only for a copied_from tuple to an ask (its when clause).
var questionTriggers = []string{"graph_tuples_question_revisions_changed", "graph_tuples_question_revisions_deleted", "graph_tuples_question_revisions_inserted"}

// productionStore is a database of the test's own that holds the Dispatch store's catalog through
// 20261203165025 with 20261203111020 pending, as production's database holds it (productionCatalog).
type productionStore struct {
	conn *pgx.Conn
	// applied are the migrations the template's build applied and recorded, in version order.
	applied []Migration
	// askWaitsOnPerson is 20261203111020 as Load read it from the store's directory, which the
	// database has not applied.
	askWaitsOnPerson Migration
}

// productionTemplate is the database every test that calls productionCatalog copies: the Dispatch
// store's catalog through 20261203165025 with 20261203111020 pending, as production's database
// holds it. The first test of the binary that asks builds it (buildProductionTemplate), once, and
// a test that asks meanwhile waits for that build. runDroppingProductionTemplate, in TestMain,
// drops it once every test has ended, since a test that runs beside the one whose call built it
// can copy it until then, so no test's cleanup drops it and no test's t is kept.
var productionTemplate struct {
	once sync.Once
	// server is the URL of the postgres database of the server it is on (fixtureServer); name is
	// its own, set as soon as the database exists, so that a build that fails after that leaves no
	// database behind; err is why the build failed, which fails each test that asks.
	server, name string
	err          error
	// applied and askWaitsOnPerson are what the build answered (buildProductionTemplate), which
	// each productionStore holds.
	applied          []Migration
	askWaitsOnPerson Migration
}

// buildProductionTemplate builds productionTemplate on server, the URL of a server's postgres
// database, and answers what migrateProductionTemplate answers: the migrations it applied and
// 20261203111020, which it did not. It creates the database as a file copy of template1 with JIT
// off, as testdb.DatabaseOn creates a test's (docs/testing/a-database-a-go-test-creates.md),
// migrates it (migrateProductionTemplate), closes it to connections, since Postgres copies no
// database a session is connected to, and writes one line to stderr, with how long the build took.
// It has no test: the template outlives the test whose call builds it, so each connect and
// statement ends where a wait of TestMain gives up (testwait.MainGiveUpAt), which is no later than
// any test's.
func buildProductionTemplate(server string) (applied []Migration, askWaitsOnPerson Migration, err error) {
	p := &productionTemplate
	started := time.Now()
	end, bounded := testwait.MainGiveUpAt()
	ctx, cancel := context.Background(), func() {}
	if bounded {
		ctx, cancel = context.WithDeadline(ctx, end)
	}
	defer cancel()
	adminURL, err := testdb.WithConnectEnd(server, end, bounded)
	if err != nil {
		return nil, Migration{}, err
	}
	admin, err := pgx.Connect(ctx, adminURL)
	if err != nil {
		return nil, Migration{}, fmt.Errorf("connect to the server's postgres database: %w", err)
	}
	defer admin.Close(context.Background())
	name, err := testdb.NewDatabaseName("pgmigrate_production_template")
	if err != nil {
		return nil, Migration{}, err
	}
	if _, err := admin.Exec(ctx, "create database "+pgx.Identifier{name}.Sanitize()+" strategy file_copy"); err != nil {
		return nil, Migration{}, fmt.Errorf("create the template database %s: %w", name, err)
	}
	p.name = name
	if _, err := admin.Exec(ctx, testdb.WithoutJIT(name)); err != nil {
		return nil, Migration{}, fmt.Errorf("turn JIT off on the template database %s: %w", name, err)
	}
	applied, askWaitsOnPerson, err = migrateProductionTemplate(ctx, adminURL, name)
	if err != nil {
		return nil, Migration{}, fmt.Errorf("migrate the template database %s: %w", name, err)
	}
	if _, err := admin.Exec(ctx, "alter database "+pgx.Identifier{name}.Sanitize()+" with allow_connections false"); err != nil {
		return nil, Migration{}, fmt.Errorf("close the template database %s to connections: %w", name, err)
	}
	fmt.Fprintf(os.Stderr, "pgmigrate: built the production catalog's template %s, once for this test binary: applied %d of the store's migrations, through %d but %d, in %s\n",
		name, len(applied), storeMigrationsThrough, askWaitsOnPersonVersion, time.Since(started).Round(time.Millisecond))
	return applied, askWaitsOnPerson, nil
}

// migrateProductionTemplate migrates the database name on the server adminURL names, over a
// connection of its own that it closes before it returns, and answers the migrations it applied, in
// version order, and 20261203111020 as Load read it. It loads every migration of
// ../dispatch/store/migrations through 20261203165025, as Load reads the directory, except
// 20261203111020, and applies them in version order as the store's runner does. A transactional
// one runs through Exec in a transaction that records its version, a marked one through
// ExecNonTransactional and then the record, and ResetSession follows each, as the runner resets
// its connection. schema_migrations holds the versions alone, which is all RecordedVersions reads,
// so a census of the set reads 20261203111020 as its one pending migration. graph_tuples holds the
// three question triggers of 20261203165025 and no other enabled trigger.
func migrateProductionTemplate(ctx context.Context, adminURL, name string) (applied []Migration, askWaitsOnPerson Migration, err error) {
	server, err := url.Parse(adminURL)
	if err != nil {
		// url.Parse's own error quotes the URL, which carries a credential.
		return nil, Migration{}, errors.New("the server's URL does not parse")
	}
	conn, err := pgx.Connect(ctx, testdb.DatabaseURL(*server, name))
	if err != nil {
		return nil, Migration{}, fmt.Errorf("connect: %w", err)
	}
	defer conn.Close(context.Background())
	if _, err := conn.Exec(ctx, "create table schema_migrations (version bigint primary key)"); err != nil {
		return nil, Migration{}, fmt.Errorf("create schema_migrations: %w", err)
	}
	migrations, err := Load(os.DirFS("../dispatch/store"), "migrations")
	if err != nil {
		return nil, Migration{}, fmt.Errorf("load the store's migrations: %w", err)
	}
	for _, m := range migrations {
		if m.Version > storeMigrationsThrough {
			break
		}
		if m.Version == askWaitsOnPersonVersion {
			askWaitsOnPerson = m
			continue
		}
		const record = "insert into schema_migrations (version) values ($1)"
		if m.NonTransactional {
			err = ExecNonTransactional(ctx, conn, m, nil)
			if err == nil {
				_, err = conn.Exec(ctx, record, m.Version)
			}
		} else {
			err = pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
				if err := Exec(ctx, tx, m, nil); err != nil {
					return err
				}
				_, err := tx.Exec(ctx, record, m.Version)
				return err
			})
		}
		if err == nil {
			err = ResetSession(ctx, conn)
		}
		if err != nil {
			return nil, Migration{}, fmt.Errorf("apply %s: %w", m.Name, err)
		}
		applied = append(applied, m)
	}
	if askWaitsOnPerson.Name != "20261203111020_graph_supertags_ask_waits_on_person.up.sql" {
		return nil, Migration{}, fmt.Errorf("the store's migrations hold no 20261203111020_graph_supertags_ask_waits_on_person.up.sql (read %q)", askWaitsOnPerson.Name)
	}
	return applied, askWaitsOnPerson, nil
}

// runDroppingProductionTemplate runs the package's tests (run) and then, where a test made
// productionTemplate, drops it, a template whose build failed partway included. It drops it only
// once every test has ended, within the teardown's bound (testdb.TeardownDeadline), since go
// test's alarm ends with the tests, and the drop runs deferred, so a run that panics in TestMain
// still drops it. A drop that fails is written to stderr and fails a run that passed, so no
// template stays on the server unseen. A test binary that is killed, or whose test panics, ends
// before it: drop the template it names on stderr with `drop database <name> with (force)` when
// no run is going.
func runDroppingProductionTemplate(run func() int) (code int) {
	started := time.Now()
	defer func() {
		if err := dropProductionTemplate(testdb.TeardownDeadline(started)); err != nil {
			fmt.Fprintf(os.Stderr, "pgmigrate: drop the production catalog's template %s: %v\n", productionTemplate.name, err)
			if code == 0 {
				code = 1
			}
		}
	}()
	return run()
}

// dropProductionTemplate drops productionTemplate where a test made it, on a connection of its own
// to the server's postgres database, trying until bound (testdb.Drop).
func dropProductionTemplate(bound time.Time) error {
	p := &productionTemplate
	if p.name == "" {
		return nil
	}
	ctx, cancel := context.WithDeadline(context.Background(), bound)
	defer cancel()
	adminURL, err := testdb.WithConnectEnd(p.server, bound, true)
	if err != nil {
		return err
	}
	admin, err := pgx.Connect(ctx, adminURL)
	if err != nil {
		return fmt.Errorf("connect to the server's postgres database: %w", err)
	}
	defer admin.Close(context.Background())
	return testdb.Drop(ctx, admin, p.name)
}

// productionCatalog gives the test a database of its own that holds the Dispatch store's catalog
// through 20261203165025 with 20261203111020 pending, as production's database holds it: a file
// copy of productionTemplate (testdb.DatabaseOn), which the first test that asks builds and the
// test's cleanup drops, so a test that changes its catalog changes its own copy alone. It logs the
// copy's name and how long it took, so the run's -v output shows each test on a database of its
// own beside the template's one build.
func productionCatalog(t *testing.T, ctx context.Context) productionStore {
	t.Helper()
	server := fixtureServer(t, "DISPATCH_TEST_DATABASE_URL must be set to run the census's production-catalog tests")
	p := &productionTemplate
	p.once.Do(func() {
		p.server = server
		p.applied, p.askWaitsOnPerson, p.err = buildProductionTemplate(server)
	})
	if p.err != nil {
		t.Fatalf("build the production catalog's template: %v", p.err)
	}
	started := time.Now()
	conn := connect(t, ctx, testdb.DatabaseOn(t, server, p.name, "pgmigrate_production"))
	var copied string
	if err := conn.QueryRow(ctx, "select current_database()").Scan(&copied); err != nil {
		t.Fatalf("read the copy's name: %v", err)
	}
	t.Logf("copied the production catalog's template %s to %s, the test's own database, in %s", p.name, copied, time.Since(started).Round(time.Millisecond))
	return productionStore{conn: conn, applied: p.applied, askWaitsOnPerson: p.askWaitsOnPerson}
}

// migration is the applied migration of version, failing t where the store applied none.
func (s productionStore) migration(t *testing.T, version int) Migration {
	t.Helper()
	for _, m := range s.applied {
		if m.Version == version {
			return m
		}
	}
	t.Fatalf("the store applied no migration of version %d", version)
	return Migration{}
}

// census runs one census of the store, with the table limit at one byte, of the migrations
// productionCatalog applied and own, a case's migrations, in version order, and answers its report.
// The census reads every applied one as recorded, so own are its pending migrations, each read
// against the production catalog, and own's file names are the ones its refusals and report print.
// It takes the package's own reviewedTriggers, as production's census does.
func (s productionStore) census(t *testing.T, ctx context.Context, own ...Migration) *Report {
	t.Helper()
	migrations := append(slices.Clone(s.applied), own...)
	slices.SortFunc(migrations, func(a, b Migration) int { return a.Version - b.Version })
	report, err := Census(ctx, s.conn, migrations, "schema_migrations", CensusOptions{TableLimit: 1})
	if err != nil {
		t.Fatalf("census: %v", err)
	}
	if len(report.Pending) != len(own) {
		t.Fatalf("the census read %d pending migrations, want %d: %+v", len(report.Pending), len(own), report.Pending)
	}
	return report
}

// caseVersion is the version of a case's own migration: after 20261203165025, so it follows every
// migration production's catalog holds, as a migration written for it would.
const caseVersion = 20261208120000

// caseMigration is a case's own migration of sql, named name under caseVersion.
func caseMigration(name, sql string) Migration {
	return Migration{Version: caseVersion, Name: fmt.Sprintf("%d_%s.up.sql", caseVersion, name), SQL: sql}
}

// earlierCaseVersion is the version of a case's earlier pending migration: after 20261203165025
// and before caseVersion, so the census reads it as pending before the case's own migration.
const earlierCaseVersion = 20261208110000

// earlierMigration is a case's earlier pending migration of sql, named name under
// earlierCaseVersion.
func earlierMigration(name, sql string) Migration {
	return Migration{Version: earlierCaseVersion, Name: fmt.Sprintf("%d_%s.up.sql", earlierCaseVersion, name), SQL: sql}
}

// setUp runs each of statements on the store's own database, a case's change of the catalog the
// census reads, failing t where Postgres refuses one.
func (s productionStore) setUp(t *testing.T, ctx context.Context, statements ...string) {
	t.Helper()
	for _, statement := range statements {
		if _, err := s.conn.Exec(ctx, statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
}

// censusNotes is an ordinary table of no row, no index and no TOAST table, 0 bytes, so a write of
// it beside a safe insert is within the one-byte limit and the census judges graph_tuples alone.
const censusNotes = "create table census_notes (id integer, flag integer)"

// censusKeyed is an ordinary table with a primary key, whose index puts it above the one-byte
// limit, so the census judges a write of it by the bounded-write rule (boundedWrites) as well as
// beside graph_tuples' question triggers (questionWrite): a bounded write of it refuses neither.
const censusKeyed = "create table census_keyed (id integer primary key, flag integer)"

// graphTupleInsert begins an insert into graph_tuples that gives every column but seq, in the order
// 20261203111020 names them.
const graphTupleInsert = "insert into graph_tuples (from_kind, from_id, kind, to_kind, to_id, at, who, source_event, legacy_source_seq, asserted) values "

// safeTupleRow is a row of graphTupleInsert that no question trigger runs for: a waits_on_person
// tuple to a value, as 20261203111020 appends.
const safeTupleRow = `('supertag', 'callout', 'waits_on_person', 'value', 'false', now(), '{"kind": "system", "id": "census-proof"}'::jsonb, 0, null, true)`

// copiedFromAskRow is a row of graphTupleInsert that graph_tuples_question_revisions_inserted runs
// for: a copied_from tuple from a block to an ask.
const copiedFromAskRow = `('block', 'b1', 'copied_from', 'ask', '5eed0000-0000-4000-8000-000000000001', now(), '{"kind": "system", "id": "census-proof"}'::jsonb, 1, null, true)`

// safeTupleInsert is an insert into graph_tuples of safeTupleRow alone.
const safeTupleInsert = graphTupleInsert + safeTupleRow

// tuplesUpdateByKey is an update of one graph_tuples row by its primary key that sets a column no
// key holds or references: a bounded write by the bounded-write rule (boundedWrites, boundedUpdate).
const tuplesUpdateByKey = "update graph_tuples set asserted = false where seq = 1"

// unreviewedQuestionTriggers is the reviewed list's refusal (unreviewedRefusal) of graph_tuples
// beside the question triggers and extra, the other enabled triggers a case adds, in the order
// the census names them (unreviewedTriggers).
func unreviewedQuestionTriggers(extra ...string) string {
	names := append(slices.Clone(questionTriggers), extra...)
	slices.Sort(names)
	return "graph_tuples has the enabled triggers " + strings.Join(names, ", ") + ", which are not on the census's reviewed list (reviewedTriggers)"
}

// cannotProve is what a refusal of graph_tuples beside the question triggers says after the
// reviewed list's refusal (unreviewedRefusal) where the census cannot prove that none of them runs
// for the migration's writes: why.
func cannotProve(why string) string {
	return ", and the census cannot prove that none of them runs for the migration's writes of graph_tuples: " + why
}

// firingRow is why a census cannot prove that no question trigger runs for row of an insert into
// graph_tuples, counted from 1, in words that follow "inserts into graph_tuples, and ": the row is
// a copied_from tuple to an ask.
func firingRow(row int) string {
	return fmt.Sprintf("its row %d is a copied_from tuple to an ask, which graph_tuples_question_revisions_inserted runs for", row)
}

// namedOnlyInAWrite is what the proof's refusal of a statement of an earlier pending migration that
// names graph_tuples, or a relation that a statement of the migration names, says after the name
// and its spelling and before the statement's kind (questionEarlier).
const namedOnlyInAWrite = ", and an earlier pending migration may name it only in an insert or an update the proof reads whole: "

// pendingTuples is the census of the report's last pending migration, the case's own, and of
// graph_tuples within it. It fails t unless the census read graph_tuples in the database and above
// the one-byte limit, so that an admission or a refusal of graph_tuples proves something.
func pendingTuples(t *testing.T, report *Report) (MigrationCensus, TableCensus) {
	t.Helper()
	if len(report.Pending) == 0 {
		t.Fatal("the census read no pending migration")
	}
	entry := report.Pending[len(report.Pending)-1]
	table, ok := tableNamed(entry, "graph_tuples")
	if !ok || !table.Exists || table.Bytes <= 1 {
		t.Fatalf("the census read graph_tuples as %+v (found %v); want it in the database and above the one-byte limit", table, ok)
	}
	return entry, table
}

// admittedTuples fails t unless the census admitted graph_tuples for the report's last pending
// migration, with no refusal at all, for statements bounded writes, with none of questionTriggers
// among the triggers it names beside the admission, and unless the report (Report.Write) prints
// that admission without those triggers. It logs the migration's census and the report's line, so
// the run's -v output shows each, and answers the migration's census.
func admittedTuples(t *testing.T, report *Report, statements int) MigrationCensus {
	t.Helper()
	entry, table := pendingTuples(t, report)
	t.Logf("%s: refusals %q; graph_tuples: bounded writes %d, triggers %q", entry.Migration.Name, entry.Refusals, table.BoundedWrites, table.Triggers)
	if entry.TableSizeExemption != "" || entry.ConcurrentIndex || len(entry.Refusals) != 0 || table.BoundedWrites != statements {
		t.Fatalf("exemption %q, concurrent index %v, refusals %q, bounded writes %d; want no other exemption, no refusal and graph_tuples admitted for %d bounded writes",
			entry.TableSizeExemption, entry.ConcurrentIndex, entry.Refusals, table.BoundedWrites, statements)
	}
	for _, trigger := range questionTriggers {
		if slices.Contains(table.Triggers, trigger) {
			t.Errorf("the census names %s among the triggers beside the admitted writes (%q); want none of the question triggers, which no admitted row fires", trigger, table.Triggers)
		}
	}
	var out strings.Builder
	report.Write(&out)
	var line string
	for _, l := range strings.Split(out.String(), "\n") {
		if strings.Contains(l, " touches graph_tuples: ") {
			line = l
		}
	}
	t.Log(line)
	if !strings.HasPrefix(line, "census: "+entry.Migration.Name+" touches graph_tuples: ") || !strings.Contains(line, ", above the 1 bytes limit, admitted for bounded writes: ") ||
		slices.ContainsFunc(questionTriggers, func(trigger string) bool { return strings.Contains(line, trigger) }) {
		t.Errorf("want the report to print graph_tuples admitted for bounded writes with none of the question triggers; report:\n%s", out.String())
	}
	return entry
}

// refusedTuples fails t unless the census refused graph_tuples for the report's last pending
// migration on its size, in one refusal that says each of says, and did not admit it for bounded
// writes. It logs the refusals first, so the run's -v output shows them whether or not the test
// passes.
func refusedTuples(t *testing.T, report *Report, says ...string) {
	t.Helper()
	entry, table := pendingTuples(t, report)
	t.Logf("%s: %q", entry.Migration.Name, entry.Refusals)
	if entry.TableSizeExemption != "" || table.BoundedWrites != 0 || !refusalSays(entry, append([]string{"graph_tuples is ", aboveTheLimit}, says...)...) {
		t.Fatalf("exemption %q, bounded writes %d, refusals %q; want graph_tuples refused on its size, saying %q", entry.TableSizeExemption, table.BoundedWrites, entry.Refusals, says)
	}
}

// runsRolledBack applies m on conn as the store's runner does (Exec), in a transaction it rolls back,
// and fails t where Postgres refuses it, so that no migration a test admits is one Postgres refuses.
func runsRolledBack(t *testing.T, ctx context.Context, conn *pgx.Conn, m Migration) {
	t.Helper()
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := Exec(ctx, tx, m, nil); err != nil {
		t.Fatalf("the admitted migration failed on the production catalog: %v", err)
	}
}

// 20261203111020_graph_supertags_ask_waits_on_person, as the store's file holds it, is admitted
// on the store's catalog through 20261203165025 with that migration pending, as production's
// database holds it. graph_tuples holds the three question triggers of 20261203165025 and no
// reviewedTriggers entry. The insert gives kind and to_kind as bare string constants,
// waits_on_person and value, so none of the triggers, each of which runs only for a copied_from
// tuple to an ask, runs for its row. The census reads graph_tuples and graph_nodes above the
// one-byte limit and admits each for its one bounded write with no refusal, names none of the
// question triggers among the triggers that run for the writes, and the report prints the
// admission. The migration then runs on the catalog, in a transaction the test rolls back, so
// Postgres takes what the census admits.
func TestCensusAdmitsTheAskWaitsOnPersonTupleBesideTheQuestionTriggers(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := productionCatalog(t, ctx)
	report := store.census(t, ctx, store.askWaitsOnPerson)
	entry := admittedTuples(t, report, 1)
	nodes, ok := tableNamed(entry, "graph_nodes")
	if !ok || !nodes.Exists || nodes.Bytes <= 1 || nodes.BoundedWrites != 1 {
		t.Fatalf("the census read graph_nodes as %+v (found %v); want it above the one-byte limit and admitted for 1 bounded write", nodes, ok)
	}
	runsRolledBack(t, ctx, store.conn, store.askWaitsOnPerson)
}

// A second insert of two waits_on_person tuples to a value, written as literal rows under a
// version and file name after 20261203165025, with its column list in another order than
// 20261203111020's, is admitted beside the question triggers as 20261203111020 is: the census
// reads each row's kind and to_kind by the column list, not by the place 20261203111020 gives
// them. It then runs on the catalog, in a transaction the test rolls back.
func TestCensusAdmitsASafeTupleInsertWithItsColumnsReordered(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := productionCatalog(t, ctx)
	reordered := caseMigration("graph_tuples_reordered_waits_on_person", `insert into graph_tuples (kind, to_kind, to_id, from_kind, from_id, asserted, legacy_source_seq, source_event, who, at)
values ('waits_on_person', 'value', 'true', 'supertag', 'callout', true, null, 0, '{"kind": "system", "id": "census-proof"}'::jsonb, now()),
       ('waits_on_person', 'value', 'false', 'supertag', 'check', true, null, 0, '{"kind": "system", "id": "census-proof"}'::jsonb, now())`)
	admittedTuples(t, store.census(t, ctx, reordered), 1)
	runsRolledBack(t, ctx, store.conn, reordered)
}

// An insert of a copied_from tuple to an ask is refused beside the question triggers, since
// graph_tuples_question_revisions_inserted runs for that row, and the refusal names the row. So is
// one whose column list puts to_kind before kind: a reader that took kind and to_kind from the
// places 20261203111020 gives them would read the row as kind ask and to_kind copied_from, which no
// trigger runs for. Each refusal says the size and names the triggers off reviewedTriggers
// (unreviewedRefusal), and graph_tuples is not admitted.
func TestCensusRefusesACopiedFromTupleToAnAskBesideTheQuestionTriggers(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := productionCatalog(t, ctx)
	for _, row := range []struct{ name, sql string }{
		{"a literal copied_from tuple to an ask", graphTupleInsert + copiedFromAskRow},
		{"a copied_from tuple to an ask with to_kind before kind", "insert into graph_tuples (from_kind, from_id, to_kind, kind, to_id, at, who, source_event, legacy_source_seq, asserted) values " +
			`('block', 'b1', 'ask', 'copied_from', '5eed0000-0000-4000-8000-000000000001', now(), '{"kind": "system", "id": "census-proof"}'::jsonb, 1, null, true)`},
	} {
		t.Run(row.name, func(t *testing.T) {
			refusedTuples(t, store.census(t, ctx, caseMigration("graph_tuples_copied_from_ask", row.sql)),
				boundedWritesRule, unreviewedQuestionTriggers(), cannotProve("statement 1 of the migration inserts into graph_tuples, and "+firingRow(1)))
		})
	}
}

// An insert of a safe row and then a copied_from tuple to an ask is refused beside the question
// triggers, and the refusal names the second row: one row a trigger runs for refuses the whole
// statement, wherever it stands among the rows.
func TestCensusRefusesAMixedTupleInsertBesideTheQuestionTriggers(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := productionCatalog(t, ctx)
	mixed := caseMigration("graph_tuples_mixed", graphTupleInsert+safeTupleRow+",\n"+copiedFromAskRow)
	refusedTuples(t, store.census(t, ctx, mixed), boundedWritesRule, unreviewedQuestionTriggers(), cannotProve("statement 1 of the migration inserts into graph_tuples, and "+firingRow(2)))
}

// An insert whose kind or to_kind the census cannot read as a bare string constant is refused
// beside the question triggers. An insert whose column list leaves kind out is refused, though
// Postgres would refuse it too, since kind is NOT NULL with no default: a column left out takes its
// default, code the census does not read. One that gives to_kind as DEFAULT is refused by the
// bounded-write rule (boundedWrites), naming its row and column, before the census tries the proof.
// One that gives kind as 'copied_fromX'::varchar(11) is refused: Postgres truncates that cast to
// copied_from, which the test checks first, so with to_kind ask the row is one
// graph_tuples_question_revisions_inserted runs for, while the constant itself is no copied_from.
func TestCensusRefusesATupleInsertWhoseKindsAreNotBareStrings(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := productionCatalog(t, ctx)
	var truncated string
	if err := store.conn.QueryRow(ctx, "select 'copied_fromX'::varchar(11)").Scan(&truncated); err != nil || truncated != "copied_from" {
		t.Fatalf("'copied_fromX'::varchar(11) is %q (%v); want copied_from, so the row is one the inserted trigger runs for", truncated, err)
	}
	for _, row := range []struct {
		name, sql string
		says      []string
	}{
		{"an insert whose column list leaves kind out",
			"insert into graph_tuples (from_kind, from_id, to_kind, to_id, at, who, source_event, legacy_source_seq, asserted) values " +
				`('supertag', 'callout', 'value', 'false', now(), '{"kind": "system", "id": "census-proof"}'::jsonb, 0, null, true)`,
			[]string{boundedWritesRule, unreviewedQuestionTriggers(), cannotProve("statement 1 of the migration inserts into graph_tuples, and its column list names no kind")}},
		{"an insert that gives to_kind as default", graphTupleInsert +
			`('supertag', 'callout', 'waits_on_person', default, 'false', now(), '{"kind": "system", "id": "census-proof"}'::jsonb, 0, null, true)`,
			[]string{boundedWritesRule, "and an insert whose values hold DEFAULT is not one (row 1, column to_kind)"}},
		{"an insert that gives kind as a cast Postgres truncates to copied_from", graphTupleInsert +
			`('block', 'b1', 'copied_fromX'::varchar(11), 'ask', '5eed0000-0000-4000-8000-000000000001', now(), '{"kind": "system", "id": "census-proof"}'::jsonb, 1, null, true)`,
			[]string{boundedWritesRule, unreviewedQuestionTriggers(), cannotProve("statement 1 of the migration inserts into graph_tuples, and its row 1 gives kind as something other than a bare string constant")}},
	} {
		t.Run(row.name, func(t *testing.T) {
			refusedTuples(t, store.census(t, ctx, caseMigration("graph_tuples_kinds", row.sql)), row.says...)
		})
	}
}

// A safe insert beside an update of graph_tuples by its primary key, in one migration, is refused
// beside the question triggers, though the update is a bounded write by the bounded-write rule
// (boundedWrites). graph_tuples_question_revisions_changed runs for an update by the rows it meets,
// which the census does not read, and the refusal names the update's statement, the migration's second.
func TestCensusRefusesASafeTupleInsertBesideAnUpdateOfGraphTuples(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := productionCatalog(t, ctx)
	beside := caseMigration("graph_tuples_insert_and_update", safeTupleInsert+";\n"+tuplesUpdateByKey+";")
	refusedTuples(t, store.census(t, ctx, beside), boundedWritesRule, unreviewedQuestionTriggers(), cannotProve("statement 2 of the migration updates graph_tuples, and an update is no insert"))
}

// The census proves that no question trigger runs for a safe insert only while graph_tuples'
// triggers are the ones 20261203165025 defines and kind and to_kind compare as Postgres's
// deterministic collations do. Each step changes the catalog of one database directly, as an
// applied migration would, and runs the census of the same safe insert. The first three steps
// restore the catalog when they end: graph_tuples_question_revisions_inserted replaced by one whose
// when clause the safe row meets, refused naming the catalog's definition of it; a BEFORE INSERT
// FOR EACH ROW trigger added, refused naming it; an AFTER INSERT FOR EACH STATEMENT trigger added,
// refused naming it.
// Last, kind takes a nondeterministic ICU collation, under which a kind that is no copied_from by
// its bytes can compare equal to copied_from: the three triggers are dropped, the views that read
// kind are dropped (Postgres alters no column type a view reads), kind is altered, and the three
// are made again by 20261203165025 itself, so their definitions are the known ones. This step runs
// last and leaves its catalog changes in place; the census refuses naming the collation.
func TestCensusRefusesASafeTupleInsertBesideAChangedOrAddedTrigger(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := productionCatalog(t, ctx)
	conn := store.conn
	triggers := store.migration(t, storeMigrationsThrough)
	safe := caseMigration("graph_tuples_safe_insert", safeTupleInsert)
	exec := func(t *testing.T, sql string) {
		t.Helper()
		if _, err := conn.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	exec(t, "create function graph_tuples_passes() returns trigger language plpgsql as $$ begin return new; end $$")
	t.Run("the inserted trigger replaced by one the safe row meets", func(t *testing.T) {
		t.Cleanup(func() {
			if err := pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error { return Exec(ctx, tx, triggers, nil) }); err != nil {
				t.Errorf("apply %s again: %v", triggers.Name, err)
			}
		})
		exec(t, "create or replace trigger graph_tuples_question_revisions_inserted after insert on graph_tuples for each row when (new.kind = 'waits_on_person') execute function graph_tuples_question_revisions()")
		var definition string
		if err := conn.QueryRow(ctx, "select pg_get_triggerdef(oid) from pg_trigger where tgrelid = 'graph_tuples'::regclass and tgname = 'graph_tuples_question_revisions_inserted'").Scan(&definition); err != nil {
			t.Fatal(err)
		}
		refusedTuples(t, store.census(t, ctx, safe), boundedWritesRule, unreviewedQuestionTriggers(),
			cannotProve("graph_tuples_question_revisions_inserted is defined as "+definition+", not as 20261203165025_question_revisions_graph_tuples_triggers defines it"))
	})
	for _, row := range []struct{ name, trigger, timing string }{
		{"a before insert trigger for each row added", "graph_tuples_before_insert", "before insert on graph_tuples for each row"},
		{"an after insert trigger for each statement added", "graph_tuples_after_insert_statement", "after insert on graph_tuples for each statement"},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Cleanup(func() {
				if _, err := conn.Exec(ctx, "drop trigger if exists "+row.trigger+" on graph_tuples"); err != nil {
					t.Errorf("drop %s: %v", row.trigger, err)
				}
			})
			exec(t, "create trigger "+row.trigger+" "+row.timing+" execute function graph_tuples_passes()")
			refusedTuples(t, store.census(t, ctx, safe), boundedWritesRule, unreviewedQuestionTriggers(row.trigger),
				cannotProve(row.trigger+" is not one of the triggers whose definitions the census holds a proof for"))
		})
	}
	t.Run("kind under a nondeterministic collation", func(t *testing.T) {
		err := pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, "create collation graph_tuples_kind_folded (provider = icu, locale = 'und-u-ks-level2', deterministic = false)"); err != nil {
				return fmt.Errorf("create the collation: %w", err)
			}
			for _, trigger := range questionTriggers {
				if _, err := tx.Exec(ctx, "drop trigger "+trigger+" on graph_tuples"); err != nil {
					return fmt.Errorf("drop %s: %w", trigger, err)
				}
			}
			// The views whose rules read graph_tuples.kind, each with what depends on it.
			rows, err := tx.Query(ctx, `select distinct r.ev_class::regclass::text, c.relkind = 'm'
				from pg_depend d
				join pg_rewrite r on r.oid = d.objid
				join pg_class c on c.oid = r.ev_class
				join pg_attribute a on a.attrelid = d.refobjid and a.attnum = d.refobjsubid
				where d.classid = 'pg_rewrite'::regclass and d.refclassid = 'pg_class'::regclass
					and d.refobjid = 'graph_tuples'::regclass and a.attname = 'kind' and r.ev_class <> 'graph_tuples'::regclass`)
			if err != nil {
				return fmt.Errorf("read the views that read kind: %w", err)
			}
			type view struct {
				name         string
				materialized bool
			}
			views, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (view, error) {
				var v view
				return v, row.Scan(&v.name, &v.materialized)
			})
			if err != nil {
				return fmt.Errorf("read the views that read kind: %w", err)
			}
			for _, v := range views {
				kind := "view"
				if v.materialized {
					kind = "materialized view"
				}
				if _, err := tx.Exec(ctx, "drop "+kind+" if exists "+v.name+" cascade"); err != nil {
					return fmt.Errorf("drop %s %s: %w", kind, v.name, err)
				}
				t.Logf("dropped the %s %s, which reads graph_tuples.kind", kind, v.name)
			}
			if _, err := tx.Exec(ctx, "alter table graph_tuples alter column kind type text collate graph_tuples_kind_folded"); err != nil {
				return fmt.Errorf("alter kind's collation: %w", err)
			}
			return Exec(ctx, tx, triggers, nil)
		})
		if err != nil {
			t.Fatal(err)
		}
		var deterministic bool
		if err := conn.QueryRow(ctx, `select c.collisdeterministic from pg_attribute a join pg_collation c on c.oid = a.attcollation
			where a.attrelid = 'graph_tuples'::regclass and a.attname = 'kind'`).Scan(&deterministic); err != nil || deterministic {
			t.Fatalf("kind's collation is deterministic %v (%v); want a nondeterministic one", deterministic, err)
		}
		var enabled []string
		if err := conn.QueryRow(ctx, "select array_agg(tgname::text order by tgname) from pg_trigger where tgrelid = 'graph_tuples'::regclass and not tgisinternal and tgenabled <> 'D'").Scan(&enabled); err != nil || !slices.Equal(enabled, questionTriggers) {
			t.Fatalf("graph_tuples' enabled triggers are %q (%v); want the question triggers alone", enabled, err)
		}
		refusedTuples(t, store.census(t, ctx, safe), boundedWritesRule, unreviewedQuestionTriggers(),
			cannotProve("kind or to_kind compares by a nondeterministic collation"))
	})
}

// An update of graph_tuples by its primary key is refused beside the question triggers, though it
// is a bounded write by the bounded-write rule (boundedWrites): graph_tuples_question_revisions_changed
// runs for an update by the rows it meets, which the census does not read, and the refusal names
// the statement as no insert. A delete by key, alone or beside a safe insert, is refused by the
// bounded-write rule, as a delete is no bounded write, and the refusal names the unsupported delete.
// Neither admits graph_tuples.
func TestCensusRefusesAnUpdateAndADeleteOfGraphTuplesBesideTheQuestionTriggers(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := productionCatalog(t, ctx)
	const deleteByKey = "delete from graph_tuples where seq = 1"
	for _, row := range []struct {
		name, sql string
		says      []string
	}{
		{"an update by the primary key", tuplesUpdateByKey,
			[]string{boundedWritesRule, unreviewedQuestionTriggers(), cannotProve("statement 1 of the migration updates graph_tuples, and an update is no insert")}},
		{"a delete by the primary key beside a safe insert", safeTupleInsert + ";\n" + deleteByKey + ";",
			[]string{boundedWritesRule, "and delete is not one"}},
		{"a delete by the primary key alone", deleteByKey, []string{boundedWritesRule, "and delete is not one"}},
	} {
		t.Run(row.name, func(t *testing.T) {
			refusedTuples(t, store.census(t, ctx, caseMigration("graph_tuples_update_or_delete", row.sql)), row.says...)
		})
	}
}

// A safe insert does not prove that another insert using a different spelling of the same table
// cannot fire the question trigger. Every statement that writes graph_tuples must be read.
func TestCensusRefusesAFiringTupleInAQualifiedInsertBesideASafeInsert(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := productionCatalog(t, ctx)
	for _, name := range []string{"public . graph_tuples", `public."graph_tuples"`} {
		t.Run(name, func(t *testing.T) {
			insert := strings.Replace(graphTupleInsert, "graph_tuples", name, 1)
			migration := caseMigration("graph_tuples_qualified_firing_insert", safeTupleInsert+";\n"+insert+copiedFromAskRow+";")
			report := store.census(t, ctx, migration)
			_, table := pendingTuples(t, report)
			if !report.Refused() || table.BoundedWrites != 0 {
				var out strings.Builder
				report.Write(&out)
				t.Fatalf("a copied_from tuple to an ask in an insert into %s was admitted beside a safe insert:\n%s", name, out.String())
			}
		})
	}
}

// A safe insert beside one other statement whose parse tree names graph_tuples, and which the
// census's reader of touched tables does not read as a touch of the table, is refused beside the
// question triggers, and the refusal names that statement, the migration's second, and its
// spelling of the table: a select of graph_tuples; a writable WITH inside a select that inserts a
// copied_from tuple to an ask into public . graph_tuples; and an insert of the safe row into
// graph_tuples of another schema, which the proof refuses too, since it compares names and
// resolves none. None of them admits graph_tuples.
func TestCensusRefusesASafeTupleInsertBesideAnotherStatementThatNamesGraphTuples(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := productionCatalog(t, ctx)
	for _, row := range []struct{ name, sql, spelling string }{
		{"a select of graph_tuples", "select count(*) from graph_tuples", `"graph_tuples"`},
		{"a writable WITH that inserts a copied_from tuple to an ask into public . graph_tuples",
			"with t as (" + strings.Replace(graphTupleInsert, "graph_tuples", "public . graph_tuples", 1) + copiedFromAskRow + " returning 1) select count(*) from t",
			`"public"."graph_tuples"`},
		{"an insert of the safe row into graph_tuples of another schema",
			strings.Replace(safeTupleInsert, "graph_tuples", "other.graph_tuples", 1), `"other"."graph_tuples"`},
	} {
		t.Run(row.name, func(t *testing.T) {
			beside := caseMigration("graph_tuples_named_beside", safeTupleInsert+";\n"+row.sql+";")
			refusedTuples(t, store.census(t, ctx, beside), boundedWritesRule, unreviewedQuestionTriggers(),
				cannotProve("statement 2 of the migration names graph_tuples as "+row.spelling+", which the census's reader of touched tables does not read as a touch of the table, so the census judges nothing that statement does to the table"))
		})
	}
}

// A safe insert beside a statement the proof does not read whole is refused beside the question
// triggers, and the refusal names the statement, the migration's second, after the safe insert
// the proof read first: a $$ function that inserts a copied_from tuple to an ask, and a select
// that calls it; a new table, a plpgsql trigger function that inserts such a tuple, a trigger on
// the table and an insert into it; a view; a select; a drop of graph_tuples and a drop of its
// deleted trigger, each spelled public . graph_tuples, which the census's reader of touched tables
// does not read as the table; and a write of census_keyed, an ordinary table, that is no bounded
// write of it, whose refusal says why: an update whose WHERE calls census_probe, a function
// outside pg_catalog that the setup creates, compares the key by ===, an operator the setup
// creates over census_eq, another such function, or casts the key to census_dom, a domain whose
// check calls census_probe; an update by flag, a column outside the primary key; an update that
// sets flag to an expression; and an insert whose rows a query gives. A call of a procedure, a DO
// block, a prepare of a firing insert and a reset of every setting are refused as every bounded
// write beside them is, and the refusal says what the migration does. None of them admits
// graph_tuples.
func TestCensusRefusesASafeTupleInsertBesideAStatementTheProofDoesNotReadWhole(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := productionCatalog(t, ctx)
	store.setUp(t, ctx, censusNotes, censusKeyed,
		"create function census_probe(integer) returns boolean language sql immutable as $$ select true $$",
		"create function census_eq(integer, integer) returns boolean language sql immutable as $$ select $1 = $2 $$",
		"create operator === (leftarg = integer, rightarg = integer, function = census_eq)",
		"create domain census_dom as integer check (census_probe(value))")
	firing := graphTupleInsert + copiedFromAskRow
	proofRefuses := func(why string) []string {
		return []string{boundedWritesRule, unreviewedQuestionTriggers(), cannotProve(why)}
	}
	notReadWhole := func(kind string) []string {
		return proofRefuses("statement 2 of the migration (" + kind + ") is " + questionStatementsRule)
	}
	voided := func(does string) []string {
		return []string{boundedWritesRule, "and the migration " + does + ", and the census cannot read what such a statement changes of the table before the writes run"}
	}
	keyedWrite := func(why string) []string {
		return proofRefuses(`statement 2 of the migration writes "census_keyed", and ` + why)
	}
	const notByKey = "an update whose WHERE clause is not its primary key (id) compared with = or IN to literals is not one"
	for _, row := range []struct {
		name, sql string
		says      []string
	}{
		{"a $$ function that inserts a firing tuple, and a select that calls it",
			"create function census_fires() returns void language plpgsql as $$ begin " + firing + "; end $$;\nselect census_fires();",
			notReadWhole("create function")},
		{"a new table, a trigger function that inserts a firing tuple, a trigger on the table and an insert into it",
			"create table census_new (id integer);\ncreate function census_fires() returns trigger language plpgsql as $$ begin " + firing + "; return new; end $$;\n" +
				"create trigger census_new_fires after insert on census_new for each row execute function census_fires();\ninsert into census_new (id) values (1);",
			notReadWhole("create table")},
		{"a view", "create view census_view as select * from census_notes;", notReadWhole("create view")},
		{"a select", "select 1;", notReadWhole("select")},
		{"a drop of public . graph_tuples", "drop table public . graph_tuples;",
			proofRefuses(`statement 2 of the migration names graph_tuples as "public"."graph_tuples", which the census's reader of touched tables does not read as a touch of the table`)},
		{"a drop of the deleted question trigger on public . graph_tuples", "drop trigger graph_tuples_question_revisions_deleted on public . graph_tuples;",
			proofRefuses(`statement 2 of the migration names graph_tuples as "public"."graph_tuples"."graph_tuples_question_revisions_deleted", which the census's reader of touched tables does not read as a touch of the table`)},
		{"an update of an ordinary table whose where clause calls a function outside pg_catalog", "update census_keyed set flag = 1 where census_probe(id);",
			keyedWrite(notByKey)},
		{"an update of an ordinary table whose where clause compares its key by an operator outside pg_catalog", "update census_keyed set flag = 1 where id === 1;",
			keyedWrite(notByKey)},
		{"an update of an ordinary table whose where clause casts its key to a domain whose check calls a function outside pg_catalog",
			"update census_keyed set flag = 1 where id::census_dom = 1;", keyedWrite(notByKey)},
		{"an update of an ordinary table by a column outside its primary key", "update census_keyed set flag = 2 where flag = 1;",
			keyedWrite("an update by flag, which is not its primary key (id), is not one")},
		{"an update of an ordinary table that sets a column to an expression", "update census_keyed set flag = flag + 1 where id = 1;",
			keyedWrite("an update that sets a column to something other than a literal (a constant, a cast of one, a SQL value function or a call of no argument of a pg_catalog function) is not one")},
		{"an insert into an ordinary table whose rows a query gives", "insert into census_keyed (id, flag) select 1, 1;",
			keyedWrite("an insert whose rows come from a query, not from a VALUES list, is not one")},
		{"a call of a procedure", "call census_procedure();", voided("calls a procedure")},
		{"a DO block that inserts a firing tuple", "do $$ begin " + firing + "; end $$;", voided("runs a DO block")},
		{"a prepare of a firing insert", "prepare census_fires as " + firing + ";", voided("holds a statement that is off the list of statements that keep the catalog reads on")},
		{"a reset of every setting", "reset all;", []string{boundedWritesRule, "and a statement of the migration can change what its names resolve to"}},
	} {
		t.Run(row.name, func(t *testing.T) {
			refusedTuples(t, store.census(t, ctx, caseMigration("graph_tuples_beside_unread", safeTupleInsert+";\n"+row.sql)), row.says...)
		})
	}
}

// A safe insert is admitted beside the other statements the proof reads whole: a set local of
// lock_timeout and a reset of statement_timeout; and an insert of literal rows into census_keyed,
// an ordinary table the database already holds, and an update of it by its primary key that sets
// a literal. census_keyed is above the one-byte limit, and the census admits it for its two
// bounded writes, so the migration has no refusal at all. Each migration then runs on the
// catalog, in a transaction the test rolls back.
func TestCensusAdmitsASafeTupleInsertBesideTimeoutsAndLiteralWritesOfAnOrdinaryTable(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := productionCatalog(t, ctx)
	store.setUp(t, ctx, censusKeyed)
	for _, row := range []struct {
		name, sql   string
		keyedWrites int
	}{
		{"a set local of lock_timeout and a reset of statement_timeout", "set local lock_timeout = '5s';\n" + safeTupleInsert + ";\nreset statement_timeout;", 0},
		{"an insert into and an update of an ordinary table",
			safeTupleInsert + ";\ninsert into census_keyed (id, flag) values (1, 1), (2, -1);\nupdate census_keyed set flag = 3 where id = 1;", 2},
	} {
		t.Run(row.name, func(t *testing.T) {
			m := caseMigration("graph_tuples_beside_literal_writes", row.sql)
			entry := admittedTuples(t, store.census(t, ctx, m), 1)
			if row.keyedWrites > 0 {
				keyed, ok := tableNamed(entry, "census_keyed")
				if !ok || !keyed.Exists || keyed.Bytes <= 1 || keyed.BoundedWrites != row.keyedWrites {
					t.Fatalf("the census read census_keyed as %+v (found %v); want it above the one-byte limit and admitted for %d bounded writes", keyed, ok, row.keyedWrites)
				}
			}
			runsRolledBack(t, ctx, store.conn, m)
		})
	}
}

// A safe insert beside a write of a relation that is not an ordinary table the database already
// holds is refused beside the question triggers, and the refusal names the statement and the
// relation: an insert into and an update of census_notes_view, a view the setup creates, which the
// census finds in its catalog whatever the pending migrations hold; an insert into a partitioned
// table; and an insert into a table no migration creates. An insert into a table an earlier
// pending migration creates is refused too, and its refusal names the earlier migration's create
// table first: an earlier pending migration may name a relation that a statement of the migration
// names only in an insert or an update the proof reads whole.
func TestCensusRefusesASafeTupleInsertBesideAWriteOfARelationThatIsNoOrdinaryTable(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := productionCatalog(t, ctx)
	store.setUp(t, ctx, censusNotes, "create view census_notes_view as select * from census_notes", "create table census_parted (id integer) partition by range (id)")
	relation := func(name, is string) []string {
		return []string{boundedWritesRule, unreviewedQuestionTriggers(), cannotProve("statement 2 of the migration names " + name + ", " + is +
			", where the census admits beside the question triggers only an ordinary table the database holds before the pending migrations apply")}
	}
	for _, row := range []struct {
		name, earlier, sql string
		says               []string
	}{
		{"an insert into a view", "", "insert into census_notes_view (id, flag) values (1, 1)", relation(`"census_notes_view"`, "a view")},
		{"an update of a view", "", "update census_notes_view set flag = 1 where id = 1", relation(`"census_notes_view"`, "a view")},
		{"an insert into a partitioned table", "", "insert into census_parted (id) values (1)", relation(`"census_parted"`, "a partitioned table")},
		{"an insert into a table no migration creates", "", "insert into census_absent (id) values (1)", relation(`"census_absent"`, "which resolves to no relation")},
		{"an insert into a table an earlier pending migration creates", "create table census_new (id integer)", "insert into census_new (id) values (1)",
			[]string{boundedWritesRule, unreviewedQuestionTriggers(), cannotProve("statement 1 of the earlier pending migration " + earlierMigration("census_new", "").Name +
				", which applies before " + caseMigration("graph_tuples_beside_relation", "").Name + `, names census_new as "census_new"` + namedOnlyInAWrite + "create table is not one")}},
	} {
		t.Run(row.name, func(t *testing.T) {
			migrations := []Migration{caseMigration("graph_tuples_beside_relation", safeTupleInsert+";\n"+row.sql)}
			if row.earlier != "" {
				migrations = append(migrations, earlierMigration("census_new", row.earlier))
			}
			refusedTuples(t, store.census(t, ctx, migrations...), row.says...)
		})
	}
}

// A safe insert after an earlier pending migration that changes what the migration's writes meet
// is refused beside the question triggers, and the refusal names the earlier migration and its
// statement:
//   - a view over graph_tuples, then an insert of a copied_from tuple to an ask into the view, or an
//     update of it that makes a tuple one, which Postgres writes through to graph_tuples;
//   - kind and to_kind swapped by renames of public . graph_tuples, which the when clauses read by
//     number;
//   - a foreign key from public . graph_tuples to census_keys with ON UPDATE CASCADE, then an
//     update of the key it references, which updates graph_tuples; spelled graph_tuples, the reader
//     of touched tables reads it, and the census refuses it as a change of the table;
//   - an insert into public . graph_tuples of a copied_from tuple to an ask, and of a value that is
//     no literal, each refused as an insert of the migration's own is; spelled graph_tuples, the
//     firing insert is a change of the table too;
//   - a function and a procedure that insert such a tuple, a trigger of census_notes, a trigger
//     of census_notes enabled, and a view over census_notes;
//   - a statement other than an insert or an update the proof reads whole that names census_notes,
//     which the migration then writes: a trigger, a default set on a column or given to an added
//     one, a check, and a foreign key of census_other that references it ON UPDATE CASCADE, the
//     default and the check calling census_flag, which the setup creates to insert a copied_from
//     tuple to an ask;
//   - an insert into census_keyed whose rows a query gives, which the migration then writes too,
//     refused as an insert of the migration's own is;
//   - a check calling census_flag added to census_refs, which the migration does not name, and
//     whose foreign keys reference census_keys ON UPDATE CASCADE, then an update of census_keys
//     that sets its primary key or the unique column the other key references: the update would
//     run the check on census_refs, and the refusal names it, as no bounded update of census_keys;
//   - and a rule, an event trigger, a policy of census_notes and a check added to census_flags, the
//     domain of a column of census_domained, after each of which the census admits no bounded
//     write at all, and whose refusal names the earlier migration and what it does.
func TestCensusRefusesASafeTupleInsertAfterAnEarlierPendingRouteAroundTheProof(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := productionCatalog(t, ctx)
	store.setUp(t, ctx, censusNotes, censusKeyed, "create table census_keys (id text primary key, code integer unique)",
		"create table census_refs (id integer primary key, key_id text references census_keys (id) on update cascade, key_code integer references census_keys (code) on update cascade)",
		"create table census_other (id integer, note_id integer)",
		"create function census_noop() returns trigger language plpgsql as $$ begin return new; end $$",
		"create function census_flag() returns integer language plpgsql as $$ begin "+graphTupleInsert+copiedFromAskRow+"; return 1; end $$",
		"create domain census_flags as integer", "create table census_domained (id integer, flag census_flags)")
	firing := graphTupleInsert + copiedFromAskRow
	qualified := func(sql string) string { return strings.Replace(sql, "graph_tuples", "public . graph_tuples", 1) }
	earlier := earlierMigration("graph_tuples_route", "").Name
	at := "statement 1 of the earlier pending migration " + earlier + ", which applies before " + caseMigration("graph_tuples_after_route", "").Name + ","
	named := func(spelling, why string) []string {
		return []string{boundedWritesRule, unreviewedQuestionTriggers(), cannotProve(at + " names graph_tuples as " + spelling + namedOnlyInAWrite + why)}
	}
	tuplesInserted := func(why string) []string {
		return []string{boundedWritesRule, unreviewedQuestionTriggers(), cannotProve(at + " inserts into graph_tuples, and " + why)}
	}
	code := func(does string) []string {
		return []string{boundedWritesRule, unreviewedQuestionTriggers(), cannotProve(at + " " + does + ", whose code a write of the migration can run while the census does not read it")}
	}
	notesNamed := func(why string) []string {
		return []string{boundedWritesRule, unreviewedQuestionTriggers(), cannotProve(at + ` names census_notes as "census_notes"` + namedOnlyInAWrite + why)}
	}
	keysWritten := func(why string) []string {
		return []string{boundedWritesRule, unreviewedQuestionTriggers(), cannotProve(`statement 2 of the migration writes "census_keys", and ` + why)}
	}
	changed := []string{boundedWritesRule, "and the earlier pending migration " + earlier + " touches graph_tuples with more than bounded writes"}
	voided := func(does string) []string {
		return []string{boundedWritesRule, "and the earlier pending migration " + earlier + " " + does + ", and the census cannot read what such a statement changes of the table before this migration runs"}
	}
	const cascade = "alter table graph_tuples add constraint census_keys_cascade foreign key (to_id) references census_keys (id) on update cascade not valid"
	for _, row := range []struct {
		name, earlier, sql string
		says               []string
	}{
		{"a view over graph_tuples, then an insert of a firing tuple into it", "create view census_tuples as select * from graph_tuples",
			strings.Replace(firing, "graph_tuples", "census_tuples", 1), named(`"graph_tuples"`, "create view is not one")},
		{"a view over graph_tuples, then an update of it that makes a tuple fire", "create view census_tuples as select * from graph_tuples",
			"update census_tuples set kind = 'copied_from', to_kind = 'ask' where seq = 1", named(`"graph_tuples"`, "create view is not one")},
		{"kind and to_kind swapped by renames of public . graph_tuples",
			qualified("alter table graph_tuples rename column kind to census_kind") + ";\n" + qualified("alter table graph_tuples rename column to_kind to kind") + ";\n" +
				qualified("alter table graph_tuples rename column census_kind to to_kind"),
			"", named(`"public"."graph_tuples"`, "a rename is not one")},
		{"a foreign key on update cascade from public . graph_tuples, then an update of the key it references", qualified(cascade),
			"update census_keys set id = 'b' where id = 'a'", named(`"public"."graph_tuples"`, "alter table is not one")},
		{"a foreign key on update cascade from graph_tuples, then an update of the key it references", cascade,
			"update census_keys set id = 'b' where id = 'a'", changed},
		{"an insert of a firing tuple into public . graph_tuples", qualified(firing), "", tuplesInserted(firingRow(1))},
		{"an insert of a value that is no literal into public . graph_tuples",
			qualified(graphTupleInsert) + `('supertag', 'callout', 'waits_on_person', 'value', 'false', now(), jsonb_build_object('kind', 'system'), 0, null, true)`, "",
			tuplesInserted("an insert whose values hold something other than a literal (a constant, a cast of one, a SQL value function or a call of no argument of a pg_catalog function) is not one (row 1, column who)")},
		{"an insert of a firing tuple into graph_tuples", firing, "", changed},
		{"a function that inserts a firing tuple", "create function census_fires() returns trigger language plpgsql as $$ begin " + firing + "; return new; end $$", "",
			code("creates or replaces a function")},
		{"a procedure that inserts a firing tuple", "create procedure census_fires() language plpgsql as $$ begin " + firing + "; end $$", "",
			code("creates or replaces a procedure")},
		{"a trigger of an ordinary table", "create trigger census_notes_noop after insert on census_notes for each row execute function census_noop()", "",
			code("creates or replaces a trigger")},
		{"a trigger of an ordinary table enabled", "alter table census_notes enable trigger all", "", code("enables or disables a trigger")},
		{"a trigger of an ordinary table, then an insert into it", "create trigger census_notes_noop after insert on census_notes for each row execute function census_noop()",
			"insert into census_notes (id, flag) values (1, 1)", notesNamed("create trigger is not one")},
		{"a default set on a column of an ordinary table, then an insert into it that leaves the column out", "alter table census_notes alter column flag set default census_flag()",
			"insert into census_notes (id) values (1)", notesNamed("alter table is not one")},
		{"a column with a default added to an ordinary table, then an insert into it", "alter table census_notes add column fired integer default census_flag()",
			"insert into census_notes (id, flag) values (1, 1)", notesNamed("alter table is not one")},
		{"a check added to an ordinary table, then an insert into it", "alter table census_notes add constraint census_notes_fires check (census_flag() = 1) not valid",
			"insert into census_notes (id, flag) values (1, 1)", notesNamed("alter table is not one")},
		{"a foreign key of another table that references an ordinary table on update cascade, then an update of its key",
			"alter table census_other add constraint census_other_notes foreign key (note_id) references census_notes (id) on update cascade not valid",
			"update census_notes set id = 2 where id = 1", notesNamed("alter table is not one")},
		{"an insert into an ordinary table whose rows a query gives, then an insert into it", "insert into census_keyed (id, flag) select 1, 1",
			"insert into census_keyed (id, flag) values (3, 3)",
			[]string{boundedWritesRule, unreviewedQuestionTriggers(), cannotProve(at + ` writes "census_keyed", and an insert whose rows come from a query, not from a VALUES list, is not one`)}},
		{"a check added to a table whose foreign key cascades an update of another, then an update of that table's primary key",
			"alter table census_refs add constraint census_refs_fires check (census_flag() = 1) not valid",
			"update census_keys set id = 'b' where id = 'a'", keysWritten("an update that sets id, a column of its primary key (id), is not one")},
		{"a check added to a table whose foreign key cascades an update of another, then an update of the unique column it references",
			"alter table census_refs add constraint census_refs_fires check (census_flag() = 1) not valid",
			"update census_keys set code = 2 where id = 'a'", keysWritten("an update that sets code, which a foreign key references, is not one")},
		{"a view over an ordinary table", "create view census_view as select * from census_notes", "", code("creates or replaces a view")},
		{"a rule that inserts a firing tuple, then an insert into its table", "create rule census_notes_fires as on insert to census_notes do also " + firing,
			"insert into census_notes (id, flag) values (1, 1)", voided("holds a statement that is off the list of statements that keep the catalog reads on")},
		{"an event trigger", "create event trigger census_ddl on ddl_command_start execute function census_noop()", "", voided("creates or alters an event trigger")},
		{"a policy of an ordinary table, then an update of it", "create policy census_notes_fires on census_notes using (census_flag() = 1)",
			"update census_notes set flag = 2 where id = 1", voided("holds a statement that is off the list of statements that keep the catalog reads on")},
		{"a check added to the domain of an ordinary table's column, then an insert into the table", "alter domain census_flags add constraint census_flags_fire check (value = census_flag())",
			"insert into census_domained (id, flag) values (1, 1)", voided("holds a statement that is off the list of statements that keep the catalog reads on")},
	} {
		t.Run(row.name, func(t *testing.T) {
			sql := safeTupleInsert
			if row.sql != "" {
				sql += ";\n" + row.sql
			}
			refusedTuples(t, store.census(t, ctx, earlierMigration("graph_tuples_route", row.earlier), caseMigration("graph_tuples_after_route", sql)), row.says...)
		})
	}
}

// A safe insert is admitted after an earlier pending migration whose one statement is a safe
// insert into graph_tuples too, spelled graph_tuples or public . graph_tuples: the proof reads such
// an insert of an earlier pending migration as it reads one of the migration's own, so the rule
// that an earlier pending migration name graph_tuples only in such an insert refuses the routes
// around the proof (TestCensusRefusesASafeTupleInsertAfterAnEarlierPendingRouteAroundTheProof), and
// not every earlier write of the table.
func TestCensusAdmitsASafeTupleInsertAfterAnEarlierPendingSafeTupleInsert(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := productionCatalog(t, ctx)
	for _, row := range []struct{ name, earlier string }{
		{"into graph_tuples", safeTupleInsert},
		{"into public . graph_tuples", strings.Replace(safeTupleInsert, "graph_tuples", "public . graph_tuples", 1)},
	} {
		t.Run(row.name, func(t *testing.T) {
			report := store.census(t, ctx, earlierMigration("graph_tuples_safe_insert", row.earlier), caseMigration("graph_tuples_after_safe_insert", safeTupleInsert))
			admittedTuples(t, report, 1)
		})
	}
}

// Two pending migrations of the type migrations' shape, each an update of one graph_nodes row by
// its key that sets a literal and a safe insert into graph_tuples, are both admitted beside the
// question triggers: 20261203111020, as the store's file holds it, and a later one that updates
// another supertag node. The later migration names graph_nodes too, and an earlier pending
// migration may name a relation that a statement of the migration names in a bounded insert into
// it or a bounded update of it by its primary key, so the rule that refuses the routes around the
// proof through such a relation
// (TestCensusRefusesASafeTupleInsertAfterAnEarlierPendingRouteAroundTheProof) refuses no release
// of type migrations. Each migration then runs on the catalog, in a transaction the test rolls
// back.
func TestCensusAdmitsTwoPendingNodeUpdatesEachBesideASafeTupleInsert(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := productionCatalog(t, ctx)
	later := caseMigration("graph_supertags_callout_waits_on_person",
		`update graph_nodes set attributes = '{"block_type": true, "waits_on_person": false}'::jsonb where kind = 'supertag' and id = 'callout';`+"\n"+safeTupleInsert+";")
	report := store.census(t, ctx, store.askWaitsOnPerson, later)
	first := report.Pending[0]
	if tuples, ok := tableNamed(first, "graph_tuples"); len(first.Refusals) != 0 || !ok || tuples.BoundedWrites != 1 {
		t.Fatalf("%s: refusals %q, graph_tuples %+v (found %v); want graph_tuples admitted for 1 bounded write and no refusal", first.Migration.Name, first.Refusals, tuples, ok)
	}
	entry := admittedTuples(t, report, 1)
	nodes, ok := tableNamed(entry, "graph_nodes")
	if !ok || !nodes.Exists || nodes.Bytes <= 1 || nodes.BoundedWrites != 1 {
		t.Fatalf("the census read graph_nodes as %+v (found %v); want it above the one-byte limit and admitted for 1 bounded write", nodes, ok)
	}
	runsRolledBack(t, ctx, store.conn, store.askWaitsOnPerson)
	runsRolledBack(t, ctx, store.conn, later)
}
