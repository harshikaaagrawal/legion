package pgmigrate

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/testpg"
	"github.com/sjawhar/envoy/internal/testwait"
)

// Every statement form the repository's migrations take a lock with names its table, once, with
// a public. qualifier, quotes and case removed; a statement inside a comment or a string literal
// names nothing, and one inside a DO block is read like any other. A function's body is defined by
// the migration, not run, so a statement inside it names nothing. A foreign key locks the table it
// references (SHARE ROW EXCLUSIVE), so a table that is only referenced is touched too.
func TestTouchedTablesFindsEveryStatementFormTheMigrationsUse(t *testing.T) {
	t.Parallel()
	for sql, want := range map[string][]string{
		"alter table messages add column broadcast_position integer;":                                                             {"messages"},
		"ALTER TABLE IF EXISTS ONLY public.asks DROP CONSTRAINT x;":                                                               {"asks"},
		"create unique index message_deliveries_one_acceptance on message_deliveries (message_id) where accepted_at is not null;": {"message_deliveries"},
		"create index concurrently if not exists i on only \"events\" (id);":                                                      {"events"},
		"drop table if exists old_a, old_b;":                                                                                      {"old_a", "old_b"},
		"truncate table only t1, t2;":                                                                                             {"t1", "t2"},
		"create index on events (id);":                                                                                            {"events"},
		"create unique index on only events (id);":                                                                                {"events"},
		"create trigger trg before insert on comments for each row execute function f();":                                         {"comments"},
		// A trigger that fires on truncate names its event and then its table: `on` is a reserved
		// word, so no table is named by it unquoted.
		"create trigger snap after insert or update or delete or truncate on route_roster for each statement execute function f();": {"route_roster"},
		"create trigger snap after truncate on route_roster for each statement execute function f();":                               {"route_roster"},
		"create trigger people_not_truncated before truncate on people for each statement execute function f();":                    {"people"},
		"create trigger t after insert or truncate or update on comments for each statement execute function f();":                  {"comments"},
		"drop trigger comments_embeddings_enqueue on comments;":                                                                     {"comments"},
		"DROP TRIGGER IF EXISTS asks_embeddings_enqueue ON \"asks\";":                                                               {"asks"},
		"update events set payload = '{}' where type = 'x';":                                                                        {"events"},
		"delete from refs where kind is null;":                                                                                      {"refs"},
		"insert into user_agent_read (login) select login from users;":                                                              {"user_agent_read"},
		"lock table asks in access exclusive mode;":                                                                                 {"asks"},
		"-- alter table commented_out add column x integer;\ncreate table fresh (id integer);":                                      nil,
		"do $$ begin delete from artifacts where id is null; end $$;":                                                               {"artifacts"},
		"create table keys (id uuid not null references broadcasts(id), login text);":                                               {"broadcasts"},
		"alter table comments add constraint comments_ask foreign key (ask_id) references public.asks (id);":                        {"asks", "comments"},
		// An update may name its table under an alias; 0043 and 0044 rewrite comments that way.
		"update comments c set turn = 'human' from asks a where a.id = c.ask_id;":                                                  {"comments"},
		"UPDATE artifact_versions AS v SET markdown = '' WHERE false;":                                                             {"artifact_versions"},
		"insert into keys (k) values (1) on conflict (k) do update set k = excluded.k;":                                            {"keys"},
		"create function f() returns trigger language plpgsql as $$ begin insert into things (id) values (1); return new; end $$;": nil,
		"create or replace function g() returns void language sql as $fn$ update things set kind = null $fn$;":                     nil,
		"create function h() returns void language sql as 'delete from things';":                                                   nil,
		"insert into notes (body) values ('update things set kind = null -- or /* */');":                                           {"notes"},
		"do language plpgsql $body$ begin update things set kind = 'x'; end $body$;":                                               {"things"},
		// A truncate trigger's event is followed by on or by or, never a table: the create trigger
		// form reads its table, once, and the truncate form reads a truncate statement beside it.
		"truncate t; create trigger x after truncate on t for each statement execute function f();": {"t"},
		"create trigger x after truncate on public.t for each statement execute function f();":      {"t"},
		"create trigger y after truncate or insert on t for each statement execute function f();":   {"t"},
		"truncate orders, o, on_hold;": {"o", "on_hold", "orders"},
	} {
		if got := TouchedTables(sql); !slices.Equal(got, want) {
			t.Errorf("TouchedTables(%q) = %v, want %v", sql, got, want)
		}
	}
}

// Postgres 17+ reads a vertical tab as whitespace between words (scan.l's space), so a migration
// whose words a \v separates touches the same tables as the one written with spaces.
func TestTouchedTablesReadsVerticalTabAsSpace(t *testing.T) {
	t.Parallel()
	for _, sql := range []string{
		"alter table messages add column y integer;",
		"create index i on events (id);",
		"insert into notes (body) values ('x');",
		"update comments c set turn = 'human' where true;",
		"lock table asks in access exclusive mode;",
	} {
		want := TouchedTables(sql)
		if len(want) == 0 {
			t.Fatalf("TouchedTables(%q) names nothing", sql)
		}
		vertical := strings.ReplaceAll(sql, " ", "\v")
		if got := TouchedTables(vertical); !slices.Equal(got, want) {
			t.Errorf("TouchedTables(%q) = %v, want %v", vertical, got, want)
		}
	}
}

// CensusTables does not need the foreign-key catalog for a migration that writes no row, so a
// pure DDL migration stays readable when its caller cannot query that catalog.
func TestCensusTablesSkipsForeignKeysForAMigrationThatDoesNotWriteRows(t *testing.T) {
	t.Parallel()
	got, err := CensusTables(context.Background(), refusingCatalogQuerier{}, "alter table things add column note text")
	if err != nil {
		t.Fatalf("CensusTables: %v", err)
	}
	if want := []TouchedTable{{Name: "things"}}; !slices.Equal(got, want) {
		t.Errorf("CensusTables = %#v, want %#v", got, want)
	}
}

type refusingCatalogQuerier struct{}

func (refusingCatalogQuerier) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return nil, errors.New("unexpected catalog query")
}

func (refusingCatalogQuerier) QueryRow(context.Context, string, ...any) pgx.Row {
	return nil
}

// A dropped table's own foreign keys go with it, and dropping each takes ACCESS EXCLUSIVE on the
// table it references, so the census reads that table, reached from the dropped one. A table that
// references the dropped one is not reached: drop table without cascade refuses while one does.
func TestADroppedTableReachesTheTablesItsForeignKeysReference(t *testing.T) {
	t.Parallel()
	keys := []foreignKey{{from: "polls", to: "records", onDelete: "a"}, {from: "notes", to: "polls", onDelete: "a"}}
	got := reachedByForeignKeys(map[string]rowWrite{"polls": dropsTable}, keys)
	if want := map[string]string{"records": "polls"}; !maps.Equal(got, want) {
		t.Errorf("reachedByForeignKeys(drop polls) = %v, want %v", got, want)
	}
}

// An index a migration drops or alters is named, so CensusTables can resolve it to its table.
func TestTouchedIndexesFindsDropAndAlterIndex(t *testing.T) {
	t.Parallel()
	got := touchedIndexes("drop index asks_search;\nalter index messages_reply_to rename to messages_in_reply_to;")
	if want := []string{"asks_search", "messages_reply_to"}; !slices.Equal(got, want) {
		t.Errorf("touchedIndexes = %v, want %v", got, want)
	}
}

// The foreign keys a pending migration adds are read from its create table and alter table
// statements, from the statement's table, cascading when the statement says on delete cascade,
// wherever the statement stands: inside a DO block too, behind the usual guard on pg_constraint. A
// references inside a literal or another statement adds none.
func TestAddedForeignKeysReadsTheKeysAMigrationAdds(t *testing.T) {
	t.Parallel()
	for sql, want := range map[string][]foreignKey{
		"create table keys (id uuid not null references broadcasts(id) on delete cascade, login text);":                          {{from: "keys", to: "broadcasts", onDelete: "c"}},
		"ALTER TABLE public.comments ADD CONSTRAINT c FOREIGN KEY (ask_id) REFERENCES public.asks (id);":                         {{from: "comments", to: "asks", onDelete: "a"}},
		"alter table things add column note text; create table notes (body text default 'references things');":                   nil,
		"create table a (id int primary key);\ncreate table b (a_id int references a, c_id int references c on delete cascade);": {{from: "b", to: "a", onDelete: "c"}, {from: "b", to: "c", onDelete: "c"}},

		// Inside a DO block, and behind the usual guard on pg_constraint.
		"do $$ begin alter table things add column parent_id integer references parent on delete cascade; end $$;": {{from: "things", to: "parent", onDelete: "c"}},
		"do $$ begin if not exists (select from pg_constraint where conname = 'k') then " +
			"alter table things add constraint k foreign key (parent_id) references parent; end if; end $$;": {{from: "things", to: "parent", onDelete: "a"}},
	} {
		if got := addedForeignKeys(readMigration(sql).code); !slices.Equal(got, want) {
			t.Errorf("addedForeignKeys(%q) = %v, want %v", sql, got, want)
		}
	}
}

// The report is one census: line per fact, each refusal under its migration, ending with the
// verdict; a lock holder is named by its session metadata and never its query. A table a foreign
// key reaches says from where, and a size above the limit never prints as the limit itself.
func TestReportWritesCountsAndEndsWithTheVerdict(t *testing.T) {
	t.Parallel()
	count := int64(3)
	age := 2*time.Hour + 14*time.Minute
	report := &Report{VersionTable: "schema_migrations", SchemaVersion: 52, TableLimit: CensusTableLimit, LongTransaction: CensusLongTransaction, Pending: []MigrationCensus{{
		Migration: Migration{Version: 53, Name: "0053_x.up.sql", CensusName: "0053_x.census.sql", Census: "select 1"},
		Tables: []TableCensus{
			{Name: "asks", Exists: true, Rows: 2113, Bytes: 8626176, Holders: []Session{{PID: 4242, User: "dispatch", Application: "psql", State: "idle in transaction", XactAge: &age}}},
			{Name: "later", Exists: false},
			{Name: "single", Exists: true, Rows: 1, Bytes: 8192},
			{Name: "followers", Exists: true, Bytes: 16384, Through: "asks"},
			{Name: "broadcasts", Exists: true, Bytes: 1115660288},
		},
		Count:    &count,
		Refusals: []string{"its census counts 3 (0053_x.census.sql); the migration would refuse or rewrite what those rows hold"},
	}}}
	var out strings.Builder
	report.Write(&out)
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	for _, want := range []string{
		"census: schema version 52 (schema_migrations); pending: 0053_x.up.sql",
		"census: 0053_x.up.sql touches asks: 2,113 rows, 8.2 MiB (limit 1.0 GiB); locks held by other sessions: pid 4242 (user dispatch, application \"psql\", idle in transaction, transaction open 2h14m0s)",
		"census: 0053_x.up.sql touches later: not in the database yet",
		"census: 0053_x.up.sql touches single: 1 row, 8.0 KiB (limit 1.0 GiB); locks held by other sessions: none",
		"census: 0053_x.up.sql touches followers through a foreign key with asks: 16.0 KiB; locks held by other sessions: none",
		"census: 0053_x.up.sql touches broadcasts: 1,115,660,288 bytes, above the 1,073,741,824 bytes limit, so its rows were not counted; locks held by other sessions: none",
		"census: REFUSED 0053_x.up.sql: its census counts 3 (0053_x.census.sql); the migration would refuse or rewrite what those rows hold",
		"census: transactions open longer than 1m0s, or of an age the census cannot see: none",
	} {
		if !slices.Contains(lines, want) {
			t.Errorf("report lacks %q; got:\n%s", want, out.String())
		}
	}
	if last := lines[len(lines)-1]; last != "census: REFUSED (1 reason)" {
		t.Errorf("last line = %q, want the verdict", last)
	}
}

// Every refusal the verdict counts is printed, whatever its text: the report promises every
// reason is in it.
func TestReportPrintsEveryRefusalItCounts(t *testing.T) {
	t.Parallel()
	report := &Report{VersionTable: "schema_migrations", SchemaVersion: 1, TableLimit: CensusTableLimit, LongTransaction: CensusLongTransaction, Pending: []MigrationCensus{{
		Migration: Migration{Version: 2, Name: "0002_x.up.sql"},
		Refusals:  []string{"things is held by an old transaction"},
	}}}
	var out strings.Builder
	report.Write(&out)
	if !strings.Contains(out.String(), "census: REFUSED 0002_x.up.sql: things is held by an old transaction\n") || !strings.HasSuffix(out.String(), "census: REFUSED (1 reason)\n") {
		t.Errorf("report:\n%s", out.String())
	}
}

// A table above the limit that an exempt migration touches is still printed with its size and the
// limit, with why the limit does not apply, so the report never falls silent about a large table.
func TestReportPrintsAnExemptMigrationsLargeTable(t *testing.T) {
	t.Parallel()
	report := &Report{VersionTable: "schema_migrations", SchemaVersion: 121, TableLimit: CensusTableLimit, LongTransaction: CensusLongTransaction, Pending: []MigrationCensus{{
		Migration:          Migration{Version: 122, Name: "0122_x.up.sql"},
		TableSizeExemption: "create function and create trigger",
		Tables:             []TableCensus{{Name: "artifact_versions", Exists: true, Bytes: 5583457484}},
	}}}
	var out strings.Builder
	report.Write(&out)
	want := "census: 0122_x.up.sql touches artifact_versions: 5.2 GiB, above the 1.0 GiB limit, from which the migration is exempt because its statements are only create function and create trigger, which change only the catalog or the transaction's own settings, or take a lock, and read no existing row, so its rows were not counted; locks held by other sessions: none\n"
	if !strings.Contains(out.String(), want) || !strings.HasSuffix(out.String(), "census: ok\n") {
		t.Errorf("report:\n%s\nwant the line %q and census: ok", out.String(), want)
	}
}

// A fresh database's report is one line and the verdict.
func TestReportOfAFreshDatabaseIsOneLine(t *testing.T) {
	t.Parallel()
	var out strings.Builder
	(&Report{VersionTable: "schema_migrations", Fresh: true, TableLimit: CensusTableLimit, LongTransaction: CensusLongTransaction}).Write(&out)
	if got, want := out.String(), "census: fresh database, nothing to check\ncensus: ok\n"; got != want {
		t.Errorf("report = %q, want %q", got, want)
	}
}

// A session of another role shows its pid, role and application, and Postgres hides its state
// and transaction age from a role without pg_read_all_stats; the report says each is hidden
// rather than printing an empty field. A session that is idle and shows no transaction start was
// in no transaction, and says so rather than that its age is hidden; one whose state says it is in
// a transaction or running and that shows none (a WAL sender, whose transaction start Postgres
// never records) has an age the census cannot see, and says that. An autovacuum worker shows no
// role, and says what it is. A transaction's age is printed as Postgres measured it, to the
// microsecond, never rounded.
func TestSessionStringSaysWhatPostgresHides(t *testing.T) {
	t.Parallel()
	age := 59*time.Second + 500123*time.Microsecond
	for session, want := range map[Session]string{
		{PID: 79, User: "other"}:                                                 `pid 79 (user other, application "", state not visible, transaction age not visible)`,
		{PID: 464}:                                                               `pid 464 (user not visible, application "", state not visible, transaction age not visible)`,
		{PID: 798, Autovacuum: true}:                                             `pid 798 (autovacuum worker, application "", state not visible, transaction age not visible)`,
		{PID: 85, User: "dispatch", State: "idle"}:                               `pid 85 (user dispatch, application "", idle, in no transaction when read)`,
		{PID: 82, User: "dispatch", State: "disabled"}:                           `pid 82 (user dispatch, application "", disabled, transaction age not visible)`,
		{PID: 86, User: "dispatch", State: "idle in transaction"}:                `pid 86 (user dispatch, application "", idle in transaction, transaction age not visible)`,
		{PID: 87, User: "dispatch", State: "active"}:                             `pid 87 (user dispatch, application "", active, transaction age not visible)`,
		{PID: 80, User: "dispatch", State: "idle in transaction", XactAge: &age}: `pid 80 (user dispatch, application "", idle in transaction, transaction open 59.500123s)`,
	} {
		if got := session.String(); got != want {
			t.Errorf("Session.String() = %q, want %q", got, want)
		}
	}
}

// A lock holder refuses the migration when it would hold up the migration's lock past the
// lock_timeout it waits under: a transaction open at least the bound, measured unrounded, or one
// whose age the census cannot see. An autovacuum worker does not, however long it has run, because
// Postgres cancels it once the migration has waited deadlock_timeout for its lock - unless it is an
// anti-wraparound vacuum, which Postgres does not cancel, or deadlock_timeout is not shorter than
// the migration's lock_timeout, so the migration gives up first. Whether a vacuum is
// anti-wraparound is its activity's to say: Postgres marks it so when it launches it, so a vacuum
// launched before its table passed its freeze age is not, and only where the activity says
// nothing - hidden from the census's role, or not tracked - does the census take the table's age
// for it.
func TestAHolderRefusesOnlyWhatWouldHoldTheMigrationPastItsLockTimeout(t *testing.T) {
	t.Parallel()
	young, old := 5*time.Second, 2*time.Hour
	short, past := 59500*time.Millisecond, 60500*time.Millisecond
	yes, no := true, false
	hidden := lockHolder{Session: Session{PID: 798, Autovacuum: true}}
	regular := lockHolder{Session: Session{PID: 799, Autovacuum: true, XactAge: &old}, antiWraparound: &no}
	wraparound := lockHolder{Session: Session{PID: 800, Autovacuum: true, XactAge: &young}, antiWraparound: &yes}
	untracked := lockHolder{Session: Session{PID: 801, Autovacuum: true, State: "disabled"}, antiWraparound: &no}
	for name, tc := range map[string]struct {
		holder                      lockHolder
		pastFreezeAge, cancellation bool
		want                        string
	}{
		"an autovacuum Postgres cancels":                  {holder: hidden, cancellation: true},
		"an old autovacuum Postgres cancels":              {holder: regular, cancellation: true},
		"a regular vacuum of a table past its freeze age": {holder: regular, pastFreezeAge: true, cancellation: true},
		"an anti-wraparound vacuum":                       {holder: wraparound, cancellation: true, want: "pid 800 (autovacuum worker, application \"\", state not visible, transaction open 5s) holds a lock on things, and it is an anti-wraparound autovacuum"},
		"a hidden vacuum of a table past its freeze age":  {holder: hidden, pastFreezeAge: true, cancellation: true, want: "holds a lock on things, which is past its freeze age, so it may be an anti-wraparound autovacuum, which Postgres does not cancel for the migration's lock; granting the census's role pg_read_all_stats lets the census read which"},
		// With track_activities off Postgres shows the worker as disabled with an empty activity,
		// which says nothing about why it was launched, even to a role that may read it.
		"an untracked vacuum of a table past its freeze age": {holder: untracked, pastFreezeAge: true, cancellation: true, want: "holds a lock on things, which is past its freeze age, so it may be an anti-wraparound autovacuum, which Postgres does not cancel for the migration's lock; Postgres records no activity for it with track_activities off, so the census cannot read which"},
		"an untracked vacuum of a table short of it":         {holder: untracked, cancellation: true},
		"an autovacuum outlasting the lock timeout":          {holder: hidden, want: "deadlock_timeout is not shorter than the migration's lock_timeout of 500ms"},
		// Only a holder of another role has its state and age hidden, and only then is the grant
		// named as what lets the census read the age.
		"a session whose age Postgres hides": {holder: lockHolder{Session: Session{PID: 79, User: "other"}}, cancellation: true, want: "Postgres hides its transaction's age from the census's role, which is not the session's role, so the census cannot rule out a transaction older than 1m0s; granting the census's role pg_read_all_stats lets the census read the age"},
		// A holder whose state the census sees, idle when pg_stat_activity was read in the query
		// that read pg_locks, was between transactions, so it holds one younger than that query.
		"a session of a visible role between transactions": {holder: lockHolder{Session: Session{PID: 85, User: "dispatch", State: "idle"}}, cancellation: true},
		// One whose state says it is in a transaction, or running, yet shows no transaction start
		// is not: Postgres records none for a WAL sender, to any role.
		"a session in a transaction with no transaction start": {holder: lockHolder{Session: Session{PID: 86, User: "dispatch", State: "idle in transaction"}}, cancellation: true, want: "pid 86 (user dispatch, application \"\", idle in transaction, transaction age not visible) holds a lock on things, and Postgres records no transaction start for it though its state is idle in transaction (it records none for a WAL sender, to any role), so the census cannot rule out a transaction older than 1m0s"},
		"a running session with no transaction start":          {holder: lockHolder{Session: Session{PID: 87, User: "dispatch", State: "active"}}, cancellation: true, want: "Postgres records no transaction start for it though its state is active"},
		"a session Postgres does not track":                    {holder: lockHolder{Session: Session{PID: 82, User: "dispatch", State: "disabled"}}, cancellation: true, want: "Postgres records no transaction start for it with track_activities off, so the census cannot rule out a transaction older than 1m0s"},
		"an old transaction":                                   {holder: lockHolder{Session: Session{PID: 80, User: "dispatch", XactAge: &old}}, cancellation: true, want: "has held a lock on things for 2h0m0s, longer than 1m0s"},
		"a young transaction":                                  {holder: lockHolder{Session: Session{PID: 81, User: "dispatch", XactAge: &young}}, cancellation: true},
		"a transaction half a second short of the bound":       {holder: lockHolder{Session: Session{PID: 83, User: "dispatch", XactAge: &short}}, cancellation: true},
		"a transaction half a second past the bound":           {holder: lockHolder{Session: Session{PID: 84, User: "dispatch", XactAge: &past}}, cancellation: true, want: "transaction open 1m0.5s) has held a lock on things for 1m0.5s, longer than 1m0s"},
	} {
		got := holderRefusal(tc.holder, "things", tc.pastFreezeAge, lockBound{setting: "500ms", cancelsAutovacuum: tc.cancellation}, time.Minute)
		if (tc.want == "") != (got == "") || !strings.Contains(got, tc.want) {
			t.Errorf("%s: holderRefusal = %q, want %q", name, got, tc.want)
		}
	}
}

// The census judges a migration's lock holders by every lock_timeout its statements wait under:
// the Timeout Exec of the census's Locking sets (LockTimeout for the zero Locking) until the
// migration sets its own, then each value it sets, as Postgres would read it. A SET in a comment or
// a literal sets nothing. Under a Locking of 300 ms, a migration that sets no lock_timeout before a
// statement waits under 300ms, in each of the two places that bound is read: before its first SET,
// and for a text that holds no statement at all.
func TestMigrationLockTimeoutsReadsEveryBoundAMigrationWaitsUnder(t *testing.T) {
	t.Parallel()
	for sql, want := range map[string][]string{
		"alter table asks add column note text;":                                                       {lockTimeoutSetting},
		"-- why\nset local lock_timeout = '500ms';\n\nalter table asks add constraint c check (true);": {"500ms"},
		"SET LOCK_TIMEOUT TO 750;\nalter table asks add column note text":                              {"750"},
		"alter table a add column b text; set lock_timeout = '2s'; alter table c add column d text;":   {lockTimeoutSetting, "2s"},
		"set session lock_timeout = 'it''s'; set local lock_timeout = default;":                        {"it's", "default"},
		"/* set local lock_timeout = '1ms'; */ select 'set lock_timeout = ''1ms'''; ":                  {lockTimeoutSetting},
		"set local statement_timeout = '1s'; alter table a add column b text":                          {lockTimeoutSetting},
		"": {lockTimeoutSetting},
	} {
		if got := (Locking{}).migrationLockTimeouts(sql); !slices.Equal(got, want) {
			t.Errorf("migrationLockTimeouts(%q) = %q, want %q", sql, got, want)
		}
	}
	short := Locking{Timeout: 300 * time.Millisecond}
	for sql, want := range map[string][]string{
		"alter table asks add column note text;":                                                     {"300ms"},
		"alter table a add column b text; set lock_timeout = '2s'; alter table c add column d text;": {"300ms", "2s"},
		"": {"300ms"},
	} {
		if got := short.migrationLockTimeouts(sql); !slices.Equal(got, want) {
			t.Errorf("under a Locking of %v, migrationLockTimeouts(%q) = %q, want %q", short.Timeout, sql, got, want)
		}
	}
}

// Postgres hides a session's query from a role that may not see it by answering the placeholder
// <insufficient privilege> rather than null, as it does for every other column of that session,
// so the diagnosis says the query is not visible for both - the three ways a statement can be
// unreadable read alike. No value is involved: the placeholder holds no literal, number or
// comment for the redactor to take out. A query that is visible is printed only as redactedQuery
// leaves it, quoted.
func TestHolderDiagnosisSaysAQueryItMayNotSeeIsNotVisible(t *testing.T) {
	t.Parallel()
	hidden := "<insufficient privilege>"
	shown := "select 'ghp_SECRET' from asks where id = 42"
	for name, tc := range map[string]struct {
		query *string
		want  string
	}{
		"null, as Postgres answers for a session that has ended": {nil, "not visible"},
		"the placeholder, for a session the role may not see":    {&hidden, "not visible"},
		"a query the role may see":                               {&shown, `"select ? from asks where id = ?"`},
	} {
		if got := visibleQuery(tc.query); got != tc.want {
			t.Errorf("%s: visibleQuery() = %q, want %q", name, got, tc.want)
		}
	}
}

// The census judges a lock holder on a table that a transactional migration first-locks against
// the first lock's bound (FirstLockTimeout, 2 s in production): where deadlock_timeout (1 s on the
// test server) is shorter than that bound, a routine autovacuum on that table is admitted even
// when the migration's own statements set a 500 ms lock_timeout. A non-transactional migration
// takes no first lock, and the census judges its holders against the bound its build runs under,
// the Locking's IndexBuildTimeout (IndexBuildLockTimeout, 5 min in production): a routine
// autovacuum on its table is admitted under the zero Locking, and under a Locking whose Timeout
// alone is 500 ms, which does not shorten the build's bound. A routine autovacuum on a table the
// runner does not first-lock, a routine autovacuum on a non-transactional migration whose
// IndexBuildTimeout is not longer than deadlock_timeout, and a routine autovacuum on a
// first-locked table when the Locking's own Timeout shortens the first lock below deadlock_timeout
// (whose refusal names the first lock) are all refused. An anti-wraparound autovacuum is refused
// whatever the bound (TestAHolderRefusesOnlyWhatWouldHoldTheMigrationPastItsLockTimeout).
func TestCensusAdmitsRoutineAutovacuumOnAFirstLockedTable(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn := connect(t, ctx, testpg.URL(t))
	if _, err := conn.Exec(ctx, "create table things (id integer, kind text); create table other (id integer)"); err != nil {
		t.Fatal(err)
	}
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	var thingsOID, otherOID uint32
	if err := tx.QueryRow(ctx, "select 'things'::regclass::oid, 'other'::regclass::oid").Scan(&thingsOID, &otherOID); err != nil {
		t.Fatal(err)
	}

	old, no := 3*time.Hour, false
	routine := lockHolder{Session: Session{PID: 799, Autovacuum: true, XactAge: &old}, antiWraparound: &no}

	txMigration := triggerMigration("things")
	txCode := readMigration(txMigration.SQL).code
	txTouches := matchedTouches(txCode)
	nonTxMigration := Migration{
		Version:          2,
		Name:             "0002_things_kind.up.sql",
		NonTransactional: true,
		SQL:              "-- pgmigrate:non-transactional\ncreate index concurrently if not exists things_kind on things (kind);",
	}
	nonTxCode := readMigration(nonTxMigration.SQL).code

	entry := MigrationCensus{Migration: txMigration}
	bounds, err := (Locking{}).lockBoundsOf(ctx, tx, &entry, txCode, txTouches, nil)
	if err != nil {
		t.Fatalf("lockBoundsOf (transactional): %v", err)
	}
	if got := holderRefusal(routine, "things", false, bounds.forTable(thingsOID), time.Minute); got != "" {
		t.Errorf("routine autovacuum on first-locked table of 500ms transactional migration: holderRefusal = %q, want admitted (\"\")", got)
	}
	// A table the runner does not first-lock (e.g. one a foreign key reaches from rows the
	// migration writes) is still judged against the migration's own 500 ms statement bound.
	otherBound := bounds.forTable(otherOID)
	if got := holderRefusal(routine, "other", false, otherBound, time.Minute); !strings.Contains(got, "migration's lock_timeout of 500ms") {
		t.Errorf("routine autovacuum on non-first-locked table: holderRefusal = %q, want migration lock_timeout refusal", got)
	}

	// A shorter Locking.Timeout shortens the first lock too; below deadlock_timeout the refusal
	// names the first lock.
	shortEntry := MigrationCensus{Migration: txMigration}
	shortBounds, err := (Locking{Timeout: 500 * time.Millisecond}).lockBoundsOf(ctx, tx, &shortEntry, txCode, txTouches, nil)
	if err != nil {
		t.Fatalf("lockBoundsOf (short Locking): %v", err)
	}
	if got := holderRefusal(routine, "things", false, shortBounds.forTable(thingsOID), time.Minute); !strings.Contains(got, "first-lock lock_timeout of 500ms") {
		t.Errorf("routine autovacuum on first-locked table under 500ms Locking: holderRefusal = %q, want first-lock refusal", got)
	}

	// A non-transactional migration takes no first lock, so a routine autovacuum on its table is
	// judged against the bound its build runs under, the Locking's IndexBuildTimeout: under the
	// zero Locking that is 300000ms, which Postgres cancels the autovacuum within, and a Locking's
	// Timeout alone does not shorten it.
	for _, locking := range []Locking{{}, {Timeout: 500 * time.Millisecond}} {
		buildEntry := MigrationCensus{Migration: nonTxMigration}
		buildBounds, err := locking.lockBoundsOf(ctx, tx, &buildEntry, nonTxCode, matchedTouches(nonTxCode), nil)
		if err != nil {
			t.Fatalf("lockBoundsOf (non-transactional, Timeout %v): %v", locking.Timeout, err)
		}
		bound := buildBounds.forTable(thingsOID)
		if bound.setting != "300000ms" || bound.ofFirstLock {
			t.Errorf("a non-transactional migration under a Locking of Timeout %v is judged against %+v, want the index build's 300000ms", locking.Timeout, bound)
		}
		if got := holderRefusal(routine, "things", false, bound, time.Minute); got != "" {
			t.Errorf("routine autovacuum on non-transactional migration under a Locking of Timeout %v: holderRefusal = %q, want admitted (\"\")", locking.Timeout, got)
		}
	}
	// Under an IndexBuildTimeout of 500 ms it is judged against that bound and refused.
	nonTxEntry := MigrationCensus{Migration: nonTxMigration}
	nonTxBounds, err := (Locking{Timeout: 500 * time.Millisecond, IndexBuildTimeout: 500 * time.Millisecond}).lockBoundsOf(ctx, tx, &nonTxEntry, nonTxCode, matchedTouches(nonTxCode), nil)
	if err != nil {
		t.Fatalf("lockBoundsOf (non-transactional): %v", err)
	}
	if got := holderRefusal(routine, "things", false, nonTxBounds.forTable(thingsOID), time.Minute); !strings.Contains(got, "migration's lock_timeout of 500ms") {
		t.Errorf("routine autovacuum on non-transactional migration under a 500ms IndexBuildTimeout: holderRefusal = %q, want deadlock_timeout refusal", got)
	}
}

// routineAutovacuumHolder is a select of one row as lockHoldersQuery reads a session: an
// autovacuum worker, pid 799, three hours into its transaction, whose activity Postgres shows and
// does not mark anti-wraparound, which is a routine autovacuum.
const routineAutovacuumHolder = `select 799, '', '', 'active', interval '3 hours', true, false`

// censusTable judges a lock holder on a table the runner first-locks against the first lock's
// bound (lockBounds.forTable): a routine autovacuum holding things, which a transactional
// migration whose own statements wait 500 ms (triggerMigration) first-locks, is admitted, since
// deadlock_timeout (1 s on the test server) is shorter than the first lock's 2 s. The bounds are
// the ones the census reads for that migration (lockBoundsOf). No test can start an autovacuum on
// demand, so the spy answers censusTable's read of the table's lock holders with one routine
// autovacuum (routineAutovacuumHolder). The control is the same row with the first lock off, the
// lockBounds the census reads where the runner first-locks none of the migration's tables:
// censusTable judges the autovacuum against the statements' 500 ms, which deadlock_timeout is not
// shorter than, and refuses it, naming that bound.
func TestCensusTableAdmitsARoutineAutovacuumOnAFirstLockedTable(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn := connect(t, ctx, testpg.URL(t))
	if _, err := conn.Exec(ctx, "create table things (id integer); insert into things values (1)"); err != nil {
		t.Fatal(err)
	}
	migration := triggerMigration("things")
	code := readMigration(migration.SQL).code
	for _, row := range []struct {
		name string
		// firstLock says the row keeps the first lock's bound the census read.
		firstLock bool
		// refusal is what the row's one refusal says, empty where the holder is admitted.
		refusal string
	}{
		{"a first-locked table", true, ""},
		{"control: the first lock off", false, "the migration's lock_timeout of 500ms"},
	} {
		t.Run(row.name, func(t *testing.T) {
			tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback(ctx)
			set, args := setConfig(true, Locking{}.censusSettings())
			if _, err := tx.Exec(ctx, set, args...); err != nil {
				t.Fatalf("set the census's settings: %v", err)
			}
			entry := &MigrationCensus{Migration: migration}
			bounds, err := Locking{}.lockBoundsOf(ctx, tx, entry, code, matchedTouches(code), nil)
			if err != nil {
				t.Fatalf("lockBoundsOf: %v", err)
			}
			if bounds.statements.setting != "500ms" || bounds.statements.cancelsAutovacuum || bounds.firstLock.setting != "2000ms" || !bounds.firstLock.cancelsAutovacuum || len(bounds.firstLocked) != 1 {
				t.Fatalf("the census reads the bounds %+v for %s, want its statements' 500ms, within which Postgres does not cancel an autovacuum, and the first lock's 2000ms, within which it does, on one table", bounds, migration.Name)
			}
			if !row.firstLock {
				bounds = lockBounds{statements: bounds.statements}
			}
			spy := &spyTx{Tx: tx, holders: routineAutovacuumHolder}
			if err := (Locking{}).censusTable(ctx, spy, TouchedTable{Name: "things"}, readBoundOptions(CensusTableLimit, CensusStatementTimeout), bounds, entry, &writeReading{}); err != nil {
				t.Fatalf("censusTable: %v", err)
			}
			if len(entry.Tables) != 1 || len(entry.Tables[0].Holders) != 1 || !entry.Tables[0].Holders[0].Autovacuum {
				t.Fatalf("censusTable read %+v, want things held by the spy's one autovacuum", entry.Tables)
			}
			switch {
			case row.refusal == "" && len(entry.Refusals) != 0:
				t.Errorf("censusTable refused a routine autovacuum on a first-locked table: %q, want it admitted", entry.Refusals)
			case row.refusal != "" && (len(entry.Refusals) != 1 || !strings.Contains(entry.Refusals[0], row.refusal)):
				t.Errorf("censusTable's refusals with the first lock off are %q, want one naming %q", entry.Refusals, row.refusal)
			}
		})
	}
}

// Census hands the first lock's table set (lockBoundsOf) the foreign keys and the code the runner
// judges by, so a routine autovacuum holding a table that only they reveal is admitted under a
// migration whose own statements wait 500 ms, as on any first-locked table: parents, which only
// the catalog's foreign key of children, the table the migration drops, reveals, and things,
// which only the index name a drop index writes in the migration's code reveals. Each row runs
// Locking.Census itself on a database of its own whose version table records version 1, with the
// census's transaction read through the spy (CensusOptions.readThrough), which answers every read
// of a table's lock holders with one routine autovacuum (routineAutovacuumHolder). children, which
// the drop table names, is first-locked from its touches alone, so the keys decide parents alone.
// The control is an insert into children under the same 500 ms: it locks children and parents in
// modes no autovacuum blocks, so the runner first-locks neither, and the census refuses the
// autovacuum on each, naming the statements' bound.
func TestCensusJudgesTheTablesOnlyTheKeysOrTheCodeRevealAgainstTheFirstLock(t *testing.T) {
	t.Parallel()
	const parentsAndChildren = "create table parents (id integer primary key); create table children (id integer, parent integer references parents)"
	for _, row := range []struct {
		name, fixture, sql string
		// held is the table that only the foreign keys or the code reveal.
		held string
		// refused names, in the census's order, the tables on which the census refuses the
		// autovacuum; none where it admits it on every table.
		refused []string
	}{
		{"the table a dropped table's foreign key references", parentsAndChildren, "drop table children;", "parents", nil},
		{"the table of a dropped index", "create table things (id integer, kind text); create index things_kind on things (kind)", "drop index things_kind;", "things", nil},
		{"control: an insert, which first-locks no table", parentsAndChildren, "insert into children (id, parent) values (1, 1);", "parents", []string{"children", "parents"}},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			conn := connect(t, ctx, testpg.URL(t))
			if _, err := conn.Exec(ctx, "create table schema_migrations (version bigint primary key); insert into schema_migrations values (1); "+row.fixture); err != nil {
				t.Fatal(err)
			}
			migration := Migration{Version: 2, Name: "0002_migration.up.sql", SQL: "set local lock_timeout = '500ms';\n" + row.sql}
			options := CensusOptions{readThrough: func(tx pgx.Tx) pgx.Tx { return &spyTx{Tx: tx, holders: routineAutovacuumHolder} }}
			report, err := Locking{}.Census(ctx, conn, []Migration{migration}, "schema_migrations", options)
			if err != nil {
				t.Fatalf("census: %v", err)
			}
			if len(report.Pending) != 1 {
				t.Fatalf("the census read %d pending migrations, want 1, %s", len(report.Pending), migration.Name)
			}
			entry := report.Pending[0]
			held := slices.IndexFunc(entry.Tables, func(table TableCensus) bool { return table.Name == row.held })
			if held < 0 || !entry.Tables[held].Exists || len(entry.Tables[held].Holders) != 1 || !entry.Tables[held].Holders[0].Autovacuum {
				t.Fatalf("the census read the tables %+v, want %s among them, held by the spy's one autovacuum", entry.Tables, row.held)
			}
			if len(entry.Refusals) != len(row.refused) {
				t.Fatalf("the census refused %s with %q, want %d refusals, one on the autovacuum of each of %v", migration.Name, entry.Refusals, len(row.refused), row.refused)
			}
			for i, table := range row.refused {
				if refusal := entry.Refusals[i]; !strings.Contains(refusal, "holds a lock on "+table+", ") || !strings.Contains(refusal, "the migration's lock_timeout of 500ms") {
					t.Errorf("the census's refusal %d is %q, want the autovacuum on %s refused against the migration's lock_timeout of 500ms", i+1, refusal, table)
				}
			}
		})
	}
}

// A TOAST-only autovacuum can block a storage-option change even when nothing holds the heap.
// The real catalog supplies both OIDs; the spy (toastHolderTx) answers the read of the TOAST
// relation's holders with one autovacuum, anti-wraparound or routine, since no test can start an
// autovacuum on demand. The spy's rows therefore skip toastLockHoldersQuery and its mode filter;
// TestCensusJudgesARealHolderOfTheToastRelationByItsLockMode holds the TOAST relation from real
// sessions, in a mode the filter keeps and in one it drops, so there the filter itself decides.
func TestCensusChecksToastLocksForAlterTableStorageOptions(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn := connect(t, ctx, testpg.URL(t))
	if _, err := conn.Exec(ctx, `
		create table schema_migrations (version bigint primary key);
		insert into schema_migrations values (1);
		create table issues (id integer, body text);
		insert into issues values (1, 'payload');
	`); err != nil {
		t.Fatal(err)
	}
	var toastOID uint32
	var toast string
	var bytes int64
	if err := conn.QueryRow(ctx, `
		select reltoastrelid, reltoastrelid::regclass::text, pg_total_relation_size(oid)
		from pg_class where oid = 'public.issues'::regclass
	`).Scan(&toastOID, &toast, &bytes); err != nil {
		t.Fatal(err)
	}
	if toastOID == 0 {
		t.Fatal("the issues fixture has no attached TOAST relation")
	}
	const wraparound = `select 798, '', '', 'active', interval '5 seconds', true, true`
	for _, row := range []struct {
		name, sql, holder, refusal string
	}{
		{"set twice through the same parent OID",
			"alter table public.issues set (fillfactor = 80); alter table issues set (fillfactor = 90);",
			wraparound, "anti-wraparound autovacuum"},
		{"reset under the statements' timeout",
			"alter table public.issues reset (fillfactor);",
			routineAutovacuumHolder, "the migration's lock_timeout of 500ms"},
		{"unrelated ALTER TABLE on the same parent",
			"alter table public.issues add column note integer;",
			wraparound, ""},
	} {
		t.Run(row.name, func(t *testing.T) {
			migration := Migration{Version: 2, Name: "0002_issues.up.sql", SQL: "set local lock_timeout = '500ms';\n" + row.sql}
			spy := &toastHolderTx{oid: toastOID, holder: row.holder}
			options := CensusOptions{readThrough: func(tx pgx.Tx) pgx.Tx {
				spy.Tx = tx
				return spy
			}}
			report, err := Census(ctx, conn, []Migration{migration}, "schema_migrations", options)
			if err != nil {
				t.Fatal(err)
			}
			if len(report.Pending) != 1 {
				t.Fatalf("census read %d pending migrations, want 1", len(report.Pending))
			}
			entry := report.Pending[0]
			if len(entry.Tables) != 1 {
				t.Fatalf("census reported %+v, want only the issues heap", entry.Tables)
			}
			if table := entry.Tables[0]; table.Name != "issues" || !table.Exists || table.Rows != 1 || table.Bytes != bytes || len(table.Holders) != 0 {
				t.Errorf("census reported %+v, want issues, 1 row, %d bytes and no heap holders", table, bytes)
			}
			if row.refusal == "" {
				if spy.lookups != 0 || report.Refused() {
					t.Fatalf("unrelated ALTER TABLE made %d TOAST lookups and refused with %q", spy.lookups, entry.Refusals)
				}
				return
			}
			if spy.lookups != 1 || len(entry.Refusals) != 1 ||
				!refusalSays(entry, "TOAST relation "+toast+" (parent issues)", row.refusal, "diagnosis of pid") {
				t.Errorf("census made %d TOAST lookups and refused with %q, want one refusal on %s with parent issues and %q",
					spy.lookups, entry.Refusals, toast, row.refusal)
			}
		})
	}
}

type toastHolderTx struct {
	pgx.Tx
	oid     uint32
	holder  string
	lookups int
}

func (s *toastHolderTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	if sql == toastRelationsQuery {
		s.lookups++
	}
	if sql == toastLockHoldersQuery && len(args) == 1 && args[0] == s.oid {
		return s.Tx.Query(ctx, s.holder)
	}
	return s.Tx.Query(ctx, sql, args...)
}

// The census reads a storage-option change's TOAST holders through toastLockHoldersQuery, which
// keeps only the modes that conflict with the SHARE UPDATE EXCLUSIVE the change takes on the TOAST
// relation. Each row holds the TOAST relation of issues for real, from an open transaction on a
// second connection, so the query's own mode filter decides: a transaction that ran a
// storage-option change of its own holds SHARE UPDATE EXCLUSIVE there and is refused on the TOAST
// relation; one that inserted a body stored out of line holds ROW EXCLUSIVE there, which does not
// conflict, and is not. A read of such a body would hold nothing there by the time the census
// runs: Postgres releases its ACCESS SHARE on the TOAST relation once it has fetched the value,
// and a role without USAGE on the pg_toast schema cannot read or lock the relation itself. Before
// the census, each row reads from pg_locks the modes its holder holds on the TOAST relation, so a
// fixture that holds nothing there, or holds it in another mode than the row names, fails rather
// than passes. Both holders hold issues too, and the census reads the heap's holders in every mode
// (lockHoldersQuery), so it refuses each holder on the heap as well. LongTransaction is 5 ms, and
// the census runs once the holder's transaction is older than that, so its age alone never admits
// a holder.
func TestCensusJudgesARealHolderOfTheToastRelationByItsLockMode(t *testing.T) {
	t.Parallel()
	const long = 5 * time.Millisecond
	for _, row := range []struct {
		name string
		// hold is the statement the holder's open transaction runs.
		hold string
		// modes are the modes, sorted, in which the holder then holds the TOAST relation.
		modes []string
		// toastRefused says the census refuses the holder on the TOAST relation.
		toastRefused bool
	}{
		{"a storage-option change, which holds SHARE UPDATE EXCLUSIVE",
			"alter table issues set (fillfactor = 90)", []string{"ShareUpdateExclusiveLock"}, true},
		{"an insert of a value stored out of line, which holds ROW EXCLUSIVE",
			"insert into issues values (2, repeat('x', 10000))", []string{"RowExclusiveLock"}, false},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			url := testpg.URL(t)
			conn := connect(t, ctx, url)
			// Under storage external a body above the TOAST threshold, about 2 kB, is stored out of
			// line uncompressed, so writing it writes the TOAST relation.
			if _, err := conn.Exec(ctx, `
				create table schema_migrations (version bigint primary key);
				insert into schema_migrations values (1);
				create table issues (id integer, body text);
				alter table issues alter column body set storage external;
				insert into issues values (1, 'payload');
			`); err != nil {
				t.Fatal(err)
			}
			var toastOID uint32
			var toast string
			if err := conn.QueryRow(ctx, "select reltoastrelid, reltoastrelid::regclass::text from pg_class where oid = 'public.issues'::regclass").Scan(&toastOID, &toast); err != nil {
				t.Fatal(err)
			}
			if toastOID == 0 {
				t.Fatal("the issues fixture has no attached TOAST relation")
			}
			holder := connect(t, ctx, url)
			tx, err := holder.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
			if _, err := tx.Exec(ctx, row.hold); err != nil {
				t.Fatalf("the holder's %s: %v", row.hold, err)
			}
			pid := holder.PgConn().PID()
			var modes []string
			if err := conn.QueryRow(ctx, `
				select coalesce(array_agg(mode order by mode), '{}') from pg_locks
				where pid = $1 and granted and locktype = 'relation' and relation = $2
					and database = (select oid from pg_database where datname = current_database())
			`, pid, toastOID).Scan(&modes); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(modes, row.modes) {
				t.Fatalf("after %s the holder, pid %d, holds %s in %q, want %q", row.hold, pid, toast, modes, row.modes)
			}
			t.Logf("after %s the holder, pid %d, holds %s in %q", row.hold, pid, toast, modes)
			testwait.Until(t, "the holder's transaction to be open "+long.String(), func() (time.Duration, bool) {
				var age time.Duration
				if err := conn.QueryRow(ctx, "select clock_timestamp() - xact_start from pg_stat_activity where pid = $1", pid).Scan(&age); err != nil {
					t.Fatalf("read the holder's transaction age: %v", err)
				}
				return age, age >= long
			})
			migration := Migration{Version: 2, Name: "0002_issues.up.sql", SQL: "alter table public.issues set (fillfactor = 80);"}
			report, err := Census(ctx, conn, []Migration{migration}, "schema_migrations", CensusOptions{LongTransaction: long})
			if err != nil {
				t.Fatal(err)
			}
			if len(report.Pending) != 1 {
				t.Fatalf("census read %d pending migrations, want 1", len(report.Pending))
			}
			entry := report.Pending[0]
			if len(entry.Tables) != 1 || entry.Tables[0].Name != "issues" || len(entry.Tables[0].Holders) != 1 || entry.Tables[0].Holders[0].PID != pid {
				t.Fatalf("census reported %+v, want only the issues heap, held by the holder, pid %d", entry.Tables, pid)
			}
			named, longer := fmt.Sprintf("pid %d (", pid), "longer than "+long.String()
			onToast := "has held a lock on TOAST relation " + toast + " (parent issues) for "
			switch {
			case !refusalSays(entry, named, "has held a lock on issues for ", longer):
				t.Errorf("census refused with %q, want the holder, pid %d, refused on the issues heap it holds", entry.Refusals, pid)
			case row.toastRefused && (len(entry.Refusals) != 2 || !refusalSays(entry, named, onToast, longer)):
				t.Errorf("census refused with %q, want two refusals of the holder, pid %d: on the heap, and on %s, which it holds in %q, a mode that conflicts with SHARE UPDATE EXCLUSIVE", entry.Refusals, pid, toast, modes)
			case !row.toastRefused && (len(entry.Refusals) != 1 || refusalSays(entry, "lock on TOAST relation ")):
				t.Errorf("census refused with %q, want one refusal of the holder, pid %d, on the heap alone: it holds %s only in %q, which does not conflict with SHARE UPDATE EXCLUSIVE", entry.Refusals, pid, toast, modes)
			}
		})
	}
}
