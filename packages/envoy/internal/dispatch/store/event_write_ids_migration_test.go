package store

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

// eventWriteIDsVersion is the migration that records each UUID a marked status write stored on its
// event (event_write_ids).
const eventWriteIDsVersion = 20261207134734

// eventWriteIDsUUID is the UUID the tests below record, as a marked status write's event carries it.
const eventWriteIDsUUID = "0b9c1e7a-55f4-4d2e-9a6b-3c2f1d0e8a71"

// seedEventWriteIDsIssue writes the project ACME and its issue ACME-1, which the events below are
// appended on.
func seedEventWriteIDsIssue(t *testing.T, store *Store) {
	t.Helper()
	if _, err := store.Pool.Exec(context.Background(), `
		insert into projects (key, name, default_assignee) values ('ACME', 'Acme', 'alice@example.com');
		insert into issues (key, project_key, number, title, created_by, rank) values
			('ACME-1', 'ACME', 1, 'One', '{"kind":"user","id":"alice"}', 'U1');
	`); err != nil {
		t.Fatalf("seed ACME-1: %v", err)
	}
}

// insertMarkedEvent appends to ACME-1, straight into events, an issue.updated at seq whose payload
// carries writeID, and answers its id.
func insertMarkedEvent(t *testing.T, store *Store, seq int, writeID string) int64 {
	t.Helper()
	var id int64
	if err := store.Pool.QueryRow(context.Background(), `
		insert into events (issue_key, seq, type, actor, payload, notify)
		values ('ACME-1', $1, 'issue.updated', '{"kind":"session","id":"legion-daemon"}',
			jsonb_build_object('key', 'ACME-1', 'status', 'todo', 'write_id', $2::text), false)
		returning id
	`, seq, writeID).Scan(&id); err != nil {
		t.Fatalf("append the marked event at %d: %v", seq, err)
	}
	return id
}

// insertWriteID records writeID beside the event eventID of ACME-1, straight into
// event_write_ids, as the marked status write's transaction does.
func insertWriteID(ctx context.Context, store *Store, writeID string, eventID int64) error {
	_, err := store.Pool.Exec(ctx, `insert into event_write_ids (write_id, event_id, issue_key) values ($1, $2, 'ACME-1')`, writeID, eventID)
	return err
}

// runEventWriteIDsDown runs 20261207134734_event_write_ids.down.sql on store's database, as an
// operator does by hand, and returns its error.
func runEventWriteIDsDown(t *testing.T, store *Store) error {
	t.Helper()
	down, err := migrationFiles.ReadFile("migrations/20261207134734_event_write_ids.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	_, err = store.Pool.Exec(context.Background(), string(down))
	return err
}

// eventWriteIDsVersionRecorded is whether schema_migrations records the migration's version.
func eventWriteIDsVersionRecorded(t *testing.T, store *Store) bool {
	t.Helper()
	var recorded bool
	if err := store.Pool.QueryRow(context.Background(), `select exists (select 1 from schema_migrations where version = $1)`, eventWriteIDsVersion).Scan(&recorded); err != nil {
		t.Fatalf("read whether %d is recorded: %v", eventWriteIDsVersion, err)
	}
	return recorded
}

// keptWriteIDs is the rows of event_write_ids, each as "<write_id> <event_id> <issue_key>", in the
// order of their UUIDs, joined by ", ".
func keptWriteIDs(t *testing.T, store *Store) string {
	t.Helper()
	var kept string
	if err := store.Pool.QueryRow(context.Background(), `
		select coalesce(string_agg(write_id || ' ' || event_id || ' ' || issue_key, ', ' order by write_id), '')
		from event_write_ids`).Scan(&kept); err != nil {
		t.Fatalf("read event_write_ids: %v", err)
	}
	return kept
}

// TestTheEventWriteIDsMigrationCreatesItsTable: the census counts no row and the table is not there
// before the migration; after it a UUID is recorded once beside its event, a second row of the same
// UUID is refused by the primary key the route reads its refusal from (event_write_ids_pkey),
// whatever event it names and in whatever case it is written, as is a second UUID for the same
// event, and a delete of the event takes its row with it.
func TestTheEventWriteIDsMigrationCreatesItsTable(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := openMigratedTestStore(t, eventWriteIDsVersion-1)
	if tableExists(t, store, "event_write_ids") {
		t.Fatalf("event_write_ids exists at %d, before its migration", eventWriteIDsVersion-1)
	}
	seedEventWriteIDsIssue(t, store)
	marked := insertMarkedEvent(t, store, 1, eventWriteIDsUUID)
	if got := censusCount(t, store, eventWriteIDsVersion); got != 0 {
		t.Fatalf("census = %d, want 0: the migration creates a table and touches none", got)
	}
	if err := store.migrate(ctx, migrationsThrough(t, eventWriteIDsVersion)); err != nil {
		t.Fatalf("migrate to %d: %v", eventWriteIDsVersion, err)
	}

	if err := insertWriteID(ctx, store, eventWriteIDsUUID, marked); err != nil {
		t.Fatalf("record the UUID beside its event: %v", err)
	}
	copied := insertMarkedEvent(t, store, 2, eventWriteIDsUUID)
	for _, refused := range []struct {
		name, writeID string
		eventID       int64
		constraint    string
	}{
		{"the same UUID beside another event", eventWriteIDsUUID, copied, "event_write_ids_pkey"},
		{"the same UUID in upper case", strings.ToUpper(eventWriteIDsUUID), copied, "event_write_ids_pkey"},
		{"another UUID beside the same event", "5d2f8c1b-3a4e-4f6d-8b9c-0e1f2a3b4c5d", marked, "event_write_ids_event_id_key"},
	} {
		var refusal *pgconn.PgError
		err := insertWriteID(ctx, store, refused.writeID, refused.eventID)
		if !errors.As(err, &refusal) || refusal.Code != "23505" || refusal.ConstraintName != refused.constraint {
			t.Errorf("%s: %v, want SQLSTATE 23505 from %s", refused.name, err, refused.constraint)
		}
	}
	if err := insertWriteID(ctx, store, "5d2f8c1b-3a4e-4f6d-8b9c-0e1f2a3b4c5d", 1<<40); !isSQLState(err, "23503") {
		t.Errorf("a UUID beside no event: %v, want SQLSTATE 23503 from the key to events", err)
	}
	if want := eventWriteIDsUUID + " " + strconv.FormatInt(marked, 10) + " ACME-1"; keptWriteIDs(t, store) != want {
		t.Fatalf("the table keeps %q, want %q", keptWriteIDs(t, store), want)
	}
	if _, err := store.Pool.Exec(ctx, `delete from events where id = $1`, marked); err != nil {
		t.Fatalf("delete the marked event: %v", err)
	}
	if kept := keptWriteIDs(t, store); kept != "" {
		t.Fatalf("after its event's delete the table keeps %q, want nothing", kept)
	}
}

// TestTheEventWriteIDsDownMigrationDropsAnEmptyTable: on an empty table the down migration drops
// the table and deletes the version row, so the next migrate applies it again. Its refusal of a
// table that holds a row is held in the api package, beside the route that still refuses the row's
// UUID after it (TestAMarkedStatusWriteReusingAUUIDIsRefusedStillAfterTheWayBackOfItsTableRefuses).
func TestTheEventWriteIDsDownMigrationDropsAnEmptyTable(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := openMigratedTestStore(t, eventWriteIDsVersion)
	if err := runEventWriteIDsDown(t, store); err != nil {
		t.Fatalf("run the down migration over an empty table: %v", err)
	}
	if tableExists(t, store, "event_write_ids") {
		t.Fatal("event_write_ids exists after the down migration")
	}
	if eventWriteIDsVersionRecorded(t, store) {
		t.Fatalf("schema_migrations still records %d after the down migration", eventWriteIDsVersion)
	}
	if err := store.migrate(ctx, migrationsThrough(t, eventWriteIDsVersion)); err != nil {
		t.Fatalf("migrate to %d again: %v", eventWriteIDsVersion, err)
	}
	if !tableExists(t, store, "event_write_ids") {
		t.Fatal("event_write_ids is not there after the migration applied again")
	}
}
