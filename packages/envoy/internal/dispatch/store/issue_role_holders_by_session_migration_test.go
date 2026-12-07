package store

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/sjawhar/envoy/internal/pgmigrate"
)

// roleHoldersBySessionVersion is the migration that holds a role's holders by session, so two
// sessions can hold one role of an issue (20261203183106_issue_role_holders_by_session). It keeps
// issue_role_holders as the release before has it and adds issue_role_session_holders beside it.
const roleHoldersBySessionVersion = 20261203183106

// releaseBeforeInsert is the insert the release before's PUT runs on issue_role_holders, keyed by
// (issue_key, role): the key the migration keeps, so the insert still succeeds after it.
const releaseBeforeInsert = `
			insert into issue_role_holders (issue_key, role, session)
			select $1::text, published.role, published.session
			from unnest($2::text[], $3::text[]) as published(role, session)
			on conflict (issue_key, role) do nothing
		`

// releaseBeforeMark is the update the release before's PUT runs to mark a kept pair's provenance
// (its marked_pairs arm): it sets daemon_proven on the rows it picks by their (role, session) pair
// whose value changes, and fires the mirror trigger's UPDATE arm as every update does.
const releaseBeforeMark = `
			update issue_role_holders set daemon_proven = $4
			where issue_key = $1 and daemon_proven <> $4
			  and (role, session) in (select * from unnest($2::text[], $3::text[]))
		`

// wayBackOf is the transaction a migration's header closes with, from its `-- begin;` line to its
// `-- commit;` line, each line with its comment marker taken off: the way back an operator runs.
func wayBackOf(t *testing.T, file string) string {
	t.Helper()
	text, err := os.ReadFile("migrations/" + file)
	if err != nil {
		t.Fatalf("read %s: %v", file, err)
	}
	var lines []string
	in := false
	for _, line := range strings.Split(string(text), "\n") {
		if line == "-- begin;" {
			in = true
		}
		if in {
			lines = append(lines, strings.TrimPrefix(line, "-- "))
		}
		if in && line == "-- commit;" {
			return strings.Join(lines, "\n")
		}
	}
	t.Fatalf("%s holds no way back between `-- begin;` and `-- commit;`", file)
	return ""
}

// The migration keeps issue_role_holders as the release before has it — its primary key on
// (issue_key, role), its unique index on (issue_key, session) and its columns — and adds
// issue_role_session_holders keyed by (issue_key, session), filled from issue_role_holders with no
// claim, works_step false and the stored recorded_at. A write of the release before, which writes
// issue_role_holders alone with its `on conflict (issue_key, role)` insert, still succeeds and
// reaches the new table through the mirror trigger: an insert mirrors a row, a delete removes it. A
// write of this release sets legion.role_holders_by_session, which the trigger reads and skips, so
// its own write of issue_role_holders does not fire the trigger over a set it already wrote to
// issue_role_session_holders.
func TestTheBySessionMigrationAddsTheNewTableAndMirrorTrigger(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := openEmptyTestStore(t)
	migrateThrough(t, store, roleHoldersBySessionVersion-1)
	for _, statement := range []string{
		`insert into projects (key, name, default_assignee) values ('INFRA', 'Infra', 'alice@d.example')`,
		`insert into issues (key, project_key, number, title, created_by, rank) values ('INFRA-1', 'INFRA', 1, 'One', '{"kind":"user","id":"alice"}', 'U')`,
		`insert into issue_role_holders (issue_key, role, session, recorded_at) values ('INFRA-1', 'tester', 'ses-own', now() - interval '1 hour')`,
	} {
		if _, err := store.Pool.Exec(ctx, statement); err != nil {
			t.Fatalf("seed %q: %v", statement, err)
		}
	}

	migrateThrough(t, store, roleHoldersBySessionVersion)

	// The new table is filled from issue_role_holders, with no claim, works_step false, and the
	// stored recorded_at carried over.
	var stored string
	if err := store.Pool.QueryRow(ctx, `select string_agg(role || '=' || session || ':' || claim || ':' || works_step, ',' order by session) from issue_role_session_holders`).Scan(&stored); err != nil {
		t.Fatalf("read the new table after the migration: %v", err)
	}
	if want := "tester=ses-own::false"; stored != want {
		t.Fatalf("the new table holds %q after the fill, want the tester's row with no claim and no step, %q", stored, want)
	}
	var carried bool
	if err := store.Pool.QueryRow(ctx, `
		select s.recorded_at = h.recorded_at
		from issue_role_session_holders s join issue_role_holders h on h.issue_key = s.issue_key and h.session = s.session
		where s.role = 'tester'
	`).Scan(&carried); err != nil || !carried {
		t.Fatalf("the fill carried recorded_at = %v, %v; want the stored time", carried, err)
	}

	// issue_role_holders keeps its primary key on (issue_key, role): a second session of the tester
	// is refused (23505), as it was before the migration.
	var refusal *pgconn.PgError
	if _, err := store.Pool.Exec(ctx, `insert into issue_role_holders (issue_key, role, session) values ('INFRA-1', 'tester', 'ses-keyed')`); !errors.As(err, &refusal) || refusal.Code != "23505" {
		t.Fatalf("after the migration the table answered a second session of the tester with %v, want its key refusing it (23505)", err)
	}

	// A write of the release before (no setting) reaches the new table through the trigger: its
	// insert of a new pair mirrors a row, and its delete of the pair removes it.
	if _, err := store.Pool.Exec(ctx, releaseBeforeInsert, "INFRA-1", []string{"reviewer"}, []string{"ses-r"}); err != nil {
		t.Fatalf("the release before's insert: %v", err)
	}
	var mirrored string
	if err := store.Pool.QueryRow(ctx, `select coalesce(role, '') from issue_role_session_holders where issue_key = 'INFRA-1' and session = 'ses-r'`).Scan(&mirrored); err != nil || mirrored != "reviewer" {
		t.Fatalf("the trigger mirrored the release before's insert as role %q, %v; want reviewer", mirrored, err)
	}
	if _, err := store.Pool.Exec(ctx, `delete from issue_role_holders where issue_key = 'INFRA-1' and role = 'reviewer'`); err != nil {
		t.Fatalf("the release before's delete: %v", err)
	}
	var present bool
	if err := store.Pool.QueryRow(ctx, `select exists (select 1 from issue_role_session_holders where issue_key = 'INFRA-1' and session = 'ses-r')`).Scan(&present); err != nil || present {
		t.Fatalf("after the release before's delete the new table still holds ses-r = %v, %v; want the trigger to have removed it", present, err)
	}

	// A write of the release before to a legacy row drives the trigger's UPDATE arm. Its PUT's own
	// statement updates daemon_proven alone (its marked_pairs arm, releaseBeforeMark), and the
	// trigger fires on every UPDATE: its arm upserts the by-session row with the legacy row's role
	// and recorded_at and resets its claim and works_step, which the release before knows nothing
	// of. So the reset alone shows the UPDATE arm.
	if _, err := store.Pool.Exec(ctx, releaseBeforeInsert, "INFRA-1", []string{"planner"}, []string{"ses-p"}); err != nil {
		t.Fatalf("the release before's insert of the planner: %v", err)
	}
	// Give the by-session row a claim and a step, as a write of this release would, so the UPDATE
	// arm's reset of them shows.
	if _, err := store.Pool.Exec(ctx, `update issue_role_session_holders set claim = 'claim-p', works_step = true where session = 'ses-p'`); err != nil {
		t.Fatalf("seed ses-p's claim and step: %v", err)
	}
	if _, err := store.Pool.Exec(ctx, releaseBeforeMark, "INFRA-1", []string{"planner"}, []string{"ses-p"}, true); err != nil {
		t.Fatalf("the release before's mark of the planner: %v", err)
	}
	var updatedRole, updatedClaim string
	var updatedStep bool
	if err := store.Pool.QueryRow(ctx, `
		select role, claim, works_step from issue_role_session_holders where session = 'ses-p'
	`).Scan(&updatedRole, &updatedClaim, &updatedStep); err != nil || updatedRole != "planner" || updatedClaim != "" || updatedStep {
		t.Fatalf("the trigger's UPDATE arm mirrored ses-p as role %q claim=%q step=%v, %v; want planner with claim and step reset", updatedRole, updatedClaim, updatedStep, err)
	}

	// A write of this release sets legion.role_holders_by_session, so the trigger does not fire for
	// its own write of issue_role_holders: a legacy row written under the setting is not mirrored.
	tx, err := store.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `set local legion.role_holders_by_session = 'on'`); err != nil {
		t.Fatalf("set the marker: %v", err)
	}
	if _, err := tx.Exec(ctx, `insert into issue_role_holders (issue_key, role, session) values ('INFRA-1', 'merger', 'ses-m')`); err != nil {
		t.Fatalf("the marked write of the legacy table: %v", err)
	}
	var fired bool
	if err := tx.QueryRow(ctx, `select exists (select 1 from issue_role_session_holders where issue_key = 'INFRA-1' and session = 'ses-m')`).Scan(&fired); err != nil || fired {
		t.Fatalf("the trigger fired for a marked write = %v, %v; want it to skip a write of this release", fired, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
	// The commit did not fire the trigger either: the new table still holds no ses-m.
	if err := store.Pool.QueryRow(ctx, `select exists (select 1 from issue_role_session_holders where issue_key = 'INFRA-1' and session = 'ses-m')`).Scan(&fired); err != nil || fired {
		t.Fatalf("after the marked write committed the new table holds ses-m = %v, %v; want none", fired, err)
	}
}

// The way back drops the trigger, its function and the new table, and deletes the version row, so
// the roll forward runs the migration again. It leaves issue_role_holders untouched.
func TestTheBySessionMigrationWayBackDropsTheNewTable(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := openEmptyTestStore(t)
	migrateThrough(t, store, roleHoldersBySessionVersion)
	for _, statement := range []string{
		`insert into projects (key, name, default_assignee) values ('INFRA', 'Infra', 'alice@d.example')`,
		`insert into issues (key, project_key, number, title, created_by, rank) values ('INFRA-1', 'INFRA', 1, 'One', '{"kind":"user","id":"alice"}', 'U')`,
		`insert into issue_role_holders (issue_key, role, session) values ('INFRA-1', 'tester', 'ses-own')`,
	} {
		if _, err := store.Pool.Exec(ctx, statement); err != nil {
			t.Fatalf("seed %q: %v", statement, err)
		}
	}
	if _, err := store.Pool.Exec(ctx, wayBackOf(t, "20261203183106_issue_role_holders_by_session.up.sql")); err != nil {
		t.Fatalf("the way back: %v", err)
	}
	var exists bool
	if err := store.Pool.QueryRow(ctx, `select exists (select 1 from information_schema.tables where table_name = 'issue_role_session_holders')`).Scan(&exists); err != nil || exists {
		t.Fatalf("after the way back issue_role_session_holders still exists = %v, %v; want it dropped", exists, err)
	}
	var stored string
	if err := store.Pool.QueryRow(ctx, `select string_agg(role || '=' || session, ',' order by role) from issue_role_holders`).Scan(&stored); err != nil || stored != "tester=ses-own" {
		t.Fatalf("after the way back issue_role_holders holds %q, %v; want it untouched", stored, err)
	}
	var recorded int
	if err := store.Pool.QueryRow(ctx, `select count(*) from schema_migrations where version = $1`, roleHoldersBySessionVersion).Scan(&recorded); err != nil || recorded != 0 {
		t.Fatalf("after the way back the version is recorded %d times, %v; want none", recorded, err)
	}
	// The release before's insert still succeeds, and the roll forward runs the migration again.
	if _, err := store.Pool.Exec(ctx, releaseBeforeInsert, "INFRA-1", []string{"planner"}, []string{"ses-p"}); err != nil {
		t.Fatalf("after the way back the release before's insert answered %v, want it taken", err)
	}
	migrateThrough(t, store, roleHoldersBySessionVersion)
	if _, err := store.Pool.Exec(ctx, releaseBeforeInsert, "INFRA-1", []string{"reviewer"}, []string{"ses-r"}); err != nil {
		t.Fatalf("after the roll forward the release before's insert answered %v, want it taken", err)
	}
	var role string
	if err := store.Pool.QueryRow(ctx, `select role from issue_role_session_holders where issue_key = 'INFRA-1' and session = 'ses-r'`).Scan(&role); err != nil || role != "reviewer" {
		t.Fatalf("after the roll forward the trigger mirrored ses-r as %q, %v; want reviewer", role, err)
	}
}

// The migration creates a new table, fills it from issue_role_holders and adds a function and a
// trigger: it reads rows but refuses and rewrites none, so its census answers 0 and it is admitted
// at the production table-size limit (the fill is no catalog-only statement, so it is not exempt at
// any size, as the previous additive role-holder migrations were; it is admitted because the tables
// it reads are under the limit, as spec_writer_guard's fill is).
func TestCensusOfTheBySessionMigrationAnswersZero(t *testing.T) {
	t.Parallel()
	store := openEmptyTestStore(t)
	migrateThrough(t, store, roleHoldersBySessionVersion-1)
	report, err := census(context.Background(), store.Pool.Config().ConnString(), migrationsThrough(t, roleHoldersBySessionVersion),
		pgmigrate.CensusOptions{TableLimit: pgmigrate.CensusTableLimit})
	if err != nil {
		t.Fatalf("census: %v", err)
	}
	for _, entry := range report.Pending {
		if entry.Migration.Version != roleHoldersBySessionVersion {
			continue
		}
		if len(entry.Refusals) != 0 {
			t.Fatalf("%s refused: %v", entry.Migration.Name, entry.Refusals)
		}
		if entry.Count == nil || *entry.Count != 0 {
			t.Errorf("the census of %s answered %v, want 0", entry.Migration.Name, entry.Count)
		}
		return
	}
	t.Fatalf("%d is not pending; report:\n%s", roleHoldersBySessionVersion, reportText(report))
}
