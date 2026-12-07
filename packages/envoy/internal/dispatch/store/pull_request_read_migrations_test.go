package store

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/sjawhar/envoy/internal/pgmigrate"
)

// pullRequestTextsRepositoryIDsVersion is the migration that adds GitHub's repository ids to
// pull_request_texts.
const pullRequestTextsRepositoryIDsVersion = 20261130131134

// pullRequestReadMigrations are the migrations of the pull request heads' reads of GitHub, from
// the mark of a row a read wrote to the repository ids of the texts, in version order.
var pullRequestReadMigrations = []int{
	pullRequestHeadsGitHubReadVersion, 20261130131123, pullRequestHeadsOlderReadVersion,
	pullRequestTextsVersion, pullRequestHeadsReadStartVersion, attributionReadingVersion,
	pullRequestHeadsReadOrderVersion, 20261130131129, 20261130131130, 20261130131131,
	20261130131132, 20261130131133, pullRequestTextsRepositoryIDsVersion,
}

// catalogOfTheSchema is one line for each column, constraint, index, function and trigger of the
// store's schema, in one order, so two stores' schemas compare as two strings.
const catalogOfTheSchema = `
	select string_agg(line, E'\n' order by line collate "C") from (
		select 'column ' || c.table_name || '.' || c.column_name || ' ' || c.data_type || ' ' ||
			c.is_nullable || ' ' || coalesce(c.column_default, '') as line
		from information_schema.columns c where c.table_schema = current_schema()
		union all
		select 'constraint ' || r.conrelid::regclass::text || ' ' || r.conname || ' ' || pg_get_constraintdef(r.oid)
		from pg_constraint r where r.connamespace = current_schema()::regnamespace
		union all
		select 'index ' || i.indexdef from pg_indexes i where i.schemaname = current_schema()
		union all
		select 'function ' || p.oid::regprocedure::text || ' ' || md5(pg_get_functiondef(p.oid))
		from pg_proc p where p.pronamespace = current_schema()::regnamespace and p.prokind = 'f'
		union all
		select 'trigger ' || g.tgrelid::regclass::text || ' ' || pg_get_triggerdef(g.oid)
		from pg_trigger g join pg_class k on k.oid = g.tgrelid
		where not g.tgisinternal and k.relnamespace = current_schema()::regnamespace
	) catalog`

// TestThePullRequestReadMigrationsApplyOverAStoreAtTheMigrationBeforeThem: the runner applies
// every version its version table does not record, whatever its number, so a migration numbered
// below one a store already applied runs there after it, out of version order. No migration of
// another set is numbered among pullRequestReadMigrations, so a store migrated through the newest
// migration below them applies them in the order a store migrated from empty does. Such a store,
// holding an issue, its link to a pull request, the pull request's head row and its timeline row,
// applies them all, keeps every row, writes no owed read and ends with the schema of a store
// migrated from empty.
func TestThePullRequestReadMigrationsApplyOverAStoreAtTheMigrationBeforeThem(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	embedded, err := pgmigrate.Load(migrationFiles, "migrations")
	if err != nil {
		t.Fatalf("load the embedded migrations: %v", err)
	}
	first, last := pullRequestReadMigrations[0], pullRequestReadMigrations[len(pullRequestReadMigrations)-1]
	before, among := 0, []int{}
	for _, migration := range embedded {
		switch {
		case migration.Version < first:
			before = max(before, migration.Version)
		case migration.Version <= last:
			among = append(among, migration.Version)
		}
	}
	if !slices.Equal(among, pullRequestReadMigrations) {
		t.Fatalf("the embedded migrations numbered from %d to %d are %v, want exactly %v", first, last, among, pullRequestReadMigrations)
	}
	t.Logf("a store migrated through %d, the newest migration below them, applies %v", before, among)

	upgraded := openMigratedTestStore(t, before)
	if _, err := upgraded.Pool.Exec(ctx, `
		insert into projects (key, name, default_assignee) values ('ACME', 'Acme', 'alice@example.com');
		insert into issues (key, project_key, number, title, created_by, rank) values
			('ACME-1', 'ACME', 1, 'One', '{"kind":"user","id":"alice"}', 'U1');
		insert into issue_external_links (issue_key, url, kind) values
			('ACME-1', 'https://github.com/acme/widgets/pull/7', 'url'),
			('ACME-1', 'https://github.com/acme/widgets/pull/8', 'url');
		insert into pull_request_heads (repo, number, head_sha, state, issue_key, url, event_at) values
			('acme/widgets', 7, 'aaaa', 'open', 'ACME-1', 'https://github.com/acme/widgets/pull/7', now());
		insert into delivery_pull_requests (repo, number, title, url, author) values
			('acme/widgets', 7, 'Seven', 'https://github.com/acme/widgets/pull/7', 'octocat');
	`); err != nil {
		t.Fatalf("store rows at %d: %v", before, err)
	}
	if err := upgraded.Migrate(ctx); err != nil {
		t.Fatalf("migrate a store at %d: %v", before, err)
	}
	var recorded []int
	if err := upgraded.Pool.QueryRow(ctx, `
		select coalesce(array_agg(version::bigint order by version), '{}') from schema_migrations where version between $1 and $2
	`, first, last).Scan(&recorded); err != nil {
		t.Fatalf("read the recorded versions: %v", err)
	}
	if !slices.Equal(recorded, pullRequestReadMigrations) {
		t.Errorf("the store at %d records %v of them, want %v", before, recorded, pullRequestReadMigrations)
	}
	var rows string
	if err := upgraded.Pool.QueryRow(ctx, `
		select (select count(*) from issue_external_links) || ' ' ||
			(select string_agg(repo || '#' || number || ' ' || coalesce(github_read_at::text, 'unread'), ' ') from pull_request_heads) || ' ' ||
			(select count(*) from delivery_pull_requests) || ' ' ||
			(select count(*) from pull_request_reads_owed) || ' ' || (select count(*) from pull_request_texts)
	`).Scan(&rows); err != nil {
		t.Fatalf("read the rows after the migrations: %v", err)
	}
	if want := "2 acme/widgets#7 unread 1 0 0"; rows != want {
		t.Errorf("after the migrations the store holds %q (links, head rows, timeline rows, owed reads, texts), want %q", rows, want)
	}

	fresh := openEmptyTestStore(t)
	if err := fresh.Migrate(ctx); err != nil {
		t.Fatalf("migrate a store from empty: %v", err)
	}
	var upgradedCatalog, freshCatalog string
	if err := upgraded.Pool.QueryRow(ctx, catalogOfTheSchema).Scan(&upgradedCatalog); err != nil {
		t.Fatalf("read the upgraded store's catalog: %v", err)
	}
	if err := fresh.Pool.QueryRow(ctx, catalogOfTheSchema).Scan(&freshCatalog); err != nil {
		t.Fatalf("read the fresh store's catalog: %v", err)
	}
	if upgradedCatalog != freshCatalog {
		t.Errorf("the store migrated from %d and the store migrated from empty hold other schemas:\n%s", before, lineDiff(upgradedCatalog, freshCatalog))
	}
}

// lineDiff is each line only one of two texts holds, marked with the side that holds it.
func lineDiff(upgraded, fresh string) string {
	a, b := strings.Split(upgraded, "\n"), strings.Split(fresh, "\n")
	var out []string
	for _, line := range a {
		if !slices.Contains(b, line) {
			out = append(out, "upgraded only: "+line)
		}
	}
	for _, line := range b {
		if !slices.Contains(a, line) {
			out = append(out, "fresh only:    "+line)
		}
	}
	return strings.Join(out, "\n")
}
