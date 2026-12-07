package store

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"math"
	"net/url"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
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
	"github.com/sjawhar/envoy/migrationid"
)

func testDatabaseURL(t *testing.T) string {
	t.Helper()
	databaseURL := os.Getenv("DISPATCH_TEST_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("DISPATCH_TEST_DATABASE_URL must be set to run Postgres store tests")
	}
	return databaseURL
}

// openTestStore returns a store on a database of the test's own at the newest schema, dropped
// when the test ends: a copy of the newest template (openMigratedTestStore(t, latestVersion)). A
// test that takes one needs no Migrate of its own, and no two stores it answers share a database
// (TestTwoOpenTestStoresAreTwoDatabases), so the test runs beside the others.
func openTestStore(t *testing.T) *Store {
	t.Helper()
	return openMigratedTestStore(t, latestVersion)
}

func openEmptyTestStore(t *testing.T) *Store {
	t.Helper()
	ctx := context.Background()
	adminURL := adminDatabaseURL(t)
	store, err := Open(ctx, testdb.DatabaseOn(t, adminURL.String(), "", "dispatch_test"))
	if err != nil {
		t.Fatalf("open isolated database: %v", err)
	}
	t.Cleanup(func() {
		testwait.Returns(t, "every connection of the empty database's pool to come back, so the pool closes", store.Pool.Close)
	})
	return store
}

func randomDatabaseSuffix(t *testing.T) string {
	t.Helper()
	var bytes [8]byte
	if _, err := rand.Read(bytes[:]); err != nil {
		t.Fatalf("random database suffix: %v", err)
	}
	return hex.EncodeToString(bytes[:])
}

// databaseNow is the database's clock as clock_timestamp() reads it on pool: the clock that stamps
// what a statement, a default or a trigger writes with now(), and that judges an expiry stored for
// it. A moment a test compares such a stamp with, or stages for the database to judge, is read
// here rather than off this process's clock, so no skew between the two clocks decides the row.
func databaseNow(t *testing.T, pool *Pool) time.Time {
	t.Helper()
	var now time.Time
	if err := pool.QueryRow(context.Background(), `select clock_timestamp()`).Scan(&now); err != nil {
		t.Fatalf("read the database's clock: %v", err)
	}
	return now
}

// firstWindowSpan is how far past the database's clock a window row on that clock
// (judgedAroundTheCall) first stages its cutoff for the inside verdict. It is short, so where a
// try reaches that verdict at once, a statement that judges its window later than the database's
// clock by that span or more fails the row; a try that does not reach it doubles the span.
const firstWindowSpan = 10 * time.Millisecond

// lastWindowSpan is the longest span a window row on the database's clock (judgedAroundTheCall)
// stages its cutoff past that clock for the inside verdict, however many tries straddled the
// cutoff: a minute, so a statement that judges its window a minute or more late fails the row on
// any machine.
const lastWindowSpan = time.Minute

// windowTry is one try of a window row on the database's clock (judgedAroundTheCall): the span
// its cutoff was staged past that clock, the cutoff as the database holds it, the database's clock
// read just before and just after the call, and the verdict the call gave.
type windowTry struct {
	Span    time.Duration
	Cutoff  time.Time
	Before  time.Time
	After   time.Time
	Verdict string
}

// judgedAroundTheCall checks a statement that judges a window, run as every deployment runs it
// (judgeAt nil), against the database's clock as it read around the call. Each try
// stages the row afresh with stage, which dates its cutoff span past clock_timestamp() as the
// staging reads it and answers that cutoff as the database holds it; reads clock_timestamp() on
// pool just before and just after call, which runs the statement and answers its verdict; and
// judges by that bracket, inside which the statement's now(), or its clock_timestamp(), falls.
// Where the bracket ends before the cutoff, the verdict must be inside; where it begins at or past
// the cutoff, outside; where it straddles the cutoff, the try asserts nothing. It tries again
// through testwait.Until, which has no bound of its own, until it has asserted both verdicts.
//
// While it has not asserted the outside verdict, a try stages a span of zero: its bracket begins
// after the staging statement read the clock, so at or past the cutoff, on any machine, and a
// statement that judges its window earlier than the database's clock by more than the time from
// the staging to the call fails it. The tries after that stage firstWindowSpan, doubled after each
// try that straddles the cutoff or lands past it, up to lastWindowSpan, so a slow machine still
// reaches the inside verdict, and a statement that judges its window later by the span that
// reached it, a minute at most, fails it. A slow step changes which verdict a try asserts, never
// whether the assertion holds. A failure names statement, the verdict wanted and the one given,
// the cutoff and the bracket.
func judgedAroundTheCall(t *testing.T, pool *Pool, statement string, stage func(span time.Duration) time.Time, call func() string, inside, outside string) {
	t.Helper()
	next := firstWindowSpan
	var insideAsserted, outsideAsserted bool
	var failure string
	what := fmt.Sprintf("%s to give %q on a try whose bracket ends before its cutoff and %q on one whose bracket begins at or past it", statement, inside, outside)
	testwait.Until(t, what, func() (windowTry, bool) {
		var try windowTry
		if outsideAsserted {
			try.Span = next
		}
		try.Cutoff = stage(try.Span)
		try.Before = databaseNow(t, pool)
		try.Verdict = call()
		try.After = databaseNow(t, pool)
		switch {
		case try.After.Before(try.Cutoff):
			if try.Verdict != inside {
				failure = fmt.Sprintf("%s gave %q, want %q: the database's clock read %s just before the call and %s just after, both before the cutoff %s, staged %s past that clock",
					statement, try.Verdict, inside, try.Before, try.After, try.Cutoff, try.Span)
				return try, true
			}
			insideAsserted = true
		case !try.Before.Before(try.Cutoff):
			if try.Verdict != outside {
				failure = fmt.Sprintf("%s gave %q, want %q: the database's clock read %s just before the call and %s just after, both at or past the cutoff %s, staged %s past that clock",
					statement, try.Verdict, outside, try.Before, try.After, try.Cutoff, try.Span)
				return try, true
			}
			outsideAsserted = true
		}
		if try.Span > 0 && !try.After.Before(try.Cutoff) {
			next = min(2*next, lastWindowSpan)
		}
		return try, insideAsserted && outsideAsserted
	})
	if failure != "" {
		t.Fatal(failure)
	}
}

// A connection string that asks for a pool size is refused rather than quietly overridden,
// and the question is put to pgx's own parser rather than to the string. Every row here is a
// shape pgx accepts: a keyword may be separated from its "=" by whitespace, and a value may be
// quoted or backslash-escaped and may contain the parameter's own name. A scanner gets the
// first wrong in the dangerous direction - the pool is silently pinned and the refusal never
// fires - and the last two wrong in the worse one, refusing to boot on a valid password.
func TestOpenRefusesAConnectionStringThatSetsThePoolSize(t *testing.T) {
	t.Parallel()
	// An empty database of the test's own: the rows read only pgx's parse of the URL, and the
	// last opens a pool and pings, which needs a database but no schema.
	admin := adminDatabaseURL(t)
	base := testdb.DatabaseOn(t, admin.String(), "", "dispatch_test")
	withPoolSize, err := url.Parse(base)
	if err != nil {
		// url.Parse's error, and the error it wraps, can quote the URL's password, so none of it is printed.
		t.Fatal("the test database URL does not parse")
	}
	query := withPoolSize.Query()
	query.Set(poolSizeParam, "4")
	withPoolSize.RawQuery = query.Encode()

	// The rows that must not be refused point at a closed port: the observable is whether the
	// refusal fired, not whether the credentials are real.
	unreachable := "host=127.0.0.1 port=1 "
	for name, tc := range map[string]struct {
		databaseURL string
		refused     bool
	}{
		"url query":            {withPoolSize.String(), true},
		"keyword value":        {"host=127.0.0.1 " + poolSizeParam + "=4", true},
		"keyword value spaced": {"host=127.0.0.1 " + poolSizeParam + " = 4", true},
		"quoted value containing the parameter": {
			unreachable + "password='a " + poolSizeParam + "=1 b'", false,
		},
		"escaped value containing the parameter": {
			unreachable + `password=a\ ` + poolSizeParam + `=1`, false,
		},
	} {
		t.Run(name, func(t *testing.T) {
			store, err := Open(context.Background(), tc.databaseURL)
			if err == nil {
				testwait.Returns(t, "every connection of the pool the parameter opened to come back, so the pool closes", store.Pool.Close)
			}
			refused := err != nil &&
				strings.Contains(err.Error(), poolSizeParam) &&
				strings.Contains(err.Error(), strconv.Itoa(sharedPoolSize))
			if refused != tc.refused {
				t.Fatalf("refused = %v, want %v; open returned %v", refused, tc.refused, err)
			}
			// A row that must not be refused has to reach the dial. Reading `refused` off
			// the message alone would pass a detector that rejected a valid quoted
			// password as unparseable, which is the same boot outage under another name.
			var unparsed *pgconn.ParseConfigError
			if !tc.refused && errors.As(err, &unparsed) {
				t.Fatalf("connection string rejected at the parse, want it to reach the dial: %v", err)
			}
		})
	}

	// The refusal is specific: the same connection string without the parameter still opens.
	store, err := Open(context.Background(), base)
	if err != nil {
		t.Fatalf("open without %s: %v", poolSizeParam, err)
	}
	t.Cleanup(func() {
		testwait.Returns(t, "every connection of the pool opened without "+poolSizeParam+" to come back, so the pool closes", store.Pool.Close)
	})
}

// Dispatch's timestamps are UTC whatever zone the host runs in, because a time.Time marshals
// JSON in the zone it carries and every reader that compares a timestamp as a string reads that
// zone: a Pacific host answered "2026-10-01T17:00:01.12-07:00" where a UTC one answered
// "2026-10-02T00:00:01.12Z" for the same instant. pgx otherwise hands back a timestamptz in
// time.Local, which is never time.UTC - not even under TZ=UTC, where it is a location of its own
// named "UTC" - so this holds the connection to the zone rather than to the host's.
func TestScannedTimestampsCarryUTCWhateverTheHostZone(t *testing.T) {
	t.Parallel()
	store := openTestStore(t)
	ctx := context.Background()
	// Both wire formats: the pool's own (binary, the statement cache's) and the text one a
	// simple-protocol query answers, each with a scan plan of its own in pgx.
	for name, args := range map[string][]any{
		"binary": nil,
		"text":   {pgx.QueryExecModeSimpleProtocol},
	} {
		t.Run(name, func(t *testing.T) {
			var scanned, stored time.Time
			if err := store.Pool.QueryRow(ctx,
				`select now(), '2026-10-02T00:00:01.12Z'::timestamptz`, args...,
			).Scan(&scanned, &stored); err != nil {
				t.Fatalf("read a timestamptz: %v", err)
			}
			if scanned.Location() != time.UTC || stored.Location() != time.UTC {
				t.Fatalf("scanned in %s and %s, want both in %s",
					scanned.Location(), stored.Location(), time.UTC)
			}
			// What the server writes into JSON, which is what a client compares.
			if written := stored.Format(time.RFC3339Nano); written != "2026-10-02T00:00:01.12Z" {
				t.Fatalf("the stored instant reads back as %q, want 2026-10-02T00:00:01.12Z", written)
			}
		})
	}
}

func TestMigrateCreatesEmptySchemaAndIsIdempotent(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := openEmptyTestStore(t)
	if err := store.Migrate(ctx); err != nil {
		t.Fatalf("first migrate: %v", err)
	}
	if err := store.Migrate(ctx); err != nil {
		t.Fatalf("second migrate: %v", err)
	}

	expectedTables := []string{
		"people",
		"projects",
		"repo_projects",
		"issues",
		"issue_external_links",
		"artifacts",
		"artifact_versions",
		"doc_updates",
		"doc_snapshots",
		"doc_checkpoints",
		"asks",
		"comments",
		"messages",
		"message_deliveries",
		"refs",
		"reference_excerpt_freshness",
		"reference_excerpt_owed",
		"events",
		"event_horizon",
		"user_issue_state",
		"user_agent_state",
		"document_blocks",
		"block_refs",
		"document_block_versions",
		"document_block_texts",
		"document_indexed_versions",
		"block_grammar_owed",
		"refs_grammar_owed",
		"refs_forms_owed",
		"refs_store_forms_owed",
		"refs_decisions_forms_owed",
		"refs_decisions_forms_seed_owed",
		"comment_blocks",
		"message_blocks",
		"comment_block_texts",
		"comment_block_state",
		"message_block_state",
		"comment_block_refs",
		"message_block_refs",
		"document_search",
		"search_term_queue",
		"search_items",
		"search_items_fill",
		"search_items_queue",
		"handoffs",
		"post_body_history",
		"issue_sessions",
		"issue_sessions_fill",
	}
	assertDatabaseObjects(t, ctx, store.Pool, `
		select tablename
		from pg_tables
		where schemaname = current_schema()
	`, expectedTables)

	expectedIndexes := []string{
		"issue_external_links_url",
		"artifacts_one_primary",
		"asks_open",
		"comments_ask_id",
		"refs_to",
		"refs_excerpt_drift",
		"events_outbox_fresh",
		"events_outbox_retry",
		"events_outbox_owner",
		"issues_search",
		"comments_search",
		"asks_search",
		"messages_search",
		"messages_in_reply_to",
		"issues_parent_key",
		"artifacts_issue_key",
		"asks_anchor_artifact",
		"asks_anchor_artifact_id",
		"comments_anchor_artifact",
		"ask_followers_ask_id_text",
		"ask_followers_session_id",
		"events_ask_answered_by_user",
		"comments_ask_replies_by_user",
		"document_blocks_node_id",
		"block_refs_to_source",
		"block_refs_from_node",
		"document_block_versions_owed",
		"block_grammar_owed_enqueued",
		"refs_grammar_owed_enqueued",
		"refs_forms_owed_enqueued",
		"refs_store_forms_owed_enqueued",
		"refs_decisions_forms_owed_enqueued",
		"refs_decisions_forms_seed_owed_enqueued",
		"comment_blocks_node_id",
		"comment_blocks_comment_id_text",
		"message_blocks_node_id",
		"message_blocks_message_id_text",
		"comment_block_state_owed",
		"message_block_state_owed",
		"comment_block_refs_to",
		"comment_block_refs_from_node",
		"message_block_refs_to",
		"message_block_refs_from_node",
		"comments_replies_to_block",
		"messages_replies_to_block",
		"events_person_words_with_declines",
		"events_post_text_changes",
		"comment_deliveries_session",
		"message_deliveries_session_taken",
		"embeddings_window_owner",
		"asks_issue_key",
		"messages_issue_roots",
		"document_search_vector",
		"post_body_history_comment",
		"post_body_history_message",
		"events_artifact_version_number",
		"events_comment_created_id",
		"document_blocks_naming_no_node",
		"block_refs_naming_no_node",
		"events_person_words_destinations",
		"events_backlog_moves",
		"events_issue_ask_turns",
		"events_issue_status_marks",
	}
	assertDatabaseObjects(t, ctx, store.Pool, `
		select indexname
		from pg_indexes
		where schemaname = current_schema()
	`, expectedIndexes)
	// Migration 20261101182440 drops asks_open_artifact, the partial index 0009 built for the one
	// read that lists a document's open asks: that read uses asks_artifact_id, which
	// api.TestTheAuditedReadsSearchTheirIndex holds it to. Migration 20261111002445 drops
	// events_person_words, the partial index 0145 built for the read that lists what people wrote
	// to a session: that read names a fifth event type now and reads
	// events_person_words_with_declines instead. Migration 20261114081436 drops
	// message_deliveries_session_created, 0147's index over a session's sent message deliveries:
	// the same read takes queued ones too and reads message_deliveries_session_taken instead.
	// Migration 20261120222733 drops block_refs_to, 0121's index of block_refs' targets on
	// (to_kind, to_id): block_refs_to_source (20261120222732) keys the same two columns and then
	// the citing document, so every read block_refs_to served reads through it.
	assertDatabaseObjectsAbsent(t, ctx, store.Pool, `
		select indexname
		from pg_indexes
		where schemaname = current_schema()
	`, []string{"asks_open_artifact", "events_person_words", "message_deliveries_session_created", "block_refs_to"})
	assertDatabaseObjects(t, ctx, store.Pool, `
		select viewname
		from pg_views
		where schemaname = current_schema()
	`, []string{"graph_edges"})

	// Every search column is filled by its table's BEFORE trigger (0057-0061), never by application code.
	assertDatabaseObjects(t, ctx, store.Pool, `
		select event_object_table
		from information_schema.triggers
		where trigger_schema = current_schema() and trigger_name = event_object_table || '_search'
		  and event_manipulation = 'INSERT'
	`, []string{"issues", "artifact_versions", "comments", "asks", "messages"})
	assertDatabaseObjectsAbsent(t, ctx, store.Pool, `
		select table_name
		from information_schema.columns
		where table_schema = current_schema() and column_name = 'search' and is_generated = 'ALWAYS'
	`, []string{"issues", "artifact_versions", "comments", "asks", "messages"})

	// The whole-text embedding triggers are gone: a document, a comment, a message and an ask
	// are embedded in windows of their blocks, which each indexer writes, and only an issue is
	// still embedded whole (the issues trigger and the issue-spec trigger on artifact_versions
	// stay).
	assertDatabaseObjects(t, ctx, store.Pool, `
		select trigger_name
		from information_schema.triggers
		where trigger_schema = current_schema() and trigger_name like '%_embeddings_enqueue'
	`, []string{"issues_embeddings_enqueue", "artifact_versions_issue_embeddings_enqueue"})
	assertDatabaseObjectsAbsent(t, ctx, store.Pool, `
		select trigger_name
		from information_schema.triggers
		where trigger_schema = current_schema()
	`, []string{
		"artifact_versions_embeddings_enqueue",
		"comments_embeddings_enqueue",
		"messages_embeddings_enqueue",
		"asks_embeddings_enqueue",
	})
	assertDatabaseObjectsAbsent(t, ctx, store.Pool, `
		select proname
		from pg_proc
		where pronamespace = current_schema()::regnamespace
	`, []string{
		"embeddings_enqueue_document",
		"embeddings_enqueue_comment",
		"embeddings_enqueue_message",
		"embeddings_enqueue_ask",
	})

	expectedConstraints := []string{
		"people_pkey",
		"projects_pkey",
		"projects_key_check",
		"projects_default_repo_check",
		"repo_projects_pkey",
		"repo_projects_project_fkey",
		"issues_pkey",
		"issues_project_key_fkey",
		"issues_project_key_number_key",
		"issues_parent_key_fkey",
		"issue_external_links_pkey",
		"issue_external_links_issue_key_fkey",
		"artifacts_pkey",
		"artifacts_issue_key_fkey",
		"artifacts_kind_check",
		"artifacts_primary_is_doc",
		"artifacts_project_key_fkey",
		"artifacts_ref_key_key",
		"artifacts_primary_has_issue",
		"artifact_versions_pkey",
		"artifact_versions_artifact_id_fkey",
		"artifact_versions_artifact_id_number_key",
		"doc_updates_pkey",
		"doc_updates_artifact_id_fkey",
		"doc_snapshots_pkey",
		"doc_snapshots_artifact_id_fkey",
		"doc_checkpoints_pkey",
		"doc_checkpoints_artifact_id_fkey",
		"asks_pkey",
		"asks_issue_key_fkey",
		"asks_state_check",
		"asks_resolution_state_check",
		"asks_answer_state_check",
		"asks_artifact_id_fkey",
		"asks_one_owner",
		"comments_pkey",
		"comments_issue_key_fkey",
		"comments_reply_to_fkey",
		"comments_ask_id_fkey",
		"messages_pkey",
		"messages_in_reply_to_fkey",
		"comments_artifact_id_fkey",
		"comments_one_owner",
		"messages_issue_key_fkey",
		"messages_issue_or_target",
		"message_deliveries_pkey",
		"message_deliveries_message_id_fkey",
		"message_deliveries_reply_id_fkey",
		"message_deliveries_delivery_check",
		"message_deliveries_state_check",
		"refs_pkey",
		"events_pkey",
		"events_issue_key_fkey",
		"events_issue_key_seq_key",
		"events_artifact_id_fkey",
		"events_one_owner",
		"events_artifact_id_seq_key",
		"user_issue_state_pkey",
		"user_issue_state_issue_key_fkey",
		"user_agent_state_pkey",
		"handoffs_pkey",
		"handoffs_issue_key_fkey",
		"handoffs_phase_check",
		"handoffs_version_check",
		"handoffs_issue_key_phase_version_key",
		"issue_sessions_pkey",
		"issue_sessions_fill_pkey",
	}
	assertDatabaseObjects(t, ctx, store.Pool, `
		select conname
		from pg_constraint
		where connamespace = current_schema()::regnamespace
	`, expectedConstraints)
	assertDatabaseObjectsAbsent(t, ctx, store.Pool, `
		select conname
		from pg_constraint
		where connamespace = current_schema()::regnamespace
	`, []string{"artifacts_issue_key_slug_key"})

	assertRecordsEveryVersion(t, store)
}

// Dispatch's set hands its identifiers out the way the repository requires: its numbered
// migrations are 1 to the file its series closed at (migrationid's closings), each
// taken once and none above it, and every migration added since is named for the UTC moment its
// author created it, so two pull requests open at once cannot both claim one version;
// migrationid.Check says why.
func TestMigrationSetTakesNumbersThenTimestamps(t *testing.T) {
	t.Parallel()
	migrations, err := pgmigrate.Load(migrationFiles, "migrations")
	if err != nil {
		t.Fatal(err)
	}
	versions := make(map[int]string, len(migrations))
	for _, migration := range migrations {
		versions[migration.Version] = migration.Name
	}
	if err := migrationid.Check(versions); err != nil {
		t.Fatal(err)
	}
}

// Every file in Dispatch's migrations directory reaches the runner; pgmigratetest.CheckEmbedsEveryFile
// says why that needs a test.
func TestEveryMigrationFileIsEmbedded(t *testing.T) {
	t.Parallel()
	if err := pgmigratetest.CheckEmbedsEveryFile(migrationFiles, "migrations"); err != nil {
		t.Fatal(err)
	}
}

// censusRequiredFrom is the first migration number that must declare a census (LEGION-459): one
// more than the highest migration on main when the census landed, so no migration written before
// the rule is caught by it. Every migration below it that declares one is a worked example. Read
// from origin/main on 2026-10-01, where the set ended at 0055. Every timestamped migration is
// above it, so every migration added from now on declares a census.
const censusRequiredFrom = 56

// Every migration from censusRequiredFrom on declares a census: the count a deployment reads before
// it applies the migration. One that cannot refuse or rewrite any row declares `select 0` and says why.
func TestEveryMigrationFromTheCensusRuleOnDeclaresACensus(t *testing.T) {
	t.Parallel()
	if err := pgmigratetest.CheckCensusDeclaredFrom(migrationFiles, "migrations", censusRequiredFrom); err != nil {
		t.Fatal(err)
	}
}

// The census's textual reading of which tables a migration touches is held to the real set: every
// name it finds is a table the set itself creates.
func TestTouchedTablesOfEveryMigrationAreTablesTheSetCreates(t *testing.T) {
	t.Parallel()
	if err := pgmigratetest.CheckTouchedTablesAreKnown(migrationFiles, "migrations"); err != nil {
		t.Fatal(err)
	}
}

// The census's reading of which tables a migration touches is held to what every real migration
// locks, applied in order to an empty database (pgmigratetest.CheckTouchedTablesAgainstLocks): a
// statement form the patterns miss fails here, which no reading of names alone can catch.
func TestTouchedTablesOfEveryMigrationAreTheTablesItLocks(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := openEmptyTestStore(t)
	conn, err := pgx.ConnectConfig(ctx, store.Pool.Config().ConnConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close(context.Background()) })
	if err := pgmigratetest.CheckTouchedTablesAgainstLocks(ctx, conn, migrationFiles, "migrations"); err != nil {
		t.Fatal(err)
	}
}

// The migrations that move meaning search onto windows of blocks take one table's ACCESS
// EXCLUSIVE lock each, as 0073-0077 took one each to add the triggers they drop: a migration
// that dropped two tables' triggers would hold the first table's lock while it waited for the
// second's, and a write to the first would wait behind a lock the migration cannot use yet.
func TestTheBlockEmbeddingMigrationsLockOneTableEach(t *testing.T) {
	t.Parallel()
	locks := map[string]string{
		"20261102233625_block_embedding_windows.up.sql":          "embeddings",
		"20261102233626_drop_document_embeddings_trigger.up.sql": "artifact_versions",
		"20261102233627_drop_comment_embeddings_trigger.up.sql":  "comments",
		"20261102233628_drop_message_embeddings_trigger.up.sql":  "messages",
		"20261102233629_drop_ask_embeddings_trigger.up.sql":      "asks",
	}
	migrations, err := pgmigrate.Load(migrationFiles, "migrations")
	if err != nil {
		t.Fatal(err)
	}
	for _, migration := range migrations {
		want, named := locks[migration.Name]
		if !named {
			continue
		}
		delete(locks, migration.Name)
		if tables := pgmigrate.TouchedTables(migration.SQL); !slices.Equal(tables, []string{want}) {
			t.Errorf("%s locks %v, want %s alone", migration.Name, tables, want)
		}
	}
	for name := range locks {
		t.Errorf("the set holds no migration named %s", name)
	}
}

// The lock audit fails both ways: on a table a migration locks that the reading misses (reindex
// is a form the patterns do not know), and on a table the reading names that the migration never
// locks (a quoted identifier holding a statement's text, which the patterns read as that
// statement).
func TestTheLockAuditRefusesAMissedTableAndAMisreadOne(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct{ second, want string }{
		"a form the patterns do not know": {
			second: "reindex table things",
			want:   "migration 0002_second.up.sql locks things above ACCESS SHARE, which pgmigrate.CensusTables does not read from it",
		},
		"a name the patterns misread": {
			second: `select 1 as "delete from things"`,
			want:   "migration 0002_second.up.sql names things, which pgmigrate.CensusTables reads from it, but takes no lock on it",
		},
	} {
		t.Run(name, func(t *testing.T) {
			err := auditTwoMigrations(t, "create table things (id integer, kind text)", tc.second)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("CheckTouchedTablesAgainstLocks = %v, want it to say %q", err, tc.want)
			}
		})
	}
}

// The lock audit holds pgmigrate.CensusTables, the one reading Census takes too, to what each
// migration locks: the table behind an index the migration drops, which no statement of it names;
// the tables a foreign key reaches from rows it writes, which an earlier migration of the set
// seeds, since on an empty table a foreign key locks nothing; a function's body, which the
// migration defines and does not run, so the table it writes is not the migration's; and a write a
// DO block makes only when a table holds rows, which on the audit's database it does not, so the
// table it would write is left unlocked there and is no misread.
func TestTheLockAuditAcceptsWhatTheCensusReads(t *testing.T) {
	t.Parallel()
	const parents = `create table parent (id integer primary key);
		create table child (id integer primary key, parent_id integer references parent on delete cascade);
		create table grandchild (id integer primary key, child_id integer references child on delete cascade);
		create table watcher (id integer primary key, parent_id integer references parent);
		create table follower (id integer primary key, parent_id integer references parent on delete set null);
		insert into parent values (1), (2);
		insert into child values (1, 1);
		insert into grandchild values (1, 1);
		insert into follower values (1, 1);`
	for name, tc := range map[string]struct{ first, second string }{
		"an index the migration drops": {
			first:  "create table things (id integer, kind text); create index things_kind on things (kind)",
			second: "drop index things_kind",
		},
		// child and follower take ROW EXCLUSIVE (a cascade and a set null), grandchild the cascade
		// from child's row, and watcher ROW SHARE: the check that no row of it still references 1.
		"the tables a deleted row's foreign keys reach": {
			first:  parents,
			second: "delete from parent where id = 1",
		},
		// Each row child gains or changes is checked against parent: ROW SHARE on parent.
		"the table an inserted or updated row's foreign key checks": {
			first:  parents,
			second: "update child set parent_id = 2; insert into child values (2, 1)",
		},
		// An upsert's do update can change the key, which every table referencing it is checked
		// for (child, watcher, follower: ROW SHARE).
		"the tables an upsert that changes a key reaches": {
			first:  parents,
			second: "insert into parent values (2) on conflict (id) do update set id = 5",
		},
		"a function whose body writes a table": {
			first:  "create table things (id integer, kind text)",
			second: "create function note_thing() returns trigger language plpgsql as $$ begin insert into things (id) values (1); return new; end $$",
		},
		"a write a DO block makes only when a table holds rows": {
			first:  "create table things (id integer, kind text); create table others (id integer)",
			second: "do $$ begin if exists (select 1 from things) then update others set id = 2; end if; end $$",
		},
	} {
		t.Run(name, func(t *testing.T) {
			if err := auditTwoMigrations(t, tc.first, tc.second); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// auditTwoMigrations runs the lock audit over a set of first and second on a database of its own.
func auditTwoMigrations(t *testing.T, first, second string) error {
	t.Helper()
	ctx := context.Background()
	store := openEmptyTestStore(t)
	conn, err := pgx.ConnectConfig(ctx, store.Pool.Config().ConnConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close(context.Background()) })
	set := fstest.MapFS{
		"migrations/0001_first.up.sql":  {Data: []byte(first)},
		"migrations/0002_second.up.sql": {Data: []byte(second)},
	}
	return pgmigratetest.CheckTouchedTablesAgainstLocks(ctx, conn, set, "migrations")
}

func TestMigrateSkipsVersionRecordedOutsideTheRunner(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := openMigratedTestStore(t, 7)
	// Production recorded version 8 from Go (the one-time legacy document
	// conversion) before 0008_legacy_documents.up.sql existed.
	if _, err := store.Pool.Exec(ctx, `insert into schema_migrations (version) values (8)`); err != nil {
		t.Fatalf("record version 8 by hand: %v", err)
	}
	var recordedAt time.Time
	if err := store.Pool.QueryRow(ctx, `select applied_at from schema_migrations where version = 8`).Scan(&recordedAt); err != nil {
		t.Fatalf("read hand-recorded version 8: %v", err)
	}

	if err := store.Migrate(ctx); err != nil {
		t.Fatalf("migrate past a hand-recorded version: %v", err)
	}
	assertRecordsEveryVersion(t, store)
	var appliedAt time.Time
	if err := store.Pool.QueryRow(ctx, `select applied_at from schema_migrations where version = 8`).Scan(&appliedAt); err != nil {
		t.Fatalf("read version 8 after migrate: %v", err)
	}
	if !appliedAt.Equal(recordedAt) {
		t.Errorf("version 8 applied_at changed from %s to %s; the runner re-recorded it", recordedAt, appliedAt)
	}
}

// A migration's stored code can point the search_path at another schema for the rest of the
// migration's transaction, as a column default that calls set_config(…, true) does, and the
// runner inserts the migration's version in that transaction, after the migration's statements.
// The schema other_1792 holds a schema_migrations table of its own, of the same shape, so an
// insert that resolved the name under that search_path would record the version there, where
// neither the census nor the runner's next check reads it. Exec pins the transaction again after
// the migration's statements (pgmigrate.Pin), so the version lands in public.schema_migrations and
// other_1792.schema_migrations stays empty. The value that sp_local's row holds is the control:
// the default ran, and set_config gave the search_path the value it returned.
func TestMigrateRecordsTheVersionUnderTheValuesResetGives(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := openEmptyTestStore(t)
	set := fstest.MapFS{
		"migrations/0001_other_versions.up.sql": {Data: []byte(`create schema other_1792;
			create table other_1792.schema_migrations (version bigint primary key, applied_at timestamptz not null default now());
			create table sp_local (id int, sp text default set_config('search_path', 'other_1792, public', true));`)},
		"migrations/0002_sp_local.up.sql": {Data: []byte("insert into sp_local (id) values (1)")},
	}
	if err := store.migrate(ctx, set); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	var searchPath string
	if err := store.Pool.QueryRow(ctx, "select sp from public.sp_local").Scan(&searchPath); err != nil || searchPath != "other_1792, public" {
		t.Fatalf("sp_local holds %q, %v; want \"other_1792, public\": the default that moves the search_path did not run, so the row proves nothing", searchPath, err)
	}
	versions := func(table string) []int {
		t.Helper()
		rows, err := store.Pool.Query(ctx, "select version from "+table+" order by version")
		if err != nil {
			t.Fatalf("read %s: %v", table, err)
		}
		recorded, err := pgx.CollectRows(rows, pgx.RowTo[int])
		if err != nil {
			t.Fatalf("read %s: %v", table, err)
		}
		return recorded
	}
	if got := versions("public.schema_migrations"); !reflect.DeepEqual(got, []int{1, 2}) {
		t.Errorf("public.schema_migrations holds %v, want [1 2]", got)
	}
	if got := versions("other_1792.schema_migrations"); len(got) != 0 {
		t.Errorf("other_1792.schema_migrations holds %v, want none: the runner recorded a version under the search_path that the migration's stored code set", got)
	}
}

// openIsolatedStoreWithPool opens an empty database of its own and a pool to it (storeWithPool).
func openIsolatedStoreWithPool(t *testing.T, configure func(*pgxpool.Config)) *Store {
	t.Helper()
	admin := adminDatabaseURL(t)
	return storeWithPool(t, testdb.DatabaseOn(t, admin.String(), "", "dispatch_test"), configure)
}

// openTestStoreWithPool is openTestStore on a pool built as openIsolatedStoreWithPool builds its
// own (storeWithPool): a copy of the newest template, for a test that needs the newest schema on a
// pool whose config it sets (a tracer of its own) and whose subject is not the runner. On an empty
// database such a test would apply the whole history again through Migrate for setup alone.
func openTestStoreWithPool(t *testing.T, configure func(*pgxpool.Config)) *Store {
	t.Helper()
	admin := adminDatabaseURL(t)
	template := migratedTemplates.template(t, admin, latestVersion)
	return storeWithPool(t, copyOfTemplate(t, admin, "dispatch_test_"+randomDatabaseSuffix(t), template), configure)
}

// storeWithPool is a store on databaseURL whose pool is built as the shared pool is (PoolConfig),
// so a test can hold every connection the pool can give and read each one. configure is given the
// pool's config before it opens, for the size a test needs (MaxConns) or a tracer of its own.
func storeWithPool(t *testing.T, databaseURL string, configure func(*pgxpool.Config)) *Store {
	t.Helper()
	config, err := PoolConfig(databaseURL)
	if err != nil {
		t.Fatalf("parse the isolated database's URL: %v", err)
	}
	configure(config)
	pool, err := pgxpool.NewWithConfig(context.Background(), config)
	if err != nil {
		t.Fatalf("open the isolated pool: %v", err)
	}
	t.Cleanup(func() {
		testwait.Returns(t, "every connection of the isolated pool to come back, so the pool closes", pool.Close)
	})
	return &Store{Pool: NewPool(pool)}
}

// poolOf is openIsolatedStoreWithPool's configure for a pool of that many connections.
func poolOf(maxConns int32) func(*pgxpool.Config) {
	return func(config *pgxpool.Config) { config.MaxConns = maxConns }
}

// appliedCheck is the statement a runner sends once for each migration it judges on its way to
// applying it (pgmigrate.RecheckRecorded, through applyMigrationOnce or
// applyNonTransactionalMigration), and its only sender outside the tests. The runner sends it with
// pgx.QueryExecModeExec, so no connection's statement cache holds it. Its text must match
// pgmigrate's byte for byte: TestABootJudgesOnlyTheMigrationsItsPrepareDidNotReadAsRecorded counts
// it by its text.
const appliedCheck = `select name, checksum, applied_checksum from "schema_migrations" where version = $1::bigint`

// connectForTest opens one connection of its own to store's database, closed when t ends.
func connectForTest(t *testing.T, ctx context.Context, store *Store) *pgx.Conn {
	t.Helper()
	conn, err := pgx.ConnectConfig(ctx, store.Pool.Config().ConnConfig)
	if err != nil {
		t.Fatalf("connect to the test database: %v", err)
	}
	t.Cleanup(func() { conn.Close(context.Background()) })
	return conn
}

// A migration whose own text runs a session SET - one without LOCAL - leaves that setting on the
// connection it ran on. The runner resets each connection it used before it goes back to the pool
// (pgmigrate.ResetSession through unlockMigrations), so no connection the pool can give carries the
// migration's statement_timeout or search_path after migrate returns. The test holds every
// connection the pool can give and reads each, since the pool may hold several and the migration
// ran on one of them. The control runs the same SET in a committed transaction on a connection of
// its own and reads it back, which shows the SET is a session SET that survives a commit, so the
// row proves the reset did the clearing.
//
// Control: remove pgmigrate.ResetSession from unlockMigrations' FreeSessionLockThenReset call (give
// the connection back with duty.FreeSessionLock) and this fails, a pooled connection reading 77s
// and the leak schema.
func TestMigrateResetsSessionSettingsAMigrationLeftOnThePooledConnection(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	const poolSize = 4
	store := openIsolatedStoreWithPool(t, poolOf(poolSize))
	schema := "leak_" + randomDatabaseSuffix(t)
	set := fstest.MapFS{
		"migrations/0001_schema.up.sql": {Data: []byte("create schema " + schema)},
		"migrations/0002_leak.up.sql":   {Data: []byte("set statement_timeout = '77s'; set search_path = " + schema + ", public")},
	}
	if err := store.migrate(ctx, set); err != nil {
		t.Fatalf("migrate: %v", err)
	}

	// The values a fresh connection reads are the reset values every pooled connection must show.
	fresh := connectForTest(t, ctx, store)
	var wantTimeout, wantSearchPath string
	if err := fresh.QueryRow(ctx, "select current_setting('statement_timeout'), current_setting('search_path')").Scan(&wantTimeout, &wantSearchPath); err != nil {
		t.Fatalf("read a fresh connection's settings: %v", err)
	}
	if wantTimeout == "77s" || strings.Contains(wantSearchPath, schema) {
		t.Fatalf("a fresh connection already reads the leaked settings (%q, %q); the row proves nothing", wantTimeout, wantSearchPath)
	}

	var held []*pgxpool.Conn
	for i := range poolSize {
		conn, err := store.Pool.Acquire(ctx)
		if err != nil {
			t.Fatalf("acquire pooled connection %d: %v", i, err)
		}
		held = append(held, conn)
	}
	for _, conn := range held {
		var timeout, searchPath string
		if err := conn.QueryRow(ctx, "select current_setting('statement_timeout'), current_setting('search_path')").Scan(&timeout, &searchPath); err != nil {
			t.Fatalf("read a pooled connection's settings: %v", err)
		}
		if timeout != wantTimeout || searchPath != wantSearchPath {
			t.Errorf("a pooled connection reads statement_timeout %q and search_path %q; want %q and %q, the reset values: the migration's session SET leaked", timeout, searchPath, wantTimeout, wantSearchPath)
		}
	}
	for _, conn := range held {
		conn.Release()
	}

	control := connectForTest(t, ctx, store)
	if _, err := control.Exec(ctx, "begin; set statement_timeout = '77s'; set search_path = "+schema+", public; commit"); err != nil {
		t.Fatalf("control: run the SET in a committed transaction: %v", err)
	}
	var controlTimeout, controlSearchPath string
	if err := control.QueryRow(ctx, "select current_setting('statement_timeout'), current_setting('search_path')").Scan(&controlTimeout, &controlSearchPath); err != nil {
		t.Fatalf("control: read the settings: %v", err)
	}
	if controlTimeout != "77s" || controlSearchPath != schema+", public" {
		t.Fatalf("control: after a committed SET the connection reads %q and %q; want 77s and %q: the SET does not survive a commit, so the row proves nothing", controlTimeout, controlSearchPath, schema+", public")
	}
}

// The runner resets each connection it used before giving it back to the pool
// (pgmigrate.ResetSession). The reset runs DISCARD ALL and then pgx's DeallocateAll. DISCARD ALL
// deallocates the server's prepared statements, and DeallocateAll clears pgx's own cache of them,
// so the next parameterized query on that connection prepares again rather than naming a statement
// the server dropped. The runner still sends some statements in pgx's cache mode on a pooled
// connection that holds its key: Pin's set_config, its prepare's read of the version table's
// columns, and the unlock (migrationUnlock), which runs last before the reset, so every connection
// the runner used held the unlock in its cache when the reset ran. The try for the key, the
// recheck's reads of the version table and the record go with pgx.QueryExecModeExec and are cached
// nowhere. After migrate the unlock's own text succeeds on every connection the pool can give.
//
// Control: remove the DeallocateAll call from pgmigrate.ResetSession, keeping DISCARD ALL, and this
// fails with SQLSTATE 26000 ("prepared statement ... does not exist"): migrate itself fails at the
// first cached statement it sends on a connection after its reset, Pin's set_config at the first
// migration, which names a server statement that DISCARD ALL dropped while pgx's cache still holds
// it. A connection whose reset left the cache so and that the run did not use again fails the
// unlock below the same way.
func TestMigrateClearsThePgxStatementCacheItReset(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	const poolSize = 4
	store := openIsolatedStoreWithPool(t, poolOf(poolSize))
	set := fstest.MapFS{
		"migrations/0001_a.up.sql": {Data: []byte("create table a (id int)")},
		"migrations/0002_b.up.sql": {Data: []byte("create table b (id int)")},
		"migrations/0003_c.up.sql": {Data: []byte("create table c (id int)")},
		"migrations/0004_d.up.sql": {Data: []byte("create table d (id int)")},
	}
	if err := store.migrate(ctx, set); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	// The runner sent migrationUnlock in pgx's cache mode on each connection it held the key on,
	// last before that connection's reset, so pgx held it in that connection's statement cache
	// until the reset cleared it.
	var held []*pgxpool.Conn
	for i := range poolSize {
		conn, err := store.Pool.Acquire(ctx)
		if err != nil {
			t.Fatalf("acquire pooled connection %d: %v", i, err)
		}
		held = append(held, conn)
	}
	for _, conn := range held {
		// No connection holds the key now, so the unlock answers false, which says nothing here.
		var freed bool
		if err := conn.QueryRow(ctx, migrationUnlock, migrationLockKey).Scan(&freed); err != nil {
			t.Errorf("the unlock the runner sent in pgx's cache mode failed on a connection it reset: %v", err)
		}
	}
	for _, conn := range held {
		conn.Release()
	}
}

// prepareVersionTable pins its transaction (the store's Locking's Pin), so the ALTER TABLE that
// gives an earlier runner's schema_migrations the identity columns, and widens an integer version,
// waits for its ACCESS EXCLUSIVE lock within the store's lock_timeout, and tries it again after a
// timeout, pausing on the store's clock in between, as a migration is tried
// (pgmigrate.Locking.RetryVersionTableLockTimeouts). Here another connection holds ACCESS SHARE on
// such a table in an open transaction, so the alter must wait for it. A holder that stays gives
// every attempt up at the lock_timeout, and the boot fails with a lock-timeout error (SQLSTATE
// 55P03) after LockTimeoutAttempts of them rather than waiting without limit; a holder that ends
// after the first attempt, as a pg_dump does, lets the next attempt through, and the boot goes on.
// The first two rows are tables an earlier runner left: an integer version from before the
// timestamps, under a set that holds one, which the alter widens and gives the columns; and a
// bigint version, which it gives the columns alone.
//
// The store runs under production's Timeout, 5 s, on a fake clock. Under a shorter Timeout an
// alter that gives up sooner passes - one under a shorter lock_timeout set after the pin, one
// that locks NOWAIT, or one bounded by anything else short of 5 s - and no assertion that ends
// sooner fails on each of those. So each row waits out the 5 s of each attempt that times out.
// Read on the database's clock from the moment pg_locks gives as the
// start of the first attempt's wait for the holder's lock (lockWaitBegan) to prepareVersionTable's
// return (waitedSince), prepareVersionTable returns, where the holder stays, no sooner than every
// attempt's 5 s after that wait began, which each of those fails, and no later than 5 s past them,
// which a longer bound fails; where the holder ends after the first attempt, it returns no sooner
// than that attempt's 5 s. The wall clock from the call would not do: it also counts what the
// runner does before that wait begins, so a slow start lets a shorter wait pass. The pauses
// between attempts run on the store's clock and take no wall time. The test holds the lock until
// it has read the outcome, and each give-up is a fact the runner reports: the pause it arms on the
// store's clock once an attempt has timed out (awaitThePause), which the test then moves past, and
// the 55P03 it returns after the last.
//
// Control: remove the Pin call from prepareVersionTable's callback and the alter waits without
// limit: the wait for the runner's first pause gives up at the test binary's deadline less
// testwait's margin, naming it. Remove the retry, and the third row fails on the first attempt's
// timeout, and the first two find no pause armed.
func TestMigratePrepareVersionTableBoundsItsAlterLock(t *testing.T) {
	// Not parallel: it holds prepareVersionTable's give-up to a bound on the database's clock, every attempt's lock_timeout and 5 s more, which the package's tests beside it could stretch; its three rows, each idle in a lock wait, run beside each other.
	attempts := time.Duration(pgmigrate.LockTimeoutAttempts)
	// Every attempt waits out the lock timeout, which the server counts from the moment that
	// attempt's wait began; the pauses between them run on the store's fake clock.
	bound := attempts * pgmigrate.LockTimeout
	for name, tc := range map[string]struct {
		versionType string
		set         []pgmigrate.Migration
		release     bool
	}{
		"widen and add the identity columns":         {"integer", []pgmigrate.Migration{{Version: 20261030120000, Name: "20261030120000_stamped.up.sql"}}, false},
		"add the identity columns":                   {"bigint", nil, false},
		"a holder that ends after the first attempt": {"bigint", nil, true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			store := openIsolatedStoreWithPool(t, poolOf(4))
			fake := underLocking(store, 0)
			if _, err := store.Pool.Exec(ctx, "create table schema_migrations (version "+tc.versionType+" primary key, applied_at timestamptz not null default now())"); err != nil {
				t.Fatalf("seed an earlier runner's schema_migrations: %v", err)
			}
			holder := connectForTest(t, ctx, store)
			if _, err := holder.Exec(ctx, "begin; lock table schema_migrations in access share mode"); err != nil {
				t.Fatalf("hold a lock on schema_migrations: %v", err)
			}
			t.Cleanup(func() { _, _ = holder.Exec(context.Background(), "rollback") })

			prepared := make(chan error, 1)
			go func() {
				_, err := store.prepareVersionTable(ctx, tc.set)
				prepared <- err
			}()
			// The first attempt's wait for the holder's lock, which the runner's pause after it, or
			// prepareVersionTable's return, says is over.
			pause := fake.Now().Add(retryPause(1))
			began := lockWaitBegan(t, store, "relation", func() bool { return len(prepared) > 0 || slices.ContainsFunc(fake.Armed(), pause.Equal) })
			if tc.release {
				// The first attempt gave up on the holder's lock, and the runner holds nothing while
				// it pauses: the holder ends there, as a pg_dump that finishes does, and the runner
				// tries again.
				awaitThePause(t, fake, 1)
				if _, err := holder.Exec(ctx, "rollback"); err != nil {
					t.Fatalf("end the holder: %v", err)
				}
				fake.Advance(retryPause(1))
				err := testwait.Receive(t, "prepareVersionTable to return once the holder ended", prepared)
				waited := waitedSince(t, store, began)
				if err != nil {
					t.Fatalf("prepareVersionTable returned %v %v after its first wait for the lock began, on the database's clock; want the attempt after the holder ended to go through", err, waited)
				}
				if waited < pgmigrate.LockTimeout {
					t.Errorf("prepareVersionTable returned %v after its first wait for the lock began, on the database's clock; want it to have waited out the first attempt (%v)", waited, pgmigrate.LockTimeout)
				}
				return
			}
			movePastEveryPause(t, fake)
			err := testwait.Receive(t, "prepareVersionTable to give up after its last attempt", prepared)
			waited := waitedSince(t, store, began)
			var pgErr *pgconn.PgError
			if !errors.As(err, &pgErr) || pgErr.Code != "55P03" || !strings.Contains(err.Error(), fmt.Sprintf("after %d attempts", pgmigrate.LockTimeoutAttempts)) {
				t.Fatalf("prepareVersionTable returned %v %v after its first wait for the lock began, on the database's clock; want a lock-timeout error (SQLSTATE 55P03) after %d attempts: the alter was not bounded", err, waited, pgmigrate.LockTimeoutAttempts)
			}
			if pgmigrate.IsRefusal(err) {
				t.Errorf("prepareVersionTable = %v; a lock timeout reads as a refusal of the recorded rows", err)
			}
			if waited < bound || waited > bound+5*time.Second {
				t.Errorf("prepareVersionTable returned %v after its first wait for the lock began, on the database's clock; want about %v, every attempt's LockTimeout (the pauses between them run on the store's clock)", waited, bound)
			}
		})
	}
}

// assertRecordsEveryVersion checks that schema_migrations holds exactly the versions of the
// embedded set.
func assertRecordsEveryVersion(t *testing.T, store *Store) {
	t.Helper()
	migrations, err := pgmigrate.Load(migrationFiles, "migrations")
	if err != nil {
		t.Fatalf("load migrations: %v", err)
	}
	recorded := recordedVersions(t, store)
	want := make([]int, len(migrations))
	for i, migration := range migrations {
		want[i] = migration.Version
	}
	if !reflect.DeepEqual(recorded, want) {
		t.Errorf("recorded versions = %v, want every embedded version %v", recorded, want)
	}
}

// recordedVersions is every version schema_migrations records, in order.
func recordedVersions(t *testing.T, store *Store) []int {
	t.Helper()
	rows, err := store.Pool.Query(context.Background(), "select version from schema_migrations order by version")
	if err != nil {
		t.Fatalf("read schema_migrations: %v", err)
	}
	versions, err := pgx.CollectRows(rows, pgx.RowTo[int])
	if err != nil {
		t.Fatalf("read schema_migrations: %v", err)
	}
	return versions
}

func assertDatabaseObjects(t *testing.T, ctx context.Context, pool *Pool, query string, expected []string) {
	t.Helper()
	rows, err := pool.Query(ctx, query)
	if err != nil {
		t.Fatalf("list database objects: %v", err)
	}
	defer rows.Close()
	objects := map[string]bool{}
	for rows.Next() {
		var object string
		if err := rows.Scan(&object); err != nil {
			t.Fatalf("scan database object: %v", err)
		}
		objects[object] = true
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate database objects: %v", err)
	}
	for _, object := range expected {
		if !objects[object] {
			t.Errorf("migration did not create %s", object)
		}
	}
}

func assertDatabaseObjectsAbsent(t *testing.T, ctx context.Context, pool *Pool, query string, unexpected []string) {
	t.Helper()
	rows, err := pool.Query(ctx, query)
	if err != nil {
		t.Fatalf("list database objects: %v", err)
	}
	defer rows.Close()
	objects := map[string]bool{}
	for rows.Next() {
		var object string
		if err := rows.Scan(&object); err != nil {
			t.Fatalf("scan database object: %v", err)
		}
		objects[object] = true
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate database objects: %v", err)
	}
	for _, object := range unexpected {
		if objects[object] {
			t.Errorf("migration left obsolete %s", object)
		}
	}
}

// migrateThrough applies every migration of the shipped set numbered up to maxVersion that the
// database has not recorded.
func migrateThrough(t *testing.T, store *Store, maxVersion int) {
	t.Helper()
	migrateAbove(t, store, 0, maxVersion)
}

// migrateAbove applies, in order, the migrations of the shipped set numbered above after and up
// to maxVersion, on a database the shipped migrations up to after have already been applied to
// (applyAbove).
func migrateAbove(t *testing.T, store *Store, after, maxVersion int) {
	t.Helper()
	applyAbove(t, store, shippedMigrations(t), after, maxVersion, nil)
}

// applyAbove applies, in order, the migrations of the set numbered above after and up to
// maxVersion, on a database the set's migrations up to after have already been applied to, and
// runs before, when it is not nil, just before it applies each of them. The ones up to after are
// not judged again: each would be a transaction of its own that only finds its version recorded
// (applyMigrationOnce's RecheckRecorded), one per migration of the history every time a test moves
// a database forward.
func applyAbove(t *testing.T, store *Store, migrations []pgmigrate.Migration, after, maxVersion int, before func(pgmigrate.Migration)) {
	t.Helper()
	ctx := context.Background()
	// The runner's own table (prepareVersionTable), bigint and identity columns included: a test
	// that created the table as an integer would make the runner widen it, which is not what these
	// tests are about.
	if _, err := store.prepareVersionTable(ctx, migrations); err != nil {
		t.Fatalf("prepare schema migrations table: %v", err)
	}
	for _, migration := range migrations {
		if migration.Version <= after {
			continue
		}
		if migration.Version > maxVersion {
			break
		}
		if before != nil {
			before(migration)
		}
		if err := store.applyMigration(ctx, migrations, migration); err != nil {
			t.Fatalf("apply %s: %v", migration.Name, err)
		}
	}
}

// shipped is the shipped set as pgmigrate.Load reads it, read once by this test binary: the
// embedded files do not change while it runs.
var shipped struct {
	once       sync.Once
	migrations []pgmigrate.Migration
	err        error
}

func shippedMigrations(t *testing.T) []pgmigrate.Migration {
	t.Helper()
	shipped.once.Do(func() { shipped.migrations, shipped.err = pgmigrate.Load(migrationFiles, "migrations") })
	if shipped.err != nil {
		t.Fatalf("load migrations: %v", shipped.err)
	}
	return shipped.migrations
}

// latestVersion stands for every migration of the shipped set: openMigratedTestStore(t,
// latestVersion) is a database Migrate has brought up to date.
const latestVersion = math.MaxInt

// templateLadder builds the template databases a test clones (openMigratedTestStore): for each
// version its tests ask for, an empty database with the ladder's migration set applied through
// that version, closed to connections. It builds each version's template once per test binary, as
// a file copy of the template of the largest version below it that has an entry, built or still
// building, moved forward by the migrations between (applyAbove), so one run applies each
// migration about once. An ask waits for the build of the template it answers and, when it builds
// that template itself, for the build of the one it starts from, and for no other build: asks for
// two versions with no entry between them build at once, and an ask for a template already built
// answers at once. The ladder's mutex guards its entries and its list, and is never held through a
// build or a wait: with one lock held through every build, four of ten tests that asked for a
// template already built waited 1.0 to 9.8 s behind builds of other versions, 49.6 s of 131 s of
// test time blocked on that lock (a block profile in the pod).
type templateLadder struct {
	// migrations is the set the ladder applies: the shipped set for the package's ladder
	// (migratedTemplates), a set of a test's own for a ladder that test builds.
	migrations func(t *testing.T) []pgmigrate.Migration
	// applying, when it is not nil, runs on the building test's goroutine just before a build
	// applies each migration: a test's hook to hold a build open. The package's ladder has none.
	applying func(t *testing.T, migration pgmigrate.Migration)

	// mu guards the fields below and nothing else.
	mu sync.Mutex
	// rungs holds each version's entry from the moment the version's first ask makes it.
	rungs map[int]*templateRung
	// made names every template database the ladder created, published or not, for dropAll.
	made []string
}

// templateRung is a ladder's entry for one version.
type templateRung struct {
	version int
	name    string
	// built is closed when the build of the template ends, whether or not it succeeded.
	built chan struct{}
	// failed says the build ended without publishing the template. It is written under the
	// ladder's mutex before built is closed, so an ask reads it under that mutex or once it has
	// received built's close.
	failed bool
}

// newTemplateLadder is a ladder over migrations, which has built nothing yet.
func newTemplateLadder(migrations func(t *testing.T) []pgmigrate.Migration) *templateLadder {
	return &templateLadder{
		migrations: migrations,
		rungs:      map[int]*templateRung{},
	}
}

// migratedTemplates is the package's ladder, over the shipped set. openMigratedTestStore clones
// one of its templates for each test that starts from a migrated schema. TestMain drops its
// templates (dropAll).
var migratedTemplates = newTemplateLadder(shippedMigrations)

// openMigratedTestStore returns a store on a database of the test's own, dropped when the test
// ends, carrying exactly the shipped migrations numbered up to version: what an empty database
// and migrateThrough(t, store, version) would give it, as a clone of a template rather than by
// applying the history again.
func openMigratedTestStore(t *testing.T, version int) *Store {
	t.Helper()
	admin := adminDatabaseURL(t)
	template := migratedTemplates.template(t, admin, version)
	return openDatabaseCopy(t, admin, "dispatch_test_"+randomDatabaseSuffix(t), template)
}

// adminDatabaseURL is DISPATCH_TEST_DATABASE_URL with its path set to the postgres database,
// where create database and drop database run, and its connect_timeout set to the test binary's
// deadline less testwait's margin (testdb.WithConnectDeadline), as on every URL testdb.DatabaseOn
// hands out: so each admin connect of the template ladder and of each copy (execOnAdmin), and each
// pool a template or a copy opens on a URL built from it (databaseOn), ends at the shared give-up
// rather than after pgx's own two minutes or never.
func adminDatabaseURL(t *testing.T) url.URL {
	t.Helper()
	admin, err := url.Parse(testdb.WithConnectDeadline(t, testDatabaseURL(t)))
	if err != nil {
		// url.Parse's error, and the error it wraps, can quote the URL's password, so none of it is printed.
		t.Fatal("the test database URL does not parse")
	}
	admin.Path = "/postgres"
	return *admin
}

// template is the name of the ladder's template migrated through version. When the version has an
// entry, it waits for that entry's build alone and answers its name, or fails t when that build
// failed. Otherwise it makes the version's entry, takes as its base the entry of the largest
// version below it that has not failed, and builds the template itself on t's goroutine (build).
func (l *templateLadder) template(t *testing.T, admin url.URL, version int) string {
	t.Helper()
	name := "dispatch_template_" + randomDatabaseSuffix(t)
	l.mu.Lock()
	if rung, ok := l.rungs[version]; ok {
		l.mu.Unlock()
		testwait.Receive(t, fmt.Sprintf("the build of the template migrated through version %d", version), rung.built)
		if rung.failed {
			t.Fatalf("the build of the template migrated through version %d failed in the test that started it", version)
		}
		return rung.name
	}
	rung := &templateRung{version: version, name: name, built: make(chan struct{})}
	l.rungs[version] = rung
	var base *templateRung
	for _, other := range l.rungs {
		if other.version < version && !other.failed && (base == nil || other.version > base.version) {
			base = other
		}
	}
	l.mu.Unlock()
	l.build(t, admin, rung, base)
	return name
}

// build makes rung's template: once base's build has ended, a file copy of base's template (of an
// empty database when base is nil), moved forward by the set's migrations above base's version up
// to rung's, then closed to connections and published. A failure ends t (t.Fatalf), and the
// deferred publish still ends the build, marked failed, so no ask waiting for it hangs.
func (l *templateLadder) build(t *testing.T, admin url.URL, rung, base *templateRung) {
	t.Helper()
	published := false
	defer func() { l.publish(rung, published) }()
	from := 0
	statement := "create database " + rung.name + " strategy file_copy"
	if base != nil {
		testwait.Receive(t, fmt.Sprintf("the build of the template migrated through version %d, which the build through version %d starts from", base.version, rung.version), base.built)
		if base.failed {
			t.Fatalf("build the template migrated through version %d: the build through version %d, which it starts from, failed", rung.version, base.version)
		}
		from = base.version
		statement = "create database " + rung.name + " template " + base.name + " strategy file_copy"
	}
	adminExec(t, admin, statement)
	l.mu.Lock()
	l.made = append(l.made, rung.name)
	l.mu.Unlock()
	adminExec(t, admin, testdb.WithoutJIT(rung.name))
	ctx := context.Background()
	database, err := Open(ctx, databaseOn(admin, rung.name))
	if err != nil {
		t.Fatalf("open template database %s: %v", rung.name, err)
	}
	// A migration that fails ends the test here; the deferred close still lets the pool go, so a
	// failed build leaves no connections behind for the tests after it. Close is idempotent.
	defer database.Pool.Close()
	applyAbove(t, database, l.migrations(t), from, rung.version, func(migration pgmigrate.Migration) {
		if l.applying != nil {
			l.applying(t, migration)
		}
	})
	// Postgres refuses to copy a database a session is connected to, so the template is left
	// with none, and refuses connections from here on so a stray one cannot make a copy fail.
	database.Pool.Close()
	adminExec(t, admin, "alter database "+rung.name+" with allow_connections false")
	published = true
}

// publish ends rung's build: it records whether the build failed, then closes built, which each
// ask waiting for the build receives.
func (l *templateLadder) publish(rung *templateRung, published bool) {
	l.mu.Lock()
	rung.failed = !published
	l.mu.Unlock()
	close(rung.built)
}

// dropAll drops every template database the ladder created, on the server admin names, and
// returns an error that names each one it could not drop.
func (l *templateLadder) dropAll(admin url.URL) error {
	l.mu.Lock()
	made := slices.Clone(l.made)
	l.mu.Unlock()
	var failures []error
	for _, name := range made {
		if err := execOnAdmin(admin, "drop database if exists "+name+" with (force)"); err != nil {
			failures = append(failures, fmt.Errorf("drop template database %s: %w", name, err))
		}
	}
	return errors.Join(failures...)
}

// openDatabaseCopy is a store on name, a copy of template (copyOfTemplate).
func openDatabaseCopy(t *testing.T, admin url.URL, name, template string) *Store {
	t.Helper()
	store, err := Open(context.Background(), copyOfTemplate(t, admin, name, template))
	if err != nil {
		t.Fatalf("open the copy of %s: %v", template, err)
	}
	t.Cleanup(func() {
		testwait.Returns(t, "every connection of the pool on the copy of "+template+" to come back, so the pool closes", store.Pool.Close)
	})
	return store
}

// copyOfTemplate creates name as a copy of template's files (strategy file_copy, as
// testdb.DatabaseOn's empty databases are), drops it when the test ends, and returns its URL.
func copyOfTemplate(t *testing.T, admin url.URL, name, template string) string {
	t.Helper()
	adminExec(t, admin, "create database "+name+" template "+template+" strategy file_copy")
	t.Cleanup(func() { adminExec(t, admin, "drop database if exists "+name+" with (force)") })
	adminExec(t, admin, testdb.WithoutJIT(name))
	return databaseOn(admin, name)
}

// databaseOn is the server admin names with its path set to database.
func databaseOn(admin url.URL, database string) string {
	admin.Path = "/" + database
	return admin.String()
}

// adminExec runs one statement on a connection of its own to the admin database: neither create
// database nor drop database may run in a transaction or against the database it names. A
// failure names the statement, never the URL, which carries a credential.
func adminExec(t testing.TB, admin url.URL, statement string) {
	t.Helper()
	if err := execOnAdmin(admin, statement); err != nil {
		t.Fatalf("%s: %v", statement, err)
	}
}

func execOnAdmin(admin url.URL, statement string) error {
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, admin.String())
	if err != nil {
		return fmt.Errorf("connect to the Postgres server at %s: %w", admin.Host, err)
	}
	defer conn.Close(ctx)
	_, err = conn.Exec(ctx, statement)
	return err
}

// storeTestParallelism is how many of this package's tests run at once when the command line names
// no -parallel. Every test calls t.Parallel but those that change or measure something the whole
// process or the server shares (the default logger, a package variable, the process's heap, a
// wall-clock bound), which stay serial and run before the rest. Each parallel test has
// a database of its own and waits on Postgres far more than on a core: alone, the package used 22%
// of 4 CPUs. go test's default of GOMAXPROCS is four on CI's arm runner, but hundreds on a dev box,
// where every test's database and pools would open more connections than the test server allows
// (testlimits.ServerConnections). At eight, envoy-go-race's service peaked at 42 of its 483
// connections (job 137432919111), and a test holds at most about a dozen.
//
// go test parses its flags inside m.Run, so a -parallel on the command line still wins.
const storeTestParallelism = 8

// TestMain sets the package's default -parallel, runs its tests, then drops every template the
// package's ladder built (migratedTemplates.dropAll), and fails the run when a drop fails.
func TestMain(m *testing.M) {
	if err := flag.Set("test.parallel", strconv.Itoa(storeTestParallelism)); err != nil {
		panic("set this package's default -parallel: " + err.Error())
	}
	code := m.Run()
	if admin, err := url.Parse(os.Getenv("DISPATCH_TEST_DATABASE_URL")); err == nil {
		admin.Path = "/postgres"
		// Each template the drop failed on is a line of its own.
		if err := migratedTemplates.dropAll(*admin); err != nil {
			fmt.Fprintln(os.Stderr, err)
			if code == 0 {
				code = 1
			}
		}
	}
	os.Exit(code)
}

func seedGraphAt0007(t *testing.T, store *Store) string {
	t.Helper()
	ctx := context.Background()
	const commentID = "8f14e45f-ceea-467a-9c1e-1b4d9a3f1c2b"
	for _, statement := range []string{
		`insert into projects (key, name) values ('CORE', 'Core'), ('OPS', 'Operations')`,
		`insert into issues (key, project_key, number, title, created_by) values
			('CORE-1', 'CORE', 1, 'Core one', '{"kind":"user","id":"alice"}'),
			('CORE-2', 'CORE', 2, 'Core two', '{"kind":"user","id":"alice"}'),
			('OPS-1', 'OPS', 1, 'Operations one', '{"kind":"user","id":"alice"}')`,
		`insert into artifacts (id, issue_key, slug, name, kind, is_primary, created_by) values
			('3348cb25-ef50-432c-9aed-381326ebb1f3', 'CORE-1', 'spec', 'spec.md', 'doc', true, '{"kind":"user","id":"alice"}'),
			('56d2b0bd-9ae7-47c9-8522-a13dfddcb5d5', 'CORE-2', 'spec', 'spec.md', 'doc', true, '{"kind":"user","id":"alice"}'),
			('35bc0556-5ec1-4e58-9d3d-fec6ec1a9309', 'OPS-1', 'spec', 'spec.md', 'doc', true, '{"kind":"user","id":"alice"}'),
			('6bd48de1-8b27-40e5-8a81-56b36dbd9661', 'CORE-2', 'diagram-png', 'diagram.png', 'image', false, '{"kind":"user","id":"alice"}')`,
		`insert into asks (id, issue_key, author, question) values
			('5a660655-04ad-4ce0-8a9b-93dd03c412b7', 'CORE-1', '{"kind":"session","id":"session-asker"}', 'Ship it?')`,
		`insert into comments (id, issue_key, author, body) values
			('8f14e45f-ceea-467a-9c1e-1b4d9a3f1c2b', 'CORE-1', '{"kind":"user","id":"alice"}', 'Looks good')`,
		`insert into events (issue_key, seq, type, actor, payload, notify) values
			('CORE-1', 1, 'issue.created', '{"kind":"user","id":"alice"}', '{}', false),
			('CORE-2', 1, 'issue.created', '{"kind":"user","id":"alice"}', '{}', false),
			('OPS-1', 1, 'issue.created', '{"kind":"user","id":"alice"}', '{}', false)`,
		`insert into refs (from_kind, from_id, to_kind, to_id) values
			('comment', '8f14e45f-ceea-467a-9c1e-1b4d9a3f1c2b', 'artifact', 'CORE-2/diagram-png'),
			('artifact', '3348cb25-ef50-432c-9aed-381326ebb1f3', 'artifact', 'CORE-2/spec'),
			('ask', '5a660655-04ad-4ce0-8a9b-93dd03c412b7', 'issue', 'CORE-2')`,
	} {
		if _, err := store.Pool.Exec(ctx, statement); err != nil {
			t.Fatalf("seed 0007 graph: %v", err)
		}
	}
	return commentID
}

func TestMigrate0015BackfillsIssueRanksByProjectCreationOrder(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := openMigratedTestStore(t, 13)
	if _, err := store.Pool.Exec(ctx, `
		insert into projects (key, name) values ('CORE', 'Core'), ('OPS', 'Operations');
		insert into issues (key, project_key, number, title, created_by, created_at) values
			('CORE-1', 'CORE', 1, 'Later', '{"kind":"user","id":"alice"}', '2026-09-12T12:00:00Z'),
			('CORE-2', 'CORE', 2, 'Earlier', '{"kind":"user","id":"alice"}', '2026-09-12T11:00:00Z'),
			('OPS-1', 'OPS', 1, 'Other project', '{"kind":"user","id":"alice"}', '2026-09-12T10:00:00Z');
	`); err != nil {
		t.Fatalf("seed pre-rank issues: %v", err)
	}
	nameADefaultAssigneeOnEveryProject(t, store)
	if err := store.Migrate(ctx); err != nil {
		t.Fatalf("migrate through 0015: %v", err)
	}

	rows, err := store.Pool.Query(ctx, `select project_key, key, rank from issues order by project_key, rank`)
	if err != nil {
		t.Fatalf("read ranked issues: %v", err)
	}
	defer rows.Close()
	var ranked []struct {
		Project string
		Key     string
		Rank    string
	}
	for rows.Next() {
		var issue struct {
			Project string
			Key     string
			Rank    string
		}
		if err := rows.Scan(&issue.Project, &issue.Key, &issue.Rank); err != nil {
			t.Fatalf("scan ranked issue: %v", err)
		}
		ranked = append(ranked, issue)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate ranked issues: %v", err)
	}
	want := []struct {
		Project string
		Key     string
		Rank    string
	}{
		{Project: "CORE", Key: "CORE-2", Rank: "00000000000000000001"},
		{Project: "CORE", Key: "CORE-1", Rank: "00000000000000000002"},
		{Project: "OPS", Key: "OPS-1", Rank: "00000000000000000001"},
	}
	if !reflect.DeepEqual(ranked, want) {
		t.Fatalf("rank backfill = %#v, want %#v", ranked, want)
	}
}

func TestMigrate0009BackfillsProjectAndRefKeyFrom0007(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := openMigratedTestStore(t, 7)
	seedGraphAt0007(t, store)

	nameADefaultAssigneeOnEveryProject(t, store)
	if err := store.Migrate(ctx); err != nil {
		t.Fatalf("migrate through 0009: %v", err)
	}
	for _, check := range []struct {
		name  string
		query string
	}{
		{
			name:  "artifact projects",
			query: `select count(*) from artifacts a join issues i on i.key = a.issue_key where a.project_key <> i.project_key`,
		},
		{
			name:  "artifact reference keys",
			query: `select count(*) from artifacts where ref_key <> issue_key || '/' || slug`,
		},
		{
			name:  "artifact references",
			query: `select count(*) from refs r left join artifacts a on a.ref_key = r.to_id where r.to_kind = 'artifact' and a.id is null`,
		},
	} {
		t.Run(check.name, func(t *testing.T) {
			var count int
			if err := store.Pool.QueryRow(ctx, check.query).Scan(&count); err != nil {
				t.Fatalf("run check: %v", err)
			}
			if count != 0 {
				t.Errorf("migrated rows violating %s = %d, want 0", check.name, count)
			}
		})
	}

	var appliedAt time.Time
	if err := store.Pool.QueryRow(ctx, `select applied_at from schema_migrations where version = 9`).Scan(&appliedAt); err != nil {
		t.Fatalf("read 0009 migration record: %v", err)
	}
	if err := store.Migrate(ctx); err != nil {
		t.Fatalf("migrate through 0009 again: %v", err)
	}
	var appliedAgain time.Time
	if err := store.Pool.QueryRow(ctx, `select applied_at from schema_migrations where version = 9`).Scan(&appliedAgain); err != nil {
		t.Fatalf("read 0009 migration record after second boot: %v", err)
	}
	if !appliedAgain.Equal(appliedAt) {
		t.Errorf("0009 applied_at changed from %s to %s on second boot", appliedAt, appliedAgain)
	}
}

func TestMigrate0009DropsMalformedArtifactReferences(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := openMigratedTestStore(t, 7)
	commentID := seedGraphAt0007(t, store)
	const malformed = "CORE-2/diagram-png``"
	if _, err := store.Pool.Exec(ctx, `
		insert into refs (from_kind, from_id, to_kind, to_id)
		values ('comment', $1, 'artifact', $2)
	`, commentID, malformed); err != nil {
		t.Fatalf("seed malformed artifact reference: %v", err)
	}

	nameADefaultAssigneeOnEveryProject(t, store)
	if err := store.Migrate(ctx); err != nil {
		t.Fatalf("migrate malformed artifact reference: %v", err)
	}
	var count int
	if err := store.Pool.QueryRow(ctx, `
		select count(*) from refs
		where from_kind = 'comment' and from_id = $1 and to_kind = 'artifact' and to_id = $2
	`, commentID, malformed).Scan(&count); err != nil {
		t.Fatalf("count malformed artifact reference: %v", err)
	}
	if count != 0 {
		t.Errorf("malformed artifact reference rows = %d, want 0", count)
	}
	if err := store.Pool.QueryRow(ctx, `select count(*) from schema_migrations where version = 9`).Scan(&count); err != nil {
		t.Fatalf("count 0009 migration records: %v", err)
	}
	if count != 1 {
		t.Errorf("0009 migration record count = %d, want 1", count)
	}
}

func TestMigrateMarksLegacyNonNotifyingEventsPublished(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := openMigratedTestStore(t, latestVersion)
	// A database that stopped at the notify-only outbox: forget the backfill, then record
	// an event of the kind that outbox never published.
	if _, err := store.Pool.Exec(ctx, "delete from schema_migrations where version = 4"); err != nil {
		t.Fatalf("forget backfill migration: %v", err)
	}
	if _, err := store.Pool.Exec(ctx, `
		insert into projects (key, name, default_assignee) values ('CORE', 'Core', 'alice@d.example');
		insert into issues (key, project_key, number, title, created_by, rank)
			values ('CORE-1', 'CORE', 1, 'Legacy', '{"kind":"session","id":"s"}', 'U');
		insert into events (issue_key, seq, type, actor, payload, notify)
			values ('CORE-1', 1, 'issue.created', '{"kind":"session","id":"s"}', '{}', false),
			       ('CORE-1', 2, 'comment.created', '{"kind":"user","id":"alice"}', '{}', true);
	`); err != nil {
		t.Fatalf("seed legacy events: %v", err)
	}

	if err := store.Migrate(ctx); err != nil {
		t.Fatalf("migrate again: %v", err)
	}
	var legacyPublished, notifyingPublished bool
	if err := store.Pool.QueryRow(ctx, `
		select
			bool_and(published_at is not null) filter (where not notify),
			bool_and(published_at is not null) filter (where notify)
		from events
	`).Scan(&legacyPublished, &notifyingPublished); err != nil {
		t.Fatalf("read events: %v", err)
	}
	if !legacyPublished {
		t.Error("legacy non-notifying event is still unpublished; the widened outbox scan would replay it")
	}
	if notifyingPublished {
		t.Error("notifying event was marked published by the backfill; it must still reach the outbox")
	}
}

// Rows and ask.* event payloads written before options were normalised on input carry JSON
// null where the wire shape is an array. 0031 rewrites them to [] and the check constraint
// keeps any later writer from putting a null back.
func TestMigrate0031RewritesNullAskOptionsToEmptyArrays(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := openMigratedTestStore(t, 30)
	if _, err := store.Pool.Exec(ctx, `
		insert into projects (key, name) values ('CORE', 'Core');
		insert into issues (key, project_key, number, title, created_by, rank)
			values ('CORE-1', 'CORE', 1, 'Null options', '{"kind":"session","id":"s"}', 'U');
		insert into asks (id, issue_key, author, question, options)
			values ('5a660655-04ad-4ce0-8a9b-93dd03c412b7', 'CORE-1', '{"kind":"session","id":"s"}', 'Ship?', 'null'::jsonb);
		insert into events (issue_key, seq, type, actor, payload, notify) values
			('CORE-1', 1, 'ask.opened', '{"kind":"session","id":"s"}',
			 '{"id":"5a660655-04ad-4ce0-8a9b-93dd03c412b7","question":"Ship?","options":null}', true),
			('CORE-1', 2, 'ask.edited', '{"kind":"session","id":"s"}',
			 '{"id":"5a660655-04ad-4ce0-8a9b-93dd03c412b7","question":"Ship it?","options":[],"previous":{"question":"Ship?","options":null}}', true);
	`); err != nil {
		t.Fatalf("seed null options: %v", err)
	}

	nameADefaultAssigneeOnEveryProject(t, store)
	if err := store.Migrate(ctx); err != nil {
		t.Fatalf("migrate through 0031: %v", err)
	}
	var rowOptions, openedOptions, previousOptions string
	if err := store.Pool.QueryRow(ctx, `
		select a.options::text,
		       (select payload->'options' from events where type = 'ask.opened')::text,
		       (select payload->'previous'->'options' from events where type = 'ask.edited')::text
		from asks a
	`).Scan(&rowOptions, &openedOptions, &previousOptions); err != nil {
		t.Fatalf("read migrated options: %v", err)
	}
	if rowOptions != "[]" || openedOptions != "[]" || previousOptions != "[]" {
		t.Fatalf("options after 0031: row=%s opened=%s previous=%s, want [] each", rowOptions, openedOptions, previousOptions)
	}
	_, err := store.Pool.Exec(ctx, `update asks set options = 'null'::jsonb where id = '5a660655-04ad-4ce0-8a9b-93dd03c412b7'`)
	if err == nil || !strings.Contains(err.Error(), "asks_options_array") {
		t.Fatalf("null options update error = %v, want asks_options_array violation", err)
	}
}

// Asks written as the removed `action` kind stored their Done / Can't options and their
// answers on the row like any question. 0035 relabels the rows and the ask.* event payloads
// that carried the old kind, and the check constraint refuses any new action row.
func TestMigrate0035FoldsActionAsksIntoQuestions(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := openMigratedTestStore(t, 34)
	if _, err := store.Pool.Exec(ctx, `
		insert into projects (key, name) values ('CORE', 'Core');
		insert into issues (key, project_key, number, title, created_by, rank)
			values ('CORE-1', 'CORE', 1, 'Deploy', '{"kind":"session","id":"s"}', 'U');
		insert into asks (id, issue_key, author, question, options, kind, state, answer)
			values ('5a660655-04ad-4ce0-8a9b-93dd03c412b7', 'CORE-1', '{"kind":"session","id":"s"}', 'Confirm the deploy.',
			        '[{"label":"Done"},{"label":"Can''t"}]'::jsonb, 'action', 'answered',
			        '{"user":"alice","selected":["Can''t"],"text":"No access.","at":"2026-09-01T00:00:00Z"}'::jsonb);
		insert into events (issue_key, seq, type, actor, payload, notify) values
			('CORE-1', 1, 'ask.opened', '{"kind":"session","id":"s"}',
			 '{"id":"5a660655-04ad-4ce0-8a9b-93dd03c412b7","kind":"action","question":"Confirm the deploy.","options":[{"label":"Done"},{"label":"Can''t"}]}', true),
			('CORE-1', 2, 'ask.answered', '{"kind":"user","id":"alice"}',
			 '{"id":"5a660655-04ad-4ce0-8a9b-93dd03c412b7","kind":"action","question":"Confirm the deploy.","answer":{"selected":["Can''t"],"text":"No access."}}', true),
			('CORE-1', 3, 'ask.follower_added', '{"kind":"session","id":"s"}',
			 '{"ask_id":"5a660655-04ad-4ce0-8a9b-93dd03c412b7","session_id":"s","by":{"kind":"session","id":"s"}}', false);
	`); err != nil {
		t.Fatalf("seed action ask: %v", err)
	}

	nameADefaultAssigneeOnEveryProject(t, store)
	if err := store.Migrate(ctx); err != nil {
		t.Fatalf("migrate through 0035: %v", err)
	}
	var kind, options, answer string
	var eventKinds []string
	if err := store.Pool.QueryRow(ctx, `
		select a.kind, a.options::text, a.answer::text,
		       (select array_agg(coalesce(payload->>'kind', '-') order by seq) from events where issue_key = 'CORE-1')
		from asks a
	`).Scan(&kind, &options, &answer, &eventKinds); err != nil {
		t.Fatalf("read migrated ask: %v", err)
	}
	if kind != "question" || options != `[{"label": "Done"}, {"label": "Can't"}]` {
		t.Fatalf("ask after 0035: kind=%s options=%s, want a question keeping its Done / Can't options", kind, options)
	}
	if !strings.Contains(answer, `"selected": ["Can't"]`) || !strings.Contains(answer, `"text": "No access."`) {
		t.Fatalf("answer after 0035 = %s, want the recorded Can't answer intact", answer)
	}
	if !reflect.DeepEqual(eventKinds, []string{"question", "question", "-"}) {
		t.Fatalf("event payload kinds after 0035 = %v, want the ask events relabelled and other payloads untouched", eventKinds)
	}
	_, err := store.Pool.Exec(ctx, `update asks set kind = 'action' where id = '5a660655-04ad-4ce0-8a9b-93dd03c412b7'`)
	if err == nil || !strings.Contains(err.Error(), "asks_kind_check") {
		t.Fatalf("action kind update error = %v, want asks_kind_check violation", err)
	}
}

// 0053 pairs an ask's kind with its approval; 0064 adds requested_version to that approval. An
// approval ask carries the fields model.AskApproval decodes and no other kind carries approval,
// not even JSON null. A hand-written row that breaks the pairing either way is refused at insert.
// The rows named in residual are shapes 0053 admits and ScanAsk still fails on. They are skipped,
// which go test reports only under -v, and dispatch://LEGION-429 deletes their entries when it
// adds the check that refuses them.
func TestMigrate0053RefusesAnApprovalOnAnyAskButAnApprovalAsk(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := openMigratedTestStore(t, latestVersion)
	if _, err := store.Pool.Exec(ctx, `
		insert into projects (key, name, default_assignee) values ('CORE', 'Core', 'alice@d.example');
		insert into issues (key, project_key, number, title, created_by, rank)
			values ('CORE-1', 'CORE', 1, 'Spec', '{"kind":"session","id":"s"}', 'U');
	`); err != nil {
		t.Fatalf("seed issue: %v", err)
	}
	const approval = `{"artifact_id":"7c1e8a52-3f4b-4d6e-9a0b-1c2d3e4f5a6b","name":"spec.md","version":1,"requested_version":1}`
	residual := map[string]bool{
		"an approval ask repeating version under another case as a fraction":     true,
		"an approval ask repeating name under another case as a number":          true,
		"an approval ask repeating version with a long s as a fraction":          true,
		"an approval ask carrying a value nested past the decoder's depth limit": true,
	}
	for _, row := range []struct {
		name     string
		kind     string
		approval *string
		refused  bool
	}{
		{"an approval ask naming no document", "approval", nil, true},
		// The JSON value null is what encoding a nil *model.AskApproval writes (encodeJSON, as the
		// approval-request route writes the column), and it names no document either: ScanAsk
		// reads it as an approval with no artifact, and answering the ask fails on it.
		{"an approval ask whose approval is the JSON null", "approval", new("null"), true},
		// What ScanAsk reads the JSON null as. It separates this check from one that asks only for
		// an object.
		{"an approval ask whose document id is empty, as the JSON null reads back", "approval", new(`{"artifact_id":"","name":"","version":0}`), true},
		// An id that is not a uuid fails the cast answering the ask makes on it (22P02), and one in
		// capitals is never found by docs.OpenApprovalAsk, which compares the id as text with the
		// lowercase text Postgres writes, so a new version would never move the ask.
		{"an approval ask whose document id is empty at a real version", "approval", new(`{"artifact_id":"","name":"spec.md","version":1}`), true},
		{"an approval ask whose document id is in capitals", "approval", new(`{"artifact_id":"7C1E8A52-3F4B-4D6E-9A0B-1C2D3E4F5A6B","name":"spec.md","version":1}`), true},
		// A character before or after the uuid, or a letter past f in it, also fails that cast, and
		// docs.OpenApprovalAsk never finds the ask. Each row is refused only while its anchor, or the
		// pattern's hex class, is as written.
		{"an approval ask whose document id has a digit after the uuid", "approval", new(`{"artifact_id":"7c1e8a52-3f4b-4d6e-9a0b-1c2d3e4f5a6b0","name":"spec.md","version":1}`), true},
		{"an approval ask whose document id has a digit before the uuid", "approval", new(`{"artifact_id":"07c1e8a52-3f4b-4d6e-9a0b-1c2d3e4f5a6b","name":"spec.md","version":1}`), true},
		{"an approval ask whose document id has a letter that is not hex", "approval", new(`{"artifact_id":"7c1e8a52-3f4b-4d6e-9a0b-1c2d3e4f5a6g","name":"spec.md","version":1}`), true},
		// A missing key reads as its zero value, which no writer writes. These are the rows a check
		// with its coalesce around one conjunct alone would store, since a CHECK that evaluates to
		// null passes.
		{"an approval ask naming no version", "approval", new(`{"artifact_id":"7c1e8a52-3f4b-4d6e-9a0b-1c2d3e4f5a6b","name":"spec.md"}`), true},
		{"an approval ask naming no document name", "approval", new(`{"artifact_id":"7c1e8a52-3f4b-4d6e-9a0b-1c2d3e4f5a6b","version":1}`), true},
		// ScanAsk decodes the approval into model.AskApproval, whose version is an int and whose name
		// is a string, so a number that is no int, or a name that is no string, fails every read of
		// the ask: the ask itself, its issue, the inbox, answering it, and each new version of its
		// document, which reads the one open approval ask on the document to move it.
		{"an approval ask whose version is not a whole number", "approval", new(`{"artifact_id":"7c1e8a52-3f4b-4d6e-9a0b-1c2d3e4f5a6b","name":"spec.md","version":1.5}`), true},
		{"an approval ask whose version is written with a fraction", "approval", new(`{"artifact_id":"7c1e8a52-3f4b-4d6e-9a0b-1c2d3e4f5a6b","name":"spec.md","version":1.0}`), true},
		{"an approval ask whose version is past what an int holds", "approval", new(`{"artifact_id":"7c1e8a52-3f4b-4d6e-9a0b-1c2d3e4f5a6b","name":"spec.md","version":9223372036854775808}`), true},
		{"an approval ask whose name is not a string", "approval", new(`{"artifact_id":"7c1e8a52-3f4b-4d6e-9a0b-1c2d3e4f5a6b","name":5,"version":1}`), true},
		// jsonb stores 1e30 as a 31-digit integer, which a check on the digits alone has to bound.
		{"an approval ask whose version is 1e30", "approval", new(`{"artifact_id":"7c1e8a52-3f4b-4d6e-9a0b-1c2d3e4f5a6b","name":"spec.md","version":1e30}`), true},
		// The first version past ten digits, which no integer version reaches; it is refused only
		// while the digit pattern's bound is ten.
		{"an approval ask whose version has eleven digits", "approval", new(`{"artifact_id":"7c1e8a52-3f4b-4d6e-9a0b-1c2d3e4f5a6b","name":"spec.md","version":10000000000}`), true},
		// The digit pattern matches the text of the string "1" too; only the number test refuses it,
		// and a string does not decode into the int.
		{"an approval ask whose version is a string", "approval", new(`{"artifact_id":"7c1e8a52-3f4b-4d6e-9a0b-1c2d3e4f5a6b","name":"spec.md","version":"1"}`), true},
		// Version 0 decodes, but no version has that number and the approval-request route never
		// writes it.
		{"an approval ask at version 0", "approval", new(`{"artifact_id":"7c1e8a52-3f4b-4d6e-9a0b-1c2d3e4f5a6b","name":"spec.md","version":0}`), true},
		// encoding/json matches an object's keys to model.AskApproval's fields without regard to
		// case, Unicode folding included, so a key the check does not name can still land on a
		// field and fail its decode; and it scans every value, so one nested past its depth limit
		// fails the decode whatever its key. Either fails every read of the ask as the rows above do.
		{"an approval ask repeating version under another case as a fraction", "approval", new(`{"artifact_id":"7c1e8a52-3f4b-4d6e-9a0b-1c2d3e4f5a6b","name":"spec.md","version":1,"Version":1.5}`), true},
		{"an approval ask repeating name under another case as a number", "approval", new(`{"artifact_id":"7c1e8a52-3f4b-4d6e-9a0b-1c2d3e4f5a6b","name":"spec.md","Name":5,"version":1}`), true},
		{"an approval ask repeating version with a long s as a fraction", "approval", new(`{"artifact_id":"7c1e8a52-3f4b-4d6e-9a0b-1c2d3e4f5a6b","name":"spec.md","version":1,"verſion":1.5}`), true},
		{"an approval ask carrying a value nested past the decoder's depth limit", "approval", new(`{"artifact_id":"7c1e8a52-3f4b-4d6e-9a0b-1c2d3e4f5a6b","name":"spec.md","version":1,"x":` + strings.Repeat("[", 10001) + strings.Repeat("]", 10001) + `}`), true},
		{"a question naming a document", "question", new(approval), true},
		// A check keyed on the approval being an object, (kind = 'approval') = (jsonb_typeof(approval)
		// = 'object'), would store this, and ScanAsk would then put an approval on the question.
		{"a question carrying the JSON null", "question", new("null"), true},
		{"an approval ask naming its document", "approval", new(approval), false},
		// The route writes every version a document has, and a check that admitted too few would
		// refuse its own insert. artifact_versions.number is an integer: 10 is the first version
		// with two digits, and 2147483647 the highest it holds.
		{"an approval ask at version 10", "approval", new(`{"artifact_id":"7c1e8a52-3f4b-4d6e-9a0b-1c2d3e4f5a6b","name":"spec.md","version":10,"requested_version":10}`), false},
		{"an approval ask at the highest version a document can have", "approval", new(`{"artifact_id":"7c1e8a52-3f4b-4d6e-9a0b-1c2d3e4f5a6b","name":"spec.md","version":2147483647,"requested_version":2147483647}`), false},
		{"a question naming none", "question", nil, false},
	} {
		t.Run(row.name, func(t *testing.T) {
			if residual[row.name] {
				t.Skip("0053 admits this shape and ScanAsk fails on it; dispatch://LEGION-429 refuses it and deletes this entry")
			}
			_, err := store.Pool.Exec(ctx, `
				insert into asks (issue_key, author, question, options, kind, approval)
				values ('CORE-1', '{"kind":"session","id":"s"}', 'Approve spec.md (version 1)?',
					'[{"label":"Approve"},{"label":"Request changes"}]', $1, $2::jsonb)
			`, row.kind, row.approval)
			if !row.refused {
				if err != nil {
					t.Fatalf("insert: %v", err)
				}
				return
			}
			var refusal *pgconn.PgError
			if !errors.As(err, &refusal) || refusal.Code != "23514" || refusal.ConstraintName != "asks_approval_kind_check" {
				t.Fatalf("insert error = %v, want SQLSTATE 23514 naming asks_approval_kind_check", err)
			}
		})
	}
}

// 0043 moves the callback replies that carried a bare reply_to into the ask thread they
// belong to and gives them the turn 0028 gave every other ask reply. 0044 re-runs the same
// statements, byte for byte, from a later release, for the rows a pre-0043 task wrote while
// 0043's image was still rolling out. One contract, so one table: each case migrates to the
// version before its own file, seeds the threads that file has to repair, and applies that
// file - which is what puts the migration under test into every failure message. Seeding
// after `migrateThrough` is what gives 0044's walk anything to do: once 0043 has run, every
// comment inside an ask thread already carries its ask_id, so the walk selects an empty set.
var askReplyBackfills = []struct {
	name    string
	through int
	file    string
}{
	{"0043", 42, "0043_comment_reply_ask_id.up.sql"},
	{"0044", 43, "0044_comment_reply_ask_id_redo.up.sql"},
}

// The rows both backfills are judged on. Every id is its own literal, so a uuid out of a
// failure message or a psql dump names exactly one row.
const (
	backfillAskID             = "11111111-1111-4111-8111-111111111111"
	backfillReopenedAskID     = "22222222-2222-4222-8222-222222222222"
	backfillResolvedAskID     = "44444444-4444-4444-8444-444444444444"
	backfillMentionID         = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
	backfillCallbackID        = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
	backfillGrandchildID      = "ffffffff-ffff-4fff-8fff-ffffffffffff"
	backfillWhileClosedID     = "cccccccc-cccc-4ccc-8ccc-cccccccccccc"
	backfillSettledID         = "55555555-5555-4555-8555-555555555555"
	backfillClosedMentionID   = "0a0a0a0a-0a0a-4a0a-8a0a-0a0a0a0a0a0a"
	backfillClosedReplyID     = "0b0b0b0b-0b0b-4b0b-8b0b-0b0b0b0b0b0b"
	backfillAnsweredAskID     = "66666666-6666-4666-8666-666666666666"
	backfillAnsweredMentionID = "0c0c0c0c-0c0c-4c0c-8c0c-0c0c0c0c0c0c"
	backfillAnsweredReplyID   = "0d0d0d0d-0d0d-4d0d-8d0d-0d0d0d0d0d0d"
	backfillDocArtifactID     = "77777777-7777-4777-8777-777777777777"
	backfillDocAskID          = "88888888-8888-4888-8888-888888888888"
	backfillDocMentionID      = "0e0e0e0e-0e0e-4e0e-8e0e-0e0e0e0e0e0e"
	backfillDocReplyID        = "0f0f0f0f-0f0f-4f0f-8f0f-0f0f0f0f0f0f"
	backfillPlainRootID       = "99999999-9999-4999-8999-999999999999"
	backfillPlainReplyID      = "01010101-0101-4101-8101-010101010101"
)

// seedAskThreads writes the ask threads a server that has not yet stopped writing bare
// reply_to leaves behind, plus the rows that pin what the backfill may not touch. Both of the
// statement's real mechanics are here: a reply two hops below the ask-bearing row, which only
// the recursion reaches, and a thread under a resolved ask, which moves but takes no turn.
// The other three states the walk has to get right are here too, because each is a mutation
// the rest of the seed cannot kill: an ask that is answered rather than open or resolved, an
// ask owned by a document rather than an issue, and a thread that reaches no ask at all.
func seedAskThreads(t *testing.T, store *Store) {
	t.Helper()
	ctx := context.Background()
	if _, err := store.Pool.Exec(ctx, `
		insert into projects (key, name) values ('CORE', 'Core');
		insert into issues (key, project_key, number, title, created_by, rank)
			values ('CORE-1', 'CORE', 1, 'Deploy', '{"kind":"user","id":"alice"}', 'U');
		insert into artifacts (id, project_key, slug, name, kind, is_primary, created_by)
			values ('`+backfillDocArtifactID+`', 'CORE', 'spec', 'spec.md', 'doc', false,
			 '{"kind":"user","id":"alice"}');
		insert into asks (id, issue_key, artifact_id, author, question, state, resolution, answer) values
			('`+backfillAskID+`', 'CORE-1', null, '{"kind":"session","id":"s1"}', 'Which approach?',
			 'open', null, null),
			('`+backfillReopenedAskID+`', 'CORE-1', null, '{"kind":"session","id":"s1"}', 'Ship it?',
			 'open', null, null),
			('`+backfillResolvedAskID+`', 'CORE-1', null, '{"kind":"session","id":"s1"}', 'Roll back?',
			 'resolved', '{"by":{"kind":"user","id":"alice"},"at":"2026-09-01T00:00:00Z"}'::jsonb, null),
			('`+backfillAnsweredAskID+`', 'CORE-1', null, '{"kind":"session","id":"s1"}', 'Which region?',
			 'answered', null, '{"user":"alice","selected":["eu"]}'::jsonb),
			('`+backfillDocAskID+`', null, '`+backfillDocArtifactID+`', '{"kind":"session","id":"s1"}',
			 'Reword this?', 'open', null, null);
		insert into comments (id, issue_key, author, body, ask_id, reply_to, turn) values
			('`+backfillMentionID+`', 'CORE-1', '{"kind":"user","id":"alice"}', 'Say more, @session:s1.',
			 '`+backfillAskID+`', null, 'agent'),
			('`+backfillCallbackID+`', 'CORE-1', '{"kind":"session","id":"s1"}', 'The second approach.',
			 null, '`+backfillMentionID+`', null),
			('`+backfillGrandchildID+`', 'CORE-1', '{"kind":"user","id":"alice"}', 'And the deadline?',
			 null, '`+backfillCallbackID+`', null),
			('`+backfillWhileClosedID+`', 'CORE-1', '{"kind":"user","id":"alice"}', 'Noted while it was resolved.',
			 '`+backfillReopenedAskID+`', null, null),
			('`+backfillSettledID+`', 'CORE-1', '{"kind":"session","id":"s1"}', 'Already in its thread.',
			 '`+backfillAskID+`', null, 'human'),
			('`+backfillClosedMentionID+`', 'CORE-1', '{"kind":"user","id":"alice"}', 'Anyone, @session:s1?',
			 '`+backfillResolvedAskID+`', null, null),
			('`+backfillClosedReplyID+`', 'CORE-1', '{"kind":"session","id":"s1"}', 'Rolled back already.',
			 null, '`+backfillClosedMentionID+`', null),
			('`+backfillAnsweredMentionID+`', 'CORE-1', '{"kind":"user","id":"alice"}', 'Which, @session:s1?',
			 '`+backfillAnsweredAskID+`', null, null),
			('`+backfillAnsweredReplyID+`', 'CORE-1', '{"kind":"session","id":"s1"}', 'Answered already.',
			 null, '`+backfillAnsweredMentionID+`', null),
			('`+backfillPlainRootID+`', 'CORE-1', '{"kind":"user","id":"alice"}', 'Unrelated thread.',
			 null, null, null),
			('`+backfillPlainReplyID+`', 'CORE-1', '{"kind":"session","id":"s1"}', 'Still unrelated.',
			 null, '`+backfillPlainRootID+`', null);
		insert into comments (id, artifact_id, author, body, ask_id, reply_to, turn) values
			('`+backfillDocMentionID+`', '`+backfillDocArtifactID+`', '{"kind":"user","id":"alice"}',
			 'Here, @session:s1?', '`+backfillDocAskID+`', null, null),
			('`+backfillDocReplyID+`', '`+backfillDocArtifactID+`', '{"kind":"session","id":"s1"}',
			 'Reworded.', null, '`+backfillDocMentionID+`', null);
	`); err != nil {
		t.Fatalf("seed ask threads: %v", err)
	}
}

// assertAskThreadsRepaired names the migration that ran, so a failure points at the file that
// was edited rather than at whichever migration the runner happened to start from.
func assertAskThreadsRepaired(t *testing.T, store *Store, migration string) {
	t.Helper()
	ctx := context.Background()
	for _, want := range []struct {
		name, id, askID string
		turn            *string
	}{
		{"callback reply", backfillCallbackID, backfillAskID, new("human")},
		// Two hops from the ask-bearing row, so only the recursion reaches it, and a human's
		// reply takes the other side of 0028's turn expression.
		{"reply under the callback reply", backfillGrandchildID, backfillAskID, new("agent")},
		// A thread under a resolved ask moves too - it belongs to that ask either way - but a
		// closed ask has no turn to hold.
		{"reply under the resolved ask", backfillClosedReplyID, backfillResolvedAskID, nil},
		// The row that pins the backfill's scope: already in its ask's thread, and the only
		// seeded comment whose recorded turn disagrees with what the turn expression computes.
		// A backfill reaching past the rows it moves would hand it one.
		{"reply posted while its ask was resolved", backfillWhileClosedID, backfillReopenedAskID, nil},
		// Already in its thread, so the backfill leaves the turn its own write recorded.
		{"reply that never needed moving", backfillSettledID, backfillAskID, new("human")},
		// An answered ask is neither open nor resolved: the thread moves, and the turn gate
		// still refuses it, because a turn is set on a reply to an open ask.
		{"reply under the answered ask", backfillAnsweredReplyID, backfillAnsweredAskID, nil},
		// An ask a document owns, so the walk is not implicitly scoped to issue comments.
		{"reply under the document ask", backfillDocReplyID, backfillDocAskID, new("human")},
	} {
		var gotAsk, gotReplyTo, gotTurn *string
		if err := store.Pool.QueryRow(ctx, `
			select ask_id::text, reply_to::text, turn from comments where id = $1
		`, want.id).Scan(&gotAsk, &gotReplyTo, &gotTurn); err != nil {
			t.Fatalf("read %s after %s: %v", want.name, migration, err)
		}
		if gotAsk == nil || *gotAsk != want.askID || gotReplyTo != nil {
			t.Fatalf(
				"%s after %s: ask_id=%s reply_to=%s, want %s and no reply_to",
				want.name, migration, nullableText(gotAsk), nullableText(gotReplyTo), want.askID,
			)
		}
		if !reflect.DeepEqual(gotTurn, want.turn) {
			t.Fatalf(
				"%s turn after %s = %s, want %s",
				want.name, migration, nullableText(gotTurn), nullableText(want.turn),
			)
		}
	}
	// A thread that reaches no ask keeps its reply_to: the backfill moves comments inside an
	// ask thread and touches nothing else in the table.
	var plainAsk, plainParent *string
	if err := store.Pool.QueryRow(ctx, `
		select ask_id::text, reply_to::text from comments where id = $1
	`, backfillPlainReplyID).Scan(&plainAsk, &plainParent); err != nil {
		t.Fatalf("read the reply outside every ask thread after %s: %v", migration, err)
	}
	if plainAsk != nil || plainParent == nil || *plainParent != backfillPlainRootID {
		t.Fatalf(
			"reply outside every ask thread after %s: ask_id=%s reply_to=%s, want none and %s",
			migration, nullableText(plainAsk), nullableText(plainParent), backfillPlainRootID,
		)
	}
}

// Each backfill moves the replies that carried a bare reply_to and only those, and running it
// a second time moves nothing: the walk selects only comments whose ask_id is null and whose
// ancestry reaches an ask, so the second pass selects an empty set and the turn update, which
// reads that same set, writes no row.
func TestAskReplyBackfillsMoveOnlyTheRepliesTheyOwn(t *testing.T) {
	t.Parallel()
	for _, backfill := range askReplyBackfills {
		t.Run(backfill.name, func(t *testing.T) {
			store := openMigratedTestStore(t, backfill.through)
			seedAskThreads(t, store)
			applyMigrationFile(t, store, backfill.file)
			assertAskThreadsRepaired(t, store, backfill.name)

			before := askThreadShape(t, store)
			applyMigrationFile(t, store, backfill.file)
			if after := askThreadShape(t, store); !reflect.DeepEqual(before, after) {
				t.Fatalf("second run of %s moved rows: before=%v after=%v", backfill.name, before, after)
			}
		})
	}
}

// nullableText renders a nullable comment column for a failure message, since a *string
// prints as an address.
func nullableText(value *string) string {
	if value == nil {
		return "none"
	}
	return strconv.Quote(*value)
}

// commentThreadRow is a comment's place in its thread, rendered for comparison and for a
// failure message.
type commentThreadRow struct{ askID, replyTo, turn string }

// askThreadShape is every comment's place in its thread, for comparing a table before and
// after a migration that must move nothing.
func askThreadShape(t *testing.T, store *Store) map[string]commentThreadRow {
	t.Helper()
	rows, err := store.Pool.Query(context.Background(), `
		select id::text, ask_id::text, reply_to::text, turn from comments
	`)
	if err != nil {
		t.Fatalf("read comment thread shape: %v", err)
	}
	defer rows.Close()
	shape := map[string]commentThreadRow{}
	for rows.Next() {
		var id string
		var askID, replyTo, turn *string
		if err := rows.Scan(&id, &askID, &replyTo, &turn); err != nil {
			t.Fatalf("scan comment thread shape: %v", err)
		}
		shape[id] = commentThreadRow{nullableText(askID), nullableText(replyTo), nullableText(turn)}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read comment thread shape: %v", err)
	}
	return shape
}

// applyMigrationFile runs one migration's statements the way the runner does: one transaction,
// so an `on commit drop` temporary table lives exactly that long. The transaction runs on
// testwait.Context, so its one end is the shared give-up (the test binary's deadline less
// testwait's margin): a statement that never ends fails the test there, naming the migration,
// and one that is merely slow on a loaded server passes.
func applyMigrationFile(t *testing.T, store *Store, name string) {
	t.Helper()
	statements, err := migrationFiles.ReadFile("migrations/" + name)
	if err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	ctx := testwait.Context(t)
	tx, err := store.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin %s: %v", name, err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, string(statements)); err != nil {
		t.Fatalf("apply %s: %v", name, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit %s: %v", name, err)
	}
}

// comments.reply_to carries no acyclicity constraint, so a comment can point at itself. The
// walk down the thread has to treat that as a visited row rather than spin: it runs inside the
// transaction holding the migration advisory lock, so a spin means no Dispatch process boots.
// The cyclic row seeds the walk (it carries the ask) and an ordinary reply hangs below it, so
// the walk both loops and has real work to do. A walk that spins never returns, and the
// migration's transaction then ends at the shared give-up (applyMigrationFile runs it on
// testwait.Context), which fails the row with "apply <file>: ..." and the context's deadline; a
// walk that ends, however slowly, passes on to the reads below.
func TestAskReplyBackfillsTerminateOnACyclicReplyChain(t *testing.T) {
	t.Parallel()
	for _, backfill := range askReplyBackfills {
		t.Run(backfill.name, func(t *testing.T) {
			ctx := context.Background()
			store := openMigratedTestStore(t, backfill.through)
			const (
				askID    = "33333333-3333-4333-8333-333333333333"
				cyclicID = "dddddddd-dddd-4ddd-8ddd-dddddddddddd"
				replyID  = "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee"
			)
			if _, err := store.Pool.Exec(ctx, `
				insert into projects (key, name) values ('CORE', 'Core');
				insert into issues (key, project_key, number, title, created_by, rank)
					values ('CORE-1', 'CORE', 1, 'Deploy', '{"kind":"user","id":"alice"}', 'U');
				insert into asks (id, issue_key, author, question, state)
					values ('`+askID+`', 'CORE-1', '{"kind":"session","id":"s1"}', 'Which approach?', 'open');
				insert into comments (id, issue_key, author, body, ask_id, reply_to) values
					('`+cyclicID+`', 'CORE-1', '{"kind":"user","id":"alice"}', 'Say more, @session:s1.',
					 '`+askID+`', '`+cyclicID+`'),
					('`+replyID+`', 'CORE-1', '{"kind":"session","id":"s1"}', 'The second approach.',
					 null, '`+cyclicID+`');
			`); err != nil {
				t.Fatalf("seed a cyclic ask thread: %v", err)
			}
			applyMigrationFile(t, store, backfill.file)
			var movedAsk, movedReplyTo, movedTurn *string
			if err := store.Pool.QueryRow(ctx, `
				select ask_id::text, reply_to::text, turn from comments where id = $1
			`, replyID).Scan(&movedAsk, &movedReplyTo, &movedTurn); err != nil {
				t.Fatalf("read the reply below the cycle: %v", err)
			}
			if movedAsk == nil || *movedAsk != askID || movedReplyTo != nil || movedTurn == nil || *movedTurn != "human" {
				t.Fatalf(
					"reply below the cycle after %s: ask_id=%s reply_to=%s turn=%s, want the ask, no reply_to and human",
					backfill.name, nullableText(movedAsk), nullableText(movedReplyTo), nullableText(movedTurn),
				)
			}
		})
	}
}

// legionCurrentVersion is 20261117022936_legion_current, which creates legion_current, the newest
// row of each field legion_observations holds, fills it from the rows already stored and gives
// legion_observations the trigger that keeps it.
const legionCurrentVersion = 20261117022936

// TestMigrateLegionCurrentHoldsTheNewestRowOfEachFieldAlreadyStoredAndKeepsIt: a database that
// held observations before 20261117022936 reads the same newest rows from legion_current as from
// the history, its `null` rows included, whatever order the rows were inserted in; and every insert
// after it moves a field's row only where the row it inserts is newer than the one held.
func TestMigrateLegionCurrentHoldsTheNewestRowOfEachFieldAlreadyStoredAndKeepsIt(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := openMigratedTestStore(t, legionCurrentVersion-1)
	hour := func(hours int) time.Time { return time.Date(2026, 11, 16, hours, 0, 0, 0, time.UTC) }
	observe := func(issue, field, value string, at time.Time) {
		t.Helper()
		if _, err := store.Pool.Exec(ctx, `
			insert into legion_observations (project, issue_key, field, value, observed_at)
			values ('INFRA', $1, $2, $3::jsonb, $4)
		`, issue, field, value, at); err != nil {
			t.Fatalf("record %s's %s at %s: %v", issue, field, at, err)
		}
	}
	if _, err := store.Pool.Exec(ctx, `insert into projects (key, name, default_assignee) values ('INFRA', 'Infra', 'alice@d.example')`); err != nil {
		t.Fatalf("seed the project: %v", err)
	}
	// Each field's newest row is inserted before an older one, so the fill must order by when a row
	// was observed and not by when it was stored.
	observe("INFRA-1", "phase", `"implementing"`, hour(2))
	observe("INFRA-1", "phase", `"planning"`, hour(1))
	observe("INFRA-1", "claim.planner", `null`, hour(2))
	observe("INFRA-1", "claim.planner", `"working"`, hour(1))
	observe("INFRA-2", "phase", `null`, hour(3))
	observe("INFRA-2", "phase", `"testing"`, hour(1))

	if err := store.Migrate(ctx); err != nil {
		t.Fatalf("migrate through legion_current: %v", err)
	}
	current := func() []string {
		t.Helper()
		rows, err := store.Pool.Query(ctx, `
			select issue_key || '/' || field || '=' || value::text || '@' || extract(hour from observed_at at time zone 'UTC')
			from legion_current where project = 'INFRA' order by issue_key, field
		`)
		if err != nil {
			t.Fatalf("read legion_current: %v", err)
		}
		listed, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			t.Fatalf("read legion_current: %v", err)
		}
		return listed
	}
	filled := []string{`INFRA-1/claim.planner=null@2`, `INFRA-1/phase="implementing"@2`, `INFRA-2/phase=null@3`}
	if got := current(); !slices.Equal(got, filled) {
		t.Fatalf("legion_current after the migration = %v, want the newest row of each field the history holds, %v", got, filled)
	}

	// A newer row moves its field's row, and an older one leaves it, in the statement that wrote it.
	observe("INFRA-1", "phase", `"reviewing"`, hour(4))
	observe("INFRA-2", "phase", `"admitted"`, hour(0))
	kept := []string{`INFRA-1/claim.planner=null@2`, `INFRA-1/phase="reviewing"@4`, `INFRA-2/phase=null@3`}
	if got := current(); !slices.Equal(got, kept) {
		t.Fatalf("legion_current after two more rows = %v, want %v", got, kept)
	}
}
