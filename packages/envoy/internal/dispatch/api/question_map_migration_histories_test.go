package api

import (
	"context"
	"io/fs"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/pgmigrate"
)

const (
	qmRevisionVersion       = 20261203165018
	qmRevisionUpFile        = "20261203165018_question_map_revisions.up.sql"
	qmRevisionFirstChecksum = "e1b5d4fa6545e51a61eb16565cb75c40406b4df84f4c60482e45333452618c63"
)

// Both database histories keep the question-map answers and their conditional reads. The head's
// boot applies the pending text without changing a trigger on messages, or accepts the first
// text's recorded identity without replacing its triggers or its search queue function body.
// The manual rollback removes the revisions and restores that body's original bytes in either
// history.
func TestQuestionMapsKeepTheirAnswersAcrossBothMigrationHistories(t *testing.T) {
	t.Parallel()
	for _, history := range []struct {
		name      string
		open      func(testing.TB) *store.Store
		firstText bool
	}{
		{"where the migration is pending", storetest.OpenAtQuestionMapRevisionsPending, false},
		{"where the database ran the first text", storetest.OpenAtQuestionMapRevisionsFirstText, true},
	} {
		t.Run(history.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			database := history.open(t)
			triggersBefore, bodyBefore := qmMessagesSchema(t, database)
			if strings.Contains(bodyBefore, "question_owner_bump") {
				t.Fatal("before boot messages_search_items_queue calls question_owner_bump, want the original search queue body")
			}
			if _, ok := triggersBefore["messages_search_items_queue"]; !ok {
				t.Fatal("before boot messages has no enabled messages_search_items_queue trigger")
			}

			if history.firstText {
				before := qmRecordedMigrations(t, database)
				err := database.MigrateSet(ctx, qmMigrationsWithoutReplaces(t))
				if err == nil || !strings.Contains(err.Error(), strconv.Itoa(qmRevisionVersion)) {
					t.Fatalf("boot without the replaces line: %v, want a refusal naming %d", err, qmRevisionVersion)
				}
				if after := qmRecordedMigrations(t, database); !slices.Equal(after, before) {
					t.Fatalf("refused boot changed schema_migrations: got %+v, want %+v", after, before)
				}
			}

			if err := database.Migrate(ctx); err != nil {
				t.Fatalf("migrate as the next release's boot does: %v", err)
			}
			qmRequireMigrationIdentities(t, database, history.firstText)
			qmRequireOtherRevisionTriggers(t, database)
			triggersAfter, bodyAfter := qmMessagesSchema(t, database)
			if !maps.Equal(triggersAfter, triggersBefore) {
				t.Errorf("boot changed enabled messages triggers: got %v, want %v", triggersAfter, triggersBefore)
			}
			for _, name := range []string{"messages_question_revisions_changed", "messages_question_revisions_deleted"} {
				if _, exists := triggersAfter[name]; exists != history.firstText {
					t.Errorf("messages trigger %s exists=%t, want %t", name, exists, history.firstText)
				}
			}
			var messagesFunction bool
			if err := database.Pool.QueryRow(ctx, `select to_regprocedure('messages_question_revisions()') is not null`).Scan(&messagesFunction); err != nil {
				t.Fatalf("read messages_question_revisions: %v", err)
			}
			if messagesFunction != history.firstText {
				t.Errorf("messages_question_revisions exists=%t, want %t", messagesFunction, history.firstText)
			}
			if history.firstText {
				if bodyAfter != bodyBefore {
					t.Error("boot replaced the first-text database's messages_search_items_queue body")
				}
			} else if !strings.Contains(bodyAfter, "question_owner_bump") {
				t.Error("pending migration left messages_search_items_queue with no question_owner_bump call")
			}

			qmRequireHistoryAnswers(t, database)

			down, err := fs.ReadFile(store.Migrations(), "migrations/20261203165018_question_map_revisions.down.sql")
			if err != nil {
				t.Fatalf("read the manual rollback: %v", err)
			}
			if err := pgx.BeginFunc(ctx, database.Pool, func(tx pgx.Tx) error {
				_, err := tx.Exec(ctx, string(down))
				return err
			}); err != nil {
				t.Fatalf("run the manual rollback in one transaction: %v", err)
			}
			for _, table := range []string{"question_document_revisions", "question_owner_revisions", "question_project_revisions", "question_version_revisions"} {
				var exists bool
				if err := database.Pool.QueryRow(ctx, `select to_regclass($1) is not null`, table).Scan(&exists); err != nil {
					t.Fatalf("read rolled-back table %s: %v", table, err)
				}
				if exists {
					t.Errorf("rollback kept table %s", table)
				}
			}
			var functions, triggers []string
			if err := database.Pool.QueryRow(ctx, `
				select coalesce(array_agg(proname::text order by proname), array[]::text[])
				from pg_proc where pronamespace = current_schema()::regnamespace and proname = any($1)
			`, qmRevisionFunctions).Scan(&functions); err != nil {
				t.Fatalf("read rolled-back functions: %v", err)
			}
			if len(functions) != 0 {
				t.Errorf("rollback kept revision functions %v", functions)
			}
			if err := database.Pool.QueryRow(ctx, `
				select coalesce(array_agg(t.tgname::text order by t.tgname), array[]::text[])
				from pg_trigger t join pg_proc p on p.oid = t.tgfoid
				where p.pronamespace = current_schema()::regnamespace and p.proname = any($1)
			`, qmRevisionFunctions).Scan(&triggers); err != nil {
				t.Fatalf("read rolled-back triggers: %v", err)
			}
			if len(triggers) != 0 {
				t.Errorf("rollback kept triggers calling revision functions %v", triggers)
			}
			if _, restored := qmMessagesSchema(t, database); restored != bodyBefore {
				t.Errorf("rollback messages_search_items_queue body=%q, want original %q", restored, bodyBefore)
			}
		})
	}
}

// qmMessagesSchema is each enabled user trigger of messages as deparsed by Postgres, and the
// search queue function's stored body, including whitespace.
func qmMessagesSchema(t *testing.T, database *store.Store) (map[string]string, string) {
	t.Helper()
	ctx := context.Background()
	var triggers map[string]string
	if err := database.Pool.QueryRow(ctx, `
		select coalesce(jsonb_object_agg(tgname, pg_get_triggerdef(oid)), '{}'::jsonb)
		from pg_trigger where tgrelid = 'messages'::regclass and not tgisinternal and tgenabled <> 'D'
	`).Scan(&triggers); err != nil {
		t.Fatalf("read messages triggers: %v", err)
	}
	var body string
	if err := database.Pool.QueryRow(ctx, `select prosrc from pg_proc where oid = 'messages_search_items_queue()'::regprocedure`).Scan(&body); err != nil {
		t.Fatalf("read messages_search_items_queue body: %v", err)
	}
	return triggers, body
}

// qmMigrationsWithoutReplaces keeps every embedded byte except the question revision up file's
// first line, so the runner has no declaration accepting the first text's recorded checksum.
func qmMigrationsWithoutReplaces(t *testing.T) fs.FS {
	t.Helper()
	embedded := store.Migrations()
	entries, err := fs.ReadDir(embedded, "migrations")
	if err != nil {
		t.Fatal(err)
	}
	set := fstest.MapFS{}
	for _, entry := range entries {
		path := "migrations/" + entry.Name()
		data, err := fs.ReadFile(embedded, path)
		if err != nil {
			t.Fatal(err)
		}
		if entry.Name() == qmRevisionUpFile {
			line, rest, found := strings.Cut(string(data), "\n")
			if !found || !strings.HasPrefix(line, "-- replaces: ") {
				t.Fatalf("%s has no replaces first line: %q", path, line)
			}
			data = []byte(rest)
		}
		set[path] = &fstest.MapFile{Data: data}
	}
	return set
}

func qmRecordedMigrations(t *testing.T, database *store.Store) []pgmigrate.Recorded {
	t.Helper()
	recorded, err := pgmigrate.ReadRecorded(context.Background(), database.Pool, "schema_migrations")
	if err != nil {
		t.Fatal(err)
	}
	return recorded
}

func qmRequireMigrationIdentities(t *testing.T, database *store.Store, firstText bool) {
	t.Helper()
	recorded := map[int]pgmigrate.Recorded{}
	for _, row := range qmRecordedMigrations(t, database) {
		recorded[row.Version] = row
	}
	migrations, err := pgmigrate.LoadBuilt(store.Migrations(), "migrations")
	if err != nil {
		t.Fatal(err)
	}
	applied := ""
	for _, migration := range migrations {
		if _, ok := recorded[migration.Version]; !ok {
			t.Errorf("boot left embedded migration %s unrecorded", migration.Name)
		}
		if migration.Version == qmRevisionVersion {
			applied = migration.Checksum
		}
	}
	if applied == "" {
		t.Fatalf("no embedded migration of version %d", qmRevisionVersion)
	}
	if firstText {
		applied = qmRevisionFirstChecksum
	}
	want := pgmigrate.Recorded{
		Version:  qmRevisionVersion,
		Identity: pgmigrate.Identity{Name: qmRevisionUpFile, Checksum: qmRevisionFirstChecksum},
		Applied:  applied,
	}
	if got := recorded[qmRevisionVersion]; got != want {
		t.Errorf("question revision migration identity=%+v, want %+v", got, want)
	}
}

// qmRevisionFunctions are the four bumps and ten trigger functions the first text created.
var qmRevisionFunctions = []string{
	"question_document_bump", "question_owner_bump", "question_project_bump", "question_version_bump",
	"artifact_versions_question_revisions", "artifacts_question_revisions", "asks_question_revisions",
	"comments_question_revisions", "document_blocks_question_revisions", "graph_nodes_question_revisions",
	"graph_tuples_question_revisions", "messages_question_revisions", "project_access_question_revisions",
	"projects_question_revisions",
}

func qmRequireOtherRevisionTriggers(t *testing.T, database *store.Store) {
	t.Helper()
	want := map[string]string{
		"artifact_versions_question_revisions_written": "artifact_versions",
		"artifact_versions_question_revisions_changed": "artifact_versions",
		"artifacts_question_revisions_inserted":        "artifacts",
		"artifacts_question_revisions_changed":         "artifacts",
		"artifacts_question_revisions_deleted":         "artifacts",
		"asks_question_revisions_written":              "asks",
		"asks_question_revisions_changed":              "asks",
		"comments_question_revisions_changed":          "comments",
		"comments_question_revisions_deleted":          "comments",
		"document_blocks_question_revisions_inserted":  "document_blocks",
		"document_blocks_question_revisions_changed":   "document_blocks",
		"document_blocks_question_revisions_deleted":   "document_blocks",
		"graph_nodes_question_revisions_inserted":      "graph_nodes",
		"graph_nodes_question_revisions_changed":       "graph_nodes",
		"graph_nodes_question_revisions_deleted":       "graph_nodes",
		"graph_tuples_question_revisions_inserted":     "graph_tuples",
		"graph_tuples_question_revisions_changed":      "graph_tuples",
		"graph_tuples_question_revisions_deleted":      "graph_tuples",
		"project_access_question_revisions_written":    "project_access",
		"project_access_question_revisions_changed":    "project_access",
		"projects_question_revisions_changed":          "projects",
	}
	var got map[string]string
	if err := database.Pool.QueryRow(context.Background(), `
		select coalesce(jsonb_object_agg(t.tgname, c.relname), '{}'::jsonb)
		from pg_trigger t join pg_class c on c.oid = t.tgrelid join pg_proc p on p.oid = t.tgfoid
		where c.relnamespace = current_schema()::regnamespace and c.relname <> 'messages'
		  and not t.tgisinternal and t.tgenabled <> 'D' and p.proname = any($1)
	`, qmRevisionFunctions).Scan(&got); err != nil {
		t.Fatalf("read the other nine tables' revision triggers: %v", err)
	}
	if !maps.Equal(got, want) {
		t.Errorf("revision triggers on the other nine tables=%v, want %v", got, want)
	}
}

func qmRequireHistoryAnswers(t *testing.T, database *store.Store) {
	t.Helper()
	srv := newConditionalQuestionMapServer(t, testServerOptions{store: database})
	issueA := qmCreateIssue(t, srv.handler, database, "QMH1", "Message starts here", "# Spec A")
	issueB := qmCreateIssue(t, srv.handler, database, "QMH1", "Message moves here", "# Spec B")
	message := uuid.NewString()
	seedExec(t, database, "kind message on A", `insert into messages (id, issue_key, author, body) values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'Which issue?')`, message, issueA.Key)
	document := qmNewDocument(t, srv.handler, database, issueA.Key, "history-questions")
	qmInsertVersion(t, database, document, "# Questions\n\n"+questionBlockText("before", "Before the upgrade?"))
	seedExec(t, database, "question of the first document version", `
		insert into asks (id, issue_key, author, question, block_artifact_id, block_id)
		values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'Before the upgrade?', $3::uuid, 'before')
	`, uuid.NewString(), issueA.Key, document)
	messageTag, messageAnswer := requireFreshTag(t, srv, "alice", "message", message, "kind message before move")
	if messageAnswer.Document != issueA.PrimaryArtifactID {
		t.Fatalf("kind message on A document=%q, want %q", messageAnswer.Document, issueA.PrimaryArtifactID)
	}
	require304(t, srv, "alice", "message", message, messageTag, "kind message unchanged")
	documentTag, documentAnswer := requireFreshTag(t, srv, "alice", "artifact", document, "document before new version")
	if documentAnswer.Document != document || len(documentAnswer.Questions) != 1 || documentAnswer.Questions[0].BlockID != "before" {
		t.Fatalf("document before new version map=%+v, want its before question", documentAnswer)
	}
	require304(t, srv, "alice", "artifact", document, documentTag, "document unchanged")

	seedExec(t, database, "move kind message A->B", `update messages set issue_key = $1 where id = $2::uuid`, issueB.Key, message)
	messageTag = requireInvalidatedMatchesNoTag(t, srv, "alice", "message", message, messageTag, "kind message moved A->B")
	_, moved := requireFreshTag(t, srv, "alice", "message", message, "kind message on B")
	if moved.Document != issueB.PrimaryArtifactID {
		t.Fatalf("kind message on B document=%q, want %q", moved.Document, issueB.PrimaryArtifactID)
	}
	seedExec(t, database, "delete kind message", `delete from messages where id = $1::uuid`, message)
	if tag := requireInvalidatedMatchesNoTag(t, srv, "alice", "message", message, messageTag, "kind message deleted"); tag != "" {
		t.Errorf("kind message deleted ETag=%q, want none", tag)
	}
	deleted, _ := srv.poll(t, "alice", "message", message)
	if deleted.Code != http.StatusNotFound || deleted.Header().Get("ETag") != "" {
		t.Fatalf("kind message deleted status=%d ETag=%q body=%s, want 404 with no ETag", deleted.Code, deleted.Header().Get("ETag"), deleted.Body.String())
	}

	qmInsertVersion(t, database, document, "# Questions\n\n"+questionBlockText("after", "After the upgrade?"))
	seedExec(t, database, "question of the new document version", `
		insert into asks (id, issue_key, author, question, block_artifact_id, block_id)
		values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'After the upgrade?', $3::uuid, 'after')
	`, uuid.NewString(), issueA.Key, document)
	requireInvalidatedMatchesNoTag(t, srv, "alice", "artifact", document, documentTag, "document new version")
	_, changed := requireFreshTag(t, srv, "alice", "artifact", document, "document after new version")
	if changed.Document != document || len(changed.Questions) != 1 || changed.Questions[0].BlockID != "after" {
		t.Fatalf("document after new version map=%+v, want its after question", changed)
	}
}
