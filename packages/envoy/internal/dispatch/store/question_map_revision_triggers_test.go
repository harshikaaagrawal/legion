package store

import (
	"context"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"slices"
	"strings"
	"testing"
	"testing/fstest"

	pg_query "github.com/pganalyze/pg_query_go/v6"
	pgquery "github.com/wasilibs/go-pgquery"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/sjawhar/envoy/internal/pgmigrate"
)

// questionMapRevisionsVersion is the migration that keeps the question map's revisions: its
// tables, its bumps and the functions its triggers run, and no trigger.
const questionMapRevisionsVersion = 20261203165018

// questionMapTriggerTables are the nine tables whose triggers move the question map's revisions,
// in alphabetical order. The triggers of each are a migration of their own, the nine right above
// questionMapRevisionsVersion in that order (questionMapTriggerVersion).
var questionMapTriggerTables = []string{
	"artifact_versions", "artifacts", "asks", "comments", "document_blocks",
	"graph_nodes", "graph_tuples", "project_access", "projects",
}

// questionMapTriggerVersion is the version of the migration that creates the triggers of
// questionMapTriggerTables[i].
func questionMapTriggerVersion(i int) int {
	return questionMapRevisionsVersion + 1 + i
}

// questionMapRevisionsFirstTextFile is e46dcf5c's text of questionMapRevisionsVersion, which
// created the twenty-one triggers of the nine tables, and two on messages, in its one transaction.
// storetest embeds the same file (OpenAtQuestionMapRevisionsFirstText); this package cannot import
// storetest, which imports it, so it reads the file from the package directory a test runs in.
const questionMapRevisionsFirstTextFile = "storetest/testdata/20261203165018_question_map_revisions.e46dcf5c.up.sql"

// upFileOf is the name of set's forward migration of version, ok false where set holds none or
// more than one.
func upFileOf(set fs.FS, version int) (string, bool) {
	names, err := fs.Glob(set, fmt.Sprintf("migrations/%d_*.up.sql", version))
	if err != nil || len(names) != 1 {
		return "", false
	}
	return strings.TrimPrefix(names[0], "migrations/"), true
}

// questionMapUpFile is the name of the embedded forward migration of version.
func questionMapUpFile(t *testing.T, version int) string {
	t.Helper()
	name, ok := upFileOf(migrationFiles, version)
	if !ok {
		t.Fatalf("the embedded migrations hold no single forward migration of version %d", version)
	}
	return name
}

// questionMapTrigger is one trigger a migration text creates: its table, and its definition as
// Postgres's own parser reads it, deparsed without `or replace`, so that a create and a replace of
// one trigger read alike, and two texts that differ only in white space, case or comments too.
type questionMapTrigger struct {
	table, definition string
}

// parsedStatements is sql's statements as Postgres's own parser (libpg_query, through go-pgquery,
// which the census reads migrations with) reads them.
func parsedStatements(sql string) ([]*pg_query.RawStmt, error) {
	tree, err := pgquery.Parse(sql)
	if err != nil {
		return nil, err
	}
	return tree.GetStmts(), nil
}

// triggerDefinition is s deparsed without `or replace`.
func triggerDefinition(s *pg_query.CreateTrigStmt) (string, error) {
	plain := proto.Clone(s).(*pg_query.CreateTrigStmt)
	plain.Replace = false
	return pgquery.Deparse(&pg_query.ParseResult{Stmts: []*pg_query.RawStmt{
		{Stmt: &pg_query.Node{Node: &pg_query.Node_CreateTrigStmt{CreateTrigStmt: plain}}},
	}})
}

// questionMapTriggersOfFirstText is each trigger first, e46dcf5c's text of
// questionMapRevisionsVersion, creates on one of questionMapTriggerTables, by name: its two
// triggers on messages are left out, since no text of this tree may create them.
func questionMapTriggersOfFirstText(first string) (map[string]questionMapTrigger, error) {
	statements, err := parsedStatements(first)
	if err != nil {
		return nil, fmt.Errorf("parse e46dcf5c's text: %w", err)
	}
	triggers := map[string]questionMapTrigger{}
	for _, statement := range statements {
		created := statement.GetStmt().GetCreateTrigStmt()
		if created == nil || !slices.Contains(questionMapTriggerTables, created.GetRelation().GetRelname()) {
			continue
		}
		definition, err := triggerDefinition(created)
		if err != nil {
			return nil, fmt.Errorf("deparse e46dcf5c's trigger %s: %w", created.GetTrigname(), err)
		}
		triggers[created.GetTrigname()] = questionMapTrigger{table: created.GetRelation().GetRelname(), definition: definition}
	}
	return triggers, nil
}

// triggerChange says how node creates, replaces, drops, renames, enables, disables or ties to an
// extension a trigger, "" where it does none of those.
func triggerChange(node *pg_query.Node) string {
	switch {
	case node.GetCreateTrigStmt() != nil:
		created := node.GetCreateTrigStmt()
		return fmt.Sprintf("creates or replaces the trigger %s on %s", created.GetTrigname(), created.GetRelation().GetRelname())
	case node.GetDropStmt().GetRemoveType() == pg_query.ObjectType_OBJECT_TRIGGER:
		return "drops a trigger"
	case node.GetRenameStmt().GetRenameType() == pg_query.ObjectType_OBJECT_TRIGGER:
		renamed := node.GetRenameStmt()
		return fmt.Sprintf("renames the trigger %s on %s", renamed.GetSubname(), renamed.GetRelation().GetRelname())
	case node.GetAlterObjectDependsStmt().GetObjectType() == pg_query.ObjectType_OBJECT_TRIGGER:
		return "ties a trigger to an extension"
	}
	for _, command := range node.GetAlterTableStmt().GetCmds() {
		switch command.GetAlterTableCmd().GetSubtype() {
		case pg_query.AlterTableType_AT_EnableTrig, pg_query.AlterTableType_AT_EnableAlwaysTrig,
			pg_query.AlterTableType_AT_EnableReplicaTrig, pg_query.AlterTableType_AT_DisableTrig,
			pg_query.AlterTableType_AT_EnableTrigAll, pg_query.AlterTableType_AT_DisableTrigAll,
			pg_query.AlterTableType_AT_EnableTrigUser, pg_query.AlterTableType_AT_DisableTrigUser:
			return fmt.Sprintf("enables or disables a trigger of %s", node.GetAlterTableStmt().GetRelation().GetRelname())
		}
	}
	return ""
}

// addRelations adds to into the name of every relation a RangeVar anywhere in m names.
func addRelations(m protoreflect.Message, into map[string]bool) {
	if relation, ok := m.Interface().(*pg_query.RangeVar); ok {
		into[relation.GetRelname()] = true
	}
	m.Range(func(field protoreflect.FieldDescriptor, value protoreflect.Value) bool {
		switch {
		case field.IsList() && field.Message() != nil:
			for i := range value.List().Len() {
				addRelations(value.List().Get(i).Message(), into)
			}
		case field.Message() != nil && !field.IsMap():
			addRelations(value.Message(), into)
		}
		return true
	})
}

// amongTheNine is the names of questionMapTriggerTables that names holds, in that order.
func amongTheNine(names []string) []string {
	var among []string
	for _, table := range questionMapTriggerTables {
		if slices.Contains(names, table) {
			among = append(among, table)
		}
	}
	return among
}

// questionMapTriggerSplitProblems names each way set, a migration set laid out as the embedded one
// (its files under migrations/), breaks the split of the question map's triggers, against first,
// e46dcf5c's text of questionMapRevisionsVersion; none where it keeps it:
//
//   - questionMapRevisionsVersion's forward migration creates, replaces, drops, renames, enables,
//     disables or ties to an extension no trigger;
//   - the forward migration of questionMapTriggerVersion(i) names questionMapTriggerTables[i] and
//     no other of the nine, in its parse tree and in pgmigrate.TouchedTables, the census's reading
//     of the tables it locks;
//   - those nine migrations together create, each with `or replace`, exactly the triggers first
//     creates on the nine tables, each once, on the same table and with the same definition.
func questionMapTriggerSplitProblems(set fs.FS, first string) []string {
	var problems []string
	// read is the name, text and statements of the set's forward migration of version, which must
	// hold holds; ok false, with the problem added, where the set holds none or it cannot be read.
	read := func(version int, holds string) (string, string, []*pg_query.RawStmt, bool) {
		name, ok := upFileOf(set, version)
		if !ok {
			problems = append(problems, fmt.Sprintf("the set holds no single forward migration of version %d, which must hold %s", version, holds))
			return "", "", nil, false
		}
		text, err := fs.ReadFile(set, "migrations/"+name)
		if err != nil {
			problems = append(problems, fmt.Sprintf("read %s: %v", name, err))
			return "", "", nil, false
		}
		statements, err := parsedStatements(string(text))
		if err != nil {
			problems = append(problems, fmt.Sprintf("parse %s: %v", name, err))
			return "", "", nil, false
		}
		return name, string(text), statements, true
	}

	if name, _, statements, ok := read(questionMapRevisionsVersion, "the question map's revision tables and functions"); ok {
		for _, statement := range statements {
			if change := triggerChange(statement.GetStmt()); change != "" {
				problems = append(problems, fmt.Sprintf("%s %s, and it must leave every trigger to the migrations of their own tables", name, change))
			}
		}
	}

	wanted, err := questionMapTriggersOfFirstText(first)
	if err != nil {
		return append(problems, err.Error())
	}
	created := map[string]questionMapTrigger{}
	createdBy := map[string]string{}
	for i, table := range questionMapTriggerTables {
		version := questionMapTriggerVersion(i)
		name, text, statements, ok := read(version, "the triggers of "+table)
		if !ok {
			continue
		}
		relations := map[string]bool{}
		for _, statement := range statements {
			addRelations(statement.GetStmt().ProtoReflect(), relations)
		}
		if named := amongTheNine(slices.Collect(maps.Keys(relations))); !slices.Equal(named, []string{table}) {
			problems = append(problems, fmt.Sprintf("%s names %s of the nine tables, want %s alone", name, strings.Join(named, " and "), table))
		}
		if touched := amongTheNine(pgmigrate.TouchedTables(text)); !slices.Equal(touched, []string{table}) {
			problems = append(problems, fmt.Sprintf("%s locks %s of the nine tables (pgmigrate.TouchedTables), want %s alone", name, strings.Join(touched, " and "), table))
		}
		for _, statement := range statements {
			trigger := statement.GetStmt().GetCreateTrigStmt()
			if trigger == nil {
				continue
			}
			if !trigger.GetReplace() {
				problems = append(problems, fmt.Sprintf("%s creates the trigger %s without `or replace`, which a database that ran e46dcf5c's text, holding it, refuses", name, trigger.GetTrigname()))
			}
			if earlier, twice := createdBy[trigger.GetTrigname()]; twice {
				problems = append(problems, fmt.Sprintf("%s and %s both create the trigger %s", earlier, name, trigger.GetTrigname()))
			}
			definition, err := triggerDefinition(trigger)
			if err != nil {
				problems = append(problems, fmt.Sprintf("deparse %s's trigger %s: %v", name, trigger.GetTrigname(), err))
				continue
			}
			created[trigger.GetTrigname()] = questionMapTrigger{table: trigger.GetRelation().GetRelname(), definition: definition}
			createdBy[trigger.GetTrigname()] = name
		}
	}

	for _, trigger := range slices.Sorted(maps.Keys(wanted)) {
		want := wanted[trigger]
		got, ok := created[trigger]
		switch {
		case !ok:
			problems = append(problems, fmt.Sprintf("no trigger migration creates the trigger %s on %s, which e46dcf5c's text creates", trigger, want.table))
		case got != want:
			problems = append(problems, fmt.Sprintf("%s creates the trigger %s as %q, and e46dcf5c's text as %q", createdBy[trigger], trigger, got.definition, want.definition))
		}
	}
	for _, trigger := range slices.Sorted(maps.Keys(created)) {
		if _, ok := wanted[trigger]; !ok {
			problems = append(problems, fmt.Sprintf("%s creates the trigger %s on %s, which e46dcf5c's text does not create", createdBy[trigger], trigger, created[trigger].table))
		}
	}
	return problems
}

// requireAProblemNaming fails t unless one of problems holds every one of words.
func requireAProblemNaming(t *testing.T, problems []string, words ...string) {
	t.Helper()
	for _, problem := range problems {
		holdsAll := true
		for _, word := range words {
			holdsAll = holdsAll && strings.Contains(problem, word)
		}
		if holdsAll {
			t.Logf("the check fails as it must: %s", problem)
			return
		}
	}
	t.Errorf("no problem names %q; the check answered:\n%s", words, strings.Join(problems, "\n"))
}

// questionMapStoredTrigger is one trigger as a database holds it: its table, pg_get_triggerdef's
// text of it and its pg_trigger.tgenabled.
type questionMapStoredTrigger struct {
	table, definition, enabled string
}

// questionMapStoredTriggers is each trigger of names that database holds on a table of its own
// schema, by name.
func questionMapStoredTriggers(t *testing.T, ctx context.Context, database *Store, names []string) map[string]questionMapStoredTrigger {
	t.Helper()
	rows, err := database.Pool.Query(ctx, `
		select t.tgname::text, c.relname::text, pg_get_triggerdef(t.oid), t.tgenabled::text
		from pg_trigger t join pg_class c on c.oid = t.tgrelid
		where not t.tgisinternal and c.relnamespace = current_schema()::regnamespace and t.tgname = any($1)`, names)
	if err != nil {
		t.Fatalf("read the question map's triggers: %v", err)
	}
	defer rows.Close()
	stored := map[string]questionMapStoredTrigger{}
	for rows.Next() {
		var name string
		var trigger questionMapStoredTrigger
		if err := rows.Scan(&name, &trigger.table, &trigger.definition, &trigger.enabled); err != nil {
			t.Fatalf("read a question map trigger: %v", err)
		}
		stored[name] = trigger
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read the question map's triggers: %v", err)
	}
	return stored
}

// requireTheHeadsTriggers fails t naming each trigger of head that database holds otherwise, or
// lacks.
func requireTheHeadsTriggers(t *testing.T, which string, database, head map[string]questionMapStoredTrigger) {
	t.Helper()
	for _, name := range slices.Sorted(maps.Keys(head)) {
		got, ok := database[name]
		switch {
		case !ok:
			t.Errorf("%s holds no trigger %s, which the head's database holds as %q", which, name, head[name].definition)
		case got != head[name]:
			t.Errorf("%s holds the trigger %s as %+v, and the head's database as %+v", which, name, got, head[name])
		}
	}
}

// The question map's revisions are moved by twenty-one triggers on nine tables, and each table's
// triggers are a migration of their own, so no migration transaction holds one of those tables'
// locks while it waits for another's: the server writes graph_nodes before comments and
// document_blocks, and artifact_versions and graph_nodes in both orders, and the release before
// serves while the migrations run, so one transaction that took two of those locks could close a
// cycle with one of its writes, as e46dcf5c's text of 20261203165018, which created all of them in
// one transaction, could.
//
// It reads the embedded set and holds, by Postgres's own parser, that 20261203165018 creates,
// replaces, drops, renames, enables, disables and ties to an extension no trigger; that the nine
// migrations right above it each name one of the nine tables alone, in their parse trees and in
// pgmigrate.TouchedTables; and that together they create, with `or replace`, exactly the
// twenty-one triggers e46dcf5c's text creates on the nine tables, each with the same definition
// (questionMapTriggerSplitProblems). Its controls put two sets through the same check, which must
// fail naming what each breaks: one whose project_access migration also creates the projects
// trigger, and one whose graph_tuples migration leaves one trigger out; and a third whose
// 20261203165018 creates a trigger.
//
// Then, on Postgres, each of the twenty-one triggers is the same, by pg_get_triggerdef and
// tgenabled, on a database that ran e46dcf5c's text, on one this tree migrated from empty, and on
// the first once this tree's Migrate has moved it to the head, as the next release's boot does.
// And on a database migrated through 20261203165018, each trigger migration, applied in a
// transaction of its own, holds relation locks on its own table alone of the nine just before
// its commit.
func TestTheQuestionMapRevisionTriggersAreOneMigrationForEachTable(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	first, err := os.ReadFile(questionMapRevisionsFirstTextFile)
	if err != nil {
		t.Fatalf("read e46dcf5c's text: %v", err)
	}
	wanted, err := questionMapTriggersOfFirstText(string(first))
	if err != nil {
		t.Fatal(err)
	}
	if len(wanted) != 21 {
		t.Fatalf("e46dcf5c's text creates %d triggers on the nine tables, want the twenty-one its header names", len(wanted))
	}

	if problems := questionMapTriggerSplitProblems(migrationFiles, string(first)); len(problems) != 0 {
		t.Errorf("the embedded migrations break the split of the question map's triggers:\n%s", strings.Join(problems, "\n"))
	}

	lastTriggerVersion := questionMapTriggerVersion(len(questionMapTriggerTables) - 1)
	t.Run("a set whose one migration creates the triggers of project_access and projects fails naming both", func(t *testing.T) {
		set := migrationsThrough(t, lastTriggerVersion)
		access := questionMapUpFile(t, questionMapTriggerVersion(slices.Index(questionMapTriggerTables, "project_access")))
		projects := questionMapUpFile(t, questionMapTriggerVersion(slices.Index(questionMapTriggerTables, "projects")))
		merged := string(set["migrations/"+access].Data) + "\n" + string(set["migrations/"+projects].Data)
		set["migrations/"+access] = &fstest.MapFile{Data: []byte(merged)}
		stem := strings.TrimSuffix(projects, ".up.sql")
		for _, suffix := range []string{".up.sql", ".down.sql", ".census.sql"} {
			delete(set, "migrations/"+stem+suffix)
		}
		requireAProblemNaming(t, questionMapTriggerSplitProblems(set, string(first)), access, "project_access and projects")
	})
	t.Run("a set from which one of the twenty-one triggers is missing fails naming it", func(t *testing.T) {
		set := migrationsThrough(t, lastTriggerVersion)
		tuples := "migrations/" + questionMapUpFile(t, questionMapTriggerVersion(slices.Index(questionMapTriggerTables, "graph_tuples")))
		text := string(set[tuples].Data)
		start := strings.Index(text, "create or replace trigger graph_tuples_question_revisions_changed ")
		end := strings.Index(text[max(start, 0):], ";\n")
		if start < 0 || end < 0 {
			t.Fatalf("%s holds no statement creating graph_tuples_question_revisions_changed to take out", tuples)
		}
		set[tuples] = &fstest.MapFile{Data: []byte(text[:start] + text[start+end+2:])}
		requireAProblemNaming(t, questionMapTriggerSplitProblems(set, string(first)), "graph_tuples_question_revisions_changed", "no trigger migration creates")
	})
	t.Run("a set whose 20261203165018 creates a trigger fails naming it", func(t *testing.T) {
		set := migrationsThrough(t, lastTriggerVersion)
		revisions := questionMapUpFile(t, questionMapRevisionsVersion)
		text := string(set["migrations/"+revisions].Data) + "\ncreate trigger projects_question_revisions_changed after update on projects\n  for each row execute function projects_question_revisions();\n"
		set["migrations/"+revisions] = &fstest.MapFile{Data: []byte(text)}
		requireAProblemNaming(t, questionMapTriggerSplitProblems(set, string(first)), revisions, "projects_question_revisions_changed on projects")
	})

	names := slices.Sorted(maps.Keys(wanted))
	firstText := openMigratedTestStore(t, migrationBefore(t, questionMapRevisionsVersion))
	firstSet := migrationsThrough(t, questionMapRevisionsVersion)
	firstSet["migrations/"+questionMapUpFile(t, questionMapRevisionsVersion)] = &fstest.MapFile{Data: first}
	if err := firstText.MigrateSet(ctx, firstSet); err != nil {
		t.Fatalf("migrate through 20261203165018 with e46dcf5c's text: %v", err)
	}
	head := questionMapStoredTriggers(t, ctx, OpenLatestMigratedTestStore(t), names)
	for _, name := range names {
		if got, ok := head[name]; !ok || got.table != wanted[name].table {
			t.Errorf("the head's database holds the trigger %s on %q, want it on %s", name, got.table, wanted[name].table)
		}
	}
	requireTheHeadsTriggers(t, "a database that ran e46dcf5c's text", questionMapStoredTriggers(t, ctx, firstText, names), head)
	if err := firstText.Migrate(ctx); err != nil {
		t.Fatalf("migrate the database that ran e46dcf5c's text as the next release's boot does: %v", err)
	}
	requireTheHeadsTriggers(t, "that database migrated to the head", questionMapStoredTriggers(t, ctx, firstText, names), head)

	locks := openMigratedTestStore(t, questionMapRevisionsVersion)
	for i, table := range questionMapTriggerTables {
		name := questionMapUpFile(t, questionMapTriggerVersion(i))
		text, err := migrationFiles.ReadFile("migrations/" + name)
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		tx, err := locks.Pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin %s: %v", name, err)
		}
		if _, err := tx.Exec(ctx, string(text)); err != nil {
			_ = tx.Rollback(ctx)
			t.Fatalf("apply %s: %v", name, err)
		}
		rows, err := tx.Query(ctx, `
			select c.relname::text, l.mode from pg_locks l join pg_class c on c.oid = l.relation
			where l.pid = pg_backend_pid() and l.locktype = 'relation'
			  and c.relnamespace = current_schema()::regnamespace and c.relname = any($1)
			order by 1, 2`, questionMapTriggerTables)
		if err != nil {
			_ = tx.Rollback(ctx)
			t.Fatalf("read %s's locks: %v", name, err)
		}
		held := map[string][]string{}
		for rows.Next() {
			var relation, mode string
			if err := rows.Scan(&relation, &mode); err != nil {
				rows.Close()
				_ = tx.Rollback(ctx)
				t.Fatalf("read a lock of %s: %v", name, err)
			}
			held[relation] = append(held[relation], mode)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			_ = tx.Rollback(ctx)
			t.Fatalf("read %s's locks: %v", name, err)
		}
		if tables := slices.Sorted(maps.Keys(held)); !slices.Equal(tables, []string{table}) || !slices.Contains(held[table], "ShareRowExclusiveLock") {
			t.Errorf("%s holds, just before its commit, the relation locks %v on the nine tables, want ShareRowExclusiveLock on %s alone", name, held, table)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("commit %s: %v", name, err)
		}
	}
}
