package pgmigrate

import (
	"context"
	"fmt"
	"slices"
	"strings"

	pg_query "github.com/pganalyze/pg_query_go/v6"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// boundedWritesRule is what a refusal on size says, after the size, of the one route a migration
// that writes rows of a table above the limit has (boundedWrites), before the words that say what
// the migration does besides.
var boundedWritesRule = fmt.Sprintf("a migration that writes rows of such a table may touch it only with bounded writes (an insert of at most %s literal rows, or an update of at most %s rows by their primary key)",
	Thousands(BoundedWriteRows), Thousands(BoundedWriteRows))

// writeReading is what Census reads of one pending migration to admit a table above the limit
// that the migration names for bounded writes (boundedWrites).
type writeReading struct {
	// c reads the catalog: in the census's transaction (c.census), by oid, for a table's keys,
	// rules, row-level security, child tables and triggers (Catalog read 8), of the table the
	// census found or of one an update beside graph_tuples' question triggers writes
	// (questionWrite), and for the definitions of graph_tuples' triggers and the collations of its
	// kind and to_kind (Catalog read 10), and in the migration's catalog (c.catalog), nil where
	// Census gives the migration none, for the type a value casts to and the function it calls
	// (defaultPartsOf), and for what the name of the relation a write writes beside graph_tuples'
	// question triggers resolves to (Catalog read 11).
	c *classifier
	// statements are the migration's statements as Postgres's parser reads them, nil where it does
	// not parse, and touched the tables each one touches, read the first time a table asks.
	statements []statement
	touched    [][]string
	// voided says why no table of the migration is admitted, in words that follow "and"; "" where
	// nothing stops every admission of the migration.
	voided string
	// changedBy names, by table, the first earlier pending migration that touches the table with
	// anything but bounded writes or a concurrent index build, where that migration is not a
	// catalog-only one that only adds plain columns to the table or only references it by its
	// primary key (Census keeps it).
	changedBy map[string]string
	// reviewed are the enabled triggers a table may be admitted beside
	// (CensusOptions.reviewedTriggers).
	reviewed []reviewedTrigger
	// migration is the migration's file name, and earlier the census of each pending migration
	// that applies before it, in order (Census's report.Pending as it stands when Census reads the
	// migration), whose statements the proof beside graph_tuples' question triggers reads
	// (questionEarlier).
	migration string
	earlier   []MigrationCensus
}

// boundedVerdict is what boundedWrites answers for one table: where it admits the table, the
// number of the migration's statements that touch it, each a bounded write, and the table's
// enabled triggers, each of them on reviewedTriggers, whether or not those writes run it, without
// the question triggers of graph_tuples boundedWrites proves run for none of them
// (questionTupleTriggers); where it does not, why, in words that follow "and".
type boundedVerdict struct {
	statements int
	triggers   []string
	why        string
}

// boundedWrites says whether table, a table above the limit that the migration names, found by
// oid, is admitted for bounded writes: whether every statement of the migration that touches it,
// as the census reads touches (CensusTables, over each statement's own text), is a bounded write
// of it, as Postgres's own parser reads the statement:
//
//   - an insert into the table of a VALUES list of at most BoundedWriteRows rows, each value a
//     literal, with no WITH, no RETURNING and no OVERRIDING, and either no ON CONFLICT or ON
//     CONFLICT … DO NOTHING, with any conflict target or none (boundedInsert);
//   - an update of the table, under its own name or an alias, that sets columns to literals and
//     names at most BoundedWriteRows rows by their primary key, compared with literals the key's
//     index is searched by (keyRows, keyLiteral), with no WITH, no FROM and no RETURNING
//     (boundedUpdate).
//
// A literal is what Postgres stores as a column's default in place of a rewrite (defaultPartsOf),
// none of which reads a table: a constant, a negative number or NULL among them, an ARRAY[…] of
// constants, a cast of one of those to a type admittedType admits ('{}'::jsonb), a SQL value
// function (current_timestamp), or a call of no argument of a pg_catalog function admittedCall
// admits (now()). A cast and a call need the migration's catalog, so with none only the others are
// literals. An operator, a subquery, a call with arguments (jsonb_build_object(…)), a function
// outside pg_catalog and a column reference are not. Nor is DEFAULT, as a value or as a set value:
// a default is code the catalog holds, and the census would have to judge it as catalogOnlyColumn
// judges an added column's before it could show that it reads no row, so it is left out. A column
// an insert leaves out takes its default all the same, and that default runs for each inserted row
// as a trigger does: the census reads neither.
//
// Such a write takes ROW EXCLUSIVE on the table, which holds off no read and no write of another
// row, and it reads and writes only the rows it names: an insert probes each unique index once a
// row and adds an entry to every index, and an update finds each row through its primary key's
// index. What it costs grows with its rows, not with the table, and BoundedWriteRows says what
// that is at the bound. The table is held to more, since each of these can make a write of one row
// read the whole table:
//
//   - no rule (pg_rewrite): a rule can run any statement in place of the write or beside it;
//   - no row-level security (relrowsecurity): a policy's expression can read any table for each
//     row the write meets;
//   - for an update without ONLY, no child table (pg_inherits): Postgres updates every child too,
//     whose size and keys the census does not read;
//   - the census reads the table's keys, rules and triggers as they stand before any pending
//     migration applies, so no earlier pending migration may touch the table with anything but
//     bounded writes or a concurrent index build, which changes none of them (changedBy), and
//     neither the migration nor an earlier pending one may hold a statement whose effect the
//     census cannot read (voided): a statement off the keep-on list, a DO block among them, or
//     one that names a relation of pg_catalog (takesLaterExemptions). Nor may the migration hold
//     a statement after which its names can resolve to another table than the one the census
//     read (catalogReadsOff), a set of search_path among them. An earlier pending migration that
//     the census exempts as catalog-only does not count as a change either where it only adds
//     plain columns to the table, each nullable with no default and no constraint
//     (addsPlainColumns), or where it touches the table only as the table its foreign keys
//     reference, each by columns of its primary key (referencedByItsPrimaryKey): like a
//     concurrent index build, neither changes what the verdict reads of the table
//     (boundedTableQuery: the primary key and its types, the columns foreign keys reference,
//     rules, row-level security, child tables and enabled triggers) in a way that moves it.
//
// An enabled trigger of the table runs for each row the writes write, and it can read any table,
// while the census does not read its body, as it reads no function's. So the table is admitted
// only where each of its enabled triggers is on reviewedTriggers, whose entry says why the
// trigger's body is bounded, and the report names each one beside the admission (Report.Write),
// whether or not the migration's writes run it.
// Beside the question map's three triggers of graph_tuples, which are not on the list
// (questionTupleTriggers), graph_tuples alone is admitted where the census proves that none of
// them runs for the migration's writes of it (questionTriggersUnfired), and the report leaves them
// out, since they run for no row those writes write; where it cannot prove that, the refusal says
// why after the list's own words. That proof reads every statement of the migration and of each
// earlier pending migration, whether or not it touches the table, and holds only where none of
// them can write the table unjudged or make code the census does not read.
// A foreign key of the table checks each written row against the table it references, by that
// table's key, and the census reads that table as one the key reaches. A statement that only reads
// the table, a select of it or an insert into another table from it, is no touch (TouchedTables),
// so it is not judged here: it holds the writes' row locks for as long as it reads, as it holds
// the locks of any table a migration the census admits touches.
//
// why is "" where no statement that touches the table is an insert or an update: a migration that
// writes none of the table's rows took no bounded route, and its refusal is on the size alone.
// A delete of graph_tuples is the exception: its refusal also names the delete. graph_tuples is
// the one table admitted beside triggers off the list, by a proof that covers inserts alone, and
// graph_tuples_question_revisions_deleted runs for a delete by the rows it meets, whose values the
// census does not read, so no delete of the table takes that route, however few rows it names. A
// refusal on the size alone would read as if a smaller delete could pass; this one names the write
// the proof does not cover.
// The refusal of a migration that does not parse is on size alone, since the census cannot read
// what it writes.
func (w *writeReading) boundedWrites(ctx context.Context, table string, oid uint32) (boundedVerdict, error) {
	if w.statements == nil {
		return boundedVerdict{}, nil
	}
	if w.touched == nil {
		w.touched = make([][]string, len(w.statements))
		for i, s := range w.statements {
			text := readMigration(s.text)
			tables, err := censusTables(ctx, w.c.census, text, matchedTouches(text.code), nil)
			if err != nil {
				return boundedVerdict{}, err
			}
			for _, touched := range tables {
				w.touched[i] = append(w.touched[i], touched.Name)
			}
		}
	}
	// touching holds the indexes in w.statements of the statements that touch the table, so that a
	// refusal can name a statement by its place in the migration.
	var touching []int
	writes := false
	for i, s := range w.statements {
		if slices.Contains(w.touched[i], table) {
			touching = append(touching, i)
			writes = writes || s.node == "InsertStmt" || s.node == "UpdateStmt"
		}
	}
	switch {
	case !writes:
		// The proof beside graph_tuples' question triggers covers no delete, at any size (above).
		if table == "graph_tuples" && slices.ContainsFunc(touching, func(i int) bool { return w.statements[i].node == "DeleteStmt" }) {
			return boundedVerdict{why: "delete is not one"}, nil
		}
		return boundedVerdict{}, nil
	case w.voided != "":
		return boundedVerdict{why: w.voided}, nil
	case w.changedBy[table] != "":
		return boundedVerdict{why: fmt.Sprintf("the earlier pending migration %s touches %s with more than bounded writes, while the census reads the table's keys, rules and triggers as they stand before any pending migration applies", w.changedBy[table], table)}, nil
	}
	facts, found, err := w.boundedTableOf(oid)
	if err != nil {
		return boundedVerdict{}, err
	}
	if !found {
		return boundedVerdict{why: "the census could not read the table's keys, rules and row-level security"}, nil
	}
	for _, i := range touching {
		s := w.statements[i]
		var why string
		switch s.node {
		case "InsertStmt":
			why, err = w.boundedInsert(s.tree.GetInsertStmt(), table)
		case "UpdateStmt":
			why, err = w.boundedUpdate(s.tree.GetUpdateStmt(), table, facts)
		default:
			why = statementKind(s.node) + " is not one"
		}
		if err != nil || why != "" {
			return boundedVerdict{why: why}, err
		}
	}
	switch {
	case facts.ruled:
		return boundedVerdict{why: table + " has a rule, which can run any statement in place of a write or beside it"}, nil
	case facts.rowSecurity:
		return boundedVerdict{why: table + " has row-level security, whose policies can read any table for each row a write meets"}, nil
	}
	if unreviewed := unreviewedTriggers(table, facts.triggers, w.reviewed); len(unreviewed) > 0 {
		if table != "graph_tuples" {
			return boundedVerdict{why: unreviewedRefusal(table, unreviewed)}, nil
		}
		unfired, err := w.questionTriggersUnfired(table, oid, unreviewed, touching)
		if err != nil {
			return boundedVerdict{}, err
		}
		if unfired != "" {
			return boundedVerdict{why: unreviewedRefusal(table, unreviewed) + ", and the census cannot prove that none of them runs for the migration's writes of " + table + ": " + unfired}, nil
		}
		facts.triggers = slices.DeleteFunc(facts.triggers, func(trigger string) bool { return slices.Contains(unreviewed, trigger) })
	}
	return boundedVerdict{statements: len(touching), triggers: facts.triggers}, nil
}

// reviewedTrigger is one enabled trigger boundedWrites admits a table above the limit beside: the
// table, the trigger's name, and why its body reads and writes a bounded number of rows for each
// row a bounded write writes.
type reviewedTrigger struct {
	table, trigger, bounded string
}

// reviewedTriggers are the enabled triggers boundedWrites admits a table above the limit beside.
// A trigger runs for each row a write writes and can read any table, and the census does not read
// its body, so a trigger is admitted only once a person has read that body and written here why
// it is bounded: what it reads, by which key, and what it writes, for each row. A table with an
// enabled trigger that is not here is refused, and its trigger is reviewed and added before the
// migration can pass; the one other way past it is an insert into graph_tuples beside its three
// question triggers alone that the census proves runs none of them (questionTupleTriggers). An
// entry names a trigger as the table holds it when the entry is written: a later migration that
// replaces the trigger's function changes the body the entry reviewed, so that migration reads the
// entry again.
//
// graph_nodes' two are Dispatch's: the first type migration written after the store's backfill
// (20261123080000_graph_supertags_plan_task_steps) writes graph_nodes by bounded writes alone, and
// the census admits it above the limit only beside them. Both run block_schema_changed, as
// 20261109051232_graph_supertags created it and no later migration replaced it.
//
// The other three are the question map's (20261203165024_question_revisions_graph_nodes_triggers,
// over the function 20261203165018_question_map_revisions creates): one trigger for each write of a
// node, all running graph_nodes_question_revisions, which moves the kept revisions a
// question-map poll answers 304 from. Each runs only for a node reserved for its author (or made
// so, or no longer so) whose kind is artifact, ask, comment or message, so a bounded write of
// supertag, attribute or any other node runs none of them.
var reviewedTriggers = []reviewedTrigger{
	{table: "graph_nodes", trigger: "graph_nodes_block_schema_written",
		bounded: "it runs, after an insert or update of a supertag or attribute node alone (its when clause), block_schema_changed, which reads no table and calls pg_notify('dispatch_block_schema', ''); Postgres folds the notifications of one channel and payload into one per transaction"},
	{table: "graph_nodes", trigger: "graph_nodes_block_schema_removed",
		bounded: "it runs, after a delete of a supertag or attribute node alone (its when clause), block_schema_changed, which reads no table and calls pg_notify('dispatch_block_schema', ''); Postgres folds the notifications of one channel and payload into one per transaction"},
	{table: "graph_nodes", trigger: "graph_nodes_question_revisions_inserted",
		bounded: "it runs, after an insert of a node reserved for its author whose kind is artifact, ask, comment or message alone (its when clause), graph_nodes_question_revisions, which reads at most one row of the node's own thing by a unique key (for an artifact node the artifacts row whose ref_key is the node's id, through artifacts_ref_key_key; for an ask, comment or message node the row whose id::text is the node's id, through asks_id_text, comments_id_text or messages_id_text) and bumps at most four keys of it by question_document_bump and question_owner_bump; each bump reads at most 17 rows of its key through the key's (key, xid) index (a probe of one entry, then the key's first 16 rows, locked without waiting) and deletes at most 16 and inserts one, ends at once where this transaction has bumped the key already, waits on no lock, and writes no other table"},
	{table: "graph_nodes", trigger: "graph_nodes_question_revisions_changed",
		bounded: "it runs, after an update of a node whose visibility changes, or whose made_by changes while either side is reserved for its author, and whose kind is artifact, ask, comment or message on either side (its when clause), graph_nodes_question_revisions, which reads one row of the node's own thing by a unique key for each of the node's sides (two only where an update of the primary key names another kind or id: artifacts_ref_key_key, asks_id_text, comments_id_text, messages_id_text) and bumps at most four keys for each side, eight in all, by question_document_bump and question_owner_bump; each bump reads at most 17 rows of its key through the key's (key, xid) index, deletes at most 16, inserts one, ends at once where this transaction has bumped the key already, waits on no lock, and writes no other table"},
	{table: "graph_nodes", trigger: "graph_nodes_question_revisions_deleted",
		bounded: "it runs, after a delete of a node reserved for its author whose kind is artifact, ask, comment or message alone (its when clause), graph_nodes_question_revisions, which reads at most one row of the node's own thing by a unique key (artifacts_ref_key_key, asks_id_text, comments_id_text or messages_id_text) and bumps at most four keys of it by question_document_bump and question_owner_bump; each bump reads at most 17 rows of its key through the key's (key, xid) index, deletes at most 16, inserts one, ends at once where this transaction has bumped the key already, waits on no lock, and writes no other table"},
}

// ReviewedTriggerNames is the names of the enabled triggers of table that reviewedTriggers holds,
// in its order: the triggers a store's own test holds to the definitions their entries reviewed
// (dispatch store's TestTheReviewedTriggersAreTheOnesTheStoreHolds), since this list names a
// trigger and not its body.
func ReviewedTriggerNames(table string) []string {
	var names []string
	for _, reviewed := range reviewedTriggers {
		if reviewed.table == table {
			names = append(names, reviewed.trigger)
		}
	}
	return names
}

// unreviewedTriggers names those of triggers, table's enabled triggers, that are not on reviewed,
// the census's list (CensusOptions.reviewedTriggers), in the order triggers gives them; none where
// every one is.
func unreviewedTriggers(table string, triggers []string, reviewed []reviewedTrigger) []string {
	var unreviewed []string
	for _, trigger := range triggers {
		if !slices.ContainsFunc(reviewed, func(entry reviewedTrigger) bool {
			return entry.table == table && entry.trigger == trigger
		}) {
			unreviewed = append(unreviewed, trigger)
		}
	}
	return unreviewed
}

// unreviewedRefusal says why table is refused for unreviewed, at least one of its enabled
// triggers, none of them on the census's list (unreviewedTriggers), in words that follow "and".
func unreviewedRefusal(table string, unreviewed []string) string {
	if len(unreviewed) == 1 {
		return fmt.Sprintf("%s has the enabled trigger %s, which is not on the census's reviewed list (reviewedTriggers): a trigger runs for each row a write writes and can read any table, and the census does not read its body", table, unreviewed[0])
	}
	return fmt.Sprintf("%s has the enabled triggers %s, which are not on the census's reviewed list (reviewedTriggers): a trigger runs for each row a write writes and can read any table, and the census does not read its body", table, strings.Join(unreviewed, ", "))
}

// statementKinds name, for a refusal, the kinds of statement that touch a table and are no bounded
// write, and those the proof beside graph_tuples' question triggers does not read whole
// (questionStatement, questionEarlier), by their parse node; statementKind names any other by its
// node.
var statementKinds = map[string]string{
	"AlterTableStmt":     "alter table",
	"CopyStmt":           "copy",
	"CreateFunctionStmt": "create function",
	"CreateStmt":         "create table",
	"CreateTrigStmt":     "create trigger",
	"DeleteStmt":         "delete",
	"DoStmt":             "a DO block",
	"DropStmt":           "a drop",
	"IndexStmt":          "create index",
	"LockStmt":           "lock table",
	"MergeStmt":          "merge",
	"RenameStmt":         "a rename",
	"SelectStmt":         "select",
	"TruncateStmt":       "truncate",
	"ViewStmt":           "create view",
}

func statementKind(node string) string {
	if kind, ok := statementKinds[node]; ok {
		return kind
	}
	return "a statement Postgres parses as " + node
}

// boundedTable is what Catalog read 8 finds of a table, by oid: a table above the limit, by the oid
// the census found it by (boundedWrites), or a table an update beside graph_tuples' question
// triggers writes, by the oid Catalog read 11 found (questionWrite).
type boundedTable struct {
	// primaryKey names the columns of its primary key, in the key's order, and keyTypes the type of
	// each; both empty where it has none, or where the key's index is not valid, since Postgres
	// does not search an index that is not.
	primaryKey []string
	keyTypes   []uint32
	// referenced names each of its columns that a foreign key references, its own or another
	// table's: an update that changes such a column checks the referencing table for rows that
	// still hold the old value, by whatever index that table has on its key, or by a scan, and the
	// key's ON UPDATE action, a cascade, a set null or a set default, writes those rows.
	referenced []string
	// ruled, rowSecurity and children say whether it has a rule, row-level security and a child
	// table; triggers names its enabled triggers, sorted, without those a foreign key makes
	// (tgisinternal), whose checks CensusTables reads as the tables the key reaches.
	ruled, rowSecurity, children bool
	triggers                     []string
}

// boundedTableQuery, Catalog read 8, reads a table's boundedTable by its oid. It resolves no name.
const boundedTableQuery = `with key as (
		select a.attname::text as name, a.atttypid as type, k.ord
		from pg_constraint p
		join pg_index i on i.indexrelid = p.conindid and i.indisvalid
		cross join lateral unnest(p.conkey) with ordinality k(attnum, ord)
		join pg_attribute a on a.attrelid = p.conrelid and a.attnum = k.attnum
		where p.conrelid = $1::oid and p.contype = 'p'
	)
	select coalesce((select array_agg(name order by ord) from key), '{}'),
		coalesce((select array_agg(type order by ord) from key), '{}'),
		coalesce((select array_agg(distinct a.attname::text) from pg_constraint f
			cross join lateral unnest(f.confkey) k(attnum)
			join pg_attribute a on a.attrelid = f.confrelid and a.attnum = k.attnum
			where f.confrelid = $1::oid and f.contype = 'f'), '{}'),
		exists (select from pg_rewrite w where w.ev_class = r.oid),
		r.relrowsecurity,
		exists (select from pg_inherits h where h.inhparent = r.oid),
		coalesce((select array_agg(t.tgname::text order by t.tgname) from pg_trigger t
			where t.tgrelid = r.oid and not t.tgisinternal and t.tgenabled <> 'D'), '{}')
	from pg_class r where r.oid = $1::oid`

// boundedTableOf reads the boundedTable of the table of oid in the census's transaction (Catalog
// read 8), found false where the read finds none.
func (w *writeReading) boundedTableOf(oid uint32) (facts boundedTable, found bool, err error) {
	found, err = w.c.read(w.c.census, boundedTableQuery, oid, &facts.primaryKey, &facts.keyTypes, &facts.referenced, &facts.ruled, &facts.rowSecurity, &facts.children, &facts.triggers)
	return facts, found, err
}

// primaryKeyQuery, Catalog read 9, names the columns of the primary key of the table the name $1
// resolves to, '{}' where it resolves to none, has no primary key, or has one whose index is not
// valid, as Catalog read 8 reads the key. It resolves the name, so it reads only in the
// migration's catalog.
const primaryKeyQuery = `select coalesce(array_agg(a.attname::text), '{}')
	from pg_constraint p
	join pg_index i on i.indexrelid = p.conindid and i.indisvalid
	cross join lateral unnest(p.conkey) k(attnum)
	join pg_attribute a on a.attrelid = p.conrelid and a.attnum = k.attnum
	where p.conrelid = to_regclass($1) and p.contype = 'p'`

// referencedByItsPrimaryKey says whether a pending migration touches table only as the table its
// foreign keys reference, each by columns of table's primary key, so that Census does not count
// the migration as a change of table (changedBy). Census asks it only of a migration it exempts
// from the limit as catalog-only, whose own statements leave the catalog reads on. code is the
// migration's code (readMigration). Every touch of table that the census reads must come from a
// references clause (referencesPattern): none of the other forms of touchedTablePatterns names
// it, the migration drops or alters no index (the census reads an index's table from the
// catalog, and this reads names alone), and the parser reads a foreign key referencing table for
// each references clause that names it (foreignKeyTargets). Each of those keys must name only
// columns of table's primary key, or none, which names the key; Catalog read 9 reads the key in
// the migration's catalog, so where Census gives the migration none, table counts as changed.
//
// Such a key changes nothing boundedWrites decides by. It adds the key's columns to the columns
// a foreign key references (Catalog read 8), and an update may not set a column of the primary
// key anyway (boundedUpdate). The triggers Postgres makes for the key are internal, which the
// census leaves out of the table's triggers, and they act only on a delete or on an update that
// changes the referenced columns. The key changes no rule, row-level security or child table.
func (w *writeReading) referencedByItsPrimaryKey(code, table string) (bool, error) {
	if w.statements == nil || w.c.catalog == nil || len(indexMatches(code)) > 0 {
		return false, nil
	}
	references := 0
	for _, form := range touchedTablePatterns {
		for _, match := range matchedNames(code, form.pattern, form.skipFirst) {
			if match.name != table {
				continue
			}
			if form.pattern != referencesPattern {
				return false, nil
			}
			references++
		}
	}
	var targets []keyTarget
	for _, s := range w.statements {
		for _, target := range foreignKeyTargets(s.tree) {
			if target.table == table {
				targets = append(targets, target)
			}
		}
	}
	if references == 0 || len(targets) != references {
		return false, nil
	}
	var primaryKey []string
	found, err := w.c.read(w.c.catalog, primaryKeyQuery, table, &primaryKey)
	if err != nil || !found || len(primaryKey) == 0 {
		return false, err
	}
	for _, target := range targets {
		for _, column := range target.columns {
			if !slices.Contains(primaryKey, column) {
				return false, nil
			}
		}
	}
	return true, nil
}

// keyTarget is one foreign key a statement adds, as foreignKeyTargets reads it: the table it
// references, named as the census names a touched table (matchedNames folds it to lower case and
// takes public. off), and the columns it names there, none where it names no column and so
// references the table's primary key.
type keyTarget struct {
	table   string
	columns []string
}

// foreignKeyTargets reads every foreign key that node, a parse tree or any part of one, holds,
// wherever the tree holds its Constraint node: an ALTER TABLE's ADD CONSTRAINT, an added
// column's REFERENCES, and a CREATE TABLE's column or table constraint. A Constraint appears in
// the parse tree only as a Node's member, so walk meets each exactly where the tree holds it. A
// foreign key whose pk_attrs hold a part that is not a String is left out, so
// referencedByItsPrimaryKey finds fewer keys than references clauses and counts the table as
// changed; duplicates are kept, one target for each key.
func foreignKeyTargets(node *pg_query.Node) []keyTarget {
	_, m, ok := nodeOf(node)
	if !ok {
		return nil
	}
	var targets []keyTarget
	walk(m, func(msg protoreflect.Message) {
		constraint, isConstraint := msg.Interface().(*pg_query.Constraint)
		if !isConstraint || constraint.GetContype() != pg_query.ConstrType_CONSTR_FOREIGN || constraint.GetPktable() == nil {
			return
		}
		target, ok := keyTarget{table: keyTable(rangeVarOf(constraint.GetPktable()))}, true
		for _, attribute := range constraint.GetPkAttrs() {
			part := attribute.GetString_()
			if part == nil {
				ok = false
				break
			}
			target.columns = append(target.columns, part.GetSval())
		}
		if ok {
			targets = append(targets, target)
		}
	})
	return targets
}

// keyTable names the table a foreign key references as matchedNames names a touched table: its
// parts joined by dots, folded to lower case, with public. taken off.
func keyTable(relation rangeVar) string {
	var parts []string
	for _, part := range [...]string{relation.Catalogname, relation.Schemaname, relation.Relname} {
		if part != "" {
			parts = append(parts, part)
		}
	}
	return strings.TrimPrefix(strings.ToLower(strings.Join(parts, ".")), "public.")
}

// writtenName is the name a written relation gives its table, as writtenRelation compares it with
// the name the census reads a touched table by: its relname, after its schema and a dot where the
// schema is set and is not public.
func writtenName(relation *pg_query.RangeVar) string {
	name := relation.GetRelname()
	if schema := relation.GetSchemaname(); schema != "" && schema != "public" {
		name = schema + "." + name
	}
	return name
}

// writtenRelation reads the RangeVar of the table a bounded write writes: ok where it names table
// as the census reads a touched name (writtenName; matchedNames folds it to lower case and takes
// public. off, so a name the statement quotes in another case is another table), inh where
// Postgres writes the table's children too (no ONLY), and the name a column reference may give the
// table by, its alias where it has one, since Postgres then refuses the table's own name.
func writtenRelation(relation *pg_query.RangeVar, table string) (inh bool, qualifier string, ok bool) {
	if !writtenTableFields.admits(relation.ProtoReflect()) || relation.GetCatalogname() != "" || writtenName(relation) != table {
		return false, "", false
	}
	qualifier = relation.GetRelname()
	if alias := relation.GetAlias(); alias != nil {
		if !tableAliasFields.admits(alias.ProtoReflect()) {
			return false, "", false
		}
		qualifier = alias.GetAliasname()
	}
	return relation.GetInh(), qualifier, true
}

// boundedInsert says why an InsertStmt is no bounded write of table, in words that follow "and",
// or "" where it is one (boundedWrites lists what one is). A value that is no literal is refused
// naming its row and column. With no column list, it names the value's place instead of the column.
// Rows and value places are counted from 1.
func (w *writeReading) boundedInsert(insert *pg_query.InsertStmt, table string) (string, error) {
	const unread = "an insert the census cannot read is not one"
	if !insertFields.admits(insert.ProtoReflect()) {
		return unread, nil
	}
	if _, _, ok := writtenRelation(insert.GetRelation(), table); !ok {
		return "an insert that names its table otherwise than the census reads " + table + " is not one", nil
	}
	switch {
	case insert.GetWithClause() != nil:
		return "an insert with a WITH is not one", nil
	case len(insert.GetReturningList()) > 0:
		return "an insert with RETURNING is not one", nil
	case insert.GetOverride() != pg_query.OverridingKind_OVERRIDING_NOT_SET:
		return "an insert with OVERRIDING is not one", nil
	case insert.GetSelectStmt() == nil:
		return "an insert of DEFAULT VALUES is not one", nil
	}
	// A column list names whole columns: an array element or a field of one is refused.
	for _, col := range insert.GetCols() {
		if !insertColumnFields.admits(col.GetResTarget().ProtoReflect()) {
			return unread, nil
		}
	}
	// A conflict target, index elements with a predicate or a constraint's name, only names the
	// arbiter index: Postgres matches it against the indexes' own expressions and predicates when
	// it plans the insert and evaluates none of it on a row, and it refuses a subquery in either
	// part, as in an index's own expression. So a target of any expression, md5(to_id) and
	// where to_kind = 'value' among them, is read as no target is.
	if conflict := insert.GetOnConflictClause(); conflict != nil {
		if !onConflictFields.admits(conflict.ProtoReflect()) || conflict.GetAction() != pg_query.OnConflictAction_ONCONFLICT_NOTHING {
			return "an insert whose ON CONFLICT does anything but DO NOTHING is not one", nil
		}
		if infer := conflict.GetInfer(); infer != nil {
			if !conflictTargetFields.admits(infer.ProtoReflect()) {
				return unread, nil
			}
		}
	}
	query := insert.GetSelectStmt().GetSelectStmt()
	if !valuesQueryFields.admits(query.ProtoReflect()) || len(query.GetValuesLists()) == 0 ||
		query.GetLimitOption() != pg_query.LimitOption_LIMIT_OPTION_DEFAULT || query.GetOp() != pg_query.SetOperation_SETOP_NONE {
		return "an insert whose rows come from a query, not from a VALUES list, is not one", nil
	}
	rows := query.GetValuesLists()
	if len(rows) > BoundedWriteRows {
		return fmt.Sprintf("an insert of %s rows, above the %s a bounded write may hold, is not one", Thousands(int64(len(rows))), Thousands(BoundedWriteRows)), nil
	}
	for r, row := range rows {
		list := row.GetList()
		if !listItemsFields.admits(list.ProtoReflect()) {
			return unread, nil
		}
		for i, item := range list.GetItems() {
			why, err := w.literal(item, "an insert whose values hold")
			if err != nil {
				return "", err
			}
			if why != "" {
				if i < len(insert.GetCols()) {
					return fmt.Sprintf("%s (row %d, column %s)", why, r+1, insert.GetCols()[i].GetResTarget().GetName()), nil
				}
				return fmt.Sprintf("%s (row %d, value %d)", why, r+1, i+1), nil
			}
		}
	}
	return "", nil
}

// literal says why value, a value an insert gives or a value an update sets, is no literal, in
// words that follow what, or "" where it is one (boundedWrites says what one is).
func (w *writeReading) literal(value *pg_query.Node, what string) (string, error) {
	if value.GetSetToDefault() != nil {
		return what + " DEFAULT is not one", nil
	}
	_, ok, err := w.c.defaultPartsOf(value)
	if err != nil {
		return "", err
	}
	if !ok {
		return what + " something other than a literal (a constant, a cast of one, a SQL value function or a call of no argument of a pg_catalog function) is not one", nil
	}
	return "", nil
}

// boundedUpdate says why an UpdateStmt is no bounded write of table, whose facts Catalog read 8
// read, in words that follow "and", or "" where it is one (boundedWrites lists what one is). Its
// set list assigns literals to columns that are neither of the primary key nor referenced by a
// foreign key, since a change of such a key checks the table that references it and runs the
// key's ON UPDATE action on that table, and its WHERE clause names each column of the primary key
// once and nothing else (keyRows).
func (w *writeReading) boundedUpdate(update *pg_query.UpdateStmt, table string, facts boundedTable) (string, error) {
	const unread = "an update the census cannot read is not one"
	if !updateFields.admits(update.ProtoReflect()) {
		return unread, nil
	}
	inh, qualifier, ok := writtenRelation(update.GetRelation(), table)
	switch {
	case !ok:
		return "an update that names its table otherwise than the census reads " + table + " is not one", nil
	case update.GetWithClause() != nil:
		return "an update with a WITH is not one", nil
	case len(update.GetFromClause()) > 0:
		return "an update with a FROM is not one", nil
	case len(update.GetReturningList()) > 0:
		return "an update with RETURNING is not one", nil
	case update.GetWhereClause() == nil:
		return "an update with no WHERE clause is not one", nil
	case len(facts.primaryKey) == 0:
		return "an update of a table with no primary key whose index Postgres searches is not one", nil
	case inh && facts.children:
		return "an update of a table with child tables, which it updates too, is not one", nil
	}
	key := strings.Join(facts.primaryKey, ", ")
	for _, target := range update.GetTargetList() {
		set := target.GetResTarget()
		if !setColumnFields.admits(set.ProtoReflect()) {
			return "an update that sets part of a column (an array element or a field) is not one", nil
		}
		column := set.GetName()
		switch {
		case slices.Contains(facts.primaryKey, column):
			return fmt.Sprintf("an update that sets %s, a column of its primary key (%s), is not one", column, key), nil
		case slices.Contains(facts.referenced, column):
			return fmt.Sprintf("an update that sets %s, which a foreign key references, is not one", column), nil
		}
		if why, err := w.literal(set.GetVal(), "an update that sets a column to"); err != nil || why != "" {
			return why, err
		}
	}
	columns, rows, ok := keyRows(update.GetWhereClause(), qualifier)
	if !ok {
		return fmt.Sprintf("an update whose WHERE clause is not its primary key (%s) compared with = or IN to literals is not one", key), nil
	}
	if !sameColumns(columns, facts.primaryKey) {
		return fmt.Sprintf("an update by %s, which is not its primary key (%s), is not one", strings.Join(columns, ", "), key), nil
	}
	if len(rows) > BoundedWriteRows {
		return fmt.Sprintf("an update of %s rows, above the %s a bounded write may hold, is not one", Thousands(int64(len(rows))), Thousands(BoundedWriteRows)), nil
	}
	for _, row := range rows {
		for i, value := range row {
			ok, err := w.keyLiteral(value, facts.keyTypes[slices.Index(facts.primaryKey, columns[i])])
			if err != nil {
				return "", err
			}
			if !ok {
				return "an update whose key values are not literals its primary key's index is searched by (a string constant, an integer constant for an integer column, or a cast to the column's own type) is not one", nil
			}
		}
	}
	return "", nil
}

// keyRows reads an update's WHERE clause as the keys it names, ok false where it is none of four
// forms, each comparing a column of the table the update writes with =: column = value; column IN
// (value, …); (column, …) IN ((value, …), …); and column = value AND column = value …. columns
// are the columns the clause names, in its order, and rows the values each key gives them, in the
// same order. Postgres reads an IN of values as an = ANY of an array, and an IN of rows as an OR of
// the rows' equalities, which it searches the primary key's index for, one probe a key: on the
// measurement BoundedWriteRows holds, an index scan of graph_tuples_pkey and a BitmapOr of
// graph_nodes_pkey scans. NOT IN, <> and any other operator are refused.
func keyRows(where *pg_query.Node, qualifier string) (columns []string, rows [][]*pg_query.Node, ok bool) {
	kind, _, ok := nodeOf(where)
	if !ok {
		return nil, nil, false
	}
	if kind == "BoolExpr" {
		and := where.GetBoolExpr()
		if !keyConjunctionFields.admits(and.ProtoReflect()) || and.GetBoolop() != pg_query.BoolExprType_AND_EXPR {
			return nil, nil, false
		}
		var row []*pg_query.Node
		for _, arg := range and.GetArgs() {
			expr := arg.GetAExpr()
			if !equality(expr) || expr.GetKind() != pg_query.A_Expr_Kind_AEXPR_OP {
				return nil, nil, false
			}
			column, ok := columnOf(expr.GetLexpr(), qualifier)
			if !ok {
				return nil, nil, false
			}
			columns, row = append(columns, column), append(row, expr.GetRexpr())
		}
		return columns, [][]*pg_query.Node{row}, true
	}
	expr := where.GetAExpr()
	if !equality(expr) {
		return nil, nil, false
	}
	switch expr.GetKind() {
	case pg_query.A_Expr_Kind_AEXPR_OP:
		column, ok := columnOf(expr.GetLexpr(), qualifier)
		return []string{column}, [][]*pg_query.Node{{expr.GetRexpr()}}, ok
	case pg_query.A_Expr_Kind_AEXPR_IN:
		items, ok := nodeFields(expr.GetRexpr(), listItemsFields)
		if !ok {
			return nil, nil, false
		}
		if column, ok := columnOf(expr.GetLexpr(), qualifier); ok {
			for _, item := range items {
				rows = append(rows, []*pg_query.Node{item})
			}
			return []string{column}, rows, true
		}
		args, ok := nodeFields(expr.GetLexpr(), keyRowFields)
		if !ok {
			return nil, nil, false
		}
		for _, arg := range args {
			column, ok := columnOf(arg, qualifier)
			if !ok {
				return nil, nil, false
			}
			columns = append(columns, column)
		}
		for _, item := range items {
			values, ok := nodeFields(item, keyRowFields)
			if !ok || len(values) != len(columns) {
				return nil, nil, false
			}
			rows = append(rows, values)
		}
		return columns, rows, true
	}
	return nil, nil, false
}

// equality says whether expr, an A_Expr of keyRows, holds no field outside its kind, its operator,
// its two sides and its location, and whether its operator is an unqualified =.
func equality(expr *pg_query.A_Expr) bool {
	if !keyComparisonFields.admits(expr.ProtoReflect()) {
		return false
	}
	name := names(expr.GetName())
	return len(name) == 1 && name[0] == "="
}

// nodeFields reads a node of list's kind, admitted by list, as the items of its one list field:
// a List's items or a RowExpr's args; ok false where that list is empty, and for any other node.
func nodeFields(raw *pg_query.Node, list *fieldList) ([]*pg_query.Node, bool) {
	_, m, _ := nodeOf(raw)
	if !list.admits(m) {
		return nil, false
	}
	var items []*pg_query.Node
	switch list.kind {
	case "List":
		items = raw.GetList().GetItems()
	case "RowExpr":
		items = raw.GetRowExpr().GetArgs()
	}
	if len(items) == 0 {
		return nil, false
	}
	return items, true
}

// columnOf reads a ColumnRef as the column it names: one part, or two whose first is qualifier,
// the name writtenRelation reads the table by. A star, a column of another relation and a name of
// three parts are refused.
func columnOf(raw *pg_query.Node, qualifier string) (string, bool) {
	ref := raw.GetColumnRef()
	if !columnReferenceFields.admits(ref.ProtoReflect()) {
		return "", false
	}
	name := names(ref.GetFields())
	if slices.Contains(name, "") {
		return "", false
	}
	switch {
	case len(name) == 1:
		return name[0], true
	case len(name) == 2 && name[0] == qualifier:
		return name[1], true
	}
	return "", false
}

// sameColumns says whether columns names each column of key once and no other.
func sameColumns(columns, key []string) bool {
	if len(columns) != len(key) {
		return false
	}
	for _, column := range key {
		if i := slices.Index(columns, column); i < 0 || slices.Contains(columns[i+1:], column) {
			return false
		}
	}
	return true
}

// keyLiteral says whether value, compared with = to a primary key column of type typ, is a literal
// that Postgres searches the key's index by. The key's index takes its columns' default btree
// operator class, as every primary key's does, and Postgres searches it only where the comparison's
// operator is of that class's family with the column bare: a comparison that casts the column
// instead (seq = 1.5 casts a bigint seq to numeric) scans the table. So a value is admitted where
// the operator is certain to be the column's own: a string constant or NULL, whose type is
// unknown until Postgres gives it the column's type; an integer constant for a column of type
// smallint, integer or bigint, whose family holds every comparison of the three; and a cast of a
// constant to the column's own type, which needs the migration's catalog (admittedType). A numeric
// or a boolean constant, a cast to any other type, and every other literal are refused.
func (w *writeReading) keyLiteral(value *pg_query.Node, typ uint32) (bool, error) {
	switch node := value.GetNode().(type) {
	case *pg_query.Node_AConst:
		c := node.AConst
		null, read := aConst(c)
		switch {
		case !read:
			return false, nil
		case c.GetSval() != nil || null:
			return true, nil
		case c.GetIval() != nil:
			// int8, int2 and int4, in pg_type.
			return slices.Contains([]uint32{20, 21, 23}, typ), nil
		}
	case *pg_query.Node_TypeCast:
		cast := node.TypeCast
		if !keyCastFields.admits(cast.ProtoReflect()) {
			return false, nil
		}
		if _, isConst := cast.GetArg().GetNode().(*pg_query.Node_AConst); !isConst {
			return false, nil
		}
		if _, ok := constant(cast.GetArg()); !ok {
			return false, nil
		}
		t, ok, err := w.c.admittedType(cast.GetTypeName())
		return ok && t.oid == typ, err
	}
	return false, nil
}
