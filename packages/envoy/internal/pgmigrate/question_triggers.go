package pgmigrate

import (
	"fmt"
	"slices"

	pg_query "github.com/pganalyze/pg_query_go/v6"
)

// questionTupleTriggers are the question map's three triggers of graph_tuples, by name, each with
// its definition as 20261203165025_question_revisions_graph_tuples_triggers creates it and
// pg_get_triggerdef prints it, captured on PostgreSQL 18.6 under the search_path "$user", public.
// All three run graph_tuples_question_revisions. The inserted trigger runs after an insert only
// for a row whose kind is copied_from and whose to_kind is ask (its when clause), and the other two
// run only after an update or a delete, so an insert none of whose rows is a copied_from tuple to
// an ask runs none of them. boundedWrites admits a bounded insert into graph_tuples beside them
// where it proves that much of the migration's writes (questionTriggersUnfired). It reads no when
// clause: it compares each definition whole, so a trigger defined in any other way is refused.
//
// They are not entries of reviewedTriggers. An entry admits every bounded write beside its
// trigger, a copied_from tuple to an ask among them, and for such a tuple
// graph_tuples_question_revisions moves the revisions of every document whose document_blocks
// rows hold the tuple's from node: a fan-out with no fixed bound, and no person has approved one.
var questionTupleTriggers = map[string]string{
	"graph_tuples_question_revisions_changed":  "CREATE TRIGGER graph_tuples_question_revisions_changed AFTER UPDATE ON public.graph_tuples FOR EACH ROW WHEN ((((old.kind = 'copied_from'::text) AND (old.to_kind = 'ask'::text)) OR ((new.kind = 'copied_from'::text) AND (new.to_kind = 'ask'::text)))) EXECUTE FUNCTION graph_tuples_question_revisions()",
	"graph_tuples_question_revisions_deleted":  "CREATE TRIGGER graph_tuples_question_revisions_deleted AFTER DELETE ON public.graph_tuples FOR EACH ROW WHEN (((old.kind = 'copied_from'::text) AND (old.to_kind = 'ask'::text))) EXECUTE FUNCTION graph_tuples_question_revisions()",
	"graph_tuples_question_revisions_inserted": "CREATE TRIGGER graph_tuples_question_revisions_inserted AFTER INSERT ON public.graph_tuples FOR EACH ROW WHEN (((new.kind = 'copied_from'::text) AND (new.to_kind = 'ask'::text))) EXECUTE FUNCTION graph_tuples_question_revisions()",
}

// questionColumns are the columns of graph_tuples the inserted question trigger's when clause
// compares, in the order it names them, each with the one value it compares the column to: the
// trigger runs for a row only where every column holds its value.
var questionColumns = [...]struct{ name, value string }{{"kind", "copied_from"}, {"to_kind", "ask"}}

// questionTuplesQuery, Catalog read 10, reads by a table's oid the names of its enabled triggers,
// as Catalog read 8 names them, the definition of each, in the same order, and whether its columns
// kind and to_kind both compare by a deterministic collation. pg_get_triggerdef prints a function's
// name with its schema where the search_path would not find it without one, so the read runs in the
// census's transaction, under the search_path the census resolves every name under. It reads the
// trigger by the catalog's own snapshot, which can be newer than the transaction's, and answers
// null for a trigger dropped since; the read gives that as an empty text, which is no definition
// the census holds. A column of no collation, or one the table does not have, reads as not
// deterministic. It resolves no name.
const questionTuplesQuery = `with defined as (
		select t.tgname::text as name, coalesce(pg_get_triggerdef(t.oid), '') as definition
		from pg_trigger t
		where t.tgrelid = $1::oid and not t.tgisinternal and t.tgenabled <> 'D'
	)
	select coalesce((select array_agg(name order by name) from defined), '{}'),
		coalesce((select array_agg(definition order by name) from defined), '{}'),
		coalesce((select count(*) = 2 and bool_and(c.collisdeterministic) from pg_attribute a
			join pg_collation c on c.oid = a.attcollation
			where a.attrelid = $1::oid and a.attname in ('kind', 'to_kind') and not a.attisdropped), false)`

// relationKindQuery, Catalog read 11, reads the relkind of the relation the name $1 resolves to,
// and its oid, by which Catalog read 8 reads the keys of a table an update writes (questionWrite):
// an empty text and 0 where the name resolves to none or Postgres refuses it. It resolves the
// name, so it reads only in the migration's catalog.
const relationKindQuery = `select coalesce((select c.relkind::text from pg_class c where c.oid = to_regclass($1)), ''),
	coalesce(to_regclass($1)::oid, 0::oid)`

// questionStatementsRule is what the proof's refusal of a statement of the migration says it is
// not, after the statement's place and kind (questionStatement).
const questionStatementsRule = "neither an insert of literal rows, an update by its primary key that sets columns to literals, nor a set or a reset of lock_timeout or statement_timeout, the only statements the census admits beside the question triggers"

// questionTriggersUnfired says why the census cannot prove that none of unreviewed, the enabled
// triggers of table, graph_tuples (found by oid), that are not on reviewedTriggers, runs for a row
// the migration writes, in words that follow a colon; "" where it proves it. touching holds the
// indexes in w.statements of the statements that touch the table, as the census reads touches
// (CensusTables, over each statement's own text), each a bounded insert or a bounded update
// (boundedWrites). The proof holds only where:
//
//   - each of unreviewed is one of questionTupleTriggers, defined exactly as that map holds it, as
//     Catalog read 10 reads the definitions before any pending migration applies;
//   - kind and to_kind each compare by a deterministic collation, under which two strings are equal
//     only where their bytes are, as Go compares them: under a nondeterministic one, 'Copied_From'
//     can equal 'copied_from'. Postgres alters the type of no column a trigger's when clause reads,
//     so a column's collation can change only where the triggers were made again after it did;
//   - the census reads the catalog for the migration (classifier.catalog): it resolves there the
//     names of the relations the migration writes and of the types and functions its literals
//     cast to and call, and an earlier pending migration that can change what a name resolves to
//     takes that catalog away;
//   - no earlier pending migration changes graph_tuples, a relation that a statement of the
//     migration names, or code the migration's writes can run (questionEarlier);
//   - and every statement of the migration is one the proof reads whole (questionStatement).
//
// The proof runs only after boundedWrites has refused every migration that does not parse, and
// voided (writeReading.voided, which Census sets) every migration that holds, or follows an
// earlier pending migration that holds, a statement off the keep-on list (takesLaterExemptions,
// listedKind) or a statement whose names the census cannot read, every migration that follows one
// that does not parse, and every migration that holds a set or a reset of any setting but
// lock_timeout and statement_timeout (catalogReadsOff). So it reads only statements of the kinds on
// that list, each of whose names the census reads, and sets and resets, of the migration and of
// each earlier pending one: an insert, an update, a delete, a lock table, a create trigger, index,
// table or view, a select without INTO, an alter table of a table or an index, a rename of a
// table's column, a drop of an index, a trigger, a function, a table or a view, and a create
// function or procedure in plpgsql or sql. A CALL, a DO block, a rule, a policy, an ALTER DOMAIN,
// an event trigger, a PREPARE and, in the migration, a set or a reset of any other setting are
// refused by voided, whose words name what the migration does and no statement's place.
//
// The census reads no function's body and no trigger's, so the proof admits no statement that can
// make a write it does not judge: one that names the table in a spelling the reader of touched
// tables misses, a function, a procedure, a trigger or a view that the migration or an earlier
// pending one makes or changes, and a write of another relation that is no bounded write of an
// ordinary table (questionWrite). Code the catalog holds before the pending migrations apply, a
// trigger, a rule, a default or a policy of an ordinary table a statement writes, and an operator
// that an unqualified = resolves to, a cast function and a type input function outside
// pg_catalog, which a bounded write's values and key can run, is code production runs already,
// and the census does not read it, as it reads it for no bounded-write admission.
func (w *writeReading) questionTriggersUnfired(table string, oid uint32, unreviewed []string, touching []int) (string, error) {
	var names, definitions []string
	var deterministic bool
	found, err := w.c.read(w.c.census, questionTuplesQuery, oid, &names, &definitions, &deterministic)
	if err != nil {
		return "", err
	}
	if !found {
		return "the census could not read the definitions of its triggers and the collations of kind and to_kind", nil
	}
	for _, trigger := range unreviewed {
		known, ok := questionTupleTriggers[trigger]
		if !ok {
			return trigger + " is not one of the triggers whose definitions the census holds a proof for", nil
		}
		var definition string
		if i := slices.Index(names, trigger); i >= 0 {
			definition = definitions[i]
		}
		if definition != known {
			return fmt.Sprintf("%s is defined as %s, not as 20261203165025_question_revisions_graph_tuples_triggers defines it", trigger, definition), nil
		}
	}
	if !deterministic {
		return "kind or to_kind compares by a nondeterministic collation", nil
	}
	if w.c.catalog == nil {
		return "an earlier pending migration can change what a name resolves to, so the census cannot resolve the names the migration writes and calls", nil
	}
	if len(w.earlier) > 0 {
		// The relations that a statement of the migration names, but table, in order, so a refusal
		// names the same one on every census: no earlier pending migration may change them
		// (questionEarlier).
		var named []string
		for _, s := range w.statements {
			for _, relation := range s.names.relations {
				if relation.Relname != table && !slices.Contains(named, relation.Relname) {
					named = append(named, relation.Relname)
				}
			}
		}
		slices.Sort(named)
		for _, earlier := range w.earlier {
			if why, err := w.questionEarlier(earlier.Migration, table, named); err != nil || why != "" {
				return why, err
			}
		}
	}
	for i, s := range w.statements {
		if why, err := w.questionStatement(i+1, s, table, slices.Contains(touching, i)); err != nil || why != "" {
			return why, err
		}
	}
	return "", nil
}

// questionStatement says why statement n of the migration, s, counted from 1, is none the proof
// reads whole, in words that follow a colon; "" where it is one. touches says whether the census's
// reader of touched tables reads s as a touch of table, so that boundedWrites judged it a bounded
// insert or update of the table.
//
// No statement that does not touch table may name it in its parse tree, in any schema or none,
// quoted or not (questionNames). The reader of touched tables matches a name by its text, so a
// spelling it does not read as the table (public . graph_tuples, public."graph_tuples") would
// leave a write of the table unjudged, while the parse tree names the table however the statement
// spells it, in a WITH, a subquery, a DROP or as the table a write writes. The proof compares
// names and resolves none, so it refuses table in another schema too, which only refuses more.
//
// The proof reads these whole: an insert or an update that is a write it judges (questionWrite),
// and a SET or a RESET of lock_timeout or statement_timeout (timeoutSetting), which bounds how
// long a statement waits or runs. Every other statement it reads is refused, naming its place and
// its kind.
func (w *writeReading) questionStatement(n int, s statement, table string, touches bool) (string, error) {
	if spelling, ok := questionNames(s, table); ok && !touches {
		return fmt.Sprintf("statement %d of the migration names %s as %s, which the census's reader of touched tables does not read as a touch of the table, so the census judges nothing that statement does to the table", n, table, spelling), nil
	}
	switch s.node {
	case "VariableSetStmt":
		if timeoutSetting(s.tree.GetVariableSetStmt().GetName()) {
			return "", nil
		}
	case "InsertStmt", "UpdateStmt":
		why, err := w.questionWrite(s, table)
		if err != nil || why == "" {
			return "", err
		}
		return fmt.Sprintf("statement %d of the migration %s", n, why), nil
	}
	return fmt.Sprintf("statement %d of the migration (%s) is %s", n, statementKind(s.node), questionStatementsRule), nil
}

// questionWrite says why s, an insert or an update of the migration or of an earlier pending
// migration, is no write the proof reads whole, in words that follow the statement's place
// ("statement 2 of the migration "); "" where it is one. The proof reads these whole:
//
//   - an insert into table, graph_tuples, that is a bounded insert of it (boundedInsert), none of
//     whose rows graph_tuples_question_revisions_inserted runs for (questionRowsUnfired). An
//     update of table is not one: graph_tuples_question_revisions_changed runs for an update by
//     the rows it meets, whose old values the census does not read. A write whose relation is
//     table in another schema is read as a write of table, which only refuses more;
//   - a bounded write of an ordinary table (relkind r, Catalog read 11) that the migration's
//     catalog holds: a bounded insert into it, or a bounded update of it by its primary key
//     (boundedUpdate), whose keys Catalog read 8 reads by the oid Catalog read 11 finds.
//
// A write into a view runs the view's rules or its INSTEAD OF triggers, or writes the table under
// it, and a partitioned or a foreign table hands its rows on to a partition or to another server,
// none of which the census reads. The catalog is the one before the pending migrations apply, so a
// table only a pending migration creates resolves to none. A bounded write names no relation but
// the one it writes, and its values and the key values of its WHERE clause are literals: no
// operator but the unqualified = or IN its WHERE clause compares each bare key column with
// (keyRows), no cast but of a constant to a type admittedType admits, which refuses a domain, and
// no call but of a function of pg_catalog with no argument (admittedCall). An insert's conflict
// target only names an arbiter index, which Postgres evaluates on no row. A bounded update sets no
// column of the key and no column a foreign key references, so it starts no ON UPDATE action of a
// foreign key, which would write a table the census does not judge.
func (w *writeReading) questionWrite(s statement, table string) (string, error) {
	insert, update := s.tree.GetInsertStmt(), s.tree.GetUpdateStmt()
	relation := update.GetRelation()
	if insert != nil {
		relation = insert.GetRelation()
	}
	if relation.GetRelname() == table {
		if insert == nil {
			return "updates " + table + ", and an update is no insert", nil
		}
		why, err := w.boundedInsert(insert, table)
		if err == nil && why == "" {
			why = questionRowsUnfired(insert)
		}
		if err != nil || why == "" {
			return "", err
		}
		return "inserts into " + table + ", and " + why, nil
	}
	name := rangeVarOf(relation).sanitized()
	var relkind string
	var oid uint32
	found, err := w.c.read(w.c.catalog, relationKindQuery, name, &relkind, &oid)
	if err != nil {
		return "", err
	}
	if !found || relkind != "r" {
		return fmt.Sprintf("names %s, %s, where the census admits beside the question triggers only an ordinary table the database holds before the pending migrations apply", name, relationKind(relkind)), nil
	}
	var why string
	if insert != nil {
		why, err = w.boundedInsert(insert, writtenName(relation))
	} else {
		var facts boundedTable
		facts, found, err = w.boundedTableOf(oid)
		switch {
		case err != nil:
		case !found:
			why = "the census could not read its keys, rules and row-level security"
		default:
			why, err = w.boundedUpdate(update, writtenName(relation), facts)
		}
	}
	if err != nil || why == "" {
		return "", err
	}
	return fmt.Sprintf("writes %s, and %s", name, why), nil
}

// relationKind says what a relation of relkind is, as questionWrite's refusal names it, in words
// that follow the relation's name.
func relationKind(relkind string) string {
	switch relkind {
	case "":
		return "which resolves to no relation"
	case "v":
		return "a view"
	case "m":
		return "a materialized view"
	case "f":
		return "a foreign table"
	case "p":
		return "a partitioned table"
	}
	return "a relation of relkind " + relkind
}

// questionNames says how statement s names table, a relation of any schema or none, quoted or
// not, as its parse tree gives the name: as a RangeVar (treeNamesOf), or in a DROP, whose objects
// the tree holds as names of strings, a DROP TRIGGER's or a DROP RULE's table among them, and no
// RangeVar. Any part of a dropped object's name that is table counts, the name of a schema among
// them, which only refuses more, and the spelling is the object's whole name.
func questionNames(s statement, table string) (string, bool) {
	if i := slices.IndexFunc(s.names.relations, func(r rangeVar) bool { return r.Relname == table }); i >= 0 {
		return s.names.relations[i].sanitized(), true
	}
	if s.node != "DropStmt" {
		return "", false
	}
	for _, object := range s.tree.GetDropStmt().GetObjects() {
		parts := []*pg_query.Node{object}
		switch {
		case object.GetList() != nil:
			parts = object.GetList().GetItems()
		case object.GetObjectWithArgs() != nil:
			parts = object.GetObjectWithArgs().GetObjname()
		case object.GetTypeName() != nil:
			parts = object.GetTypeName().GetNames()
		}
		if name := names(parts); slices.Contains(name, table) {
			return name.Sanitize(), true
		}
	}
	return "", false
}

// questionEarlier says why earlier, a pending migration that applies before this one, changes
// what the migration's writes meet, in words that follow a colon; "" where it does not. named are
// the relations that a statement of the migration names, but table, by name, sorted. The census
// reads graph_tuples' triggers and columns, and resolves every name, in the catalog as it stands
// before any pending migration applies, and it reads no function's or trigger's body, nor a
// default or a check, so a statement of an earlier pending migration moves what the proof reads
// where it:
//
//   - names table or a relation of named in its parse tree, in any schema or none, quoted or not
//     (questionNames), and is no insert or update the proof reads whole (questionWrite), as it
//     reads a write of the migration's own. For table, that refuses a rename of kind and to_kind,
//     which the when clauses read by number, a foreign key ON UPDATE CASCADE, by which an update
//     of the table it references updates graph_tuples, and a view over the table, which a write
//     into the view writes through. For a relation of named, it refuses a default, a check or a
//     trigger of the relation, which a write of the migration runs for each row, row-level
//     security, whose policies an update runs for each row it meets, a foreign key of another
//     table that references it ON UPDATE CASCADE, and a create or a drop of it;
//   - or makes or changes code a write of the migration can run (codeChange).
//
// A table that a write of the migration reaches only through a foreign key the catalog holds is
// not in named: a bounded update sets no column a foreign key references, so no ON UPDATE action
// writes that table.
//
// voided refuses a migration after one that does not parse before the proof runs
// (questionTriggersUnfired), so earlier parses; a migration parseStatements does not read is
// refused here all the same, since the proof holds only where it reads every statement.
func (w *writeReading) questionEarlier(earlier Migration, table string, named []string) (string, error) {
	statements, ok := parseStatements(earlier.SQL)
	if !ok {
		return fmt.Sprintf("the earlier pending migration %s, which applies before %s, does not parse, so the census cannot read what it changes", earlier.Name, w.migration), nil
	}
	at := func(j int) string {
		return fmt.Sprintf("statement %d of the earlier pending migration %s, which applies before %s,", j+1, earlier.Name, w.migration)
	}
	for j, s := range statements {
		relation := table
		spelling, ok := questionNames(s, table)
		for _, name := range named {
			if ok {
				break
			}
			relation = name
			spelling, ok = questionNames(s, name)
		}
		switch {
		case !ok:
			if does := codeChange(s); does != "" {
				return fmt.Sprintf("%s %s, whose code a write of the migration can run while the census does not read it", at(j), does), nil
			}
		case s.node == "InsertStmt" || s.node == "UpdateStmt":
			why, err := w.questionWrite(s, table)
			if err != nil {
				return "", err
			}
			if why != "" {
				return at(j) + " " + why, nil
			}
		default:
			return fmt.Sprintf("%s names %s as %s, and an earlier pending migration may name it only in an insert or an update the proof reads whole: %s is not one", at(j), relation, spelling, statementKind(s.node)), nil
		}
	}
	return "", nil
}

// enabledCode names, by ALTER TABLE's subcommand, the object each one enables or disables, a
// trigger or a rule: a trigger or a rule that was disabled runs once it is enabled, and one
// enabled for replication or always runs under a session_replication_role it skipped.
var enabledCode = map[pg_query.AlterTableType]string{
	pg_query.AlterTableType_AT_EnableTrig:        "a trigger",
	pg_query.AlterTableType_AT_EnableAlwaysTrig:  "a trigger",
	pg_query.AlterTableType_AT_EnableReplicaTrig: "a trigger",
	pg_query.AlterTableType_AT_DisableTrig:       "a trigger",
	pg_query.AlterTableType_AT_EnableTrigAll:     "a trigger",
	pg_query.AlterTableType_AT_DisableTrigAll:    "a trigger",
	pg_query.AlterTableType_AT_EnableTrigUser:    "a trigger",
	pg_query.AlterTableType_AT_DisableTrigUser:   "a trigger",
	pg_query.AlterTableType_AT_EnableRule:        "a rule",
	pg_query.AlterTableType_AT_EnableAlwaysRule:  "a rule",
	pg_query.AlterTableType_AT_EnableReplicaRule: "a rule",
	pg_query.AlterTableType_AT_DisableRule:       "a rule",
}

// codeChange says what statement s, of an earlier pending migration, makes or changes of the code
// a write of the migration can run while the census reads none of it, in words that follow the
// statement; "" where it changes none: a create or a replace of a view, whose query and rules a
// write into the view runs, of a function or a procedure, whose body a call, a trigger or a rule
// runs, and of a trigger, which a write of its table runs; and an ALTER TABLE that enables or
// disables a trigger or a rule (enabledCode). The proof reads only statements of the keep-on list
// (questionTriggersUnfired), so these are all the forms it meets: a rule, an event trigger, an
// ALTER of a view, a function, a procedure, a trigger or a domain, and a rename or a move of one
// of them, are off the list, and voided refuses the migration after one before the proof runs.
func codeChange(s statement) string {
	switch s.node {
	case "ViewStmt":
		return "creates or replaces a view"
	case "CreateFunctionStmt":
		if s.tree.GetCreateFunctionStmt().GetIsProcedure() {
			return "creates or replaces a procedure"
		}
		return "creates or replaces a function"
	case "CreateTrigStmt":
		return "creates or replaces a trigger"
	case "AlterTableStmt":
		for _, item := range s.tree.GetAlterTableStmt().GetCmds() {
			if object, ok := enabledCode[item.GetAlterTableCmd().GetSubtype()]; ok {
				return "enables or disables " + object
			}
		}
	}
	return ""
}

// questionRowsUnfired says why the census cannot prove that graph_tuples_question_revisions_inserted
// runs for no row of insert, a bounded insert into graph_tuples (boundedInsert), in words that
// follow "and"; "" where it proves it. The words name no statement: the insert can be of the
// migration or of an earlier pending one, and questionWrite's caller names the statement and its
// migration. The insert must name kind and to_kind in its column list, since a column the list
// leaves out takes its default, which the census does not read, and each row must give each of
// them as a bare string constant (bareString), read by the column list's place of the column,
// never by the place another migration gives it. A row whose kind is copied_from and whose to_kind
// is ask is one the trigger runs for. Rows are counted from 1.
func questionRowsUnfired(insert *pg_query.InsertStmt) string {
	var columns []string
	for _, col := range insert.GetCols() {
		columns = append(columns, col.GetResTarget().GetName())
	}
	var places [len(questionColumns)]int
	for i, column := range questionColumns {
		if places[i] = slices.Index(columns, column.name); places[i] < 0 {
			return "its column list names no " + column.name
		}
	}
	for r, row := range insert.GetSelectStmt().GetSelectStmt().GetValuesLists() {
		values := row.GetList().GetItems()
		if len(values) != len(columns) {
			return fmt.Sprintf("its row %d gives %d values for the %d columns its column list names", r+1, len(values), len(columns))
		}
		runs := true
		for i, column := range questionColumns {
			value, ok := bareString(values[places[i]])
			if !ok {
				return fmt.Sprintf("its row %d gives %s as something other than a bare string constant", r+1, column.name)
			}
			runs = runs && value == column.value
		}
		if runs {
			return fmt.Sprintf("its row %d is a copied_from tuple to an ask, which graph_tuples_question_revisions_inserted runs for", r+1)
		}
	}
	return ""
}

// bareString reads value as a string constant with no cast and no COLLATE, whose type Postgres
// takes from the column it fills: an A_Const of the constant allow-list (aConst) that holds a
// string. ok is false for any other value, NULL among them, and for a cast, which can change the
// string: Postgres truncates 'copied_fromX'::varchar(11) to copied_from.
func bareString(value *pg_query.Node) (string, bool) {
	c := value.GetAConst()
	if _, ok := aConst(c); !ok || c.GetSval() == nil {
		return "", false
	}
	return c.GetSval().GetSval(), true
}
