package pgmigrate

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	pg_query "github.com/pganalyze/pg_query_go/v6"
)

// catalogOnlyStatements are the statement kinds a migration may be made of and still be exempt
// from CensusTableLimit, keyed by the parse node Postgres's own grammar gives each, each node's
// function answering the word the report names the statement by, or "" where a statement of that
// node is not one of these kinds. The command itself changes only the system catalog or the
// transaction's own settings, or takes a lock, and reads no existing row of a table, so the time
// it holds its lock does not grow with the table:
//
//   - create function (or procedure, with or without or replace), in plpgsql or sql only
//     (catalogOnlyFunction): creating one writes pg_proc and has the language's validator check
//     the body, which for plpgsql parses it and for sql analyzes its queries, taking at most
//     ACCESS SHARE on the tables they name and reading none of their rows. A function in any other
//     language is not exempt: creating a C function loads its library, which can run any code;
//   - create trigger, of any form: it takes SHARE ROW EXCLUSIVE on its table and writes
//     pg_trigger, and the trigger runs only on later writes, never on the rows already there;
//   - drop trigger, drop function, drop index and drop table, with RESTRICT, which is the default
//     (catalogOnlyDrop): dropping a trigger writes pg_trigger, dropping a function writes pg_proc,
//     dropping an index deletes its pg_class and pg_index rows and unlinks its storage with them,
//     and dropping a table does the same for the table, its indexes and its TOAST; none of the four
//     reads a row of a table, so the time the statement holds its lock does not grow with the
//     table. The lock is not the argument for it: drop trigger and drop index both take ACCESS
//     EXCLUSIVE on the table where create trigger takes SHARE ROW EXCLUSIVE, and what the limit is
//     about is how long a lock is held, not which lock it is. catalogOnlyAlterTable below admits
//     DROP CONSTRAINT RESTRICT on the same reading, and that form drops the constraint's backing
//     index as part of its work. A drop with cascade is not exempt: what it drops besides the
//     object it names is not in the statement, so the census cannot read which objects a cascade
//     reaches, and the exemption is an argument about the statement the census can read. drop
//     procedure is left out for the one reason that no migration of this repository drops a
//     procedure;
//   - set and reset (VariableSetStmt), local or session, set role included: a run-time parameter,
//     which takes no lock, reads no row and names no table, so it cannot make a migration's lock
//     window grow with any table, and the other statements are still held to the kinds above.
//     A migration that bounds its own lock wait sets lock_timeout
//     (0066_asks_handed_back_reply_fkey, 20261101182522_search_term_queue_triggers), and that
//     line must not be what costs it an exemption the rest of its statements earn. A set or a
//     reset of any setting but lock_timeout and statement_timeout takes the catalog reads away
//     (catalogReadsOff): such a setting can change what the migration's names resolve to, as
//     search_path does, or how the server reads the text of a later migration;
//   - alter table, of a table, with only the subcommands catalogOnlyAlterTable admits;
//   - rename column, of a table (catalogOnlyRename): it rewrites the column's pg_attribute row,
//     and no row of the table stores a column's name;
//   - create table, without INHERITS or PARTITION OF (catalogOnlyCreateTable): the new table
//     holds no row;
//   - create index, on a table the same migration creates (catalogOnlyIndex): the build reads the
//     rows of that table, which has none yet;
//   - create view, with or without or replace, recursive or not: it writes the view's pg_class and
//     pg_rewrite rows and analyzes its query, taking ACCESS SHARE on the tables the query names
//     and reading none of their rows; the query runs only when the view is read;
//   - lock table, in any mode: it takes a lock and reads no row. The lock is held to the end of
//     the migration, whose every other statement must be one of these kinds for it to be exempt,
//     so the time it is held does not grow with the table either, and the runner's lock_timeout
//     bounds its wait as it bounds every statement's.
//
// CREATE TABLE … AS and CREATE MATERIALIZED VIEW parse as CreateTableAsStmt, and SELECT … INTO as
// SelectStmt: each fills a table with the rows its query reads, and neither node is here.
//
// An event trigger on these commands runs code of its own when they run, so Census does not apply
// the exemption where one is enabled (ddlEventTriggers), or after a pending migration that can
// create or enable one that the census does not see, or that the census cannot parse
// (takesLaterExemptions, tableSizeExemption). Adding a kind is a reviewed edit with the same
// argument for it; a kind that can scan or rewrite (an index on an existing table, other alter
// table forms, a DO block, any DML) never belongs here. A marked concurrent index build has a
// separate size exception in Census: it scans rows without holding off ordinary writes, which is
// not catalog-only work. A bounded write, an insert of literal rows or an update of rows by their
// primary key (boundedWrites), has one too: it reads and writes only the rows it names, at a cost
// that does not grow with the table, which is not catalog-only work either. A marked concurrent
// drop of an index takes neither: it is the drop index above (catalogOnlyDrop).
var catalogOnlyStatements = map[string]func(c *classifier, node *pg_query.Node) (kind string, err error){
	"CreateFunctionStmt": (*classifier).catalogOnlyFunction,
	"CreateTrigStmt":     always("create trigger"),
	"DropStmt":           (*classifier).catalogOnlyDrop,
	"VariableSetStmt":    always("set"),
	"AlterTableStmt":     (*classifier).catalogOnlyAlterTable,
	"RenameStmt":         (*classifier).catalogOnlyRename,
	"CreateStmt":         (*classifier).catalogOnlyCreateTable,
	"IndexStmt":          (*classifier).catalogOnlyIndex,
	"ViewStmt":           always("create view"),
	"LockStmt":           always("lock table"),
}

// classifier is what tableSizeExemption holds while it judges the statements of one migration, in
// order.
type classifier struct {
	ctx context.Context
	// census is the census's transaction, nil only where a unit test gives none, each catalog read
	// running in a savepoint of its own (read). The classifier reads in it whether a relation that
	// a statement names is of pg_catalog or reads one, and whether its rules call set_config
	// (catalogRelation), whether or not catalog below is nil: that read finds every relation of the
	// name's last part, in every schema, so it does not depend on what the name resolves to.
	census pgx.Tx
	// catalogRelations holds the successful answers of Catalog read 7, by relation name. The
	// classifiers of one Census call share it (Census says why). It is nil where the classifier
	// reads every name, as in a unit test.
	catalogRelations map[string]catalogRelationAnswer
	// catalog is the census's transaction where the classifier may read what the migration's
	// names resolve to; nil where Census gives the migration no catalog, or where the migration's
	// own statements forbid reading it (catalogReadsOff).
	catalog pgx.Tx
	// created names each table that a CREATE TABLE of the migration, written without IF NOT
	// EXISTS, has created so far, as the statement writes it (catalogOnlyIndex).
	created []rangeVar
}

// always admits every statement of a node as kind.
func always(kind string) func(*classifier, *pg_query.Node) (string, error) {
	return func(*classifier, *pg_query.Node) (string, error) { return kind, nil }
}

// catalogOnlyFunction names a create function's kind, "create function", when its parse node
// names plpgsql or sql as its language, or names none and has an SQL-standard body (begin
// atomic, return), which is sql; "" for any other language and for a node it cannot read.
func (*classifier) catalogOnlyFunction(node *pg_query.Node) (string, error) {
	function := node.GetCreateFunctionStmt()
	language := ""
	for _, option := range function.GetOptions() {
		element := option.GetDefElem()
		if element.GetDefname() == "language" {
			arg := element.GetArg().GetString_()
			if arg == nil {
				return "", nil
			}
			language = strings.ToLower(arg.GetSval())
		}
	}
	switch language {
	case "plpgsql", "sql":
		return "create function", nil
	case "":
		if function.GetSqlBody() != nil {
			return "create function", nil
		}
	}
	return "", nil
}

// catalogOnlyDrop names a drop's kind as the report names it, "drop trigger", "drop function",
// "drop index" or "drop table", and answers "" for a drop of anything else (a view, a schema, a
// procedure), for a drop with cascade, and for a node it cannot read. catalogOnlyStatements
// argues all four. A concurrent drop is not singled out: it does the same catalog work, and the
// time it holds its lock does not grow with the table either. Only a non-transactional migration
// can hold one, since Postgres refuses CONCURRENTLY inside the transaction a migration runs in,
// and such a migration holds it alone, as one DROP INDEX CONCURRENTLY IF EXISTS of one index
// (concurrentIndex). Its lock is SHARE UPDATE EXCLUSIVE on the table where a plain drop index takes
// ACCESS EXCLUSIVE, and its waits run under the index build's bound (lockBoundOf); neither changes
// what the exemption argues. The runner also issues a DROP INDEX CONCURRENTLY of its own, to clear
// the invalid index a failed build left behind (nontransactional.go), but that statement is the
// runner's and stands in no migration the census parses.
func (*classifier) catalogOnlyDrop(node *pg_query.Node) (string, error) {
	drop := node.GetDropStmt()
	if drop.GetBehavior() != pg_query.DropBehavior_DROP_RESTRICT {
		return "", nil
	}
	switch drop.GetRemoveType() {
	case pg_query.ObjectType_OBJECT_TRIGGER:
		return "drop trigger", nil
	case pg_query.ObjectType_OBJECT_FUNCTION:
		return "drop function", nil
	case pg_query.ObjectType_OBJECT_INDEX:
		return "drop index", nil
	case pg_query.ObjectType_OBJECT_TABLE:
		return "drop table", nil
	}
	return "", nil
}

// catalogOnlyAlterTable answers "alter table" for an ALTER TABLE each of whose subcommands is one
// of these, which change only the catalog and read no existing row, and "" for any other:
//
//   - DROP CONSTRAINT and DROP COLUMN, with RESTRICT: removing a constraint deletes its catalog
//     rows, and its backing index with them, and removing a column marks it dropped in
//     pg_attribute, each row keeping the column's bytes until it is next written. CASCADE drops
//     objects the statement does not name, as catalogOnlyStatements says of a drop;
//   - ADD CONSTRAINT … NOT VALID, of a CHECK or a FOREIGN KEY: Postgres records the constraint and
//     tests no existing row, of the table or of the table a foreign key references; VALIDATE
//     CONSTRAINT, which is not admitted, does that later;
//   - ADD COLUMN, of a column catalogOnlyColumn admits;
//   - ALTER COLUMN … SET DEFAULT, of any expression, and ALTER COLUMN … DROP DEFAULT: a column's
//     default applies to the rows inserted later, so neither touches a row there is;
//   - ALTER COLUMN … DROP NOT NULL, which removes the constraint and checks nothing;
//   - ALTER COLUMN … DROP EXPRESSION, which makes a stored generated column a plain one that keeps
//     the values it stored; PostgreSQL 18 refuses it on a virtual generated column, whose values
//     are stored nowhere.
//
// Every other subcommand is refused: SET NOT NULL scans the table for nulls, ALTER COLUMN TYPE
// rewrites it, and VALIDATE CONSTRAINT and a validated ADD CONSTRAINT scan it. Each admitted
// subcommand still takes ACCESS EXCLUSIVE briefly, bounded by the runner's lock_timeout.
//
// The statement must alter a table (objtype OBJECT_TABLE). ALTER TYPE … ADD ATTRIBUTE and ALTER
// FOREIGN TABLE parse as this node too, as do ALTER VIEW, ALTER MATERIALIZED VIEW (objtype
// OBJECT_MATVIEW), ALTER INDEX and ALTER SEQUENCE. The census sizes neither a type nor a foreign
// table, so admitting them serves nothing, and ALTER TYPE alters a type, which takes the catalog
// reads away from every later migration (catalogReadsOff).
func (c *classifier) catalogOnlyAlterTable(node *pg_query.Node) (string, error) {
	alter := node.GetAlterTableStmt()
	if alter.GetObjtype() != pg_query.ObjectType_OBJECT_TABLE || len(alter.GetCmds()) == 0 {
		return "", nil
	}
	for _, item := range alter.GetCmds() {
		cmd := item.GetAlterTableCmd()
		switch cmd.GetSubtype() {
		case pg_query.AlterTableType_AT_DropConstraint, pg_query.AlterTableType_AT_DropColumn:
			if cmd.GetBehavior() != pg_query.DropBehavior_DROP_RESTRICT {
				return "", nil
			}
		case pg_query.AlterTableType_AT_AddConstraint:
			constraint := cmd.GetDef().GetConstraint()
			if constraint == nil || !constraint.GetSkipValidation() ||
				constraint.GetContype() != pg_query.ConstrType_CONSTR_CHECK && constraint.GetContype() != pg_query.ConstrType_CONSTR_FOREIGN {
				return "", nil
			}
		case pg_query.AlterTableType_AT_AddColumn:
			if admitted, err := c.catalogOnlyColumn(cmd.GetDef().GetColumnDef()); err != nil || !admitted {
				return "", err
			}
		case pg_query.AlterTableType_AT_ColumnDefault, pg_query.AlterTableType_AT_DropNotNull, pg_query.AlterTableType_AT_DropExpression:
		default:
			return "", nil
		}
	}
	return "alter table", nil
}

// catalogOnlyColumn admits an added column, a ColumnDef node, that Postgres adds in the catalog
// alone. PostgreSQL 18's ATExecAddColumn (tablecmds.c) rewrites the table for a volatile default,
// an identity column, a stored generated column and a domain with constraints, and scans it for a
// NOT NULL that no stored default fills; a CHECK scans it, a UNIQUE or a PRIMARY KEY builds an
// index over its rows, and a REFERENCES on a column with a DEFAULT clause checks every row. For
// any other column Postgres writes only the catalog, whatever the type, and stores a non-null
// default as the value every existing row reads. The column is admitted when each check below
// holds, and each says why it is there. admittedType judges every type the statement names, the
// column's and the one its default casts to, and admittedCall judges every function its default
// calls.
func (c *classifier) catalogOnlyColumn(def *pg_query.ColumnDef) (bool, error) {
	// COLLATE, STORAGE and COMPRESSION change only what the catalog says of the column. Any other
	// field refuses it (the added-column allow-list), so that a field a later libpg_query adds to
	// the grammar is refused until someone reads it. In the raw tree NOT NULL, DEFAULT, REFERENCES,
	// CHECK, UNIQUE, PRIMARY KEY, identity, a generated expression and an explicit NULL all arrive
	// as entries of constraints, and raw_default, is_not_null, identity and generated stay empty.
	if !addedColumnFields.admits(def.ProtoReflect()) {
		return false, nil
	}
	var notNull, foreign, attribute bool
	var columnDefault *defaultParts
	for _, item := range def.GetConstraints() {
		constraint := item.GetConstraint()
		switch constraint.GetContype() {
		case pg_query.ConstrType_CONSTR_NOTNULL:
			notNull = true
		case pg_query.ConstrType_CONSTR_DEFAULT:
			// Postgres refuses a column with two defaults, so a second one is not read.
			if columnDefault != nil {
				return false, nil
			}
			parts, ok, err := c.defaultPartsOf(constraint.GetRawExpr())
			if err != nil || !ok {
				return false, err
			}
			columnDefault = &parts
		case pg_query.ConstrType_CONSTR_FOREIGN:
			foreign = true
		case pg_query.ConstrType_CONSTR_ATTR_DEFERRABLE, pg_query.ConstrType_CONSTR_ATTR_NOT_DEFERRABLE, pg_query.ConstrType_CONSTR_ATTR_DEFERRED, pg_query.ConstrType_CONSTR_ATTR_IMMEDIATE:
			attribute = true
		default:
			// CHECK, UNIQUE, PRIMARY KEY, EXCLUDE, identity and a generated expression read or
			// rewrite the table, as above. An explicit NULL reads nothing, but no other column
			// constraint is admitted beside NOT NULL, DEFAULT, and REFERENCES with its DEFERRABLE
			// and INITIALLY clauses.
			return false, nil
		}
	}
	// A DEFERRABLE or an INITIALLY clause belongs to the REFERENCES it follows.
	if attribute && !foreign {
		return false, nil
	}
	// Postgres skips the check of an added column's foreign key only when the column has no
	// DEFAULT clause at all: with DEFAULT NULL too it checks the key against every row.
	if foreign && columnDefault != nil {
		return false, nil
	}
	// Postgres checks the column for nulls only when its default gave it no non-null value to
	// store: with no default, or with a null constant, it scans the table. A pg_catalog function
	// that returns null at run time (inet_client_addr()) passes here, and Postgres then fails on
	// the first row and the migration rolls back: a failed deploy, not a long lock.
	if notNull && (columnDefault == nil || columnDefault.null) {
		return false, nil
	}
	columnType, ok, err := c.admittedType(def.GetTypeName())
	if err != nil || !ok {
		return false, err
	}
	if columnDefault == nil {
		return true, nil
	}
	// Postgres can put a cast of its own between the default and the column (int8(int4) puts 0
	// into a bigint), and a volatile cast function makes it rewrite the table. Every cast to the
	// column's type, to the type the default casts to, or to the element type of either, is read:
	// a superset of the casts Postgres can choose, which refuses nothing in a stock PostgreSQL 18,
	// none of whose cast functions is volatile. Where the default casts nothing, or a type has no
	// element type, the oid read is 0, which no cast targets. The input and output functions an
	// I/O conversion calls are not read: none of a stock PostgreSQL 18 is volatile, and only a
	// superuser can make a base type with functions of its own in C.
	var volatileCast bool
	found, err := c.read(c.catalog, volatileCastQuery, []uint32{columnType.oid, columnType.elem, columnDefault.cast.oid, columnDefault.cast.elem}, &volatileCast)
	return found && !volatileCast, err
}

// defaultParts are what catalogOnlyColumn reads of a default defaultPartsOf admits: the type its
// cast names, as Catalog read 1 finds it, zero where the default casts nothing, and whether the
// default is a null constant, cast or not.
type defaultParts struct {
	cast catalogType
	null bool
}

// defaultPartsOf reads a default's raw expression into its parts, ok false where it is not built
// from the four kinds of parts Postgres stores as a value of the catalog in place of a rewrite:
//
//   - a constant, or an ARRAY[…] of constants (constant);
//   - a cast of one of those: a TypeCast whose arg is a constant and whose type admittedType
//     admits. A cast of a cast, or of a function, is refused: no default a migration ships casts
//     anything but a constant, and the cast's own function would be one more to judge;
//   - a SQL value function, of any op: current_timestamp, current_date, localtimestamp,
//     current_user, session_user and the like, each stable;
//   - a call with no arguments: a FuncCall holding no key but funcname, funcformat and location,
//     so no argument, *, DISTINCT, VARIADIC, ORDER BY, FILTER or OVER, of a function
//     admittedCall admits.
//
// Anything else is refused: an operator (1 + 1), a column reference, a subquery, COALESCE and
// the like.
func (c *classifier) defaultPartsOf(expr *pg_query.Node) (parts defaultParts, ok bool, err error) {
	switch node := expr.GetNode().(type) {
	case nil:
		return parts, false, nil
	case *pg_query.Node_TypeCast:
		cast := node.TypeCast
		if parts.null, ok = constant(cast.GetArg()); !ok {
			return parts, false, nil
		}
		parts.cast, ok, err = c.admittedType(cast.GetTypeName())
		return parts, ok, err
	case *pg_query.Node_SqlvalueFunction:
		return parts, true, nil
	case *pg_query.Node_FuncCall:
		call := node.FuncCall
		if !defaultCallFields.admits(call.ProtoReflect()) {
			return parts, false, nil
		}
		ok, err = c.admittedCall(names(call.GetFuncname()))
		return parts, ok, err
	default:
		parts.null, ok = constant(expr)
		return parts, ok, nil
	}
}

// admittedType judges a type a statement names, a TypeName node: an added column's type
// (catalogOnlyColumn) or the type its default casts to (defaultPartsOf). It judges every type
// position, and nothing else resolves a type. It answers the type as Catalog read 1 finds it, ok
// true where the census admits it: the name typeNameOf reads is no serial name, it resolves in
// the catalog, and neither the type nor its element type is a domain or the row type of a
// relation.
func (c *classifier) admittedType(node *pg_query.TypeName) (t catalogType, ok bool, err error) {
	name, parts, ok := typeNameOf(node)
	if !ok {
		return t, false, nil
	}
	// PostgreSQL's transformColumnDefinition (parse_utilcmd.c) turns a column whose type name has
	// one part, spelled smallserial, serial2, serial, serial4, bigserial or serial8, into an
	// integer column with a sequence and a nextval default before it resolves any type, and that
	// volatile default rewrites the table. Catalog read 1 would resolve a type of that name where
	// one exists and admit the column, so the name alone refuses it, whatever the catalog holds.
	// Postgres compares the folded name with strcmp, so "Serial" and pg_catalog.serial stay type
	// names it resolves as it resolves any other. Postgres refuses a column of an array of such a
	// name (array of serial is not implemented), so the census refuses one too: the parts of
	// serial[] are the parts of serial. Postgres resolves a cast's type name as it resolves any
	// other, so the rule also refuses a cast to a type of one of these names that the checks below
	// would admit: that only refuses more, and no default a migration ships casts to one.
	if len(parts) == 1 && slices.Contains([]string{"smallserial", "serial2", "serial", "serial4", "bigserial", "serial8"}, parts[0]) {
		return t, false, nil
	}
	// Without the catalog no type is admitted, text included: an unqualified type name resolves
	// through the search_path, and a migration that sets its own can find a type of another schema
	// under the name (catalogReadsOff).
	if c.catalog == nil {
		return t, false, nil
	}
	// The type must resolve in the catalog as it stands before any pending migration applies: a
	// type an earlier pending migration creates is not there yet, and ships in an earlier release.
	found, err := c.read(c.catalog, typeQuery, name, &t.oid, &t.typtype, &t.elem, &t.relkind, &t.elemTyptype, &t.elemRelkind)
	if err != nil || !found {
		return t, false, err
	}
	// Every domain is refused, not only one with constraints, since that reads one field. So is
	// the row type of a table, a view, a materialized view, a foreign table or a partitioned table
	// (a relkind other than c). A pending DROP TABLE or DROP VIEW of that relation leaves the
	// catalog reads on (keepsReadsOn), and after it the name can resolve to a type of a later
	// schema of the search_path, which the census did not read. That type can be a domain with a
	// constraint, for which Postgres rewrites the table, or a type with a volatile cast from the
	// default, which Catalog read 3 did not read. The same drop can change what an array's element
	// type resolves to, so the element type is held to both rules too, and an array of a domain is
	// refused as the domain is, which only refuses more. An array's element type is never an
	// array (x[][] is x[]), so one level of element covers every array. A composite type made by
	// CREATE TYPE … AS (relkind c), an enum, a range, a base type and an array of one of these
	// are admitted.
	domainOrRowType := func(typtype, relkind string) bool { return typtype == "d" || relkind != "" && relkind != "c" }
	return t, !domainOrRowType(t.typtype, t.relkind) && !domainOrRowType(t.elemTyptype, t.elemRelkind), nil
}

// admittedCall judges every function a default calls with no argument (defaultPartsOf), name as
// the parser gives it. Postgres evaluates the default once, under the ACCESS EXCLUSIVE lock, and a
// function of another schema can read any table, where a function of pg_catalog with no argument
// reads none (now(), statement_timestamp()). A volatile one makes Postgres rewrite the table, to
// give each row a value of its own, and so does one that is no plain function returning one
// value. The call is admitted when each check below holds, and each says why it is there.
func (c *classifier) admittedCall(name pgx.Identifier) (bool, error) {
	// The name has one part, or two whose first is pg_catalog: a function of any other schema can
	// read any table.
	qualified := len(name) == 2 && name[0] == "pg_catalog"
	if len(name) != 1 && !qualified {
		return false, nil
	}
	// Without the catalog no call is admitted: an unqualified name resolves through the
	// search_path, and a migration that sets its own can find a function of another schema under
	// the name (catalogReadsOff).
	if c.catalog == nil {
		return false, nil
	}
	// The function of no argument the name resolves to is of pg_catalog, a plain function (prokind
	// f) that returns one value, and stable or immutable.
	var volatility, kind string
	var inCatalog, returnsSet, catalogFirst, shared bool
	found, err := c.read(c.catalog, functionQuery, name.Sanitize()+"()", &volatility, &inCatalog, &kind, &returnsSet, &catalogFirst, &shared)
	if err != nil || !found || !inCatalog || kind != "f" || returnsSet || volatility != "s" && volatility != "i" {
		return false, err
	}
	// Postgres searches pg_catalog alone for pg_catalog.f, so no function of another schema can
	// take the call, and the two checks below do not apply to it.
	if qualified {
		return true, nil
	}
	// PostgreSQL's call resolution (FuncnameGetCandidates, namespace.c) takes a function whose
	// arguments all have defaults as well as one with no argument, and of two candidates in
	// different schemas the one of the earlier schema of the search_path wins. to_regprocedure
	// finds only the signature of no argument, so with s1.now(a int default 0) and search_path
	// s1, pg_catalog, Catalog read 2 reads pg_catalog.now() and Postgres calls s1.now(0). A pending
	// CREATE FUNCTION leaves the catalog reads on, and it can create such a function, which the
	// census does not see. So pg_catalog must be the first schema of the census's search_path that
	// is not the temporary schema, which Postgres never searches for a function: pg_catalog's
	// candidate then wins over the candidate of every other schema, a pending migration's
	// included. Where two functions of pg_catalog could both take the call, Postgres finds it
	// ambiguous and refuses it: a failed migration, not a rewrite.
	if !catalogFirst {
		return false, nil
	}
	// No routine outside pg_catalog has the name, in any schema, whatever its arguments: the
	// census refuses every name that a function of another schema shares. That also covers a
	// runner whose search_path is not the census's, for every function there is before the
	// pending migrations apply.
	return !shared, nil
}

// constant says whether an expression is a constant a default may be or cast, an A_Const or an
// A_ArrayExpr whose every element is an A_Const, and whether it is a null A_Const. A nested array
// is refused.
func constant(expr *pg_query.Node) (null, ok bool) {
	switch node := expr.GetNode().(type) {
	case *pg_query.Node_AConst:
		return aConst(node.AConst)
	case *pg_query.Node_AArrayExpr:
		for _, element := range node.AArrayExpr.GetElements() {
			if _, ok := aConst(element.GetAConst()); !ok {
				return false, false
			}
		}
		return false, true
	}
	return false, false
}

// aConst reads an A_Const's fields: one of ival, fval, sval, bsval, boolval and isnull beside its
// location, ok false for any other field (the constant allow-list). The parser sets the arm that
// holds the value, and a getter on an unset arm answers the arm's zero value, so which arm is set
// is what is read, never its value: 0 sets ival and false sets boolval, each one more arm, not a
// value. isnull marks the null constant.
func aConst(c *pg_query.A_Const) (null, ok bool) {
	if !constantFields.admits(c.ProtoReflect()) {
		return false, false
	}
	return c.GetIsnull(), true
}

// catalogOnlyRename names a rename of a table's column, "rename column", and answers "" for any
// other rename. The census reads every pending migration against the database as it stands before
// any of them applies, and finds a table or an index by its name: after a pending migration
// renames a table, an index or a constraint, a later pending migration that names the new name
// finds nothing there, and its size and its lock holders are not read. A constraint rename counts,
// because Postgres renames a primary key's, a unique constraint's or an exclusion constraint's
// index with it. The census finds nothing by a column's name. The column must be a table's, as
// alter table must alter a table (catalogOnlyAlterTable): the census sizes no view, type or
// foreign table.
func (*classifier) catalogOnlyRename(node *pg_query.Node) (string, error) {
	rename := node.GetRenameStmt()
	if rename.GetRenameType() != pg_query.ObjectType_OBJECT_COLUMN || rename.GetRelationType() != pg_query.ObjectType_OBJECT_TABLE {
		return "", nil
	}
	return "rename column", nil
}

// catalogOnlyCreateTable names the create of a new table, "create table", and records the table
// for an index on it (catalogOnlyIndex). A new table holds no row, so creating it with its
// columns, its constraints, its LIKE clauses, which copy definitions and not rows, and its
// references to existing tables reads no existing row: Postgres checks no foreign key of a table
// it creates, since the table has no row, and locks the table a key references without reading
// it. INHERITS and PARTITION OF are not admitted: each joins the new table to an existing one, and
// PARTITION OF checks the rows of that table's default partition against the new bound. CREATE
// TABLE IF NOT EXISTS is admitted, since it creates the table or does nothing, but it records no
// table: where the table exists, an index after it is built on that table's rows.
func (c *classifier) catalogOnlyCreateTable(node *pg_query.Node) (string, error) {
	create := node.GetCreateStmt()
	if len(create.GetInhRelations()) > 0 || create.GetPartbound() != nil {
		return "", nil
	}
	if !create.GetIfNotExists() {
		c.created = append(c.created, rangeVarOf(create.GetRelation()))
	}
	return "create table", nil
}

// catalogOnlyIndex names an index on a table the same migration creates, "create index": the
// build reads the table's rows, and the new table has none. An earlier CREATE TABLE of the
// migration, written without IF NOT EXISTS, must name the table exactly as the index does, and
// the name must resolve to no relation in the census's transaction (Catalog read 4), so that it
// can resolve to nothing but the new table: Postgres looks an unqualified name up in the session's
// temporary schema and in pg_catalog before the schemas of the search_path, unless the
// search_path lists them, and a table of that name there would take the index. Without the
// catalog the census cannot see that, so the index is judged on size. A concurrent build is not
// admitted here: Postgres refuses one inside a transaction, and Census has an exception of its own
// for one (concurrentIndex).
func (c *classifier) catalogOnlyIndex(node *pg_query.Node) (string, error) {
	index := node.GetIndexStmt()
	relation := rangeVarOf(index.GetRelation())
	if index.GetConcurrent() || c.catalog == nil || !slices.Contains(c.created, relation) {
		return "", nil
	}
	var absent bool
	if found, err := c.read(c.catalog, tableAbsentQuery, relation.sanitized(), &absent); err != nil || !found || !absent {
		return "", err
	}
	return "create index", nil
}

// The classifier's catalog reads. Each read that resolves a name takes it with every part quoted
// (names, rangeVar.sanitized), so that Postgres resolves the parts the parser gave, folded or
// unquoted, and no others: to_regtype('Int4') resolves where to_regtype('"Int4"') does not.
// Catalog reads 5, 6 and 7 resolve no name: each compares one part, as the parser gave it, with
// the names of the catalog.
const (
	// typeQuery, Catalog read 1, resolves a type name: its oid, its typtype (d for a domain), its
	// element type (typelem, 0 where it has none, which no cast targets), and the relkind of the
	// relation whose row type it is, '' where it is none's; then the typtype of the element type
	// and the relkind of the relation whose row type that is, each '' where there is none. No row
	// means the name resolves to no type.
	typeQuery = `select t.oid, t.typtype, t.typelem, coalesce(c.relkind::text, ''), coalesce(e.typtype::text, ''), coalesce(ec.relkind::text, '')
		from pg_type t left join pg_class c on c.oid = t.typrelid
		left join pg_type e on e.oid = t.typelem left join pg_class ec on ec.oid = e.typrelid
		where t.oid = to_regtype($1)`
	// functionQuery, Catalog read 2, resolves a call of no arguments: its volatility, whether it
	// is of pg_catalog, its kind (f for a plain function) and whether it returns a set. It also
	// reads whether pg_catalog is the first schema of the census's search_path that is not a
	// temporary one (current_schemas(true) lists the schemas a lookup searches, in order, the
	// temporary one as pg_temp_N), and whether a routine outside pg_catalog has the function's
	// name. No row means the name resolves to no function.
	functionQuery = `select p.provolatile, p.pronamespace = 'pg_catalog'::regnamespace, p.prokind, p.proretset,
		coalesce((select s.nspname = 'pg_catalog' from unnest(current_schemas(true)) with ordinality s(nspname, ord)
			where not starts_with(s.nspname, 'pg_temp_') order by s.ord limit 1), false),
		exists (select from pg_proc o where o.proname = p.proname and o.pronamespace <> 'pg_catalog'::regnamespace)
		from pg_proc p where p.oid = to_regprocedure($1)`
	// volatileCastQuery, Catalog read 3, says whether any cast to one of the types $1 names calls a
	// volatile function.
	volatileCastQuery = `select exists (select from pg_cast c join pg_proc p on p.oid = c.castfunc where c.casttarget = any($1::oid[]) and p.provolatile = 'v')`
	// tableAbsentQuery, Catalog read 4, says whether a table's name resolves to no relation.
	tableAbsentQuery = `select to_regclass($1) is null`
	// catalogOrCastFunctionQuery, Catalog read 5, says whether a function of the unqualified name
	// $1, in any schema, is of pg_catalog or is a function that a cast calls.
	catalogOrCastFunctionQuery = `select exists (select from pg_proc p where p.proname = $1
		and (p.pronamespace = 'pg_catalog'::regnamespace or exists (select from pg_cast c where c.castfunc = p.oid)))`
	// catalogTypeNameQuery, Catalog read 6, says whether pg_catalog holds a type of the
	// unqualified name $1.
	catalogTypeNameQuery = `select exists (select from pg_type where typname = $1 and typnamespace = 'pg_catalog'::regnamespace)`
	// catalogRelationQuery, Catalog read 7, returns the name and two answers for each unqualified
	// relation name in $1. The first says whether a relation of that name, in any schema, is of
	// pg_catalog or has a rule (pg_rewrite) that reads one, through views over views to any depth:
	// a view over pg_proc, a view of information_schema, a table with a rule. The second says
	// whether a rule of a relation it reaches calls pg_catalog.set_config. The recursion keeps
	// each input name with the OIDs it reaches. unnest gives each name in $1 its row; a name
	// no relation has reads false twice.
	//
	// The read takes every schema, whatever the census's search_path is and whatever schema
	// the statement gives the name. A pending SET of search_path, DROP TABLE, DROP VIEW, rename or
	// SET SCHEMA can change which relation the name finds when the migration runs, and the census
	// reads the catalog before any of them applies. The read resolves no name, so its answer is the
	// same whether or not the census reads the catalog for the migration. A rule's query tree
	// (ev_action) holds each relation it reads as ":relid <oid>", and each function it calls as
	// ":funcid <oid>". On PostgreSQL 18.6, a view's call of set_config reads ":funcid 2078 ".
	// pg_depend cannot serve: PostgreSQL records no dependency on a pinned object, and every
	// relation and function of pg_catalog is pinned, so pg_depend holds no row for a view's read of
	// pg_proc or its call of set_config. A column name that holds the text ":relid <oid>" or
	// ":funcid <oid>" is read as a relation or a call too, which only refuses more.
	catalogRelationQuery = `with recursive reached(name, oid) as (
			select relname::text, oid from pg_class where relname = any($1::text[])
			union
			select r.name, m[1]::oid from reached r join pg_rewrite w on w.ev_class = r.oid
				cross join lateral regexp_matches(w.ev_action::text, ':relid ([0-9]+)', 'g') m
		)
		select n.name,
			exists (select from reached r join pg_class c on c.oid = r.oid
				where r.name = n.name and c.relnamespace = 'pg_catalog'::regnamespace),
			exists (select from reached r join pg_rewrite w on w.ev_class = r.oid
				cross join lateral regexp_matches(w.ev_action::text, ':funcid ([0-9]+)', 'g') f
				where r.name = n.name and f[1]::oid in (select p.oid from pg_proc p where p.proname = 'set_config' and p.pronamespace = 'pg_catalog'::regnamespace))
			from unnest($1::text[]) n(name)`
)

// catalogType is what Catalog read 1 finds for a type name.
type catalogType struct {
	oid, elem                                  uint32
	typtype, relkind, elemTyptype, elemRelkind string
}

// read scans one row of a catalog read that takes one argument (readInSavepoint).
func (c *classifier) read(tx pgx.Tx, query string, arg any, dest ...any) (bool, error) {
	return c.readInSavepoint(tx, func(nested pgx.Tx) error {
		return nested.QueryRow(c.ctx, query, arg).Scan(dest...)
	})
}

// readInSavepoint runs a catalog read in a savepoint of tx, the census's transaction, as
// lockBoundOf and censusTable do. It returns false where the read finds no row or Postgres
// raises an error: PostgreSQL 18 raises errors for some names (to_regtype('int('),
// to_regclass('x.y.z.w')), which refuse the form the read is for. The savepoint keeps the
// census's transaction usable after one. Any other error is returned.
func (c *classifier) readInSavepoint(tx pgx.Tx, query func(pgx.Tx) error) (bool, error) {
	nested, err := tx.Begin(c.ctx)
	if err != nil {
		return false, fmt.Errorf("savepoint: %w", err)
	}
	err = query(nested)
	if rollback := nested.Rollback(c.ctx); err == nil {
		err = rollback
	}
	var pgErr *pgconn.PgError
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, pgx.ErrNoRows), errors.As(err, &pgErr):
		return false, nil
	}
	return false, fmt.Errorf("read the catalog: %w", err)
}

// typeNameOf reads a TypeName node: name as Catalog read 1 takes it, every part quoted and []
// after an array's name, and names, its parts as the parser gives them, folded or unquoted, which
// are the same for x and x[]. ok is false where the node holds a key other than names, typemod,
// typmods, arrayBounds and location (%TYPE and SETOF among them), or a name of other than one or
// two parts. A type modifier does not change the type a name resolves to, and array bounds do no
// more than make it an array: x[][] is the type x[].
func typeNameOf(node *pg_query.TypeName) (name string, parts pgx.Identifier, ok bool) {
	if !typeNameFields.admits(node.ProtoReflect()) {
		return "", nil, false
	}
	parts = names(node.GetNames())
	if len(parts) < 1 || len(parts) > 2 {
		return "", nil, false
	}
	name = parts.Sanitize()
	if len(node.GetArrayBounds()) > 0 {
		name += "[]"
	}
	return name, parts, true
}

// classification is what tableSizeExemption answers for one migration.
type classification struct {
	// exemption names the kinds of the migration's statements, as the report names them ("create
	// function and create trigger"), when every one of its statements is a catalogOnlyStatements
	// kind; "" when any statement is not one of those kinds, when the migration holds no
	// statement, or when it does not parse.
	exemption string
	// laterReadsOff says the migration holds a statement that the census does not know to leave
	// names as they are, which can change what a name resolves to for the pending migrations after
	// it (catalogReadsOff), so Census gives them no catalog to read.
	laterReadsOff bool
	// laterExemptionsOff says why no pending migration after this one may be exempt from the
	// limit (exemptionsOff); the zero value where nothing stops the exemptions. A statement of the
	// migration can create or enable an event trigger that the census does not see
	// (takesLaterExemptions), and such a trigger can run code of its own on the statements of
	// every later migration, as an enabled one does (ddlEventTriggersQuery). Or the migration does
	// not parse, so the census cannot see whether it creates or alters one.
	laterExemptionsOff exemptionsOff
	// statements are the migration's statements as Postgres's parser reads them, nil where it does
	// not parse, and readsOff says that a statement of the migration can change what the names of
	// its statements resolve to (catalogReadsOff): what boundedWrites reads the writes of a table
	// above the limit from.
	statements []statement
	readsOff   bool
	// addsPlainColumns says that the migration only adds plain columns (addsPlainColumns), each of
	// which catalogOnlyColumn admitted; false wherever exemption is "".
	addsPlainColumns bool
}

// tableSizeExemption says why a migration is exempt from CensusTableLimit, and what it changes
// for the pending migrations after it (classification), from its statements as parseStatements
// read them, parsed false where they do not parse.
//
// c.census is the census's transaction, nil only in a unit test. The classifier's first pass
// reads in it, for each statement, whether a relation it names is of pg_catalog or reads one
// (takesLaterExemptions), whether or not c.catalog is nil, since the answer decides
// laterExemptionsOff. The same read says whether a rule of a relation it names calls set_config
// (keepsReadsOn), which decides laterReadsOff. With a nil c.census, both answers are yes.
// c.catalog is the same transaction where Census gives the migration a catalog, and nil where it
// does not.
// The classifier reads it where a form needs it: an added column's type, its default's cast and
// function, and whether the table a created index is built on is new. The first pass also reads
// it, for each statement on the keep-on list, for whether a function, a table or a view it
// creates has the name of a function or a type of pg_catalog, or of a cast's function
// (keepsReadsOn), since the answer decides laterReadsOff. With a nil c.catalog, or where the
// migration's own statements forbid the reads (catalogReadsOff), it reads nothing to admit a form,
// and every added column and every created index is judged on size; the other kinds need no read.
// An error Postgres raises for a read refuses the form it is for, and any other error is
// returned. The census's transaction is repeatable-read and read-only, so every read sees the
// catalog as it stands before any pending migration applies.
//
// The statements are read by Postgres's own parser, libpg_query (Postgres 17's scan.l and
// gram.y), run as WebAssembly in pure Go by github.com/wasilibs/go-pgquery, so the reading is the
// server's: a comment, a string literal or a dollar-quoted function body is a token of the
// statement it is in, never a statement, and two statements on one line are two parse nodes. A
// migration that does not parse is not exempt, and laterReadsOff and laterExemptionsOff say so:
// the census cannot see what it changes, and a migration can parse on the PostgreSQL 18 server and
// not in the census's Postgres 17 grammar (a VIRTUAL generated column). A failure of the parser
// itself is answered the same way, so the size rule stands whenever the reading cannot be had.
func (c *classifier) tableSizeExemption(statements []statement, parsed bool) (classification, error) {
	if !parsed {
		return classification{
			laterReadsOff:      true,
			laterExemptionsOff: exemptionsOff{does: "does not parse", unseen: true},
		}, nil
	}
	readsOff, laterReadsOff, laterExemptionsOff, err := c.catalogReadsOff(statements)
	if err != nil {
		return classification{}, err
	}
	answer := classification{laterReadsOff: laterReadsOff, laterExemptionsOff: laterExemptionsOff, statements: statements, readsOff: readsOff}
	if readsOff {
		c.catalog = nil
	}
	var kinds []string
	for _, s := range statements {
		catalogOnly, ok := catalogOnlyStatements[s.node]
		if !ok {
			return answer, nil
		}
		kind, err := catalogOnly(c, s.tree)
		if err != nil {
			return classification{}, err
		}
		if kind == "" {
			return answer, nil
		}
		if !slices.Contains(kinds, kind) {
			kinds = append(kinds, kind)
		}
	}
	answer.exemption = strings.Join(kinds, " and ")
	answer.addsPlainColumns = answer.exemption != "" && addsPlainColumns(statements)
	return answer, nil
}

// addsPlainColumns says whether every statement of a migration is an ALTER TABLE of a table
// (objtype OBJECT_TABLE) whose every subcommand adds a column with no constraint clause at all, or
// a SET or a RESET of lock_timeout or statement_timeout (timeoutSetting), which changes nothing of
// a table. NOT NULL, DEFAULT, REFERENCES, CHECK, UNIQUE, PRIMARY KEY, an identity, a generated
// expression, a DEFERRABLE or INITIALLY clause and an explicit NULL each arrive in the raw tree as
// an entry of the ColumnDef's constraints, so a plain column has none. tableSizeExemption asks it
// only of a migration whose every statement is a catalogOnlyStatements kind, so catalogOnlyColumn
// has admitted each column already. A SET or a RESET of any other setting is not plain: it can
// change what the migration's names resolve to (catalogReadsOff).
func addsPlainColumns(statements []statement) bool {
	for _, s := range statements {
		switch s.node {
		case "VariableSetStmt":
			if !timeoutSetting(s.tree.GetVariableSetStmt().GetName()) {
				return false
			}
		case "AlterTableStmt":
			alter := s.tree.GetAlterTableStmt()
			if alter.GetObjtype() != pg_query.ObjectType_OBJECT_TABLE || len(alter.GetCmds()) == 0 {
				return false
			}
			for _, item := range alter.GetCmds() {
				cmd := item.GetAlterTableCmd()
				if cmd.GetSubtype() != pg_query.AlterTableType_AT_AddColumn || cmd.GetDef().GetColumnDef() == nil || len(cmd.GetDef().GetColumnDef().GetConstraints()) != 0 {
					return false
				}
			}
		default:
			return false
		}
	}
	return true
}

// ddlEventTriggersQuery names, sorted and comma-separated, every enabled event trigger on
// ddl_command_start, ddl_command_end or sql_drop whose tags are unset or name one of the command
// tags below, "" when there are none: the tag of each kind catalogOnlyStatements admits, CREATE
// INDEX among them, which the separate concurrent exception reads too. A column rename's tag is
// ALTER TABLE, and LOCK TABLE, SET and RESET fire no event trigger. A drop fires sql_drop as well
// as the two ddl_command_ events, so an event trigger on sql_drop would run code of its own on a
// drop the exemption covers. Census reads this once for the whole database rather than per
// migration, so such a trigger on sql_drop takes the exemption from every migration, one holding
// no drop included: the reading that refuses, not the one that applies. An event trigger that a
// pending migration creates or enables is not in pg_event_trigger, or not enabled there, yet. So
// tableSizeExemption reads the statements instead (takesLaterExemptions), and a migration whose
// statement can create or enable one takes the exemption from every pending migration after it,
// whatever the trigger's tags and whether it is enabled.
const ddlEventTriggersQuery = `
	select coalesce(string_agg(evtname, ', ' order by evtname), '')
	from pg_event_trigger
	where evtenabled <> 'D' and evtevent in ('ddl_command_start', 'ddl_command_end', 'sql_drop')
		and (evttags is null or evttags && array['CREATE FUNCTION', 'CREATE PROCEDURE', 'CREATE TRIGGER', 'DROP FUNCTION', 'DROP TRIGGER', 'DROP INDEX', 'ALTER TABLE', 'CREATE INDEX', 'CREATE TABLE', 'CREATE VIEW', 'DROP TABLE'])`
