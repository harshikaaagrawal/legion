package pgmigrate

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5"
	pg_query "github.com/pganalyze/pg_query_go/v6"
)

type indexStatement struct {
	Idxname     string
	Concurrent  bool
	IfNotExists bool
	Unique      bool
	Relation    struct {
		Relname    string
		Schemaname string
	}
}

// concurrentStatement is the one statement of a non-transactional migration, as concurrentIndexOf
// admits it: a concurrent build of one index, whose index, table and flags Build holds, or a
// concurrent drop of one index, for which Drop is true and Build is the zero indexStatement.
// ExecNonTransactional runs a drop as it stands, so the drop's names are read nowhere.
type concurrentStatement struct {
	Build indexStatement
	Drop  bool
}

// The two statement shapes a non-transactional migration may hold, as concurrentIndexOf's
// refusals name them.
const (
	buildShape = "CREATE INDEX CONCURRENTLY IF NOT EXISTS"
	dropShape  = "DROP INDEX CONCURRENTLY IF EXISTS <one index>"
)

// concurrentIndex accepts exactly one idempotent concurrent index statement: a non-unique build of
// one index, or a drop of one index. A UNIQUE build validates existing rows and must not receive
// this mode's census size exception. Keeping this mode idempotent makes a successful statement
// safe to repeat if recording its version fails: unlike a transactional migration, the statement
// and version cannot commit atomically. The build's IF NOT EXISTS skips an index already built,
// and the drop's IF EXISTS skips an index already dropped. Load and ExecNonTransactional call it,
// so the two admit and refuse the same texts.
func concurrentIndex(sql string) (concurrentStatement, error) {
	tree, err := parseTree(sql)
	if err != nil {
		return concurrentStatement{}, concurrentIndexParseError(err)
	}
	// An unreadable tree gives nil statements, which concurrentIndexOf refuses.
	statements, _ := statementsOf(sql, tree)
	return concurrentIndexOf(statements)
}

func concurrentIndexParseError(err error) error {
	if errors.Is(err, errParserPanicked) {
		return errors.New("cannot parse non-transactional migration")
	}
	return fmt.Errorf("parse non-transactional migration: %w", err)
}

// concurrentIndexOf reads the one statement of a non-transactional migration from its
// already-parsed statements, which the census parsed once for the whole migration. It refuses, in
// this order: a count other than one, and a statement that is neither an IndexStmt nor a DropStmt,
// each naming both shapes; for a build, a UNIQUE index, refused before the flags, keeping the
// fields read, and a build without CONCURRENTLY, without IF NOT EXISTS, or with no index name or no
// table name; for a drop, a drop of anything but an index, a drop of two or more indexes, a drop
// with CASCADE, and a drop without CONCURRENTLY or without IF EXISTS.
func concurrentIndexOf(statements []statement) (concurrentStatement, error) {
	var admitted concurrentStatement
	if len(statements) != 1 {
		return admitted, errors.New("non-transactional migration must contain exactly one statement, " + buildShape + " or " + dropShape)
	}
	if drop := statements[0].tree.GetDropStmt(); drop != nil {
		return concurrentStatement{Drop: true}, concurrentDropRefusal(drop)
	}
	build := statements[0].tree.GetIndexStmt()
	if build == nil {
		return admitted, errors.New("non-transactional migration must be " + buildShape + " or " + dropShape)
	}
	index := &admitted.Build
	index.Idxname = build.GetIdxname()
	index.Concurrent = build.GetConcurrent()
	index.IfNotExists = build.GetIfNotExists()
	index.Unique = build.GetUnique()
	index.Relation.Relname = build.GetRelation().GetRelname()
	index.Relation.Schemaname = build.GetRelation().GetSchemaname()
	if index.Unique {
		return admitted, errors.New("non-transactional migration must create a non-unique index; UNIQUE builds cannot bypass the census size limit")
	}
	if !index.Concurrent || !index.IfNotExists || index.Idxname == "" || index.Relation.Relname == "" {
		return admitted, errors.New("non-transactional migration must be " + buildShape)
	}
	return admitted, nil
}

// concurrentDropRefusal is why a non-transactional migration may not hold drop, nil for a
// concurrent drop of one index with RESTRICT, which IF EXISTS makes idempotent. CASCADE drops
// objects the statement does not name. Postgres refuses CASCADE and a second object beside
// CONCURRENTLY too, but only when the statement runs, so the loader refuses them first.
func concurrentDropRefusal(drop *pg_query.DropStmt) error {
	switch {
	case drop.GetRemoveType() != pg_query.ObjectType_OBJECT_INDEX:
		return errors.New("non-transactional migration may drop nothing but an index, as " + dropShape)
	case len(drop.GetObjects()) != 1:
		return errors.New("non-transactional migration must drop exactly one index, as " + dropShape)
	case drop.GetBehavior() != pg_query.DropBehavior_DROP_RESTRICT:
		return errors.New("non-transactional migration must drop with RESTRICT, the default, as " + dropShape + "; CASCADE drops objects the statement does not name")
	case !drop.GetConcurrent() || !drop.GetMissingOk():
		return errors.New("non-transactional migration must be " + dropShape)
	}
	return nil
}

// ExecNonTransactional is the zero Locking's ExecNonTransactional, production's: the statement's
// lock waits, and those of the drop of a build's leftover, bounded by IndexBuildLockTimeout, and
// the runner's timers on the wall clock.
func ExecNonTransactional(ctx context.Context, conn *pgx.Conn, migration Migration, signIn func(context.Context, *pgx.ConnConfig) error) error {
	return Locking{}.ExecNonTransactional(ctx, conn, migration, signIn)
}

// ExecNonTransactional runs a marked migration's one statement on an idle connection: a
// concurrent index build, or a concurrent drop of one index (concurrentIndex).
// It takes no first lock: neither statement can run inside a transaction that holds one.
// Its own lock waits, and those of the drop of a build's leftover below, run under l's
// IndexBuildTimeout (IndexBuildLockTimeout says why), which it sets for the session once the
// session is pinned (PinSession).
// Its caller must hold the runner's session-level advisory lock until the version is recorded,
// then close the connection: the statement and that record cannot be one transaction. A build that
// failed, or one still running, leaves an INVALID index of the migration's own name on the
// migration's own table; the next attempt drops that leftover with DROP INDEX CONCURRENTLY and
// builds the index again, so a timed-out or killed build does not stop every later boot. A
// relation of that name that is not an index on the target table is refused instead, because the
// runner did not build it and IF NOT EXISTS would skip over it.
// A drop needs no such step, since it is idempotent as it stands. Its IF EXISTS makes a repeat
// after a failed version record a no-op. A drop that failed part-way, after Postgres committed the
// index's INVALID state in a transaction of its own, leaves the index standing, INVALID, and the
// next attempt's drop finishes it: Postgres lets a DROP INDEX CONCURRENTLY run again over an index
// that an earlier one left so (index_set_state_flags).
// The session takes the settings that Pin gives Exec's transaction (PinSession): lock_timeout at
// l's Timeout, which the statement's own lock_timeout then replaces, the text settings
// (textSettings), so Postgres reads the statement as the census read it, and
// session_authorization, role and search_path at the values that RESET gives them
// (resetSettings), so the statement resolves its names as the census did. A build runs with
// maintenance_work_mem at IndexBuildMaintenanceWorkMem or the session's own, whichever is larger,
// and with max_parallel_maintenance_workers at 0 (indexBuildMemory), which
// IndexBuildMaintenanceWorkMem says why; a drop builds nothing and leaves both as the session has
// them. Each takes its value whatever the session, a connection option or a database default set.
// Each setting it sets, nine for a build and seven for a drop, is read first and given its value
// back on return, under diagnosisCleanupTimeout on l's Clock, so a caller that pinned the session
// before it (PinSession) has the pinned values on return too, lock_timeout at l's Timeout among
// them, whatever code the statement ran set. The same lock watch diagnoses failures, the
// leftover's drop's as well as the statement's, reading every watchInterval of l's
// IndexBuildTimeout, and a timed-out wait of either comes back as a *LockTimeoutError naming that
// bound, which RetryLockTimeouts finds and tries again. signIn has Exec's meaning.
// A Timeout or IndexBuildTimeout that Postgres cannot take (timeoutRefusal) is refused first,
// before the settings are read, the session is pinned, a leftover is dropped or a watch starts, so
// the session is left as it was found and nothing is built or dropped.
func (l Locking) ExecNonTransactional(ctx context.Context, conn *pgx.Conn, migration Migration, signIn func(context.Context, *pgx.ConnConfig) error) (err error) {
	if err := l.timeoutRefusal(); err != nil {
		return fmt.Errorf("migration %s: %w", migration.Name, err)
	}
	if !migration.NonTransactional {
		return fmt.Errorf("migration %s is not marked non-transactional", migration.Name)
	}
	if conn.PgConn().TxStatus() != 'I' {
		return fmt.Errorf("migration %s must run outside a transaction", migration.Name)
	}
	statement, err := concurrentIndex(migration.SQL)
	if err != nil {
		return fmt.Errorf("migration %s: %w", migration.Name, err)
	}
	// The settings are set before the leftover check so the drop below is bounded by l's
	// IndexBuildTimeout for every caller, whatever bound the caller's session carries (the
	// server's default is none at all), and resolves the index's names as the build does.
	pinned := l.pinSettings()
	names := make([]string, 0, len(pinned)+len(resetSettings)+2)
	for _, s := range pinned {
		names = append(names, s.name)
	}
	if !statement.Drop {
		names = append(names, "maintenance_work_mem", "max_parallel_maintenance_workers")
	}
	// The restore below picks session_authorization and role out by name and gives each back as its
	// own statement, in the order resetSettings lists them, before the rest go back in one select.
	// The restore is deferred before the session is pinned, so a pin that fails after one of its
	// statements has run leaves the session as it found it too.
	previous, err := currentSettings(ctx, conn, append(names, resetSettings...))
	if err != nil {
		return fmt.Errorf("migration %s: read session settings: %w", migration.Name, err)
	}
	defer func() {
		cleanup, cancel := l.clock().WithTimeout(context.WithoutCancel(ctx), diagnosisCleanupTimeout)
		defer cancel()
		// session_authorization and role go back first, each as its own statement and in the order
		// resetSettings lists them: setting session_authorization ends a SET ROLE, and a single
		// select does not promise the order its set_config calls run in, so giving role back inside
		// one select beside session_authorization could leave the wrong current_user. pin() sets
		// them as ordered separate statements for the same reason. The rest go back in one select.
		var rest []setting
		for _, s := range previous {
			if s.name != "session_authorization" && s.name != "role" {
				rest = append(rest, s)
				continue
			}
			one, args := setConfig(false, []setting{s})
			if _, restoreErr := conn.Exec(cleanup, one, args...); restoreErr != nil {
				err = errors.Join(err, fmt.Errorf("migration %s: restore %s: %w", migration.Name, s.name, restoreErr))
			}
		}
		restore, args := setConfig(false, rest)
		if _, restoreErr := conn.Exec(cleanup, restore, args...); restoreErr != nil {
			err = errors.Join(err, fmt.Errorf("migration %s: restore session settings: %w", migration.Name, restoreErr))
		}
	}()
	if err := l.PinSession(ctx, conn); err != nil {
		return fmt.Errorf("migration %s: %w", migration.Name, err)
	}
	// Session-local, as PinSession's lock_timeout is, which this replaces, and as the build's
	// maintenance memory and workers are (indexBuildMemory): the deferred restore above gives the
	// caller's values back.
	bound, args := setConfig(false, []setting{{"lock_timeout", l.indexBuildTimeoutSetting()}})
	if _, err := conn.Exec(ctx, bound, args...); err != nil {
		return fmt.Errorf("migration %s: set the statement's lock_timeout: %w", migration.Name, err)
	}
	if !statement.Drop {
		if _, err := conn.Exec(ctx, indexBuildMemory, IndexBuildMaintenanceWorkMem); err != nil {
			return fmt.Errorf("migration %s: set the index build's maintenance_work_mem and workers: %w", migration.Name, err)
		}
		if err := l.dropOwnLeftover(ctx, conn, migration, statement.Build, signIn); err != nil {
			return err
		}
	}
	execErr := l.execWatched(ctx, conn, migration, signIn)
	// execWatched knows the migration and not its statement, so a drop's timed-out wait is marked
	// here, and LockTimeoutError names its bound as the concurrent drop's.
	var timedOut *LockTimeoutError
	if statement.Drop && errors.As(execErr, &timedOut) {
		timedOut.Drop = true
	}
	return execErr
}

// dropOwnLeftover reads the one relation of the index's name in the target table's schema and
// decides from the catalog alone. An INVALID index of that name on the target table is the
// runner's own leftover: it drops it, so the build that follows makes it again. A valid index of
// that name on that table is the index this migration builds, already built, and the build's
// IF NOT EXISTS skips over it. Any other relation of that name is one the runner did not build,
// and it is refused. An index of another name is neither dropped nor refused.
// The caller must have bounded the session's lock_timeout already, at l's IndexBuildTimeout: the
// drop takes locks too, and execWatched reports its timeout with that bound.
func (l Locking) dropOwnLeftover(ctx context.Context, conn *pgx.Conn, migration Migration, index indexStatement, signIn func(context.Context, *pgx.ConnConfig) error) error {
	table := pgx.Identifier{index.Relation.Relname}
	if index.Relation.Schemaname != "" {
		table = pgx.Identifier{index.Relation.Schemaname, index.Relation.Relname}
	}
	target := table.Sanitize()
	// At most one relation of the index's name exists in the target table's schema, since
	// Postgres keeps relation names distinct within a schema. A relation that is no index has
	// no pg_index row, so coalesce reads its indisvalid and its table as false.
	var schema, relkind string
	var valid, onTarget bool
	err := conn.QueryRow(ctx, `select n.nspname, c.relkind, coalesce(i.indisvalid, false),
			coalesce(i.indrelid = to_regclass($1), false)
		from pg_class c join pg_namespace n on n.oid = c.relnamespace
		left join pg_index i on i.indexrelid = c.oid
		where c.relname = $2 and c.relnamespace =
			(select relnamespace from pg_class where oid = to_regclass($1))`, target, index.Idxname).
		Scan(&schema, &relkind, &valid, &onTarget)
	if errors.Is(err, pgx.ErrNoRows) {
		// Nothing of that name: the build has everything to do.
		return nil
	}
	if err != nil {
		return fmt.Errorf("migration %s: check for a relation named %s: %w", migration.Name, index.Idxname, err)
	}
	qualified := pgx.Identifier{schema, index.Idxname}.Sanitize()
	switch {
	case relkind != "i":
		// DROP INDEX CONCURRENTLY refuses a relation that is no index, so the remedy here is
		// the operator's own.
		return fmt.Errorf("migration %s: %s is a relation of relkind %q, not a plain index the runner can DROP INDEX CONCURRENTLY; the build's IF NOT EXISTS would skip over it and the index would never be built on %s. Rename or remove that relation, then retry the migration", migration.Name, qualified, relkind, target)
	case !onTarget:
		// On another table, VALID or INVALID alike: the runner did not build it, so it is not
		// this migration's to drop.
		validity := "an INVALID"
		if valid {
			validity = "a VALID"
		}
		return fmt.Errorf("migration %s: index %s is %s index on another table, so it is not this migration's to drop; the build's IF NOT EXISTS would skip over it and the index would never be built on %s. Rename it, or run DROP INDEX CONCURRENTLY %s outside a transaction if it is unwanted, then retry the migration", migration.Name, qualified, validity, target, qualified)
	case valid:
		// The index this migration builds, already built: the build skips it.
		return nil
	}
	slog.Warn("pgmigrate: dropping an INVALID index of this migration's own name, then building it again",
		"migration", migration.Name, "index", qualified, "table", target)
	drop := Migration{Name: migration.Name, SQL: "drop index concurrently if exists " + qualified, NonTransactional: true}
	// Alone on the connection: Postgres refuses DROP INDEX CONCURRENTLY inside a transaction
	// block. execWatched reports a drop cancelled by lock_timeout as a *LockTimeoutError, which
	// RetryLockTimeouts finds with errors.As through this wrapping and runs the whole attempt
	// again.
	if err := l.execWatched(ctx, conn, drop, signIn); err != nil {
		return fmt.Errorf("drop the INVALID index %s of this migration's own name, left by a build that failed or is still running: %w", qualified, err)
	}
	return nil
}
