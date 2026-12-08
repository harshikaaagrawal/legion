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
	Drop        bool
	Relation    struct {
		Relname    string
		Schemaname string
	}
}

// concurrentIndex accepts one idempotent concurrent index build or drop. A UNIQUE build
// validates existing rows and must not receive this mode's census size exception. Idempotency
// permits retry when the statement succeeds but its separate version record fails.
func concurrentIndex(sql string) (indexStatement, error) {
	tree, err := parseTree(sql)
	if err != nil {
		return indexStatement{}, concurrentIndexParseError(err)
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

// concurrentIndexOf reads one concurrent index operation from already-parsed statements.
// Builds must be non-unique and have IF NOT EXISTS. Drops require IF EXISTS, one index name
// and RESTRICT semantics. Every other statement or multi-statement file is refused.
func concurrentIndexOf(statements []statement) (indexStatement, error) {
	var index indexStatement
	if len(statements) != 1 {
		return index, errors.New("non-transactional migration must contain exactly one CREATE INDEX CONCURRENTLY IF NOT EXISTS or DROP INDEX CONCURRENTLY IF EXISTS statement")
	}
	if drop := statements[0].tree.GetDropStmt(); drop != nil {
		if drop.GetRemoveType() != pg_query.ObjectType_OBJECT_INDEX || !drop.GetConcurrent() ||
			!drop.GetMissingOk() || drop.GetBehavior() != pg_query.DropBehavior_DROP_RESTRICT || len(drop.GetObjects()) != 1 {
			return index, errors.New("non-transactional drop must be DROP INDEX CONCURRENTLY IF EXISTS with one index and no CASCADE")
		}
		parts := drop.GetObjects()[0].GetList().GetItems()
		if len(parts) < 1 || len(parts) > 2 {
			return index, errors.New("non-transactional drop must name one index, optionally schema-qualified")
		}
		index.Idxname = parts[len(parts)-1].GetString_().GetSval()
		if len(parts) == 2 {
			index.Relation.Schemaname = parts[0].GetString_().GetSval()
		}
		if index.Idxname == "" {
			return index, errors.New("non-transactional drop must name one index")
		}
		index.Drop, index.Concurrent = true, true
		return index, nil
	}
	build := statements[0].tree.GetIndexStmt()
	if build == nil {
		return index, errors.New("non-transactional migration must be CREATE INDEX CONCURRENTLY IF NOT EXISTS or DROP INDEX CONCURRENTLY IF EXISTS")
	}
	index.Idxname = build.GetIdxname()
	index.Concurrent = build.GetConcurrent()
	index.IfNotExists = build.GetIfNotExists()
	index.Unique = build.GetUnique()
	index.Relation.Relname = build.GetRelation().GetRelname()
	index.Relation.Schemaname = build.GetRelation().GetSchemaname()
	if index.Unique {
		return index, errors.New("non-transactional migration must create a non-unique index; UNIQUE builds cannot bypass the census size limit")
	}
	if !index.Concurrent || !index.IfNotExists || index.Idxname == "" || index.Relation.Relname == "" {
		return index, errors.New("non-transactional migration must be CREATE INDEX CONCURRENTLY IF NOT EXISTS")
	}
	return index, nil
}

// ExecNonTransactional is the zero Locking's ExecNonTransactional, production's: the build's and
// the drop's lock waits bounded by IndexBuildLockTimeout, and the runner's timers on the wall
// clock.
func ExecNonTransactional(ctx context.Context, conn *pgx.Conn, migration Migration, signIn func(context.Context, *pgx.ConnConfig) error) error {
	return Locking{}.ExecNonTransactional(ctx, conn, migration, signIn)
}

// ExecNonTransactional runs one marked concurrent index build or drop on an idle connection.
// It takes no first lock: neither operation can run inside a transaction that holds one.
// Both operations use l's IndexBuildTimeout and the session settings below. The caller holds
// its session-level advisory lock until the separate version record commits, then closes
// the connection. A build's own INVALID leftover is dropped before rebuilding; a concurrent
// drop instead repeats its idempotent statement, which also finishes dropping an INVALID
// index left by an interrupted drop.
// A build refuses a relation of its name that is not an index on its target table, because the
// runner did not build it and IF NOT EXISTS would skip over it.
// The session takes the settings that Pin gives Exec's transaction (PinSession): lock_timeout at
// l's Timeout, which the build's own lock_timeout then replaces, the text settings
// (textSettings), so Postgres reads the build as the census read it, and session_authorization,
// role and search_path at the values that RESET gives them (resetSettings), so the build resolves
// its names as the census did. The build itself runs with maintenance_work_mem at
// IndexBuildMaintenanceWorkMem or the session's own, whichever is larger, and with
// max_parallel_maintenance_workers at 0 (indexBuildMemory), which IndexBuildMaintenanceWorkMem
// says why. Each takes its value whatever the session, a connection option or a database default
// set. Each changed setting is read first and given its
// value back on return, under diagnosisCleanupTimeout on l's Clock, so a caller that pinned the
// session before it (PinSession) has the pinned values on return too, lock_timeout at l's Timeout
// among them, whatever the build's own code set. The same lock watch diagnoses failures, the
// drop's as well as the build's, reading every watchInterval of l's IndexBuildTimeout, and a
// timed-out wait of either comes back as a *LockTimeoutError naming that bound. signIn has
// Exec's meaning.
// A Timeout or IndexBuildTimeout that Postgres cannot take (timeoutRefusal) is refused first,
// before the settings are read, the session is pinned, a leftover is dropped or a watch starts, so
// the session is left as it was found and nothing is built.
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
	index, err := concurrentIndex(migration.SQL)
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
	if !index.Drop {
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
	build, args := setConfig(false, []setting{{"lock_timeout", l.indexBuildTimeoutSetting()}})
	if _, err := conn.Exec(ctx, build, args...); err != nil {
		return fmt.Errorf("migration %s: set concurrent index lock_timeout: %w", migration.Name, err)
	}
	if index.Drop {
		return l.execWatched(ctx, conn, migration, signIn)
	}
	if _, err := conn.Exec(ctx, indexBuildMemory, IndexBuildMaintenanceWorkMem); err != nil {
		return fmt.Errorf("migration %s: set the index build's maintenance_work_mem and workers: %w", migration.Name, err)
	}
	if err := l.dropOwnLeftover(ctx, conn, migration, index, signIn); err != nil {
		return err
	}
	return l.execWatched(ctx, conn, migration, signIn)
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
