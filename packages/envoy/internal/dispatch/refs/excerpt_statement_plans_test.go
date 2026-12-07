package refs

import (
	"context"
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/sjawhar/envoy/internal/dispatch/benchtime"
	"github.com/sjawhar/envoy/internal/dispatch/model"
)

// TestExcerptStatementPlans prints the plans of the excerpt statements listed below, on the seeded
// measurement database DISPATCH_BENCH_DATABASE_URL names (benchtime): each under EXPLAIN (ANALYZE,
// BUFFERS), its median of runs 2 to 12 with that run's plan, and no bound, except the after side's
// last row, which runs once. CI never sets the variable, so CI never runs it. This build's marking
// reads reference_excerpt_freshness, a table its migration adds, so no one schema holds both
// sides, and each row is one side alone (benchtime.Before, After): the side the database's schema
// holds, read from to_regclass('reference_excerpt_freshness') on the runner's connection.
// scripts/excerpt-writes.sh runs it twice on one database: at the base commit's schema, and again
// once the head's server has migrated it and written a day of versions.
//
//   - Without the table, the database is at the base schema, and the rows are the before side:
//     main's MarkStaleExcerpts, its one update over every mention holding an excerpt, as
//     mainMarkStaleExcerpts sends it (recorded and not run here: benchtime's explain rolls back the
//     update it measures), and main's StoredExcerpts of the most cited issue (mainStoredExcerpts).
//   - With it, the rows are the after side: MarkStaleExcerpts' list of the documents its walk
//     owes, from the walk's start (staleExcerptsWalkStart) and staleExcerptsBatch documents at most
//     (staleExcerptDocumentsQuery); its mark of the document citing the most cited issue that
//     holds the most mention rows (markStaleDocumentStatement); this build's StoredExcerpts of the
//     most cited issue; and main's MarkStaleExcerpts as the previous build runs it on this schema,
//     at a rollback or at a restart of a pod of that build, over the mentions this build left
//     stamped below their document's latest version, after a line logging how many it sets owed.
//     That last row runs once, in a transaction it rolls back (benchtime.AfterOnce), and after
//     every other row: each rolled-back run of an update leaves a dead row version of every row it
//     set, and with autovacuum off, as the script runs the database, each later run would read a
//     table grown by that many row versions.
//
// It plans no statement that records an excerpt, nor ClearExcerpts, nor the read of ExcerptsMoved.
//
// The most cited issue is the issue target with the most artifact mention rows of refs, read from
// the database and logged with that count. Each StoredExcerpts statement is the one the function
// sends for it, recorded with its arguments (statementRecorder), as somebody who proves no author
// (model.Actor{}) reads it, the reader every other measurement of this package binds
// VisibilityArg(model.Actor{}) for. Every row, and each subject's line, carries
// "reference excerpts: ", so one grep reads them out of a run's log.
func TestExcerptStatementPlans(t *testing.T) {
	// Not parallel: it times statements under EXPLAIN (ANALYZE, BUFFERS), and a reading taken
	// beside another test's work is that test's reading too.
	runner := benchtime.Open(t, os.Getenv(benchtime.DatabaseURLEnv))
	ctx := context.Background()
	var freshness bool
	if err := runner.Conn().QueryRow(ctx,
		`select to_regclass('reference_excerpt_freshness') is not null`).Scan(&freshness); err != nil {
		t.Fatalf("read whether the database holds reference_excerpt_freshness: %v", err)
	}
	issue := timingSubject(t, runner, "reference excerpts: the most cited issue", "artifact mention rows", `
		select r.to_id, count(*) from refs r
		where r.to_kind = 'issue' and r.from_kind = 'artifact' and r.kind = 'mentions'
		group by r.to_id order by count(*) desc, r.to_id limit 1`)

	if !freshness {
		t.Log("reference excerpts: the database holds no reference_excerpt_freshness, so it is at the base schema and the rows are the before side")
		runner.Before(t, "reference excerpts: main's MarkStaleExcerpts, its one update over every mention",
			mainMarkingStatement(t))
		runner.Before(t, "reference excerpts: main's StoredExcerpts of the most cited issue",
			storedExcerptsRead(t, runner, "main's StoredExcerpts", mainStoredExcerpts, issue))
		return
	}

	t.Log("reference excerpts: the database holds reference_excerpt_freshness, so the rows are the after side")
	document := timingSubject(t, runner, "reference excerpts: the document citing the most cited issue that holds the most mention rows", "mention rows", `
		select r.from_id, (select count(*) from refs m where m.from_kind = 'artifact' and m.from_id = r.from_id and m.kind = 'mentions')
		from refs r
		where r.to_kind = 'issue' and r.to_id = $1 and r.from_kind = 'artifact' and r.kind = 'mentions'
		order by 2 desc, r.from_id limit 1`, issue)
	// MarkStaleExcerpts starts its walk at the nil uuid, which no document has.
	runner.After(t, "reference excerpts: MarkStaleExcerpts' list of the documents it owes, from the start of its walk",
		benchtime.Statement{SQL: staleExcerptDocumentsQuery, Args: []any{staleExcerptsWalkStart, staleExcerptsBatch}})
	runner.After(t, "reference excerpts: MarkStaleExcerpts' mark of the document citing the most cited issue",
		benchtime.Statement{SQL: markStaleDocumentStatement, Args: []any{document}})
	runner.After(t, "reference excerpts: StoredExcerpts of the most cited issue",
		storedExcerptsRead(t, runner, "StoredExcerpts", StoredExcerpts, issue))
	// The predicate of main's MarkStaleExcerpts (mainMarkStaleExcerpts): the mentions its update
	// sets owed.
	var stamped int64
	if err := runner.Conn().QueryRow(ctx, `
		select count(*) from refs r
		where r.from_kind = 'artifact' and r.excerpt_version is not null
		  and r.excerpt_version < (
		    select coalesce(max(v.number), 0) from artifact_versions v where v.artifact_id = r.from_id::uuid
		  )`).Scan(&stamped); err != nil {
		t.Fatalf("count the mentions main's MarkStaleExcerpts sets owed: %v", err)
	}
	t.Logf("reference excerpts: main's MarkStaleExcerpts at a rollback sets %d artifact mention rows owed, each stamped below its document's latest version", stamped)
	runner.AfterOnce(t, "reference excerpts: main's MarkStaleExcerpts at a rollback, over the rows this build left stamped below their document's latest version",
		mainMarkingStatement(t))
}

// mainMarkingStatement is the one statement main's MarkStaleExcerpts sends, text and arguments,
// recorded by an execRecorder, so nothing runs it here.
func mainMarkingStatement(t *testing.T) benchtime.Statement {
	t.Helper()
	marked := &execRecorder{}
	if _, err := mainMarkStaleExcerpts(context.Background(), marked); err != nil {
		t.Fatalf("record main's MarkStaleExcerpts: %v", err)
	}
	if len(marked.statements) != 1 {
		t.Fatalf("main's MarkStaleExcerpts sent %d statements; the row measures its one", len(marked.statements))
	}
	return benchtime.Statement{SQL: marked.statements[0].sql, Args: marked.statements[0].args}
}

// storedExcerptsRead is the statement read, StoredExcerpts or main's, sends for the mentions of the
// issue key as somebody who proves no author reads them, recorded as it sent it, text and
// arguments. The read runs once on the runner's connection, which only reads.
func storedExcerptsRead(t *testing.T, runner *benchtime.Runner, name string,
	read func(context.Context, Queryer, model.Actor, string, string) (map[string]model.GraphExcerpt, error), issue string,
) benchtime.Statement {
	t.Helper()
	recorder := &statementRecorder{Queryer: runner.Conn()}
	if _, err := read(context.Background(), recorder, model.Actor{}, "issue", issue); err != nil {
		t.Fatalf("%s: read the excerpts of %s: %v", name, issue, err)
	}
	if len(recorder.statements) != 1 {
		t.Fatalf("%s sent %d statements; the row measures its one", name, len(recorder.statements))
	}
	return benchtime.Statement{SQL: recorder.statements[0].sql, Args: recorder.statements[0].args}
}

// execRecorder is an Execer that records each statement it is sent, text and arguments, and runs
// none: a write a measurement explains in a transaction it rolls back is taken from the function
// that sends it without that function writing anything.
type execRecorder struct {
	statements []recordedStatement
}

func (r *execRecorder) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	r.statements = append(r.statements, recordedStatement{sql: sql, args: args})
	return pgconn.CommandTag{}, nil
}
