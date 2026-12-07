package textversions

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/clock"
	"github.com/sjawhar/envoy/internal/dispatch/processes"
	"github.com/sjawhar/envoy/internal/dispatch/store"
)

// The restore is the rollback of the pass (RestoreSpecVectors, which envoy-dispatch
// keyword-versions-restore runs): it writes each issue version the pass narrowed whole again and
// deletes every mark, so a build before processes.KeywordSpecVectors, which reads each row's stored
// search as its whole vector and knows no mark, reads every version as it reads it today. It works
// in batches bounded as the pass's are (sweepRows, sweepBytes, sweepBoundsQuery, statementTimeout),
// each one READ COMMITTED transaction of its own that locks the fill's cursor row as a batch of the
// pass does, over the rows search_text_versions_spec marks 'version' in its primary key's order
// from a keyset cursor, and rests after each as long as it ran, as the pass does. Each batch
// writes a row whole again and deletes its mark in one statement (restoreQuery), so no snapshot
// sees a narrowed row without its mark. A mark whose token is not the cursor row's names a row of
// a table a reset has since emptied (lockedCursor): the batch deletes it and writes no row. A row
// whose spec vector is gone or whose parts reach the size guard (specVectorBoundSQL) keeps its
// narrowed vector and its mark, and is counted; once the
// batches have read the last mark, the restore deletes every 'row' mark.
const (
	// restoreFromQuery reads a batch's keys: the rows search_text_versions_spec marks 'version'
	// after the key ($1, $2) in its primary key's order, at most $3 of them, each with the bytes of
	// its vectors (sweepBytes), its own stored search and its spec version's artifact_versions.search,
	// as pg_column_size gives them of the stored values, which reads no TOAST value; 0 for a mark
	// whose row is gone.
	restoreFromQuery = `
	select s.id, s.event_seq,
	       coalesce(pg_column_size(v.search), 0)
	       + coalesce((select pg_column_size(a.search) from public.artifact_versions a
	                    where a.artifact_id = v.spec_artifact_id and a.number = v.spec_version), 0)
	  from public.search_text_versions_spec s
	  left join public.search_text_versions v on v.kind = 'issue' and v.id = s.id and v.event_seq = s.event_seq
	 where s.spec_vector = 'version' and (s.id, s.event_seq) > ($1::text, $2::integer)
	 order by s.id, s.event_seq
	 limit $3`

	// restoreRowMarksQuery deletes every 'row' mark, the last statement of a restore, and answers
	// how many of them carried another token than the cursor row's, which it reads once
	// (lockedCursor): marks of a table a reset emptied.
	restoreRowMarksQuery = `
	with deleted as (delete from public.search_text_versions_spec where spec_vector = 'row' returning fill_token)
	select count(*) filter (where fill_token is distinct from (select f.token from public.search_text_versions_fill f where f.id = 1))
	  from deleted`
)

// restoreQuery writes the rows ($1, $2: their ids and event_seqs) that search_text_versions_spec
// marks 'version' whole again, ts_filter(search, '{a}') || setweight(av.search, 'C')
// (specVectorWholeSQL), which is the search the relation answers for each (store.TextVersions,
// which spells it from the same text, store.TextVersionParts), and in the one statement deletes
// their marks. A mark counts only while its token is the cursor row's, which the statement reads
// once (lockedCursor): a mark of another token, which a fill of an earlier build leaves where it
// empties the table for a reset log, names a row of the table it emptied, and the statement
// deletes it and writes no row, as the relation reads it as no mark. It deletes the mark of a row
// that is gone too, which such a fill leaves the same way. It leaves a row and its mark as they
// stand where the row's spec vector is gone (av.search null), and where the parts of its whole
// vector pass the size guard (specVectorBoundSQL), which only a change of the spec version's
// stored vector since the pass compared it makes: an update of its markdown, which the trigger
// artifact_versions_search follows, or a write of the vector past that trigger. It answers how
// many rows it wrote, how many marks of another token it deleted, and the keys of the rows it
// left, in the key's order.
var restoreQuery = `
	with taken as materialized (
	  select r.id, r.event_seq, v.id is not null as held, c.stands,
	         case when c.stands and av.search is not null and not (` + specVectorBoundSQL + `) then ` + specVectorWholeSQL + ` end as whole
	    from unnest($1::text[], $2::integer[]) as r (id, event_seq)
	    join public.search_text_versions_spec s on s.id = r.id and s.event_seq = r.event_seq and s.spec_vector = 'version'
	    cross join lateral (
	      select s.fill_token is not distinct from (select f.token from public.search_text_versions_fill f where f.id = 1) as stands
	      offset 0) c
	    left join public.search_text_versions v on v.kind = 'issue' and v.id = r.id and v.event_seq = r.event_seq` +
	specVectorSourceSQL + `
	),
	restored as (
	  update public.search_text_versions v
	     set search = t.whole
	    from taken t
	   where t.whole is not null and v.kind = 'issue' and v.id = t.id and v.event_seq = t.event_seq
	  returning v.id, v.event_seq
	),
	unmarked as (
	  delete from public.search_text_versions_spec s
	   using (select id, event_seq from restored
	          union all select id, event_seq from taken where not held or not stands) d
	   where s.id = d.id and s.event_seq = d.event_seq
	)
	select (select count(*) from restored), (select count(*) from taken t where not t.stands),
	       coalesce((select array_agg(t.id order by t.id, t.event_seq) from taken t where t.held and t.stands and t.whole is null), '{}'),
	       coalesce((select array_agg(t.event_seq order by t.id, t.event_seq) from taken t where t.held and t.stands and t.whole is null), '{}')`

// RestoreRefusedError is a batch of the restore that wrote nothing because a live server process
// of a build that narrows the keyword table's issue versions serves (Processes, the oldest first)
// while no process of a build before processes.KeywordSpecVectors is in the fleet: that process's
// pass would narrow again each version the restore writes whole, since a row whole and unmarked
// is one the pass examines. A process of the earlier build in the fleet holds every pass
// (processes.EarlierKeywordSpecVectors), and so does a fleet of no process.
type RestoreRefusedError struct {
	Processes []processes.Process
}

// Error names each process by its instance id, its build and when it started.
func (e *RestoreRefusedError) Error() string {
	named := make([]string, len(e.Processes))
	for index, process := range e.Processes {
		named[index] = fmt.Sprintf("%s (%s, started %s)", process.ID, process.Build(), process.StartedAt.UTC().Format(time.RFC3339))
	}
	return "these live server processes narrow the keyword table's issue versions, and no process of a build that reads " +
		"no narrowed version is in the fleet to hold their pass: " + strings.Join(named, "; ")
}

// SpecVectorRestore is what a restore did: the rows marked 'version' it wrote whole again, whose
// marks it deleted; the rows it could not write, whose spec vector is gone or whose parts reach
// the size guard (restoreQuery), which
// keep their narrowed vector and their mark, with the first changedShown of them as
// "<key>/<event_seq>"; and the marks of a table a reset emptied, whose token is not the cursor
// row's, that it deleted and wrote no row for, of both kinds.
type SpecVectorRestore struct {
	Written, Failed, Stale int
	FailedRows             []string
}

// RestoreSpecVectors writes each issue version of the keyword table that the pass narrowed whole
// again and deletes its mark, in batches from the first mark to the last, and then deletes every
// 'row' mark, and answers what it did: the rollback before a build that reads no narrowed version.
// Each batch, and the last statement, first locks the fill's cursor row, so it waits for a batch
// of the pass under way (for sweepBoundsQuery's 1 s at most, and fails after it), then reads the
// fleet and writes nothing while a process of this build would narrow again
// (*RestoreRefusedError, with what it did before). A run stopped anywhere leaves each row whole
// and unmarked or narrowed and marked, so it can be run again at any time, and a run over a table
// with no mark writes nothing.
func RestoreSpecVectors(ctx context.Context, db *store.Store) (SpecVectorRestore, error) {
	f := newFiller(db.Pool, nil, clock.Real(), db.TextVersionsReachMargin)
	var restore SpecVectorRestore
	var after sweepKey
	for {
		result, err := f.restoreBatch(ctx, after)
		if err != nil {
			return restore, err
		}
		restore.Written += result.written
		restore.Stale += result.stale
		restore.Failed += len(result.failed)
		for _, key := range result.failed[:min(len(result.failed), changedShown-len(restore.FailedRows))] {
			restore.FailedRows = append(restore.FailedRows, fmt.Sprintf("%s/%d", key.ID, key.Seq))
		}
		if result.done {
			break
		}
		after = result.next
		if err := f.rest(ctx, result.took); err != nil {
			return restore, err
		}
	}
	var stale int
	err := f.restoreTx(ctx, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, restoreRowMarksQuery).Scan(&stale); err != nil {
			return fmt.Errorf("keyword spec vector restore: delete the marks of the rows kept whole: %w", err)
		}
		return nil
	})
	if err == nil {
		restore.Stale += stale
	}
	return restore, err
}

// restoreResult is what one batch of the restore did: the rows it wrote whole again, the marks of
// another token than the cursor row's it deleted, the keys of the rows it left, in order, the key
// its next batch reads after, whether it read the last mark, and how long it took.
type restoreResult struct {
	written, stale int
	failed         []sweepKey
	next           sweepKey
	done           bool
	took           time.Duration
}

// restoreBatch writes one batch of the restore: it reads at most maxSweepRows marks 'version'
// after the key after, in the primary key's order (restoreFromQuery), and takes of them the rows
// within the bounds of a batch of the pass (filler.batchFull), of which only sweepBytes can cut a
// read of maxSweepRows marks, the first whatever its bytes, so a row whose vectors pass the bound
// alone is a batch alone; bounds its statement by their bytes (statementTimeout); and writes them
// whole again and deletes their marks (restoreQuery). It stops reading at the first mark past
// sweepBytes. Its next is the last key it took; it is done where it read fewer marks than
// maxSweepRows and took every one.
func (f *filler) restoreBatch(ctx context.Context, after sweepKey) (restoreResult, error) {
	started := f.clock.Now()
	var result restoreResult
	err := f.restoreTx(ctx, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, restoreFromQuery, after.ID, after.Seq, f.maxSweepRows)
		if err != nil {
			return fmt.Errorf("keyword spec vector restore: read the marks after %s/%d: %w", after.ID, after.Seq, err)
		}
		var ids []string
		var seqs []int32
		var read int
		var bytesRead int64
		cut := false
		for rows.Next() {
			var row sweepRow
			if err := rows.Scan(&row.key.ID, &row.key.Seq, &row.bytes); err != nil {
				rows.Close()
				return fmt.Errorf("keyword spec vector restore: read the marks after %s/%d: %w", after.ID, after.Seq, err)
			}
			read++
			if f.batchFull(len(ids), bytesRead, row.bytes) {
				cut = true
				break
			}
			ids, seqs = append(ids, row.key.ID), append(seqs, row.key.Seq)
			bytesRead += row.bytes
			result.next = row.key
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return fmt.Errorf("keyword spec vector restore: read the marks after %s/%d: %w", after.ID, after.Seq, err)
		}
		result.done = !cut && read < f.maxSweepRows
		if len(ids) == 0 {
			return nil
		}
		if _, err := tx.Exec(ctx, batchStatementQuery, statementTimeout(bytesRead)); err != nil {
			return fmt.Errorf("keyword spec vector restore: bound the batch's statements: %w", err)
		}
		var failedIDs []string
		var failedSeqs []int32
		if err := tx.QueryRow(ctx, restoreQuery, ids, seqs).Scan(&result.written, &result.stale, &failedIDs, &failedSeqs); err != nil {
			return fmt.Errorf("keyword spec vector restore: write %d issue rows whole from %s/%d: %w", len(ids), ids[0], seqs[0], err)
		}
		for index, id := range failedIDs {
			result.failed = append(result.failed, sweepKey{ID: id, Seq: failedSeqs[index]})
		}
		return nil
	})
	if err != nil {
		return restoreResult{}, err
	}
	result.took = f.clock.Now().Sub(started)
	return result, nil
}

// restoreTx runs write in one READ COMMITTED transaction bounded as a batch of the pass is
// (sweepBoundsQuery), after a lock of the fill's cursor row (lockCursorRow) and a read of the
// fleet that answers *RestoreRefusedError, having written nothing, while a live process of a build
// that narrows issue versions serves and no process of an earlier build is in the fleet; and
// commits. The lock comes before the read of the fleet, as in a batch of the pass (filler.sweep),
// so the two take turns: a batch of the pass under way, which may have read the fleet just before
// a process of an earlier build registered, commits its marks before this transaction reads the
// fleet and the marks, never on keys the restore's keyset cursor has already passed, and a batch
// of the pass that follows reads the fleet after this transaction has.
func (f *filler) restoreTx(ctx context.Context, write func(pgx.Tx) error) error {
	ctx = store.WithTransactionTracking(ctx)
	tx, err := f.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return fmt.Errorf("keyword spec vector restore: begin a batch: %w", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(ctx, sweepBoundsQuery, statementTimeout(0)); err != nil {
		return fmt.Errorf("keyword spec vector restore: bound the batch: %w", err)
	}
	if err := lockCursorRow(ctx, tx); err != nil {
		return err
	}
	narrowing, err := narrowingProcesses(ctx, tx)
	if err != nil {
		return err
	}
	if len(narrowing) > 0 {
		return &RestoreRefusedError{Processes: narrowing}
	}
	if err := write(tx); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("keyword spec vector restore: commit the batch: %w", err)
	}
	return nil
}

// lockCursorRow locks the fill's cursor row for tx as a batch of the fill or of the pass does
// (lockCursorQuery), within sweepBoundsQuery's lock_timeout, and creates none where none is: a
// database whose fill never wrote has no mark to restore, and a restore writes nothing there. A row
// a reset emptied and wrote again while the lock waited is gone from the lock's snapshot, so it is
// locked again once, as lockCursor reads it again.
func lockCursorRow(ctx context.Context, tx pgx.Tx) error {
	for attempt := 0; ; attempt++ {
		tag, err := tx.Exec(ctx, lockCursorQuery)
		switch {
		case err != nil:
			return fmt.Errorf("keyword spec vector restore: lock the keyword fill's cursor: %w", err)
		case tag.RowsAffected() > 0 || attempt > 0:
			return nil
		}
	}
}

// narrowingProcesses answers the live server processes whose pass would narrow again a version
// the restore writes whole (processes.NarrowingKeywordVersions): none while a process of a build
// before processes.KeywordSpecVectors is in the fleet (processes.EarlierKeywordSpecVectors), since
// every batch of the pass then writes nothing.
func narrowingProcesses(ctx context.Context, tx pgx.Tx) ([]processes.Process, error) {
	earlier, err := processes.EarlierKeywordSpecVectors(ctx, tx)
	if err != nil {
		return nil, fmt.Errorf("keyword spec vector restore: %w", err)
	}
	if earlier {
		return nil, nil
	}
	narrowing, err := processes.NarrowingKeywordVersions(ctx, tx)
	if err != nil {
		return nil, fmt.Errorf("keyword spec vector restore: %w", err)
	}
	return narrowing, nil
}
