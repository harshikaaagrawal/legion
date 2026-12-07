package textversions

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/clock"
	"github.com/sjawhar/envoy/internal/dispatch/duty"
	"github.com/sjawhar/envoy/internal/dispatch/processes"
	"github.com/sjawhar/envoy/internal/dispatch/store"
)

// The keyword table's pass narrows each issue version that a later version of the same issue has
// replaced, so its row stores its spec's vector once (migration 20261202072449). An issue row's
// whole vector is its key and title at weight A and its spec version's text at weight C
// (issue_search_vector), and the spec version's own vector is already stored in
// artifact_versions.search, the row the issue row names by spec_artifact_id and spec_version
// (av). Where the whole vector equals ts_filter(whole, '{a}') || setweight(av.search, 'C') byte for
// byte, the pass stores ts_filter(whole, '{a}') || strip(av.search) in its place and marks the row
// 'version' in search_text_versions_spec; store.TextVersions.SQL() gives the whole vector back. It
// marks 'row' each replaced issue version it keeps whole. Each mark carries the token of the
// fill's cursor row the batch locked (lockedCursor), and counts only while that row holds it. The
// fill writes every version whole and marks none, so an issue's latest version is whole and
// unmarked, and the pass examines it once a later version replaces it: a row with a mark that
// counts is never examined again.
//
// The pass works in batches (filler.sweep), each one READ COMMITTED transaction of its own, of two
// kinds: a first sweep's, which walks the issue rows by the primary key from a keyset cursor
// (filler.sweepFrom), and one over the replaced rows of given issues (filler.sweepKeys). A serving
// process runs it under the fill's hold, between the fill's passes (runner.specVectors): the
// first sweep of each hold, and then the keys of the issues whose versions the fill wrote since
// (filler.keep). SweepToEnd runs one whole first sweep, for tests and tools.
const (
	// sweepRows and sweepBytes bound one batch of the pass: at most 200 issue rows, and at most
	// 2 MB of the vectors it reads, each row's stored search and its spec version's
	// artifact_versions.search as pg_column_size gives them, which reads no TOAST value. The first
	// row is in the batch whatever its bytes, so a row whose vectors pass the bound alone is a
	// batch alone.
	sweepRows  = 200
	sweepBytes = 2 << 20
	// sweepKeysRead bounds what a first sweep's batch reads of the primary key: 5,000 keys of
	// issue rows, in pages (filler.sweepFrom), of which it takes those replaced and unmarked within
	// the bounds above, so a sweep of a table whose rows are latest or marked reads its keys in few
	// batches.
	sweepKeysRead = 5000
	// sweepStaleMarks bounds what one batch of a first sweep deletes of the marks of a table a
	// reset emptied (sweepStaleMarksQuery): 5,000 marks, by their primary key. A batch that
	// deletes that many takes no row, and the next batch deletes again, until one deletes fewer.
	sweepStaleMarks = 5000
	// changedShown is how many of the rows whose spec vector changed the line that names them
	// names (changedMessage); it counts them all.
	changedShown = 10
)

// sweepBoundsQuery bounds a batch of the pass: a lock it waits 1 s for at most, the cursor row's
// included, so a batch never queues long behind a fill batch or a reset of another process; a
// pause between its statements of 10 s at most, as a fill batch's (batchBoundsQuery); and each
// statement's time ($1, statementTimeout).
const sweepBoundsQuery = `select set_config('lock_timeout', '1s', true),
       set_config('idle_in_transaction_session_timeout', '10s', true),
       set_config('statement_timeout', $1, true)`

// The lines of the pass: each batch's, at debug level; a first sweep's progress, at most each
// progressEvery while it works, and its end; the marks of a table a reset emptied that a first
// sweep deleted, once it has deleted the last, where it deleted any; the rows a first sweep found
// naming a spec vector that changed since the pass compared them, at ERROR; and a pass that
// writes nothing while a process of an earlier build serves, once while it lasts.
const (
	sweepMessage     = "dispatch: the keyword spec vector pass wrote a batch"
	sweepingMessage  = "dispatch: the keyword spec vector sweep is under way"
	sweptMessage     = "dispatch: the keyword spec vectors swept"
	staleMessage     = "dispatch: the keyword spec vector sweep deleted the marks of a keyword table a reset emptied"
	changedMessage   = "dispatch: a keyword version names a spec vector that changed"
	sweepHeldMessage = "dispatch: the keyword spec vector pass writes nothing while a process of a build that reads no narrowed keyword version serves"
)

// specVectorParts are the two parts an issue row v's whole vector recomposes from, over av, the
// version of its primary document that it names, as the relation spells them
// (store.TextVersionParts), so the pass compares a row with the whole vector the relation answers
// once it is narrowed, and the restore writes that vector back.
var specVectorParts = store.TextVersionPartsOf("v.search", "av.search")

// specVectorSourceSQL joins an issue row v of the keyword table to the version of its primary
// document that it names (av, none where it names none) and makes the two parts its whole vector
// recomposes from (specVectorParts), once for each row (offset 0 keeps the planner from copying
// them into each expression that reads them): w.head, the key and the title at weight A with their
// positions (ts_filter(v.search, '{a}')), and w.spec, the spec version's vector at weight C, the
// one read of av.search's value. A whole vector is head || C(spec), where the spec's positions
// follow the head's, and ts_filter keeps of a lexeme of both only its positions at weight A, so
// the join of the two parts gives the whole vector again exactly where av.search is the vector
// issue_search_vector made of the same markdown. It is the source of the pass's decision
// (specVectorDecisionSQL) and of the narrowed vector (specVectorNarrowedSQL), and of a restore
// that writes a narrowed row whole again (specVectorWholeSQL): ts_filter of a narrowed row keeps
// its head too, since a stripped lexeme has no position to keep.
var specVectorSourceSQL = `
	  left join public.artifact_versions av on av.artifact_id = v.spec_artifact_id and av.number = v.spec_version
	  cross join lateral (select ` + specVectorParts.Head + ` as head, ` + specVectorParts.Spec + ` as spec offset 0) w`

// specVectorWholeSQL is an issue row's whole vector made again from its parts as
// specVectorSourceSQL makes them, joined as the relation joins them (store.TextVersionParts.Whole).
var specVectorWholeSQL = store.TextVersionParts{Head: "w.head", Spec: "w.spec"}.Whole()

// specVectorNarrowedSQL is what a row the pass marks 'version' stores in place of its whole
// vector: the key and the title with their positions, and the spec's lexemes without positions
// or weights, which the GIN index still holds. strip of w.spec is strip(av.search) byte for byte,
// since setweight keeps every lexeme and strip drops the weight it gave them.
const specVectorNarrowedSQL = `w.head || strip(w.spec)`

// specVectorDecisionSQL decides an issue row v, which must be whole, joined as specVectorSourceSQL
// joins it: 'version' where its vector equals its whole vector made again from its parts
// (specVectorWholeSQL), byte for byte; 'row' where it does not, where the spec version's vector
// holds no lexeme, where the parts pass the size guard (specVectorBoundSQL), and where the row names
// no spec version or one with no markdown; and null, for a later sweep, where the spec version has
// markdown and no vector (specVectorLeftSQL).
//
// It never raises: the case tests the guard before the comparison, and PostgreSQL evaluates a
// case's arms in order.
var specVectorDecisionSQL = `case
	         when ` + specVectorLeftSQL + ` then null
	         when av.markdown is null then 'row'
	         when length(w.spec) = 0 or ` + specVectorBoundSQL + ` then 'row'
	         when v.search = (` + specVectorWholeSQL + `) then 'version'
	         else 'row'
	       end`

// specVectorLeftSQL is whether the spec version av that an issue row names has markdown and no
// vector, which only a write of artifact_versions.search past its trigger leaves: the pass cannot
// compare such a row, and leaves it unmarked for a later first sweep (specVectorDecisionSQL,
// sweepKeysQuery). It reads whether each column is null, and so no TOAST value.
const specVectorLeftSQL = `av.markdown is not null and av.search is null`

// specVectorBoundSQL is the size guard of the join of an issue row's parts (specVectorWholeSQL),
// true where the join may raise. The join raises (SQLSTATE 54000) where the parts' lexemes and
// positions pass the 1,048,575 bytes PostgreSQL allows one tsvector (migration 0087), which a
// spec version whose vector issue_search_vector halved reaches: its words and the issue's key and
// title together pass that bound. pg_column_size of each part, as made in memory and so
// uncompressed, bounds what the join holds of it (its lexemes, their positions and their
// alignment, and four bytes of entry for each lexeme besides), so the guard, a sum of 1,000,000
// bytes or more, is true wherever the join would pass the bound. pg_column_size(av.search) as
// stored would not do: PostgreSQL compresses a large vector, and a spec vector of 1,397,922 bytes
// is stored in 719,581. The pass keeps whole each row the guard holds (specVectorDecisionSQL), and
// the restore leaves such a row as it stands (restoreQuery).
const specVectorBoundSQL = `pg_column_size(w.head) + pg_column_size(w.spec) >= 1000000`

// sweepCandidatesSQL is what a batch reads of each issue row it may take, over the table k: its
// mark, read once (m: spec_vector and spec_vector_bytes, null for a row with none); whether it is
// unmarked and replaced (a later row of the same issue), the mark tested first, so a marked row
// reads no later row; and, for a row that is both, the bytes of its vectors, its own stored search
// and its spec version's (sweepBytes), as pg_column_size gives them of the stored values.
const sweepCandidatesSQL = `
	  left join lateral (
	    select s.spec_vector, s.spec_vector_bytes from public.search_text_versions_spec s
	     where s.id = k.id and s.event_seq = k.event_seq
	    offset 0) m on true
	  cross join lateral (
	    select m.spec_vector is null
	       and exists (select from public.search_text_versions l
	                    where l.kind = 'issue' and l.id = k.id and l.event_seq > k.event_seq) as candidate
	    offset 0) c
	  cross join lateral (
	    select case when c.candidate
	             then pg_column_size(k.search)
	                  + coalesce((select pg_column_size(a.search) from public.artifact_versions a
	                               where a.artifact_id = k.spec_artifact_id and a.number = k.spec_version), 0)
	           end as bytes
	    offset 0) b`

// sweepFromQuery reads a first sweep's keys: the issue rows after the key ($1, $2) in the
// primary key's order, at most $3 of them, each with whether the batch may take it and its
// vectors' bytes (sweepCandidatesSQL), and, of a row marked 'version', the first sweep's check of
// the spec vector it names: the bytes of the vector the pass compared it with (spec_vector_bytes)
// and of the vector stored now (pg_column_size(av.search), which reads the TOAST pointer alone),
// null where none is. The keys are read through the primary key, in its order; the rows a batch
// takes are read again by their keys.
const sweepFromQuery = `
	select k.id, k.event_seq, c.candidate, coalesce(b.bytes, 0),
	       case when m.spec_vector = 'version' then m.spec_vector_bytes end,
	       case when m.spec_vector = 'version'
	         then (select pg_column_size(a.search) from public.artifact_versions a
	                where a.artifact_id = k.spec_artifact_id and a.number = k.spec_version)
	       end
	  from (select t.id, t.event_seq, t.search, t.spec_artifact_id, t.spec_version
	          from public.search_text_versions t
	         where t.kind = 'issue' and (t.kind, t.id, t.event_seq) > ('issue', $1::text, $2::integer)
	         order by t.kind, t.id, t.event_seq
	         limit $3) k` + sweepCandidatesSQL + `
	 order by k.id, k.event_seq`

// sweepKeysQuery reads the replaced and unmarked issue rows of the issues $1, by the primary key's
// prefix (kind, id), in the key's order, at most $2 of them, each with its vectors' bytes, but for
// a row the decision leaves for a later sweep (specVectorLeftSQL). Such a row stays replaced and
// unmarked, so a round over its issue's key that took it would take it again in each batch and
// never end; a first sweep, whose cursor moves past it, examines it and counts it left.
const sweepKeysQuery = `
	select k.id, k.event_seq, coalesce(b.bytes, 0)
	  from public.search_text_versions k` + sweepCandidatesSQL + `
	 where k.kind = 'issue' and k.id = any($1::text[]) and c.candidate
	   and not exists (select from public.artifact_versions av
	                    where av.artifact_id = k.spec_artifact_id and av.number = k.spec_version and ` + specVectorLeftSQL + `)
	 order by k.id, k.event_seq
	 limit $2`

// sweepNarrowQuery decides the issue rows ($1, $2: their ids and event_seqs) that have no mark yet
// (specVectorDecisionSQL), and in the one statement narrows the rows it decides 'version'
// (specVectorNarrowedSQL) and writes the mark of each row it decides: 'version' with the bytes of
// the spec vector it was compared with (pg_column_size of the stored value, which reads the TOAST
// pointer alone and which a later sweep reads again), and 'row' for each row it keeps whole, each
// with the cursor row's token ($3, lockedCursor) the batch read with its lock. So no snapshot sees
// a narrowed row without its mark. It answers how many rows it decided, how many it narrowed, how
// many it marked 'version', how many it decided 'row', the bytes of the narrowed rows' vectors
// before and after, and how many it left for a later sweep.
var sweepNarrowQuery = `
	with decided as materialized (
	  select v.id, v.event_seq, x.spec_vector, pg_column_size(v.search) as whole_bytes,
	         pg_column_size(av.search) as spec_bytes,
	         case when x.spec_vector = 'version' then ` + specVectorNarrowedSQL + ` end as narrowed
	    from unnest($1::text[], $2::integer[]) as r (id, event_seq)
	    join public.search_text_versions v on v.kind = 'issue' and v.id = r.id and v.event_seq = r.event_seq` +
	specVectorSourceSQL + `
	    cross join lateral (select ` + specVectorDecisionSQL + ` as spec_vector offset 0) x
	   where not exists (select from public.search_text_versions_spec s where s.id = v.id and s.event_seq = v.event_seq)
	),
	narrowed as (
	  update public.search_text_versions v
	     set search = d.narrowed
	    from decided d
	   where d.spec_vector = 'version' and v.kind = 'issue' and v.id = d.id and v.event_seq = d.event_seq
	  returning pg_column_size(v.search) as bytes
	),
	marked as (
	  insert into public.search_text_versions_spec (id, event_seq, spec_vector, spec_vector_bytes, fill_token)
	  select d.id, d.event_seq, d.spec_vector, case when d.spec_vector = 'version' then d.spec_bytes end, $3::uuid
	    from decided d where d.spec_vector is not null
	  returning spec_vector
	)
	select (select count(*) from decided), (select count(*) from narrowed),
	       (select count(*) from marked m where m.spec_vector = 'version'),
	       (select count(*) from decided d where d.spec_vector = 'row'),
	       coalesce((select sum(d.whole_bytes) from decided d where d.spec_vector = 'version'), 0),
	       coalesce((select sum(n.bytes) from narrowed n), 0),
	       (select count(*) from decided d where d.spec_vector is null)`

// sweepStaleMarksQuery deletes, by their primary key, at most $2 marks whose token is not the
// cursor row's ($1, lockedCursor): marks a fill of the table wrote before a reset emptied it, which
// name no row of this table. A reset of this build's fill deletes every mark (emptyMarksQuery),
// but one of an earlier build's knows no mark and leaves them. The first batches of each first
// sweep, and so of each hold, run it, one statement a batch, until one deletes fewer than $2
// (sweepStaleMarks), before any batch takes a row.
const sweepStaleMarksQuery = `
	delete from public.search_text_versions_spec s
	 using (select t.id, t.event_seq from public.search_text_versions_spec t where t.fill_token <> $1::uuid limit $2) d
	 where s.id = d.id and s.event_seq = d.event_seq`

// ErrSpecVectorsHeld is a batch of the pass that wrote nothing because a process of a build
// before processes.KeywordSpecVectors is in the fleet (processes.EarlierKeywordSpecVectors): such
// a build reads a narrowed row's stored vector as its whole one. SweepToEnd answers it, wrapped,
// with what it did before.
var ErrSpecVectorsHeld = errors.New("a process of a build that reads no narrowed keyword version is in the fleet")

// SpecVectorSweep is what a sweep of the pass did, the counts its end line carries: the issue rows
// it examined, of those the rows it narrowed, the rows it kept whole (marked 'row') and the rows
// it left for a later sweep (their spec version has markdown and no vector), the bytes of the
// narrowed rows' vectors before and after (pg_column_size), the rows marked 'version' whose spec
// vector its check found gone or changed since the pass compared them (changedMessage), and the
// marks of a table a reset emptied that it deleted (sweepStaleMarksQuery).
type SpecVectorSweep struct {
	Examined, Narrowed, KeptWhole, Left int
	BytesBefore, BytesAfter             int64
	Changed, Stale                      int
}

// add counts a batch's work into s.
func (s *SpecVectorSweep) add(r sweepResult) {
	s.Examined += r.examined
	s.Narrowed += r.narrowed
	s.KeptWhole += r.keptWhole
	s.Left += r.left
	s.BytesBefore += r.bytesBefore
	s.BytesAfter += r.bytesAfter
	s.Changed += r.changed
	s.Stale += r.stale
}

// SweepToEnd runs one whole first sweep of the pass, from the first issue row to the last, in its
// batches, with no hold and no pause or rest, and answers what it did: for tests and tools, as
// FillToHorizon is for the fill. Each batch takes the lock on the fill's cursor row and reads the
// event log and the fleet as a serving process's pass does, so a sweep and a fill that run at once
// take turns on the cursor row. A batch that finds a process of an earlier build in the fleet ends
// the sweep with ErrSpecVectorsHeld, and one that finds the event log reset under the cursor ends
// it with an error, both having written nothing; a fill batch then empties the table. A sweep that
// reaches the last issue row logs the rows whose spec vector changed, as the pass does
// (filler.reportChanged), to the default logger, where FillToHorizon logs too.
func SweepToEnd(ctx context.Context, db *store.Store) (SpecVectorSweep, error) {
	f := newFiller(db.Pool, nil, clock.Real(), db.TextVersionsReachMargin)
	var swept SpecVectorSweep
	var changed []changedSpecVector
	var after sweepKey
	for {
		result, err := f.sweepFrom(ctx, after)
		switch {
		case err != nil:
			return swept, err
		case result.held:
			return swept, fmt.Errorf("keyword spec vector sweep: %w", ErrSpecVectorsHeld)
		case result.reset:
			return swept, errors.New("keyword spec vector sweep: the event log was reset under the keyword fill's cursor, and the next fill batch empties the table")
		}
		swept.add(result)
		changed = firstChanged(changed, result.changedRows)
		if result.done {
			f.reportChanged(swept.Changed, changed)
			return swept, nil
		}
		after = result.next
	}
}

// sweepKey is a key of the keyword table's primary key past its kind, 'issue': an issue's key and
// the event_seq of one of its versions. The zero value stands before every issue row, since no
// issue's key is empty.
type sweepKey struct {
	ID  string
	Seq int32
}

// sweepResult is what one batch of the pass did.
type sweepResult struct {
	// keys is how many keys of the primary key a first sweep's batch read.
	keys int
	// examined is how many rows the batch decided or left, of which narrowed it narrowed and marked
	// 'version', keptWhole it marked 'row' and left it left for a later sweep; bytesRead is what
	// their vectors count against sweepBytes, and bytesBefore and bytesAfter the bytes of the
	// narrowed rows' vectors before and after.
	examined, narrowed, keptWhole, left int
	bytesRead, bytesBefore, bytesAfter  int64
	// changed is how many rows marked 'version' a first sweep's batch read whose spec vector is
	// gone or changed since the pass compared them, and changedRows the first changedShown of
	// them.
	changed     int
	changedRows []changedSpecVector
	// next is the key a first sweep's next batch reads after, and done whether this one read the
	// last issue row, so the sweep has no key left. full is a keys batch that left rows of its
	// issues for another batch.
	next       sweepKey
	done, full bool
	// stale is how many marks of a table a reset emptied a batch of a first sweep that had taken
	// no row deleted (sweepStaleMarksQuery), and staleDone whether it deleted fewer than the
	// bound, so none is left and the batch went on to take its rows. A batch that deleted the
	// bound took no row, and its next is the key it read after, so the next batch deletes again.
	stale     int
	staleDone bool
	// held is a batch that wrote nothing because a process of an earlier build is in the fleet,
	// and reset one that wrote nothing because the event log was reset under the fill's cursor.
	held, reset bool
	took        time.Duration
}

// changedSpecVector is a row marked 'version' whose spec vector a first sweep found gone or
// changed (sweepFromQuery): its key, the bytes of the vector the pass compared it with
// (spec_vector_bytes), and those of the vector stored now, nil where none is. The relation gives
// such a row whole from a vector that is no longer the one the pass proved it from, or gives its
// narrowed vector where none is left (store.TextVersions.SQL).
type changedSpecVector struct {
	key    sweepKey
	marked int32
	stored *int32
}

// String is how the line that names the row names it: its key, and the spec vector's bytes then
// and now.
func (c changedSpecVector) String() string {
	if c.stored == nil {
		return fmt.Sprintf("%s/%d: compared with a spec vector of %d bytes, which is gone", c.key.ID, c.key.Seq, c.marked)
	}
	return fmt.Sprintf("%s/%d: compared with a spec vector of %d bytes, which now holds %d", c.key.ID, c.key.Seq, c.marked, *c.stored)
}

// firstChanged is rows with more after them, to changedShown rows at most.
func firstChanged(rows, more []changedSpecVector) []changedSpecVector {
	return append(rows, more[:min(len(more), changedShown-len(rows))]...)
}

// reportChanged logs, at ERROR, how many rows marked 'version' a first sweep found whose spec
// vector is gone or changed since the pass compared them, which only a change of the spec
// version's stored vector makes: an update of its markdown, which the trigger
// artifact_versions_search follows, or a write of the vector past that trigger; with the first of
// them (rows), and nothing for none.
func (f *filler) reportChanged(count int, rows []changedSpecVector) {
	if count == 0 {
		return
	}
	named := make([]string, len(rows))
	for index, row := range rows {
		named[index] = row.String()
	}
	f.logger.Error(changedMessage, "count", count, "rows", named)
}

// sweepRow is a row a batch takes, and its vectors' bytes (sweepBytes).
type sweepRow struct {
	key   sweepKey
	bytes int64
}

// batchFull is whether a batch of the pass or of the restore that has taken rows rows, of
// bytesRead bytes of vectors, is full before a row of bytes more: it holds maxSweepRows rows, or
// it holds one and the row would take it past sweepBytes. The first row is in a batch whatever its
// bytes, so a row whose vectors pass the bound alone is a batch alone.
func (f *filler) batchFull(rows int, bytesRead, bytes int64) bool {
	return rows == f.maxSweepRows || (rows > 0 && bytesRead+bytes > sweepBytes)
}

// sweepFrom writes one batch of a first sweep: it reads at most sweepKeysRead keys of issue rows
// after the key after, in the primary key's order, and takes of them the replaced and unmarked
// rows within the batch's bounds (maxSweepRows, sweepBytes). It reads them in pages of
// maxSweepRows+1 keys (sweepFromQuery), each after the last key the one before read, and reads
// another only while no bound has cut it, the last page came back full and it has read fewer than
// sweepKeysRead keys, so a batch that a bound cuts reads no page past the one it was cut in. The
// pages read the rows one statement would: every writer of the table locks the fill's cursor row,
// which the batch holds. Its next is the last key it read, or, where a bound cut it, the key
// before the first row it did not take; it is done where it read fewer keys than sweepKeysRead
// and took every row it read. It counts each row marked 'version' up to next whose spec vector is
// gone or changed size since the pass compared it (changed), so a whole first sweep checks each
// such row once.
func (f *filler) sweepFrom(ctx context.Context, after sweepKey) (sweepResult, error) {
	return f.sweep(ctx, after == sweepKey{}, func(ctx context.Context, tx pgx.Tx, result *sweepResult) ([]sweepRow, error) {
		var taken []sweepRow
		next, cut := after, false
		for {
			page := min(f.maxSweepRows+1, sweepKeysRead-result.keys)
			rows, err := tx.Query(ctx, sweepFromQuery, next.ID, next.Seq, page)
			if err != nil {
				return nil, fmt.Errorf("keyword spec vector pass: read the issue rows after %s/%d: %w", after.ID, after.Seq, err)
			}
			read := 0
			for rows.Next() {
				var row sweepRow
				var candidate bool
				var marked, stored *int32
				if err := rows.Scan(&row.key.ID, &row.key.Seq, &candidate, &row.bytes, &marked, &stored); err != nil {
					rows.Close()
					return nil, fmt.Errorf("keyword spec vector pass: read the issue rows after %s/%d: %w", after.ID, after.Seq, err)
				}
				read++
				if marked != nil && (stored == nil || *stored != *marked) {
					result.changed++
					result.changedRows = firstChanged(result.changedRows, []changedSpecVector{{key: row.key, marked: *marked, stored: stored}})
				}
				if candidate {
					if f.batchFull(len(taken), result.bytesRead, row.bytes) {
						cut = true
						break
					}
					taken = append(taken, row)
					result.bytesRead += row.bytes
				}
				next = row.key
			}
			rows.Close()
			if err := rows.Err(); err != nil {
				return nil, fmt.Errorf("keyword spec vector pass: read the issue rows after %s/%d: %w", after.ID, after.Seq, err)
			}
			result.keys += read
			if cut || read < page || result.keys == sweepKeysRead {
				break
			}
		}
		result.next, result.done = next, !cut && result.keys < sweepKeysRead
		return taken, nil
	})
}

// sweepKeys writes one batch over the replaced and unmarked rows of the issues keys, by the
// primary key's prefix (kind, id), within the batch's bounds (maxSweepRows, sweepBytes): the work
// of the pass once a first sweep has ended, over the issues whose versions the fill wrote since.
// It takes no row the decision would leave for a later sweep (sweepKeysQuery), so the rows one
// batch takes are marked and the next batch of the round takes others. Its full is whether it left
// rows it can take for another batch.
func (f *filler) sweepKeys(ctx context.Context, keys []string) (sweepResult, error) {
	return f.sweep(ctx, false, func(ctx context.Context, tx pgx.Tx, result *sweepResult) ([]sweepRow, error) {
		rows, err := tx.Query(ctx, sweepKeysQuery, keys, f.maxSweepRows+1)
		if err != nil {
			return nil, fmt.Errorf("keyword spec vector pass: read the replaced rows of %d issues: %w", len(keys), err)
		}
		defer rows.Close()
		var taken []sweepRow
		for rows.Next() {
			var row sweepRow
			if err := rows.Scan(&row.key.ID, &row.key.Seq, &row.bytes); err != nil {
				return nil, fmt.Errorf("keyword spec vector pass: read the replaced rows of %d issues: %w", len(keys), err)
			}
			if result.full {
				continue
			}
			if f.batchFull(len(taken), result.bytesRead, row.bytes) {
				result.full = true
				continue
			}
			taken = append(taken, row)
			result.bytesRead += row.bytes
		}
		if err := rows.Err(); err != nil {
			return nil, fmt.Errorf("keyword spec vector pass: read the replaced rows of %d issues: %w", len(keys), err)
		}
		return taken, nil
	})
}

// sweep writes one batch of the pass in one READ COMMITTED transaction, bounded by
// sweepBoundsQuery: it locks the fill's cursor row as a fill batch does (lockCursor), so it runs
// after any fill batch or reset of the log another process has under way and before the next;
// makes the checks a fill batch makes (checkHoldAndLog) and writes nothing where the hold is no
// longer this holder's (duty.ErrHoldLost) or the log was reset under the cursor, whose rows the
// next fill batch empties; reads the fleet and writes nothing while a process of an earlier build
// is in it (processes.EarlierKeywordSpecVectors, result.held); in a batch of a first sweep that
// has taken no row yet (first), deletes at most maxStaleMarks marks of a table a reset emptied
// (sweepStaleMarksQuery), and where it deleted that many commits with no row taken, so the next
// batch deletes again; takes its rows (pick); bounds its statements by their vectors' bytes
// (statementTimeout); narrows the rows whose comparison holds and writes the mark of each row it
// decides in one statement (sweepNarrowQuery); calls sweepWritten, where a test set it; and
// commits.
func (f *filler) sweep(ctx context.Context, first bool, pick func(context.Context, pgx.Tx, *sweepResult) ([]sweepRow, error)) (sweepResult, error) {
	started := f.clock.Now()
	ctx = store.WithTransactionTracking(ctx)
	tx, err := f.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return sweepResult{}, fmt.Errorf("keyword spec vector pass: begin a batch: %w", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(ctx, sweepBoundsQuery, statementTimeout(0)); err != nil {
		return sweepResult{}, fmt.Errorf("keyword spec vector pass: bound the batch: %w", err)
	}
	cursor, err := f.lockCursor(ctx, tx)
	if err != nil {
		return sweepResult{}, err
	}
	_, reset, err := f.checkHoldAndLog(ctx, tx, cursor, "keyword spec vector pass")
	switch {
	case err != nil:
		return sweepResult{}, err
	case reset:
		return sweepResult{reset: true}, nil
	}
	earlier, err := processes.EarlierKeywordSpecVectors(ctx, tx)
	if err != nil {
		return sweepResult{}, fmt.Errorf("keyword spec vector pass: %w", err)
	}
	if earlier {
		return sweepResult{held: true}, nil
	}
	var result sweepResult
	if first {
		tag, err := tx.Exec(ctx, sweepStaleMarksQuery, cursor.token, f.maxStaleMarks)
		if err != nil {
			return sweepResult{}, fmt.Errorf("keyword spec vector pass: delete the marks of a table a reset emptied: %w", err)
		}
		result.stale = int(tag.RowsAffected())
		result.staleDone = result.stale < f.maxStaleMarks
	}
	if !first || result.staleDone {
		taken, err := pick(ctx, tx, &result)
		if err != nil {
			return sweepResult{}, err
		}
		if len(taken) > 0 {
			if err := f.narrow(ctx, tx, cursor.token, taken, &result); err != nil {
				return sweepResult{}, err
			}
		}
	}
	if f.sweepWritten != nil {
		f.sweepWritten(ctx, tx, result)
	}
	if err := tx.Commit(ctx); err != nil {
		return sweepResult{}, fmt.Errorf("keyword spec vector pass: commit the batch: %w", err)
	}
	result.took = f.clock.Now().Sub(started)
	f.logger.Debug(sweepMessage,
		"keys", result.keys, "examined", result.examined, "narrowed", result.narrowed, "kept_whole", result.keptWhole,
		"left", result.left, "changed", result.changed, "stale", result.stale, "bytes_read", result.bytesRead,
		"bytes_before", result.bytesBefore, "bytes_after", result.bytesAfter, "next_id", result.next.ID,
		"next_seq", result.next.Seq, "done", result.done, "full", result.full, "batch_ms", result.took.Milliseconds())
	return result, nil
}

// narrow decides the rows taken in tx, and in one statement narrows those whose comparison holds
// and writes the mark of each row it decides, with token, the cursor row's (sweepNarrowQuery), and
// counts them into result.
func (f *filler) narrow(ctx context.Context, tx pgx.Tx, token uuid.UUID, taken []sweepRow, result *sweepResult) error {
	if _, err := tx.Exec(ctx, batchStatementQuery, statementTimeout(result.bytesRead)); err != nil {
		return fmt.Errorf("keyword spec vector pass: bound the batch's statements: %w", err)
	}
	ids, seqs := make([]string, len(taken)), make([]int32, len(taken))
	for index, row := range taken {
		ids[index], seqs[index] = row.key.ID, row.key.Seq
	}
	var marked int
	if err := tx.QueryRow(ctx, sweepNarrowQuery, ids, seqs, token).Scan(&result.examined, &result.narrowed, &marked,
		&result.keptWhole, &result.bytesBefore, &result.bytesAfter, &result.left); err != nil {
		return fmt.Errorf("keyword spec vector pass: narrow %d issue rows from %s/%d: %w", len(taken), ids[0], seqs[0], err)
	}
	if marked != result.narrowed {
		return fmt.Errorf("keyword spec vector pass: narrowed %d issue rows and marked %d", result.narrowed, marked)
	}
	return nil
}

// keep adds to the kept keys the issues of versions, which a batch of the fill has just committed,
// for the pass (runner.specVectors): each issue version the fill writes is its issue's latest, and
// the version it replaced is one the pass narrows. A fill that runs no pass keeps none.
func (f *filler) keep(versions []version) {
	if f.kept == nil {
		return
	}
	for _, v := range versions {
		if v.Kind == kindIssue {
			f.kept[v.ID] = struct{}{}
		}
	}
}

// takeKept answers the kept keys, in order, and forgets them.
func (f *filler) takeKept() []string {
	keys := slices.Sorted(maps.Keys(f.kept))
	clear(f.kept)
	return keys
}

// specVectorPass is where the pass stands under one hold of the fill. fillUnder makes a new one for
// each hold, so a process that lost the hold or restarted forgets its cursor, and the next hold's
// first sweep starts from the first issue row; that sweep's first batch forgets the kept keys, an
// earlier hold's among them (runner.specVectors).
type specVectorPass struct {
	// after is the key the first sweep's next batch reads after, and swept whether the sweep has
	// read the last issue row.
	after sweepKey
	swept bool
	// sweep is what the first sweep's batches did, batches how many committed, changed the first
	// changedShown rows its check found naming a spec vector that changed, began when its first
	// batch began and loggedAt when it last logged its progress, on the fill's clock.
	sweep           SpecVectorSweep
	batches         int
	changed         []changedSpecVector
	began, loggedAt time.Time
	// keys is what is left of the round over the keys the fill kept that is under way, in order:
	// each batch reads the first maxSweepRows of them, and the round ends once none is left.
	keys []string
	// held is whether the last batch wrote nothing for a process of an earlier build.
	held bool
}

// specVectors runs the pass after a fill pass that caught up (fillUnder), in the fill's goroutine
// and on its connection, so no batch of the pass runs beside a batch of the fill: a batch at once
// and, while the pass has work left, the next after a rest as long as the batch ran
// (filler.rest, on the fill's clock), each after the answers reads' pause (filler.pause). Its
// work is the hold's first sweep, from the first issue row to the last (filler.sweepFrom), and
// once that has ended the keys the fill kept (filler.takeKept): those it kept while the sweep ran
// at once, since the sweep's cursor may have passed their issues, and then those of each fill
// pass, each round of maxSweepRows issues a batch (filler.sweepKeys) until it has read every
// replaced and unmarked row of its issues that it can decide, a row left for a later sweep
// staying out of the round (sweepKeysQuery). The first sweep's first batch is the one place the
// pass forgets the keys kept before it, those of an earlier hold of this process among them: that
// sweep reads every row they name.
//
// It answers true for a fill pass to run before the next batch: once cfg.Events was signalled
// during a rest, whose wake it takes, or once a rest ends at or after until, when the fill's
// read of the horizon again is due (zero for none), so the fill's reach keeps moving while a first
// sweep runs. It answers false once the pass has no work left, the first sweep ended and no key
// kept, which arms no timer and sends no statement; and, for the next fill pass to try again,
// once a batch wrote nothing for a process of an earlier build in the fleet (said once while it
// lasts, sweepHeldMessage) or for a reset of the log (which the fill's next batch empties the
// table of), or failed, with its error, after a rest as long as the failed batch ran, so a batch
// that keeps failing (on its statement bound, say) takes no more of a backend than one that
// writes; a batch that found the hold lost (duty.ErrHoldLost) answers at once, since the pass
// ends with the hold. The caller reads an error that ended the hold with lost.
func (r *runner) specVectors(held context.Context, pass *specVectorPass, until time.Time) (bool, error) {
	f := r.fill
	for {
		if pass.swept && len(pass.keys) == 0 {
			if pass.keys = f.takeKept(); len(pass.keys) == 0 {
				return false, nil
			}
		}
		if f.pause != nil {
			if err := f.pause(held); err != nil {
				return false, err
			}
		}
		var result sweepResult
		var err error
		var round []string
		started := f.clock.Now()
		if !pass.swept {
			if pass.batches == 0 {
				// The first sweep reads every row the keys kept before it name.
				clear(f.kept)
				pass.began = f.clock.Now()
				pass.loggedAt = pass.began
			}
			result, err = f.sweepFrom(held, pass.after)
		} else {
			round = pass.keys[:min(len(pass.keys), f.maxSweepRows)]
			result, err = f.sweepKeys(held, round)
		}
		switch {
		case err != nil:
			if !errors.Is(err, duty.ErrHoldLost) {
				if rested := f.rest(held, f.clock.Now().Sub(started)); rested != nil {
					return false, rested
				}
			}
			return false, err
		case result.held:
			if !pass.held {
				f.logger.Info(sweepHeldMessage, "holder", f.holder)
			}
			pass.held = true
			return false, nil
		case result.reset:
			pass.held = false
			return false, nil
		}
		pass.held = false
		switch {
		case !pass.swept:
			r.sweptBatch(pass, result)
		case !result.full:
			pass.keys = pass.keys[len(round):]
		}
		if pass.swept && len(pass.keys) == 0 && len(f.kept) == 0 {
			return false, nil
		}
		if err := f.rest(held, result.took); err != nil {
			return false, err
		}
		select {
		case <-r.cfg.Events:
			return true, nil
		default:
		}
		if !until.IsZero() && !f.clock.Now().Before(until) {
			return true, nil
		}
	}
}

// sweptBatch counts a batch of the first sweep into pass and moves its cursor, and logs, on the
// fill's clock, how many marks of a table a reset emptied the sweep deleted, once the batch that
// found none left has, where it deleted any (staleMessage); the sweep's progress at most each
// progressEvery while it works; and, once it has read the last issue row, what it did
// (sweptMessage) and the rows whose spec vector changed (filler.reportChanged).
func (r *runner) sweptBatch(pass *specVectorPass, result sweepResult) {
	pass.sweep.add(result)
	pass.batches++
	pass.changed = firstChanged(pass.changed, result.changedRows)
	pass.after = result.next
	now, swept := r.fill.clock.Now(), pass.sweep
	if result.staleDone && swept.Stale > 0 {
		r.fill.logger.Info(staleMessage, "deleted", swept.Stale, "batches", pass.batches)
	}
	if !result.done {
		if now.Sub(pass.loggedAt) >= progressEvery {
			pass.loggedAt = now
			r.fill.logger.Info(sweepingMessage,
				"batches", pass.batches, "examined", swept.Examined, "narrowed", swept.Narrowed, "kept_whole", swept.KeptWhole,
				"left", swept.Left, "changed", swept.Changed, "next_id", pass.after.ID, "next_seq", pass.after.Seq)
		}
		return
	}
	pass.swept = true
	r.fill.logger.Info(sweptMessage,
		"batches", pass.batches, "examined", swept.Examined, "narrowed", swept.Narrowed, "kept_whole", swept.KeptWhole,
		"left", swept.Left, "bytes_before", swept.BytesBefore, "bytes_after", swept.BytesAfter, "changed", swept.Changed,
		"stale", swept.Stale, "sweep_ms", now.Sub(pass.began).Milliseconds())
	r.fill.reportChanged(swept.Changed, pass.changed)
}
