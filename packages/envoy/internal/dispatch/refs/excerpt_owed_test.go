package refs

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/explaintest"
)

// The tests of this file hold what dispatch://INFRA-7808 asks of a version that cannot cut its
// excerpts in its request - one of more than 2,000 blocks written through the upload path, or an
// unrendered upload. It owes its document in one row (OweExcerpts, reference_excerpt_owed) and
// writes no mention row, and the pass that records it writes each mention row once where its
// excerpt changed (R1). It adds no trigger to refs, and the reconciliation finds each owed
// document through an index of refs or in the owed table, read whole, which holds a row only for
// a document owed whole or one a record of the release before left (R2). Every read answers as
// the release before answers (R3): no read serves an excerpt of an owed document until a record
// of either build ends the owed state, and while a process of the release before lives the version
// sets each mention row null as well (ClearExcerpts), as that release does.

// previousRecordStatement is the release before's QueueRecordExcerpts statement, as
// dispatch://INFRA-7790 left it at 9329b4b176af421b11728f73b6f6e1097948e957: the record rule's
// rules 2 to 5, the freshness write among them, and no delete of an owed row, a table that release
// does not know. It is copied as it was, so that what it writes is that release's write, whatever
// this build's statement becomes.
const previousRecordStatement = `
	with e(kind, id, block_id, text) as (select * from unnest($3::text[], $4::text[], $5::text[], $6::text[])),
	document as (
		select true as recorded,
		       not exists (select 1 from reference_excerpt_freshness f where f.artifact_id = $1::text::uuid and f.version >= $2) as unchecked
	),
	cut as (
		select r.to_kind, r.to_id, e.block_id, e.text,
		       case when r.excerpt_version is not null then r.excerpt_text end as served_text,
		       case when r.excerpt_version is not null and r.excerpt_text is not null then coalesce(r.excerpt_block_id, '') end as served_block
		from refs r left join e on e.kind = r.to_kind and e.id = r.to_id
		where r.from_kind = 'artifact' and r.from_id = $1::text and (select recorded from document)
	),
	written as (
		update refs r
		set excerpt_version = $2, excerpt_block_id = c.block_id, excerpt_text = c.text
		from cut c
		where r.from_kind = 'artifact' and r.from_id = $1::text and r.to_kind = c.to_kind and r.to_id = c.to_id
		  and (r.excerpt_version is null
		       or (r.excerpt_version < $2 and (select unchecked from document)
		           and (r.excerpt_block_id, r.excerpt_text) is distinct from (c.block_id, c.text)))
		returning r.to_kind, r.to_id, c.served_block, c.served_text, r.excerpt_text as text_after,
		          case when r.excerpt_text is not null then coalesce(r.excerpt_block_id, '') end as block_after
	),
	checked as (
		insert into reference_excerpt_freshness as f (artifact_id, version)
		select $1::text::uuid, $2 from document where recorded and unchecked
		on conflict (artifact_id) do update set version = excluded.version where f.version < excluded.version
	)
	select w.to_kind, w.to_id from written w
	where (w.served_block, w.served_text) is distinct from (w.block_after, w.text_after)
	order by w.to_kind, w.to_id`

// previousQueueRecordExcerpts is the release before's QueueRecordExcerpts, which runs
// previousRecordStatement bound by main's columns (mainExcerptColumns).
func previousQueueRecordExcerpts(b *store.WriteBatch, fromID string, version int, excerpts map[Target]model.GraphExcerpt) {
	kinds, ids, blockIDs, texts := mainExcerptColumns(excerpts)
	b.Queue("record reference excerpts of "+fromID+" as the release before does", previousRecordStatement, fromID, version, kinds, ids, blockIDs, texts)
}

// previousMarkStaleDocumentStatement is the release before's mark of one document in its
// MarkStaleExcerpts, as dispatch://INFRA-7790 left it at 9329b4b176af: the rows of the document $1
// stamped below its latest version set null where its freshness is missing or below that version,
// and the freshness moved to that version. It reads no owed row.
const previousMarkStaleDocumentStatement = `
	with document as (
		select (select coalesce(max(v.number), 0) from artifact_versions v where v.artifact_id = $1::text::uuid) as latest,
		       (select f.version from reference_excerpt_freshness f where f.artifact_id = $1::text::uuid) as freshness
	),
	stale as (select latest from document where latest > coalesce(freshness, 0)),
	owed as (
		update refs r set excerpt_version = null
		where r.from_kind = 'artifact' and r.from_id = $1::text and r.excerpt_version < (select latest from stale)
		returning 1
	),
	checked as (
		insert into reference_excerpt_freshness as f (artifact_id, version)
		select $1::text::uuid, latest from stale
		on conflict (artifact_id) do update set version = excluded.version where f.version < excluded.version
	)
	select count(*) from owed`

// oweVersion writes version number of document in tx as a version too large to cut does (docs'
// replaceVersionRefs with no excerpts): the version's row, then one write phase holding the
// reconciliation of its references and the owe of its document, with every mention row set null
// as well (ClearExcerpts) where byRow says a process of the release before lives. It returns how
// many rows of refs that phase updated.
func oweVersion(t *testing.T, tx pgx.Tx, document string, number int, cut cutText, byRow bool) int64 {
	t.Helper()
	return writeVersion(t, tx, document, number, cut, func(b *store.WriteBatch) {
		OweExcerpts(b, document, number)
		if byRow {
			ClearExcerpts(b, document)
		}
	})
}

// owedVersionOf is the version reference_excerpt_owed holds for document, 0 where it holds no row.
func owedVersionOf(t *testing.T, q Queryer, document string) int {
	t.Helper()
	var version int
	if err := q.QueryRow(context.Background(), `
		select coalesce(max(version), 0) from reference_excerpt_owed where artifact_id = $1::uuid
	`, document).Scan(&version); err != nil {
		t.Fatalf("read the owed row of %s: %v", document, err)
	}
	return version
}

// writeOwedRow writes document's owed row at version straight into the table, as OweExcerpts
// leaves it.
func writeOwedRow(t *testing.T, q Execer, document string, version int) {
	t.Helper()
	if _, err := q.Exec(context.Background(), `
		insert into reference_excerpt_owed (artifact_id, version) values ($1::uuid, $2)
	`, document, version); err != nil {
		t.Fatalf("write the owed row of %s at version %d: %v", document, version, err)
	}
}

// servedBy is what this build's StoredExcerpts, or the release before's where mains is set
// (storedExcerptsOf), serves document for each of targets for a reader who sees all: "block:
// text", or "" where it serves none.
func servedBy(t *testing.T, q Queryer, mains bool, document string, targets []string) map[string]string {
	t.Helper()
	served := make(map[string]string, len(targets))
	for _, target := range targets {
		served[target] = ""
		if excerpt, ok := storedExcerptsOf(t, q, mains, target)[document]; ok {
			served[target] = excerpt.BlockID + ": " + excerpt.Text
		}
	}
	return served
}

// cutAnswers is what the route serves of each of targets once cut is recorded.
func cutAnswers(cut cutText, targets []string) map[string]string {
	answers := make(map[string]string, len(targets))
	for _, target := range targets {
		answers[target] = ""
		if excerpt, ok := cut.excerpts[Target{Kind: "issue", ID: target}]; ok {
			answers[target] = excerpt.BlockID + ": " + excerpt.Text
		}
	}
	return answers
}

// driftOf is the drift (DriftedExcerptsAt) at the moment at, nil for the database's now(), with a
// limit of limit documents.
func driftOf(t *testing.T, q Queryer, limit int, at *time.Time) []ExcerptDrift {
	t.Helper()
	drifted, err := DriftedExcerptsAt(context.Background(), q, limit, at)
	if err != nil {
		t.Fatalf("list the drift at %v: %v", at, err)
	}
	return drifted
}

// The check that a version too large to cut writes no mention row and its pass writes only the
// rows whose excerpt changed (dispatch://INFRA-7808/artifact/verification-md#b-cf-large-once, in
// refs): two documents of 2,001 blocks, 50 of them each citing one issue, recorded at version 1.
// Each later version is a version too large to cut, written as docs' replaceVersionRefs writes it
// (oweVersion), each in one transaction, and the updates of refs each write phase and each step of
// the pass made are read from pg_stat_xact_user_tables before its commit (refsUpdatesOf). The
// pass is the reconciliation's record (RecordExcerpts) and the block-index pass's
// (QueueRecordExcerpts), in one order for version 2 and the other for version 3. Measured is
// written as this build writes with no process of the release before alive; rolled as it writes
// while one lives (ClearExcerpts beside the owe).
//
// Version 2 changes no excerpt: measured's write updates no row, leaves every row's xmin as it
// was, holds its owed row at 2 and its freshness at 1, and wakes the reconciliation; its pass
// updates no row, moves the freshness to 2 and deletes the owed row. Version 3 rewrites the block
// of CORE-7: the write updates no row, and the pass updates that one row, once. Rolled's write
// sets all 50 rows null, as the release before's does, and its pass writes the 50. After each
// write and each pass, every target is answered for the two documents alike (StoredExcerpts):
// with the document's name before the pass, and with the version's cut after it; the drift lists
// both documents at the version before the pass, and neither after it.
//
// Negative control: with replaceVersionRefs's owe queuing ClearExcerpts whatever the fleet holds,
// as INFRA-7790 did, measured's writes update 50 rows each; with StoredExcerpts reading no owed
// row, measured's stamped excerpts of version 1 are served while version 2 is owed.
func TestALargeVersionOwesItsDocumentInOneRowAndItsPassWritesOnlyTheChangedRows(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	ctx := context.Background()
	const mentions = 50
	var measured, rolled string
	writeInTx(t, ctx, database.Pool, func(tx pgx.Tx) {
		createReferenceProject(t, tx, "CORE")
		measured, _ = createReferenceArtifact(t, tx, "", "CORE", "measured")
		rolled, _ = createReferenceArtifact(t, tx, "", "CORE", "rolled")
	})
	targets := make([]string, mentions)
	for i := range targets {
		targets[i] = fmt.Sprintf("CORE-%d", i+1)
	}
	first := cutOf(largeParts(citingParts(mentions, nil, "A paragraph that cites nothing."), 2001), "")
	if first.blocks != 2001 || len(first.excerpts) != mentions {
		t.Fatalf("version 1 holds %d blocks and cuts %d excerpts, want 2001 and %d", first.blocks, len(first.excerpts), mentions)
	}
	writeInTx(t, ctx, database.Pool, func(tx pgx.Tx) {
		for _, document := range []string{measured, rolled} {
			writeVersion(t, tx, document, 1, first, func(b *store.WriteBatch) { QueueRecordExcerpts(b, document, 1, first.excerpts) })
		}
	})
	answersAlike := func(step string) map[string]string {
		t.Helper()
		ours, roll := servedBy(t, database.Pool, false, measured, targets), servedBy(t, database.Pool, false, rolled, targets)
		if !maps.Equal(ours, roll) {
			t.Errorf("after %s the two documents are answered apart: measured %v, rolled %v", step, ours, roll)
		}
		return ours
	}
	if got, want := answersAlike("version 1"), cutAnswers(first, targets); !maps.Equal(got, want) {
		t.Fatalf("after version 1 the route answers %v, want version 1's cut %v", got, want)
	}

	unchanged := cutOf(largeParts(citingParts(mentions, nil, "A paragraph that cites nothing, edited."), 2001), "")
	rewritten := cutOf(largeParts(citingParts(mentions, map[int]string{7: "Paragraph 7, rewritten, cites dispatch://CORE-7."},
		"A paragraph that cites nothing, edited."), 2001), "")
	// reconciliation and blockIndexPass record version number of document in tx with cut, as the
	// reconciliation and the block-index pass do, and return how many rows of refs they updated.
	reconciliation := func(tx pgx.Tx, document string, number int, cut cutText) int64 {
		return refsUpdatesOf(t, tx, func() {
			if _, err := RecordExcerpts(ctx, tx, document, number, cut.excerpts); err != nil {
				t.Fatalf("record version %d of %s: %v", number, document, err)
			}
		})
	}
	blockIndexPass := func(tx pgx.Tx, document string, number int, cut cutText) int64 {
		return writePhase(t, tx, fmt.Sprintf("record version %d of %s as the block-index pass does", number, document), func(b *store.WriteBatch) {
			QueueRecordExcerpts(b, document, number, cut.excerpts)
		})
	}
	for _, step := range []struct {
		name           string
		number         int
		cut            cutText
		changed        []string
		blockPassFirst bool
	}{
		{"version 2, which changes no excerpt", 2, unchanged, nil, false},
		{"version 3, which rewrites the block of CORE-7", 3, rewritten, []string{"CORE-7"}, true},
	} {
		before := documentRows(t, database.Pool, measured)
		woken := owedWakes(t, database)
		var updates, rolledUpdates int64
		writeInTx(t, ctx, database.Pool, func(tx pgx.Tx) { updates = oweVersion(t, tx, measured, step.number, step.cut, false) })
		if !woken() {
			t.Errorf("%s committed and dispatch_excerpts_owed was not notified: the reconciliation sleeps while the document is owed", step.name)
		}
		writeInTx(t, ctx, database.Pool, func(tx pgx.Tx) { rolledUpdates = oweVersion(t, tx, rolled, step.number, step.cut, true) })
		if updates != 0 {
			t.Errorf("%s updated %d rows of refs; want none: it owes the document in one row", step.name, updates)
		}
		requireUntouched(t, step.name, before, documentRows(t, database.Pool, measured))
		if owed := owedVersionOf(t, database.Pool, measured); owed != step.number {
			t.Errorf("after %s the owed row of measured holds %d, want %d", step.name, owed, step.number)
		}
		requireFreshness(t, database.Pool, step.name, measured, step.number-1)
		if rolledUpdates != mentions {
			t.Errorf("%s beside a process of the release before updated %d rows of refs; want each of its %d mentions set null, as that release does", step.name, rolledUpdates, mentions)
		}
		for target, row := range documentRows(t, database.Pool, rolled) {
			if row.excerpt.version != 0 {
				t.Errorf("after %s beside a process of the release before the mention of %s holds %+v; want it owed", step.name, target, row.excerpt)
			}
		}
		for target, answer := range answersAlike(step.name + ", before its pass") {
			if answer != "" {
				t.Errorf("after %s, before its pass, %s is answered with %q; want the document's name", step.name, target, answer)
			}
		}
		drifted := driftOf(t, database.Pool, 20, nil)
		want := []ExcerptDrift{{FromID: measured, Version: step.number}, {FromID: rolled, Version: step.number}}
		slices.SortFunc(want, func(a, b ExcerptDrift) int { return strings.Compare(a.FromID, b.FromID) })
		if !slices.Equal(drifted, want) {
			t.Errorf("after %s the drift lists %+v, want both documents at version %d", step.name, drifted, step.number)
		}

		passes := []struct {
			name string
			step func(tx pgx.Tx, document string, number int, cut cutText) int64
		}{{"the reconciliation's record", reconciliation}, {"the block-index pass", blockIndexPass}}
		if step.blockPassFirst {
			slices.Reverse(passes)
		}
		before = documentRows(t, database.Pool, measured)
		var passUpdates, rolledPassUpdates int64
		for _, pass := range passes {
			writeInTx(t, ctx, database.Pool, func(tx pgx.Tx) { passUpdates += pass.step(tx, measured, step.number, step.cut) })
			writeInTx(t, ctx, database.Pool, func(tx pgx.Tx) { rolledPassUpdates += pass.step(tx, rolled, step.number, step.cut) })
		}
		if passUpdates != int64(len(step.changed)) {
			t.Errorf("the pass of %s updated %d rows of refs; want %d, each row whose excerpt changed once", step.name, passUpdates, len(step.changed))
		}
		after := documentRows(t, database.Pool, measured)
		requireUntouched(t, "the pass of "+step.name, before, after, step.changed...)
		for _, target := range step.changed {
			if got, want := after[target], stamped(step.number, step.cut.excerpts[Target{Kind: "issue", ID: target}]); got.xmin == before[target].xmin || got.excerpt != want {
				t.Errorf("after the pass of %s the mention of %s is %s holding %+v; want it written, holding %+v", step.name, target, got, got.excerpt, want)
			}
		}
		if rolledPassUpdates != mentions {
			t.Errorf("the pass of %s beside a process of the release before updated %d rows of refs; want each of its %d owed mentions once", step.name, rolledPassUpdates, mentions)
		}
		requireFreshness(t, database.Pool, "the pass of "+step.name, measured, step.number)
		for _, document := range []string{measured, rolled} {
			if owed := owedVersionOf(t, database.Pool, document); owed != 0 {
				t.Errorf("after the pass of %s the owed row of %s holds %d; want none", step.name, document, owed)
			}
		}
		if got, want := answersAlike("the pass of "+step.name), cutAnswers(step.cut, targets); !maps.Equal(got, want) {
			t.Errorf("after the pass of %s the route answers %v, want the version's cut %v", step.name, got, want)
		}
		if drifted := driftOf(t, database.Pool, 20, nil); len(drifted) != 0 {
			t.Errorf("after the pass of %s the drift lists %+v, want none", step.name, drifted)
		}
	}
}

// A document owed whole (its owed row above its freshness) is read as owed by every read until a
// record of either build ends it. StoredExcerpts serves none of its mentions, where the release
// before's read, which knows no owed row, serves their stamped excerpts. The drift lists it, in id
// order among the documents that hold a null row, once where it holds a null row as well, within
// the limit; it lists no document owed whole that holds no mention - one whose mentions are gone,
// one the release before removed (its ForgetDocument deletes the mention rows and the freshness,
// and knows no owed row), and none whose owed row is at or below its freshness. A backoff row of
// an owed document holds it out of the drift until it is due and counts for the next retry
// (NextExcerptRetryAt), and the retry read's settling keeps it, where it deletes the rows of the
// documents that hold no mention.
//
// This build's record (RecordExcerpts) serves the excerpts and deletes the owed row; the release
// before's (previousQueueRecordExcerpts) moves the freshness and leaves the owed row, and ends the
// state as well: both documents are served and the drift and the retry read count neither. A
// rollback to the release before: its marking of a document owed whole (its MarkStaleExcerpts'
// statement) sets each row null, since the freshness is below the latest version, and from then
// both builds answer the document's name and the drift lists it by its null rows.
//
// Negative control: with documentOwedWhole reading the owed row alone, a record of the release
// before does not end the owed state; with the drift's owed arm missing its probe of a mention, it
// lists the documents that hold none.
func TestAnOwedDocumentIsReadAsOwedUntilARecordOfEitherBuildEndsIt(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	ctx := context.Background()
	owedRow := func(target string) excerptRow { return excerptRow{target, stampedExcerpt{}} }
	var (
		nullRow    = markedDocument{id: markedID(1), state: excerptState{latest: 2, freshness: 2, rows: []excerptRow{owedRow("CORE-1")}}}
		ours       = markedDocument{id: markedID(2), state: excerptState{latest: 2, freshness: 1, rows: []excerptRow{cutRow(1, "CORE-1")}}}
		both       = markedDocument{id: markedID(3), state: excerptState{latest: 2, freshness: 1, rows: []excerptRow{owedRow("CORE-1"), cutRow(1, "CORE-2")}}}
		previous   = markedDocument{id: markedID(4), issue: "CORE-50", state: excerptState{latest: 2, freshness: 1, rows: []excerptRow{cutRow(1, "CORE-1")}}}
		noMention  = markedDocument{id: markedID(5), state: excerptState{latest: 2, freshness: 1}}
		gone       = markedDocument{id: markedID(6), gone: true}
		settledRow = markedDocument{id: markedID(7), state: excerptState{latest: 2, freshness: 2, rows: []excerptRow{cutRow(1, "CORE-1")}}}
		rollback   = markedDocument{id: markedID(8), state: excerptState{latest: 2, freshness: 1, rows: []excerptRow{cutRow(1, "CORE-3")}}}
	)
	createMarkingProject(t, database)
	writeMarkedDocuments(t, database, nullRow, ours, both, previous, noMention, gone, settledRow, rollback)
	for _, document := range []markedDocument{ours, both, previous, noMention, gone, settledRow, rollback} {
		writeOwedRow(t, database.Pool, document.id, 2)
	}

	served := func(mains bool, target string) []string {
		t.Helper()
		return slices.Sorted(maps.Keys(storedExcerptsOf(t, database.Pool, mains, target)))
	}
	if got := served(false, "CORE-1"); !slices.Equal(got, []string{settledRow.id}) {
		t.Errorf("StoredExcerpts serves CORE-1 for %v, want only the document whose owed row is at its freshness (%s)", got, settledRow.id)
	}
	if got := served(false, "CORE-2"); len(got) != 0 {
		t.Errorf("StoredExcerpts serves CORE-2 for %v, a stamped row of a document owed whole; want none", got)
	}
	if got := served(true, "CORE-1"); !slices.Equal(got, []string{ours.id, previous.id, settledRow.id}) {
		t.Errorf("the release before's read serves CORE-1 for %v, want each stamped row (%s, %s, %s): it reads no owed row, which is why a version owes the rows too while it lives",
			got, ours.id, previous.id, settledRow.id)
	}

	listed := []ExcerptDrift{{FromID: nullRow.id, Version: 2}, {FromID: ours.id, Version: 2}, {FromID: both.id, Version: 2}, {FromID: previous.id, Version: 2}, {FromID: rollback.id, Version: 2}}
	if got := driftOf(t, database.Pool, 20, nil); !slices.Equal(got, listed) {
		t.Errorf("the drift lists %+v, want %+v: the documents that hold a null row or are owed whole and hold a mention, each once, in id order", got, listed)
	}
	for _, limit := range []int{2, 3} {
		if got := driftOf(t, database.Pool, limit, nil); !slices.Equal(got, listed[:limit]) {
			t.Errorf("the drift at a limit of %d lists %+v, want %+v", limit, got, listed[:limit])
		}
	}

	// Backoff: ours fails at version 2, and so do two documents that hold no mention.
	at := time.Date(2026, time.December, 5, 12, 0, 0, 0, time.UTC)
	const base, ceiling = time.Minute, time.Hour
	for _, document := range []struct {
		id      string
		version int
	}{{ours.id, 2}, {noMention.id, 2}, {gone.id, 0}} {
		if err := DeferExcerptsAt(ctx, database.Pool, document.id, document.version, base, ceiling, &at); err != nil {
			t.Fatalf("defer %s: %v", document.id, err)
		}
	}
	var due time.Time
	if err := database.Pool.QueryRow(ctx, `select next_attempt_at from reference_excerpt_backoff where artifact_id = $1::uuid`, ours.id).Scan(&due); err != nil {
		t.Fatalf("read the backoff of %s: %v", ours.id, err)
	}
	notDue := []ExcerptDrift{listed[0], listed[2], listed[3], listed[4]}
	if got := driftOf(t, database.Pool, 20, &at); !slices.Equal(got, notDue) {
		t.Errorf("the drift while %s waits out its backoff lists %+v, want %+v", ours.id, got, notDue)
	}
	if wait, owed, err := NextExcerptRetryAt(ctx, database.Pool, &at); err != nil || !owed || wait != due.Sub(at) {
		t.Errorf("the next retry from %v = %v (owed %t), %v; want owed, %v, the wait to the owed document's retry", at, wait, owed, err, due.Sub(at))
	}
	backoffs := func() []string {
		t.Helper()
		rows, err := database.Pool.Query(ctx, `select artifact_id::text from reference_excerpt_backoff order by 1`)
		if err != nil {
			t.Fatalf("read the backoff rows: %v", err)
		}
		left, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			t.Fatalf("read the backoff rows: %v", err)
		}
		return left
	}
	if left := backoffs(); !slices.Equal(left, []string{ours.id}) {
		t.Errorf("after the retry read the backoff rows are of %v, want the owed document's alone (%s): those of documents that hold no mention owe nothing", left, ours.id)
	}

	// This build's record of ours, and the release before's of previous.
	recorded := map[Target]model.GraphExcerpt{{Kind: "issue", ID: "CORE-1"}: {BlockID: "b-CORE-1", Text: "the cut of CORE-1, recorded"}}
	writeInTx(t, ctx, database.Pool, func(tx pgx.Tx) {
		if _, err := RecordExcerpts(ctx, tx, ours.id, 2, recorded); err != nil {
			t.Fatalf("record version 2 of %s: %v", ours.id, err)
		}
		writePhase(t, tx, "record version 2 of "+previous.id+" as the release before does", func(b *store.WriteBatch) {
			previousQueueRecordExcerpts(b, previous.id, 2, recorded)
		})
	})
	if owed := owedVersionOf(t, database.Pool, ours.id); owed != 0 {
		t.Errorf("after this build's record the owed row of %s holds %d, want none", ours.id, owed)
	}
	if owed := owedVersionOf(t, database.Pool, previous.id); owed != 2 {
		t.Errorf("after the release before's record the owed row of %s holds %d, want 2: that release deletes no owed row", previous.id, owed)
	}
	requireFreshness(t, database.Pool, "the release before's record", previous.id, 2)
	if got := served(false, "CORE-1"); !slices.Equal(got, []string{ours.id, previous.id, settledRow.id}) {
		t.Errorf("after the records StoredExcerpts serves CORE-1 for %v, want %s and %s as well as %s", got, ours.id, previous.id, settledRow.id)
	}
	afterDue := due.Add(time.Second)
	recordedListed := []ExcerptDrift{listed[0], listed[2], listed[4]}
	if got := driftOf(t, database.Pool, 20, &afterDue); !slices.Equal(got, recordedListed) {
		t.Errorf("after the records the drift lists %+v, want %+v", got, recordedListed)
	}
	if wait, owed, err := NextExcerptRetryAt(ctx, database.Pool, &at); err != nil || owed || wait != 0 {
		t.Errorf("after the records the next retry = %v (owed %t), %v; want none", wait, owed, err)
	}
	if left := backoffs(); len(left) != 0 {
		t.Errorf("after the records the backoff rows are of %v, want none: the recorded document owes nothing", left)
	}

	// A rollback: the release before's first pass marks the document owed whole.
	if got := servedBy(t, database.Pool, true, rollback.id, []string{"CORE-3"}); got["CORE-3"] == "" {
		t.Errorf("before its marking the release before serves %s nothing of CORE-3; want the stamped excerpt it serves until its first pass", rollback.id)
	}
	var marked int64
	if err := database.Pool.QueryRow(ctx, previousMarkStaleDocumentStatement, rollback.id).Scan(&marked); err != nil || marked != 1 {
		t.Fatalf("the release before's marking of %s owed %d rows, %v; want its one stamped row", rollback.id, marked, err)
	}
	for name, mains := range map[string]bool{"this build": false, "the release before": true} {
		if got := servedBy(t, database.Pool, mains, rollback.id, []string{"CORE-3"}); got["CORE-3"] != "" {
			t.Errorf("after the release before's marking %s serves %s's CORE-3 as %q; want the document's name", name, rollback.id, got["CORE-3"])
		}
	}
	if got := driftOf(t, database.Pool, 20, &afterDue); !slices.ContainsFunc(got, func(d ExcerptDrift) bool { return d.FromID == rollback.id && d.Version == 2 }) {
		t.Errorf("after the release before's marking the drift lists %+v, want %s at version 2", got, rollback.id)
	}

	// ForgetDocument deletes the owed row of the document it removes, and the orphan sweep the
	// owed row of a document that is gone.
	writeInTx(t, ctx, database.Pool, func(tx pgx.Tx) {
		if err := ForgetDocument(ctx, tx, both.id); err != nil {
			t.Fatalf("forget %s: %v", both.id, err)
		}
	})
	if owed := owedVersionOf(t, database.Pool, both.id); owed != 0 {
		t.Errorf("after ForgetDocument the owed row of %s holds %d, want none", both.id, owed)
	}
	if _, err := sweepOrphans(ctx, database.Pool); err != nil {
		t.Fatalf("sweep the orphans: %v", err)
	}
	if owed := owedVersionOf(t, database.Pool, gone.id); owed != 0 {
		t.Errorf("after the orphan sweep the owed row of the gone document %s holds %d, want none", gone.id, owed)
	}
	if owed := owedVersionOf(t, database.Pool, noMention.id); owed != 2 {
		t.Errorf("after the orphan sweep the owed row of %s, whose document stands, holds %d, want 2", noMention.id, owed)
	}
}

// MarkStaleExcerpts leaves a document owed whole as it is: its owed row holds its latest version,
// so the pass that records that version is owed already, and the marking writes none of its rows,
// moves no freshness - which would end the owed state with nothing recorded - and the document
// stays unserved and listed. Its walk leaves the document out, and so does its statement of one
// document, run under the locks after the walk listed it (markStaleDocumentStatement). A document
// whose owed row is below its latest version (a version written since with no record) and one
// with no owed row are marked as before: their stale rows set null. Each keeps its freshness at
// 1, behind its latest version, since each then owes its mention rows, and the first is owed whole
// as well, its owed row above its freshness (markStaleDocumentStatement). A second marking owes
// nothing.
//
// Negative control: with staleExcerptDocumentsQuery and markStaleDocumentStatement reading no
// owed row, the document owed whole is marked: its rows set null, and the count is 4.
func TestMarkStaleExcerptsLeavesADocumentOwedWholeAsItIs(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	ctx := context.Background()
	var (
		owedWhole = markedDocument{id: markedID(1), state: excerptState{latest: 2, freshness: 1, rows: []excerptRow{cutRow(1, "CORE-1"), cutRow(1, "CORE-2")}}}
		owedBelow = markedDocument{id: markedID(2), state: excerptState{latest: 3, freshness: 1, rows: []excerptRow{cutRow(1, "CORE-1")}}}
		behind    = markedDocument{id: markedID(3), state: excerptState{latest: 2, freshness: 1, rows: []excerptRow{cutRow(1, "CORE-1")}}}
	)
	createMarkingProject(t, database)
	writeMarkedDocuments(t, database, owedWhole, owedBelow, behind)
	writeOwedRow(t, database.Pool, owedWhole.id, 2)
	writeOwedRow(t, database.Pool, owedBelow.id, 2)

	refsBefore, freshBefore := documentRows(t, database.Pool, owedWhole.id), freshnessRows(t, database.Pool)
	writeInTx(t, ctx, database.Pool, func(tx pgx.Tx) {
		var marked int64
		if err := tx.QueryRow(ctx, markStaleDocumentStatement, owedWhole.id).Scan(&marked); err != nil || marked != 0 {
			t.Fatalf("the marking's statement of the document owed whole owed %d rows, %v; want none", marked, err)
		}
	})
	requireUntouched(t, "the marking's statement of the document owed whole", refsBefore, documentRows(t, database.Pool, owedWhole.id))

	count, err := MarkStaleExcerpts(ctx, database.Pool)
	if err != nil {
		t.Fatalf("mark stale excerpts: %v", err)
	}
	if count != 2 {
		t.Errorf("the marking owed %d mentions, want 2: one of the document whose owed row is below its latest version and one of the document with none", count)
	}
	requireUntouched(t, "the marking", refsBefore, documentRows(t, database.Pool, owedWhole.id))
	if fresh := freshnessRows(t, database.Pool); fresh[owedWhole.id] != freshBefore[owedWhole.id] {
		t.Errorf("the marking wrote the freshness of the document owed whole: it held %s and holds %s", freshBefore[owedWhole.id], fresh[owedWhole.id])
	}
	if owed := owedVersionOf(t, database.Pool, owedWhole.id); owed != 2 {
		t.Errorf("after the marking the owed row of the document owed whole holds %d, want 2", owed)
	}
	for _, document := range []markedDocument{owedBelow, behind} {
		requireFreshness(t, database.Pool, "the marking", document.id, document.state.freshness)
		for target, row := range documentRows(t, database.Pool, document.id) {
			if row.excerpt.version != 0 {
				t.Errorf("after the marking the mention of %s in %s holds %+v; want it owed", target, document.id, row.excerpt)
			}
		}
	}
	if got := servedBy(t, database.Pool, false, owedWhole.id, []string{"CORE-1", "CORE-2"}); got["CORE-1"] != "" || got["CORE-2"] != "" {
		t.Errorf("after the marking the document owed whole is answered with %v; want the document's name", got)
	}
	want := []ExcerptDrift{{FromID: owedWhole.id, Version: 2}, {FromID: owedBelow.id, Version: 3}, {FromID: behind.id, Version: 2}}
	if got := driftOf(t, database.Pool, 20, nil); !slices.Equal(got, want) {
		t.Errorf("after the marking the drift lists %+v, want %+v", got, want)
	}
	if again, err := MarkStaleExcerpts(ctx, database.Pool); err != nil || again != 0 {
		t.Errorf("a second marking owed %d mentions, %v; want none", again, err)
	}
}

// refsTriggersBeforeTheOwedRow is every trigger on refs the schema of dispatch://INFRA-7790
// (9329b4b176af) holds: refs_excerpts_owed_notify (migration 0153), which announces each mention
// left owed, and refs_forms_owed_delete (migration 20261117025906), which owes the forms queue each
// source whose edges a delete removes.
var refsTriggersBeforeTheOwedRow = []string{"refs_excerpts_owed_notify", "refs_forms_owed_delete"}

// This change adds no trigger to refs (R2): every trigger pg_trigger holds on refs, its internal
// ones aside, is one the schema before the owed row holds, so every write of a mention row costs
// what it cost there and the owed state is kept by the writers alone.
//
// Negative control: a migration that creates a trigger on refs, such as one that keeps the owed
// row in step with each null excerpt_version, adds its name here and fails.
func TestTheOwedRowAddsNoTriggerToRefs(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	rows, err := database.Pool.Query(context.Background(), `
		select tgname::text from pg_trigger where tgrelid = 'refs'::regclass and not tgisinternal order by 1`)
	if err != nil {
		t.Fatalf("read the triggers on refs: %v", err)
	}
	triggers, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatalf("read the triggers on refs: %v", err)
	}
	if !slices.Equal(triggers, refsTriggersBeforeTheOwedRow) {
		t.Errorf("refs holds the triggers %v, want %v, the schema before the owed row's: a trigger on refs is a write cost of every mention row", triggers, refsTriggersBeforeTheOwedRow)
	}
}

// requireDriftReadThroughKeys fails the test for each read of plan, the drift query's, of
// reference_excerpt_freshness that no index condition keys, and for each read of refs other than
// the walk of refs_excerpt_drift, the partial index whose predicate is the drift's own condition
// and holds exactly the null rows, that is not a read of refs_pkey keyed by from_id: a sequential
// scan of either among them. It takes any read of reference_excerpt_owed, a whole one included,
// since that table holds a row only while its document is owed whole, beside the rows the release
// before's records leave behind. A plan that reads neither the owed rows nor refs_excerpt_drift
// proves nothing, and fails too.
func requireDriftReadThroughKeys(t testing.TB, subject string, plan json.RawMessage) {
	t.Helper()
	readOwed, readDrift := false, false
	for _, node := range explaintest.Nodes(t, plan) {
		if node.Type == "Bitmap Heap Scan" {
			// Its bitmap index scan, a node of its own, names the index and its condition.
			continue
		}
		_, refsIndex := refsIndexes[node.Index]
		switch {
		case node.Relation == "reference_excerpt_owed" || node.Index == "reference_excerpt_owed_pkey":
			readOwed = true
		case node.Relation == "reference_excerpt_freshness" || node.Index == "reference_excerpt_freshness_pkey":
			if node.IndexCond == "" {
				t.Errorf("%s reads reference_excerpt_freshness by %s, which no index condition keys:\n%s", subject, node, explaintest.Outline(t, plan))
			}
		case node.Relation != "refs" && !refsIndex:
		case node.Index == "refs_excerpt_drift":
			readDrift = true
		case node.Index != "refs_pkey" || !strings.Contains(node.IndexCond, "from_id"):
			t.Errorf("%s reads refs by %s (index condition %q), neither the walk of refs_excerpt_drift nor a probe of refs_pkey's key on from_kind and from_id:\n%s",
				subject, node, node.IndexCond, explaintest.Outline(t, plan))
		}
	}
	if !readOwed || !readDrift {
		t.Errorf("%s reads the owed rows %t and refs_excerpt_drift %t, so the check proves nothing:\n%s", subject, readOwed, readDrift, explaintest.Outline(t, plan))
	}
}

// The drift query (driftedExcerptsAtQuery) reads refs and the freshness through indexes, under its
// plan for bound values and under the generic plan a prepared statement settles on: the null rows
// through the partial index refs_excerpt_drift, and for each row of reference_excerpt_owed, which
// it reads whole, its document's freshness through its key and its mention through a probe of
// refs_pkey keyed by from_id (R2). refs_excerpt_drift's walk carries no index condition: the
// index's predicate is the arm's whole condition, so it holds the null rows alone and is read
// whole, as the release before reads it. A fixture this small is read fastest whole, so sequential
// scans are off and what is left is the read the statement is written for.
//
// Its control is the query with the owed arm's probe of a mention written so that no index keys
// it, which reads refs with no index condition and which the check must fail.
func TestTheDriftQueryReadsTheOwedRowsAndRefsThroughAnIndex(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	ctx := context.Background()
	createMarkingProject(t, database)
	nullRow := markedDocument{id: markedID(1), state: excerptState{latest: 1, rows: []excerptRow{{"CORE-1", stampedExcerpt{}}}}}
	owedWhole := markedDocument{id: markedID(2), state: excerptState{latest: 2, freshness: 1, rows: []excerptRow{{"CORE-1", stampedExcerpt{version: 1, block: "b1", text: "cut one"}}}}}
	writeMarkedDocuments(t, database, nullRow, owedWhole)
	writeOwedRow(t, database.Pool, owedWhole.id, 2)
	if got := driftOf(t, database.Pool, 20, nil); len(got) != 2 {
		t.Fatalf("the fixture's drift lists %+v, want both documents", got)
	}
	const seqScansOff = "set local enable_seqscan = off"
	requireDriftReadThroughKeys(t, "the drift query under bound values", explaintest.AnalyzedPlanUnder(t, ctx, database.Pool,
		driftedExcerptsAtQuery, []string{seqScansOff}, 20, nil))
	connection, err := database.Pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire a connection for the generic plans: %v", err)
	}
	defer connection.Release()
	requireDriftReadThroughKeys(t, "the drift query, its generic plan", explaintest.GenericPlan(t, ctx, connection,
		"drifted_excerpts_at", driftedExcerptsAtQuery, []string{"bigint", "timestamptz"}, []string{"20", "null"}, seqScansOff))

	probe := documentHoldsMention("o.artifact_id")
	if !strings.Contains(driftedExcerptsAtQuery, probe) {
		t.Fatalf("the drift query holds no probe of a mention as %q, so the control cannot replace it:\n%s", probe, driftedExcerptsAtQuery)
	}
	unkeyed := `(select 1 from refs m where m.from_kind || '/' || m.from_id = 'artifact/' || o.artifact_id::text limit 1) is not null`
	control := explaintest.GenericPlan(t, ctx, connection, "drifted_excerpts_at_unkeyed", strings.Replace(driftedExcerptsAtQuery, probe, unkeyed, 1),
		[]string{"bigint", "timestamptz"}, []string{"20", "null"}, seqScansOff)
	explaintest.RequireControlFails(t, "the drift query whose owed arm probes a mention by no key", "the control",
		"a probe of refs_pkey for each owed document's mention from a read of refs with no index condition", control,
		func(tb testing.TB) { requireDriftReadThroughKeys(tb, "the control", control) })
}
