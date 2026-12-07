package refs

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/dispatch/text"
	"github.com/sjawhar/envoy/internal/testwait"
)

// The tests of this file hold the writers of a mention's excerpt (refs.excerpt_version,
// excerpt_block_id, excerpt_text) to two rules: a write of a document's version writes a mention
// row only where the row is owed or its excerpt changes (R1), and writes no column of a row whose
// excerpt it leaves as it was (R2), while every row keeps main's contract (a null excerpt_version is
// owed; a set one holds the cut of the document's latest version, or of the text a reconciliation
// read at that version). The version at which this build last checked every mention row of a
// document is kept once for the document, in reference_excerpt_freshness, rather than stamped on
// each row.

// stampedExcerpt is what a mention row holds of its excerpt: the version stamped on it, 0 where
// the row is owed (excerpt_version null), and its block and text, "" for a null one. No row these
// tests write holds an empty block id or text, so "" names null alone.
type stampedExcerpt struct {
	version     int
	block, text string
}

// stamped is the excerpt a recorder at version writes from excerpt.
func stamped(version int, excerpt model.GraphExcerpt) stampedExcerpt {
	return stampedExcerpt{version: version, block: excerpt.BlockID, text: excerpt.Text}
}

// mentionRow is one row of refs as it stands: its xmin, which every write of the row moves, so an
// unchanged xmin proves the row was not rewritten; every column as one JSON text (to_jsonb), so a
// write that moved any column shows, those the excerpt does not hold included; and its excerpt.
type mentionRow struct {
	xmin, columns string
	excerpt       stampedExcerpt
}

func (row mentionRow) String() string {
	return row.columns + " (xmin " + row.xmin + ")"
}

// untouched reports whether two readings of a row are the same row with no write between them.
func (row mentionRow) untouched(other mentionRow) bool {
	return row.xmin == other.xmin && row.columns == other.columns
}

// readMentionRows reads the rows of refs where holds, keyed by the SQL expression key.
func readMentionRows(t *testing.T, q Queryer, key, where string, args ...any) map[string]mentionRow {
	t.Helper()
	rows, err := q.Query(context.Background(), `
		select `+key+`, r.xmin::text, to_jsonb(r)::text,
		       coalesce(r.excerpt_version, 0), coalesce(r.excerpt_block_id, ''), coalesce(r.excerpt_text, '')
		from refs r where `+where, args...)
	if err != nil {
		t.Fatalf("read the rows of refs: %v", err)
	}
	defer rows.Close()
	read := make(map[string]mentionRow)
	for rows.Next() {
		var id string
		var row mentionRow
		if err := rows.Scan(&id, &row.xmin, &row.columns, &row.excerpt.version, &row.excerpt.block, &row.excerpt.text); err != nil {
			t.Fatalf("scan a row of refs: %v", err)
		}
		read[id] = row
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read the rows of refs: %v", err)
	}
	return read
}

// refsRows is every row of refs, keyed by its primary key.
func refsRows(t *testing.T, q Queryer) map[string]mentionRow {
	t.Helper()
	return readMentionRows(t, q, `r.from_kind || '/' || r.from_id || ' -> ' || r.to_kind || '/' || r.to_id`, `true`)
}

// documentRows is every mention row of the document, keyed by the id of the issue it cites.
func documentRows(t *testing.T, q Queryer, document string) map[string]mentionRow {
	t.Helper()
	return readMentionRows(t, q, `r.to_id`, `r.from_kind = 'artifact' and r.from_id = $1`, document)
}

// requireLeftUntouched fails the test for each row of refs that writer left with the excerpt and
// the owed state it held and still wrote: its xmin or one of its columns moved. A row the writer
// deleted, or whose excerpt or owed state it changed, is the writer's to write.
func requireLeftUntouched(t *testing.T, writer string, before, after map[string]mentionRow) {
	t.Helper()
	for _, key := range slices.Sorted(maps.Keys(before)) {
		was := before[key]
		now, kept := after[key]
		if !kept || (now.excerpt.version == 0) != (was.excerpt.version == 0) || now.excerpt.block != was.excerpt.block || now.excerpt.text != was.excerpt.text {
			continue
		}
		if !now.untouched(was) {
			t.Errorf("%s left the excerpt of %s as it was and wrote the row: it held %s and holds %s", writer, key, was, now)
		}
	}
}

// requireUntouched fails the test for each row of before but those of except that a write moved.
func requireUntouched(t *testing.T, write string, before, after map[string]mentionRow, except ...string) {
	t.Helper()
	for _, key := range slices.Sorted(maps.Keys(before)) {
		if slices.Contains(except, key) {
			continue
		}
		if now := after[key]; !now.untouched(before[key]) {
			t.Errorf("%s wrote the row of %s, whose excerpt it leaves as it was: it held %s and holds %s", write, key, before[key], now)
		}
	}
}

// requireEachWritten fails the test unless the write moved every row of before once, as the
// update count beside it says, and left it holding want of the row it was.
func requireEachWritten(t *testing.T, write string, before, after map[string]mentionRow, want func(id string, was mentionRow) stampedExcerpt) {
	t.Helper()
	for _, key := range slices.Sorted(maps.Keys(before)) {
		now := after[key]
		if now.xmin == before[key].xmin {
			t.Errorf("%s did not write the row of %s: it holds %s", write, key, now)
		}
		if wanted := want(key, before[key]); now.excerpt != wanted {
			t.Errorf("after %s the row of %s holds %+v, want %+v", write, key, now.excerpt, wanted)
		}
	}
}

// refsUpdatesTally is how many rows of refs the session it runs in has updated and not yet sent to
// the cumulative statistics, as pg_stat_xact_user_tables counts them. Since Postgres 15 that count
// holds, beside the current transaction's, an earlier transaction's of the same session until the
// session flushes it, which it does only between transactions (embedqueue's writeTally); so what
// one write phase updated is the count right after it less the count right before it, both read in
// its own transaction before the commit.
const refsUpdatesTally = `
	select coalesce(sum(n_tup_upd), 0)::bigint from pg_stat_xact_user_tables
	where schemaname = 'public' and relname = 'refs'`

// refsUpdatesOf runs write in tx and returns how many rows of refs it updated (refsUpdatesTally).
func refsUpdatesOf(t *testing.T, tx pgx.Tx, write func()) int64 {
	t.Helper()
	tally := func() int64 {
		t.Helper()
		var updated int64
		if err := tx.QueryRow(context.Background(), refsUpdatesTally).Scan(&updated); err != nil {
			t.Fatalf("read the updates of refs: %v", err)
		}
		return updated
	}
	before := tally()
	write()
	return tally() - before
}

// writePhase runs queue's statements in tx as one write phase (store.RunWrite) and returns how
// many rows of refs it updated.
func writePhase(t *testing.T, tx pgx.Tx, what string, queue func(*store.WriteBatch)) int64 {
	t.Helper()
	return refsUpdatesOf(t, tx, func() {
		t.Helper()
		if err := store.RunWrite(context.Background(), tx, func(b *store.WriteBatch) error {
			queue(b)
			return nil
		}); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	})
}

// cutText is a version's text as a version write reads it: its markdown, the mentions located in
// it, the excerpt each target is cut from the blocks it renders as (MentionExcerpts), and how many
// blocks it holds.
type cutText struct {
	markdown string
	located  []text.Located
	excerpts map[Target]model.GraphExcerpt
	blocks   int
}

// cutOf is the text of parts, each a block (documentOf), and then outside, a paragraph no block
// holds, where it is not empty.
func cutOf(parts []part, outside string) cutText {
	markdown, blocks := documentOf(parts)
	if outside != "" {
		markdown += "\n\n" + outside
	}
	located := text.ExtractAt(markdown, testOrigins)
	return cutText{markdown: markdown, located: located, excerpts: MentionExcerpts(markdown, blocks, located, testOrigins), blocks: len(blocks)}
}

// citingParts is count paragraphs, the i-th citing issue CORE-i alone in a block of its own
// (cite-i), then a paragraph that cites nothing (uncited); rewritten replaces the text of the
// paragraphs it names.
func citingParts(count int, rewritten map[int]string, uncited string) []part {
	parts := make([]part, 0, count+1)
	for i := 1; i <= count; i++ {
		body := fmt.Sprintf("Paragraph %d cites dispatch://CORE-%d.", i, i)
		if rewrite, ok := rewritten[i]; ok {
			body = rewrite
		}
		parts = append(parts, part{id: fmt.Sprintf("cite-%d", i), nodeType: "paragraph", text: body})
	}
	return append(parts, part{id: "uncited", nodeType: "paragraph", text: uncited})
}

// largeParts is parts and then paragraphs that cite nothing, blocks blocks in all: past docs'
// block bound (blockIndexBound, 2,000 blocks) a version written through the upload path cannot cut
// its excerpts in its request, and owes its document's excerpts in one row (OweExcerpts), with
// every mention row set null as well (ClearExcerpts) while a process of the release before lives,
// for the block-index pass to record.
func largeParts(parts []part, blocks int) []part {
	large := slices.Clone(parts)
	for i := len(parts); i < blocks; i++ {
		large = append(large, part{id: fmt.Sprintf("filler-%d", i), nodeType: "paragraph", text: fmt.Sprintf("Filler paragraph %d cites nothing.", i)})
	}
	return large
}

// writeVersion writes version number of document in tx as a version write does: the version's
// row, then one write phase holding the reconciliation of its references with the mentions cut
// located (Replacement.Queue) and what record queues after it, the record of the version's
// excerpts or the mark that they are owed. It returns how many rows of refs that phase updated.
func writeVersion(t *testing.T, tx pgx.Tx, document string, number int, cut cutText, record func(*store.WriteBatch)) int64 {
	t.Helper()
	ctx := context.Background()
	if _, err := tx.Exec(ctx, `
		insert into artifact_versions (artifact_id, number, markdown, authors) values ($1, $2, $3, '[]')
	`, document, number, cut.markdown); err != nil {
		t.Fatalf("write version %d of %s: %v", number, document, err)
	}
	replacement, err := PlanReplace(ctx, tx, "artifact", document, text.Refs(cut.located), nil)
	if err != nil {
		t.Fatalf("plan the references of version %d of %s: %v", number, document, err)
	}
	return writePhase(t, tx, fmt.Sprintf("index version %d of %s", number, document), func(b *store.WriteBatch) {
		replacement.Queue(b)
		record(b)
	})
}

// requireFreshness fails the test unless reference_excerpt_freshness holds one row for document,
// at version want, or none where want is 0.
func requireFreshness(t *testing.T, q Queryer, step, document string, want int) {
	t.Helper()
	var rows, version int
	if err := q.QueryRow(context.Background(), `
		select count(*), coalesce(max(version), 0) from reference_excerpt_freshness where artifact_id = $1::uuid
	`, document).Scan(&rows, &version); err != nil {
		t.Fatalf("after %s, read the excerpt freshness of %s: %v", step, document, err)
	}
	switch {
	case want == 0 && rows != 0:
		t.Fatalf("after %s, reference_excerpt_freshness holds %d rows for %s, the highest at version %d; want none", step, rows, document, version)
	case want > 0 && (rows != 1 || version != want):
		t.Fatalf("after %s, reference_excerpt_freshness holds %d rows for %s, the highest at version %d; want one, at version %d", step, rows, document, version, want)
	}
}

// excerptRow is one mention row of a document as a test writes it: the issue it cites and the
// excerpt it holds.
type excerptRow struct {
	target string
	stampedExcerpt
}

// excerptState is a document's state before a writer runs, written straight into the tables: its
// versions 1 to latest, its mention rows, and its freshness row, 0 for none, as a document main
// alone wrote has.
type excerptState struct {
	latest, freshness int
	rows              []excerptRow
}

// writeState commits a document of project CORE named slug holding state.
func writeState(t *testing.T, database *store.Store, slug string, state excerptState) string {
	t.Helper()
	var document string
	writeInTx(t, context.Background(), database.Pool, func(tx pgx.Tx) {
		document, _ = createReferenceArtifact(t, tx, "", "CORE", slug)
		writeExcerptState(t, tx, document, state)
	})
	return document
}

// writeExcerptState writes state of document into tx, straight into the tables: its versions 1 to
// latest, each holding the text "version n", its mention rows, and its freshness row where state
// has one.
func writeExcerptState(t *testing.T, tx pgx.Tx, document string, state excerptState) {
	t.Helper()
	ctx := context.Background()
	for number := 1; number <= state.latest; number++ {
		if _, err := tx.Exec(ctx, `
			insert into artifact_versions (artifact_id, number, markdown, authors) values ($1, $2, $3, '[]')
		`, document, number, fmt.Sprintf("version %d", number)); err != nil {
			t.Fatalf("write version %d of %s: %v", number, document, err)
		}
	}
	for _, row := range state.rows {
		if _, err := tx.Exec(ctx, `
			insert into refs (from_kind, from_id, to_kind, to_id, excerpt_version, excerpt_block_id, excerpt_text)
			values ('artifact', $1, 'issue', $2, nullif($3, 0), nullif($4, ''), nullif($5, ''))
		`, document, row.target, row.version, row.block, row.text); err != nil {
			t.Fatalf("write the mention of %s in %s: %v", row.target, document, err)
		}
	}
	if state.freshness > 0 {
		if _, err := tx.Exec(ctx, `
			insert into reference_excerpt_freshness (artifact_id, version) values ($1::uuid, $2)
		`, document, state.freshness); err != nil {
			t.Fatalf("write the excerpt freshness of %s: %v", document, err)
		}
	}
}

// owedWakes listens on dispatch_excerpts_owed and on the probe channel, on a connection of its own
// opened now, and returns a reading of whether a write committed since was announced on
// dispatch_excerpts_owed: it sends the probe and reads the next notification. Postgres hands a
// listener its notifications in the order the transactions that sent them committed, so the
// write's comes before the probe's where the write sent one, and the reading waits for an event
// rather than for a stretch of clock (TestAMentionLeftOwedAnExcerptNotifies). A listener hears
// only its own database, which no other test writes.
func owedWakes(t *testing.T, database *store.Store) func() bool {
	t.Helper()
	ctx := context.Background()
	listener, err := database.Pool.Listener(ctx)
	if err != nil {
		t.Fatalf("open a listener: %v", err)
	}
	t.Cleanup(func() { _ = listener.Close(context.Background()) })
	for _, channel := range []string{owedChannel, probeChannel} {
		if _, err := listener.Exec(ctx, "listen "+channel); err != nil {
			t.Fatalf("listen on %s: %v", channel, err)
		}
	}
	return func() bool {
		t.Helper()
		if _, err := database.Pool.Exec(ctx, `select pg_notify($1, '')`, probeChannel); err != nil {
			t.Fatalf("send the probe: %v", err)
		}
		notification, err := listener.WaitForNotification(testwait.Context(t))
		if err != nil {
			t.Fatalf("wait for the next notification: %v", err)
		}
		return notification.Channel == owedChannel
	}
}

// refsIndexes is every index of refs, each with the columns of refs it reads, sorted: its key
// columns and those its expressions and its predicate read. An update that changes no column an
// index reads can be heap-only, and no write may touch a mention row whose excerpt it leaves as it
// was (R2). refs_excerpt_drift reads excerpt_version, so each write of a row's stamp moves that
// index; an index that read excerpt_block_id or excerpt_text would make every changed excerpt an
// index write too. So each index of refs is a decision recorded here, and a new one fails
// TestNoWriteTouchesAMentionRowWhoseExcerptItLeaves until it is made.
var refsIndexes = map[string][]string{
	"refs_pkey":          {"from_id", "from_kind", "to_id", "to_kind"},
	"refs_to":            {"to_id", "to_kind"},
	"refs_excerpt_drift": {"excerpt_version", "from_id", "from_kind"},
}

// refsIndexQuery lists every index of refs from the catalog: its name, its key columns in order
// (pg_index.indkey, whose 0 is an expression), its expressions and its predicate as Postgres
// prints them, and every column of refs it reads, sorted. An index records each column its
// expressions and its predicate read, and each simple key column, as a dependency of its own on
// that column (pg_depend); a constraint's index (refs_pkey) records its key columns through the
// constraint instead, so the key columns are read from indkey for every index.
const refsIndexQuery = `
	select i.relname::text,
	       array(select a.attname::text from unnest(x.indkey::int2[]) with ordinality k(attnum, n)
	             join pg_attribute a on a.attrelid = x.indrelid and a.attnum = k.attnum order by k.n),
	       coalesce(pg_get_expr(x.indexprs, x.indrelid), ''),
	       coalesce(pg_get_expr(x.indpred, x.indrelid), ''),
	       array(select a.attname::text from pg_attribute a
	             where a.attrelid = x.indrelid and a.attnum > 0
	               and (a.attnum = any(x.indkey::int2[]) or exists (
	                 select 1 from pg_depend d
	                 where d.classid = 'pg_class'::regclass and d.objid = x.indexrelid
	                   and d.refclassid = 'pg_class'::regclass and d.refobjid = x.indrelid and d.refobjsubid = a.attnum))
	             order by 1)
	from pg_index x join pg_class i on i.oid = x.indexrelid
	where x.indrelid = 'refs'::regclass
	order by 1`

// R2's inventory. Every index of refs is one refsIndexes names, with the columns it names, so a
// new index, or a known one reading another column, is a decision someone makes rather than a
// write cost a change brings in unseen. Then each writer of this build runs over a document whose
// rows hold the current cut - QueueRecordExcerpts at a newer version and at the version recorded,
// RecordExcerpts at the latest version, MarkStaleExcerpts - and a second ClearExcerpts runs over a
// document whose rows are owed already, as a second version too large to cut before any drain
// does: every row of refs whose excerpt and owed state the writer leaves keeps its xmin and every
// column. Main's record writes every row stamped below its version, whatever it holds, and main's
// ClearExcerpts writes every row of the document, those owed already among them.
func TestNoWriteTouchesAMentionRowWhoseExcerptItLeaves(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	ctx := context.Background()

	indexes, err := database.Pool.Query(ctx, refsIndexQuery)
	if err != nil {
		t.Fatalf("list the indexes of refs: %v", err)
	}
	found := make(map[string]bool)
	for indexes.Next() {
		var name, expressions, predicate string
		var keys, columns []string
		if err := indexes.Scan(&name, &keys, &expressions, &predicate, &columns); err != nil {
			t.Fatalf("scan an index of refs: %v", err)
		}
		found[name] = true
		t.Logf("refs index %s: keys %v, expressions %q, predicate %q; it reads %v", name, keys, expressions, predicate, columns)
		want, known := refsIndexes[name]
		switch {
		case !known:
			t.Errorf("refs has the index %s (keys %v, expressions %q, predicate %q), which reads %v: it is none of refs_pkey, refs_to and refs_excerpt_drift, so what a write of a mention row costs it is a decision no one has made; make it in refsIndexes",
				name, keys, expressions, predicate, columns)
		case !slices.Equal(columns, want):
			t.Errorf("refs' index %s reads %v, and refsIndexes says it reads %v: a change of what it reads is a decision; make it in refsIndexes", name, columns, want)
		}
	}
	if err := indexes.Err(); err != nil {
		t.Fatalf("list the indexes of refs: %v", err)
	}
	for _, name := range slices.Sorted(maps.Keys(refsIndexes)) {
		if !found[name] {
			t.Errorf("refs has no index %s, which refsIndexes names: a dropped index is a decision too; make it in refsIndexes", name)
		}
	}

	var current string
	writeInTx(t, ctx, database.Pool, func(tx pgx.Tx) {
		createReferenceProject(t, tx, "CORE")
		current, _ = createReferenceArtifact(t, tx, "", "CORE", "current")
	})
	const outside = "And dispatch://CORE-3, which sits in no block."
	first := cutOf(citingParts(2, nil, "A paragraph that cites nothing."), outside)
	// Version 2 rewrites the block of CORE-2 alone: CORE-1 keeps its block's cut, and CORE-3, in
	// no block, keeps none.
	second := cutOf(citingParts(2, map[int]string{2: "Paragraph 2, rewritten, cites dispatch://CORE-2."}, "A paragraph that cites nothing."), outside)
	writeInTx(t, ctx, database.Pool, func(tx pgx.Tx) {
		writeVersion(t, tx, current, 1, first, func(b *store.WriteBatch) { QueueRecordExcerpts(b, current, 1, first.excerpts) })
	})
	leaves := func(writer string, write func()) {
		t.Helper()
		before := refsRows(t, database.Pool)
		write()
		requireLeftUntouched(t, writer, before, refsRows(t, database.Pool))
	}

	leaves("QueueRecordExcerpts at a newer version", func() {
		writeInTx(t, ctx, database.Pool, func(tx pgx.Tx) {
			writeVersion(t, tx, current, 2, second, func(b *store.WriteBatch) { QueueRecordExcerpts(b, current, 2, second.excerpts) })
		})
	})
	// The version did write: the one row whose excerpt it moved holds its cut.
	if got, want := documentRows(t, database.Pool, current)["CORE-2"].excerpt, stamped(2, second.excerpts[Target{Kind: "issue", ID: "CORE-2"}]); got != want {
		t.Fatalf("after version 2 the mention of CORE-2 holds %+v, want its rewritten block's cut %+v", got, want)
	}
	leaves("QueueRecordExcerpts at the version recorded", func() {
		writeInTx(t, ctx, database.Pool, func(tx pgx.Tx) {
			writePhase(t, tx, "record version 2 again", func(b *store.WriteBatch) { QueueRecordExcerpts(b, current, 2, second.excerpts) })
		})
	})
	leaves("RecordExcerpts at the latest version", func() {
		writeInTx(t, ctx, database.Pool, func(tx pgx.Tx) {
			if _, err := RecordExcerpts(ctx, tx, current, 2, second.excerpts); err != nil {
				t.Fatalf("record version 2: %v", err)
			}
		})
	})
	leaves("MarkStaleExcerpts", func() {
		if _, err := MarkStaleExcerpts(ctx, database.Pool); err != nil {
			t.Fatalf("mark stale excerpts: %v", err)
		}
	})

	// A document whose rows a version too large to cut owed, before any drain records them.
	var owed string
	large := cutOf(largeParts(citingParts(2, nil, "A paragraph that cites nothing."), 2001), outside)
	writeInTx(t, ctx, database.Pool, func(tx pgx.Tx) {
		owed, _ = createReferenceArtifact(t, tx, "", "CORE", "owed")
		writeVersion(t, tx, owed, 1, first, func(b *store.WriteBatch) { QueueRecordExcerpts(b, owed, 1, first.excerpts) })
	})
	writeInTx(t, ctx, database.Pool, func(tx pgx.Tx) {
		writeVersion(t, tx, owed, 2, large, func(b *store.WriteBatch) { ClearExcerpts(b, owed) })
	})
	leaves("a second ClearExcerpts", func() {
		writeInTx(t, ctx, database.Pool, func(tx pgx.Tx) {
			writeVersion(t, tx, owed, 3, large, func(b *store.WriteBatch) { ClearExcerpts(b, owed) })
		})
	})
	for target, row := range documentRows(t, database.Pool, owed) {
		if row.excerpt.version != 0 {
			t.Errorf("after a second version too large to cut, the mention of %s holds %+v; want it owed", target, row.excerpt)
		}
	}
}

// The rows of the check that a version which cuts its excerpts writes only the mention rows whose
// excerpt changes, and changes no column of the others: a document of 50 mentions of distinct
// issues, each in a block of its own, recorded at version 1 before the measurement. Each later
// version is one transaction, and inside it, before the commit, the updates of refs its write phase
// made are read from pg_stat_xact_user_tables (refsUpdatesOf). Version 2 edits the block that cites
// nothing, so it changes no excerpt: it updates no row, leaves every row's xmin as it was, and moves
// the document's freshness to 2, and no mention's stamp. Version 3 rewrites one cited block: it
// updates that row alone, stamped 3. Main's statement (mainQueueRecordExcerpts), run on a twin
// document's version 2, updates all 50 rows, which proves the counter counts.
//
// A version of more than 2,000 blocks, written through the upload path, cannot cut its excerpts in
// its request. Where a process of the release before lives it sets every mention row null
// (ClearExcerpts) beside its owed row, as that release does: that ClearExcerpts updates the 50
// rows, and the block-index pass's record at that version 50 more, each row once; a replay of the
// same version updates none. With no such process the version writes no mention row and its pass
// writes only the rows whose excerpt changed
// (TestALargeVersionOwesItsDocumentInOneRowAndItsPassWritesOnlyTheChangedRows).
func TestAVersionWritesOnlyTheMentionRowsWhoseExcerptChanges(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	ctx := context.Background()
	const mentions = 50
	var measured, twin string
	writeInTx(t, ctx, database.Pool, func(tx pgx.Tx) {
		createReferenceProject(t, tx, "CORE")
		measured, _ = createReferenceArtifact(t, tx, "", "CORE", "measured")
		twin, _ = createReferenceArtifact(t, tx, "", "CORE", "twin")
	})
	first := cutOf(citingParts(mentions, nil, "A paragraph that cites nothing."), "")
	if len(first.excerpts) != mentions {
		t.Fatalf("version 1 cuts %d excerpts, want one for each of its %d mentions", len(first.excerpts), mentions)
	}
	writeInTx(t, ctx, database.Pool, func(tx pgx.Tx) {
		writeVersion(t, tx, measured, 1, first, func(b *store.WriteBatch) { QueueRecordExcerpts(b, measured, 1, first.excerpts) })
		writeVersion(t, tx, twin, 1, first, func(b *store.WriteBatch) { mainQueueRecordExcerpts(b, twin, 1, first.excerpts) })
	})

	second := cutOf(citingParts(mentions, nil, "A paragraph that cites nothing, edited."), "")
	var mains int64
	writeInTx(t, ctx, database.Pool, func(tx pgx.Tx) {
		mains = writeVersion(t, tx, twin, 2, second, func(b *store.WriteBatch) { mainQueueRecordExcerpts(b, twin, 2, second.excerpts) })
	})
	if mains != mentions {
		t.Fatalf("main's statement updated %d rows of refs writing version 2 of the twin, want each of its %d mentions: the counter does not count the updates", mains, mentions)
	}
	before := documentRows(t, database.Pool, measured)
	var updates int64
	writeInTx(t, ctx, database.Pool, func(tx pgx.Tx) {
		updates = writeVersion(t, tx, measured, 2, second, func(b *store.WriteBatch) { QueueRecordExcerpts(b, measured, 2, second.excerpts) })
	})
	if updates != 0 {
		t.Fatalf("version 2, which changes no excerpt, updated %d rows of refs; want none, where main's statement updated all %d of the twin's", updates, mains)
	}
	after := documentRows(t, database.Pool, measured)
	requireUntouched(t, "version 2", before, after)
	requireFreshness(t, database.Pool, "version 2", measured, 2)

	rewritten := map[int]string{7: "Paragraph 7, rewritten, cites dispatch://CORE-7."}
	third := cutOf(citingParts(mentions, rewritten, "A paragraph that cites nothing, edited."), "")
	before = after
	writeInTx(t, ctx, database.Pool, func(tx pgx.Tx) {
		updates = writeVersion(t, tx, measured, 3, third, func(b *store.WriteBatch) { QueueRecordExcerpts(b, measured, 3, third.excerpts) })
	})
	if updates != 1 {
		t.Fatalf("version 3, which rewrites the block of CORE-7 alone, updated %d rows of refs; want 1", updates)
	}
	after = documentRows(t, database.Pool, measured)
	if got, want := after["CORE-7"], stamped(3, third.excerpts[Target{Kind: "issue", ID: "CORE-7"}]); got.xmin == before["CORE-7"].xmin || got.excerpt != want {
		t.Fatalf("after version 3 the mention of CORE-7 is %s holding %+v; want it written, holding %+v", got, got.excerpt, want)
	}
	requireUntouched(t, "version 3", before, after, "CORE-7")
	requireFreshness(t, database.Pool, "version 3", measured, 3)

	large := cutOf(largeParts(citingParts(mentions, rewritten, "A paragraph that cites nothing, edited."), 2001), "")
	if large.blocks != 2001 || len(large.excerpts) != mentions {
		t.Fatalf("the large version holds %d blocks and cuts %d excerpts, want 2001 and %d", large.blocks, len(large.excerpts), mentions)
	}
	before = after
	writeInTx(t, ctx, database.Pool, func(tx pgx.Tx) {
		updates = writeVersion(t, tx, measured, 4, large, func(b *store.WriteBatch) { ClearExcerpts(b, measured) })
	})
	if updates != mentions {
		t.Fatalf("version 4, too large to cut, updated %d rows of refs; want each of its %d mentions once", updates, mentions)
	}
	after = documentRows(t, database.Pool, measured)
	requireEachWritten(t, "version 4", before, after, func(_ string, was mentionRow) stampedExcerpt {
		return stampedExcerpt{block: was.excerpt.block, text: was.excerpt.text}
	})
	before = after
	writeInTx(t, ctx, database.Pool, func(tx pgx.Tx) {
		updates = writePhase(t, tx, "record version 4", func(b *store.WriteBatch) { QueueRecordExcerpts(b, measured, 4, large.excerpts) })
	})
	if updates != mentions {
		t.Fatalf("the block-index pass at version 4 updated %d rows of refs; want each of its %d owed mentions once", updates, mentions)
	}
	after = documentRows(t, database.Pool, measured)
	requireEachWritten(t, "the block-index pass at version 4", before, after, func(id string, _ mentionRow) stampedExcerpt {
		return stamped(4, large.excerpts[Target{Kind: "issue", ID: id}])
	})
	before = after
	writeInTx(t, ctx, database.Pool, func(tx pgx.Tx) {
		updates = writePhase(t, tx, "record version 4 again", func(b *store.WriteBatch) { QueueRecordExcerpts(b, measured, 4, large.excerpts) })
	})
	if updates != 0 {
		t.Fatalf("a replay of version 4 updated %d rows of refs; want none", updates)
	}
	requireUntouched(t, "a replay of version 4", before, documentRows(t, database.Pool, measured))
}

// The writers that record and owe (QueueRecordExcerpts, RecordExcerpts, ClearExcerpts) write a
// mention row only where it is owed or its excerpt changes, one row of the table each. A row is
// written where it is owed (with the version's excerpt, or with none, as main writes it), and,
// where the document's freshness is missing or below the version, where it is stamped below the
// version and its block or text differs from the version's cut. A row stamped at the version or
// above is left, and so is every row stamped below it once the document's freshness is the version:
// a replay at a version this build checked (the block-index pass, the forms drain) and the
// reconciliation's record of live text at it write only owed rows, as main's guard does, where main
// alone has every such row stamped at that version. The reconciliation writes nothing for a read a
// newer version passed. A second version too large to cut before any drain writes no row and
// still wakes the reconciliation.
func TestARowIsWrittenOnlyWhenItIsOwedOrItsExcerptChanges(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	ctx := context.Background()
	writeInTx(t, ctx, database.Pool, func(tx pgx.Tx) { createReferenceProject(t, tx, "CORE") })

	const (
		queued         = "QueueRecordExcerpts"
		reconciliation = "RecordExcerpts"
		owe            = "ClearExcerpts"
	)
	// What a row holds before its writer runs, and what a written row holds after it.
	var (
		payload  = stampedExcerpt{block: "b1", text: "the cut an owe kept"}
		cutOne   = stampedExcerpt{version: 1, block: "b1", text: "cut one"}
		cutTwo   = stampedExcerpt{version: 1, block: "b2", text: "cut two"}
		cutThree = stampedExcerpt{version: 1, block: "b3", text: "cut three"}
		none     = stampedExcerpt{version: 1}
		owedNone = stampedExcerpt{}
	)
	excerpt := func(block, text string) model.GraphExcerpt { return model.GraphExcerpt{BlockID: block, Text: text} }
	type rowWant struct {
		written bool
		holds   stampedExcerpt // what a written row holds
	}
	left := rowWant{}
	wrote := func(version int, block, text string) rowWant {
		return rowWant{written: true, holds: stampedExcerpt{version: version, block: block, text: text}}
	}
	// replayRows is a document this build checked at version 2: a row stamped below it whose
	// stored cut differs from the version's, rows stamped below it whose cut is the version's,
	// with a block and with none, and a mention rebuild-refs inserted owed since.
	replayRows := []excerptRow{{"CORE-1", cutOne}, {"CORE-2", cutTwo}, {"CORE-3", none}, {"CORE-4", owedNone}}
	replayCut := map[string]model.GraphExcerpt{"CORE-1": excerpt("b1", "cut one, replayed"), "CORE-2": excerpt("b2", "cut two"), "CORE-4": excerpt("b4", "cut four")}
	fresh := func(version int) *int { return &version }
	cases := []struct {
		name     string
		state    excerptState
		writer   string
		version  int
		excerpts map[string]model.GraphExcerpt
		want     map[string]rowWant
		// moved is what RecordExcerpts answers, the targets whose served answer it moved.
		moved []string
		// freshness is the document's freshness after the writer, nil where the row does not
		// read it, and 0 for none.
		freshness *int
	}{
		{
			name:     "an owed row that gets an excerpt",
			state:    excerptState{latest: 2, rows: []excerptRow{{"CORE-1", payload}}},
			writer:   queued,
			version:  2,
			excerpts: map[string]model.GraphExcerpt{"CORE-1": excerpt("b1", "cut one")},
			want:     map[string]rowWant{"CORE-1": wrote(2, "b1", "cut one")},
		},
		{
			name:     "an owed row that gets none",
			state:    excerptState{latest: 2, rows: []excerptRow{{"CORE-1", payload}}},
			writer:   queued,
			version:  2,
			excerpts: map[string]model.GraphExcerpt{},
			want:     map[string]rowWant{"CORE-1": wrote(2, "", "")},
		},
		{
			name:     "a row stamped below the version with its excerpt unchanged",
			state:    excerptState{latest: 2, rows: []excerptRow{{"CORE-1", cutOne}}},
			writer:   queued,
			version:  2,
			excerpts: map[string]model.GraphExcerpt{"CORE-1": excerpt("b1", "cut one")},
			want:     map[string]rowWant{"CORE-1": left},
		},
		{
			name:     "a row whose block changed",
			state:    excerptState{latest: 2, rows: []excerptRow{{"CORE-1", cutOne}}},
			writer:   queued,
			version:  2,
			excerpts: map[string]model.GraphExcerpt{"CORE-1": excerpt("b9", "cut one")},
			want:     map[string]rowWant{"CORE-1": wrote(2, "b9", "cut one")},
		},
		{
			name:     "a row whose text changed",
			state:    excerptState{latest: 2, rows: []excerptRow{{"CORE-1", cutOne}}},
			writer:   queued,
			version:  2,
			excerpts: map[string]model.GraphExcerpt{"CORE-1": excerpt("b1", "cut one, edited")},
			want:     map[string]rowWant{"CORE-1": wrote(2, "b1", "cut one, edited")},
		},
		{
			name:     "a row whose target leaves the excerpts",
			state:    excerptState{latest: 2, rows: []excerptRow{{"CORE-1", cutOne}}},
			writer:   queued,
			version:  2,
			excerpts: map[string]model.GraphExcerpt{},
			want:     map[string]rowWant{"CORE-1": wrote(2, "", "")},
		},
		{
			name:     "a row stamped at the version whose cut moved",
			state:    excerptState{latest: 2, rows: []excerptRow{{"CORE-1", stampedExcerpt{version: 2, block: "b1", text: "cut one"}}}},
			writer:   queued,
			version:  2,
			excerpts: map[string]model.GraphExcerpt{"CORE-1": excerpt("b1", "cut one, moved")},
			want:     map[string]rowWant{"CORE-1": left},
		},
		{
			name:      "a replay at the version already checked",
			state:     excerptState{latest: 2, freshness: 2, rows: replayRows},
			writer:    queued,
			version:   2,
			excerpts:  replayCut,
			want:      map[string]rowWant{"CORE-1": left, "CORE-2": left, "CORE-3": left, "CORE-4": wrote(2, "b4", "cut four")},
			freshness: fresh(2),
		},
		{
			name:      "the same replay where the freshness is below the version",
			state:     excerptState{latest: 2, freshness: 1, rows: replayRows},
			writer:    queued,
			version:   2,
			excerpts:  replayCut,
			want:      map[string]rowWant{"CORE-1": wrote(2, "b1", "cut one, replayed"), "CORE-2": left, "CORE-3": left, "CORE-4": wrote(2, "b4", "cut four")},
			freshness: fresh(2),
		},
		{
			name:      "a document with no freshness row whose rows main stamped",
			state:     excerptState{latest: 2, rows: []excerptRow{{"CORE-1", cutOne}, {"CORE-2", cutTwo}, {"CORE-3", cutThree}}},
			writer:    queued,
			version:   2,
			excerpts:  map[string]model.GraphExcerpt{"CORE-1": excerpt("b1", "cut one, edited"), "CORE-2": excerpt("b2", "cut two")},
			want:      map[string]rowWant{"CORE-1": wrote(2, "b1", "cut one, edited"), "CORE-2": left, "CORE-3": wrote(2, "", "")},
			freshness: fresh(2),
		},
		{
			name:      "RecordExcerpts at the freshness version over a row whose live cut differs",
			state:     excerptState{latest: 2, freshness: 2, rows: []excerptRow{{"CORE-1", cutOne}}},
			writer:    reconciliation,
			version:   2,
			excerpts:  map[string]model.GraphExcerpt{"CORE-1": excerpt("b1", "the live cut")},
			want:      map[string]rowWant{"CORE-1": left},
			moved:     []string{},
			freshness: fresh(2),
		},
		{
			name:      "RecordExcerpts over that row where the freshness is below the version",
			state:     excerptState{latest: 2, freshness: 1, rows: []excerptRow{{"CORE-1", cutOne}}},
			writer:    reconciliation,
			version:   2,
			excerpts:  map[string]model.GraphExcerpt{"CORE-1": excerpt("b1", "the live cut")},
			want:      map[string]rowWant{"CORE-1": wrote(2, "b1", "the live cut")},
			moved:     []string{"CORE-1"},
			freshness: fresh(2),
		},
		{
			name:      "RecordExcerpts at a version below the latest",
			state:     excerptState{latest: 2, rows: []excerptRow{{"CORE-1", owedNone}}},
			writer:    reconciliation,
			version:   1,
			excerpts:  map[string]model.GraphExcerpt{"CORE-1": excerpt("b1", "the cut version 1 read")},
			want:      map[string]rowWant{"CORE-1": left},
			moved:     []string{},
			freshness: fresh(0),
		},
		{
			name:   "a second version too large to cut before any drain",
			state:  excerptState{latest: 3, rows: []excerptRow{{"CORE-1", payload}, {"CORE-2", stampedExcerpt{block: "b2", text: "cut two"}}}},
			writer: owe,
			want:   map[string]rowWant{"CORE-1": left, "CORE-2": left},
		},
	}
	for index, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			document := writeState(t, database, fmt.Sprintf("row-%d", index), c.state)
			var woken func() bool
			if c.writer == owe {
				woken = owedWakes(t, database)
			}
			excerpts := make(map[Target]model.GraphExcerpt, len(c.excerpts))
			for id, cut := range c.excerpts {
				excerpts[Target{Kind: "issue", ID: id}] = cut
			}
			before := documentRows(t, database.Pool, document)
			var updates int64
			var moved []Target
			writeInTx(t, ctx, database.Pool, func(tx pgx.Tx) {
				switch c.writer {
				case queued:
					updates = writePhase(t, tx, c.writer, func(b *store.WriteBatch) { QueueRecordExcerpts(b, document, c.version, excerpts) })
				case reconciliation:
					updates = refsUpdatesOf(t, tx, func() {
						var err error
						if moved, err = RecordExcerpts(ctx, tx, document, c.version, excerpts); err != nil {
							t.Fatalf("record version %d: %v", c.version, err)
						}
					})
				case owe:
					updates = writePhase(t, tx, c.writer, func(b *store.WriteBatch) { ClearExcerpts(b, document) })
				}
			})
			after := documentRows(t, database.Pool, document)
			var written int64
			for _, row := range c.state.rows {
				want, named := c.want[row.target]
				if !named {
					t.Fatalf("the row names no outcome for its mention of %s", row.target)
				}
				was, now := before[row.target], after[row.target]
				switch {
				case !want.written && !now.untouched(was):
					t.Errorf("%s wrote the mention of %s: it held %s and holds %s; want it left as it was", c.writer, row.target, was, now)
				case want.written && now.xmin == was.xmin:
					t.Errorf("%s left the mention of %s as it was (%s); want it written, holding %+v", c.writer, row.target, now, want.holds)
				case want.written && now.excerpt != want.holds:
					t.Errorf("%s wrote the mention of %s holding %+v; want %+v", c.writer, row.target, now.excerpt, want.holds)
				}
				if want.written {
					written++
				}
			}
			if updates != written {
				t.Errorf("%s updated %d rows of refs; want %d, each row it writes once", c.writer, updates, written)
			}
			if c.writer == reconciliation {
				ids := []string{}
				for _, target := range moved {
					ids = append(ids, target.ID)
				}
				if !slices.Equal(ids, c.moved) {
					t.Errorf("RecordExcerpts answered %v as moved; want %v", ids, c.moved)
				}
			}
			if woken != nil && !woken() {
				t.Errorf("%s committed and dispatch_excerpts_owed was not notified: the reconciliation sleeps while the document's mentions are owed", c.writer)
			}
			if c.freshness != nil {
				requireFreshness(t, database.Pool, c.writer, document, *c.freshness)
			}
		})
	}
}

// ExcerptsMoved, which a version write runs in its read phase, names exactly the targets whose
// served answer (StoredExcerpts) the record it then queues (QueueRecordExcerpts) moves, for each
// state of a mention row - owed; stamped below the version with the document's freshness below it,
// or at it (a replay); stamped at the version; stamped below it in a document with no freshness
// row; stamped below it in a document owed whole (OweExcerpts), at the pass that records the
// version that owed it and at a version written after it - and each cut of the version's (equal
// to the stored one, different, without the target). A document owed whole serves no row before
// the record and the record ends that state, so a row left holding the version's cut moves too.
// The two run in one transaction, as the write does; a row the record writes and ExcerptsMoved
// does not name serves what it served, which the first check holds. Each pair also names which of
// the two the rules give.
//
// The answer is a statement about served answers, and so it holds where main's reconciliation,
// which takes no lock, records the row between the two phases: the version's read phase names an
// owed mention whose cut is A, main's reconciliation records A on it at the version it listed,
// and the record then writes nothing for it, the row holding the version's cut already; the answer
// after the commit is A, as ExcerptsMoved said. Main alone has the same window between its own
// version write's phases and its own reconciliation.
func TestExcerptsMovedNamesTheTargetsWhoseServedAnswerTheWriteMoves(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	ctx := context.Background()
	writeInTx(t, ctx, database.Pool, func(tx pgx.Tx) { createReferenceProject(t, tx, "CORE") })
	core1 := Target{Kind: "issue", ID: "CORE-1"}
	cutOne := model.GraphExcerpt{BlockID: "b1", Text: "cut one"}
	served := func(t *testing.T, document string) (model.GraphExcerpt, bool) {
		t.Helper()
		stored, err := StoredExcerpts(ctx, database.Pool, model.Actor{}, core1.Kind, core1.ID)
		if err != nil {
			t.Fatalf("read the stored excerpts of CORE-1: %v", err)
		}
		excerpt, ok := stored[document]
		return excerpt, ok
	}
	answer := func(excerpt model.GraphExcerpt, ok bool) string {
		if !ok {
			return "the document's name"
		}
		return fmt.Sprintf("block %s: %q", excerpt.BlockID, excerpt.Text)
	}
	writeVersion2 := func(t *testing.T, tx pgx.Tx, document string) {
		t.Helper()
		if _, err := tx.Exec(ctx, `insert into artifact_versions (artifact_id, number, markdown, authors) values ($1, 2, 'version 2', '[]')`, document); err != nil {
			t.Fatalf("write version 2: %v", err)
		}
	}

	candidates := []struct {
		name     string
		excerpts map[Target]model.GraphExcerpt
	}{
		{"its cut equal", map[Target]model.GraphExcerpt{core1: cutOne}},
		{"its cut different", map[Target]model.GraphExcerpt{core1: {BlockID: "b1", Text: "cut one, edited"}}},
		{"without the target", map[Target]model.GraphExcerpt{}},
	}
	type outcome struct{ named, written bool }
	states := []struct {
		name  string
		state excerptState
		// owed is the version the document's owed row holds (reference_excerpt_owed), 0 for none.
		owed int
		// replay says version 2 is written already, so the write is a replay of it (the
		// block-index pass, the forms drain); else the write is version 2's own.
		replay bool
		want   [3]outcome // by candidate
	}{
		{
			name:   "owed",
			state:  excerptState{latest: 1, freshness: 1, rows: []excerptRow{{"CORE-1", stampedExcerpt{block: "b1", text: "cut one"}}}},
			replay: false, want: [3]outcome{{true, true}, {true, true}, {false, true}},
		},
		{
			name:   "stamped below the version, the freshness below it",
			state:  excerptState{latest: 1, freshness: 1, rows: []excerptRow{{"CORE-1", stampedExcerpt{version: 1, block: "b1", text: "cut one"}}}},
			replay: false, want: [3]outcome{{false, false}, {true, true}, {true, true}},
		},
		{
			name:   "stamped below the version, the freshness at it",
			state:  excerptState{latest: 2, freshness: 2, rows: []excerptRow{{"CORE-1", stampedExcerpt{version: 1, block: "b1", text: "cut one"}}}},
			replay: true, want: [3]outcome{{false, false}, {false, false}, {false, false}},
		},
		{
			name:   "stamped at the version",
			state:  excerptState{latest: 2, freshness: 2, rows: []excerptRow{{"CORE-1", stampedExcerpt{version: 2, block: "b1", text: "cut one"}}}},
			replay: true, want: [3]outcome{{false, false}, {false, false}, {false, false}},
		},
		{
			name:   "stamped below the version, in a document with no freshness row",
			state:  excerptState{latest: 1, rows: []excerptRow{{"CORE-1", stampedExcerpt{version: 1, block: "b1", text: "cut one"}}}},
			replay: false, want: [3]outcome{{false, false}, {true, true}, {true, true}},
		},
		{
			name:   "stamped below the version, the document owed whole by version 2",
			state:  excerptState{latest: 2, freshness: 1, rows: []excerptRow{{"CORE-1", stampedExcerpt{version: 1, block: "b1", text: "cut one"}}}},
			owed:   2,
			replay: true, want: [3]outcome{{true, false}, {true, true}, {false, true}},
		},
		{
			name:   "stamped below the version, the document owed whole by version 1, before a version 2",
			state:  excerptState{latest: 1, rows: []excerptRow{{"CORE-1", stampedExcerpt{version: 1, block: "b1", text: "cut one"}}}},
			owed:   1,
			replay: false, want: [3]outcome{{true, false}, {true, true}, {false, true}},
		},
	}
	for s, state := range states {
		for c, candidate := range candidates {
			t.Run(state.name+", "+candidate.name, func(t *testing.T) {
				document := writeState(t, database, fmt.Sprintf("pair-%d-%d", s, c), state.state)
				if state.owed > 0 {
					writeOwedRow(t, database.Pool, document, state.owed)
				}
				servedBefore, wasServed := served(t, document)
				before := documentRows(t, database.Pool, document)["CORE-1"]
				var moved []Target
				writeInTx(t, ctx, database.Pool, func(tx pgx.Tx) {
					if !state.replay {
						writeVersion2(t, tx, document)
					}
					var err error
					if moved, err = ExcerptsMoved(ctx, tx, document, 2, []Target{core1}, candidate.excerpts); err != nil {
						t.Fatalf("work out what version 2 moves: %v", err)
					}
					writePhase(t, tx, "record version 2", func(b *store.WriteBatch) { QueueRecordExcerpts(b, document, 2, candidate.excerpts) })
				})
				servedAfter, isServed := served(t, document)
				after := documentRows(t, database.Pool, document)["CORE-1"]
				if len(moved) > 1 || (len(moved) == 1 && moved[0] != core1) {
					t.Fatalf("ExcerptsMoved named %v; the document cites CORE-1 alone", moved)
				}
				got := outcome{named: len(moved) == 1, written: after.xmin != before.xmin}
				if answerMoved := wasServed != isServed || servedBefore != servedAfter; got.named != answerMoved {
					t.Errorf("ExcerptsMoved named CORE-1 %t, and its served answer went from %s to %s", got.named, answer(servedBefore, wasServed), answer(servedAfter, isServed))
				}
				if got != state.want[c] {
					t.Errorf("ExcerptsMoved named CORE-1 %t and the record wrote its row %t (it held %s, it holds %s); want %t and %t",
						got.named, got.written, before, after, state.want[c].named, state.want[c].written)
				}
			})
		}
	}

	for _, freshness := range []int{0, 1} {
		name := "main records the owed row between the two phases, in a document with no freshness row"
		if freshness > 0 {
			name = "main records the owed row between the two phases, the freshness below the version"
		}
		t.Run(name, func(t *testing.T) {
			document := writeState(t, database, fmt.Sprintf("between-%d", freshness), excerptState{latest: 1, freshness: freshness, rows: []excerptRow{{"CORE-1", stampedExcerpt{}}}})
			cut := map[Target]model.GraphExcerpt{core1: cutOne}
			tx, err := database.Pool.Begin(ctx)
			if err != nil {
				t.Fatalf("begin the version write: %v", err)
			}
			defer func() { _ = tx.Rollback(ctx) }()
			writeVersion2(t, tx, document)
			moved, err := ExcerptsMoved(ctx, tx, document, 2, []Target{core1}, cut)
			if err != nil {
				t.Fatalf("work out what version 2 moves: %v", err)
			}
			if !slices.Equal(moved, []Target{core1}) {
				t.Fatalf("ExcerptsMoved named %v of an owed mention version 2 cuts; want CORE-1", moved)
			}
			// Main's reconciliation listed the document at version 1, its latest committed
			// version, read cut A, and records it now, taking no lock.
			if mainMoved, err := mainRecordExcerpts(ctx, database.Pool, document, 1, cut); err != nil || !slices.Equal(mainMoved, []Target{core1}) {
				t.Fatalf("main's reconciliation recorded version 1 moving %v, %v; want CORE-1", mainMoved, err)
			}
			recorded := documentRows(t, database.Pool, document)["CORE-1"]
			updates := writePhase(t, tx, "record version 2", func(b *store.WriteBatch) { QueueRecordExcerpts(b, document, 2, cut) })
			if err := tx.Commit(ctx); err != nil {
				t.Fatalf("commit version 2: %v", err)
			}
			if now := documentRows(t, database.Pool, document)["CORE-1"]; !now.untouched(recorded) {
				t.Errorf("version 2's record wrote the mention main's reconciliation had recorded with the version's own cut: it held %s and holds %s; want it left", recorded, now)
			}
			if updates != 0 {
				t.Errorf("version 2's record updated %d rows of refs; want none", updates)
			}
			if excerpt, ok := served(t, document); !ok || excerpt != cutOne {
				t.Errorf("after version 2 CORE-1 is answered with %s; want %s, as ExcerptsMoved said", answer(excerpt, ok), answer(cutOne, true))
			}
		})
	}
}

// The freshness of a document's excerpts is one row of reference_excerpt_freshness, at the version
// at which a writer of this build last checked every mention row of it: after each writer -
// a rendered version, a replay of it, the reconciliation's record, a version too large to cut
// (which checks nothing), the block-index pass that records it, a reconciliation's read a newer
// version passed (which checks nothing), MarkStaleExcerpts over a version written with no record
// (which owes the rows stamped below it and so checks nothing, leaving the version for the
// reconciliation's record of it) and over a document main wrote, which has none - the document
// holds one row at the version it was last checked at. ForgetDocument deletes the row of the
// document it removes, and rebuild-refs' orphan sweep the row of a document that is gone, each
// leaving every other document's.
func TestTheFreshnessIsOneRowPerDocument(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	ctx := context.Background()
	var checked, removed, kept, mains string
	writeInTx(t, ctx, database.Pool, func(tx pgx.Tx) {
		createReferenceProject(t, tx, "CORE")
		checked, _ = createReferenceArtifact(t, tx, "", "CORE", "checked")
		removed, _ = createReferenceArtifact(t, tx, "", "CORE", "removed")
		kept, _ = createReferenceArtifact(t, tx, "", "CORE", "kept")
		mains, _ = createReferenceArtifact(t, tx, "", "CORE", "mains")
	})
	first := cutOf(citingParts(3, nil, "A paragraph that cites nothing."), "")
	second := cutOf(citingParts(3, map[int]string{2: "Paragraph 2, rewritten, cites dispatch://CORE-2."}, "A paragraph that cites nothing."), "")
	for _, document := range []string{checked, removed, kept} {
		writeInTx(t, ctx, database.Pool, func(tx pgx.Tx) {
			writeVersion(t, tx, document, 1, first, func(b *store.WriteBatch) { QueueRecordExcerpts(b, document, 1, first.excerpts) })
		})
		requireFreshness(t, database.Pool, "version 1", document, 1)
	}
	writeInTx(t, ctx, database.Pool, func(tx pgx.Tx) {
		writeVersion(t, tx, mains, 1, first, func(b *store.WriteBatch) { mainQueueRecordExcerpts(b, mains, 1, first.excerpts) })
	})
	requireFreshness(t, database.Pool, "main's version 1", mains, 0)

	record := func(version int) func(tx pgx.Tx) {
		return func(tx pgx.Tx) {
			if _, err := RecordExcerpts(ctx, tx, checked, version, second.excerpts); err != nil {
				t.Fatalf("record version %d: %v", version, err)
			}
		}
	}
	for _, step := range []struct {
		name  string
		write func(tx pgx.Tx)
		want  int
	}{
		{"a rendered version 2", func(tx pgx.Tx) {
			writeVersion(t, tx, checked, 2, second, func(b *store.WriteBatch) { QueueRecordExcerpts(b, checked, 2, second.excerpts) })
		}, 2},
		{"a replay of version 2", func(tx pgx.Tx) {
			writePhase(t, tx, "record version 2 again", func(b *store.WriteBatch) { QueueRecordExcerpts(b, checked, 2, second.excerpts) })
		}, 2},
		{"the reconciliation's record of version 2", record(2), 2},
		{"a version 3 too large to cut", func(tx pgx.Tx) {
			writeVersion(t, tx, checked, 3, second, func(b *store.WriteBatch) { ClearExcerpts(b, checked) })
		}, 2},
		{"the block-index pass at version 3", func(tx pgx.Tx) {
			writePhase(t, tx, "record version 3", func(b *store.WriteBatch) { QueueRecordExcerpts(b, checked, 3, second.excerpts) })
		}, 3},
		{"a version 4 written with no record", func(tx pgx.Tx) {
			if _, err := tx.Exec(ctx, `insert into artifact_versions (artifact_id, number, markdown, authors) values ($1, 4, $2, '[]')`, checked, second.markdown); err != nil {
				t.Fatalf("write version 4: %v", err)
			}
		}, 3},
		{"the reconciliation's record of a read of version 3, which version 4 passed", record(3), 3},
	} {
		writeInTx(t, ctx, database.Pool, step.write)
		requireFreshness(t, database.Pool, step.name, checked, step.want)
	}
	if _, err := MarkStaleExcerpts(ctx, database.Pool); err != nil {
		t.Fatalf("mark stale excerpts: %v", err)
	}
	requireFreshness(t, database.Pool, "MarkStaleExcerpts", checked, 3)
	requireFreshness(t, database.Pool, "MarkStaleExcerpts", mains, 1)
	requireFreshness(t, database.Pool, "MarkStaleExcerpts", kept, 1)
	writeInTx(t, ctx, database.Pool, record(4))
	requireFreshness(t, database.Pool, "the reconciliation's record of version 4", checked, 4)

	// A document gone without ForgetDocument - removed by a build that keeps no freshness - leaves
	// its mentions and its freshness row behind, and the orphan sweep deletes both.
	writeInTx(t, ctx, database.Pool, func(tx pgx.Tx) {
		for _, statement := range []string{
			`delete from artifact_versions where artifact_id = $1`,
			`delete from artifacts where id = $1`,
		} {
			if _, err := tx.Exec(ctx, statement, removed); err != nil {
				t.Fatalf("remove %s: %v", removed, err)
			}
		}
	})
	requireFreshness(t, database.Pool, "a removal that keeps no freshness", removed, 1)
	if _, err := sweepOrphans(ctx, database.Pool); err != nil {
		t.Fatalf("sweep the orphans: %v", err)
	}
	requireFreshness(t, database.Pool, "the orphan sweep", removed, 0)
	requireFreshness(t, database.Pool, "the orphan sweep", checked, 4)
	requireFreshness(t, database.Pool, "the orphan sweep", kept, 1)

	writeInTx(t, ctx, database.Pool, func(tx pgx.Tx) {
		if err := ForgetDocument(ctx, tx, checked); err != nil {
			t.Fatalf("forget %s: %v", checked, err)
		}
		for _, statement := range []string{
			`delete from artifact_versions where artifact_id = $1`,
			`delete from artifacts where id = $1`,
		} {
			if _, err := tx.Exec(ctx, statement, checked); err != nil {
				t.Fatalf("remove %s: %v", checked, err)
			}
		}
	})
	requireFreshness(t, database.Pool, "ForgetDocument", checked, 0)
	requireFreshness(t, database.Pool, "ForgetDocument", kept, 1)
	requireFreshness(t, database.Pool, "ForgetDocument", mains, 1)
}
