package docs

import (
	"context"
	"io"
	"strings"
	"testing"

	"github.com/sjawhar/envoy/internal/dispatch/graphcensus"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/testcleanup"
	"github.com/sjawhar/envoy/internal/testwait"
)

// The backfill writes nothing of a retired document (artifact_retirements, RetireDocument), none
// of its document_blocks, block_refs, document_block_texts or refs rows: a retired document takes
// no new version (retiredWriteRefusal) and keeps its versions and its blocks readable as they stood
// when it was retired. The tests below hold the backfill's block batch, its block-reference batch
// and its stale mark to that. The two batches are held where a retirement can reach them: between
// the walk's selection, read before any lock, and the batch's read again under its documents'
// owner locks (graphcensus' HeldBlockRowsStatement, HeldBlockRefRowsStatement), which
// RetireDocument takes too, so that read is the one that decides.

// A block batch that waited on a document's owner lock while the document was retired writes
// nothing of it: no block node, no in_document tuple, no node named on its rows and no mark.
//
// The document's blocks stand as a release before the store wrote them, naming no node, so the
// backfill's block walk selects them; it is the only document of the database. A transaction takes
// the document's owner lock first, as RetireDocument does, and writes nothing, so it holds no
// transaction id and the backfill's horizon does not wait for it. The backfill's first owner lock
// is then the block batch's, for this document, which waits behind it: the wait is what says the
// selection listed the document's rows. The transaction retires the document and commits, and the
// batch, let through, reads its rows again under the lock and finds the document retired. Its
// selection was read before the retirement, so it is the read under the lock alone that keeps the
// batch off the document: with that read's retirement clause taken out, the batch names the
// rows' nodes, writes the nodes and their tuples and marks the document.
func TestABlockBatchThatWaitedOnARetirementWritesNoRowOfTheRetiredDocument(t *testing.T) {
	t.Parallel()
	database, service := blockIndexService(t)
	document := preStoreDocument(t, database, service, "retiring-blocks")
	blocks, _ := rowsNamingNoNode(t, database, document)
	if blocks == 0 {
		t.Fatalf("the document holds no block row naming no node, so the block batch has nothing of it to write and this test proves nothing")
	}
	owedBefore := storeOwedAt(t, database, document)

	report, err := runAcrossARetirement(t, database, document, "the backfill", "the backfill's batch",
		func(ctx context.Context, call *store.Store) (graphcensus.BackfillReport, error) {
			return graphcensus.Backfill(ctx, call, io.Discard)
		})
	if err != nil {
		t.Fatalf("backfill the store across the retirement of %s: %v", document, err)
	}

	if naming, _ := rowsNamingNoNode(t, database, document); naming != blocks {
		t.Errorf("%d of the retired document's %d block rows name no node after the backfill, want all %d left as they stood",
			naming, blocks, blocks)
	}
	if nodes := countBlockNodes(t, database, document); nodes != 0 {
		t.Errorf("the backfill wrote %d block nodes of the retired document, want none", nodes)
	}
	if tuples := tuplesSince(t, database, document, 0); tuples != 0 {
		t.Errorf("the store holds %d tuples out of the retired document's blocks after the backfill, want none, its in_document among them", tuples)
	}
	if owedAfter := storeOwedAt(t, database, document); owedAfter != owedBefore {
		t.Errorf("the backfill moved the retired document's store_owed_at from %s to %s, want its mark left as it was", owedBefore, owedAfter)
	}
	done := backfilledKind(t, report, refs.BlockNodeKind)
	if done.Rows != 0 || done.Nodes != 0 || done.Owed != 0 || done.Remaining != 0 || !done.Complete {
		t.Errorf("the backfill reports %#v for the blocks, want nothing written, nothing marked, nothing remaining and the kind complete", done)
	}
}

// A block-reference batch that waited on a document's owner lock while the document was retired
// writes nothing of it: no tuple of its references and no node named on their rows.
//
// The document's blocks name their nodes and the store holds those nodes live, its block index
// row stands at its version and holds no mark, so neither the block walk nor the stale mark reads
// it; only its block_refs rows stand as a release before the store wrote them, naming no node, so
// the block-reference walk selects them and their blocks' nodes stand. The forced order is the
// block batch's (TestABlockBatchThatWaitedOnARetirementWritesNoRowOfTheRetiredDocument): the
// backfill's first owner lock is the block-reference batch's, for this document, which waits while
// a transaction that holds the lock retires the document and commits. With the retirement clause of
// the batch's read under the lock taken out, the batch appends a tuple for each row and names its
// node on it.
func TestABlockReferenceBatchThatWaitedOnARetirementWritesNoRowOfTheRetiredDocument(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	database, service := blockIndexService(t)
	const slug = "retiring-links"
	document := createOwedDocument(t, database, service, "CORE-1", "", slug, nestedSpec(slug), "")
	settle(t, database, document)
	drainBlockIndex(t, service, slug)
	cleared, err := database.Pool.Exec(ctx, `update block_refs set node_kind = null, node_address = null where artifact_id = $1`, document)
	if err != nil {
		t.Fatalf("leave the document's block references naming no node, as a release before the store wrote them: %v", err)
	}
	links := cleared.RowsAffected()
	if links == 0 {
		t.Fatalf("the document holds no block reference, so the block-reference batch has nothing of it to write and this test proves nothing")
	}
	if naming, _ := rowsNamingNoNode(t, database, document); naming != 0 {
		t.Fatalf("%d of the document's block rows name no node, want none: the block batch would reach the document first", naming)
	}
	if row := blockRowOf(t, database, document); row.marked || row.version == nil || !row.standsAt(*row.version) {
		t.Fatalf("the document's block index row is %s, want it at its version and unmarked: the stale mark would reach the document first", row)
	}
	before := highestTuple(t, database)

	report, err := runAcrossARetirement(t, database, document, "the backfill", "the backfill's batch",
		func(ctx context.Context, call *store.Store) (graphcensus.BackfillReport, error) {
			return graphcensus.Backfill(ctx, call, io.Discard)
		})
	if err != nil {
		t.Fatalf("backfill the store across the retirement of %s: %v", document, err)
	}

	if _, naming := rowsNamingNoNode(t, database, document); int64(naming) != links {
		t.Errorf("%d of the retired document's %d block references name no node after the backfill, want all %d left as they stood",
			naming, links, links)
	}
	if appended := tuplesSince(t, database, document, before); appended != 0 {
		t.Errorf("the backfill appended %d tuples out of the retired document's blocks, want none", appended)
	}
	done := backfilledKind(t, report, "block_ref")
	if done.Rows != 0 || done.Tuples != 0 || done.Skipped != 0 || done.Remaining != 0 || !done.Complete {
		t.Errorf("the backfill reports %#v for the block references, want nothing written, nothing skipped, nothing remaining and the kind complete", done)
	}
}

// A backfill run after a document was retired leaves every row of it as it stood, and still reads
// the block and block-reference kinds complete: their rows that name no node are the retired
// document's, whose nodes the backfill leaves unnamed, so none of them is counted remaining.
//
// The document's block rows and block references stand as a release before the store wrote them,
// naming no node, and the document is retired before the run. Each of its document_blocks,
// block_refs, document_block_texts and refs rows is read with the transaction that last wrote it,
// before the run and after, so a write that left a row's values as they were still shows.
func TestABackfillAfterARetirementLeavesTheRetiredDocumentsRowsAsTheyStood(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	database, service := blockIndexService(t)
	document := preStoreDocument(t, database, service, "retired")
	if blocks, links := rowsNamingNoNode(t, database, document); blocks == 0 || links == 0 {
		t.Fatalf("the document holds %d block rows and %d block references naming no node, want some of each: this test would prove nothing", blocks, links)
	}
	retireCommitted(t, database, document)
	before := retiredDocumentFingerprints(t, database, document)

	report, err := graphcensus.Backfill(ctx, database, io.Discard)
	if err != nil {
		t.Fatalf("backfill the store: %v", err)
	}

	requireRetiredDocumentRowsStood(t, database, document, "the backfill", before)
	for _, kind := range []string{refs.BlockNodeKind, "block_ref"} {
		done := backfilledKind(t, report, kind)
		if done.Rows != 0 || done.Tuples != 0 || done.Skipped != 0 || done.Owed != 0 || done.Remaining != 0 || !done.Complete {
			t.Errorf("the backfill reports %#v for the kind %s, want nothing written, skipped or marked, nothing remaining and the kind complete",
				done, kind)
		}
	}
}

// The backfill's stale mark (graphcensus' StaleDocumentsStatement) leaves out a retired document
// another release indexed after the store last stated it, and marks a live document of the same
// shape.
//
// Each of the two documents' block index rows stands below its version and holds no mark: the
// shape the stale mark marks, so the live twin's mark is what says the pass ran over that shape and
// the retired document's want of one is the retirement's. The retired document is retired before
// the run. With the selection's retirement clause taken out, the stale mark marks both.
func TestTheBackfillsStaleMarkLeavesARetiredDocumentUnmarked(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	database, _ := blockIndexService(t)
	retired := markableDocument(t, database, "stale-retired")
	live := markableDocument(t, database, "stale-live")
	for _, document := range []string{retired, live} {
		setBlockRow(t, database, document, false, refs.BlockIndexMarkingRule)
	}
	retireCommitted(t, database, retired)
	for _, document := range []string{retired, live} {
		if row := blockRowOf(t, database, document); row.marked || row.version == nil || row.stand == nil || *row.stand >= *row.version {
			t.Fatalf("the block index row of %s is %s, want its stand below its version and no mark: the stale mark has nothing to read", document, row)
		}
	}
	retiredBefore := blockRowOf(t, database, retired)

	report, err := graphcensus.Backfill(ctx, database, io.Discard)
	if err != nil {
		t.Fatalf("backfill the store: %v", err)
	}

	if row := blockRowOf(t, database, live); !row.marked || row.rule != refs.BlockIndexMarkingRule {
		t.Fatalf("the live twin's block index row is %s after the backfill, want it marked at rule %d: the stale mark never ran over the shape, so this test proves nothing",
			row, refs.BlockIndexMarkingRule)
	}
	if row := blockRowOf(t, database, retired); row.String() != retiredBefore.String() {
		t.Errorf("the backfill moved the retired document's block index row from %s to %s, want it left unmarked", retiredBefore, row)
	}
	if done := backfilledKind(t, report, refs.BlockNodeKind); done.Owed != 1 {
		t.Errorf("the backfill marked %d documents owed, want the live twin alone", done.Owed)
	}
}

// preStoreDocument is a document of issue CORE-1, slug, whose blocks and block references stand as
// a release before the store wrote them: service indexes its nested text (nestedSpec), and
// takeTheStoreOff then takes every block node and tuple away and clears the rows' node columns. Its
// block index row stands at its version and holds no mark, so the backfill's stale mark has
// nothing of it to mark.
func preStoreDocument(t *testing.T, database *store.Store, service *Service, slug string) string {
	t.Helper()
	document := createOwedDocument(t, database, service, "CORE-1", "", slug, nestedSpec(slug), "")
	settle(t, database, document)
	drainBlockIndex(t, service, slug)
	takeTheStoreOff(t, database)
	return document
}

// runAcrossARetirement runs run while a transaction that holds document's owner lock
// (lockArtifactOwner, the lock RetireDocument takes) keeps run waiting at its first read under
// that lock: a backfill's batch, or a rebuild's read of the document's text. Once that read waits,
// it retires the document in that transaction and commits it, and it answers what run answers
// once run returns. document is the only document of database, so run takes no other owner lock
// before that one. pass names run in the failures, and waiter the read of it that waits ("the
// backfill" and "the backfill's batch").
//
// run gets a store of one connection on database (storetest.SingleConnection), so every
// statement it makes runs on that one backend, and the test watches that backend queue behind
// the transaction (storetest.WaitForQueuedBehind) at the owner lock's statement (statementOf),
// rather than count the sessions queued behind the lock, which background work could satisfy.
// A run that answers before its backend queues never waited on the lock, and fails the test.
//
// The transaction takes no transaction id until the retirement writes: the backfill first records
// a horizon of the event log, and waits for every transaction that holds an id and can write an
// event (graphcensus' recordBackfillHorizon), so a transaction that had written before the run
// started would hold the run there, short of its first batch.
func runAcrossARetirement[R any](t *testing.T, database *store.Store, document, pass, waiter string, run func(context.Context, *store.Store) (R, error)) (R, error) {
	t.Helper()
	ctx := t.Context()
	call := storetest.SingleConnection(t, database)
	var pid uint32
	if err := call.Pool.QueryRow(ctx, `select pg_backend_pid()`).Scan(&pid); err != nil {
		t.Fatalf("read the backend %s runs on: %v", pass, err)
	}
	holder, err := database.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin the retirement: %v", err)
	}
	// Rolled back however the test ends, so a wait below that fails it leaves no read queued
	// behind the lock. A rollback after the commit is a no-op.
	testcleanup.Add(t, func() { _ = holder.Rollback(context.Background()) })
	if _, _, err := lockArtifactOwner(ctx, holder, document); err != nil {
		t.Fatalf("take the owner lock of %s: %v", document, err)
	}
	var assigned bool
	if err := holder.QueryRow(ctx, `select pg_current_xact_id_if_assigned() is not null`).Scan(&assigned); err != nil {
		t.Fatalf("read the retirement's transaction id: %v", err)
	}
	if assigned {
		t.Fatalf("the retirement holds a transaction id once it holds the owner lock of %s, before it writes: a backfill's horizon would wait for it", document)
	}
	var answer R
	returned := make(chan error, 1)
	go func() {
		var err error
		answer, err = run(ctx, call)
		returned <- err
	}()
	if early, answered := storetest.WaitForQueuedBehind(t, holder, pid, returned); answered {
		t.Fatalf("%s returned (%v) before %s, on backend %d, queued behind the owner lock of %s", pass, early, waiter, pid, document)
	}
	if running := statementOf(t, database, pid); !strings.Contains(running, "as owner_lock") {
		t.Fatalf("%s, on backend %d, waits behind the owner lock of %s running %q, want the owner lock's statement", waiter, pid, document, running)
	}
	if _, err := RetireDocument(ctx, holder, document, model.Actor{Kind: "user", ID: "alice"}, "The test retires it."); err != nil {
		t.Fatalf("retire %s while %s waits on its owner lock: %v", document, waiter, err)
	}
	if err := holder.Commit(ctx); err != nil {
		t.Fatalf("commit the retirement of %s: %v", document, err)
	}
	err = testwait.Receive(t, pass+" to return once the retirement committed", returned)
	return answer, err
}

// retireCommitted retires document (RetireDocument) in a transaction of its own and commits it.
func retireCommitted(t *testing.T, database *store.Store, document string) {
	t.Helper()
	ctx := context.Background()
	tx, err := database.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin the retirement of %s: %v", document, err)
	}
	defer tx.Rollback(ctx)
	if _, err := RetireDocument(ctx, tx, document, model.Actor{Kind: "user", ID: "alice"}, "The test retires it."); err != nil {
		t.Fatalf("retire %s: %v", document, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit the retirement of %s: %v", document, err)
	}
}

// storeOwedAt is the document's store_owed_at, the backfill's mark, as text, or "none".
func storeOwedAt(t *testing.T, database *store.Store, document string) string {
	t.Helper()
	var owed string
	if err := database.Pool.QueryRow(context.Background(),
		`select coalesce(store_owed_at::text, 'none') from document_block_versions where artifact_id = $1`, document).Scan(&owed); err != nil {
		t.Fatalf("read the mark of %s: %v", document, err)
	}
	return owed
}

// documentRows is the rows of one table that are a document's: the table, and the `where` clause
// that picks them, with the document's id as $1.
type documentRows struct{ table, where string }

// documentBlockRefRows and documentRefRows are a document's block references and its references,
// two of retiredDocumentRows.
var (
	documentBlockRefRows = documentRows{"block_refs", `artifact_id = $1::uuid`}
	documentRefRows      = documentRows{"refs", `from_kind = 'artifact' and from_id = $1::text`}
)

// retiredDocumentRows is each table of a document's rows that a retired document keeps as they
// stood when it was retired: its blocks, its block references, its block texts and its references.
var retiredDocumentRows = []documentRows{
	{"document_blocks", `artifact_id = $1::uuid`},
	documentBlockRefRows,
	{"document_block_texts", `artifact_id = $1::uuid`},
	documentRefRows,
}

// retiredDocumentFingerprints is document's rows of each table of retiredDocumentRows, in its
// order, as documentRowsFingerprint reads them, each logged with how many rows it holds.
func retiredDocumentFingerprints(t *testing.T, database *store.Store, document string) []string {
	t.Helper()
	fingerprints := make([]string, len(retiredDocumentRows))
	for index, rows := range retiredDocumentRows {
		fingerprints[index] = documentRowsFingerprint(t, database, rows, document)
		t.Logf("the retired document holds %s rows of %s", rowsOfFingerprint(fingerprints[index]), rows.table)
	}
	return fingerprints
}

// requireRetiredDocumentRowsStood fails the test for each table of retiredDocumentRows whose rows
// of document no longer read as before, what retiredDocumentFingerprints read before pass ran,
// naming pass as the writer of them.
func requireRetiredDocumentRowsStood(t *testing.T, database *store.Store, document, pass string, before []string) {
	t.Helper()
	for index, rows := range retiredDocumentRows {
		if after := documentRowsFingerprint(t, database, rows, document); after != before[index] {
			t.Errorf("%s wrote the retired document's rows of %s: it held %s rows and left %s, or rewrote one, want every row as it stood",
				pass, rows.table, rowsOfFingerprint(before[index]), rowsOfFingerprint(after))
		}
	}
}

// documentRowsFingerprint is document's rows of one table (documentRows) as a reading any write of
// one would change: how many there are, and each row's values with the transaction that last wrote
// it (xmin), as tableFingerprint reads a whole table.
func documentRowsFingerprint(t *testing.T, database *store.Store, rows documentRows, document string) string {
	t.Helper()
	var fingerprint string
	if err := database.Pool.QueryRow(context.Background(),
		`select count(*)::text || '|' || coalesce(string_agg(held::text || '@' || held.xmin::text, ',' order by held::text), '')
		 from `+rows.table+` held where `+rows.where, document).Scan(&fingerprint); err != nil {
		t.Fatalf("fingerprint the rows of %s of %s: %v", rows.table, document, err)
	}
	return fingerprint
}

// rowsOfFingerprint is the row count a fingerprint starts with.
func rowsOfFingerprint(fingerprint string) string {
	count, _, _ := strings.Cut(fingerprint, "|")
	return count
}
