package docs

import (
	"context"
	"testing"

	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
	"github.com/sjawhar/envoy/internal/dispatch/store"
)

// rebuild-refs (refs.RebuildAll) and a document's settlement leave a retired document as it is
// (artifact_retirements, RetireDocument): a retired document keeps its versions and its blocks
// readable as they stood when it was retired, and neither writes its refs, block_refs,
// document_blocks or document_block_texts rows. The rebuild reads the retirement in its read of
// the document's text under the document's owner lock (refs' replaceInTx), the lock RetireDocument
// takes too, so that read is the one that decides; its listing of the documents, read before any
// lock, leaves the retired ones out and decides nothing. A settlement reads the retirement beside
// the owner lock it takes (lockArtifactOwner, artifactOwner.Retired), and opens no ask for a new
// ask block of a retired document, whose ties would be block_refs rows of it (reconcileAskBlocks).

// A rebuild that waited on a document's owner lock while the document was retired writes nothing
// of it: its refs rows stand as they stood before the run, and the rebuild counts no document.
//
// The document is the only one of the database, and its refs rows hold an edge its text does not,
// which a rebuild of its text deletes. A transaction takes the document's owner lock first, as
// RetireDocument does (lockArtifactOwner), and the rebuild's read of the document's text queues
// behind it: the rebuild lists documents before any other source, so the wait is what says its
// listing, read before the retirement, listed the document. The transaction retires the document
// and commits, and the rebuild, let through, reads the retirement under the lock and writes
// nothing. The listing was read before the retirement, so it is the read under the lock alone that
// keeps the rebuild off the document: with the retirement probe taken out of replaceInTx's read
// and the listing's filter kept, the rebuild deletes the edge and counts the document rebuilt.
func TestARebuildThatWaitedOnARetirementWritesNoReferenceOfTheRetiredDocument(t *testing.T) {
	t.Parallel()
	database, service := blockIndexService(t)
	document := documentCitingWhatItsTextDoesNot(t, database, service, "retiring-references")
	var documents int
	if err := database.Pool.QueryRow(t.Context(), `select count(*) from artifacts`).Scan(&documents); err != nil {
		t.Fatalf("count the documents: %v", err)
	}
	if documents != 1 {
		t.Fatalf("the database holds %d documents, want %s alone: the rebuild could wait on another document's owner lock first", documents, document)
	}
	before := documentRowsFingerprint(t, database, documentRefRows, document)

	report, err := runAcrossARetirement(t, database, document, "the rebuild", "the rebuild's read of it",
		func(ctx context.Context, call *store.Store) (refs.Rebuild, error) {
			return refs.RebuildAll(ctx, call.Pool, testOrigins)
		})
	if err != nil {
		t.Fatalf("rebuild every reference across the retirement of %s: %v", document, err)
	}

	if after := documentRowsFingerprint(t, database, documentRefRows, document); after != before {
		t.Errorf("the rebuild wrote the retired document's refs rows: it held %s rows and left %s, or rewrote one, want every row as it stood, [%s]",
			rowsOfFingerprint(before), rowsOfFingerprint(after), documentRefs(t, database, document))
	}
	if report.Documents != 0 {
		t.Errorf("the rebuild counted %d documents rebuilt, want none: its one document was retired while the rebuild waited on its owner lock",
			report.Documents)
	}
}

// A rebuild run after a document was retired leaves every row of it as it stood, and a block of
// the document's version 1 still reads its text at that version.
//
// The document's blocks, block references and block texts are the ones the request that wrote it
// indexed, and its refs rows hold an edge its text does not, which a rebuild of its text deletes.
// The document is retired before the run. Each of its document_blocks, block_refs,
// document_block_texts and refs rows is read with the transaction that last wrote it, before the
// run and after, so a write that left a row's values as they were still shows.
func TestARebuildAfterARetirementLeavesTheRetiredDocumentsRowsAsTheyStood(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	database, service := blockIndexService(t)
	document := documentCitingWhatItsTextDoesNot(t, database, service, "retired-references")
	const block = "inner"
	readBlock := func() refs.BlockVersion {
		t.Helper()
		read, err := refs.BlockTextAt(ctx, database.Pool, document, block, 1)
		if err != nil {
			t.Fatal(err)
		}
		return read
	}
	written := readBlock()
	if !written.Exists || !written.Indexed || written.Text == nil {
		t.Fatalf("block %s of version 1 reads %+v, want version 1 indexed and holding the block's text: this test would prove nothing", block, written)
	}
	retireCommitted(t, database, document)
	before := retiredDocumentFingerprints(t, database, document)
	for index, rows := range retiredDocumentRows {
		if rowsOfFingerprint(before[index]) == "0" {
			t.Fatalf("the retired document holds no row of %s, so the rebuild has none of it to leave and this test proves nothing", rows.table)
		}
	}

	report, err := refs.RebuildAll(ctx, database.Pool, testOrigins)
	if err != nil {
		t.Fatalf("rebuild every reference: %v", err)
	}

	requireRetiredDocumentRowsStood(t, database, document, "the rebuild", before)
	if report.Documents != 0 {
		t.Errorf("the rebuild counted %d documents rebuilt, want none: the database's one document is retired", report.Documents)
	}
	if read := readBlock(); !read.Exists || !read.Indexed || read.Text == nil || *read.Text != *written.Text {
		t.Errorf("after the rebuild block %s of version 1 reads %+v, want it to read %q, its text at version 1", block, read, *written.Text)
	}
}

// A retired document's settlement opens no ask for a new ask block in the typing its room stored,
// and so writes no block_refs row of that block: it takes the branch a closed issue's settlement
// takes (reconcileAskBlocks), and records the block's author as that branch does.
//
// Two documents of CORE-1 each gain, from alice's browser, an ask block whose shaped pointer names
// a requirement block of the same document, and the typing is stored before any settlement reads
// it. Each block has an id and a question of its own, so neither is a copy of the other's ask
// (copiedAskSources), which would open none. One of the documents is then retired, as
// TestTheSaveOfARetiredDocumentsTypingKeepsItAndWritesNoVersion retires a document whose room
// holds typing, and each is settled. The live twin's settlement opens its block's ask and writes
// the block's shaped row, which says the block is one a settlement opens an ask for and an opened
// ask writes a block_refs row of; the retired document's opens none, and its block_refs rows are
// read with the transaction that last wrote each, before its settlement and after. With the
// retirement taken out of the branch's condition, the retired document's settlement opens the ask
// and writes the block's shaped row.
func TestARetiredDocumentsSettlementOpensNoAskForANewAskBlock(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	database, service := blockIndexService(t)
	alice := model.Actor{Kind: "user", ID: "alice"}
	// typeAskBlock writes document slug and types its ask block, q-<slug>, which it answers with
	// the document.
	typeAskBlock := func(slug string) (string, string) {
		t.Helper()
		document := writeDocumentThroughTheRequestPath(t, service, database, slug, "# Ties\n\n:::requirement{#r1}\nThe store holds the corpus.\n:::\n")
		settleCurrentGeneration(t, service, document)
		block := "q-" + slug
		shaped := refs.BlockRef(refs.ArtifactRef(&coreIssue, "CORE", nil, slug, "doc", false), "r1")
		connection := service.nextConnection.Add(1)
		service.addConnection(document, connection, alice)
		editLiveTree(t, service, document, appendBlocks(t, ":::ask{#"+block+` urgency="med" multiple="false" shaped="`+shaped+`"}`+
			"\nWhich store holds the corpus of "+slug+"?\n:::\n"))
		service.removeConnection(document, connection)
		waitForLandedAppends(t, service, document)
		return document, block
	}
	shapedRows := func(document, block string) int {
		t.Helper()
		var rows int
		if err := database.Pool.QueryRow(ctx, `select count(*) from block_refs where artifact_id = $1 and block_id = $2 and kind = $3`,
			document, block, refs.TupleShaped).Scan(&rows); err != nil {
			t.Fatalf("count the shaped rows of block %s of %s: %v", block, document, err)
		}
		return rows
	}
	live, liveBlock := typeAskBlock("asked-live")
	retired, retiredBlock := typeAskBlock("asked-retired")
	retireCommitted(t, database, retired)
	before := documentRowsFingerprint(t, database, documentBlockRefRows, retired)

	settleCurrentGeneration(t, service, live)
	settleCurrentGeneration(t, service, retired)

	if rows := askRowCount(t, service, live, liveBlock); rows != 1 || shapedRows(live, liveBlock) == 0 {
		t.Fatalf("the live twin's settlement left %d ask rows and %d shaped rows of block %s, want its ask opened and its shaped row written: this test would prove nothing",
			rows, shapedRows(live, liveBlock), liveBlock)
	}
	if rows := askRowCount(t, service, retired, retiredBlock); rows != 0 {
		t.Errorf("the retired document's settlement left %d ask rows of block %s, want none", rows, retiredBlock)
	}
	if after := documentRowsFingerprint(t, database, documentBlockRefRows, retired); after != before {
		t.Errorf("the retired document's settlement wrote its block_refs rows: they were %s rows and it left %s, or rewrote one, %d of them shaped rows of block %s, want every row as it stood",
			rowsOfFingerprint(before), rowsOfFingerprint(after), shapedRows(retired, retiredBlock), retiredBlock)
	}
	recorded, err := readRecordedAskAuthors(ctx, database.Pool, retired)
	if err != nil {
		t.Fatalf("read the retired document's recorded ask block authors: %v", err)
	}
	if author, ok := recorded[retiredBlock]; !ok || !author.SameAs(alice) {
		t.Errorf("block %s of the retired document has the recorded author %+v (recorded %t), want alice, as a closed issue's settlement records it",
			retiredBlock, author, ok)
	}
}

// documentCitingWhatItsTextDoesNot is a document of issue CORE-1, slug, written through the request
// path (writeDocumentThroughTheRequestPath) from its nested text (nestedSpec), which cites CORE-2:
// the request indexes its references, its blocks, its block references and its block texts. Its
// refs rows then gain an edge to CORE-1, which its text does not cite, as an index of an older
// text would have left one, so a rebuild of the text deletes it.
func documentCitingWhatItsTextDoesNot(t *testing.T, database *store.Store, service *Service, slug string) string {
	t.Helper()
	document := writeDocumentThroughTheRequestPath(t, service, database, slug, nestedSpec(slug))
	settle(t, database, document)
	if _, err := database.Pool.Exec(context.Background(), `
		insert into refs (from_kind, from_id, to_kind, to_id) values ('artifact', $1, 'issue', 'CORE-1')
	`, document); err != nil {
		t.Fatalf("write an edge the text of %s does not hold: %v", slug, err)
	}
	if held := documentRefs(t, database, document); held != "issue:CORE-1, issue:CORE-2" {
		t.Fatalf("the refs of %s are [%s], want the edge to CORE-2 its text cites and the one to CORE-1 it does not", slug, held)
	}
	return document
}
