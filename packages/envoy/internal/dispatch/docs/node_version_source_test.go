package docs

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
)

// Fixture documents A1 to A10 and their stored bytes. Their UUIDs and literals are fixed, so the
// identities the tests below expect are literal values, never ones this package computes.
const (
	historyA1 = "80720000-0000-4000-8000-000000000001"
	historyA2 = "80720000-0000-4000-8000-000000000002"
	historyA9 = "80720000-0000-4000-8000-000000000009"
	// historyA10 is the document whose first version stores no bytes at all.
	historyA10 = "80720000-0000-4000-8000-000000000010"

	historyA1Markdown  = ":::requirement{#r-one}\nCafé 🧪 echo echo.\n:::\n\n:::requirement\nSame words.\n:::\n\n:::requirement\nSame words.\n:::\n"
	historyA2Markdown  = ":::plan_task{#t1 steps=\"implementer reviewer\" owner=\"ops\" merges=\"true\"}\nCafé 🧪 ship.\n:::\n\n:::plan_task{#t2 parent=\"dispatch://HIST-2/artifact/plan-md#b-t1\" needs=\"dispatch://HIST-2/artifact/plan-md#b-t1\"}\nCheck.\n:::\n"
	historyA9Markdown  = ":::plan_task{#t9}\nConverted task.\n:::\n"
	historyCollisions  = ":::requirement{#history-v1-p2}\nReserved.\n:::\n\n:::requirement{#history-v1-p2-c1}\nReserved twice.\n:::\n\n:::requirement\nUnnamed.\n:::\n"
	historyRepeatedIDs = ":::requirement{#history-v1-p2}\nOne.\n:::\n\n:::requirement{#history-v1-p2}\nTwo.\n:::\n\n:::requirement\nThree.\n:::\n"
)

// historyA1ID and historyA2ID are documents A1 and A2 as a LegacyVersion names them.
var historyA1ID, historyA2ID = uuid.MustParse(historyA1), uuid.MustParse(historyA2)

// legacyIdentity is what a test expects of one block of a source view: its path, its type, its
// node id, its block id, and whether its saved id names more than one block.
type legacyIdentity struct {
	path, typ, id, blockID string
	repeated               bool
}

// legacyIdentities is each block of view as a legacyIdentity, in the view's order. It also fails
// t for a block whose id is neither a store address, which holds `#`, nor a projection-only
// identity, which opens with the rule's name and holds none.
func legacyIdentities(t *testing.T, view LegacySourceView) []legacyIdentity {
	t.Helper()
	identities := make([]legacyIdentity, len(view.Blocks))
	for index, block := range view.Blocks {
		projected := strings.HasPrefix(block.ID, "history:v1:")
		if projected == strings.Contains(block.ID, "#") {
			t.Errorf("block %s has the id %q, which is neither a store address nor a projection-only identity", block.Path, block.ID)
		}
		identities[index] = legacyIdentity{path: block.Path, typ: block.Type, id: block.ID, blockID: block.BlockID, repeated: block.Repeated}
	}
	return identities
}

func buildLegacySource(t *testing.T, version LegacyVersion) LegacySourceView {
	t.Helper()
	view, err := BuildLegacySourceView(version)
	if err != nil {
		t.Fatalf("build the source view of version %d of %s: %v", version.Number, version.ArtifactID, err)
	}
	return view
}

// A block whose version names no id for it takes a version-scoped identity: its node id is the
// rule, the document, the version and the block's path in the version's whole parse, and its block
// id the path's candidate, or the candidate with the first counter that no saved id and no earlier
// candidate holds. The identities are the same on every read of one version, and differ for two
// blocks of the same words. The same bytes stored as the next version keep every block id and the
// saved id's store address, and change the projection-only node ids alone; in another document
// every node id differs. No candidate takes an id the version saves, which keeps its store address.
// A saved id that names two blocks keeps its raw block id on both and gives neither the store
// address; an id recovered from the version's own records counts as saved before any candidate is
// chosen.
func TestHistoricalMissingIDsAreVersionScopedAndCollisionSafe(t *testing.T) {
	t.Parallel()
	const projected = "history:v1:" + historyA1 + ":1:p"
	firstVersion := []legacyIdentity{
		{path: "0", typ: "requirement", id: "HIST-1/spec#r-one", blockID: "r-one"},
		{path: "0.0", typ: "paragraph", id: projected + "0.0", blockID: "history-v1-p0.0"},
		{path: "1", typ: "requirement", id: projected + "1", blockID: "history-v1-p1"},
		{path: "1.0", typ: "paragraph", id: projected + "1.0", blockID: "history-v1-p1.0"},
		{path: "2", typ: "requirement", id: projected + "2", blockID: "history-v1-p2"},
		{path: "2.0", typ: "paragraph", id: projected + "2.0", blockID: "history-v1-p2.0"},
	}
	a1 := LegacyVersion{ArtifactID: historyA1ID, Number: 1, RefKey: "HIST-1/spec", Markdown: historyA1Markdown}

	t.Run("repeat", func(t *testing.T) {
		t.Parallel()
		first := buildLegacySource(t, a1)
		if got := legacyIdentities(t, first); !reflect.DeepEqual(got, firstVersion) {
			t.Fatalf("A1 version 1 = %+v, want %+v", got, firstVersion)
		}
		if again := buildLegacySource(t, a1); !reflect.DeepEqual(again, first) {
			t.Fatalf("a second read of A1 version 1 = %+v, want the first, %+v", again, first)
		}
	})

	t.Run("equal words", func(t *testing.T) {
		t.Parallel()
		view := buildLegacySource(t, a1)
		second, third := view.Blocks[2], view.Blocks[4]
		secondText := view.Markdown[second.Typed.From:second.Typed.To]
		thirdText := view.Markdown[third.Typed.From:third.Typed.To]
		if secondText != thirdText || secondText != ":::requirement\nSame words.\n:::" {
			t.Fatalf("the two unnamed requirements cut %q and %q, want the same words", secondText, thirdText)
		}
		if second.ID == third.ID || second.BlockID == third.BlockID {
			t.Fatalf("two blocks of the same words share an identity: %q %q and %q %q", second.ID, second.BlockID, third.ID, third.BlockID)
		}
	})

	t.Run("next version", func(t *testing.T) {
		t.Parallel()
		next := a1
		next.Number = 2
		want := make([]legacyIdentity, len(firstVersion))
		for index, identity := range firstVersion {
			identity.id = strings.Replace(identity.id, ":1:p", ":2:p", 1)
			want[index] = identity
		}
		if got := legacyIdentities(t, buildLegacySource(t, next)); !reflect.DeepEqual(got, want) {
			t.Fatalf("the same bytes as version 2 = %+v, want %+v", got, want)
		}
	})

	t.Run("another document", func(t *testing.T) {
		t.Parallel()
		other := a1
		other.ArtifactID, other.RefKey = historyA2ID, "HIST-2/plan-md"
		got := legacyIdentities(t, buildLegacySource(t, other))
		for index, identity := range got {
			if identity.id == firstVersion[index].id {
				t.Errorf("block %s of the same bytes in another document has A1's id %q", identity.path, identity.id)
			}
		}
		if got[0].id != "HIST-2/plan-md#r-one" || got[2].id != "history:v1:"+historyA2+":1:p1" {
			t.Errorf("the same bytes in another document = %+v, want its own store address and projections", got)
		}
	})

	t.Run("candidate collision", func(t *testing.T) {
		t.Parallel()
		const document = "80720000-0000-4000-8000-000000000031"
		const projected = "history:v1:" + document + ":1:p"
		view := buildLegacySource(t, LegacyVersion{ArtifactID: uuid.MustParse(document), Number: 1, RefKey: "HIST-11/spec", Markdown: historyCollisions})
		want := []legacyIdentity{
			{path: "0", typ: "requirement", id: "HIST-11/spec#history-v1-p2", blockID: "history-v1-p2"},
			{path: "0.0", typ: "paragraph", id: projected + "0.0", blockID: "history-v1-p0.0"},
			{path: "1", typ: "requirement", id: "HIST-11/spec#history-v1-p2-c1", blockID: "history-v1-p2-c1"},
			{path: "1.0", typ: "paragraph", id: projected + "1.0", blockID: "history-v1-p1.0"},
			{path: "2", typ: "requirement", id: projected + "2", blockID: "history-v1-p2-c2"},
			{path: "2.0", typ: "paragraph", id: projected + "2.0", blockID: "history-v1-p2.0"},
		}
		if got := legacyIdentities(t, view); !reflect.DeepEqual(got, want) {
			t.Fatalf("the collision fixture = %+v, want %+v", got, want)
		}
	})

	t.Run("duplicate saved ids", func(t *testing.T) {
		t.Parallel()
		const document = "80720000-0000-4000-8000-000000000032"
		const projected = "history:v1:" + document + ":1:p"
		view := buildLegacySource(t, LegacyVersion{ArtifactID: uuid.MustParse(document), Number: 1, RefKey: "HIST-12/spec", Markdown: historyRepeatedIDs})
		want := []legacyIdentity{
			{path: "0", typ: "requirement", id: projected + "0", blockID: "history-v1-p2", repeated: true},
			{path: "0.0", typ: "paragraph", id: projected + "0.0", blockID: "history-v1-p0.0"},
			{path: "1", typ: "requirement", id: projected + "1", blockID: "history-v1-p2", repeated: true},
			{path: "1.0", typ: "paragraph", id: projected + "1.0", blockID: "history-v1-p1.0"},
			{path: "2", typ: "requirement", id: projected + "2", blockID: "history-v1-p2-c1"},
			{path: "2.0", typ: "paragraph", id: projected + "2.0", blockID: "history-v1-p2.0"},
		}
		if got := legacyIdentities(t, view); !reflect.DeepEqual(got, want) {
			t.Fatalf("the repeated-id fixture = %+v, want %+v", got, want)
		}
		for _, block := range view.Blocks {
			if block.SavedID != "" && block.SavedID != "history-v1-p2" {
				t.Errorf("block %s keeps the saved id %q, want the raw id the markdown names", block.Path, block.SavedID)
			}
		}
	})

	t.Run("recovered ids", func(t *testing.T) {
		t.Parallel()
		recovered := a1
		// An id the version's own records give its block 2.0, the same text as a later candidate
		// would take: it is reserved before block 1, earlier in the walk, chooses one.
		recovered.Recovered = map[string]string{"2.0": "history-v1-p1"}
		want := make([]legacyIdentity, len(firstVersion))
		copy(want, firstVersion)
		want[2].blockID = "history-v1-p1-c1"
		want[5] = legacyIdentity{path: "2.0", typ: "paragraph", id: "HIST-1/spec#history-v1-p1", blockID: "history-v1-p1"}
		if got := legacyIdentities(t, buildLegacySource(t, recovered)); !reflect.DeepEqual(got, want) {
			t.Fatalf("A1 with a recovered id = %+v, want %+v", got, want)
		}
	})

	t.Run("refused inputs", func(t *testing.T) {
		t.Parallel()
		for name, version := range map[string]LegacyVersion{
			"version 0":                     {ArtifactID: historyA1ID, Number: 0, RefKey: "HIST-1/spec", Markdown: historyA1Markdown},
			"no ref key":                    {ArtifactID: historyA1ID, Number: 1, Markdown: historyA1Markdown},
			"a recovered id for a saved id": {ArtifactID: historyA1ID, Number: 1, RefKey: "HIST-1/spec", Markdown: historyA1Markdown, Recovered: map[string]string{"0": "r-two"}},
			"a recovered id for no block":   {ArtifactID: historyA1ID, Number: 1, RefKey: "HIST-1/spec", Markdown: historyA1Markdown, Recovered: map[string]string{"9": "r-two"}},
			"an empty recovered id":         {ArtifactID: historyA1ID, Number: 1, RefKey: "HIST-1/spec", Markdown: historyA1Markdown, Recovered: map[string]string{"1": ""}},
		} {
			if view, err := BuildLegacySourceView(version); err == nil {
				t.Errorf("%s: built %+v, want a refusal", name, view)
			}
		}
		_, err := BuildLegacySourceView(LegacyVersion{ArtifactID: historyA1ID, Number: 1, RefKey: "HIST-1/spec", Markdown: ":::unknown{#b1}\nBody.\n:::\n"})
		if !errors.Is(err, ErrDocNewerContent) {
			t.Errorf("a version holding a block this build does not know = %v, want ErrDocNewerContent", err)
		}
	})
}

// historyAuditedTables is each table a read of a version's source could write if it imported,
// indexed or minted anything: the document and its versions, the events, the graph store, the
// block index and its references, the text trees and the document's update log.
var historyAuditedTables = []string{
	"artifacts", "artifact_versions", "events", "graph_nodes", "graph_tuples", "document_blocks",
	"document_block_texts", "document_indexed_versions", "block_refs", "text_trees", "doc_updates",
}

// historyTableDigests is the md5 of each audited table's rows, read in one order.
func historyTableDigests(t *testing.T, q Queryer) map[string]string {
	t.Helper()
	digests := make(map[string]string, len(historyAuditedTables))
	for _, table := range historyAuditedTables {
		var digest string
		if err := q.QueryRow(context.Background(), `select coalesce(md5(string_agg(t::text, E'\n' order by t::text)), '') from public.`+table+` t`).Scan(&digest); err != nil {
			t.Fatalf("digest table %s: %v", table, err)
		}
		digests[table] = digest
	}
	return digests
}

// historyRowWrites is how many rows the backend running tx counts as inserted, updated or deleted
// and has not yet reported to the statistics system (pg_stat_xact_user_tables). It is no count of
// tx's own writes: a backend keeps its table statistics pending until it reports them, which it
// does only between transactions and at most about once a second, so a pooled connection's count
// also holds what earlier transactions on the same backend wrote, such as a test's seed. Nothing
// reports inside an open transaction, so a test reads the count before and after what it audits,
// in one transaction, and the difference is that transaction's own writes.
func historyRowWrites(t *testing.T, tx pgx.Tx) int64 {
	t.Helper()
	var written int64
	if err := tx.QueryRow(context.Background(), `select coalesce(sum(n_tup_ins + n_tup_upd + n_tup_del), 0)::bigint from pg_stat_xact_user_tables`).Scan(&written); err != nil {
		t.Fatalf("read the transaction's row counts: %v", err)
	}
	return written
}

// historyTookTransactionID reports whether tx has taken a transaction id, which PostgreSQL gives a
// transaction at its first write and never at a read.
func historyTookTransactionID(t *testing.T, tx pgx.Tx) bool {
	t.Helper()
	var assigned bool
	if err := tx.QueryRow(context.Background(), `select txid_current_if_assigned() is not null`).Scan(&assigned); err != nil {
		t.Fatalf("read the transaction's id: %v", err)
	}
	return assigned
}

// Reading the source of stored versions writes nothing: the transaction holding every read is
// given no transaction id, the rows its backend counts as written do not grow across the reads
// (historyRowWrites), and every audited table, read through that transaction before it ends, holds
// the same rows as before the reads. A control transaction that changes one row's value is seen by
// all three measures, so none passes for want of seeing. Each read answers what the stored row
// holds, by its type: the exact bytes of a version storing markdown, CR LF and the empty document
// included, at the ranges and with the identities the pure builder gives the same bytes; a byte
// version and a row storing nothing at all are each their own refusal, never an empty document; a
// version the document does not have is pgx.ErrNoRows. A document named by its UUID in upper case
// reads as in lower case, and a name that is no UUID is refused before any statement, which would
// fail the transaction the reads after it run in. The same bytes stored as version 2 take version
// 2's projection-only node ids, and a read after later writes to the document answers what the
// first read did.
func TestHistoricalSourceListingWritesNothing(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	ctx := context.Background()
	crlfA2 := strings.ReplaceAll(historyA2Markdown, "\n", "\r\n")
	for _, statement := range []struct {
		sql  string
		args []any
	}{
		{sql: `insert into projects (key, name, default_assignee) values ('HIST', 'History', 'alice')`},
		{sql: `insert into issues (key, project_key, number, title, created_by, rank) values
			('HIST-1', 'HIST', 1, 'History one', '{"kind":"user","id":"alice"}', 'U'),
			('HIST-2', 'HIST', 2, 'History two', '{"kind":"user","id":"alice"}', 'V'),
			('HIST-9', 'HIST', 9, 'History nine', '{"kind":"user","id":"alice"}', 'W'),
			('HIST-10', 'HIST', 10, 'History ten', '{"kind":"user","id":"alice"}', 'X')`},
		{sql: `insert into artifacts (id, issue_key, project_key, slug, name, kind, is_primary, created_by) values
			($1, 'HIST-1', 'HIST', 'spec', 'spec.md', 'doc', true, '{"kind":"user","id":"alice"}'),
			($2, 'HIST-2', 'HIST', 'plan-md', 'plan.md', 'doc', false, '{"kind":"user","id":"alice"}'),
			($3, 'HIST-9', 'HIST', 'plan-md', 'plan.md', 'doc', false, '{"kind":"user","id":"alice"}'),
			($4, 'HIST-10', 'HIST', 'spec', 'spec.md', 'doc', true, '{"kind":"user","id":"alice"}')`,
			args: []any{historyA1, historyA2, historyA9, historyA10}},
		{sql: `insert into artifact_versions (artifact_id, number, markdown, authors) values
			($1, 1, $2, '[{"kind":"user","id":"uploader"}]'), ($1, 2, $2, '[]'), ($3, 1, $4, '[]'), ($5, 2, $6, '[]'), ($7, 2, '', '[]')`,
			args: []any{historyA1, historyA1Markdown, historyA2, crlfA2, historyA9, historyA9Markdown, historyA10}},
		// A9 was a file: its first version stores the file's bytes in the row.
		{sql: `insert into artifact_versions (artifact_id, number, content, mime, size, sha256, authors)
			values ($1, 1, $2::bytea, 'text/plain', octet_length($2::bytea), encode(sha256($2::bytea), 'hex'), '[]')`,
			args: []any{historyA9, []byte("plain file bytes\n")}},
		// A10's first version stores no markdown, no bytes and no hash.
		{sql: `insert into artifact_versions (artifact_id, number, authors) values ($1, 1, '[]')`, args: []any{historyA10}},
	} {
		if _, err := database.Pool.Exec(ctx, statement.sql, statement.args...); err != nil {
			t.Fatalf("seed the historical versions: %v\n%s", err, statement.sql)
		}
	}
	before := historyTableDigests(t, database.Pool)

	tx, err := database.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin the reads: %v", err)
	}
	defer tx.Rollback(ctx)
	writtenBefore := historyRowWrites(t, tx)
	read := func(artifactID string, number int) (LegacySourceView, error) {
		return ReadLegacySourceView(ctx, tx, artifactID, number)
	}

	first, err := read(historyA1, 1)
	if err != nil {
		t.Fatalf("read A1 version 1: %v", err)
	}
	if built := buildLegacySource(t, LegacyVersion{ArtifactID: historyA1ID, Number: 1, RefKey: "HIST-1/spec", Markdown: historyA1Markdown}); !reflect.DeepEqual(first, built) {
		t.Fatalf("A1 version 1 read from the store = %+v, want what the builder gives its bytes, %+v", first, built)
	}
	if again, err := read(historyA1, 1); err != nil || !reflect.DeepEqual(again, first) {
		t.Fatalf("a second read of A1 version 1 = %+v (%v), want the first, %+v", again, err, first)
	}
	if upper, err := read(strings.ToUpper(historyA1), 1); err != nil || !reflect.DeepEqual(upper, first) {
		t.Fatalf("A1 version 1 named by its upper-case UUID = %+v (%v), want the lower-case UUID's view, %+v", upper, err, first)
	}
	if view, err := read("HIST-1/spec", 1); err == nil {
		t.Fatalf("a version named by no UUID read as %+v, want a refusal", view)
	}
	second, err := read(historyA1, 2)
	if err != nil {
		t.Fatalf("read A1 version 2: %v", err)
	}
	if second.Markdown != first.Markdown || second.Blocks[0].ID != "HIST-1/spec#r-one" ||
		second.Blocks[2].ID != "history:v1:"+historyA1+":2:p1" || second.Blocks[2].BlockID != first.Blocks[2].BlockID {
		t.Fatalf("A1 version 2, the same bytes, = %+v, want version 2's projections beside version 1's %+v", second, first)
	}

	crlf, err := read(historyA2, 1)
	if err != nil {
		t.Fatalf("read A2 version 1 stored with CR LF: %v", err)
	}
	if crlf.Markdown != crlfA2 {
		t.Fatalf("A2 version 1 reads as %q, want the bytes stored, %q", crlf.Markdown, crlfA2)
	}
	for index, want := range []struct{ path, id, text string }{
		{path: "0", id: "HIST-2/plan-md#t1", text: ":::plan_task{#t1 steps=\"implementer reviewer\" owner=\"ops\" merges=\"true\"}\r\nCafé 🧪 ship.\r\n:::"},
		{path: "1", id: "HIST-2/plan-md#t2", text: ":::plan_task{#t2 parent=\"dispatch://HIST-2/artifact/plan-md#b-t1\" needs=\"dispatch://HIST-2/artifact/plan-md#b-t1\"}\r\nCheck.\r\n:::"},
	} {
		block := crlf.Blocks[2*index]
		if block.Path != want.path || block.ID != want.id || block.Typed == nil {
			t.Fatalf("A2 block %d is %+v, want the task %s at %s", 2*index, block, want.id, want.path)
		}
		if from := strings.Index(crlfA2, want.text); block.Typed.From != from || block.Typed.To != from+len(want.text) {
			t.Errorf("A2's task %s spans [%d,%d), want [%d,%d)", want.id, block.Typed.From, block.Typed.To, from, from+len(want.text))
		}
	}

	var withoutMarkdown *VersionWithoutMarkdownError
	if _, err := read(historyA9, 1); !errors.As(err, &withoutMarkdown) || !withoutMarkdown.File || withoutMarkdown.Number != 1 || withoutMarkdown.ArtifactID != historyA9 {
		t.Errorf("A9 version 1, a file's bytes, = %v, want a VersionWithoutMarkdownError naming a file", err)
	}
	converted, err := read(historyA9, 2)
	if err != nil {
		t.Fatalf("read A9 version 2: %v", err)
	}
	if task := converted.Blocks[0]; task.ID != "HIST-9/plan-md#t9" || task.Typed == nil || task.Typed.From != 0 || task.Typed.To != 37 {
		t.Errorf("A9 version 2's task = %+v, want HIST-9/plan-md#t9 at [0,37)", task)
	}
	withoutMarkdown = nil
	if _, err := read(historyA10, 1); !errors.As(err, &withoutMarkdown) || withoutMarkdown.File {
		t.Errorf("A10 version 1, which stores nothing, = %v, want a VersionWithoutMarkdownError naming no file", err)
	}
	empty, err := read(historyA10, 2)
	if err != nil {
		t.Fatalf("read A10 version 2, an empty document: %v", err)
	}
	if want := []legacyIdentity{{path: "0", typ: "paragraph", id: "history:v1:" + historyA10 + ":2:p0", blockID: "history-v1-p0"}}; empty.Markdown != "" || !reflect.DeepEqual(legacyIdentities(t, empty), want) {
		t.Errorf("A10 version 2 = %+v, want the empty document's one empty paragraph, %+v", empty, want)
	}
	if _, err := read(historyA10, 3); !errors.Is(err, pgx.ErrNoRows) {
		t.Errorf("a version A10 does not have = %v, want pgx.ErrNoRows", err)
	}

	assigned := historyTookTransactionID(t, tx)
	written := historyRowWrites(t, tx) - writtenBefore
	if assigned || written != 0 {
		t.Fatalf("the reads took a transaction id: %t, and wrote %d rows; want none", assigned, written)
	}
	// The tables are read through the reads' own transaction, before it ends, so a write it made
	// is still there to be seen.
	if after := historyTableDigests(t, tx); !reflect.DeepEqual(after, before) {
		t.Fatalf("the audited tables changed across the reads:\nbefore %v\nafter  %v", before, after)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatalf("end the reads: %v", err)
	}

	// The control: a transaction that changes one row's value takes a transaction id, the rows its
	// backend counts grow across the write, and the tables read through it, before it ends, differ
	// from the tables before - so none of the three measures passes for want of seeing a write.
	control, err := database.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin the control: %v", err)
	}
	defer control.Rollback(ctx)
	controlBefore := historyRowWrites(t, control)
	if _, err := control.Exec(ctx, `update artifacts set name = 'control.md' where id = $1`, historyA1); err != nil {
		t.Fatalf("write the control's row: %v", err)
	}
	controlAssigned := historyTookTransactionID(t, control)
	if controlWritten := historyRowWrites(t, control) - controlBefore; !controlAssigned || controlWritten < 1 {
		t.Fatalf("the control's write took a transaction id: %t, and its backend counts %d rows written across it; want an id and at least the one row", controlAssigned, controlWritten)
	}
	if seen := historyTableDigests(t, control); seen["artifacts"] == before["artifacts"] {
		t.Fatalf("the control's tables, read through it, = %v, want the artifacts table to differ from before the write, %v", seen, before)
	}
	if err := control.Rollback(ctx); err != nil {
		t.Fatalf("end the control: %v", err)
	}

	// Later writes to the document change nothing a read of version 1 answers.
	if _, err := database.Pool.Exec(ctx, `insert into artifact_versions (artifact_id, number, markdown, authors) values ($1, 3, $2, '[]')`,
		historyA1, ":::requirement{#r-one}\nNew words.\n:::\n\n:::requirement{#history-v1-p1}\nNamed now.\n:::\n"); err != nil {
		t.Fatalf("write A1 version 3: %v", err)
	}
	if _, err := database.Pool.Exec(ctx, `update artifacts set name = 'renamed.md' where id = $1`, historyA1); err != nil {
		t.Fatalf("rename A1: %v", err)
	}
	if later, err := ReadLegacySourceView(ctx, database.Pool, historyA1, 1); err != nil || !reflect.DeepEqual(later, first) {
		t.Fatalf("A1 version 1 read after later writes = %+v (%v), want the first read, %+v", later, err, first)
	}
}
