package refs

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/explaintest"
	"github.com/sjawhar/envoy/internal/testwait"
)

// The tests of this file hold the writers that owe a mention's excerpt (MarkStaleExcerpts,
// ClearExcerpts) to what main's statements (excerpt_oracle_test.go) owe: the marking owes a
// document's stale rows only where its freshness is behind too, and owes them as main's single
// update does, without reading refs whole; a version too large to cut owes its rows without writing
// a row owed already, and still wakes the reconciliation; and that owe waits for a reconciliation
// of the previous build writing one of its rows, as main's does.

// markedDocument is a document of the marking's fixture, written straight into the tables under a
// fixed id, so that two databases hold it under one id and in one id order: the issue it belongs
// to ("" for a project document), whether its artifact is gone with its versions and its mention
// rows are left behind, as a removal by the previous build leaves them, and its state.
type markedDocument struct {
	id, issue string
	gone      bool
	state     excerptState
}

// owner is the document's owner, as docs' lockArtifactOwner takes it: its issue where it has one.
func (d markedDocument) owner() store.Owner {
	if d.issue != "" {
		return store.IssueOwner(d.issue)
	}
	return store.ArtifactOwner(d.id)
}

// markedID is the fixed id of the fixture's n-th document; ids order as n does.
func markedID(n int) string {
	return fmt.Sprintf("00000000-0000-4000-8000-%012x", n)
}

// cutRow is the mention row of target a fixture writes stamped at version: its block b-target and
// the text "the cut of target".
func cutRow(version int, target string) excerptRow {
	return excerptRow{target, stampedExcerpt{version: version, block: "b-" + target, text: "the cut of " + target}}
}

// createMarkingProject commits project CORE and its issue CORE-50, which the fixture's issue
// documents belong to.
func createMarkingProject(t *testing.T, database *store.Store) {
	t.Helper()
	ctx := context.Background()
	writeInTx(t, ctx, database.Pool, func(tx pgx.Tx) {
		createReferenceProject(t, tx, "CORE")
		if _, err := tx.Exec(ctx, `
			insert into issues (key, project_key, number, title, created_by, rank)
			values ('CORE-50', 'CORE', 50, 'The issue of the documents', '{"kind":"user","id":"alice"}', 'U')
		`); err != nil {
			t.Fatalf("create issue CORE-50: %v", err)
		}
	})
}

// writeMarkedDocuments commits documents into database, in one transaction.
func writeMarkedDocuments(t *testing.T, database *store.Store, documents ...markedDocument) {
	t.Helper()
	ctx := context.Background()
	writeInTx(t, ctx, database.Pool, func(tx pgx.Tx) {
		for _, document := range documents {
			if !document.gone {
				if _, err := tx.Exec(ctx, `
					insert into artifacts (id, issue_key, project_key, slug, name, kind, created_by)
					values ($1::uuid, nullif($2, ''), 'CORE', $3, $3, 'doc', '{"kind":"user","id":"alice"}')
				`, document.id, document.issue, "marked-"+document.id[len(document.id)-4:]); err != nil {
					t.Fatalf("create the document %s: %v", document.id, err)
				}
			}
			writeExcerptState(t, tx, document.id, document.state)
		}
	})
}

// owedMentions is every mention row of refs owed an excerpt, as "document -> target", sorted.
func owedMentions(t *testing.T, q Queryer) []string {
	t.Helper()
	rows, err := q.Query(context.Background(), `
		select from_id || ' -> ' || to_kind || '/' || to_id from refs
		where from_kind = 'artifact' and excerpt_version is null order by 1`)
	if err != nil {
		t.Fatalf("read the owed mentions: %v", err)
	}
	owed, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatalf("read the owed mentions: %v", err)
	}
	return owed
}

// freshnessRows is every row of reference_excerpt_freshness, by document, as its version and its
// xmin, which every write of the row moves.
func freshnessRows(t *testing.T, q Queryer) map[string]string {
	t.Helper()
	rows, err := q.Query(context.Background(), `
		select artifact_id::text, version || ' (xmin ' || xmin::text || ')' from reference_excerpt_freshness`)
	if err != nil {
		t.Fatalf("read the excerpt freshness: %v", err)
	}
	defer rows.Close()
	read := make(map[string]string)
	for rows.Next() {
		var document, row string
		if err := rows.Scan(&document, &row); err != nil {
			t.Fatalf("scan the excerpt freshness: %v", err)
		}
		read[document] = row
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read the excerpt freshness: %v", err)
	}
	return read
}

// storedExcerptsOf is what StoredExcerpts, or main's where mains is set, serves of target for a
// reader who sees all.
func storedExcerptsOf(t *testing.T, q Queryer, mains bool, target string) map[string]model.GraphExcerpt {
	t.Helper()
	read := StoredExcerpts
	if mains {
		read = mainStoredExcerpts
	}
	stored, err := read(context.Background(), q, model.Actor{}, "issue", target)
	if err != nil {
		t.Fatalf("read the stored excerpts of %s: %v", target, err)
	}
	return stored
}

// requireRefsReadThroughItsKey fails the test for each read of plan that no index condition keys,
// a sequential scan among them, and for each read of refs through another index than refs_pkey or
// through refs_pkey keyed by less than (from_kind, from_id): the marking's statements read refs
// only through its key, one document's mentions at a time, never every mention. A plan that reads
// refs through no index proves nothing, and fails too.
func requireRefsReadThroughItsKey(t *testing.T, subject string, plan json.RawMessage) {
	t.Helper()
	for _, unkeyed := range explaintest.ScansWithoutIndexCond(t, plan) {
		t.Errorf("%s reads %s, which no index condition keys:\n%s", subject, unkeyed, explaintest.Outline(t, plan))
	}
	read := false
	for _, scan := range explaintest.IndexScans(t, plan) {
		if _, refsIndex := refsIndexes[scan.Index]; !refsIndex && scan.Relation != "refs" {
			continue
		}
		read = true
		if scan.Index != "refs_pkey" || !strings.Contains(scan.Cond, "from_id") {
			t.Errorf("%s reads refs by %s (index condition %q), not through refs_pkey's key on from_kind and from_id:\n%s", subject, scan, scan.Cond, explaintest.Outline(t, plan))
		}
	}
	if !read {
		t.Errorf("%s reads refs through no index, so the check proves nothing:\n%s", subject, explaintest.Outline(t, plan))
	}
}

// MarkStaleExcerpts owes what main's single update owes, batch by batch. The fixture is written
// to two databases under the same ids: documents with no freshness row, as main's writers leave
// them - one behind its latest version, one partly behind, one with an owed row among current ones,
// one past the first batch, and one whose artifact is gone - a document main wrote at its latest
// version over an older freshness row, which owes nothing, and a document whose version was written
// with no record, which owes its rows. One call at batch size 2 returns the count main's statement
// returns on the twin, and leaves owed exactly the rows main's leaves owed there; each document that
// holds a mention and no owed row after it then has its freshness at its latest version, and each
// that holds an owed row keeps the freshness it had, so that rule 3 stays on for the recorder of
// its latest version. Three stale documents cite one target, two of them in the first batch and
// one past it: after each batch commits, each document's answer for that target is main's before
// its update (served) or after it (owed), the documents of the batches committed so far owed and
// the others served, and after the call the answer is main's after its update. Inside each batch,
// pg_locks holds the owner locks of that batch's documents and no other.
//
// A document this build recorded, whose freshness is current and whose unchanged rows keep older
// stamps, is not owed; main's statement run over it owes those rows, which is what a rollback
// costs. A second call, which lists again each document the first left holding an owed row, returns
// 0 and writes no row. Where version writes commit between two batches - A has one stale mention
// and B two; at batch size 1, after A's batch commits, rendered versions of A and then of B commit
// - the call returns 1 and nothing of either is owed after it, which is main's answer for another
// order of the same commits: B's version commits before main's update reaches B's rows, and A's
// version waits on the update's row lock (count 1, nothing owed after A's version).
//
// Its two statements read refs only through refs_pkey, never through a sequential scan or a
// whole index, under the generic plan a prepared statement settles on and under bound values; a
// fixture this small is read fastest whole, so sequential scans are off and what is left is the
// read each statement is written for.
func TestTheMarkingOwesWhatMainOwesAndReadsNoRefsScan(t *testing.T) {
	t.Parallel()
	ours, twin := storetest.Open(t), storetest.Open(t)
	ctx := context.Background()
	owedRow := func(target string) excerptRow {
		return excerptRow{target, stampedExcerpt{block: "b-" + target, text: "the payload an owe kept"}}
	}
	const cited = "CORE-9"
	var (
		citingOne   = markedDocument{id: markedID(1), state: excerptState{latest: 2, rows: []excerptRow{cutRow(1, cited)}}}
		citingTwo   = markedDocument{id: markedID(2), issue: "CORE-50", state: excerptState{latest: 2, rows: []excerptRow{cutRow(1, cited)}}}
		behind      = markedDocument{id: markedID(3), state: excerptState{latest: 2, rows: []excerptRow{cutRow(1, "CORE-1"), cutRow(1, "CORE-2")}}}
		partly      = markedDocument{id: markedID(4), issue: "CORE-50", state: excerptState{latest: 3, rows: []excerptRow{cutRow(3, "CORE-1"), cutRow(2, "CORE-2")}}}
		owedAmong   = markedDocument{id: markedID(5), state: excerptState{latest: 2, rows: []excerptRow{cutRow(2, "CORE-1"), owedRow("CORE-2"), cutRow(2, "CORE-3")}}}
		mainWrote   = markedDocument{id: markedID(6), state: excerptState{latest: 3, freshness: 2, rows: []excerptRow{cutRow(3, "CORE-1"), cutRow(3, "CORE-2")}}}
		unrecorded  = markedDocument{id: markedID(7), state: excerptState{latest: 2, freshness: 1, rows: []excerptRow{cutRow(1, "CORE-1"), cutRow(1, "CORE-2")}}}
		citingThree = markedDocument{id: markedID(8), state: excerptState{latest: 2, rows: []excerptRow{cutRow(1, cited)}}}
		pastFirst   = markedDocument{id: markedID(9), state: excerptState{latest: 2, rows: []excerptRow{cutRow(1, "CORE-1")}}}
		gone        = markedDocument{id: markedID(10), gone: true, state: excerptState{rows: []excerptRow{cutRow(1, "CORE-1")}}}
	)
	documents := []markedDocument{citingOne, citingTwo, behind, partly, owedAmong, mainWrote, unrecorded, citingThree, pastFirst, gone}
	citing := []string{citingOne.id, citingTwo.id, citingThree.id}
	for _, database := range []*store.Store{ours, twin} {
		createMarkingProject(t, database)
		writeMarkedDocuments(t, database, documents...)
	}

	// The plans, read before the marking, while the documents are stale.
	tx, err := ours.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin the plans' transaction: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	const seqScansOff = "set local enable_seqscan = off"
	requireRefsReadThroughItsKey(t, "the walk of stale documents, its generic plan", explaintest.GenericPlan(t, ctx, tx,
		"stale_excerpt_documents", staleExcerptDocumentsQuery, []string{"uuid", "bigint"},
		[]string{"'" + staleExcerptsWalkStart + "'", strconv.Itoa(staleExcerptsBatch)}, seqScansOff))
	requireRefsReadThroughItsKey(t, "a document's marking, its generic plan", explaintest.GenericPlan(t, ctx, tx,
		"mark_stale_document", markStaleDocumentStatement, []string{"text"}, []string{"'" + behind.id + "'"}, seqScansOff))
	if err := tx.Rollback(ctx); err != nil {
		t.Fatalf("end the plans' transaction: %v", err)
	}
	requireRefsReadThroughItsKey(t, "the walk of stale documents, under bound values", explaintest.AnalyzedPlanUnder(t, ctx, ours.Pool,
		staleExcerptDocumentsQuery, []string{seqScansOff}, staleExcerptsWalkStart, 2))
	requireRefsReadThroughItsKey(t, "a document's marking, under bound values", explaintest.AnalyzedPlanUnder(t, ctx, ours.Pool,
		markStaleDocumentStatement, []string{seqScansOff}, behind.id))

	// Main's statement on the twin, read before and after it.
	mainsBefore := storedExcerptsOf(t, twin.Pool, true, cited)
	mainsCount, err := mainMarkStaleExcerpts(ctx, twin.Pool)
	if err != nil {
		t.Fatalf("main's marking: %v", err)
	}
	mainsAfter := storedExcerptsOf(t, twin.Pool, true, cited)
	if len(mainsBefore) != len(citing) || len(mainsAfter) != 0 {
		t.Fatalf("main serves %v of %s before its marking and %v after it; want each of the three documents before and none after", mainsBefore, cited, mainsAfter)
	}

	owners := make(map[string]store.Owner, len(documents))
	for _, document := range documents {
		owners[document.id] = document.owner()
	}
	committedSoFar := make(map[string]bool)
	batches, mixed := 0, false
	seams := staleExcerptsSeams{
		batch: 2,
		locked: func(tx pgx.Tx, batch []string) {
			batches++
			keys := make([]string, 0, len(batch))
			for _, document := range batch {
				keys = append(keys, owners[document].LockKey())
			}
			var held, want []int64
			if err := tx.QueryRow(ctx, `
				select coalesce(array_agg(l.objid::bigint order by l.objid::bigint), '{}') from pg_locks l
				where l.pid = pg_backend_pid() and l.granted and l.locktype = 'advisory' and l.objsubid = 2
				  and l.database = (select oid from pg_database where datname = current_database())
				  and l.classid = ($1::bigint & 4294967295)::oid
			`, int64(store.OwnerLockNamespace)).Scan(&held); err != nil {
				t.Fatalf("read the owner locks batch %d holds: %v", batches, err)
			}
			if err := tx.QueryRow(ctx, `
				select coalesce(array_agg(distinct (hashtext(k)::bigint & 4294967295) order by (hashtext(k)::bigint & 4294967295)), '{}')
				from unnest($1::text[]) k
			`, keys).Scan(&want); err != nil {
				t.Fatalf("hash the owner keys of batch %d: %v", batches, err)
			}
			if !slices.Equal(held, want) {
				t.Errorf("batch %d of %v holds the owner locks %v; want those of its documents' owners %v alone, %v", batches, batch, held, keys, want)
			}
		},
		between: func(batch []string) {
			for _, document := range batch {
				committedSoFar[document] = true
			}
			read := storedExcerptsOf(t, ours.Pool, false, cited)
			owed, served := 0, 0
			for _, document := range citing {
				want, wantServed := mainsBefore[document]
				if committedSoFar[document] {
					want, wantServed = mainsAfter[document]
					owed++
				} else {
					served++
				}
				if got, gotServed := read[document]; got != want || gotServed != wantServed {
					t.Errorf("after the batch of %v, %s is answered for %s with %+v (served %t); want main's answer %s its update, %+v (served %t)",
						batch, document, cited, got, gotServed, map[bool]string{true: "after", false: "before"}[committedSoFar[document]], want, wantServed)
				}
			}
			mixed = mixed || (owed > 0 && served > 0)
		},
	}
	count, err := MarkStaleExcerpts(withStaleExcerptsSeams(ctx, seams), ours.Pool)
	if err != nil {
		t.Fatalf("mark stale excerpts: %v", err)
	}
	if count != mainsCount {
		t.Errorf("the marking owed %d mentions; main's statement owed %d on the twin", count, mainsCount)
	}
	if got, want := owedMentions(t, ours.Pool), owedMentions(t, twin.Pool); !slices.Equal(got, want) {
		t.Errorf("after the marking the owed mentions are %v; main's statement leaves %v owed on the twin", got, want)
	}
	// Nine documents are stale at batch size 2: five batches.
	if batches != 5 || !mixed {
		t.Errorf("the marking ran %d batches, and a read between two of them found some of %s's citing documents owed and others served: %t; want 5 batches and such a read", batches, cited, mixed)
	}
	if got := storedExcerptsOf(t, ours.Pool, false, cited); !maps.Equal(got, mainsAfter) {
		t.Errorf("after the marking %s is answered with %v; main's answer after its update is %v", cited, got, mainsAfter)
	}
	// A document with a row owed or stamped below its latest version holds an owed row after the
	// marking, and keeps the freshness it had; a later call lists it again.
	var leftOwed []string
	for _, document := range documents {
		want := document.state.latest
		for _, row := range document.state.rows {
			if row.version < document.state.latest {
				want = document.state.freshness
			}
		}
		if document.gone {
			want = 0
		}
		if want < document.state.latest {
			leftOwed = append(leftOwed, document.id)
		}
		requireFreshness(t, ours.Pool, "the marking", document.id, want)
	}

	// A document this build recorded, whose unchanged row keeps an older stamp, then a second call.
	recorded := markedDocument{id: markedID(11), state: excerptState{latest: 3, freshness: 3, rows: []excerptRow{cutRow(1, "CORE-1"), cutRow(3, "CORE-2")}}}
	for _, database := range []*store.Store{ours, twin} {
		writeMarkedDocuments(t, database, recorded)
	}
	refsBefore, freshBefore := refsRows(t, ours.Pool), freshnessRows(t, ours.Pool)
	if count, err := MarkStaleExcerpts(ctx, ours.Pool); err != nil || count != 0 {
		t.Errorf("a second marking owed %d mentions, %v; want none", count, err)
	}
	requireUntouched(t, "a second marking", refsBefore, refsRows(t, ours.Pool))
	if freshAfter := freshnessRows(t, ours.Pool); !maps.Equal(freshAfter, freshBefore) {
		t.Errorf("a second marking wrote the excerpt freshness: it held %v and holds %v", freshBefore, freshAfter)
	}
	if _, served := storedExcerptsOf(t, ours.Pool, false, "CORE-1")[recorded.id]; !served {
		t.Errorf("after the marking %s's mention of CORE-1, recorded at version 3 and left at stamp 1, is not served", recorded.id)
	}
	if mains, err := mainMarkStaleExcerpts(ctx, twin.Pool); err != nil || mains != 1 {
		t.Errorf("main's statement over the recorded document owed %d mentions, %v; want its row stamped below its latest version, the cost after a rollback", mains, err)
	}

	// Version writes between two batches.
	a := markedDocument{id: markedID(12), state: excerptState{latest: 2}}
	b := markedDocument{id: markedID(13), state: excerptState{latest: 2}}
	aText := cutOf(citingParts(1, nil, "A paragraph that cites nothing."), "")
	bText := cutOf(citingParts(2, nil, "A paragraph that cites nothing."), "")
	for target, excerpt := range aText.excerpts {
		a.state.rows = append(a.state.rows, excerptRow{target.ID, stamped(1, excerpt)})
	}
	for target, excerpt := range bText.excerpts {
		b.state.rows = append(b.state.rows, excerptRow{target.ID, stamped(1, excerpt)})
	}
	for _, database := range []*store.Store{ours, twin} {
		writeMarkedDocuments(t, database, a, b)
	}
	versionOf := func(database *store.Store, document markedDocument, text cutText, record func(*store.WriteBatch, string, int, map[Target]model.GraphExcerpt)) {
		writeInTx(t, ctx, database.Pool, func(tx pgx.Tx) {
			writeVersion(t, tx, document.id, 3, text, func(batch *store.WriteBatch) { record(batch, document.id, 3, text.excerpts) })
		})
	}
	var before []string
	versioned := false
	count, err = MarkStaleExcerpts(withStaleExcerptsSeams(ctx, staleExcerptsSeams{
		batch: 1,
		between: func(batch []string) {
			if versioned {
				return
			}
			if !slices.Contains(batch, a.id) {
				before = append(before, batch...)
				return
			}
			versioned = true
			if !slices.Equal(batch, []string{a.id}) || !slices.Equal(before, leftOwed) {
				t.Fatalf("the marking took %v and then %v; want each document the first call left holding an owed row, %v, and then A, %s, alone", before, batch, leftOwed, a.id)
			}
			versionOf(ours, a, aText, QueueRecordExcerpts)
			versionOf(ours, b, bText, QueueRecordExcerpts)
		},
	}), ours.Pool)
	if err != nil || count != 1 {
		t.Errorf("the marking with versions of A and B committed after A's batch owed %d mentions, %v; want A's one", count, err)
	}
	versionOf(twin, b, bText, mainQueueRecordExcerpts)
	mainsCount, err = mainMarkStaleExcerpts(ctx, twin.Pool)
	if err != nil {
		t.Fatalf("main's marking: %v", err)
	}
	versionOf(twin, a, aText, mainQueueRecordExcerpts)
	if count != mainsCount {
		t.Errorf("the marking owed %d mentions; main's, with B's version before its update and A's after it, owed %d", count, mainsCount)
	}
	for _, database := range []*store.Store{ours, twin} {
		for _, document := range []markedDocument{a, b} {
			for target, row := range documentRows(t, database.Pool, document.id) {
				if row.excerpt.version == 0 {
					t.Errorf("after the versions of A and B, %s's mention of %s is owed (%s); want it recorded", document.id, target, row)
				}
			}
		}
	}
}

// Two versions of one document too large to cut, before any drain: the first owes every mention
// row; the second finds each owed already and updates none of them, as pg_stat_xact_user_tables
// reads in its own transaction, leaving each row's xmin and columns as they were, and a listener
// on dispatch_excerpts_owed is still woken at its commit, so the reconciliation comes for the
// document. Neither moves the document's freshness, which checks no cut.
func TestASecondOweWritesNoOwedRowAndStillWakes(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	ctx := context.Background()
	var document string
	writeInTx(t, ctx, database.Pool, func(tx pgx.Tx) {
		createReferenceProject(t, tx, "CORE")
		document, _ = createReferenceArtifact(t, tx, "", "CORE", "large")
	})
	const mentions = 3
	first := cutOf(citingParts(mentions, nil, "A paragraph that cites nothing."), "")
	large := cutOf(largeParts(citingParts(mentions, nil, "A paragraph that cites nothing, edited."), 2001), "")
	writeInTx(t, ctx, database.Pool, func(tx pgx.Tx) {
		writeVersion(t, tx, document, 1, first, func(b *store.WriteBatch) { QueueRecordExcerpts(b, document, 1, first.excerpts) })
	})
	owe := func(number int) int64 {
		t.Helper()
		var updates int64
		writeInTx(t, ctx, database.Pool, func(tx pgx.Tx) {
			updates = writeVersion(t, tx, document, number, large, func(b *store.WriteBatch) { ClearExcerpts(b, document) })
		})
		return updates
	}

	woken := owedWakes(t, database)
	if updates := owe(2); updates != mentions {
		t.Fatalf("the first version too large to cut updated %d rows of refs; want each of its %d mentions", updates, mentions)
	}
	if !woken() {
		t.Errorf("the first version too large to cut committed and dispatch_excerpts_owed was not notified")
	}
	before := documentRows(t, database.Pool, document)
	woken = owedWakes(t, database)
	if updates := owe(3); updates != 0 {
		t.Errorf("the second version too large to cut, before any drain, updated %d rows of refs; want none, each owed already", updates)
	}
	requireUntouched(t, "the second version too large to cut", before, documentRows(t, database.Pool, document))
	if !woken() {
		t.Errorf("the second version too large to cut committed and dispatch_excerpts_owed was not notified: the reconciliation sleeps while the document's mentions are owed")
	}
	for target, row := range documentRows(t, database.Pool, document) {
		if row.excerpt.version != 0 {
			t.Errorf("after two versions too large to cut, the mention of %s holds %+v; want it owed", target, row.excerpt)
		}
	}
	requireFreshness(t, database.Pool, "two versions too large to cut", document, 1)
}

// ClearExcerpts against a reconciliation of the previous build, which takes no owner lock, in both
// orders, each ending as a run of main's statements alone ends. Main's RecordExcerpts has written
// an owed row in a transaction still open: this build's ClearExcerpts waits on the row's lock, as
// main's unconditional update does, and once main's record commits it sets that row owed. The
// reverse: ClearExcerpts commits first, and main's record then writes the owed row. An owe that
// judged the row by its snapshot alone would pass the row that the open record was writing, leave
// it recorded at an older version's read, and so end where main's does not.
//
// The third case is a document with two mentions at latest version 2: CORE-1, stamped at version
// 1, before CORE-2, owed, in key order. Main's reconciliation updates both in one statement, in
// refs_pkey order; a transaction stands for it, updates CORE-1 and holds it. The owe runs in a
// second transaction and queues behind it; the first then updates CORE-2 and commits. Both must
// commit, and the rows must end as they end with main's ClearExcerpts in the same order. An owe
// that locked CORE-2 before it waited on CORE-1 would hold the row the reconciliation then waits
// for, and Postgres would end one of the two with 40P01.
func TestClearExcerptsWaitsForARecordInFlight(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	ctx := context.Background()
	writeInTx(t, ctx, database.Pool, func(tx pgx.Tx) { createReferenceProject(t, tx, "CORE") })
	core1 := Target{Kind: "issue", ID: "CORE-1"}
	read := map[Target]model.GraphExcerpt{core1: {BlockID: "b1", Text: "the cut main's reconciliation read"}}
	owes := []struct {
		name string
		owe  func(*store.WriteBatch, string)
	}{{"this build's ClearExcerpts", ClearExcerpts}, {"main's ClearExcerpts", mainClearExcerpts}}
	documents := 0
	document := func(state excerptState) string {
		documents++
		return writeState(t, database, fmt.Sprintf("in-flight-%d", documents), state)
	}

	t.Run("the owe waits for main's record in flight", func(t *testing.T) {
		ends := make([]stampedExcerpt, len(owes))
		for index, owe := range owes {
			ends[index] = func() stampedExcerpt {
				id := document(excerptState{latest: 2, rows: []excerptRow{{"CORE-1", stampedExcerpt{block: "b0", text: "the payload an owe kept"}}}})
				record, err := database.Pool.Begin(ctx)
				if err != nil {
					t.Fatalf("begin main's record: %v", err)
				}
				defer func() { _ = record.Rollback(ctx) }()
				if moved, err := mainRecordExcerpts(ctx, record, id, 2, read); err != nil || !slices.Equal(moved, []Target{core1}) {
					t.Fatalf("main's record of the owed row moved %v, %v; want CORE-1", moved, err)
				}
				clear, err := database.Pool.Begin(ctx)
				if err != nil {
					t.Fatalf("begin %s: %v", owe.name, err)
				}
				defer func() { _ = clear.Rollback(ctx) }()
				var clearPID uint32
				if err := clear.QueryRow(ctx, `select pg_backend_pid()`).Scan(&clearPID); err != nil {
					t.Fatalf("read %s's backend: %v", owe.name, err)
				}
				ended := make(chan error, 1)
				go func() {
					ended <- store.RunWrite(ctx, clear, func(b *store.WriteBatch) error {
						owe.owe(b, id)
						return nil
					})
				}()
				if answer, early := storetest.WaitForQueuedBehind(t, record, clearPID, ended); early {
					t.Fatalf("%s ended (%v) while main's record of the row was still open: it did not wait for that record", owe.name, answer)
				}
				if err := record.Commit(ctx); err != nil {
					t.Fatalf("commit main's record: %v", err)
				}
				if err := testwait.Receive(t, owe.name+" to end once main's record committed", ended); err != nil {
					t.Fatalf("%s: %v", owe.name, err)
				}
				if err := clear.Commit(ctx); err != nil {
					t.Fatalf("commit %s: %v", owe.name, err)
				}
				return documentRows(t, database.Pool, id)["CORE-1"].excerpt
			}()
			if ends[index].version != 0 {
				t.Errorf("after main's record and then %s, the row holds %+v; want it owed", owe.name, ends[index])
			}
		}
		if ends[0] != ends[1] {
			t.Errorf("this build's owe leaves the row holding %+v, and main's %+v; want main's", ends[0], ends[1])
		}
	})

	t.Run("main's record after the owe committed", func(t *testing.T) {
		ends := make([]stampedExcerpt, len(owes))
		for index, owe := range owes {
			id := document(excerptState{latest: 2, rows: []excerptRow{{"CORE-1", stampedExcerpt{version: 1, block: "b1", text: "the cut of version 1"}}}})
			writeInTx(t, ctx, database.Pool, func(tx pgx.Tx) {
				writePhase(t, tx, owe.name, func(b *store.WriteBatch) { owe.owe(b, id) })
			})
			if row := documentRows(t, database.Pool, id)["CORE-1"]; row.excerpt.version != 0 {
				t.Fatalf("after %s the row holds %+v; want it owed", owe.name, row.excerpt)
			}
			if moved, err := mainRecordExcerpts(ctx, database.Pool, id, 2, read); err != nil || !slices.Equal(moved, []Target{core1}) {
				t.Fatalf("main's record of the owed row moved %v, %v; want CORE-1", moved, err)
			}
			ends[index] = documentRows(t, database.Pool, id)["CORE-1"].excerpt
			if want := stamped(2, read[core1]); ends[index] != want {
				t.Errorf("after %s and then main's record, the row holds %+v; want main's record's %+v", owe.name, ends[index], want)
			}
		}
		if ends[0] != ends[1] {
			t.Errorf("this build's owe leaves the row holding %+v, and main's %+v; want main's", ends[0], ends[1])
		}
	})

	t.Run("the owe waits for main's reconciliation at the first row both take", func(t *testing.T) {
		core2 := Target{Kind: "issue", ID: "CORE-2"}
		reconciled := map[Target]model.GraphExcerpt{
			core1: read[core1],
			core2: {BlockID: "b2", Text: "the cut of CORE-2 main's reconciliation read"},
		}
		ends := make([]map[string]stampedExcerpt, len(owes))
		for index, owe := range owes {
			ends[index] = func() map[string]stampedExcerpt {
				id := document(excerptState{latest: 2, rows: []excerptRow{
					{"CORE-1", stampedExcerpt{version: 1, block: "b1", text: "the cut of version 1"}},
					{"CORE-2", stampedExcerpt{block: "b0", text: "the payload an owe kept"}},
				}})
				reconciliation, err := database.Pool.Begin(ctx)
				if err != nil {
					t.Fatalf("begin main's reconciliation: %v", err)
				}
				defer func() { _ = reconciliation.Rollback(ctx) }()
				// One row of main's single update at a time, in its order and under its guard.
				reconcile := func(target Target) error {
					_, err := reconciliation.Exec(ctx, `
						update refs set excerpt_version = 2, excerpt_block_id = $4, excerpt_text = $5
						where from_kind = 'artifact' and from_id = $1 and to_kind = $2 and to_id = $3
						  and (excerpt_version is null or excerpt_version < 2)
					`, id, target.Kind, target.ID, reconciled[target].BlockID, reconciled[target].Text)
					return err
				}
				if err := reconcile(core1); err != nil {
					t.Fatalf("main's reconciliation of CORE-1: %v", err)
				}
				clear, err := database.Pool.Begin(ctx)
				if err != nil {
					t.Fatalf("begin %s: %v", owe.name, err)
				}
				defer func() { _ = clear.Rollback(ctx) }()
				var clearPID uint32
				if err := clear.QueryRow(ctx, `select pg_backend_pid()`).Scan(&clearPID); err != nil {
					t.Fatalf("read %s's backend: %v", owe.name, err)
				}
				ended := make(chan error, 1)
				go func() {
					ended <- store.RunWrite(ctx, clear, func(b *store.WriteBatch) error {
						owe.owe(b, id)
						return nil
					})
				}()
				if answer, early := storetest.WaitForQueuedBehind(t, reconciliation, clearPID, ended); early {
					t.Fatalf("%s ended (%v) while main's reconciliation held CORE-1: it did not wait for that reconciliation", owe.name, answer)
				}
				if err := reconcile(core2); err != nil {
					t.Fatalf("main's reconciliation of CORE-2, with %s queued behind its lock of CORE-1: %v", owe.name, err)
				}
				if err := reconciliation.Commit(ctx); err != nil {
					t.Fatalf("commit main's reconciliation: %v", err)
				}
				if err := testwait.Receive(t, owe.name+" to end once main's reconciliation committed", ended); err != nil {
					t.Fatalf("%s, after main's reconciliation of CORE-2 committed: %v", owe.name, err)
				}
				if err := clear.Commit(ctx); err != nil {
					t.Fatalf("commit %s: %v", owe.name, err)
				}
				rows := documentRows(t, database.Pool, id)
				return map[string]stampedExcerpt{"CORE-1": rows["CORE-1"].excerpt, "CORE-2": rows["CORE-2"].excerpt}
			}()
			for _, target := range slices.Sorted(maps.Keys(ends[index])) {
				if row := ends[index][target]; row.version != 0 {
					t.Errorf("after main's reconciliation and %s, the row of %s holds %+v; want it owed", owe.name, target, row)
				}
			}
		}
		if !maps.Equal(ends[0], ends[1]) {
			t.Errorf("this build's owe leaves the rows holding %+v, and main's %+v; want main's", ends[0], ends[1])
		}
	})
}
