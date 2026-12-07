package refs

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/dispatch/text"
	"github.com/sjawhar/envoy/internal/testwait"
)

// The tests of this file hold, with the statement oracle of excerpt_oracle_test.go, the histories
// in which the previous build writes the one database both builds share during the roll, or after
// a rollback, and this build's answers may differ from those of a twin database written by main's
// statements alone: the two classes the oracle excepts from its rule that each read of excerpts
// answers as main answers it, class (a), where main's answer depends on the timing of its unlocked
// reconciliation or marking, and class (b), where a write of main's stores the cut of the text that
// writer read. Each test asserts the one difference its class allows, or that there is none, and
// that the next version write of the document makes both answer alike.

// savedMention is the paragraph of the tests' documents that cites CORE-1, as their saved versions
// hold it.
const savedMention = "The mention cites dispatch://CORE-1."

// siblingText is a text whose block "mention" says mention, a paragraph that cites CORE-1; whose
// block "sibling" names CORE-7 by its bare key, an issue the tests create only after the versions
// that hold it, so that rebuild-refs then adds that mention owed; and whose block "uncited" says
// uncited, a paragraph that cites nothing.
func siblingText(mention, uncited string) oracleText {
	return oracleText{parts: []part{
		{"mention", "paragraph", mention},
		{"sibling", "paragraph", "The sibling names CORE-7, an issue not yet made, by its bare key."},
		{"uncited", "paragraph", uncited},
	}}
}

// rollSides is the three sides of a test of the roll: this build and main writing the first
// database, which both builds share, and a twin database written by main's statements alone.
func rollSides(t *testing.T) (ours, mains, twin excerptSide) {
	t.Helper()
	first := storetest.Open(t)
	return excerptSide{"this build", thisBuild, first},
		excerptSide{"main during the roll", mainBuild, first},
		excerptSide{"main alone", mainBuild, storetest.Open(t)}
}

// blindReplay is s's block-index pass, or forms drain, at document's latest version where it cannot
// read the document (docs' ErrDocumentUnloadable, ErrDocOutsideSchema) or holds no stored state of
// it: it indexes the version's saved markdown with no blocks (docs' indexOwedDocument), so the
// excerpts it records, MentionExcerpts of that markdown with no blocks, hold none. Its read phase
// works out the targets its record moves (ExcerptsMoved), as that pass's does. The document indexes
// no blocks (create), as no test that calls it reads a block edge.
func (o *excerptOracle) blindReplay(s excerptSide, document string) {
	o.t.Helper()
	if o.indexed[document] {
		o.t.Fatalf("a replay with no blocks of %s, which indexes its blocks: the oracle states no block index of a version read with none", o.name(document))
	}
	ctx := context.Background()
	latest := o.latest(s.database, document)
	read := o.cut(s.database, document, o.databases[s.database].texts[document])
	excerpts := MentionExcerpts(read.markdown, nil, read.located, testOrigins)
	step := fmt.Sprintf("%s's replay of version %d of %s with no blocks", s.name, latest, o.name(document))
	writeInTx(o.t, ctx, s.database.Pool, func(tx pgx.Tx) {
		replacement, err := PlanReplace(ctx, tx, "artifact", document, text.Refs(read.located), nil)
		if err != nil {
			o.t.Fatalf("%s: plan its references: %v", step, err)
		}
		if _, err := s.build.moved(ctx, tx, document, latest, replacement.Held(), excerpts); err != nil {
			o.t.Fatalf("%s: work out what its record moves: %v", step, err)
		}
		writePhase(o.t, tx, step, func(b *store.WriteBatch) {
			replacement.Queue(b)
			s.build.queueRecord(b, document, latest, excerpts)
		})
	})
}

// unrecordedVersionIn writes version number of document, holding txt, into database with no
// record: the version's row alone (unrecordedVersion).
func (o *excerptOracle) unrecordedVersionIn(database *store.Store, document string, number int, txt oracleText) {
	o.t.Helper()
	read := o.cut(database, document, txt)
	writeInTx(o.t, context.Background(), database.Pool, func(tx pgx.Tx) {
		if _, err := tx.Exec(context.Background(), `
			insert into artifact_versions (artifact_id, number, markdown, authors) values ($1, $2, $3, '[]')
		`, document, number, read.markdown); err != nil {
			o.t.Fatalf("write version %d of %s: %v", number, o.name(document), err)
		}
	})
	o.databases[database].texts[document] = txt
	o.history(database, document).cuts[number] = read
}

// owedSet is what s's reconciliation owes, as a set, which is what the oracle compares of it rather
// than the order its passes take the documents in: the owed mentions, and the documents and
// versions its drift lists at the oracle's moment, read with a limit above the number of
// documents, each a line opening with its document's name. It leaves out whether a backoff row
// stands for a listed document, which, where the previous build deferred a document it owed, is
// that build's record of its deferral and no answer the oracle holds alike.
func (o *excerptOracle) owedSet(s excerptSide) []string {
	o.t.Helper()
	drifted, err := s.build.drifted(context.Background(), s.database.Pool, oracleDriftLimit, o.at)
	if err != nil {
		o.t.Fatalf("%s's drift: %v", s.name, err)
	}
	lines := o.owed(s.database)
	for _, listed := range drifted {
		lines = append(lines, fmt.Sprintf("%s: listed at version %d", o.name(listed.FromID), listed.Version))
	}
	slices.Sort(lines)
	return lines
}

// driftedNames is the names of the documents s's drift lists at the oracle's moment, read at limit,
// in the drift's id order: the schedule of one pass of its reconciliation where limit is the
// pass's batch.
func (o *excerptOracle) driftedNames(s excerptSide, limit int) []string {
	o.t.Helper()
	drifted, err := s.build.drifted(context.Background(), s.database.Pool, limit, o.at)
	if err != nil {
		o.t.Fatalf("%s's drift: %v", s.name, err)
	}
	names := []string{}
	for _, listed := range drifted {
		names = append(names, o.name(listed.FromID))
	}
	return names
}

// drainPasses runs s's reconciliation pass (pass) until a pass lists nothing, and fails the test
// where ten passes still list a document.
func (o *excerptOracle) drainPasses(s excerptSide) {
	o.t.Helper()
	for range 10 {
		if answered := o.pass(s); len(answered) == 0 {
			return
		}
	}
	o.t.Fatalf("ten passes of %s's reconciliation leave its drift listing %v", s.name, o.drift(s))
}

// backoffRows is how many backoff rows (reference_excerpt_backoff) q holds for document.
func backoffRows(t *testing.T, q Queryer, document string) int {
	t.Helper()
	var rows int
	if err := q.QueryRow(context.Background(), `
		select count(*) from reference_excerpt_backoff where artifact_id = $1::uuid
	`, document).Scan(&rows); err != nil {
		t.Fatalf("read the backoff rows of %s: %v", document, err)
	}
	return rows
}

// openVersion is a rendered version write of a side's, begun in a transaction of its own and not
// committed (beginVersion): its read phase has run - the version's row, its block index, its work
// on the targets its record moves (ExcerptsMoved) - and the two statements of its write phase that
// reach refs are left for the test to run apart, the reconciliation of its references
// (Replacement.Queue) and its record (queueRecord), so that another transaction can write between
// them, as it can between any two statements of one write phase, or while the record waits.
type openVersion struct {
	o           *excerptOracle
	side        excerptSide
	document    string
	number      int
	txt         oracleText
	read        cutText
	replacement Replacement
	tx          pgx.Tx
	pid         uint32
}

// beginVersion begins s's rendered version number of document, holding txt, as version writes
// one, and runs its read phase.
func (o *excerptOracle) beginVersion(s excerptSide, document string, number int, txt oracleText) *openVersion {
	o.t.Helper()
	ctx := context.Background()
	v := &openVersion{o: o, side: s, document: document, number: number, txt: txt, read: o.cut(s.database, document, txt)}
	tx, err := s.database.Pool.Begin(ctx)
	if err != nil {
		o.t.Fatalf("%s: begin: %v", v.step(), err)
	}
	o.t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	v.tx = tx
	if err := tx.QueryRow(ctx, `select pg_backend_pid()`).Scan(&v.pid); err != nil {
		o.t.Fatalf("%s: read its backend: %v", v.step(), err)
	}
	if _, err := tx.Exec(ctx, `
		insert into artifact_versions (artifact_id, number, markdown, authors) values ($1, $2, $3, '[]')
	`, document, number, v.read.markdown); err != nil {
		o.t.Fatalf("%s: %v", v.step(), err)
	}
	o.indexBlocks(tx, document, number, txt, v.read)
	if v.replacement, err = PlanReplace(ctx, tx, "artifact", document, text.Refs(v.read.located), nil); err != nil {
		o.t.Fatalf("%s: plan its references: %v", v.step(), err)
	}
	if _, err := s.build.moved(ctx, tx, document, number, v.replacement.Held(), v.read.excerpts); err != nil {
		o.t.Fatalf("%s: work out what its record moves: %v", v.step(), err)
	}
	return v
}

func (v *openVersion) step() string {
	return fmt.Sprintf("%s's version %d of %s", v.side.name, v.number, v.o.name(v.document))
}

// reconcile runs the version's reconciliation of its references, the first statements of its
// write phase.
func (v *openVersion) reconcile() {
	v.o.t.Helper()
	writePhase(v.o.t, v.tx, v.step()+": the reconciliation of its references", v.replacement.Queue)
}

// record runs the version's record, the last statement of its write phase.
func (v *openVersion) record() {
	v.o.t.Helper()
	writePhase(v.o.t, v.tx, v.step()+": its record", func(b *store.WriteBatch) {
		v.side.build.queueRecord(b, v.document, v.number, v.read.excerpts)
	})
}

// recordAcross runs the version's record while held, a transaction of holder's on the version's
// database, has written rows of refs and not committed: it fails the test unless the record queues
// behind held (storetest.WaitForQueuedBehind), then commits held and waits for the record to end.
func (v *openVersion) recordAcross(held pgx.Tx, holder string) {
	t := v.o.t
	t.Helper()
	ctx := context.Background()
	ended := make(chan error, 1)
	go func() {
		ended <- store.RunWrite(ctx, v.tx, func(b *store.WriteBatch) error {
			v.side.build.queueRecord(b, v.document, v.number, v.read.excerpts)
			return nil
		})
	}()
	if answer, early := storetest.WaitForQueuedBehind(t, held, v.pid, ended); early {
		t.Fatalf("%s's record ended (%v) while %s was still open: it waited for no row that %s wrote", v.step(), answer, holder, holder)
	}
	if err := held.Commit(ctx); err != nil {
		t.Fatalf("commit %s: %v", holder, err)
	}
	if err := testwait.Receive(t, v.step()+"'s record to end once "+holder+" committed", ended); err != nil {
		t.Fatalf("%s: its record: %v", v.step(), err)
	}
}

// commit commits the version and takes it into what the oracle wrote of its database as version
// does.
func (v *openVersion) commit() {
	o := v.o
	o.t.Helper()
	if err := v.tx.Commit(context.Background()); err != nil {
		o.t.Fatalf("%s: commit: %v", v.step(), err)
	}
	db := o.databases[v.side.database]
	db.texts[v.document] = v.txt
	delete(db.live, v.document)
	h := o.history(v.side.database, v.document)
	h.cuts[v.number] = v.read
	h.recorded[v.number] = true
	h.settle(stampedRows(o.t, v.side.database.Pool, v.document), v.number)
}

// openRecord runs main's record of read, which main's reconciliation makes on the pool with no
// owner lock (mainRecordExcerpts), in a transaction it leaves open, so that the rows it writes are
// written and not committed; it answers that transaction.
func (o *excerptOracle) openRecord(read excerptRead) pgx.Tx {
	o.t.Helper()
	s := read.side
	if !s.build.previous {
		o.t.Fatalf("an open record of %s, whose reconciliation records under the owner lock: only main's records with no lock", s.name)
	}
	ctx := context.Background()
	step := fmt.Sprintf("%s's record of its read of version %d of %s", s.name, read.drift.Version, o.name(read.drift.FromID))
	tx, err := s.database.Pool.Begin(ctx)
	if err != nil {
		o.t.Fatalf("%s: begin: %v", step, err)
	}
	o.t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	if _, err := s.build.record(ctx, tx, read.drift.FromID, read.drift.Version, read.excerpts); err != nil {
		o.t.Fatalf("%s: %v", step, err)
	}
	return tx
}

// The second exception's rebuild case. During the roll, main's reconciliation lists a document
// owed at version 1, an upload too large to cut, and reads it; this build records its rendered
// version 2 (freshness 2), which names CORE-7 by its bare key before that issue exists, so that no
// edge of it is written then; the issue is created, and rebuild-refs inserts the mention owed;
// main's reconciliation then records that row at version 1 with its read's cut, as on a twin run
// of main's statements alone, and right after that commit StoredExcerpts, the owed keys and the
// drift answer alike on both. Where version 1 does not cite CORE-7, that cut is none; where it
// cites it as dispatch://CORE-7, which makes an edge before the issue exists and which version 2
// replaces with the bare key, dropping the edge until rebuild-refs runs, it is version 1's
// excerpt. The block-index pass at version 2 then runs on both: the twin's writes the version-2
// cut over the row stamped 1, and this build's, at a freshness of 2, leaves the row with version
// 1's cut, the one difference. Version 3 is then written on both, and this build writes the row's
// version-3 cut (rule 3: its freshness, 2, is below 3), as the twin does; after it both answer
// alike, the route too.
func TestADelayedOlderRecordOfAMentionAddedAfterTheCheckIsRepairedAsOnMainAlone(t *testing.T) {
	t.Parallel()
	key := issueTarget("CORE-7")
	for _, run := range []struct{ name, cites string }{
		{"version 1 does not cite CORE-7", doesNotCiteTheKey},
		{"version 1 cites CORE-7 as dispatch://CORE-7", citesTheKey},
	} {
		t.Run(run.name, func(t *testing.T) {
			ours, mains, twin := rollSides(t)
			o := newExcerptOracle(t, ours, twin)
			document := o.create("rebuilt", 1, true)
			first, second, third := rebuiltMentionTexts(run.cites)
			for _, s := range o.sides {
				o.version(s, document, 1, first, false)
			}
			read, twinRead := o.read(mains, document), o.read(twin, document)
			for _, s := range o.sides {
				o.version(s, document, 2, second, true)
			}
			requireFreshness(t, ours.database.Pool, "this build's version 2", document, 2)
			o.createIssue("CORE-7", 7)
			o.rebuild(document, key)
			o.requireAlike("rebuild-refs, which inserts the mention of CORE-7 owed")

			o.record(read)
			o.record(twinRead)
			readCut, cited := twinRead.excerpts[key]
			if cited != (run.cites == citesTheKey) {
				t.Fatalf("the read of version 1 cut %+v of CORE-7 (cut %t) from the paragraph %q", readCut, cited, run.cites)
			}
			for _, s := range o.sides {
				if row := stampedRows(t, s.database.Pool, document)[key]; row != stamped(1, readCut) {
					t.Errorf("after main's delayed record, %s holds the rebuilt mention as %+v; want %+v", s.name, row, stamped(1, readCut))
				}
			}
			o.requireAlike("main's delayed records of its reads of version 1")

			o.replay(twin, document)
			o.replay(ours, document)
			secondCut := o.cut(ours.database, document, second).excerpts[key]
			if row := stampedRows(t, ours.database.Pool, document)[key]; row != stamped(1, readCut) {
				t.Errorf("this build's block-index pass at version 2, at a freshness of 2, holds the rebuilt mention as %+v; want it left at %+v", row, stamped(1, readCut))
			}
			if row := stampedRows(t, twin.database.Pool, document)[key]; row != stamped(2, secondCut) {
				t.Errorf("main's block-index pass at version 2 holds the rebuilt mention as %+v; want version 2's cut %+v", row, stamped(2, secondCut))
			}
			var oursServes []string
			if cited {
				oursServes = o.servedLines(document, key, readCut)
			}
			o.requireDifference("the block-index pass at version 2", ours, twin, oursServes, o.servedLines(document, key, secondCut))

			for _, s := range o.sides {
				o.version(s, document, 3, third, true)
			}
			thirdCut := o.cut(ours.database, document, third).excerpts[key]
			if row := stampedRows(t, ours.database.Pool, document)[key]; row != stamped(3, thirdCut) {
				t.Errorf("this build's version 3 holds the rebuilt mention as %+v; want its cut %+v (rule 3)", row, stamped(3, thirdCut))
			}
			o.requireAlike("version 3")
			o.requireRoute("version 3", twin, key, o.route(ours, key))
		})
	}
}

// Class (b), main's reconciliation of a document it cannot read, during the roll. This build
// writes version 2, which leaves the mention's cut A, so its row keeps stamp 1 and the freshness is
// 2; rebuild-refs adds a sibling, owed, which lists the document in main's reconciliation; its read
// of the document fails as unloadable, so it records with no excerpts: main's RecordExcerpts with
// the nil excerpt map main's reconciliation passes on that branch (docs' reconcileReferenceExcerpts),
// which writes the mention, stamped 1, with no excerpt at version 2. On a twin run of main's
// statements alone, whose version 2 stamped the mention 2, the same record's guard skips it, and it
// serves A: the one difference, which the test asserts through StoredExcerpts and the owed keys,
// both owing nothing. A rendered version 3 is then written on both, and this build writes the
// mention's version-3 cut (rule 3: its freshness, 2, is below 3), as the twin does; after it both
// answer alike.
func TestAMainReconciliationOfAnUnreadableDocumentClearsTheRowsItWritesUntilTheNextVersionWrite(t *testing.T) {
	t.Parallel()
	ours, mains, twin := rollSides(t)
	o := newExcerptOracle(t, ours, twin)
	mention, sibling := issueTarget("CORE-1"), issueTarget("CORE-7")
	document := o.create("unreadable", 1, false)
	second := siblingText(savedMention, "A paragraph that cites nothing, edited.")
	for _, s := range o.sides {
		o.version(s, document, 1, siblingText(savedMention, "A paragraph that cites nothing."), true)
		o.version(s, document, 2, second, true)
	}
	cutA := o.cut(ours.database, document, second).excerpts[mention]
	if row := stampedRows(t, ours.database.Pool, document)[mention]; row != stamped(1, cutA) {
		t.Fatalf("this build's version 2 holds the mention as %+v; want it left at stamp 1, %+v", row, stamped(1, cutA))
	}
	requireFreshness(t, ours.database.Pool, "this build's version 2", document, 2)
	o.createIssue("CORE-7", 7)
	o.rebuild(document, sibling)
	o.requireAlike("rebuild-refs, which inserts the sibling owed")

	for _, s := range []excerptSide{mains, twin} {
		read := o.read(s, document)
		read.excerpts = nil
		o.record(read)
	}
	for _, want := range []struct {
		side             excerptSide
		mention, sibling stampedExcerpt
	}{
		{ours, stampedExcerpt{version: 2}, stampedExcerpt{version: 2}},
		{twin, stamped(2, cutA), stampedExcerpt{version: 2}},
	} {
		rows := stampedRows(t, want.side.database.Pool, document)
		if rows[mention] != want.mention || rows[sibling] != want.sibling {
			t.Errorf("after main's record of the document it cannot read, %s holds the mention as %+v and the sibling as %+v; want %+v and %+v",
				want.side.name, rows[mention], rows[sibling], want.mention, want.sibling)
		}
	}
	o.requireDifference("main's record of the document it cannot read", ours, twin, nil, o.servedLines(document, mention, cutA))

	for _, s := range o.sides {
		o.version(s, document, 3, siblingText(savedMention, "A paragraph that cites nothing, edited again."), true)
	}
	if row := stampedRows(t, ours.database.Pool, document)[mention]; row != stamped(3, cutA) {
		t.Errorf("this build's version 3 holds the mention as %+v; want its cut %+v (rule 3)", row, stamped(3, cutA))
	}
	o.requireAlike("version 3")
}

// Class (b), main's replay of a document it cannot read, during the roll. This build writes
// version 2, which leaves the mention's cut A, so its row keeps stamp 1 and the freshness is 2.
// main's block-index pass or its forms drain replays version 2 as a document it cannot read,
// indexing the saved markdown with no blocks (docs' indexOwedDocument): main's QueueRecordExcerpts
// with the excerpts MentionExcerpts cuts from that markdown with no blocks, which hold none, so the
// mention, stamped 1, loses A and is stamped 2. The two paths reach refs through that one statement
// here (blindReplay), so the test runs it once, for both; docs/excerpt_writes_test.go holds their
// real paths. On a twin run of main's statements alone, whose version 2 stamped the mention 2, the
// replay skips it, and it serves A: the one difference, which the test asserts. A rendered version
// 3 is then written on both, and this build writes the mention's version-3 cut (rule 3), as the
// twin does; after it both answer alike.
func TestAPreviousBuildReplayOfAnUnreadableDocumentClearsTheRowsItWritesUntilTheNextVersionWrite(t *testing.T) {
	t.Parallel()
	mention := issueTarget("CORE-1")
	textOf := func(uncited string) oracleText {
		return oracleText{parts: []part{{"mention", "paragraph", savedMention}, {"uncited", "paragraph", uncited}}}
	}
	const run = "main's block-index pass or forms drain"
	ours, mains, twin := rollSides(t)
	o := newExcerptOracle(t, ours, twin)
	document := o.create("unreadable", 1, false)
	second := textOf("A paragraph that cites nothing, edited.")
	for _, s := range o.sides {
		o.version(s, document, 1, textOf("A paragraph that cites nothing."), true)
		o.version(s, document, 2, second, true)
	}
	cutA := o.cut(ours.database, document, second).excerpts[mention]
	if row := stampedRows(t, ours.database.Pool, document)[mention]; row != stamped(1, cutA) {
		t.Fatalf("this build's version 2 holds the mention as %+v; want it left at stamp 1, %+v", row, stamped(1, cutA))
	}
	requireFreshness(t, ours.database.Pool, "this build's version 2", document, 2)
	o.requireAlike("version 2, which leaves the mention's cut")

	step := run + "'s replay of version 2 of a document it cannot read"
	o.blindReplay(mains, document)
	o.blindReplay(twin, document)
	if row := stampedRows(t, ours.database.Pool, document)[mention]; row != (stampedExcerpt{version: 2}) {
		t.Errorf("after %s, the first database holds the mention as %+v; want it stamped 2 with no excerpt", step, row)
	}
	if row := stampedRows(t, twin.database.Pool, document)[mention]; row != stamped(2, cutA) {
		t.Errorf("after %s, the twin holds the mention as %+v; want it left at %+v", step, row, stamped(2, cutA))
	}
	o.requireDifference(step, ours, twin, nil, o.servedLines(document, mention, cutA))

	for _, s := range o.sides {
		o.version(s, document, 3, textOf("A paragraph that cites nothing, edited again."), true)
	}
	if row := stampedRows(t, ours.database.Pool, document)[mention]; row != stamped(3, cutA) {
		t.Errorf("this build's version 3 holds the mention as %+v; want its cut %+v (rule 3)", row, stamped(3, cutA))
	}
	o.requireAlike("version 3")
}

// restartDelay is the history the tests of a restart that delays an owed document open with, on
// the first database, which this build and main write during the roll, and on a twin written by
// main's statements alone: stale documents that sort before owed, each citing CORE-2 in its block
// "mention" at versions 1 and 2, the second of which edits only its block "uncited", so that this
// build leaves each one's mention at stamp 1 with its freshness at 2, where main stamps it 2; and
// owed, whose version 1 cites CORE-1 in its block "mention" and whose version 2, an upload too
// large to cut with that block's cut (cutA), owes that mention on both. main then restarts on both:
// its marking owes each stale document's mention on the first database, and nothing on the twin.
type restartDelay struct {
	o                 *excerptOracle
	ours, mains, twin excerptSide
	stale             []string
	staleCut          model.GraphExcerpt
	owed              string
	mention           Target
	cutA              model.GraphExcerpt
}

// owedText is a text of the owed document whose block "mention" says mention, a paragraph that
// cites CORE-1.
func owedText(mention string) oracleText {
	return oracleText{parts: []part{{"mention", "paragraph", mention}, {"uncited", "paragraph", "A paragraph of the owed document that cites nothing."}}}
}

func newRestartDelay(t *testing.T, stale int) restartDelay {
	t.Helper()
	ours, mains, twin := rollSides(t)
	o := newExcerptOracle(t, ours, twin)
	h := restartDelay{o: o, ours: ours, mains: mains, twin: twin, mention: issueTarget("CORE-1")}
	staleText := func(uncited string) oracleText {
		return oracleText{parts: []part{{"mention", "paragraph", "The checked document cites dispatch://CORE-2."}, {"uncited", "paragraph", uncited}}}
	}
	checked := staleText("A paragraph that cites nothing, edited.")
	for n := 1; n <= stale; n++ {
		document := o.create(fmt.Sprintf("checked-%02d", n), n, false)
		h.stale = append(h.stale, document)
		for _, s := range o.sides {
			o.version(s, document, 1, staleText("A paragraph that cites nothing."), true)
			o.version(s, document, 2, checked, true)
		}
	}
	h.staleCut = o.cut(ours.database, h.stale[0], checked).excerpts[issueTarget("CORE-2")]
	for _, document := range h.stale {
		if row := stampedRows(t, ours.database.Pool, document)[issueTarget("CORE-2")]; row != stamped(1, h.staleCut) {
			t.Fatalf("this build's version 2 of %s holds its mention as %+v; want it left at stamp 1, %+v", o.name(document), row, stamped(1, h.staleCut))
		}
		requireFreshness(t, ours.database.Pool, "this build's version 2 of "+o.name(document), document, 2)
	}
	h.owed = o.create("owed", stale+1, false)
	large := owedText("The owed document cites dispatch://CORE-1.").large()
	for _, s := range o.sides {
		o.version(s, h.owed, 1, owedText("The owed document cites dispatch://CORE-1."), true)
		o.version(s, h.owed, 2, large, false)
	}
	h.cutA = o.cut(ours.database, h.owed, large).excerpts[h.mention]
	o.requireAlike("the versions before main's restart")
	if count := o.mark(mains, nil); count != int64(stale) {
		t.Errorf("main's marking at its restart owed %d mentions on the first database; want each of the %d stale documents' mention", count, stale)
	}
	if count := o.mark(twin, nil); count != 0 {
		t.Errorf("main's marking at its restart owed %d mentions on the twin; want none, every row there stamped at its latest version", count)
	}
	return h
}

// staleAnswers is what the first database alone and the twin alone answer of documents, stale
// documents main's marking owes on the first database and no pass has reached: each one's mention
// owed there and the document listed at version 2, and its excerpt served on the twin.
func (h restartDelay) staleAnswers(documents []string) (owed, served []string) {
	for _, document := range documents {
		name := h.o.name(document)
		owed = append(owed, name+": owes issue/CORE-2", name+": listed at version 2, backed off false")
		served = append(served, h.o.servedLines(document, issueTarget("CORE-2"), h.staleCut)...)
	}
	return owed, served
}

// names is the names the oracle gave documents.
func (h restartDelay) names(documents []string) []string {
	names := []string{}
	for _, document := range documents {
		names = append(names, h.o.name(document))
	}
	return names
}

// firstPasses runs main's first reconciliation pass on both databases after its restart: on the
// first, at its batch of 20, it lists and records the first 20 stale documents and leaves owed
// owed; on the twin, where nothing is stale, it records owed, with cutA. It fails the test unless
// each pass takes those documents and the readings then differ in owed alone.
func (h restartDelay) firstPasses(t *testing.T) {
	t.Helper()
	o := h.o
	if got, want := slices.Sorted(maps.Keys(o.pass(h.mains))), h.names(h.stale[:excerptPassBatch]); !slices.Equal(got, want) {
		t.Errorf("main's first reconciliation pass on the first database records %v; want the first %d stale documents %v", got, excerptPassBatch, want)
	}
	if got, want := o.pass(h.twin), map[string]string{"owed": fmt.Sprint([]Target{h.mention})}; !maps.Equal(got, want) {
		t.Errorf("main's first reconciliation pass on the twin answers %v; want %v, its record of owed", got, want)
	}
}

// Class (a), a restart's marking that delays an owed document by one pass. owed owes a mention
// before main restarts during the roll; 20 documents that sort before it hold rows this build left
// at stamp 1 with their freshness current (restartDelay). main's MarkStaleExcerpts owes the 20,
// each stamped below its latest version, and main's first reconciliation pass, at its batch of 20,
// lists and records those 20 through the drift query, so owed is still owed after it. A twin run
// of main's statements alone, where none of the 20 is stale, records owed in that pass: the
// difference the test asserts, right after the marking (the 20, owed and listed on the first
// database, served on the twin) and after that pass (owed's mention, owed and listed on the first,
// served on the twin): main's own answer for owed before its pass reaches it. After the next pass
// both have recorded it and answer alike; in a second run, owed's next rendered version records it
// on both first, and both answer alike.
func TestARestartsMarkingDelaysAnOwedDocumentByOnePass(t *testing.T) {
	t.Parallel()
	for _, run := range []struct {
		name     string
		rendered bool
	}{
		{"the next pass records the owed document", false},
		{"the owed document's next rendered version records it first", true},
	} {
		t.Run(run.name, func(t *testing.T) {
			h := newRestartDelay(t, excerptPassBatch)
			o := h.o
			oursOwes, twinServes := h.staleAnswers(h.stale)
			o.requireDifference("main's marking at its restart", h.ours, h.twin, oursOwes, twinServes)

			h.firstPasses(t)
			owedLines := []string{"owed: owes issue/CORE-1", "owed: listed at version 2, backed off false"}
			o.requireDifference("main's first reconciliation pass", h.ours, h.twin, owedLines, o.servedLines(h.owed, h.mention, h.cutA))

			if run.rendered {
				third := owedText("The owed document, at version 3, cites dispatch://CORE-1.")
				for _, s := range o.sides {
					o.version(s, h.owed, 3, third, true)
				}
				thirdCut := o.cut(h.ours.database, h.owed, third).excerpts[h.mention]
				for _, s := range o.sides {
					if row := stampedRows(t, s.database.Pool, h.owed)[h.mention]; row != stamped(3, thirdCut) {
						t.Errorf("%s's version 3 of owed holds its mention as %+v; want %+v", s.name, row, stamped(3, thirdCut))
					}
				}
				o.requireAlike("owed's rendered version 3")
				return
			}

			if got, want := o.pass(h.mains), map[string]string{"owed": fmt.Sprint([]Target{h.mention})}; !maps.Equal(got, want) {
				t.Errorf("main's second reconciliation pass on the first database answers %v; want %v, its record of owed", got, want)
			}
			if got := o.pass(h.twin); len(got) != 0 {
				t.Errorf("main's second reconciliation pass on the twin answers %v; want nothing listed", got)
			}
			o.requireAlike("main's second reconciliation pass")
		})
	}
}

// A large version of a document a restart delayed owes the same rows on both databases. As in
// TestARestartsMarkingDelaysAnOwedDocumentByOnePass, with 40 stale documents before owed: main's
// first pass records the first 20 of them on the first database, and owed on the twin. Version 3 of
// owed, an upload of more than 2,000 blocks, is then written on both, and both owe the same mentions
// of it. The whole drift, read with a limit above the document count, lists 21 documents on the
// first database and 1 on the twin, the difference being exactly the 20 stale documents no pass has
// reached; the drift read at the pass's limit of 20 lists those 20 on the first and owed on the twin:
// the schedule, which pass takes a document, depends on how many documents sort before it and owe
// too and is no answer the oracle holds alike, and the readings differ in those 20 documents alone.
// Once the passes drain both, the whole drifts and every read are equal.
func TestALargeVersionOfADocumentARestartDelayedOwesTheSameRowsOnBoth(t *testing.T) {
	t.Parallel()
	h := newRestartDelay(t, 2*excerptPassBatch)
	o := h.o
	unreached := h.stale[excerptPassBatch:]
	h.firstPasses(t)
	large := owedText("The owed document, in its large version 3, cites dispatch://CORE-1.").large()
	for _, s := range o.sides {
		o.version(s, h.owed, 3, large, false)
	}

	const step = "owed's version 3, an upload too large to cut"
	if got, want := linesOf(o.owed(h.ours.database), "owed"), linesOf(o.owed(h.twin.database), "owed"); !slices.Equal(got, want) || !slices.Equal(got, []string{"owed: owes issue/CORE-1"}) {
		t.Errorf("after %s, the first database owes %v of owed and the twin %v; want its one mention owed on both", step, got, want)
	}
	oursDrift, twinDrift := o.drift(h.ours), o.drift(h.twin)
	unreachedListed := []string{}
	for _, name := range h.names(unreached) {
		unreachedListed = append(unreachedListed, name+": listed at version 2, backed off false")
	}
	if len(oursDrift) != len(unreached)+1 || len(twinDrift) != 1 ||
		!slices.Equal(linesOnly(oursDrift, twinDrift), slices.Sorted(slices.Values(unreachedListed))) || len(linesOnly(twinDrift, oursDrift)) != 0 {
		t.Errorf("after %s, the whole drift lists %s on the first database and %s on the twin; want the %d stale documents no pass reached more on the first, and owed at version 3 on both",
			step, listed(oursDrift), listed(twinDrift), len(unreached))
	}
	if got, want := o.driftedNames(h.ours, excerptPassBatch), h.names(unreached); !slices.Equal(got, want) {
		t.Errorf("after %s, the drift at the pass's limit lists %v on the first database; want the stale documents no pass reached, %v", step, got, want)
	}
	if got := o.driftedNames(h.twin, excerptPassBatch); !slices.Equal(got, []string{"owed"}) {
		t.Errorf("after %s, the drift at the pass's limit lists %v on the twin; want owed alone", step, got)
	}
	oursOwes, twinServes := h.staleAnswers(unreached)
	o.requireDifference(step, h.ours, h.twin, oursOwes, twinServes)

	o.drainPasses(h.mains)
	o.drainPasses(h.twin)
	o.requireAlike("the passes that drain both")
	if drift := o.drift(h.ours); len(drift) != 0 {
		t.Errorf("after the passes that drain both, the whole drift lists %v; want nothing", drift)
	}
}

// Class (a), a delayed pass that records the live text it reads. As in
// TestARestartsMarkingDelaysAnOwedDocumentByOnePass, main's first pass on the twin records owed with
// cutA, while on the first database it records the 20 stale documents and leaves owed owed; then an
// edit not saved changes owed's live cut to B, and the first database's second pass records B. Both
// owe nothing, and StoredExcerpts and the route serve B on the first and A on the twin: the answer
// main alone gives where its pass comes after the edit, which the test asserts. A rendered version 3,
// saved with the edit, is then written on both, and both answer alike, the route too.
func TestADelayedPassRecordsTheLiveTextItReadsUntilTheNextVersionWrite(t *testing.T) {
	t.Parallel()
	h := newRestartDelay(t, excerptPassBatch)
	o := h.o
	h.firstPasses(t)
	o.requireDifference("main's first reconciliation pass", h.ours, h.twin,
		[]string{"owed: owes issue/CORE-1", "owed: listed at version 2, backed off false"}, o.servedLines(h.owed, h.mention, h.cutA))

	live := owedText("The owed document, edited and not saved, cites dispatch://CORE-1.").large()
	o.edit(h.owed, live)
	cutB := o.cut(h.ours.database, h.owed, live).excerpts[h.mention]
	if got, want := o.pass(h.mains), map[string]string{"owed": fmt.Sprint([]Target{h.mention})}; !maps.Equal(got, want) {
		t.Errorf("the first database's second reconciliation pass answers %v; want %v, its record of owed", got, want)
	}
	if got := o.pass(h.twin); len(got) != 0 {
		t.Errorf("the twin's second reconciliation pass answers %v; want nothing listed", got)
	}
	if row := stampedRows(t, h.ours.database.Pool, h.owed)[h.mention]; row != stamped(2, cutB) {
		t.Errorf("the first database's second pass holds owed's mention as %+v; want the live cut %+v", row, stamped(2, cutB))
	}
	const step = "the first database's second pass, after an edit not saved"
	o.requireDifference(step, h.ours, h.twin, o.servedLines(h.owed, h.mention, cutB), o.servedLines(h.owed, h.mention, h.cutA))
	routeOf := func(excerpt model.GraphExcerpt) []string {
		return []string{fmt.Sprintf("mentions from owed: block %q, %q", excerpt.BlockID, excerpt.Text)}
	}
	o.requireRoute(step, h.ours, h.mention, routeOf(cutB))
	o.requireRoute(step, h.twin, h.mention, routeOf(h.cutA))

	for _, s := range o.sides {
		o.version(s, h.owed, 3, live, true)
	}
	o.requireAlike("owed's version 3, saved with the edit")
	o.requireRoute("owed's version 3, saved with the edit", h.twin, h.mention, routeOf(cutB))
	o.requireRoute("owed's version 3, saved with the edit", h.ours, h.mention, routeOf(cutB))
}

// Class (b), a deferral of the previous build. This build's version 2 leaves the mention at stamp 1
// (freshness 2); main's restart during the roll marks it owed; main's reconciliation then fails to
// read the document and defers it (DeferExcerptsAt), which writes a backoff row of version 2 on the
// first database. A twin run of main's statements alone, whose version 2 stamped the mention 2,
// owes nothing and holds no backoff row. In a deferral of the previous build the oracle compares
// the owed sets - the owed mentions and the documents and versions the drift lists - and not the
// drift's BackedOff, the backoff row being that build's record of its deferral, which the next
// record of the document deletes: the drift's BackedOff only tells the reconciliation to delete
// that row once it records the document, and is no read the oracle holds the builds to alike.
//
// A first run: before the retry is due, a sibling that rebuild-refs adds is owed at version 2 on
// both, and the drift lists the document on the twin alone; at the retry both list it; and after
// a pass records it on both, both answer alike. A second run: before the retry a pass runs on both,
// the twin's recording the sibling while the first's cannot list the document; at the retry the
// drift lists it on the first database alone; after the first's pass records it, both answer alike.
// Both runs compare the whole owed sets before the retry, at the retry and after the pass. A third
// run: this build writes version 3, an upload too large to cut, on the first database, as main does
// on the twin: both owe the mention and list the document at version 3, BackedOff true on the first
// alone; after this build's next reconciliation pass records the document, its backoff row is gone
// and both answer alike, BackedOff included. In a fourth run main, during the roll, writes version
// 3 on the first database and drains it, with the same result.
func TestADeferralOfThePreviousBuildLeavesABackoffRowTheNextRecordDeletes(t *testing.T) {
	t.Parallel()
	deferred := time.Date(2026, time.December, 1, 12, 0, 0, 0, time.UTC)
	retry := deferred.Add(2 * time.Minute)
	mention, sibling := issueTarget("CORE-1"), issueTarget("CORE-7")
	second := siblingText(savedMention, "A paragraph that cites nothing, edited.")
	large := siblingText(savedMention, "A paragraph that cites nothing, uploaded again.").large()
	const (
		owesMention = "deferred: owes issue/CORE-1"
		owesSibling = "deferred: owes issue/CORE-7"
		listedAtTwo = "deferred: listed at version 2"
	)
	recorded := map[string]string{"deferred": fmt.Sprint([]Target{mention, sibling})}
	for _, run := range []struct {
		name string
		// rebuilt is whether rebuild-refs adds the sibling before the retry is due, and passBefore
		// whether a pass then runs on both before it; before and atRetry are the owed sets of the
		// first database and the twin before the retry and at it.
		rebuilt, passBefore bool
		before, atRetry     [2][]string
		// third, in the runs that add no sibling, is the side that writes version 3 on the first
		// database and drains it.
		third func(ours, mains excerptSide) excerptSide
	}{
		{
			name: "a rebuilt mention before the retry is due", rebuilt: true,
			before:  [2][]string{{owesMention, owesSibling}, {owesSibling, listedAtTwo}},
			atRetry: [2][]string{{owesMention, owesSibling, listedAtTwo}, {owesSibling, listedAtTwo}},
		},
		{
			name: "a pass on both before the retry is due", rebuilt: true, passBefore: true,
			before:  [2][]string{{owesMention, owesSibling}, {}},
			atRetry: [2][]string{{owesMention, owesSibling, listedAtTwo}, {}},
		},
		{
			name:  "this build's version 3, too large to cut",
			third: func(ours, _ excerptSide) excerptSide { return ours },
		},
		{
			name:  "main's version 3, too large to cut, during the roll",
			third: func(_, mains excerptSide) excerptSide { return mains },
		},
	} {
		t.Run(run.name, func(t *testing.T) {
			ours, mains, twin := rollSides(t)
			o := newExcerptOracle(t, ours, twin)
			document := o.create("deferred", 1, false)
			for _, s := range o.sides {
				o.version(s, document, 1, siblingText(savedMention, "A paragraph that cites nothing."), true)
				o.version(s, document, 2, second, true)
			}
			cutA := o.cut(ours.database, document, second).excerpts[mention]
			if row := stampedRows(t, ours.database.Pool, document)[mention]; row != stamped(1, cutA) {
				t.Fatalf("this build's version 2 holds the mention as %+v; want it left at stamp 1, %+v", row, stamped(1, cutA))
			}
			if count := o.mark(mains, nil); count != 1 {
				t.Errorf("main's marking at its restart owed %d mentions on the first database; want the mention this build left at stamp 1", count)
			}
			if count := o.mark(twin, nil); count != 0 {
				t.Errorf("main's marking at its restart owed %d mentions on the twin; want none", count)
			}
			o.at = &deferred
			o.databases[ours.database].unreadable[document] = true
			if got := o.pass(mains); !maps.Equal(got, map[string]string{"deferred": "deferred"}) {
				t.Errorf("main's reconciliation pass on the first database answers %v; want its deferral of the document", got)
			}
			if got := o.pass(twin); len(got) != 0 {
				t.Errorf("main's reconciliation pass on the twin answers %v; want nothing listed", got)
			}
			delete(o.databases[ours.database].unreadable, document)
			if rows := []int{backoffRows(t, ours.database.Pool, document), backoffRows(t, twin.database.Pool, document)}; !slices.Equal(rows, []int{1, 0}) {
				t.Errorf("after main's deferral the first database and the twin hold %v backoff rows of the document; want 1 and 0", rows)
			}
			o.requireDifference("main's deferral of the document", ours, twin, []string{owesMention}, o.servedLines(document, mention, cutA))
			requireOwedSets := func(step string, want [2][]string) {
				t.Helper()
				for index, s := range o.sides {
					if got, sorted := o.owedSet(s), slices.Sorted(slices.Values(want[index])); !slices.Equal(got, sorted) {
						t.Errorf("after %s, %s owes %s; want %s", step, s.name, listed(got), listed(sorted))
					}
				}
			}

			if run.rebuilt {
				o.createIssue("CORE-7", 7)
				o.rebuild(document, sibling)
				step := "rebuild-refs, before the retry is due"
				if run.passBefore {
					if got := o.pass(mains); len(got) != 0 {
						t.Errorf("main's pass on the first database before the retry is due answers %v; want nothing listed", got)
					}
					if got, want := o.pass(twin), map[string]string{"deferred": fmt.Sprint([]Target{sibling})}; !maps.Equal(got, want) {
						t.Errorf("main's pass on the twin before the retry is due answers %v; want %v, its record of the sibling", got, want)
					}
					step = "a pass on both before the retry is due"
				}
				requireOwedSets(step, run.before)
				o.at = &retry
				requireOwedSets("the retry", run.atRetry)
				if got := o.pass(mains); !maps.Equal(got, recorded) {
					t.Errorf("main's pass on the first database at the retry answers %v; want %v", got, recorded)
				}
				o.pass(twin)
				requireOwedSets("the pass at the retry", [2][]string{{}, {}})
				if rows := backoffRows(t, ours.database.Pool, document); rows != 0 {
					t.Errorf("after the record at the retry, the first database holds %d backoff rows of the document; want none", rows)
				}
				o.requireAlike("the pass at the retry")
				return
			}

			writer := run.third(ours, mains)
			o.version(writer, document, 3, large, false)
			o.version(twin, document, 3, large, false)
			step := writer.name + "'s version 3, too large to cut"
			requireOwedSets(step, [2][]string{{owesMention, "deferred: listed at version 3"}, {owesMention, "deferred: listed at version 3"}})
			o.requireDifference(step, ours, twin, []string{"deferred: listed at version 3, backed off true"}, []string{"deferred: listed at version 3, backed off false"})
			if got := o.pass(writer); !maps.Equal(got, map[string]string{"deferred": fmt.Sprint([]Target{mention})}) {
				t.Errorf("%s's next reconciliation pass answers %v; want its record of the mention", writer.name, got)
			}
			o.pass(twin)
			if rows := backoffRows(t, ours.database.Pool, document); rows != 0 {
				t.Errorf("after %s's record of version 3, the first database holds %d backoff rows of the document; want none", writer.name, rows)
			}
			o.requireAlike(writer.name + "'s reconciliation pass after version 3")
		})
	}
}

// Class (b), a replay of the previous build at a version this build checked. This build's version
// 2 leaves the comment's mention at stamp 1 with block A's cut (freshness 2), where main stamps it
// 2; a second comment of the same issue then shares the short id's prefix, so the resolver keeps
// block A's reference as written and the comment's cut of version 2 is block B's. main's forms
// drain or its block-index pass replays version 2 with main's QueueRecordExcerpts, whose guard
// admits the row stamped 1, and writes block B's cut stamped 2. The two paths reach refs through
// that one statement here (replay), so the test runs it once, for both;
// docs/excerpt_writes_test.go holds their real paths. A twin run of main's statements alone, where
// the row is stamped 2, keeps block A's: the one difference, which the test asserts. Version 3,
// which edits block B, is then written on both, and this build writes its version-3 cut where it
// differs (rule 3), as the twin does; after it both answer alike.
func TestAPreviousBuildReplayOfACheckedVersionHoldsItsCutUntilTheNextVersionWrite(t *testing.T) {
	t.Parallel()
	comment := Target{Kind: "comment", ID: citedComment}
	uncited := func(body string) part { return part{"uncited", "paragraph", body} }
	const run = "main's forms drain or block-index pass"
	ours, mains, twin := rollSides(t)
	o := newExcerptOracle(t, ours, twin)
	o.createComment(citedComment, "CORE-50")
	document := o.create("checked", 1, false)
	second := shortIDText(uncited("A paragraph that cites nothing, edited."))
	for _, s := range o.sides {
		o.version(s, document, 1, shortIDText(uncited("A paragraph that cites nothing.")), true)
		o.version(s, document, 2, second, true)
	}
	cutA := o.cut(ours.database, document, second).excerpts[comment]
	if cutA.BlockID != "block-a" {
		t.Fatalf("while its short id names it alone, the comment's cut of version 2 is %+v; want block-a's", cutA)
	}
	if row := stampedRows(t, ours.database.Pool, document)[comment]; row != stamped(1, cutA) {
		t.Fatalf("this build's version 2 holds the comment's mention as %+v; want it left at stamp 1, %+v", row, stamped(1, cutA))
	}
	requireFreshness(t, ours.database.Pool, "this build's version 2", document, 2)
	o.requireAlike("version 2, which leaves the comment's cut")

	o.createComment(sharingComment, "CORE-50")
	cutB := o.cut(ours.database, document, second).excerpts[comment]
	if cutB.BlockID != "block-b" {
		t.Fatalf("once a second comment shares the short id's prefix, the comment's cut of version 2 is %+v; want block-b's", cutB)
	}
	step := run + "'s replay of version 2"
	o.replay(mains, document)
	o.replay(twin, document)
	if row := stampedRows(t, ours.database.Pool, document)[comment]; row != stamped(2, cutB) {
		t.Errorf("after %s, the first database holds the comment's mention as %+v; want %+v", step, row, stamped(2, cutB))
	}
	if row := stampedRows(t, twin.database.Pool, document)[comment]; row != stamped(2, cutA) {
		t.Errorf("after %s, the twin holds the comment's mention as %+v; want it left at %+v", step, row, stamped(2, cutA))
	}
	o.requireDifference(step, ours, twin, o.servedLines(document, comment, cutB), o.servedLines(document, comment, cutA))

	third := oracleText{parts: []part{
		{"block-a", "paragraph", "Block A cites dispatch://CORE-50/comment/" + citedComment[:8] + "."},
		{"block-b", "paragraph", "Block B, edited, cites dispatch://CORE-50/comment/" + citedComment + "."},
		uncited("A paragraph that cites nothing, edited again."),
	}}
	for _, s := range o.sides {
		o.version(s, document, 3, third, true)
	}
	cutC := o.cut(ours.database, document, third).excerpts[comment]
	if row := stampedRows(t, ours.database.Pool, document)[comment]; row != stamped(3, cutC) {
		t.Errorf("this build's version 3 holds the comment's mention as %+v; want its cut %+v (rule 3)", row, stamped(3, cutC))
	}
	o.requireAlike("version 3")
}

// The second exception, class (b): a write of the previous build's reconciliation during the roll.
// This build's version 2 leaves the comment's mention's cut A unchanged, so its row keeps stamp 1
// and the freshness is 2, where main stamps it 2; rebuild-refs adds a sibling, owed; main's
// reconciliation lists the document at version 2 and records from its live text. Where the live
// text is version 2's, the mention is written with A, stamped 2, and StoredExcerpts, the owed keys
// and the drift answer as on a twin written by main's statements alone, where the mention keeps A
// at stamp 2. Where the live text holds an edit not saved whose cut of the mention is B, the mention
// serves B, the one difference from the twin, which serves A, and the sibling takes the live cut on
// both. Where the live text is version 2's but a second comment of the same issue has made block
// A's short id ambiguous, main's cut of the unchanged text is block B's, and the mention serves it,
// the one difference from the twin, which keeps A at stamp 2. Then version 3 is saved in each row,
// of two documents: saved-as-served with the cut the mention serves, which this build leaves as it
// is and the twin's version 3 writes; saved-otherwise with C, a block before the others citing the
// comment, which this build writes stamped 3, as the twin does; after version 3 both answer alike.
func TestMainsReconciliationOfLiveTextServesItsCutUntilTheNextVersionWrite(t *testing.T) {
	t.Parallel()
	comment, sibling := Target{Kind: "comment", ID: citedComment}, issueTarget("CORE-7")
	blockA := "Block A cites dispatch://CORE-50/comment/" + citedComment[:8] + "."
	editedA := "Block A, edited and not saved, cites dispatch://CORE-50/comment/" + citedComment[:8] + "."
	const (
		savedSibling = "The sibling names CORE-7, an issue not yet made, by its bare key."
		editedSib    = "The sibling, edited and not saved, names CORE-7 by its bare key."
	)
	textOf := func(first part, a, sibling, uncited string) oracleText {
		parts := []part{
			{"block-a", "paragraph", a},
			{"block-b", "paragraph", "Block B cites dispatch://CORE-50/comment/" + citedComment + "."},
			{"sibling", "paragraph", sibling},
			{"uncited", "paragraph", uncited},
		}
		if first.id != "" {
			parts = append([]part{first}, parts...)
		}
		return oracleText{parts: parts}
	}
	blockC := part{"block-c", "paragraph", "Block C cites dispatch://CORE-50/comment/" + citedComment + "."}
	for _, row := range []struct {
		name              string
		edited, ambiguous bool
		wantBlock         string
	}{
		{"the live text is version 2's", false, false, "block-a"},
		{"the live text holds an edit not saved", true, false, "block-a"},
		{"a second comment makes block A's short id ambiguous", false, true, "block-b"},
	} {
		t.Run(row.name, func(t *testing.T) {
			ours, mains, twin := rollSides(t)
			o := newExcerptOracle(t, ours, twin)
			o.createComment(citedComment, "CORE-50")
			asServed, otherwise := o.create("saved-as-served", 1, false), o.create("saved-otherwise", 2, false)
			documents := []string{asServed, otherwise}
			second := textOf(part{}, blockA, savedSibling, "A paragraph that cites nothing, edited.")
			for _, document := range documents {
				for _, s := range o.sides {
					o.version(s, document, 1, textOf(part{}, blockA, savedSibling, "A paragraph that cites nothing."), true)
					o.version(s, document, 2, second, true)
				}
			}
			cutA := o.cut(ours.database, asServed, second).excerpts[comment]
			for _, document := range documents {
				if row := stampedRows(t, ours.database.Pool, document)[comment]; row != stamped(1, cutA) {
					t.Fatalf("this build's version 2 of %s holds the comment's mention as %+v; want it left at stamp 1, %+v", o.name(document), row, stamped(1, cutA))
				}
				requireFreshness(t, ours.database.Pool, "this build's version 2 of "+o.name(document), document, 2)
			}
			o.createIssue("CORE-7", 7)
			for _, document := range documents {
				o.rebuild(document, sibling)
			}
			o.requireAlike("rebuild-refs, which inserts the siblings owed")

			a, siblingLive := blockA, savedSibling
			if row.edited {
				a, siblingLive = editedA, editedSib
			}
			live := textOf(part{}, a, siblingLive, "A paragraph that cites nothing, edited.")
			if row.edited {
				for _, document := range documents {
					o.edit(document, live)
				}
			}
			if row.ambiguous {
				o.createComment(sharingComment, "CORE-50")
			}
			liveCut := o.cut(ours.database, asServed, live).excerpts
			served, siblingCut := liveCut[comment], liveCut[sibling]
			if served.BlockID != row.wantBlock {
				t.Fatalf("main's cut of the live text is %+v of the comment; want %s's", served, row.wantBlock)
			}
			for _, s := range []excerptSide{mains, twin} {
				if got := slices.Sorted(maps.Keys(o.pass(s))); !slices.Equal(got, []string{"saved-as-served", "saved-otherwise"}) {
					t.Errorf("%s's reconciliation pass records %v; want both documents", s.name, got)
				}
			}
			const step = "main's reconciliation of the live text"
			oursServes, twinServes := []string{}, []string{}
			for _, document := range documents {
				for _, want := range []struct {
					side    excerptSide
					mention stampedExcerpt
				}{{ours, stamped(2, served)}, {twin, stamped(2, cutA)}} {
					rows := stampedRows(t, want.side.database.Pool, document)
					if rows[comment] != want.mention || rows[sibling] != stamped(2, siblingCut) {
						t.Errorf("after %s, %s holds %s's mention of the comment as %+v and its sibling as %+v; want %+v and %+v",
							step, want.side.name, o.name(document), rows[comment], rows[sibling], want.mention, stamped(2, siblingCut))
					}
				}
				if served != cutA {
					oursServes = append(oursServes, o.servedLines(document, comment, served)...)
					twinServes = append(twinServes, o.servedLines(document, comment, cutA)...)
				}
			}
			o.requireDifference(step, ours, twin, oursServes, twinServes)

			asServedText := textOf(part{}, a, siblingLive, "A paragraph that cites nothing, edited again.")
			otherwiseText := textOf(blockC, a, siblingLive, "A paragraph that cites nothing, edited again.")
			for _, s := range o.sides {
				o.version(s, asServed, 3, asServedText, true)
				o.version(s, otherwise, 3, otherwiseText, true)
			}
			if got := o.cut(ours.database, asServed, asServedText).excerpts[comment]; got != served {
				t.Fatalf("saved-as-served's version 3 cuts the comment as %+v; want the cut its mention serves, %+v", got, served)
			}
			cutC := o.cut(ours.database, otherwise, otherwiseText).excerpts[comment]
			for _, want := range []struct {
				side     excerptSide
				document string
				row      stampedExcerpt
			}{
				{ours, asServed, stamped(2, served)},
				{twin, asServed, stamped(3, served)},
				{ours, otherwise, stamped(3, cutC)},
				{twin, otherwise, stamped(3, cutC)},
			} {
				if row := stampedRows(t, want.side.database.Pool, want.document)[comment]; row != want.row {
					t.Errorf("after version 3, %s holds %s's mention of the comment as %+v; want %+v", want.side.name, o.name(want.document), row, want.row)
				}
			}
			o.requireAlike("version 3")
		})
	}
}

// The second exception: a record of the previous build's reconciliation in flight across a version
// write of this build that leaves the row. The mention is stamped 1 with cut A and the freshness is
// 2, beside a sibling rebuild-refs added, owed. main's reconciliation lists the document at version
// 2 and its RecordExcerpts has written both rows from the live text and not committed; this build's
// rendered version 3, whose cut of the mention is A, has written the reconciliation of its
// references, and its record then skips the mention, whose committed cut is A, and waits on the
// sibling's lock; main commits, and then version 3. On a twin written by main's statements alone,
// where the mention is stamped 2, main's record writes the sibling alone and main's version 3 waits
// for it, then writes A stamped 3. Where main's live text was version 2's, the mention holds A
// stamped 2, and the served answers, the owed keys and the drift equal the twin's. Where it held an
// edit not saved, with cut B, the mention serves B, the one difference from the twin; this build's
// version 4 then writes the row, whose cut differs, and both answer alike. A control row: where
// version 3's cut of the mention is C, this build's record waits on the mention's lock and writes C
// stamped 3, as the twin does.
func TestAMainRecordInFlightAcrossAVersionThatLeavesTheRowServesTheCutItRead(t *testing.T) {
	t.Parallel()
	mention, sibling := issueTarget("CORE-1"), issueTarget("CORE-7")
	second := siblingText(savedMention, "A paragraph that cites nothing, edited.")
	for _, row := range []struct {
		name         string
		edited       bool
		thirdMention string
	}{
		{"main's live text is version 2's", false, savedMention},
		{"main's live text holds an edit not saved", true, savedMention},
		{"version 3 changes the mention's cut", false, "The mention, as version 3 has it, cites dispatch://CORE-1."},
	} {
		t.Run(row.name, func(t *testing.T) {
			ours, mains, twin := rollSides(t)
			o := newExcerptOracle(t, ours, twin)
			document := o.create("in-flight", 1, false)
			for _, s := range o.sides {
				o.version(s, document, 1, siblingText(savedMention, "A paragraph that cites nothing."), true)
				o.version(s, document, 2, second, true)
			}
			cutA := o.cut(ours.database, document, second).excerpts[mention]
			if row := stampedRows(t, ours.database.Pool, document)[mention]; row != stamped(1, cutA) {
				t.Fatalf("this build's version 2 holds the mention as %+v; want it left at stamp 1, %+v", row, stamped(1, cutA))
			}
			requireFreshness(t, ours.database.Pool, "this build's version 2", document, 2)
			o.createIssue("CORE-7", 7)
			o.rebuild(document, sibling)
			o.requireAlike("rebuild-refs, which inserts the sibling owed")
			if row.edited {
				o.edit(document, siblingText("The mention, edited and not saved, cites dispatch://CORE-1.", "A paragraph that cites nothing, edited."))
			}
			liveCut := o.liveCut(ours.database, document)[mention]

			third := siblingText(row.thirdMention, "A paragraph that cites nothing, edited again.")
			for _, pair := range []struct{ recorder, writer excerptSide }{{mains, ours}, {twin, twin}} {
				read := o.read(pair.recorder, document)
				version := o.beginVersion(pair.writer, document, 3, third)
				version.reconcile()
				version.recordAcross(o.openRecord(read), pair.recorder.name+"'s record of version 2")
				version.commit()
			}

			thirdCut := o.cut(ours.database, document, third).excerpts[mention]
			oursRow, twinRow := stamped(2, liveCut), stamped(3, cutA)
			if thirdCut != cutA {
				oursRow, twinRow = stamped(3, thirdCut), stamped(3, thirdCut)
			}
			if got := stampedRows(t, ours.database.Pool, document)[mention]; got != oursRow {
				t.Errorf("after main's record and this build's version 3 commit, the first database holds the mention as %+v; want %+v", got, oursRow)
			}
			if got := stampedRows(t, twin.database.Pool, document)[mention]; got != twinRow {
				t.Errorf("after main's record and main's version 3 commit, the twin holds the mention as %+v; want %+v", got, twinRow)
			}
			const step = "main's record in flight across version 3"
			if oursRow.block == twinRow.block && oursRow.text == twinRow.text {
				o.requireAlike(step)
				return
			}
			o.requireDifference(step, ours, twin, o.servedLines(document, mention, liveCut), o.servedLines(document, mention, cutA))
			for _, s := range o.sides {
				o.version(s, document, 4, siblingText(savedMention, "A paragraph that cites nothing, edited a third time."), true)
			}
			if got := stampedRows(t, ours.database.Pool, document)[mention]; got != stamped(4, cutA) {
				t.Errorf("this build's version 4 holds the mention as %+v; want its cut %+v (rule 3)", got, stamped(4, cutA))
			}
			o.requireAlike("version 4")
		})
	}
}

// Class (b), a delayed record of an older read. The mention's cut is A at version 1, an upload too
// large to cut; main's reconciliation reads it; version 2, another such upload, whose cut of the
// mention is B, owes the row; main's record then stores A at stamp 1, its race. A sibling that
// rebuild-refs adds lists the document again, and a second reconciliation of main's reads version
// 2, cut B; before it records, this build's rendered version 3 restores A, so it leaves the row at
// stamp 1 and moves the freshness to 3; then main records at version 2 and writes B. A twin run of
// main's statements alone, where version 3 stamps the row 3 and the delayed record skips it, serves
// A: the one difference, which the test asserts right after the record and after a block-index
// replay at version 3, which leaves B here, at a freshness of 3. Version 4 is then written on both,
// and this build writes its version-4 cut where it differs (rule 3), as the twin does; after it
// both answer alike.
func TestADelayedRecordOfAnOlderReadHoldsItsCutUntilTheNextVersionWrite(t *testing.T) {
	t.Parallel()
	ours, mains, twin := rollSides(t)
	o := newExcerptOracle(t, ours, twin)
	mention, sibling := issueTarget("CORE-1"), issueTarget("CORE-7")
	const versionOne = "The mention, as versions 1 and 3 have it, cites dispatch://CORE-1."
	document := o.create("delayed", 1, false)
	first := siblingText(versionOne, "A paragraph that cites nothing.").large()
	second := siblingText("The mention, as version 2 has it, cites dispatch://CORE-1.", "A paragraph that cites nothing.").large()
	third := siblingText(versionOne, "A paragraph that cites nothing, edited.")
	for _, s := range o.sides {
		o.version(s, document, 1, first, false)
	}
	reads := []excerptRead{o.read(mains, document), o.read(twin, document)}
	cutA := reads[0].excerpts[mention]
	for _, s := range o.sides {
		o.version(s, document, 2, second, false)
	}
	cutB := o.cut(ours.database, document, second).excerpts[mention]
	if cutA == cutB || o.cut(ours.database, document, third).excerpts[mention] != cutA {
		t.Fatalf("the mention's cuts are %+v at versions 1 and 3 and %+v at version 2; want version 3 to restore version 1's, which version 2 changed", cutA, cutB)
	}
	for _, read := range reads {
		o.record(read)
	}
	for _, s := range o.sides {
		if row := stampedRows(t, s.database.Pool, document)[mention]; row != stamped(1, cutA) {
			t.Errorf("after main's raced record, %s holds the mention as %+v; want %+v", s.name, row, stamped(1, cutA))
		}
	}
	o.requireAlike("main's raced record of its read of version 1")
	o.createIssue("CORE-7", 7)
	o.rebuild(document, sibling)
	o.requireAlike("rebuild-refs, which inserts the sibling owed")

	reads = []excerptRead{o.read(mains, document), o.read(twin, document)}
	if got := reads[0].excerpts[mention]; got != cutB {
		t.Fatalf("main's second read cuts the mention as %+v; want version 2's cut %+v", got, cutB)
	}
	for _, s := range o.sides {
		o.version(s, document, 3, third, true)
	}
	if row := stampedRows(t, ours.database.Pool, document)[mention]; row != stamped(1, cutA) {
		t.Errorf("this build's version 3, which restores version 1's cut, holds the mention as %+v; want it left at %+v", row, stamped(1, cutA))
	}
	requireFreshness(t, ours.database.Pool, "this build's version 3", document, 3)
	o.requireAlike("version 3, which restores version 1's cut")

	for _, read := range reads {
		o.record(read)
	}
	if row := stampedRows(t, ours.database.Pool, document)[mention]; row != stamped(2, cutB) {
		t.Errorf("main's delayed record of version 2 holds the mention as %+v on the first database; want %+v", row, stamped(2, cutB))
	}
	if row := stampedRows(t, twin.database.Pool, document)[mention]; row != stamped(3, cutA) {
		t.Errorf("main's delayed record of version 2 holds the mention as %+v on the twin; want it left at %+v", row, stamped(3, cutA))
	}
	o.requireDifference("main's delayed record of its read of version 2", ours, twin, o.servedLines(document, mention, cutB), o.servedLines(document, mention, cutA))
	o.replay(ours, document)
	o.replay(twin, document)
	o.requireDifference("the block-index pass at version 3", ours, twin, o.servedLines(document, mention, cutB), o.servedLines(document, mention, cutA))

	for _, s := range o.sides {
		o.version(s, document, 4, siblingText(versionOne, "A paragraph that cites nothing, edited again."), true)
	}
	if row := stampedRows(t, ours.database.Pool, document)[mention]; row != stamped(4, cutA) {
		t.Errorf("this build's version 4 holds the mention as %+v; want its cut %+v (rule 3)", row, stamped(4, cutA))
	}
	o.requireAlike("version 4")
}

// Class (b), a marking of the previous build that this build's replay records. This build's
// version 2 leaves the comment's mention at stamp 1 with block A's cut (freshness 2); main's
// MarkStaleExcerpts, at a restart during the roll, sets the row null; a second comment of the same
// issue then makes block A's short id ambiguous; this build's forms drain or its block-index pass
// replays version 2 and records the owed row with block B's cut at version 2. The two paths reach
// refs through one statement here (replay), so the test runs it once, for both;
// docs/excerpt_writes_test.go holds their real paths. A third database holds the same history, but
// there main's reconciliation records the owed row first, also with block B's cut, and the same
// replay, owed there too, then leaves it at a freshness of 2. A twin run of main's statements alone,
// whose version 2 stamped the row 2, so that its marking owes nothing and its replay skips the row,
// serves A: the class (b) difference, which the test asserts right after the replay, the first and
// third databases answering alike. The replay reads the document's references again, and so adds
// on each database the mention of block A's short id as written, which no longer names the comment
// alone, and records it from block A. Version 3 is then written on all three, and all answer alike.
func TestAMarkingOfThePreviousBuildThatThisBuildsReplayRecordsAnswersAsItsReconciliationWould(t *testing.T) {
	t.Parallel()
	comment := Target{Kind: "comment", ID: citedComment}
	uncited := func(body string) part { return part{"uncited", "paragraph", body} }
	const run = "this build's forms drain or block-index pass"
	replayed, reconciled := storetest.Open(t), storetest.Open(t)
	ours := excerptSide{"this build", thisBuild, replayed}
	mains := excerptSide{"main during the roll", mainBuild, replayed}
	twin := excerptSide{"main alone", mainBuild, storetest.Open(t)}
	oursThird := excerptSide{"this build, where main's reconciliation records", thisBuild, reconciled}
	mainsThird := excerptSide{"main during the roll, where its reconciliation records", mainBuild, reconciled}
	o := newExcerptOracle(t, ours, twin, oursThird)
	o.createComment(citedComment, "CORE-50")
	document := o.create("marked", 1, false)
	second := shortIDText(uncited("A paragraph that cites nothing, edited."))
	for _, s := range o.sides {
		o.version(s, document, 1, shortIDText(uncited("A paragraph that cites nothing.")), true)
		o.version(s, document, 2, second, true)
	}
	cutA := o.cut(ours.database, document, second).excerpts[comment]
	for _, s := range []excerptSide{ours, oursThird} {
		if row := stampedRows(t, s.database.Pool, document)[comment]; row != stamped(1, cutA) {
			t.Fatalf("%s's version 2 holds the comment's mention as %+v; want it left at stamp 1, %+v", s.name, row, stamped(1, cutA))
		}
		requireFreshness(t, s.database.Pool, s.name+"'s version 2", document, 2)
	}
	if counts := []int64{o.mark(mains, nil), o.mark(twin, nil), o.mark(mainsThird, nil)}; !slices.Equal(counts, []int64{1, 0, 1}) {
		t.Errorf("main's markings at its restart owed %v mentions on the first database, the twin and the third; want 1, 0 and 1", counts)
	}
	marked := []string{"marked: owes comment/" + citedComment, "marked: listed at version 2, backed off false"}
	o.requireDifference("main's marking", ours, twin, marked, o.servedLines(document, comment, cutA))
	o.requireAlike("main's marking", ours, oursThird)

	o.createComment(sharingComment, "CORE-50")
	cutB := o.cut(ours.database, document, second).excerpts[comment]
	if cutB.BlockID != "block-b" {
		t.Fatalf("once a second comment shares the short id's prefix, the comment's cut of version 2 is %+v; want block-b's", cutB)
	}
	o.replay(ours, document)
	o.replay(twin, document)
	if got := o.pass(mainsThird); !maps.Equal(got, map[string]string{"marked": fmt.Sprint([]Target{comment})}) {
		t.Errorf("main's reconciliation pass on the third database answers %v; want its record of the comment's mention", got)
	}
	if got, served := o.excerptOf(oursThird, comment, document); !served || got != cutB {
		t.Errorf("after main's reconciliation pass on the third database, it serves the comment's mention as %+v (%t); want block B's cut %+v", got, served, cutB)
	}
	o.replay(oursThird, document)
	for _, want := range []struct {
		side excerptSide
		row  stampedExcerpt
	}{{ours, stamped(2, cutB)}, {twin, stamped(2, cutA)}, {oursThird, stamped(2, cutB)}} {
		if row := stampedRows(t, want.side.database.Pool, document)[comment]; row != want.row {
			t.Errorf("after %s's replay, %s holds the comment's mention as %+v; want %+v", run, want.side.name, row, want.row)
		}
	}
	o.requireDifference(run+"'s replay of version 2", ours, twin, o.servedLines(document, comment, cutB), o.servedLines(document, comment, cutA))
	o.requireAlike(run+"'s replay of version 2, and main's reconciliation on the third database", ours, oursThird)

	for _, s := range o.sides {
		o.version(s, document, 3, shortIDText(uncited("A paragraph that cites nothing, edited again.")), true)
	}
	o.requireAlike("version 3", ours, twin, oursThird)
}

// The second exception, its first sequence: a restart of main's re-cuts the rows it owes. This
// build's version 2 leaves the cuts of the document's two mentions unchanged (stamp 1, freshness
// 2); an edit not saved makes the live cut of the first B; main's MarkStaleExcerpts, at a restart
// during the roll, sets both rows null, and main's reconciliation records them from the live text
// at version 2, B among them. The twin is written by main's statements alone and owes the same rows
// at the same step: its version 2 was written with no record, so its marking owes them too. After
// each step, what StoredExcerpts, the owed keys and the drift answer equals the twin's: the rows
// served as they are before the marking, the document's name while they are owed, the live cut once
// recorded. Then this build's rendered version 3, saved from the edit, leaves every stamped row with
// the cut of version 3, as main's version 3 does on the twin.
func TestAMainRestartReCutsTheRowsItOwesAsMainAloneDoes(t *testing.T) {
	t.Parallel()
	ours, mains, twin := rollSides(t)
	o := newExcerptOracle(t, ours, twin)
	mention, other := issueTarget("CORE-1"), issueTarget("CORE-2")
	textOf := func(mention, uncited string) oracleText {
		return oracleText{parts: []part{
			{"mention", "paragraph", mention},
			{"other", "paragraph", "The other paragraph cites dispatch://CORE-2."},
			{"uncited", "paragraph", uncited},
		}}
	}
	document := o.create("restarted", 1, false)
	first, second := textOf(savedMention, "A paragraph that cites nothing."), textOf(savedMention, "A paragraph that cites nothing, edited.")
	for _, s := range o.sides {
		o.version(s, document, 1, first, true)
	}
	o.version(ours, document, 2, second, true)
	o.unrecordedVersionIn(twin.database, document, 2, second)
	saved := o.cut(ours.database, document, second).excerpts
	for _, target := range []Target{mention, other} {
		if row := stampedRows(t, ours.database.Pool, document)[target]; row != stamped(1, saved[target]) {
			t.Fatalf("this build's version 2 holds the mention of %s as %+v; want it left at stamp 1, %+v", target.ID, row, stamped(1, saved[target]))
		}
	}
	requireFreshness(t, ours.database.Pool, "this build's version 2", document, 2)
	o.requireAlike("version 2, this build's and the twin's written with no record")
	pending := textOf("The mention, edited and not saved, cites dispatch://CORE-1.", "A paragraph that cites nothing, edited.")
	o.edit(document, pending)
	o.requireAlike("an edit not saved")

	if counts := []int64{o.mark(mains, nil), o.mark(twin, nil)}; !slices.Equal(counts, []int64{2, 2}) {
		t.Errorf("main's markings at its restart owed %v mentions on the first database and the twin; want both mentions on each", counts)
	}
	o.requireAlike("main's marking at its restart")
	owedLines := []string{"restarted: listed at version 2, backed off false", "restarted: owes issue/CORE-1", "restarted: owes issue/CORE-2"}
	if got := linesOf(o.reading(ours), "restarted"); !slices.Equal(got, owedLines) {
		t.Errorf("after main's marking, the first database answers the document with %s; want its name for both mentions, owed, and the document listed: %s", listed(got), listed(owedLines))
	}

	for _, s := range []excerptSide{mains, twin} {
		if got, want := o.pass(s), map[string]string{"restarted": fmt.Sprint([]Target{mention, other})}; !maps.Equal(got, want) {
			t.Errorf("%s's reconciliation pass answers %v; want %v", s.name, got, want)
		}
	}
	live := o.cut(ours.database, document, pending).excerpts
	want := slices.Concat(o.servedLines(document, mention, live[mention]), o.servedLines(document, other, live[other]))
	slices.Sort(want)
	if got := linesOf(o.reading(ours), "restarted"); !slices.Equal(got, want) {
		t.Errorf("after main's reconciliation, the first database answers the document with %s; want the live cut of each mention: %s", listed(got), listed(want))
	}
	o.requireAlike("main's reconciliation of the live text")

	for _, s := range o.sides {
		o.version(s, document, 3, pending, true)
	}
	for target, row := range stampedRows(t, ours.database.Pool, document) {
		if row.version == 0 || row.block != live[target].BlockID || row.text != live[target].Text {
			t.Errorf("this build's version 3, saved from the edit, holds the mention of %s as %+v; want version 3's cut %+v", target.ID, row, live[target])
		}
	}
	o.requireAlike("version 3, saved from the edit")
}

// The second exception, its second sequence: a restart of main's racing a version write of this
// build, in two transactions, on the one database both builds write. This build's rendered version
// 3 has written its reconciliation and its record, which leaves the mention as it was (stamp 1, its
// cut unchanged), and has not committed; main's MarkStaleExcerpts, which takes no owner lock and
// reads version 2 as the latest, sets the row null without waiting on it. Right after version 3
// commits, the mention is owed and the drift lists the document at version 3, as main's statements
// alone owe a row they set null, the route showing the document's name; main's reconciliation pass
// then records it at version 3; and this build's next version write leaves every stamped row with
// the latest cut. Every stamped row meets invariant I after each step (requireInvariant).
func TestAMainRestartRacingAVersionWriteLeavesTheMentionOwedUntilAPass(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	database := storetest.Open(t)
	ours, mains := excerptSide{"this build", thisBuild, database}, excerptSide{"main during the roll", mainBuild, database}
	o := newExcerptOracle(t, ours)
	mention := issueTarget("CORE-1")
	textOf := func(mention, uncited string) oracleText {
		return oracleText{parts: []part{{"mention", "paragraph", mention}, {"uncited", "paragraph", uncited}}}
	}
	document := o.create("raced", 1, false)
	o.version(ours, document, 1, textOf(savedMention, "A paragraph that cites nothing."), true)
	second := textOf(savedMention, "A paragraph that cites nothing, edited.")
	o.version(ours, document, 2, second, true)
	cutA := o.cut(database, document, second).excerpts[mention]
	if row := stampedRows(t, database.Pool, document)[mention]; row != stamped(1, cutA) {
		t.Fatalf("this build's version 2 holds the mention as %+v; want it left at stamp 1, %+v", row, stamped(1, cutA))
	}
	o.requireInvariant("version 2", database)

	version := o.beginVersion(ours, document, 3, textOf(savedMention, "A paragraph that cites nothing, edited again."))
	version.reconcile()
	version.record()
	if row := stampedRows(t, version.tx, document)[mention]; row != stamped(1, cutA) {
		t.Fatalf("this build's version 3, not yet committed, holds the mention as %+v; want it left at %+v", row, stamped(1, cutA))
	}
	type marking struct {
		count int64
		err   error
	}
	marked := make(chan marking, 1)
	go func() {
		count, err := mainMarkStaleExcerpts(ctx, database.Pool)
		marked <- marking{count, err}
	}()
	if got := testwait.Receive(t, "main's marking while this build's version 3 is open", marked); got.err != nil || got.count != 1 {
		t.Fatalf("main's marking while this build's version 3 is open owed %d mentions (%v); want the mention, stamped below version 2", got.count, got.err)
	}
	version.commit()

	const step = "this build's version 3, committed after main's marking"
	if got := o.owed(database); !slices.Equal(got, []string{"raced: owes issue/CORE-1"}) {
		t.Errorf("after %s, the database owes %v; want the mention", step, got)
	}
	if got := o.drift(ours); !slices.Equal(got, []string{"raced: listed at version 3, backed off false"}) {
		t.Errorf("after %s, the drift lists %v; want the document at version 3", step, got)
	}
	if got := linesOf(o.served(ours), "raced"); len(got) != 0 {
		t.Errorf("after %s, the document's mention is served as %v; want its name, the row owed", step, got)
	}
	o.requireRoute(step, ours, mention, o.namedRoute(ours, mention))
	o.requireInvariant(step, database)

	if got, want := o.pass(mains), map[string]string{"raced": fmt.Sprint([]Target{mention})}; !maps.Equal(got, want) {
		t.Errorf("main's reconciliation pass answers %v; want %v", got, want)
	}
	if row := stampedRows(t, database.Pool, document)[mention]; row != stamped(3, cutA) {
		t.Errorf("main's reconciliation pass holds the mention as %+v; want version 3's cut %+v", row, stamped(3, cutA))
	}
	o.requireInvariant("main's reconciliation pass", database)

	fourth := textOf("The mention, as version 4 has it, cites dispatch://CORE-1.", "A paragraph that cites nothing, edited again.")
	o.version(ours, document, 4, fourth, true)
	if row := stampedRows(t, database.Pool, document)[mention]; row != stamped(4, o.cut(database, document, fourth).excerpts[mention]) {
		t.Errorf("this build's version 4 holds the mention as %+v; want its cut", row)
	}
	o.requireInvariant("this build's version 4", database)
}
