package textversions

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/duty"
	"github.com/sjawhar/envoy/internal/dispatch/events"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/dispatch/textversions/textversionstest"
	"github.com/sjawhar/envoy/internal/logtest"
	"github.com/sjawhar/envoy/internal/testwait"
)

// specVectorsHeldSwitch is the environment variable that runs
// TestTheSpecVectorIsStoredOnceAndTheTableKeepsItsSizePerVersion as its negative control: set to
// 1, the pass is held (textversionstest.HoldSpecVectors), so the rule is off, every issue row
// stays whole, and the test fails naming the table and the issue kind. Unset, as CI runs it, the
// rule is on.
const specVectorsHeldSwitch = "DISPATCH_SPEC_VECTORS_HELD"

// sizeScale is the issues of the size test's fixture (textversionstest.WriteProductionShape): 24,
// which gives 157 issue rows, 384 comment rows, 40 ask rows and 46 message rows, enough to stand
// in production's ratios within the test's tolerances.
const sizeScale = 24

// issueSweptShare bounds the issue kind's live bytes a row once swept (pg_column_size of body and
// search, and the marks' bytes) as a share of what the same fixture's issue rows hold whole, read
// in the same run before the sweep, so the bound holds what the rule saves and not the fixture's
// size. On PostgreSQL 18, the fixture's issue rows hold 18,696 bytes a row whole and 11,910 swept,
// a share of 0.637: its 24 latest versions stay whole at 18,834, and its 133 replaced versions
// come to 10,661 with their marks of 39.0 bytes each, the token of the fill's cursor row among
// them, 123 of them narrowed, whose vectors hold 0.551 of their whole bytes, as production's
// narrowed vectors hold 0.553 (textversionstest.ProductionNarrowed). The bound is 0.656, the share
// the measurement predicts for production's issue rows at today's versions under the rule, 12,144
// of their 18,509 bytes a row, so the fixture passes only at or below that prediction. With the
// rule off (specVectorsHeldSwitch) every issue row stays whole, a share of 1.0, which fails it by
// a wide margin. The rule leaves the posts alone, so their live bytes after the sweep equal those
// before it, with the rule on or off.
const issueSweptShare = 0.656

// TestTheSpecVectorIsStoredOnceAndTheTableKeepsItsSizePerVersion fills a fixture of production's
// shape (textversionstest.WriteProductionShape) with every row whole (FillToHorizon), holds it to
// the production figures it stands for (textversionstest.Production), runs one whole sweep of the
// pass (SweepToEnd), and reads the live bytes a row and an item of each kind before and after it,
// with those of the issues' latest versions apart from their replaced ones. It fails, naming
// search_text_versions and the kind, where the issue kind's bytes a row after the sweep pass
// issueSweptShare of those it held whole, and where a post kind's live bytes after the sweep
// differ from those before it. With specVectorsHeldSwitch set, the sweep is held and writes
// nothing, and the issue kind fails its bound.
func TestTheSpecVectorIsStoredOnceAndTheTableKeepsItsSizePerVersion(t *testing.T) {
	t.Parallel()
	began := time.Now()
	held := os.Getenv(specVectorsHeldSwitch) == "1"
	database := storetest.Open(t)
	textversionstest.SeedProject(t, database)
	broker := events.NewBroker()
	ctx := t.Context()
	shape := textversionstest.WriteProductionShape(t, database, broker, sizeScale)
	written := time.Since(began)
	if err := FillToHorizon(ctx, database, events.NewHorizon(database.Pool)); err != nil {
		t.Fatalf("fill the fixture's %d events: %v", shape.Events, err)
	}
	filled := time.Since(began)
	before := keywordBytes(t, database)
	requireProductionShape(t, database, before)

	if held {
		textversionstest.HoldSpecVectors(t, database)
	}
	swept, err := SweepToEnd(ctx, database)
	switch {
	case held && !errors.Is(err, ErrSpecVectorsHeld):
		t.Fatalf("the sweep held by a process of an earlier build answered %+v, %v; want ErrSpecVectorsHeld", swept, err)
	case !held && err != nil:
		t.Fatalf("the sweep answered %v", err)
	case !held && swept.Narrowed == 0:
		t.Fatalf("the sweep narrowed no issue row: %+v", swept)
	}
	after := keywordBytes(t, database)
	ratio := 0.0
	if swept.BytesBefore > 0 {
		ratio = float64(swept.BytesAfter) / float64(swept.BytesBefore)
	}
	t.Logf("the sweep (held: %t) examined %d issue rows, narrowed %d, kept %d whole and left %d; the narrowed rows' vectors held %d bytes before and %d after, a ratio of narrowed to whole of %.3f (production: %.3f)",
		held, swept.Examined, swept.Narrowed, swept.KeptWhole, swept.Left, swept.BytesBefore, swept.BytesAfter,
		ratio, float64(textversionstest.ProductionNarrowed)/float64(textversionstest.ProductionNarrowedWhole))

	for _, production := range textversionstest.Production {
		kind := production.Kind
		was, is := before[kind], after[kind]
		t.Logf("search_text_versions %s: %d rows, %d items; before the sweep %.0f bytes a row, %.0f bytes an item; after it %.0f bytes a row, %.0f bytes an item, a share of %.3f (production whole: %.0f bytes a row)",
			kind, is.rows, is.items, was.aRow(), was.anItem(), is.aRow(), is.anItem(), is.aRow()/was.aRow(), production.BytesARow())
	}
	was, is := before["issue"], after["issue"]
	t.Logf("search_text_versions issue, latest versions: %d rows, %.0f bytes a row before the sweep and %.0f after; replaced versions: %d rows, %.0f bytes a row before and %.0f after, with %d marks of %.1f bytes each",
		is.latestRows, perRow(was.latestBytes, was.latestRows), perRow(is.latestBytes, is.latestRows),
		is.rows-is.latestRows, perRow(was.bytes-was.latestBytes, was.rows-was.latestRows), perRow(is.bytes-is.latestBytes, is.rows-is.latestRows),
		is.marks, perRow(is.markBytes, is.marks))
	if share := is.aRow() / was.aRow(); share > issueSweptShare {
		t.Errorf("search_text_versions holds %.0f live bytes a row of kind issue after the sweep, %.3f of the %.0f it held whole, past its bound of %.3f",
			is.aRow(), share, was.aRow(), issueSweptShare)
	}
	for _, production := range textversionstest.Production[1:] {
		kind := production.Kind
		if was, is := before[kind], after[kind]; is.rows != was.rows || is.bytes != was.bytes {
			t.Errorf("search_text_versions holds %d rows of kind %s of %d live bytes after the sweep, and held %d of %d before it; the rule leaves the posts whole",
				is.rows, kind, is.bytes, was.rows, was.bytes)
		}
	}
	t.Logf("the test took %s: %s to write the fixture, %s to fill it, %s to check it and sweep it",
		time.Since(began).Round(time.Millisecond), written.Round(time.Millisecond), (filled - written).Round(time.Millisecond),
		(time.Since(began) - filled).Round(time.Millisecond))
}

// TestTheSweepStoresAReplacedIssueVersionsSpecVectorOnce fills a fixture of production's shape
// and sweeps it (SweepToEnd). Each replaced issue version is then marked 'version', and holds its
// key and title with the spec's lexemes without positions, exactly where its whole vector as
// main writes it (issue_search_vector) equals ts_filter(whole, '{a}') || setweight(av.search, 'C')
// within the size guard, and is marked 'row' and holds its whole vector elsewhere: the fixture's
// differing document vectors, its halved spec and its version with no markdown among them. Each
// issue's latest version is whole and unmarked, and every mark names an issue row. No comparison
// raises: the sweep answers no error. The relation (store.TextVersions) gives each 'version' row's
// whole vector back at a cut at which that version holds. A second sweep writes nothing. Once the
// fill writes a new spec version of an issue, the next batch narrows the version it replaced: a
// batch over the issue's key (filler.sweepKeys) for one issue, and the next whole sweep for
// another.
func TestTheSweepStoresAReplacedIssueVersionsSpecVectorOnce(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	textversionstest.SeedProject(t, database)
	broker := events.NewBroker()
	ctx := t.Context()
	shape := textversionstest.WriteProductionShape(t, database, broker, 8)
	if err := FillToHorizon(ctx, database, events.NewHorizon(database.Pool)); err != nil {
		t.Fatalf("fill the fixture: %v", err)
	}
	swept, err := SweepToEnd(ctx, database)
	if err != nil {
		t.Fatalf("the sweep answered %v", err)
	}
	if swept.Narrowed == 0 || swept.KeptWhole == 0 || swept.Left != 0 {
		t.Fatalf("the sweep did %+v; want rows narrowed and rows kept whole, and none left", swept)
	}

	rows := issueRowsUnderTheRule(t, database)
	requireSweptRows(t, rows, "after the sweep")
	special := map[textversionstest.SpecVersion]string{shape.Halved: "the halved spec", shape.NoMarkdown: "the version with no markdown"}
	for _, version := range shape.Differing {
		special[version] = "a differing document vector"
	}
	examined, narrowed := 0, 0
	seen := map[string]int{}
	for _, row := range rows {
		version := textversionstest.SpecVersion{Issue: row.id, Artifact: row.artifact, Number: row.number}
		if what, ok := special[version]; ok && !row.latest {
			seen[what]++
			if row.mark != "row" {
				t.Errorf("%s/%d names %s (version %d) and is marked %q; want 'row'", row.id, row.seq, what, row.number, row.mark)
			}
		}
		if version == shape.Halved && row.wholeLexemes >= row.specLexemes {
			t.Errorf("%s/%d, of the halved spec, holds %d lexemes and its spec version %d; issue_search_vector did not halve it", row.id, row.seq, row.wholeLexemes, row.specLexemes)
		}
		if !row.latest {
			examined++
			if row.mark == "version" {
				narrowed++
			}
		}
	}
	for _, what := range []string{"the halved spec", "the version with no markdown", "a differing document vector"} {
		if seen[what] == 0 {
			t.Errorf("no replaced issue version names %s; the fixture must hold one", what)
		}
	}
	if examined != swept.Examined || narrowed != swept.Narrowed {
		t.Errorf("the sweep examined %d rows and narrowed %d; the table holds %d replaced rows, %d of them narrowed", swept.Examined, swept.Narrowed, examined, narrowed)
	}
	requireMarksNameIssueRows(t, database)
	for _, row := range rows {
		if row.mark == "version" {
			requireTheRelationGivesTheWholeVector(t, database, row)
		}
	}

	again, err := SweepToEnd(ctx, database)
	if err != nil || again != (SpecVectorSweep{}) {
		t.Fatalf("a second sweep did %+v, %v; want nothing", again, err)
	}

	// A new spec version of two issues whose latest version recomposes: the first is narrowed by a
	// batch over its key, the second by the next whole sweep.
	var renewed []textversionstest.ShapeIssue
	for _, row := range rows {
		if row.latest && row.expected == "version" && len(renewed) < 2 {
			for _, issue := range shape.Issues {
				if issue.Key == row.id {
					renewed = append(renewed, issue)
				}
			}
		}
	}
	if len(renewed) < 2 {
		t.Fatalf("the fixture has %d issues whose latest version recomposes; the test needs two", len(renewed))
	}
	for _, issue := range renewed {
		number := issue.SpecVersions + 1
		textversionstest.Commit(t, database, func(tx pgx.Tx) {
			textversionstest.AppendEvents(t, tx, broker, issue.InsertVersion(t, tx, number, issue.Markdown+"\n\nThe audit confirms each rotation."))
		})
	}
	if err := FillToHorizon(ctx, database, events.NewHorizon(database.Pool)); err != nil {
		t.Fatalf("fill the new spec versions: %v", err)
	}
	fill := testFiller(database, nil, io.Discard)
	byKey, err := fill.sweepKeys(ctx, []string{renewed[0].Key})
	if err != nil || byKey.examined != 1 || byKey.narrowed != 1 || byKey.full {
		t.Fatalf("the batch over %s did %+v, %v; want the version the new one replaced examined and narrowed", renewed[0].Key, byKey, err)
	}
	next, err := SweepToEnd(ctx, database)
	if err != nil || next.Examined != 1 || next.Narrowed != 1 {
		t.Fatalf("the sweep after %s's new version did %+v, %v; want the version it replaced examined and narrowed", renewed[1].Key, next, err)
	}
	for _, row := range issueRowsUnderTheRule(t, database) {
		for _, issue := range renewed {
			if row.id != issue.Key {
				continue
			}
			switch {
			case row.latest && (row.number != issue.SpecVersions+1 || row.mark != "" || !row.storedWhole):
				t.Errorf("%s/%d, the new latest version, names spec version %d, is marked %q and whole: %t; want version %d, unmarked and whole",
					row.id, row.seq, row.number, row.mark, row.storedWhole, issue.SpecVersions+1)
			case !row.latest && row.mark != row.expected:
				t.Errorf("%s/%d, replaced, is marked %q; the rule decides %q", row.id, row.seq, row.mark, row.expected)
			}
		}
	}
}

// passRows is the bound on a batch of the pass TestTheSpecVectorPassNarrowsInBatchesAndBlocksNoReadOrWrite
// runs it with (Config.sweepRows): 20 rows, so the first sweep of the size test's fixture, whose 133
// replaced issue rows sizeScale gives, takes seven batches.
const passRows = 20

// TestTheSpecVectorPassNarrowsInBatchesAndBlocksNoReadOrWrite fills the size test's fixture
// (textversionstest.WriteProductionShape at sizeScale) with every row whole and unmarked
// (FillToHorizon), reads the keyword table's sizes, and runs the fill and its pass as a serving
// process runs them (Run), with batches of passRows rows (Config.sweepRows). In each batch of the
// pass, once it has written and before it commits (Config.sweepWritten), so while it holds every
// lock it takes: pg_locks shows it holding no lock stronger than ROW EXCLUSIVE, on
// search_text_versions none but ACCESS SHARE for its reads and ROW EXCLUSIVE for its update, and
// the cursor row's lock as ROW SHARE on search_text_versions_fill; an insert into the table and a
// read of the relation at a cut at which replaced versions hold (store.TextVersions), each on a
// connection of its own whose lock_timeout is 1 s, both end without error, which a wait on a lock
// the batch holds would not; and it wrote at most passRows marks and rows.
//
// The first sweep's batches are held open, one at a time, until the sweep's cursor has passed an
// issue whose latest version recomposes: while that batch is open, the test writes a new spec
// version of that issue and a retitle of one the cursor has not reached, and wakes the fill. The
// fill writes them between two batches, its cursor past them before the sweep's last batch, and
// once the sweep has logged its end the pass narrows the version the new spec version replaced in
// a batch over the keys the fill kept, with no further event. After the end line a new spec
// version of a third issue is narrowed the same way, after the fill pass that wrote it. At the end
// each replaced issue row is marked as the rule decides and holds what its mark says, each latest
// version is whole and unmarked, the issue kind's live bytes a row stand within issueSweptShare of
// what they were whole and the posts' are as they were, and a sweep to the end finds nothing left.
// It logs the table's sizes before the pass, after it and after a plain VACUUM of the table.
func TestTheSpecVectorPassNarrowsInBatchesAndBlocksNoReadOrWrite(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	textversionstest.SeedProject(t, database)
	broker := events.NewBroker()
	ctx := t.Context()
	shape := textversionstest.WriteProductionShape(t, database, broker, sizeScale)
	if err := FillToHorizon(ctx, database, events.NewHorizon(database.Pool)); err != nil {
		t.Fatalf("fill the fixture's %d events: %v", shape.Events, err)
	}
	if marks := countMarks(t, database); marks != 0 {
		t.Fatalf("the fill wrote %d marks; it writes every row whole and marks none", marks)
	}
	before := keywordBytes(t, database)
	sizesBefore := keywordTableSizes(t, database)
	whole := issueRowsUnderTheRule(t, database)
	issues := map[string]textversionstest.ShapeIssue{}
	for _, issue := range shape.Issues {
		issues[issue.Key] = issue
	}
	// latest is each issue's latest version before the pass, of the issues whose latest version
	// recomposes, so a version that replaces it leaves a row the pass narrows.
	latest := map[string]ruleRow{}
	var starts []time.Time
	for _, row := range whole {
		if row.latest && row.expected == "version" && issues[row.id].Markdown != "" {
			latest[row.id] = row
		}
		if !row.latest {
			starts = append(starts, row.startedAt)
		}
	}
	slices.SortFunc(starts, time.Time.Compare)
	cut := store.TextVersions{Cut: starts[len(starts)/2]}
	writer, reader := besideThePass(t, database, "spec vector pass test writer"), besideThePass(t, database, "spec vector pass test reader")

	var mu sync.Mutex
	var batches []passBatch
	var slowestInsert, slowestRead time.Duration
	// batchOpen carries the cursor of each batch of the first sweep, open, until the test has
	// written its events (wrote), and decided whether it has.
	batchOpen, decided := make(chan sweepKey), make(chan bool)
	wrote := false
	hook := func(ctx context.Context, tx pgx.Tx, result sweepResult) {
		batch := passBatch{first: result.keys > 0, done: result.done, examined: result.examined}
		var pid int32
		if err := tx.QueryRow(ctx, `select pg_backend_pid()`).Scan(&pid); err != nil {
			t.Errorf("read the backend of a batch of the pass: %v", err)
			return
		}
		requireNoLockPastRowExclusive(t, database, pid, result.narrowed > 0)
		inserted := time.Now()
		err := insertBesideThePass(t, writer)
		insertTook := time.Since(inserted)
		if err != nil {
			t.Errorf("an insert into search_text_versions beside a batch of the pass, on a connection whose lock_timeout is 1 s, failed after %v: %v", insertTook, err)
		}
		read := time.Now()
		var versions int
		if err := reader.QueryRow(t.Context(), `select count(*) from `+cut.SQL()+` r where length(r.search) > 0`).Scan(&versions); err != nil || versions == 0 {
			t.Errorf("a read of the keyword relation at %s beside a batch of the pass, on a connection whose lock_timeout is 1 s, answered %d versions after %v: %v",
				cut.Cut.Format(time.RFC3339Nano), versions, time.Since(read), err)
		}
		readTook := time.Since(read)
		if err := tx.QueryRow(ctx, `
			select coalesce(array_agg(s.id || '/' || s.event_seq order by s.id, s.event_seq), '{}'),
			       (select count(*) from search_text_versions v where v.xmin = pg_current_xact_id_if_assigned()::xid)
			  from search_text_versions_spec s
			 where s.xmin = pg_current_xact_id_if_assigned()::xid`).Scan(&batch.marked, &batch.updated); err != nil {
			t.Errorf("read what a batch of the pass wrote: %v", err)
		}
		if batch.done {
			if err := tx.QueryRow(ctx, `select event_id from search_text_versions_fill where id = 1`).Scan(&batch.cursor); err != nil {
				t.Errorf("read the fill's cursor in the first sweep's last batch: %v", err)
			}
		}
		mu.Lock()
		batches = append(batches, batch)
		slowestInsert, slowestRead = max(slowestInsert, insertTook), max(slowestRead, readTook)
		mu.Unlock()
		if batch.first && !wrote {
			select {
			case batchOpen <- result.next:
				select {
				case wrote = <-decided:
				case <-ctx.Done():
				}
			case <-ctx.Done():
			}
		}
	}
	fill := startFillWith(t, database, nil, true, func(config *Config) {
		config.sweepRows, config.sweepWritten = passRows, hook
	})

	// An issue the cursor has passed, whose latest version a new spec version replaces, and one it
	// has not reached, which a retitle gives a new latest version.
	var passedIssue, retitled textversionstest.ShapeIssue
	for passedIssue.Key == "" {
		next := testwait.Receive(t, "a batch of the first sweep", batchOpen)
		passed, ahead := issuesAroundTheCursor(t, database, next)
		if len(ahead) == 0 {
			t.Fatalf("the first sweep's cursor %s/%d passed every issue, %v, before one whose latest version recomposes", next.ID, next.Seq, passed)
		}
		if at := slices.IndexFunc(passed, func(key string) bool { _, ok := latest[key]; return ok }); at >= 0 {
			passedIssue, retitled = issues[passed[at]], issues[ahead[0]]
			break
		}
		decided <- false
	}
	var ids []int64
	textversionstest.Commit(t, database, func(tx pgx.Tx) {
		ids = textversionstest.AppendEvents(t, tx, broker,
			passedIssue.InsertVersion(t, tx, passedIssue.SpecVersions+1, passedIssue.Markdown+"\n\nThe audit confirms each rotation."),
			retitled.Event("issue.updated", retitled.LatestTitle+", retitled beside the pass"))
	})
	duringSweep := slices.Max(ids)
	fill.Wake()
	decided <- true
	fill.AwaitLine(t, sweptMessage)
	awaitMarked(t, database, latest[passedIssue.Key], "the version the new spec version of "+passedIssue.Key+" replaced, once the sweep has ended")

	// A new spec version once the sweep has ended.
	third := ""
	for key := range latest {
		if key != passedIssue.Key && key != retitled.Key && (third == "" || key < third) {
			third = key
		}
	}
	if third == "" {
		t.Fatal("the fixture has no third issue whose latest version recomposes")
	}
	later := issues[third]
	textversionstest.Commit(t, database, func(tx pgx.Tx) {
		ids = append(ids, textversionstest.AppendEvents(t, tx, broker,
			later.InsertVersion(t, tx, later.SpecVersions+1, later.Markdown+"\n\nThe rotation is confirmed."))...)
	})
	fill.Wake()
	awaitMarked(t, database, latest[later.Key], "the version the new spec version of "+later.Key+" replaced, after the fill pass that wrote it")
	fill.Stop(t)
	textversionstest.RequireRowsOf(t, database, textversionstest.OneEach(ids...))

	mu.Lock()
	defer mu.Unlock()
	var sweepBatches int
	keysMarked := map[string]bool{}
	for index, batch := range batches {
		if batch.examined > passRows || len(batch.marked) > passRows || batch.updated > passRows {
			t.Errorf("batch %d of the pass examined %d rows, wrote %d marks and updated %d rows; its bound is %d", index+1, batch.examined, len(batch.marked), batch.updated, passRows)
		}
		if batch.first {
			sweepBatches++
		} else {
			for _, key := range batch.marked {
				keysMarked[key] = true
			}
		}
		if batch.done && batch.cursor < duringSweep {
			t.Errorf("the first sweep's last batch, %d, ran with the fill's cursor at event %d, before the events up to %d written during its first", index+1, batch.cursor, duringSweep)
		}
	}
	if sweepBatches < 2 {
		t.Errorf("the first sweep took %d batches; with batches of %d rows it takes at least two", sweepBatches, passRows)
	}
	for _, issue := range []string{passedIssue.Key, later.Key} {
		if replaced := latest[issue]; !keysMarked[fmt.Sprintf("%s/%d", replaced.id, replaced.seq)] {
			t.Errorf("%s/%d, the version a new spec version of %s replaced, was not marked by a batch over the keys the fill kept: %v", replaced.id, replaced.seq, issue, keysMarked)
		}
	}
	requireSweptRows(t, issueRowsUnderTheRule(t, database), "after the pass")
	after := keywordBytes(t, database)
	if share := after["issue"].aRow() / before["issue"].aRow(); share > issueSweptShare {
		t.Errorf("search_text_versions holds %.0f live bytes a row of kind issue after the pass, %.3f of the %.0f it held whole, past its bound of %.3f",
			after["issue"].aRow(), share, before["issue"].aRow(), issueSweptShare)
	}
	for _, production := range textversionstest.Production[1:] {
		if was, is := before[production.Kind], after[production.Kind]; is.rows != was.rows || is.bytes != was.bytes {
			t.Errorf("search_text_versions holds %d rows of kind %s of %d live bytes after the pass, and held %d of %d before it; the rule leaves the posts whole",
				is.rows, production.Kind, is.bytes, was.rows, was.bytes)
		}
	}
	if swept, err := SweepToEnd(ctx, database); err != nil || swept != (SpecVectorSweep{}) {
		t.Errorf("a sweep to the end after the pass did %+v, %v; want nothing left", swept, err)
	}
	sizesAfter := keywordTableSizes(t, database)
	if _, err := database.Pool.Exec(ctx, `vacuum public.search_text_versions`); err != nil {
		t.Fatalf("vacuum the keyword table: %v", err)
	}
	t.Logf("search_text_versions on disk (heap with its maps, indexes, TOAST with its index, total; and the marks' table): before the pass %s; after it %s; after a plain VACUUM %s",
		sizesBefore, sizesAfter, keywordTableSizes(t, database))
	t.Logf("the pass took %d batches, %d of the first sweep; the slowest insert beside a batch took %v and the slowest read at a cut %v; issue rows: %.0f live bytes a row whole, %.0f after the pass",
		len(batches), sweepBatches, slowestInsert.Round(time.Millisecond), slowestRead.Round(time.Millisecond), before["issue"].aRow(), after["issue"].aRow())
}

// passBatch is what TestTheSpecVectorPassNarrowsInBatchesAndBlocksNoReadOrWrite read of a batch of
// the pass before it committed: whether it was a batch of the first sweep, which reads keys of the
// primary key, and the sweep's last; the rows it examined; the marks it wrote, as key/event_seq,
// and the rows of the keyword table it updated; and in the sweep's last batch the fill's cursor.
type passBatch struct {
	first, done bool
	examined    int
	marked      []string
	updated     int
	cursor      int64
}

// besideThePass opens a connection of its own on database, named name, whose statements wait 1 s
// for a lock at most (lock_timeout), as a batch of the pass does: a statement on it that queued
// behind a lock a batch of the pass holds, which the batch holds until the test lets it commit,
// fails with SQLSTATE 55P03 rather than wait. It is closed once the test ends.
func besideThePass(t *testing.T, database *store.Store, name string) *pgx.Conn {
	t.Helper()
	conn, err := database.Pool.Dedicated(t.Context(), name)
	if err != nil {
		t.Fatalf("open the connection %s: %v", name, err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	if _, err := conn.Exec(t.Context(), `select set_config('lock_timeout', '1s', false)`); err != nil {
		t.Fatalf("bound the lock waits of %s: %v", name, err)
	}
	return conn
}

// insertBesideThePass inserts a comment row into the keyword table on conn, in a transaction it
// rolls back, so the table's rows stay those the fill wrote.
func insertBesideThePass(t *testing.T, conn *pgx.Conn) error {
	tx, err := conn.Begin(t.Context())
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	_, err = tx.Exec(t.Context(), `
		insert into search_text_versions (kind, id, issue_key, project_key, event_id, event_seq, started_at, body, body_from, search)
		values ('comment', gen_random_uuid()::text, 'ACME-1', 'ACME', 0, 1, now(), 'A row written beside the pass.', 'event',
		        to_tsvector('english', 'A row written beside the pass.'))`)
	return err
}

// requireNoLockPastRowExclusive fails the test, from any goroutine, for a relation lock that the
// backend pid holds in database's own database stronger than ROW EXCLUSIVE, for a lock on
// search_text_versions but ACCESS SHARE and ROW EXCLUSIVE, the latter required where the batch
// updated a row, and for a batch that holds no ROW SHARE lock on search_text_versions_fill, its lock
// on the cursor row. None of those blocks a read or an insert of another transaction.
func requireNoLockPastRowExclusive(t *testing.T, database *store.Store, pid int32, updated bool) {
	rows, err := database.Pool.Query(t.Context(), `
		select c.relname::text, l.mode
		  from pg_locks l join pg_class c on c.oid = l.relation
		 where l.pid = $1 and l.locktype = 'relation' and l.granted
		   and l.database = (select oid from pg_database where datname = current_database())
		 order by c.relname, l.mode`, pid)
	if err != nil {
		t.Errorf("read the locks of a batch of the pass: %v", err)
		return
	}
	held := map[string][]string{}
	for rows.Next() {
		var relation, mode string
		if err := rows.Scan(&relation, &mode); err != nil {
			t.Errorf("read the locks of a batch of the pass: %v", err)
			return
		}
		held[relation] = append(held[relation], mode)
	}
	if err := rows.Err(); err != nil {
		t.Errorf("read the locks of a batch of the pass: %v", err)
		return
	}
	for relation, modes := range held {
		for _, mode := range modes {
			switch {
			case relation == "search_text_versions" && mode != "AccessShareLock" && mode != "RowExclusiveLock",
				mode != "AccessShareLock" && mode != "RowShareLock" && mode != "RowExclusiveLock":
				t.Errorf("a batch of the pass holds %s on %s; want no lock past ROW EXCLUSIVE, and on search_text_versions none but ACCESS SHARE and ROW EXCLUSIVE: %v", mode, relation, held)
			}
		}
	}
	if updated && !slices.Contains(held["search_text_versions"], "RowExclusiveLock") {
		t.Errorf("a batch of the pass that narrowed rows holds %v on search_text_versions, no ROW EXCLUSIVE: the read of its locks missed them", held["search_text_versions"])
	}
	if !slices.Contains(held["search_text_versions_fill"], "RowShareLock") {
		t.Errorf("a batch of the pass holds %v on search_text_versions_fill; want the cursor row's lock, ROW SHARE", held["search_text_versions_fill"])
	}
}

// issuesAroundTheCursor answers, in the key's order, the issues of the keyword table every row of
// which stands at or before the key (passed) and those every row of which stands after it
// (ahead), in the primary key's order as Postgres compares it.
func issuesAroundTheCursor(t *testing.T, database *store.Store, cursor sweepKey) (passed, ahead []string) {
	t.Helper()
	rows, err := database.Pool.Query(t.Context(), `
		select v.id, bool_and((v.kind, v.id, v.event_seq) <= ('issue', $1::text, $2::integer)),
		       bool_and((v.kind, v.id, v.event_seq) > ('issue', $1::text, $2::integer))
		  from search_text_versions v
		 where v.kind = 'issue'
		 group by v.id
		 order by v.id`, cursor.ID, cursor.Seq)
	if err != nil {
		t.Fatalf("read the issues around the cursor %s/%d: %v", cursor.ID, cursor.Seq, err)
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var before, after bool
		if err := rows.Scan(&id, &before, &after); err != nil {
			t.Fatalf("read the issues around the cursor %s/%d: %v", cursor.ID, cursor.Seq, err)
		}
		switch {
		case before:
			passed = append(passed, id)
		case after:
			ahead = append(ahead, id)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read the issues around the cursor %s/%d: %v", cursor.ID, cursor.Seq, err)
	}
	return passed, ahead
}

// awaitMarked waits, bounded by the test binary's deadline alone, until row has a mark, what names
// it, and wakes nothing meanwhile.
func awaitMarked(t *testing.T, database *store.Store, row ruleRow, what string) {
	t.Helper()
	testwait.Until(t, fmt.Sprintf("%s/%d, %s, to be marked", row.id, row.seq, what), func() (string, bool) {
		var mark string
		if err := database.Pool.QueryRow(t.Context(), `
			select coalesce((select spec_vector from search_text_versions_spec where id = $1 and event_seq = $2), '')`,
			row.id, row.seq).Scan(&mark); err != nil {
			t.Fatalf("read the mark of %s/%d: %v", row.id, row.seq, err)
		}
		return mark, mark != ""
	})
}

// requireSweptRows holds rows, the issue rows under the rule (issueRowsUnderTheRule), to a table
// the pass has swept: each latest version whole and unmarked, and each replaced one marked as the
// rule decides and holding what its mark says. when names the moment.
func requireSweptRows(t *testing.T, rows []ruleRow, when string) {
	t.Helper()
	for _, row := range rows {
		switch {
		case row.latest:
			if row.mark != "" || !row.storedWhole {
				t.Errorf("%s, %s/%d, the issue's latest version, is marked %q and holds its whole vector: %t; want it unmarked and whole", when, row.id, row.seq, row.mark, row.storedWhole)
			}
		case row.mark != row.expected:
			t.Errorf("%s, %s/%d, a replaced version of spec version %d, is marked %q; the rule decides %q", when, row.id, row.seq, row.number, row.mark, row.expected)
		case row.mark == "version" && !row.storedNarrowed:
			t.Errorf("%s, %s/%d is marked 'version' and does not hold ts_filter(whole, '{a}') || strip(av.search)", when, row.id, row.seq)
		case row.mark == "row" && !row.storedWhole:
			t.Errorf("%s, %s/%d is marked 'row' and does not hold its whole vector", when, row.id, row.seq)
		}
	}
}

// tableSizes is what the keyword table takes on disk: its heap with its free space and visibility
// maps, its indexes, its TOAST table with that table's index, and their total
// (pg_total_relation_size), with the total of its marks' table, search_text_versions_spec, apart.
type tableSizes struct {
	heap, index, toast, total, marks int64
}

func (s tableSizes) String() string {
	return fmt.Sprintf("heap %d, index %d, TOAST %d, total %d bytes (marks %d)", s.heap, s.index, s.toast, s.total, s.marks)
}

// keywordTableSizes reads the keyword table's sizes on disk (tableSizes).
func keywordTableSizes(t *testing.T, database *store.Store) tableSizes {
	t.Helper()
	var sizes tableSizes
	if err := database.Pool.QueryRow(t.Context(), `
		select pg_table_size(c.oid) - coalesce(pg_total_relation_size(nullif(c.reltoastrelid, 0)), 0),
		       pg_indexes_size(c.oid), coalesce(pg_total_relation_size(nullif(c.reltoastrelid, 0)), 0),
		       pg_total_relation_size(c.oid), pg_total_relation_size('public.search_text_versions_spec'::regclass)
		  from pg_class c
		 where c.oid = 'public.search_text_versions'::regclass`).Scan(&sizes.heap, &sizes.index, &sizes.toast, &sizes.total, &sizes.marks); err != nil {
		t.Fatalf("read the keyword table's sizes: %v", err)
	}
	return sizes
}

// TestTheSpecVectorPassWritesNothingWhileAnEarlierBuildServes fills three issues' events with
// every row whole and runs the fill and its pass under Run while a live server_processes row stands
// at keyword_spec_vectors 0 (textversionstest.HoldSpecVectors), a process of a build that reads a
// narrowed row's stored vector as its whole one: the pass says it writes nothing, and every issue
// row stays whole and unmarked, replaced rows that recompose among them. Once that row is gone and
// the fill is woken, the pass's first sweep narrows and marks each replaced row as the rule
// decides, and leaves each latest version whole and unmarked.
func TestTheSpecVectorPassWritesNothingWhileAnEarlierBuildServes(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	textversionstest.SeedProject(t, database)
	broker := events.NewBroker()
	var written []textversionstest.Written
	for n := 1; n <= 3; n++ {
		written = append(written, textversionstest.WriteIssue(t, database, broker, n)...)
	}
	release := textversionstest.HoldSpecVectors(t, database)
	fill := startFill(t, database, nil, true)
	fill.AwaitLine(t, sweepHeldMessage)
	var ids []int64
	for _, event := range written {
		if event.Versions > 0 {
			ids = append(ids, event.ID)
		}
	}
	textversionstest.AwaitRowsUntil(t, database, ids, nil)
	if fill.Logged(t, sweptMessage) || fill.Logged(t, sweepMessage) {
		t.Fatalf("the pass wrote a batch while a process of an earlier build serves:\n%s", fill.Log())
	}
	if marks := countMarks(t, database); marks != 0 {
		t.Fatalf("the pass wrote %d marks while a process of an earlier build serves; want none", marks)
	}
	narrowable := 0
	for _, row := range issueRowsUnderTheRule(t, database) {
		if !row.storedWhole {
			t.Errorf("%s/%d does not hold its whole vector while a process of an earlier build serves", row.id, row.seq)
		}
		if !row.latest && row.expected == "version" {
			narrowable++
		}
	}
	if narrowable == 0 {
		t.Fatal("no replaced issue row recomposes, so the check that the held pass narrows none cannot fail")
	}

	release()
	fill.Wake()
	fill.AwaitLine(t, sweptMessage)
	requireSweptRows(t, issueRowsUnderTheRule(t, database), "once the process of the earlier build is gone")
	if marks := countMarks(t, database); marks == 0 {
		t.Fatal("the pass marked no row once the process of the earlier build was gone")
	}
}

// TestTheSpecVectorPassWritesNothingOnceItsHoldIsLost runs batches of the pass as a holder of the
// fill's hold runs them (filler.holder). A batch under the live hold narrows the replaced rows of
// one issue. Then the hold lapses and another holder takes it: the next batch, of a first sweep or
// over an issue's key, finds that duty_holds no longer names its holder, answers duty.ErrHoldLost,
// as a fill batch does, and writes nothing, no row and no mark. Then the event log is reset under
// the fill's cursor: a batch with no hold finds the reset, answers it, and writes nothing, and so
// does a sweep to the end, which answers an error; the next fill batch empties the table.
func TestTheSpecVectorPassWritesNothingOnceItsHoldIsLost(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	textversionstest.SeedProject(t, database)
	broker := events.NewBroker()
	for n := 1; n <= 3; n++ {
		textversionstest.WriteIssue(t, database, broker, n)
	}
	ctx := t.Context()
	if err := FillToHorizon(ctx, database, events.NewHorizon(database.Pool)); err != nil {
		t.Fatalf("fill the issues' events: %v", err)
	}
	holder := uuid.New()
	hold, err := duty.TryHold(ctx, database.Pool, fillHoldName, holder, holdOptions)
	if err != nil || hold == nil {
		t.Fatalf("take the fill's hold: %v, %v", hold, err)
	}
	t.Cleanup(func() { _ = hold.Release(context.Background()) })
	fill := testFiller(database, nil, io.Discard)
	fill.holder = holder
	if result, err := fill.sweepKeys(ctx, []string{"ACME-1"}); err != nil || result.narrowed == 0 {
		t.Fatalf("a batch over ACME-1 under the live hold did %+v, %v; want its replaced rows narrowed", result, err)
	}
	held := keywordState(t, database)

	if err := hold.Lapse(ctx); err != nil {
		t.Fatalf("let the fill's hold lapse: %v", err)
	}
	taken, err := duty.TryHold(ctx, database.Pool, fillHoldName, uuid.New(), holdOptions)
	if err != nil || taken == nil {
		t.Fatalf("another holder takes the lapsed hold: %v, %v", taken, err)
	}
	t.Cleanup(func() { _ = taken.Release(context.Background()) })
	if result, err := fill.sweepFrom(ctx, sweepKey{}); !errors.Is(err, duty.ErrHoldLost) {
		t.Errorf("a first sweep's batch whose hold another holder took did %+v, %v; want duty.ErrHoldLost", result, err)
	}
	if result, err := fill.sweepKeys(ctx, []string{"ACME-2", "ACME-3"}); !errors.Is(err, duty.ErrHoldLost) {
		t.Errorf("a batch over two issues' keys whose hold another holder took did %+v, %v; want duty.ErrHoldLost", result, err)
	}
	if got := keywordState(t, database); got != held {
		t.Fatalf("the batches whose hold was lost wrote: the table and its marks went from %s to %s", held, got)
	}

	if _, err := database.Pool.Exec(ctx, `truncate events restart identity cascade`); err != nil {
		t.Fatalf("reset the event log: %v", err)
	}
	fill.holder = uuid.Nil
	if result, err := fill.sweepFrom(ctx, sweepKey{}); err != nil || !result.reset || result.examined != 0 {
		t.Errorf("a first sweep's batch over a log reset under the cursor did %+v, %v; want the reset found and nothing written", result, err)
	}
	if swept, err := SweepToEnd(ctx, database); err == nil || swept != (SpecVectorSweep{}) {
		t.Errorf("a sweep to the end over a log reset under the cursor did %+v, %v; want an error and nothing written", swept, err)
	}
	if got := keywordState(t, database); got != held {
		t.Fatalf("the batches over a reset log wrote: the table and its marks went from %s to %s", held, got)
	}
}

// keywordState is a digest of every row of the keyword table, its vector included, and of every
// mark, which a write of either changes.
func keywordState(t *testing.T, database *store.Store) string {
	t.Helper()
	var rows, marks string
	if err := database.Pool.QueryRow(t.Context(), `
		select coalesce(md5(string_agg(concat_ws('|', kind, id, event_seq, search::text), ',' order by kind, id, event_seq)), ''),
		       coalesce((select md5(string_agg(concat_ws('|', id, event_seq, spec_vector, spec_vector_bytes), ',' order by id, event_seq))
		                   from search_text_versions_spec), '')
		  from search_text_versions`).Scan(&rows, &marks); err != nil {
		t.Fatalf("read the keyword table's state: %v", err)
	}
	return "rows " + rows + ", marks " + marks
}

// staleIssues is how many issues with a primary document
// TestAMarkAnEarlierBuildsResetLeavesCountsAsNone writes, and staleWords the word each of the
// versions of an issue's primary document holds of its own, one version for each; staleMarks also
// writes one issue with no primary document and one replaced version, which the earlier sweep
// marks 'row'. Together the earlier fill leaves staleMarkCount marks (one 'row', the rest
// 'version'). staleBound bounds the pass's delete of those marks in its pass half
// (Config.staleMarks): 2, so three batches delete two marks each and take no row, and a fourth
// deletes the last mark and narrows.
const (
	staleIssues = 2
	staleBound  = 2
)

var staleWords = []string{"alpha", "bravo", "charlie", "delta"}

var staleMarkCount = staleIssues*(len(staleWords)-1) + 1

// TestAMarkAnEarlierBuildsResetLeavesCountsAsNone leaves marks of a keyword table that a fill of
// a build before migration 20261202072449 emptied and filled again (staleMarks): the relation
// (store.TextVersions) reads each row as unmarked, and a search at a past time answers as it does
// with no mark. Then, in a database of its own each: once a fill of this build takes its hold, the
// first sweep of its pass, with its delete of such marks bounded to staleBound a batch, deletes
// them in more than one batch that takes no row, at most staleBound a batch, says at INFO how many
// it deleted, and only then takes rows, marking each replaced version as the rule decides under
// the cursor row's token; and a restore (RestoreSpecVectors) writes no row, leaves no mark and
// counts each mark it deleted as stale.
func TestAMarkAnEarlierBuildsResetLeavesCountsAsNone(t *testing.T) {
	t.Parallel()
	t.Run("the pass of a new hold", func(t *testing.T) {
		t.Parallel()
		database := staleMarks(t)
		var mu sync.Mutex
		var batches []sweepResult
		fill := startFillWith(t, database, nil, true, func(config *Config) {
			config.staleMarks = staleBound
			config.sweepWritten = func(_ context.Context, _ pgx.Tx, result sweepResult) {
				mu.Lock()
				defer mu.Unlock()
				batches = append(batches, result)
			}
		})
		fill.AwaitLine(t, sweptMessage)
		var stale, marks int
		if err := database.Pool.QueryRow(t.Context(), `
			select count(*) filter (where s.fill_token is distinct from (select f.token from search_text_versions_fill f where f.id = 1)),
			       count(*)
			  from search_text_versions_spec s`).Scan(&stale, &marks); err != nil {
			t.Fatalf("read the marks' tokens: %v", err)
		}
		if stale != 0 || marks == 0 {
			t.Errorf("after the first sweep of a new hold, %d of the %d marks carry another token than the cursor row's; want none, and marks of this table", stale, marks)
		}
		requireSweptRows(t, issueRowsUnderTheRule(t, database), "after the first sweep of a new hold")

		mu.Lock()
		defer mu.Unlock()
		deleted, at := 0, 0
		for ; at < len(batches) && !batches[at].staleDone; at++ {
			if batch := batches[at]; batch.stale != staleBound || batch.keys != 0 || batch.examined != 0 {
				t.Errorf("batch %d of the first sweep deleted %d marks of the earlier fill, read %d keys and examined %d rows; want %d marks, and no key read while such marks are left",
					at+1, batch.stale, batch.keys, batch.examined, staleBound)
			}
			deleted += batches[at].stale
		}
		if at == len(batches) {
			t.Fatalf("no batch of the first sweep found the marks of the earlier fill gone: %+v", batches)
		}
		if deleted += batches[at].stale; at < 2 || deleted != staleMarkCount || batches[at].examined == 0 {
			t.Errorf("the first sweep deleted %d marks of the earlier fill in %d batches before the one that found none left, which examined %d rows; want %d marks in more than one batch, and rows examined after",
				deleted, at, batches[at].examined, staleMarkCount)
		}
		for index, batch := range batches[at+1:] {
			if batch.stale != 0 {
				t.Errorf("batch %d of the pass, after the marks of the earlier fill were gone, deleted %d more", at+index+2, batch.stale)
			}
		}
		var lines []map[string]any
		for _, line := range logtest.JSONLines(t, fill.Log()) {
			if line["msg"] == staleMessage {
				lines = append(lines, line)
			}
		}
		if len(lines) != 1 || lines[0]["level"] != "INFO" || lines[0]["deleted"] != float64(staleMarkCount) {
			t.Errorf("the first sweep logged %v; want one INFO line %q with deleted %d:\n%s", lines, staleMessage, staleMarkCount, fill.Log())
		}
	})
	t.Run("the restore", func(t *testing.T) {
		t.Parallel()
		database := staleMarks(t)
		rows := strings.SplitN(keywordState(t, database), ", marks ", 2)[0]
		restore, err := RestoreSpecVectors(t.Context(), database)
		t.Logf("the restore over the marks an earlier fill left did written=%d failed=%d stale=%d", restore.Written, restore.Failed, restore.Stale)
		if err != nil || restore.Written != 0 || restore.Failed != 0 || restore.Stale != staleMarkCount {
			t.Errorf("the restore over the marks an earlier fill left did %+v, %v; want no row written or failed, and %d marks counted stale", restore, err, staleMarkCount)
		}
		if got, want := keywordState(t, database), rows+", marks "; got != want {
			t.Errorf("the restore over the marks an earlier fill left went from %s to %s; want %s: no row written and no mark left", rows, got, want)
		}
	})
}

// staleMarks writes staleIssues issues, each with a version of its primary document for each of
// staleWords, each version with its event in a transaction of its own, so each replaced issue
// version holds at a cut of its own, plus one issue with no primary document and one replaced
// version; fills them and sweeps them (SweepToEnd), which marks each replaced version with a
// primary document 'version' and the replaced version with none 'row'; and writes a differing
// document vector of each spec version the
// first issue's marked rows name (textversionstest.WriteDifferingSpecVector), each with the first
// lexeme of its vector dropped, a word of no key or title. Then it empties the keyword table as a
// fill of a build before migration 20261202072449 does where it finds the log reset, with that
// build's statements, in one transaction: it deletes the rows and the cursor row and writes the
// cursor row again, naming its columns, so the row takes a new token, and leaves the marks, which
// that build knows nothing of. It fills the table again with no pass (FillToHorizon). The first
// issue's rows under the marks then hold their whole vectors and do not recompose from their spec
// versions, so a relation that counted the marks would answer another search for them. It holds
// the relation to answering each issue row, at a cut at which it holds, with its stored vector as
// its search and its match_search, and a search at each replaced version's cut for each dropped
// lexeme, matched through match_search and ranked on search, to answering as it does once the
// marks are deleted, and answers the database.
func staleMarks(t *testing.T) *store.Store {
	t.Helper()
	database := storetest.Open(t)
	textversionstest.SeedProject(t, database)
	broker := events.NewBroker()
	ctx := t.Context()
	const title = "Rotate the signing keys"
	markdown := func(number int) string {
		word := staleWords[number-1]
		return "# Rotation " + word + "\n\nMove each signing key to its successor, then audit the verifiers of " + word + "."
	}
	for n := 1; n <= staleIssues; n++ {
		var issue textversionstest.WrittenIssue
		textversionstest.Commit(t, database, func(tx pgx.Tx) {
			issue = textversionstest.InsertIssue(t, tx, n, title, markdown(1))
			textversionstest.AppendEvents(t, tx, broker, issue.Event("issue.created", title))
		})
		for number := 2; number <= len(staleWords); number++ {
			textversionstest.Commit(t, database, func(tx pgx.Tx) {
				textversionstest.AppendEvents(t, tx, broker, issue.InsertVersion(t, tx, number, markdown(number)))
			})
		}
	}
	var keptWhole textversionstest.WrittenIssue
	textversionstest.Commit(t, database, func(tx pgx.Tx) {
		keptWhole = textversionstest.InsertIssue(t, tx, staleIssues+1, title)
		textversionstest.AppendEvents(t, tx, broker, keptWhole.Event("issue.created", title))
	})
	textversionstest.Commit(t, database, func(tx pgx.Tx) {
		textversionstest.AppendEvents(t, tx, broker, keptWhole.Event("issue.updated", title+" again"))
	})
	if err := FillToHorizon(ctx, database, events.NewHorizon(database.Pool)); err != nil {
		t.Fatalf("fill the issues' events: %v", err)
	}
	if swept, err := SweepToEnd(ctx, database); err != nil || swept.Narrowed != staleIssues*(len(staleWords)-1) || swept.KeptWhole != 1 {
		t.Fatalf("the sweep did %+v, %v; want %d replaced issue versions narrowed and 1 kept whole", swept, err, staleIssues*(len(staleWords)-1))
	}

	rows, err := database.Pool.Query(ctx, `
		select distinct v.spec_artifact_id::text, v.spec_version, (tsvector_to_array(a.search))[1]
		  from search_text_versions_spec s
		  join search_text_versions v on v.kind = 'issue' and v.id = s.id and v.event_seq = s.event_seq
		  join artifact_versions a on a.artifact_id = v.spec_artifact_id and a.number = v.spec_version
		 where s.spec_vector = 'version' and v.id = $1
		 order by 2`, textversionstest.Project+"-1")
	if err != nil {
		t.Fatalf("read the spec versions the first issue's marked rows name: %v", err)
	}
	type differing struct {
		version textversionstest.SpecVersion
		dropped string
	}
	written, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (differing, error) {
		d := differing{version: textversionstest.SpecVersion{Issue: textversionstest.Project + "-1"}}
		err := row.Scan(&d.version.Artifact, &d.version.Number, &d.dropped)
		return d, err
	})
	if err != nil || len(written) != len(staleWords)-1 {
		t.Fatalf("the first issue's marked rows name the spec versions %v, %v; want %d", written, err, len(staleWords)-1)
	}
	for _, d := range written {
		textversionstest.WriteDifferingSpecVector(t, database.Pool, d.version)
	}

	var before, after string
	if err := database.Pool.QueryRow(ctx, `select token::text from search_text_versions_fill where id = 1`).Scan(&before); err != nil {
		t.Fatalf("read the cursor row's token: %v", err)
	}
	// The reset of the earlier build's fill: its emptyTableQuery, emptyCursorQuery and
	// createCursorQuery, which names the columns it knows.
	textversionstest.Commit(t, database, func(tx pgx.Tx) {
		for _, statement := range []string{`delete from public.search_text_versions`, `delete from public.search_text_versions_fill`} {
			if _, err := tx.Exec(ctx, statement); err != nil {
				t.Fatalf("empty the keyword table as an earlier build's fill does (%s): %v", statement, err)
			}
		}
		if _, err := tx.Exec(ctx, `insert into public.search_text_versions_fill (id, event_id, holder, rules) values (1, 0, $1, $2)
		    on conflict (id) do nothing`, nil, RulesVersion); err != nil {
			t.Fatalf("write the cursor row again as an earlier build's fill does: %v", err)
		}
	})
	if err := FillToHorizon(ctx, database, events.NewHorizon(database.Pool)); err != nil {
		t.Fatalf("fill the issues' events again: %v", err)
	}
	if err := database.Pool.QueryRow(ctx, `select token::text from search_text_versions_fill where id = 1`).Scan(&after); err != nil {
		t.Fatalf("read the token of the cursor row written again: %v", err)
	}
	if after == before {
		t.Fatalf("the cursor row written again holds the token %s of the row before it; want a new one", after)
	}
	var marks, rowMarks, apart int
	if err := database.Pool.QueryRow(ctx, `
		select count(*),
		       count(*) filter (where s.spec_vector = 'row'),
		       count(*) filter (where s.spec_vector = 'version' and a.search is not null
		                          and v.search <> (ts_filter(v.search, '{a}') || setweight(a.search, 'C')))
		  from search_text_versions_spec s
		  join search_text_versions v on v.kind = 'issue' and v.id = s.id and v.event_seq = s.event_seq
		  left join artifact_versions a on a.artifact_id = v.spec_artifact_id and a.number = v.spec_version`).Scan(&marks, &rowMarks, &apart); err != nil {
		t.Fatalf("read the marks the earlier fill left: %v", err)
	}
	if marks != staleMarkCount || rowMarks != 1 || apart != len(written) {
		t.Fatalf("the earlier fill left %d marks (%d 'row'), of which %d name a row that does not recompose; want %d (1 'row'), and %d: the test needs marks a relation that counted them would answer another search for",
			marks, rowMarks, apart, staleMarkCount, len(written))
	}

	var cuts []time.Time
	for _, row := range issueRowsUnderTheRule(t, database) {
		var stored, matched bool
		if err := database.Pool.QueryRow(ctx, `
			select r.search = v.search, r.match_search = v.search
			  from `+store.TextVersions{Cut: row.startedAt}.SQL()+` r
			  join search_text_versions v on v.kind = r.kind and v.id = r.id and v.event_seq = r.event_seq
			 where r.kind = 'issue' and r.id = $1 and r.event_seq = $2`, row.id, row.seq).Scan(&stored, &matched); err != nil {
			t.Fatalf("read %s/%d through the relation at its start, %s: %v", row.id, row.seq, row.startedAt, err)
		}
		if !stored || !matched {
			t.Errorf("at %s the relation answers %s/%d, under a mark an earlier fill left, with its stored vector as search: %t, and as match_search: %t; want both",
				row.startedAt, row.id, row.seq, stored, matched)
		}
		if !row.latest {
			cuts = append(cuts, row.startedAt)
		}
	}
	// Each search matches match_search by the query's words alone, its querytree with each phrase
	// operator made &, as a search at a past time does (api.searchAsOfQueryWords), and keeps and
	// ranks the rows whose search matches the query.
	searches := func(tx pgx.Tx) []string {
		t.Helper()
		var answers []string
		for _, cut := range cuts {
			for _, d := range written {
				var hits []string
				if err := tx.QueryRow(ctx, `
					select coalesce(array_agg(r.id || '/' || r.event_seq || ' ' || ts_rank_cd(r.search, x.q)::text order by r.id, r.event_seq), '{}')
					  from `+store.TextVersions{Cut: cut}.SQL()+` r
					  cross join (select quote_literal($1::text)::tsquery as q) x
					 where r.kind = 'issue' and r.match_search @@ regexp_replace(querytree(x.q), '<[0-9]*-?>', '&', 'g')::tsquery and r.search @@ x.q`, d.dropped).Scan(&hits); err != nil {
					t.Fatalf("search for %q at %s: %v", d.dropped, cut, err)
				}
				answers = append(answers, fmt.Sprintf("%q at %s: %v", d.dropped, cut.Format(time.RFC3339Nano), hits))
			}
		}
		return answers
	}
	tx, err := database.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin the searches: %v", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	marked := searches(tx)
	if _, err := tx.Exec(ctx, `delete from search_text_versions_spec`); err != nil {
		t.Fatalf("delete the marks for the searches with none: %v", err)
	}
	if unmarked := searches(tx); !slices.Equal(marked, unmarked) {
		t.Errorf("a search at a past time answers, beside the marks an earlier fill left,\n  %v\nand with no mark\n  %v\nwant the same", marked, unmarked)
	}
	if !slices.ContainsFunc(marked, func(answer string) bool { return !strings.HasSuffix(answer, ": []") }) {
		t.Fatalf("no search for a dropped lexeme found a row, so the comparison proves nothing: %v", marked)
	}
	return database
}

// TestTheSpecVectorSweepNamesAVectorThatChanged sweeps three issues' rows (SweepToEnd), then
// writes another vector into the artifact_versions.search of one spec version that a 'version'
// row names, past the trigger that makes it, and nulls another's, with the markdown it is made of.
// A sweep to the end then counts each 'version' row that names either, and narrows nothing more;
// and the first sweep of a new hold under Run logs, at ERROR, that a keyword version names a spec
// vector that changed, with their count, naming each of them.
func TestTheSpecVectorSweepNamesAVectorThatChanged(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	textversionstest.SeedProject(t, database)
	broker := events.NewBroker()
	for n := 1; n <= 3; n++ {
		textversionstest.WriteIssue(t, database, broker, n)
	}
	ctx := t.Context()
	if err := FillToHorizon(ctx, database, events.NewHorizon(database.Pool)); err != nil {
		t.Fatalf("fill the issues' events: %v", err)
	}
	if swept, err := SweepToEnd(ctx, database); err != nil || swept.Narrowed == 0 || swept.Changed != 0 {
		t.Fatalf("the sweep did %+v, %v; want rows narrowed and no vector changed", swept, err)
	}
	type specVersion struct {
		artifact string
		number   int
	}
	var changed []specVersion
	rows, err := database.Pool.Query(ctx, `
		select distinct v.spec_artifact_id::text, v.spec_version
		  from search_text_versions_spec s join search_text_versions v on v.kind = 'issue' and v.id = s.id and v.event_seq = s.event_seq
		 where s.spec_vector = 'version'
		 order by 1, 2
		 limit 2`)
	if err != nil {
		t.Fatalf("read the spec versions the narrowed rows name: %v", err)
	}
	changed, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (specVersion, error) {
		var version specVersion
		err := row.Scan(&version.artifact, &version.number)
		return version, err
	})
	if err != nil || len(changed) != 2 {
		t.Fatalf("the narrowed rows name the spec versions %v, %v; the test needs two", changed, err)
	}
	// The second vector is nulled with its markdown, which its trigger makes it of: while the
	// markdown stands, a trigger copies the vector into document_search, which holds no null one.
	for index, statement := range []string{
		`update artifact_versions set search = to_tsvector('english', 'a vector the pass never compared') where artifact_id = $1::uuid and number = $2`,
		`update artifact_versions set markdown = null where artifact_id = $1::uuid and number = $2`,
	} {
		if _, err := database.Pool.Exec(ctx, statement, changed[index].artifact, changed[index].number); err != nil {
			t.Fatalf("change the vector of spec version %d of %s: %v", changed[index].number, changed[index].artifact, err)
		}
	}
	var nulled bool
	if err := database.Pool.QueryRow(ctx, `select search is null from artifact_versions where artifact_id = $1::uuid and number = $2`,
		changed[1].artifact, changed[1].number).Scan(&nulled); err != nil || !nulled {
		t.Fatalf("spec version %d of %s holds a vector once its markdown is null: %t, %v; want none", changed[1].number, changed[1].artifact, !nulled, err)
	}
	var naming []string
	if err := database.Pool.QueryRow(ctx, `
		select array_agg(s.id || '/' || s.event_seq order by s.id, s.event_seq)
		  from search_text_versions_spec s join search_text_versions v on v.kind = 'issue' and v.id = s.id and v.event_seq = s.event_seq
		 where s.spec_vector = 'version'
		   and ((v.spec_artifact_id = $1::uuid and v.spec_version = $2) or (v.spec_artifact_id = $3::uuid and v.spec_version = $4))`,
		changed[0].artifact, changed[0].number, changed[1].artifact, changed[1].number).Scan(&naming); err != nil {
		t.Fatalf("read the rows that name the changed vectors: %v", err)
	}
	if len(naming) < 2 || len(naming) > changedShown {
		t.Fatalf("%d 'version' rows name the two changed vectors (%v); the test needs from two to %d", len(naming), naming, changedShown)
	}

	if swept, err := SweepToEnd(ctx, database); err != nil || swept != (SpecVectorSweep{Changed: len(naming)}) {
		t.Errorf("the sweep after the change did %+v, %v; want %d rows counted as naming a changed vector, and nothing else", swept, err, len(naming))
	}
	fill := startFill(t, database, nil, true)
	fill.AwaitLine(t, sweptMessage)
	var lines []map[string]any
	for _, line := range logtest.JSONLines(t, fill.Log()) {
		if line["msg"] == changedMessage {
			lines = append(lines, line)
		}
	}
	if len(lines) != 1 || lines[0]["level"] != "ERROR" || lines[0]["count"] != float64(len(naming)) {
		t.Fatalf("the new hold's first sweep logged %v; want one ERROR line %q with count %d:\n%s", lines, changedMessage, len(naming), fill.Log())
	}
	named, _ := lines[0]["rows"].([]any)
	for _, key := range naming {
		if !slices.ContainsFunc(named, func(row any) bool { text, _ := row.(string); return strings.HasPrefix(text, key+":") }) {
			t.Errorf("the line names %v; want %s among them", named, key)
		}
	}
}

// kindBytes is one kind's rows of the keyword table and their live bytes: of their body and
// search (pg_column_size), and of the issue kind the marks' columns too, which are counted with
// the replaced rows they mark.
type kindBytes struct {
	rows, items, latestRows int
	bytes, latestBytes      int64
	marks                   int
	markBytes               int64
}

// aRow and anItem are the kind's live bytes a row and an item.
func (k kindBytes) aRow() float64   { return perRow(k.bytes, k.rows) }
func (k kindBytes) anItem() float64 { return perRow(k.bytes, k.items) }

// perRow is bytes over rows, 0 for no row.
func perRow(bytes int64, rows int) float64 {
	if rows == 0 {
		return 0
	}
	return float64(bytes) / float64(rows)
}

// keywordBytes reads the keyword table's rows, items and live bytes by kind, with the issues'
// latest versions apart, and the marks' bytes counted to the issue kind.
func keywordBytes(t *testing.T, database *store.Store) map[string]kindBytes {
	t.Helper()
	rows, err := database.Pool.Query(t.Context(), `
		select v.kind, count(*), count(distinct v.id), count(*) filter (where l.latest),
		       sum(pg_column_size(v.body) + pg_column_size(v.search)),
		       coalesce(sum(pg_column_size(v.body) + pg_column_size(v.search)) filter (where l.latest), 0)
		  from search_text_versions v
		  cross join lateral (select not exists (select from search_text_versions n
		                                          where n.kind = v.kind and n.id = v.id and n.event_seq > v.event_seq) as latest) l
		 group by v.kind`)
	if err != nil {
		t.Fatalf("read the keyword table's bytes: %v", err)
	}
	defer rows.Close()
	kinds := map[string]kindBytes{}
	for rows.Next() {
		var kind string
		var k kindBytes
		if err := rows.Scan(&kind, &k.rows, &k.items, &k.latestRows, &k.bytes, &k.latestBytes); err != nil {
			t.Fatalf("read the keyword table's bytes: %v", err)
		}
		kinds[kind] = k
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read the keyword table's bytes: %v", err)
	}
	issue := kinds["issue"]
	if err := database.Pool.QueryRow(t.Context(), `
		select count(*), coalesce(sum(pg_column_size(s.id) + pg_column_size(s.event_seq) + pg_column_size(s.spec_vector)
		                              + coalesce(pg_column_size(s.spec_vector_bytes), 0) + pg_column_size(s.fill_token)), 0)
		  from search_text_versions_spec s`).Scan(&issue.marks, &issue.markBytes); err != nil {
		t.Fatalf("read the marks' bytes: %v", err)
	}
	issue.bytes += issue.markBytes
	kinds["issue"] = issue
	return kinds
}

// requireProductionShape holds the fixture, filled with every row whole, to the production figures
// it stands for: each kind's rows an issue within 10 % of production's, its bytes a row within
// 25 %, and the share of issue rows naming a spec version with a vector that do not recompose from
// it within 2 points of production's 7.1 %.
func requireProductionShape(t *testing.T, database *store.Store, kinds map[string]kindBytes) {
	t.Helper()
	issues := kinds["issue"].items
	for _, production := range textversionstest.Production {
		got := kinds[production.Kind]
		rowsAnIssue := float64(got.rows) / float64(issues)
		if math.Abs(rowsAnIssue/production.RowsAnIssue()-1) > 0.10 {
			t.Errorf("the fixture holds %.3f %s rows an issue; production holds %.3f, and the fixture must stand within 10 %%", rowsAnIssue, production.Kind, production.RowsAnIssue())
		}
		if math.Abs(got.aRow()/production.BytesARow()-1) > 0.25 {
			t.Errorf("the fixture's %s rows hold %.0f bytes a row whole; production's hold %.0f, and the fixture must stand within 25 %%", production.Kind, got.aRow(), production.BytesARow())
		}
	}
	var apart, named int
	if err := database.Pool.QueryRow(t.Context(), `
		select count(*) filter (where x.spec_vector is distinct from 'version'), count(*)
		  from search_text_versions v`+specVectorSourceSQL+`
		  cross join lateral (select `+specVectorDecisionSQL+` as spec_vector offset 0) x
		 where v.kind = 'issue' and av.search is not null`).Scan(&apart, &named); err != nil {
		t.Fatalf("read which issue rows recompose: %v", err)
	}
	share := float64(apart) / float64(named)
	want := 1 - float64(textversionstest.ProductionRecomposed)/float64(textversionstest.ProductionRecomposeSample)
	if math.Abs(share-want) > 0.02 {
		t.Errorf("%d of the fixture's %d issue rows naming a spec version with a vector do not recompose (%.1f %%); production's share is %.1f %%, and the fixture must stand within 2 points",
			apart, named, 100*share, 100*want)
	}
	t.Logf("the fixture: %d of %d issue rows naming a spec version with a vector do not recompose (%.1f %%; production %.1f %%)", apart, named, 100*share, 100*want)
}

// ruleRow is an issue row of the keyword table read against the rule: its key, whether it is its
// issue's latest version, the spec version it names, its mark ("" for none), the rule's decision
// for it from its whole vector as main writes it (issue_search_vector), whether it holds that
// whole vector or the narrowed one, and the lexemes of the whole vector and of its spec version's.
type ruleRow struct {
	id                          string
	seq                         int32
	startedAt                   time.Time
	latest                      bool
	artifact                    string
	number                      int
	mark, expected              string
	storedWhole, storedNarrowed bool
	wholeLexemes, specLexemes   int
}

// issueRowsUnderTheRule reads every issue row of the keyword table against the rule, in the key's
// order. The rule is written here again over issue_search_vector, apart from the pass's statement:
// 'version' where the whole vector equals ts_filter(whole, '{a}') || setweight(av.search, 'C')
// and the two parts come to less than 1,000,000 bytes, 'row' elsewhere, and null where the spec
// version has markdown and no vector.
func issueRowsUnderTheRule(t *testing.T, database *store.Store) []ruleRow {
	t.Helper()
	rows, err := database.Pool.Query(t.Context(), `
		select v.id, v.event_seq, v.started_at,
		       not exists (select from search_text_versions n where n.kind = 'issue' and n.id = v.id and n.event_seq > v.event_seq),
		       coalesce(v.spec_artifact_id::text, ''), coalesce(v.spec_version, 0), coalesce(s.spec_vector, ''),
		       coalesce(case when av.markdown is null then 'row'
		                     when av.search is null then null
		                     when length(av.search) = 0 or pg_column_size(p.head) + pg_column_size(p.spec) >= 1000000 then 'row'
		                     when e.whole = (p.head || p.spec) then 'version'
		                     else 'row' end, ''),
		       v.search = e.whole,
		       coalesce(case when av.search is not null and pg_column_size(p.head) + pg_column_size(p.spec) < 1000000
		                     then v.search = (p.head || strip(av.search)) end, false),
		       length(e.whole), coalesce(length(av.search), 0)
		  from search_text_versions v
		  left join artifact_versions av on av.artifact_id = v.spec_artifact_id and av.number = v.spec_version
		  left join search_text_versions_spec s on s.id = v.id and s.event_seq = v.event_seq
		  cross join lateral (select issue_search_vector(v.id, v.body, av.markdown) as whole offset 0) e
		  cross join lateral (select ts_filter(e.whole, '{a}') as head, setweight(av.search, 'C') as spec offset 0) p
		 where v.kind = 'issue'
		 order by v.id, v.event_seq`)
	if err != nil {
		t.Fatalf("read the issue rows against the rule: %v", err)
	}
	read, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (ruleRow, error) {
		var r ruleRow
		err := row.Scan(&r.id, &r.seq, &r.startedAt, &r.latest, &r.artifact, &r.number, &r.mark, &r.expected,
			&r.storedWhole, &r.storedNarrowed, &r.wholeLexemes, &r.specLexemes)
		return r, err
	})
	if err != nil {
		t.Fatalf("read the issue rows against the rule: %v", err)
	}
	if len(read) == 0 {
		t.Fatal("the keyword table holds no issue row")
	}
	return read
}

// requireMarksNameIssueRows fails the test for a mark of search_text_versions_spec that names no
// issue row of the keyword table: one that names a row of a comment, a message or an ask, or none.
func requireMarksNameIssueRows(t *testing.T, database *store.Store) {
	t.Helper()
	var issues, posts, none int
	if err := database.Pool.QueryRow(t.Context(), `
		select count(*) filter (where v.kind = 'issue'), count(*) filter (where v.kind <> 'issue'), count(*) filter (where v.kind is null)
		  from search_text_versions_spec s
		  left join search_text_versions v on v.id = s.id and v.event_seq = s.event_seq`).Scan(&issues, &posts, &none); err != nil {
		t.Fatalf("read what the marks name: %v", err)
	}
	if issues == 0 || posts != 0 || none != 0 {
		t.Fatalf("search_text_versions_spec holds %d marks of issue rows, %d of post rows and %d of no row; want issue rows' marks alone, at least one", issues, posts, none)
	}
}

// requireTheRelationGivesTheWholeVector holds the relation at row's start, a cut at which row's
// version holds, to answering row's whole vector as main writes it as its search, and its stored,
// narrowed vector as its match_search.
func requireTheRelationGivesTheWholeVector(t *testing.T, database *store.Store, row ruleRow) {
	t.Helper()
	var whole, stored bool
	if err := database.Pool.QueryRow(t.Context(), `
		select r.search = (select issue_search_vector(v.id, v.body, av.markdown)
		                     from search_text_versions v
		                     left join artifact_versions av on av.artifact_id = v.spec_artifact_id and av.number = v.spec_version
		                    where v.kind = 'issue' and v.id = $1 and v.event_seq = $2),
		       r.match_search = (select v.search from search_text_versions v where v.kind = 'issue' and v.id = $1 and v.event_seq = $2)
		  from `+store.TextVersions{Cut: row.startedAt}.SQL()+` r
		 where r.kind = 'issue' and r.id = $1 and r.event_seq = $2`, row.id, row.seq).Scan(&whole, &stored); err != nil {
		t.Fatalf("read %s/%d through the relation at its start, %s: %v", row.id, row.seq, row.startedAt, err)
	}
	if !whole || !stored {
		t.Errorf("at %s the relation answers %s/%d with its whole vector as search: %t, and its stored vector as match_search: %t; want both",
			row.startedAt, row.id, row.seq, whole, stored)
	}
}

// countMarks counts the rows of search_text_versions_spec.
func countMarks(t *testing.T, database *store.Store) int {
	t.Helper()
	var marks int
	if err := database.Pool.QueryRow(t.Context(), `select count(*) from search_text_versions_spec`).Scan(&marks); err != nil {
		t.Fatalf("count the keyword table's marks: %v", err)
	}
	return marks
}
