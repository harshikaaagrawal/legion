package docs

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/graphcensus"
	"github.com/sjawhar/envoy/internal/dispatch/graphstore"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
	"github.com/sjawhar/envoy/internal/dispatch/store"
)

// The readers of a document's debt marks on document_block_versions (a null version,
// store_owed_at and store_owed_rule) that list, count or excuse a document's owed work leave a
// retired document out (artifact_retirements, RetireDocument): it takes no new version
// (retiredWriteRefusal), the graph backfill, rebuild-refs and its settlement write none of its
// rows, and the block index's owed pass is to leave it too, so what its marks say it
// owes is no work a pass is to do. The tests below hold three of them to that: the Decisions
// step's probe of an owed index (recountOwed), the store census's owed tests (graphcensus'
// typedNodeOwed, typedRowOwed, storeOnlyRead and danglingRead), and the restore's finder
// (graphcensus.ReadRestoreWork), which the Decisions step counts. Each sets a live document with
// the same marks and the same shapes beside the retired one, so what the live twin reads says the
// reader ran over the shape, and what the retired document reads is the retirement's.

// A Decisions step that counted zero keeps its cached zero while the only debt marks that stand
// are a retired document's: its probe of whether a document owes its block index (recountOwed)
// leaves a retired document out, whose debt the block index's owed pass is to leave unpaid,
// and counting it would read the count again on every tick for as long as the
// document stands.
//
// A document of CORE-1 is retired while its block index stands at its version, and a step counts
// zero. The document's row of document_block_versions then takes every debt mark - a null
// version, store_owed_at and store_owed_rule - with no event, and the same step's next count keeps
// the zero it cached, counts nothing again (the count it holds is the one it cached) and records
// no index owed (countedIndexOwed). A live document with the same marks then makes it count again,
// so the probe reads the shape and its want of a count is the retirement's. With the retirement
// test taken out of recountOwed's probe, the retired document's marks make the step count again.
func TestTheDecisionsStepKeepsItsZeroWhileOnlyARetiredDocumentHoldsDebtMarks(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	database, _ := blockIndexService(t)
	retired := markableDocument(t, database, "owing-retired")
	if _, err := database.Pool.Exec(ctx, `update document_block_versions set version = 1 where artifact_id = $1`, retired); err != nil {
		t.Fatalf("stand the block index of %s at version 1: %v", retired, err)
	}
	retireCommitted(t, database, retired)
	step := NewDecisionStep(database, "", nil)
	if err := step.recountOwed(ctx, false); err != nil {
		t.Fatalf("count before the marks: %v", err)
	}
	counted := step.Owed()
	if counted == nil || counted.Total != 0 || step.recount || step.countedIndexOwed {
		t.Fatalf("before the marks the cached count is %+v (recount %t, index owed %t), want a standing zero",
			counted, step.recount, step.countedIndexOwed)
	}

	setDebtMarks(t, database, retired, true)
	if err := step.recountOwed(ctx, false); err != nil {
		t.Fatalf("count with the retired document's marks standing: %v", err)
	}
	if step.Owed() != counted || step.countedIndexOwed {
		t.Errorf("with only a retired document's debt marks standing the step holds %+v (the zero it cached: %t, index owed %t), want its cached zero kept and no index owed",
			step.Owed(), step.Owed() == counted, step.countedIndexOwed)
	}

	live := markableDocument(t, database, "owing-live")
	setDebtMarks(t, database, live, true)
	if err := step.recountOwed(ctx, false); err != nil {
		t.Fatalf("count with the live twin's marks standing: %v", err)
	}
	if step.Owed() == counted || !step.countedIndexOwed {
		t.Fatalf("with a live document's debt marks standing the step holds the count it cached (index owed %t), want it counted again: the probe never read the shape, so this test proves nothing",
			step.countedIndexOwed)
	}
}

// The store census (`census --store`) excuses no difference of a retired document by its debt
// marks: each of its owed tests excuses a difference of a document whose block index is owed,
// whose rows the index will write or delete, and leaves a retired document out, whose index the
// block index's owed pass is to leave undone, so its difference stays as it stands.
//
// Two documents of CORE-1 each hold every debt mark - a null version, store_owed_at and
// store_owed_rule - and the same shapes (writeOwedShapes): a decision node with no row, which
// typedNodeOwed excuses; a row naming a decision the store holds gone, which typedRowOwed
// excuses; a moved_to whose chain ends at a block address of the document no row holds, which
// storeOnlyRead's owing arm counts left out rather than unresolved; and a comment's citation of
// that moved_to's near end, a target that resolves to no block, which danglingRead excuses. One
// of them is then retired. The census excuses each shape of the live twin, and reports each of the
// retired document's: its node and its row as differences of the block kind, its moved_to
// unresolved, and the citation of its address dangling. With the retirement test taken out of any
// one owed test, that test excuses the retired document's shape too.
func TestTheCensusExcusesNoDifferenceOfARetiredDocumentThatHoldsDebtMarks(t *testing.T) {
	t.Parallel()
	database, _ := blockIndexService(t)
	const comment = "11111111-1111-4111-8111-111111111111"
	retired := markableDocument(t, database, "census-retired")
	live := markableDocument(t, database, "census-live")
	for _, document := range []string{retired, live} {
		writeOwedShapes(t, database, document, comment)
		setDebtMarks(t, database, document, true)
	}
	retireCommitted(t, database, retired)
	retiredAt, liveAt := refKeyOf(t, database, retired), refKeyOf(t, database, live)

	report := takeStoreCensus(t, database)

	blocks := censusOfBlocks(t, report)
	for _, owed := range []struct {
		test, cause, at string
		differences     []graphcensus.Difference
	}{
		{"typedNodeOwed", "a live node no row projects", "block %s#decided", blocks.ReportedNodes},
		{"typedRowOwed", "the row names a node the store holds gone", "block %s#removed", blocks.ReportedRows},
	} {
		if at := fmt.Sprintf(owed.at, retiredAt); !slices.Contains(owed.differences, graphcensus.Difference{Cause: owed.cause, At: at}) {
			t.Errorf("the census reads the block kind's differences %+v, want %s under %q: a retired document's debt marks excuse nothing (%s)",
				owed.differences, at, owed.cause, owed.test)
		}
		if at := fmt.Sprintf(owed.at, liveAt); slices.Contains(owed.differences, graphcensus.Difference{Cause: owed.cause, At: at}) {
			t.Errorf("the census reads %s under %q, want the live twin's shape excused by its debt marks (%s)", at, owed.cause, owed.test)
		}
	}
	var moved *graphcensus.StoreOnlyReport
	for index := range report.StoreOnly {
		if report.StoreOnly[index].Kind == graphstore.TupleMovedTo {
			moved = &report.StoreOnly[index]
		}
	}
	if moved == nil || moved.Tuples != 2 || moved.Unresolved != 1 || moved.LeftOut != 1 {
		t.Errorf("the census reads the moved_to tuples %+v, want 2 of them, the retired document's unresolved and the live twin's left out (storeOnlyRead)", moved)
	}
	want := []graphcensus.DanglingCitation{{
		Set: graphcensus.DanglingMoved, SourceKind: graphstore.KindComment, SourceID: comment, Target: retiredAt + "#moved",
	}}
	if !slices.Equal(report.Dangling.Citations, want) {
		t.Errorf("the dangling-citation counter counts %+v, want the retired document's target alone %+v, and the live twin's excused (danglingRead)",
			report.Dangling.Citations, want)
	}
}

// The restore's finder (graphcensus.ReadRestoreWork) lists no work whose spec is retired, and the
// Decisions step counts none of it (countDecisionStepOwed, AnswersLeftSpec): the restore reads no
// retired spec (restoreIssueDecisions), so such work is work no restore can do, which the step
// would count as owed on every tick.
//
// DOC-1, DOC-2 and DOC-3 each hold an answered `question` ask whose block left the issue's spec,
// and DOC-4's decisions document holds an ask block, which moves into DOC-4's spec; the finder
// lists the three returns and the move before any spec is retired. DOC-1's spec is then retired
// owing its block index (a null version, beside store_owed_at), and DOC-2's and DOC-4's retired
// with their index standing and the store debt mark store_owed_at on them, while DOC-3's holds the
// same store debt mark and is not retired. The finder lists DOC-3's return alone, and the step
// counts it alone among the answers whose block left their spec. The finder's test of the null
// version (owesBlockIndex) holds DOC-1's back too, so DOC-2's return and DOC-4's move are the
// cases the retirement test decides, one in each branch of the finder: with it taken out of a
// branch, that branch lists its retired spec's work again, and a return so listed is counted.
func TestTheRestoresFinderListsNoWorkOfARetiredSpec(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	spec := func(block string) string {
		return "# Spec\n\n:::ask{#" + block + " urgency=\"med\" multiple=\"false\"}\nWhich build writes the corpus?\n:::\n"
	}
	blocks := []string{"q-owed", "q-marked", "q-live"}
	first := newRestoreIssue(t, spec(blocks[0]))
	issues := []*restoreIssue{first, first.another(2, spec(blocks[1])), first.another(3, spec(blocks[2]))}
	var listed []string
	for index, issue := range issues {
		ask := issue.answer(issue.spec, blocks[index], "The base release.")
		issue.replace(issue.spec, "# Spec\n\nThe corpus.\n")
		listed = append(listed, issue.key+" "+graphcensus.RestoreReturns+" "+ask)
	}
	moving := first.another(4, "# Spec\n\nThe corpus.\n")
	decisions := moving.document("decisions-md", "decisions.md", false, "decisions",
		"# Decisions\n\n## Which build writes the corpus\n\n:::ask{#q-moving urgency=\"low\" multiple=\"false\"}\nWhich build writes the corpus?\n:::\n")
	listed = append(listed, moving.key+" "+graphcensus.RestoreMoves+" "+moving.answer(decisions, "q-moving", "The base release."))
	if work := restoreWorkOf(t, first.database); !slices.Equal(work, listed) {
		t.Fatalf("before any retirement the finder lists %v, want each issue's work %v: this test would prove nothing", work, listed)
	}

	setDebtMarks(t, first.database, issues[0].spec, true)
	for _, marked := range []string{issues[1].spec, issues[2].spec, moving.spec} {
		setDebtMarks(t, first.database, marked, false)
	}
	for _, retired := range []string{issues[0].spec, issues[1].spec, moving.spec} {
		retireCommitted(t, first.database, retired)
	}

	if work := restoreWorkOf(t, first.database); !slices.Equal(work, listed[2:3]) {
		t.Errorf("with the specs of DOC-1, DOC-2 and DOC-4 retired the finder lists %v, want DOC-3's return alone %v", work, listed[2:3])
	}
	if owed, err := countDecisionStepOwed(ctx, first.database.Pool); err != nil || owed.AnswersLeftSpec != 1 {
		t.Errorf("the step counts %+v (%v), want one answer whose block left its spec: DOC-3's", owed, err)
	}
}

// setDebtMarks gives document's row of document_block_versions the marks of a debt of this build:
// store_owed_at, of this build's marking rule (store_owed_rule), and, where versionNull, a null
// version beside it, as oweDocumentIndex marks a document owed an index; where not, the row keeps
// its version, as the backfill's stale mark leaves it.
func setDebtMarks(t *testing.T, database *store.Store, document string, versionNull bool) {
	t.Helper()
	marked, err := database.Pool.Exec(context.Background(), `
		update document_block_versions
		set version = case when $2::boolean then null else version end, store_owed_at = now(), store_owed_rule = $3
		where artifact_id = $1
	`, document, versionNull, refs.BlockIndexMarkingRule)
	if err != nil || marked.RowsAffected() != 1 {
		t.Fatalf("mark %s owed: %d rows (%v), want its one row", document, marked.RowsAffected(), err)
	}
}

// writeOwedShapes writes, in document, each shape a census owed test excuses in a document that
// owes its block index, at the document's address: the decision node #decided, live, with no row
// (typedNodeOwed); the row of block removed, naming the decision node #removed, which the store
// holds gone (typedRowOwed); a moved_to from #moved to #later, a block no row holds, whose far end
// storeOnlyRead follows; and comment's citation of #moved, which resolves to no block through that
// move (danglingRead).
func writeOwedShapes(t *testing.T, database *store.Store, document, comment string) {
	t.Helper()
	ctx := context.Background()
	address := refKeyOf(t, database, document)
	now := time.Now().UTC()
	alice := model.Actor{Kind: "user", ID: "alice"}
	decision := func(block, state string) graphstore.Node {
		return graphstore.Node{
			Kind: refs.BlockNodeKind, ID: address + "#" + block, Supertag: refs.DecisionSupertag,
			Visibility: graphstore.VisibilityProject, State: state, Project: "CORE",
			MadeAt: now, MadeBy: alice, SourceEvent: graphstore.NoEvent,
		}
	}
	if err := pgx.BeginFunc(ctx, database.Pool, func(tx pgx.Tx) error {
		return graphstore.Write(ctx, tx,
			[]graphstore.Node{decision("decided", graphstore.StateLive), decision("removed", graphstore.StateGone)},
			[]graphstore.Tuple{{
				FromKind: refs.BlockNodeKind, FromID: address + "#moved", Kind: graphstore.TupleMovedTo,
				ToKind: refs.BlockNodeKind, ToID: address + "#later",
				At: now, Who: alice, SourceEvent: graphstore.NoEvent, Asserted: true,
			}})
	}); err != nil {
		t.Fatalf("write the store's shapes of %s: %v", address, err)
	}
	if _, err := database.Pool.Exec(ctx, `
		insert into document_blocks (artifact_id, block_id, node_id, node_kind, node_address, type, text_sha256, excerpt,
		                             changed_version, changed_at)
		values ($1::uuid, 'removed', $2, 'block', $2, 'decision', '', 'Keep one.', 1, now())
	`, document, address+"#removed"); err != nil {
		t.Fatalf("write the row of the removed decision of %s: %v", address, err)
	}
	if _, err := database.Pool.Exec(ctx, `
		insert into refs (from_kind, from_id, to_kind, to_id) values ('comment', $1, 'block', $2)
	`, comment, address+"#moved"); err != nil {
		t.Fatalf("cite %s#moved from comment %s: %v", address, comment, err)
	}
}

// restoreWorkOf is the restore's work as the finder reads it now (graphcensus.ReadRestoreWork), in
// its order, each as its issue, its shape and its ask.
func restoreWorkOf(t *testing.T, database *store.Store) []string {
	t.Helper()
	work, err := graphcensus.ReadRestoreWork(context.Background(), database.Pool)
	if err != nil {
		t.Fatalf("read the restore's work: %v", err)
	}
	listed := []string{}
	for _, ask := range work {
		listed = append(listed, ask.Issue+" "+ask.Shape+" "+ask.Ask)
	}
	return listed
}
