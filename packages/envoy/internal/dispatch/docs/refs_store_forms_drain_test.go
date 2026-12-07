package docs

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/store"
)

// storeFormsRisk is the id of a risk the texts of these tests cite by its store address,
// `dispatch://risk/<uuid>`, which the release before reads as no reference.
const storeFormsRisk = "6f1d2c3b-4a5e-4f60-8172-93a4b5c6d7e8"

// storeFormsOwedRows is every row of the store forms queue as "kind id", with the enqueued_at each
// holds (owedRowsOf).
func storeFormsOwedRows(t *testing.T, database *store.Store) map[string]time.Time {
	t.Helper()
	return owedRowsOf(t, database, "refs_store_forms_owed")
}

// The release before this one reads `dispatch://risk/<uuid>` as no reference. Having indexed a
// comment and a document that hold one without its edge, it settles their rows of the forms queue
// and clears the rows that settle relayed into the decisions forms queue, so neither queue owes
// them; the relay into the store forms queue (migration 20261206140100) does. One tick of the forms
// duty, with the drains the duty runs, indexes both from that queue with this build's grammar: the
// risk's edge is written to the comment, to the document and to the document's block that holds
// the address, and no queue is left owing either.
func TestTheFormsDutyRestoresWhatTheReleaseBeforeIndexedAwayFromTheStoreFormsQueue(t *testing.T) {
	t.Parallel()
	database, service := blockIndexService(t)
	ctx := context.Background()
	address := "dispatch://risk/" + storeFormsRisk
	comment := createRawComment(t, database, "The risk: "+address+".")
	notes := createIndexedNotes(t, database, service, "The risk: "+address+".\n")
	for _, statement := range []string{`delete from refs_forms_owed`, `delete from refs_decisions_forms_owed`} {
		if _, err := database.Pool.Exec(ctx, statement); err != nil {
			t.Fatalf("settle the forms queue as the release before does (%s): %v", statement, err)
		}
	}
	if forms, decisions := formsOwedRows(t, database), decisionsFormsOwedRows(t, database); len(forms) != 0 || len(decisions) != 0 {
		t.Fatalf("the forms queue holds %v and the decisions queue %v after the release before's settle, want both empty", forms, decisions)
	}
	owed := storeFormsOwedRows(t, database)
	if len(owed) != 2 || owed["comment "+comment].IsZero() || owed["artifact "+notes].IsZero() {
		t.Fatalf("the store forms queue holds %v after the release before's settle, want the comment and the document", owed)
	}

	wait := service.refsFormsTick(ctx, newFormsDrains())

	if wait != BlockIndexReconcileInterval {
		t.Fatalf("the tick asks to wait %v, want the interval %v: no queue was full", wait, BlockIndexReconcileInterval)
	}
	assertRef(t, database, "comment", comment, "risk", storeFormsRisk, refsGrammarWritten)
	assertRef(t, database, "artifact", notes, "risk", storeFormsRisk, refsGrammarWritten)
	holder := holderOf(t, service, notes, address)
	if !slices.ContainsFunc(blockPairsOf(t, database, notes), func(pair blockPair) bool {
		return pair.BlockID == holder && pair.ToKind == "risk" && pair.ToID == storeFormsRisk
	}) {
		t.Fatalf("the document's blocks hold %#v, want block %s citing the risk", blockPairsOf(t, database, notes), holder)
	}
	for queue, owed := range map[string]map[string]time.Time{
		"refs_forms_owed":           formsOwedRows(t, database),
		"refs_store_forms_owed":     storeFormsOwedRows(t, database),
		"refs_decisions_forms_owed": decisionsFormsOwedRows(t, database),
	} {
		if len(owed) != 0 {
			t.Fatalf("%s holds %v after the tick, want it empty", queue, owed)
		}
	}
}
