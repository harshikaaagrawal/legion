package refs

import (
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// storeFormsRisk is the id of a risk the comment of these tests cites by its store address,
// `dispatch://risk/<uuid>`, which the release before reads as no reference and this build reads
// as an edge to the risk.
const storeFormsRisk = "6f1d2c3b-4a5e-4f60-8172-93a4b5c6d7e8"

// settleAsTheReleaseBeforeDoes runs, for the source kind id, the two statements the release before
// settles a text with once it has indexed the text itself (its queueSettleSourceOwed): the delete
// of the source's rows of the whole grammar's queue and of the forms queue, and after it the delete
// of its rows of the Decisions page's two queues, which clears what the first relayed there.
func settleAsTheReleaseBeforeDoes(t *testing.T, tx pgx.Tx, kind, id string) {
	t.Helper()
	execAll(t, tx, []any{kind, id}, `
		with grammar as (delete from refs_grammar_owed where kind = $1 and id = $2::uuid)
		delete from refs_forms_owed where kind = $1 and id = $2::uuid`, `
		with seed as (delete from refs_decisions_forms_seed_owed where kind = $1 and id = $2::uuid)
		delete from refs_decisions_forms_owed where kind = $1 and id = $2::uuid`)
}

// The release before this one reads `dispatch://risk/<uuid>` as no reference. Its re-index of a
// comment that holds one deletes the risk's edge from the comment and from its block, which owes
// the forms queue the comment, and in the same transaction settles that row and clears the row its
// relay wrote into the decisions forms queue. Only the relay into the store forms queue (migration
// 20261206140100) says the comment was indexed without the edge, and that release clears nothing
// there, so the comment stays owed in it. A write of this build, which indexes the whole text and
// clears the relayed row in a statement after the delete that relays it, writes the edge back and
// leaves nothing owed, and so does the drain of the store forms queue.
func TestAnOlderBuildsSettleLeavesTheTextOwedInTheStoreFormsQueue(t *testing.T) {
	t.Parallel()
	tx := formsOwedFixture(t)
	body := "The risk: dispatch://risk/" + storeFormsRisk + "."
	comment := insertIndexedItem(t, tx, ItemComment, "CORE-1", body)
	cited := []string{"risk " + storeFormsRisk}
	if edges := edgesFrom(t, tx, "comment", comment); !slices.Equal(edges, cited) {
		t.Fatalf("this build's index of the comment wrote the edges %v, want %v", edges, cited)
	}
	blocks := blockEdgesOf(t, tx, "comment_block_refs", "comment_id", comment)
	if len(blocks) != 1 {
		t.Fatalf("this build's index of the comment wrote the block edges %v, want one", blocks)
	}
	if owed := formsOwed(t, tx); len(owed) != 0 {
		t.Fatalf("the forms queue holds %v after this build's write, want it empty", owed)
	}
	requireNoRelayedFormsOwed(t, tx, "after this build's write, whose own settle relayed the comment")

	indexAsTheReleaseBeforeDoes := func() {
		t.Helper()
		execAll(t, tx, []any{comment},
			`delete from refs where from_kind = 'comment' and from_id = $1`,
			`delete from comment_block_refs where comment_id = $1::uuid`)
		if owed := formsOwed(t, tx); !slices.Equal(owed, []string{"comment " + comment}) {
			t.Fatalf("the release before's deletes owe the forms queue %v, want the comment", owed)
		}
		settleAsTheReleaseBeforeDoes(t, tx, "comment", comment)
		if edges := edgesFrom(t, tx, "comment", comment); len(edges) != 0 {
			t.Fatalf("the comment holds the edges %v after the release before indexed it, want none", edges)
		}
		if owed := formsOwed(t, tx); len(owed) != 0 {
			t.Fatalf("the forms queue holds %v after the release before settled its row, want it empty", owed)
		}
		if owed := decisionsFormsOwed(t, tx); len(owed) != 0 {
			t.Fatalf("the decisions forms queue holds %v after the release before cleared its row, want it empty", owed)
		}
		if owed := storeFormsOwed(t, tx); !slices.Equal(owed, []string{"comment " + comment}) {
			t.Fatalf("the store forms queue holds %v after the release before indexed the comment, want the comment owed", owed)
		}
	}
	restored := func(by string) {
		t.Helper()
		if edges := edgesFrom(t, tx, "comment", comment); !slices.Equal(edges, cited) {
			t.Fatalf("%s wrote the edges %v, want %v", by, edges, cited)
		}
		if after := blockEdgesOf(t, tx, "comment_block_refs", "comment_id", comment); !slices.Equal(after, blocks) {
			t.Fatalf("%s wrote the block edges %v, want %v", by, after, blocks)
		}
		if owed := formsOwed(t, tx); len(owed) != 0 {
			t.Fatalf("the forms queue holds %v after %s, want it empty", owed, by)
		}
		requireNoRelayedFormsOwed(t, tx, "after "+by)
	}

	indexAsTheReleaseBeforeDoes()
	indexItemAsAWriteDoes(t, tx, ItemComment, comment, body, testOrigins, time.Now())
	restored("a write of this build")

	indexAsTheReleaseBeforeDoes()
	drainOwedFrom(t, tx, RefsStoreFormsOwed, "comment", comment)
	restored("the drain of the store forms queue")
}
