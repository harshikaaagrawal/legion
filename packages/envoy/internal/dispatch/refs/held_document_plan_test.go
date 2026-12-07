package refs

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/graphstore"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/explaintest"
)

// heldDocumentPlanBlocks is how many blocks the document under test holds in the store: a plan
// that reads graph_nodes again for each member reads it that many times, which is what the
// check counts, and the control, which runs that plan, still finishes in a second.
const heldDocumentPlanBlocks = 1000

// TestTheHeldDocumentReadProbesEachMembersNodeOnce explains heldDocumentBlocks, the store's
// statement of a document that a stale block index pass reads, over a document of
// heldDocumentPlanBlocks block nodes, each a member of the document and stating one link, with
// graph_nodes and graph_tuples analyzed while they held the migrations' seed rows alone: the
// planner then counts no block node and no membership, as it does for a document whose blocks
// the statistics have not reached yet. The blocks are written in the explaining transaction,
// before the read, by the store's own writer (graphstore.QueueWrite). With hash and merge joins
// off, under each plan-cache mode the plan must read each member's node by its own key through
// graph_nodes_pkey, once (explaintest.UnprobedReads, the check explaintest.RequireEachRowProbedOnce
// makes).
//
// The statement is the one the read sends, with the arguments it binds (explaintest.RecordedTx).
// The control is that statement with its join to graph_nodes as it stood before
// (heldDocumentJoinBefore), which the planner served with `kind = 'block'` for the index's
// condition, reading every block node again for each member: it must plan and run, and the check
// must fail on it under both modes.
//
// Each claim under each of explaintest.PlanCacheModes is a parallel subtest, so none explains the
// seed and a statement under more than one mode. The statement the read sends is read once, off
// the test's own store, and the control is made from it once: "the read under <mode>" holds the
// read to the check under that mode, with the parts explaintest.RequireEachRowProbedOnce is made
// of, and "the control under <mode>" holds the control to planning and running under that mode
// (explaintest.ExplainAfter) and to failing the check there (explaintest.UnprobedReads), as
// explaintest.RequireTheCheckFails does under every mode. The read under the first mode runs on
// the test's own store; every other subtest opens a store of its own, analyzed as above, since the
// seeds of two transactions insert the same keys and the second would wait on the first. Each
// subtest reads the keys of its own store's indexes. The seed is recorded once, as
// explaintest.BatchedBy runs nothing.
func TestTheHeldDocumentReadProbesEachMembersNodeOnce(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	const refKey, cause = "PLAN-1/spec", int64(9900001)
	at := time.Date(2026, 11, 19, 0, 0, 0, 0, time.UTC)
	who := model.Actor{Kind: "user", ID: "alice"}
	nodes := make([]graphstore.Node, 0, heldDocumentPlanBlocks)
	tuples := make([]graphstore.Tuple, 0, 2*heldDocumentPlanBlocks)
	for index := range heldDocumentPlanBlocks {
		address := blockNodeAddress(refKey, fmt.Sprintf("b%05d", index))
		node := blockNode(address, IndexedVersion{RefKey: refKey, Writer: who}, at, graphstore.StateLive, BlockSupertag, false)
		node.SourceEvent = cause
		nodes = append(nodes, node)
		tuples = append(tuples,
			graphstore.Tuple{
				FromKind: BlockNodeKind, FromID: address, Kind: TupleInDocument, ToKind: "artifact", ToID: refKey,
				At: at, Who: who, SourceEvent: cause, Asserted: true,
			},
			graphstore.Tuple{
				FromKind: BlockNodeKind, FromID: address, Kind: "mentions", ToKind: "issue", ToID: "PLAN-2",
				At: at, Who: who, SourceEvent: cause, Asserted: true,
			})
	}
	seed := explaintest.BatchedBy(t, func(tx pgx.Tx) error {
		return store.RunWrite(ctx, tx, func(b *store.WriteBatch) error {
			graphstore.QueueWrite(b, nodes, tuples)
			return nil
		})
	})
	keyed := map[string]string{"graph_nodes": "graph_nodes_pkey", "graph_tuples": explaintest.AnyIndex}

	// open is a store of t's own with graph_nodes and graph_tuples analyzed while they hold the
	// migrations' seed rows alone, and the keys of its indexes.
	open := func(t *testing.T) (*store.Store, *explaintest.IndexKeys) {
		t.Helper()
		database := storetest.Open(t)
		analyzeRelations(t, database, "graph_nodes", "graph_tuples")
		return database, explaintest.NewIndexKeys(database.Pool)
	}
	database, keys := open(t)
	read := heldDocumentStatement(t, ctx, database, seed, refKey)
	control := explaintest.Statement{SQL: explaintest.Spliced(t, read.SQL, heldDocumentJoinBefore...), Args: read.Args}

	for index, mode := range explaintest.PlanCacheModes {
		t.Run("the read under "+mode, func(t *testing.T) {
			t.Parallel()
			database, keys := database, keys
			if index > 0 {
				database, keys = open(t)
			}
			const name = "the held document read"
			forbidden, allowed := explaintest.UnprobedReads(t, keys, explaintest.ExplainAfter(t, ctx, database.Pool, seed, read, mode, "json"), keyed)
			if len(forbidden) > 0 {
				t.Errorf("%s under %s reads its batch more than once or a table other than by its key:\n  %s\nplan:\n%s",
					name, mode, strings.Join(forbidden, "\n  "), explaintest.ExplainAfter(t, ctx, database.Pool, seed, read, mode, "text"))
				return
			}
			t.Logf("%s under %s probes each row of its batch once:\n  %s", name, mode, strings.Join(allowed, "\n  "))
		})
	}
	for _, mode := range explaintest.PlanCacheModes {
		t.Run("the control under "+mode, func(t *testing.T) {
			t.Parallel()
			database, keys := open(t)
			const name = "the held document read as it stood"
			forbidden, _ := explaintest.UnprobedReads(t, keys, explaintest.ExplainAfter(t, ctx, database.Pool, seed, control, mode, "json"), keyed)
			if len(forbidden) == 0 {
				t.Errorf("%s, the control, passes the check under %s, so the check cannot tell a quadratic plan from this one:\n%s",
					name, mode, explaintest.ExplainAfter(t, ctx, database.Pool, seed, control, mode, "text"))
				return
			}
			t.Logf("%s under %s plans and fails the check, as the control must:\n  %s", name, mode, strings.Join(forbidden, "\n  "))
		})
	}
}

// heldDocumentStatement runs heldDocumentBlocks over refKey after seed, in a transaction it rolls
// back, holds its answer to every block the seed wrote, and answers the statement it sent.
func heldDocumentStatement(t *testing.T, ctx context.Context, database *store.Store, seed []explaintest.Statement, refKey string) explaintest.Statement {
	t.Helper()
	tx, err := database.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin the read: %v", err)
	}
	defer tx.Rollback(ctx)
	for _, statement := range seed {
		if _, err := tx.Exec(ctx, statement.SQL, statement.Args...); err != nil {
			t.Fatalf("seed the document's blocks: %v", err)
		}
	}
	recorded := &explaintest.RecordedTx{Tx: tx}
	held, err := heldDocumentBlocks(ctx, recorded, refKey)
	if err != nil {
		t.Fatalf("read what the store states of %s: %v", refKey, err)
	}
	if len(held) != heldDocumentPlanBlocks {
		t.Fatalf("the read answered %d blocks of %s, want the %d the seed wrote", len(held), refKey, heldDocumentPlanBlocks)
	}
	return recorded.Holding(t, "'"+TupleInDocument+"'")
}

// heldDocumentJoinBefore is heldDocumentBlocks' join to graph_nodes as it stood before
// its probe, written with the constants the read is written with, put back into the statement
// the read sends now in place of its probe of each member's node and of the test of that node's
// state after it: the members joined to graph_nodes plainly, under that same test.
var heldDocumentJoinBefore = []explaintest.Part{
	{
		Name: "the join to graph_nodes", Opens: "cross join lateral (", Closes: "left join lateral (",
		Text: "join graph_nodes n on n.kind = '" + BlockNodeKind + "' and n.id = member.id\n\t\t\tand n.state <> '" +
			graphstore.StateGone + "'\n\t\t",
	},
	{Name: "the test of each member's state", Opens: "where node.state <> ", Closes: "order by member.id"},
}
