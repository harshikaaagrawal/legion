package api

import (
	"testing"

	"github.com/sjawhar/envoy/internal/explaintest"
)

func TestMeaningArmAccountingFollowsTransitiveCTEsOnce(t *testing.T) {
	t.Parallel()
	nodes := []explaintest.Node{
		{Type: "Result", Parent: -1},
		{Type: "Seq Scan", Relation: "embeddings", Parent: 0, SubplanName: "CTE seed", SharedHitBlocks: 7},
		{Type: "Result", Parent: 0, SubplanName: "CTE scored", SharedHitBlocks: 17},
		{Type: "CTE Scan", CTE: "seed", Parent: 2},
		{Type: "CTE Scan", CTE: "seed", Parent: 2},
		{Type: "CTE Scan", CTE: "scored", Parent: 0, SharedHitBlocks: 17},
	}
	tree := searchPlanTree{nodes: nodes, children: explaintest.Children(nodes)}
	// The old physical-subtree probe cannot see the real embedding walk in this fixture.
	if old := explaintest.Subtree(nodes, 5); len(old) != 1 || old[0] != 5 {
		t.Fatalf("blind-probe control did not isolate its consumer: %v", old)
	}
	got := tree.subtreeWithCTEs(t, 5)
	seen := map[int]int{}
	for _, at := range got {
		seen[at]++
	}
	if len(got) != 5 || got[0] != 5 || seen[1] != 1 || seen[2] != 1 || seen[3] != 1 || seen[4] != 1 {
		t.Fatalf("CTE dependencies=%v, want one consumer and each transitive provider once", got)
	}
	if nodes[got[0]].SharedHitBlocks != 17 {
		t.Fatal("the inclusive consumer buffer count was replaced by a provider's")
	}
}
