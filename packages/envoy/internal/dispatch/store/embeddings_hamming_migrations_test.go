package store

import (
	"context"
	"strings"
	"testing"
)

func TestCensusAdmitsTheBinaryMeaningIndexesAtAnyTableSize(t *testing.T) {
	t.Parallel()
	versions := []int{20261208053139, 20261208053140, 20261208053141, 20261208053142, 20261208053143}
	_, entries := indexCensus(t, "embeddings", 20261206023337, 20261208053143, versions...)
	for _, version := range versions {
		entry := entries[version]
		if len(entry.Refusals) != 0 || !entry.ConcurrentIndex {
			t.Errorf("%s: refusals %q, concurrent %v", entry.Migration.Name, entry.Refusals, entry.ConcurrentIndex)
		}
	}
}

// The five binary graphs stand valid beside the four float graphs, which this release keeps so a
// binary of the release before it, during a rollout or after a rollback, still walks the float
// graph its meaning statements order by. The next release drops them.
func TestBinaryMeaningMigrationsBuildAGraphPerKindBesideTheFloatGraphs(t *testing.T) {
	t.Parallel()
	db := openMigratedTestStore(t, 20261208053143)
	ctx := context.Background()
	for _, kind := range []string{"issue", "document_block", "comment_block", "ask_part", "message_block"} {
		var valid bool
		var definition string
		if err := db.Pool.QueryRow(ctx, `select i.indisvalid, pg_get_indexdef(i.indexrelid) from pg_index i where i.indexrelid=to_regclass($1)`, "embeddings_hamming_"+kind).Scan(&valid, &definition); err != nil {
			t.Fatal(err)
		}
		if !valid || !strings.Contains(definition, "binary_quantize(embedding)") || !strings.Contains(definition, "bit(1536)") || !strings.Contains(definition, "bit_hamming_ops") || !strings.Contains(definition, "'"+kind+"'") {
			t.Errorf("invalid binary graph: valid=%v, %s", valid, definition)
		}
	}
	var floatGraphs int
	if err := db.Pool.QueryRow(ctx, `select count(*) from pg_index i where i.indisvalid and i.indexrelid = any(array[
		to_regclass('embeddings_cosine'), to_regclass('embeddings_cosine_issue'),
		to_regclass('embeddings_cosine_ask_part'), to_regclass('embeddings_cosine_message_block')])`).Scan(&floatGraphs); err != nil {
		t.Fatal(err)
	}
	if floatGraphs != 4 {
		t.Errorf("%d of the four float graphs stand valid, want all four for a binary of the release before this one", floatGraphs)
	}
}
