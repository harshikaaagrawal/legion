package store

import (
	"context"
	"strings"
	"testing"
)

func TestCensusAdmitsTheBinaryMeaningIndexesAtAnyTableSize(t *testing.T) {
	t.Parallel()
	versions := []int{20261208053139, 20261208053140, 20261208053141, 20261208053142, 20261208053143}
	_, entries := indexCensus(t, "embeddings", 20261206023337, 20261208053147, versions...)
	for _, version := range versions {
		entry := entries[version]
		if len(entry.Refusals) != 0 || !entry.ConcurrentIndex {
			t.Errorf("%s: refusals %q, concurrent %v", entry.Migration.Name, entry.Refusals, entry.ConcurrentIndex)
		}
	}
}

func TestBinaryMeaningMigrationsReplaceAllFloatGraphs(t *testing.T) {
	t.Parallel()
	db := openMigratedTestStore(t, 20261208053147)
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
	var remaining int
	if err := db.Pool.QueryRow(ctx, `select count(*) from pg_indexes where schemaname=current_schema() and indexname=any($1::text[])`, []string{"embeddings_cosine", "embeddings_cosine_issue", "embeddings_cosine_ask_part", "embeddings_cosine_message_block"}).Scan(&remaining); err != nil {
		t.Fatal(err)
	}
	if remaining != 0 {
		t.Errorf("%d unread float graphs still require embedding-write maintenance", remaining)
	}
}
