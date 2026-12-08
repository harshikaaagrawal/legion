package main

import (
	"context"
	"slices"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
)

// TestHNSWIndexesNamesEveryHNSWIndexTheMigrationsBuild holds hnswIndexes to the HNSW indexes of
// embeddings that a database carrying every migration holds, in both directions. A migrated index
// the list leaves out stands while writeEmbeddings writes, so each vector is one per-row insertion
// into it. A listed index the migrated database does not hold is one the seed builds after its
// writes, so the seeded database holds a graph that a deployed one does not.
func TestHNSWIndexesNamesEveryHNSWIndexTheMigrationsBuild(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	rows, err := database.Pool.Query(context.Background(),
		`select indexname from pg_indexes where tablename = 'embeddings' and indexdef ilike '%using hnsw%' order by indexname`)
	if err != nil {
		t.Fatalf("read the HNSW indexes of embeddings: %v", err)
	}
	migrated, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatalf("read the HNSW indexes of embeddings: %v", err)
	}
	if len(migrated) == 0 {
		t.Fatal("the migrated database holds no HNSW index of embeddings, so the comparison would decide nothing")
	}
	listed := make([]string, 0, len(hnswIndexes))
	for _, index := range hnswIndexes {
		listed = append(listed, index.name)
	}
	for _, name := range migrated {
		if !slices.Contains(listed, name) {
			t.Errorf("the migrations build the HNSW index %s, which hnswIndexes does not name: the seed's writes insert into it one row at a time", name)
		}
	}
	for _, name := range listed {
		if !slices.Contains(migrated, name) {
			t.Errorf("hnswIndexes names %s, which the migrated database does not hold: the seed would build an index the schema does not have", name)
		}
	}
}
