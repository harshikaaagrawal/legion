package store

import (
	"context"
	"testing"

	"github.com/sjawhar/envoy/internal/pgmigrate"
)

func TestAConcurrentIndexDropResolvesTheHeldEmbeddingsTable(t *testing.T) {
	t.Parallel()
	database := openMigratedTestStore(t, 20261206023337)
	ctx := context.Background()
	if _, err := database.Pool.Exec(ctx, "create index held_drop_control on embeddings(id)"); err != nil {
		t.Fatal(err)
	}
	holder, err := database.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { holder.Rollback(context.Background()) })
	if _, err := holder.Exec(ctx, "lock table embeddings in row exclusive mode"); err != nil {
		t.Fatal(err)
	}
	tables, err := pgmigrate.CensusTables(ctx, database.Pool, "drop index concurrently if exists held_drop_control")
	if err != nil {
		t.Fatal(err)
	}
	if len(tables) != 1 || tables[0].Name != "embeddings" {
		t.Fatalf("concurrent drop resolved %+v; want the embeddings table actually held by the control", tables)
	}
}
