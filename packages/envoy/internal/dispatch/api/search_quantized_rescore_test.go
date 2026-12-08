package api

import (
	"context"
	"strconv"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/sjawhar/envoy/internal/dispatch/embed"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/explaintest"
)

// A Hamming-nearest row need not be cosine-nearest. Keep both inside a full binary walk and
// require the production candidate builder to put the exact-cosine winner first without
// running its whole-kind fallback. Random background vectors only fill the walk, not the oracle.
func TestMeaningFullBinaryWalkRescoresByExactCosine(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	ctx := context.Background()
	query, nearest, misleading := make([]float32, embed.Dimension), make([]float32, embed.Dimension), make([]float32, embed.Dimension)
	for n := range query {
		query[n] = 1
		nearest[n] = 1
		misleading[n] = 0.0001
	}
	nearest[0] = -0.001
	misleading[0] = 1
	ids := []string{"cosine-nearest", "hamming-nearest"}
	literals := []string{embed.Literal(nearest), embed.Literal(misleading)}
	for n := range searchMeaningMinCandidates + 100 {
		id := "rescore-background-" + strconv.Itoa(n)
		ids = append(ids, id)
		literals = append(literals, embed.Literal(asOfSyntheticQueryVector(id)))
	}
	if _, err := database.Pool.Exec(ctx, `insert into embeddings(kind,id,text_snapshot,content_hash,model,embedding)
 select 'issue',id,'test','test','quantized-test',vector::vector from unnest($1::text[],$2::text[]) v(id,vector)`, ids, literals); err != nil {
		t.Fatal(err)
	}
	var binaryFirst string
	if err := database.Pool.QueryRow(ctx, `select id from embeddings where kind='issue' and embedding is not null and model='quantized-test' order by binary_quantize(embedding)::bit(1536) <~> binary_quantize($1::vector)::bit(1536) limit 1`, embed.Literal(query)).Scan(&binaryFirst); err != nil {
		t.Fatal(err)
	}
	if binaryFirst != "hamming-nearest" {
		t.Fatalf("negative control's binary winner=%q, want hamming-nearest", binaryFirst)
	}
	statement := "with " + searchMeaningCandidatesFor("measured", "e.id", ` from embeddings e where e.kind='issue' and e.embedding is not null and e.model='quantized-test'`, "100", "$1::vector") + "last as (select 1) select id,distance from measured_candidates order by distance,id"
	settings := append(searchScanSettings(searchMeaningScan, searchStatementBound), searchPlanSettings...)
	var got []string
	runSearchStatement(t, ctx, database, statement, []any{embed.Literal(query)}, settings, func(row pgx.CollectableRow) error {
		var id string
		var distance float64
		if err := row.Scan(&id, &distance); err != nil {
			return err
		}
		got = append(got, id)
		return nil
	})
	var exact string
	if err := database.Pool.QueryRow(ctx, `select id from embeddings where kind='issue' and model='quantized-test' order by (embedding <=> $1::vector)+0 limit 1`, embed.Literal(query)).Scan(&exact); err != nil {
		t.Fatal(err)
	}
	if len(got) != 100 || got[0] != exact || exact != "cosine-nearest" {
		t.Fatalf("candidates=%d first=%q exact=%q", len(got), got, exact)
	}
	var raw []byte
	runSearchStatement(t, ctx, database, "explain (analyze,format json) "+statement, []any{embed.Literal(query)}, settings, func(row pgx.CollectableRow) error { return row.Scan(&raw) })
	full := false
	walked := false
	for _, node := range explaintest.Nodes(t, explaintest.OnePlan(t, raw)) {
		if node.SubplanName == "CTE measured_walk" && node.Rows == float64(searchMeaningMinCandidates) && node.Loops == 1 {
			full = true
		}
		if node.Index == searchMeaningArmIndexes["issue"] && node.Loops > 0 {
			walked = true
		}
		if node.Relation == "embeddings" && node.Index != searchMeaningArmIndexes["issue"] && node.Type != "Tid Scan" && node.Loops > 0 {
			t.Errorf("full walk ran a whole-kind fallback: %s", node.String())
		}
	}
	if !full || !walked {
		t.Fatalf("full=%v walked=%v; no full binary-index control:\n%s", full, walked, raw)
	}
}
