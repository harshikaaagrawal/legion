package api

import (
	"compress/gzip"
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/sjawhar/envoy/internal/dispatch/embed"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/explaintest"
)

// The fixed fixture uses all-MiniLM-L6-v2 revision 1110a243fdf4706b3f48f1d95db1a4f5529b4d41,
// encoding repository Markdown and Go comments with 1200-character pieces and 200 overlap.
// It takes 2400 corpus vectors and 100 held-out queries from the 20,000-window measurement.
// Native 384-dimensional values are stored as float16 to keep the fixture below 2 MiB.
// That storage slightly perturbs the original values; fourfold expansion then preserves the
// decoded vectors' cosine and Hamming order at the database's 1536 dimensions.
// No model or network call runs in this test. The full measurement's minimum recall@20 is
// 0.9795; a 0.0085 regression margin requires at least 0.971 on this fixed smaller corpus.
func TestMeaningRecallOnFixedRealModelVectors(t *testing.T) {
	t.Parallel()
	const threshold = 0.971
	database := storetest.Open(t)
	corpus, queries := realMeaningFixture(t)
	ids, literals := make([]string, len(corpus)), make([]string, len(corpus))
	for i, v := range corpus {
		ids[i] = fmt.Sprint(i)
		literals[i] = embed.Literal(v)
	}
	for _, kind := range []string{"issue", "document_block", "comment_block", "ask_part", "message_block"} {
		if _, err := database.Pool.Exec(t.Context(), `insert into embeddings(kind,id,text_snapshot,content_hash,model,embedding)
   select $1,id,'fixture','fixture','real-model',v::vector from unnest($2::text[],$3::text[]) x(id,v)`, kind, ids, literals); err != nil {
			t.Fatal(err)
		}
	}
	settings := append(searchScanSettings(searchMeaningScan, searchStatementBound), searchPlanSettings...)
	for _, kind := range []string{"issue", "document_block", "comment_block", "ask_part", "message_block"} {
		statement := "with " + searchMeaningCandidatesFor("measured", "e.id", ` from embeddings e where e.kind='`+kind+`' and e.embedding is not null and e.model='real-model'`, "20", "$1::vector") + "last as (select 1) select id from measured_candidates order by distance,id"
		bad := strings.ReplaceAll(statement, searchMeaningCandidateDepth("20"), "20")
		if bad == statement {
			t.Fatal("the undersampling control did not change the actual candidate pool")
		}
		var hits, badHits int
		for qi, q := range queries {
			literal := embed.Literal(q)
			exactRows, err := database.Pool.Query(t.Context(), `select id from embeddings where kind=$2 and model='real-model' order by (embedding <=> $1::vector)+0,id limit 20`, literal, kind)
			if err != nil {
				t.Fatal(err)
			}
			exact := map[string]bool{}
			for exactRows.Next() {
				var id string
				if err := exactRows.Scan(&id); err != nil {
					t.Fatal(err)
				}
				exact[id] = true
			}
			exactRows.Close()
			if len(exact) != 20 {
				t.Fatalf("exact oracle enumerated %d rows, want 20", len(exact))
			}
			for _, side := range []struct {
				sql   string
				total *int
			}{{statement, &hits}, {bad, &badHits}} {
				var count int
				runSearchStatement(t, t.Context(), database, side.sql, []any{literal}, settings, func(row pgx.CollectableRow) error {
					var id string
					if err := row.Scan(&id); err != nil {
						return err
					}
					count++
					if exact[id] {
						*side.total++
					}
					return nil
				})
				if count != 20 {
					t.Fatalf("%s query %d returned %d rows", kind, qi, count)
				}
			}
			if qi == 0 {
				var raw []byte
				runSearchStatement(t, t.Context(), database, "explain (analyze,format json) "+statement, []any{literal}, settings, func(row pgx.CollectableRow) error { return row.Scan(&raw) })
				full, walked := false, false
				for _, node := range explaintest.Nodes(t, explaintest.OnePlan(t, raw)) {
					if node.SubplanName == "CTE measured_walk" && node.Rows == float64(searchMeaningMinCandidates) && node.Loops == 1 {
						full = true
					}
					if node.Index == "embeddings_hamming_"+kind && node.Loops > 0 {
						walked = true
					}
				}
				if !full || !walked {
					t.Fatalf("real-vector probe did not execute a full binary index walk: full=%v walked=%v\n%s", full, walked, raw)
				}
			}
		}
		recall, badRecall := float64(hits)/float64(20*len(queries)), float64(badHits)/float64(20*len(queries))
		// The deliberately inadequate pool must fail the very threshold used for the real pool.
		if badRecall >= threshold {
			t.Errorf("%s: pool=limit control passed: %.4f >= %.4f", kind, badRecall, threshold)
		}
		if recall < threshold {
			t.Errorf("%s recall@20 %.4f < %.4f", kind, recall, threshold)
		}
		t.Logf("%s real-vector recall@20=%.4f; pool=limit control=%.4f; threshold=%.4f", kind, recall, badRecall, threshold)
	}
}

func realMeaningFixture(t *testing.T) ([][]float32, [][]float32) {
	t.Helper()
	f, err := os.Open("testdata/meaning_recall.f16.gz")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	defer gz.Close()
	var header struct {
		Magic                       [4]byte
		Dimensions, Corpus, Queries uint32
	}
	if err := binary.Read(gz, binary.LittleEndian, &header); err != nil {
		t.Fatal(err)
	}
	if string(header.Magic[:]) != "MQV1" || header.Dimensions != 384 || header.Corpus != 2400 || header.Queries != 100 {
		t.Fatalf("unexpected fixture header %+v", header)
	}
	vectors := make([][]float32, int(header.Corpus+header.Queries))
	packed := make([]uint16, header.Dimensions)
	for i := range vectors {
		if err := binary.Read(gz, binary.LittleEndian, packed); err != nil {
			t.Fatal(err)
		}
		v := make([]float32, embed.Dimension)
		for j, bits := range packed {
			exponent, mantissa := int((bits>>10)&31), int(bits&1023)
			if exponent == 31 {
				t.Fatal("non-finite fixture value")
			}
			var value float32
			if exponent == 0 {
				value = float32(math.Ldexp(float64(mantissa), -24))
			} else {
				value = float32(math.Ldexp(float64(mantissa+1024), exponent-25))
			}
			if bits&0x8000 != 0 {
				value = -value
			}
			for part := range 4 {
				v[part*int(header.Dimensions)+j] = value / 2
			}
		}
		vectors[i] = v
	}
	return vectors[:header.Corpus], vectors[header.Corpus:]
}
