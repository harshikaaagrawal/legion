package api

import (
	"compress/gzip"
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"strconv"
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
// No model or network call runs in this test.
//
// Two candidate shapes run over every kind's copy of the fixture: depth 20, whose pool is the
// 500-row minimum, measured as recall@20, and the window arms' own depth, searchWindowCandidates,
// whose pool is that depth, measured as recall@100, the items a kind's arm ranks. The floor is
// set on this fixture: in three builds of each kind's index the depth-20 shape measured 0.9990
// to 0.9995, and with its pool cut to 400, 300, 200 and 20 rows 0.9960 to 0.9975, 0.9895 to
// 0.9910, 0.9745 to 0.9770 and 0.5400 to 0.5450; the window shape measured 0.9983 to 0.9987, and
// 0.9505 to 0.9527 with its pool cut to 400. So 0.995 passes the real pools and fails any pool
// of 300 rows or fewer. Each shape runs with its pool cut to 200 and to 20 rows as controls,
// each of which must fall below the floor the real pool must meet. The fixture holds 2400 rows
// of a kind, far fewer than production's, so the test guards the pool, not recall at
// production's size.
func TestMeaningRecallOnFixedRealModelVectors(t *testing.T) {
	t.Parallel()
	const floor = 0.995
	database := storetest.Open(t)
	corpus, queries := realMeaningFixture(t)
	ids, literals := make([]string, len(corpus)), make([]string, len(corpus))
	for i, v := range corpus {
		ids[i] = fmt.Sprint(i)
		literals[i] = embed.Literal(v)
	}
	kinds := []string{"issue", "document_block", "comment_block", "ask_part", "message_block"}
	for _, kind := range kinds {
		if _, err := database.Pool.Exec(t.Context(), `insert into embeddings(kind,id,text_snapshot,content_hash,model,embedding)
   select $1,id,'fixture','fixture','real-model',v::vector from unnest($2::text[],$3::text[]) x(id,v)`, kind, ids, literals); err != nil {
			t.Fatal(err)
		}
	}
	settings := append(searchScanSettings(searchMeaningScan, searchStatementBound), searchPlanSettings...)
	shapes := []struct {
		depth int
		k     int
		kinds []string
	}{
		{20, 20, kinds},
		{searchWindowCandidates, 100, kinds[1:]},
	}
	for _, shape := range shapes {
		depth := strconv.Itoa(shape.depth)
		pool := max(shape.depth*searchMeaningOversample, searchMeaningMinCandidates)
		for _, kind := range shape.kinds {
			statement := "with " + searchMeaningCandidatesFor("measured", "e.id", ` from embeddings e where e.kind='`+kind+`' and e.embedding is not null and e.model='real-model'`, depth, "$1::vector") + "last as (select 1) select id from measured_candidates order by distance,id"
			type recallSide struct {
				name, sql string
				hits      int
			}
			sides := []recallSide{{name: "pool " + strconv.Itoa(pool), sql: statement}}
			for _, cut := range []string{"200", "20"} {
				control := strings.ReplaceAll(statement, searchMeaningCandidateDepth(depth), cut)
				if control == statement {
					t.Fatalf("the pool-%s control did not change the actual candidate pool", cut)
				}
				sides = append(sides, recallSide{name: "pool " + cut + " control", sql: control})
			}
			for qi, q := range queries {
				literal := embed.Literal(q)
				exactRows, err := database.Pool.Query(t.Context(), `select id from embeddings where kind=$2 and model='real-model' order by (embedding <=> $1::vector)+0,id limit $3`, literal, kind, shape.k)
				if err != nil {
					t.Fatal(err)
				}
				exactIDs, err := pgx.CollectRows(exactRows, pgx.RowTo[string])
				if err != nil {
					t.Fatal(err)
				}
				if len(exactIDs) != shape.k {
					t.Fatalf("exact oracle enumerated %d rows, want %d", len(exactIDs), shape.k)
				}
				exact := map[string]bool{}
				for _, id := range exactIDs {
					exact[id] = true
				}
				for at := range sides {
					side := &sides[at]
					count := 0
					runSearchStatement(t, t.Context(), database, side.sql, []any{literal}, settings, func(row pgx.CollectableRow) error {
						var id string
						if err := row.Scan(&id); err != nil {
							return err
						}
						if count < shape.k && exact[id] {
							side.hits++
						}
						count++
						return nil
					})
					if at == 0 && count != shape.depth {
						t.Fatalf("%s depth %d query %d returned %d rows, want %d", kind, shape.depth, qi, count, shape.depth)
					}
				}
				if qi == 0 {
					var raw []byte
					runSearchStatement(t, t.Context(), database, "explain (analyze,format json) "+statement, []any{literal}, settings, func(row pgx.CollectableRow) error { return row.Scan(&raw) })
					full, walked := false, false
					for _, node := range explaintest.Nodes(t, explaintest.OnePlan(t, raw)) {
						if node.SubplanName == "CTE measured_walk" && node.Rows == float64(pool) && node.Loops == 1 {
							full = true
						}
						if node.Index == "embeddings_hamming_"+kind && node.Loops > 0 {
							walked = true
						}
					}
					if !full || !walked {
						t.Fatalf("real-vector probe did not execute a full binary index walk of %d rows: full=%v walked=%v\n%s", pool, full, walked, raw)
					}
				}
			}
			measured := make([]string, 0, len(sides))
			for at, side := range sides {
				recall := float64(side.hits) / float64(shape.k*len(queries))
				measured = append(measured, fmt.Sprintf("%s %.4f", side.name, recall))
				switch {
				case at == 0 && recall < floor:
					t.Errorf("%s depth %d: recall@%d %.4f < %.4f", kind, shape.depth, shape.k, recall, floor)
				case at > 0 && recall >= floor:
					t.Errorf("%s depth %d: the %s passed the floor: recall@%d %.4f >= %.4f", kind, shape.depth, side.name, shape.k, recall, floor)
				}
			}
			t.Logf("%s depth %d recall@%d: %s; floor %.3f", kind, shape.depth, shape.k, strings.Join(measured, ", "), floor)
		}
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
