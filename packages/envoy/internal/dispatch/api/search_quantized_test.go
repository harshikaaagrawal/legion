package api

import (
	"strings"
	"testing"
)

func TestMeaningCandidatesWalkBitsBeforeReadingFloatVectors(t *testing.T) {
	t.Parallel()
	for _, kind := range searchIndexedKinds {
		sql := searchKinds(0).statements().meaningEvery
		name := "meaning_" + kind + "_walk as materialized ("
		_, rest, ok := strings.Cut(sql, name)
		if !ok {
			t.Fatalf("%s has no materialized per-kind candidate walk", kind)
		}
		walk, _, ok := strings.Cut(rest, "\n),")
		if !ok {
			t.Fatalf("%s walk has no end", kind)
		}
		if !strings.Contains(walk, "binary_quantize(e.embedding)::bit(1536) <~> binary_quantize($9::vector)::bit(1536)") {
			t.Errorf("%s walk does not order by the binary index: %s", kind, walk)
		}
		if strings.Contains(walk, "embedding <=>") {
			t.Errorf("%s computes float distances before limiting candidates", kind)
		}
		if !strings.Contains(sql, "embedding_row") || !strings.Contains(sql, "embedding <=> $9::vector") {
			t.Errorf("%s does not rescore its limited candidates by exact cosine", kind)
		}
	}
}
