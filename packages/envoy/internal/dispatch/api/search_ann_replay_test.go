package api

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/sjawhar/envoy/internal/dispatch/embed"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/explaintest"
)

// Keep the frozen eligibility, cosine, deduplication and page pipeline independent of ANN
// neighbour selection. Exact/short-walk paths retain their original exact-neighbour oracle.
// Retrieval quality is separately bounded by TestMeaningRecallOnFixedRealModelVectors.
func replaySearchANNWindows(t *testing.T, database *store.Store, live, reference string, args []any, settings []string) (string, []any) {
	t.Helper()
	plan := explainSearch(t, database, explaintest.Statement{SQL: live, Args: args}, settings, "analyze", "ordinary ANN replay", 1)
	nodes := explaintest.Nodes(t, plan)
	active := map[string]bool{}
	for _, kind := range searchIndexedKinds {
		for _, n := range nodes {
			if n.Rows > 0 && (n.SubplanName == "CTE meaning_"+kind+"_rescored" || n.SubplanName == "CTE meaning_"+kind+"_filtered_rescored") {
				active[kind] = true
			}
		}
	}
	if len(active) == 0 {
		return reference, args
	}
	var parts []string
	for _, kind := range searchIndexedKinds {
		if !active[kind] {
			continue
		}
		column := "window_id"
		if kind == "issue" {
			column = "issue_key"
		}
		parts = append(parts, "select '"+kind+"'::text as kind,"+column+"::text as id from meaning_"+kind+"_candidates")
		if kind == "issue" && strings.Contains(live, "meaning_issue_filtered_candidates as (") {
			parts = append(parts, "select 'issue'::text,issue_key::text from meaning_issue_filtered_candidates")
		}
	}
	selected := map[string][]string{}
	read := cutReading(t, explaintest.Statement{SQL: live, Args: args}, "select kind,array_agg(id) from ("+strings.Join(parts, " union all ")+") selected group by kind")
	runSearchStatement(t, context.Background(), database, read.SQL, read.Args, settings, func(row pgx.CollectableRow) error {
		var kind string
		var ids []string
		if err := row.Scan(&kind, &ids); err != nil {
			return err
		}
		selected[kind] = ids
		return nil
	})
	referenceArgs := slices.Clone(args)
	for _, kind := range searchIndexedKinds {
		if !active[kind] {
			continue
		}
		ids := selected[kind]
		if len(ids) != cutWalkLimit(kind) {
			t.Fatalf("%s ANN replay enumerated %d windows, want %d", kind, len(ids), cutWalkLimit(kind))
		}
		predicate := "where e.kind = '" + searchMeaningArmKinds[kind] + "'"
		if strings.Count(reference, predicate) != 1 {
			t.Fatalf("the frozen %s oracle has no unique candidate source", kind)
		}
		referenceArgs = append(referenceArgs, ids)
		reference = strings.Replace(reference, predicate, fmt.Sprintf("%s and e.id = any($%d::text[])", predicate, len(referenceArgs)), 1)
	}
	return reference, referenceArgs
}

var replayOffset = regexp.MustCompile(`(?i)\boffset\s+\$6\b`)

func breakReplayPage(t *testing.T, statement string) string {
	t.Helper()
	if len(replayOffset.FindAllStringIndex(statement, -1)) != 1 {
		t.Fatal("the replay page control has no unique final offset")
	}
	return replayOffset.ReplaceAllStringFunc(statement, func(string) string { return "offset ($6 + 1)" })
}

func TestANNReplayDetectsDownstreamPageMutation(t *testing.T) {
	t.Parallel()
	fixture := newSearchResultsFixture(t)
	ctx := context.Background()
	kind := searchResultsKinds[2]
	vectors, err := fixture.embedder.Embed(ctx, []string{kind.word}, embed.InputQuery)
	if err != nil {
		t.Fatal(err)
	}
	parameters := searchParameters{text: kind.word, limit: searchDefaultLimit}
	args := searchMeaningQueryArguments(parameters, vectors[0], fixture.embedder.Identity())
	settings := searchScanSettings(searchMeaningScan, searchStatementBound)
	live := parameters.kinds.statements().meaningEvery
	frozen := mainAt4975Statements(uint8(parameters.kinds)).meaningEvery
	reference, referenceArgs := replaySearchANNWindows(t, fixture.database, live, frozen, args, settings)
	exact := append(slices.Clone(settings), "set local statement_timeout=0", "set local enable_indexscan=off", "set local enable_bitmapscan=off")
	got := readStatementAnswer(t, ctx, fixture.database, live, args, settings)
	good := readStatementAnswer(t, ctx, fixture.database, reference, referenceArgs, exact)
	if !slices.Equal(got.rows, good.rows) {
		t.Fatal("the unmodified independent replay does not match")
	}
	bad := readStatementAnswer(t, ctx, fixture.database, breakReplayPage(t, reference), referenceArgs, exact)
	if slices.Equal(got.rows, bad.rows) {
		t.Fatal("the downstream offset mutation escaped the answer comparator")
	}
	t.Log("independent ANN replay detects the deliberately changed downstream page offset")
}
