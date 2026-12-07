// search_as_of_reads_test.go holds what each meaning arm of a search at a past time reads: the
// shared buffers each arm's plan hit and read, against the windows its corpus sets for its test to
// check, the blocks its walk may read and what the arm may read beyond its walk for each window its
// test checks, on a corpus the test makes up with the synthetic corpus's builder
// (as_of_meaning_cost_test.go).
package api

import (
	"cmp"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"testing"
	"text/tabwriter"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/asof"
	"github.com/sjawhar/envoy/internal/dispatch/embed"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/explaintest"
)

// cutReadsCounts is the corpus TestASearchAtACutReadsNoMoreBlocksPerArmThanThePresent reads, in
// the shape of production's: two projects, with windows of every kind the meaning arms read
// spread over their items, and the project searched holding more windows of each kind than the
// arm takes (contracts.SearchKindDepth issue windows, searchWindowCandidates of each other kind),
// as INFRA did (7,597 issue windows, 13,406 ask windows and 43,297 message windows, which the
// present's arms read whole, and the comment and document windows production walks through
// embeddings_cosine). The other project's windows lie among them at every distance, so a walk that
// reads every project's windows passes over them as production's does. The project of each issue
// is the synthetic corpus's skewed pick (busyProject): about seven in ten are the busier project's,
// the one the test searches.
var cutReadsCounts = asOfSyntheticCounts{
	projects: 2, issues: 1_600,
	documents: 1_400, files: 1, images: 1, versions: 1, versionedDocuments: 1,
	issueComments: 1_500, documentComments: 20,
	messages: 900, messageAnswers: 50,
	asks: 600, askAnswers: 100, askEdits: 50, askResolutions: 50,
	issueUpdates: 500, issueCloses: 100, issueClaims: 50, issueReleases: 20,
	results: 50, childStatuses: 20, handoffs: 20,
	issueWindows: 1_600, documentWindows: 3_000, commentWindows: 3_000,
	messageWindows: 1_800, askWindows: 1_800,
}

// cutReadsBound is how many times the shared buffers of a read at the present the same read at
// the cut may take, where a test holds the one to the other:
// TestAPhraseSearchAtACutReadsItsKeywordLegsWithinTheBoundOfThePresent holds a phrase search's
// keyword legs at the cut to it.
const cutReadsBound = 1.5

// cutReadsPerWindow is the blocks each meaning arm at the cut may read beyond its walk (everything
// but the scan of embeddings) for each window its test checks. The bound is the arm's own reads
// and not a ratio with the same arm at the present, whose blocks measure its plan and the corpus.
// Each present arm tests the visibility in graph_nodes of each window or post it reads before its
// limit (the issue arm 1,136 times, the document arm 2,161, the comment arm 2,076, the ask arm 600
// and the message arm 950), by a sequential scan of graph_nodes, 4 blocks, or by one probe of its
// primary key, 1 block, as the table's statistics decide. The present ask and message arms read
// the project's asks, messages and issues whole through a join, a fraction of a block a window on
// this corpus, and on production's every window of INFRA, 13 and 43 times as many windows as the
// arm takes; this corpus cannot hold that shape at a size this test can build.
//
// Each window the test checks reads its node's visibility in graph_nodes, 4 blocks by the
// sequential scan and 1 by a probe. Beside it, in blocks a window: an issue window reads the
// issue's present row (issues_pkey, 3), its primary document (artifacts_one_primary, 3) and that
// document's newest version number (artifact_versions, 3), and its version at the cut
// (search_text_versions_item_start, 3, and 2 more of that index); a document window, the document
// through the artifacts shadow (artifacts_pkey, 3, and its renames after the cut through
// events_created_at, 2), its newest artifact_versions row (3) and its issue's present row
// (issues_pkey, about 3); a comment window, the comment's present row (comments_pkey, 3), its
// version at the cut (search_text_versions_pkey, 3; searchAsOfVersionThen), its issue's present
// row (3) and its test of a change (asof.CommentUnchangedAfter: events_comment_state, 2, and the
// events heap, 1); an ask window, the same of the ask, with events_ask_state, 2, and the events
// heap, about 1.3 (asof.AskUnchangedAfter); and a message window, the same of the message
// (messages_pkey, issues_pkey, search_text_versions_pkey, events_message_state and the events
// heap; asof.MessageUnchangedAfter).
//
// Measured on this corpus in a run under each plan: 18.04 blocks a window for the issue arm,
// 14.86 for the document arm, 16.01 for the comment arm, 16.34 for the ask arm and 16.00 for the
// message arm with graph_nodes read by sequential scans, and about 3 fewer in each arm with it read by
// probes: 15.16, 11.86, 13.01, 13.34 and 13.00. Each bound is the arm's larger measure with at
// most 20% on it.
//
// A figure for each window checked, beyond the walk, does not see a regression that only adds
// windows checked, each read as before, or only adds blocks to the walk: neither moves it. So the
// test also holds each arm's windows checked to the count its corpus sets (cutReadsChecked) and
// its walk to cutReadsWalk, all three in cutReadsArm.problems.
var cutReadsPerWindow = map[string]float64{"issue": 21.6, "document": 17.8, "comment": 19.2, "ask": 19.5, "message": 18}

// cutReadsWalk is the blocks each meaning arm's walk at the cut may read, its scan of embeddings
// (cutReadsArm.walk), which cutReadsPerWindow leaves out. Each walk reads every window of the
// arm's kind that the project searched holds, by a Bitmap Heap Scan of embeddings, and sorts
// them, about 3.1 blocks a window: the corpus sets the walk, and no plan of graph_nodes moves it.
//
// Measured on this corpus, the same in each of 30 runs under each plan of graph_nodes in builds
// Jobs on PostgreSQL 18.7: 3,481 blocks for the issue arm, 6,674 for the document arm, 6,403 for
// the comment arm, 3,797 for the ask arm and 3,975 for the message arm; and 3,481, 6,674, 6,413,
// 3,798 and 3,979 in CI's envoy-go-race-api on PostgreSQL 18.6. Each bound is the arm's larger
// measure of the two servers, with nothing on it, since the walk did not move from run to run on
// either server: the bound is the smallest that holds every measured run. A change of the corpus,
// of the walk's plan or of the server that moves a walk changes it on purpose and must set the
// bound again from new runs, as a change of the window limit must set cutReadsChecked again.
var cutReadsWalk = map[string]float64{"issue": 3481, "document": 6674, "comment": 6413, "ask": 3798, "message": 3979}

// cutReadsChecked is the windows each meaning arm checks on the corpus of
// TestASearchAtACutReadsNoMoreBlocksPerArmThanThePresent, where every window of the project
// searched passes the arm's test, so the arm checks as many as the search's window limit keeps:
// contracts.SearchKindDepth for the issue arm, searchAsOfMeaningBody's $7, and
// searchWindowCandidates for every other arm, its searchWindowLimit. The project searched holds
// more windows of each kind than that: 1,136 issue, 2,161 document, 2,076 comment, 1,233 ask and
// 1,291 message windows. Measured the same in every run under both plans of graph_nodes.
//
// The counts are literals, and not read from those constants, on purpose: a change of the
// search's window limit changes these counts and the blocks each arm reads, and so fails the test
// until the change updates these counts, and the bounds beside them, on purpose. A raise of
// searchWindowCandidates to 2,000, for one, makes the document, comment, ask and message arms
// check 2,000, 2,000, 1,233 and 1,291 windows.
var cutReadsChecked = map[string]int{"issue": 100, "document": 1000, "comment": 1000, "ask": 1000, "message": 1000}

// cutReadsWindowStream is the second seed of the random stream the windows' vectors take, apart
// from the streams the corpus's items, events and windows take (asOfSyntheticWindowStream).
const cutReadsWindowStream = 3 << 32

// TestASearchAtACutReadsNoMoreBlocksPerArmThanThePresent holds each meaning arm of a search at a
// past time to checking as many windows as its corpus sets (cutReadsChecked), to a walk of at most
// cutReadsWalk blocks, and to reading at most cutReadsPerWindow blocks beyond its walk for each
// window its test checks (that map says why the bound is the arm's own reads, and why the windows
// checked and the walk have bounds of their own). The corpus is the synthetic corpus's
// (newAsOfSyntheticCorpus) at cutReadsCounts, its present tables derived from its event log and
// its keyword table filled as TestAsOfMeaningCostOnASyntheticCorpus builds it, with every window
// embedded before the cut, an hour after the corpus's newest event, so no item changed after the
// cut. Each window's vector is at a cosine of 0.3 to 0.95 with the query's (loadCutReadsWindows),
// so every window passes searchMeaningFloor and each arm joins its item for each window it keeps.
//
// It sends a search, of a word no text holds and narrowed to the project with the more issues,
// through the server at the cut alone, with the embeddings project_key fill recorded done, and
// records the meaning statement it sent, bound to the cut as the store sends it
// (cutReadsMeaningStatement): searchAsOfMeaningScopedQuery, the statement the read path picks at
// a cut for one project once the fill is done. It then runs that statement as EXPLAIN (ANALYZE,
// BUFFERS, FORMAT JSON) with the arguments it was sent with, under the meaning scan's settings,
// once to warm the buffers and once to count them, and reads each meaning arm of the kinds union
// (meaningArms) for the shared buffers its subtree and its walk hit and read and the windows its
// test checked. A block a node reads twice counts twice, and a hit counts as a read does, so the
// count is the plan's work and not the cache's state.
func TestASearchAtACutReadsNoMoreBlocksPerArmThanThePresent(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	database := storetest.Open(t)
	database.TextVersionsReachMargin = asOfReachMargin
	corpus := newAsOfSyntheticCorpus(t, cutReadsCounts.scaled(1))
	corpus.copyEvents(t, database)
	if derived, _ := deriveAsOfCorpus(t, database); !derived {
		t.Fatalf("derived no present table from corpus.events")
	}
	cut := asof.CutAt(time.UnixMicro(corpus.newest).Add(time.Hour))
	fillTextVersionsPast(t, database, cut)
	embedder := &fakeEmbedder{vectors: map[string][]float32{searchAtCutQuery: queryVector()}}
	dropAsOfSyntheticVectorIndexes(t, database)
	loadCutReadsWindows(t, database, corpus, embedder.Identity())
	asOfSyntheticFinish(t, database, "128MB", 0)
	for _, table := range []string{"events", "search_text_versions"} {
		if _, err := database.Pool.Exec(ctx, "vacuum analyze public."+table); err != nil {
			t.Fatalf("vacuum public.%s: %v", table, err)
		}
	}
	recordEmbeddingProjectKeyFill(t, database, true)

	var project string
	if err := database.Pool.QueryRow(ctx, `select project_key from public.issues group by 1 order by count(*) desc, 1 limit 1`).Scan(&project); err != nil {
		t.Fatalf("read the project with the more issues: %v", err)
	}
	t.Logf("the project searched, %s, holds these windows: %s", project, cutReadsWindowCounts(t, database, project))

	statements := &statementCounter{}
	handler, _, _, _ := newRegisteredTestServer(t, testServerOptions{store: database, tracer: statements, embedder: embedder})
	target := "/api/v1/search/results?" + url.Values{"q": {searchAtCutQuery}, "project": {project}}.Encode()
	atCut := cutReadsMeaningStatement(t, statements, handler, target, cut)
	scoped, err := asof.Bind(searchAsOfMeaningScopedQuery(store.TextVersions{Cut: cut.Time()}, true, searchKinds(0)), cut)
	if err != nil {
		t.Fatalf("bind searchAsOfMeaningScopedQuery to the cut: %v", err)
	}
	if atCut.SQL != scoped {
		t.Fatalf("the search of %s at the cut ran a meaning statement other than searchAsOfMeaningScopedQuery, the statement the read path picks at a cut for one project once the fill is done", project)
	}

	arms := cutReadsArmBlocks(t, database, atCut)
	var table strings.Builder
	writer := tabwriter.NewWriter(&table, 0, 0, 2, ' ', 0)
	fmt.Fprintln(writer, "arm\tblocks\trows\twalk\twalk bound\twindows checked\twindows expected\tper window\tper-window bound")
	var problems []string
	for _, kind := range searchIndexedKinds {
		bound, bounded := cutReadsPerWindow[kind]
		if !bounded {
			t.Fatalf("cutReadsPerWindow holds no bound for the %s arm", kind)
		}
		walkBound, walkBounded := cutReadsWalk[kind]
		if !walkBounded {
			t.Fatalf("cutReadsWalk holds no bound for the %s arm", kind)
		}
		want, counted := cutReadsChecked[kind]
		if !counted {
			t.Fatalf("cutReadsChecked holds no count for the %s arm", kind)
		}
		arm := cutReadsArmOf(t, arms, kind)
		fmt.Fprintf(writer, "%s\t%.0f\t%.0f\t%.0f\t%v\t%.0f\t%d\t%.2f\t%v\n",
			kind, arm.blocks, arm.rows, arm.walk, walkBound, arm.checked, want, arm.perWindow(), bound)
		if found := arm.problems(kind, want, walkBound, bound); len(found) > 0 {
			problems = append(problems, found...)
			t.Logf("what the %s arm read, by scan, at the cut:\n%s", kind, arm.reads)
		}
	}
	_ = writer.Flush()
	t.Logf("shared buffers hit and read by each meaning arm, the search of %s at the cut %s:\n%s", project, cut, table.String())
	if len(problems) > 0 {
		t.Errorf("at the cut %s", strings.Join(problems, "; "))
	}
}

// cutReadsSharedIssuesCounts is cutReadsCounts with few issues, so that each issue of the project
// searched holds many comment and document windows: the project searched holds 52 of the 80
// issues, with 1,741 comment windows and 1,794 document windows, about 34 of each kind for each
// issue, against about two at cutReadsCounts.
var cutReadsSharedIssuesCounts = func() asOfSyntheticCounts {
	counts := cutReadsCounts
	counts.issues, counts.issueWindows = 80, 80
	counts.issueCloses, counts.issueClaims, counts.issueReleases = 40, 20, 10
	return counts
}()

// cutReadsChangedIssuePerWindow is the blocks the comment and document arms at the cut may read
// beyond their walk for each window their test checks, on the corpus of
// TestASearchAtACutReadsEachChangedIssueOnceForAllItsWindows, where every issue changed after the
// cut. Each window the comment arm checks reads the comment's present row, its version at the
// cut, its test of a change (its state events), its node's visibility and its issue's present
// row; each window the document arm checks reads the document through the artifacts shadow (its
// row, and its renames after the cut), its newest artifact_versions row, its node's visibility
// and its issue's present row, and no post. Each issue of those windows is read once from the
// issues shadow, about 10 blocks an issue (524 for the 52 issues each arm reads). Measured on this
// corpus in 30 runs: 13.58 to 13.63 blocks a window for the comment arm and 12.54 to 12.59 for the
// document arm; and in each of 30 runs under each plan of graph_nodes, 13.57 and 12.54 with
// graph_nodes read by sequential scans, and 10.57 and 9.54 with it read by probes. Each bound is
// the arm's larger measure with at most 20% on it, as cutReadsPerWindow's are. The test also holds
// each arm's windows checked (cutReadsChangedIssueChecked) and its walk (cutReadsChangedIssueWalk),
// for the reason cutReadsPerWindow gives.
var cutReadsChangedIssuePerWindow = map[string]float64{"comment": 16.3, "document": 15.1}

// cutReadsChangedIssueWalk is the blocks the comment and document arms' walks at the cut may read
// on the corpus of TestASearchAtACutReadsEachChangedIssueOnceForAllItsWindows, as cutReadsWalk is
// on TestASearchAtACutReadsNoMoreBlocksPerArmThanThePresent's. Each walk reads every window of the
// arm's kind that the project searched holds, here by an Index Scan of embeddings using
// embeddings_vector_model, and sorts them, about 3.3 blocks a window: the corpus sets the walk, and
// no plan of graph_nodes moves it. Measured on this corpus, the same in each of 30 runs under each
// plan of graph_nodes in builds Jobs on PostgreSQL 18.7: 5,779 blocks for the comment arm and 5,938
// for the document arm; and 5,777 and 5,936 in CI's envoy-go-race-api on PostgreSQL 18.6. Each
// bound is the arm's larger measure of the two servers, with nothing on it, as cutReadsWalk's are.
var cutReadsChangedIssueWalk = map[string]float64{"comment": 5779, "document": 5938}

// cutReadsChangedIssueChecked is the windows the comment and document arms check on the corpus of
// TestASearchAtACutReadsEachChangedIssueOnceForAllItsWindows, where every window of the project
// searched passes the arm's test, so each arm checks as many as the search's window limit keeps,
// searchWindowCandidates through searchAsOfMeaningBody (searchWindowLimit). The project searched
// holds more windows of each kind than that: 1,741 comment and 1,794 document windows. Measured
// the same in every run under both plans of graph_nodes. The counts are literals, and not read
// from that constant, on purpose, as cutReadsChecked's are.
var cutReadsChangedIssueChecked = map[string]int{"comment": 1000, "document": 1000}

// TestASearchAtACutReadsEachChangedIssueOnceForAllItsWindows holds the comment and document arms
// of a search at a past time, where every issue changed after the cut, to reading each issue as it
// stood at the cut once, and not once for each window of it the arm checks: each arm runs its issue
// read at most once for each issue of the project searched, checks as many windows as its corpus
// sets (cutReadsChangedIssueChecked), walks at most cutReadsChangedIssueWalk blocks, and reads at
// most cutReadsChangedIssuePerWindow blocks beyond its walk for each window its test checks.
//
// On production most of the comment and document arms' windows belong to an issue whose
// updated_at is after the cut, so asof.IssueUnchangedAfter fails for it and each read of such an
// issue at the cut goes to the issues shadow, about 22 to 28 blocks. The corpus is
// TestASearchAtACutReadsNoMoreBlocksPerArmThanThePresent's, built the same way, with few issues
// (cutReadsSharedIssuesCounts), and every issue's updated_at set after the cut, which sends each
// issue's read to the shadow (the shadow reads the events, none of which is after the cut, so the
// issue at the cut is its present row's and every answer is as before). The issue read is the
// scans of the issues table in the arm's plan other than its present row's (present_issue).
//
// The bounds are the arm's own reads at the cut, as cutReadsPerWindow's and cutReadsWalk's are,
// and not a ratio with the same arm at the present, whose blocks move with its plan on this
// corpus.
func TestASearchAtACutReadsEachChangedIssueOnceForAllItsWindows(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	database := storetest.Open(t)
	database.TextVersionsReachMargin = asOfReachMargin
	corpus := newAsOfSyntheticCorpus(t, cutReadsSharedIssuesCounts.scaled(1))
	corpus.copyEvents(t, database)
	if derived, _ := deriveAsOfCorpus(t, database); !derived {
		t.Fatalf("derived no present table from corpus.events")
	}
	cut := asof.CutAt(time.UnixMicro(corpus.newest).Add(time.Hour))
	fillTextVersionsPast(t, database, cut)
	if _, err := database.Pool.Exec(ctx, `update public.issues set updated_at = $1`, cut.Time().Add(time.Minute)); err != nil {
		t.Fatalf("set every issue's updated_at after the cut: %v", err)
	}
	embedder := &fakeEmbedder{vectors: map[string][]float32{searchAtCutQuery: queryVector()}}
	dropAsOfSyntheticVectorIndexes(t, database)
	loadCutReadsWindows(t, database, corpus, embedder.Identity())
	asOfSyntheticFinish(t, database, "128MB", 0)
	for _, table := range []string{"events", "search_text_versions", "issues"} {
		if _, err := database.Pool.Exec(ctx, "vacuum analyze public."+table); err != nil {
			t.Fatalf("vacuum public.%s: %v", table, err)
		}
	}
	recordEmbeddingProjectKeyFill(t, database, true)

	var project string
	var issues int
	if err := database.Pool.QueryRow(ctx, `select project_key, count(*) from public.issues group by 1 order by count(*) desc, 1 limit 1`).Scan(&project, &issues); err != nil {
		t.Fatalf("read the project with the more issues: %v", err)
	}
	t.Logf("the project searched, %s, holds %d issues and these windows: %s", project, issues, cutReadsWindowCounts(t, database, project))
	t.Logf("the tables the cut's plan weighs, as the planner reads them: %s", cutReadsTableStates(t, database))

	statements := &statementCounter{}
	handler, _, _, _ := newRegisteredTestServer(t, testServerOptions{store: database, tracer: statements, embedder: embedder})
	target := "/api/v1/search/results?" + url.Values{"q": {searchAtCutQuery}, "project": {project}}.Encode()
	arms := cutReadsArmBlocks(t, database, cutReadsMeaningStatement(t, statements, handler, target, cut))
	for _, kind := range []string{"comment", "document"} {
		arm := cutReadsArmOf(t, arms, kind)
		bound, walkBound, want := cutReadsChangedIssuePerWindow[kind], cutReadsChangedIssueWalk[kind], cutReadsChangedIssueChecked[kind]
		t.Logf("at the cut the %s arm read %.0f blocks, %.0f of them in its walk, bound %v, for %.0f windows checked, of %d its corpus sets: %.2f blocks a window beyond its walk, bound %v; it read an issue as it stood then %.0f times, for the %d issues of %s; by scan:\n%s",
			kind, arm.blocks, arm.walk, walkBound, arm.checked, want, arm.perWindow(), bound, arm.issueReads, issues, project, arm.reads)
		if arm.issueReads > float64(issues) {
			t.Errorf("at the cut the %s arm read an issue as it stood then %.0f times for the %.0f windows it checked, more than the %d issues of %s: it read the issue once for each window",
				kind, arm.issueReads, arm.checked, issues, project)
		}
		if arm.issueReads == 0 {
			t.Errorf("at the cut the %s arm read no issue as it stood then for the %.0f windows it checked, though every issue of %s changed after the cut: it took each issue's present row",
				kind, arm.checked, project)
		}
		for _, problem := range arm.problems(kind, want, walkBound, bound) {
			t.Errorf("at the cut %s", problem)
		}
	}
}

// loadCutReadsWindows writes one row of embeddings for each window of corpus (windowKinds), as
// copyWindows writes the synthetic corpus's windows (asOfSyntheticCorpus.windowRow), but with a
// vector whose cosine with queryVector() is drawn from 0.3 to 0.95: its first component that
// cosine, and the rest a random direction of the length that makes it a unit vector.
func loadCutReadsWindows(t *testing.T, database *store.Store, corpus *asOfSyntheticCorpus, identity string) {
	t.Helper()
	kinds := corpus.windowKinds()
	random := rand.New(rand.NewPCG(asOfSyntheticSeed, cutReadsWindowStream))
	components := make([]float64, embed.Dimension-1)
	vector := make([]byte, 4+4*embed.Dimension)
	binary.BigEndian.PutUint16(vector, embed.Dimension)
	kind, index := 0, 0
	rows := pgx.CopyFromFunc(func() ([]any, error) {
		for kind < len(kinds) && index == kinds[kind].count {
			kind, index = kind+1, 0
		}
		if kind == len(kinds) {
			return nil, nil
		}
		of := kinds[kind]
		window := of.window(index%of.owners, index/of.owners+1, random)
		index++
		similarity := 0.3 + 0.65*random.Float64()
		asOfSyntheticUnit(random, components)
		binary.BigEndian.PutUint32(vector[4:], math.Float32bits(float32(similarity)))
		rest := math.Sqrt(1 - similarity*similarity)
		for component, value := range components {
			binary.BigEndian.PutUint32(vector[8+4*component:], math.Float32bits(float32(rest*value)))
		}
		return corpus.windowRow(random, of.kind, window, identity, vector), nil
	})
	if _, err := database.Pool.CopyFrom(t.Context(), pgx.Identifier{"public", "embeddings"}, asOfSyntheticWindowColumns, rows); err != nil {
		t.Fatalf("load the windows: %v", err)
	}
}

// cutReadsTableStates is, for the test's log, each table whose size and statistics decide the
// cut's plan (a hash join over one sequential read of issues, or a probe of issues_pkey for each
// window): its pages as the planner reads them and on disk, its rows as the planner reads them,
// live and dead, its updates and how many were HOT, and its vacuums and analyzes, by hand and by
// autovacuum; then each other session of the database that holds back the horizon a vacuum cleans
// to. A plan the bound refuses on one machine and not on another differs in one of these.
func cutReadsTableStates(t *testing.T, database *store.Store) string {
	t.Helper()
	rows, err := database.Pool.Query(t.Context(), `
		select c.relname, c.relpages, c.reltuples::bigint, pg_relation_size(c.oid) / 8192, s.n_live_tup, s.n_dead_tup,
		       s.n_tup_upd, s.n_tup_hot_upd, s.vacuum_count, s.autovacuum_count, s.analyze_count, s.autoanalyze_count
		from pg_class c join pg_stat_user_tables s on s.relid = c.oid
		where s.schemaname = 'public'
		  and c.relname in ('artifacts', 'artifact_retirements', 'comments', 'embeddings', 'events', 'graph_nodes', 'issues', 'search_text_versions')
		order by c.relname`)
	if err != nil {
		t.Fatalf("read the tables' states: %v", err)
	}
	defer rows.Close()
	var states []string
	for rows.Next() {
		var name string
		var pages, tuples, blocks, live, dead, updates, hot, vacuums, autovacuums, analyzes, autoanalyzes int64
		if err := rows.Scan(&name, &pages, &tuples, &blocks, &live, &dead, &updates, &hot, &vacuums, &autovacuums, &analyzes, &autoanalyzes); err != nil {
			t.Fatalf("scan the tables' states: %v", err)
		}
		states = append(states, fmt.Sprintf("%s %d pages (%d on disk), %d rows (%d live, %d dead), %d updates (%d HOT), vacuumed %d+%d, analyzed %d+%d",
			name, pages, blocks, tuples, live, dead, updates, hot, vacuums, autovacuums, analyzes, autoanalyzes))
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read the tables' states: %v", err)
	}
	var holders string
	if err := database.Pool.QueryRow(t.Context(), `
		select coalesce(string_agg(backend_type || ' ' || coalesce(state, '') || ' xmin ' || backend_xmin::text, ', '), 'none')
		from pg_stat_activity
		where datname = current_database() and backend_xmin is not null and pid <> pg_backend_pid()`).Scan(&holders); err != nil {
		t.Fatalf("read the sessions that hold a horizon: %v", err)
	}
	return strings.Join(states, "; ") + "; sessions holding a horizon: " + holders
}

// cutReadsWindowCounts is how many windows of each kind project holds, for the test's log.
func cutReadsWindowCounts(t *testing.T, database *store.Store, project string) string {
	t.Helper()
	rows, err := database.Pool.Query(t.Context(), `
		select kind, count(*) filter (where project_key = $1), count(*) from public.embeddings group by kind order by kind`, project)
	if err != nil {
		t.Fatalf("count the windows of %s: %v", project, err)
	}
	defer rows.Close()
	var counts []string
	for rows.Next() {
		var kind string
		var own, all int
		if err := rows.Scan(&kind, &own, &all); err != nil {
			t.Fatalf("scan the windows of %s: %v", project, err)
		}
		counts = append(counts, fmt.Sprintf("%s %d of %d", kind, own, all))
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("count the windows of %s: %v", project, err)
	}
	return strings.Join(counts, ", ")
}

// searchStatementSent sends GET target as alice and answers the one statement, of those recorded
// from before it, that match holds of (what names such statements in a failure): at the present
// as the pool sends it and at a cut as the store binds it (asof.Bind). The query mode the store
// puts in front of a bound statement's arguments (store's boundArgs) is no argument of the
// statement, and is left out. It fails the test unless the search answers 200, names cut in
// Dispatch-As-Of where cut is not empty and none where it is, and check finds no problem in its
// answer (check answers the problem, or "" for none).
func searchStatementSent(t *testing.T, statements *statementCounter, handler http.Handler, target, cut, what string,
	match func(sql string) bool, check func(answer model.SearchResponse) string) explaintest.Statement {
	t.Helper()
	mark := statements.mark()
	response := dispatchRequest(t, handler, http.MethodGet, target, nil, "alice")
	if response.Code != http.StatusOK {
		t.Fatalf("GET %s: status=%d body=%.600s", target, response.Code, response.Body.String())
	}
	if named := response.Header().Get(contracts.DispatchAsOfHeader); named != cut {
		t.Fatalf("GET %s: %s is %q, want %q", target, contracts.DispatchAsOfHeader, named, cut)
	}
	if problem := check(decodeBody[model.SearchResponse](t, response)); problem != "" {
		t.Fatalf("GET %s %s", target, problem)
	}
	statements.mu.Lock()
	defer statements.mu.Unlock()
	var matched []sentStatement
	for _, sent := range statements.sent[mark:] {
		if match(sent.sql) {
			matched = append(matched, sent)
		}
	}
	if len(matched) != 1 {
		t.Fatalf("GET %s sent %d %s, want 1", target, len(matched), what)
	}
	args := slices.DeleteFunc(slices.Clone(matched[0].args), func(argument any) bool {
		_, mode := argument.(pgx.QueryExecMode)
		return mode
	})
	return explaintest.Statement{SQL: matched[0].sql, Args: args}
}

// cutReadsMeaningStatement is the one meaning statement the search of GET target at cut sent
// (searchStatementSent): the one that holds meaning_comment_candidates, which only a meaning
// statement names. It fails the test unless the search answers undegraded, with results.
func cutReadsMeaningStatement(t *testing.T, statements *statementCounter, handler http.Handler, target string, cut asof.Cut) explaintest.Statement {
	t.Helper()
	return searchStatementSent(t, statements, handler, withAsOf(t, target, cut), cut.String(), "meaning statements",
		func(sql string) bool { return strings.Contains(sql, "meaning_comment_candidates") },
		func(answer model.SearchResponse) string {
			if answer.Degraded != "" || len(answer.Results) == 0 {
				return fmt.Sprintf("answered degraded %q with %d results: its meaning arms found nothing to read", answer.Degraded, len(answer.Results))
			}
			return ""
		})
}

// cutReadsArm is what one meaning arm's subtree read: the shared buffers it hit and read, the
// rows its root answered, the buffers of its walk (the scan of embeddings and the nodes under it),
// the windows its test checked at a cut (the rows the walk handed up to it, searchAsOfWindows'
// level e), how many times it read an issue as it stood at the cut (the loops of its scans of the
// issues table other than its present row's, present_issue), and, for the test's log, the buffers
// each kind of node of the arm read itself (its own less its children's) with how often it ran,
// the most first.
type cutReadsArm struct {
	blocks, rows  float64
	walk, checked float64
	issueReads    float64
	reads         string
}

// perWindow is the blocks the arm read beyond its walk for each window its test checked.
func (a cutReadsArm) perWindow() float64 {
	if a.checked == 0 {
		return 0
	}
	return (a.blocks - a.walk) / a.checked
}

// problems is how the arm of kind broke its test's bounds at the cut, one phrase each that names
// the arm and both numbers, or none: windows checked other than want, the count its corpus sets
// (cutReadsChecked, cutReadsChangedIssueChecked); a walk of more than walkBound blocks; and more
// than perWindowBound blocks beyond its walk for each window checked (perWindow).
func (a cutReadsArm) problems(kind string, want int, walkBound, perWindowBound float64) []string {
	var found []string
	if a.checked != float64(want) {
		found = append(found, fmt.Sprintf("the %s arm checked %.0f windows, not the %d its corpus sets", kind, a.checked, want))
	}
	if a.walk > walkBound {
		found = append(found, fmt.Sprintf("the %s arm's walk read %.0f blocks, over %v", kind, a.walk, walkBound))
	}
	if a.perWindow() > perWindowBound {
		found = append(found, fmt.Sprintf("the %s arm read %.2f blocks beyond its walk for each of the %.0f windows it checked, over %v",
			kind, a.perWindow(), a.checked, perWindowBound))
	}
	return found
}

// cutReadsWalkLevel matches the alias of the level of searchAsOfWindows that hands each window up
// to its test, as a plan names it (e, or e_<n> where the statement holds several).
var cutReadsWalkLevel = regexp.MustCompile(`^e(_[0-9]+)?$`)

// explainSearchTwice runs statement as EXPLAIN (options, FORMAT JSON), under the settings of scan
// (searchScanSettings) with jit off (asOfJITOff says why), twice in one transaction of its own,
// the first run to warm the buffers and the second to count them, and answers the second run's
// plan. what names the statement in a failure.
func explainSearchTwice(t *testing.T, database *store.Store, statement explaintest.Statement, scan []string, options, what string) json.RawMessage {
	t.Helper()
	ctx := t.Context()
	tx, err := database.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin the transaction the %s is explained in: %v", what, err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	for _, setting := range append(searchScanSettings(scan, time.Minute), "set local jit = off") {
		if _, err := tx.Exec(ctx, setting); err != nil {
			t.Fatalf("%s: %v", setting, err)
		}
	}
	var raw []byte
	for range 2 {
		if err := tx.QueryRow(ctx, "explain ("+options+", format json) "+statement.SQL, statement.Args...).Scan(&raw); err != nil {
			t.Fatalf("explain the %s: %v", what, err)
		}
	}
	return explaintest.OnePlan(t, raw)
}

// cutReadsArmBlocks runs statement as EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) under the meaning
// scan's settings (explainSearchTwice), and answers each meaning arm of the second run's plan by
// its window kind (meaningArms).
func cutReadsArmBlocks(t *testing.T, database *store.Store, statement explaintest.Statement) map[string]cutReadsArm {
	t.Helper()
	plan := explainSearchTwice(t, database, statement, searchMeaningScan, "analyze, buffers", "meaning statement")
	tree := newSearchPlanTree(t, plan)
	catalog := newPlanIndexCatalog(database)
	arms, found := tree.meaningArms(t, catalog)
	if !found {
		t.Fatalf("the meaning statement's plan holds no kinds union:\n%s", explaintest.Outline(t, plan))
	}
	read := make(map[string]cutReadsArm, len(arms))
	for kind, nodes := range arms {
		root := tree.nodes[nodes[0]]
		arm := cutReadsArm{blocks: root.SharedHitBlocks + root.SharedReadBlocks, rows: root.Rows * root.Loops,
			reads: cutReadsByScan(tree, nodes)}
		// The walk's scan is the first node of the arm, in walk order, that reads embeddings, whose
		// buffers hold those of the nodes under it (a bitmap scan's index read).
		if at := slices.IndexFunc(nodes, func(at int) bool { return tree.relationOf(t, at, catalog) == "embeddings" }); at >= 0 {
			arm.walk = tree.nodes[nodes[at]].SharedHitBlocks + tree.nodes[nodes[at]].SharedReadBlocks
		}
		for _, at := range nodes {
			node := tree.nodes[at]
			if node.Type == "Subquery Scan" && cutReadsWalkLevel.MatchString(node.Alias) {
				arm.checked += node.Rows * node.Loops
			}
			if tree.relationOf(t, at, catalog) == "issues" && !strings.HasPrefix(node.Alias, "present_issue") {
				arm.issueReads += node.Loops
			}
		}
		read[kind] = arm
	}
	return read
}

// cutReadsArmOf is the arm of kind in arms, failing the test unless its blocks, walk blocks and
// windows checked are nonzero.
func cutReadsArmOf(t *testing.T, arms map[string]cutReadsArm, kind string) cutReadsArm {
	t.Helper()
	arm := arms[searchMeaningArmKinds[kind]]
	if arm.blocks == 0 || arm.walk == 0 || arm.checked == 0 {
		t.Fatalf("at the cut the %s arm reads %.0f blocks, its walk reads %.0f blocks and its test checks %.0f windows: an arm the plan lacks says nothing of its reads", kind, arm.blocks, arm.walk, arm.checked)
	}
	return arm
}

// cutReadsByScan is the buffers each kind of node of nodes, a subtree of tree, read itself: its
// buffers less its children's, summed over every node of that type and relation or index, with
// how often those nodes ran, one line each, the most first.
func cutReadsByScan(tree searchPlanTree, nodes []int) string {
	type scan struct {
		name          string
		blocks, loops float64
	}
	byName := map[string]*scan{}
	for _, at := range nodes {
		node := tree.nodes[at]
		own := node.SharedHitBlocks + node.SharedReadBlocks
		for _, child := range tree.children[at] {
			own -= tree.nodes[child].SharedHitBlocks + tree.nodes[child].SharedReadBlocks
		}
		name := node.String()
		if node.Subplan != "" {
			name += " [" + node.Subplan + "]"
		}
		if byName[name] == nil {
			byName[name] = &scan{name: name}
		}
		byName[name].blocks += own
		byName[name].loops += node.Loops
	}
	scans := slices.SortedFunc(maps.Values(byName), func(a, b *scan) int { return cmp.Compare(b.blocks, a.blocks) })
	var lines strings.Builder
	for _, scan := range scans {
		if scan.blocks > 0 {
			fmt.Fprintf(&lines, "  %8.0f blocks %8.0f loops  %s\n", scan.blocks, scan.loops, scan.name)
		}
	}
	return lines.String()
}
