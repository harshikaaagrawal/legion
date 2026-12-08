// search_as_of_reads_test.go holds what each meaning arm of a search at a past time reads: the
// shared buffers each arm's plan hit and read, against the windows its corpus sets for its test to
// check, the blocks its walk may read and what the arm may read beyond its walk for each window its
// test checks, on a corpus the test makes up with the synthetic corpus's builder
// (as_of_meaning_cost_test.go, newCutReadsCorpus). search_as_of_oracle_test.go holds each arm's
// walk at a cut to main's on the same corpus, by the rules of search_as_of_walk_rules_test.go.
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
	"reflect"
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
// as production's largest project did (7,597 issue windows, 13,406 ask windows and 43,297
// message windows, which the present's arms read whole, and the comment and document windows
// production walks through embeddings_cosine). The other project's windows lie among them at
// every distance, so a walk that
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

// cutReadsPerWindow is the blocks each meaning arm at the cut may read beyond its walk (everything
// but the scan of embeddings) for each window its test checks. The bound is the arm's own reads
// and not a ratio with the same arm at the present, whose blocks measure its plan and the corpus.
// Each present arm tests the visibility in graph_nodes of each window or post it reads before its
// limit (the issue arm 1,136 times, the document arm 2,161, the comment arm 2,076, the ask arm 600
// and the message arm 950), by a sequential scan of graph_nodes, 4 blocks, or by one probe of its
// primary key, 1 block, as the table's statistics decide. The present ask and message arms read
// the project's asks, messages and issues whole through a join, a fraction of a block a window on
// this corpus, and on production's every window of that project, 13 and 43 times as many windows as the
// arm takes; this corpus cannot hold that shape at a size this test can build.
//
// Each arm at the cut tests the item of each window against reads, each once for the whole search,
// of the hidden nodes of its kind through graph_nodes_hidden (searchAsOfHiddenNode), one for each
// set it tests, and reads no block of graph_nodes for each window. Beside that, for each window its
// test checks:
//
//   - the issue arm reads the issue's present row (issues_pkey), its version at the cut
//     (search_text_versions_item_start, searchAsOfVersionAt), its primary document
//     (artifacts_one_primary) and that document's newest version number (artifact_versions);
//   - the document arm reads the document through the artifacts shadow (its row, and its renames
//     after the cut) and its newest artifact_versions row;
//   - the comment arm reads the comment's present row (comments_pkey), its version at the cut
//     (search_text_versions_item_start, searchAsOfVersionThen), its state events in one probe, for
//     its creating event at or before the cut and whether any is after it (events_comment_state,
//     asof.CommentCreatedAndUnchanged), its issue's present row for its project (issues_pkey, the
//     arm's join present_issue), and, for a comment on a document, that document through the
//     artifacts shadow;
//   - the ask and message arms look the window's post up in their item map and test whether the
//     post's issue exists at the cut (asof.IssueAtCut, a probe of events_issue_state:
//     searchAsOfAskWindowProject, searchAsOfEntryIssueAtCut).
//
// The ask and message arms test a change of a post in that map, which they build once for the
// search from one read of each post of the project searched, its present row and its version at
// the cut, keeping the post where that version is its present text (searchAsOfPostWindows): the
// map's reads are spread over the windows checked. Every arm but the issue arm then reads each
// distinct issue of the windows it keeps once, after its walk (searchAsOfKeptIssues).
//
// Measured on this corpus in 30 runs on CI's PostgreSQL 18.6 image, the largest figure of the 30
// runs for each arm, in blocks a window beyond the walk: 12.03 for the issue arm, which took one
// of two plans and read 11.03 in 10 of the runs and 12.03 in the other 20; 8.10 for the document
// arm, 12.11 for the comment arm, 3.55 for the ask arm and 4.38 for the message arm, each the same
// in every run. Each bound is the arm's largest figure with at most 20% on it, rounded down to a
// tenth of a block.
//
// A figure for each window checked, beyond the walk, does not see a regression that only adds
// windows checked, each read as before, or only adds blocks to the walk: neither moves it. So the
// test also holds each arm's windows checked to the count its corpus sets (cutReadsChecked) and
// its walk to cutReadsWalk, all three in cutReadsArm.problems.
var cutReadsPerWindow = map[string]float64{"issue": 14.4, "document": 9.7, "comment": 14.5, "ask": 4.2, "message": 5.2}

// cutReadsWalk is the blocks each meaning arm's walk at the cut may read, its scan of embeddings
// (cutReadsArm.walk), which cutReadsPerWindow leaves out. Each walk reads every window of the
// arm's kind that the project searched holds, by a Bitmap Heap Scan of embeddings, and sorts
// them, about 3.1 blocks a window: the corpus sets the walk. The ask and message walks also test
// the reader's sight of each window's item before they read its distance (searchAsOfPostWindows),
// through one hashed read of the item kind's nodes that searchAsOfVisibleItem holds: an Index Scan
// of graph_nodes_hidden, under the walk's Bitmap Heap Scan of embeddings, 2 blocks on this corpus,
// whose graph_nodes holds no node that index holds. The rest of each of those two walks reads
// what the oracle's walk (cutMainMeaningQuery) reads, block for block. No plan of graph_nodes
// moves the other walks.
//
// Measured on this corpus, the same in each of 30 runs: on CI's PostgreSQL 18.6 image, 3,481
// blocks for the issue arm, 6,674 for the document arm, 6,413 for the comment arm, 3,800 for the
// ask arm and 3,981 for the message arm, where the oracle's walks of the ask and message arms read
// 3,798 and 3,979 in the same runs: the 2 blocks more of each are that Index Scan of
// graph_nodes_hidden; and on PostgreSQL 18.7, under each plan of graph_nodes, 3,481, 6,674 and
// 6,403 blocks for the issue, document and comment arms. Each bound is the arm's largest measure,
// with nothing on it, since no walk moved from run to run on either server: the bound is the
// smallest that holds every measured run. A change of the corpus, of the walk's plan or of the
// server that moves a walk changes it on purpose and must set the bound again from new runs, as a
// change of the window limit must set cutReadsChecked again.
var cutReadsWalk = map[string]float64{"issue": 3481, "document": 6674, "comment": 6413, "ask": 3800, "message": 3981}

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
// checked and the walk have bounds of their own). The corpus is newCutReadsCorpus's at
// cutReadsCounts: the synthetic corpus's (newAsOfSyntheticCorpus), its present tables derived from
// its event log and its keyword table filled as TestAsOfMeaningCostOnASyntheticCorpus builds it,
// with every window embedded before the cut, an hour after the corpus's newest event, so no item
// changed after the cut. Each window's vector is at a cosine of 0.3 to 0.95 with the query's
// (loadCutReadsWindows), so every window passes searchMeaningFloor and each arm joins its item for
// each window it keeps.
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
	built := newCutReadsCorpus(t, cutReadsCounts, false)
	database, cut, project := built.database, built.cut, built.project
	embedder := &fakeEmbedder{vectors: map[string][]float32{searchAtCutQuery: queryVector()}}
	t.Logf("the project searched, %s, holds these windows: %s", project, cutReadsWindowCounts(t, database, project))

	statements := &statementCounter{}
	handler, _, _, _ := newRegisteredTestServer(t, testServerOptions{store: database, tracer: statements, embedder: embedder, cutStatementBound: cutRoutedStatementBound})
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
// cut. Each window either arm checks reads what cutReadsPerWindow lists of its arm, and no issue
// as it stood at the cut: each arm reads each issue of the windows it keeps once, after its walk,
// from the issues shadow (searchAsOfKeptIssues). Measured on this corpus in 30 runs on CI's
// PostgreSQL 18.6 image, the same in every run: 11.56 blocks a window for the comment arm and 8.54
// for the document arm. Each bound is that figure with at most 20% on it, rounded down to a tenth
// of a block, as cutReadsPerWindow's are. The ask and message arms have no such bound: in the same
// runs the ask arm read 6,926 blocks, 3,235 of them in its walk, for 1,000 windows checked, and
// the message arm 7,252 blocks, 3,049 of them in its walk, for 981. The test also holds each arm's
// windows checked (cutReadsChangedIssueChecked) and its walk (cutReadsChangedIssueWalk), for the
// reason cutReadsPerWindow gives.
var cutReadsChangedIssuePerWindow = map[string]float64{"comment": 13.8, "document": 10.2}

// cutReadsChangedIssueWalk is the blocks the comment and document arms' walks at the cut may read
// on the corpus of TestASearchAtACutReadsEachChangedIssueOnceForAllItsWindows, as cutReadsWalk is
// on TestASearchAtACutReadsNoMoreBlocksPerArmThanThePresent's. Each walk reads every window of the
// arm's kind that the project searched holds, here by an Index Scan of embeddings using
// embeddings_vector_model, and sorts them, about 3.3 blocks a window: the corpus sets the walk, and
// no plan of graph_nodes moves it. Measured on this corpus, the same in each of 30 runs under each
// plan of graph_nodes on PostgreSQL 18.7: 5,779 blocks for the comment arm and 5,938 for the
// document arm; and 5,777 and 5,936 on CI's PostgreSQL 18.6 image. Each bound is the arm's larger
// measure of the two servers, with nothing on it, as cutReadsWalk's are.
var cutReadsChangedIssueWalk = map[string]float64{"comment": 5779, "document": 5938}

// cutReadsChangedIssueChecked is the windows the comment and document arms check on the corpus of
// TestASearchAtACutReadsEachChangedIssueOnceForAllItsWindows, where every window of the project
// searched passes the arm's test, so each arm checks as many as the search's window limit keeps,
// searchWindowCandidates through searchAsOfMeaningBody (searchWindowLimit). The project searched
// holds more windows of each kind than that: 1,741 comment and 1,794 document windows. Measured
// the same in every run under both plans of graph_nodes. The counts are literals, and not read
// from that constant, on purpose, as cutReadsChecked's are.
var cutReadsChangedIssueChecked = map[string]int{"comment": 1000, "document": 1000}

// TestASearchAtACutReadsEachChangedIssueOnceForAllItsWindows holds the document, comment, ask and
// message arms of a search at a past time, where every issue changed after the cut, to reading each
// issue as it stood at the cut once, and not once for each window of it the arm checks or for each
// post the arm's item map tests: each arm runs its issue read at most once for each issue of the
// project searched, and at least once. It holds the comment and document arms besides to checking
// as many windows as their corpus sets (cutReadsChangedIssueChecked), to walking at most
// cutReadsChangedIssueWalk blocks, and to reading at most cutReadsChangedIssuePerWindow blocks
// beyond their walk for each window their test checks; the ask and message arms have no such
// bounds. And it holds the item maps of the ask and message arms (searchAsOfPostWindows) to testing
// the posts of the project searched alone, and to reading no row as it stood at the cut, an
// issue's or a post's (cutReadsMapProblems), with two controls of their own: one plants maps that
// test every post of every project (cutReadsMapControl), and one plants the status filter in the
// ask arm's map (cutReadsMapReadControl).
//
// It holds two searches more to the same reads, each narrowed by a filter whose test reads a row
// at the cut (cutReadsFilters): one by the status most of the project's issues hold, which each arm
// reads of a window's issue at the cut (searchAsOfIssueStatus), and one by an updated_since that
// some posts pass and some fail, which the post arms read of a post at the cut through its shadow
// (searchAsOfEditedAt). A filter is a test of each window the walk tests: an arm of the search
// narrowed by the status reads an issue as it stood at the cut at most once more for each window it
// checks, and an item map that tested a filter would read the filter's state once for each post of
// its scope, which the map's check finds. Each filtered search must answer results, as the search
// with no filter must (cutReadsMeaningStatement). The bounds of the comment and document arms'
// windows checked, walk and blocks are the search with no filter's alone. Each search is one row of
// the test's table, which holds what the test expects of that search and the control it plants.
//
// On production most of these arms' windows belong to an issue whose updated_at is after the cut,
// so asof.IssueUnchangedAfter fails for it and each read of such an issue at the cut goes to the
// issues shadow, about 22 to 28 blocks; and the ask and message arms test every post of their
// scope in their map, before their walk, of which production holds 10,388 asks and 29,642 messages
// (asOfProductionCounts). The corpus is newCutReadsCorpus's, as
// TestASearchAtACutReadsNoMoreBlocksPerArmThanThePresent's is, with few issues
// (cutReadsSharedIssuesCounts), and every issue's updated_at set after the cut, which sends each
// issue's read to the shadow (the shadow reads the events, none of which is after the cut, so the
// issue at the cut is its present row's and every answer is as before). The issue read is the
// scans of the issues table in the arm's plan other than its present rows' (present_issue;
// cutReadsArmBlocks). The corpus's two projects each hold asks and messages, which the test
// requires, so that a map of every project's posts reads more posts than the project searched
// holds; and every ask is of an issue, which the test requires too, since the ask map reads the
// project of an ask of no issue at the cut, from its document (searchAsOfAskDocumentProject).
//
// The bounds are the arm's own reads at the cut, as cutReadsPerWindow's and cutReadsWalk's are,
// and not a ratio with the same arm at the present, whose blocks move with its plan on this
// corpus.
func TestASearchAtACutReadsEachChangedIssueOnceForAllItsWindows(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	built := newCutReadsCorpus(t, cutReadsSharedIssuesCounts, false)
	database, cut, project, issues := built.database, built.cut, built.project, built.issues
	if _, err := database.Pool.Exec(ctx, `update public.issues set updated_at = $1`, cut.Time().Add(time.Minute)); err != nil {
		t.Fatalf("set every issue's updated_at after the cut: %v", err)
	}
	if _, err := database.Pool.Exec(ctx, "vacuum analyze public.issues"); err != nil {
		t.Fatalf("vacuum public.issues: %v", err)
	}
	t.Logf("the project searched, %s, holds %d issues and these windows: %s", project, issues, cutReadsWindowCounts(t, database, project))
	t.Logf("the tables the cut's plan weighs, as the planner reads them: %s", cutReadsTableStates(t, database))

	embedder := &fakeEmbedder{vectors: map[string][]float32{searchAtCutQuery: queryVector()}}
	statements := &statementCounter{}
	handler, _, _, _ := newRegisteredTestServer(t, testServerOptions{store: database, tracer: statements, embedder: embedder, cutStatementBound: cutRoutedStatementBound})
	posts, others := cutReadsProjectPosts(t, database, project)
	for kind, count := range others {
		if count == 0 {
			t.Fatalf("the corpus holds no %s outside %s: a map of every project's posts would read no more than the project's, so no check of the %s arm's map could fail", kind, project, kind)
		}
	}
	var issueless int
	if err := database.Pool.QueryRow(ctx, `select count(*) from public.asks where issue_key is null`).Scan(&issueless); err != nil {
		t.Fatalf("count the asks of no issue: %v", err)
	}
	if issueless != 0 {
		t.Fatalf("the corpus holds %d asks of no issue, want none: the ask arm's item map reads the project of such an ask at the cut, from its document (searchAsOfAskDocumentProject), which its check of reading no row at the cut would take for a filter's read",
			issueless)
	}
	status, since := cutReadsFilters(t, database, project, cut)
	// Each row is one search and what the test expects of it: name names it in the log and in a
	// failure; narrowed is the filter it adds to the search of project, none in the first row;
	// perWindowBounded holds its comment and document arms to cutReadsChangedIssueChecked,
	// cutReadsChangedIssueWalk and cutReadsChangedIssuePerWindow; statusRead is whether its filter
	// reads the issue of each window an arm checks as it stood at the cut (searchAsOfIssueStatus); and
	// control, where it is set, plants a fault of the item maps' bounds on a copy of its meaning
	// statement.
	for _, search := range []struct {
		name             string
		narrowed         url.Values
		perWindowBounded bool
		statusRead       bool
		control          func(statement explaintest.Statement)
	}{
		{name: "the search with no filter", perWindowBounded: true,
			control: func(statement explaintest.Statement) { cutReadsMapControl(t, database, statement, posts, project) }},
		{name: "the search narrowed by the status " + status, narrowed: url.Values{"status": {status}}, statusRead: true,
			control: func(statement explaintest.Statement) {
				cutReadsMapReadControl(t, database, statement, cut, posts["ask"], project)
			}},
		{name: "the search narrowed by the updated_since " + since.Format(time.RFC3339Nano),
			narrowed: url.Values{"updated_since": {since.Format(time.RFC3339Nano)}}},
	} {
		query := url.Values{"q": {searchAtCutQuery}, "project": {project}}
		maps.Copy(query, search.narrowed)
		statement := cutReadsMeaningStatement(t, statements, handler, "/api/v1/search/results?"+query.Encode(), cut)
		arms := cutReadsArmBlocks(t, database, statement)
		for _, kind := range []string{"comment", "document", "ask", "message"} {
			arm := cutReadsArmOf(t, arms, kind)
			bound, bounded := cutReadsChangedIssuePerWindow[kind]
			bounded = bounded && search.perWindowBounded
			walkBound, want := cutReadsChangedIssueWalk[kind], cutReadsChangedIssueChecked[kind]
			own, mapped := posts[kind]
			bounds, mapReads := "no bound", ""
			if bounded {
				bounds = fmt.Sprintf("bounds: a walk of %v blocks, %d windows checked and %v blocks a window", walkBound, want, bound)
			}
			if mapped {
				mapReads = fmt.Sprintf("; its item map tested %.0f posts, of the %.0f %s holds, and read an issue as it stood then %.0f times and a shadow's events %.0f times",
					arm.postRows, own, project, arm.mapIssueReads, arm.mapEventReads)
			}
			t.Logf("%s: at the cut the %s arm read %.0f blocks, %.0f of them in its walk, for %.0f windows checked, %.2f blocks a window beyond its walk (%s)%s; it read an issue as it stood then %.0f times in all, for the %d issues of %s; by scan:\n%s",
				search.name, kind, arm.blocks, arm.walk, arm.checked, arm.perWindow(), bounds, mapReads, arm.issueReads, issues, project, arm.reads)
			// Each arm reads the issue of the windows it keeps once, and the status filter reads the
			// issue of each window the test checks once more.
			most, each := float64(issues), fmt.Sprintf("the %d issues of %s", issues, project)
			if search.statusRead {
				most += arm.checked
				each += fmt.Sprintf(" and the %.0f windows it checked", arm.checked)
			}
			if arm.issueReads > most {
				t.Errorf("%s: at the cut the %s arm read an issue as it stood then %.0f times for the %.0f windows it checked, more than once for each of %s: it read the issue once for each window or each post",
					search.name, kind, arm.issueReads, arm.checked, each)
			}
			if arm.issueReads == 0 {
				t.Errorf("%s: at the cut the %s arm read no issue as it stood then for the %.0f windows it checked, though every issue of %s changed after the cut: it took each issue's present row",
					search.name, kind, arm.checked, project)
			}
			if bounded {
				for _, problem := range arm.problems(kind, want, walkBound, bound) {
					t.Errorf("%s: at the cut %s", search.name, problem)
				}
			}
			if mapped {
				for _, problem := range cutReadsMapProblems(kind, arm, own, project) {
					t.Errorf("%s: at the cut %s", search.name, problem)
				}
			}
		}
		if search.control != nil {
			search.control(statement)
		}
	}
}

// cutReadsProjectPosts is how many asks and how many messages project holds, by the arm that reads
// them ("ask", "message"), and how many every other project holds: an ask of an issue, and a
// message, is of its issue's project, and an ask of no issue of its document's. A message a
// delete marks is left out, as the message arm's map leaves it out.
func cutReadsProjectPosts(t *testing.T, database *store.Store, project string) (own, others map[string]float64) {
	t.Helper()
	rows, err := database.Pool.Query(t.Context(), `
		select 'ask', count(*) filter (where coalesce(i.project_key, a.project_key) = $1),
		       count(*) filter (where coalesce(i.project_key, a.project_key) <> $1)
		  from public.asks k
		  left join public.issues i on i.key = k.issue_key
		  left join public.artifacts a on a.id = k.artifact_id
		union all
		select 'message', count(*) filter (where i.project_key = $1), count(*) filter (where i.project_key <> $1)
		  from public.messages m join public.issues i on i.key = m.issue_key
		 where m.deleted_at is null`, project)
	if err != nil {
		t.Fatalf("count the asks and the messages of %s: %v", project, err)
	}
	defer rows.Close()
	own, others = map[string]float64{}, map[string]float64{}
	for rows.Next() {
		var kind string
		var mine, theirs int64
		if err := rows.Scan(&kind, &mine, &theirs); err != nil {
			t.Fatalf("scan the asks and the messages of %s: %v", project, err)
		}
		own[kind], others[kind] = float64(mine), float64(theirs)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("count the asks and the messages of %s: %v", project, err)
	}
	return own, others
}

// cutReadsFilters is a status and an updated_since by which a search of project at cut keeps some
// windows of each arm the filter tests and drops others, each read as the arms' filters read it at
// the cut: status, the status most of project's issues hold at the cut (searchAsOfIssueStatus),
// and since, the median of the times project's comments, asks and messages were last written as
// they stood at the cut, the edited_at their shadow holds then (searchAsOfEditedAt), else their
// created_at. A comment or an ask is of project where its issue is, or, of no issue, where its
// document is, and a message where its issue is; a post made after the cut, and a comment or a
// message a delete marks, are left out, as the arms leave them out.
//
// It fails the test unless some of project's issues hold status at the cut and some hold another
// status, and unless, of each kind of post, some of project's posts of that kind were written at
// or after since and some before: a filter that splits no issue, or no post of a kind, keeps every
// window of an arm or none, and a search narrowed by it tests no filter there. since is read back
// from its RFC 3339 text, as the search route reads updated_since (parseSearchFilters), so the
// arguments a statement takes from it are the route's own.
func cutReadsFilters(t *testing.T, database *store.Store, project string, cut asof.Cut) (status string, since time.Time) {
	t.Helper()
	ctx := t.Context()
	at := cut.Literal()
	statuses, err := asof.Bind(`
		with issue_status as (
		  select `+searchAsOfIssueStatus("present_issue", at)+` as status
		    from public.issues present_issue
		   where present_issue.project_key = $1
		), most as (
		  select status from issue_status where status is not null group by 1 order by count(*) desc, 1 limit 1
		)
		select most.status, count(*) filter (where s.status = most.status), count(*) filter (where s.status <> most.status)
		  from most, issue_status s
		 group by most.status`, cut)
	if err != nil {
		t.Fatalf("bind the read of the statuses of %s's issues to the cut: %v", project, err)
	}
	var holding, other int
	if err := database.Pool.QueryRow(ctx, statuses, project).Scan(&status, &holding, &other); err != nil {
		t.Fatalf("read the status most issues of %s hold at the cut: %v", project, err)
	}
	if other == 0 {
		t.Fatalf("%d issues of %s hold the status %s at the cut and none holds another, want some: a search narrowed by it would drop no issue's windows",
			holding, project, status)
	}
	written, err := asof.Bind(`
		with written as (
		  select 'comment' as kind, coalesce(`+searchAsOfEditedAt("comments", "c.id")+`, c.created_at) as at
		    from public.comments c
		    left join public.issues i on i.key = c.issue_key
		    left join public.artifacts a on a.id = c.artifact_id
		   where c.deleted_at is null and c.created_at <= `+at+` and coalesce(i.project_key, a.project_key) = $1
		  union all
		  select 'ask', coalesce(`+searchAsOfEditedAt("asks", "k.id")+`, k.created_at)
		    from public.asks k
		    left join public.issues i on i.key = k.issue_key
		    left join public.artifacts a on a.id = k.artifact_id
		   where k.created_at <= `+at+` and coalesce(i.project_key, a.project_key) = $1
		  union all
		  select 'message', coalesce(`+searchAsOfEditedAt("messages", "m.id")+`, m.created_at)
		    from public.messages m join public.issues i on i.key = m.issue_key
		   where m.deleted_at is null and m.created_at <= `+at+` and i.project_key = $1
		), median as (
		  select percentile_disc(0.5) within group (order by at) as at from written
		)
		select written.kind, median.at, count(*) filter (where written.at >= median.at), count(*) filter (where written.at < median.at)
		  from median, written
		 group by written.kind, median.at
		 order by written.kind`, cut)
	if err != nil {
		t.Fatalf("bind the read of the times the posts of %s were last written to the cut: %v", project, err)
	}
	rows, err := database.Pool.Query(ctx, written, project)
	if err != nil {
		t.Fatalf("read the median of the times the posts of %s were last written at the cut: %v", project, err)
	}
	defer rows.Close()
	var median time.Time
	split := map[string]bool{}
	for rows.Next() {
		var kind string
		var after, before int
		if err := rows.Scan(&kind, &median, &after, &before); err != nil {
			t.Fatalf("scan the times the posts of %s were last written at the cut: %v", project, err)
		}
		if after == 0 || before == 0 {
			t.Fatalf("%d %ss of %s were last written at or after %s at the cut and %d before it, want some of each: a search narrowed by it would keep every %s window or none",
				after, kind, project, median, before, kind)
		}
		split[kind] = true
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read the median of the times the posts of %s were last written at the cut: %v", project, err)
	}
	for _, kind := range []string{"comment", "ask", "message"} {
		if !split[kind] {
			t.Fatalf("%s holds no %s at the cut, want some written at or after the median of its posts' times and some before", project, kind)
		}
	}
	since, err = time.Parse(time.RFC3339, median.UTC().Format(time.RFC3339Nano))
	if err != nil {
		t.Fatalf("read %s back as the search route reads updated_since: %v", median, err)
	}
	return status, since
}

// cutReadsMapProblems is how the item map of the ask or the message arm, of kind, broke its bounds
// in a search of project, one phrase each, or none: it read no post (cutReadsArm.postRows), so the
// count found no scan of the posts' table in the map's plan; it read more posts than own, the posts
// of that kind project holds (cutReadsProjectPosts), so it tested the posts of other projects; or
// it read a row as it stood at the cut (cutReadsMapReads).
func cutReadsMapProblems(kind string, arm cutReadsArm, own float64, project string) []string {
	var problems []string
	switch {
	case arm.postRows == 0:
		problems = append(problems, fmt.Sprintf("the %s arm's item map read no post of its kind: no scan of %s's table in the map's plan hands its posts up to its test",
			kind, kind))
	case arm.postRows > own:
		problems = append(problems, fmt.Sprintf("the %s arm's item map tested %.0f posts, more than the %.0f of its kind %s holds: it tested the posts of other projects",
			kind, arm.postRows, own, project))
	}
	if read := cutReadsMapReads(kind, arm); read != "" {
		problems = append(problems, read)
	}
	return problems
}

// cutReadsMapReads is cutReadsMapProblems' phrase for an item map of the ask or the message arm,
// of kind, that read a row as it stood at the cut, an issue's or a post's
// (cutReadsArm.mapIssueReads, mapEventReads), or "" for a map that read none: such a map read a
// filter's state at the cut once for each post of its scope, where the walk's test of each window
// (searchAsOfPostWindows' held) reads it once for each window it tests.
func cutReadsMapReads(kind string, arm cutReadsArm) string {
	if arm.mapIssueReads == 0 && arm.mapEventReads == 0 {
		return ""
	}
	return fmt.Sprintf("the %s arm's item map read an issue as it stood then %.0f times and a shadow's events %.0f times for the %.0f posts it tested: it read a filter's state at the cut for each post of its scope, and not in its test of each window",
		kind, arm.mapIssueReads, arm.mapEventReads, arm.postRows)
}

// cutReadsMapControl plants, on a copy of statement, the meaning statement of a search of project,
// item maps of the ask and the message arms that test every post of every project: each map's
// project test in the statement of one project (searchAsOfAsksOfProject,
// searchAsOfMessagesOfProject) made true. It runs the copy as cutReadsArmBlocks runs statement,
// which answers as statement does, since each walk reads the windows of project alone; and it
// fails the test unless cutReadsMapProblems finds each arm's map over its bound on the copy. own is
// the posts of each kind project holds (cutReadsProjectPosts).
func cutReadsMapControl(t *testing.T, database *store.Store, statement explaintest.Statement, own map[string]float64, project string) {
	t.Helper()
	planted := statement
	for _, test := range []string{searchAsOfAsksOfProject, searchAsOfMessagesOfProject} {
		if count := strings.Count(planted.SQL, test); count != 1 {
			t.Fatalf("the meaning statement holds %d of the item map's project test %q, want 1: the control has nothing to plant on", count, test)
		}
		planted.SQL = strings.Replace(planted.SQL, test, "true", 1)
	}
	arms := cutReadsArmBlocks(t, database, planted)
	for _, kind := range []string{"ask", "message"} {
		arm := cutReadsArmOf(t, arms, kind)
		problems := cutReadsMapProblems(kind, arm, own[kind], project)
		if len(problems) == 0 {
			t.Errorf("the control made the %s arm's item map test every post of every project, and its bound found nothing: the map tested %.0f posts, and %s holds %.0f",
				kind, arm.postRows, project, own[kind])
			continue
		}
		t.Logf("the control made the %s arm's item map test every post of every project, and its bound found it: %s", kind, problems[0])
	}
}

// cutReadsMapReadControl plants, on a copy of statement, the meaning statement of a search of
// project at cut narrowed by a status, the status filter in the ask arm's item map: the filter over
// the status at the cut of the ask's issue (searchStatusFilter over searchAsOfIssueStatusOf of
// k.issue_key), after the map's project test (searchAsOfAsksOfProject). The copy's map reads the
// issue of each ask it tests as it stood at the cut, and tests the asks of project alone, as
// statement's does. It runs the copy as cutReadsArmBlocks runs statement, and fails the test
// unless cutReadsMapProblems gives the phrase of a map that read a row at the cut
// (cutReadsMapReads) for the copy's ask arm. own is the asks project holds (cutReadsProjectPosts).
func cutReadsMapReadControl(t *testing.T, database *store.Store, statement explaintest.Statement, cut asof.Cut, own float64, project string) {
	t.Helper()
	if count := strings.Count(statement.SQL, searchAsOfAsksOfProject); count != 1 {
		t.Fatalf("the meaning statement holds %d of the ask map's project test %q, want 1: the control has nothing to plant on", count, searchAsOfAsksOfProject)
	}
	filter := searchStatusFilter(searchAsOfIssueStatusOf("k.issue_key", cut.Literal()))
	planted := statement
	planted.SQL = strings.Replace(statement.SQL, searchAsOfAsksOfProject, searchAsOfAsksOfProject+filter, 1)
	arm := cutReadsArmOf(t, cutReadsArmBlocks(t, database, planted), "ask")
	read := cutReadsMapReads("ask", arm)
	if read == "" || !slices.Contains(cutReadsMapProblems("ask", arm, own, project), read) {
		t.Errorf("the control planted the status filter in the ask arm's item map, and its bound found no read of a row at the cut: the map tested %.0f posts and read an issue as it stood then %.0f times and a shadow's events %.0f times",
			arm.postRows, arm.mapIssueReads, arm.mapEventReads)
		return
	}
	t.Logf("the control planted the status filter in the ask arm's item map, and its bound found it: %s", read)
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

// cutReadsCorpus is a corpus newCutReadsCorpus built: its database, the cut, an hour after its
// newest event, the project that holds the most issues, which each test of it searches, and how
// many issues that project holds.
type cutReadsCorpus struct {
	database *store.Store
	cut      asof.Cut
	project  string
	issues   int
}

// newCutReadsCorpus builds, in a database of its own, the corpus the tests of this file and of
// search_as_of_oracle_test.go read: the synthetic corpus (newAsOfSyntheticCorpus) at counts, its
// present tables derived from its event log, and every window of it embedded before the cut, an
// hour after the corpus's newest event, so that no item changed after the cut, under the stand-in
// embedder's identity (fakeEmbedder) and at a cosine of 0.3 to 0.95 with the query's vector
// (loadCutReadsWindows). With ties, forty windows of each kind of the project with the most issues
// take one vector, nearer the query's than any other, before the vector indexes are built, and the
// creating event of the comment of that project's first comment window becomes an edit's before
// the keyword table's fill. It then fills the keyword table past the cut (fillTextVersionsPast),
// builds the vector indexes again (asOfSyntheticFinish), records the embeddings project_key fill
// done, then vacuums and analyzes every table so later vacuums cannot change index-only scans' reads.
func newCutReadsCorpus(t *testing.T, counts asOfSyntheticCounts, ties bool) cutReadsCorpus {
	t.Helper()
	ctx := t.Context()
	database := storetest.Open(t)
	database.TextVersionsReachMargin = asOfReachMargin
	corpus := newAsOfSyntheticCorpus(t, counts.scaled(1))
	corpus.copyEvents(t, database)
	if derived, _ := deriveAsOfCorpus(t, database); !derived {
		t.Fatalf("derived no present table from corpus.events")
	}
	// No step below writes an issue's project, so the project that holds the most issues is read
	// once here.
	var project string
	var issues int
	if err := database.Pool.QueryRow(ctx, `select project_key, count(*) from public.issues group by 1 order by count(*) desc, 1 limit 1`).Scan(&project, &issues); err != nil {
		t.Fatalf("read the project with the most issues: %v", err)
	}
	cut := asof.CutAt(time.UnixMicro(corpus.newest).Add(time.Hour))
	dropAsOfSyntheticVectorIndexes(t, database)
	loadCutReadsWindows(t, database, corpus, (&fakeEmbedder{}).Identity())
	if ties {
		for _, kind := range searchIndexedKinds {
			if _, err := database.Pool.Exec(t.Context(), `update public.embeddings set embedding = $2::vector
				where kind = $1 and id in (select id from public.embeddings where kind = $1 and project_key = $3
					order by id limit 40)`,
				searchMeaningArmKinds[kind], embed.Literal(angledVector(0.99, 2)), project); err != nil {
				t.Fatal(err)
			}
		}
		// A retained or seeded comment can acquire its first keyword version from an edit, with
		// no creating event. Its row and positive windows still exist; main must refuse them.
		tag, err := database.Pool.Exec(t.Context(), `update public.events set type = 'comment.edited'
			where type in ('comment.created', 'comment.answered') and payload->>'id' = (
				select split_part(split_part(id, '#', 1), '/', 2) from public.embeddings
				where kind = 'comment_block' and project_key = $1
				order by id limit 1)`, project)
		if err != nil || tag.RowsAffected() != 1 {
			t.Fatalf("make one retained comment without a creating event: rows=%d err=%v", tag.RowsAffected(), err)
		}
	}
	fillTextVersionsPast(t, database, cut)
	asOfSyntheticFinish(t, database, "128MB", 0)
	recordEmbeddingProjectKeyFill(t, database, true)
	// The meaning statements also read tables inherited from the template or written while
	// deriving the corpus. Settle their visibility maps after the last write, before counting
	// blocks: a later vacuum can otherwise remove an index-only scan's heap fetches.
	if _, err := database.Pool.Exec(ctx, "vacuum analyze"); err != nil {
		t.Fatalf("vacuum the corpus database: %v", err)
	}
	return cutReadsCorpus{database: database, cut: cut, project: project, issues: issues}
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
		cutRoutedPageCheck(0))
}

// cutReadsArm is what one meaning arm's subtree read: the shared buffers it hit and read, the
// rows its root answered, the buffers of its walk (the scan of embeddings and the nodes under it),
// the windows its test checked at a cut (the rows the walk handed up to it, searchAsOfWindows'
// level e), how many times it read an issue as it stood at the cut (issueReads), the issue,
// document and comment arms' own version reads (versionReads, physical scans of
// cutReadsVersionTables' relation for the kind, a bitmap heap scan and its index children counted
// once; cutReadsArmBlocks), for the ask and message arms the rows their item map read from their
// posts' table (cutReadsPostTables), which are the posts the map tests (searchAsOfPostWindows),
// and the reads of a row as it stood at the cut in that map's plan:
// an issue's (mapIssueReads), counted as issueReads counts them, and the reads of events
// (mapEventReads), which in the map only a shadow makes, an issue's or a post's. For the test's log
// it holds the buffers each kind of node of the arm read itself (its own less its children's)
// with how often it ran, the most first.
type cutReadsArm struct {
	blocks, rows                 float64
	walk, checked                float64
	issueReads, versionReads     float64
	postRows                     float64
	mapIssueReads, mapEventReads float64
	reads                        string
}

// cutReadsPostTables is the table of the posts the item map of the ask and the message arm reads
// (searchAsOfPostWindows), by the arm's window kind. The map's plan is the one named
// cutReadsItemMap, and each row its own scan of that table hands up, the one in the map's plan and
// in no subplan of it, is a post the map tests, since the map's project test is a filter of that
// scan (searchAsOfAsksOfProject, searchAsOfMessagesOfProject). No other read of the table counts:
// a read in a subplan of the map, such as a shadow's for a filter a search sets or for the document
// of an ask of no issue, and a read outside the map, such as the ask arm's read of a window's ask
// whose issue does not exist at the cut (searchAsOfAskWindowProject).
var cutReadsPostTables = map[string]string{"ask_part": "asks", "message_block": "messages"}

// cutReadsVersionTables is the version relation counted for the issue, document and comment
// meaning arms, by window kind. The issue arm counts its search_text_versions probe alone, not
// the primary document's artifacts and artifact_versions probes: those depend on the same
// filtered issue, but are separate reads, not additional reads of the issue's version. The
// document arm reads its newest artifact_versions row; the comment arm reads its version at the
// cut in search_text_versions. The ask and message arms' version reads are not counted.
var cutReadsVersionTables = map[string]string{
	"issue": "search_text_versions", "document_block": "artifact_versions",
	"comment_block": "search_text_versions",
}

// cutReadsItemMap is the name a plan gives the plan of the item map of the ask and the message
// arms, the MATERIALIZED member item_tests of each arm's walk (searchAsOfPostWindows).
const cutReadsItemMap = "CTE item_tests"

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

// explainSearch runs statement as EXPLAIN (options, FORMAT JSON) runs times in one transaction of
// its own, under the settings of scan (searchScanSettings) with jit off (asOfJITOff says why), and
// answers the last run's plan. what names the statement in a failure. A caller that counts shared
// buffers runs it twice: the first run warms the buffers and the second counts them.
func explainSearch(t *testing.T, database *store.Store, statement explaintest.Statement, scan []string, options, what string, runs int) json.RawMessage {
	t.Helper()
	return explainSearchSamples(t, database, statement, scan, options, what, runs-1, 1)
}

// explainSearchSamples runs statement under explainSearch's settings in one transaction: warmups
// runs, whose plans it does not decode, then countedRuns counted runs. It answers the whole plan
// of the counted run whose root hit and read the fewest shared buffers, first on a tie. Multiple
// counted runs must agree on their ordered nodes' plan and row work (countSpeedStatement), apart
// from buffer counts and HeapFetches, which depends on the visibility map. A sole counted run
// needs no node walk.
func explainSearchSamples(t *testing.T, database *store.Store, statement explaintest.Statement, scan []string, options, what string, warmups, countedRuns int) json.RawMessage {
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
	var chosen json.RawMessage
	var work []explaintest.Node
	fewest := math.Inf(1)
	var raw []byte
	for run := range warmups + countedRuns {
		if err := tx.QueryRow(ctx, "explain ("+options+", format json) "+statement.SQL, statement.Args...).Scan(&raw); err != nil {
			t.Fatalf("explain the %s: %v", what, err)
		}
		if run < warmups {
			continue
		}
		plan := explaintest.OnePlan(t, raw)
		if countedRuns == 1 {
			return plan
		}
		nodes := explaintest.Nodes(t, plan)
		blocks := nodes[0].SharedHitBlocks + nodes[0].SharedReadBlocks
		for at := range nodes {
			nodes[at].SharedHitBlocks = 0
			nodes[at].SharedReadBlocks = 0
			nodes[at].HeapFetches = 0
		}
		if work == nil {
			work = nodes
		} else if !reflect.DeepEqual(work, nodes) {
			t.Fatalf("two counts of the %s answer different plan or row work:\nfirst: %+v\nthen: %+v", what, work, nodes)
		}
		if blocks < fewest {
			chosen, fewest = plan, blocks
		}
	}
	return chosen
}

// cutReadsArmBlocks runs statement as EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) under the meaning
// scan's settings in one transaction: one warm-up run and two counted runs (explainSearchSamples).
// It answers each meaning arm by its window kind (meaningArms), with every field and the reads
// by scan taken from the one counted run whose root read the fewest shared buffers, first on a
// tie.
//
// Boundary controls show that catalog-cache loss before a counted run can add
// shared buffers to that run. Taking the fewest of two counted runs can absorb one such transient
// inflation at a boundary; the samples must still agree on their plan and row work.
//
// An arm's issue reads are the loops of its scans of the issues table whose alias is not
// present_issue's: the issues shadow's, which every arm but the issue arm reads after its walk for
// each distinct issue that changed after the cut (searchAsOfKeptIssues), and the status at the cut
// (searchAsOfIssueStatus), which a search that narrows by no status does not run. Every present
// read of an issue is aliased present_issue: the issue arm's test, each project filter
// (searchAsOfIssueProject, searchAsOfProjectIssues), the read of the kept windows' issues and the
// ask and message arms' test that a window's issue exists at the cut (asof.IssueAtCut). A node
// that never ran has no loops, and so counts none. The issue, document and comment arms' version
// reads are the loops of physical scans of cutReadsVersionTables' relation for that kind
// (tree.physicalScanOf): a bitmap heap scan and its index children count once. The issue and
// comment arms count their version lateral's search_text_versions scans, the document arm its
// newest-version lateral's artifact_versions scans. The issue's primary-document probes are not
// reads of its own version and do not count. Arms absent from cutReadsVersionTables count no
// version reads. The reads of the ask and message arms' item maps are those of the nodes under
// the plan named cutReadsItemMap in the arm (cutReadsArm).
func cutReadsArmBlocks(t *testing.T, database *store.Store, statement explaintest.Statement) map[string]cutReadsArm {
	t.Helper()
	const warmups, countedRuns = 1, 2
	plan := explainSearchSamples(t, database, statement, searchMeaningScanAtACut, "analyze, buffers", "meaning statement", warmups, countedRuns)
	tree := newSearchPlanTree(t, plan)
	catalog := newPlanIndexCatalog(database)
	arms, found := tree.meaningArms(t, catalog)
	if !found {
		t.Fatalf("the meaning statement's plan holds no kinds union:\n%s", explaintest.Outline(t, plan))
	}
	walkLevel := func(at int) bool {
		node := tree.nodes[at]
		return node.Type == "Subquery Scan" && cutReadsWalkLevel.MatchString(node.Alias)
	}
	read := make(map[string]cutReadsArm, len(arms))
	for kind, nodes := range arms {
		root := tree.nodes[nodes[0]]
		arm := cutReadsArm{blocks: root.SharedHitBlocks + root.SharedReadBlocks, rows: root.Rows * root.Loops,
			reads: cutReadsByScan(tree, nodes)}
		posts, mapped := cutReadsPostTables[kind]
		versions, counted := cutReadsVersionTables[kind]
		// Sum scan subtrees once: a correlated second read is already in its parent scan's
		// buffers, and a bitmap heap scan includes its index children.
		for _, at := range nodes {
			if tree.relationOf(t, at, catalog) == "embeddings" && !tree.underRelation(t, at, "embeddings", catalog) {
				arm.walk += tree.nodes[at].SharedHitBlocks + tree.nodes[at].SharedReadBlocks
			}
		}
		for _, at := range nodes {
			node := tree.nodes[at]
			if walkLevel(at) && !tree.above(at, walkLevel) {
				arm.checked += node.Rows * node.Loops
			}
			relation := tree.relationOf(t, at, catalog)
			if relation == "issues" && !strings.HasPrefix(node.Alias, "present_issue") {
				arm.issueReads += node.Loops
			}
			if counted && relation == versions && tree.physicalScanOf(t, at, relation, catalog) {
				arm.versionReads += node.Loops
			}
			if !mapped || node.SubplanName != cutReadsItemMap {
				continue
			}
			for _, under := range explaintest.Subtree(tree.nodes, at) {
				scan := tree.nodes[under]
				switch relation := tree.relationOf(t, under, catalog); {
				case relation == posts && scan.Subplan == node.Subplan && tree.physicalScanOf(t, under, posts, catalog):
					arm.postRows += scan.Rows * scan.Loops
				case relation == "issues" && !strings.HasPrefix(scan.Alias, "present_issue"):
					arm.mapIssueReads += scan.Loops
				case relation == "events":
					arm.mapEventReads += scan.Loops
				}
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
