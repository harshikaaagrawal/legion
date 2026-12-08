package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/api/apicode"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
)

// fullIssueRead is an issue holding one of everything GET /api/v1/issues/{key} answers, so a
// test of the read exercises every statement its batches queue.
type fullIssueRead struct {
	key     string
	openAsk string
}

// buildFullIssueRead writes, through the API alone, an issue with two documents of several
// versions each - one approved at its latest version, one with an open approval request - a
// file, an open ask with a reply and one without, an answered ask, a child with a grandchild and
// a link of its own, an external link, a blocker and an issue it blocks, and another issue's
// mention of both the issue and one of its asks, so its backlink counts are not zero.
func buildFullIssueRead(t *testing.T, handler http.Handler) fullIssueRead {
	t.Helper()
	createReferenceAPIProject(t, handler, "BATCH")
	createReferenceAPIProject(t, handler, "CITE")

	created := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]any{
		"project": "BATCH", "title": "Batched issue read", "spec": "# Spec\n\nThe issue's own document.\n",
	}, "alice")
	if created.Code != http.StatusCreated {
		t.Fatalf("create the read's issue: status=%d body=%s", created.Code, created.Body.String())
	}
	issue := decodeBody[model.Issue](t, created)

	blocker := createReferenceAPIIssue(t, handler, "BATCH")
	if patched := dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+issue.Key, map[string]any{
		"blocked_by":     []string{blocker.Key},
		"external_links": []map[string]string{{"url": "https://example.com/batched-issue-read"}},
	}, "alice"); patched.Code != http.StatusOK {
		t.Fatalf("block and link the issue: status=%d body=%s", patched.Code, patched.Body.String())
	}
	blocked := createOutcomeIssue(t, handler, "BATCH", "Waits on the batched issue read")
	if patched := dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+blocked, map[string]any{
		"blocked_by": []string{issue.Key},
	}, "alice"); patched.Code != http.StatusOK {
		t.Fatalf("block another issue on the issue: status=%d body=%s", patched.Code, patched.Body.String())
	}

	approved := uploadIssueDocument(t, handler, issue.Key, "Design notes.md", "# Design\n\nFirst.\n")
	uploadIssueDocument(t, handler, issue.Key, "Design notes.md", "# Design\n\nSecond.\n")
	awaiting := uploadIssueDocument(t, handler, issue.Key, "Rollout plan.md", "# Rollout\n\nFirst.\n")
	uploadIssueDocument(t, handler, issue.Key, "Rollout plan.md", "# Rollout\n\nSecond.\n")
	if response := multipartRequest(t, handler, "/api/v1/issues/"+issue.Key+"/artifacts",
		map[string]string{"name": "notes.txt"}, "notes.txt", "text/plain", []byte("a file, not a document\n"), "alice",
	); response.Code != http.StatusCreated {
		t.Fatalf("upload the issue's file: status=%d body=%s", response.Code, response.Body.String())
	}
	if review := dispatchRequest(t, handler, http.MethodPost, "/api/v1/artifacts/"+approved.ID+"/reviews", map[string]any{
		"state": "approved",
	}, "alice"); review.Code != http.StatusCreated && review.Code != http.StatusOK {
		t.Fatalf("approve the design notes: status=%d body=%s", review.Code, review.Body.String())
	}
	if requested := sessionRequest(t, handler, http.MethodPost, "/api/v1/artifacts/"+awaiting.ID+"/approval-requests", map[string]any{
		"actor": sessionActor(), "summary": "The rollout plan is ready to read.",
	}); requested.Code != http.StatusCreated && requested.Code != http.StatusOK {
		t.Fatalf("request approval of the rollout plan: status=%d body=%s", requested.Code, requested.Body.String())
	}

	replied := createIssueAsk(t, handler, issue.Key, "Which release should ship first?")
	if reply := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues/"+issue.Key+"/comments", map[string]any{
		"body": "The one with the migration.", "ask_id": replied,
	}, "alice"); reply.Code != http.StatusCreated {
		t.Fatalf("reply to the open ask: status=%d body=%s", reply.Code, reply.Body.String())
	}
	createIssueAsk(t, handler, issue.Key, "Who owns the rollout?")
	answered := createIssueAsk(t, handler, issue.Key, "Is the migration reversible?")
	if response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/asks/"+answered+"/answer", map[string]any{
		"selected": []string{"Yes"},
	}, "alice"); response.Code != http.StatusOK {
		t.Fatalf("answer the answered ask: status=%d body=%s", response.Code, response.Body.String())
	}

	child := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]any{
		"project": "BATCH", "title": "Child of the read", "parent": issue.Key,
	}, "alice")
	if child.Code != http.StatusCreated {
		t.Fatalf("create the child: status=%d body=%s", child.Code, child.Body.String())
	}
	childKey := decodeBody[model.Issue](t, child).Key
	if linked := dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+childKey, map[string]any{
		"external_links": []map[string]string{{"url": "https://example.com/child"}},
	}, "alice"); linked.Code != http.StatusOK {
		t.Fatalf("link the child: status=%d body=%s", linked.Code, linked.Body.String())
	}
	if grandchild := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]any{
		"project": "BATCH", "title": "Grandchild of the read", "parent": childKey,
	}, "alice"); grandchild.Code != http.StatusCreated {
		t.Fatalf("create the grandchild: status=%d body=%s", grandchild.Code, grandchild.Body.String())
	}

	citer := createReferenceAPIIssue(t, handler, "CITE")
	if message := sessionRequest(t, handler, http.MethodPost, "/api/v1/issues/"+citer.Key+"/messages", map[string]any{
		"actor": sessionActor(),
		"body":  "Blocked on dispatch://" + issue.Key + " and dispatch://" + issue.Key + "/ask/" + replied + ".",
	}); message.Code != http.StatusCreated {
		t.Fatalf("cite the issue and its ask: status=%d body=%s", message.Code, message.Body.String())
	}
	return fullIssueRead{key: issue.Key, openAsk: replied}
}

// createIssueAsk opens one question on the issue and returns its id.
func createIssueAsk(t *testing.T, handler http.Handler, key, question string) string {
	t.Helper()
	response := sessionRequest(t, handler, http.MethodPost, "/api/v1/issues/"+key+"/asks", map[string]any{
		"question": question,
		"options":  []map[string]string{{"label": "Yes"}, {"label": "No"}},
		"actor":    sessionActor(),
	})
	if response.Code != http.StatusCreated {
		t.Fatalf("create issue ask %q: status=%d body=%s", question, response.Code, response.Body.String())
	}
	return decodeBody[model.Ask](t, response).ID
}

// sequentialIssueRead builds getIssue's body from the loaders the other routes call, in the order
// getIssue once called them, written with WriteJSON's own encoding into the one type the read
// answers (issueDetail). loadArtifacts and queryOwnerAsks send the same queueArtifactDetails and
// queueAskReadDetails the read queues, so the comparison checks how readIssue puts its two batches
// and its answer together, not those detail statements themselves. The read it is compared with
// sends no `Dispatch-Trees` header, so neither path carries a display tree.
func sequentialIssueRead(t *testing.T, deps Deps, key string) []byte {
	t.Helper()
	served := directServer(deps)
	ctx := context.Background()
	pool := deps.Store.Pool
	issue, progress, err := served.loadIssueWithProgress(ctx, pool, key)
	if err != nil {
		t.Fatalf("load the issue: %v", err)
	}
	var blocks []string
	if err := pool.QueryRow(ctx, issueBlocksStatement, issue.Key).Scan(&blocks); err != nil {
		t.Fatalf("read the issues it blocks: %v", err)
	}
	artifacts, err := served.loadArtifacts(ctx, pool, issue.Key)
	if err != nil {
		t.Fatalf("load the artifacts: %v", err)
	}
	asks, replies, err := served.queryOwnerAsks(ctx, pool, model.Actor{}, issueOwner(issue.Key), "open")
	if err != nil {
		t.Fatalf("load the open asks: %v", err)
	}
	rows, err := pool.Query(ctx, issueChildrenStatement, issue.Key)
	if err != nil {
		t.Fatalf("query the children: %v", err)
	}
	children, err := scanIssueChildren(rows)
	rows.Close()
	if err != nil {
		t.Fatalf("load the children: %v", err)
	}
	gateRows, err := pool.Query(ctx, issueDesignGatesStatement, issue.Key, model.GatedStepsKnown)
	if err != nil {
		t.Fatalf("query the design gates: %v", err)
	}
	gates, err := scanIssueDesignGates(gateRows)
	gateRows.Close()
	if err != nil {
		t.Fatalf("load the design gates: %v", err)
	}
	stepRows, err := pool.Query(ctx, issueGatedStepsStatement, issue.Key)
	if err != nil {
		t.Fatalf("query the project's gated steps: %v", err)
	}
	steps, err := scanIssueGatedSteps(stepRows)
	stepRows.Close()
	if err != nil {
		t.Fatalf("load the project's gated steps: %v", err)
	}
	counts, err := refs.BacklinkCounts(ctx, pool, model.Actor{}, "issue", []string{issue.Key}, nil)
	if err != nil {
		t.Fatalf("count the issue's backlinks: %v", err)
	}
	var comments int
	if err := pool.QueryRow(ctx, issueCommentCountStatement, issue.Key).Scan(&comments); err != nil {
		t.Fatalf("count the issue's comments: %v", err)
	}
	recorder := httptest.NewRecorder()
	WriteJSON(recorder, http.StatusOK, issueDetail{
		Issue:             issue,
		Blocks:            blocks,
		Progress:          progress,
		ApprovalGate:      issueApprovalGate(issue, steps, artifacts),
		CommentCount:      comments,
		Artifacts:         artifactReads(artifacts, nil),
		OpenAsks:          issueOpenAsksOf(asks, replies, nil),
		Children:          children,
		DesignGates:       gates,
		ReferencedByCount: counts[issue.Key],
	})
	return recorder.Body.Bytes()
}

// The batched read answers exactly what the sequential loaders answered, byte for byte: the two
// paths run the same statements and the same scans, so an issue holding one of everything reads
// the same either way.
func TestBatchedIssueReadAnswersTheSequentialLoadersBytes(t *testing.T) {
	t.Parallel()
	handler, _, deps := newTestServer(t, testServerOptions{})
	fixture := buildFullIssueRead(t, handler)

	response := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues/"+fixture.key, nil, "alice")
	if response.Code != http.StatusOK {
		t.Fatalf("read the issue: status=%d body=%s", response.Code, response.Body.String())
	}
	want := sequentialIssueRead(t, deps, fixture.key)
	if got := response.Body.String(); got != string(want) {
		t.Fatalf("the batched read answered\n%s\nthe sequential loaders answered\n%s", got, want)
	}
	for _, part := range []string{
		`"external_links":[{"url":"https://example.com/batched-issue-read","kind":"url"}]`,
		`"state":"approved"`, `"state":"awaiting"`, `"kind":"file"`,
		`"last_reply"`, `"open_asks":[`, `"children":[`,
	} {
		if !strings.Contains(response.Body.String(), part) {
			t.Fatalf("the read answered no %s: %s", part, response.Body.String())
		}
	}
	read := decodeBody[struct {
		Blocks    []string `json:"blocks"`
		Artifacts []struct {
			Kind     string `json:"kind"`
			Versions []struct {
				Number int `json:"number"`
			} `json:"versions"`
		} `json:"artifacts"`
		OpenAsks []struct {
			ID                string `json:"id"`
			OpenedEventID     *int64 `json:"opened_event_id"`
			ReferencedByCount *int   `json:"referenced_by_count"`
		} `json:"open_asks"`
		Children          []struct{} `json:"children"`
		ReferencedByCount int        `json:"referenced_by_count"`
	}](t, response)
	if read.ReferencedByCount == 0 {
		t.Fatal("the issue's referenced_by_count is zero though another issue cites it")
	}
	if len(read.Children) != 1 {
		t.Fatalf("children = %d, want the one child", len(read.Children))
	}
	if len(read.Blocks) != 1 {
		t.Fatalf("blocks = %v, want the one issue blocked by it", read.Blocks)
	}
	if len(read.Artifacts) != 4 {
		t.Fatalf("artifacts = %d, want the spec, two documents and the file", len(read.Artifacts))
	}
	for _, artifact := range read.Artifacts {
		if artifact.Kind == "doc" && len(artifact.Versions) == 0 {
			t.Fatal("a document carries no version")
		}
	}
	cited := false
	for _, ask := range read.OpenAsks {
		if ask.OpenedEventID == nil || ask.ReferencedByCount == nil {
			t.Fatalf("open ask %q carries no opened_event_id or referenced_by_count", ask.ID)
		}
		if ask.ID == fixture.openAsk && *ask.ReferencedByCount > 0 {
			cited = true
		}
	}
	if !cited {
		t.Fatal("the cited ask's referenced_by_count is zero though another issue's message cites it")
	}
	if len(read.OpenAsks) != 3 {
		t.Fatalf("open asks = %d, want the two questions and the approval request, never the answered ask", len(read.OpenAsks))
	}
}

// An issue's read says how many comments the issue holds - a reply to an ask among them, each
// comment its comment list answers - so a reader of the issue alone knows it has comments to
// read, where before the read said nothing of them and a reader that read only the issue missed
// what its comments held. An issue with none leaves the count out.
func TestAnIssueReadSaysHowManyCommentsItHolds(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	createReferenceAPIProject(t, handler, "TALK")
	commented := createReferenceAPIIssue(t, handler, "TALK")
	quiet := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]any{
		"project": "TALK", "title": "An issue nobody commented on",
	}, "alice")
	if quiet.Code != http.StatusCreated {
		t.Fatalf("create the quiet issue: status=%d body=%s", quiet.Code, quiet.Body.String())
	}
	quietKey := decodeBody[model.Issue](t, quiet).Key
	asked := createIssueAsk(t, handler, commented.Key, "Should the epic split in two?")
	for _, comment := range []map[string]any{
		{"body": "I want to split this epic in two: CSV export and PDF export."},
		{"body": "Agreed."},
		{"body": "Yes, split it.", "ask_id": asked},
	} {
		if response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues/"+commented.Key+"/comments", comment, "chen"); response.Code != http.StatusCreated {
			t.Fatalf("comment on %s: status=%d body=%s", commented.Key, response.Code, response.Body.String())
		}
	}
	read := func(key string) map[string]any {
		t.Helper()
		response := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues/"+key, nil, "alice")
		if response.Code != http.StatusOK {
			t.Fatalf("read %s: status=%d body=%s", key, response.Code, response.Body.String())
		}
		return decodeBody[map[string]any](t, response)
	}
	if count, held := read(commented.Key)["comment_count"]; count != float64(3) {
		t.Errorf("the read of %s, which holds 3 comments, carries comment_count %v (held %t), want 3", commented.Key, count, held)
	}
	if count, held := read(quietKey)["comment_count"]; held {
		t.Errorf("the read of %s, which holds no comment, carries comment_count %v, want none", quietKey, count)
	}
}

// An issue's read names the issues it blocks: those whose blocked_by names it, the same
// issue_links rows read by their target. Before, a reader asked what an issue blocks found
// nothing in its read and could answer only by scanning a whole project's listing. A link removed
// leaves blocks empty, never absent. blocks comes before the read's lists, so a reader that keeps
// only the start of a long read still has it, and the listing's rows carry none.
func TestIssueReadNamesTheIssuesItBlocks(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	createReferenceAPIProject(t, handler, "WAIT")
	blocker := createOutcomeIssue(t, handler, "WAIT", "API: rate limit headers")
	waiting := createOutcomeIssue(t, handler, "WAIT", "API: client retries on 429")
	blockWaiting := func(keys []string) {
		t.Helper()
		if patched := dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+waiting, map[string]any{
			"blocked_by": keys,
		}, "alice"); patched.Code != http.StatusOK {
			t.Fatalf("set %s's blocked_by to %v: status=%d body=%s", waiting, keys, patched.Code, patched.Body.String())
		}
	}
	// read answers the body of the blocker's read and its blocks, and whether it carries them.
	read := func() (string, []any, bool) {
		t.Helper()
		response := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues/"+blocker, nil, "alice")
		if response.Code != http.StatusOK {
			t.Fatalf("read %s: status=%d body=%s", blocker, response.Code, response.Body.String())
		}
		blocks, held := decodeBody[map[string]any](t, response)["blocks"].([]any)
		return response.Body.String(), blocks, held
	}

	if _, blocks, held := read(); !held || len(blocks) != 0 {
		t.Fatalf("the read of %s, which blocks nothing, carries blocks %v (held %t), want []", blocker, blocks, held)
	}

	blockWaiting([]string{blocker})
	body, blocks, held := read()
	if !held || !slices.Equal(blocks, []any{waiting}) {
		t.Fatalf("after %s was blocked by %s, the read of %s carries blocks %v (held %t), want [%s]",
			waiting, blocker, blocker, blocks, held, waiting)
	}
	if at, lists := strings.Index(body, `"blocks":`), strings.Index(body, `"artifacts":`); at < 0 || lists < 0 || at > lists {
		t.Errorf("the read of %s writes blocks at byte %d and artifacts at byte %d, want blocks before the lists: %s", blocker, at, lists, body)
	}
	listed := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues?project=WAIT", nil, "alice")
	if listed.Code != http.StatusOK {
		t.Fatalf("list WAIT: status=%d body=%s", listed.Code, listed.Body.String())
	}
	rows := decodeBody[[]map[string]any](t, listed)
	at := slices.IndexFunc(rows, func(row map[string]any) bool { return row["key"] == blocker })
	if at < 0 {
		t.Fatalf("the listing of WAIT holds no row for %s: %s", blocker, listed.Body.String())
	}
	if blocks, held := rows[at]["blocks"]; held {
		t.Errorf("the listing row of %s carries blocks %v, want none: only the issue's own read names them", blocker, blocks)
	}

	blockWaiting([]string{})
	if _, blocks, held := read(); !held || len(blocks) != 0 {
		t.Fatalf("after %s's link to %s was removed, the read of %s carries blocks %v (held %t), want []",
			waiting, blocker, blocker, blocks, held)
	}
}

// countedRead marks the context of the one request a roundTrips counts. Every statement the
// handler runs is run on a context derived from the request's, which pgx hands the tracer
// (TraceQueryStart, TraceBatchStart), so the count is that request's own statements and not a
// settlement's or another request's on the same traced pool.
type countedRead struct{}

// countedIssueRead reads the issue through the handler on a request a roundTrips counts.
func countedIssueRead(t *testing.T, handler http.Handler, key string) *httptest.ResponseRecorder {
	t.Helper()
	return countedGet(t, handler, "/api/v1/issues/"+key)
}

// countedGet reads target through the handler as alice, on a request a roundTrips counts.
func countedGet(t *testing.T, handler http.Handler, target string) *httptest.ResponseRecorder {
	t.Helper()
	ctx := context.WithValue(context.Background(), countedRead{}, true)
	request := httptest.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	request.Header.Set("X-Dispatch-User", "alice")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	return response
}

// roundTrips counts what a traced pool sends to Postgres for a counted request: one for each
// statement run on its own and one for each batch, whatever that batch holds. Beside that count it
// keeps the SQL of each statement of a counted batch, as pgx reads the batch's results
// (TraceBatchQuery), so a test can say which statements a batch held.
type roundTrips struct {
	mu         sync.Mutex
	statements []string
	batched    []string
}

// take returns the statements counted since the last take, a batch as one "batch" entry.
func (r *roundTrips) take() []string {
	trips, _ := r.takeBatched()
	return trips
}

// takeBatched is take, and the SQL of each statement of the batches it counted, in the order pgx
// read their results.
func (r *roundTrips) takeBatched() (trips, batched []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	trips, batched = r.statements, r.batched
	r.statements, r.batched = nil, nil
	return trips, batched
}

func (r *roundTrips) record(ctx context.Context, statement string) {
	if ctx.Value(countedRead{}) == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.statements = append(r.statements, statement)
}

func (r *roundTrips) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	r.record(ctx, data.SQL)
	return ctx
}

func (r *roundTrips) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (r *roundTrips) TraceBatchStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceBatchStartData) context.Context {
	r.record(ctx, "batch of "+strconv.Itoa(data.Batch.Len())+" statements")
	return ctx
}

// TraceBatchQuery keeps the SQL of one statement of a counted batch: pgx calls it with the
// context TraceBatchStart returned, the request's own.
func (r *roundTrips) TraceBatchQuery(ctx context.Context, _ *pgx.Conn, data pgx.TraceBatchQueryData) {
	if ctx.Value(countedRead{}) == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.batched = append(r.batched, data.SQL)
}

func (r *roundTrips) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData) {}

// tracedIssueReadOptions are the options of a server whose statements counter counts, on a
// database of its own, which it answers untraced for the work a test does outside the count.
func tracedIssueReadOptions(t *testing.T, counter *roundTrips) (testServerOptions, *store.Store) {
	t.Helper()
	database := storetest.Open(t)
	return testServerOptions{
		store: &store.Store{Pool: storetest.Traced(t, database.Pool, counter, nil)},
		// The caller's identity is resolved on the untraced pool, so the count is the read's
		// own statements and not the sign-in lookup every request makes, which runs on the
		// request's own context and would otherwise be one of the statements it marks.
		identity: headerIdentity(database),
		// A settlement of one of the issue's documents is database work of its own, on the same
		// pool; a delay no test run reaches keeps it off the issue's rows, and the server's
		// shutdown settles the documents after the counts.
		settle: time.Hour,
	}, database
}

// bareIssue files an issue in buildFullIssueRead's project and takes its artifacts out, so it
// holds nothing the issue read's second batch is for, and returns its key. Every issue is created
// with its empty spec, and the route that removes a document is not one the API serves, so the
// artifacts are taken out from under it - once the document service has closed its rooms, so
// nothing settles what is no longer there. The delete runs on database, outside any count.
func bareIssue(t *testing.T, handler http.Handler, database *store.Store, deps Deps) string {
	t.Helper()
	bare := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]any{
		"project": "BATCH", "title": "Nothing to read",
	}, "alice")
	if bare.Code != http.StatusCreated {
		t.Fatalf("create the bare issue: status=%d body=%s", bare.Code, bare.Body.String())
	}
	bareKey := decodeBody[model.Issue](t, bare).Key
	if err := deps.Docs.Quiesce(context.Background()); err != nil {
		t.Fatalf("quiesce the documents: %v", err)
	}
	for _, statement := range []string{
		`delete from artifact_versions where artifact_id in (select id from artifacts where issue_key = $1)`,
		`delete from doc_updates where artifact_id in (select id from artifacts where issue_key = $1)`,
		`delete from artifacts where issue_key = $1`,
	} {
		if _, err := database.Pool.Exec(context.Background(), statement, bareKey); err != nil {
			t.Fatalf("take the bare issue's artifacts out (%s): %v", statement, err)
		}
	}
	return bareKey
}

// The issue read costs two round trips, and one for an issue with nothing the second batch is
// for, where the sequential loaders spent a statement on each part of the answer.
func TestIssueReadCostsTwoRoundTrips(t *testing.T) {
	t.Parallel()
	counter := &roundTrips{}
	options, database := tracedIssueReadOptions(t, counter)
	handler, _, deps := newTestServer(t, options)
	fixture := buildFullIssueRead(t, handler)

	response := countedIssueRead(t, handler, fixture.key)
	trips, batched := counter.takeBatched()
	if response.Code != http.StatusOK {
		t.Fatalf("read the issue: status=%d body=%s", response.Code, response.Body.String())
	}
	if len(trips) != 2 {
		t.Fatalf("the read made %d round trips, want 2: %v", len(trips), trips)
	}
	steps, versions := slices.Index(batched, issueGatedStepsStatement), slices.Index(batched, artifactVersionsStatement)
	if steps < 0 || versions < 0 || steps >= versions {
		t.Errorf("the project steps must be batched before the artifact details: %v", issueReadStatementNames(batched))
	}

	bareKey := bareIssue(t, handler, database, deps)
	bareRead := countedIssueRead(t, handler, bareKey)
	bareTrips := counter.take()
	if bareRead.Code != http.StatusOK {
		t.Fatalf("read the bare issue: status=%d body=%s", bareRead.Code, bareRead.Body.String())
	}
	if len(bareTrips) != 1 {
		t.Fatalf("the bare issue's read made %d round trips, want 1: %v", len(bareTrips), bareTrips)
	}
}

// issueRowReadPath is the read of one issue's row alone: GET /api/v2/issues/{key} with
// exclude=artifacts and no include, the read the Legion daemon makes of one issue.
func issueRowReadPath(key string) string {
	return "/api/v2/issues/" + key + "?exclude=artifacts"
}

// issueReadStatementNames names each statement of statements by the constant that holds it, and
// any other by the start of its text, for a failure's message: the row statement alone is
// thousands of bytes.
func issueReadStatementNames(statements []string) []string {
	known := map[string]string{
		issueRowStatement:           "issueRowStatement",
		issueExternalLinksStatement: "issueExternalLinksStatement",
		issueArtifactsStatement:     "issueArtifactsStatement",
		issueBlocksStatement:        "issueBlocksStatement",
		issueGatedStepsStatement:    "issueGatedStepsStatement",
		issueChildrenStatement:      "issueChildrenStatement",
		artifactVersionsStatement:   "artifactVersionsStatement",
		issueCommentCountStatement:  "issueCommentCountStatement",
	}
	names := make([]string, len(statements))
	for index, statement := range statements {
		name, held := known[statement]
		if !held {
			name = strings.Join(strings.Fields(statement), " ")
			if len(name) > 80 {
				name = name[:80] + "..."
			}
		}
		names[index] = name
	}
	return names
}

// The read of an issue's row alone answers the issue's own fields, each as the row PATCH answers
// is read (loadIssue) and as the detail answers it, and nothing of the issue's documents, asks,
// comments or children. Read with no Dispatch-Trees header, as here, it costs one round trip, one
// batch of the row's statement and its external links', whatever the issue holds: an issue with
// two documents of two versions each, a file, three asks and a child with a grandchild runs no
// statement on any of them. Each reader the detail takes reads it alike - a person, an agent's
// bearer, and a broker-issued token, the Legion daemon's - and a key no issue carries answers 404
// ISSUE_NOT_FOUND.
func TestTheIssueRowReadAnswersTheRowAndRunsNoOtherStatement(t *testing.T) {
	t.Parallel()
	counter := &roundTrips{}
	options, _ := tracedIssueReadOptions(t, counter)
	rig := newBrokerTokenRigOn(t, options)
	fixture := buildFullIssueRead(t, rig.handler)
	target := issueRowReadPath(fixture.key)

	response := countedGet(t, rig.handler, target)
	trips, batched := counter.takeBatched()
	if response.Code != http.StatusOK {
		t.Fatalf("read %s: status=%d body=%s", target, response.Code, response.Body.String())
	}
	if slices.Contains(batched, issueArtifactsStatement) {
		t.Errorf("read %s ran the issue's artifact statement: %v", target, issueReadStatementNames(batched))
	}
	if want := []string{issueRowStatement, issueExternalLinksStatement}; len(trips) != 1 || !slices.Equal(batched, want) {
		t.Errorf("read %s made the round trips %v, its batches holding %v; want one batch of %v",
			target, trips, issueReadStatementNames(batched), issueReadStatementNames(want))
	}

	row := decodeBody[map[string]json.RawMessage](t, response)
	issue, err := directServer(rig.deps).loadIssue(context.Background(), rig.deps.Store.Pool, fixture.key)
	if err != nil {
		t.Fatalf("load %s as PATCH's answer reads it: %v", fixture.key, err)
	}
	loaded := httptest.NewRecorder()
	WriteJSON(loaded, http.StatusOK, issue)
	want := decodeBody[map[string]json.RawMessage](t, loaded)
	for _, member := range slices.Sorted(maps.Keys(want)) {
		if got, held := row[member]; !held || !bytes.Equal(got, want[member]) {
			t.Errorf("the row read's %s is %s (held %t), the issue loadIssue reads holds %s", member, got, held, want[member])
		}
	}
	for _, member := range slices.Sorted(maps.Keys(row)) {
		if _, held := want[member]; !held {
			t.Errorf("the row read carries %s, which the issue loadIssue reads does not: %s", member, row[member])
		}
	}
	for _, member := range []string{
		"artifacts", "open_asks", "children", "comment_count", "blocks", "progress", "design_gates",
		"referenced_by_count", "reach", "legion", "pull_request", "approval_gate",
	} {
		if value, held := row[member]; held {
			t.Errorf("the row read carries %s, a member of the issue's detail: %s", member, value)
		}
	}
	detailRead := dispatchRequest(t, rig.handler, http.MethodGet, "/api/v1/issues/"+fixture.key, nil, "alice")
	if detailRead.Code != http.StatusOK {
		t.Fatalf("read the detail of %s: status=%d body=%s", fixture.key, detailRead.Code, detailRead.Body.String())
	}
	detail := decodeBody[map[string]json.RawMessage](t, detailRead)
	for _, member := range slices.Sorted(maps.Keys(row)) {
		if got, held := detail[member]; !held || !bytes.Equal(got, row[member]) {
			t.Errorf("the row read's %s is %s, the detail's is %s (held %t)", member, row[member], got, held)
		}
	}

	if bearer := sessionRequest(t, rig.handler, http.MethodGet, target, nil); bearer.Code != http.StatusOK || bearer.Body.String() != response.Body.String() {
		t.Errorf("an agent's bearer reads %s: status=%d body=%s; want 200 and what alice read, %s",
			target, bearer.Code, bearer.Body.String(), response.Body.String())
	}
	caller := newBrokerCaller(t)
	const daemonToken = "the-legion-daemons-token"
	rig.broker.Says(daemonToken, liveDaemonToken(caller.jkt))
	if brokered := rig.serve(caller.presenting(t, http.MethodGet, target, daemonToken, nil)); brokered.Code != http.StatusOK || brokered.Body.String() != response.Body.String() {
		t.Errorf("the Legion daemon's broker-issued token reads %s: status=%d body=%s; want 200 and what alice read, %s",
			target, brokered.Code, brokered.Body.String(), response.Body.String())
	}

	missing := dispatchRequest(t, rig.handler, http.MethodGet, issueRowReadPath("NOPE-1"), nil, "alice")
	if code, _ := refusalOf(t, missing); missing.Code != http.StatusNotFound || code != apicode.IssueNotFound.Name() {
		t.Errorf("read %s: status=%d body=%s, want 404 %s", issueRowReadPath("NOPE-1"), missing.Code, missing.Body.String(), apicode.IssueNotFound.Name())
	}
}

// The issue read with no exclude answers what it always has, as every other read of Dispatch
// does: the issue's artifacts, each as GET /api/v2/issues/{key}/artifacts lists it and read by the
// issue's artifact statement, and [] for an issue that holds none, never an absent member.
func TestTheIssueReadWithoutExcludeKeepsItsArtifacts(t *testing.T) {
	t.Parallel()
	counter := &roundTrips{}
	options, database := tracedIssueReadOptions(t, counter)
	handler, _, deps := newTestServer(t, options)
	fixture := buildFullIssueRead(t, handler)
	target := "/api/v2/issues/" + fixture.key

	response := countedGet(t, handler, target)
	_, batched := counter.takeBatched()
	if response.Code != http.StatusOK {
		t.Fatalf("read %s: status=%d body=%s", target, response.Code, response.Body.String())
	}
	if !slices.Contains(batched, issueArtifactsStatement) {
		t.Errorf("read %s ran no artifact statement: %v", target, issueReadStatementNames(batched))
	}
	listed := dispatchRequest(t, handler, http.MethodGet, target+"/artifacts", nil, "alice")
	if listed.Code != http.StatusOK {
		t.Fatalf("list the artifacts of %s: status=%d body=%s", fixture.key, listed.Code, listed.Body.String())
	}
	read := decodeBody[struct {
		Artifacts []json.RawMessage `json:"artifacts"`
	}](t, response)
	page := decodeBody[struct {
		Items json.RawMessage `json:"items"`
	}](t, listed)
	if len(read.Artifacts) != 4 {
		t.Fatalf("read %s answered %d artifacts, want the spec, two documents and the file: %s", target, len(read.Artifacts), response.Body.String())
	}
	if artifacts, err := json.Marshal(read.Artifacts); err != nil || !jsonEqual(t, artifacts, string(page.Items)) {
		t.Errorf("read %s answered the artifacts %s (%v), want the items its artifact list answers, %s", target, artifacts, err, page.Items)
	}

	bareKey := bareIssue(t, handler, database, deps)
	bare := dispatchRequest(t, handler, http.MethodGet, "/api/v2/issues/"+bareKey, nil, "alice")
	if bare.Code != http.StatusOK {
		t.Fatalf("read the bare issue %s: status=%d body=%s", bareKey, bare.Code, bare.Body.String())
	}
	if artifacts, held := decodeBody[map[string]json.RawMessage](t, bare)["artifacts"]; !held || string(artifacts) != "[]" {
		t.Errorf("the read of %s, which holds no artifact, answered artifacts %s (held %t), want []", bareKey, artifacts, held)
	}
}

// A key no issue carries answers what it always has: the issue row's callback records the missing
// row, and the read answers that row's pgx.ErrNoRows once its batch has closed.
func TestBatchedIssueReadStillAnswersAMissingKey(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	response := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues/NOPE-1", nil, "alice")
	if response.Code != http.StatusNotFound {
		t.Fatalf("read a missing issue: status=%d body=%s", response.Code, response.Body.String())
	}
	if body := response.Body.String(); body != `{"code":"NOT_FOUND","error":"not found"}`+"\n" {
		t.Fatalf("read a missing issue: body=%s", body)
	}
}

// A missing key costs the connection nothing. pgx invalidates every statement of a batch whose
// results Close answers an error, in that connection's statement and description caches
// (invalidateCachesOnBatchResultsError, pgx's batch.go), and the next read on it deallocates those
// statements and prepares them again; the issue read closes a missing key's batch without an error,
// so the statements the read prepared are still prepared after it.
//
// The read runs on a pool of one connection, read by this test alone, so the read after the
// missing key is on the connection that read it and pg_prepared_statements - a session's own
// prepared statements - is that connection's. Every read on it runs through the same statement
// cache a request's does: the pool is opened from the server's own configuration.
func TestMissingIssueReadKeepsTheConnectionsPreparedStatements(t *testing.T) {
	t.Parallel()
	handler, database, deps := newTestServer(t, testServerOptions{})
	fixture := buildFullIssueRead(t, handler)
	deps.Store = storetest.SingleConnection(t, database)
	served := directServer(deps)
	ctx := context.Background()

	if _, err := served.readIssue(ctx, model.Actor{}, fixture.key, false); err != nil {
		t.Fatalf("read the issue: %v", err)
	}
	prepared := preparedStatementNames(t, deps.Store)
	if len(prepared) == 0 {
		t.Fatal("the read prepared no statement, so a deallocation would not show here")
	}

	if _, err := served.readIssue(ctx, model.Actor{}, "NOPE-1", false); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("read a missing issue: %v, want pgx.ErrNoRows", err)
	}
	after := preparedStatementNames(t, deps.Store)
	for _, name := range prepared {
		if !slices.Contains(after, name) {
			t.Fatalf("the missing key's read left %s deallocated: %v are prepared, %v were", name, after, prepared)
		}
	}
	if _, err := served.readIssue(ctx, model.Actor{}, fixture.key, false); err != nil {
		t.Fatalf("read the issue after the missing key: %v", err)
	}
	if again := preparedStatementNames(t, deps.Store); len(again) != len(after) {
		t.Fatalf("the read after the missing key prepared statements again: %v, where %v were prepared", again, after)
	}
}

// preparedStatementNames is what the pool's connection has prepared, which a statement pgx
// invalidated is deallocated from before this very read runs
// (Conn.deallocateInvalidatedCachedStatements).
func preparedStatementNames(t *testing.T, database *store.Store) []string {
	t.Helper()
	rows, err := database.Pool.Query(context.Background(), `select name from pg_prepared_statements order by name`)
	if err != nil {
		t.Fatalf("read the connection's prepared statements: %v", err)
	}
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatalf("scan the connection's prepared statements: %v", err)
	}
	return names
}
