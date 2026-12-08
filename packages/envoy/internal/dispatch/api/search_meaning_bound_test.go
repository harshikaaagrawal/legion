package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/asof"
	"github.com/sjawhar/envoy/internal/dispatch/embed"
	"github.com/sjawhar/envoy/internal/dispatch/horizontest"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/testwait"
	"github.com/sjawhar/envoy/lockwaittest"
)

// endSearchStatementsAt points the server's bound on a search statement, searchStatementBound,
// at `at` for one test. beginSearchScan sets the bound from it on every search transaction, so a
// keyword or meaning statement is then ended by the server rather than answered, without a test
// waiting production's fifteen seconds out, and the 503 the search route answers names the bound
// of the statement that ran out, as its statement_timeout held it: `at`, or for a meaning
// statement at a cut its share of `at` (searchBoundsAtACut).
//
// The bound, the budget a search at a cut keeps of it for its keyword statement
// (searchKeywordBudgetAtACut) and the scan lists are package variables, read by every test that
// runs a search, a related-item check or a scan, many of them parallel:
// TestMeaningScanAppliesTheServersBoundToItsTransaction,
// TestKeywordScanAppliesTheBoundAndTheConnectionCheckToItsTransaction,
// TestSearchScansAtACutApplyTheBoundAndTheConnectionCheck,
// TestEverySearchStatementRunsInsideItsBoundedTransaction and
// TestEverySearchStatementAtACutRunsInsideItsBoundedTransaction among them. Swapping them is safe
// only because every test that writes one - this helper's callers
// (including the search fallback and access-log tests), which change the bound,
// splitSearchStatementsAtACut's, which change the budget too, and
// TestMeaningScanRollsBackWhenASettingFails, which changes searchMeaningScan, calls no
// t.Parallel: Go runs the part of a top-level test after its t.Parallel only once every
// top-level test that does not call it has returned and put the variables back, so no reader
// sees a shortened bound or a replaced list. A writer that called t.Parallel would race every one
// of those readers. It is the same seam, under the same constraint, as the claim path's
// (issue_claim_test.go).
//
// The shortened bound alone does not end a statement. On a test database of a few rows a meaning
// statement itself executes in well under a millisecond (0.14 to 0.53 ms measured on Postgres
// 18); what takes longer is its plan, 9 to 18 ms for each custom plan the server makes. A
// backend that reuses a plan it has already made answers the statement inside the bound: 39
// runs of 40 did with plan_cache_mode = force_generic_plan, and one run of the whole package saw
// a search answered in 7 ms. So each test below also holds a table the statement reads
// (holdMeaningStatements, holdKeywordStatements): the statement waits however fast it would
// run, and the bound is what ends it. Were the bound ever to end one of the `set local`
// statements it precedes instead, beginSearchScan would fail with that same cancellation, and
// each caller below reports it the same way, so what these tests assert does not depend on which
// of the transaction's statements the bound ends.
func endSearchStatementsAt(t *testing.T, at time.Duration) {
	t.Helper()
	bound := searchStatementBound
	searchStatementBound = at
	t.Cleanup(func() { searchStatementBound = bound })
}

// splitSearchStatementsAtACut points searchStatementBound at meaning+keyword and
// searchKeywordBudgetAtACut at keyword for one test, so a search at a cut runs its meaning
// statement under meaning and the keyword statement its meaning timeout falls back to under
// keyword (searchBoundsAtACut). Its callers call no t.Parallel, for endSearchStatementsAt's
// reason.
func splitSearchStatementsAtACut(t *testing.T, meaning, keyword time.Duration) {
	t.Helper()
	budget := searchKeywordBudgetAtACut
	searchKeywordBudgetAtACut = keyword
	t.Cleanup(func() { searchKeywordBudgetAtACut = budget })
	endSearchStatementsAt(t, meaning+keyword)
}

// holdMeaningStatements locks embeddings, the table every meaning statement reads its vectors
// from, in ACCESS EXCLUSIVE mode on a transaction of the test's own, and answers the function
// that rolls that transaction back; the test's cleanup rolls it back too, should the test end
// first. A meaning statement started while the lock is held waits for it, and Postgres checks a
// statement's statement_timeout while the statement waits for a lock as it does while the
// statement runs, so until the release such a statement can be ended by the server's bound on
// it and never answered. That is what lets these tests assert what a caller makes of a
// statement the server ended without betting that the bound is shorter than the statement
// (endSearchStatementsAt says why that bet loses).
//
// Nothing else on these tests' paths reads embeddings: search's own key and numnode reads, the
// related-item check's keyword stage and the fill's progress read (embeddingProjectKeysFilled)
// read other tables, so only the meaning statement waits. The lock is taken after the test has
// written its embeddings (processAllPending) and released before the server's cleanups, so
// neither those writes nor the server's own shutdown queue behind it.
func holdMeaningStatements(t *testing.T, database *store.Store) (release func()) {
	t.Helper()
	return holdLock(t, database, "lock table embeddings in access exclusive mode")
}

// holdKeywordStatements is holdMeaningStatements for the keyword statement: it locks messages,
// which the statement's message arm reads (searchKeywordLegs). Nothing else on a keyword search's
// path reads messages: search's own key and numnode reads read issues or nothing, and
// attachAskStates runs only once the statement has answered. The keyword statement of a set of
// kinds that leaves messages out, as a search naming only the issue's kind runs, waits for the
// lock too: the set drops the arms' rows above their union (searchKinds.exclusion), so its text
// still names messages, and Postgres locks every table a statement names before it plans or runs
// it.
func holdKeywordStatements(t *testing.T, database *store.Store) (release func()) {
	t.Helper()
	return holdLock(t, database, "lock table messages in access exclusive mode")
}

// A meaning query's transaction carries the server's own bound, read from the transaction itself
// rather than from the list that set it: a search whose caller has gone cannot be cancelled while
// the pool is full, since pgx cancels out of band and a CancelRequest needs a connection of its
// own, so the statement has to end itself. The connection check is read beside it, the other half
// of that: a backend whose client closed its connection ends its statement within a second. The
// four index settings are read with them: all six reach a query the same way, and a list that
// lost one of them fails here.
//
// The settings are local to the transaction, so the connection goes back to the pool without them.
func TestMeaningScanAppliesTheServersBoundToItsTransaction(t *testing.T) {
	t.Parallel()
	_, database, deps := newTestServer(t, testServerOptions{})
	ctx := context.Background()
	tx, err := directServer(deps).beginMeaningScan(ctx)
	if err != nil {
		t.Fatalf("begin the meaning scan: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var timeout, check, efSearch, iterativeScan, maxScan, scanMemory string
	if err := tx.QueryRow(ctx, `select current_setting('statement_timeout'), current_setting('client_connection_check_interval'),
		current_setting('hnsw.ef_search'), current_setting('hnsw.iterative_scan'),
		current_setting('hnsw.max_scan_tuples'), current_setting('hnsw.scan_mem_multiplier')`).Scan(&timeout, &check, &efSearch, &iterativeScan, &maxScan, &scanMemory); err != nil {
		t.Fatalf("read the settings the meaning transaction applies: %v", err)
	}
	if timeout != "15s" {
		t.Fatalf("statement_timeout = %q in a meaning query's transaction, want 15s: the server's own bound is what "+
			"ends a search whose caller has gone, since pgx cannot deliver a cancellation when the pool is full", timeout)
	}
	if check != "1s" {
		t.Fatalf("client_connection_check_interval = %q in a meaning query's transaction, want 1s: the check is what "+
			"ends a statement whose client closed its connection before the bound does", check)
	}
	if efSearch != "200" || iterativeScan != "relaxed_order" || maxScan != "200000" || scanMemory != "8" {
		t.Fatalf("meaning index settings = %q, %q, %q, %q, want 200, relaxed_order, 200000, 8", efSearch, iterativeScan, maxScan, scanMemory)
	}

	if err := tx.Rollback(ctx); err != nil {
		t.Fatalf("roll the meaning transaction back: %v", err)
	}
	var pooled, pooledCheck string
	if err := database.Pool.QueryRow(ctx, `select current_setting('statement_timeout'),
		current_setting('client_connection_check_interval')`).Scan(&pooled, &pooledCheck); err != nil {
		t.Fatalf("read statement_timeout and client_connection_check_interval outside a meaning transaction: %v", err)
	}
	if pooled == "15s" || pooledCheck == "1s" {
		t.Fatalf("statement_timeout = %q and client_connection_check_interval = %q outside the meaning transaction, "+
			"want the server's own defaults: `set local` must not follow a pooled connection to the next request", pooled, pooledCheck)
	}
}

// The keyword statement's transaction carries the same bound and the same connection check as a
// meaning query's, read with `show` inside the transaction beginKeywordScan opens, and the
// server's own defaults outside it before and after: both are local to the transaction, so the
// connection goes back to the pool without them.
func TestKeywordScanAppliesTheBoundAndTheConnectionCheckToItsTransaction(t *testing.T) {
	t.Parallel()
	_, database, deps := newTestServer(t, testServerOptions{})
	ctx := context.Background()
	defaultTimeout, defaultCheck := showSearchScanSettings(t, database.Pool, "before the keyword scan")
	if defaultTimeout == "15s" || defaultCheck == "1s" {
		t.Fatalf("statement_timeout = %q and client_connection_check_interval = %q on the pool before any scan, "+
			"want defaults other than the scan's, or this test reads nothing", defaultTimeout, defaultCheck)
	}

	tx, err := directServer(deps).beginKeywordScan(ctx, searchStatementBound)
	if err != nil {
		t.Fatalf("begin the keyword scan: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if timeout, check := showSearchScanSettings(t, tx, "inside the keyword scan"); timeout != "15s" || check != "1s" {
		t.Fatalf("statement_timeout = %q and client_connection_check_interval = %q in the keyword statement's "+
			"transaction, want 15s and 1s", timeout, check)
	}

	if err := tx.Rollback(ctx); err != nil {
		t.Fatalf("roll the keyword transaction back: %v", err)
	}
	if timeout, check := showSearchScanSettings(t, database.Pool, "after the keyword scan"); timeout != defaultTimeout || check != defaultCheck {
		t.Fatalf("statement_timeout = %q and client_connection_check_interval = %q outside the keyword transaction, "+
			"want the defaults %q and %q: `set local` must not follow a pooled connection to the next request",
			timeout, check, defaultTimeout, defaultCheck)
	}
}

// showSearchScanSettings reads statement_timeout and client_connection_check_interval with
// `show` on q, where says where for a failure.
func showSearchScanSettings(t *testing.T, q queryer, where string) (timeout, check string) {
	t.Helper()
	ctx := context.Background()
	if err := q.QueryRow(ctx, `show statement_timeout`).Scan(&timeout); err != nil {
		t.Fatalf("show statement_timeout %s: %v", where, err)
	}
	if err := q.QueryRow(ctx, `show client_connection_check_interval`).Scan(&check); err != nil {
		t.Fatalf("show client_connection_check_interval %s: %v", where, err)
	}
	return timeout, check
}

// A setting the server refuses fails the whole scan's setup, and beginMeaningScan rolls the
// transaction it opened back rather than handing the caller a half-set one or leaving the
// connection it was opened on acquired for good. The settings are one Exec now, so a refused
// entry fails the statement the sound ones were sent in, and the rollback is the only thing
// that returns the connection: the pool's count of acquired connections is what reads it.
//
// The refused entry is a bad duration for statement_timeout, a parameter Postgres itself
// defines: hnsw.ef_search is pgvector's, and a server that has not loaded the module reads it
// as a placeholder and takes any text for it.
//
// It reads the error's text too. The Go side no longer names which setting failed, since there
// is one Exec to name; Postgres's own message still does, and that is what the server logs.
func TestMeaningScanRollsBackWhenASettingFails(t *testing.T) {
	// Not parallel: it writes the package variable searchMeaningScan.
	_, database, deps := newTestServer(t, testServerOptions{})
	ctx := context.Background()
	healthy := searchMeaningScan
	searchMeaningScan = []string{`set local statement_timeout = 'not a duration'`}
	t.Cleanup(func() { searchMeaningScan = healthy })

	before := database.Pool.Stat().AcquiredConns()
	tx, err := directServer(deps).beginMeaningScan(ctx)
	if err == nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("begin the meaning scan over a setting the server refuses = no error, want the failure reported")
	}
	if tx != nil {
		t.Fatalf("begin the meaning scan answered a transaction beside its error (%v), want none", err)
	}
	if got := database.Pool.Stat().AcquiredConns(); got != before {
		t.Fatalf("the pool holds %d acquired connections after a failed meaning scan, want %d: the transaction a "+
			"setting failed on is rolled back here, never left holding its connection", got, before)
	}
	if !strings.Contains(err.Error(), "statement_timeout") {
		t.Fatalf("a refused setting answered %v, want Postgres's own message naming statement_timeout: the Go side "+
			"no longer names which setting failed", err)
	}
}

// A meaning statement timeout returns 503 SEARCH_TIMEOUT and names the bound when the
// keyword fallback finds no matches.
//
// It holds for a search naming no kind, which runs searchQueryMeaning, and for one naming the
// issue's kind, which runs the meaning statement of its own set of kinds (searchKinds.statements)
// in a transaction beginMeaningScan opens the same way.
//
// The bounded search runs while embeddings is held (holdMeaningStatements), so its meaning
// statement cannot answer before the shortened bound ends it. A server that held no bound on the
// statement would wait for that lock until the shared wait (searchBeforeTheBinaryDeadline) fails
// the case by name, before the test binary's deadline.
func TestSearchReportsAMeaningStatementTheServerEnded(t *testing.T) {
	// Not parallel: it writes the package variable searchStatementBound (endSearchStatementsAt).
	const title, spec = "Celestial navigation device maintenance", "Routine upkeep notes."
	embedder := &fakeEmbedder{vectors: map[string][]float32{
		issueEmbeddingText(title, spec): angledVector(0.9, 2),
		"wibbleflorp":                   queryVector(),
	}}
	handler, database, _ := newTestServer(t, testServerOptions{embedder: embedder})
	issue := createInteractionIssue(t, handler, "BOUND", title, spec)
	processAllPending(t, database, embedder)

	for _, search := range []struct{ name, query string }{
		{"no kind", "q=wibbleflorp"},
		{"kind issue", "q=wibbleflorp&kind=issue"},
	} {
		t.Run(search.name, func(t *testing.T) {
			// The query shares no word with the issue, so the hit below came from the meaning
			// query alone: this server answered the same search before the bound was shortened,
			// and what the 503 after it reports is the statement the server ended, not a broken
			// fixture.
			healthy := searchResponse(t, handler, search.query)
			if healthy.Degraded != "" || len(healthy.Results) != 1 || healthy.Results[0].ID != issue.Key {
				t.Fatalf("search before the bound was shortened = %+v, want the issue %s found by meaning", healthy, issue.Key)
			}

			const bound = time.Millisecond
			endSearchStatementsAt(t, bound)
			release := holdMeaningStatements(t, database)
			ended := searchBeforeTheBinaryDeadline(t, handler, aliceSearch(context.Background(), "/api/v1/search", search.query))
			release()
			requireSearchTimedOut(t, ended, bound, issue.Key)
		})
	}
}

// A meaning statement timeout returns marked keyword hits when the keyword read succeeds.
func TestSearchReturnsMarkedKeywordHitsAfterMeaningTimeout(t *testing.T) {
	// Not parallel: it changes searchStatementBound and swaps the process-wide logger.
	const title, query = "Celestial navigation device maintenance", "navigation"
	embedder := &fakeEmbedder{vectors: map[string][]float32{query: queryVector()}}
	handler, database, _ := newTestServer(t, testServerOptions{embedder: embedder})
	issue := createInteractionIssue(t, handler, "BOUND", title, "Routine upkeep notes.")
	logged := captureLog(t)
	endSearchStatementsAt(t, 100*time.Millisecond)
	release := holdMeaningStatements(t, database)
	answer := searchBeforeTheBinaryDeadline(t, handler, aliceSearch(t.Context(), "/api/v1/search", "q="+query))
	release()

	if answer.Code != http.StatusOK {
		t.Fatalf("search with keyword matches after meaning timeout: status=%d body=%s, want 200", answer.Code, answer.Body)
	}
	var result model.SearchResponse
	if err := json.Unmarshal(answer.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if result.Degraded != "meaning_timeout" || len(result.Results) != 1 || result.Results[0].ID != issue.Key {
		t.Fatalf("search after meaning timeout: degraded=%q results=%+v, want meaning_timeout and %s",
			result.Degraded, result.Results, issue.Key)
	}
	if !strings.Contains(logged.String(), "SQLSTATE 57014") {
		t.Fatalf("search did not log the original PostgreSQL timeout: %s", logged.String())
	}
}

// The search route reports a keyword statement the server ended as it reports a meaning one: 503
// SEARCH_TIMEOUT, naming the bound in force, and no result. It holds on both paths that run the
// keyword statement: the bar's keystroke request (keywords_only), and a search answered by
// keywords because no embedder is configured (degraded); and on each for a search naming no kind,
// which runs searchQuery, and for one naming the issue's kind, which runs the keyword statement of
// its own set of kinds (searchKinds.statements). Each search is first answered on this server, so
// the 503 after it is the statement the server ended and not a broken fixture.
//
// The bounded search runs while messages is held (holdKeywordStatements), so its keyword
// statement cannot answer before the shortened bound ends it. A server that held no bound on the
// statement would wait for that lock until the shared wait (searchBeforeTheBinaryDeadline) fails
// the case by name, before the test binary's deadline.
func TestSearchReportsAKeywordStatementTheServerEnded(t *testing.T) {
	// Not parallel: it writes the package variable searchStatementBound (endSearchStatementsAt).
	handler, database, _ := newTestServer(t, testServerOptions{})
	issue := createInteractionIssue(t, handler, "KBOUND", "Quillmotor gearbox maintenance", "Routine upkeep notes.")
	for _, path := range []struct {
		name, path, query string
		degraded          bool
	}{
		{"keywords only", "/api/v1/search/results", "q=quillmotor&keywords_only=true", false},
		{"keywords only, kind issue", "/api/v1/search/results", "q=quillmotor&keywords_only=true&kind=issue", false},
		{"degraded because no embedder is configured", "/api/v1/search", "q=quillmotor", true},
		{"degraded because no embedder is configured, kind issue", "/api/v1/search", "q=quillmotor&kind=issue", true},
	} {
		t.Run(path.name, func(t *testing.T) {
			healthy := searchResponseOn(t, handler, path.path, path.query)
			if (healthy.Degraded != "") != path.degraded || len(healthy.Results) != 1 || healthy.Results[0].ID != issue.Key {
				t.Fatalf("search before the bound was shortened = %+v, want the issue %s found by keywords, degraded %v",
					healthy, issue.Key, path.degraded)
			}

			const bound = time.Millisecond
			endSearchStatementsAt(t, bound)
			release := holdKeywordStatements(t, database)
			ended := searchBeforeTheBinaryDeadline(t, handler, aliceSearch(context.Background(), path.path, path.query))
			release()
			requireSearchTimedOut(t, ended, bound, issue.Key)
		})
	}
}

// A search whose client has left is not a timeout of the server's, whatever Postgres answered its
// statement with: the route answers it as a request its client closed, never 503
// SEARCH_TIMEOUT. Postgres ends a statement with SQLSTATE 57014 for its bound and for the
// CancelRequest a client sends as it leaves alike, so the route tells the two apart by whether
// the request's context had ended when the 57014 came back (searchFailed).
//
// A client that leaves while pgx still reads ends that read with the context's own error, which
// no reading of 57014 takes for the bound; the case that needs the context read is the 57014
// that meets a context already ended. The test stages that meeting with no race: the search runs
// while embeddings is held (holdMeaningStatements) under a shortened bound, which ends its
// meaning statement with 57014, and the tracer ends the request's context the moment that answer
// comes back (leaveAsTheStatementEnds), before the search reads it. A route that read every
// 57014 as its bound answers this search 503 SEARCH_TIMEOUT.
func TestASearchWhoseClientLeftIsNotATimeout(t *testing.T) {
	// Not parallel: it writes the package variable searchStatementBound (endSearchStatementsAt).
	const title, spec = "Celestial navigation device maintenance", "Routine upkeep notes."
	embedder := &fakeEmbedder{vectors: map[string][]float32{
		issueEmbeddingText(title, spec): angledVector(0.9, 2),
		"wibbleflorp":                   queryVector(),
	}}
	leaving := &leaveAsTheStatementEnds{}
	handler, database, _ := newTestServer(t, testServerOptions{embedder: embedder, tracer: leaving})
	issue := createInteractionIssue(t, handler, "LEFT", title, spec)
	processAllPending(t, database, embedder)
	healthy := searchResponse(t, handler, "q=wibbleflorp")
	if healthy.Degraded != "" || len(healthy.Results) != 1 || healthy.Results[0].ID != issue.Key {
		t.Fatalf("search before the bound was shortened = %+v, want the issue %s found by meaning", healthy, issue.Key)
	}

	endSearchStatementsAt(t, time.Millisecond)
	release := holdMeaningStatements(t, database)
	ctx, leave := context.WithCancel(context.Background())
	t.Cleanup(leave)
	answer := searchBeforeTheBinaryDeadline(t, handler,
		aliceSearch(context.WithValue(ctx, leaveKey{}, leave), "/api/v1/search", "q=wibbleflorp"))
	release()
	if !leaving.left.Load() {
		t.Fatalf("no statement of the search came back ended by the server, so its client never left: the search "+
			"answered %d %s", answer.Code, answer.Body.String())
	}
	if answer.Code == http.StatusServiceUnavailable || strings.Contains(answer.Body.String(), "SEARCH_TIMEOUT") {
		t.Fatalf("a search whose client had left when Postgres's 57014 came back answered %d %s, want no 503 "+
			"SEARCH_TIMEOUT: nobody waited on the bound", answer.Code, answer.Body.String())
	}
}

// leaveKey marks the context of the one request leaveAsTheStatementEnds may end, carrying the
// function that ends it.
type leaveKey struct{}

// leaveAsTheStatementEnds is a tracer that ends a request's context (leaveKey) the moment
// Postgres answers one of that request's statements with SQLSTATE 57014: pgx calls
// TraceQueryEnd once the answer has come back and before it hands the error to the code that
// sent the statement. left records that it did.
type leaveAsTheStatementEnds struct {
	left atomic.Bool
}

func (l *leaveAsTheStatementEnds) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	return ctx
}

func (l *leaveAsTheStatementEnds) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryEndData) {
	if leave, ok := ctx.Value(leaveKey{}).(context.CancelFunc); ok && searchStatementEnded(data.Err) {
		l.left.Store(true)
		leave()
	}
}

// aliceSearch is a search request on path with query, as alice, on ctx.
func aliceSearch(ctx context.Context, path, query string) *http.Request {
	request := httptest.NewRequestWithContext(ctx, http.MethodGet, path+"?"+query, nil)
	request.Header.Set("X-Dispatch-User", "alice")
	return request
}

// searchBeforeTheBinaryDeadline serves request and answers what the handler wrote, failing the
// case by name when the handler has not answered before the test binary's deadline less the
// shared wait's margin (testwait.Returns).
func searchBeforeTheBinaryDeadline(t *testing.T, handler http.Handler, request *http.Request) *httptest.ResponseRecorder {
	t.Helper()
	recorder := httptest.NewRecorder()
	testwait.Returns(t, "the search to answer", func() { handler.ServeHTTP(recorder, request) })
	return recorder
}

// requireSearchTimedOut fails the test unless answer is the refusal of a search whose statement
// the server ended at bound, the statement_timeout of the statement that ran out: 503
// SEARCH_TIMEOUT, a message naming bound, and no result naming found.
func requireSearchTimedOut(t *testing.T, answer *httptest.ResponseRecorder, bound time.Duration, found string) {
	t.Helper()
	if answer.Code != http.StatusServiceUnavailable {
		t.Fatalf("search under a statement the server ends: status=%d body=%s, want 503 SEARCH_TIMEOUT",
			answer.Code, answer.Body.String())
	}
	refusal := decodeBody[apiErrorBody](t, answer)
	if want := "ran past its " + bound.String() + " bound"; refusal.Code != "SEARCH_TIMEOUT" || !strings.Contains(refusal.Error, want) {
		t.Fatalf("search under a statement the server ends answered %s, want the code SEARCH_TIMEOUT and an error "+
			"naming the %s bound in force (%q)", answer.Body.String(), bound, want)
	}
	if strings.Contains(answer.Body.String(), found) {
		t.Fatalf("search under a statement the server ends answered results: %s", answer.Body.String())
	}
}

// The related-item check reports a meaning statement the server ended the way it already reports
// a meaning search that did not answer: the check is still made, by keywords alone, and
// says why. Before this it would have read the server's own bound as "meaning search failed",
// which is what it says when something broke.
//
// The check answers when the statement is ended rather than at the end of its meaning allowance,
// which is what tells the two apart: the statement was ended, not waited out. Here that allowance
// and the check's own are pastTheRun (server.meaningBound, server.suggestionTimeout), longer than
// any run of the test binary, so neither can end a check here: the meaning allowance is a real
// deadline (runRelatedCheck's context.WithDeadline), on no clock a test sets. Both are set before
// the first check, so the healthy check and the ended one run on one server under the same
// allowances, and no field is written while a stage of the first check still runs. The second
// check runs while embeddings is held (holdMeaningStatements), so its meaning statement cannot
// answer before the shortened bound ends it: a check that answered at all answered because the
// server ended the statement, and one that waited the allowance out fails by name at the shared
// wait's end (testwait.Returns), before the binary's deadline. The text shares one word with the
// issue and means the same thing, so the keyword stage has the item to fall back on and the
// meaning stage has a reason to be running at all.
func TestRelatedCheckReportsAMeaningStatementTheServerEndedAsATimeout(t *testing.T) {
	// Not parallel: it writes the package variable searchStatementBound (endSearchStatementsAt).
	const title, spec = "Nightly backups overrun their window", "The backup job runs past six in the morning."
	const text = "Nightly snapshots finish late"
	embedder := &fakeEmbedder{vectors: map[string][]float32{
		issueEmbeddingText(title, spec): angledVector(0.9, 2),
		text:                            queryVector(),
	}}
	handler, database, srv := meaningServer(t, embedder)
	createSuggestionProject(t, handler, "MBOUND")
	key := createSearchIssue(t, handler, "MBOUND", title, spec)
	processAllPending(t, database, embedder)
	srv.meaningBound, srv.suggestionTimeout = pastTheRun, pastTheRun

	// The check searched by meaning on this server, before the bound on its statement was
	// shortened.
	var healthy *model.Suggestions
	testwait.Returns(t, "the check before the bound was shortened", func() {
		healthy = srv.relatedCheck(context.Background(), relatedInput{project: "MBOUND", text: text})
	})
	if healthy.Search != "meaning_and_keywords" || healthy.SearchNote != "" {
		t.Fatalf("suggestions = %+v before the bound was shortened, want found by meaning and keywords", healthy)
	}

	endSearchStatementsAt(t, time.Millisecond)
	release := holdMeaningStatements(t, database)
	var suggestions *model.Suggestions
	testwait.Returns(t, "the check whose meaning statement the server ends", func() {
		suggestions = srv.relatedCheck(context.Background(), relatedInput{project: "MBOUND", text: text})
	})
	release()
	if suggestions.Outcome != "found" || suggestions.Search != "keywords_only" ||
		suggestions.SearchNote != "meaning search did not answer within "+pastTheRun.String() {
		t.Fatalf("suggestions = %+v, want found by keywords only, the server having ended the meaning statement", suggestions)
	}
	if !slices.Contains(relatedOwnerKeys(suggestions.Related), key) {
		t.Fatalf("related = %+v, want %s from the keyword search", suggestions.Related, key)
	}
}

// backendStatement is one statement a traced pool started and the backend process it ran on
// (conn.PgConn().PID()). storetest.StatementRecorder records the text alone, and which
// transaction a statement ran in is a fact of the backend it ran on.
type backendStatement struct {
	pid uint32
	sql string
}

// backendStatements records every statement started on the pool it traces (storetest.Traced),
// in the order they started, each with its backend.
type backendStatements struct {
	mu   sync.Mutex
	seen []backendStatement
}

func (b *backendStatements) TraceQueryStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.seen = append(b.seen, backendStatement{pid: conn.PgConn().PID(), sql: data.SQL})
	return ctx
}

func (b *backendStatements) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// statements is a copy of what b has recorded so far.
func (b *backendStatements) statements() []backendStatement {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.seen)
}

// searchBoundSetting is the statement_timeout setting R1 holds the transaction of every search
// statement to: 15 s in the whole milliseconds store.StatementTimeoutSetting writes. The search
// statement tests hand it to unboundedBecause with searchClientConnectionCheck, the interval at
// which Postgres checks, while the statement runs, that its client is still connected: every
// search statement's transaction holds both.
var searchBoundSetting = store.StatementTimeoutSetting(15 * time.Second)

// searchMeaningBoundAtACutSetting is the statement_timeout setting R1 holds the transaction of a
// meaning statement at a cut to: 9 s, the 15 s less the 6 s a search at a cut keeps for the
// keyword statement its meaning timeout falls back to (searchBoundsAtACut).
var searchMeaningBoundAtACutSetting = store.StatementTimeoutSetting(9 * time.Second)

// unboundedBecause says why the statement at position at of seen did not run inside a
// transaction that, after its begin, ran setting and every one of more, and is empty when it did.
// setting is a parameter of its own so that every call names at least one: a call naming none
// would pass any statement that runs inside any transaction. A search statement's setting is its
// statement_timeout (searchBoundSetting, or searchMeaningBoundAtACutSetting for a meaning
// statement at a cut), with searchClientConnectionCheck in more. It reads the statements its own
// backend ran before it, newest first: a commit, rollback, end or abort met before any begin is a
// statement run outside any transaction, and a begin met before the settings is a transaction
// that did not apply them. A rollback to a savepoint ends no transaction. The message for a
// transaction that did not apply them names the `set local` statements it did run between its
// begin and the statement, oldest first, so that a statement holding another bound shows itself.
//
// apart is how the code under test sent the settings. With apart false they must all be in one
// `set local` statement, separated by "; ", as beginSearchScan sends its settings at the present
// in one Exec. With apart true each may be in a statement of its own between the begin and the
// statement, as beginSearchScan sends them at a cut, where the store refuses a list of
// statements. With one setting the two are the same.
func unboundedBecause(seen []backendStatement, at int, apart bool, setting string, more ...string) string {
	settings := append([]string{setting}, more...)
	pid := seen[at].pid
	missing := slices.Clone(settings)
	var ran []string // the `set local` statements met after the begin, newest first
	for earlier := at - 1; earlier >= 0; earlier-- {
		if seen[earlier].pid != pid {
			continue
		}
		text := strings.ToLower(strings.TrimSpace(seen[earlier].sql))
		switch {
		case text == "commit" || text == "rollback" || text == "end" || text == "abort":
			return fmt.Sprintf("it ran on backend %d in no transaction: the last one there ended (%s) before it and none began after",
				pid, text)
		case text == "begin" || strings.HasPrefix(text, "begin ") || strings.HasPrefix(text, "start transaction"):
			if len(missing) == 0 {
				return ""
			}
			transactionRan := "the transaction ran no `set local` statement"
			if len(ran) > 0 {
				slices.Reverse(ran)
				transactionRan = fmt.Sprintf("the transaction ran %q", ran)
			}
			return fmt.Sprintf("it ran on backend %d in a transaction that did not run %q after its begin (apart: %t); %s",
				pid, settings, apart, transactionRan)
		case strings.HasPrefix(text, "set local "):
			ran = append(ran, strings.TrimSpace(seen[earlier].sql))
			held := strings.Split(text, "; ")
			holds := func(wanted string) bool { return slices.Contains(held, wanted) }
			if apart {
				missing = slices.DeleteFunc(missing, holds)
			} else if !slices.ContainsFunc(settings, func(wanted string) bool { return !holds(wanted) }) {
				missing = nil
			}
		}
	}
	return fmt.Sprintf("it ran on backend %d, which began no transaction before it", pid)
}

// refusingQueryEmbedder is fakeEmbedder with one query it answers no embedding for, as a model
// service that did not answer: a search for that text is answered by keywords alone and stamped
// degraded, on the same server whose other searches run the meaning statements.
type refusingQueryEmbedder struct {
	*fakeEmbedder
	refused string
}

func (e refusingQueryEmbedder) Embed(ctx context.Context, texts []string, inputType embed.InputType) ([][]float32, error) {
	if inputType == embed.InputQuery && slices.Contains(texts, e.refused) {
		return nil, errors.New("the model service did not answer")
	}
	return e.fakeEmbedder.Embed(ctx, texts, inputType)
}

// The names of searchStatements' four fields, as a test names a set's statement
// (searchSetStatementName).
const (
	searchKeywordField       = "keyword"
	searchMeaningEveryField  = "meaningEvery"
	searchMeaningScopedField = "meaningScoped"
	searchMeaningJoinedField = "meaningJoined"
)

// searchStatementField is one of a set's four texts with the name of the field that holds it.
type searchStatementField struct{ name, text string }

// fields lists the set's SQL texts in searchStatements' field order.
func (s *searchStatements) fields() [4]searchStatementField {
	return [...]searchStatementField{
		{searchKeywordField, s.keyword},
		{searchMeaningEveryField, s.meaningEvery},
		{searchMeaningScopedField, s.meaningScoped},
		{searchMeaningJoinedField, s.meaningJoined},
	}
}

// searchSetStatementName is how a test names one of a set's four texts: `set 5 meaningScoped`.
func searchSetStatementName(set searchKinds, field string) string {
	return fmt.Sprintf("set %d %s", set, field)
}

// searchKindsAsked is the kinds set ranks - each of searchIndexedKinds whose bit it leaves
// clear - as a request names them in its kind parameters. A request naming all five runs set 0,
// as one naming none does, and searchNoKind ranks no kind, so no request runs it
// (parseSearchKinds).
func searchKindsAsked(set searchKinds) []string {
	var asked []string
	for index, kind := range searchIndexedKinds {
		if set&(1<<index) == 0 {
			asked = append(asked, kind)
		}
	}
	return asked
}

// TestEverySearchStatementRunsInsideItsBoundedTransaction holds R1 over its class. Each text a
// search runs - the keyword statement and the three meaning statements meaningStatementFor picks
// from, in each of the 32 sets of kinds searchKinds.statements builds them for - runs inside a
// transaction that, after its begin, ran a setting statement holding both the server's 15 s bound
// and the 1 s check that the client is still connected. Which transaction a statement ran in is a
// fact of the backend it ran on, so the tracer records each statement's backend process, and each
// statement is read against what its backend ran before it (unboundedBecause).
//
// It holds that in one search of each shape a search takes: keywords only; keywords because no
// embedder answered; meaning over every project; meaning over one project once the embeddings
// project_key fill is done; meaning joined, for a filtered search; and a broadened run of a
// keyword and of a meaning search, whose second statement is held to the same as its first.
//
// And it holds that for every set of kinds. The scan tests above
// (TestKeywordScanAppliesTheBoundAndTheConnectionCheckToItsTransaction and
// TestMeaningScanAppliesTheServersBoundToItsTransaction) read the settings of the transaction
// beginKeywordScan and beginMeaningScan open, once each and not once per set: a scan takes no set
// of kinds, so its settings are the same whichever set's statement then runs in it. Which
// statement runs in it is what depends on the set, and the request's kind parameters alone choose
// that (parseSearchKinds), so the proof for each set is this test's. It names each of the
// 128 texts by its set and field (`set 5 meaningScoped`), and for every set runs a search of each
// of the four statements naming the kinds that set ranks: one kind alone, two, three, four, or
// all five, which is set 0 as naming none is. searchNoKind, which leaves every kind out, is a set
// no request names, since naming a kind takes that kind's bit back out; its four searches run
// through runSearch, the search route's own entry point, with that set in their parameters. The
// searches of a set are of one word, so one whose kinds match no row of the fixture answers an
// empty page without being broadened (searchRarestWords). The test ends by requiring that each of
// the 128 texts ran inside its bounded transaction in one of its searches.
//
// Each search is also held to the statement it names and the number of times it runs it, and to
// the answer that says which shape it was (degraded, broadened), so a fixture that stopped
// reaching a shape fails rather than passing on statements it never ran.
func TestEverySearchStatementRunsInsideItsBoundedTransaction(t *testing.T) {
	t.Parallel()
	// degradedQuery is the one query the embedder refuses. broadenedQuery holds a word no item
	// holds, so no item holds every word of it; its embedding is at cosine 0 to every stored
	// vector (defaultVector), so the meaning list answers nothing for it either, and the search
	// runs again over its rarest words.
	const degradedQuery, broadenedQuery = "lighthouse keeper", "lighthouse zzzabsent"
	embedder := refusingQueryEmbedder{
		fakeEmbedder: &fakeEmbedder{vectors: map[string][]float32{broadenedQuery: queryVector()}},
		refused:      degradedQuery,
	}
	statements := &backendStatements{}
	handler, database, deps := newTestServer(t, testServerOptions{embedder: embedder, tracer: statements})
	issue := createInteractionIssue(t, handler, "BOUND", "Lighthouse keeper roster", "The keeper logs the tide at dawn.")
	searchComment(t, handler, issue.Key, "alice", "The lighthouse keeper logs the tide at dawn.")
	processAllPending(t, database, embedder)
	RefreshEverySearchTermStats(context.Background(), database.Pool)
	recordEmbeddingProjectKeyFill(t, database, true)

	// texts names every text of every set. A text two statements shared would be named for one
	// of them alone, so the count of distinct texts is held.
	sets := len(searchStatementsByKinds)
	texts := map[string]string{}
	want := 0
	for set := range searchKinds(sets) {
		fields := set.statements().fields()
		want += len(fields)
		for _, field := range fields {
			texts[field.text] = searchSetStatementName(set, field.name)
		}
	}
	if len(texts) != want {
		t.Fatalf("the %d sets of kinds build %d distinct texts, want %d: a text two statements share is counted for one of them alone",
			sets, len(texts), want)
	}

	// over is a search the route serves, on path with query, as alice. direct is a search of
	// parameters through runSearch, the route's own entry point, which is how a set no request
	// names is run.
	over := func(path string, query url.Values) func(*testing.T) model.SearchResponse {
		return func(t *testing.T) model.SearchResponse {
			t.Helper()
			return searchResponseOn(t, handler, path, query.Encode())
		}
	}
	direct := func(parameters searchParameters) func(*testing.T) model.SearchResponse {
		return func(t *testing.T) model.SearchResponse {
			t.Helper()
			served := directServer(deps)
			response, err := served.runSearch(context.Background(), directSearchOrigin(), parameters)
			// The search's record is stored on the direct server's own background work, which no
			// cleanup waits for, so the run waits for it before the database it writes can close.
			served.detached.wait()
			if err != nil {
				t.Fatalf("run the search %+v: %v", parameters, err)
			}
			return response
		}
	}
	type searchShape struct {
		name                string
		search              func(*testing.T) model.SearchResponse
		statement           string
		runs                int
		degraded, broadened bool
	}
	shapes := []searchShape{
		{"keyword, keywords only", over("/api/v1/search/results",
			url.Values{"q": {"lighthouse"}, "keywords_only": {"true"}}), searchQuery, 1, false, false},
		{"keyword, degraded because no embedder answered", over("/api/v1/search",
			url.Values{"q": {degradedQuery}}), searchQuery, 1, true, false},
		{"meaning, every project", over("/api/v1/search",
			url.Values{"q": {"lighthouse"}}), searchQueryMeaning, 1, false, false},
		{"meaning, one project with the fill done", over("/api/v1/search",
			url.Values{"q": {"lighthouse"}, "project": {"BOUND"}}), searchQueryMeaningScoped, 1, false, false},
		{"meaning, joined for a filtered search", over("/api/v1/search/results",
			url.Values{"q": {"lighthouse"}, "author": {"alice"}}), searchQueryMeaningJoined, 1, false, false},
		{"keyword, broadened", over("/api/v1/search/results",
			url.Values{"q": {broadenedQuery}, "keywords_only": {"true"}}), searchQuery, 2, false, true},
		{"meaning, broadened", over("/api/v1/search",
			url.Values{"q": {broadenedQuery}}), searchQueryMeaning, 2, false, true},
	}
	for set := range searchKinds(sets) {
		own := set.statements()
		if set == searchNoKind {
			every := searchParameters{text: "lighthouse", kinds: set, limit: searchDefaultLimit}
			keywords, scoped, joined := every, every, every
			keywords.keywordsOnly, scoped.project, joined.author = true, "BOUND", "alice"
			name := fmt.Sprintf("set %d, every kind left out, which no request names", set)
			shapes = append(shapes,
				searchShape{name + ", keyword, keywords only", direct(keywords), own.keyword, 1, false, false},
				searchShape{name + ", meaning, every project", direct(every), own.meaningEvery, 1, false, false},
				searchShape{name + ", meaning, one project with the fill done", direct(scoped), own.meaningScoped, 1, false, false},
				searchShape{name + ", meaning, joined for a filtered search", direct(joined), own.meaningJoined, 1, false, false},
			)
			continue
		}
		kinds := searchKindsAsked(set)
		query := func(more url.Values) url.Values {
			more["q"], more["kind"] = []string{"lighthouse"}, kinds
			return more
		}
		name := fmt.Sprintf("set %d, kind %s", set, strings.Join(kinds, " and "))
		shapes = append(shapes,
			searchShape{name + ", keyword, keywords only",
				over("/api/v1/search/results", query(url.Values{"keywords_only": {"true"}})), own.keyword, 1, false, false},
			searchShape{name + ", meaning, every project",
				over("/api/v1/search", query(url.Values{})), own.meaningEvery, 1, false, false},
			searchShape{name + ", meaning, one project with the fill done",
				over("/api/v1/search", query(url.Values{"project": {"BOUND"}})), own.meaningScoped, 1, false, false},
			searchShape{name + ", meaning, joined for a filtered search",
				over("/api/v1/search/results", query(url.Values{"author": {"alice"}})), own.meaningJoined, 1, false, false},
		)
	}

	// covered is every text that ran inside its bounded transaction in one of the searches.
	covered := map[string]bool{}
	for _, shape := range shapes {
		t.Run(shape.name, func(t *testing.T) {
			mark := len(statements.statements())
			response := shape.search(t)
			if (response.Degraded != "") != shape.degraded || response.Query.Broadened != shape.broadened {
				t.Fatalf("the search answered degraded=%q broadened=%v, want degraded %v and broadened %v: the fixture no longer reaches this shape",
					response.Degraded, response.Query.Broadened, shape.degraded, shape.broadened)
			}
			seen := statements.statements()
			ran := map[string]int{}
			for at := mark; at < len(seen); at++ {
				name, ok := texts[seen[at].sql]
				if !ok {
					continue
				}
				ran[name]++
				if why := unboundedBecause(seen, at, false, searchBoundSetting, searchClientConnectionCheck); why != "" {
					t.Errorf("%s, run %d of this search: %s", name, ran[name], why)
				} else {
					covered[name] = true
				}
			}
			if want := map[string]int{texts[shape.statement]: shape.runs}; !maps.Equal(ran, want) {
				t.Fatalf("the search ran %v of search's %d statements, want %v", ran, len(texts), want)
			}
		})
	}
	for set := range searchKinds(sets) {
		for _, field := range set.statements().fields() {
			if name := searchSetStatementName(set, field.name); !covered[name] {
				t.Errorf("%s ran inside its bounded transaction in none of this test's searches, so nothing here holds it to its bound", name)
			}
		}
	}
}

// A search at a cut runs its statements in the transactions beginKeywordScan and beginMeaningScan
// open, as a search of the present does, under its bound and the same connection check. The
// keyword scan's bound is the server's 15 s, and the meaning scan's 9 s, the 15 s less the 6 s a
// search at a cut keeps for the keyword statement its meaning timeout falls back to
// (searchBoundsAtACut). At a cut the store refuses the list of statements beginSearchScan sends
// the settings in at the present (asof.Bind), so it sends each of them in an Exec of its own
// there: a scan whose settings went in one Exec would fail to begin here. Each scan is begun on a
// context that carries a cut, and the bound and the check are read with `show` inside it, the
// meaning scan's index settings with them, and the server's own defaults on the pool after it:
// every setting is local to the transaction. The meaning scan at a cut walks the float graphs
// under searchMeaningScanAtACut: ef_search 400 and relaxed_order, and pgvector's own 20,000
// max_scan_tuples and scan_mem_multiplier of 1, none of the present's binary-walk settings.
func TestSearchScansAtACutApplyTheBoundAndTheConnectionCheck(t *testing.T) {
	t.Parallel()
	_, database, deps := newTestServer(t, testServerOptions{})
	defaultTimeout, defaultCheck := showSearchScanSettings(t, database.Pool, "before the scans at a cut")
	if defaultTimeout == "15s" || defaultCheck == "1s" {
		t.Fatalf("statement_timeout = %q and client_connection_check_interval = %q on the pool before any scan, "+
			"want defaults other than the scan's, or this test reads nothing", defaultTimeout, defaultCheck)
	}
	atCut := asof.WithCut(context.Background(), databaseCut(t, database))
	served := directServer(deps)
	for _, scan := range []struct {
		name    string
		begin   func(context.Context) (pgx.Tx, error)
		bound   string
		meaning bool
	}{
		{"keyword", func(ctx context.Context) (pgx.Tx, error) {
			return served.beginKeywordScan(ctx, searchStatementBound)
		}, "15s", false},
		{"meaning", served.beginMeaningScan, "9s", true},
	} {
		t.Run(scan.name, func(t *testing.T) {
			tx, err := scan.begin(atCut)
			if err != nil {
				t.Fatalf("begin the %s scan at a cut: %v", scan.name, err)
			}
			defer func() { _ = tx.Rollback(context.Background()) }()
			if timeout, check := showSearchScanSettings(t, tx, "inside the "+scan.name+" scan at a cut"); timeout != scan.bound || check != "1s" {
				t.Fatalf("statement_timeout = %q and client_connection_check_interval = %q in the %s statement's "+
					"transaction at a cut, want %s and 1s", timeout, check, scan.name, scan.bound)
			}
			if scan.meaning {
				// pgvector registers max_scan_tuples and scan_mem_multiplier only once its library is
				// loaded in the session; until then neither has a value, and a `set local` of either
				// would have made a placeholder holding the value set. Unset or pgvector's default both
				// say the scan set neither.
				var efSearch, iterativeScan, maxScan, scanMemory string
				if err := tx.QueryRow(context.Background(), `select current_setting('hnsw.ef_search'), current_setting('hnsw.iterative_scan'),
					coalesce(current_setting('hnsw.max_scan_tuples', true), 'unset'), coalesce(current_setting('hnsw.scan_mem_multiplier', true), 'unset')`).
					Scan(&efSearch, &iterativeScan, &maxScan, &scanMemory); err != nil {
					t.Fatalf("read the index settings of the meaning scan at a cut: %v", err)
				}
				if efSearch != "400" || iterativeScan != "relaxed_order" || (maxScan != "unset" && maxScan != "20000") || (scanMemory != "unset" && scanMemory != "1") {
					t.Fatalf("meaning index settings at a cut = %q, %q, %q, %q, want 400, relaxed_order, and max_scan_tuples and scan_mem_multiplier unset or pgvector's 20000 and 1", efSearch, iterativeScan, maxScan, scanMemory)
				}
			}
			if err := tx.Rollback(context.Background()); err != nil {
				t.Fatalf("roll the %s transaction at a cut back: %v", scan.name, err)
			}
			if timeout, check := showSearchScanSettings(t, database.Pool, "after the "+scan.name+" scan at a cut"); timeout != defaultTimeout || check != defaultCheck {
				t.Fatalf("statement_timeout = %q and client_connection_check_interval = %q outside the %s transaction at a cut, "+
					"want the defaults %q and %q: `set local` must not follow a pooled connection to the next request",
					timeout, check, scan.name, defaultTimeout, defaultCheck)
			}
		})
	}
}

// The search route reports a statement at a cut the server ended as it reports one of the present
// (TestSearchReportsAKeywordStatementTheServerEnded, TestSearchReportsAMeaningStatementTheServerEnded):
// 503 SEARCH_TIMEOUT, naming the bound of the statement that ran out, and no result. A search at a
// cut runs its keyword statement (searchAsOfQuery) and its meaning statement
// (searchAsOfMeaningQuery) in the transactions beginKeywordScan and beginMeaningScan open, under
// the server's bound, which a meaning statement at a cut shares with the keyword statement its
// timeout falls back to (searchBoundsAtACut). At this test's 1 ms bound each share is 500 µs: the
// meaning statement runs under 1 ms, the least statement_timeout store.StatementTimeout sends,
// and the 503 names that 1 ms; the fallback gets 500 µs, under the 1 ms
// runMeaningSearchWithFallback needs to try one, so no fallback runs and the meaning searches
// answer the timeout without one. It holds on each path that runs one of them - keywords only,
// keywords because no embedder answered, and meaning - for the statement built for a search that
// ranks first and for the one built for a search that reads whole (a search narrowed by its
// author), and for a search naming the issue's kind. Each search is first answered at the cut on
// this server, so the 503 after it is the statement the server ended and not a broken fixture.
//
// The bounded search runs while the table its statement reads is held: messages for the keyword
// statement at a cut, which reads each matched message's present row (searchAsOfPosts,
// searchAsOfBoundedPosts), as holdKeywordStatements holds it for the present one, and embeddings
// for the meaning one (holdMeaningStatements). Nothing a search at a cut reads before its
// statement reads either: the reach of the keyword table (store.TextVersionsAt), the key lookup and
// the numnode check read neither.
func TestSearchReportsAStatementAtACutTheServerEnded(t *testing.T) {
	// Not parallel: it writes the package variable searchStatementBound (endSearchStatementsAt).
	const title, spec = "Quillmotor gearbox maintenance", "Routine upkeep notes."
	embedder := refusingQueryEmbedder{
		fakeEmbedder: &fakeEmbedder{vectors: map[string][]float32{
			issueEmbeddingText(title, spec): angledVector(0.9, 2),
			searchAtCutQuery:                queryVector(),
		}},
		refused: "quillmotor",
	}
	handler, database, _, served := newRegisteredTestServer(t, testServerOptions{embedder: embedder})
	issue := createInteractionIssue(t, handler, "CUTBOUND", title, spec)
	processAllPending(t, database, embedder)
	awaitBackgroundWrites(t, served)
	safeHorizon(t, served)
	cut := databaseCut(t, database)
	fillTextVersionsPast(t, database, cut)

	for _, search := range []struct {
		name, path, query string
		meaning, degraded bool
	}{
		{"keyword, keywords only", "/api/v1/search/results", "q=quillmotor&keywords_only=true", false, false},
		{"keyword, keywords only, kind issue", "/api/v1/search/results", "q=quillmotor&keywords_only=true&kind=issue", false, false},
		{"keyword, keywords only, reading whole for its author", "/api/v1/search/results", "q=quillmotor&keywords_only=true&author=alice", false, false},
		{"keyword, degraded because no embedder answered", "/api/v1/search", "q=quillmotor", false, true},
		{"meaning", "/api/v1/search", "q=" + searchAtCutQuery, true, false},
		{"meaning, kind issue", "/api/v1/search", "q=" + searchAtCutQuery + "&kind=issue", true, false},
		{"meaning, reading whole for its author", "/api/v1/search/results", "q=" + searchAtCutQuery + "&author=alice", true, false},
	} {
		t.Run(search.name, func(t *testing.T) {
			query := search.query + "&" + url.Values{asOfParameter: {cut.String()}}.Encode()
			healthy := searchBeforeTheBinaryDeadline(t, handler, aliceSearch(context.Background(), search.path, query))
			if healthy.Code != http.StatusOK || healthy.Header().Get(contracts.DispatchAsOfHeader) != cut.String() {
				t.Fatalf("search at the cut before the bound was shortened: status=%d %s=%q body=%s, want 200 at the cut %s",
					healthy.Code, contracts.DispatchAsOfHeader, healthy.Header().Get(contracts.DispatchAsOfHeader), healthy.Body.String(), cut)
			}
			answer := decodeBody[model.SearchResponse](t, healthy)
			if (answer.Degraded != "") != search.degraded || len(answer.Results) != 1 || answer.Results[0].ID != issue.Key {
				t.Fatalf("search at the cut before the bound was shortened = %+v, want the issue %s, degraded %v",
					answer, issue.Key, search.degraded)
			}

			const bound = time.Millisecond
			endSearchStatementsAt(t, bound)
			hold := holdKeywordStatements
			if search.meaning {
				hold = holdMeaningStatements
			}
			release := hold(t, database)
			ended := searchBeforeTheBinaryDeadline(t, handler, aliceSearch(context.Background(), search.path, query))
			release()
			requireSearchTimedOut(t, ended, bound, issue.Key)
		})
	}
}

// A search at a cut whose meaning statement the server ends answers its keyword hits at the cut,
// marked meaning_timeout, within its bound. The meaning statement at a cut runs under its share
// of the bound and leaves the keyword statement at the cut the rest (searchBoundsAtACut).
//
// The bound here is production's keyword budget and 100 ms for the meaning statement
// (splitSearchStatementsAtACut), and the search runs while embeddings is held
// (holdMeaningStatements), so its meaning statement cannot answer before its 100 ms end it. The
// request's context ends at the bound, as a caller that waits the bound and no longer: a meaning
// statement that held the whole bound leaves its fallback no time, and that search answers no hit.
//
// One word is held by a comment whose text held it at the cut, by a comment written after the
// cut, and by a comment whose edit after the cut added it. The present finds all three by it, and
// the search at the cut answers the first alone: its keyword hits are the text at the cut.
func TestASearchAtACutWhoseMeaningStatementEndsAnswersItsKeywordHitsAtTheCutWithinItsBound(t *testing.T) {
	// Not parallel: it writes the package variables searchStatementBound and
	// searchKeywordBudgetAtACut (splitSearchStatementsAtACut).
	w := newSearchAtCutWorld(t, "CUTFB", "Tend the herb garden", "The gardener's notes.")
	then := w.comment(t, "The marigold bed needs water.")
	changed := w.comment(t, "The basil bed needs shade.")
	cut := w.cut(t)
	time.Sleep(5 * time.Millisecond)
	written := w.comment(t, "A second marigold bed went in by the gate.")
	w.edit(t, "/api/v1/comments/"+changed, "The basil and marigold beds need shade.")
	w.fill(t, cut)

	now := searchAnswer{SearchResponse: w.searchNow(t, keywords("marigold"))}
	for _, id := range []string{then, written, changed} {
		if now.hit("comment", id) == nil {
			t.Fatalf("the present search for \"marigold\" misses the comment %s, which holds it now: %+v", id, now.Results)
		}
	}
	// The same search at the cut answers unmarked while nothing is held: what the answer below
	// is marked with is the meaning statement the server ended, and not a broken fixture.
	if healthy := w.searchAt(t, meaning("marigold"), cut); healthy.Degraded != "" || healthy.hit("comment", then) == nil {
		t.Fatalf("the search at the cut before its meaning statement was held = %+v (degraded %q), want the comment %s unmarked",
			healthy.Results, healthy.Degraded, then)
	}

	splitSearchStatementsAtACut(t, 100*time.Millisecond, searchKeywordBudgetAtACut)
	release := holdMeaningStatements(t, w.database)
	ctx, cancel := context.WithTimeout(t.Context(), searchStatementBound)
	defer cancel()
	query := url.Values{"q": {"marigold"}, asOfParameter: {cut.String()}}.Encode()
	answered := searchBeforeTheBinaryDeadline(t, w.handler, aliceSearch(ctx, "/api/v1/search/results", query))
	release()
	if answered.Code != http.StatusOK || answered.Header().Get(contracts.DispatchAsOfHeader) != cut.String() {
		t.Fatalf("the search at the cut whose meaning statement the server ended, by a caller that waits its %s bound: "+
			"status=%d %s=%q body=%s, want 200 at the cut %s", searchStatementBound, answered.Code,
			contracts.DispatchAsOfHeader, answered.Header().Get(contracts.DispatchAsOfHeader), answered.Body.String(), cut)
	}
	at := searchAnswer{SearchResponse: decodeBody[model.SearchResponse](t, answered)}
	if at.Degraded != contracts.SearchDegradedMeaningTimeout {
		t.Errorf("the search at the cut whose meaning statement the server ended is marked %q, want %q",
			at.Degraded, contracts.SearchDegradedMeaningTimeout)
	}
	if at.hit("comment", then) == nil {
		t.Errorf("the search at the cut misses the comment %s, whose text at the cut holds \"marigold\": %+v", then, at.Results)
	}
	for _, id := range []string{written, changed} {
		if at.hit("comment", id) != nil {
			t.Errorf("the search at the cut finds the comment %s, which holds \"marigold\" only after the cut: %+v", id, at.Results)
		}
	}
}

// keywordStatementAtACutHeld is the longest
// TestASearchAtACutGivesItsKeywordFallbackTheSecondsOneSecondCutsOff holds the keyword statement
// at the cut once Postgres shows it waiting: 3 s, about what that statement took on production
// (2.9 s, searchKeywordBudgetAtACut), past the 1 s a search of the present gives its fallback and
// inside the 6 s a search at a cut gives it.
const keywordStatementAtACutHeld = 3 * time.Second

// A search at a cut gives the keyword statement its meaning timeout falls back to its own budget,
// searchKeywordBudgetAtACut, which outlasts a keyword statement at a cut that takes seconds, as
// production's did. The control runs the same search through the same code with the budget set
// to the 1 s a search of the present gives its fallback (searchTimeoutFallbackBudget), and that
// fallback is cut off: the search answers 503 SEARCH_TIMEOUT, naming the 100 ms bound of the
// meaning statement that ran out, since the fallback after it failed.
//
// The keyword statement is made slow by a lock rather than by data. Each row holds embeddings
// (holdMeaningStatements), so its meaning statement waits until its 100 ms end it, and messages
// (holdKeywordStatements), which the keyword statement at a cut names (searchAsOfQuery), so the
// fallback's statement waits too. Once Postgres shows the backend that runs that statement
// waiting on a lock, the row holds messages keywordStatementAtACutHeld longer, or until the
// search answers, and then lets it go. The statement is told by its text, bound to the cut as
// the store sends it, and its backend by the tracer (statementTrace); a keywords-only search
// at the cut shows the text is the one the fallback runs.
func TestASearchAtACutGivesItsKeywordFallbackTheSecondsOneSecondCutsOff(t *testing.T) {
	// Not parallel: it writes the package variables searchStatementBound and
	// searchKeywordBudgetAtACut (splitSearchStatementsAtACut).
	production := searchKeywordBudgetAtACut
	if keywordStatementAtACutHeld <= searchTimeoutFallbackBudget || keywordStatementAtACutHeld >= production {
		t.Fatalf("the keyword statement is held %s, want longer than the present's %s budget and shorter than a cut's %s",
			keywordStatementAtACutHeld, searchTimeoutFallbackBudget, production)
	}
	trace := &statementTrace{}
	w := newSearchAtCutWorldWith(t, testServerOptions{tracer: trace}, "CUTSLOW", "Tend the herb garden", "The gardener's notes.")
	comment := w.comment(t, "The marigold bed needs water.")
	cut := w.cut(t)
	w.fill(t, cut)
	// A search of one word with no kind and no filter ranks first (ranksFirstAtACut).
	keywordAtTheCut, err := asof.Bind(searchAsOfQuery(store.TextVersions{Cut: cut.Time()}, true, searchKinds(0)), cut)
	if err != nil {
		t.Fatalf("bind the keyword statement to the cut: %v", err)
	}
	mark := len(trace.recorded())
	if keywordsOnly := w.searchAt(t, keywords("marigold"), cut); keywordsOnly.hit("comment", comment) == nil {
		t.Fatalf("the keywords-only search at the cut misses the comment %s: %+v", comment, keywordsOnly.Results)
	}
	if statementTraceAt(trace.recorded()[mark:], keywordAtTheCut, false) < 0 {
		t.Fatalf("the keywords-only search at the cut ran no statement of the text this test waits on")
	}
	if healthy := w.searchAt(t, meaning("marigold"), cut); healthy.Degraded != "" || healthy.hit("comment", comment) == nil {
		t.Fatalf("the search at the cut while nothing is held = %+v (degraded %q), want the comment %s unmarked",
			healthy.Results, healthy.Degraded, comment)
	}
	query := url.Values{"q": {"marigold"}, asOfParameter: {cut.String()}}.Encode()

	const meaningBound = 100 * time.Millisecond
	for _, row := range []struct {
		name   string
		budget time.Duration
		marked bool
	}{
		{"the budget of a search at a cut", production, true},
		{"the 1 s budget of a search of the present", searchTimeoutFallbackBudget, false},
	} {
		t.Run(row.name, func(t *testing.T) {
			splitSearchStatementsAtACut(t, meaningBound, row.budget)
			releaseMeaning := holdMeaningStatements(t, w.database)
			releaseKeyword := holdKeywordStatements(t, w.database)
			mark := len(trace.recorded())
			answered := make(chan *httptest.ResponseRecorder, 1)
			go func() {
				recorder := httptest.NewRecorder()
				w.handler.ServeHTTP(recorder, aliceSearch(context.Background(), "/api/v1/search/results", query))
				answered <- recorder
			}()
			_, answer := keywordStatementWaitsOrSearchAnswers(t, w.database, trace, mark, keywordAtTheCut, answered)
			answer = holdWaitingKeywordStatement(t, answer, answered, keywordStatementAtACutHeld, releaseKeyword, "the search at the cut to answer")
			releaseMeaning()
			if !row.marked {
				requireSearchTimedOut(t, answer, meaningBound, comment)
				return
			}
			if answer.Code != http.StatusOK {
				t.Fatalf("the search at the cut whose keyword statement waited %s: status=%d body=%s, want 200",
					keywordStatementAtACutHeld, answer.Code, answer.Body.String())
			}
			at := searchAnswer{SearchResponse: decodeBody[model.SearchResponse](t, answer)}
			if at.Degraded != contracts.SearchDegradedMeaningTimeout || at.hit("comment", comment) == nil {
				t.Fatalf("the search at the cut whose keyword statement waited %s = %+v (degraded %q), want the comment %s marked %q",
					keywordStatementAtACutHeld, at.Results, at.Degraded, comment, contracts.SearchDegradedMeaningTimeout)
			}
		})
	}
}

// keywordStatementWaitsOrSearchAnswers waits until the backend that runs the statement whose text
// is sql, among the statements trace recorded from mark on, waits on a lock (searchBackendState,
// read in this test's own database), and answers that backend; or until the search answers on
// answered first, as one whose fallback a short budget ended may before the wait is read, and
// answers its answer.
func keywordStatementWaitsOrSearchAnswers(t *testing.T, database *store.Store, trace *statementTrace, mark int,
	sql string, answered <-chan *httptest.ResponseRecorder,
) (uint32, *httptest.ResponseRecorder) {
	t.Helper()
	var pid uint32
	var answer *httptest.ResponseRecorder
	testwait.Until(t, "the keyword statement to wait on a lock, or the search to answer", func() (string, bool) {
		select {
		case answer = <-answered:
			return "the search answered", true
		default:
		}
		events := trace.recorded()[mark:]
		at := statementTraceAt(events, sql, false)
		if at < 0 {
			return "it has not begun", false
		}
		pid = events[at].pid
		state, waiting := searchBackendState(t, database, pid)
		return fmt.Sprintf("backend %d runs it, %s, waiting on a lock: %t", pid, state, waiting), waiting
	})
	return pid, answer
}

// holdWaitingKeywordStatement holds the keyword statement keywordStatementWaitsOrSearchAnswers
// saw waiting for held, or until the search answers on answered, then lets it run (release), and
// answers the search's answer: answer where the search answered before the statement waited, and
// otherwise the one it gives, which a failure names what.
func holdWaitingKeywordStatement(t *testing.T, answer *httptest.ResponseRecorder, answered <-chan *httptest.ResponseRecorder,
	held time.Duration, release func(), what string,
) *httptest.ResponseRecorder {
	t.Helper()
	if answer == nil {
		select {
		case answer = <-answered:
		case <-time.After(held):
		}
	}
	release()
	if answer == nil {
		answer = testwait.Receive(t, what, answered)
	}
	return answer
}

// TestEverySearchStatementAtACutRunsInsideItsBoundedTransaction holds R1 over the statements a
// search at a cut runs, searchAsOfQuery, searchAsOfMeaningQuery and searchAsOfMeaningScopedQuery,
// as TestEverySearchStatementRunsInsideItsBoundedTransaction holds it over search's own: each text,
// for each of the 32 sets of kinds and for a search that ranks first and one that reads whole,
// runs inside a transaction that, after its begin, ran both its bound and the 1 s check that the
// client is still connected. The bound is the server's 15 s for a keyword statement, and 9 s for
// a meaning statement, which leaves the keyword statement its meaning timeout falls back to the
// other 6 s (searchBoundsAtACut). At a cut beginSearchScan sends each setting in an
// Exec of its own, so the two are read across the setting statements after the begin
// (unboundedBecause, apart). The store binds each statement at a cut to the cut (asof.Bind), so the
// text the tracer records is the bound one, which this test makes the same way. The embeddings
// project_key fill is recorded done, so a meaning search at the cut naming the project runs the
// scoped statement (meaningStatementAtACut).
//
// For every set it runs six searches at the cut naming the kinds that set ranks: keywords only,
// meaning, and meaning naming the project, each with no filter, which ranks first, and narrowed by
// its author, which reads whole. searchNoKind's six run through runSearch with that set and the
// cut in their parameters and on their context, since no request names that set. Each search is
// held to the one text it names, run once, and the test ends by requiring that each of the 192
// texts ran inside its bounded transaction.
func TestEverySearchStatementAtACutRunsInsideItsBoundedTransaction(t *testing.T) {
	t.Parallel()
	embedder := &fakeEmbedder{vectors: map[string][]float32{}}
	statements := &backendStatements{}
	handler, database, deps, served := newRegisteredTestServer(t, testServerOptions{embedder: embedder, tracer: statements})
	const project = "CUTR1"
	issue := createInteractionIssue(t, handler, project, "Lighthouse keeper roster", "The keeper logs the tide at dawn.")
	recordEmbeddingProjectKeyFill(t, database, true)
	searchComment(t, handler, issue.Key, "alice", "The lighthouse keeper logs the tide at dawn.")
	processAllPending(t, database, embedder)
	awaitBackgroundWrites(t, served)
	safeHorizon(t, served)
	cut := databaseCut(t, database)
	fillTextVersionsPast(t, database, cut)
	versions := store.TextVersions{Cut: cut.Time()}

	// The six readings of a set: the keyword, the meaning or the scoped meaning statement, built
	// for a search that ranks first or for one that reads whole.
	type reading struct {
		name                        string
		meaning, ranksFirst, scoped bool
	}
	readings := []reading{
		{"keyword ranking first", false, true, false},
		{"keyword reading whole", false, false, false},
		{"meaning ranking first", true, true, false},
		{"meaning reading whole", true, false, false},
		{"meaning of one project ranking first", true, true, true},
		{"meaning of one project reading whole", true, false, true},
	}
	sets := len(searchStatementsByKinds)
	textOf := func(set searchKinds, of reading) string {
		statement := searchAsOfQuery(versions, of.ranksFirst, set)
		if of.meaning {
			statement = searchAsOfMeaningQuery(versions, of.ranksFirst, set)
		}
		if of.scoped {
			statement = searchAsOfMeaningScopedQuery(versions, of.ranksFirst, set)
		}
		bound, err := asof.Bind(statement, cut)
		if err != nil {
			t.Fatalf("bind set %d %s to the cut: %v", set, of.name, err)
		}
		return bound
	}
	// texts names each text and holds it to the statement_timeout setting of its own.
	texts := map[string]struct{ name, bound string }{}
	for set := range searchKinds(sets) {
		for _, of := range readings {
			bound := searchBoundSetting
			if of.meaning {
				bound = searchMeaningBoundAtACutSetting
			}
			texts[textOf(set, of)] = struct{ name, bound string }{fmt.Sprintf("set %d %s", set, of.name), bound}
		}
	}
	if want := sets * len(readings); len(texts) != want {
		t.Fatalf("the %d sets of kinds build %d distinct texts at the cut, want %d", sets, len(texts), want)
	}

	over := func(path string, query url.Values) func(*testing.T) model.SearchResponse {
		return func(t *testing.T) model.SearchResponse {
			t.Helper()
			query.Set(asOfParameter, cut.String())
			return searchResponseOn(t, handler, path, query.Encode())
		}
	}
	direct := func(parameters searchParameters) func(*testing.T) model.SearchResponse {
		return func(t *testing.T) model.SearchResponse {
			t.Helper()
			parameters.versions = &versions
			served := directServer(deps)
			response, err := served.runSearch(asof.WithCut(context.Background(), cut), directSearchOrigin(), parameters)
			// The search's record is stored on the direct server's own background work, which no
			// cleanup waits for, so the run waits for it before the database it writes can close.
			served.detached.wait()
			if err != nil {
				t.Fatalf("run the search %+v at the cut: %v", parameters, err)
			}
			return response
		}
	}
	type searchAtACut struct {
		name   string
		search func(*testing.T) model.SearchResponse
		text   string
	}
	var searches []searchAtACut
	for set := range searchKinds(sets) {
		name := func(of reading) string { return fmt.Sprintf("set %d, %s", set, of.name) }
		if set == searchNoKind {
			every := searchParameters{text: "lighthouse", kinds: set, limit: searchDefaultLimit}
			keywords, keywordsWhole, meaningWhole, scoped, scopedWhole := every, every, every, every, every
			keywords.keywordsOnly = true
			keywordsWhole.keywordsOnly, keywordsWhole.author = true, "alice"
			meaningWhole.author = "alice"
			scoped.project = project
			scopedWhole.project, scopedWhole.author = project, "alice"
			for index, parameters := range []searchParameters{keywords, keywordsWhole, every, meaningWhole, scoped, scopedWhole} {
				searches = append(searches, searchAtACut{name(readings[index]) + ", which no request names", direct(parameters), textOf(set, readings[index])})
			}
			continue
		}
		kinds := searchKindsAsked(set)
		query := func(more url.Values) url.Values {
			more["q"], more["kind"] = []string{"lighthouse"}, kinds
			return more
		}
		searches = append(searches,
			searchAtACut{name(readings[0]), over("/api/v1/search/results", query(url.Values{"keywords_only": {"true"}})), textOf(set, readings[0])},
			searchAtACut{name(readings[1]), over("/api/v1/search/results", query(url.Values{"keywords_only": {"true"}, "author": {"alice"}})), textOf(set, readings[1])},
			searchAtACut{name(readings[2]), over("/api/v1/search", query(url.Values{})), textOf(set, readings[2])},
			searchAtACut{name(readings[3]), over("/api/v1/search/results", query(url.Values{"author": {"alice"}})), textOf(set, readings[3])},
			searchAtACut{name(readings[4]), over("/api/v1/search", query(url.Values{"project": {project}})), textOf(set, readings[4])},
			searchAtACut{name(readings[5]), over("/api/v1/search/results", query(url.Values{"project": {project}, "author": {"alice"}})), textOf(set, readings[5])},
		)
	}

	// covered is every text that ran inside its bounded transaction in one of the searches.
	covered := map[string]bool{}
	for _, search := range searches {
		t.Run(search.name, func(t *testing.T) {
			mark := len(statements.statements())
			response := search.search(t)
			if response.Degraded != "" || response.Query.Broadened {
				t.Fatalf("the search at the cut answered degraded=%q broadened=%v, want neither: the fixture no longer reaches this shape",
					response.Degraded, response.Query.Broadened)
			}
			seen := statements.statements()
			ran := map[string]int{}
			for at := mark; at < len(seen); at++ {
				text, ok := texts[seen[at].sql]
				if !ok {
					continue
				}
				name := text.name
				ran[name]++
				if why := unboundedBecause(seen, at, true, text.bound, searchClientConnectionCheck); why != "" {
					t.Errorf("%s, run %d of this search: %s", name, ran[name], why)
				} else {
					covered[name] = true
				}
			}
			if want := map[string]int{texts[search.text].name: 1}; !maps.Equal(ran, want) {
				t.Fatalf("the search ran %v of the %d texts at the cut, want %v", ran, len(texts), want)
			}
		})
	}
	for set := range searchKinds(sets) {
		for _, of := range readings {
			if name := texts[textOf(set, of)].name; !covered[name] {
				t.Errorf("%s ran inside its bounded transaction in none of this test's searches, so nothing here holds it to its bound", name)
			}
		}
	}
}

// statementTraceEvent is one statement a traced pool started or ended (statementTrace): the backend it
// ran on (conn.PgConn().PID()), its text, and at its end the error it ended with.
type statementTraceEvent struct {
	ended bool
	pid   uint32
	sql   string
	err   error
}

// String is the event as a failure prints it: its text cut to its first 60 characters, since a
// search statement runs to kilobytes.
func (e statementTraceEvent) String() string {
	what, text := "start", strings.Join(strings.Fields(e.sql), " ")
	if e.ended {
		what = "end"
	}
	if len(text) > 60 {
		text = text[:60] + "…"
	}
	if e.err != nil {
		return fmt.Sprintf("%s on %d of %q: %v", what, e.pid, text, e.err)
	}
	return fmt.Sprintf("%s on %d of %q", what, e.pid, text)
}

// statementTraceKey carries a statement's start from TraceQueryStart to its TraceQueryEnd, which pgx
// calls with the context TraceQueryStart answered.
type statementTraceKey struct{}

// statementTraceHold is a hold statementTrace makes on the goroutine that runs a statement: the first
// statement to reach it says so (reached), and every statement it holds goes on once the test
// releases it, or once the test ends.
type statementTraceHold struct {
	arrived, gate chan struct{}
	arrive, open  sync.Once
}

func newStatementTraceHold(t *testing.T) *statementTraceHold {
	hold := &statementTraceHold{arrived: make(chan struct{}), gate: make(chan struct{})}
	t.Cleanup(hold.release)
	return hold
}

// reached is closed once a statement has reached the hold.
func (h *statementTraceHold) reached() <-chan struct{} { return h.arrived }

// wait marks the hold reached and waits until it is released.
func (h *statementTraceHold) wait() {
	h.arrive.Do(func() { close(h.arrived) })
	<-h.gate
}

// release lets every statement the hold holds, and every later one, go on.
func (h *statementTraceHold) release() { h.open.Do(func() { close(h.gate) }) }

// statementTrace records, in the order the pool's connections ran them, every statement started and
// ended on the pool it traces (testServerOptions.tracer). It can hold, on the goroutine that runs
// it, each statement of a text the test names at its start, before pgx sends it (holdStart), and
// the rollback that ends the transaction a statement of a named text ran in, once Postgres has
// rolled that transaction back and before its caller hears so (holdRollbackAfter): the caller
// then waits for its statement's answer as it would for a slow statement, while Postgres holds no
// lock or backend of it. A held start is recorded once it goes on, so the starts are recorded in
// the order Postgres received them.
type statementTrace struct {
	mu         sync.Mutex
	events     []statementTraceEvent
	starts     map[string]*statementTraceHold
	rollbacks  map[string]*statementTraceHold
	rollbackOf map[uint32]*statementTraceHold
}

func (s *statementTrace) TraceQueryStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	started := statementTraceEvent{pid: conn.PgConn().PID(), sql: data.SQL}
	s.mu.Lock()
	hold := s.starts[data.SQL]
	if rollback := s.rollbacks[data.SQL]; rollback != nil {
		s.rollbackOf[started.pid] = rollback
	}
	s.mu.Unlock()
	if hold != nil {
		hold.wait()
	}
	s.mu.Lock()
	s.events = append(s.events, started)
	s.mu.Unlock()
	return context.WithValue(ctx, statementTraceKey{}, started)
}

func (s *statementTrace) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryEndData) {
	started, _ := ctx.Value(statementTraceKey{}).(statementTraceEvent)
	var hold *statementTraceHold
	if strings.EqualFold(strings.TrimSpace(started.sql), "rollback") {
		s.mu.Lock()
		hold = s.rollbackOf[started.pid]
		delete(s.rollbackOf, started.pid)
		s.mu.Unlock()
	}
	if hold != nil {
		hold.wait()
	}
	s.mu.Lock()
	s.events = append(s.events, statementTraceEvent{ended: true, pid: started.pid, sql: started.sql, err: data.Err})
	s.mu.Unlock()
}

// holdStart holds each statement of text sql at its start, before pgx sends it.
func (s *statementTrace) holdStart(t *testing.T, sql string) *statementTraceHold {
	t.Helper()
	hold := newStatementTraceHold(t)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.starts == nil {
		s.starts = map[string]*statementTraceHold{}
	}
	s.starts[sql] = hold
	return hold
}

// holdRollbackAfter holds the rollback of each transaction that runs a statement of text sql, at
// the rollback's end: Postgres has ended that transaction, and the code that rolled it back waits.
func (s *statementTrace) holdRollbackAfter(t *testing.T, sql string) *statementTraceHold {
	t.Helper()
	hold := newStatementTraceHold(t)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.rollbacks == nil {
		s.rollbacks, s.rollbackOf = map[string]*statementTraceHold{}, map[uint32]*statementTraceHold{}
	}
	s.rollbacks[sql] = hold
	return hold
}

// recorded is a copy of what s has recorded so far.
func (s *statementTrace) recorded() []statementTraceEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.events)
}

// statementTraceAt is the position in events of the first start of a statement of text sql, or of
// its first end where ended is true, and -1 where there is none.
func statementTraceAt(events []statementTraceEvent, sql string, ended bool) int {
	return slices.IndexFunc(events, func(event statementTraceEvent) bool { return event.sql == sql && event.ended == ended })
}

// searchTimeoutBefore is the statement_timeout the transaction of the statement whose start is at
// position at of events ran under: the newest setting (store.StatementTimeoutSetting) its own
// backend started before it and after that transaction's begin, which beginSearchScan sends after
// each begin, alone at a cut and first of a list at the present. False where that transaction set
// none: the walk stops at the begin, as unboundedBecause's does, so a transaction that set no
// bound does not read the bound an earlier transaction on the same backend set.
func searchTimeoutBefore(events []statementTraceEvent, at int) (time.Duration, bool) {
	const setting = "set local statement_timeout = "
	for earlier := at - 1; earlier >= 0; earlier-- {
		event := events[earlier]
		if event.ended || event.pid != events[at].pid {
			continue
		}
		text := strings.ToLower(strings.TrimSpace(event.sql))
		if text == "begin" || strings.HasPrefix(text, "begin ") || strings.HasPrefix(text, "start transaction") {
			return 0, false
		}
		if !strings.HasPrefix(event.sql, setting) {
			continue
		}
		milliseconds, _, _ := strings.Cut(strings.TrimPrefix(event.sql, setting), ";")
		value, err := strconv.ParseInt(milliseconds, 10, 64)
		return time.Duration(value) * time.Millisecond, err == nil
	}
	return 0, false
}

// searchBackendState is the state pg_stat_activity shows for backend pid of the test's own
// database, with whether it waits on a lock (lockwaittest.Waiting); gone where no such backend is
// left. The read runs on a connection of the server's own pool, which can be pid's once the
// server has let it go: that backend then runs the read itself, and shows reading.
func searchBackendState(t *testing.T, database *store.Store, pid uint32) (state string, waiting bool) {
	t.Helper()
	err := database.Pool.QueryRow(context.Background(), `
		select case when $1 = pg_backend_pid() then 'reading'
		            else coalesce((select coalesce(state, '') from pg_stat_activity where datname = current_database() and pid = $1), 'gone') end,
		       exists (select from pg_stat_activity where datname = current_database() and pid = $1 and pid <> pg_backend_pid() and `+lockwaittest.Waiting+`)`,
		int64(pid)).Scan(&state, &waiting)
	if err != nil {
		t.Fatalf("read backend %d in pg_stat_activity: %v", pid, err)
	}
	return state, waiting
}

// hedgeQuery is the word a hedge world's searches send: the issue's title holds it, so the keyword
// statement finds the issue, and its query embedding is the issue's nearest, so the meaning
// statement finds the issue too.
const hedgeQuery = "navigation"

// hedgeWorld is a server whose searches of the present hedge after hedgeAfter
// (Deps.SearchHedgeAfter, DISPATCH_SEARCH_HEDGE_AFTER; zero is none, the deployment that has not
// set it), on a pool its trace records, with one issue that hedgeQuery finds by keywords and by
// meaning.
type hedgeWorld struct {
	handler  http.Handler
	database *store.Store
	served   *server
	trace    *statementTrace
	issue    string
}

func newHedgeWorld(t *testing.T, hedgeAfter time.Duration) *hedgeWorld {
	t.Helper()
	const title, spec = "Celestial navigation device maintenance", "Routine upkeep notes."
	embedder := &fakeEmbedder{vectors: map[string][]float32{
		issueEmbeddingText(title, spec): angledVector(0.9, 2),
		hedgeQuery:                      queryVector(),
	}}
	trace := &statementTrace{}
	handler, database, _, served := newRegisteredTestServer(t, testServerOptions{embedder: embedder, tracer: trace, searchHedgeAfter: hedgeAfter})
	issue := createInteractionIssue(t, handler, "HEDGE", title, spec)
	processAllPending(t, database, embedder)
	return &hedgeWorld{handler: handler, database: database, served: served, trace: trace, issue: issue.Key}
}

// hedgeStatements are the two texts a hedge world's search runs: the meaning statement over every
// project and the keyword statement, each of the set that names no kind.
func hedgeStatements() (meaning, keyword string) {
	statements := searchKinds(0).statements()
	return statements.meaningEvery, statements.keyword
}

// search serves the world's search of hedgeQuery on ctx, on a goroutine of its own, and answers
// the channel its answer comes on.
func (w *hedgeWorld) search(ctx context.Context) <-chan *httptest.ResponseRecorder {
	answered := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		recorder := httptest.NewRecorder()
		w.handler.ServeHTTP(recorder, aliceSearch(ctx, "/api/v1/search", "q="+hedgeQuery))
		answered <- recorder
	}()
	return answered
}

// requireSearchAnswered fails the test unless answer is a 200 holding issue, marked degraded (""
// for a full answer).
func requireSearchAnswered(t *testing.T, answer *httptest.ResponseRecorder, degraded, issue string) {
	t.Helper()
	if answer.Code != http.StatusOK {
		t.Fatalf("the search answered %d %s, want 200", answer.Code, answer.Body.String())
	}
	result := decodeBody[model.SearchResponse](t, answer)
	found := slices.ContainsFunc(result.Results, func(hit model.SearchResult) bool { return hit.ID == issue })
	if result.Degraded != degraded || !found {
		t.Fatalf("the search answered degraded=%q results=%+v, want degraded %q and the issue %s", result.Degraded, result.Results, degraded, issue)
	}
}

// searchFallbackOn is the search_fallback the one request line logged holds past its first before
// lines names, empty where it names none.
func searchFallbackOn(t *testing.T, logged *logBuffer, before int) string {
	t.Helper()
	lines := accessLines(t, logged)[before:]
	if len(lines) != 1 {
		t.Fatalf("the search wrote %d request lines, want one:\n%s", len(lines), strings.Join(lines, "\n"))
	}
	if shape, _ := horizontest.Field(lines[0], "search_shape"); shape != searchShapeMeaningEvery {
		t.Errorf("the request line names search_shape=%q, want %q, the meaning statement's: %s", shape, searchShapeMeaningEvery, lines[0])
	}
	fallback, _ := horizontest.Field(lines[0], "search_fallback")
	return fallback
}

// A hedged search of the present whose meaning statement runs past the hedge and past its bound
// answers its keyword hits, marked meaning_timeout, within its bound: the hedge started the keyword
// statement while the meaning statement still ran, in a transaction whose statement_timeout ends
// it by the meaning statement's bound, and the search answers once Postgres has ended the meaning
// statement, which the trace of the search's statements shows ended at its bound. The request
// line names the meaning statement's shape and search_fallback=keyword.
//
// The meaning statement is held (holdMeaningStatements), so its bound ends it; the keyword
// statement is not, and answers once the hedge sends it, milliseconds into the 1.9 s between the
// hedge and the bound. Without the hedge the keyword statement starts only after the meaning
// statement ended (TestASearchWithNoHedgeFallsBackAfterTheBound), which the order of the
// statements read here fails.
func TestAHedgedSearchWhoseMeaningStatementRunsOutAnswersItsKeywordHitsWithinItsBound(t *testing.T) {
	// Not parallel: it writes the package variable searchStatementBound (endSearchStatementsAt),
	// and it swaps the default logger (captureLog, logtest.SetDefault).
	const hedge, bound = 100 * time.Millisecond, 2 * time.Second
	w := newHedgeWorld(t, hedge)
	meaning, keyword := hedgeStatements()
	logged := captureLog(t)
	endSearchStatementsAt(t, bound)
	release := holdMeaningStatements(t, w.database)
	mark, before := len(w.trace.recorded()), len(accessLines(t, logged))
	answer := searchBeforeTheBinaryDeadline(t, w.handler, aliceSearch(t.Context(), "/api/v1/search", "q="+hedgeQuery))
	events := w.trace.recorded()[mark:]
	meaningStarted, meaningEnded := statementTraceAt(events, meaning, false), statementTraceAt(events, meaning, true)
	if meaningStarted < 0 || meaningEnded < 0 || !searchStatementEnded(events[meaningEnded].err) {
		release()
		t.Fatalf("the search's meaning statement did not run until its bound ended it: %+v", events)
	}
	release()
	keywordStarted, keywordEnded := statementTraceAt(events, keyword, false), statementTraceAt(events, keyword, true)
	if keywordStarted < 0 || keywordStarted > meaningEnded {
		t.Fatalf("the keyword statement started at %d of the search's statements and the meaning statement ended at %d, "+
			"want the keyword statement started while the meaning statement still ran: %+v", keywordStarted, meaningEnded, events)
	}
	if timeout, set := searchTimeoutBefore(events, keywordStarted); !set || timeout > bound-hedge {
		t.Errorf("the keyword statement ran under statement_timeout %s (set %t), want at most %s, what the %s bound leaves after the %s hedge",
			timeout, set, bound-hedge, bound, hedge)
	}
	if keywordEnded < 0 || events[keywordEnded].err != nil {
		t.Fatalf("the keyword statement ended at %d of the search's statements, want it answered: %+v", keywordEnded, events)
	}
	requireSearchAnswered(t, answer, contracts.SearchDegradedMeaningTimeout, w.issue)
	if fallback := searchFallbackOn(t, logged, before); fallback != searchFallbackKeyword {
		t.Errorf("the request line names search_fallback=%q, want %q", fallback, searchFallbackKeyword)
	}
}

// A hedged search of the present whose meaning statement answers after the hedge has started the
// keyword statement, and before its bound, answers the full meaning answer, unmarked, and cancels
// the keyword statement: the backend that ran it, read in pg_stat_activity, no longer runs it. The
// request line names search_fallback=keyword-cancelled.
//
// The meaning statement's answer is held from the search (statementTrace.holdRollbackAfter) once
// Postgres has run it and rolled its transaction back, so the search waits for it as for a slow
// statement while Postgres holds nothing of it. The keyword statement is held at its start
// (statementTrace.holdStart) until messages, which it reads, is held (holdKeywordStatements), and
// then waits on that lock, which is how the test sees in Postgres that the hedge started it. The
// meaning answer is then let go. The bound is an hour, so no bound ends either statement however
// long a loaded machine takes over these steps.
//
// The control row is the same search on a server that leaves the losing keyword read running
// (server.keepLosingKeywordRead): there the backend still waits on the lock once the search has
// answered, so a row that reads it stopped reads the cancel and not the test's own release.
func TestAHedgedSearchWhoseMeaningAnswersAfterTheHedgeAnswersInFullAndCancelsItsKeywordRead(t *testing.T) {
	// Not parallel: it writes the package variable searchStatementBound (endSearchStatementsAt),
	// and it swaps the default logger (captureLog, logtest.SetDefault).
	for _, row := range []struct {
		name string
		keep bool
	}{
		{"the keyword read is cancelled", false},
		{"the control: the keyword read is left running", true},
	} {
		t.Run(row.name, func(t *testing.T) {
			w := newHedgeWorld(t, 100*time.Millisecond)
			w.served.keepLosingKeywordRead = row.keep
			meaning, keyword := hedgeStatements()
			healthy := searchBeforeTheBinaryDeadline(t, w.handler, aliceSearch(t.Context(), "/api/v1/search", "q="+hedgeQuery))
			requireSearchAnswered(t, healthy, "", w.issue)
			endSearchStatementsAt(t, time.Hour)
			logged := captureLog(t)

			answerHeld := w.trace.holdRollbackAfter(t, meaning)
			startHeld := w.trace.holdStart(t, keyword)
			mark, before := len(w.trace.recorded()), len(accessLines(t, logged))
			answered := w.search(t.Context())
			testwait.Receive(t, "the meaning statement's transaction to end, its answer held from the search", answerHeld.reached())
			testwait.Receive(t, "the hedge to start the keyword statement", startHeld.reached())
			releaseKeyword := holdKeywordStatements(t, w.database)
			startHeld.release()
			pid, early := keywordStatementWaitsOrSearchAnswers(t, w.database, w.trace, mark, keyword, answered)
			if early != nil {
				t.Fatalf("the search answered %d %s before its meaning answer was let go", early.Code, early.Body.String())
			}
			answerHeld.release()
			answer := testwait.Receive(t, "the search to answer", answered)
			requireSearchAnswered(t, answer, "", w.issue)
			if fallback := searchFallbackOn(t, logged, before); fallback != searchFallbackKeywordCancelled {
				t.Errorf("the request line names search_fallback=%q, want %q", fallback, searchFallbackKeywordCancelled)
			}
			if row.keep {
				if state, waiting := searchBackendState(t, w.database, pid); state != "active" || !waiting {
					t.Errorf("the keyword statement's backend %d is %s (waiting on a lock: %t) once the search answered, with nothing to "+
						"cancel it, want it still waiting: a row that reads it stopped would read the test's release, not a cancel", pid, state, waiting)
				}
			} else {
				testwait.Until(t, "the cancelled keyword statement's backend to stop running it", func() (string, bool) {
					state, waiting := searchBackendState(t, w.database, pid)
					return fmt.Sprintf("backend %d is %s, waiting on a lock: %t", pid, state, waiting), state != "active"
				})
			}
			releaseKeyword()
		})
	}
}

// keywordStatementHeldPastTheFallback is how long
// TestAHedgedSearchGivesItsKeywordStatementTheSecondsTheFallbackAfterTheBoundCutsOff holds the
// keyword statement once Postgres shows it waiting: 2 s, past the 1 s the fallback after the
// bound gives it (searchTimeoutFallbackBudget) and inside the 3 s the hedge leaves it there. It
// stands for a broad word's keyword statement, which took 3.7 s on production.
const keywordStatementHeldPastTheFallback = 2 * time.Second

// A hedged search gives its keyword statement the time its bound has left after the hedge, which
// outlasts a keyword statement that takes seconds; the fallback after the bound gives it 1 s.
// Both rows run the same search with its meaning statement held past its bound
// (holdMeaningStatements) and its keyword statement held, once Postgres shows it waiting on
// messages (holdKeywordStatements), keywordStatementHeldPastTheFallback longer or until the search
// answers. The bound is the hedge plus 3 s. The hedged search answers the keyword hits marked
// meaning_timeout; the control, a server with no hedge (Deps.SearchHedgeAfter unset), cuts its 1 s
// fallback off and answers 503 SEARCH_TIMEOUT naming the meaning statement's bound.
func TestAHedgedSearchGivesItsKeywordStatementTheSecondsTheFallbackAfterTheBoundCutsOff(t *testing.T) {
	// Not parallel: it writes the package variable searchStatementBound (endSearchStatementsAt).
	const hedge = 100 * time.Millisecond
	bound := hedge + 3*time.Second
	if keywordStatementHeldPastTheFallback <= searchTimeoutFallbackBudget || keywordStatementHeldPastTheFallback >= bound-hedge {
		t.Fatalf("the keyword statement is held %s, want longer than the %s the fallback after the bound gives it and shorter than the %s the hedge leaves",
			keywordStatementHeldPastTheFallback, searchTimeoutFallbackBudget, bound-hedge)
	}
	_, keyword := hedgeStatements()
	for _, row := range []struct {
		name       string
		hedgeAfter time.Duration
		marked     bool
	}{
		{"the hedge", hedge, true},
		{"the control: no hedge, the fallback after the bound gives it 1 s", 0, false},
	} {
		t.Run(row.name, func(t *testing.T) {
			w := newHedgeWorld(t, row.hedgeAfter)
			endSearchStatementsAt(t, bound)
			releaseMeaning := holdMeaningStatements(t, w.database)
			releaseKeyword := holdKeywordStatements(t, w.database)
			mark := len(w.trace.recorded())
			answered := w.search(context.Background())
			_, answer := keywordStatementWaitsOrSearchAnswers(t, w.database, w.trace, mark, keyword, answered)
			answer = holdWaitingKeywordStatement(t, answer, answered, keywordStatementHeldPastTheFallback, releaseKeyword, "the search to answer")
			releaseMeaning()
			if !row.marked {
				requireSearchTimedOut(t, answer, bound, w.issue)
				return
			}
			requireSearchAnswered(t, answer, contracts.SearchDegradedMeaningTimeout, w.issue)
		})
	}
}

// A search on a server that sets no hedge (Deps.SearchHedgeAfter zero, DISPATCH_SEARCH_HEDGE_AFTER
// unset, as every deployment that has not set it) runs its meaning statement alone under its whole
// bound, and then, where the bound ended it, the fallback after the bound.
//
// A meaning statement its bound ends is followed by one keyword statement, which starts only once
// the meaning statement has ended, under the 1 s of the fallback after the bound
// (searchTimeoutFallbackBudget), and whose hits are answered marked meaning_timeout, the request
// line naming search_fallback=keyword.
//
// A meaning answer that is slow runs no second statement: the search's meaning answer is held
// (statementTrace.holdRollbackAfter), and the same search on a hedged server, started after it with
// its answer held the same way, is waited on until its hedge starts its keyword statement
// (statementTrace.holdStart). The search with no hedge has then waited for its meaning answer longer
// than the hedged one had when its hedge started, and has started no keyword statement; let go, it
// answers in full, having run the meaning statement alone.
func TestASearchWithNoHedgeFallsBackAfterTheBound(t *testing.T) {
	// Not parallel: it writes the package variable searchStatementBound (endSearchStatementsAt),
	// and it swaps the default logger (captureLog, logtest.SetDefault).
	meaning, keyword := hedgeStatements()
	t.Run("a meaning statement its bound ends", func(t *testing.T) {
		w := newHedgeWorld(t, 0)
		logged := captureLog(t)
		endSearchStatementsAt(t, 100*time.Millisecond)
		release := holdMeaningStatements(t, w.database)
		mark, before := len(w.trace.recorded()), len(accessLines(t, logged))
		answer := searchBeforeTheBinaryDeadline(t, w.handler, aliceSearch(t.Context(), "/api/v1/search", "q="+hedgeQuery))
		release()
		requireSearchAnswered(t, answer, contracts.SearchDegradedMeaningTimeout, w.issue)
		events := w.trace.recorded()[mark:]
		meaningEnded, keywordStarted := statementTraceAt(events, meaning, true), statementTraceAt(events, keyword, false)
		if meaningEnded < 0 || keywordStarted < meaningEnded {
			t.Fatalf("the meaning statement ended at %d of the search's statements and the keyword statement started at %d, "+
				"want the keyword statement started only after the meaning statement ended: %+v", meaningEnded, keywordStarted, events)
		}
		if timeout, set := searchTimeoutBefore(events, keywordStarted); !set || timeout > searchTimeoutFallbackBudget {
			t.Errorf("the keyword statement ran under statement_timeout %s (set %t), want at most the %s of the fallback after the bound",
				timeout, set, searchTimeoutFallbackBudget)
		}
		if fallback := searchFallbackOn(t, logged, before); fallback != searchFallbackKeyword {
			t.Errorf("the request line names search_fallback=%q, want %q", fallback, searchFallbackKeyword)
		}
	})
	t.Run("a slow meaning answer", func(t *testing.T) {
		still, hedged := newHedgeWorld(t, 0), newHedgeWorld(t, 100*time.Millisecond)
		endSearchStatementsAt(t, time.Hour)
		stillAnswer := still.trace.holdRollbackAfter(t, meaning)
		mark := len(still.trace.recorded())
		stillAnswered := still.search(t.Context())
		testwait.Receive(t, "the meaning answer of the search with no hedge to be held", stillAnswer.reached())
		hedgedAnswer := hedged.trace.holdRollbackAfter(t, meaning)
		hedgedStart := hedged.trace.holdStart(t, keyword)
		hedgedAnswered := hedged.search(t.Context())
		testwait.Receive(t, "the hedged search's hedge to start its keyword statement", hedgedStart.reached())
		if started := statementTraceAt(still.trace.recorded()[mark:], keyword, false); started >= 0 {
			t.Errorf("the search with no hedge started its keyword statement while its meaning answer was held")
		}
		hedgedAnswer.release()
		hedgedStart.release()
		requireSearchAnswered(t, testwait.Receive(t, "the hedged search to answer", hedgedAnswered), "", hedged.issue)
		stillAnswer.release()
		requireSearchAnswered(t, testwait.Receive(t, "the search with no hedge to answer", stillAnswered), "", still.issue)
		requireMeaningStatementAlone(t, still.trace.recorded()[mark:], "the search with no hedge")
	})
}

// requireMeaningStatementAlone fails the test unless events, statements a hedge world's search
// recorded, start its meaning statement once and its keyword statement never; who names the
// search in the failure.
func requireMeaningStatementAlone(t *testing.T, events []statementTraceEvent, who string) {
	t.Helper()
	meaning, keyword := hedgeStatements()
	ran := map[string]int{}
	for _, event := range events {
		if !event.ended && (event.sql == meaning || event.sql == keyword) {
			ran[event.sql]++
		}
	}
	if want := map[string]int{meaning: 1}; !maps.Equal(ran, want) {
		t.Errorf("%s ran its meaning statement %d times and its keyword statement %d times, want the meaning statement once alone",
			who, ran[meaning], ran[keyword])
	}
}

// A hedged search whose meaning statement answers before the hedge runs no second statement: on a
// server whose hedge starts a second before the bound, a search answers in full having run its
// meaning statement once and no keyword statement.
func TestAHedgedSearchWhoseMeaningStatementAnswersFirstRunsNoSecondStatement(t *testing.T) {
	t.Parallel()
	w := newHedgeWorld(t, SearchStatementBound-time.Second)
	mark := len(w.trace.recorded())
	answer := searchBeforeTheBinaryDeadline(t, w.handler, aliceSearch(t.Context(), "/api/v1/search", "q="+hedgeQuery))
	requireSearchAnswered(t, answer, "", w.issue)
	requireMeaningStatementAlone(t, w.trace.recorded()[mark:], "the search")
}

// A search at a cut keeps its split of the bound (searchBoundsAtACut) on a server that sets the
// hedge, however soon the hedge would start: its meaning statement runs under its share and, once
// that share has ended it, its keyword statement at the cut runs after it, under the keyword share,
// and answers its hits marked meaning_timeout. The hedge is 1 ms and the meaning share 100 ms, so a
// search at a cut that hedged would start its keyword statement while its meaning statement still
// ran, which the order of the statements read here fails.
func TestASearchAtACutKeepsItsSplitOnAServerThatHedges(t *testing.T) {
	// Not parallel: it writes the package variables searchStatementBound and
	// searchKeywordBudgetAtACut (splitSearchStatementsAtACut).
	trace := &statementTrace{}
	w := newSearchAtCutWorldWith(t, testServerOptions{tracer: trace, searchHedgeAfter: time.Millisecond},
		"CUTHEDGE", "Tend the herb garden", "The gardener's notes.")
	comment := w.comment(t, "The marigold bed needs water.")
	cut := w.cut(t)
	w.fill(t, cut)
	// A search of one word with no kind and no filter ranks first (ranksFirstAtACut).
	versions := store.TextVersions{Cut: cut.Time()}
	keywordAtTheCut, err := asof.Bind(searchAsOfQuery(versions, true, searchKinds(0)), cut)
	if err != nil {
		t.Fatalf("bind the keyword statement to the cut: %v", err)
	}
	meaningAtTheCut, err := asof.Bind(searchAsOfMeaningQuery(versions, true, searchKinds(0)), cut)
	if err != nil {
		t.Fatalf("bind the meaning statement to the cut: %v", err)
	}
	const meaningShare = 100 * time.Millisecond
	splitSearchStatementsAtACut(t, meaningShare, searchKeywordBudgetAtACut)
	release := holdMeaningStatements(t, w.database)
	mark := len(trace.recorded())
	query := url.Values{"q": {"marigold"}, asOfParameter: {cut.String()}}.Encode()
	answered := searchBeforeTheBinaryDeadline(t, w.handler, aliceSearch(t.Context(), "/api/v1/search/results", query))
	release()
	if answered.Code != http.StatusOK || answered.Header().Get(contracts.DispatchAsOfHeader) != cut.String() {
		t.Fatalf("the search at the cut answered %d %s=%q %s, want 200 at the cut %s", answered.Code,
			contracts.DispatchAsOfHeader, answered.Header().Get(contracts.DispatchAsOfHeader), answered.Body.String(), cut)
	}
	at := searchAnswer{SearchResponse: decodeBody[model.SearchResponse](t, answered)}
	if at.Degraded != contracts.SearchDegradedMeaningTimeout || at.hit("comment", comment) == nil {
		t.Fatalf("the search at the cut answered %+v (degraded %q), want the comment %s marked %q",
			at.Results, at.Degraded, comment, contracts.SearchDegradedMeaningTimeout)
	}
	events := trace.recorded()[mark:]
	meaningEnded, keywordStarted := statementTraceAt(events, meaningAtTheCut, true), statementTraceAt(events, keywordAtTheCut, false)
	if meaningEnded < 0 || keywordStarted < meaningEnded {
		t.Fatalf("the meaning statement at the cut ended at %d of the search's statements and the keyword statement at the cut "+
			"started at %d, want the keyword statement started only after the meaning statement ended", meaningEnded, keywordStarted)
	}
	if timeout, set := searchTimeoutBefore(events, keywordStarted); !set || timeout <= meaningShare || timeout > searchKeywordBudgetAtACut {
		t.Errorf("the keyword statement at the cut ran under statement_timeout %s (set %t), want the keyword share, at most %s",
			timeout, set, searchKeywordBudgetAtACut)
	}
}
