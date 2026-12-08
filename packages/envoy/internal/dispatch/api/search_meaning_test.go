package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/docs"
	"github.com/sjawhar/envoy/internal/dispatch/embed"
	"github.com/sjawhar/envoy/internal/dispatch/embed/embedtest"
	"github.com/sjawhar/envoy/internal/dispatch/embedqueue"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/dispatch/text"
	"github.com/sjawhar/envoy/internal/logtest"
	"github.com/sjawhar/envoy/internal/testwait"
)

// fakeEmbedder is a deterministic, text-keyed stand-in for Cohere (LEGION-549's tests use a fake
// embedder, never the real API): Embed looks every text up in vectors and answers its mapped
// vector, or defaultVector() (cosine 0 with every query this file embeds, well below
// searchMeaningFloor) for a text it does not recognize, so a test controls exactly which pairs of
// texts cosine-match without depending on any real model. err, when set, is returned instead, for
// the keyword-only fallback tests.
type fakeEmbedder struct {
	vectors map[string][]float32
	err     error
	// errFor, when set, returns err only for a call of the matching InputType and succeeds for
	// every other type - models the queue's own background document traffic (the coverage pass
	// and embedqueue's scan draining a backlog) throttling while unrelated, low-volume query
	// traffic still gets through
	// (TestSearchStaysNonDegradedWhileEmbedqueueIsThrottled). vectors/err/errFor are set up
	// before a test's concurrent goroutines start and never mutated after, so they need no lock;
	// callsMu guards calls, the one field tests mutate concurrently.
	errFor map[embed.InputType]error
	// holdDocuments, once set, holds every InputDocument call before it answers: the call is
	// counted in holding, says so on documentsHeld (without waiting for a reader), and waits until
	// releaseDocuments is closed or its context ends, then answers as it would have. It models
	// background work held in its call to the model service. A test makes the two channels before
	// any call can reach them, and sets holdDocuments after.
	holdDocuments    atomic.Bool
	documentsHeld    chan struct{}
	releaseDocuments chan struct{}
	holding          atomic.Int32

	callsMu sync.Mutex
	calls   int
}

func (f *fakeEmbedder) Embed(ctx context.Context, texts []string, inputType embed.InputType) ([][]float32, error) {
	f.callsMu.Lock()
	f.calls++
	f.callsMu.Unlock()
	if inputType == embed.InputDocument && f.holdDocuments.Load() {
		f.holding.Add(1)
		select {
		case f.documentsHeld <- struct{}{}:
		default:
		}
		select {
		case <-f.releaseDocuments:
		case <-ctx.Done():
		}
		f.holding.Add(-1)
	}
	err := f.err
	if e, ok := f.errFor[inputType]; ok {
		err = e
	}
	if err != nil {
		return nil, err
	}
	out := make([][]float32, len(texts))
	for i, text := range texts {
		if v, ok := f.vectors[text]; ok {
			out[i] = v
		} else {
			out[i] = defaultVector()
		}
	}
	return out, nil
}

// Identity and Limits are Bedrock's: the identity embedqueue records today for the vectors these
// tests embed.
func (f *fakeEmbedder) Identity() string     { return embed.BedrockModel }
func (f *fakeEmbedder) Limits() embed.Limits { return new(embed.BedrockClient).Limits() }

// angledVector returns a unit vector in the plane spanned by dimension 0 and axis, whose cosine
// similarity with queryVector() (dimension 0's own unit vector) is exactly similarity - computed
// from the angle, not approximated from noisy components, so a test's expected fused score (which
// depends on exact rank position, and now also on searchMeaningFloor) is exact rather than a
// vector-math guess. axis must differ across every vector a test embeds in the same query's
// results, or two "unrelated" vectors would accidentally correlate with each other (never with
// the query itself, which only ever compares against dimension 0).
func angledVector(similarity float64, axis int) []float32 {
	v := make([]float32, embed.Dimension)
	v[0] = float32(similarity)
	v[axis] = float32(math.Sqrt(1 - similarity*similarity))
	return v
}

// queryVector is every test query's own embedding: the pure dimension-0 unit vector, so
// angledVector(similarity, axis)'s cosine similarity with it is similarity by construction.
func queryVector() []float32 { return angledVector(1, 1) }

// defaultVector stands in for unrelated content this file never explicitly maps: cosine 0 with
// queryVector(), comfortably below searchMeaningFloor.
func defaultVector() []float32 { return angledVector(0, 1) }

// issueEmbeddingText is the text an issue created with a one-paragraph spec embeds (0140's
// issue_embedding_text): its title, a blank line and its spec as the primary document stores it,
// serialized markdown ending in a newline. A test keys an issue's vector by this, not by the title
// alone.
func issueEmbeddingText(title, spec string) string { return title + "\n\n" + spec + "\n" }

func processAllPending(t *testing.T, database *store.Store, embedder embed.Embedder) {
	t.Helper()
	deps := embedqueue.Deps{Store: database, Embedder: embedder}
	for {
		succeeded, failed, blocked, _, err := embedqueue.ProcessBatch(context.Background(), deps)
		if err != nil {
			t.Fatalf("process pending embeddings: %v", err)
		}
		if succeeded+failed == 0 || blocked {
			return
		}
	}
}

// windowTexts is the text each window of the owner whose key is ownerKey holds, of kind kind, by
// the window's id suffix: the first block it covers, or "<block id>/p<n>" for one piece of a
// block too long to hold in one window. A test reads what the writers of windows built
// (itemblocks.Windows: the owner's context, then its blocks' text) rather than spelling it out,
// and maps the text it finds to the vector the fake embedder should answer for it.
//
// It windows every item the block-index tick's window arm is owed first (windowOwedItems): a
// write records an item's blocks and leaves their windows to that tick (INFRA-988), so a test
// reading an item's windows straight after the write stands where the tick has not yet run.
func windowTexts(t *testing.T, database *store.Store, kind, ownerKey string) map[string]string {
	t.Helper()
	windowOwedItems(t, database)
	rows, err := database.Pool.Query(context.Background(),
		`select id, text_snapshot from embeddings where kind = $1 and split_part(id, '#', 1) = $2`, kind, ownerKey)
	if err != nil {
		t.Fatalf("read the windows of %s %s: %v", kind, ownerKey, err)
	}
	defer rows.Close()
	texts := map[string]string{}
	for rows.Next() {
		var id, text string
		if err := rows.Scan(&id, &text); err != nil {
			t.Fatalf("scan a window of %s %s: %v", kind, ownerKey, err)
		}
		texts[strings.TrimPrefix(id, ownerKey+"#")] = text
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read the windows of %s %s: %v", kind, ownerKey, err)
	}
	if len(texts) == 0 {
		t.Fatalf("%s %s holds no window; its blocks are not indexed", kind, ownerKey)
	}
	return texts
}

// windowOwedItems writes the windows of every comment, message and ask the block-index tick's
// window arm is owed, as that arm writes them (docs.windowItem, refs.WriteItemWindows), each
// in a transaction of its own. A write of an item records its blocks alone and leaves the
// windows that stand for them to the tick (INFRA-988); a test that reads those windows is
// standing after a tick, and this is that tick's window arm over the items.
func windowOwedItems(t *testing.T, database *store.Store) {
	t.Helper()
	ctx := context.Background()
	for _, kind := range []refs.ItemKind{refs.ItemComment, refs.ItemMessage, refs.ItemAsk} {
		owed, err := refs.ItemsOwedWindows(ctx, database.Pool, kind, "", 500)
		if err != nil {
			t.Fatalf("list the %ss owed their windows: %v", kind, err)
		}
		for _, id := range owed {
			tx, err := database.Pool.Begin(ctx)
			if err != nil {
				t.Fatalf("begin the window arm's transaction: %v", err)
			}
			written, err := refs.WriteItemWindows(ctx, tx, kind, id)
			if err != nil {
				_ = tx.Rollback(ctx)
				t.Fatalf("window %s %s: %v", kind, id, err)
			}
			if err := tx.Commit(ctx); err != nil {
				t.Fatalf("commit the window arm's transaction: %v", err)
			}
			if !written {
				t.Fatalf("the window arm wrote no window for %s %s", kind, id)
			}
		}
	}
}

// windowOwedOwners runs the block-index tick until its window arm is owed nothing, which is
// what gives every owner the windows no write writes any more (INFRA-988): an item's and a
// document's alike, the latter needing the document service the arm reads the stored version
// through (docs.windowDocument). A test whose subject is what meaning search finds after a
// write stands one tick after that write, and this is the tick.
func windowOwedOwners(t *testing.T, deps Deps) {
	t.Helper()
	service, ok := deps.Docs.(*docs.Service)
	if !ok {
		t.Fatal("the test server holds no document service to run the block-index tick with")
	}
	for range 10 {
		tick, err := service.ReconcileBlockIndex(context.Background(), docs.BlockIndexCursors{}, nil)
		if err != nil {
			t.Fatalf("one pass of the block-index reconciliation: %v", err)
		}
		if tick.Windows == 0 {
			return
		}
	}
	t.Fatal("ten passes of the block-index reconciliation still had owners to window")
}

// embedWindowsAs maps every window of owner ownerKey to vector, so the fake embedder answers it
// for each of them once the queue drains.
func embedWindowsAs(t *testing.T, database *store.Store, embedder *fakeEmbedder, kind, ownerKey string, vector []float32) {
	t.Helper()
	for _, text := range windowTexts(t, database, kind, ownerKey) {
		embedder.vectors[text] = vector
	}
}

// TestSearchFindsAMeaningOnlyMatch is LEGION-549's acceptance criterion: a query sharing no word
// with the right issue, that means the same thing, finds it - here via a fake embedder's
// deterministic cosine match, since keyword search (websearch_to_tsquery) cannot match a query
// term absent from the corpus at all.
func TestSearchFindsAMeaningOnlyMatch(t *testing.T) {
	t.Parallel()
	const title, spec = "Celestial navigation device maintenance", "Routine upkeep notes."
	embedder := &fakeEmbedder{vectors: map[string][]float32{
		issueEmbeddingText(title, spec): angledVector(0.9, 2),
		"wibbleflorp":                   queryVector(),
	}}
	handler, database, _ := newTestServer(t, testServerOptions{embedder: embedder})
	issue := createInteractionIssue(t, handler, "MEAN", title, spec)
	processAllPending(t, database, embedder)

	// Sanity: the keyword leg alone finds nothing for this query in this test's own corpus, so
	// any hit below can only have come from the meaning leg.
	requireNoKeywordHit(t, handler, "q=wibbleflorp")

	response := searchResponse(t, handler, "q=wibbleflorp")
	if response.Degraded != "" {
		t.Fatalf("Degraded = %q, want empty: the embedder is configured and did not fail", response.Degraded)
	}
	// Exactly one result: the issue, at 0.9 cosine similarity. Its own auto-created spec
	// document's body ("Routine upkeep notes.") is never mapped, so it defaults to cosine 0 with
	// the query - below searchMeaningFloor, and does not appear at all.
	if len(response.Results) != 1 || response.Results[0].ID != issue.Key {
		t.Fatalf("Results = %+v, want exactly one result: the issue %q", response.Results, issue.Key)
	}
}

// TestSearchAskStateRidesAMeaningMatch proves an ask hit the meaning query serves
// (searchQueryMeaning, the response not degraded) carries where the ask stands, as a keyword hit
// does, and names the part of the ask it matched. The query shares no word with the ask; the
// window of the ask's parts - its question as the context, then the question, the two options
// and the answer - cosine-matches it, and no part of it shares a term with the query, so the
// block the hit names is the first the window covers, the question.
func TestSearchAskStateRidesAMeaningMatch(t *testing.T) {
	t.Parallel()
	embedder := &fakeEmbedder{vectors: map[string][]float32{"wibbleflorp": queryVector()}}
	handler, database, _ := newTestServer(t, testServerOptions{embedder: embedder})
	issue := createInteractionIssue(t, handler, "MEAN", "Bearing upkeep", "Routine upkeep notes.")
	askID := createSearchAsk(t, handler, issue.Key, "Which lubricant for the bearings?", "Clock oil", "Grease")
	given := answerSearchAsk(t, handler, askID, map[string]any{"text": "Clock oil, sparingly."})
	embedWindowsAs(t, database, embedder, "ask_part", "ask/"+askID, angledVector(0.9, 2))
	processAllPending(t, database, embedder)

	response := searchRequest(t, handler, "q=wibbleflorp")
	if degraded := decodeBody[model.SearchResponse](t, response).Degraded; degraded != "" {
		t.Fatalf("Degraded = %q, want empty: the embedder is configured and did not fail", degraded)
	}
	hit := rawSearchHit(t, rawSearchResults(t, response), "ask", askID)
	ask := rawHitAsk(t, hit)
	if state := rawString(t, ask["state"]); state != "answered" {
		t.Fatalf("state = %q, want answered", state)
	}
	answer := rawAnswer(t, ask)
	if answer.User != "alice" || !answer.At.Equal(given.At) || answer.Text == nil || *answer.Text != "Clock oil, sparingly." {
		t.Fatalf("answer = %#v, want alice's answer %#v", answer, given)
	}
	if block := rawString(t, hit["block_id"]); block != askPartID(t, database, askID, 0) {
		t.Fatalf("block_id = %q, want the ask's question part %q", block, askPartID(t, database, askID, 0))
	}
}

// askPartID is the id of the ask's part at position (AskParts' order: the question, then each
// option, then the answer).
func askPartID(t *testing.T, database *store.Store, askID string, position int) string {
	t.Helper()
	var id string
	if err := database.Pool.QueryRow(context.Background(),
		`select block_id from ask_blocks where ask_id = $1::uuid and position = $2`, askID, position).Scan(&id); err != nil {
		t.Fatalf("read part %d of ask %s: %v", position, askID, err)
	}
	return id
}

// TestSearchStaysNonDegradedWhileEmbedqueueIsThrottled proves a live query embedding priority over
// background work: cmd/dispatch paces every call embedqueue makes (embedqueue.Deps.Paced keeps an
// embed.RateLimitedEmbedder as the queue's pace) and never wraps the client api.Deps holds, so a
// live search request's own query embedding is never paced or blocked by that limiter, however
// deep into backoff it currently is. This drives that exact scenario with one shared fake embedder
// whose errFor discriminates by InputType, matching how the two callers actually differ in
// production (embedqueue always calls with InputDocument, search's embedQuery always calls with
// InputQuery): a background goroutine keeps embedqueue's own ProcessBatch throttled and backing
// off for the whole test, simulating a backlog saturating the model service's quota for bulk
// document traffic, while concurrent live search requests keep succeeding non-degraded, because
// their InputQuery calls go straight to the unwrapped fake embedder and are never subject to
// that backoff at all. That a live search never waits behind the background work is shown by the
// searches answering while the drain is held in its call to the model service, with everything
// it holds there: its claim on the pending rows, its share of the token budget and its limiter's
// slot. A search that waited behind that work would not answer until the drain was let go, which
// happens only once every search has answered.
func TestSearchStaysNonDegradedWhileEmbedqueueIsThrottled(t *testing.T) {
	t.Parallel()
	const title, spec = "Celestial navigation device maintenance", "Routine upkeep notes."
	embedder := &fakeEmbedder{vectors: map[string][]float32{
		issueEmbeddingText(title, spec): angledVector(0.9, 2),
		"wibbleflorp":                   queryVector(),
	}}
	handler, database, _ := newTestServer(t, testServerOptions{embedder: embedder})
	createInteractionIssue(t, handler, "PRIO", title, spec)
	// Embeds while nothing is throttled yet: this is the content a later query below must still
	// find - already embedded, before the saturating bulk traffic simulated next ever starts.
	processAllPending(t, database, embedder)

	// Simulate the queue's background drain (the coverage pass and embedqueue's scan working
	// through a backlog) now saturating the account: every further InputDocument call
	// throttles, forever; InputQuery (a live query's own embedding) keeps succeeding. A second
	// issue, created only now, gives embedqueue perpetual pending work to retry and back off on
	// for the rest of the test - exactly a saturating background drain in progress.
	throttleErr := embedtest.FakeThrottleError{Code: "ThrottlingException"}
	embedder.errFor = map[embed.InputType]error{embed.InputDocument: throttleErr}
	embedder.documentsHeld = make(chan struct{}, 1)
	embedder.releaseDocuments = make(chan struct{})
	createInteractionIssue(t, handler, "SAT", "Other bulk content that never finishes embedding", "Body.")

	bgCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	backgroundDeps := embedqueue.Deps{Store: database, Embedder: embedder}.Paced()
	floor := backgroundDeps.PaceIntervalForTest()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for bgCtx.Err() == nil {
			if _, _, _, _, err := embedqueue.ProcessBatch(bgCtx, backgroundDeps); err != nil {
				return
			}
		}
	}()
	// The drain runs until the searches below are done, then stops.
	defer func() { cancel(); <-done }()

	// The background drain is backing off once a call of it came back throttled, which lengthens
	// its pacing interval past the floor it starts at (RateLimitedEmbedder).
	testwait.Until(t, "the background drain to back off from a throttled call (its pacing interval)", func() (time.Duration, bool) {
		select {
		case <-done:
			t.Fatal("the background drain stopped before any call of it was throttled")
		default:
		}
		interval := backgroundDeps.PaceIntervalForTest()
		return interval, interval > floor
	})

	// The drain's next call of the model service is held there until every search has answered.
	release := sync.OnceFunc(func() { close(embedder.releaseDocuments) })
	defer release()
	embedder.holdDocuments.Store(true)
	testwait.Until(t, "the background drain's next call of the model service to be held (the calls held)", func() (int32, bool) {
		select {
		case <-embedder.documentsHeld:
			return embedder.holding.Load(), true
		case <-done:
			t.Fatal("the background drain stopped before its next call of the model service was held")
		default:
		}
		return embedder.holding.Load(), false
	})

	for i := range 5 {
		answered := make(chan *httptest.ResponseRecorder, 1)
		go func() { answered <- searchRequestOn(t, handler, "/api/v1/search", "q=wibbleflorp") }()
		raw := testwait.Receive(t, fmt.Sprintf("live search request %d to answer while the background drain is held in its call of the model service", i), answered)
		if embedder.holding.Load() == 0 {
			t.Fatalf("search request %d answered once the background drain's call was no longer held, which shows nothing", i)
		}
		if raw.Code != http.StatusOK {
			t.Fatalf("search request %d: status=%d body=%s", i, raw.Code, raw.Body.String())
		}
		response := decodeBody[model.SearchResponse](t, raw)
		if response.Degraded != "" {
			t.Errorf("search request %d: Degraded = %q, want empty - a live query must stay non-degraded while only background document traffic is throttled", i, response.Degraded)
		}
		if len(response.Results) != 1 {
			t.Errorf("search request %d: Results = %+v, want the one meaning match (proves the query embedding actually ran, not just that nothing errored)", i, response.Results)
		}
	}
}

// TestSearchMeaningFloorExcludesWeakMatches is the regression the floor exists for: a result
// Cohere ranks closest to the query, in a kind otherwise empty of better candidates, is not the
// same thing as a relevant result. Below searchMeaningFloor the content never reaches legs at
// all; at or above it, it does.
func TestSearchMeaningFloorExcludesWeakMatches(t *testing.T) {
	t.Parallel()
	const belowFloor = 0.1 // < searchMeaningFloor (0.25)
	const atFloor = 0.25
	const weakTitle, lineTitle, spec = "Unrelated quarterly budget notes", "Right at the line", "Body text."
	embedder := &fakeEmbedder{vectors: map[string][]float32{
		issueEmbeddingText(weakTitle, spec): angledVector(belowFloor, 2),
		issueEmbeddingText(lineTitle, spec): angledVector(atFloor, 3),
		"wibbleflorp":                       queryVector(),
	}}
	handler, database, _ := newTestServer(t, testServerOptions{embedder: embedder})
	weak := createInteractionIssue(t, handler, "WEAK", weakTitle, spec)
	line := createInteractionIssue(t, handler, "LINE", lineTitle, spec)
	processAllPending(t, database, embedder)

	response := searchResponse(t, handler, "q=wibbleflorp")
	ids := make(map[string]bool, len(response.Results))
	for _, result := range response.Results {
		ids[result.ID] = true
	}
	if ids[weak.Key] {
		t.Errorf("a %.2f-similarity match appeared in results; want it excluded below searchMeaningFloor (0.25)", belowFloor)
	}
	if !ids[line.Key] {
		t.Errorf("a %.2f-similarity match (at the floor) did not appear; want >= searchMeaningFloor included", atFloor)
	}
}

// TestSearchAnswersKeywordOnlyWhenTheEmbedderFails is the acceptance criterion "with the embedder
// down, search answers with keyword results and says it did": a request whose query embedding
// fails still returns the ordinary keyword hit, with Degraded naming why. The issue create's
// related-item check tries the embedder too, so only calls made after it answered are the
// search's.
func TestSearchAnswersKeywordOnlyWhenTheEmbedderFails(t *testing.T) {
	t.Parallel()
	embedder := &fakeEmbedder{err: errors.New("bedrock: simulated outage")}
	handler, _, _ := newTestServer(t, testServerOptions{embedder: embedder})
	issue := createInteractionIssue(t, handler, "DEGR", "Astrolabe calibration guide", "Keyword body text.")
	embedder.callsMu.Lock()
	before := embedder.calls
	embedder.callsMu.Unlock()

	response := searchResponse(t, handler, "q=astrolabe")
	if response.Degraded != contracts.SearchDegradedEmbedderUnavailable {
		t.Fatalf("Degraded = %q, want %q", response.Degraded, contracts.SearchDegradedEmbedderUnavailable)
	}
	if len(response.Results) != 1 || response.Results[0].ID != issue.Key {
		t.Fatalf("Results = %+v, want the one keyword match for %q", response.Results, issue.Key)
	}
	embedder.callsMu.Lock()
	defer embedder.callsMu.Unlock()
	if embedder.calls == before {
		t.Error("the search never called the embedder; the fallback path should still try the query's embedding")
	}
}

// TestSearchAnswersKeywordOnlyWithNoEmbedderConfigured covers the other half of "a Dispatch
// without model-service credentials": Deps.Embedder is nil, exactly the production boot state
// when the default Bedrock client's AWS config load fails (cmd/dispatch's newEmbedder), and
// search still answers, keyword-only, saying so.
func TestSearchAnswersKeywordOnlyWithNoEmbedderConfigured(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	issue := createInteractionIssue(t, handler, "NOEM", "Astrolabe calibration guide", "Keyword body text.")

	response := searchResponse(t, handler, "q=astrolabe")
	if response.Degraded != contracts.SearchDegradedEmbedderUnavailable {
		t.Fatalf("Degraded = %q, want %q", response.Degraded, contracts.SearchDegradedEmbedderUnavailable)
	}
	if len(response.Results) != 1 || response.Results[0].ID != issue.Key {
		t.Fatalf("Results = %+v, want the one keyword match for %q", response.Results, issue.Key)
	}
}

// TestSearchSkipsTheEmbedderForAStopWordOnlyQuery proves runSearch's numnode check runs before
// the one model-service call it ever makes: a query whose websearch_to_tsquery is empty (pure
// stopwords) answers with no results without ever paying for a query embedding, configured
// embedder and all. The issue create's related-item check embeds its own text, so only calls
// made after it answered are the search's.
func TestSearchSkipsTheEmbedderForAStopWordOnlyQuery(t *testing.T) {
	t.Parallel()
	embedder := &fakeEmbedder{}
	handler, _, _ := newTestServer(t, testServerOptions{embedder: embedder})
	createInteractionIssue(t, handler, "SKIP", "Astrolabe calibration guide", "Keyword body text.")
	embedder.callsMu.Lock()
	before := embedder.calls
	embedder.callsMu.Unlock()

	response := searchResponse(t, handler, "q=the")
	if len(response.Results) != 0 {
		t.Fatalf("Results = %+v, want none for a stopword-only query", response.Results)
	}
	if response.Degraded != "" {
		t.Fatalf("Degraded = %q, want empty - a stopword-only query never reaches the embedder at all", response.Degraded)
	}
	embedder.callsMu.Lock()
	defer embedder.callsMu.Unlock()
	if searchCalls := embedder.calls - before; searchCalls != 0 {
		t.Errorf("embedder calls by the search = %d, want 0 - the numnode check must short-circuit before embedQuery", searchCalls)
	}
}

// TestSearchFusesAnItemFoundByBothListsAboveOneFoundOnlyByMeaning exercises the two-leg score
// search.go's "fused" CTE sums (grouped by (kind, id), the invariant Round 3's review of PR #1764
// flagged a second per-kind list must preserve): an issue the query both keyword-matches and
// whose embedding cosine-matches at 0.9 is on both lists, and scores its own weighted
// ts_rank_cd plus its own weighted cosine; an issue the query shares no word with (so it never
// enters the keyword list at all) and whose embedding cosine-matches at a weaker 0.4 (above
// searchMeaningFloor, so it still reaches legs) is on the meaning list alone and scores that leg
// alone. Summing the legs, rather than taking the better one, is what puts an item both legs
// found above the same item one leg found - asserted here against each of its own two terms.
func TestSearchFusesAnItemFoundByBothListsAboveOneFoundOnlyByMeaning(t *testing.T) {
	t.Parallel()
	const bothTitle, bothSpec = "Harbor lantern inspection report", "Body text one."
	const meaningOnlyTitle, meaningOnlySpec = "Unrelated maintenance budget request", "Body text two."
	embedder := &fakeEmbedder{vectors: map[string][]float32{
		issueEmbeddingText(bothTitle, bothSpec):               angledVector(0.9, 2), // keyword match and a strong cosine match: both lists
		issueEmbeddingText(meaningOnlyTitle, meaningOnlySpec): angledVector(0.4, 3), // no shared word with the query, a weaker cosine match: meaning list only
		"lantern inspection":                                  queryVector(),
	}}
	handler, database, _ := newTestServer(t, testServerOptions{embedder: embedder})
	both := createInteractionIssue(t, handler, "FUSE", bothTitle, bothSpec)
	meaningOnly := createInteractionIssue(t, handler, "FUSM", meaningOnlyTitle, meaningOnlySpec)
	processAllPending(t, database, embedder)

	response := searchResponse(t, handler, "q="+url.QueryEscape("lantern inspection"))
	if response.Degraded != "" {
		t.Fatalf("Degraded = %q, want empty", response.Degraded)
	}
	var scoreBoth, scoreMeaningOnly float64
	var sawBoth, sawMeaningOnly bool
	for _, result := range response.Results {
		switch result.ID {
		case both.Key:
			scoreBoth, sawBoth = result.Rank, true
		case meaningOnly.Key:
			scoreMeaningOnly, sawMeaningOnly = result.Rank, true
		}
	}
	if !sawBoth || !sawMeaningOnly {
		t.Fatalf("expected both issues in the results; got %+v", response.Results)
	}
	// The keyword term is the issue's own rank, read from the same vector the keyword leg ranks,
	// rather than a number guessed from the title's shape.
	keywordAlone := searchKeywordWeight * issueKeywordRank(t, database, "lantern inspection", both.Key) / (searchFusionK + 1)
	meaningAlone := searchMeaningWeight * 0.9 / (searchFusionK + 1)
	wantBoth := keywordAlone + meaningAlone
	wantMeaningOnly := searchMeaningWeight * 0.4 / (searchFusionK + 1)
	if math.Abs(scoreBoth-wantBoth) > 1e-6 {
		t.Errorf("score for the both-lists issue = %v, want %v (its own rank and its own cosine, weighted and summed)", scoreBoth, wantBoth)
	}
	if math.Abs(scoreMeaningOnly-wantMeaningOnly) > 1e-6 {
		t.Errorf("score for the meaning-only issue = %v, want %v (the meaning leg alone)", scoreMeaningOnly, wantMeaningOnly)
	}
	if scoreBoth <= keywordAlone || scoreBoth <= meaningAlone {
		t.Errorf("fused score for the both-lists issue = %v, want it above either leg alone (%v keyword, %v meaning)",
			scoreBoth, keywordAlone, meaningAlone)
	}
	if scoreBoth <= scoreMeaningOnly {
		t.Errorf("fused score for the both-lists issue = %v, want it greater than the meaning-only issue's %v", scoreBoth, scoreMeaningOnly)
	}
}

// issueKeywordRank is what search's keyword leg ranks issue key at for query: ts_rank_cd over the
// issue's own search vector with the length normalisation searchKeywordLegsSQL passes.
func issueKeywordRank(t *testing.T, database *store.Store, query, key string) float64 {
	t.Helper()
	var rank float32
	if err := database.Pool.QueryRow(context.Background(),
		"select ts_rank_cd(search, websearch_to_tsquery('english', $1), 32) from issues where key = $2",
		query, key).Scan(&rank); err != nil {
		t.Fatalf("read issue %s's keyword rank: %v", key, err)
	}
	return float64(rank)
}

// TestSearchNeverRanksAVectorOfAnotherIdentity is INFRA-393's "search never compares a query with
// a vector of another identity": an issue whose vector another model or place made scores closer
// to the query than the issue embedded by the query's own embedder, and still never appears as a
// meaning hit, while the right-identity issue does. Recording the same vector under the query
// embedder's identity then ranks it first, so its absence was the identity alone.
func TestSearchNeverRanksAVectorOfAnotherIdentity(t *testing.T) {
	t.Parallel()
	const rightTitle, foreignTitle, spec = "Celestial navigation device maintenance", "Sextant mirror alignment checklist", "Routine upkeep notes."
	embedder := &fakeEmbedder{vectors: map[string][]float32{
		issueEmbeddingText(rightTitle, spec):   angledVector(0.5, 2),
		issueEmbeddingText(foreignTitle, spec): angledVector(0.95, 3),
		"wibbleflorp":                          queryVector(),
	}}
	handler, database, _ := newTestServer(t, testServerOptions{embedder: embedder})
	right := createInteractionIssue(t, handler, "RGHT", rightTitle, spec)
	foreign := createInteractionIssue(t, handler, "FRGN", foreignTitle, spec)
	processAllPending(t, database, embedder)

	const otherIdentity = "azure:other.example/embed-v-4-0"
	setModel := func(identity string) {
		t.Helper()
		tag, err := database.Pool.Exec(context.Background(), "update embeddings set model = $1 where kind = 'issue' and id = $2", identity, foreign.Key)
		if err != nil || tag.RowsAffected() != 1 {
			t.Fatalf("record issue %s's vector under %q: %v (rows %d)", foreign.Key, identity, err, tag.RowsAffected())
		}
	}
	setModel(otherIdentity)

	response := searchResponse(t, handler, "q=wibbleflorp")
	if response.Degraded != "" {
		t.Fatalf("Degraded = %q, want empty", response.Degraded)
	}
	if len(response.Results) != 1 || response.Results[0].ID != right.Key {
		t.Fatalf("Results = %+v, want exactly the right-identity issue %q, never %q's %q vector", response.Results, right.Key, foreign.Key, otherIdentity)
	}

	setModel(embedder.Identity())
	response = searchResponse(t, handler, "q=wibbleflorp")
	if len(response.Results) != 2 || response.Results[0].ID != foreign.Key || response.Results[1].ID != right.Key {
		t.Fatalf("Results = %+v, want %q (0.95) then %q (0.5) once both vectors carry the query's identity", response.Results, foreign.Key, right.Key)
	}
}

// TestSearchOnAProcessWhoseEmbedderIsNotActiveAnswersItsTextMatches: a process whose embedder's
// identity is not the active one (embedqueue's active identity) embeds the query with its own
// identity, and every stored vector is the active identity's, so it answers its text matches only,
// with no error and not degraded, as a deployment that changed its embedder does until it has
// embedded again. A meaning-only match by another identity's vector, however close, is not a hit.
func TestSearchOnAProcessWhoseEmbedderIsNotActiveAnswersItsTextMatches(t *testing.T) {
	t.Parallel()
	embedder := &fakeEmbedder{vectors: map[string][]float32{
		"Astrolabe calibration guide": angledVector(0.3, 2),
		"Celestial instrument upkeep": angledVector(0.95, 3),
		"astrolabe":                   queryVector(),
	}}
	handler, database, _ := newTestServer(t, testServerOptions{embedder: embedder})
	keyword := createInteractionIssue(t, handler, "INAC", "Astrolabe calibration guide", "Routine upkeep notes.")
	createInteractionIssue(t, handler, "INAM", "Celestial instrument upkeep", "Routine upkeep notes.")
	processAllPending(t, database, embedder)
	if _, err := database.Pool.Exec(context.Background(), `update embeddings set model = 'azure:active.example/embed-v-4-0' where embedding is not null`); err != nil {
		t.Fatalf("record every vector under the active identity: %v", err)
	}

	response := searchResponse(t, handler, "q=astrolabe")
	if response.Degraded != "" {
		t.Fatalf("Degraded = %q, want empty: the query embedded", response.Degraded)
	}
	if len(response.Results) != 1 || response.Results[0].ID != keyword.Key {
		t.Fatalf("Results = %+v, want only the text match %q", response.Results, keyword.Key)
	}
}

// recordingEmbedder is fakeEmbedder, also keeping every text it was asked to embed.
type recordingEmbedder struct {
	*fakeEmbedder
	mu    sync.Mutex
	texts []string
}

func (r *recordingEmbedder) Embed(ctx context.Context, texts []string, inputType embed.InputType) ([][]float32, error) {
	r.mu.Lock()
	r.texts = append(r.texts, texts...)
	r.mu.Unlock()
	return r.fakeEmbedder.Embed(ctx, texts, inputType)
}

// maxBlock is a body of one block of exactly contracts.DispatchBlockUnits characters: word
// repeated, then filler up to the bound, ending in a letter so no trimming can shorten it.
func maxBlock(word string) string {
	body := strings.Repeat(word+" ", contracts.DispatchBlockUnits/(len(word)+1))
	return body + strings.Repeat("x", contracts.DispatchBlockUnits-len(body))
}

// TestACommentAndMessageOfOneLongestBlockReachTheEmbedderWhole: a comment and a message of one
// block at DISPATCH_BLOCK_UNITS, written through the API, reach the embedder whole once the
// queue drains. A block longer than one window's budget is embedded as the pieces that cover it
// (itemblocks.Windows), so "whole" is now across those pieces rather than in one text: every
// stretch of the block stands in a piece the embedder was given, and no tail of a block the
// server accepted goes unsearched. Before windows the block reached the embedder as one text,
// which held because the block bound and the embedder's input bound (embed.MaxInputRunes)
// agree; a block past either bound had no vector for its tail at all, which is what windows fix.
func TestACommentAndMessageOfOneLongestBlockReachTheEmbedderWhole(t *testing.T) {
	t.Parallel()
	embedder := &recordingEmbedder{fakeEmbedder: &fakeEmbedder{}}
	handler, database, deps := newTestServer(t, testServerOptions{embedder: embedder})
	issue := createInteractionIssue(t, handler, "LONG", "Longest bodies", "Body text.")
	commentBody, messageBody := maxBlock("astrolabe"), maxBlock("sextant")
	comment := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues/"+issue.Key+"/comments", map[string]any{"body": commentBody}, "alice")
	if comment.Code != http.StatusCreated {
		t.Fatalf("create comment: status=%d body=%s", comment.Code, comment.Body.String())
	}
	message := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues/"+issue.Key+"/messages", map[string]any{"body": messageBody}, "alice")
	if message.Code != http.StatusCreated {
		t.Fatalf("create message: status=%d body=%s", message.Code, message.Body.String())
	}
	// The writes record the blocks; the tick's window arm writes the windows the embedder is
	// given (INFRA-988).
	windowOwedOwners(t, deps)
	processAllPending(t, database, embedder)

	embedder.mu.Lock()
	embedded := make([]string, len(embedder.texts))
	copy(embedded, embedder.texts)
	embedder.mu.Unlock()
	bodies := map[string]string{
		"comment/" + decodeBody[model.Comment](t, comment).ID: commentBody,
		"message/" + decodeBody[model.Message](t, message).ID: messageBody,
	}
	for owner, body := range bodies {
		if len(body) != contracts.DispatchBlockUnits {
			t.Fatalf("%s body is %d characters, want %d", owner, len(body), contracts.DispatchBlockUnits)
		}
		requireEveryStretchEmbedded(t, owner, body, embedded)
	}
	var notCurrent int
	if err := database.Pool.QueryRow(context.Background(),
		"select count(*) from embeddings where kind in ('comment_block', 'message_block') and (embedding is null or embedded_hash is distinct from content_hash)").Scan(&notCurrent); err != nil {
		t.Fatalf("count unembedded rows: %v", err)
	}
	if notCurrent != 0 {
		t.Errorf("%d comment or message windows are not embedded at their text after the queue drained", notCurrent)
	}
}

// requireEveryStretchEmbedded fails unless every stretch of body stands whole in one of the
// texts the embedder was given: body is cut into the lengths one window holds (embed's own
// windowTextChars, read here as the longest stretch the pieces are built from), and each cut
// must be a substring of some embedded text. A piece that dropped a stretch, or cut one in two
// with no piece holding it whole, fails.
func requireEveryStretchEmbedded(t *testing.T, owner, body string, embedded []string) {
	t.Helper()
	const stretch = 1200 // embed.windowTextChars, the most block text one window holds
	runes := []rune(body)
	for start := 0; start < len(runes); start += stretch {
		want := string(runes[start:min(start+stretch, len(runes))])
		if !slices.ContainsFunc(embedded, func(text string) bool { return strings.Contains(text, want) }) {
			t.Errorf("the %d characters of %s from %d reached no window the embedder was given", len(want), owner, start)
			return
		}
	}
}

// TestSearchAndWritesRideOutAnAzureOutage drives the real embed.AzureClient against a stand-in
// Azure endpoint. While it answers 500, search answers its keyword hits and says it is
// degraded, a comment is still written, and the queue keeps the comment's row pending rather
// than dead-lettering it (the canary call fails too, so the failure is never the row's own).
// Once the endpoint answers 200 and the queue runs again, the comment is embedded under the
// Azure identity, the coverage report says so, and search ranks it by meaning, not degraded.
func TestSearchAndWritesRideOutAnAzureOutage(t *testing.T) {
	t.Parallel()
	const commentBody = "Recalibrate the theodolite before the survey."
	var healthy atomic.Bool
	azure := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !healthy.Load() {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"error":{"code":"InternalServerError"}}`))
			return
		}
		var request struct {
			Input []string `json:"input"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		type item struct {
			Index     int       `json:"index"`
			Embedding []float32 `json:"embedding"`
		}
		data := make([]item, len(request.Input))
		for i, text := range request.Input {
			// The comment's own text reaches this endpoint inside the window of its blocks: the
			// issue's title, which gives the block its context, and then the block.
			vector := defaultVector()
			switch {
			case strings.Contains(text, commentBody):
				vector = angledVector(0.9, 2)
			case text == "wibbleflorp":
				vector = queryVector()
			}
			data[i] = item{Index: i, Embedding: vector}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"data": data})
	}))
	t.Cleanup(azure.Close)
	client, err := embed.NewAzure(embed.AzureConfig{
		Endpoint: azure.URL + "/models", Deployment: "embed-v-4-0", TokensPerMinute: 300_000,
		APIKey: "test-key", HTTPClient: azure.Client(),
	})
	if err != nil {
		t.Fatalf("build the Azure client: %v", err)
	}
	handler, database, deps := newTestServer(t, testServerOptions{embedder: client})
	issue := createInteractionIssue(t, handler, "AZUR", "Astrolabe calibration guide", "Keyword body text.")

	degraded := searchResponse(t, handler, "q=astrolabe")
	if degraded.Degraded != contracts.SearchDegradedEmbedderUnavailable {
		t.Fatalf("Degraded = %q while Azure answers 500, want %q", degraded.Degraded, contracts.SearchDegradedEmbedderUnavailable)
	}
	if len(degraded.Results) != 1 || degraded.Results[0].ID != issue.Key {
		t.Fatalf("Results = %+v while Azure answers 500, want the one keyword match %q", degraded.Results, issue.Key)
	}
	comment := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues/"+issue.Key+"/comments", map[string]any{"body": commentBody}, "alice")
	if comment.Code != http.StatusCreated {
		t.Fatalf("create comment while Azure answers 500: status=%d body=%s", comment.Code, comment.Body.String())
	}
	commentID := decodeBody[model.Comment](t, comment).ID

	ctx := context.Background()
	// The comment's windows are the tick's to write, and it writes them while Azure is down:
	// a window is a row, not a vector (INFRA-988).
	windowOwedOwners(t, deps)
	fillCoverageCounts(t, database)
	processAllPending(t, database, client)
	var embeddedDuringOutage, dead bool
	commentWindow := "select %s from embeddings where kind = 'comment_block' and split_part(id, '#', 1) = 'comment/' || $1"
	if err := database.Pool.QueryRow(ctx, fmt.Sprintf(commentWindow, "embedding is not null, dead"), commentID).Scan(&embeddedDuringOutage, &dead); err != nil {
		t.Fatalf("read the window of the comment's blocks: %v", err)
	}
	if embeddedDuringOutage || dead {
		t.Fatalf("comment row embedded=%v dead=%v while Azure answers 500, want pending: not embedded, not dead", embeddedDuringOutage, dead)
	}

	// The outage put every row into retry backoff; bring their next attempt to now rather than
	// wait it out, as the queue's own scan would once the backoff passed.
	if _, err := database.Pool.Exec(ctx, "update embeddings set next_attempt_at = now() where embedded_hash is distinct from content_hash"); err != nil {
		t.Fatalf("end the retry backoff: %v", err)
	}
	healthy.Store(true)
	processAllPending(t, database, client)

	var identity string
	var current bool
	if err := database.Pool.QueryRow(ctx, fmt.Sprintf(commentWindow, "coalesce(model, ''), embedding is not null and embedded_hash = content_hash"), commentID).Scan(&identity, &current); err != nil {
		t.Fatalf("read the window of the comment's blocks: %v", err)
	}
	if !current || identity != client.Identity() {
		t.Fatalf("the comment's window current=%v model=%q once Azure answers 200, want current under %q", current, identity, client.Identity())
	}
	report := searchCoverageResponse(t, handler)
	requireCoverageIdentity(t, report, client.Identity(), "azure", "embed-v-4-0")
	if report.Kinds.CommentBlock.Current != 1 || report.Kinds.CommentBlock.Lacking != 0 {
		t.Errorf("comment_block coverage = %+v, want the comment's one window current", report.Kinds.CommentBlock)
	}

	recovered := searchResponse(t, handler, "q=wibbleflorp")
	if recovered.Degraded != "" {
		t.Fatalf("Degraded = %q once Azure answers 200, want empty", recovered.Degraded)
	}
	if len(recovered.Results) != 1 || recovered.Results[0].ID != commentID {
		t.Fatalf("Results = %+v once Azure answers 200, want the comment %q as a meaning hit", recovered.Results, commentID)
	}
}

// searchHit is the one result of kind and id, failing the test when the page lacks it.
func searchHit(t *testing.T, response model.SearchResponse, kind, id string) model.SearchResult {
	t.Helper()
	for _, result := range response.Results {
		if result.Kind == kind && result.ID == id {
			return result
		}
	}
	t.Fatalf("results = %+v, want a %s hit %q", response.Results, kind, id)
	return model.SearchResult{}
}

// requireNoKeywordHit fails unless the keyword leg alone (?keywords_only=true) finds nothing for
// the query in the corpus handler serves, so a hit the test then asserts on that same handler can
// only have come from the meaning leg.
func requireNoKeywordHit(t *testing.T, handler http.Handler, query string) {
	t.Helper()
	if keywordOnly := searchResponse(t, handler, query+"&keywords_only=true"); len(keywordOnly.Results) != 0 {
		t.Fatalf("the keyword leg alone found %d results for %s, want none: %+v",
			len(keywordOnly.Results), query, keywordOnly.Results)
	}
}

// TestMeaningSearchFindsACommentByItsBestBlock: a comment of three paragraphs is embedded as one
// window over all three, and a hit on that window names the block whose own text ranks highest
// for the query, not the comment's first block.
func TestMeaningSearchFindsACommentByItsBestBlock(t *testing.T) {
	t.Parallel()
	const query = "theodolite recalibration"
	embedder := &fakeEmbedder{vectors: map[string][]float32{query: queryVector()}}
	handler, database, _ := newTestServer(t, testServerOptions{embedder: embedder})
	issue := createInteractionIssue(t, handler, "BEST", "Survey gear", "Body text.")
	comment := createThreadComment(t, handler, issue.Key, map[string]any{
		"body": "Alpha notes on the mounting bracket.\n\nBeta notes on the tripod legs.\n\nThe theodolite needs recalibration before the survey.",
	}, "alice")
	windows := windowTexts(t, database, "comment_block", "comment/"+comment.ID)
	if len(windows) != 1 || windows["b1"] == "" {
		t.Fatalf("the comment's windows = %v, want one window named for its first block", windows)
	}
	embedWindowsAs(t, database, embedder, "comment_block", "comment/"+comment.ID, angledVector(0.9, 2))
	processAllPending(t, database, embedder)

	response := searchResponse(t, handler, "q="+url.QueryEscape(query))
	if response.Degraded != "" {
		t.Fatalf("Degraded = %q, want empty", response.Degraded)
	}
	hit := searchHit(t, response, "comment", comment.ID)
	if hit.BlockID == nil || *hit.BlockID != "b3" {
		t.Fatalf("block_id = %v, want b3, the block holding the query's words", hit.BlockID)
	}
}

// TestALongBlocksTailIsFoundByMeaning is what windows are for: one document block longer than
// embed.MaxInputRunes, whose only distinctive passage is at its end. The whole-text row this
// replaced carried the document's first MaxInputRunes runes, so that passage had no vector and
// no query reached it; the block is now embedded as the pieces that cover it, and the piece
// holding its tail is the only one this query matches. The query shares no term with the
// document, so no keyword leg can find it, and the hit names the long block and opens the
// document at it.
func TestALongBlocksTailIsFoundByMeaning(t *testing.T) {
	t.Parallel()
	const tail = "Vernier scales are read against the limb."
	embedder := &fakeEmbedder{vectors: map[string][]float32{"wibbleflorp": queryVector()}}
	handler, database, deps := newTestServer(t, testServerOptions{embedder: embedder})
	issue := createInteractionIssue(t, handler, "TAIL", "Long block", "Body text.")
	filler := strings.Repeat("Routine survey notes repeated at length. ", 1+(embed.MaxInputRunes+2000)/40)
	body := filler + tail + "\n"
	uploaded := multipartRequest(t, handler, "/api/v1/issues/"+issue.Key+"/artifacts", map[string]string{"name": "long.md"},
		"body.md", "text/markdown", []byte(body), "alice")
	if uploaded.Code != http.StatusCreated {
		t.Fatalf("upload the long document: status=%d body=%.200s", uploaded.Code, uploaded.Body.String())
	}
	artifact := decodeBody[struct {
		Artifact model.Artifact `json:"artifact"`
	}](t, uploaded).Artifact
	if len(body) <= embed.MaxInputRunes {
		t.Fatalf("the document is %d characters, want more than embed.MaxInputRunes (%d)", len(body), embed.MaxInputRunes)
	}

	// The upload records the document's blocks and leaves their windows to the tick.
	windowOwedOwners(t, deps)

	// The piece holding the tail is the only window mapped to a match: it is a later piece of
	// one block, so the passage it holds is past where a whole-text row ever reached.
	windows := windowTexts(t, database, "document_block", artifact.ID)
	piece := ""
	for suffix, held := range windows {
		if strings.Contains(held, tail) {
			piece = suffix
			embedder.vectors[held] = angledVector(0.9, 2)
		}
	}
	if piece == "" || strings.HasSuffix(piece, "/p1") || !strings.Contains(piece, "/p") {
		t.Fatalf("the window holding the tail is %q of %d windows, want a piece of the long block past its first", piece, len(windows))
	}
	block := strings.Split(piece, "/p")[0]
	processAllPending(t, database, embedder)

	requireNoKeywordHit(t, handler, "q=wibbleflorp")
	response := searchResponse(t, handler, "q=wibbleflorp")
	if response.Degraded != "" {
		t.Fatalf("Degraded = %q, want empty", response.Degraded)
	}
	hit := searchHit(t, response, "document", artifact.ID)
	if hit.BlockID == nil || *hit.BlockID != block {
		t.Fatalf("block_id = %v, want the long block %q", hit.BlockID, block)
	}
	if want := "#b-" + text.EncodeBlockID(block); !strings.HasSuffix(hit.Href, want) {
		t.Fatalf("href = %q, want it to end at the block that matched (%s)", hit.Href, want)
	}
}

// TestAnOptionIsTheHitThroughTheWindowHoldingItsQuestion: an ask's parts stand in one window,
// named for the question that gives them their context, and a search for the one line of an
// option finds the ask through that window and names the option's own part - not the question,
// which the window is named for and whose text is its context.
func TestAnOptionIsTheHitThroughTheWindowHoldingItsQuestion(t *testing.T) {
	t.Parallel()
	const query = "graphite powder"
	embedder := &fakeEmbedder{vectors: map[string][]float32{query: queryVector()}}
	handler, database, _ := newTestServer(t, testServerOptions{embedder: embedder})
	issue := createInteractionIssue(t, handler, "OPTS", "Lubricant choice", "Body text.")
	askID := createSearchAsk(t, handler, issue.Key, "Which lubricant for the bearings?", "Clock oil", "Graphite powder")
	question, option := askPartID(t, database, askID, 0), askPartID(t, database, askID, 2)
	windows := windowTexts(t, database, "ask_part", "ask/"+askID)
	if len(windows) != 1 || windows[question] == "" {
		t.Fatalf("the ask's windows = %v, want one window named for its question part %q", windows, question)
	}
	embedWindowsAs(t, database, embedder, "ask_part", "ask/"+askID, angledVector(0.9, 2))
	processAllPending(t, database, embedder)

	response := searchResponse(t, handler, "q="+url.QueryEscape(query))
	if response.Degraded != "" {
		t.Fatalf("Degraded = %q, want empty", response.Degraded)
	}
	hit := searchHit(t, response, "ask", askID)
	if hit.BlockID == nil || *hit.BlockID != option {
		t.Fatalf("block_id = %v, want the option's part %q rather than the question's %q", hit.BlockID, option, question)
	}
}

// uploadSearchDocument uploads one markdown document to the issue and answers its artifact.
func uploadSearchDocument(t *testing.T, handler http.Handler, issueKey, name, body string) model.Artifact {
	t.Helper()
	uploaded := multipartRequest(t, handler, "/api/v1/issues/"+issueKey+"/artifacts", map[string]string{"name": name},
		"body.md", "text/markdown", []byte(body), "alice")
	if uploaded.Code != http.StatusCreated {
		t.Fatalf("upload %s: status=%d body=%.200s", name, uploaded.Code, uploaded.Body.String())
	}
	return decodeBody[struct {
		Artifact model.Artifact `json:"artifact"`
	}](t, uploaded).Artifact
}

// TestMeaningSearchFindsOtherItemsPastOneLongDocumentsWindows is why a window arm takes
// searchWindowCandidates candidates rather than the contracts.SearchKindDepth items it keeps.
// One document of more than that many windows, every one of them matching the query more
// closely than anything else, fills the document arm on its own; the arm's `distinct on (id)`
// then yields that one document, and every other document the query matches by meaning is
// lost. A comment, whose arm is its own, stands beside them as the rest of the page.
//
// This test drops embeddings_hamming_document_block and embeddings_hamming_comment_block, the
// graphs of the document and comment arms, in its own database so those arms read an exact order:
// only their candidate depth decides which items survive. With HNSW, an approximate walk can miss
// the short document or comment among the long document's nearer windows even at the correct
// candidate depth. The index walk's reach is searchMeaningScan's concern, not this test's subject.
func TestMeaningSearchFindsOtherItemsPastOneLongDocumentsWindows(t *testing.T) {
	t.Parallel()
	embedder := &fakeEmbedder{vectors: map[string][]float32{"wibbleflorp": queryVector()}}
	handler, database, deps := newTestServer(t, testServerOptions{embedder: embedder})
	issue := createInteractionIssue(t, handler, "CROWD", "Crowded windows", "Body text.")
	// One block per window: a block of exactly the most block text a window holds
	// (embed's windowTextChars) leaves no room for the one after it.
	const windowChars = 1200
	paragraphs := make([]string, contracts.SearchKindDepth+1)
	for index := range paragraphs {
		line := fmt.Sprintf("Passage %04d of the long document. ", index)
		paragraphs[index] = strings.Repeat(line, 1+windowChars/len(line))[:windowChars]
	}
	long := uploadSearchDocument(t, handler, issue.Key, "long.md", strings.Join(paragraphs, "\n\n")+"\n")
	short := uploadSearchDocument(t, handler, issue.Key, "short.md", "A short note on the same subject.\n")
	comment := createThreadComment(t, handler, issue.Key, map[string]any{"body": "One remark on the same subject."}, "alice")

	// The uploads and the comment record their blocks; their windows are the tick's.
	windowOwedOwners(t, deps)
	windows := windowTexts(t, database, "document_block", long.ID)
	if len(windows) <= contracts.SearchKindDepth {
		t.Fatalf("the long document holds %d windows, want more than the %d items an arm keeps", len(windows), contracts.SearchKindDepth)
	}
	// The long document's windows are the nearest rows of the document arm, so at a candidate
	// depth of SearchKindDepth they are all of it. Each window has a vector of its own, a hair
	// apart from the next and every one nearer the query than the short document's, so the exact
	// order below has one total order. The lowest of them, 0.9 - 0.0001 x the window count, stays
	// far above the short document's 0.5.
	for index, id := range slices.Sorted(maps.Keys(windows)) {
		embedder.vectors[windows[id]] = angledVector(0.9-float64(index)*0.0001, 10+index)
	}
	embedWindowsAs(t, database, embedder, "document_block", short.ID, angledVector(0.5, 3))
	embedWindowsAs(t, database, embedder, "comment_block", "comment/"+comment.ID, angledVector(0.5, 4))
	// newTestServer gives this test its own database clone; no other test loses the indexes. They go
	// before the vectors are written, so none of them is inserted into a graph this test never reads.
	if _, err := database.Pool.Exec(context.Background(), `drop index embeddings_hamming_document_block; drop index embeddings_hamming_comment_block`); err != nil {
		t.Fatalf("drop the document and comment arms' graphs, so those arms read an exact order: %v", err)
	}
	processAllPending(t, database, embedder)

	requireNoKeywordHit(t, handler, "q=wibbleflorp")
	response := searchResponse(t, handler, "q=wibbleflorp")
	if response.Degraded != "" {
		t.Fatalf("Degraded = %q, want empty", response.Degraded)
	}
	searchHit(t, response, "document", long.ID)
	searchHit(t, response, "document", short.ID)
	searchHit(t, response, "comment", comment.ID)
}

// TestProjectScopedSearchFindsItsCommentPastOtherProjectsNearerComments is the trade
// searchMeaningCommentArm makes, held to its bound. The arm takes its nearest comment windows
// before the project filter runs, so comments of every project stand in the candidate set a
// project-scoped search then filters: the project's own comment is returned while fewer than
// searchWindowCandidates comments of other projects are nearer to the query than it is. More
// such comments than the contracts.SearchKindDepth items the arm keeps stand ahead of it here,
// which is what the arm's ten-times-deeper candidate set buys - at a candidate depth of
// SearchKindDepth they would be the whole arm and the project's own comment would be lost.
func TestProjectScopedSearchFindsItsCommentPastOtherProjectsNearerComments(t *testing.T) {
	t.Parallel()
	nearer := contracts.SearchKindDepth + 1
	embedder := &fakeEmbedder{vectors: map[string][]float32{"wibbleflorp": queryVector()}}
	handler, database, _ := newTestServer(t, testServerOptions{embedder: embedder})
	loud := createInteractionIssue(t, handler, "LOUD", "Another project's issue", "Body text.")
	mine := createInteractionIssue(t, handler, "MINE", "This project's issue", "Body text.")

	// Every other project's comment is nearer to the query than this project's own, and each
	// stands at a distance of its own so the arm's ordering over them is total.
	loudComments := make(map[string]bool, nearer)
	for index := range nearer {
		comment := createThreadComment(t, handler, loud.Key,
			map[string]any{"body": fmt.Sprintf("Nearer remark %d of the other project.", index)}, "alice")
		loudComments[comment.ID] = true
		embedWindowsAs(t, database, embedder, "comment_block", "comment/"+comment.ID, angledVector(0.95-0.001*float64(index), 1))
	}
	own := createThreadComment(t, handler, mine.Key, map[string]any{"body": "The remark this project wants back."}, "alice")
	embedWindowsAs(t, database, embedder, "comment_block", "comment/"+own.ID, angledVector(0.5, 2))
	processAllPending(t, database, embedder)

	requireNoKeywordHit(t, handler, "q=wibbleflorp&project=MINE")
	response := searchResponse(t, handler, "q=wibbleflorp&project=MINE")
	if response.Degraded != "" {
		t.Fatalf("Degraded = %q, want empty", response.Degraded)
	}
	searchHit(t, response, "comment", own.ID)
	for _, result := range response.Results {
		if result.Kind == "comment" && loudComments[result.ID] {
			t.Fatalf("results = %+v, want no comment of the other project; %q is one of its %d", response.Results, result.ID, nearer)
		}
	}
}

// crowdCommentWindows writes as many comment windows of project as rows says, every one of
// them at vector, straight into embeddings: the crowd a project-scoped search has to be
// answered past.
// They are settled rows of the configured identity (embedded_hash = content_hash, so the queue
// has nothing to do with them) under ids of the shape a real window carries,
// "comment/<uuid>#b1", and they belong to no comment: what a candidate CTE reads of a window is
// the row itself - its kind, its vector, its model and now its project - so a crowd of rows
// consumes the arm's candidate limit exactly as a crowd of windows of real comments would, at
// one statement instead of a thousand writes.
func crowdCommentWindows(t *testing.T, database *store.Store, embedder embed.Embedder, project string, rows int, vector []float32) {
	t.Helper()
	if _, err := database.Pool.Exec(context.Background(), `
		insert into embeddings (kind, id, text_snapshot, content_hash, embedded_hash, model, embedding, embedded_at, covers, project_key)
		select 'comment_block', 'comment/' || gen_random_uuid()::text || '#b1', 'a window of another project',
		       md5(n::text), md5(n::text), $1, $2::vector, now(), array['b1'], $3
		from generate_series(1, $4) n
	`, embedder.Identity(), embed.Literal(vector), project, rows); err != nil {
		t.Fatalf("write %d comment windows of %s: %v", rows, project, err)
	}
}

// TestProjectScopedSearchFindsItsCommentsPastMoreNearerWindowsThanTheArmTakes is INFRA-988's
// defect, held as a test. The comment arm takes searchWindowCandidates windows through the
// index; while its project filter stood above that limit, the windows of every project filled
// the candidate set and the filter then kept whichever of them happened to belong to the
// project that asked - on the load-test deployment, 2 of the 800 windows a small project held,
// because another project's 703,365 were nearer. The filter is now a predicate on the window
// row itself (searchQueryMeaningScoped, migration 20261109120000), so the limit is spent on
// that project alone.
//
// The crowd here is one window more than the arm takes, every one of them nearer to the query
// than anything the project owns, which is the shape above at the smallest size that has it.
// The control is the same query with no project: unscoped, the arm's whole candidate set is
// the crowd, and the project's own comments are returned by nothing - which is what every
// scoped search met before this change, and what makes the scoped assertion below a test of
// the predicate's place rather than of the fixture.
//
// The fill's row is recorded done, because this is the world the column's own predicate is
// read in: every row here was written by this release's writers and carries its project
// already, and a deployment reaches that state at the boot after the pass finishes
// (meaningStatementFor). Until it does, a scoped search reads the owner each arm joins and
// this arm is the one measured above - which is what
// TestAProjectScopedSearchAnswersWhileTheFillIsStillLabelling stands on.
func TestProjectScopedSearchFindsItsCommentsPastMoreNearerWindowsThanTheArmTakes(t *testing.T) {
	t.Parallel()
	embedder := &fakeEmbedder{vectors: map[string][]float32{"wibbleflorp": queryVector()}}
	handler, database, _ := newTestServer(t, testServerOptions{embedder: embedder})
	createInteractionIssue(t, handler, "LOUD", "Another project's issue", "Body text.")
	mine := createInteractionIssue(t, handler, "MINE", "This project's issue", "Body text.")

	own := make([]string, 0, 3)
	for index := range cap(own) {
		comment := createThreadComment(t, handler, mine.Key,
			map[string]any{"body": fmt.Sprintf("Remark %d this project wants back.", index)}, "alice")
		own = append(own, comment.ID)
		embedWindowsAs(t, database, embedder, "comment_block", "comment/"+comment.ID, angledVector(0.5, 2+index))
	}
	crowdCommentWindows(t, database, embedder, "LOUD", searchWindowCandidates+1, angledVector(0.9, 1))
	processAllPending(t, database, embedder)
	recordEmbeddingProjectKeyFill(t, database, true)

	requireNoKeywordHit(t, handler, "q=wibbleflorp&project=MINE")
	response := searchResponse(t, handler, "q=wibbleflorp&project=MINE")
	if response.Degraded != "" {
		t.Fatalf("Degraded = %q, want empty", response.Degraded)
	}
	for _, id := range own {
		searchHit(t, response, "comment", id)
	}

	// The control: with no project named, the crowd is the whole candidate set and none of this
	// project's comments is reachable at all.
	unscoped := searchResponse(t, handler, "q=wibbleflorp")
	for _, result := range unscoped.Results {
		if result.Kind == "comment" && slices.Contains(own, result.ID) {
			t.Fatalf("the unscoped search returned %s, so the crowd of %d windows does not fill the arm's %d candidates and this test proves nothing",
				result.ID, searchWindowCandidates+1, searchWindowCandidates)
		}
	}
}

// TestProjectScopedSearchFindsItsCommentsPastThatCrowdWhileTheFillIsStillLabelling is the test
// above in the one state it does not cover: the fill window, where meaningStatementFor serves
// the joined statement because the progress row does not read done yet.
//
// The switch's own claim is that the joined shape is what the release before this change did, so
// a caller is never worse off while the fill runs. For four of the five arms that holds: each
// carries its joined predicate inside its own candidate CTE. The comment arm does not.
// searchMeaningCommentArm hoists both the project predicate and the comments join above the
// candidate limit under meaningOneProjectJoined, where main keeps them inside the ordered,
// limited select, so another project's crowd fills the arm's candidates again and this project's
// comments are lost - the defect this whole change exists to end, for the length of the window.
//
// Measured on a Dispatch of this head against a real Postgres, with a crowd of
// searchWindowCandidates+1 real comment windows of another project at cosine 1.000: the joined
// shape answered 4 hits - ask, document, issue, message - with the comment gone, where the
// scoped shape and a build of main both answered 5. The crowd is exactly the threshold: 1,001
// windows lose it, 999 do not (INFRA-988).
//
// The fixture is the one above with the progress row left as a migrated database leaves it. Its
// sibling records the fill done, which is what keeps that test green and is the honest state for
// what that test measures; this is the half of the pair nothing covered.
func TestProjectScopedSearchFindsItsCommentsPastThatCrowdWhileTheFillIsStillLabelling(t *testing.T) {
	t.Parallel()
	embedder := &fakeEmbedder{vectors: map[string][]float32{"wibbleflorp": queryVector()}}
	handler, database, _ := newTestServer(t, testServerOptions{embedder: embedder})
	createInteractionIssue(t, handler, "LOUD", "Another project's issue", "Body text.")
	mine := createInteractionIssue(t, handler, "MINE", "This project's issue", "Body text.")

	own := make([]string, 0, 3)
	for index := range cap(own) {
		comment := createThreadComment(t, handler, mine.Key,
			map[string]any{"body": fmt.Sprintf("Remark %d this project wants back.", index)}, "alice")
		own = append(own, comment.ID)
		embedWindowsAs(t, database, embedder, "comment_block", "comment/"+comment.ID, angledVector(0.5, 2+index))
	}
	crowdCommentWindows(t, database, embedder, "LOUD", searchWindowCandidates+1, angledVector(0.9, 1))
	processAllPending(t, database, embedder)
	recordEmbeddingProjectKeyFill(t, database, false)
	if embeddingProjectKeyFillIsDone(t, database) {
		t.Fatal("the progress row reads done, so this fixture is not the fill window it is written for")
	}

	requireNoKeywordHit(t, handler, "q=wibbleflorp&project=MINE")
	response := searchResponse(t, handler, "q=wibbleflorp&project=MINE")
	if response.Degraded != "" {
		t.Fatalf("Degraded = %q, want empty", response.Degraded)
	}
	for _, id := range own {
		searchHit(t, response, "comment", id)
	}
}

// TestAFilteredMeaningSearchFindsTheCommentItsFiltersKeep is the defect at the other boundary:
// not the project's, but q's own three filters (searchRowFilters). The route says ?status=,
// ?author= and ?updated_since= narrow every leg of the search (the route files of GET
// /api/v1/search), and main applies all three inside the comment arm's ordered, limited
// candidate select. The arm this change buys takes the nearest searchWindowCandidates comment
// windows first and applies them above that limit, so one crowd of windows the filter would
// have cut fills the candidate set and the comment the filter keeps is answered by nothing at
// all - unscoped, and scoped once the fill's row reads done, which are the two statements that
// arm belongs to. A filtered search therefore runs the joined statement, whose comment arm is
// main's, whatever project it names (meaningStatementFor).
//
// Which filters move, and so which this test covers. Of everything the comment arm applies, the
// floor (searchMeaningFloor) and the per-item window dedup (`distinct on`) run above the
// candidate limit in main's arm too, and the project predicate runs inside it in both (on the
// row's own column here, on the owner there). Of what filters a candidate, the three of
// searchRowFilters are what moved and what a request can name, so there is a case here for each
// of them, unscoped and scoped. One more filter moved and no request names it: the inner join to
// comments, which drops a window whose comment row is gone and runs above the limit here where
// main runs it inside. It costs no row today, because no path deletes a comment row
// (searchMeaningCommentArm says what would change that), so no test here covers it.
//
// The fixture is the crowd test's above with one filter's other side on every row of the crowd:
// searchWindowCandidates+1 windows, one more than the arm takes and every one of them nearer to
// the query than the comment under test, of one real comment - of bob rather than alice, on an
// issue in todo rather than in triage, written before the watermark rather than after it. Real,
// because each filter reads the comment's own row and its issue, which a window of no comment
// (crowdCommentWindows) never reaches: such a window is dropped by the arm's own join instead,
// which is a different thing and would not hold this defect. The crowd is of the same project
// as the comment, so a project predicate cannot be what cuts it in the scoped case either.
//
// The fill's row reads done, which is the state the column's own predicate is read in: with it
// not done the scoped search already takes the joined statement, and the scoped case here would
// prove nothing about the filters.
func TestAFilteredMeaningSearchFindsTheCommentItsFiltersKeep(t *testing.T) {
	t.Parallel()
	const project = "FLTR"
	embedder := &fakeEmbedder{vectors: map[string][]float32{"wibbleflorp": queryVector()}}
	handler, database, _ := newTestServer(t, testServerOptions{embedder: embedder})
	loud := createInteractionIssue(t, handler, project, "The issue every filter cuts", "Body text.")
	crowd := createThreadComment(t, handler, loud.Key,
		map[string]any{"body": "A remark every filter cuts."}, "bob")
	if patch := dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+loud.Key,
		map[string]any{"status": "todo"}, "alice"); patch.Code != http.StatusOK {
		t.Fatalf("move the crowd's issue to todo: status=%d body=%s", patch.Code, patch.Body.String())
	}

	// The watermark is the database's own clock, the clock every row's time is written by, read
	// between the two comments: the crowd's is behind it and the comment under test ahead of it.
	var cut time.Time
	if err := database.Pool.QueryRow(context.Background(), "select now()").Scan(&cut); err != nil {
		t.Fatalf("read the database's clock: %v", err)
	}

	// The project is the first issue's, so the second is created in it rather than with it
	// (createSearchIssue): both comments have to be of one project for the scoped case to turn
	// on the filter rather than on the project predicate.
	mine := createSearchIssue(t, handler, project, "The issue every filter keeps", "Body text.")
	kept := createThreadComment(t, handler, mine,
		map[string]any{"body": "A remark this search wants back."}, "alice")
	embedWindowsAs(t, database, embedder, "comment_block", "comment/"+kept.ID, angledVector(0.5, 2))
	crowdOneItemsWindows(t, database, embedder, "comment", refs.ItemComment.WindowOwnerKey(crowd.ID), project,
		searchWindowCandidates+1, angledVector(0.9, 1))
	processAllPending(t, database, embedder)
	recordEmbeddingProjectKeyFill(t, database, true)

	// One baseline for the three queries: the word is in no row of the corpus, so every hit
	// below came from the meaning leg, and each filter only narrows that further.
	requireNoKeywordHit(t, handler, "q=wibbleflorp")
	// Each case's name is the parameter's own name, which is what the query binds it under.
	for _, filter := range []struct{ name, value string }{
		{"author", "alice"},
		{"status", model.IssueStatusTriage},
		{"updated_since", cut.Format(time.RFC3339Nano)},
	} {
		for _, scope := range []struct{ name, project string }{{"unscoped", ""}, {"scoped", project}} {
			t.Run(filter.name+" "+scope.name, func(t *testing.T) {
				query := url.Values{"q": {"wibbleflorp"}, filter.name: {filter.value}}
				if scope.project != "" {
					query.Set("project", scope.project)
				}
				response := searchResponse(t, handler, query.Encode())
				if response.Degraded != "" {
					t.Fatalf("Degraded = %q, want empty", response.Degraded)
				}
				searchHit(t, response, "comment", kept.ID)
			})
		}
	}
}

// crowdOneItemsWindows writes rows windows of the item of kind whose windows' owner key is owner
// (cutItem.owner: a post's `<kind>/<id>`, a document's id), all embedded at vector, of the window
// kind its arm reads (searchMeaningArmKinds). Unlike crowdCommentWindows, its windows join a real
// item, so status, author, date and visibility tests can reject them. The "#c<n>" suffix avoids the
// "#b<n>" windows the block index writes for that item.
func crowdOneItemsWindows(
	t *testing.T, database *store.Store, embedder embed.Embedder, kind, owner, project string, rows int, vector []float32,
) {
	t.Helper()
	if _, err := database.Pool.Exec(context.Background(), `
		insert into embeddings (kind, id, text_snapshot, content_hash, embedded_hash, model, embedding, embedded_at, covers, project_key)
		select $6, $5 || '#c' || n, 'another window of one item',
		       md5(n::text), md5(n::text), $1, $2::vector, now(), array['b1'], $3
		from generate_series(1, $4) n
	`, embedder.Identity(), embed.Literal(vector), project, rows, owner, searchMeaningArmKinds[kind]); err != nil {
		t.Fatalf("write %d windows of %s %s: %v", rows, kind, owner, err)
	}
}

// recordEmbeddingProjectKeyFill writes the one row of embeddings_project_key_backfill the read
// path switches on, and embeddingProjectKeyFillIsDone reads it back. A test stands either side
// of the fill by writing that row rather than by running the pass, which would label the very
// rows a test of an unlabelled corpus needs left null.
func recordEmbeddingProjectKeyFill(t *testing.T, database *store.Store, done bool) {
	t.Helper()
	if _, err := database.Pool.Exec(context.Background(),
		"update embeddings_project_key_backfill set done = $1", done); err != nil {
		t.Fatalf("record the embeddings project_key fill as done=%v: %v", done, err)
	}
}

func embeddingProjectKeyFillIsDone(t *testing.T, database *store.Store) bool {
	t.Helper()
	var done bool
	if err := database.Pool.QueryRow(context.Background(),
		"select done from embeddings_project_key_backfill").Scan(&done); err != nil {
		t.Fatalf("read the embeddings project_key fill's progress: %v", err)
	}
	return done
}

// resultProject is the project a search result belongs to, read off the page as a person
// reading it would: an issue-owned hit from its issue's key, a document-owned one from the
// owner's own project. It is how the test below filters an unscoped page by hand.
func resultProject(result model.SearchResult) string {
	if result.Owner.Kind == "issue" {
		project, _, _ := strings.Cut(result.Owner.Key, "-")
		return project
	}
	return result.Owner.Project
}

// searchResultKeys is a page as a set of "<kind>/<id>" in one order, for comparing two pages by
// what they hold rather than by the order fusion ranked them in.
func searchResultKeys(results []model.SearchResult) []string {
	keys := make([]string, 0, len(results))
	for _, result := range results {
		keys = append(keys, result.Kind+"/"+result.ID)
	}
	slices.Sort(keys)
	return keys
}

// TestAProjectScopedSearchAnswersWhileTheFillIsStillLabelling is the second half of INFRA-988's
// defect. project_key is nullable, every row stored before migration 20261109120000 carries
// null until store.FillEmbeddingProjectKeys labels it - 31 m 41 s for 1,109,536 rows on a clone
// of the load-test database, longer in production - and `null = $2` is unknown in SQL, so while
// that pass runs a predicate on the column alone hides every row it has not reached. A
// deployment that had taken the migration and not the pass answered a project-scoped meaning
// search from the labelled part of its corpus and nothing else, which is strictly worse than
// the release before it: the read path serves the predicate on the owner each arm joins until
// the fill's own row reads done (meaningStatementFor, meaningProjectScope).
//
// The fixture is one row of each kind a meaning arm reads - an issue, a comment, a message, an
// ask and a document - in one project, each embedded to a word the corpus does not hold, so
// only the meaning leg can answer at all (requireNoKeywordHit). The distance is cosine 0.9,
// well clear of searchMeaningFloor rather than near it: a row at the floor itself is one
// rounding away from being cut by the floor, and a test that lost a row that way would read
// as this defect. The rows are then unlabelled the only way a test can unlabel them, as the
// fill's own test does (embedding_project_key_test.go), and the fill's row is left not done:
// that pair is a database the migrations have reached and the pass has not.
//
// What it asserts is the scoped page against the unscoped page filtered by hand to this project
// - the answer that does not depend on the column at all - and each of the five items by name,
// so a fixture that quietly stopped embedding one of them fails here rather than passing on two
// short pages. The issue's own auto-created spec document is a sixth embeddings row and is in
// neither page: nothing maps its text, so it embeds at cosine 0 and stands below
// searchMeaningFloor, which is why five rather than six is the whole answer.
func TestAProjectScopedSearchAnswersWhileTheFillIsStillLabelling(t *testing.T) {
	t.Parallel()
	const project, title, spec = "UNFL", "An unlabelled subject", "Body text."
	embedder := &fakeEmbedder{vectors: map[string][]float32{
		"wibbleflorp":                   queryVector(),
		issueEmbeddingText(title, spec): angledVector(0.9, 2),
	}}
	handler, database, deps := newTestServer(t, testServerOptions{embedder: embedder})
	issue := createInteractionIssue(t, handler, project, title, spec)
	comment := createThreadComment(t, handler, issue.Key, map[string]any{"body": "A remark to find."}, "alice")
	message := createIssueMessage(t, handler, issue.Key, map[string]any{"body": "A message to find."}, "alice")
	ask := createIssueAsk(t, handler, issue.Key, "A question to find?")
	document := uploadSearchDocument(t, handler, issue.Key, "notes.md", "A document to find.\n")
	windowOwedOwners(t, deps)
	// A distinct axis each, as angledVector requires of vectors answering one query.
	embedWindowsAs(t, database, embedder, "comment_block", "comment/"+comment.ID, angledVector(0.9, 3))
	embedWindowsAs(t, database, embedder, "message_block", "message/"+message.ID, angledVector(0.9, 4))
	embedWindowsAs(t, database, embedder, "ask_part", "ask/"+ask, angledVector(0.9, 5))
	embedWindowsAs(t, database, embedder, "document_block", document.ID, angledVector(0.9, 6))
	processAllPending(t, database, embedder)

	if _, err := database.Pool.Exec(context.Background(), "update embeddings set project_key = null"); err != nil {
		t.Fatalf("unlabel the stored rows: %v", err)
	}
	// Both halves of "the pass has not run". Without either, the scoped search below would be
	// answered by the column's own predicate and this test would prove nothing.
	if labelled := countRows(t, database, "select count(*) from embeddings where project_key is not null"); labelled != 0 {
		t.Fatalf("%d embeddings rows are still labelled, so this is not the database a fill has yet to reach", labelled)
	}
	if embeddingProjectKeyFillIsDone(t, database) {
		t.Fatal("the fill's row reads done, so this test stands after the pass rather than during it")
	}

	requireNoKeywordHit(t, handler, "q=wibbleflorp&project="+project)
	scoped := searchResponse(t, handler, "q=wibbleflorp&project="+project)
	if scoped.Degraded != "" {
		t.Fatalf("Degraded = %q, want empty: the embedder is configured and did not fail", scoped.Degraded)
	}
	for _, want := range []struct{ kind, id string }{
		{"issue", issue.Key},
		{"comment", comment.ID},
		{"message", message.ID},
		{"ask", ask},
		{"document", document.ID},
	} {
		searchHit(t, scoped, want.kind, want.id)
	}

	unscoped := searchResponse(t, handler, "q=wibbleflorp")
	owned := make([]model.SearchResult, 0, len(unscoped.Results))
	for _, result := range unscoped.Results {
		if resultProject(result) == project {
			owned = append(owned, result)
		}
	}
	if len(owned) != 5 {
		t.Fatalf("the unscoped search found %d rows of %s, want the fixture's five; this test compares the two pages, so an unscoped page missing one proves nothing: %+v",
			len(owned), project, unscoped.Results)
	}
	if got, want := searchResultKeys(scoped.Results), searchResultKeys(owned); !slices.Equal(got, want) {
		t.Errorf("the scoped search returned %v, want %v: what the unscoped search found of %s, which no project_key predicate filtered",
			got, want, project)
	}
}

// unlabelledFillWindow is the fixture the two tests below stand on: one project holding an
// issue and a comment, each embedded to a word the corpus does not hold, with every embeddings
// row set back to unlabelled. That is a database the migrations have reached and the fill has
// not, which is the one state in which what a scoped search finds turns on the read of the
// fill's progress row: the joined statement answers from the owner each arm joins, and the
// column's own predicate would answer nothing at all. It answers the handler, the store, the
// server's dependencies, and the two items a scoped search has to come back with.
func unlabelledFillWindow(t *testing.T, project string) (http.Handler, *store.Store, Deps, string, string) {
	t.Helper()
	const title, spec = "A subject no fill has labelled", "Body text."
	embedder := &fakeEmbedder{vectors: map[string][]float32{
		"wibbleflorp":                   queryVector(),
		issueEmbeddingText(title, spec): angledVector(0.9, 2),
	}}
	handler, database, deps := newTestServer(t, testServerOptions{embedder: embedder})
	issue := createInteractionIssue(t, handler, project, title, spec)
	comment := createThreadComment(t, handler, issue.Key, map[string]any{"body": "A remark to find."}, "alice")
	embedWindowsAs(t, database, embedder, "comment_block", "comment/"+comment.ID, angledVector(0.9, 3))
	processAllPending(t, database, embedder)
	if _, err := database.Pool.Exec(context.Background(), "update embeddings set project_key = null"); err != nil {
		t.Fatalf("unlabel the stored rows: %v", err)
	}
	if labelled := countRows(t, database, "select count(*) from embeddings where project_key is not null"); labelled != 0 {
		t.Fatalf("%d embeddings rows are still labelled, so this is not the database a fill has yet to reach", labelled)
	}
	return handler, database, deps, issue.Key, comment.ID
}

// A progress row this process cannot read serves the joined statement and a complete page, and
// that promise is the whole of why the read may fail at all (embeddingProjectKeysFilled). It is
// kept only if the failure leaves the search's own transaction usable, since the meaning
// statement runs on that transaction next.
//
// Here the table is not there: a binary newer than its database, which is reachable, since the
// server migrates before it serves and a database somebody repaired by hand has whatever it
// has. Measured at this change's head, every project-scoped meaning search answered 500 for as
// long as that lasted, where the release before it answered from the owner each arm joins
// (INFRA-988).
func TestAProjectScopedSearchAnswersWhenTheFillsProgressTableIsMissing(t *testing.T) {
	t.Parallel()
	const project = "NOTB"
	handler, database, _, issueKey, commentID := unlabelledFillWindow(t, project)
	if _, err := database.Pool.Exec(context.Background(), "drop table embeddings_project_key_backfill"); err != nil {
		t.Fatalf("drop the fill's progress table: %v", err)
	}

	requireNoKeywordHit(t, handler, "q=wibbleflorp&project="+project)
	response := searchResponse(t, handler, "q=wibbleflorp&project="+project)
	if response.Degraded != "" {
		t.Fatalf("Degraded = %q, want empty: the embedder is configured and did not fail", response.Degraded)
	}
	searchHit(t, response, "issue", issueKey)
	searchHit(t, response, "comment", commentID)
}

// The same promise, broken the other way the round measured: the row is there and holds a value
// this process cannot scan. The first scoped search on each pooled connection answered 500 with
// SQLSTATE 0A000, `cached plan must not change result type`, which Postgres raises when the
// cached plan of a prepared statement no longer describes the row it reads and which pgx does
// not retry inside a transaction; every later search on that connection degraded as promised.
// So the search this test drives is the first one on a connection that holds such a plan, which
// is the one that failed.
func TestAProjectScopedSearchAnswersWhenTheFillsProgressRowCannotBeScanned(t *testing.T) {
	t.Parallel()
	const project = "BADV"
	handler, database, deps, issueKey, commentID := unlabelledFillWindow(t, project)
	// The search runs on a store of one connection, so the connection that holds the cached
	// plan is the connection it searches on (storetest.SingleConnection, as the issue read's
	// own prepared-statement test uses it). Preparing the read on every connection of the
	// shared pool instead means holding all sixty-four of them at once (store.sharedPoolSize),
	// which a busy server refuses with SQLSTATE 53300.
	deps.Store = storetest.SingleConnection(t, database)
	served := directServer(deps)
	cacheTheProgressRead(t, deps.Store)
	for _, statement := range []string{
		"alter table embeddings_project_key_backfill alter column done drop default",
		"alter table embeddings_project_key_backfill alter column done type text using 'labelling'",
	} {
		if _, err := database.Pool.Exec(context.Background(), statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}

	// The keyword check goes through the fixture's handler, whose store is the shared pool and
	// not the one connection above, so the search below is still the first on that connection.
	requireNoKeywordHit(t, handler, "q=wibbleflorp&project="+project)
	response, err := served.runSearch(context.Background(), directSearchOrigin(),
		searchParameters{text: "wibbleflorp", project: project, limit: searchDefaultLimit})
	// The search's record is stored on the direct server's own background work, which no cleanup
	// waits for.
	served.detached.wait()
	if err != nil {
		t.Fatalf("the first scoped search on the connection holding that plan: %v, want the joined statement's page", err)
	}
	if response.Degraded != "" {
		t.Fatalf("Degraded = %q, want empty: the embedder is configured and did not fail", response.Degraded)
	}
	searchHit(t, response, "issue", issueKey)
	searchHit(t, response, "comment", commentID)
}

// The third way the progress read can go wrong, and the one that costs a search time rather
// than rows: the row is there, readable, and locked. The read then waits for the lock, and
// behind an ACCESS EXCLUSIVE one it waited out the whole bound the server holds on a meaning
// statement (searchStatementBound, 15 s) before degrading to the joined statement -
// 15,002 ms measured at this change's head against 202 ms with a lock_timeout of 200 ms
// (INFRA-988). A search whose answer is the same either way must not spend a quarter of a
// minute learning that, so the savepoint bounds its own wait
// (embeddingProjectKeysFilledLockWait).
//
// The page is asserted too, because a short answer that lost the project's rows would be no
// better than a slow one. Which bound ended the read is the one the read's own failure names: a
// read that gave up at its lock bound fails with lock_not_available (SQLSTATE 55P03), and one that
// waited the statement bound out with query_canceled (57014), however loaded the server is.
func TestAProjectScopedSearchDoesNotWaitOutTheStatementBoundForALockedProgressRow(t *testing.T) {
	// Not parallel: it swaps the default logger (logtest.SetDefault).
	const project = "LCKD"
	handler, database, _, issueKey, commentID := unlabelledFillWindow(t, project)
	ctx := context.Background()
	// The lock is held for the search and released with this transaction, which is rolled back
	// whatever the test does next: a lock left on that table would stall every later test of
	// this database.
	holder, err := database.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin the transaction that holds the lock: %v", err)
	}
	defer func() { _ = holder.Rollback(context.Background()) }()
	if _, err := holder.Exec(ctx, "lock table embeddings_project_key_backfill in access exclusive mode"); err != nil {
		t.Fatalf("lock the fill's progress row: %v", err)
	}

	requireNoKeywordHit(t, handler, "q=wibbleflorp&project="+project)
	records := &logtest.Recorder{}
	logtest.SetDefault(t, records)
	response := searchResponse(t, handler, "q=wibbleflorp&project="+project)
	var ended []string
	for _, record := range records.Records() {
		if !strings.HasPrefix(record.Message, "dispatch: a project-scoped meaning search could not read the embeddings project_key fill's progress") {
			continue
		}
		record.Attrs(func(attr slog.Attr) bool {
			if attr.Key != "error" {
				return true
			}
			var failure *pgconn.PgError
			if err, ok := attr.Value.Any().(error); ok && errors.As(err, &failure) {
				ended = append(ended, failure.Code)
			} else {
				ended = append(ended, attr.Value.String())
			}
			return true
		})
	}
	if len(ended) == 0 || slices.ContainsFunc(ended, func(code string) bool { return code != "55P03" }) {
		t.Errorf("the scoped search's reads of the fill's progress row behind an ACCESS EXCLUSIVE lock ended with %q, want each to end at its own lock bound (embeddingProjectKeysFilledLockWait), lock_not_available (55P03): a read the statement bound ends (57014) waited out the 15 s the server allows a meaning statement",
			ended)
	}
	if response.Degraded != "" {
		t.Fatalf("Degraded = %q, want empty: the embedder is configured and did not fail", response.Degraded)
	}
	searchHit(t, response, "issue", issueKey)
	searchHit(t, response, "comment", commentID)
}

// cacheTheProgressRead reads the fill's progress row once on database's connection, which leaves
// it holding a prepared plan for that read (pgx's QueryExecModeCacheStatement, the pool's own
// default). A deployment's connections hold such a plan after one search apiece; a database a
// test has just opened holds none, and the failure
// TestAProjectScopedSearchAnswersWhenTheFillsProgressRowCannotBeScanned covers is only raised
// on a connection that does. The read's one bound is the test's own context, which ends only with
// the test.
func cacheTheProgressRead(t *testing.T, database *store.Store) {
	t.Helper()
	var done bool
	if err := database.Pool.QueryRow(t.Context(), embeddingProjectKeysFilledQuery).Scan(&done); err != nil {
		t.Fatalf("read the fill's progress to prepare its plan: %v", err)
	}
}
