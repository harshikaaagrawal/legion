package api

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/sjawhar/envoy/internal/dispatch/access"
	"github.com/sjawhar/envoy/internal/dispatch/accesslog"
	"github.com/sjawhar/envoy/internal/dispatch/api/apicode"
	"github.com/sjawhar/envoy/internal/dispatch/graphstore"
	"github.com/sjawhar/envoy/internal/dispatch/graphstore/graphseedtest"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/store"
)

// The read of the search records (search_records_read.go): GET /api/v1/search-records and its
// /api/v2 path list the records of a window by position, each with its ranked results and the hits
// a person opened from it, narrowed by what each filter names, and show a result or an opened hit
// only to a reader who may see it. Each test reads the route as a client does, into the members it
// names (searchRecordsAnswer), rather than through the handler's own types.

// searchRecordAnswer is one item of the route's answer as a client reads it: the members these
// tests compare, and each result and each opened hit as the members it carries, so a test can tell
// an item listed by its rank alone from one that names what it is.
type searchRecordAnswer struct {
	ID             string                       `json:"id"`
	SearchedAt     time.Time                    `json:"searched_at"`
	Source         string                       `json:"source"`
	CallerKind     string                       `json:"caller_kind"`
	CallerID       string                       `json:"caller_id"`
	Client         string                       `json:"client"`
	Words          string                       `json:"words"`
	KeywordsOnly   bool                         `json:"keywords_only"`
	FallbackReason *string                      `json:"fallback_reason"`
	TotalUS        int64                        `json:"total_us"`
	EmbedUS        *int64                       `json:"embed_us"`
	LessEmbedUS    int64                        `json:"less_embed_us"`
	Status         string                       `json:"status"`
	RealCaller     bool                         `json:"real_caller"`
	Results        []map[string]json.RawMessage `json:"results"`
	OpenedHits     []map[string]json.RawMessage `json:"opened_hits"`
}

// searchRecordsAnswer is the route's answer as a client reads it.
type searchRecordsAnswer struct {
	Items  []searchRecordAnswer `json:"items"`
	Total  *int                 `json:"total"`
	Limit  int                  `json:"limit"`
	Offset int                  `json:"offset"`
}

// readSearchRecords is the answer of GET target as the person login, failing t for an answer that
// is not a 200.
func readSearchRecords(t *testing.T, handler http.Handler, target, login string) searchRecordsAnswer {
	t.Helper()
	response := dispatchRequest(t, handler, http.MethodGet, target, nil, login)
	if response.Code != http.StatusOK {
		t.Fatalf("GET %s as %s answered %d %s, want 200", target, login, response.Code, response.Body.String())
	}
	return decodeBody[searchRecordsAnswer](t, response)
}

// searchRecordIDs is the id of each item of answer, in its order.
func searchRecordIDs(answer searchRecordsAnswer) []string {
	ids := make([]string, len(answer.Items))
	for index, item := range answer.Items {
		ids[index] = item.ID
	}
	return ids
}

// searchRecordsTotal is answer's total as a failure message names it: its count, or "no total".
func searchRecordsTotal(answer searchRecordsAnswer) string {
	if answer.Total == nil {
		return "no total"
	}
	return fmt.Sprint(*answer.Total)
}

// searchRecordPosition is the position of item, as a page names the next one after or before it:
// its searched_at and its id.
func searchRecordPosition(item searchRecordAnswer) string {
	return item.SearchedAt.UTC().Format(time.RFC3339Nano) + "," + item.ID
}

// memberNames is the members item carries, sorted.
func memberNames(item map[string]json.RawMessage) []string {
	return slices.Sorted(maps.Keys(item))
}

// seededSearchRecord is a search record a test writes into search_records itself, for a state no
// search the test can run makes: a time of the test's choosing, or a status and a fallback reason a
// search would have had to meet. A field left empty takes the value of a person's answered search
// through GET /api/v1/search that did not fall back.
type seededSearchRecord struct {
	at                                   time.Time
	source, callerKind, callerID, client string
	keywordsOnly                         bool
	fallback, status                     string
	kinds, ids                           []string
	// words default to "seeded words", and filters, a JSON object, to none.
	words, filters string
}

// seedSearchRecords writes records into database, in order, and answers their ids.
func seedSearchRecords(t *testing.T, database *store.Store, records ...seededSearchRecord) []string {
	t.Helper()
	ids := make([]string, len(records))
	for index, record := range records {
		kinds, results := record.kinds, record.ids
		if kinds == nil {
			kinds, results = []string{}, []string{}
		}
		at := record.at
		if at.IsZero() {
			at = time.Now()
		}
		if err := database.Pool.QueryRow(context.Background(), `
			insert into search_records (id, searched_at, source, caller_kind, caller_id, client, words, filters,
				keywords_only, page_limit, page_offset, total, broadened, shape, result_kinds, result_ids,
				fallback_reason, steps, total_us, status, http_status, pipeline_version, words_cut)
			values (gen_random_uuid(), $1, $2, $3, $4, $5, $11, $12::jsonb, $6, 20, 0, cardinality($7::text[]), false,
				'keyword', $7::text[], $8::text[], nullif($9, ''), '[]', 1000, $10, 200, 'seeded', false)
			returning id::text`,
			at, cmpOr(record.source, "/api/v1/search"), cmpOr(record.callerKind, "user"), record.callerID,
			cmpOr(record.client, "Mozilla/5.0 (X11; Linux x86_64)"), record.keywordsOnly, kinds, results,
			record.fallback, cmpOr(record.status, "ok"), cmpOr(record.words, "seeded words"), cmpOr(record.filters, "{}")).Scan(&ids[index]); err != nil {
			t.Fatalf("seed the search record %+v: %v", record, err)
		}
	}
	return ids
}

// One route lists the records of a window, page by page from a position, each exactly once: eleven
// records, seven of them inside [from, to) - the first at from itself, two at one instant, the
// last a microsecond before to - and four outside it, one a microsecond before from and one at to.
// Read in pages of two, each page after the last item of the page before, the pages answer the
// seven in searched_at and id order, none twice, none missing and none outside, each page with the
// exact total of the window, 7, and each record with the hits alice opened from it, in the order
// she opened them. A before alone answers the page that ends at it, newest first; an after and a
// before together the records between them, oldest first; a read naming no limit takes 100. A
// position that is no time and id, and an after above the newest record, are refused naming the
// parameter and the position's field, as is a limit past 500. No window, from alone, and a window
// of 24 hours and one second are each 400 SEARCH_RECORDS_WINDOW_OVER_24_HOURS naming from and to,
// at both paths.
func TestTheSearchRecordsRoutePagesAWindowOnce(t *testing.T) {
	t.Parallel()
	handler, database, _, _ := newRegisteredTestServer(t, testServerOptions{})
	from := time.Date(2026, 11, 22, 0, 0, 0, 0, time.UTC)
	to := from.Add(24 * time.Hour)
	at := func(offset time.Duration) seededSearchRecord {
		return seededSearchRecord{at: from.Add(offset), callerID: "alice",
			kinds: []string{"issue", "issue", "issue"}, ids: []string{"PAGE-1", "PAGE-2", "PAGE-3"}}
	}
	insideRecords := []seededSearchRecord{at(0), at(time.Hour), at(2 * time.Hour), at(2 * time.Hour), at(5 * time.Hour),
		at(12 * time.Hour), at(24*time.Hour - time.Microsecond)}
	inside := seedSearchRecords(t, database, insideRecords...)
	outside := seedSearchRecords(t, database, at(-time.Microsecond), at(24*time.Hour), at(-48*time.Hour), at(72*time.Hour))
	// The order a reader pages in: searched_at, and the id between two records of one instant, as
	// Postgres orders a uuid, by its bytes, which its canonical text orders alike.
	want := slices.Clone(inside)
	searchedAt := map[string]time.Time{}
	for index, id := range inside {
		searchedAt[id] = insideRecords[index].at
	}
	slices.SortFunc(want, func(left, right string) int {
		if order := searchedAt[left].Compare(searchedAt[right]); order != 0 {
			return order
		}
		return strings.Compare(left, right)
	})

	// alice's own searches, each holding PAGE-1 to PAGE-3 at ranks 1 to 3, so each hit she opens
	// is one the opened-hit route takes: two of one record, in an order of her own, one of
	// another, and one of a record outside the window.
	opened := map[string][]int{want[1]: {3, 1}, want[4]: {2}, outside[0]: {1}}
	for _, search := range slices.Sorted(maps.Keys(opened)) {
		for _, rank := range opened[search] {
			body := map[string]any{"kind": "issue", "id": fmt.Sprintf("PAGE-%d", rank), "rank": rank}
			if response := openHit(t, handler, "/api/v2", search, "alice", uuid.NewString(), body); response.Code != http.StatusCreated {
				t.Fatalf("alice's opened hit at rank %d of %s answered %d %s, want 201", rank, search, response.Code, response.Body.String())
			}
		}
	}

	window := func(more url.Values) string {
		query := url.Values{"from": {from.Format(time.RFC3339Nano)}, "to": {to.Format(time.RFC3339Nano)}}
		for key, values := range more {
			query[key] = values
		}
		return "/api/v2/search-records?" + query.Encode()
	}
	var read []searchRecordAnswer
	after := ""
	for pages := 0; ; pages++ {
		if pages > len(inside) {
			t.Fatalf("the pages ran past %d without one of fewer than two records: %v", pages, searchRecordIDs(searchRecordsAnswer{Items: read}))
		}
		more := url.Values{"limit": {"2"}}
		if after != "" {
			more.Set("after", after)
		}
		page := readSearchRecords(t, handler, window(more), "bob")
		if page.Total == nil || *page.Total != len(inside) || page.Limit != 2 || page.Offset != 0 {
			t.Fatalf("the page after %q answered total %v, limit %d and offset %d, want the window's exact 7, 2 and 0", after, page.Total, page.Limit, page.Offset)
		}
		read = append(read, page.Items...)
		if len(page.Items) < 2 {
			break
		}
		after = searchRecordPosition(page.Items[len(page.Items)-1])
	}
	if got := searchRecordIDs(searchRecordsAnswer{Items: read}); !slices.Equal(got, want) {
		t.Fatalf("the pages answered %v, want the window's seven in searched_at and id order %v, none outside it (%v)", got, want, outside)
	}
	for _, item := range read {
		var ranks []int
		for _, hit := range item.OpenedHits {
			var rank int
			var openedAt time.Time
			if err := json.Unmarshal(hit["rank"], &rank); err != nil {
				t.Fatalf("the opened hit %v of %s names no rank: %v", hit, item.ID, err)
			}
			if err := json.Unmarshal(hit["opened_at"], &openedAt); err != nil || openedAt.IsZero() {
				t.Errorf("the opened hit %v of %s names no time it was opened: %v", hit, item.ID, err)
			}
			ranks = append(ranks, rank)
		}
		if item.OpenedHits == nil || !slices.Equal(ranks, opened[item.ID]) {
			t.Errorf("%s is listed with opened hits at ranks %v (%v), want %v, in the order alice opened them", item.ID, ranks, item.OpenedHits, opened[item.ID])
		}
		if len(item.Results) != 3 {
			t.Errorf("%s is listed with %d results, want its three", item.ID, len(item.Results))
		}
	}

	byID := map[string]searchRecordAnswer{}
	for _, item := range read {
		byID[item.ID] = item
	}
	position := func(index int) string { return searchRecordPosition(byID[want[index]]) }
	for _, row := range []struct {
		name  string
		query url.Values
		want  []string
	}{
		{"a before alone, the page that ends at it", url.Values{"before": {position(4)}, "limit": {"2"}}, []string{want[3], want[2]}},
		{"an after and a before, the records between them", url.Values{"after": {position(1)}, "before": {position(5)}}, want[2:5]},
		{"no position and no limit", nil, want},
	} {
		t.Run(row.name, func(t *testing.T) {
			answer := readSearchRecords(t, handler, window(row.query), "bob")
			if got := searchRecordIDs(answer); !slices.Equal(got, row.want) || answer.Total == nil || *answer.Total != len(inside) {
				t.Errorf("%v answered %v and total %s, want %v and 7", row.query, got, searchRecordsTotal(answer), row.want)
			}
			if row.query == nil && answer.Limit != 100 {
				t.Errorf("a read naming no limit answered limit %d, want 100", answer.Limit)
			}
		})
	}

	above := to.Add(72*time.Hour).Format(time.RFC3339Nano) + "," + uuid.NewString()
	for _, row := range []struct {
		name, target string
		code         apicode.Code
		names        []string
	}{
		{"an after that is no time and id", window(url.Values{"after": {"yesterday"}}), apicode.PositionInvalid, []string{"after", "searched_at,id"}},
		{"a before whose id is no uuid", window(url.Values{"before": {from.Format(time.RFC3339Nano) + ",PAGE-1"}}), apicode.PositionInvalid, []string{"before", "searched_at,id"}},
		{"an after above the newest record", window(url.Values{"after": {above}}), apicode.PositionInvalid, []string{"after", "searched_at,id"}},
		{"an after that is no time and id, at /api/v1", strings.Replace(window(url.Values{"after": {"yesterday"}}), "/api/v2/", "/api/v1/", 1),
			apicode.InvalidQuery, []string{"after", "searched_at,id"}},
		{"a limit past 500", window(url.Values{"limit": {"501"}}), apicode.InvalidLimit, nil},
		{"no window", "/api/v2/search-records?limit=10", apicode.SearchRecordsWindowOver24Hours, []string{"from", "to"}},
		{"from alone", "/api/v2/search-records?" + url.Values{"from": {from.Format(time.RFC3339Nano)}}.Encode(),
			apicode.SearchRecordsWindowOver24Hours, []string{"from", "to"}},
		{"a window of 24 hours and one second", "/api/v2/search-records?" + url.Values{
			"from": {from.Format(time.RFC3339Nano)}, "to": {from.Add(searchRecordsWindowMax + time.Second).Format(time.RFC3339Nano)}}.Encode(),
			apicode.SearchRecordsWindowOver24Hours, []string{"from", "to"}},
		{"no window, at /api/v1", "/api/v1/search-records", apicode.SearchRecordsWindowOver24Hours, []string{"from", "to"}},
	} {
		t.Run(row.name, func(t *testing.T) {
			response := dispatchRequest(t, handler, http.MethodGet, row.target, nil, "bob")
			code, text := refusalOf(t, response)
			if response.Code != row.code.Status() || code != row.code.Name() {
				t.Fatalf("GET %s answered %d %s, want %d %s", row.target, response.Code, response.Body.String(), row.code.Status(), row.code.Name())
			}
			for _, name := range row.names {
				if !strings.Contains(text, name) {
					t.Errorf("the refusal %q does not name %s", text, name)
				}
			}
		})
	}
}

// Each filter keeps the records it names and no other, with the exact total of those: a record of
// each caller kind, source, keyword-only or not, fallback reason and status, and clients of four
// starts. One row a filter and a value - every fallback reason and none, every status, every
// source, the caller kinds the records hold, both values of keywords_only, and clients' starts,
// among them dispatch_ and %, which keep none, since a start is compared as written and neither
// is a pattern - and one row of four filters at once. Each row's items and total are what the
// row's own predicate keeps of the seeded records, in their order.
func TestTheSearchRecordsRouteKeepsWhatEachFilterNames(t *testing.T) {
	t.Parallel()
	handler, database, _, _ := newRegisteredTestServer(t, testServerOptions{})
	records := []seededSearchRecord{
		{source: "/api/v1/search", callerKind: "user", callerID: "alice", client: "Mozilla/5.0 (X11; Linux x86_64)"},
		{source: "/api/v1/search/results", callerKind: "token", callerID: "alice", client: "dispatch/1.4.0 (example-plugin)", keywordsOnly: true},
		{source: "/api/v2/search-results", callerKind: "shared-token", client: "Go-http-client/1.1", fallback: "no_embedder"},
		{source: "answerer", callerKind: "user", callerID: "bob", client: "pi-envoy/1.4.0", fallback: "embed_timeout", status: "failed"},
		{source: "/api/v1/search", callerKind: "shared-token", client: "dispatch-client/1.4.0", fallback: "embed_cancelled", status: "canceled"},
		{source: "/api/v2/search-results", callerKind: "broker-token", callerID: "alice", client: "Bun/1.3.0", fallback: "embed_failed", status: "timed_out"},
		{source: "/api/v1/search/results", callerKind: "session", callerID: "session-0123456789abcdef", client: "dispatch/0.0.0-dev (source)", keywordsOnly: true, status: "failed"},
		{source: "/api/v1/search", callerKind: "token", callerID: "bob", client: "claude-envoy/0.3.0", fallback: "meaning_timeout"},
	}
	started := time.Now().Add(-time.Hour)
	for index := range records {
		records[index].at = started.Add(time.Duration(index) * time.Minute)
	}
	ids := seedSearchRecords(t, database, records...)
	status := func(record seededSearchRecord) string { return cmpOr(record.status, "ok") }
	type row struct {
		name  string
		query url.Values
		keeps func(seededSearchRecord) bool
	}
	rows := []row{{
		name:  "four filters at once",
		query: url.Values{"source": {"/api/v1/search"}, "status": {"ok"}, "keywords_only": {"false"}, "fallback_reason": {"none"}},
		keeps: func(record seededSearchRecord) bool {
			return record.source == "/api/v1/search" && status(record) == "ok" && !record.keywordsOnly && record.fallback == ""
		},
	}}
	for _, kind := range []string{"user", "token", "shared-token", "broker-token", "session", "anonymous"} {
		rows = append(rows, row{"caller_kind " + kind, url.Values{"caller_kind": {kind}},
			func(record seededSearchRecord) bool { return record.callerKind == kind }})
	}
	for _, start := range []string{"dispatch", "dispatch-", "Mozilla/", "dispatch_", "%"} {
		rows = append(rows, row{"client_prefix " + start, url.Values{"client_prefix": {start}},
			func(record seededSearchRecord) bool { return strings.HasPrefix(record.client, start) }})
	}
	for _, source := range []string{"/api/v1/search", "/api/v1/search/results", "/api/v2/search-results", "answerer"} {
		rows = append(rows, row{"source " + source, url.Values{"source": {source}},
			func(record seededSearchRecord) bool { return record.source == source }})
	}
	for _, keywordsOnly := range []bool{true, false} {
		rows = append(rows, row{fmt.Sprintf("keywords_only %t", keywordsOnly), url.Values{"keywords_only": {fmt.Sprint(keywordsOnly)}},
			func(record seededSearchRecord) bool { return record.keywordsOnly == keywordsOnly }})
	}
	for _, reason := range []string{"no_embedder", "embed_timeout", "embed_cancelled", "embed_failed", "meaning_timeout", "none"} {
		rows = append(rows, row{"fallback_reason " + reason, url.Values{"fallback_reason": {reason}},
			func(record seededSearchRecord) bool {
				return record.fallback == reason || (reason == "none" && record.fallback == "")
			}})
	}
	for _, outcome := range []string{"ok", "failed", "timed_out", "canceled"} {
		rows = append(rows, row{"status " + outcome, url.Values{"status": {outcome}},
			func(record seededSearchRecord) bool { return status(record) == outcome }})
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			want := []string{}
			for index, record := range records {
				if row.keeps(record) {
					want = append(want, ids[index])
				}
			}
			query := url.Values{"from": {started.Add(-time.Minute).UTC().Format(time.RFC3339Nano)}, "to": {started.Add(2 * time.Hour).UTC().Format(time.RFC3339Nano)}}
			for key, values := range row.query {
				query[key] = values
			}
			answer := readSearchRecords(t, handler, "/api/v2/search-records?"+query.Encode(), "bob")
			if got := searchRecordIDs(answer); !slices.Equal(got, want) || answer.Total == nil || *answer.Total != len(want) {
				t.Errorf("%v answered %v and total %s, want %v and %d", row.query, got, searchRecordsTotal(answer), want, len(want))
			}
		})
	}
}

// A reader who may see a record reads its words, filters, caller and client, and each result and
// opened hit only where it may see it, by the node rule of the reference graph and the project rule
// both: alice's search for marrowquill, which names no project, answers an issue of SEEN, a public
// project, an issue of HIDDEN, a private project of alice's, a comment alice keeps to herself (a
// node reserved for its author), and a comment bob deletes once the search has answered; alice
// opens the two issues. Bob, a full member, so an open reader who sees SEEN and not HIDDEN, reads
// the record with alice's words, caller and client, the issue of SEEN with its kind, id, address,
// owner and title, in the results and as an opened hit, and each of the other three by its rank
// alone, with no kind, id, address or owner. Alice, who owns HIDDEN and wrote the private comment,
// reads those two with all four, and the deleted comment by its rank alone, as everyone does: it
// is gone. Carol, a restricted member whom SEEN's access list names, does not read the record at
// all, since it names no project, and the page's total does not count it.
func TestAReaderSeesAListedRecordsWordsAndOnlyTheItemsTheyMaySee(t *testing.T) {
	t.Parallel()
	handler, database, deps, served := newRegisteredTestServer(t, testServerOptions{})
	ctx := context.Background()
	const carol = "carol@example.com"
	seen := createInteractionIssue(t, handler, "SEEN", "Marrowquill harbour wall", "Notes on the harbour wall.")
	hidden := createInteractionIssue(t, handler, "HIDDEN", "Marrowquill tide tables", "Notes on the tide tables.")
	private := createThreadComment(t, handler, seen.Key, map[string]any{"body": "A marrowquill note its author keeps to herself."}, "alice")
	deleted := createThreadComment(t, handler, seen.Key, map[string]any{"body": "A marrowquill remark its author deletes."}, "bob")
	awaitBackgroundWrites(t, served)

	// carol is a restricted member whom SEEN's access list names, bob a full member; HIDDEN is
	// alice's and private.
	seedExec(t, database, "carol, a restricted member", `insert into people (email, member_kind) values ($1, 'restricted')`, carol)
	seedExec(t, database, "bob, a full member", `insert into people (email, member_kind) values ('bob', 'full')
		on conflict (email) do update set member_kind = excluded.member_kind`)
	tx, err := database.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin the access writes: %v", err)
	}
	defer tx.Rollback(ctx)
	by := model.Actor{Kind: "user", ID: "alice"}
	if _, _, err := access.AddPrincipal(ctx, tx, deps.Events, "SEEN", access.PrincipalPerson, carol, by); err != nil {
		t.Fatalf("name carol on SEEN's access list: %v", err)
	}
	if _, _, err := access.SetOwner(ctx, tx, deps.Events, "HIDDEN", "alice", by); err != nil {
		t.Fatalf("give HIDDEN to alice: %v", err)
	}
	if _, _, err := access.SetVisibility(ctx, tx, deps.Events, "HIDDEN", model.ProjectPrivate, by); err != nil {
		t.Fatalf("make HIDDEN private: %v", err)
	}
	// The store's writers take no comment reserved for its author
	// (graphstore.ErrVisibilityNotAdmitted), so the rows a route that asked for `author` would
	// store are seeded straight into the store (graphseedtest.SeedAuthorOnly), as the node
	// visibility test seeds its own.
	if err := graphseedtest.SeedAuthorOnly(ctx, tx, graphstore.Node{
		Kind: graphstore.KindComment, ID: private.ID, Supertag: graphstore.KindComment,
		State: graphstore.StateLive, MadeAt: private.CreatedAt, MadeBy: by, SourceEvent: graphstore.NoEvent,
	}); err != nil {
		t.Fatalf("keep alice's comment to herself: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit the access writes: %v", err)
	}

	const client = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
	response := serveSearch(handler, searchAs("/api/v1/search?q=marrowquill", "alice", client))
	search := searchIDOf(t, "alice's search for marrowquill", response)
	rank := map[string]int{}
	for index, hit := range decodeBody[model.SearchResponse](t, response).Results {
		rank[hit.Kind+" "+hit.ID] = index + 1
	}
	seenHit, hiddenHit := "issue "+seen.Key, "issue "+hidden.Key
	privateHit, deletedHit := "comment "+private.ID, "comment "+deleted.ID
	for _, hit := range []string{seenHit, hiddenHit, privateHit, deletedHit} {
		if rank[hit] == 0 {
			t.Fatalf("alice's search answered %v, want %s among its hits", rank, hit)
		}
	}
	served.detached.wait()
	for _, hit := range []string{hiddenHit, seenHit} {
		kind, id, _ := strings.Cut(hit, " ")
		if opened := openHit(t, handler, "/api/v2", search, "alice", uuid.NewString(), map[string]any{"kind": kind, "id": id, "rank": rank[hit]}); opened.Code != http.StatusCreated {
			t.Fatalf("alice opens %s at rank %d: %d %s", hit, rank[hit], opened.Code, opened.Body.String())
		}
	}
	if removed := dispatchRequest(t, handler, http.MethodDelete, "/api/v1/comments/"+deleted.ID, nil, "bob"); removed.Code != http.StatusOK {
		t.Fatalf("bob deletes his comment: %d %s", removed.Code, removed.Body.String())
	}

	// shown is the members a result names of an item its reader may see, sorted, and openedShown
	// an opened hit's.
	shown := []string{"id", "kind", "owner", "rank", "ref", "title"}
	openedShown := append([]string{"opened_at"}, shown...)
	slices.Sort(openedShown)
	for _, reader := range []struct {
		login string
		sees  []string
	}{
		{"bob", []string{seenHit}},
		{"alice", []string{seenHit, hiddenHit, privateHit}},
	} {
		t.Run(reader.login, func(t *testing.T) {
			var record *searchRecordAnswer
			now := time.Now().UTC()
			answer := readSearchRecords(t, handler, "/api/v2/search-records?"+url.Values{
				"from": {now.Add(-time.Hour).Format(time.RFC3339Nano)}, "to": {now.Add(time.Hour).Format(time.RFC3339Nano)}}.Encode(), reader.login)
			for index := range answer.Items {
				if answer.Items[index].ID == search {
					record = &answer.Items[index]
				}
			}
			if record == nil {
				t.Fatalf("%s reads %v, want alice's search %s among them", reader.login, searchRecordIDs(answer), search)
			}
			if record.Words != "marrowquill" || record.CallerKind != "user" || record.CallerID != "alice" || record.Client != client {
				t.Errorf("%s reads the search's words, caller and client as %q, %s %q, %q; want marrowquill, user alice, %q",
					reader.login, record.Words, record.CallerKind, record.CallerID, record.Client, client)
			}
			byRank := map[int]string{}
			for hit, at := range rank {
				byRank[at] = hit
			}
			if len(record.Results) != len(rank) {
				t.Fatalf("%s reads %d results, want the search's %d", reader.login, len(record.Results), len(rank))
			}
			for index, item := range record.Results {
				requireSearchRecordItem(t, reader.login+"'s result at rank "+fmt.Sprint(index+1), item, index+1,
					byRank[index+1], slices.Contains(reader.sees, byRank[index+1]), shown, seen.Key)
			}
			if len(record.OpenedHits) != 2 {
				t.Fatalf("%s reads %d opened hits, want alice's two", reader.login, len(record.OpenedHits))
			}
			for index, hit := range []string{hiddenHit, seenHit} {
				item := record.OpenedHits[index]
				if !slices.Contains(reader.sees, hit) {
					if got := memberNames(item); !slices.Equal(got, []string{"opened_at", "rank"}) {
						t.Errorf("%s reads the opened hit %s with %v, want its rank and opened_at alone", reader.login, hit, got)
					}
					continue
				}
				requireSearchRecordItem(t, reader.login+"'s opened hit "+hit, item, rank[hit], hit, true, openedShown, seen.Key)
			}
		})
	}

	t.Run(carol, func(t *testing.T) {
		now := time.Now().UTC()
		answer := readSearchRecords(t, handler, "/api/v2/search-records?"+url.Values{
			"from": {now.Add(-time.Hour).Format(time.RFC3339Nano)}, "to": {now.Add(time.Hour).Format(time.RFC3339Nano)}}.Encode(), carol)
		if len(answer.Items) != 0 || answer.Total == nil || *answer.Total != 0 {
			t.Errorf("carol reads %v and total %s, want no record and a total of 0: alice's search names no project",
				searchRecordIDs(answer), searchRecordsTotal(answer))
		}
	})
}

// A record is listed, and counted, only to a reader who may see it as it may see every other
// record. One window holds four records: one whose filters name HIDDEN, a private project of
// alice's; one that names no project; one of dave, a restricted member on no project, whose filters
// name SEEN; and one of a session that acted in HIDDEN, whose filters name SEEN. Carol, a
// restricted member whom SEEN's access list names, so sees SEEN, reads none of the four, and a
// total of 0. Alice, an open member who owns HIDDEN, reads the first two with their words, and a
// total that counts every record she reads. An after at the first of the four reads for alice and
// is refused 400 POSITION_INVALID for carol, since the after check counts only what she may see.
func TestASearchRecordIsListedOnlyToAReaderWhoMaySeeIt(t *testing.T) {
	t.Parallel()
	handler, database, deps, _ := newRegisteredTestServer(t, testServerOptions{})
	ctx := context.Background()
	const carol, dave = "carol@example.com", "dave@example.com"
	createInteractionIssue(t, handler, "SEEN", "Lanternwick roster", "Notes on the roster.")
	createInteractionIssue(t, handler, "HIDDEN", "Lanternwick ledger", "Notes on the ledger.")
	seedExec(t, database, "carol and dave, restricted members",
		`insert into people (email, member_kind) values ($1, 'restricted'), ($2, 'restricted')`, carol, dave)
	tx, err := database.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin the access writes: %v", err)
	}
	defer tx.Rollback(ctx)
	by := model.Actor{Kind: "user", ID: "alice"}
	if _, _, err := access.AddPrincipal(ctx, tx, deps.Events, "SEEN", access.PrincipalPerson, carol, by); err != nil {
		t.Fatalf("name carol on SEEN's access list: %v", err)
	}
	if _, _, err := access.SetOwner(ctx, tx, deps.Events, "HIDDEN", "alice", by); err != nil {
		t.Fatalf("give HIDDEN to alice: %v", err)
	}
	if _, _, err := access.SetVisibility(ctx, tx, deps.Events, "HIDDEN", model.ProjectPrivate, by); err != nil {
		t.Fatalf("make HIDDEN private: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit the access writes: %v", err)
	}
	seedExec(t, database, "the sessions' projects filled", `insert into session_projects_filled default values`)
	seedExec(t, database, "a session that acted in HIDDEN",
		`insert into session_projects (session_id, project_key) values ('session-in-hidden', 'HIDDEN')`)

	const ofHidden, ofNoProject = "the hidden ledger", "anything at all"
	ids := seedSearchRecords(t, database,
		seededSearchRecord{callerID: "alice", words: ofHidden, filters: `{"projects": ["HIDDEN"], "project_count": 1}`},
		seededSearchRecord{callerID: "alice", words: ofNoProject},
		seededSearchRecord{callerID: dave, words: "dave on the roster", filters: `{"projects": ["SEEN"], "project_count": 1}`},
		seededSearchRecord{callerKind: "session", callerID: "session-in-hidden", words: "a session on the roster",
			filters: `{"projects": ["SEEN"], "project_count": 1}`},
	)
	now := time.Now().UTC()
	window := "/api/v2/search-records?" + url.Values{
		"from": {now.Add(-time.Hour).Format(time.RFC3339Nano)}, "to": {now.Add(time.Hour).Format(time.RFC3339Nano)}}.Encode()

	if answer := readSearchRecords(t, handler, window, carol); len(answer.Items) != 0 || answer.Total == nil || *answer.Total != 0 {
		t.Errorf("carol reads %v and total %s, want none of the four records and a total of 0", searchRecordIDs(answer), searchRecordsTotal(answer))
	}
	answer := readSearchRecords(t, handler, window, "alice")
	words := map[string]string{}
	for _, item := range answer.Items {
		words[item.ID] = item.Words
	}
	if words[ids[0]] != ofHidden || words[ids[1]] != ofNoProject {
		t.Errorf("alice reads the words %v, want the record of HIDDEN, %q, and the record of no project, %q", words, ofHidden, ofNoProject)
	}
	if answer.Total == nil || *answer.Total != len(answer.Items) {
		t.Errorf("alice reads %d records and a total of %s, want the total to count each", len(answer.Items), searchRecordsTotal(answer))
	}

	// The after check counts only what its reader may see: an after at the first of the four
	// records names a record alice may read and none carol may, so it reads for alice and is
	// refused for carol, who learns nothing of when a search she may not see was made.
	first := oneSearchRecord(t, database, "id = $1::uuid", ids[0])
	afterFirst := window + "&" + url.Values{"after": {first.SearchedAt.UTC().Format(time.RFC3339Nano) + "," + ids[0]}}.Encode()
	if response := dispatchRequest(t, handler, http.MethodGet, afterFirst, nil, "alice"); response.Code != http.StatusOK {
		t.Errorf("alice's read after the first record answered %d %s, want 200", response.Code, response.Body.String())
	}
	requireOpenedHitRefused(t, "carol's read after the first record", dispatchRequest(t, handler, http.MethodGet, afterFirst, nil, carol), apicode.PositionInvalid)
}

// A search's record is held to every project the search named, though it keeps only the first
// ten of them. Alice searches through GET /api/v2/search-results naming the ten projects ROSTER0
// to ROSTER9 and then VAULT, a private project of hers; she searches the ten ROSTER projects
// alone, a record that keeps every project it names; and she searches VAULT alone. Alice is a full
// member, so she sees each public ROSTER project, and a restricted member who sees one of them may
// see her as the caller of a search. Erin, an open member who sees every ROSTER project and not
// VAULT, reads the search of the ten alone and a total of 1. Frank, a restricted member whom each
// ROSTER project's access list names and VAULT's does not, reads the search of the ten alone and
// a total of 1 too, so his read holds out the other two for what they named, not for their
// caller. Neither reads the search of eleven, though each sees the ten projects its record keeps:
// it named VAULT as the search of VAULT did, whatever its record keeps of its filters. Alice reads
// all three.
func TestASearchRecordOfMoreProjectsThanItKeepsIsHeldToEveryProjectItNamed(t *testing.T) {
	t.Parallel()
	handler, database, deps, served := newRegisteredTestServer(t, testServerOptions{})
	ctx := context.Background()
	const erin, frank = "erin@example.com", "frank@example.com"
	var rosters []string
	for index := range 10 {
		rosters = append(rosters, fmt.Sprintf("ROSTER%d", index))
	}
	for _, key := range append(slices.Clone(rosters), "VAULT") {
		created := dispatchRequest(t, handler, http.MethodPost, "/api/v1/projects", map[string]string{"key": key, "name": key + " project"}, "alice")
		if created.Code != http.StatusCreated {
			t.Fatalf("create the project %s: status=%d body=%s", key, created.Code, created.Body.String())
		}
	}
	// The test server records alice as somebody who has signed in; she is seeded a full member here
	// all the same, since the rule that lets frank see her as a search's caller reads her kind.
	seedExec(t, database, "alice and erin, full members, and frank, a restricted member",
		`insert into people (email, member_kind) values ('alice', 'full'), ($1, 'full'), ($2, 'restricted')
		on conflict (email) do update set member_kind = excluded.member_kind`, erin, frank)
	tx, err := database.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin the access writes: %v", err)
	}
	defer tx.Rollback(ctx)
	by := model.Actor{Kind: "user", ID: "alice"}
	if _, _, err := access.SetOwner(ctx, tx, deps.Events, "VAULT", "alice", by); err != nil {
		t.Fatalf("give VAULT to alice: %v", err)
	}
	if _, _, err := access.SetVisibility(ctx, tx, deps.Events, "VAULT", model.ProjectPrivate, by); err != nil {
		t.Fatalf("make VAULT private: %v", err)
	}
	for _, key := range rosters {
		if _, _, err := access.AddPrincipal(ctx, tx, deps.Events, key, access.PrincipalPerson, frank, by); err != nil {
			t.Fatalf("name frank on %s's access list: %v", key, err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit the access writes: %v", err)
	}

	named := url.Values{"q": {"vaultkeeper"}, "project": append(slices.Clone(rosters), "VAULT")}
	ofEleven := searchIDOf(t, "alice's search of the ten ROSTER projects and VAULT",
		serveSearch(handler, searchAs("/api/v2/search-results?"+named.Encode(), "alice", "")))
	ten := url.Values{"q": {"vaultkeeper"}, "project": rosters}
	ofTen := searchIDOf(t, "alice's search of the ten ROSTER projects",
		serveSearch(handler, searchAs("/api/v2/search-results?"+ten.Encode(), "alice", "")))
	ofVault := searchIDOf(t, "alice's search of VAULT", serveSearch(handler, searchAs("/api/v2/search-results?q=vaultkeeper&project=VAULT", "alice", "")))
	served.detached.wait()
	now := time.Now().UTC()
	window := "/api/v2/search-records?" + url.Values{
		"from": {now.Add(-time.Hour).Format(time.RFC3339Nano)}, "to": {now.Add(time.Hour).Format(time.RFC3339Nano)}}.Encode()

	if answer := readSearchRecords(t, handler, window, erin); !slices.Equal(searchRecordIDs(answer), []string{ofTen}) ||
		answer.Total == nil || *answer.Total != 1 {
		t.Errorf("erin reads %v and a total of %s, want the search of the ten ROSTER projects (%s) alone and a total of 1, not the search of eleven projects (%s) nor the search of VAULT (%s)",
			searchRecordIDs(answer), searchRecordsTotal(answer), ofTen, ofEleven, ofVault)
	}
	if answer := readSearchRecords(t, handler, window, frank); !slices.Equal(searchRecordIDs(answer), []string{ofTen}) ||
		answer.Total == nil || *answer.Total != 1 {
		t.Errorf("frank reads %v and a total of %s, want the search of the ten ROSTER projects (%s) alone and a total of 1, not the search of eleven projects (%s), though he sees each of the ten its record keeps, nor the search of VAULT (%s)",
			searchRecordIDs(answer), searchRecordsTotal(answer), ofTen, ofEleven, ofVault)
	}
	if read := searchRecordIDs(readSearchRecords(t, handler, window, "alice")); !slices.Contains(read, ofEleven) ||
		!slices.Contains(read, ofTen) || !slices.Contains(read, ofVault) {
		t.Errorf("alice reads %v, want her search of eleven projects (%s), her search of the ten ROSTER projects (%s) and her search of VAULT (%s)",
			read, ofEleven, ofTen, ofVault)
	}
}

// A record's caller is the person its credential acts for, whatever the credential: a search made
// through a person's own agent token names that person as its caller id, as the request's line
// does (caller kind token), just as the person's search at a browser does (caller kind user). Dave,
// a restricted member on no project, searches ROSTER both ways. Carol, a restricted member whom
// ROSTER's access list names, may not see dave, so she reads neither record and a total of 0;
// alice, an open member, reads both.
func TestASearchRecordOfAPersonsAgentTokenIsHeldToThePersonRule(t *testing.T) {
	t.Parallel()
	handler, database, deps, served := newRegisteredTestServer(t, testServerOptions{})
	ctx := context.Background()
	const carol, dave = "carol@example.com", "dave@example.com"
	createInteractionIssue(t, handler, "ROSTER", "Fennelgate roster", "Notes on the roster.")
	seedExec(t, database, "carol and dave, restricted members",
		`insert into people (email, member_kind) values ($1, 'restricted'), ($2, 'restricted')`, carol, dave)
	tx, err := database.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin the access writes: %v", err)
	}
	defer tx.Rollback(ctx)
	if _, _, err := access.AddPrincipal(ctx, tx, deps.Events, "ROSTER", access.PrincipalPerson, carol, model.Actor{Kind: "user", ID: "alice"}); err != nil {
		t.Fatalf("name carol on ROSTER's access list: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit the access writes: %v", err)
	}
	token := mintPersonalToken(t, handler, dave, "dave's agent", nil)

	const target = "/api/v1/search?q=fennelgate&project=ROSTER"
	atBrowser := searchIDOf(t, "dave's search at his browser", serveSearch(handler, searchAs(target, dave, "")))
	throughToken := httptest.NewRequest(http.MethodGet, target, nil)
	throughToken.Header.Set("Authorization", "Bearer "+token.Token)
	ofToken := searchIDOf(t, "dave's search through his agent token", serveSearch(handler, throughToken))
	served.detached.wait()
	if record := oneSearchRecord(t, database, "id = $1::uuid", ofToken); record.CallerKind != accesslog.KindToken || record.CallerID != dave {
		t.Fatalf("dave's search through his agent token is recorded as caller %s %q, want %s %q", record.CallerKind, record.CallerID, accesslog.KindToken, dave)
	}
	now := time.Now().UTC()
	window := "/api/v2/search-records?" + url.Values{
		"from": {now.Add(-time.Hour).Format(time.RFC3339Nano)}, "to": {now.Add(time.Hour).Format(time.RFC3339Nano)}}.Encode()

	if answer := readSearchRecords(t, handler, window, carol); len(answer.Items) != 0 || answer.Total == nil || *answer.Total != 0 {
		t.Errorf("carol reads %v and a total of %s, want neither dave's search at his browser (%s) nor his search through his agent token (%s), and a total of 0",
			searchRecordIDs(answer), searchRecordsTotal(answer), atBrowser, ofToken)
	}
	if read := searchRecordIDs(readSearchRecords(t, handler, window, "alice")); !slices.Contains(read, atBrowser) || !slices.Contains(read, ofToken) {
		t.Errorf("alice reads %v, want dave's two searches (%s and %s)", read, atBrowser, ofToken)
	}
}

// A broker-issued token's search names as its caller the person the token acts for, and that
// person's rule holds it; a broker token that names no person, a fleet's service token, adds no
// rule. Dave, a restricted member on no project, searches ROSTER through a broker token acting for
// him, and a fleet searches ROSTER through its service token. Carol, a restricted member whom
// ROSTER's access list names, may not see dave, so she reads the fleet's search alone and a total
// of 1; alice, an open member, reads both.
func TestASearchRecordOfABrokerTokenIsHeldToThePersonRuleOfWhomItActsFor(t *testing.T) {
	t.Parallel()
	rig := newBrokerTokenRig(t)
	ctx := context.Background()
	const carol, dave = "carol@example.com", "dave@example.com"
	createInteractionIssue(t, rig.handler, "ROSTER", "Fennelgate roster", "Notes on the roster.")
	seedExec(t, rig.database, "carol and dave, restricted members",
		`insert into people (email, member_kind) values ($1, 'restricted'), ($2, 'restricted')`, carol, dave)
	tx, err := rig.database.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin the access writes: %v", err)
	}
	defer tx.Rollback(ctx)
	if _, _, err := access.AddPrincipal(ctx, tx, rig.deps.Events, "ROSTER", access.PrincipalPerson, carol, model.Actor{Kind: "user", ID: "alice"}); err != nil {
		t.Fatalf("name carol on ROSTER's access list: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit the access writes: %v", err)
	}
	davesMachine, fleet := newBrokerCaller(t), newBrokerCaller(t)
	actsForDave := personScopedTokenAnswer(davesMachine.jkt)
	actsForDave.Person = dave
	const davesToken, fleetsToken = "a-token-the-broker-issued-acting-for-dave", "a-token-the-broker-issued-for-a-fleet"
	rig.broker.Says(davesToken, actsForDave)
	rig.broker.Says(fleetsToken, serviceOnlyToken(fleet.jkt))

	const target = "/api/v1/search?q=fennelgate&project=ROSTER"
	ofDave := searchIDOf(t, "dave's search through a broker token", serveSearch(rig.handler, davesMachine.presenting(t, http.MethodGet, target, davesToken, nil)))
	ofFleet := searchIDOf(t, "the fleet's search through its service token", serveSearch(rig.handler, fleet.presenting(t, http.MethodGet, target, fleetsToken, nil)))
	rig.served.detached.wait()
	for id, want := range map[string]string{ofDave: dave, ofFleet: serviceLoginPrefix + brokerTestService} {
		if record := oneSearchRecord(t, rig.database, "id = $1::uuid", id); record.CallerKind != accesslog.KindBrokerToken || record.CallerID != want {
			t.Fatalf("search %s is recorded as caller %s %q, want %s %q", id, record.CallerKind, record.CallerID, accesslog.KindBrokerToken, want)
		}
	}
	now := time.Now().UTC()
	window := "/api/v2/search-records?" + url.Values{
		"from": {now.Add(-time.Hour).Format(time.RFC3339Nano)}, "to": {now.Add(time.Hour).Format(time.RFC3339Nano)}}.Encode()

	if answer := readSearchRecords(t, rig.handler, window, carol); !slices.Equal(searchRecordIDs(answer), []string{ofFleet}) ||
		answer.Total == nil || *answer.Total != 1 {
		t.Errorf("carol reads %v and a total of %s, want the fleet's search (%s) alone and a total of 1, not dave's (%s)",
			searchRecordIDs(answer), searchRecordsTotal(answer), ofFleet, ofDave)
	}
	if read := searchRecordIDs(readSearchRecords(t, rig.handler, window, "alice")); !slices.Contains(read, ofDave) || !slices.Contains(read, ofFleet) {
		t.Errorf("alice reads %v, want dave's search (%s) and the fleet's (%s)", read, ofDave, ofFleet)
	}
}

// requireSearchRecordItem fails t unless item, listed at rank, names hit ("<kind> <id>") with
// exactly the members shown, its address under dispatch:// and its owner a project and an issue,
// where the reader may see it (visible), and its rank alone where not. The issue named seenIssue
// is the one item whose address, owner and title the test knows by heart.
func requireSearchRecordItem(t *testing.T, what string, item map[string]json.RawMessage, rank int, hit string, visible bool, shown []string, seenIssue string) {
	t.Helper()
	var gotRank int
	if err := json.Unmarshal(item["rank"], &gotRank); err != nil || gotRank != rank {
		t.Errorf("%s names rank %s, want %d", what, item["rank"], rank)
	}
	if !visible {
		if got := memberNames(item); !slices.Equal(got, []string{"rank"}) {
			t.Errorf("%s (%s) is listed with %v, want its rank alone, with no kind, id, address or owner", what, hit, got)
		}
		return
	}
	if got := memberNames(item); !slices.Equal(got, shown) {
		t.Errorf("%s (%s) is listed with %v, want %v", what, hit, got, shown)
	}
	var shownItem struct {
		Kind  string `json:"kind"`
		ID    string `json:"id"`
		Ref   string `json:"ref"`
		Title string `json:"title"`
		Owner struct {
			Project  string  `json:"project"`
			IssueKey *string `json:"issue_key"`
		} `json:"owner"`
	}
	encoded, _ := json.Marshal(item)
	if err := json.Unmarshal(encoded, &shownItem); err != nil {
		t.Fatalf("decode %s: %v", what, err)
	}
	kind, id, _ := strings.Cut(hit, " ")
	project, _, _ := strings.Cut(id, "-")
	if shownItem.Kind != kind || shownItem.ID != id || !strings.HasPrefix(shownItem.Ref, "dispatch://") || shownItem.Title == "" ||
		shownItem.Owner.IssueKey == nil || shownItem.Owner.Project == "" {
		t.Errorf("%s names %+v, want %s %s with a dispatch:// address, a title and an owning project and issue", what, shownItem, kind, id)
	}
	if kind == "issue" && (shownItem.Ref != "dispatch://"+id || shownItem.Owner.Project != project || *shownItem.Owner.IssueKey != id) {
		t.Errorf("%s names %+v, want the address dispatch://%s and the owner %s, %s", what, shownItem, id, project, id)
	}
	if id == seenIssue && shownItem.Title != "Marrowquill harbour wall" {
		t.Errorf("%s is titled %q, want the issue's own title", what, shownItem.Title)
	}
}

// The route reads no record for a request that names no caller: GET /api/v1/search-records and
// its /api/v2 path, with no credential and with a bearer that is nobody's, are each 401 and
// answer no record's words.
func TestTheSearchRecordsRouteRefusesNoCredential(t *testing.T) {
	t.Parallel()
	handler, database, _, _ := newRegisteredTestServer(t, testServerOptions{})
	seedSearchRecords(t, database, seededSearchRecord{callerID: "alice"})
	for _, path := range []string{"/api/v1/search-records", "/api/v2/search-records"} {
		for name, bearer := range map[string]string{"no credential": "", "a bearer that is nobody's": "a-token-nobody-holds"} {
			t.Run(path+", "+name, func(t *testing.T) {
				request := newDispatchRequest(t, http.MethodGet, path, nil, "")
				if bearer != "" {
					request.Header.Set("Authorization", "Bearer "+bearer)
				}
				response := serveSearch(handler, request)
				if response.Code != http.StatusUnauthorized || strings.Contains(response.Body.String(), "seeded words") {
					t.Fatalf("GET %s with %s answered %d %s, want 401 and no record", path, name, response.Code, response.Body.String())
				}
			})
		}
	}
}
