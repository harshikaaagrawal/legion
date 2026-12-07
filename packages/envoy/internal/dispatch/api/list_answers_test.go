package api

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/pmdoc"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
)

// listReadOptions is how one read of a list is made: as the dashboard makes it (trees), as a
// browser makes it (gzip), holding a validator it was given (etag), and counted by a roundTrips
// when the test counts the statements the read runs (counted).
type listReadOptions struct {
	trees   bool
	gzip    bool
	etag    string
	counted bool
	timed   bool
}

// listRead is one GET of a list as alice under those options, answered however the server answers
// it: a test of a 304 asserts the status itself.
func listRead(t *testing.T, handler http.Handler, target string, options listReadOptions) *httptest.ResponseRecorder {
	t.Helper()
	ctx := context.Background()
	if options.counted {
		ctx = context.WithValue(ctx, countedRead{}, true)
	}
	request := httptest.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	request.Header.Set("X-Dispatch-User", "alice")
	if options.trees {
		request.Header.Set(displayTreesHeader, "1")
	}
	if options.gzip {
		request.Header.Set("Accept-Encoding", "gzip")
	}
	if options.etag != "" {
		request.Header.Set("If-None-Match", options.etag)
	}
	if options.timed {
		request.Header.Set(contracts.DispatchTimingHeader, "1")
	}
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	return response
}

// listETagOf is the validator of a list answered whole, which is what a reader holds to ask again
// with. It fails unless the answer is a 200 carrying a body and an ETag.
func listETagOf(t *testing.T, response *httptest.ResponseRecorder, what string) string {
	t.Helper()
	if response.Code != http.StatusOK {
		t.Fatalf("%s: status=%d body=%s, want 200", what, response.Code, response.Body.String())
	}
	if response.Body.Len() == 0 {
		t.Fatalf("%s carries no body", what)
	}
	etag := response.Header().Get("ETag")
	if etag == "" {
		t.Fatalf("%s carries no ETag", what)
	}
	return etag
}

// requireNotModified fails unless the answer is the 304 a reader holding etag is owed: that same
// ETag again, and not a byte of body.
func requireNotModified(t *testing.T, response *httptest.ResponseRecorder, etag, what string) {
	t.Helper()
	if response.Code != http.StatusNotModified {
		t.Fatalf("%s: status=%d body=%s, want 304", what, response.Code, response.Body.String())
	}
	if got := response.Header().Get("ETag"); got != etag {
		t.Errorf("%s: ETag = %q, want the %s it was asked with", what, got, etag)
	}
	if response.Body.Len() != 0 {
		t.Errorf("%s carries %d bytes of body, want none", what, response.Body.Len())
	}
}

// requireListVary fails unless the answer tells a cache that both the trees header and the
// accepted encoding choose its bytes, however many field lines it spells them over.
func requireListVary(t *testing.T, response *httptest.ResponseRecorder, what string) {
	t.Helper()
	named := map[string]bool{}
	for _, line := range response.Header().Values("Vary") {
		for _, field := range strings.Split(line, ",") {
			named[http.CanonicalHeaderKey(strings.TrimSpace(field))] = true
		}
	}
	for _, want := range []string{displayTreesHeader, "Accept-Encoding"} {
		if !named[http.CanonicalHeaderKey(want)] {
			t.Errorf("%s: Vary = %q, want %s named in it", what, response.Header().Values("Vary"), want)
		}
	}
}

// listTargets is one issue with comments comments on it and the two lists this file is about: its
// comment list and its activity feed, each read under an ETag and each keeping what it answered.
func listTargets(t *testing.T, handler http.Handler, project string, comments int) (key, commentList, activityFeed string) {
	t.Helper()
	key = issueWithComments(t, handler, project, comments)
	return key, "/api/v1/issues/" + key + "/comments", "/api/v1/issues/" + key + "/events"
}

// issueLastSeq is the issue's newest event sequence, which both lists' validators hash.
func issueLastSeq(t *testing.T, database *store.Store, key string) int {
	t.Helper()
	var lastSeq int
	if err := database.Pool.QueryRow(context.Background(),
		`select last_seq from issues where key = $1`, key).Scan(&lastSeq); err != nil {
		t.Fatalf("read %s's event sequence: %v", key, err)
	}
	return lastSeq
}

// An unchanged list answers a reader holding its own ETag a 304 with no body, and a reader holding
// a stale one the whole answer again, under the ETag it had all along. Both lists, both readings.
func TestAnUnchangedListAnswersNotModifiedToItsOwnETag(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	_, comments, feed := listTargets(t, handler, "ETAG", 3)
	for _, list := range []struct{ name, target string }{
		{"the comment list", comments},
		{"the activity feed", feed},
	} {
		for _, read := range []struct {
			name  string
			trees bool
		}{
			{"with trees", true},
			{"without trees", false},
		} {
			t.Run(list.name+" "+read.name, func(t *testing.T) {
				what := "GET " + list.target + " " + read.name
				first := listRead(t, handler, list.target, listReadOptions{trees: read.trees})
				etag := listETagOf(t, first, what)

				again := listRead(t, handler, list.target, listReadOptions{trees: read.trees, etag: etag})
				requireNotModified(t, again, etag, what+" holding its own ETag")

				stale := listRead(t, handler, list.target, listReadOptions{trees: read.trees, etag: `"a validator of another answer"`})
				if got := listETagOf(t, stale, what+" holding a stale ETag"); got != etag {
					t.Errorf("%s holding a stale ETag answers %s, want the %s the list stands at", what, got, etag)
				}
				if !bytes.Equal(stale.Body.Bytes(), first.Body.Bytes()) {
					t.Errorf("%s holding a stale ETag answers %d bytes, want the %d the whole answer carries",
						what, stale.Body.Len(), first.Body.Len())
				}
			})
		}
	}
}

func TestTimedCommentListGetsAFreshIDWhenNotModified(t *testing.T) {
	// Not parallel: captureLog swaps the default logger.
	handler := newTestHandler(t)
	_, comments, _ := listTargets(t, handler, "TIMED", 1)
	logged := captureLog(t)

	first := listRead(t, handler, comments, listReadOptions{timed: true})
	etag := listETagOf(t, first, comments)
	again := listRead(t, handler, comments, listReadOptions{timed: true, etag: etag})
	requireNotModified(t, again, etag, comments)

	lines := accessLines(t, logged)
	if len(lines) != 2 {
		t.Fatalf("two requests wrote %d access-log lines: %v", len(lines), lines)
	}
	ids := [2]string{}
	for i, response := range []*httptest.ResponseRecorder{first, again} {
		result := response.Result()
		values := result.Header.Values(contracts.DispatchTimingIDHeader)
		defer result.Body.Close()
		if len(values) != 1 {
			t.Fatalf("status %d timing headers = %q, want one", response.Code, values)
		}
		id, err := uuid.Parse(values[0])
		if err != nil || id.Version() != 4 || id.String() != values[0] {
			t.Fatalf("status %d timing ID %q is not a canonical v4 UUID", response.Code, values[0])
		}
		ids[i] = values[0]
		fields := strings.Fields(lines[i])
		if !slices.Contains(fields, fmt.Sprintf("status=%d", response.Code)) ||
			!slices.Contains(fields, "request_id="+ids[i]) {
			t.Errorf("status %d timing ID %q does not match access-log line: %s", response.Code, ids[i], lines[i])
		}
	}
	if ids[0] == ids[1] {
		t.Errorf("304 reused the 200 timing ID %q", ids[0])
	}
}

// Both lists tell every cache between a browser and Dispatch that the trees header and the
// accepted encoding each choose their bytes, on the answer and on the 304 that revalidates it: a
// 304 that named neither would let a cache hand a caller the answer written for the other.
func TestBothListsVaryOnTheTreesHeaderAndTheAcceptedEncoding(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	_, comments, feed := listTargets(t, handler, "VARY", 2)
	for _, target := range []string{comments, feed} {
		answered := listRead(t, handler, target, listReadOptions{trees: true})
		etag := listETagOf(t, answered, "GET "+target)
		requireListVary(t, answered, "the 200 of GET "+target)

		notModified := listRead(t, handler, target, listReadOptions{trees: true, etag: etag})
		requireNotModified(t, notModified, etag, "GET "+target+" holding its own ETag")
		requireListVary(t, notModified, "the 304 of GET "+target)
	}
}

// An edited comment moves the comment list's ETag and the answer carries the new wording: the
// negative control of a warm read that is served from what was kept.
func TestAnEditedCommentChangesTheCommentListsETag(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	issue := createInteractionIssue(t, handler, "EDITL", "An edited comment", "A spec")
	comment := createReferenceAPIComment(t, handler, issue.Key, "The **first** wording of this comment.")
	target := "/api/v1/issues/" + issue.Key + "/comments"

	first := listRead(t, handler, target, listReadOptions{trees: true})
	etag := listETagOf(t, first, "GET "+target)

	const edited = "The **second** wording, which the list has to answer."
	requireEdit(t, "edit the comment", editCommentAs(t, handler, comment.ID, edited, nil, nil))

	again := listRead(t, handler, target, listReadOptions{trees: true, etag: etag})
	what := "GET " + target + " after the edit, holding the ETag from before it"
	if got := listETagOf(t, again, what); got == etag {
		t.Fatalf("%s answers the same ETag %s, so a reader of the edited comment would be told nothing changed", what, etag)
	}
	requireAnsweredTree(t, again, "0.body_tree", edited)
}

// A delivery attempt opened on a mentioned comment moves the comment list's ETag although it
// appends no event and leaves the issue's last_seq where it was. This is the case the strong
// validator exists for: an ETag over that column would answer 304 to a reader whose list now
// shows an attempt it has never seen.
func TestANewDeliveryAttemptChangesTheCommentListsETagWithNoEventAppended(t *testing.T) {
	t.Parallel()
	handler, database := newTestHandlerWithStore(t)
	issue := createInteractionIssue(t, handler, "DLVRL", "A delivery attempt", "A spec")
	comment := createReferenceAPIComment(t, handler, issue.Key, "A comment a session is to be told about.")
	target := "/api/v1/issues/" + issue.Key + "/comments"

	first := listRead(t, handler, target, listReadOptions{trees: true})
	etag := listETagOf(t, first, "GET "+target)
	before := issueLastSeq(t, database, issue.Key)

	// The row a claim leaves behind, written as the delivery's own transactions write it: pending,
	// claimed, and with no event of its own (comment_delivery.go).
	if _, err := database.Pool.Exec(context.Background(), `
		insert into comment_deliveries (comment_id, target, attempt, delivery, session_id, state, claimed_at)
		values ($1, 'session:s1', 1, 'steer', 's1', 'pending', now())
	`, comment.ID); err != nil {
		t.Fatalf("open the delivery attempt: %v", err)
	}
	if after := issueLastSeq(t, database, issue.Key); after != before {
		t.Fatalf("the issue's last_seq moved from %d to %d; this case needs a write that appends no event", before, after)
	}

	again := listRead(t, handler, target, listReadOptions{trees: true, etag: etag})
	what := "GET " + target + " after the attempt was opened, holding the ETag from before it"
	if got := listETagOf(t, again, what); got == etag {
		t.Fatalf("%s answers the same ETag %s though the list now carries a delivery attempt", what, etag)
	}
	if _, held := valueAt(t, again, "0.deliveries.0"); !held {
		t.Errorf("the answer carries no delivery attempt:\n\t%s", again.Body.String())
	}
}

// A deploy that reads markdown differently moves both validators, however the answers themselves
// come out: the display parser version is hashed into each, so no ETag the build before it gave is
// matched by this one.
func TestADeployOfANewDisplayParserVersionChangesBothListETags(t *testing.T) {
	// Not parallel: it moves the process's display parser version
	// (pmdoc.SetDisplayTreeVersionForTest).
	handler := newTestHandler(t)
	_, comments, feed := listTargets(t, handler, "PRSRL", 2)
	for _, list := range []struct{ name, target string }{
		{"the comment list", comments},
		{"the activity feed", feed},
	} {
		t.Run(list.name, func(t *testing.T) {
			before := listETagOf(t, listRead(t, handler, list.target, listReadOptions{trees: true}), "GET "+list.target)

			restore := pmdoc.SetDisplayTreeVersionForTest(pmdoc.DisplayTreeVersion + 1)
			defer restore()
			answered := listRead(t, handler, list.target, listReadOptions{trees: true, etag: before})
			what := fmt.Sprintf("GET %s at display parser version %d", list.target, pmdoc.DisplayTreeVersionNow())
			if got := listETagOf(t, answered, what); got == before {
				t.Errorf("%s answers the ETag %s the version before it gave", what, before)
			}
		})
	}
}

// The feed's validator covers the query that chooses its page: two pages of one issue never share
// an ETag, and a reader holding one page's validator is answered the whole of another.
func TestTheActivityFeedsETagChangesWithItsPagingQuery(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	_, _, feed := listTargets(t, handler, "PAGEL", 3)
	etags := map[string]string{}
	for _, query := range []string{"", "?limit=1", "?limit=2", "?order=desc", "?after=1", "?ids=1"} {
		what := "GET " + feed + query
		etag := listETagOf(t, listRead(t, handler, feed+query, listReadOptions{trees: true}), what)
		for earlier, held := range etags {
			if held == etag {
				t.Errorf("%s answers the ETag of GET %s (%s): its paging query is not in the validator",
					what, feed+earlier, etag)
			}
		}
		etags[query] = etag
	}
	crossed := listRead(t, handler, feed+"?limit=1", listReadOptions{trees: true, etag: etags[""]})
	if crossed.Code != http.StatusOK {
		t.Errorf("GET %s?limit=1 holding the whole feed's ETag: status=%d, want 200", feed, crossed.Code)
	}
}

// A caller that asks for the display trees and one that sends no header never share a validator,
// for either list: the reading is hashed into the ETag, so neither can be answered 304 against the
// other's.
func TestATreesRequestAndOneWithoutNeverShareAListETag(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	_, comments, feed := listTargets(t, handler, "TREEL", 2)
	for _, list := range []struct{ name, target string }{
		{"the comment list", comments},
		{"the activity feed", feed},
	} {
		t.Run(list.name, func(t *testing.T) {
			with := listETagOf(t, listRead(t, handler, list.target, listReadOptions{trees: true}), "GET "+list.target+" with trees")
			without := listETagOf(t, listRead(t, handler, list.target, listReadOptions{}), "GET "+list.target+" without trees")
			if with == without {
				t.Fatalf("%s answers one ETag %s for both readings", list.name, with)
			}
			crossed := listRead(t, handler, list.target, listReadOptions{etag: with})
			if crossed.Code != http.StatusOK {
				t.Errorf("GET %s without trees, holding the trees reading's ETag: status=%d, want 200",
					list.target, crossed.Code)
			}
		})
	}
}

// An issue with no comments answers the same bytes to both readings, and still answers an ETag of
// its own to each: this is the list a validator over the bytes alone would hand to the wrong
// caller, which is why the reading is hashed in beside them.
func TestAnEmptyCommentListAnswersOneETagPerReading(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	issue := createInteractionIssue(t, handler, "EMPTYL", "No comments at all", "A spec")
	target := "/api/v1/issues/" + issue.Key + "/comments"

	with := listRead(t, handler, target, listReadOptions{trees: true})
	without := listRead(t, handler, target, listReadOptions{})
	withETag := listETagOf(t, with, "GET "+target+" with trees")
	withoutETag := listETagOf(t, without, "GET "+target+" without trees")
	if !bytes.Equal(with.Body.Bytes(), without.Body.Bytes()) {
		t.Fatalf("an empty comment list answers %q with trees and %q without; this case needs the one answer",
			with.Body.String(), without.Body.String())
	}
	if withETag == withoutETag {
		t.Errorf("both readings of the empty comment list answer the ETag %s", withETag)
	}
}

// A second read of an unchanged list is written from what the first read kept. Each is answered
// before its rows are read at all - the feed from the issue's event sequence, the comment list
// from its watermark (answerCommentList) - so no statement of either touches the table its answer
// is built from, and both are written without encoding or compressing anything again.
func TestASecondReadOfEachListIsAnsweredFromTheKeptBytes(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	counter := &roundTrips{}
	traced := &store.Store{Pool: storetest.Traced(t, database.Pool, counter, nil)}
	handler, _, _, served := newRegisteredTestServer(t, testServerOptions{
		store: traced,
		// The caller's identity is resolved on the untraced pool, so the count is the read's own
		// statements and not the sign-in lookup every request makes.
		identity: headerIdentity(database),
		// A settlement of the issue's spec is database work of its own on the same pool; a delay no
		// test run reaches keeps it out of the count.
		settle: time.Hour,
	})
	_, comments, feed := listTargets(t, handler, "WARML", 5)
	for _, list := range []struct{ name, target, forbidden string }{
		{"the comment list", comments, "from comments"},
		{"the activity feed", feed, "from events"},
	} {
		t.Run(list.name, func(t *testing.T) {
			first := listRead(t, handler, list.target, listReadOptions{trees: true})
			etag := listETagOf(t, first, "the first read of "+list.target)

			answered := served.listAnswers.answered()
			counter.take()
			second := listRead(t, handler, list.target, listReadOptions{trees: true, counted: true})
			counted := counter.take()

			if got := listETagOf(t, second, "the second read of "+list.target); got != etag {
				t.Fatalf("the second read of %s answers %s, want the %s the first gave", list.target, got, etag)
			}
			if !bytes.Equal(second.Body.Bytes(), first.Body.Bytes()) {
				t.Errorf("the second read of %s answers %d bytes, want the %d the first answered",
					list.target, second.Body.Len(), first.Body.Len())
			}
			if written := served.listAnswers.answered() - answered; written != 1 {
				t.Errorf("the cache wrote %d answers over the second read of %s, want the one it kept:\n%s",
					written, list.target, strings.Join(roundTripLines(counted), "\n"))
			}
			if list.forbidden == "" {
				return
			}
			for _, statement := range counted {
				if strings.Contains(statement, list.forbidden) {
					t.Errorf("the second read of %s ran %q, want an answer written without reading the page:\n%s",
						list.target, statement, strings.Join(roundTripLines(counted), "\n"))
				}
			}
		})
	}
}

// A warm read that takes gzip is written the kept compressed bytes: one gzip stream, not two, and
// what it decodes to is the JSON the same read is answered without the header. Serving the
// compressed form is why these answers set their own Content-Encoding, which is what keeps the
// compression layer from compressing them a second time (list_answers.go).
func TestAWarmGzipReadOfAListIsCompressedOnce(t *testing.T) {
	t.Parallel()
	handler, _, _, served := newRegisteredTestServer(t, testServerOptions{})
	_, comments, feed := listTargets(t, handler, "GZWARM", 6)
	for _, list := range []struct{ name, target string }{
		{"the comment list", comments},
		{"the activity feed", feed},
	} {
		t.Run(list.name, func(t *testing.T) {
			plain := listRead(t, handler, list.target, listReadOptions{trees: true})
			listETagOf(t, plain, "GET "+list.target+" taking no encoding")
			if plain.Body.Len() <= compressibleMinimum {
				t.Fatalf("%s answers %d bytes, which is under the %d this case has to be above",
					list.name, plain.Body.Len(), compressibleMinimum)
			}

			first := listRead(t, handler, list.target, listReadOptions{trees: true, gzip: true})
			etag := listETagOf(t, first, "GET "+list.target+" taking gzip")
			if got := first.Header().Get("Content-Encoding"); got != compressedEncoding {
				t.Fatalf("GET %s taking gzip: Content-Encoding = %q, want %q", list.target, got, compressedEncoding)
			}

			answered := served.listAnswers.answered()
			second := listRead(t, handler, list.target, listReadOptions{trees: true, gzip: true, etag: `"a validator of another answer"`})
			if got := listETagOf(t, second, "the second gzip read of "+list.target); got != etag {
				t.Fatalf("the second gzip read of %s answers %s, want the %s the first gave", list.target, got, etag)
			}
			if written := served.listAnswers.answered() - answered; written != 1 {
				t.Errorf("the cache wrote %d answers over the second gzip read of %s, want the one it kept", written, list.target)
			}
			if got := second.Header().Get("Content-Encoding"); got != compressedEncoding {
				t.Errorf("the second gzip read of %s: Content-Encoding = %q, want %q", list.target, got, compressedEncoding)
			}
			if !bytes.Equal(second.Body.Bytes(), first.Body.Bytes()) {
				t.Errorf("the second gzip read of %s answers %d bytes, want the %d the first answered",
					list.target, second.Body.Len(), first.Body.Len())
			}
			if decoded := gunzip(t, second.Body.Bytes()); !bytes.Equal(decoded, plain.Body.Bytes()) {
				t.Errorf("the kept gzip answer of %s decodes to %d bytes, want the %d the same read answers without the header",
					list.target, len(decoded), plain.Body.Len())
			}
		})
	}
}

// emptyIssuesAsAScenarioResetDoes leaves the database as the browser harness leaves it between
// scenarios (packages/dispatch/e2e/seed.ts): every issue and everything keyed to one is gone, and
// each project numbers from 1 again, so the issues of what follows take the keys of what came
// before. comment_watermarks is not emptied here for the same reason the reset does not empty it:
// it carries no foreign key into anything the reset names, so nothing reaches it (migration
// 20261106020619).
func emptyIssuesAsAScenarioResetDoes(t *testing.T, database *store.Store) {
	t.Helper()
	for _, statement := range []string{
		`truncate table issues cascade`,
		`update projects set next_number = 1`,
	} {
		if _, err := database.Pool.Exec(context.Background(), statement); err != nil {
			t.Fatalf("empty the issues (%s): %v", statement, err)
		}
	}
}

// A key a new issue takes from an old one is never answered either of the old issue's lists.
// Both validators stand on counters a new issue of the key can reach again: the feed's on
// issues.last_seq, a counter of the issue row that starts again with it, and the comment list's
// on that and on the list's watermark, which a new issue with no comment keeps at the old count
// and a database restored under a running server starts again. So two issues of one key, each
// with one comment over a watermark that started again, stand at one sequence and one count and
// would otherwise be given one ETag: the second issue's reader would be answered 304, or
// written the bytes this server kept for the first. The issue's created_at is hashed in beside
// the counters so neither can happen, which is what the browser harness needs of it - it empties
// `issues` and restarts each project's numbering between scenarios, under a server process that
// keeps running - and what a database restored under a running server needs of it. The /api/v2
// lists that answer for the two are held to the same, so a client that moves off /api/v1 keeps it.
func TestANewIssueUnderARecycledKeyIsNeverAnsweredTheOldIssuesLists(t *testing.T) {
	t.Parallel()
	// A settlement of the first issue's spec writes to the tables the reset below empties, and a
	// delay no test run reaches keeps the two apart, as it does in the harness (quiesceDocuments).
	handler, database, _, _ := newRegisteredTestServer(t, testServerOptions{settle: time.Hour})
	first := createInteractionIssue(t, handler, "RECYCL", "The first issue of this key", "")
	createReferenceAPIComment(t, handler, first.Key, "A comment on the first issue")
	// was is a text only the first issue's answer holds, and is a text only the second's holds.
	lists := []struct{ name, target, was, is string }{
		{"comment list", commentListOf(first.Key), "A comment on the first issue", "A comment on the second issue"},
		{"activity feed", "/api/v1/issues/" + first.Key + "/events", "The first issue of this key", "The second issue of this key"},
		{"/api/v2 comment list", "/api/v2/issues/" + first.Key + "/comments", "A comment on the first issue", "A comment on the second issue"},
		{"/api/v2 activity feed", "/api/v2/issues/" + first.Key + "/events", "The first issue of this key", "The second issue of this key"},
	}
	beforeETags := make([]string, len(lists))
	for i, list := range lists {
		before := listRead(t, handler, list.target, listReadOptions{trees: true})
		beforeETags[i] = listETagOf(t, before, "the first issue's "+list.name)
		if !strings.Contains(before.Body.String(), list.was) {
			t.Fatalf("the first issue's %s answers %s, want %q in it", list.name, before.Body.String(), list.was)
		}
	}
	beforeSeq := issueLastSeq(t, database, first.Key)
	beforeCount := commentWatermark(t, database, first.Key)

	emptyIssuesAsAScenarioResetDoes(t, database)
	// The comment list's counter starts again too, as a database restored under a running server
	// starts it: the browser harness's reset does not empty comment_watermarks, which no foreign
	// key reaches (migration 20261106020619), but a restore takes it back to the count the backup
	// held, and an empty one holds none. Emptied, it stands where the new issue's own comment puts
	// it, the count the first issue's list was read at.
	if _, err := database.Pool.Exec(context.Background(), `truncate table comment_watermarks`); err != nil {
		t.Fatalf("empty the comment lists' counters: %v", err)
	}

	created := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]string{
		"project": "RECYCL", "title": "The second issue of this key", "spec": "",
	}, "alice")
	if created.Code != http.StatusCreated {
		t.Fatalf("create the second issue: status=%d body=%s", created.Code, created.Body.String())
	}
	second := decodeBody[struct {
		Key string `json:"key"`
	}](t, created)
	if second.Key != first.Key {
		t.Fatalf("the second issue is %s, want the %s the first had: this case needs the key back", second.Key, first.Key)
	}
	createReferenceAPIComment(t, handler, second.Key, "A comment on the second issue")
	if seq := issueLastSeq(t, database, second.Key); seq != beforeSeq {
		t.Fatalf("the two issues of %s stand at sequences %d and %d: this case needs the one sequence",
			first.Key, beforeSeq, seq)
	}
	if count := commentWatermark(t, database, second.Key); count != beforeCount {
		t.Fatalf("the two comment lists of %s stand at counts %d and %d: this case needs the one count",
			first.Key, beforeCount, count)
	}

	for i, list := range lists {
		t.Run(list.name, func(t *testing.T) {
			after := listRead(t, handler, list.target, listReadOptions{trees: true})
			afterETag := listETagOf(t, after, "the second issue's "+list.name)
			if afterETag == beforeETags[i] {
				t.Errorf("both issues of %s answer the %s ETag %s", first.Key, list.name, afterETag)
			}
			if body := after.Body.String(); !strings.Contains(body, list.is) || strings.Contains(body, list.was) {
				t.Errorf("the %s of %s answers %s, want the one of the issue that holds the key now: %q in it and %q not",
					list.name, first.Key, body, list.is, list.was)
			}

			holding := listRead(t, handler, list.target, listReadOptions{trees: true, etag: beforeETags[i]})
			if got := listETagOf(t, holding, "the "+list.name+" read holding the first issue's ETag"); got != afterETag {
				t.Fatalf("a reader holding the first issue's validator is answered %s, want the %s the %s stands at",
					got, afterETag, list.name)
			}
			if !bytes.Equal(holding.Body.Bytes(), after.Body.Bytes()) {
				t.Errorf("a reader holding the first issue's validator is answered %d bytes, want the %d the %s carries",
					holding.Body.Len(), after.Body.Len(), list.name)
			}
		})
	}
}

// Two builds never share a list validator, however alike the data under them. A deploy can
// change what these lists carry without moving the display parser version - a new field, a
// shaper that fills one it filled wrongly - and the browser revalidates with the body it holds,
// so an ETag that named only the data would answer every open tab 304 against the build before
// this one, and the two builds of a rolling deploy would give one validator for two answers.
//
// The two builds are two servers, each handed the commit it was built from (Deps.BuildCommit),
// on the one database: the rows they answer are the same rows, so the only thing that can part
// their validators is the build.
func TestTwoBuildsNeverShareAListValidator(t *testing.T) {
	t.Parallel()
	before, database, _, _ := newRegisteredTestServer(t, testServerOptions{buildCommit: strings.Repeat("a", 40)})
	_, comments, feed := listTargets(t, before, "BUILDL", 2)
	after, _, _ := newTestServer(t, testServerOptions{store: database, buildCommit: strings.Repeat("b", 40)})
	for _, list := range []struct{ name, target string }{
		{"the comment list", comments},
		{"the activity feed", feed},
	} {
		t.Run(list.name, func(t *testing.T) {
			first := listRead(t, before, list.target, listReadOptions{trees: true})
			given := listETagOf(t, first, "GET "+list.target)

			answered := listRead(t, after, list.target, listReadOptions{trees: true, etag: given})
			what := "GET " + list.target + " from the build after it"
			if got := listETagOf(t, answered, what); got == given {
				t.Errorf("%s answers the ETag %s the build before it gave", what, given)
			}
			if !bytes.Equal(answered.Body.Bytes(), first.Body.Bytes()) {
				t.Errorf("%s answers %d bytes, want the %d of the same data the build before it answered",
					what, answered.Body.Len(), first.Body.Len())
			}
		})
	}
}

// A kept answer is charged what the entry really holds: the whole buffer handed over, the bytes
// of the key's own strings and a fixed cost for the entry. The owner in that key is the path the
// caller spelled, which it chooses and can make as long as it likes, so an answer of a few bytes
// under a key of a megabyte costs the megabyte and a bounded number of them evicts. Charged the
// answer's length alone, 64 MiB of bound would hold 22 million such entries and the keys alone
// would fill the pod.
func TestAKeptListAnswerIsChargedTheKeyAndTheBufferItHolds(t *testing.T) {
	t.Parallel()
	cache := newListAnswerCache()
	const ownerBytes = 1 << 20
	body := make(listAnswerBytes, 3, 4096)
	key := listAnswerKey{route: eventFeedRoute, owner: strings.Repeat("k", ownerBytes), etag: `"a validator"`}

	cache.keep(key, body)
	want := int64(cap(body)+ownerBytes+len(key.route)+len(key.etag)) + listAnswerEntryBytes
	if held := cache.Held(); held != want {
		t.Fatalf("a %d-byte answer under a %d-byte key is charged %d bytes, want the %d the entry holds",
			len(body), ownerBytes, held, want)
	}

	// Enough of them to pass the bound: the first is evicted rather than kept beside the rest,
	// and what the cache counts never passes what it promises to hold.
	for i := range int(listAnswerCacheBytes/want) + 1 {
		next := key
		next.owner = fmt.Sprintf("%s-%d", key.owner, i)
		cache.keep(next, body)
		if held := cache.Held(); held > listAnswerCacheBytes {
			t.Fatalf("after %d answers under keys of %d bytes the cache is charged %d, over its %d bound",
				i+2, ownerBytes, held, int64(listAnswerCacheBytes))
		}
	}
	if _, held := cache.Get(key); held {
		t.Error("the first answer was kept though the keys that followed it passed the cache's whole bound")
	}
}

// A list of an owner no row holds is answered the empty list, as both routes have always
// answered one, and nothing of it is kept. The key would be the owner exactly as the request
// spelled it, so a signed-in caller asking for one made-up key after another - each as long as a
// URL may be - would otherwise fill this cache with empty lists under keys of its own choosing.
func TestAListOfAnOwnerNoRowHoldsKeepsNothing(t *testing.T) {
	t.Parallel()
	handler, _, _, served := newRegisteredTestServer(t, testServerOptions{})
	missing := "NOSUCH-" + strings.Repeat("k", 4096)
	for _, list := range []struct{ name, target string }{
		{"the comment list", "/api/v1/issues/" + missing + "/comments"},
		{"the activity feed", "/api/v1/issues/" + missing + "/events"},
	} {
		t.Run(list.name, func(t *testing.T) {
			before := served.listAnswers.Held()
			answered := listRead(t, handler, list.target, listReadOptions{trees: true})
			listETagOf(t, answered, "GET "+list.target)
			if body := strings.TrimSpace(answered.Body.String()); body != "[]" {
				t.Fatalf("GET %s answers %q, want the empty list this case is about", list.target, body)
			}
			if held := served.listAnswers.Held(); held != before {
				t.Errorf("GET %s left the cache charged %d bytes, want the %d it held before: nothing of an owner with no row is kept",
					list.target, held, before)
			}
		})
	}
}
