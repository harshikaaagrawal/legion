package api

import (
	"net/http"
	"strings"
	"testing"

	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
)

// Each read of asks - the three lists, GET /api/v2/asks, GET /api/v2/issues/{key}/asks and GET
// /api/v2/artifacts/{id}/asks, and the read of one ask, GET /api/v2/asks/{id} - looks its caller up
// once a request: the route resolves the caller at its gate and reads the rows as that caller
// (completeAsksV2), rather than resolve it a second time for the rows. The caller signs in with a
// session cookie, as a person at the dashboard does, and its identity reads the session on the
// pool the counter traces (shotSignIn), so each lookup is one of the request's own statements;
// the round-trip tests of the issue read resolve their caller on the untraced pool instead
// (tracedIssueReadOptions). A lookup is the statement that holds actorReadText. The document and
// the ask are named by their whole ids, which the prefix layer resolves no caller for
// (resolveIDPrefixes).
func TestEachAskReadLooksItsCallerUpOnceARequest(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	counter := &roundTrips{}
	traced := &store.Store{Pool: storetest.Traced(t, database.Pool, counter, nil)}
	cookies, cookie := shotSignIn(t, database, traced)
	handler, _, _, served := newRegisteredTestServer(t, testServerOptions{store: traced, identity: cookies})
	asPerson := asShotPerson(t, handler, cookie)
	issue := createInteractionIssue(t, asPerson, "ASKLOOK", "The asked issue", "A spec.\n")
	opened := sessionRequest(t, handler, http.MethodPost, "/api/v1/issues/"+issue.Key+"/asks", map[string]any{
		"question": "Which way first?", "actor": sessionActor(),
	})
	if opened.Code != http.StatusCreated {
		t.Fatalf("open the issue's ask: status=%d body=%s", opened.Code, opened.Body.String())
	}
	ask := decodeBody[model.Ask](t, opened).ID
	// GET /api/v2/artifacts/{id}/asks lists a project document's asks alone: an issue's document
	// is refused 400 ARTIFACT_LINKED.
	document := createProjectDocument(t, asPerson, "ASKLOOK", "Runbook", "# Runbook\n")
	onDocument := sessionRequest(t, handler, http.MethodPost, "/api/v1/artifacts/"+document.ID+"/asks", map[string]any{
		"question": "Which step first?", "actor": sessionActor(),
	})
	if onDocument.Code != http.StatusCreated {
		t.Fatalf("open the document's ask: status=%d body=%s", onDocument.Code, onDocument.Body.String())
	}

	// A list answers its total and no id, and the read of one ask its id and no total, so each
	// read's answer is held to both.
	for _, read := range []struct {
		route, target string
		// total is how many asks the read lists, id the ask it reads, and which says what they are.
		total int
		id    string
		which string
	}{
		{route: "GET /api/v2/asks", target: "/api/v2/asks", total: 2, which: "both open asks, the issue's and the document's"},
		{route: "GET /api/v2/issues/{key}/asks", target: "/api/v2/issues/" + issue.Key + "/asks", total: 1, which: "the ask opened on " + issue.Key},
		{route: "GET /api/v2/artifacts/{id}/asks", target: "/api/v2/artifacts/" + document.ID + "/asks", total: 1, which: "the ask opened on the document"},
		{route: "GET /api/v2/asks/{id}", target: "/api/v2/asks/" + ask, id: ask, which: "the ask opened on " + issue.Key},
	} {
		t.Run(read.route, func(t *testing.T) {
			counter.takeBatched()
			response := countedGet(t, asPerson, read.target)
			// Work the read detached runs on a context of the request's, so its statements are
			// the read's own: they are counted once it has ended.
			served.detached.wait()
			trips, batched := counter.takeBatched()
			if response.Code != http.StatusOK {
				t.Fatalf("%s: status=%d body=%s", read.route, response.Code, response.Body.String())
			}
			answer := decodeBody[struct {
				Total int    `json:"total"`
				ID    string `json:"id"`
			}](t, response)
			if answer.Total != read.total || answer.ID != read.id {
				t.Fatalf("%s answered total %d and id %q, want %d and %q, %s: %s",
					read.route, answer.Total, answer.ID, read.total, read.id, read.which, response.Body.String())
			}
			// A batch is one round trip of the statements it holds (roundTrips), so the
			// statements are the round trips but each batch, and every statement a batch held.
			statements := len(batched)
			for _, trip := range trips {
				if !strings.HasPrefix(trip, "batch of ") {
					statements++
				}
			}
			lookups := countStatements(trips, actorReadText) + countStatements(batched, actorReadText)
			t.Logf("%s sent %d statements in %d round trips, %d of them a lookup of its caller's session",
				read.route, statements, len(trips), lookups)
			if lookups != 1 {
				t.Errorf("%s looked its caller's session up %d times, want once:\n%s",
					read.route, lookups, strings.Join(roundTripLines(trips), "\n"))
			}
		})
	}
}
