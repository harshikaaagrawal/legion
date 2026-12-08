package dispatch

import (
	"context"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
)

// markedWriteID is the UUID of the marked status writes below.
const markedWriteID = "0193a5c2-7d4e-7f10-9b2c-3d4e5f6a7b8c"

// idempotencyKeyPattern is the contracts' IDEMPOTENCY_KEY_PATTERN
// (packages/contracts/src/dispatch-api-limits.ts): every key Dispatch takes, whose length the
// generated IdempotencyKeyMax bounds.
var idempotencyKeyPattern = regexp.MustCompile(`^[A-Za-z0-9._:-]+$`)

// markedRequest is one request a stand-in Dispatch took: its method, its path, its content type,
// its Idempotency-Key and its body.
type markedRequest struct {
	method, path, contentType, key, body string
}

// The marked status write is POST /api/v2/issues/{key}/status-writes with the body {status,
// expected_sequence, write_id, actor}, fenced on the sequence of the caller's read, under the key
// legion:status-write:<write_id>:<read_seq>:<key_round>, and it reads Dispatch's answer as the
// keyed layer's: the issue the write left where the answer names the key back. The same request
// goes again under the same key and bytes; a request at another sequence, or in another round, goes
// under a key of its own. The longest key the store's values can make is within Dispatch's bound
// and pattern.
func TestTheMarkedStatusWriteSendsItsUUIDKeyedOnItsReadSequence(t *testing.T) {
	t.Parallel()
	// Each request the stand-in takes is handed over on made, which the test reads after each call.
	made := make(chan markedRequest, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read the body of %s %s: %v", r.Method, r.URL.EscapedPath(), err)
		}
		key := r.Header.Get(IdempotencyKeyHeader)
		made <- markedRequest{method: r.Method, path: r.URL.EscapedPath(), contentType: r.Header.Get("Content-Type"),
			key: key, body: string(body)}
		// Dispatch's keyed layer names a keyed request's key back.
		w.Header().Set(IdempotencyKeyHeader, key)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"key":"ACME-1","status":"todo","last_seq":13}`)
	}))
	defer server.Close()
	client := New(server.URL, BearerTransport(dispatchToken, nil))
	read := Issue{Key: "ACME-1", Status: "testing", LastSeq: 12}

	written, err := client.SetStatusMarked(context.Background(), read, "todo", markedWriteID, 2)
	if err != nil || VerdictOf(err) != Landed || written.Key != "ACME-1" || written.Status != "todo" || written.LastSeq != 13 {
		t.Fatalf("the marked write = %#v, %v; want ACME-1 at todo at sequence 13, landed", written, err)
	}
	want := markedRequest{
		method: http.MethodPost, path: "/api/v2/issues/ACME-1/status-writes", contentType: "application/json",
		key:  "legion:status-write:" + markedWriteID + ":12:2",
		body: `{"status":"todo","expected_sequence":12,"write_id":"` + markedWriteID + `","actor":{"kind":"session","id":"legion-daemon:ACME"}}`,
	}
	if sent := <-made; sent != want {
		t.Fatalf("the marked write sent %+v, want %+v", sent, want)
	}

	if _, err := client.SetStatusMarked(context.Background(), read, "todo", markedWriteID, 2); err != nil {
		t.Fatalf("the same marked write again: %v", err)
	}
	if sent := <-made; sent != want {
		t.Fatalf("the same marked write sent again %+v, want %+v: one request goes under one key and one body", sent, want)
	}
	for _, tc := range []struct {
		name  string
		seq   int64
		round int
		key   string
	}{
		{name: "at another sequence", seq: 14, round: 2, key: "legion:status-write:" + markedWriteID + ":14:2"},
		{name: "in another round", seq: 12, round: 3, key: "legion:status-write:" + markedWriteID + ":12:3"},
	} {
		read := Issue{Key: "ACME-1", Status: "testing", LastSeq: tc.seq}
		if _, err := client.SetStatusMarked(context.Background(), read, "todo", markedWriteID, tc.round); err != nil {
			t.Fatalf("the marked write %s: %v", tc.name, err)
		}
		if sent := <-made; sent.key != tc.key || !strings.Contains(sent.body, `"write_id":"`+markedWriteID+`"`) {
			t.Errorf("the marked write %s went under %q with %s, want the key %q and the same write_id", tc.name, sent.key, sent.body, tc.key)
		}
	}

	// The store holds a sequence in a bigint and a round in an integer.
	if longest := statusWriteKey(markedWriteID, math.MaxInt64, math.MaxInt32); len(longest) > 87 || len(longest) > IdempotencyKeyMax ||
		!idempotencyKeyPattern.MatchString(longest) {
		t.Errorf("the longest marked write key %q has %d characters, want at most 87, within %d, of the contracts' pattern",
			longest, len(longest), IdempotencyKeyMax)
	}
}

// Dispatch's router answers a path it does not serve under /api/v2 with its own code, NO_ROUTE, and
// production Dispatch, which does not serve the marked status write, answered it so
// (testdata/issue-row/no-route-status-writes-v2.json; its README says how it was read). The client
// reads that answer as NoRouteAtV2 by its code alone. A handler's 404, of an issue Dispatch does not
// hold at /api/v2 (issue-not-found.json) or at /api/v1 (not-found-v1.json, whose code NOT_FOUND is
// also the /api/v1 router's), is not.
func TestTheRoutersAnswerToTheMarkedStatusWriteIsNoRoute(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		file    string
		noRoute bool
	}{
		{file: "no-route-status-writes-v2.json", noRoute: true},
		{file: "issue-not-found.json"},
		{file: "not-found-v1.json"},
	} {
		t.Run(tc.file, func(t *testing.T) {
			t.Parallel()
			answer := issueRowFixture(t, http.StatusNotFound, tc.file)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", answer.contentType)
				w.WriteHeader(answer.status)
				_, _ = io.WriteString(w, answer.body)
			}))
			defer server.Close()
			client := New(server.URL, BearerTransport(dispatchToken, nil))

			_, err := client.SetStatusMarked(context.Background(), Issue{Key: "ACME-1", Status: "testing", LastSeq: 12}, "todo", markedWriteID, 0)
			if err == nil {
				t.Fatalf("the marked write answered %s succeeded, want its 404", tc.file)
			}
			if got := NoRouteAtV2(err); got != tc.noRoute {
				t.Fatalf("NoRouteAtV2 of the answer %s (%v) = %v, want %v", tc.file, err, got, tc.noRoute)
			}
		})
	}
}
