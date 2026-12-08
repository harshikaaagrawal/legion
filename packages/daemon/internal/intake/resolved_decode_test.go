package intake

//ci:reads packages/daemon/internal/dispatch/testdata/resolved/* TestEveryDispatchReadDecodesEachPriorityField reads the listing and detail bodies through ../dispatch/testdata/resolved

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/sjawhar/legion/daemon/internal/dispatch"
	"github.com/sjawhar/legion/daemon/internal/record"
)

// testdata/dispatch-resolved/acme-1549-after-0.json is real Dispatch events: the answer of one GET
// of an issue's event log, read on 2026-11-25 with the deployment's Dispatch token from a Dispatch
// release that sends `priority` and no `resolved_priority`, <KEY> being the issue's key in that
// deployment:
//
//	curl -sS -H @<(printf 'Authorization: Bearer %s' "$(< "$DISPATCH_TOKEN_FILE")") "$DISPATCH_URL/api/v1/issues/<KEY>/events?after=0&limit=4"
//
// This repository is public, so the answer went through the filter of status_change_test.go's
// header before it was kept, with `resolved_priority` and `priority_from` added to the keys it
// keeps of each payload (it keeps `changed` already), which this release does not send, and with
// each actor cut to its kind and id: these events' actors also name the email of the session's
// owner and the machine and directory the session ran in.
//
//	jq 'map(.actor |= {kind, id} | .payload |= with_entries(select(.key | IN("key", "project",
//	  "number", "parent", "ancestors", "status", "changed", "closed_at", "last_seq", "labels",
//	  "blocked_by", "rank", "priority", "claim", "created_at", "updated_at", "id", "issue_key",
//	  "artifact_id", "name", "resolved_priority", "priority_from"))))'
//
// Then, in every string, the project's key became the neutral ACME, as AGENTS.md asks, so each
// issue keeps its number, and the two sessions that wrote the events became
// 00000000-0000-7000-8000-000000000001 and 00000000-0000-7000-8000-000000000002; every other value
// is as the filter left it, and the file was then formatted with `bunx biome format --write`.
//
// The other files there were captured on 2026-11-27 from a Dispatch stack of
// dispatch://INFRA-5793, which sends `resolved_priority` and `priority_from` beside `priority` on
// the issue of every issue event: packages/dispatch's `bun e2e/harness-up.ts`, read with the
// command above, DISPATCH_URL being its server and DISPATCH_TOKEN_FILE holding its shared token.
// resolved-<v>.json is the log of ACME-12, the issue whose listing row, detail read and status
// write's answer are internal/dispatch's testdata/resolved files named resolved-<v> (the projects,
// the issues and the writes are in the header of internal/dispatch's resolved_test.go), read at
// after=0&limit=4 once its four writes were made and before any other write: the stack's alice
// filed it and moved it to todo, the daemon's own write under the shared token, naming the
// session legion-daemon:<P>, moved it to in_progress, and a write under the shared token naming
// the session 00000000-0000-7000-8000-000000000003 closed it. resolved-only.json is the two
// updates J3 appended on ACME-13, filed after ACME-12 under ACME-7 and moved to todo by alice, in
// a pair of projects where OTHER-5 stood at its own priority 2: alice set OTHER-5's priority to 0,
// then detached ACME-7 from OTHER-5, and the two updates were read at after=2&limit=2. Each answer
// went through the filter above; then, in every string, the stack's two project keys became ACME
// and OTHER as in internal/dispatch's resolved_test.go (CAPTURE became ACME for
// resolved-only.json, whose other project was OTHER), so each issue keeps its number; every other
// value is as the stack sent it, alice and the two sessions included, and the files were then
// formatted with `bunx biome format --write`.
//
// write-id.json was captured on 2026-12-07 from a Dispatch built from the change that adds the
// marked status write, POST /api/v2/issues/{key}/status-writes, which stores its caller's UUID as
// `write_id` on the write's own issue event: `go build ./cmd/dispatch` in
// packages/envoy, run on a Postgres database of its own with
// DISPATCH_IDENTITY=header:X-Dispatch-User and DISPATCH_IDENTITY_HEADER_TRUSTED=1, URL being its
// server. As alice, it created the project ACME and the issue ACME-1, which stood in triage at
// sequence 1, made the marked write at that sequence, a PATCH of another status and a comment, and
// read the log:
//
//	curl -sS -H 'X-Dispatch-User: alice' -H 'Content-Type: application/json' -X POST -d '{"key":"ACME","name":"Acme"}' "$URL/api/v1/projects"
//	curl -sS -H 'X-Dispatch-User: alice' -H 'Content-Type: application/json' -X POST -d '{"project":"ACME","title":"Marked status write"}' "$URL/api/v1/issues"
//	curl -sS -H 'X-Dispatch-User: alice' -H 'Content-Type: application/json' -X POST -d '{"status":"todo","expected_sequence":1,"write_id":"d9e0bd5c-a681-40bf-9f41-f18232c0e366"}' "$URL/api/v2/issues/ACME-1/status-writes"
//	curl -sS -H 'X-Dispatch-User: alice' -H 'Content-Type: application/json' -X PATCH -d '{"status":"in_progress"}' "$URL/api/v1/issues/ACME-1"
//	curl -sS -H 'X-Dispatch-User: alice' -H 'Content-Type: application/json' -X POST -d '{"body":"Work on the change starts."}' "$URL/api/v1/issues/ACME-1/comments"
//	curl -sS -H 'X-Dispatch-User: alice' "$URL/api/v1/issues/ACME-1/events?after=0&limit=20"
//
// The answer's events from the first write on, sequences 2 to 4, went through the filter above with
// `write_id` added to the keys it keeps of each payload; every other value is as the server sent
// it, and the file was then formatted with `bunx biome format --write`.
const dispatchResolvedDir = "testdata/dispatch-resolved"

// resolvedHTTPDir holds the HTTP bodies of the listing and the detail read (internal/dispatch's
// testdata/resolved).
const resolvedHTTPDir = "../dispatch/testdata/resolved"

// fromAbove is the issue an inherited priority of the captured files comes from: an issue above
// the child in another project.
const fromAbove = "OTHER-5"

// resolvedLogs is each captured issue log of testdata/dispatch-resolved but the resolved-only
// updates (resolved-only.json), with the priority every event of it carries: the issue's own and
// the one Dispatch resolves it to.
var resolvedLogs = []struct {
	file     string
	own      record.Priority
	resolved record.Resolved
}{
	{file: "resolved-0.json", resolved: record.Resolved{Priority: record.P0, From: fromAbove, Known: true}},
	{file: "resolved-1.json", resolved: record.Resolved{Priority: record.P1, From: fromAbove, Known: true}},
	{file: "resolved-2.json", resolved: record.Resolved{Priority: record.P2, From: fromAbove, Known: true}},
	{file: "resolved-3.json", resolved: record.Resolved{Priority: record.P3, From: fromAbove, Known: true}},
	{file: "resolved-null.json", resolved: record.Resolved{Known: true}},
	{file: "resolved-own.json", own: record.P2, resolved: record.Resolved{Priority: record.P2, Known: true}},
}

// resolvedEventLog is the event log testdata/dispatch-resolved/<name> holds, one raw event for each
// element, as dispatch.Client.EventsAfter hands the events to its caller.
func resolvedEventLog(t *testing.T, name string) []json.RawMessage {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dispatchResolvedDir, name))
	if err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	var events []json.RawMessage
	if err := json.Unmarshal(data, &events); err != nil {
		t.Fatalf("decode %s: %v", name, err)
	}
	return events
}

// eventType is the type of raw, an event of a log.
func eventType(t *testing.T, raw json.RawMessage) string {
	t.Helper()
	var event struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(raw, &event); err != nil {
		t.Fatalf("read the type of %s: %v", raw, err)
	}
	return event.Type
}

// decodeIssueEvent is raw, an issue event of project ACME, through the decoder the boot catch-up
// and the live consumer share (DecodeDispatchEvent), which must read it whole.
func decodeIssueEvent(t *testing.T, raw []byte) DispatchIssue {
	t.Helper()
	issue, unread := decodeIssueEventNoting(t, raw)
	if len(unread) != 0 {
		t.Fatalf("decode %s: unread %q", raw, unread)
	}
	return issue
}

// decodeIssueEventNoting is raw through DecodeDispatchEvent as decodeIssueEvent reads it, with the
// notes of the values the decoder named in unread rather than read.
func decodeIssueEventNoting(t *testing.T, raw []byte) (DispatchIssue, []string) {
	t.Helper()
	var event struct {
		IssueKey string `json:"issue_key"`
	}
	if err := json.Unmarshal(raw, &event); err != nil {
		t.Fatalf("read the issue of %s: %v", raw, err)
	}
	fact, unread, err := DecodeDispatchEvent("ACME", event.IssueKey, raw)
	if err != nil {
		t.Fatalf("decode %s: %v", raw, err)
	}
	issue, ok := fact.(DispatchIssue)
	if !ok {
		t.Fatalf("%s decoded to %#v, want a Dispatch issue", raw, fact)
	}
	return issue, unread
}

// priorityWords is priority as a failure names it: P0 to P3, or none.
func priorityWords(priority record.Priority) string {
	if name := priority.String(); name != "" {
		return name
	}
	return "none"
}

// resolvedWords is resolved as a failure names it, an unknown one and a known none apart.
func resolvedWords(resolved record.Resolved) string {
	if !resolved.Known {
		return "unknown"
	}
	return fmt.Sprintf("%s from %q", priorityWords(resolved.Priority), resolved.From)
}

// withFields is the JSON object raw with each key of set written as its value, a nil value
// leaving the key out.
func withFields(t *testing.T, raw []byte, set map[string]json.RawMessage) []byte {
	t.Helper()
	var object map[string]json.RawMessage
	if err := json.Unmarshal(raw, &object); err != nil {
		t.Fatalf("read %s as an object: %v", raw, err)
	}
	for key, value := range set {
		if value == nil {
			delete(object, key)
			continue
		}
		object[key] = value
	}
	changed, err := json.Marshal(object)
	if err != nil {
		t.Fatal(err)
	}
	return changed
}

// withPayloadFields is raw, an event, with set written on its payload, the issue the event carries.
func withPayloadFields(t *testing.T, raw []byte, set map[string]json.RawMessage) []byte {
	t.Helper()
	var event map[string]json.RawMessage
	if err := json.Unmarshal(raw, &event); err != nil {
		t.Fatalf("read %s as an event: %v", raw, err)
	}
	return withFields(t, raw, map[string]json.RawMessage{"payload": withFields(t, event["payload"], set)})
}

// withRowFields is body, a listing of one row, with set written on that row.
func withRowFields(t *testing.T, body []byte, set map[string]json.RawMessage) []byte {
	t.Helper()
	var rows []json.RawMessage
	if err := json.Unmarshal(body, &rows); err != nil || len(rows) != 1 {
		t.Fatalf("the listing body holds %d rows (%v), want one", len(rows), err)
	}
	listing, err := json.Marshal([]json.RawMessage{withFields(t, rows[0], set)})
	if err != nil {
		t.Fatal(err)
	}
	return listing
}

// readHTTPBody is internal/dispatch's testdata/resolved/<name>.
func readHTTPBody(t *testing.T, name string) []byte {
	t.Helper()
	body, err := os.ReadFile(filepath.Join(resolvedHTTPDir, name))
	if err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	return body
}

// servedBy is a client of a stand-in Dispatch that answers every request with body: IssueRow's row
// read among them, GET /api/v2/issues/{key}?exclude=artifacts, the read it makes first.
func servedBy(t *testing.T, body []byte) *dispatch.HTTPClient {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	}))
	t.Cleanup(server.Close)
	return dispatch.New(server.URL, dispatch.BearerTransport("dispatch-test-token", nil))
}

// listedFact is the fact the boot's reconcile makes of body, a listing Dispatch serves: the real
// client's read (dispatch.HTTPClient.ListIssues) of its one row, made a fact (ListedIssue).
func listedFact(t *testing.T, body []byte) DispatchIssue {
	t.Helper()
	issues, err := servedBy(t, body).ListIssues(context.Background(), "ACME", nil)
	if err != nil || len(issues) != 1 {
		t.Fatalf("list the issues: %d issues, %v; want the one row", len(issues), err)
	}
	return ListedIssue(issues[0])
}

// detailFact is the fact a read of the issue makes of body, an issue Dispatch serves: the real
// client's read (dispatch.HTTPClient.IssueRow), made a fact (ObservedIssue).
func detailFact(t *testing.T, body []byte) DispatchIssue {
	t.Helper()
	var served struct {
		Key string `json:"key"`
	}
	if err := json.Unmarshal(body, &served); err != nil {
		t.Fatalf("read the key of %s: %v", body, err)
	}
	issue, err := servedBy(t, body).IssueRow(context.Background(), served.Key)
	if err != nil {
		t.Fatalf("get %s: %v", served.Key, err)
	}
	return ObservedIssue(issue)
}

// Each read Dispatch serves decodes each priority field: an issue event (DecodeDispatchEvent), a
// boot-listing row (the real client's ListIssues through ListedIssue) and a row read (IssueRow
// through ObservedIssue), each with every own priority of 0 to 3 and null and every resolved
// priority of 0 to 3, null and missing. A missing `resolved_priority` is unknown and a present null
// a known none, never the other way round, and a present `priority_from` is kept. A resolved level
// Dispatch never writes, 9, on the listing and the row read is a known none. Each row is a
// captured file of the resolved shape with its priority fields written as the row says. The
// older capture, whose own priority is unset, makes from each read a fact whose record would not
// start outside the cap.
func TestEveryDispatchReadDecodesEachPriorityField(t *testing.T) {
	t.Parallel()
	owns := []struct {
		raw  json.RawMessage
		want record.Priority
	}{
		{json.RawMessage(`0`), record.P0}, {json.RawMessage(`1`), record.P1}, {json.RawMessage(`2`), record.P2},
		{json.RawMessage(`3`), record.P3}, {json.RawMessage(`null`), record.NoPriority},
	}
	resolveds := []struct {
		name string
		// level and from are `resolved_priority` and `priority_from` as the read carries them,
		// nil for a field it leaves out.
		level, from json.RawMessage
		want        record.Resolved
	}{
		{"P0", json.RawMessage(`0`), json.RawMessage(`"OTHER-5"`), record.Resolved{Priority: record.P0, From: fromAbove, Known: true}},
		{"P1", json.RawMessage(`1`), json.RawMessage(`"OTHER-5"`), record.Resolved{Priority: record.P1, From: fromAbove, Known: true}},
		{"P2", json.RawMessage(`2`), json.RawMessage(`"OTHER-5"`), record.Resolved{Priority: record.P2, From: fromAbove, Known: true}},
		{"P3", json.RawMessage(`3`), json.RawMessage(`"OTHER-5"`), record.Resolved{Priority: record.P3, From: fromAbove, Known: true}},
		{"null", json.RawMessage(`null`), json.RawMessage(`null`), record.Resolved{Known: true}},
		{"missing", nil, nil, record.Resolved{}},
	}
	event := resolvedEventLog(t, "resolved-0.json")[1]
	listing := readHTTPBody(t, "listing-resolved-0.json")
	detail := readHTTPBody(t, "detail-resolved-0.json")
	check := func(t *testing.T, read string, got DispatchIssue, own record.Priority, resolved record.Resolved) {
		t.Helper()
		if got.Priority != own || got.Resolved != resolved {
			t.Errorf("the %s decoded to own %s and resolved %s, want own %s and resolved %s", read, priorityWords(got.Priority), resolvedWords(got.Resolved),
				priorityWords(own), resolvedWords(resolved))
		}
	}
	for _, own := range owns {
		for _, resolved := range resolveds {
			t.Run(fmt.Sprintf("own %s, resolved %s", own.raw, resolved.name), func(t *testing.T) {
				set := map[string]json.RawMessage{"priority": own.raw, "resolved_priority": resolved.level, "priority_from": resolved.from}
				check(t, "issue event", decodeIssueEvent(t, withPayloadFields(t, event, set)), own.want, resolved.want)
				check(t, "listing row", listedFact(t, withRowFields(t, listing, set)), own.want, resolved.want)
				check(t, "detail read", detailFact(t, withFields(t, detail, set)), own.want, resolved.want)
			})
		}
	}
	t.Run("a resolved level Dispatch never writes", func(t *testing.T) {
		set := map[string]json.RawMessage{"resolved_priority": json.RawMessage(`9`)}
		none := record.Resolved{From: fromAbove, Known: true}
		check(t, "listing row", listedFact(t, withRowFields(t, listing, set)), record.NoPriority, none)
		check(t, "detail read", detailFact(t, withFields(t, detail, set)), record.NoPriority, none)
	})
	// An issue event names a value it cannot read in unread, under the field that carried it,
	// rather than refusing the event: a resolved level Dispatch never writes is no priority, named
	// as `resolved_priority`, never as `priority`, the issue's own field; and a `priority_from`
	// that is no issue key is no issue, as on the listing and the detail read, since the state
	// serves it as an issue key. An empty `priority_from` is no issue, with no note.
	for _, tc := range []struct {
		name  string
		level string
		from  string
		want  record.Resolved
		// note is the start of the one note unread holds, empty for none.
		note string
	}{
		{name: "a resolved level Dispatch never writes, on an issue event", level: `9`, from: `"OTHER-5"`,
			want: record.Resolved{From: fromAbove, Known: true}, note: "resolved_priority 9 is no level Dispatch writes"},
		{name: "a resolved level that is no integer, on an issue event", level: `"high"`, from: `"OTHER-5"`,
			want: record.Resolved{From: fromAbove, Known: true}, note: `resolved_priority "high" is not a priority`},
		{name: "a priority_from that is no issue key", level: `0`, from: `"not a key"`,
			want: record.Resolved{Priority: record.P0, Known: true}, note: `priority_from "not a key" is no issue key`},
		{name: "an empty priority_from", level: `0`, from: `""`, want: record.Resolved{Priority: record.P0, Known: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			set := map[string]json.RawMessage{"priority": json.RawMessage(`null`),
				"resolved_priority": json.RawMessage(tc.level), "priority_from": json.RawMessage(tc.from)}
			got, unread := decodeIssueEventNoting(t, withPayloadFields(t, event, set))
			check(t, "issue event", got, record.NoPriority, tc.want)
			if tc.note == "" && len(unread) != 0 || tc.note != "" && (len(unread) != 1 || !strings.HasPrefix(unread[0], tc.note)) {
				t.Errorf("the issue event's unread notes are %q, want one starting %q, or none where that is empty", unread, tc.note)
			}
			if tc.level == `0` {
				check(t, "listing row", listedFact(t, withRowFields(t, listing, set)), record.NoPriority, tc.want)
				check(t, "detail read", detailFact(t, withFields(t, detail, set)), record.NoPriority, tc.want)
			}
		})
	}
	t.Run("the older capture", func(t *testing.T) {
		facts := map[string]DispatchIssue{
			"listing row": listedFact(t, readHTTPBody(t, "listing-acme-1549.json")),
			"detail read": detailFact(t, readHTTPBody(t, "detail-acme-1549.json")),
		}
		for _, raw := range resolvedEventLog(t, "acme-1549-after-0.json") {
			if typ := eventType(t, raw); isIssueEvent(typ) {
				facts[typ] = decodeIssueEvent(t, raw)
			}
		}
		for read, fact := range facts {
			check(t, read, fact, record.NoPriority, record.Resolved{})
			if (record.Issue{Priority: fact.Priority, Resolved: fact.Resolved}).StartsNow() {
				t.Errorf("the %s of an issue with no priority of its own, from a Dispatch that resolves none, makes a record that starts outside the cap", read)
			}
		}
	})
}

// Every type of issue event the decoder takes (issueEventTypes) carries the resolved shape in
// each captured log: each log holds an event of each type, and each such event decodes to the
// log's own and resolved priority. A type added to the list fails here until each log holds one.
// The updates Dispatch appends on an issue whose resolved priority an issue above it changed (J3),
// which it sends with notify false, decode the same way and as an update of the resolved priority
// alone.
func TestEveryIssueEventKindTheDaemonAdmitsFromCarriesTheResolvedShape(t *testing.T) {
	t.Parallel()
	for _, log := range resolvedLogs {
		events := resolvedEventLog(t, log.file)
		for _, typ := range issueEventTypes {
			rows := 0
			for _, raw := range events {
				if eventType(t, raw) != typ {
					continue
				}
				rows++
				fact := decodeIssueEvent(t, raw)
				if fact.Type != typ || fact.Priority != log.own || fact.Resolved != log.resolved {
					t.Errorf("%s's %s decoded to type %s, own %s, resolved %s; want own %s, resolved %s", log.file, typ, fact.Type,
						priorityWords(fact.Priority), resolvedWords(fact.Resolved), priorityWords(log.own), resolvedWords(log.resolved))
				}
			}
			if rows == 0 {
				t.Errorf("%s holds no %s event: the decoder takes %s as an issue event (issueEventTypes), so each log of the resolved shape holds one", log.file, typ, typ)
			}
		}
	}
	updates := resolvedEventLog(t, "resolved-only.json")
	want := []record.Resolved{{Priority: record.P0, From: fromAbove, Known: true}, {Known: true}}
	if len(updates) != len(want) {
		t.Fatalf("resolved-only.json holds %d updates, want %d", len(updates), len(want))
	}
	for i, raw := range updates {
		var sent struct {
			Notify *bool `json:"notify"`
		}
		if err := json.Unmarshal(raw, &sent); err != nil || sent.Notify == nil || *sent.Notify {
			t.Fatalf("update %d of resolved-only.json is sent with notify %v (%v), want false as J3's events are", i, sent.Notify, err)
		}
		fact := decodeIssueEvent(t, raw)
		if fact.Type != "issue.updated" || fact.Priority != record.NoPriority || fact.Resolved != want[i] || !fact.ResolvedOnly {
			t.Errorf("update %d decoded to type %s, own %s, resolved %s, resolved only %t; want issue.updated, own none, resolved %s, resolved only",
				i, fact.Type, priorityWords(fact.Priority), resolvedWords(fact.Resolved), fact.ResolvedOnly, resolvedWords(want[i]))
		}
	}
}

// An update changed only the priority Dispatch resolves the issue to, and no work of the issue's
// own, exactly when its `changed` names something and every name is `resolved_priority` or
// `priority_from`: a list absent or empty says nothing changed, and is no such update. Each row is
// the first resolved-only update with its `changed` written as the row says.
func TestTheChangedListDecidesAResolvedOnlyUpdate(t *testing.T) {
	t.Parallel()
	update := resolvedEventLog(t, "resolved-only.json")[0]
	for _, tc := range []struct {
		name    string
		changed json.RawMessage
		want    bool
	}{
		{name: "no changed list", changed: nil, want: false},
		{name: "an empty list", changed: json.RawMessage(`[]`), want: false},
		{name: "the resolved priority", changed: json.RawMessage(`["resolved_priority"]`), want: true},
		{name: "the issue it comes from", changed: json.RawMessage(`["priority_from"]`), want: true},
		{name: "both", changed: json.RawMessage(`["resolved_priority","priority_from"]`), want: true},
		{name: "both and the title", changed: json.RawMessage(`["resolved_priority","priority_from","title"]`), want: false},
		{name: "the title", changed: json.RawMessage(`["title"]`), want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fact := decodeIssueEvent(t, withPayloadFields(t, update, map[string]json.RawMessage{"changed": tc.changed}))
			if fact.ResolvedOnly != tc.want {
				t.Errorf("changed %s decoded as resolved only %t, want %t", tc.changed, fact.ResolvedOnly, tc.want)
			}
			if want := (record.Resolved{Priority: record.P0, From: fromAbove, Known: true}); fact.Resolved != want {
				t.Errorf("changed %s decoded the resolved priority as %s, want %s whatever the list says", tc.changed, resolvedWords(fact.Resolved), resolvedWords(want))
			}
		})
	}
}

// An issue event of a Dispatch release that resolves no priority carries no `resolved_priority`,
// and each type the decoder takes (issueEventTypes) decodes to an unknown resolved priority, never
// a present none, from the captured log; the issue, with no priority of its own, would not start
// outside the cap.
func TestAnOlderDispatchsEventHasUnknownResolvedPriority(t *testing.T) {
	t.Parallel()
	events := resolvedEventLog(t, "acme-1549-after-0.json")
	for _, typ := range issueEventTypes {
		rows := 0
		for _, raw := range events {
			if eventType(t, raw) != typ {
				continue
			}
			rows++
			fact := decodeIssueEvent(t, raw)
			if fact.Resolved != (record.Resolved{}) || fact.Priority != record.NoPriority {
				t.Errorf("the captured %s decoded to own %s and resolved %s, want own none and an unknown resolved priority", typ,
					priorityWords(fact.Priority), resolvedWords(fact.Resolved))
			}
			if (record.Issue{Priority: fact.Priority, Resolved: fact.Resolved}).StartsNow() {
				t.Errorf("the captured %s makes a record that starts outside the cap", typ)
			}
		}
		if rows == 0 {
			t.Errorf("the captured log holds no %s event: the decoder takes %s as an issue event (issueEventTypes), so the older shape needs one", typ, typ)
		}
	}
}

// Dispatch's issue events carry `due_date` on their issue: the day
// the issue is due, `YYYY-MM-DD`, or null for none. The daemon reads nothing of it: the decoder the
// boot catch-up and the live consumer share (DecodeDispatchEvent) reads an issue event's payload
// with encoding/json into a struct that names no such member, and encoding/json skips a member its
// type does not name. So every issue event of each type the decoder takes (issueEventTypes), in the
// captured log of the older shape (acme-1549-after-0.json) and of the resolved shape
// (resolved-0.json), decodes with `due_date` a day, and with it null, to the same fact as without
// it, and with no unread note. A decoder that kept the member would read the day apart from its
// absence, and fail here.
func TestAnIssuePayloadWithADueDateDecodesAsWithoutIt(t *testing.T) {
	t.Parallel()
	for _, file := range []string{"acme-1549-after-0.json", "resolved-0.json"} {
		decoded := map[string]int{}
		for _, raw := range resolvedEventLog(t, file) {
			typ := eventType(t, raw)
			if !isIssueEvent(typ) {
				continue
			}
			decoded[typ]++
			without := decodeIssueEvent(t, withPayloadFields(t, raw, map[string]json.RawMessage{"due_date": nil}))
			for _, day := range []json.RawMessage{json.RawMessage(`"2026-12-03"`), json.RawMessage(`null`)} {
				if got := decodeIssueEvent(t, withPayloadFields(t, raw, map[string]json.RawMessage{"due_date": day})); !reflect.DeepEqual(got, without) {
					t.Errorf("%s's %s with due_date %s decoded to %+v, want %+v as without the member", file, typ, day, got, without)
				}
			}
		}
		for _, typ := range issueEventTypes {
			if decoded[typ] == 0 {
				t.Errorf("%s holds no %s event: the decoder takes %s as an issue event (issueEventTypes), so each log read here holds one", file, typ, typ)
			}
		}
	}
}
