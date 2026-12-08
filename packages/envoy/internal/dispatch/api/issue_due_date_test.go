package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/sjawhar/envoy/internal/dispatch/asof"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/testwait"
)

// dueDateField reads the JSON `due_date` member from a raw JSON object, distinguishing absence,
// JSON null, and a string value.
func dueDateField(t *testing.T, raw map[string]json.RawMessage, context string) (value *string, present bool) {
	t.Helper()
	member, ok := raw["due_date"]
	if !ok {
		return nil, false
	}
	if string(member) == "null" {
		return nil, true
	}
	var day string
	if err := json.Unmarshal(member, &day); err != nil {
		t.Fatalf("%s: due_date = %s is neither a string nor null: %v", context, string(member), err)
	}
	return &day, true
}

func formatDueDate(v *string) string {
	if v == nil {
		return "null"
	}
	return `"` + *v + `"`
}

func assertDueDateMember(t *testing.T, raw map[string]json.RawMessage, want *string, context string) {
	t.Helper()
	got, present := dueDateField(t, raw, context)
	if !present {
		t.Fatalf("%s: response omits due_date; want %s", context, formatDueDate(want))
	}
	if !stringPointersEqual(got, want) {
		t.Fatalf("%s: due_date = %s, want %s", context, formatDueDate(got), formatDueDate(want))
	}
}

type dueDateEvent struct {
	Seq     int                        `json:"seq"`
	Type    string                     `json:"type"`
	Payload map[string]json.RawMessage `json:"payload"`
}

func (e dueDateEvent) changed(t *testing.T) []string {
	t.Helper()
	raw, ok := e.Payload["changed"]
	if !ok {
		return nil
	}
	var fields []string
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatalf("decode event seq=%d changed=%s: %v", e.Seq, string(raw), err)
	}
	return fields
}

func readDueDateEvents(t *testing.T, handler http.Handler, key string) []dueDateEvent {
	t.Helper()
	response := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues/"+key+"/events", nil, "alice")
	if response.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/issues/%s/events: status=%d body=%s", key, response.Code, response.Body.String())
	}
	return decodeBody[[]dueDateEvent](t, response)
}

// TestAnIssueCreateTakesADueDate holds POST /api/v1/issues and POST /api/v2/issues to taking a
// day, an explicit null, or no due_date member; answering the day or null as JSON on create and
// read; and recording due_date in issue.created's changed only when a day was set.
func TestAnIssueCreateTakesADueDate(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	createTestProject(t, handler, "ACME")

	for _, version := range []string{"v1", "v2"} {
		t.Run(version, func(t *testing.T) {
			cases := []struct {
				name        string
				body        map[string]any
				want        *string
				wantChanged bool
			}{
				{
					name:        "day",
					body:        map[string]any{"project": "ACME", "title": version + " with day", "due_date": "2026-12-03", "force": true},
					want:        new("2026-12-03"),
					wantChanged: true,
				},
				{
					name:        "explicit null",
					body:        map[string]any{"project": "ACME", "title": version + " with null", "due_date": nil, "force": true},
					want:        nil,
					wantChanged: false,
				},
				{
					name:        "absent",
					body:        map[string]any{"project": "ACME", "title": version + " absent", "force": true},
					want:        nil,
					wantChanged: false,
				},
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					createResp := dispatchRequest(t, handler, http.MethodPost, "/api/"+version+"/issues", tc.body, "alice")
					if createResp.Code != http.StatusCreated {
						t.Fatalf("POST /api/%s/issues (%s): status=%d body=%s", version, tc.name, createResp.Code, createResp.Body.String())
					}
					createdRaw := decodeBody[map[string]json.RawMessage](t, createResp)
					assertDueDateMember(t, createdRaw, tc.want, "create "+version+" "+tc.name)
					var key string
					if err := json.Unmarshal(createdRaw["key"], &key); err != nil {
						t.Fatalf("decode key: %v", err)
					}

					readResp := dispatchRequest(t, handler, http.MethodGet, "/api/"+version+"/issues/"+key, nil, "alice")
					if readResp.Code != http.StatusOK {
						t.Fatalf("GET /api/%s/issues/%s: status=%d body=%s", version, key, readResp.Code, readResp.Body.String())
					}
					assertDueDateMember(t, decodeBody[map[string]json.RawMessage](t, readResp), tc.want, "read "+version+" "+tc.name)

					events := readDueDateEvents(t, handler, key)
					var createdEvent *dueDateEvent
					for i := range events {
						if events[i].Type == "issue.created" {
							createdEvent = &events[i]
							break
						}
					}
					if createdEvent == nil {
						t.Fatalf("%s has no issue.created event", key)
					}
					assertDueDateMember(t, createdEvent.Payload, tc.want, "issue.created payload "+version+" "+tc.name)
					hasChanged := slices.Contains(createdEvent.changed(t), "due_date")
					if hasChanged != tc.wantChanged {
						t.Fatalf("issue.created changed = %v, want due_date present=%v", createdEvent.changed(t), tc.wantChanged)
					}
				})
			}
		})
	}
}

// TestAPatchSetsChangesAndClearsTheDueDate holds PATCH /api/v1/issues/{key} and PATCH
// /api/v2/issues/{key} to setting, changing, accepting a past day, clearing with null, resending
// the held day with no due_date in changed, and leaving the day untouched on a title patch.
func TestAPatchSetsChangesAndClearsTheDueDate(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	createTestProject(t, handler, "ACME")

	created := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]any{
		"project": "ACME", "title": "Patch due date", "force": true,
	}, "alice")
	if created.Code != http.StatusCreated {
		t.Fatalf("create: status=%d body=%s", created.Code, created.Body.String())
	}
	key := decodeBody[model.Issue](t, created).Key
	eventCount := len(readDueDateEvents(t, handler, key))

	steps := []struct {
		name        string
		version     string
		body        map[string]any
		want        *string
		wantChanged bool
	}{
		{name: "v1 set", version: "v1", body: map[string]any{"due_date": "2026-12-03"}, want: new("2026-12-03"), wantChanged: true},
		{name: "v1 change", version: "v1", body: map[string]any{"due_date": "2026-12-10"}, want: new("2026-12-10"), wantChanged: true},
		{name: "v1 past day", version: "v1", body: map[string]any{"due_date": "2026-11-01"}, want: new("2026-11-01"), wantChanged: true},
		{name: "v1 clear", version: "v1", body: map[string]any{"due_date": nil}, want: nil, wantChanged: true},
		{name: "v2 set", version: "v2", body: map[string]any{"due_date": "2026-12-15"}, want: new("2026-12-15"), wantChanged: true},
		{name: "v1 resend held day", version: "v1", body: map[string]any{"due_date": "2026-12-15"}, want: new("2026-12-15"), wantChanged: false},
		{name: "v1 title alone keeps day", version: "v1", body: map[string]any{"title": "Retitled"}, want: new("2026-12-15"), wantChanged: false},
	}

	for _, step := range steps {
		resp := dispatchRequest(t, handler, http.MethodPatch, "/api/"+step.version+"/issues/"+key, step.body, "alice")
		if resp.Code != http.StatusOK {
			t.Fatalf("%s: status=%d body=%s", step.name, resp.Code, resp.Body.String())
		}
		assertDueDateMember(t, decodeBody[map[string]json.RawMessage](t, resp), step.want, step.name+" patch answer")

		readResp := dispatchRequest(t, handler, http.MethodGet, "/api/"+step.version+"/issues/"+key, nil, "alice")
		if readResp.Code != http.StatusOK {
			t.Fatalf("%s read: status=%d body=%s", step.name, readResp.Code, readResp.Body.String())
		}
		assertDueDateMember(t, decodeBody[map[string]json.RawMessage](t, readResp), step.want, step.name+" read")

		events := readDueDateEvents(t, handler, key)
		if len(events) != eventCount+1 {
			t.Fatalf("%s: event count = %d, want %d (exactly one new event)", step.name, len(events), eventCount+1)
		}
		eventCount = len(events)
		latest := events[len(events)-1]
		if latest.Type != "issue.updated" {
			t.Fatalf("%s: latest event type = %q, want issue.updated", step.name, latest.Type)
		}
		assertDueDateMember(t, latest.Payload, step.want, step.name+" event payload")
		hasChanged := slices.Contains(latest.changed(t), "due_date")
		if hasChanged != step.wantChanged {
			t.Fatalf("%s: event changed = %v, want due_date present=%v", step.name, latest.changed(t), step.wantChanged)
		}
	}
}

// TestARefusedDueDateChangesNothingAndWritesNoEvent holds v1 and v2 create and PATCH to refusing
// malformed or out-of-range days with 400 DUE_DATE_INPUT, leaving the issue's due_date, last_seq,
// event count, and project issue count unchanged.
func TestARefusedDueDateChangesNothingAndWritesNoEvent(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	createTestProject(t, handler, "ACME")

	created := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]any{
		"project": "ACME", "title": "Existing issue", "due_date": "2026-12-03", "force": true,
	}, "alice")
	if created.Code != http.StatusCreated {
		t.Fatalf("create: status=%d body=%s", created.Code, created.Body.String())
	}
	issue := decodeBody[model.Issue](t, created)
	beforeSeq := issue.LastSeq
	beforeEvents := len(readDueDateEvents(t, handler, issue.Key))

	badDays := []string{"2026-13-01", "2026-2-01", "12/03/2026", "0000-01-01"}

	for _, version := range []string{"v1", "v2"} {
		for _, bad := range badDays {
			// Refused PATCH
			patchResp := dispatchRequest(t, handler, http.MethodPatch, "/api/"+version+"/issues/"+issue.Key, map[string]any{
				"due_date": bad,
			}, "alice")
			code, _ := refusalOf(t, patchResp)
			if patchResp.Code != http.StatusBadRequest || code != "DUE_DATE_INPUT" {
				t.Fatalf("PATCH /api/%s/issues/%s due_date=%q: status=%d code=%q body=%s, want 400 DUE_DATE_INPUT",
					version, issue.Key, bad, patchResp.Code, code, patchResp.Body.String())
			}

			readResp := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues/"+issue.Key, nil, "alice")
			if readResp.Code != http.StatusOK {
				t.Fatalf("read after refused patch: status=%d body=%s", readResp.Code, readResp.Body.String())
			}
			raw := decodeBody[map[string]json.RawMessage](t, readResp)
			assertDueDateMember(t, raw, new("2026-12-03"), "after refused PATCH "+version+" "+bad)
			var afterSeq int
			if err := json.Unmarshal(raw["last_seq"], &afterSeq); err != nil {
				t.Fatalf("decode last_seq: %v", err)
			}
			if afterSeq != beforeSeq {
				t.Fatalf("after refused PATCH %s %q: last_seq=%d, want %d", version, bad, afterSeq, beforeSeq)
			}
			if gotEvents := len(readDueDateEvents(t, handler, issue.Key)); gotEvents != beforeEvents {
				t.Fatalf("after refused PATCH %s %q: event count=%d, want %d", version, bad, gotEvents, beforeEvents)
			}

			// Refused create
			createResp := dispatchRequest(t, handler, http.MethodPost, "/api/"+version+"/issues", map[string]any{
				"project": "ACME", "title": "Should not exist " + version + " " + bad, "due_date": bad, "force": true,
			}, "alice")
			createCode, _ := refusalOf(t, createResp)
			if createResp.Code != http.StatusBadRequest || createCode != "DUE_DATE_INPUT" {
				t.Fatalf("POST /api/%s/issues due_date=%q: status=%d code=%q body=%s, want 400 DUE_DATE_INPUT",
					version, bad, createResp.Code, createCode, createResp.Body.String())
			}
		}
	}

	listResp := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues?project=ACME", nil, "alice")
	if listResp.Code != http.StatusOK {
		t.Fatalf("list issues: status=%d body=%s", listResp.Code, listResp.Body.String())
	}
	listed := decodeBody[[]map[string]json.RawMessage](t, listResp)
	if len(listed) != 1 {
		t.Fatalf("project ACME holds %d issues after refused creates, want 1", len(listed))
	}
}

// typeHoldsIssue reports whether typ is or recursively contains model.Issue or model.IssueSummary
// through pointers, slices, arrays, maps, struct fields, and embedded structs.
func typeHoldsIssue(typ reflect.Type, seen map[reflect.Type]bool) bool {
	if typ == nil {
		return false
	}
	issueType := reflect.TypeOf(model.Issue{})
	summaryType := reflect.TypeOf(model.IssueSummary{})
	for typ.Kind() == reflect.Pointer || typ.Kind() == reflect.Slice || typ.Kind() == reflect.Array || typ.Kind() == reflect.Map {
		if typ.Kind() == reflect.Map && typeHoldsIssue(typ.Key(), seen) {
			return true
		}
		typ = typ.Elem()
	}
	if typ == issueType || typ == summaryType {
		return true
	}
	if typ.Kind() != reflect.Struct {
		return false
	}
	if seen[typ] {
		return false
	}
	seen[typ] = true
	for i := range typ.NumField() {
		f := typ.Field(i)
		if !f.IsExported() && !f.Anonymous {
			continue
		}
		if typeHoldsIssue(f.Type, seen) {
			return true
		}
	}
	return false
}

// TestEveryRouteAnsweringAnIssueCarriesItsDueDate walks every declared route whose Response type
// holds model.Issue or model.IssueSummary (through slices, page[T], and embedding) and proves that
// every such route — including every listing form — carries due_date "2026-12-03" for an issue
// holding that day.
func TestEveryRouteAnsweringAnIssueCarriesItsDueDate(t *testing.T) {
	t.Parallel()
	const day = "2026-12-03"
	want := new(day)

	walked := map[string]bool{}
	for _, route := range (&server{}).routes() {
		if route.Shape.Response == nil {
			continue
		}
		if typeHoldsIssue(reflect.TypeOf(route.Shape.Response), map[reflect.Type]bool{}) {
			walked[route.Method+" "+route.Pattern] = true
		}
	}

	handler, database, _, served := newRegisteredTestServer(t, testServerOptions{})
	createTestProject(t, handler, "ACME")

	created := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]any{
		"project": "ACME", "title": "Held due date", "due_date": day, "force": true,
	}, "alice")
	if created.Code != http.StatusCreated {
		t.Fatalf("seed issue: status=%d body=%s", created.Code, created.Body.String())
	}
	key := decodeBody[model.Issue](t, created).Key

	// Pin the issue so the pinned and pinned-paged listing forms return it.
	if pin := dispatchRequest(t, handler, http.MethodPut, "/api/v1/me/issues/"+key+"/state", map[string]any{
		"pinned": true,
	}, "alice"); pin.Code != http.StatusOK {
		t.Fatalf("pin %s: status=%d body=%s", key, pin.Code, pin.Body.String())
	}

	settleServed(t, served)
	cut := databaseCut(t, database)

	findRow := func(t *testing.T, rows []map[string]json.RawMessage, context string) map[string]json.RawMessage {
		t.Helper()
		for _, row := range rows {
			var k string
			if err := json.Unmarshal(row["key"], &k); err == nil && k == key {
				return row
			}
		}
		t.Fatalf("%s: listing did not include %s (got %d rows)", context, key, len(rows))
		return nil
	}

	checkPage := func(t *testing.T, resp *httptest.ResponseRecorder, itemsField, context string) {
		t.Helper()
		if resp.Code != http.StatusOK {
			t.Fatalf("%s: status=%d body=%s", context, resp.Code, resp.Body.String())
		}
		envelope := decodeBody[map[string]json.RawMessage](t, resp)
		var rows []map[string]json.RawMessage
		if err := json.Unmarshal(envelope[itemsField], &rows); err != nil {
			t.Fatalf("%s: decode %s: %v", context, itemsField, err)
		}
		assertDueDateMember(t, findRow(t, rows, context), want, context)
	}

	// Deterministic run order: claims before releases.
	checks := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "GET /api/v1/issues",
			run: func(t *testing.T) {
				// unpaged
				unpaged := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues?project=ACME", nil, "alice")
				if unpaged.Code != http.StatusOK {
					t.Fatalf("unpaged: status=%d body=%s", unpaged.Code, unpaged.Body.String())
				}
				assertDueDateMember(t, findRow(t, decodeBody[[]map[string]json.RawMessage](t, unpaged), "v1 unpaged"), want, "GET /api/v1/issues unpaged")

				// paged
				checkPage(t, dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues?project=ACME&limit=10&offset=0", nil, "alice"), "issues", "GET /api/v1/issues paged")

				// pinned
				pinned := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues?project=ACME&pinned=true", nil, "alice")
				if pinned.Code != http.StatusOK {
					t.Fatalf("pinned: status=%d body=%s", pinned.Code, pinned.Body.String())
				}
				assertDueDateMember(t, findRow(t, decodeBody[[]map[string]json.RawMessage](t, pinned), "v1 pinned"), want, "GET /api/v1/issues pinned")

				// pinned paged
				checkPage(t, dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues?project=ACME&pinned=true&limit=10&offset=0", nil, "alice"), "issues", "GET /api/v1/issues pinned paged")

				// at a past time (as_of)
				atCut := dispatchRequest(t, handler, http.MethodGet, withAsOf(t, "/api/v1/issues?project=ACME", cut), nil, "alice")
				if atCut.Code != http.StatusOK {
					t.Fatalf("as_of: status=%d body=%s", atCut.Code, atCut.Body.String())
				}
				assertDueDateMember(t, findRow(t, decodeBody[[]map[string]json.RawMessage](t, atCut), "v1 as_of"), want, "GET /api/v1/issues as_of")
			},
		},
		{
			name: "GET /api/v1/issues/{key}",
			run: func(t *testing.T) {
				resp := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues/"+key, nil, "alice")
				if resp.Code != http.StatusOK {
					t.Fatalf("status=%d body=%s", resp.Code, resp.Body.String())
				}
				assertDueDateMember(t, decodeBody[map[string]json.RawMessage](t, resp), want, "GET /api/v1/issues/{key}")
			},
		},
		{
			name: "POST /api/v1/issues",
			run: func(t *testing.T) {
				resp := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]any{
					"project": "ACME", "title": "Created v1", "due_date": day, "force": true,
				}, "alice")
				if resp.Code != http.StatusCreated {
					t.Fatalf("status=%d body=%s", resp.Code, resp.Body.String())
				}
				assertDueDateMember(t, decodeBody[map[string]json.RawMessage](t, resp), want, "POST /api/v1/issues")
			},
		},
		{
			name: "PATCH /api/v1/issues/{key}",
			run: func(t *testing.T) {
				resp := dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+key, map[string]any{
					"title": "Patched v1",
				}, "alice")
				if resp.Code != http.StatusOK {
					t.Fatalf("status=%d body=%s", resp.Code, resp.Body.String())
				}
				assertDueDateMember(t, decodeBody[map[string]json.RawMessage](t, resp), want, "PATCH /api/v1/issues/{key}")
			},
		},
		{
			name: "POST /api/v1/issues/{key}/claim",
			run: func(t *testing.T) {
				resp := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues/"+key+"/claim", map[string]any{}, "alice")
				if resp.Code != http.StatusOK {
					t.Fatalf("status=%d body=%s", resp.Code, resp.Body.String())
				}
				assertDueDateMember(t, decodeBody[map[string]json.RawMessage](t, resp), want, "POST /api/v1/issues/{key}/claim")
			},
		},
		{
			name: "DELETE /api/v1/issues/{key}/claim",
			run: func(t *testing.T) {
				resp := dispatchRequest(t, handler, http.MethodDelete, "/api/v1/issues/"+key+"/claim", nil, "alice")
				if resp.Code != http.StatusOK {
					t.Fatalf("status=%d body=%s", resp.Code, resp.Body.String())
				}
				assertDueDateMember(t, decodeBody[map[string]json.RawMessage](t, resp), want, "DELETE /api/v1/issues/{key}/claim")
			},
		},
		{
			name: "POST /api/v1/issues/{key}/status-change",
			run: func(t *testing.T) {
				resp := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues/"+key+"/status-change", map[string]any{
					"status": "todo",
				}, "alice")
				if resp.Code != http.StatusOK {
					t.Fatalf("status=%d body=%s", resp.Code, resp.Body.String())
				}
				envelope := decodeBody[map[string]json.RawMessage](t, resp)
				var topIssue map[string]json.RawMessage
				if err := json.Unmarshal(envelope["issue"], &topIssue); err != nil {
					t.Fatalf("decode issue: %v", err)
				}
				assertDueDateMember(t, topIssue, want, "POST /api/v1/issues/{key}/status-change issue")
				var changed []map[string]json.RawMessage
				if err := json.Unmarshal(envelope["changed"], &changed); err != nil {
					t.Fatalf("decode changed: %v", err)
				}
				if len(changed) == 0 {
					t.Fatalf("status-change returned empty changed")
				}
				var stepIssue map[string]json.RawMessage
				if err := json.Unmarshal(changed[0]["issue"], &stepIssue); err != nil {
					t.Fatalf("decode changed[0].issue: %v", err)
				}
				assertDueDateMember(t, stepIssue, want, "POST /api/v1/issues/{key}/status-change changed[0].issue")
			},
		},
		{
			name: "GET /api/v2/issues",
			run: func(t *testing.T) {
				checkPage(t, dispatchRequest(t, handler, http.MethodGet, "/api/v2/issues?project=ACME", nil, "alice"), "items", "GET /api/v2/issues")
			},
		},
		{
			name: "GET /api/v2/projects/{key}/issues",
			run: func(t *testing.T) {
				checkPage(t, dispatchRequest(t, handler, http.MethodGet, "/api/v2/projects/ACME/issues", nil, "alice"), "items", "GET /api/v2/projects/{key}/issues")
			},
		},
		{
			name: "GET /api/v2/issues/{key}",
			run: func(t *testing.T) {
				resp := dispatchRequest(t, handler, http.MethodGet, "/api/v2/issues/"+key, nil, "alice")
				if resp.Code != http.StatusOK {
					t.Fatalf("status=%d body=%s", resp.Code, resp.Body.String())
				}
				assertDueDateMember(t, decodeBody[map[string]json.RawMessage](t, resp), want, "GET /api/v2/issues/{key}")
			},
		},
		{
			name: "POST /api/v2/issues",
			run: func(t *testing.T) {
				resp := dispatchRequest(t, handler, http.MethodPost, "/api/v2/issues", map[string]any{
					"project": "ACME", "title": "Created v2", "due_date": day, "force": true,
				}, "alice")
				if resp.Code != http.StatusCreated {
					t.Fatalf("status=%d body=%s", resp.Code, resp.Body.String())
				}
				assertDueDateMember(t, decodeBody[map[string]json.RawMessage](t, resp), want, "POST /api/v2/issues")
			},
		},
		{
			name: "PATCH /api/v2/issues/{key}",
			run: func(t *testing.T) {
				resp := dispatchRequest(t, handler, http.MethodPatch, "/api/v2/issues/"+key, map[string]any{
					"title": "Patched v2",
				}, "alice")
				if resp.Code != http.StatusOK {
					t.Fatalf("status=%d body=%s", resp.Code, resp.Body.String())
				}
				assertDueDateMember(t, decodeBody[map[string]json.RawMessage](t, resp), want, "PATCH /api/v2/issues/{key}")
			},
		},
		// The marked status write at /api/v1 moves the issue back to backlog and the one at /api/v2
		// moves it to todo again, so the claims after them find the issue as the status change left
		// it.
		{
			name: "POST /api/v1/issues/{key}/status-writes",
			run: func(t *testing.T) {
				resp := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues/"+key+"/status-writes", map[string]any{
					"status": "backlog", "expected_sequence": readMarkedIssueState(t, database, key).lastSeq,
					"write_id": uuid.NewString(),
				}, "alice")
				if resp.Code != http.StatusOK {
					t.Fatalf("status=%d body=%s", resp.Code, resp.Body.String())
				}
				assertDueDateMember(t, decodeBody[map[string]json.RawMessage](t, resp), want, "POST /api/v1/issues/{key}/status-writes")
			},
		},
		{
			name: "POST /api/v2/issues/{key}/status-writes",
			run: func(t *testing.T) {
				resp := dispatchRequest(t, handler, http.MethodPost, "/api/v2/issues/"+key+"/status-writes", map[string]any{
					"status": "todo", "expected_sequence": readMarkedIssueState(t, database, key).lastSeq,
					"write_id": uuid.NewString(),
				}, "alice")
				if resp.Code != http.StatusOK {
					t.Fatalf("status=%d body=%s", resp.Code, resp.Body.String())
				}
				assertDueDateMember(t, decodeBody[map[string]json.RawMessage](t, resp), want, "POST /api/v2/issues/{key}/status-writes")
			},
		},
		{
			name: "PUT /api/v2/issues/{key}/claim",
			run: func(t *testing.T) {
				resp := dispatchRequest(t, handler, http.MethodPut, "/api/v2/issues/"+key+"/claim", map[string]any{}, "alice")
				if resp.Code != http.StatusOK {
					t.Fatalf("status=%d body=%s", resp.Code, resp.Body.String())
				}
				assertDueDateMember(t, decodeBody[map[string]json.RawMessage](t, resp), want, "PUT /api/v2/issues/{key}/claim")
			},
		},
		{
			name: "DELETE /api/v2/issues/{key}/claim",
			run: func(t *testing.T) {
				resp := dispatchRequest(t, handler, http.MethodDelete, "/api/v2/issues/"+key+"/claim", nil, "alice")
				if resp.Code != http.StatusOK {
					t.Fatalf("status=%d body=%s", resp.Code, resp.Body.String())
				}
				assertDueDateMember(t, decodeBody[map[string]json.RawMessage](t, resp), want, "DELETE /api/v2/issues/{key}/claim")
			},
		},
	}

	covered := make(map[string]bool, len(checks))
	for _, check := range checks {
		if covered[check.name] {
			t.Errorf("TestEveryRouteAnsweringAnIssueCarriesItsDueDate lists %s more than once", check.name)
		}
		covered[check.name] = true
	}
	for name := range walked {
		if !covered[name] {
			t.Errorf("route %s returns model.Issue or model.IssueSummary, but TestEveryRouteAnsweringAnIssueCarriesItsDueDate has no row for it", name)
		}
	}
	for name := range covered {
		if !walked[name] {
			t.Errorf("TestEveryRouteAnsweringAnIssueCarriesItsDueDate names %s, which the route walk did not find", name)
		}
	}
	if t.Failed() {
		t.FailNow()
	}

	for _, check := range checks {
		t.Run(check.name, check.run)
	}
}

// TestAnIssueReadAtACutAnswersTheDueDateItHeldThen proves that an issue read and a listing with
// as_of answer null before the due date was set, 2026-12-03 between the set and the change, and
// 2026-12-10 after the change.
func TestAnIssueReadAtACutAnswersTheDueDateItHeldThen(t *testing.T) {
	t.Parallel()
	handler, database, _, served := newRegisteredTestServer(t, testServerOptions{})
	createTestProject(t, handler, "ACME")

	takeCutAfter := func(prev asof.Cut) asof.Cut {
		t.Helper()
		settleServed(t, served)
		cut := databaseCut(t, database)
		// Wait for the database's clock to pass cut before the next write starts so the next
		// write's event timestamp is strictly after cut.
		testwait.UntilPolling(t, 5*time.Millisecond, fmt.Sprintf("the database's clock to pass cut %s", cut), func() (asof.Cut, bool) {
			next := databaseCut(t, database)
			return next, next.Time().After(cut.Time())
		})
		if !prev.Time().IsZero() && !cut.Time().After(prev.Time()) {
			t.Fatalf("cut %s did not advance past %s", cut, prev)
		}
		return cut
	}

	created := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]any{
		"project": "ACME", "title": "Due date at cuts", "force": true,
	}, "alice")
	if created.Code != http.StatusCreated {
		t.Fatalf("create: status=%d body=%s", created.Code, created.Body.String())
	}
	key := decodeBody[model.Issue](t, created).Key
	beforeSet := takeCutAfter(asof.Cut{})

	if resp := dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+key, map[string]any{
		"due_date": "2026-12-03",
	}, "alice"); resp.Code != http.StatusOK {
		t.Fatalf("set due date: status=%d body=%s", resp.Code, resp.Body.String())
	}
	betweenSetAndChange := takeCutAfter(beforeSet)

	if resp := dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+key, map[string]any{
		"due_date": "2026-12-10",
	}, "alice"); resp.Code != http.StatusOK {
		t.Fatalf("change due date: status=%d body=%s", resp.Code, resp.Body.String())
	}
	afterChange := takeCutAfter(betweenSetAndChange)

	for _, check := range []struct {
		name string
		cut  asof.Cut
		want *string
	}{
		{name: "before set", cut: beforeSet, want: nil},
		{name: "between set and change", cut: betweenSetAndChange, want: new("2026-12-03")},
		{name: "after change", cut: afterChange, want: new("2026-12-10")},
	} {
		t.Run(check.name, func(t *testing.T) {
			readResp := dispatchRequest(t, handler, http.MethodGet, withAsOf(t, "/api/v1/issues/"+key, check.cut), nil, "alice")
			if readResp.Code != http.StatusOK {
				t.Fatalf("GET issue as_of %s: status=%d body=%s", check.cut, readResp.Code, readResp.Body.String())
			}
			assertDueDateMember(t, decodeBody[map[string]json.RawMessage](t, readResp), check.want, "issue read "+check.name)

			listResp := dispatchRequest(t, handler, http.MethodGet, withAsOf(t, "/api/v1/issues?project=ACME", check.cut), nil, "alice")
			if listResp.Code != http.StatusOK {
				t.Fatalf("GET list as_of %s: status=%d body=%s", check.cut, listResp.Code, listResp.Body.String())
			}
			rows := decodeBody[[]map[string]json.RawMessage](t, listResp)
			if len(rows) != 1 {
				t.Fatalf("listing %s returned %d rows, want 1", check.name, len(rows))
			}
			assertDueDateMember(t, rows[0], check.want, "listing "+check.name)
		})
	}
}

// TestADueDateIsRefusedOnAClosedIssue: on a closed issue, a day, null, and a day beside
// rank, components, or external_links each answer 409 ISSUE_CLOSED and change nothing; after a
// reopen, the day is taken.
func TestADueDateIsRefusedOnAClosedIssue(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	createTestProject(t, handler, "ACME")

	otherResp := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]any{
		"project": "ACME", "title": "Neighbour for rank", "force": true,
	}, "alice")
	if otherResp.Code != http.StatusCreated {
		t.Fatalf("create neighbour: status=%d body=%s", otherResp.Code, otherResp.Body.String())
	}
	other := decodeBody[model.Issue](t, otherResp)

	created := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]any{
		"project": "ACME", "title": "Closed due date", "due_date": "2026-12-03", "force": true,
	}, "alice")
	if created.Code != http.StatusCreated {
		t.Fatalf("create: status=%d body=%s", created.Code, created.Body.String())
	}
	key := decodeBody[model.Issue](t, created).Key

	// Seed an external link so a subset external_links write is otherwise permitted on a closed issue.
	existingLinks := []model.ExternalLink{{URL: "https://example.com/issue/1", Kind: "url"}}
	if resp := dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+key, map[string]any{
		"external_links": existingLinks,
	}, "alice"); resp.Code != http.StatusOK {
		t.Fatalf("seed link: status=%d body=%s", resp.Code, resp.Body.String())
	}

	closedResp := dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+key, map[string]any{
		"status": "done",
	}, "alice")
	if closedResp.Code != http.StatusOK {
		t.Fatalf("close issue: status=%d body=%s", closedResp.Code, closedResp.Body.String())
	}
	closedSeq := decodeBody[model.Issue](t, closedResp).LastSeq

	refused := []struct {
		name string
		body map[string]any
	}{
		{name: "day alone", body: map[string]any{"due_date": "2026-12-10"}},
		{name: "null alone", body: map[string]any{"due_date": nil}},
		{name: "day beside rank", body: map[string]any{"due_date": "2026-12-10", "rank": map[string]any{"after": other.Key}}},
		{name: "day beside components", body: map[string]any{"due_date": "2026-12-10", "components": map[string]any{"mode": "none", "reason": "not architectural"}}},
		{name: "day beside external_links", body: map[string]any{"due_date": "2026-12-10", "external_links": existingLinks}},
	}

	for _, tc := range refused {
		resp := dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+key, tc.body, "alice")
		code, _ := refusalOf(t, resp)
		if resp.Code != http.StatusConflict || code != "ISSUE_CLOSED" {
			t.Fatalf("%s on closed issue: status=%d code=%q body=%s, want 409 ISSUE_CLOSED", tc.name, resp.Code, code, resp.Body.String())
		}
		readResp := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues/"+key, nil, "alice")
		if readResp.Code != http.StatusOK {
			t.Fatalf("read after %s: status=%d body=%s", tc.name, readResp.Code, readResp.Body.String())
		}
		raw := decodeBody[map[string]json.RawMessage](t, readResp)
		assertDueDateMember(t, raw, new("2026-12-03"), "after closed refusal "+tc.name)
		var seq int
		if err := json.Unmarshal(raw["last_seq"], &seq); err != nil {
			t.Fatalf("decode last_seq: %v", err)
		}
		if seq != closedSeq {
			t.Fatalf("after closed refusal %s: last_seq=%d, want %d", tc.name, seq, closedSeq)
		}
	}

	// Reopen, then set the due date.
	if reopen := dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+key, map[string]any{
		"status": "todo",
	}, "alice"); reopen.Code != http.StatusOK {
		t.Fatalf("reopen: status=%d body=%s", reopen.Code, reopen.Body.String())
	}
	afterReopen := dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+key, map[string]any{
		"due_date": "2026-12-10",
	}, "alice")
	if afterReopen.Code != http.StatusOK {
		t.Fatalf("patch due_date after reopen: status=%d body=%s", afterReopen.Code, afterReopen.Body.String())
	}
	assertDueDateMember(t, decodeBody[map[string]json.RawMessage](t, afterReopen), new("2026-12-10"), "after reopen")
}
