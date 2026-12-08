// going_catalogue_test.go holds the catalogue to the tool specs it is built from and to the
// route table it is served beside: every row a tool names is a write of that table, and every
// write no catalogue action performs is named in a committed list rather than failing the build
// (TestTheMutatingRoutesNoToolSpecNames).
package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/pmdoc"
)

// goingMutatingRoutesWithNoTool is every write of the served table no action of the catalogue
// performs. Nearly all of them are the catalogue's gap and this tree's follow-up work: an
// operation the bar cannot yet propose. The writes of the tools goingToolsLeftOut names are not,
// nor are the document header's review route and the command bar's own report of an opened hit,
// and their rows say why.
// TestTheMutatingRoutesNoToolSpecNames holds the list to the table, so a write added later is
// named here or in goingToolRoutes and never silently missing.
var goingMutatingRoutesWithNoTool = []string{
	"DELETE /api/v1/artifacts/{id}",
	"DELETE /api/v1/artifacts/{id}/subscribers/{session_id}",
	"DELETE /api/v1/delivery/session-groups/{id}",
	"DELETE /api/v1/issues/{key}/subscribers/{session_id}",
	"DELETE /api/v1/me/agent-tokens/{id}",
	"DELETE /api/v1/me/asks/{id}/snooze",
	"DELETE /api/v1/priorities/{id}",
	// The architecture sources setting's two writes, which dispatch_architecture_source performs.
	// goingToolRoutes gives neither a row on purpose: each names which repositories' architecture
	// model a project holds, and the loop that proposes operations on Dispatch's graph must never
	// propose that. Keep both here; never give either a row.
	"DELETE /api/v1/projects/{key}/architecture-sources/{owner}/{repo}",
	"DELETE /api/v1/projects/{key}/legion/daemon",
	// The proven-sessions setting's two routes, which dispatch_project_update performs.
	// goingToolRoutes gives neither a row on purpose: each turns a check of a project on or off,
	// and the loop that proposes operations on Dispatch's graph must never propose that. Keep
	// both here; never give either a row.
	"DELETE /api/v1/projects/{key}/proven-sessions",
	// The spec sources setting's two writes, which dispatch_spec_source performs. goingToolRoutes
	// gives neither a row on purpose: each names which repositories' approved spec a project
	// holds, and the loop that proposes operations on Dispatch's graph must never propose that.
	// Keep both here; never give either a row.
	"DELETE /api/v1/projects/{key}/spec-sources/{owner}/{repo}",
	"PATCH /api/v1/artifacts/{id}",
	"PATCH /api/v1/delivery/session-groups/{id}",
	"PATCH /api/v1/me/agent-tokens/{id}",
	"PATCH /api/v1/priorities/{id}",
	// The stop belongs to the live view, not the command bar's graph operations.
	"POST /api/v1/agents/{session_id}/interrupts",
	"POST /api/v1/artifacts/{id}/blocks/{block_id}/keep",
	"POST /api/v1/artifacts/{id}/rebuild",
	// The two review routes: this one, the document header's, and the one dispatch_review
	// performs (below). goingToolRoutes gives neither a row on purpose: a review records an
	// approval or a changes request in a person's name, and the loop that proposes operations on
	// Dispatch's graph must never propose one. Keep both here; never give either a row.
	"POST /api/v1/artifacts/{id}/reviews",
	"POST /api/v1/artifacts/{id}/versions",
	// dispatch_review's review, kept here for the reason the document header's above is.
	"POST /api/v1/artifacts/{id}/versions/{number}/reviews",
	// dispatch_answer's answer, kept here for the reason the reviews above are: an answer records
	// a person's answer in their name, and an approval request's answer is a review of its
	// document. goingToolRoutes gives it no row on purpose; never give it one.
	"POST /api/v1/asks/{id}/answer",
	"POST /api/v1/asks/{id}/decline",
	"POST /api/v1/asks/{id}/rewrites",
	"POST /api/v1/broadcasts",
	"POST /api/v1/comments/{id}/accept",
	"POST /api/v1/comments/{id}/deliveries",
	"POST /api/v1/comments/{id}/reject",
	"POST /api/v1/comments/{id}/reopen",
	"POST /api/v1/comments/{id}/reply",
	"POST /api/v1/credential-grants/{id}/revoke",
	"POST /api/v1/credential-requests/machine-lookup",
	"POST /api/v1/credential-requests/{id}/approve",
	"POST /api/v1/credential-requests/{id}/deny",
	"POST /api/v1/credential-requests/{id}/dismiss",
	"POST /api/v1/definitions",
	"POST /api/v1/delivery/session-groups",
	"POST /api/v1/going/requests",
	// The pre-mortem conversion dispatch_premortem_convert performs: it retires a document once,
	// turning it into a lens and its risks (spec requirement r-premortem-nodes), so the
	// loop that proposes operations on the graph must never propose it, and goingToolRoutes gives
	// it no row for that reason, as it gives dispatch_review's routes none. Keep it here; never
	// give it a row.
	"POST /api/v1/issues/{key}/artifacts/{slug}/premortem-convert",
	"POST /api/v1/issues/{key}/artifacts/{slug}/versions",
	// The settle dispatch_settle performs: a settle written by a person's credential records that
	// the person settled a proposal, which is the person's own call
	// (spec requirement r-proposed), so goingToolRoutes gives it no row for the reason
	// it gives the review routes none. Keep it here; never give it a row.
	"POST /api/v1/issues/{key}/nodes/{id}/settle",
	// The write of a node's state dispatch_state performs: it moves a node out of settled, undoing
	// a settle, and into gone, which is final, and a person's credential passes the settle's caller
	// rule for both (spec requirement r-proposed), so goingToolRoutes gives it no row for
	// the reason it gives the settle none. Keep it here; never give it a row.
	"POST /api/v1/issues/{key}/nodes/{id}/state",
	// A result's dry run, which writes nothing: dispatch_result's record row is the write.
	"POST /api/v1/issues/{key}/results/dry-run",
	// The Legion daemon's marked status write: a status write its consumer tells by the UUID the
	// write stores on its event, which no agent's command makes.
	"POST /api/v1/issues/{key}/status-writes",
	"POST /api/v1/machine-logins/{id}/revoke",
	"POST /api/v1/markdown/file-round-trip",
	"POST /api/v1/markdown/round-trip",
	"POST /api/v1/me/agent-tokens",
	"POST /api/v1/me/inbox/dismiss",
	"POST /api/v1/me/inbox/read",
	"POST /api/v1/messages/{id}/deliveries",
	"POST /api/v1/messages/{id}/deliveries/{attempt}/accept",
	"POST /api/v1/priorities",
	"POST /api/v1/projects/{key}/architecture-source/sync",
	"POST /api/v1/projects/{key}/architecture-sources/{owner}/{repo}/sync",
	"POST /api/v1/projects/{key}/artifacts/{slug}/versions",
	// A read sent as a POST: the daemon asks it for its waiting line's order, and it writes
	// nothing, so no tool of the catalogue performs it.
	"POST /api/v1/projects/{key}/delivery-rank",
	"POST /api/v1/projects/{key}/related",
	// Only a CI job's results token writes this row, and the going loop acts as an agent session,
	// so no tool of the catalogue performs it.
	"POST /api/v1/projects/{key}/results",
	// The command bar's own report of a hit a person opened from a search's answer: no agent tool
	// opens a hit, so no tool of the catalogue performs it.
	"POST /api/v1/search-records/{id}/opened-hits",
	"POST /api/v1/signins/{id}/revoke",
	"PUT /api/v1/asks/{id}/asked-of",
	"PUT /api/v1/issues/{key}/design-gates",
	"PUT /api/v1/issues/{key}/plans/{id}",
	"PUT /api/v1/issues/{key}/role-holders",
	"PUT /api/v1/issues/{key}/steps/{id}",
	"PUT /api/v1/issues/{key}/steps/{id}/commit-set",
	"PUT /api/v1/issues/{key}/steps/{id}/experiment",
	"PUT /api/v1/issues/{key}/steps/{id}/rating",
	"PUT /api/v1/me/agents/{session_id}/state",
	"PUT /api/v1/me/asks/{id}/snooze",
	"PUT /api/v1/me/documents/{id}/read",
	"PUT /api/v1/me/issues/{key}/state",
	"PUT /api/v1/me/threads/{id}/read",
	// The architecture sources setting's other write, kept here for the reason its DELETE above is.
	"PUT /api/v1/projects/{key}/architecture-sources/{owner}/{repo}",
	// Publishing requires the project's proven daemon. The bar must not propose a clear either.
	"PUT /api/v1/projects/{key}/controller",
	"PUT /api/v1/projects/{key}/default-assignee",
	"PUT /api/v1/projects/{key}/default-repository",
	"PUT /api/v1/projects/{key}/gated-steps",
	"PUT /api/v1/projects/{key}/legion/daemon",
	// The proven-sessions setting's other route, kept here for the reason its DELETE above is.
	"PUT /api/v1/projects/{key}/proven-sessions",
	// The spec sources setting's other write, kept here for the reason its DELETE above is.
	"PUT /api/v1/projects/{key}/spec-sources/{owner}/{repo}",
	"PUT /api/v1/settings/delivery",
}

// withThrowawayToolRoutes gives one tool a set of rows for the length of a test, so a build is
// shown failing on a row that is no write of the table. It writes those rows into goingToolRoutes,
// the package's own map that every server reads at Register, and takes them out at the test's
// end, so a test that calls it does not run in parallel.
func withThrowawayToolRoutes(t *testing.T, tool string, rows ...goingToolRoute) {
	t.Helper()
	if _, held := goingToolRoutes[tool]; held {
		t.Fatalf("%q already names rows; name a tool the catalogue does not hold", tool)
	}
	goingToolRoutes[tool] = rows
	t.Cleanup(func() { delete(goingToolRoutes, tool) })
}

// TestTheCatalogueIsTheDispatchToolsThatWrite: the catalogue is the mutating tool specs and
// nothing else — each entry carries that spec's own description and its own argument schema,
// unchanged — and every row an entry names is a write of the table the server mounts.
func TestTheCatalogueIsTheDispatchToolsThatWrite(t *testing.T) {
	// Not parallel: it adds a tool's rows to goingToolRoutes (withThrowawayToolRoutes), the table every
	// server of the package reads at Register.
	routes := (&server{deps: Deps{TestHooksEnabled: true}}).routes()
	catalogue, err := buildGoingCatalogue(routes, apiV1)
	if err != nil {
		t.Fatalf("build the catalogue of the served table: %v", err)
	}
	actions := catalogue.Actions()
	t.Logf("the catalogue holds %d actions, one per mutating tool spec", len(actions))
	if len(actions) != len(goingToolRoutes) {
		t.Fatalf("the catalogue holds %d actions, want the %d tool specs that write", len(actions), len(goingToolRoutes))
	}

	specs := make(map[string]contracts.DispatchTool, len(contracts.DispatchTools))
	for _, spec := range contracts.DispatchTools {
		specs[spec.Name] = spec
	}
	mutating := mutatingRoutes(routes, apiV1)
	held := map[string]bool{}
	for _, action := range actions {
		if held[action.Action] {
			t.Errorf("the catalogue holds %q twice", action.Action)
		}
		held[action.Action] = true
		spec, isTool := specs[action.Action]
		if !isTool {
			t.Errorf("the catalogue holds %q, which is no dispatch tool", action.Action)
			continue
		}
		if action.Description != spec.Description {
			t.Errorf("%q serves a description the tool spec does not: %q", action.Action, action.Description)
		}
		if !reflect.DeepEqual(action.Request, spec.Arguments) {
			t.Errorf("%q serves arguments the tool spec does not", action.Action)
		}
		if string(action.Example) != string(spec.Example) {
			t.Errorf("%q serves the example %s, want the tool spec's %s", action.Action, action.Example, spec.Example)
		}
		if len(action.Routes) == 0 {
			t.Errorf("%q names no route, so nothing performs it", action.Action)
		}
		for _, route := range action.Routes {
			if !mutating[route.Method+" "+route.Pattern] {
				t.Errorf("%q names %s %s, which is no write of the route table", action.Action, route.Method, route.Pattern)
			}
		}
	}

	t.Run("a tool naming a row the table does not hold fails the build", func(t *testing.T) {
		withThrowawayToolRoutes(t, "dispatch_whoami", goingToolRoute{
			Method: http.MethodPost, Pattern: "/api/v1/widgets/{id}/paint",
			Path: map[string]string{"id": "widget"},
		})
		_, err := buildGoingCatalogue(routes, apiV1)
		if err == nil || !strings.Contains(err.Error(), "dispatch_whoami: POST /api/v1/widgets/{id}/paint is no row of the route table") {
			t.Fatalf("the build answered %v, want the row named as no row of the table", err)
		}
	})

	t.Run("a tool naming a read row fails the build", func(t *testing.T) {
		withThrowawayToolRoutes(t, "dispatch_whoami", goingToolRoute{
			Method: http.MethodGet, Pattern: "/api/v1/projects", Path: map[string]string{},
		})
		_, err := buildGoingCatalogue(routes, apiV1)
		if err == nil || !strings.Contains(err.Error(), "dispatch_whoami: GET /api/v1/projects is no write of the route table") {
			t.Fatalf("the build answered %v, want the row named as no write", err)
		}
	})

	t.Run("rows named for a tool that does not exist fail the build", func(t *testing.T) {
		withThrowawayToolRoutes(t, "dispatch_paint_widget", goingToolRoute{
			Method: http.MethodPost, Pattern: "/api/v1/projects", Path: map[string]string{},
		})
		_, err := buildGoingCatalogue(routes, apiV1)
		if err == nil || !strings.Contains(err.Error(), "dispatch_paint_widget: no dispatch tool of that name") {
			t.Fatalf("the build answered %v, want the tool name refused", err)
		}
	})

	t.Run("a placeholder no argument of the tool fills fails the build", func(t *testing.T) {
		withThrowawayToolRoutes(t, "dispatch_whoami", goingToolRoute{
			Method: http.MethodPost, Pattern: "/api/v1/issues/{key}/claim",
			Path: map[string]string{"key": "issue"},
		})
		_, err := buildGoingCatalogue(routes, apiV1)
		if err == nil || !strings.Contains(err.Error(), `dispatch_whoami: {key} is bound to "issue", which is no argument of the tool`) {
			t.Fatalf("the build answered %v, want the binding refused", err)
		}
	})
}

// TestTheCatalogueLeavesOutEachToolItsListNames: each tool goingToolsLeftOut names is a dispatch
// tool, named once and with a reason, that goingToolRoutes gives no row, and the /api/v1
// description names it.
func TestTheCatalogueLeavesOutEachToolItsListNames(t *testing.T) {
	t.Parallel()
	specs := map[string]bool{}
	for _, spec := range contracts.DispatchTools {
		specs[spec.Name] = true
	}
	description := goingCatalogueDescription()
	named := map[string]bool{}
	for _, left := range goingToolsLeftOut {
		if named[left.Tool] {
			t.Errorf("goingToolsLeftOut names %s twice", left.Tool)
		}
		named[left.Tool] = true
		if !specs[left.Tool] {
			t.Errorf("goingToolsLeftOut names %s, which is no dispatch tool", left.Tool)
		}
		if strings.TrimSpace(left.Reason) == "" {
			t.Errorf("goingToolsLeftOut gives %s no reason", left.Tool)
		}
		if _, held := goingToolRoutes[left.Tool]; held {
			t.Errorf("goingToolRoutes gives %s rows, which goingToolsLeftOut leaves out", left.Tool)
		}
		if !strings.Contains(description, left.Tool) || !strings.Contains(description, left.Reason) {
			t.Errorf("the catalogue's description %q does not name %s and its reason", description, left.Tool)
		}
	}
}

// TestTheMutatingRoutesNoToolSpecNames: the catalogue's gap, named rather than refused. A write
// of the served table no catalogue action performs is an operation the bar cannot yet propose,
// or, for the writes of the tools goingToolsLeftOut names and the document header's review
// route, one it must never propose, and the list is committed here so a write added later is
// either given a tool or added to it.
func TestTheMutatingRoutesNoToolSpecNames(t *testing.T) {
	t.Parallel()
	routes := (&server{}).routes()
	performed := map[string]bool{}
	for _, rows := range goingToolRoutes {
		for _, row := range rows {
			performed[row.Method+" "+row.Pattern] = true
		}
	}
	gap := make([]string, 0, len(routes))
	for name := range mutatingRoutes(routes, apiV1) {
		if !performed[name] {
			gap = append(gap, name)
		}
	}
	sort.Strings(gap)
	t.Logf("%d writes of the route table no dispatch tool performs:\n%s", len(gap), strings.Join(gap, "\n"))
	if !slices.Equal(gap, goingMutatingRoutesWithNoTool) {
		t.Fatalf("the writes no tool performs are:\n%s\n\nupdate goingMutatingRoutesWithNoTool, or give the new write a tool in goingToolRoutes", strings.Join(gap, "\n"))
	}
}

// TestEveryGoingActionAcceptsItsExampleAndRefusesAMissingArgument: each entry's schema accepts
// the call the tool spec carries, and refuses that call with any one required argument left out.
func TestEveryGoingActionAcceptsItsExampleAndRefusesAMissingArgument(t *testing.T) {
	t.Parallel()
	catalogue, err := buildGoingCatalogue((&server{}).routes(), apiV1)
	if err != nil {
		t.Fatalf("build the catalogue: %v", err)
	}
	for _, action := range catalogue.Actions() {
		t.Run(action.Action, func(t *testing.T) {
			var example map[string]any
			if err := json.Unmarshal(action.Example, &example); err != nil {
				t.Fatalf("decode the example call: %v", err)
			}
			if refusal := checkGoingArguments(action.Request, example); refusal != "" {
				t.Fatalf("the schema refused its own example %s: %s", action.Example, refusal)
			}
			for _, field := range action.Request {
				if !field.Required {
					continue
				}
				short := maps.Clone(example)
				delete(short, field.Name)
				refusal := checkGoingArguments(action.Request, short)
				if !strings.Contains(refusal, `argument "`+field.Name+`" is required`) {
					t.Errorf("a call without %q was refused %q, want it named as required", field.Name, refusal)
				}
			}
		})
	}
}

// countingDoer is an HTTP client that records what it was asked to send, so a test can prove
// nothing was sent at all.
type countingDoer struct {
	requests []*http.Request
}

func (d *countingDoer) Do(request *http.Request) (*http.Response, error) {
	d.requests = append(d.requests, request)
	return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Request: request}, nil
}

// TestAGoingActionTheCatalogueDoesNotHoldIsRefusedWithNoRequestMade: a proposal naming an action
// nobody serves is refused with the caller's own error, and the client is never asked to send
// anything. The action it does hold is the control: that one is sent.
func TestAGoingActionTheCatalogueDoesNotHoldIsRefusedWithNoRequestMade(t *testing.T) {
	t.Parallel()
	catalogue, err := BuildGoingCatalogue()
	if err != nil {
		t.Fatalf("build the catalogue: %v", err)
	}
	doer := &countingDoer{}
	caller := GoingCaller{Catalogue: catalogue, BaseURL: "https://dispatch.invalid", Doer: doer}

	_, err = caller.Do(context.Background(), "dispatch_paint_widget", map[string]any{"id": "7"})
	var unknown GoingUnknownActionError
	if !errors.As(err, &unknown) || unknown.Action != "dispatch_paint_widget" {
		t.Fatalf("the caller answered %v, want the unknown action refused by name", err)
	}
	if len(doer.requests) != 0 {
		t.Fatalf("the caller sent %d request(s) for an action the catalogue does not hold", len(doer.requests))
	}

	// A read tool is no action of the catalogue either: the catalogue is the tools that write.
	_, err = caller.Do(context.Background(), "dispatch_search", map[string]any{"query": "astrolabe"})
	if !errors.As(err, &unknown) || unknown.Action != "dispatch_search" {
		t.Fatalf("the caller answered %v, want the read tool refused by name", err)
	}

	// A call the action's own schema refuses is the same: refused before anything is sent.
	_, err = caller.Do(context.Background(), "dispatch_issue", map[string]any{"project": "INFRA"})
	var refused GoingArgumentError
	if !errors.As(err, &refused) || !strings.Contains(refused.Reason, `argument "title" is required`) {
		t.Fatalf("the caller answered %v, want the missing title refused", err)
	}
	if len(doer.requests) != 0 {
		t.Fatalf("the caller sent %d request(s) for a call the schema refuses", len(doer.requests))
	}

	response, err := caller.Do(context.Background(), "dispatch_issue", map[string]any{"project": "INFRA", "title": "A new issue"})
	if err != nil {
		t.Fatalf("perform an action the catalogue holds: %v", err)
	}
	if response.StatusCode != http.StatusOK || len(doer.requests) != 1 {
		t.Fatalf("the caller sent %d request(s), want the one action it holds", len(doer.requests))
	}
	sent := doer.requests[0]
	if sent.Method != http.MethodPost || sent.URL.String() != "https://dispatch.invalid/api/v1/issues" {
		t.Fatalf("the caller sent %s %s", sent.Method, sent.URL)
	}

	t.Run("a placeholder is filled from the arguments rather than sent as a body field", func(t *testing.T) {
		doer := &countingDoer{}
		caller := GoingCaller{Catalogue: catalogue, BaseURL: "https://dispatch.invalid", Doer: doer}
		if _, err := caller.Do(context.Background(), "dispatch_claim", map[string]any{"issue": "INFRA-1042"}); err != nil {
			t.Fatalf("claim an issue: %v", err)
		}
		sent := doer.requests[0]
		if sent.Method != http.MethodPost || sent.URL.Path != "/api/v1/issues/INFRA-1042/claim" {
			t.Fatalf("the caller sent %s %s", sent.Method, sent.URL.Path)
		}
	})

	t.Run("the argument that tells two rows apart picks the row", func(t *testing.T) {
		doer := &countingDoer{}
		caller := GoingCaller{Catalogue: catalogue, BaseURL: "https://dispatch.invalid", Doer: doer}
		if _, err := caller.Do(context.Background(), "dispatch_claim", map[string]any{"issue": "INFRA-1042", "release": true}); err != nil {
			t.Fatalf("release a claim: %v", err)
		}
		sent := doer.requests[0]
		if sent.Method != http.MethodDelete || sent.URL.Path != "/api/v1/issues/INFRA-1042/claim" {
			t.Fatalf("the caller sent %s %s", sent.Method, sent.URL.Path)
		}
	})

	// Each option of the status change is the argument that picks its route: the PATCH takes no
	// option and would drop it. A status change with no option still takes the PATCH.
	t.Run("an option of the status change picks its route, and a call with none the PATCH", func(t *testing.T) {
		for _, option := range []string{optionIncludeChildren, optionUnlinkChildren, optionIncludeParent} {
			doer := &countingDoer{}
			caller := GoingCaller{Catalogue: catalogue, BaseURL: "https://dispatch.invalid", Doer: doer}
			arguments := map[string]any{"issue": "INFRA-1042", "status": "in_progress", option: true}
			if _, err := caller.Do(context.Background(), "dispatch_issue_update", arguments); err != nil {
				t.Fatalf("a status change with %s: %v", option, err)
			}
			sent := doer.requests[0]
			if sent.Method != http.MethodPost || sent.URL.Path != "/api/v1/issues/INFRA-1042/status-change" {
				t.Fatalf("a status change with %s was sent as %s %s", option, sent.Method, sent.URL.Path)
			}
			var body map[string]any
			if err := json.NewDecoder(sent.Body).Decode(&body); err != nil {
				t.Fatalf("read the body of a status change with %s: %v", option, err)
			}
			if want := map[string]any{"status": "in_progress", option: true}; !reflect.DeepEqual(body, want) {
				t.Fatalf("a status change with %s sent %v, want %v", option, body, want)
			}
		}
		doer := &countingDoer{}
		caller := GoingCaller{Catalogue: catalogue, BaseURL: "https://dispatch.invalid", Doer: doer}
		if _, err := caller.Do(context.Background(), "dispatch_issue_update", map[string]any{"issue": "INFRA-1042", "status": "in_progress"}); err != nil {
			t.Fatalf("a status change with no option: %v", err)
		}
		sent := doer.requests[0]
		if sent.Method != http.MethodPatch || sent.URL.Path != "/api/v1/issues/INFRA-1042" {
			t.Fatalf("a status change with no option was sent as %s %s", sent.Method, sent.URL.Path)
		}
	})

	t.Run("a row addressing the calling session takes it from the caller", func(t *testing.T) {
		doer := &countingDoer{}
		caller := GoingCaller{Catalogue: catalogue, BaseURL: "https://dispatch.invalid", Session: "sess-7", Doer: doer}
		arguments := map[string]any{"ask": "01234567-0000-4000-8000-000000000001"}
		if _, err := caller.Do(context.Background(), "dispatch_follow", arguments); err != nil {
			t.Fatalf("follow an ask: %v", err)
		}
		sent := doer.requests[0]
		if sent.Method != http.MethodPut || sent.URL.Path != "/api/v1/asks/01234567-0000-4000-8000-000000000001/followers/sess-7" {
			t.Fatalf("the caller sent %s %s", sent.Method, sent.URL.Path)
		}

		// A caller that is no session fills no such row, and the refusal says what each row
		// wanted rather than sending a request to a path with a hole in it.
		doer = &countingDoer{}
		caller = GoingCaller{Catalogue: catalogue, BaseURL: "https://dispatch.invalid", Doer: doer}
		_, err := caller.Do(context.Background(), "dispatch_follow", arguments)
		var refused GoingArgumentError
		if !errors.As(err, &refused) || !strings.Contains(refused.Reason, "the calling session") {
			t.Fatalf("the caller answered %v, want the rows' needs named", err)
		}
		if len(doer.requests) != 0 {
			t.Fatalf("the caller sent %d request(s) for a call no row takes", len(doer.requests))
		}
	})

	t.Run("a follow and an unfollow name an ask or a comment, and one naming both or neither is refused with no request", func(t *testing.T) {
		const ask, comment = "01234567-0000-4000-8000-000000000001", "01234567-0000-4000-8000-000000000002"
		for _, row := range []struct{ action, argument, id, method, path string }{
			{"dispatch_follow", "ask", ask, http.MethodPut, "/api/v1/asks/" + ask + "/followers/sess-7"},
			{"dispatch_unfollow", "ask", ask, http.MethodDelete, "/api/v1/asks/" + ask + "/followers/sess-7"},
			{"dispatch_follow", "comment", comment, http.MethodPut, "/api/v1/comments/" + comment + "/followers/sess-7"},
			{"dispatch_unfollow", "comment", comment, http.MethodDelete, "/api/v1/comments/" + comment + "/followers/sess-7"},
		} {
			doer := &countingDoer{}
			caller := GoingCaller{Catalogue: catalogue, BaseURL: "https://dispatch.invalid", Session: "sess-7", Doer: doer}
			if _, err := caller.Do(context.Background(), row.action, map[string]any{row.argument: row.id}); err != nil {
				t.Fatalf("%s an %s: %v", row.action, row.argument, err)
			}
			if sent := doer.requests[0]; sent.Method != row.method || sent.URL.Path != row.path {
				t.Fatalf("%s an %s was sent as %s %s, want %s %s", row.action, row.argument, sent.Method, sent.URL.Path, row.method, row.path)
			}
		}
		for _, action := range []string{"dispatch_follow", "dispatch_unfollow"} {
			for name, arguments := range map[string]map[string]any{
				"both":    {"ask": ask, "comment": comment},
				"neither": {},
			} {
				doer := &countingDoer{}
				caller := GoingCaller{Catalogue: catalogue, BaseURL: "https://dispatch.invalid", Session: "sess-7", Doer: doer}
				_, err := caller.Do(context.Background(), action, arguments)
				var refused GoingArgumentError
				if !errors.As(err, &refused) || !strings.Contains(refused.Reason, "exactly one of ask and comment") {
					t.Fatalf("%s naming %s answered %v, want the exactly-one refusal", action, name, err)
				}
				if len(doer.requests) != 0 {
					t.Fatalf("%s naming %s sent %d request(s)", action, name, len(doer.requests))
				}
			}
		}
	})
}

// TestAGoingResultCallNamingAProjectFillsNoRoute: dispatch_result's project form is a CI job's
// write with its own results token, which no session holds, so the catalogue gives it no row: a
// call that names project and no issue fills neither row of dispatch_result, and the caller
// refuses it before any request, naming what the issue row needs.
func TestAGoingResultCallNamingAProjectFillsNoRoute(t *testing.T) {
	t.Parallel()
	catalogue, err := BuildGoingCatalogue()
	if err != nil {
		t.Fatalf("build the catalogue: %v", err)
	}
	doer := &countingDoer{}
	caller := GoingCaller{Catalogue: catalogue, BaseURL: "https://dispatch.invalid", Doer: doer}
	_, err = caller.Do(context.Background(), "dispatch_result", map[string]any{
		"project": "ACME", "check": "p-1", "verdict": "pass",
		"commit": "1111111111111111111111111111111111111111",
	})
	var refused GoingArgumentError
	if !errors.As(err, &refused) || !strings.Contains(refused.Reason, "POST /api/v1/issues/{key}/results needs issue") {
		t.Fatalf("the caller answered %v, want the project form refused naming what the issue row needs", err)
	}
	if len(doer.requests) != 0 {
		t.Fatalf("the caller sent %d request(s) for a call no row takes", len(doer.requests))
	}
}

// TestAGoingCallerNamesItsRunOnEveryWriteItMakes: a caller acting for a run sends the run in
// contracts.GoingRunHeader on every request Do makes, whichever row the action takes, so the
// server can name each node the write changes as changed by that run. A caller acting for no run
// sends no such header.
func TestAGoingCallerNamesItsRunOnEveryWriteItMakes(t *testing.T) {
	t.Parallel()
	catalogue, err := BuildGoingCatalogue()
	if err != nil {
		t.Fatalf("build the catalogue: %v", err)
	}
	const run = "01234567-89ab-4cde-8f01-23456789abcd"
	doer := &countingDoer{}
	caller := GoingCaller{Catalogue: catalogue, BaseURL: "https://dispatch.invalid", Session: "sess-7", Run: run, Doer: doer}
	for _, call := range []struct {
		action    string
		arguments map[string]any
	}{
		{"dispatch_issue", map[string]any{"project": "ACME", "title": "A new issue"}},
		{"dispatch_claim", map[string]any{"issue": "ACME-1042", "release": true}},
		{"dispatch_follow", map[string]any{"ask": "01234567-0000-4000-8000-000000000001"}},
	} {
		if _, err := caller.Do(context.Background(), call.action, call.arguments); err != nil {
			t.Fatalf("perform %s: %v", call.action, err)
		}
	}
	if len(doer.requests) != 3 {
		t.Fatalf("the caller sent %d request(s), want one for each of its 3 actions", len(doer.requests))
	}
	for _, sent := range doer.requests {
		if named := sent.Header.Values(contracts.GoingRunHeader); len(named) != 1 || named[0] != run {
			t.Errorf("the caller's %s %s names the run %v in %s, want %s once", sent.Method, sent.URL.Path, named, contracts.GoingRunHeader, run)
		}
	}

	doer = &countingDoer{}
	caller = GoingCaller{Catalogue: catalogue, BaseURL: "https://dispatch.invalid", Doer: doer}
	if _, err := caller.Do(context.Background(), "dispatch_issue", map[string]any{"project": "ACME", "title": "A new issue"}); err != nil {
		t.Fatalf("perform dispatch_issue for no run: %v", err)
	}
	if named := doer.requests[0].Header.Values(contracts.GoingRunHeader); len(named) != 0 {
		t.Fatalf("a caller acting for no run sent %s %v, want none", contracts.GoingRunHeader, named)
	}
}

// TestAGoingRelationOutsideBothEdgeFamiliesFails: a catalogue entry names the relations its
// verbs write, and a name in neither edge family — the global relation names
// (model.GraphEdgeKinds) and the `block[]` attributes of the typed blocks (pmdoc.LinkKinds) — is
// refused, so no entry can promise an edge the graph has no kind for.
func TestAGoingRelationOutsideBothEdgeFamiliesFails(t *testing.T) {
	// Not parallel: it adds a tool's rows to goingToolRoutes (withThrowawayToolRoutes), the table every
	// server of the package reads at Register.
	families := edgeFamilies()
	for _, relation := range append(slices.Clone(model.GraphEdgeKinds), pmdoc.LinkKinds()...) {
		if !slices.Contains(families, relation) {
			t.Errorf("the catalogue reads no %q, which one of the two edge families declares", relation)
		}
	}
	if slices.Contains(families, "reminds_of") {
		t.Fatal("reminds_of is a relation one of the edge families declares; pick a name neither has")
	}

	withThrowawayToolRoutes(t, "dispatch_whoami", goingToolRoute{
		Method: http.MethodPost, Pattern: "/api/v1/projects", Path: map[string]string{},
		Relations: []string{"mentions", "reminds_of"},
	})
	_, err := buildGoingCatalogue((&server{}).routes(), apiV1)
	if err == nil || !strings.Contains(err.Error(), `relation "reminds_of" is neither a structural edge kind`) {
		t.Fatalf("the build answered %v, want the relation in neither family named", err)
	}
	if strings.Contains(err.Error(), `relation "mentions"`) {
		t.Fatalf("the build refused a relation one family declares: %v", err)
	}
}

// TestTheGoingCatalogueIsMountedOnTheServedTable: the server builds each catalogue from the table
// it mounts, so each route serves what the tests above check rather than a copy built elsewhere:
// GET /api/v1/going/catalogue the /api/v1 rows, and GET /api/v2/going-actions, read whole by
// default, the /api/v2 rows with each state route's fixed body.
func TestTheGoingCatalogueIsMountedOnTheServedTable(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	t.Run("v1", func(t *testing.T) {
		response := dispatchRequest(t, handler, http.MethodGet, "/api/v1/going/catalogue", nil, "alice")
		if response.Code != http.StatusOK {
			t.Fatalf("GET the catalogue: status=%d body=%s", response.Code, response.Body.String())
		}
		body := decodeBody[goingCatalogueBody](t, response)
		if body.Total != len(body.Actions) || body.Total != len(goingToolRoutes) {
			t.Fatalf("the catalogue served %d of %d actions, want the %d tool specs that write", len(body.Actions), body.Total, len(goingToolRoutes))
		}
		for _, action := range body.Actions {
			if action.Action != "dispatch_issue" {
				continue
			}
			want := ""
			for _, tool := range contracts.DispatchTools {
				if tool.Name == action.Action {
					want = tool.Description
				}
			}
			if want == "" || action.Description != want {
				t.Fatalf("the issue create's description is %q, want the tool spec's own, %q", action.Description, want)
			}
			if len(action.Routes) != 1 || action.Routes[0].Method != http.MethodPost || action.Routes[0].Pattern != "/api/v1/issues" {
				t.Fatalf("the issue create names the routes %v", action.Routes)
			}
			return
		}
		t.Fatalf("the served catalogue holds no issue create: %d actions", len(body.Actions))
	})
	t.Run("v2", func(t *testing.T) {
		response := dispatchRequest(t, handler, http.MethodGet, goingActionsPath, nil, "alice")
		if response.Code != http.StatusOK {
			t.Fatalf("GET the catalogue: status=%d body=%s", response.Code, response.Body.String())
		}
		body := decodeBody[page[goingActionV2]](t, response)
		// A tool whose /api/v2 rows await their routes names none, and the catalogue serves no
		// action for it.
		actions := map[string]goingActionV2{}
		for _, action := range body.Items {
			actions[action.Action] = action
		}
		performed := 0
		for tool, rows := range goingToolRoutesV2 {
			_, served := actions[tool]
			switch {
			case len(rows) > 0:
				performed++
			case served:
				t.Errorf("the catalogue serves %s, whose /api/v2 rows await their routes, so nothing can perform it", tool)
			}
		}
		if body.Total != len(body.Items) || body.Total != performed || body.Limit != body.Total || body.Offset != 0 {
			t.Fatalf("the catalogue served %d of %d actions at limit %d, want every one of the %d tool specs that write and name a /api/v2 row, on one page",
				len(body.Items), body.Total, body.Limit, performed)
		}
		if routes := actions["dispatch_issue"].Routes; len(routes) != 1 || routes[0].Method != http.MethodPost ||
			routes[0].Pattern != "/api/v2/issues" || routes[0].Body != nil {
			t.Fatalf("the issue create names the routes %+v, want POST /api/v2/issues with no fixed body", routes)
		}
		resolve := actions["dispatch_resolve_ask"].Routes
		if len(resolve) != 2 || resolve[0].Method != http.MethodPut || resolve[0].Pattern != "/api/v2/asks/{id}/state" ||
			resolve[1].Method != http.MethodPut || resolve[1].Pattern != "/api/v2/asks/{id}/state" ||
			!reflect.DeepEqual(resolve[0].Body, map[string]any{"state": "resolved"}) ||
			!reflect.DeepEqual(resolve[1].Body, map[string]any{"state": "retracted"}) {
			t.Fatalf("the ask resolve names the routes %+v, want PUT /api/v2/asks/{id}/state carrying state resolved, then retracted", resolve)
		}
	})
}

// TestTheV2GoingTableIsTheSuccessorsOfTheV1Table: each tool's /api/v2 rows are the routes that
// answer its /api/v1 rows under /api/v2 (each v1 row's Successor), no more and no fewer; a /api/v1
// row that names no Successor has
// no /api/v2 route to answer it and must be on the awaiting list (testdata/v1-awaiting-v2-routes.txt);
// the /api/v2 catalogue builds on the served table, and a /api/v2 row naming a route of /api/v1, or
// fixing a body member the tool takes as an argument, fails the build.
func TestTheV2GoingTableIsTheSuccessorsOfTheV1Table(t *testing.T) {
	// Not parallel: its subtests add a tool's rows to goingToolRoutesV2, the table every server of
	// the package reads at Register.
	served := &server{}
	routes := served.routes()
	declared := map[string]bool{}
	successors := map[string]string{}
	for _, row := range v1Declarations() {
		name := row.Method + " " + row.Pattern
		declared[name] = true
		if row.Successor.Method != "" {
			successors[name] = row.Successor.Method + " /api/v2" + row.Successor.Pattern
		}
	}
	awaiting := readAwaitingV2Routes(t)
	if len(goingToolRoutesV2) != len(goingToolRoutes) {
		t.Fatalf("the /api/v2 table names %d tools, the /api/v1 table %d", len(goingToolRoutesV2), len(goingToolRoutes))
	}
	for tool, rows := range goingToolRoutes {
		var want, got []string
		for _, row := range rows {
			name := row.Method + " " + row.Pattern
			if !declared[name] {
				t.Fatalf("%s: %s is no v1 row", tool, name)
			}
			next, named := successors[name]
			if !named {
				if !slices.Contains(awaiting, name) {
					t.Errorf("%s: %s names no Successor and is not on %s", tool, name, v1AwaitingV2List)
				}
				continue
			}
			if !slices.Contains(want, next) {
				want = append(want, next)
			}
		}
		for _, row := range goingToolRoutesV2[tool] {
			if name := row.Method + " " + row.Pattern; !slices.Contains(got, name) {
				got = append(got, name)
			}
		}
		sort.Strings(want)
		sort.Strings(got)
		if !slices.Equal(got, want) {
			t.Errorf("%s names the /api/v2 rows %v, want the successors of its /api/v1 rows %v", tool, got, want)
		}
	}
	if _, err := buildGoingCatalogue(routes, apiV2); err != nil {
		t.Fatalf("build the /api/v2 catalogue of the served table: %v", err)
	}

	t.Run("a v2 row naming a route of /api/v1 fails the build", func(t *testing.T) {
		goingToolRoutesV2["dispatch_whoami"] = []goingToolRoute{{Method: http.MethodPost, Pattern: "/api/v1/projects", Path: map[string]string{}}}
		t.Cleanup(func() { delete(goingToolRoutesV2, "dispatch_whoami") })
		_, err := buildGoingCatalogue(routes, apiV2)
		if err == nil || !strings.Contains(err.Error(), "dispatch_whoami: POST /api/v1/projects is no row of the route table") {
			t.Fatalf("the build answered %v, want the v1 row named as no row of the /api/v2 table", err)
		}
	})
	t.Run("a fixed body member the tool takes as an argument fails the build", func(t *testing.T) {
		goingToolRoutesV2["dispatch_search"] = []goingToolRoute{{
			Method: http.MethodPost, Pattern: "/api/v2/projects", Path: map[string]string{}, Body: map[string]any{"query": "fixed"},
		}}
		t.Cleanup(func() { delete(goingToolRoutesV2, "dispatch_search") })
		_, err := buildGoingCatalogue(routes, apiV2)
		if err == nil || !strings.Contains(err.Error(), `fixes the body member "query", which is an argument of the tool`) {
			t.Fatalf("the build answered %v, want the fixed member refused", err)
		}
	})
}

// handlerDoer performs a caller's request against a handler as a person at a browser, recording
// the body each request sent.
type handlerDoer struct {
	handler http.Handler
	login   string
	sent    []map[string]any
}

func (d *handlerDoer) Do(request *http.Request) (*http.Response, error) {
	data, err := io.ReadAll(request.Body)
	if err != nil {
		return nil, err
	}
	var body map[string]any
	if err := json.Unmarshal(data, &body); err != nil {
		return nil, err
	}
	d.sent = append(d.sent, body)
	request.Body = io.NopCloser(bytes.NewReader(data))
	request.Header.Set("X-Dispatch-User", d.login)
	response := httptest.NewRecorder()
	d.handler.ServeHTTP(response, request)
	answer := response.Result()
	answer.Request = request
	return answer, nil
}

// TestTheV2ClaimFollowAndResolveRunThroughTheCallerAgainstV2: the /api/v2 catalogue's claim action,
// both its rows, its follow and unfollow of an ask, and the ask resolve with its fixed state, performed by
// GoingCaller against /api/v2 of a running server, each send the row's method to the path its
// arguments fill, are answered the status the route answers, and send no body member their route
// does not declare: the argument that picks the row stays out, and the state is the row's own.
func TestTheV2ClaimFollowAndResolveRunThroughTheCallerAgainstV2(t *testing.T) {
	t.Parallel()
	tour := newRouteTour(t)
	issue := tour.issue(t)
	ask := tour.ask(t, issue)
	doer := &handlerDoer{handler: tour.handler, login: "alice"}
	caller := GoingCaller{Catalogue: tour.served.goingV2, BaseURL: "https://dispatch.invalid", Session: tourRecipient, Doer: doer}
	for _, call := range []struct {
		action    string
		arguments map[string]any
		route     string
		path      string
		status    int
	}{
		{"dispatch_claim", map[string]any{"issue": issue.Key, "release": false}, "PUT /api/v2/issues/{key}/claim", "/api/v2/issues/" + issue.Key + "/claim", http.StatusOK},
		{"dispatch_claim", map[string]any{"issue": issue.Key, "release": true}, "DELETE /api/v2/issues/{key}/claim", "/api/v2/issues/" + issue.Key + "/claim", http.StatusOK},
		{"dispatch_follow", map[string]any{"ask": ask}, "PUT /api/v2/asks/{id}/followers/{session_id}",
			"/api/v2/asks/" + ask + "/followers/" + tourRecipient, http.StatusOK},
		{"dispatch_unfollow", map[string]any{"ask": ask}, "DELETE /api/v2/asks/{id}/followers/{session_id}",
			"/api/v2/asks/" + ask + "/followers/" + tourRecipient, http.StatusNoContent},
		{"dispatch_resolve_ask", map[string]any{"ask": ask, "kind": "retracted", "reason": "The tour has its answer elsewhere."},
			"PUT /api/v2/asks/{id}/state", "/api/v2/asks/" + ask + "/state", http.StatusOK},
	} {
		method, pattern, _ := strings.Cut(call.route, " ")
		route := tour.requireMounted(t, method, strings.TrimPrefix(pattern, "/api/v2"))
		response, err := caller.Do(t.Context(), call.action, call.arguments)
		if err != nil {
			t.Fatalf("%s %v: %v", call.action, call.arguments, err)
		}
		answer, _ := io.ReadAll(response.Body)
		if sent := response.Request.Method + " " + response.Request.URL.Path; response.StatusCode != call.status ||
			sent != route.Method+" "+call.path {
			t.Fatalf("%s %v: %s answered %d %s, want %s %s answered %d", call.action, call.arguments, sent, response.StatusCode, answer,
				route.Method, call.path, call.status)
		}
		declared := jsonMembersOf(route.Body)
		for member := range doer.sent[len(doer.sent)-1] {
			if !declared[member] {
				t.Errorf("%s %v sent the member %q, which %s does not declare", call.action, call.arguments, member, call.route)
			}
		}
	}
	var kind string
	if err := tour.database.Pool.QueryRow(t.Context(), `select resolution->>'kind' from asks where id = $1`, ask).Scan(&kind); err != nil {
		t.Fatalf("read the ask: %v", err)
	}
	if kind != "retracted" {
		t.Fatalf("the ask's resolution is %q, want retracted by the resolve sent with kind retracted", kind)
	}
}

// jsonMembersOf is every top-level JSON member a route's body declares, over its type or each of
// its union's arms, an embedded struct's members included (membersDeclaredBy).
func jsonMembersOf(body requestBody) map[string]bool {
	members := map[string]bool{}
	types := []any{body.Type}
	for _, arm := range body.Arms {
		types = append(types, arm)
	}
	for _, value := range types {
		if value == nil {
			continue
		}
		for name := range membersDeclaredBy(reflect.TypeOf(value)) {
			members[name] = true
		}
	}
	return members
}
