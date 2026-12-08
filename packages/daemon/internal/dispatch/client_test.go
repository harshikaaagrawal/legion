package dispatch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

const dispatchToken = "dispatch-test-token"

func TestDeliveryRankDecodesDecisionAndUnread(t *testing.T) {
	for _, tc := range []struct {
		name                                 string
		returned, starting, holding, waiting []string
		body, reply                          string
		want                                 DeliveryRankAnswer
	}{
		{
			name:     "decision",
			returned: []string{"LEGION-7", "LEGION-3"}, starting: []string{"LEGION-1", "LEGION-9"},
			holding: []string{"LEGION-4"}, waiting: []string{"LEGION-3", "LEGION-9"},
			body:  `{"returned":["LEGION-7","LEGION-3"],"starting":["LEGION-1","LEGION-9"],"holding":["LEGION-4"],"waiting":["LEGION-3","LEGION-9"]}`,
			reply: `{"project":"LEGION","rank_order":"priority_first","bands":[{"band":"P1","returned":["LEGION-3"],"starting":["LEGION-9","LEGION-1"]},{"band":"none","returned":["LEGION-7"],"starting":[]}],"first":"LEGION-3","holders":[{"issue":"LEGION-4","below_first":true}],"read_set":{"issues":{"LEGION-1":12,"LEGION-3":4,"LEGION-4":10,"LEGION-7":9,"LEGION-9":2,"OTHER-5":31},"projects":{"LEGION":7,"OTHER":3}},"hidden_inputs":true,"read_at":"2026-12-01T14:00:00.123456Z"}`,
			want: DeliveryRankAnswer{Decision: &RankDecision{
				Project: "LEGION", Setting: "priority_first",
				Bands: []RankBand{
					{Band: "P1", Returned: []string{"LEGION-3"}, Starting: []string{"LEGION-9", "LEGION-1"}},
					{Band: "none", Returned: []string{"LEGION-7"}, Starting: []string{}},
				},
				First:   "LEGION-3",
				Holders: []RankHolder{{Issue: "LEGION-4", BelowFirst: true}},
				ReadSet: RankReadSet{
					Issues:   map[string]int64{"LEGION-1": 12, "LEGION-3": 4, "LEGION-4": 10, "LEGION-7": 9, "LEGION-9": 2, "OTHER-5": 31},
					Projects: map[string]int64{"LEGION": 7, "OTHER": 3},
				},
				HiddenInputs: true, ReadAt: time.Date(2026, 12, 1, 14, 0, 0, 123456000, time.UTC),
			}},
		},
		{
			name:     "decision with no first",
			starting: []string{"LEGION-1"}, holding: []string{"LEGION-4"},
			body:  `{"returned":[],"starting":["LEGION-1"],"holding":["LEGION-4"],"waiting":[]}`,
			reply: `{"project":"LEGION","rank_order":"board_rank_alone","bands":[{"band":"all","returned":[],"starting":["LEGION-1"]}],"first":null,"holders":[{"issue":"LEGION-4","below_first":false}],"read_set":{"issues":{"LEGION-1":12,"LEGION-4":10},"projects":{"LEGION":7}},"hidden_inputs":false,"read_at":"2026-12-01T14:00:00Z"}`,
			want: DeliveryRankAnswer{Decision: &RankDecision{
				Project: "LEGION", Setting: "board_rank_alone",
				Bands:   []RankBand{{Band: "all", Returned: []string{}, Starting: []string{"LEGION-1"}}},
				Holders: []RankHolder{{Issue: "LEGION-4"}},
				ReadSet: RankReadSet{Issues: map[string]int64{"LEGION-1": 12, "LEGION-4": 10}, Projects: map[string]int64{"LEGION": 7}},
				ReadAt:  time.Date(2026, 12, 1, 14, 0, 0, 0, time.UTC),
			}},
		},
		{
			name:  "unread",
			body:  `{"returned":[],"starting":[],"holding":[],"waiting":[]}`,
			reply: `{"project":"LEGION","unread":{"code":"RANK_BOUND","reason":"A bound stopped the read."},"read_at":"2026-12-01T14:00:00Z"}`,
			want:  DeliveryRankAnswer{Unread: &RankUnread{Code: "RANK_BOUND", Reason: "A bound stopped the read."}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.Path != "/api/v1/projects/LEGION/delivery-rank" {
					t.Errorf("request = %s %s, want POST /api/v1/projects/LEGION/delivery-rank", r.Method, r.URL.Path)
				}
				assertBearer(t, r)
				var body json.RawMessage
				decodeJSON(t, r, &body)
				if string(body) != tc.body {
					t.Errorf("request body = %s, want %s", body, tc.body)
				}
				writeJSON(t, w, json.RawMessage(tc.reply))
			}))
			defer server.Close()
			got, err := New(server.URL, BearerTransport(dispatchToken, nil)).DeliveryRank(context.Background(), "LEGION", tc.returned, tc.starting, tc.holding, tc.waiting)
			if err != nil || !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("DeliveryRank = %+v, %v, want %+v", got, err, tc.want)
			}
		})
	}
}

func TestDeliveryRankDistinguishesRouter404(t *testing.T) {
	for _, tc := range []struct {
		code, message string
		missingRoute  bool
	}{
		{"NOT_FOUND", "no route for POST /api/v1/projects/LEGION/delivery-rank", true},
		{"PROJECT_NOT_FOUND", "project not found", false},
	} {
		t.Run(tc.code, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				writeJSONStatus(t, w, http.StatusNotFound, map[string]string{"code": tc.code, "error": tc.message})
			}))
			defer server.Close()
			got, err := New(server.URL, nil).DeliveryRank(context.Background(), "LEGION", nil, nil, nil, nil)
			var refusal *Error
			if got != (DeliveryRankAnswer{}) || errors.Is(err, ErrNoDeliveryRankRoute) != tc.missingRoute ||
				!errors.As(err, &refusal) || refusal.Code != tc.code || refusal.Message != tc.message {
				t.Fatalf("DeliveryRank = %+v, %v, want a %s refusal, missing route %t", got, err, tc.code, tc.missingRoute)
			}
		})
	}
}

func TestListIssuesFiltersStatusesWithoutChangingDispatchOrder(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/api/v1/issues" {
			t.Fatalf("request = %s %s, want GET /api/v1/issues", r.Method, r.URL.Path)
		}
		if got := r.URL.Query().Get("project"); got != "LEGION" {
			t.Fatalf("project query = %q, want LEGION", got)
		}
		if got := r.URL.Query().Get("status"); got != "" {
			t.Fatalf("status query = %q, want no server-side status filter", got)
		}
		assertBearer(t, r)
		writeJSON(t, w, []map[string]any{
			{"key": "LEGION-1", "title": "Triage", "status": "triage", "rank": "a"},
			{"key": "LEGION-3", "title": "First todo", "status": "todo", "rank": "b", "labels": []string{"frontend", "Legion"}},
			{"key": "LEGION-2", "title": "Second todo", "status": "todo", "rank": "c", "parent": "LEGION-1", "labels": []string{}},
		})
	}))
	defer server.Close()

	issues, err := New(server.URL, BearerTransport(dispatchToken, nil)).ListIssues(context.Background(), "LEGION", []string{"todo"})
	if err != nil {
		t.Fatalf("list issues: %v", err)
	}
	if len(issues) != 2 {
		t.Fatalf("listed issues = %#v, want two todo issues", issues)
	}
	if issues[0].Key != "LEGION-3" || fmt.Sprint(issues[0].Rank) != "b" || !issues[0].HandedOver {
		t.Fatalf("first filtered issue = %#v, want LEGION-3 with Dispatch rank b, handed over (its labels carried Legion)", issues[0])
	}
	if issues[1].Key != "LEGION-2" || fmt.Sprint(issues[1].Rank) != "c" || issues[1].Parent == nil || *issues[1].Parent != "LEGION-1" || issues[1].HandedOver {
		t.Fatalf("second filtered issue = %#v, want LEGION-2 with Dispatch rank c under LEGION-1, not handed over (no labels)", issues[1])
	}
	for i, want := range [][]string{{"frontend", "Legion"}, {}} {
		if !reflect.DeepEqual(issues[i].Labels, want) {
			t.Fatalf("labels of %s = %#v, want %#v as the listing answered them", issues[i].Key, issues[i].Labels, want)
		}
	}
}

// A parent's children are read with the parent alone and no project, so Dispatch answers them in
// every project, and each summary is decoded as the project listing decodes one.
func TestListChildrenAsksForTheParentInEveryProject(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/api/v1/issues" {
			t.Fatalf("request = %s %s, want GET /api/v1/issues", r.Method, r.URL.Path)
		}
		if got := r.URL.Query(); got.Get("parent") != "LEGION-1" || got.Has("project") {
			t.Fatalf("query = %q, want parent LEGION-1 and no project", r.URL.RawQuery)
		}
		assertBearer(t, r)
		writeJSON(t, w, []map[string]any{
			{"key": "LEGION-2", "title": "Own child", "status": "todo", "rank": "a", "parent": "LEGION-1", "labels": []string{"legion"}},
			{"key": "OTHR-5", "title": "Child of another project", "status": "in_progress", "rank": "b", "parent": "LEGION-1", "last_seq": 7},
		})
	}))
	defer server.Close()

	children, err := New(server.URL, BearerTransport(dispatchToken, nil)).ListChildren(context.Background(), "LEGION-1")
	if err != nil {
		t.Fatalf("list children: %v", err)
	}
	if len(children) != 2 || children[0].Key != "LEGION-2" || !children[0].HandedOver || children[1].Key != "OTHR-5" ||
		children[1].Status != "in_progress" || children[1].Parent == nil || *children[1].Parent != "LEGION-1" || children[1].LastSeq != 7 {
		t.Fatalf("children = %#v, want LEGION-2 handed over and OTHR-5 in_progress under LEGION-1 at 7, in Dispatch's order", children)
	}
}

// ParkedLabelled asks Dispatch's listing for the project's issues that carry the legion label in
// backlog or icebox, filtered by Dispatch, and reads each row with its primary document: the
// fields a person's approval decides by, read with no issue's detail.
func TestParkedLabelledReadsTheListingOfParkedLabelledIssues(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/api/v1/issues" {
			t.Fatalf("request = %s %s, want GET /api/v1/issues", r.Method, r.URL.Path)
		}
		query := r.URL.Query()
		if got := query.Get("project"); got != "LEGION" {
			t.Fatalf("project query = %q, want LEGION", got)
		}
		if got := query["label"]; !reflect.DeepEqual(got, []string{LegionLabel}) {
			t.Fatalf("label query = %q, want [%s]", got, LegionLabel)
		}
		if got := query["status"]; !reflect.DeepEqual(got, []string{"backlog", "icebox"}) {
			t.Fatalf("status query = %q, want [backlog icebox]", got)
		}
		assertBearer(t, r)
		writeJSON(t, w, []map[string]any{
			{"key": "LEGION-4", "title": "Parked root", "status": "icebox", "rank": "a", "labels": []string{"Legion"}, "primary_artifact_id": "artifact-4", "last_seq": 12},
			{"key": "LEGION-5", "title": "Parked child", "status": "backlog", "rank": "b", "parent": "LEGION-4", "labels": []string{"legion"}, "primary_artifact_id": ""},
		})
	}))
	defer server.Close()

	issues, err := New(server.URL, BearerTransport(dispatchToken, nil)).ParkedLabelled(context.Background(), "LEGION")
	if err != nil {
		t.Fatalf("read the parked labelled issues: %v", err)
	}
	if len(issues) != 2 {
		t.Fatalf("parked labelled issues = %#v, want the two Dispatch listed", issues)
	}
	root, child := issues[0].Issue(), issues[1].Issue()
	if root.Key != "LEGION-4" || root.Status != "icebox" || root.Parent != nil || !root.HandedOver || root.PrimaryArtifactID != "artifact-4" || root.LastSeq != 12 {
		t.Fatalf("first issue = %#v, want LEGION-4 in icebox with no parent, handed over, its spec artifact-4, at sequence 12", root)
	}
	if child.Key != "LEGION-5" || child.Status != "backlog" || child.Parent == nil || *child.Parent != "LEGION-4" || !child.HandedOver || child.PrimaryArtifactID != "" {
		t.Fatalf("second issue = %#v, want LEGION-5 in backlog under LEGION-4, handed over, with no spec", child)
	}
}

// release_children reads a child from the project's listing when Dispatch's detail read of it
// fails, as the summary made an Issue (api's cachedIssueReader), and the copy of Dispatch's issues
// takes that Issue as a reading of all five values: the Issue keeps the labels the listing showed,
// with every other field the listing carries.
func TestASummaryAsAnIssueKeepsItsLabels(t *testing.T) {
	parent := "LEGION-1"
	summary := IssueSummary{Key: "LEGION-2", Title: "child", Status: "todo", Parent: &parent, Rank: "b", Labels: []string{"frontend", "Legion"},
		HandedOver: true, PrimaryArtifactID: "artifact-2", LastSeq: 7, ResolvedRepo: "acme/widgets", BlockedBy: []string{"LEGION-3"}, ClaimedBy: "session:architect"}
	want := Issue{Key: "LEGION-2", Title: "child", Status: "todo", Parent: &parent, Rank: "b", Labels: []string{"frontend", "Legion"},
		HandedOver: true, PrimaryArtifactID: "artifact-2", LastSeq: 7, ResolvedRepo: "acme/widgets", BlockedBy: []string{"LEGION-3"}, Claim: &Claim{Kind: "session", ID: "architect"}}
	if got := summary.Issue(); !reflect.DeepEqual(got, want) {
		t.Fatalf("the summary as an Issue = %#v, want %#v", got, want)
	}
}

func TestIssueRowReturnsWorkflowFields(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/api/v2/issues/LEGION-8" || r.URL.RawQuery != "exclude=artifacts" {
			t.Fatalf("request = %s %s?%s, want GET /api/v2/issues/LEGION-8?exclude=artifacts", r.Method, r.URL.Path, r.URL.RawQuery)
		}
		assertBearer(t, r)
		writeJSON(t, w, map[string]any{
			"key":                      "LEGION-8",
			"project":                  "LEGION",
			"title":                    "Ship Dispatch client",
			"status":                   "in_progress",
			"rank":                     "opaque-rank",
			"labels":                   []string{"repo:x", "LEGION"},
			"parent":                   "LEGION-1",
			"primary_artifact_id":      "artifact-8",
			"verification_artifact_id": "artifact-9",
			"plan_artifact_id":         "artifact-10",
			"last_seq":                 47,
		})
	}))
	defer server.Close()

	issue, err := New(server.URL, BearerTransport(dispatchToken, nil)).IssueRow(context.Background(), "LEGION-8")
	if err != nil {
		t.Fatalf("read issue: %v", err)
	}
	if issue.Key != "LEGION-8" || issue.Project != "LEGION" || issue.Title != "Ship Dispatch client" || issue.Status != "in_progress" || issue.PrimaryArtifactID != "artifact-8" || issue.LastSeq != 47 ||
		issue.VerificationArtifactID != "artifact-9" ||
		issue.Rank != "opaque-rank" || !issue.HandedOver || len(issue.Labels) != 2 || issue.Labels[0] != "repo:x" || issue.Labels[1] != "LEGION" {
		t.Fatalf("issue = %#v, want workflow fields from Dispatch", issue)
	}
	if issue.Parent == nil || *issue.Parent != "LEGION-1" {
		t.Fatalf("issue parent = %v, want LEGION-1", issue.Parent)
	}
}

// madeRead is one request a stand-in Dispatch was sent: its method, its path and its raw query.
type madeRead struct {
	method, path, query string
}

// issueRowAnswer is one answer a stand-in Dispatch gives a read of one issue: a status and a body
// of a content type, or no answer at all, the read held until its request's context ends.
type issueRowAnswer struct {
	status      int
	contentType string
	body        string
	held        bool
}

// issueRowFixture is testdata/issue-row/<name>, as Dispatch served it, answered with status.
func issueRowFixture(t *testing.T, status int, name string) issueRowAnswer {
	t.Helper()
	body, err := os.ReadFile(filepath.Join("testdata", "issue-row", name))
	if err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	return issueRowAnswer{status: status, contentType: "application/json", body: string(body)}
}

// loggedLine is one record a logger was handed: its level, its message and each attribute as text.
type loggedLine struct {
	level   slog.Level
	message string
	attrs   map[string]string
}

// keptRecords is a slog.Handler that keeps each record it is handed. The client logs through the
// logger it is given and derives none, so a derived handler, which could drop an attribute from
// what the test reads, is refused.
type keptRecords struct {
	mu    sync.Mutex
	lines []loggedLine
}

func (k *keptRecords) Enabled(context.Context, slog.Level) bool { return true }

func (k *keptRecords) Handle(_ context.Context, record slog.Record) error {
	line := loggedLine{level: record.Level, message: record.Message, attrs: map[string]string{}}
	record.Attrs(func(attr slog.Attr) bool {
		line.attrs[attr.Key] = attr.Value.String()
		return true
	})
	k.mu.Lock()
	defer k.mu.Unlock()
	k.lines = append(k.lines, line)
	return nil
}

func (k *keptRecords) WithAttrs([]slog.Attr) slog.Handler { panic("the client derived a logger") }
func (k *keptRecords) WithGroup(string) slog.Handler      { panic("the client derived a logger") }

func (k *keptRecords) kept() []loggedLine {
	k.mu.Lock()
	defer k.mu.Unlock()
	return slices.Clone(k.lines)
}

// TestIssueRowReadsTheRowAndFallsBackOnADispatchWithoutIt: IssueRow reads one issue's row alone,
// GET /api/v2/issues/{key}?exclude=artifacts. Where Dispatch refuses that read as one it does not
// serve (a 4xx but a 404 ISSUE_NOT_FOUND, a 408 and a 429), the client reads the issue's /api/v2
// detail, then its /api/v1 detail, and the last read's answer decides; before each of those reads
// it logs one Warn line that names the issue, the refusal and the read it makes next. A missing
// issue is Missing on every Dispatch, and no refusal of the row read is. An outage, a rate limit
// and a read that outlives its context are returned at once. The bodies of the captured answers are
// testdata/issue-row's (its README says how each was read); the rest are written here, since the
// rule reads a refusal's status and code alone.
func TestIssueRowReadsTheRowAndFallsBackOnADispatchWithoutIt(t *testing.T) {
	const fallback = "Dispatch does not serve the issue row read; reading the issue's whole detail"
	row := madeRead{http.MethodGet, "/api/v2/issues/ACME-1", "exclude=artifacts"}
	detailV2 := madeRead{http.MethodGet, "/api/v2/issues/ACME-1", ""}
	detailV1 := madeRead{http.MethodGet, "/api/v1/issues/ACME-1", ""}
	warned := func(refused, read string) loggedLine {
		return loggedLine{level: slog.LevelWarn, message: fallback, attrs: map[string]string{"issue": "ACME-1", "refused": refused, "read": read}}
	}
	// refused is whether err is Dispatch's answer of status with code.
	refused := func(status int, code string) func(error) bool {
		return func(err error) bool {
			var refusal *Error
			return errors.As(err, &refusal) && refusal.Status == status && refusal.Code == code
		}
	}
	parent := "ACME-2"
	level := 2
	// acme1 is ACME-1 as row.json, detail-v2.json and detail-v1.json each serve it.
	acme1 := Issue{
		Key: "ACME-1", Project: "ACME", Title: "The issue the row read reads", Status: "triage", Parent: &parent, Rank: "U",
		Labels: []string{"backend"}, PrimaryArtifactID: "f0160abb-0a50-477b-9061-c1854b55f653",
		VerificationArtifactID: "b137fdfe-0d4b-49d8-aaf3-7a16bce8ae89", LastSeq: 7,
		Resolved: &ResolvedPriority{Priority: &level, From: "ACME-2"}, ResolvedRepo: "acme/widgets",
		BlockedBy: []string{"ACME-3"}, Claim: &Claim{Kind: "user", ID: "alice"}, Links: []IssueLink{},
	}
	rowBody := issueRowFixture(t, http.StatusOK, "row.json")
	detailV2Body := issueRowFixture(t, http.StatusOK, "detail-v2.json")
	detailV1Body := issueRowFixture(t, http.StatusOK, "detail-v1.json")
	queryKeyUnknown := issueRowFixture(t, http.StatusBadRequest, "query-key-unknown.json")
	issueNotFound := issueRowFixture(t, http.StatusNotFound, "issue-not-found.json")
	noRouteV1 := issueRowFixture(t, http.StatusNotFound, "no-route-v1.json")
	noRouteV2 := issueRowFixture(t, http.StatusNotFound, "no-route-v2.json")
	notFoundV1 := issueRowFixture(t, http.StatusNotFound, "not-found-v1.json")
	for _, tc := range []struct {
		name     string
		answers  []issueRowAnswer
		requests []madeRead
		want     Issue
		// fails holds the error of a row that reads no issue; nil where the read answers want.
		fails   func(error) bool
		missing bool
		warns   []loggedLine
		// deadline bounds the caller's context; 0 is a context with none.
		deadline time.Duration
	}{
		{name: "a. a Dispatch with the row read", answers: []issueRowAnswer{rowBody}, requests: []madeRead{row}, want: acme1},
		{name: "b. a Dispatch without it", answers: []issueRowAnswer{queryKeyUnknown, detailV2Body}, requests: []madeRead{row, detailV2},
			want: acme1, warns: []loggedLine{warned("400 QUERY_KEY_UNKNOWN", "GET /api/v2/issues/ACME-1")}},
		{name: "c. an issue that does not exist", answers: []issueRowAnswer{issueNotFound}, requests: []madeRead{row},
			fails: refused(http.StatusNotFound, IssueNotFound), missing: true},
		{name: "d. an issue that does not exist, on a Dispatch without the row read", answers: []issueRowAnswer{queryKeyUnknown, issueNotFound},
			requests: []madeRead{row, detailV2}, fails: refused(http.StatusNotFound, IssueNotFound), missing: true,
			warns: []loggedLine{warned("400 QUERY_KEY_UNKNOWN", "GET /api/v2/issues/ACME-1")}},
		{name: "e. a Dispatch with no /api/v2", answers: []issueRowAnswer{noRouteV1, noRouteV1, detailV1Body},
			requests: []madeRead{row, detailV2, detailV1}, want: acme1,
			warns: []loggedLine{warned("404 NOT_FOUND", "GET /api/v2/issues/ACME-1"), warned("404 NOT_FOUND", "GET /api/v1/issues/ACME-1")}},
		{name: "f. an issue that does not exist, on a Dispatch with no /api/v2", answers: []issueRowAnswer{noRouteV1, noRouteV1, notFoundV1},
			requests: []madeRead{row, detailV2, detailV1}, fails: refused(http.StatusNotFound, "NOT_FOUND"), missing: true,
			warns: []loggedLine{warned("404 NOT_FOUND", "GET /api/v2/issues/ACME-1"), warned("404 NOT_FOUND", "GET /api/v1/issues/ACME-1")}},
		{name: "g. a /api/v2 router's 404", answers: []issueRowAnswer{noRouteV2, detailV2Body}, requests: []madeRead{row, detailV2},
			want: acme1, warns: []loggedLine{warned("404 NO_ROUTE", "GET /api/v2/issues/ACME-1")}},
		{name: "h. a codeless 404 from a proxy",
			answers:  []issueRowAnswer{{status: http.StatusNotFound, contentType: "text/plain; charset=utf-8", body: "404 page not found\n"}, detailV2Body},
			requests: []madeRead{row, detailV2}, want: acme1, warns: []loggedLine{warned("404", "GET /api/v2/issues/ACME-1")}},
		{name: "i. a credential the row read refuses",
			answers: []issueRowAnswer{{status: http.StatusForbidden, contentType: "application/json",
				body: `{"code":"OAUTH_SCOPE_REQUIRED","error":"this read needs a scope the credential does not hold"}`}, detailV2Body},
			requests: []madeRead{row, detailV2}, want: acme1, warns: []loggedLine{warned("403 OAUTH_SCOPE_REQUIRED", "GET /api/v2/issues/ACME-1")}},
		{name: "j. an outage", answers: []issueRowAnswer{{status: http.StatusServiceUnavailable, contentType: "application/json", body: `{"error":"maintenance"}`}},
			requests: []madeRead{row}, fails: refused(http.StatusServiceUnavailable, "")},
		{name: "k. a rate limit",
			answers:  []issueRowAnswer{{status: http.StatusTooManyRequests, contentType: "application/json", body: `{"code":"RATE_LIMITED","error":"too many requests"}`}},
			requests: []madeRead{row}, fails: refused(http.StatusTooManyRequests, "RATE_LIMITED")},
		{name: "l. a read that outlives its context", answers: []issueRowAnswer{{held: true}}, requests: []madeRead{row},
			fails: func(err error) bool { return errors.Is(err, context.DeadlineExceeded) }, deadline: 50 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var made []madeRead
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				made = append(made, madeRead{r.Method, r.URL.Path, r.URL.RawQuery})
				n := len(made)
				mu.Unlock()
				if n > len(tc.answers) {
					t.Errorf("request %d, %s %s?%s, is past the row's %d answers", n, r.Method, r.URL.Path, r.URL.RawQuery, len(tc.answers))
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				answer := tc.answers[n-1]
				if answer.held {
					<-r.Context().Done()
					return
				}
				w.Header().Set("Content-Type", answer.contentType)
				w.WriteHeader(answer.status)
				_, _ = io.WriteString(w, answer.body)
			}))
			defer server.Close()
			records := &keptRecords{}
			client := New(server.URL, BearerTransport(dispatchToken, nil), Logs(slog.New(records)))

			ctx := context.Background()
			if tc.deadline > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, tc.deadline)
				defer cancel()
			}
			got, err := client.IssueRow(ctx, "ACME-1")
			switch {
			case tc.fails == nil && err != nil:
				t.Errorf("IssueRow = %v, want ACME-1 read", err)
			case tc.fails != nil && (err == nil || !tc.fails(err)):
				t.Errorf("IssueRow = %#v, want the row's error", err)
			}
			if Missing(err) != tc.missing {
				t.Errorf("Missing(%v) = %t, want %t", err, Missing(err), tc.missing)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("IssueRow read %#v, want %#v", got, tc.want)
			}
			mu.Lock()
			requests := slices.Clone(made)
			mu.Unlock()
			if !slices.Equal(requests, tc.requests) {
				t.Errorf("requests = %q, want %q", requests, tc.requests)
			}
			if lines := records.kept(); !reflect.DeepEqual(lines, tc.warns) && (len(lines) != 0 || len(tc.warns) != 0) {
				t.Errorf("logged %#v, want %#v", lines, tc.warns)
			}
		})
	}
}

// Every request names the daemon and the build it runs in its User-Agent, a read and a write
// alike, so Dispatch's access log tells the daemon's calls apart: the release or the commit the
// caller names (Release), and `(devel)` where it names neither, which is what a build linked with
// neither a release nor a revision hands it, and what a client made with no Release option sends.
// Its paths stay on /api/v1.
func TestTheClientNamesItself(t *testing.T) {
	for _, tc := range []struct {
		name    string
		options []Option
		want    string
	}{
		{name: "a release", options: []Option{Release("v4.2.0")}, want: "legion-daemon/v4.2.0"},
		{name: "a commit", options: []Option{Release("0123456789abcdef0123456789abcdef01234567")}, want: "legion-daemon/0123456789abcdef0123456789abcdef01234567"},
		{name: "an empty release", options: []Option{Release("")}, want: "legion-daemon/(devel)"},
		{name: "no release option", want: "legion-daemon/(devel)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var sent []string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				sent = append(sent, r.Method+" "+r.URL.Path+" "+r.UserAgent())
				if r.Method == http.MethodPost {
					writeJSON(t, w, map[string]string{"id": "message-5"})
					return
				}
				writeJSON(t, w, []map[string]any{})
			}))
			defer server.Close()

			client := New(server.URL, BearerTransport(dispatchToken, nil), tc.options...)
			if _, err := client.ListIssues(context.Background(), "LEGION", nil); err != nil {
				t.Fatalf("list issues: %v", err)
			}
			if err := client.PostMessage(context.Background(), "LEGION-5", "Pull request checks are blocked."); err != nil {
				t.Fatalf("post message: %v", err)
			}
			want := []string{"GET /api/v1/issues " + tc.want, "POST /api/v1/issues/LEGION-5/messages " + tc.want}
			if !slices.Equal(sent, want) {
				t.Fatalf("requests = %q, want %q", sent, want)
			}
		})
	}
}

// An issue's resolved repository is Dispatch's to compute (its own, else its nearest ancestor's,
// else the project's default); the list and the issue's row carry it, and null reads as none.
func TestListAndDetailCarryTheResolvedRepository(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/v1/issues":
			writeJSON(t, w, []map[string]any{
				{"key": "LEGION-1", "status": "todo", "rank": "a", "repo": nil, "resolved_repo": "acme/widgets"},
				{"key": "LEGION-2", "status": "todo", "rank": "b", "repo": nil, "resolved_repo": nil},
			})
		case r.URL.Path == "/api/v2/issues/LEGION-3" && r.URL.RawQuery == "exclude=artifacts":
			writeJSON(t, w, map[string]any{"key": "LEGION-3", "status": "todo", "rank": "c", "repo": "acme/gadgets", "resolved_repo": "acme/gadgets"})
		default:
			t.Fatalf("request = %s %s?%s", r.Method, r.URL.Path, r.URL.RawQuery)
		}
	}))
	defer server.Close()
	client := New(server.URL, BearerTransport(dispatchToken, nil))

	issues, err := client.ListIssues(context.Background(), "LEGION", nil)
	if err != nil {
		t.Fatalf("list issues: %v", err)
	}
	if len(issues) != 2 || issues[0].ResolvedRepo != "acme/widgets" || issues[1].ResolvedRepo != "" {
		t.Fatalf("listed issues = %#v, want LEGION-1 resolved to acme/widgets and LEGION-2 to none", issues)
	}
	issue, err := client.IssueRow(context.Background(), "LEGION-3")
	if err != nil {
		t.Fatalf("read issue: %v", err)
	}
	if issue.ResolvedRepo != "acme/gadgets" {
		t.Fatalf("issue = %#v, want it resolved to acme/gadgets", issue)
	}
}

// Whether Dispatch's GitHub App is installed on a repository is its app-installation route's
// answer; a Dispatch older than the route answers 404, which the caller tells apart (Missing).
func TestWebhookAppInstalledReadsDispatchsAnswer(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assertBearer(t, r)
		switch r.URL.Path {
		case "/api/v1/github/app-installation/acme/widgets":
			writeJSON(t, w, map[string]bool{"installed": true})
		case "/api/v1/github/app-installation/acme/gadgets":
			writeJSON(t, w, map[string]bool{"installed": false})
		default:
			writeJSONStatus(t, w, http.StatusNotFound, map[string]string{"code": "NOT_FOUND", "error": "not found"})
		}
	}))
	defer server.Close()
	client := New(server.URL, BearerTransport(dispatchToken, nil))

	for repo, want := range map[string]bool{"acme/widgets": true, "acme/gadgets": false} {
		installed, err := client.WebhookAppInstalled(context.Background(), repo)
		if err != nil || installed != want {
			t.Fatalf("WebhookAppInstalled(%s) = %v, %v; want %v", repo, installed, err, want)
		}
	}
	if _, err := client.WebhookAppInstalled(context.Background(), "acme/older"); !Missing(err) {
		t.Fatalf("WebhookAppInstalled on a Dispatch without the route = %v, want a 404 Missing reports", err)
	}
}

// A hand-over is one PATCH carrying the status and an additive legion label under the daemon's
// actor, so concurrent labels survive and the one event it makes carries both.
func TestHandOverWritesTheStatusAndTheLabelsInOnePatch(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPatch || r.URL.Path != "/api/v1/issues/LEGION-4" {
			t.Fatalf("request = %s %s, want PATCH /api/v1/issues/LEGION-4", r.Method, r.URL.Path)
		}
		assertBearer(t, r)
		var body struct {
			Status           string   `json:"status"`
			LabelsAdd        []string `json:"labels_add"`
			ExpectedSequence int64    `json:"expected_sequence"`
			Actor            struct {
				Kind string `json:"kind"`
				ID   string `json:"id"`
			} `json:"actor"`
		}
		decodeJSON(t, r, &body)
		if body.Status != "todo" || len(body.LabelsAdd) != 1 || body.LabelsAdd[0] != LegionLabel || body.ExpectedSequence != 7 ||
			body.Actor.Kind != "session" || body.Actor.ID != "legion-daemon:LEGION" {
			t.Fatalf("hand-over request = %#v, want todo with additive legion at sequence 7 from legion-daemon:LEGION", body)
		}
		writeJSON(t, w, map[string]string{"status": "todo"})
	}))
	defer server.Close()

	if err := New(server.URL, BearerTransport(dispatchToken, nil)).HandOver(context.Background(), Issue{Key: "LEGION-4", Status: "in_progress", Labels: []string{"repo:x"}, LastSeq: 7}, "todo"); err != nil {
		t.Fatalf("hand over: %v", err)
	}
}

// A hand-over of an issue a person already labelled writes only the status, but on the same
// precondition: expected_sequence, so a person's park between the daemon's read and its write is
// refused (ISSUE_CHANGED) rather than overwritten. It adds no label, since the issue carries one.
func TestHandOverOfALabelledIssueWritesTheStatusAtItsSequence(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]json.RawMessage
		decodeJSON(t, r, &body)
		_, labelsAdd := body["labels_add"]
		if string(body["status"]) != `"todo"` || string(body["expected_sequence"]) != "9" || labelsAdd {
			t.Fatalf("hand-over request of a labelled issue = %v, want status todo at expected_sequence 9 and no labels_add", body)
		}
		writeJSON(t, w, map[string]string{"status": "todo"})
	}))
	defer server.Close()

	if err := New(server.URL, BearerTransport(dispatchToken, nil)).HandOver(context.Background(), Issue{Key: "LEGION-4", Status: "testing", Labels: []string{"Legion"}, HandedOver: true, LastSeq: 9}, "todo"); err != nil {
		t.Fatalf("hand over: %v", err)
	}
}

// SetStatusAt writes as the daemon's own session, at the sequence of the caller's reading
// (expected_sequence), and answers the issue as Dispatch's PATCH leaves it: the issue's fields at
// the top level, beside Dispatch's write advice, at the sequence of the event the write made.
func TestSetStatusAtSendsDaemonActorAndAnswersTheWrittenIssue(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPatch || r.URL.Path != "/api/v1/issues/LEGION-4" {
			t.Fatalf("request = %s %s, want PATCH /api/v1/issues/LEGION-4", r.Method, r.URL.Path)
		}
		assertBearer(t, r)
		var body struct {
			Status           string `json:"status"`
			ExpectedSequence int64  `json:"expected_sequence"`
			Actor            struct {
				Kind string `json:"kind"`
				ID   string `json:"id"`
			} `json:"actor"`
		}
		decodeJSON(t, r, &body)
		if body.Status != "testing" || body.ExpectedSequence != 11 || body.Actor.Kind != "session" || body.Actor.ID != "legion-daemon:LEGION" {
			t.Fatalf("status request = %#v, want testing at expected_sequence 11 from legion-daemon:LEGION", body)
		}
		writeJSON(t, w, map[string]any{
			"key": "LEGION-4", "title": "Widget", "status": "testing", "parent": "LEGION-1", "rank": "B", "labels": []string{"Legion"},
			"last_seq": 12, "resolved_repo": "acme/widgets", "blocked_by": []string{"LEGION-2"}, "claim": nil,
			"advice": map[string]any{"suggestions": []any{}},
		})
	}))
	defer server.Close()

	written, err := New(server.URL, BearerTransport(dispatchToken, nil)).SetStatusAt(context.Background(), Issue{Key: "LEGION-4", Status: "todo", LastSeq: 11}, "testing")
	if err != nil {
		t.Fatalf("set status: %v", err)
	}
	if written.Key != "LEGION-4" || written.Status != "testing" || written.LastSeq != 12 || written.Parent == nil || *written.Parent != "LEGION-1" ||
		!written.HandedOver || written.ResolvedRepo != "acme/widgets" || len(written.BlockedBy) != 1 || written.Claim != nil || written.ClaimUnread {
		t.Fatalf("written issue = %#v, want LEGION-4 as the PATCH answered it, at sequence 12", written)
	}
}

// SetAcceptanceStatus is SetStatusAt with refuse_open_foreign_children set, fenced on the sequence
// of the caller's read (expected_sequence), and SetStatusAt sends no such field. Dispatch's 409
// FOREIGN_CHILD_OPEN comes back as an *Error naming each open child of another project, which
// ForeignChildrenOpen reads; another refusal's issues list, of a shape of its own, is not read as
// children and leaves its code and message standing.
func TestSetAcceptanceStatusAsksForTheOpenChildCheckAndReadsItsRefusal(t *testing.T) {
	var refuse, foreignShape bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Dispatch's keyed layer names the request's key back on every answer to a keyed write.
		w.Header().Set(IdempotencyKeyHeader, r.Header.Get(IdempotencyKeyHeader))
		var body map[string]json.RawMessage
		decodeJSON(t, r, &body)
		field, sent := body["refuse_open_foreign_children"]
		sequence := body["expected_sequence"]
		switch {
		case string(body["status"]) == `"testing"`:
			if sent || string(sequence) != "11" {
				t.Fatalf("SetStatusAt sent refuse_open_foreign_children %s and expected_sequence %s, want no such field at expected_sequence 11", field, sequence)
			}
		case string(field) != "true" || string(body["status"]) != `"retro"` || string(sequence) != "12":
			t.Fatalf("acceptance write = %v, want status retro with refuse_open_foreign_children true at expected_sequence 12", body)
		}
		switch {
		case refuse:
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`{"code":"FOREIGN_CHILD_OPEN","error":"LEGION-4 has an open child of another project","issues":[{"key":"OTHR-5","project":"OTHR","status":"triage"}]}`))
		case foreignShape:
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`{"code":"ISSUE_DUPLICATE","error":"a near duplicate","issues":"LEGION-9"}`))
		default:
			writeJSON(t, w, map[string]any{"key": "LEGION-4", "status": "retro", "last_seq": 13})
		}
	}))
	defer server.Close()
	client := New(server.URL, BearerTransport(dispatchToken, nil))

	if _, err := client.SetStatusAt(context.Background(), Issue{Key: "LEGION-4", LastSeq: 11}, "testing"); err != nil {
		t.Fatalf("set status: %v", err)
	}
	read := AcceptanceWrite{Key: "accept-1", Issue: "LEGION-4", Status: "retro", Sequence: 12}
	written, err := client.SetAcceptanceStatus(context.Background(), read)
	if err != nil || written.Status != "retro" || written.LastSeq != 13 {
		t.Fatalf("acceptance write = %#v, %v; want retro at sequence 13", written, err)
	}
	refuse = true
	_, err = client.SetAcceptanceStatus(context.Background(), read)
	children, open := ForeignChildrenOpen(err)
	if !open || len(children) != 1 || children[0] != (ForeignChild{Key: "OTHR-5", Project: "OTHR", Status: "triage"}) {
		t.Fatalf("the refused acceptance write = %v, children %#v, want FOREIGN_CHILD_OPEN naming OTHR-5 (OTHR, triage)", err, children)
	}
	refuse, foreignShape = false, true
	_, err = client.SetAcceptanceStatus(context.Background(), read)
	var refusal *Error
	if _, open := ForeignChildrenOpen(err); open || !errors.As(err, &refusal) || refusal.Code != "ISSUE_DUPLICATE" || refusal.Message != "a near duplicate" || len(refusal.Issues) != 0 {
		t.Fatalf("another refusal carrying an issues list = %#v, want ISSUE_DUPLICATE with its message and no children", err)
	}
}

// With Dispatch's parent status rule on (R24), a flagged done is refused 409
// PARENT_STATUS_CONFLICT before the open-child check, naming every issue that holds the rule:
// each child that is not done, in any project, an iceboxed child of another project among them,
// and the parent where it holds the rule too, each with its relation. The client reads its child
// entries as the children that hold the close (ForeignChildrenOpen), each with the project of its
// key, and leaves the parent out. A refusal that names no child, only a parent, holds no child and
// is no open-child refusal: its code and message stand.
func TestAnAcceptanceWriteRefusedByTheParentStatusRuleNamesTheChildrenThatHoldIt(t *testing.T) {
	var body string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(IdempotencyKeyHeader, r.Header.Get(IdempotencyKeyHeader))
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte(body))
	}))
	defer server.Close()
	client := New(server.URL, BearerTransport(dispatchToken, nil))
	read := AcceptanceWrite{Key: "close-1", Issue: "LEGION-4", Status: "done", Sequence: 12}

	body = `{"code":"PARENT_STATUS_CONFLICT","error":"this change would leave a parent's status out of line with its children's.","issues":[` +
		`{"key":"OTHR-5","title":"Tidal gauge","status":"icebox","relation":"child"},` +
		`{"key":"LEGION-6","title":"Ledger","status":"in_progress","relation":"child"},` +
		`{"key":"OTHR-1","title":"Billing","status":"backlog","relation":"parent"}]}`
	_, err := client.SetAcceptanceStatus(context.Background(), read)
	children, open := ForeignChildrenOpen(err)
	if want := []ForeignChild{{Key: "OTHR-5", Project: "OTHR", Status: "icebox"}, {Key: "LEGION-6", Project: "LEGION", Status: "in_progress"}}; !open || !slices.Equal(children, want) {
		t.Fatalf("the acceptance write the parent status rule refused = %v, children %#v (open %v), want %#v", err, children, open, want)
	}

	body = `{"code":"PARENT_STATUS_CONFLICT","error":"this change would leave a parent's status out of line with its children's.","issues":[` +
		`{"key":"OTHR-1","title":"Billing","status":"backlog","relation":"parent"}]}`
	read.Status = "retro"
	_, err = client.SetAcceptanceStatus(context.Background(), read)
	var refusal *Error
	if _, open := ForeignChildrenOpen(err); open || !errors.As(err, &refusal) || refusal.Code != ParentStatusConflict || len(refusal.Issues) != 0 {
		t.Fatalf("a parent status refusal naming its parent alone = %#v, want PARENT_STATUS_CONFLICT with no children", err)
	}
}

// A claim release is a DELETE on the issue's claim, under the daemon's own session. It sends a
// body carrying that actor and nothing else: Dispatch's route decodes the request, so a release
// with no JSON body would be refused before it reached the claim. A claim this caller may not
// release comes back as Dispatch's 409.
func TestReleaseClaimDeletesTheClaimUnderTheDaemonSession(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodDelete || r.URL.EscapedPath() != "/api/v1/issues/LEGION-4/claim" {
			t.Fatalf("request = %s %s, want DELETE /api/v1/issues/LEGION-4/claim", r.Method, r.URL.EscapedPath())
		}
		assertBearer(t, r)
		if got := r.Header.Get("Content-Type"); got != "application/json" {
			t.Fatalf("Content-Type = %q, want application/json so Dispatch's route decodes the body", got)
		}
		var body map[string]json.RawMessage
		decodeJSON(t, r, &body)
		if _, status := body["status"]; status {
			t.Fatalf("release request = %v, want the actor alone", body)
		}
		var sender struct {
			Kind string `json:"kind"`
			ID   string `json:"id"`
		}
		if err := json.Unmarshal(body["actor"], &sender); err != nil {
			t.Fatalf("decode release actor from %v: %v", body, err)
		}
		if sender.Kind != "session" || sender.ID != "legion-daemon:LEGION" {
			t.Fatalf("release actor = %#v, want the session legion-daemon:LEGION", sender)
		}
		writeJSON(t, w, map[string]any{"key": "LEGION-4", "claim": nil})
	}))
	defer server.Close()

	if err := New(server.URL, BearerTransport(dispatchToken, nil)).ReleaseClaim(context.Background(), "LEGION-4"); err != nil {
		t.Fatalf("release claim: %v", err)
	}

	claimed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSONStatus(t, w, http.StatusConflict, map[string]string{"code": "ISSUE_CLAIMED", "error": "issue is claimed by another session"})
	}))
	defer claimed.Close()

	err := New(claimed.URL, BearerTransport(dispatchToken, nil)).ReleaseClaim(context.Background(), "LEGION-4")
	var dispatchErr *Error
	if !errors.As(err, &dispatchErr) {
		t.Fatalf("release claim error = %T %v, want *dispatch.Error", err, err)
	}
	if dispatchErr.Status != http.StatusConflict || dispatchErr.Code != "ISSUE_CLAIMED" {
		t.Fatalf("Dispatch error = %#v, want 409 ISSUE_CLAIMED", dispatchErr)
	}
}

// The gated-steps publish is a PUT on the project, under the daemon's own session, and it always
// names a list: Dispatch refuses a body with no `steps` rather than reading it as the empty list,
// so a deployment that gates nothing has to send `[]` for its publish to land.
func TestGatedStepsPublishSendsTheListUnderTheDaemonSession(t *testing.T) {
	for _, tc := range []struct {
		name  string
		steps []string
		want  []string
	}{
		{name: "two steps", steps: []string{"criteria", "spec"}, want: []string{"criteria", "spec"}},
		{name: "a deployment that gates nothing", steps: nil, want: []string{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPut || r.URL.Path != "/api/v1/projects/LEGION/gated-steps" {
					t.Fatalf("request = %s %s, want PUT /api/v1/projects/LEGION/gated-steps", r.Method, r.URL.Path)
				}
				assertBearer(t, r)
				var body map[string]json.RawMessage
				decodeJSON(t, r, &body)
				raw, named := body["steps"]
				if !named {
					t.Fatalf("publish = %s, want a steps list Dispatch will not refuse", mustJSON(t, body))
				}
				var steps []string
				if err := json.Unmarshal(raw, &steps); err != nil {
					t.Fatalf("decode steps: %v", err)
				}
				if steps == nil || !reflect.DeepEqual(steps, tc.want) {
					t.Fatalf("steps = %#v, want %#v", steps, tc.want)
				}
				var actor struct {
					Kind string `json:"kind"`
					ID   string `json:"id"`
				}
				if err := json.Unmarshal(body["actor"], &actor); err != nil {
					t.Fatalf("decode actor: %v", err)
				}
				if actor.Kind != "session" || actor.ID != "legion-daemon:LEGION" {
					t.Fatalf("publish actor = %#v, want the legion daemon session", actor)
				}
				writeJSON(t, w, map[string]any{"project": "LEGION", "steps": tc.want})
			}))
			defer server.Close()

			if err := New(server.URL, BearerTransport(dispatchToken, nil)).PutGatedSteps(context.Background(), "LEGION", tc.steps); err != nil {
				t.Fatalf("publish the gated steps: %v", err)
			}
		})
	}
}

func TestPostMessageSendsBodyWithoutAnUnsupportedIdempotencyKey(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/v1/issues/LEGION-5/messages" {
			t.Fatalf("request = %s %s, want POST /api/v1/issues/LEGION-5/messages", r.Method, r.URL.Path)
		}
		assertBearer(t, r)
		var body map[string]json.RawMessage
		decodeJSON(t, r, &body)
		var message string
		if err := json.Unmarshal(body["body"], &message); err != nil {
			t.Fatalf("decode message body: %v", err)
		}
		if message != "Pull request checks are blocked." {
			t.Fatalf("message body = %q, want Dispatch notice", message)
		}
		if _, ok := body["idempotency_key"]; ok {
			t.Fatalf("message request = %s, want no unsupported idempotency key", mustJSON(t, body))
		}
		var actor struct {
			Kind string `json:"kind"`
			ID   string `json:"id"`
		}
		if err := json.Unmarshal(body["actor"], &actor); err != nil {
			t.Fatalf("decode actor: %v", err)
		}
		if actor.Kind != "session" || actor.ID != "legion-daemon:LEGION" {
			t.Fatalf("message actor = %#v, want legion daemon session", actor)
		}
		writeJSON(t, w, map[string]string{"id": "message-5"})
	}))
	defer server.Close()

	if err := New(server.URL, BearerTransport(dispatchToken, nil)).PostMessage(context.Background(), "LEGION-5", "Pull request checks are blocked."); err != nil {
		t.Fatalf("post message: %v", err)
	}
}

// The issue's artifact list is read for each one's slug, which is what a message's link names.
func TestArtifactsReadsTheSlugOfEveryArtifactOfTheIssue(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/api/v1/issues/LEGION-5/artifacts" {
			t.Fatalf("request = %s %s, want GET /api/v1/issues/LEGION-5/artifacts", r.Method, r.URL.Path)
		}
		assertBearer(t, r)
		writeJSON(t, w, []map[string]any{
			{"id": "artifact-1", "slug": "plan-md", "name": "plan.md", "kind": "doc"},
			{"id": "artifact-2", "slug": "rescue-pod-9d3f0c7a", "name": "rescue-pod-9d3f0c7a", "kind": "doc"},
		})
	}))
	defer server.Close()

	artifacts, err := New(server.URL, BearerTransport(dispatchToken, nil)).Artifacts(context.Background(), "LEGION-5")
	if err != nil {
		t.Fatalf("artifact slugs: %v", err)
	}
	slugs := make([]string, len(artifacts))
	for i, artifact := range artifacts {
		slugs[i] = artifact.Slug
	}
	if want := []string{"plan-md", "rescue-pod-9d3f0c7a"}; !reflect.DeepEqual(slugs, want) {
		t.Fatalf("artifact slugs = %v, want %v", slugs, want)
	}
}

func TestArtifactsReadsWhatEachArtifactIsOnTheIssueAndItsLatestVersion(t *testing.T) {
	versions := func(numbers ...int) []map[string]any {
		listed := make([]map[string]any, 0, len(numbers))
		for _, number := range numbers {
			listed = append(listed, map[string]any{"number": number, "named": false, "summary": nil, "authors": []any{}, "created_at": "2026-11-13T10:00:00Z"})
		}
		return listed
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/api/v1/issues/LEGION-5/artifacts" {
			t.Fatalf("request = %s %s, want GET /api/v1/issues/LEGION-5/artifacts", r.Method, r.URL.Path)
		}
		assertBearer(t, r)
		writeJSON(t, w, []map[string]any{
			{"id": "artifact-1", "issue_key": "LEGION-5", "slug": "spec", "name": "spec", "kind": "doc", "primary": true, "versions": versions(1, 2, 3),
				"approval": map[string]any{"state": "approved", "latest_version": 3, "version": 3}},
			{"id": "artifact-2", "issue_key": "LEGION-5", "slug": "verification-md", "name": "verification.md", "kind": "doc", "primary": false, "role": "verification", "versions": versions(1, 2)},
			{"id": "artifact-3", "issue_key": "LEGION-5", "slug": "plan-md", "name": "plan.md", "kind": "doc", "primary": false, "role": "plan", "versions": versions()},
			{"id": "artifact-4", "issue_key": "LEGION-5", "slug": "screenshot-png", "name": "screenshot.png", "kind": "image", "primary": false, "versions": versions(1)},
		})
	}))
	defer server.Close()

	artifacts, err := New(server.URL, BearerTransport(dispatchToken, nil)).Artifacts(context.Background(), "LEGION-5")
	if err != nil {
		t.Fatalf("artifacts: %v", err)
	}
	want := []Artifact{
		{ID: "artifact-1", Slug: "spec", Kind: "doc", Primary: true, LatestVersion: 3},
		{ID: "artifact-2", Slug: "verification-md", Kind: "doc", Role: ArtifactRoleVerification, LatestVersion: 2},
		{ID: "artifact-3", Slug: "plan-md", Kind: "doc", Role: "plan"},
		{ID: "artifact-4", Slug: "screenshot-png", Kind: "image", LatestVersion: 1},
	}
	if !reflect.DeepEqual(artifacts, want) {
		t.Fatalf("artifacts = %#v, want %#v", artifacts, want)
	}
	if !artifacts[0].Document() || artifacts[3].Document() {
		t.Fatalf("Document = %t, %t; want the spec a document and the image none", artifacts[0].Document(), artifacts[3].Document())
	}
}

// A document's reviews are read as Dispatch lists them, newest first: each one's version, state,
// actor, time and the reason it gave (none for an approval given with nothing beside it, whether
// Dispatch sends a null or leaves the field out). The kind and the approval request Dispatch sends
// beside them are read by nothing, so they are not decoded. A document Dispatch does not know is
// its 404 (Missing).
func TestReviewsReadsEveryReviewOfADocumentNewestFirst(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assertBearer(t, r)
		if r.Method != http.MethodGet {
			t.Fatalf("request = %s %s, want GET", r.Method, r.URL.Path)
		}
		if r.URL.Path != "/api/v1/artifacts/artifact-6/reviews" {
			writeJSONStatus(t, w, http.StatusNotFound, map[string]string{"code": "ARTIFACT_NOT_FOUND", "error": "artifact not found"})
			return
		}
		writeJSON(t, w, []map[string]any{
			{"id": "review-3", "artifact_id": "artifact-6", "version": 4, "state": "approved", "kind": "person",
				"actor": map[string]any{"kind": "user", "id": "alice"}, "reason": nil, "ask_id": "ask-approval",
				"created_at": "2026-11-13T18:00:00.123456Z", "content_sha256": "abc", "content_sha256_source": "markdown"},
			{"id": "review-2", "artifact_id": "artifact-6", "version": 3, "state": "changes_requested", "kind": "person",
				"actor": map[string]any{"kind": "user", "id": "alice"}, "reason": "name the rollback path", "ask_id": nil,
				"created_at": "2026-11-12T09:30:00Z"},
			{"id": "review-1", "artifact_id": "artifact-6", "version": 2, "state": "approved", "kind": "person",
				"actor": map[string]any{"kind": "session", "id": "ses_architect", "origin": map[string]any{"title": "architect"}}, "ask_id": nil,
				"created_at": "2026-11-11T08:00:00+02:00"},
		})
	}))
	defer server.Close()
	client := New(server.URL, BearerTransport(dispatchToken, nil))

	reviews, err := client.Reviews(context.Background(), "artifact-6")
	if err != nil {
		t.Fatalf("reviews: %v", err)
	}
	want := []Review{
		{Version: 4, State: "approved", Actor: Actor{Kind: "user", ID: "alice"}, At: time.Date(2026, 11, 13, 18, 0, 0, 123456000, time.UTC)},
		{Version: 3, State: "changes_requested", Actor: Actor{Kind: "user", ID: "alice"}, At: time.Date(2026, 11, 12, 9, 30, 0, 0, time.UTC),
			Reason: "name the rollback path"},
		{Version: 2, State: "approved", Actor: Actor{Kind: "session", ID: "ses_architect"}, At: time.Date(2026, 11, 11, 6, 0, 0, 0, time.UTC)},
	}
	if !reflect.DeepEqual(reviews, want) {
		t.Fatalf("reviews = %#v, want %#v", reviews, want)
	}
	if _, err := client.Reviews(context.Background(), "artifact-404"); !Missing(err) {
		t.Fatalf("reviews of an unknown document = %v, want Dispatch's 404", err)
	}
}

// One version of a document is read for the markdown Dispatch stored for it, "" included. A version
// the document does not have is Dispatch's 404 (Missing), and an answer carrying no markdown is an
// error, never an empty document. Dispatch answers every stored file's version as an attachment:
// an image's version, and a file saved as JSON whose bytes spell a document version holding "",
// are each ErrStoredFile.
func TestDocumentVersionReadsTheMarkdownOfOneVersion(t *testing.T) {
	const markdown = ":::requirement{#r1}\nThe requirement.\n:::\n"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assertBearer(t, r)
		if r.Method != http.MethodGet {
			t.Fatalf("request = %s %s, want GET", r.Method, r.URL.Path)
		}
		switch r.URL.Path {
		case "/api/v1/artifacts/artifact-6/versions/3":
			writeJSON(t, w, map[string]any{
				"markdown": markdown, "number": 3, "named": true, "summary": "Name the requirement", "authors": []any{},
				"created_at": "2026-11-13T18:00:00Z", "size": len(markdown), "sha256": "abc",
			})
		case "/api/v1/artifacts/artifact-7/versions/1":
			w.Header().Set("Content-Type", "image/png")
			w.Header().Set("Content-Disposition", `attachment; filename="diagram.png"; filename*=UTF-8''diagram.png`)
			_, _ = w.Write([]byte("\x89PNG\r\n\x1a\n"))
		case "/api/v1/artifacts/artifact-8/versions/1":
			writeJSON(t, w, map[string]any{"number": 1})
		case "/api/v1/artifacts/artifact-9/versions/1":
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Content-Disposition", `attachment; filename="plan-v1.md"; filename*=UTF-8''plan-v1.md`)
			_, _ = w.Write([]byte(`{"markdown":"","number":1,"version":{"number":1},"blocks":[]}`))
		case "/api/v1/artifacts/artifact-9/versions/2":
			writeJSON(t, w, map[string]any{"markdown": "", "number": 2})
		default:
			writeJSONStatus(t, w, http.StatusNotFound, map[string]string{"code": "NOT_FOUND", "error": "not found"})
		}
	}))
	defer server.Close()
	client := New(server.URL, BearerTransport(dispatchToken, nil))

	got, err := client.DocumentVersion(context.Background(), "artifact-6", 3)
	if err != nil || got != markdown {
		t.Fatalf("document version = %q, %v; want version 3's markdown %q", got, err, markdown)
	}
	if _, err := client.DocumentVersion(context.Background(), "artifact-6", 4); !Missing(err) {
		t.Fatalf("a version the document does not have = %v, want Dispatch's 404", err)
	}
	if got, err := client.DocumentVersion(context.Background(), "artifact-7", 1); !errors.Is(err, ErrStoredFile) {
		t.Fatalf("an image's version = %q, %v; want ErrStoredFile, never a document", got, err)
	}
	if got, err := client.DocumentVersion(context.Background(), "artifact-8", 1); err == nil {
		t.Fatalf("an answer with no markdown = %q, want an error", got)
	}
	if got, err := client.DocumentVersion(context.Background(), "artifact-9", 1); !errors.Is(err, ErrStoredFile) {
		t.Fatalf("a file saved as JSON = %q, %v; want ErrStoredFile, never a document", got, err)
	}
	if got, err := client.DocumentVersion(context.Background(), "artifact-9", 2); err != nil || got != "" {
		t.Fatalf("a version that holds \"\" = %q, %v; want \"\"", got, err)
	}
}

// A document upload sends the name, the markdown and the daemon's actor, and no other field,
// since Dispatch's JSON upload decoder refuses an unknown one. The slug comes from the artifact
// Dispatch answers with. An answer that names no slug is an error, and so is Dispatch's refusal.
func TestUploadArtifactSendsTheDocumentUnderTheDaemonSessionAndReadsItsSlug(t *testing.T) {
	const content = "# The full list\n\n```\nabc first commit\n```\n"
	answers := []func(w http.ResponseWriter){
		func(w http.ResponseWriter) {
			writeJSONStatus(t, w, http.StatusCreated, map[string]any{
				"artifact": map[string]any{"id": "artifact-3", "slug": "rescue-pod-9d3f0c7a", "name": "rescue-pod-9d3f0c7a", "kind": "doc"},
				"version":  map[string]any{"number": 1},
			})
		},
		func(w http.ResponseWriter) {
			writeJSONStatus(t, w, http.StatusCreated, map[string]any{"version": map[string]any{"number": 1}})
		},
		func(w http.ResponseWriter) {
			writeJSONStatus(t, w, http.StatusRequestEntityTooLarge, map[string]string{"code": "CAP_EXCEEDED", "error": "a markdown document is at most 1 MiB"})
		},
	}
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/v1/issues/LEGION-5/artifacts" {
			t.Fatalf("request = %s %s, want POST /api/v1/issues/LEGION-5/artifacts", r.Method, r.URL.Path)
		}
		assertBearer(t, r)
		if got := r.Header.Get("Content-Type"); got != "application/json" {
			t.Fatalf("Content-Type = %q, want application/json, the upload Dispatch reads as a markdown document", got)
		}
		var body map[string]json.RawMessage
		decodeJSON(t, r, &body)
		fields := make([]string, 0, len(body))
		for field := range body {
			fields = append(fields, field)
		}
		slices.Sort(fields)
		if want := []string{"actor", "content", "name"}; !slices.Equal(fields, want) {
			t.Fatalf("upload fields = %v, want %v: Dispatch refuses any field it does not read", fields, want)
		}
		var name, got string
		if err := json.Unmarshal(body["name"], &name); err != nil || name != "rescue-pod-9d3f0c7a" {
			t.Fatalf("upload name = %s (%v), want rescue-pod-9d3f0c7a", body["name"], err)
		}
		if err := json.Unmarshal(body["content"], &got); err != nil || got != content {
			t.Fatalf("upload content = %s (%v), want %q", body["content"], err, content)
		}
		var actor struct {
			Kind string `json:"kind"`
			ID   string `json:"id"`
		}
		if err := json.Unmarshal(body["actor"], &actor); err != nil {
			t.Fatalf("decode actor: %v", err)
		}
		if actor.Kind != "session" || actor.ID != "legion-daemon:LEGION" {
			t.Fatalf("upload actor = %#v, want legion daemon session", actor)
		}
		answers[requests](w)
		requests++
	}))
	defer server.Close()

	client := New(server.URL, BearerTransport(dispatchToken, nil))
	slug, err := client.UploadArtifact(context.Background(), "LEGION-5", "rescue-pod-9d3f0c7a", content)
	if err != nil || slug != "rescue-pod-9d3f0c7a" {
		t.Fatalf("upload = %q, %v; want the slug Dispatch filed the document under", slug, err)
	}
	if slug, err := client.UploadArtifact(context.Background(), "LEGION-5", "rescue-pod-9d3f0c7a", content); err == nil {
		t.Fatalf("an answer with no artifact gave slug %q, want an error", slug)
	}
	_, err = client.UploadArtifact(context.Background(), "LEGION-5", "rescue-pod-9d3f0c7a", content)
	if refusal, permanent := PermanentRefusal(err); !permanent || refusal.Code != "CAP_EXCEEDED" {
		t.Fatalf("a refused upload = %v, want Dispatch's permanent CAP_EXCEEDED refusal", err)
	}
}

// The read of a document's token answers the whole-document token and the version, and a document
// the issue does not hold is ErrDocumentNotFound around Dispatch's own refusal. An upload over a
// token names it as the precondition, and one with no token names none. A token the document moved
// past is refused 409 PRECONDITION_FAILED: the answer is a StaleDocument carrying the token that
// stands, which PermanentRefusal still reads as Dispatch's coded refusal.
func TestAnUploadOverATokenNamesItAndAStaleTokenAnswersTheTokenThatStands(t *testing.T) {
	const standing = "sha256:b"
	var preconditions []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assertBearer(t, r)
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/issues/LEGION-5/artifacts/close-wait-md/text":
			writeJSONStatus(t, w, http.StatusOK, map[string]any{"markdown": "# Waits\n", "token": standing, "version": 4})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/issues/LEGION-6/artifacts/close-wait-md/text":
			writeJSONStatus(t, w, http.StatusNotFound, map[string]string{"code": ArtifactNotFound, "error": `document "close-wait-md" not found by slug`})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/issues/LEGION-5/artifacts":
			var body struct {
				Name         string `json:"name"`
				Precondition *struct {
					Document string `json:"document"`
				} `json:"precondition"`
			}
			decodeJSON(t, r, &body)
			named := ""
			if body.Precondition != nil {
				named = body.Precondition.Document
			}
			preconditions = append(preconditions, named)
			if named != "" && named != standing {
				writeJSONStatus(t, w, http.StatusConflict, map[string]any{"code": "PRECONDITION_FAILED", "error": "document precondition failed",
					"current": map[string]any{"document": standing, "blocks": []any{}, "version": 4}, "mismatches": []any{}})
				return
			}
			writeJSONStatus(t, w, http.StatusCreated, map[string]any{"artifact": map[string]any{"slug": "close-wait-md", "name": body.Name}, "version": map[string]any{"number": 5}})
		default:
			t.Fatalf("request = %s %s", r.Method, r.URL.Path)
		}
	}))
	defer server.Close()
	client := New(server.URL, BearerTransport(dispatchToken, nil))
	ctx := context.Background()

	read, err := client.ArtifactToken(ctx, "LEGION-5", "close-wait-md")
	if err != nil || read != (DocumentToken{Token: standing, Version: 4}) {
		t.Fatalf("token read = %+v, %v; want the token and version Dispatch answered", read, err)
	}
	if read, err := client.ArtifactToken(ctx, "LEGION-6", "close-wait-md"); !errors.Is(err, ErrDocumentNotFound) || !Missing(err) {
		t.Fatalf("token read of a document never written = %+v, %v; want ErrDocumentNotFound around Dispatch's 404", read, err)
	}
	if slug, err := client.UploadArtifactOver(ctx, "LEGION-5", "close-wait.md", "# Waits\n", ""); err != nil || slug != "close-wait-md" {
		t.Fatalf("an upload naming no token = %q, %v; want the slug", slug, err)
	}
	if slug, err := client.UploadArtifactOver(ctx, "LEGION-5", "close-wait.md", "# Waits\n", standing); err != nil || slug != "close-wait-md" {
		t.Fatalf("an upload over the standing token = %q, %v; want the slug", slug, err)
	}
	_, err = client.UploadArtifactOver(ctx, "LEGION-5", "close-wait.md", "# Waits\n", "sha256:a")
	var stale *StaleDocument
	if !errors.As(err, &stale) || stale.Current != standing {
		t.Fatalf("an upload over a token the document moved past = %v, want a StaleDocument naming %s", err, standing)
	}
	if refusal, permanent := PermanentRefusal(err); !permanent || refusal.Code != "PRECONDITION_FAILED" {
		t.Fatalf("the stale upload's refusal = %v, want Dispatch's coded 409", err)
	}
	if want := []string{"", standing, "sha256:a"}; !slices.Equal(preconditions, want) {
		t.Fatalf("the uploads named %q, want %q", preconditions, want)
	}
}

// approvedAtLatestBody is the artifact read of a Dispatch that sends no hash-gate field: LEGION-6's
// document approved at its latest version 3 by user:alice, the review at sequence 12.
// TestHashGateApprovalReadsTheVerdict reads it as version mode too.
var approvedAtLatestBody = map[string]any{"id": "artifact-6", "issue_key": "LEGION-6", "approval": map[string]any{
	"state": "approved", "latest_version": 3, "version": 3, "at": "2026-10-23T18:00:00.123456Z", "seq": 12,
	"by": map[string]any{"kind": "user", "id": "alice"}}}

// The artifact read carries the approval Dispatch derives, who gave the review it shows, the latest
// review's time and its event's sequence (none from a Dispatch that predates the sequence).
func TestApprovalReturnsCurrentDocumentApproval(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assertBearer(t, r)
		if r.Method != http.MethodGet {
			t.Fatalf("request = %s %s, want GET", r.Method, r.URL.Path)
		}
		switch r.URL.Path {
		case "/api/v1/artifacts/artifact-6":
			writeJSON(t, w, approvedAtLatestBody)
		case "/api/v1/artifacts/artifact-7":
			writeJSON(t, w, map[string]any{"id": "artifact-7", "issue_key": "LEGION-7", "approval": map[string]any{
				"state": "awaiting", "latest_version": 4, "version": 3, "at": "2026-10-23T17:00:00Z"}})
		case "/api/v1/artifacts/artifact-8":
			writeJSON(t, w, map[string]any{"id": "artifact-8", "issue_key": "LEGION-8", "approval": map[string]any{"state": "draft", "latest_version": 1}})
		default:
			t.Fatalf("request = %s %s", r.Method, r.URL.Path)
		}
	}))
	defer server.Close()
	client := New(server.URL, BearerTransport(dispatchToken, nil))

	approval, err := client.Approval(context.Background(), "artifact-6")
	if err != nil {
		t.Fatalf("read approval: %v", err)
	}
	if approval.IssueKey != "LEGION-6" || approval.State != "approved" || approval.LatestVersion != 3 || approval.Version == nil || *approval.Version != 3 || approval.ApprovedLatest() != 3 ||
		!approval.At.Equal(time.Date(2026, 10, 23, 18, 0, 0, 123456000, time.UTC)) || approval.Seq != 12 ||
		approval.By != (Actor{Kind: "user", ID: "alice"}) || approval.By.Name() != "user:alice" {
		t.Fatalf("approval = %#v, want LEGION-6's document approved at version 3 by user:alice, the review at sequence 12", approval)
	}
	awaiting, err := client.Approval(context.Background(), "artifact-7")
	if err != nil {
		t.Fatalf("read awaiting approval: %v", err)
	}
	if awaiting.State != "awaiting" || awaiting.ApprovedLatest() != 0 || awaiting.By != (Actor{}) ||
		!awaiting.At.Equal(time.Date(2026, 10, 23, 17, 0, 0, 0, time.UTC)) || awaiting.Seq != 0 {
		t.Fatalf("awaiting approval = %#v, want an open request reviewed by nobody, its review's time and no sequence", awaiting)
	}
	draft, err := client.Approval(context.Background(), "artifact-8")
	if err != nil {
		t.Fatalf("read draft approval: %v", err)
	}
	if !draft.At.IsZero() || draft.Seq != 0 {
		t.Fatalf("draft approval = %#v, want no review time or sequence", draft)
	}
}

// While an approval request is open the artifact read names it and whose turn it waits on; once a
// review answered it, the ask Dispatch still names is no open request, and the read names none.
func TestApprovalNamesOnlyAnOpenRequest(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/artifacts/artifact-7":
			writeJSON(t, w, map[string]any{"id": "artifact-7", "issue_key": "LEGION-7", "approval": map[string]any{
				"state": "awaiting", "latest_version": 4, "ask_id": "ask-approval", "waiting_on": "agent"}})
		case "/api/v1/artifacts/artifact-9":
			writeJSON(t, w, map[string]any{"id": "artifact-9", "issue_key": "LEGION-9", "approval": map[string]any{
				"state": "changes_requested", "latest_version": 4, "version": 4, "reason": "why", "ask_id": "ask-answered"}})
		default:
			t.Fatalf("request = %s %s", r.Method, r.URL.Path)
		}
	}))
	defer server.Close()
	client := New(server.URL, BearerTransport(dispatchToken, nil))
	awaiting, err := client.Approval(context.Background(), "artifact-7")
	if err != nil {
		t.Fatalf("read awaiting approval: %v", err)
	}
	if awaiting.AskID != "ask-approval" || awaiting.WaitingOn != "agent" {
		t.Fatalf("awaiting approval = %#v, want the open request ask-approval waiting on the agent", awaiting)
	}
	answered, err := client.Approval(context.Background(), "artifact-9")
	if err != nil {
		t.Fatalf("read answered approval: %v", err)
	}
	if answered.AskID != "" || answered.WaitingOn != "" {
		t.Fatalf("answered approval = %#v, want no open request named", answered)
	}
}

// The list and the issue's row carry the issue's claim, which the daemon keeps as `<kind>:<id>`;
// null reads as nobody. A claim naming no actor is unread, as the decoder takes it on an issue
// event: not nobody, but a claim the daemon cannot name.
func TestReadsCarryTheClaimHolder(t *testing.T) {
	claimed := map[string]any{"actor": map[string]any{"kind": "user", "id": "alice"}, "at": "2026-10-23T18:00:00Z"}
	actorless := map[string]any{"actor": map[string]any{"kind": "user"}}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch row := r.URL.RawQuery == "exclude=artifacts"; {
		case r.URL.Path == "/api/v1/issues":
			writeJSON(t, w, []map[string]any{
				{"key": "LEGION-1", "status": "todo", "rank": "a", "claim": claimed},
				{"key": "LEGION-2", "status": "todo", "rank": "b", "claim": nil},
				{"key": "LEGION-3", "status": "todo", "rank": "c", "claim": actorless},
			})
		case row && r.URL.Path == "/api/v2/issues/LEGION-1":
			writeJSON(t, w, map[string]any{"key": "LEGION-1", "status": "todo", "rank": "a", "claim": claimed})
		case row && r.URL.Path == "/api/v2/issues/LEGION-2":
			writeJSON(t, w, map[string]any{"key": "LEGION-2", "status": "todo", "rank": "b", "claim": nil})
		case row && r.URL.Path == "/api/v2/issues/LEGION-3":
			writeJSON(t, w, map[string]any{"key": "LEGION-3", "status": "todo", "rank": "c", "claim": actorless})
		default:
			t.Fatalf("request = %s %s?%s", r.Method, r.URL.Path, r.URL.RawQuery)
		}
	}))
	defer server.Close()
	client := New(server.URL, BearerTransport(dispatchToken, nil))

	listed, err := client.ListIssues(context.Background(), "LEGION", nil)
	if err != nil {
		t.Fatalf("list issues: %v", err)
	}
	if len(listed) != 3 || listed[0].ClaimedBy != "user:alice" || listed[0].ClaimUnread || listed[1].ClaimedBy != "" || listed[1].ClaimUnread ||
		listed[2].ClaimedBy != "" || !listed[2].ClaimUnread {
		t.Fatalf("listed claims = %#v, want user:alice, then nobody, then an unread claim", listed)
	}
	held, err := client.IssueRow(context.Background(), "LEGION-1")
	if err != nil {
		t.Fatalf("read issue: %v", err)
	}
	if got := held.Claim.Holder(); got != "user:alice" || held.ClaimUnread {
		t.Fatalf("claim = %q (unread %t), want user:alice", got, held.ClaimUnread)
	}
	unclaimed, err := client.IssueRow(context.Background(), "LEGION-2")
	if err != nil {
		t.Fatalf("read issue: %v", err)
	}
	if unclaimed.Claim != nil || unclaimed.ClaimUnread {
		t.Fatalf("claim = %#v (unread %t), want nobody", unclaimed.Claim, unclaimed.ClaimUnread)
	}
	unread, err := client.IssueRow(context.Background(), "LEGION-3")
	if err != nil {
		t.Fatalf("read issue: %v", err)
	}
	if unread.Claim != nil || !unread.ClaimUnread {
		t.Fatalf("claim = %#v (unread %t), want an unread claim", unread.Claim, unread.ClaimUnread)
	}
}

// A changes request counts only on Dispatch's latest version: a newer version supersedes it.
func TestChangesRequestedLatestNamesOnlyTheLatestVersion(t *testing.T) {
	reason := "name the rollback path"
	if version, got := (Approval{State: "changes_requested", LatestVersion: 4, Version: new(4), Reason: &reason}).ChangesRequestedLatest(); version != 4 || got != reason {
		t.Fatalf("changes requested on the latest version = %d %q, want 4 with the reason", version, got)
	}
	if version, _ := (Approval{State: "changes_requested", LatestVersion: 5, Version: new(4)}).ChangesRequestedLatest(); version != 0 {
		t.Fatalf("changes requested on an older version = %d, want 0", version)
	}
	if version, got := (Approval{State: "changes_requested", LatestVersion: 4, Version: new(4)}).ChangesRequestedLatest(); version != 4 || got == "" {
		t.Fatalf("changes requested with no reason = %d %q, want 4 with Dispatch's default reason", version, got)
	}
}

// A handoff record reads back with its issue, phase, version and the actor that wrote it; the body
// Dispatch answers with is not the daemon's to read. A record Dispatch does not have is Missing.
func TestHandoffReadsTheRecordAndItsAuthor(t *testing.T) {
	const id = "6f1d2c3b-4a5e-4f60-8a7b-9c0d1e2f3a4b"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assertBearer(t, r)
		if r.Method != http.MethodGet {
			t.Fatalf("request = %s %s, want GET", r.Method, r.URL.Path)
		}
		if r.URL.Path != "/api/v1/handoffs/"+id {
			writeJSONStatus(t, w, http.StatusNotFound, map[string]string{"code": "HANDOFF_NOT_FOUND", "error": "handoff not found"})
			return
		}
		writeJSON(t, w, map[string]any{
			"id": id, "issue_key": "LEGION-6", "phase": "implement", "version": 2,
			"author":     map[string]any{"kind": "session", "id": "ses_implementer_6", "origin": map[string]any{"title": "implementer"}},
			"created_at": "2026-10-26T08:00:00Z", "body": `{"schemaVersion":1}`,
		})
	}))
	defer server.Close()

	client := New(server.URL, BearerTransport(dispatchToken, nil))
	handoff, err := client.Handoff(context.Background(), id)
	if err != nil {
		t.Fatalf("read handoff: %v", err)
	}
	want := Handoff{ID: id, IssueKey: "LEGION-6", Phase: "implement", Version: 2, Author: HandoffAuthor{Kind: "session", ID: "ses_implementer_6"}}
	if handoff != want {
		t.Fatalf("handoff = %#v, want %#v", handoff, want)
	}
	if _, err := client.Handoff(context.Background(), "00000000-0000-0000-0000-000000000001"); !Missing(err) {
		t.Fatalf("an unknown handoff = %v, want Dispatch's 404", err)
	}
}

// An ask reads back with its state and who closed it, as GET /api/v1/asks/{id} answers it beside
// the ask's thread, which is not the daemon's to read: a resolved ask names its resolver, an
// answered one the person whose answer closed it, and an open one nobody. An answer that names no
// state is an error, and an ask Dispatch does not have is Missing.
func TestAskReadsTheStateAndWhoClosedIt(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assertBearer(t, r)
		if r.Method != http.MethodGet {
			t.Fatalf("request = %s %s, want GET", r.Method, r.URL.Path)
		}
		switch r.URL.Path {
		case "/api/v1/asks/ask-resolved":
			writeJSON(t, w, map[string]any{"ask": map[string]any{"id": "ask-resolved", "kind": "approval", "state": "resolved",
				"resolution": map[string]any{"kind": "resolved", "reason": "The request is withdrawn.",
					"actor": map[string]any{"kind": "session", "id": "ses_architect", "origin": map[string]any{"title": "architect"}}, "at": "2026-11-24T18:00:00Z"}},
				"replies": []any{}, "followers": []any{}, "claimant": nil, "route": nil})
		case "/api/v1/asks/ask-answered":
			writeJSON(t, w, map[string]any{"ask": map[string]any{"id": "ask-answered", "kind": "approval", "state": "answered",
				"answer": map[string]any{"id": "b4", "user": "alice", "selected": []string{"Request changes"}, "text": "Name the rollback path.",
					"at": "2026-11-24T18:00:00Z"}}})
		case "/api/v1/asks/ask-open":
			writeJSON(t, w, map[string]any{"ask": map[string]any{"id": "ask-open", "kind": "approval", "state": "open"}})
		case "/api/v1/asks/ask-stateless":
			writeJSON(t, w, map[string]any{"ask": map[string]any{"id": "ask-stateless"}})
		default:
			writeJSONStatus(t, w, http.StatusNotFound, map[string]string{"code": "NOT_FOUND", "error": "ask not found"})
		}
	}))
	defer server.Close()

	client := New(server.URL, BearerTransport(dispatchToken, nil))
	resolved, err := client.Ask(context.Background(), "ask-resolved")
	if want := (Ask{State: "resolved", ClosedBy: Actor{Kind: "session", ID: "ses_architect"}}); err != nil || resolved != want {
		t.Fatalf("the resolved ask = %#v, %v; want %#v", resolved, err, want)
	}
	answered, err := client.Ask(context.Background(), "ask-answered")
	if want := (Ask{State: "answered", ClosedBy: Actor{Kind: "user", ID: "alice"}}); err != nil || answered != want {
		t.Fatalf("the answered ask = %#v, %v; want %#v", answered, err, want)
	}
	open, err := client.Ask(context.Background(), "ask-open")
	if want := (Ask{State: "open"}); err != nil || open != want {
		t.Fatalf("the open ask = %#v, %v; want %#v", open, err, want)
	}
	if stateless, err := client.Ask(context.Background(), "ask-stateless"); err == nil {
		t.Fatalf("an ask answered with no state = %#v, want an error", stateless)
	}
	if _, err := client.Ask(context.Background(), "ask-unknown"); !Missing(err) {
		t.Fatalf("an unknown ask = %v, want Dispatch's 404", err)
	}
}

// request makes Dispatch's coded refusal an *Error. Handoff reads it, since it returns every
// refusal as request made it, where IssueRow reads on past most 4xx answers
// (TestIssueRowReadsTheRowAndFallsBackOnADispatchWithoutIt).
func TestClientReturnsDispatchErrorForCoded4xx(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSONStatus(t, w, http.StatusConflict, map[string]string{"code": "ISSUE_CLOSED", "error": "issue is closed"})
	}))
	defer server.Close()

	_, err := New(server.URL, BearerTransport(dispatchToken, nil)).Handoff(context.Background(), "handoff-9")
	var dispatchErr *Error
	if !errors.As(err, &dispatchErr) {
		t.Fatalf("read handoff error = %T %v, want *dispatch.Error", err, err)
	}
	if dispatchErr.Status != http.StatusConflict || dispatchErr.Code != "ISSUE_CLOSED" || dispatchErr.Message != "issue is closed" {
		t.Fatalf("Dispatch error = %#v, want 409 ISSUE_CLOSED", dispatchErr)
	}
}

func TestClientReturnsDispatchErrorFor5xx(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSONStatus(t, w, http.StatusServiceUnavailable, map[string]string{"error": "maintenance"})
	}))
	defer server.Close()

	_, err := New(server.URL, BearerTransport(dispatchToken, nil)).SetStatusAt(context.Background(), Issue{Key: "LEGION-10", Status: "todo", LastSeq: 3}, "testing")
	var dispatchErr *Error
	if !errors.As(err, &dispatchErr) {
		t.Fatalf("set status error = %T %v, want *dispatch.Error", err, err)
	}
	if dispatchErr.Status != http.StatusServiceUnavailable || dispatchErr.Code != "" || dispatchErr.Message != "maintenance" {
		t.Fatalf("Dispatch error = %#v, want 503 with no code", dispatchErr)
	}
}

func TestClientBoundsEveryCall(t *testing.T) {
	started := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-r.Context().Done()
	}))
	defer server.Close()

	client := New(server.URL, BearerTransport(dispatchToken, nil))
	client.timeout = 20 * time.Millisecond
	_, err := client.IssueRow(context.Background(), "LEGION-11")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("read issue error = %v, want context deadline exceeded", err)
	}
	select {
	case <-started:
	default:
		t.Fatal("server never received the bounded request")
	}
}

// TestTheBearerReachesNoOtherHostARedirectNames: the bearer goes on every request to Dispatch's own
// host, a redirect there included, and on none to another host a redirect names, as when the
// client set the header itself and Go's client dropped it on such a redirect.
func TestTheBearerReachesNoOtherHostARedirectNames(t *testing.T) {
	var mu sync.Mutex
	presented := map[string]string{}
	answer := func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		presented[r.Host+r.URL.Path] = r.Header.Get("Authorization")
		mu.Unlock()
		writeJSON(t, w, map[string]any{"key": path.Base(r.URL.Path), "title": "Moved", "status": "todo"})
	}
	other := httptest.NewServer(http.HandlerFunc(answer))
	defer other.Close()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch row := r.URL.RawQuery == "exclude=artifacts"; {
		case row && r.URL.Path == "/api/v2/issues/LEGION-12":
			http.Redirect(w, r, "http://other.example/api/v2/issues/LEGION-12?exclude=artifacts", http.StatusTemporaryRedirect)
		case row && r.URL.Path == "/api/v2/issues/LEGION-13":
			http.Redirect(w, r, "/api/v2/issues/LEGION-14?exclude=artifacts", http.StatusTemporaryRedirect)
		default:
			answer(w, r)
		}
	}))
	defer server.Close()
	otherAddress := strings.TrimPrefix(other.URL, "http://")
	base := &http.Transport{DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
		if address == "other.example:80" {
			address = otherAddress
		}
		return (&net.Dialer{}).DialContext(ctx, network, address)
	}}
	defer base.CloseIdleConnections()

	client := New(server.URL, BearerTransport(dispatchToken, base))
	for _, key := range []string{"LEGION-12", "LEGION-13"} {
		if _, err := client.IssueRow(context.Background(), key); err != nil {
			t.Fatalf("read %s through its redirect: %v", key, err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if got := presented[strings.TrimPrefix(server.URL, "http://")+"/api/v2/issues/LEGION-14"]; got != "Bearer "+dispatchToken {
		t.Fatalf("a redirect to Dispatch's own host carried Authorization %q, want the bearer", got)
	}
	if got, reached := presented["other.example/api/v2/issues/LEGION-12"]; !reached || got != "" {
		t.Fatalf("a redirect to another host was reached=%t with Authorization %q, want it reached with none", reached, got)
	}
}

func assertBearer(t *testing.T, r *http.Request) {
	t.Helper()
	if got := r.Header.Get("Authorization"); got != "Bearer "+dispatchToken {
		t.Fatalf("Authorization = %q, want Dispatch bearer", got)
	}
	if got := r.Header.Get("Accept"); got != "application/json" {
		t.Fatalf("Accept = %q, want application/json", got)
	}
}

func decodeJSON(t *testing.T, r *http.Request, into any) {
	t.Helper()
	if err := json.NewDecoder(r.Body).Decode(into); err != nil {
		t.Fatalf("decode request: %v", err)
	}
}

func writeJSON(t *testing.T, w http.ResponseWriter, body any) {
	t.Helper()
	writeJSONStatus(t, w, http.StatusOK, body)
}

func writeJSONStatus(t *testing.T, w http.ResponseWriter, status int, body any) {
	t.Helper()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(body); err != nil {
		t.Fatalf("write response: %v", err)
	}
}

func mustJSON(t *testing.T, body any) string {
	t.Helper()
	encoded, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("encode body: %v", err)
	}
	return string(encoded)
}

func TestMessageBodiesSincePagesNewestFirstUntilTheOutboxWindow(t *testing.T) {
	since := time.Date(2026, 9, 23, 1, 0, 0, 0, time.UTC)
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/api/v1/issues/LEGION-5/events" {
			t.Fatalf("request = %s %s, want GET /api/v1/issues/LEGION-5/events", r.Method, r.URL.Path)
		}
		assertBearer(t, r)
		requests++
		switch requests {
		case 1:
			if got := r.URL.Query(); got.Get("order") != "desc" || got.Get("limit") != "200" || got.Get("before") != "" {
				t.Fatalf("first query = %s, want newest-first page", r.URL.RawQuery)
			}
			events := make([]map[string]any, 200)
			for i := range events {
				events[i] = map[string]any{"seq": 202 - i, "type": "issue.updated", "created_at": "2026-09-23T01:01:00Z", "payload": map[string]string{"status": "testing"}}
			}
			events[0] = map[string]any{"seq": 202, "type": "message.created", "created_at": "2026-09-23T01:02:00Z", "payload": map[string]string{"body": "Existing daemon notice."}}
			writeJSON(t, w, events)
		case 2:
			if got := r.URL.Query(); got.Get("order") != "desc" || got.Get("limit") != "200" || got.Get("before") != "3" {
				t.Fatalf("second query = %s, want next newest-first page", r.URL.RawQuery)
			}
			writeJSON(t, w, []map[string]any{
				{"seq": 2, "type": "message.created", "created_at": "2026-09-23T00:59:59Z", "payload": map[string]string{"body": "Outside the outbox window."}},
			})
		default:
			t.Fatalf("unexpected request %d", requests)
		}
	}))
	defer server.Close()

	bodies, err := New(server.URL, BearerTransport(dispatchToken, nil)).MessageBodiesSince(context.Background(), "LEGION-5", since)
	if err != nil {
		t.Fatalf("list messages: %v", err)
	}
	if requests != 2 || len(bodies) != 1 || bodies[0] != "Existing daemon notice." {
		t.Fatalf("requests=%d bodies=%#v, want one recent message", requests, bodies)
	}
}

// An event carries at most the first part of a long body and says so; the whole of it, the outbox
// marker at its end included, is read from the message itself. A body the event carries whole is
// read from the event alone, so the common message costs no second request.
func TestMessageBodiesSinceReadsACutBodyFromItsMessage(t *testing.T) {
	since := time.Date(2026, 9, 23, 1, 0, 0, 0, time.UTC)
	whole := strings.Repeat("x", 40000) + "\n\n<!-- legion-outbox:7 -->"
	reads := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assertBearer(t, r)
		switch r.URL.Path {
		case "/api/v1/issues/LEGION-5/events":
			writeJSON(t, w, []map[string]any{
				{"seq": 9, "type": "message.created", "created_at": "2026-09-23T01:02:00Z",
					"payload": map[string]any{"id": "f1c0ffee-0000-4000-8000-000000000001", "body": whole[:32000], "body_truncated": true}},
				{"seq": 8, "type": "message.created", "created_at": "2026-09-23T01:01:00Z",
					"payload": map[string]any{"id": "f1c0ffee-0000-4000-8000-000000000002", "body": "A short daemon notice."}},
			})
		case "/api/v1/issues/LEGION-5/messages/f1c0ffee-0000-4000-8000-000000000001":
			reads++
			writeJSON(t, w, map[string]any{"message": map[string]any{"id": "f1c0ffee-0000-4000-8000-000000000001", "body": whole}, "replies": []any{}})
		default:
			t.Fatalf("request = %s %s, want the issue's events or its cut message", r.Method, r.URL.Path)
		}
	}))
	defer server.Close()

	bodies, err := New(server.URL, BearerTransport(dispatchToken, nil)).MessageBodiesSince(context.Background(), "LEGION-5", since)
	if err != nil {
		t.Fatalf("list messages: %v", err)
	}
	if reads != 1 || len(bodies) != 2 || bodies[0] != whole || bodies[1] != "A short daemon notice." {
		t.Fatalf("message reads=%d bodies=%d, want the cut body read whole from its message and the short one from its event alone", reads, len(bodies))
	}
}

// An issue message its author deleted keeps its message.created
// event, and every read of that event gives no part of its body: the payload carries deleted_at
// and deleted_by in place of body. A deleted message is no notice the outbox already posted, so
// the read passes over it and goes on; it must not refuse the whole read, which would leave the
// outbox row retrying for as long as the deleted message stands inside its window.
func TestMessageBodiesSincePassesOverADeletedMessage(t *testing.T) {
	since := time.Date(2026, 9, 23, 1, 0, 0, 0, time.UTC)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assertBearer(t, r)
		if r.URL.Path != "/api/v1/issues/LEGION-5/events" {
			t.Fatalf("request = %s %s, want the issue's events", r.Method, r.URL.Path)
		}
		writeJSON(t, w, []map[string]any{
			{"seq": 9, "type": "message.deleted", "created_at": "2026-09-23T01:03:00Z",
				"payload": map[string]any{"id": "f1c0ffee-0000-4000-8000-000000000001", "deleted_at": "2026-09-23T01:03:00Z", "deleted_by": map[string]string{"kind": "user", "id": "alice"}}},
			{"seq": 8, "type": "message.created", "created_at": "2026-09-23T01:02:00Z",
				"payload": map[string]any{"id": "f1c0ffee-0000-4000-8000-000000000001", "deleted_at": "2026-09-23T01:03:00Z", "deleted_by": map[string]string{"kind": "user", "id": "alice"}}},
			{"seq": 7, "type": "message.created", "created_at": "2026-09-23T01:01:00Z",
				"payload": map[string]any{"id": "f1c0ffee-0000-4000-8000-000000000002", "body": "A short daemon notice."}},
		})
	}))
	defer server.Close()

	bodies, err := New(server.URL, BearerTransport(dispatchToken, nil)).MessageBodiesSince(context.Background(), "LEGION-5", since)
	if err != nil {
		t.Fatalf("list messages beside a deleted one: %v", err)
	}
	if len(bodies) != 1 || bodies[0] != "A short daemon notice." {
		t.Fatalf("bodies = %#v, want the one message that still stands", bodies)
	}
}

// The pass over a deleted message is for that message alone: a message.created event with no body
// and no deleted_at is a payload the daemon cannot read, and the read still refuses it rather than
// pass a notice the outbox may have posted.
func TestMessageBodiesSinceStillRefusesAStandingMessageWithNoBody(t *testing.T) {
	since := time.Date(2026, 9, 23, 1, 0, 0, 0, time.UTC)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assertBearer(t, r)
		writeJSON(t, w, []map[string]any{
			{"seq": 8, "type": "message.created", "created_at": "2026-09-23T01:02:00Z",
				"payload": map[string]any{"id": "f1c0ffee-0000-4000-8000-000000000001"}},
		})
	}))
	defer server.Close()

	_, err := New(server.URL, BearerTransport(dispatchToken, nil)).MessageBodiesSince(context.Background(), "LEGION-5", since)
	if err == nil || !strings.Contains(err.Error(), "payload body is required") {
		t.Fatalf("err = %v, want the refusal of a message.created event with no body", err)
	}
}

// Dispatch keeps a label's case as typed and treats labels differing only in case as one label, so
// the label that hands an issue to Legion matches in any case, and nothing else stands in for it.
func TestCarriesLegionLabelMatchesTheLabelInAnyCaseAndNothingElse(t *testing.T) {
	for _, tc := range []struct {
		labels []string
		want   bool
	}{
		{labels: []string{"legion"}, want: true},
		{labels: []string{"frontend", "Legion"}, want: true},
		{labels: []string{"LEGION"}, want: true},
		{labels: nil},
		{labels: []string{"frontend"}},
		{labels: []string{"legion-smoke", "not legion"}},
	} {
		if got := CarriesLegionLabel(tc.labels); got != tc.want {
			t.Errorf("CarriesLegionLabel(%q) = %v, want %v", tc.labels, got, tc.want)
		}
	}
}

// A daemon newer than its Dispatch sends fields the older server does not know yet (labels_add,
// expected_sequence on a hand-over), which it answers 400 INVALID_JSON naming the unknown field.
// That refusal ends when Dispatch is upgraded, so it is ridden out, not taken as permanent, and the
// two need not be deployed in a set order. Any other unknown field or malformed body stays permanent.
func TestAnUnknownFieldRefusalIsRiddenOutUntilDispatchKnowsTheField(t *testing.T) {
	for _, field := range []string{"labels_add", "expected_sequence"} {
		unknown := &Error{Status: http.StatusBadRequest, Code: "INVALID_JSON", Message: `invalid JSON body: json: unknown field "` + field + `"`}
		if refusal, permanent := PermanentRefusal(unknown); permanent {
			t.Fatalf("PermanentRefusal(unknown %s) = %v, permanent; want it ridden out", field, refusal)
		}
	}
	for _, message := range []string{`invalid JSON body: json: unknown field "bogus"`, "invalid JSON body: unexpected EOF"} {
		refused := &Error{Status: http.StatusBadRequest, Code: "INVALID_JSON", Message: message}
		if _, permanent := PermanentRefusal(refused); !permanent {
			t.Fatalf("PermanentRefusal(%q) = not permanent; want it permanent", message)
		}
	}
}

// The boot catch-up reads an issue's event log after a sequence, oldest first, page after page
// until a short page, each event as Dispatch served it; a page that does not ascend past the last
// sequence read is refused rather than read again.
func TestEventsAfterPagesTheIssuesEventLogInOrder(t *testing.T) {
	var afters []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/issues/LEGION-1/events" || r.URL.Query().Get("limit") != "200" {
			t.Fatalf("request = %s %s", r.Method, r.URL.String())
		}
		after, _ := strconv.ParseInt(r.URL.Query().Get("after"), 10, 64)
		afters = append(afters, r.URL.Query().Get("after"))
		count := 200
		if after >= 200 {
			count = 3
		}
		page := make([]map[string]any, 0, count)
		for seq := after + 1; seq <= after+int64(count); seq++ {
			page = append(page, map[string]any{"seq": seq, "type": "comment.created", "issue_key": "LEGION-1"})
		}
		writeJSON(t, w, page)
	}))
	defer server.Close()

	events, err := New(server.URL, BearerTransport(dispatchToken, nil)).EventsAfter(context.Background(), "LEGION-1", 7)
	if err != nil {
		t.Fatalf("read events: %v", err)
	}
	if !reflect.DeepEqual(afters, []string{"7", "207"}) || len(events) != 203 {
		t.Fatalf("pages after %v gave %d events, want pages after 7 and 207 giving 203", afters, len(events))
	}
	var last struct {
		Seq int64 `json:"seq"`
	}
	if err := json.Unmarshal(events[len(events)-1], &last); err != nil || last.Seq != 210 {
		t.Fatalf("last event = %s (%v), want seq 210", events[len(events)-1], err)
	}

	stuck := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, []map[string]any{{"seq": 7, "type": "comment.created"}})
	}))
	defer stuck.Close()
	if _, err := New(stuck.URL, BearerTransport(dispatchToken, nil)).EventsAfter(context.Background(), "LEGION-1", 7); err == nil || !strings.Contains(err.Error(), "non-ascending") {
		t.Fatalf("a page at the sequence already read = %v, want refused", err)
	}
}

const daemonOfOther = `{"kind":"session","id":"legion-daemon:OTHER"}`

type clientWrite struct {
	method string
	call   func(ctx context.Context, client *HTTPClient) error
	route  string
	body   string
	answer string
}

func clientWrites() []clientWrite {
	const step = "0b9e5c2a-7f43-5d1e-9a6b-3c4d5e6f7a8b"
	const plan = "5d6e7f80-91a2-5b3c-8d4e-5f6a7b8c9d0e"
	retro := StepWrite{Task: "default", Step: 0, Kind: "retro", Role: "implementer", Type: "",
		Agent: "legion-other-other-7-implementer", Generation: 2}
	started := retro
	at := time.Date(2026, 11, 16, 23, 0, 0, 0, time.UTC)
	started.StartedAt = &at
	return []clientWrite{
		{
			method: "SetStatusAt", route: "PATCH /api/v1/issues/OTHER-7",
			call: func(ctx context.Context, client *HTTPClient) error {
				_, err := client.SetStatusAt(ctx, Issue{Key: "OTHER-7", Status: "todo", LastSeq: 12}, "in_progress")
				return err
			},
			body: `{"status":"in_progress","expected_sequence":12,"actor":{"kind":"session","id":"legion-daemon:OTHER"}}`,
		},
		{
			method: "SetAcceptanceStatus", route: "PATCH /api/v1/issues/OTHER-7",
			call: func(ctx context.Context, client *HTTPClient) error {
				_, err := client.SetAcceptanceStatus(ctx, AcceptanceWrite{Key: "accept-7", Issue: "OTHER-7", Status: "retro", Sequence: 12})
				return err
			},
			body: `{"status":"retro","expected_sequence":12,"refuse_open_foreign_children":true,"actor":{"kind":"session","id":"legion-daemon:OTHER"}}`,
		},
		{
			method: "SetStatusMarked", route: "POST /api/v2/issues/OTHER-7/status-writes",
			call: func(ctx context.Context, client *HTTPClient) error {
				_, err := client.SetStatusMarked(ctx, Issue{Key: "OTHER-7", Status: "testing", LastSeq: 12}, "todo", "0193a5c2-7d4e-7f10-9b2c-3d4e5f6a7b8c", 0)
				return err
			},
			body: `{"status":"todo","expected_sequence":12,"write_id":"0193a5c2-7d4e-7f10-9b2c-3d4e5f6a7b8c","actor":{"kind":"session","id":"legion-daemon:OTHER"}}`,
		},
		{
			method: "ReleaseClaim", route: "DELETE /api/v1/issues/OTHER-7/claim",
			call: func(ctx context.Context, client *HTTPClient) error {
				return client.ReleaseClaim(ctx, "OTHER-7")
			},
			body: `{"actor":{"kind":"session","id":"legion-daemon:OTHER"}}`,
		},
		{
			method: "PutGatedSteps", route: "PUT /api/v1/projects/OTHER/gated-steps",
			call: func(ctx context.Context, client *HTTPClient) error {
				return client.PutGatedSteps(ctx, "OTHER", []string{"criteria", "spec"})
			},
			body: `{"steps":["criteria","spec"],"actor":{"kind":"session","id":"legion-daemon:OTHER"}}`,
		},
		{
			method: "PutProjectController", route: "PUT /api/v1/projects/OTHER/controller",
			call: func(ctx context.Context, client *HTTPClient) error {
				_, err := client.PutProjectController(ctx, "OTHER", new("ses-controller"), 7)
				return err
			},
			body:   `{"session":"ses-controller","revision":7,"actor":{"kind":"session","id":"legion-daemon:OTHER"}}`,
			answer: `{"session":"ses-controller","written_at":"2026-11-16T23:00:00Z","revision":7}`,
		},
		{
			method: "PutDesignGates", route: "PUT /api/v1/issues/OTHER-7/design-gates",
			call: func(ctx context.Context, client *HTTPClient) error {
				return client.PutDesignGates(ctx, "OTHER-7", []DesignGateDocument{{Step: "spec", ArtifactID: "6f1d2c3b-4a5e-4f60-8a7b-9c0d1e2f3a4b"}})
			},
			body: `{"gates":[{"step":"spec","artifact_id":"6f1d2c3b-4a5e-4f60-8a7b-9c0d1e2f3a4b","holds":null}],"actor":{"kind":"session","id":"legion-daemon:OTHER"}}`,
		},
		{
			method: "PutRoleHolders", route: "PUT /api/v2/issues/OTHER-7/role-holder-session-set",
			call: func(ctx context.Context, client *HTTPClient) error {
				return client.PutRoleHolders(ctx, "OTHER-7", []RoleHolder{{Role: "implementer", Session: "ses-implementer"}})
			},
			body: `{"holders":[{"role":"implementer","session":"ses-implementer"}],"actor":{"kind":"session","id":"legion-daemon:OTHER"}}`,
		},
		{
			method: "PutStep", route: "PUT /api/v1/issues/OTHER-7/steps/" + step,
			call: func(ctx context.Context, client *HTTPClient) error {
				return client.PutStep(ctx, "OTHER-7", step, started)
			},
			body: `{"task":"default","step":0,"kind":"retro","role":"implementer","type":"","agent":"legion-other-other-7-implementer","generation":2,"started_at":"2026-11-16T23:00:00Z","actor":{"kind":"session","id":"legion-daemon:OTHER"}}`,
		},
		{
			method: "PutStepRating", route: "PUT /api/v1/issues/OTHER-7/steps/" + step + "/rating",
			call: func(ctx context.Context, client *HTTPClient) error {
				return client.PutStepRating(ctx, "OTHER-7", step, retro, PlanRating{Rating: 4, Reason: "The plan put the tests after the review."})
			},
			body: `{"task":"default","step":0,"kind":"retro","role":"implementer","type":"","agent":"legion-other-other-7-implementer","generation":2,"rating":4,"rating_reason":"The plan put the tests after the review.","actor":{"kind":"session","id":"legion-daemon:OTHER"}}`,
		},
		{
			method: "PutStepExperiment", route: "PUT /api/v1/issues/OTHER-7/steps/" + step + "/experiment",
			call: func(ctx context.Context, client *HTTPClient) error {
				return client.PutStepExperiment(ctx, "OTHER-7", step, retro, StepExperiment{Experiment: "memory", Variant: "off"})
			},
			body: `{"task":"default","step":0,"kind":"retro","role":"implementer","type":"","agent":"legion-other-other-7-implementer","generation":2,"experiment":"memory","variant":"off","actor":{"kind":"session","id":"legion-daemon:OTHER"}}`,
		},
		{
			method: "PutPlan", route: "PUT /api/v1/issues/OTHER-7/plans/" + plan,
			call: func(ctx context.Context, client *HTTPClient) error {
				return client.PutPlan(ctx, "OTHER-7", plan, PlanWrite{Generation: 2, Source: "default",
					Tasks: []PlanTask{{ID: "default", Steps: []string{"planner", "implementer", "tester", "reviewer", "acceptance:owner"}}}})
			},
			body: `{"generation":2,"source":"default","tasks":[{"id":"default","steps":["planner","implementer","tester","reviewer","acceptance:owner"]}],"actor":{"kind":"session","id":"legion-daemon:OTHER"}}`,
		},
		{
			method: "HandOver", route: "PATCH /api/v1/issues/OTHER-7",
			call: func(ctx context.Context, client *HTTPClient) error {
				return client.HandOver(ctx, Issue{Key: "OTHER-7", Status: "in_progress", LastSeq: 7}, "todo")
			},
			body: `{"status":"todo","labels_add":["legion"],"expected_sequence":7,"actor":{"kind":"session","id":"legion-daemon:OTHER"}}`,
		},
		{
			method: "PostMessage", route: "POST /api/v1/issues/OTHER-7/messages",
			call: func(ctx context.Context, client *HTTPClient) error {
				return client.PostMessage(ctx, "OTHER-7", "Pull request checks are blocked.")
			},
			body: `{"body":"Pull request checks are blocked.","actor":{"kind":"session","id":"legion-daemon:OTHER"}}`,
		},
		{
			method: "UploadArtifact", route: "POST /api/v1/issues/OTHER-7/artifacts",
			call: func(ctx context.Context, client *HTTPClient) error {
				_, err := client.UploadArtifact(ctx, "OTHER-7", "rescue-pod-9d3f0c7a", "# The full list\n")
				return err
			},
			body:   `{"name":"rescue-pod-9d3f0c7a","content":"# The full list\n","actor":{"kind":"session","id":"legion-daemon:OTHER"}}`,
			answer: `{"artifact":{"id":"artifact-3","slug":"rescue-pod-9d3f0c7a"}}`,
		},
		{
			method: "UploadArtifactOver", route: "POST /api/v1/issues/OTHER-7/artifacts",
			call: func(ctx context.Context, client *HTTPClient) error {
				_, err := client.UploadArtifactOver(ctx, "OTHER-7", "close-wait.md", "# Waits\n", "sha256:standing")
				return err
			},
			body:   `{"name":"close-wait.md","content":"# Waits\n","actor":{"kind":"session","id":"legion-daemon:OTHER"},"precondition":{"document":"sha256:standing"}}`,
			answer: `{"artifact":{"slug":"close-wait-md"}}`,
		},
	}
}

// TestEveryWriteNamesTheSessionItsClientWritesAs: every write of the daemon's client names an
// actor, and Dispatch takes the write of a broker token that proves a session only where that
// actor names the same session (ACTOR_SESSION_MISMATCH). A client made with no option names the
// session of the daemon of the key's project (DaemonSession) and sends each body byte for byte as
// it did before WritesAs. A client made WritesAs a session names that session on every write, on
// an issue of another project too, and changes nothing else in the body.
func TestEveryWriteNamesTheSessionItsClientWritesAs(t *testing.T) {
	for _, write := range clientWrites() {
		t.Run(write.method, func(t *testing.T) {
			if named := strings.Count(write.body, daemonOfOther); named != 1 {
				t.Fatalf("the row's body names the actor %s %d times, want once: %s", daemonOfOther, named, write.body)
			}
			for _, tc := range []struct {
				name   string
				client func(url string) *HTTPClient
				body   string
			}{
				{
					name:   "a client made with no option",
					client: func(url string) *HTTPClient { return New(url, BearerTransport(dispatchToken, nil)) },
					body:   write.body,
				},
				{
					name: "a client made WritesAs legion-daemon:EXAMPLE",
					client: func(url string) *HTTPClient {
						return New(url, BearerTransport(dispatchToken, nil), WritesAs("legion-daemon:EXAMPLE"))
					},
					body: strings.Replace(write.body, daemonOfOther, `{"kind":"session","id":"legion-daemon:EXAMPLE"}`, 1),
				},
			} {
				t.Run(tc.name, func(t *testing.T) {
					var route, body string
					server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						sent, err := io.ReadAll(r.Body)
						if err != nil {
							t.Errorf("read the body of %s %s: %v", r.Method, r.URL.EscapedPath(), err)
						}
						route, body = r.Method+" "+r.URL.EscapedPath(), string(sent)
						answer := write.answer
						if answer == "" {
							answer = "{}"
						}
						// Dispatch's keyed layer names a keyed request's key back.
						if key := r.Header.Get(IdempotencyKeyHeader); key != "" {
							w.Header().Set(IdempotencyKeyHeader, key)
						}
						w.Header().Set("Content-Type", "application/json")
						_, _ = io.WriteString(w, answer)
					}))
					defer server.Close()
					if err := write.call(context.Background(), tc.client(server.URL)); err != nil {
						t.Fatalf("%s: %v", write.method, err)
					}
					if route != write.route {
						t.Errorf("%s sent %s, want %s", write.method, route, write.route)
					}
					if body != tc.body {
						t.Errorf("%s sent the body\n%s\nwant\n%s", write.method, body, tc.body)
					}
				})
			}
		})
	}
}

// TestEveryMethodOfTheClientIsAReadOrAWriteOfTheTable: TestEveryWriteNamesTheSessionItsClientWritesAs
// holds each write of its table to the session its client writes as, so a write the client gains
// and the table does not hold could name another session unseen. Every exported method of
// *HTTPClient is a row of that table or one of the reads below, which send no actor, and each name
// the two lists hold is a method the client has.
func TestEveryMethodOfTheClientIsAReadOrAWriteOfTheTable(t *testing.T) {
	reads := []string{"ListIssues", "ListChildren", "ParkedLabelled", "IssueRow", "IssueChildren", "IssueResults", "IssueResultsAt",
		"WebhookAppInstalled", "Artifacts", "ArtifactToken", "Ask", "Reviews", "DocumentVersion", "EventsAfter", "MessageBodiesSince",
		"Approval", "ApprovedVersionBefore", "ArtifactChanges", "PlanDocument", "Handoff", "Whoami", "DeliveryRank"}
	listed := map[string]string{}
	for _, read := range reads {
		listed[read] = "the list of reads"
	}
	for _, write := range clientWrites() {
		listed[write.method] = "the table of writes"
	}
	methods := reflect.TypeOf(&HTTPClient{})
	exported := map[string]bool{}
	for i := range methods.NumMethod() {
		name := methods.Method(i).Name
		exported[name] = true
		if _, ok := listed[name]; !ok {
			t.Errorf("(*HTTPClient).%s is neither a row of clientWrites nor in this test's list of reads: a write is a row of that table, which holds it to the session its client writes as, and a read sends no actor", name)
		}
	}
	for name, list := range listed {
		if !exported[name] {
			t.Errorf("%s names %s, which is no exported method of *HTTPClient", list, name)
		}
	}
}

func TestEventsAfterNamesTheEventOfAPageItCannotRead(t *testing.T) {
	var probe struct {
		Seq int64 `json:"seq"`
	}
	undecoded := json.Unmarshal([]byte(`{"seq":"210"}`), &probe)
	for _, tc := range []struct {
		name string
		bad  map[string]any
		seq  int64
		text string
	}{
		{name: "a seq that does not decode", bad: map[string]any{"seq": "210", "type": "comment.created"},
			text: "page issue events for LEGION-1: " + undecoded.Error()},
		{name: "a seq at the sequence already read", bad: map[string]any{"seq": 209, "type": "comment.created"}, seq: 209,
			text: "page issue events for LEGION-1: non-ascending sequence 209 after 209"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				after, _ := strconv.ParseInt(r.URL.Query().Get("after"), 10, 64)
				if after == 7 {
					page := make([]map[string]any, 0, 200)
					for seq := after + 1; seq <= after+200; seq++ {
						page = append(page, map[string]any{"seq": seq, "type": "comment.created", "issue_key": "LEGION-1"})
					}
					writeJSON(t, w, page)
					return
				}
				writeJSON(t, w, []map[string]any{{"seq": 208, "type": "comment.created"}, {"seq": 209, "type": "comment.created"}, tc.bad})
			}))
			defer server.Close()

			events, err := New(server.URL, BearerTransport(dispatchToken, nil)).EventsAfter(context.Background(), "LEGION-1", 7)
			var unread *EventLogError
			if !errors.As(err, &unread) || unread.Event != 203 || unread.Seq != tc.seq || err.Error() != tc.text || events != nil {
				t.Fatalf("EventsAfter = %d events, %#v; want an *EventLogError naming event 203, seq %d, with the text %q", len(events), err, tc.seq, tc.text)
			}
		})
	}
}
