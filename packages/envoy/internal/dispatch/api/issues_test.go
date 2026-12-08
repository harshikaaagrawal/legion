package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/api/apicode"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/explaintest"
	"github.com/sjawhar/envoy/internal/logtest"
)

// The issue detail carries the open asks themselves, not a count: agents read them from here
// because the inbox needs the person scope, which an agent's credential does not hold.
func TestIssueDetailCarriesOpenAsks(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	if response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/projects", map[string]string{
		"key": "TEST", "name": "Test project",
	}, "alice"); response.Code != http.StatusCreated {
		t.Fatalf("create project: status=%d body=%s", response.Code, response.Body.String())
	}
	created := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]string{
		"project": "TEST", "title": "Issue",
	}, "alice")
	if created.Code != http.StatusCreated {
		t.Fatalf("create issue: status=%d body=%s", created.Code, created.Body.String())
	}
	issue := decodeBody[model.Issue](t, created)
	ask := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues/"+issue.Key+"/asks", map[string]any{
		"question": "Which API?",
		"urgency":  "high",
	}, "alice")
	if ask.Code != http.StatusCreated {
		t.Fatalf("create ask: status=%d body=%s", ask.Code, ask.Body.String())
	}

	detail := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues/"+issue.Key, nil, "alice")
	if detail.Code != http.StatusOK {
		t.Fatalf("read issue: status=%d body=%s", detail.Code, detail.Body.String())
	}
	body := decodeBody[struct {
		OpenAsks []model.Ask `json:"open_asks"`
	}](t, detail)
	if len(body.OpenAsks) != 1 {
		t.Fatalf("open asks = %#v, want one ask", body.OpenAsks)
	}
	if body.OpenAsks[0].Question != "Which API?" || body.OpenAsks[0].State != "open" {
		t.Fatalf("open ask = %#v", body.OpenAsks[0])
	}
}

func TestIssueDetailPreservesHistoricalNullCreator(t *testing.T) {
	t.Parallel()
	handler, database := newTestHandlerWithStore(t)
	if response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/projects", map[string]string{
		"key": "TEST", "name": "Test project",
	}, "alice"); response.Code != http.StatusCreated {
		t.Fatalf("create project: status=%d body=%s", response.Code, response.Body.String())
	}
	created := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]string{
		"project": "TEST", "title": "Historical issue",
	}, "alice")
	if created.Code != http.StatusCreated {
		t.Fatalf("create issue: status=%d body=%s", created.Code, created.Body.String())
	}
	issue := decodeBody[model.Issue](t, created)
	if _, err := database.Pool.Exec(
		context.Background(),
		`update issues set created_by = 'null'::jsonb where key = $1`,
		issue.Key,
	); err != nil {
		t.Fatalf("clear issue creator: %v", err)
	}

	detail := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues/"+issue.Key, nil, "alice")
	if detail.Code != http.StatusOK {
		t.Fatalf("read issue: status=%d body=%s", detail.Code, detail.Body.String())
	}
	var body map[string]json.RawMessage
	if err := json.NewDecoder(detail.Body).Decode(&body); err != nil {
		t.Fatalf("decode issue detail: %v", err)
	}
	createdBy, present := body["created_by"]
	if !present || string(createdBy) != "null" {
		t.Fatalf("historical issue created_by = %s, want explicit null", createdBy)
	}
}

// The issue header decides whose turn it is from the newest reply in each open
// ask's thread, exactly as the inbox does, so the detail carries the same
// last_reply: null until someone replies, then the newest comment's author.
func TestIssueDetailOpenAsksCarryLastReply(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	issue := createInteractionIssue(t, handler, "TEST", "Whose turn", "A spec")
	opened := sessionRequest(t, handler, http.MethodPost, "/api/v1/issues/"+issue.Key+"/asks", map[string]any{
		"question": "Which layout?", "actor": sessionActor(),
	})
	if opened.Code != http.StatusCreated {
		t.Fatalf("create ask: status=%d body=%s", opened.Code, opened.Body.String())
	}
	askID := decodeBody[struct {
		ID string `json:"id"`
	}](t, opened).ID
	type openAsk struct {
		ID        string `json:"id"`
		LastReply *struct {
			Author    model.Actor `json:"author"`
			CreatedAt string      `json:"created_at"`
		} `json:"last_reply"`
	}
	readOpenAsk := func() (openAsk, bool) {
		detail := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues/"+issue.Key, nil, "alice")
		if detail.Code != http.StatusOK {
			t.Fatalf("read issue: status=%d body=%s", detail.Code, detail.Body.String())
		}
		var body struct {
			OpenAsks []json.RawMessage `json:"open_asks"`
		}
		if err := json.NewDecoder(detail.Body).Decode(&body); err != nil {
			t.Fatalf("decode issue detail: %v", err)
		}
		if len(body.OpenAsks) != 1 {
			t.Fatalf("open asks = %s, want one ask", body.OpenAsks)
		}
		var keys map[string]json.RawMessage
		if err := json.Unmarshal(body.OpenAsks[0], &keys); err != nil {
			t.Fatalf("decode open ask keys: %v", err)
		}
		_, present := keys["last_reply"]
		var ask openAsk
		if err := json.Unmarshal(body.OpenAsks[0], &ask); err != nil {
			t.Fatalf("decode open ask: %v", err)
		}
		return ask, present
	}

	fresh, present := readOpenAsk()
	if !present || fresh.ID != askID || fresh.LastReply != nil {
		t.Fatalf("unreplied open ask = %#v (last_reply key present=%t), want the ask with an explicit null last_reply", fresh, present)
	}

	human := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues/"+issue.Key+"/comments", map[string]any{
		"body": "Which widths matter?", "ask_id": askID,
	}, "alice")
	if human.Code != http.StatusCreated {
		t.Fatalf("human reply: status=%d body=%s", human.Code, human.Body.String())
	}
	clarified, _ := readOpenAsk()
	if clarified.LastReply == nil || clarified.LastReply.Author.Kind != "user" || clarified.LastReply.Author.ID != "alice" || clarified.LastReply.CreatedAt == "" {
		t.Fatalf("open ask after a human reply = %#v, want alice as the newest reply", clarified)
	}

	agent := sessionRequest(t, handler, http.MethodPost, "/api/v1/issues/"+issue.Key+"/comments", map[string]any{
		"body": "390, 1280 and 1536.", "ask_id": askID, "actor": sessionActor(),
	})
	if agent.Code != http.StatusCreated {
		t.Fatalf("agent reply: status=%d body=%s", agent.Code, agent.Body.String())
	}
	answered, _ := readOpenAsk()
	if answered.LastReply == nil || answered.LastReply.Author.Kind != "session" || answered.LastReply.Author.ID != "session-0123456789abcdef" {
		t.Fatalf("open ask after the agent's reply = %#v, want the session as the newest reply", answered)
	}
}

func TestCreateExternalIssueIsIdempotentDuringConcurrentCreation(t *testing.T) {
	t.Parallel()
	handler, database := newTestHandlerWithStore(t)
	if response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/projects", map[string]string{
		"key": "TEST", "name": "Test project",
	}, "alice"); response.Code != http.StatusCreated {
		t.Fatalf("create project: status=%d body=%s", response.Code, response.Body.String())
	}

	start := make(chan struct{})
	responses := make(chan *httptest.ResponseRecorder, 2)
	for range 2 {
		go func() {
			<-start
			responses <- dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]string{
				"external": "owner/repo#777", "project": "TEST",
			}, "alice")
		}()
	}
	close(start)

	statuses := map[int]int{}
	keys := map[string]struct{}{}
	for range 2 {
		response := awaitResponse(t, responses)
		statuses[response.Code]++
		issue := decodeBody[model.Issue](t, response)
		keys[issue.Key] = struct{}{}
	}
	if statuses[http.StatusCreated] != 1 || statuses[http.StatusOK] != 1 {
		t.Fatalf("concurrent create statuses = %#v, want one 201 and one 200", statuses)
	}
	if len(keys) != 1 {
		t.Fatalf("concurrent create keys = %#v, want one issue key", keys)
	}

	var issueRows, linkRows int
	if err := database.Pool.QueryRow(context.Background(), `select count(*) from issues`).Scan(&issueRows); err != nil {
		t.Fatalf("count issues: %v", err)
	}
	if err := database.Pool.QueryRow(context.Background(), `
		select count(*) from issue_external_links where url = $1
	`, externalURL("owner/repo", "777")).Scan(&linkRows); err != nil {
		t.Fatalf("count external links: %v", err)
	}
	if issueRows != 1 || linkRows != 1 {
		t.Fatalf("created rows: issues=%d links=%d, want one each", issueRows, linkRows)
	}
}

func TestListIssuesExcludesOpenAsksOnClosedIssues(t *testing.T) {
	t.Parallel()
	handler, _ := newTestHandlerWithStore(t)
	if response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/projects", map[string]string{
		"key": "TEST", "name": "Test project",
	}, "alice"); response.Code != http.StatusCreated {
		t.Fatalf("create project: status=%d body=%s", response.Code, response.Body.String())
	}
	created := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]string{
		"project": "TEST", "title": "Issue with an ask",
	}, "alice")
	if created.Code != http.StatusCreated {
		t.Fatalf("create issue: status=%d body=%s", created.Code, created.Body.String())
	}
	issue := decodeBody[model.Issue](t, created)
	asked := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues/"+issue.Key+"/asks", map[string]string{
		"question": "Which option?",
	}, "alice")
	if asked.Code != http.StatusCreated {
		t.Fatalf("create ask: status=%d body=%s", asked.Code, asked.Body.String())
	}
	ask := decodeBody[model.Ask](t, asked)

	assertOpenAskCount := func(want int) {
		t.Helper()
		listed := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues?project=TEST", nil, "alice")
		if listed.Code != http.StatusOK {
			t.Fatalf("list issues: status=%d body=%s", listed.Code, listed.Body.String())
		}
		issues := decodeBody[[]model.IssueSummary](t, listed)
		if len(issues) != 1 || issues[0].OpenAsks != want {
			t.Fatalf("listed issues = %#v, want one issue with open_asks=%d", issues, want)
		}
	}

	assertOpenAskCount(1)
	if closed := dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+issue.Key, map[string]string{
		"status": "done",
	}, "alice"); closed.Code != http.StatusOK {
		t.Fatalf("close issue: status=%d body=%s", closed.Code, closed.Body.String())
	}
	// The close withdrew the ask, which no longer counts.
	assertOpenAskCount(0)
	requireWithdrawn(t, handler, issue.Key, ask.ID, model.Actor{Kind: "user", ID: "alice", Proven: true})
	openOnly := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues?project=TEST&open=true", nil, "alice")
	if openOnly.Code != http.StatusOK || len(decodeBody[[]model.IssueSummary](t, openOnly)) != 0 {
		t.Fatalf("open issue list: status=%d body=%s", openOnly.Code, openOnly.Body.String())
	}
	if reopened := dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+issue.Key, map[string]string{
		"status": "todo",
	}, "alice"); reopened.Code != http.StatusOK {
		t.Fatalf("reopen issue: status=%d body=%s", reopened.Code, reopened.Body.String())
	}
	// The reopen restored it.
	assertOpenAskCount(1)
	if restored := readBlockAsk(t, handler, ask.ID); restored.State != "open" || restored.Resolution != nil {
		t.Fatalf("ask after the reopen = %s %#v, want open", restored.State, restored.Resolution)
	}
}

func TestListIssuesFiltersByUpdatedSince(t *testing.T) {
	t.Parallel()
	handler, database := newTestHandlerWithStore(t)
	for _, project := range []string{"TEST", "OTHER"} {
		if response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/projects", map[string]string{
			"key": project, "name": project + " project",
		}, "alice"); response.Code != http.StatusCreated {
			t.Fatalf("create project %s: status=%d body=%s", project, response.Code, response.Body.String())
		}
	}
	createIssue := func(project string) model.Issue {
		t.Helper()
		response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]any{
			"project": project, "title": project + " issue", "force": true,
		}, "alice")
		if response.Code != http.StatusCreated {
			t.Fatalf("create issue in %s: status=%d body=%s", project, response.Code, response.Body.String())
		}
		return decodeBody[model.Issue](t, response)
	}

	before := createIssue("TEST")
	boundary := createIssue("TEST")
	after := createIssue("OTHER")
	updatedAt := map[string]time.Time{
		before.Key:   time.Date(2026, time.September, 10, 11, 59, 59, 0, time.UTC),
		boundary.Key: time.Date(2026, time.September, 10, 12, 0, 0, 0, time.UTC),
		after.Key:    time.Date(2026, time.September, 10, 12, 0, 0, 123457000, time.UTC),
	}
	for key, value := range updatedAt {
		if _, err := database.Pool.Exec(context.Background(), "update issues set updated_at = $2 where key = $1", key, value); err != nil {
			t.Fatalf("set %s updated_at: %v", key, err)
		}
	}

	listed := dispatchRequest(t, handler, http.MethodGet,
		"/api/v1/issues?project=TEST&updated_since="+url.QueryEscape(updatedAt[boundary.Key].Format(time.RFC3339)), nil, "alice")
	if listed.Code != http.StatusOK {
		t.Fatalf("list issues since boundary: status=%d body=%s", listed.Code, listed.Body.String())
	}
	summaries := decodeBody[[]model.IssueSummary](t, listed)
	if len(summaries) != 1 || summaries[0].Key != boundary.Key {
		t.Fatalf("issues at or after boundary = %#v, want only %s", summaries, boundary.Key)
	}

	nanosecondListed := dispatchRequest(t, handler, http.MethodGet,
		"/api/v1/issues?project=OTHER&updated_since="+url.QueryEscape("2026-09-10T12:00:00.123456789Z"), nil, "alice")
	if nanosecondListed.Code != http.StatusOK {
		t.Fatalf("list issues with nanosecond timestamp: status=%d body=%s", nanosecondListed.Code, nanosecondListed.Body.String())
	}
	nanosecondSummaries := decodeBody[[]model.IssueSummary](t, nanosecondListed)
	if len(nanosecondSummaries) != 1 || nanosecondSummaries[0].Key != after.Key {
		t.Fatalf("issues after nanosecond timestamp = %#v, want only %s", nanosecondSummaries, after.Key)
	}

	invalid := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues?updated_since=not-a-timestamp", nil, "alice")
	if invalid.Code != http.StatusBadRequest || !strings.Contains(invalid.Body.String(), `"code":"INVALID_UPDATED_SINCE"`) {
		t.Fatalf("invalid updated_since: status=%d body=%s", invalid.Code, invalid.Body.String())
	}
}

// A listing row carries closed_at, the closing time the issue's own read carries, or null while
// the issue is open. closed_since and closed_before keep the issues closed in [closed_since,
// closed_before): since is inclusive and before exclusive, an open issue was closed at no time so
// either bound leaves it out, and both narrow beside the other filters, paged or not.
func TestListIssuesFiltersByClosedWindow(t *testing.T) {
	t.Parallel()
	handler, database := newTestHandlerWithStore(t)
	for _, project := range []string{"TEST", "OTHER"} {
		if response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/projects", map[string]string{
			"key": project, "name": project + " project",
		}, "alice"); response.Code != http.StatusCreated {
			t.Fatalf("create project %s: status=%d body=%s", project, response.Code, response.Body.String())
		}
	}
	createIssue := func(project, title string) string {
		t.Helper()
		response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]any{
			"project": project, "title": title, "force": true,
		}, "alice")
		if response.Code != http.StatusCreated {
			t.Fatalf("create %q: status=%d body=%s", title, response.Code, response.Body.String())
		}
		return decodeBody[model.Issue](t, response).Key
	}
	beforeWindow := createIssue("TEST", "Closed before the window")
	atStart := createIssue("TEST", "Closed at the window's start")
	atEnd := createIssue("TEST", "Closed at the window's end")
	open := createIssue("TEST", "Open")
	elsewhere := createIssue("OTHER", "Closed inside the window in another project")
	closedAt := map[string]time.Time{
		beforeWindow: time.Date(2026, time.November, 2, 23, 59, 59, 0, time.UTC),
		atStart:      time.Date(2026, time.November, 3, 0, 0, 0, 0, time.UTC),
		atEnd:        time.Date(2026, time.November, 4, 0, 0, 0, 0, time.UTC),
		elsewhere:    time.Date(2026, time.November, 3, 12, 0, 0, 0, time.UTC),
	}
	for key, at := range closedAt {
		if _, err := database.Pool.Exec(context.Background(),
			"update issues set status = 'done', closed_at = $2 where key = $1", key, at); err != nil {
			t.Fatalf("close %s at %s: %v", key, at, err)
		}
	}

	listed := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues?project=TEST", nil, "alice")
	if listed.Code != http.StatusOK {
		t.Fatalf("list TEST: status=%d body=%s", listed.Code, listed.Body.String())
	}
	rows := decodeBody[[]map[string]any](t, listed)
	if len(rows) != 4 {
		t.Fatalf("TEST lists %d issues, want 4: %v", len(rows), rows)
	}
	for _, row := range rows {
		key, _ := row["key"].(string)
		value, present := row["closed_at"]
		if !present {
			t.Errorf("%s lists no closed_at", key)
			continue
		}
		read := decodeBody[map[string]any](t, dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues/"+key, nil, "alice"))
		if value != read["closed_at"] {
			t.Errorf("%s lists closed_at %#v, want its read's %#v", key, value, read["closed_at"])
		}
		want, closed := closedAt[key]
		if !closed {
			if value != nil {
				t.Errorf("open %s lists closed_at %#v, want null", key, value)
			}
			continue
		}
		text, _ := value.(string)
		if got, err := time.Parse(time.RFC3339, text); err != nil || !got.Equal(want) {
			t.Errorf("%s lists closed_at %#v, want %s", key, value, want.Format(time.RFC3339))
		}
	}

	since := "closed_since=" + url.QueryEscape("2026-11-03T00:00:00Z")
	before := "closed_before=" + url.QueryEscape("2026-11-04T00:00:00Z")
	for _, filter := range []struct {
		query string
		want  []string
	}{
		{"project=TEST&status=done&" + since + "&" + before, []string{atStart}},
		{since + "&" + before, []string{atStart, elsewhere}},
		{"project=TEST&" + since, []string{atStart, atEnd}},
		{"project=TEST&" + before, []string{beforeWindow, atStart}},
		{"project=TEST&open=true", []string{open}},
		{"project=TEST&open=true&" + since, []string{}},
	} {
		want := slices.Sorted(slices.Values(filter.want))
		if got := slices.Sorted(slices.Values(listedKeys(t, handler, filter.query))); !slices.Equal(got, want) {
			t.Errorf("?%s lists %v, want %v", filter.query, got, want)
		}
		if page, ok := readPage(t, handler, filter.query+"&limit=1"); ok &&
			(page.Total != len(want) || len(page.Issues) != min(1, len(want)) ||
				(len(page.Issues) == 1 && !slices.Contains(want, page.Issues[0].Key))) {
			t.Errorf("?%s&limit=1 pages %v total %d, want one of %v total %d", filter.query, summaryKeys(page.Issues), page.Total, want, len(want))
		}
	}

	for query, code := range map[string]string{
		"closed_since=yesterday":   "INVALID_CLOSED_SINCE",
		"closed_since=":            "INVALID_CLOSED_SINCE",
		"closed_before=2026-11-04": "INVALID_CLOSED_BEFORE",
		"closed_before=":           "INVALID_CLOSED_BEFORE",
		"closed_since=2026-11-04T00:00:00Z&closed_before=2026-11-03T00:00:00Z": "INVALID_CLOSED_WINDOW",
		"closed_since=2026-11-03T00:00:00Z&closed_before=2026-11-03T00:00:00Z": "INVALID_CLOSED_WINDOW",
	} {
		response := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues?project=TEST&"+query, nil, "alice")
		if response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), `"code":"`+code+`"`) {
			t.Errorf("?%s: status=%d body=%s, want 400 %s", query, response.Code, response.Body.String(), code)
		}
	}
}

// A bound finer than the microsecond Postgres stores keeps its meaning: an issue closed and
// updated at …00.123456 is before …00.123456001, so `closed_since` and `updated_since` at that
// bound leave it out and `closed_before` at it keeps it. pgx encodes a timestamptz by truncating
// it to the microsecond, which would move each comparison onto the stored time itself.
func TestListIssuesKeepsASubMicrosecondBoundsMeaning(t *testing.T) {
	t.Parallel()
	handler, database := newTestHandlerWithStore(t)
	key := createListedIssues(t, handler, "TEST", 1)[0]
	at := time.Date(2026, time.November, 3, 0, 0, 0, 123456000, time.UTC)
	if _, err := database.Pool.Exec(context.Background(),
		"update issues set status = 'done', closed_at = $2, updated_at = $2 where key = $1", key, at); err != nil {
		t.Fatalf("close %s at %s: %v", key, at, err)
	}
	const (
		stored = "2026-11-03T00:00:00.123456Z"
		after  = "2026-11-03T00:00:00.123456001Z"
		later  = "2026-11-03T00:00:00.123456999Z"
		before = "2026-11-03T00:00:00.123455999Z"
	)
	for _, filter := range []struct {
		query string
		want  []string
	}{
		{"closed_since=" + stored, []string{key}},
		{"closed_since=" + after, []string{}},
		{"closed_before=" + stored, []string{}},
		{"closed_before=" + after, []string{key}},
		{"closed_since=" + before + "&closed_before=" + after, []string{key}},
		{"closed_since=" + after + "&closed_before=" + later, []string{}},
		{"updated_since=" + stored, []string{key}},
		{"updated_since=" + after, []string{}},
	} {
		query := "project=TEST&" + strings.ReplaceAll(filter.query, ":", "%3A")
		if got := listedKeys(t, handler, query); !slices.Equal(got, filter.want) {
			t.Errorf("?%s lists %v, want %v", query, got, filter.want)
		}
		if page, ok := readPage(t, handler, query+"&limit=1"); ok &&
			(!slices.Equal(summaryKeys(page.Issues), filter.want) || page.Total != len(filter.want)) {
			t.Errorf("?%s&limit=1 pages %v total %d, want %v", query, summaryKeys(page.Issues), page.Total, filter.want)
		}
	}
}

func TestListIssuesIncludesEventUpdatedIssuesSinceWatermark(t *testing.T) {
	t.Parallel()
	handler, database := newTestHandlerWithStore(t)
	if response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/projects", map[string]string{
		"key": "TEST", "name": "Test project",
	}, "alice"); response.Code != http.StatusCreated {
		t.Fatalf("create project: status=%d body=%s", response.Code, response.Body.String())
	}
	createIssue := func(title string) model.Issue {
		t.Helper()
		response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]string{
			"project": "TEST", "title": title,
		}, "alice")
		if response.Code != http.StatusCreated {
			t.Fatalf("create issue %q: status=%d body=%s", title, response.Code, response.Body.String())
		}
		return decodeBody[model.Issue](t, response)
	}

	updatedByEvent := createIssue("Updated by message")
	atWatermark := createIssue("At watermark")
	// The message's write stamps updated_at with the database's now(), so the watermark is a
	// minute behind that clock, not the test process's.
	watermark := databaseNow(t, database.Pool).UTC().Truncate(time.Microsecond).Add(-time.Minute)
	for key, updatedAt := range map[string]time.Time{
		updatedByEvent.Key: watermark.Add(-time.Minute),
		atWatermark.Key:    watermark,
	} {
		if _, err := database.Pool.Exec(context.Background(), "update issues set updated_at = $2 where key = $1", key, updatedAt); err != nil {
			t.Fatalf("set %s updated_at: %v", key, err)
		}
	}
	if response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues/"+updatedByEvent.Key+"/messages", map[string]string{
		"body": "Advance this issue after the watermark.",
	}, "alice"); response.Code != http.StatusCreated {
		t.Fatalf("create message: status=%d body=%s", response.Code, response.Body.String())
	}

	listed := dispatchRequest(t, handler, http.MethodGet,
		"/api/v1/issues?project=TEST&updated_since="+url.QueryEscape(watermark.Format(time.RFC3339Nano)), nil, "alice")
	if listed.Code != http.StatusOK {
		t.Fatalf("list issues since watermark: status=%d body=%s", listed.Code, listed.Body.String())
	}
	summaries := decodeBody[[]model.IssueSummary](t, listed)
	byKey := make(map[string]model.IssueSummary, len(summaries))
	for _, summary := range summaries {
		byKey[summary.Key] = summary
	}
	if len(byKey) != 2 || byKey[updatedByEvent.Key].Key == "" || byKey[atWatermark.Key].Key == "" {
		t.Fatalf("issues at or after watermark = %#v, want %s and %s", summaries, updatedByEvent.Key, atWatermark.Key)
	}

	eventsResponse := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues/"+updatedByEvent.Key+"/events", nil, "alice")
	if eventsResponse.Code != http.StatusOK {
		t.Fatalf("read issue events: status=%d body=%s", eventsResponse.Code, eventsResponse.Body.String())
	}
	events := decodeBody[[]model.Event](t, eventsResponse)
	var messageEvent *model.Event
	for index := range events {
		if events[index].Type == "message.created" {
			messageEvent = &events[index]
			break
		}
	}
	if messageEvent == nil {
		t.Fatalf("message event not found in %#v", events)
	}
	if got := byKey[updatedByEvent.Key].UpdatedAt; !got.Equal(messageEvent.CreatedAt) {
		t.Fatalf("event-updated issue timestamp = %s, want event timestamp %s", got, messageEvent.CreatedAt)
	}
}

func TestEventDoesNotMoveIssueUpdatedAtBackward(t *testing.T) {
	t.Parallel()
	handler, database := newTestHandlerWithStore(t)
	if response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/projects", map[string]string{
		"key": "TEST", "name": "Test project",
	}, "alice"); response.Code != http.StatusCreated {
		t.Fatalf("create project: status=%d body=%s", response.Code, response.Body.String())
	}
	created := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]string{
		"project": "TEST", "title": "Future issue update",
	}, "alice")
	if created.Code != http.StatusCreated {
		t.Fatalf("create issue: status=%d body=%s", created.Code, created.Body.String())
	}
	issue := decodeBody[model.Issue](t, created)
	// Past the run on the database's clock, whose now() the message's write stamps: that stamp
	// stays earlier than this however late the write comes, so a write that moved updated_at back
	// to it would show.
	future := databaseNow(t, database.Pool).UTC().Truncate(time.Microsecond).Add(pastTheRun)
	if _, err := database.Pool.Exec(context.Background(), "update issues set updated_at = $2 where key = $1", issue.Key, future); err != nil {
		t.Fatalf("set future updated_at: %v", err)
	}
	if response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues/"+issue.Key+"/messages", map[string]string{
		"body": "Do not move this timestamp backward.",
	}, "alice"); response.Code != http.StatusCreated {
		t.Fatalf("create message: status=%d body=%s", response.Code, response.Body.String())
	}

	listed := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues?project=TEST", nil, "alice")
	if listed.Code != http.StatusOK {
		t.Fatalf("list issues: status=%d body=%s", listed.Code, listed.Body.String())
	}
	summaries := decodeBody[[]model.IssueSummary](t, listed)
	if len(summaries) != 1 {
		t.Fatalf("listed issues = %#v, want one summary", summaries)
	}
	if got := summaries[0].UpdatedAt; !got.Equal(future) {
		t.Fatalf("issue timestamp after event = %s, want later timestamp %s", got, future)
	}
}

// A PATCH begins its transaction before it takes its locks, so a write that commits on the issue
// while the PATCH waits - here an event append, which every comment, message and receipt makes -
// stamps updated_at later than the PATCH's own start. The PATCH's commit never moves it back
// below that stamp: the web page's issue cache keeps the newest updated_at it saw and drops an
// older answer, so a regressed value would hide the PATCH, and every read after it, until
// something stamped past it. The PATCH waits on the project's rank lock, which a message takes
// no part of, so the message's whole transaction begins and commits inside the wait.
func TestAPatchThatWaitedNeverMovesUpdatedAtBackward(t *testing.T) {
	t.Parallel()
	handler, database := newTestHandlerWithStore(t)
	if response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/projects", map[string]string{
		"key": "TEST", "name": "Test project",
	}, "alice"); response.Code != http.StatusCreated {
		t.Fatalf("create project: status=%d body=%s", response.Code, response.Body.String())
	}
	keys := make([]string, 0, 2)
	for _, title := range []string{"Neighbour", "Moved while another write lands"} {
		created := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]string{
			"project": "TEST", "title": title,
		}, "alice")
		if created.Code != http.StatusCreated {
			t.Fatalf("create issue: status=%d body=%s", created.Code, created.Body.String())
		}
		keys = append(keys, decodeBody[model.Issue](t, created).Key)
	}
	neighbour, key := keys[0], keys[1]

	ctx := context.Background()
	gate, err := database.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin the rank gate: %v", err)
	}
	defer func() { _ = gate.Rollback(ctx) }()
	if _, err := gate.Exec(ctx, `select pg_advisory_xact_lock(hashtext('issue-rank:' || 'TEST'))`); err != nil {
		t.Fatalf("hold the project's rank lock: %v", err)
	}
	responses := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		responses <- dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+key, map[string]any{
			"title": "Moved and retitled", "rank": map[string]string{"before": neighbour},
		}, "alice")
	}()
	waitForDatabaseLocks(t, gate, 1)

	if response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues/"+key+"/messages", map[string]string{
		"body": "Lands while the PATCH waits.",
	}, "alice"); response.Code != http.StatusCreated {
		t.Fatalf("message during the wait: status=%d body=%s", response.Code, response.Body.String())
	}
	var bumped time.Time
	if err := database.Pool.QueryRow(ctx, `select updated_at from issues where key = $1`, key).Scan(&bumped); err != nil {
		t.Fatalf("read the bumped updated_at: %v", err)
	}
	if err := gate.Commit(ctx); err != nil {
		t.Fatalf("release the rank gate: %v", err)
	}

	patched := awaitResponse(t, responses)
	if patched.Code != http.StatusOK {
		t.Fatalf("patch after the wait: status=%d body=%s", patched.Code, patched.Body.String())
	}
	answered := decodeBody[model.Issue](t, patched)
	var stored time.Time
	if err := database.Pool.QueryRow(ctx, `select updated_at from issues where key = $1`, key).Scan(&stored); err != nil {
		t.Fatalf("read the stored updated_at: %v", err)
	}
	if stored.Before(bumped) {
		t.Fatalf("the PATCH moved updated_at back from %s, the message's stamp during its wait, to %s", bumped, stored)
	}
	if !answered.UpdatedAt.Equal(stored) {
		t.Fatalf("the PATCH answered updated_at %s, the row holds %s", answered.UpdatedAt, stored)
	}
	read := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues/"+key, nil, "alice")
	if read.Code != http.StatusOK {
		t.Fatalf("read after the PATCH: status=%d body=%s", read.Code, read.Body.String())
	}
	if got := decodeBody[model.Issue](t, read); !got.UpdatedAt.Equal(stored) || got.Title != "Moved and retitled" {
		t.Fatalf("a read after the PATCH = %q at %s, want the PATCH's title at %s", got.Title, got.UpdatedAt, stored)
	}
}

func TestListIssuesReportsLastSequenceAfterEvent(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	if response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/projects", map[string]string{
		"key": "TEST", "name": "Test project",
	}, "alice"); response.Code != http.StatusCreated {
		t.Fatalf("create project: status=%d body=%s", response.Code, response.Body.String())
	}
	created := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]string{
		"project": "TEST", "title": "Issue",
	}, "alice")
	if created.Code != http.StatusCreated {
		t.Fatalf("create issue: status=%d body=%s", created.Code, created.Body.String())
	}
	issue := decodeBody[model.Issue](t, created)
	if message := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues/"+issue.Key+"/messages", map[string]string{
		"body": "An event advances the sequence.",
	}, "alice"); message.Code != http.StatusCreated {
		t.Fatalf("create message: status=%d body=%s", message.Code, message.Body.String())
	}

	listed := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues?project=TEST", nil, "alice")
	if listed.Code != http.StatusOK {
		t.Fatalf("list issues: status=%d body=%s", listed.Code, listed.Body.String())
	}
	summaries := decodeBody[[]model.IssueSummary](t, listed)
	if len(summaries) != 1 {
		t.Fatalf("listed issues = %#v, want one summary", summaries)
	}
	if got, want := summaries[0].LastSeq, issue.LastSeq+1; got != want {
		t.Fatalf("list last_seq = %d, want %d after creating a message", got, want)
	}
}

// The issue list query's open-ask count must be covered by the partial
// asks_open(issue_key) where state = 'open' index rather than a sequential
// scan of the asks table: a listing call is on Dispatch's hottest path and
// must not scale with total ask volume across the instance.
func TestListIssuesQueryUsesAsksOpenIndex(t *testing.T) {
	t.Parallel()
	_, database := newTestHandlerWithStore(t)
	ctx := context.Background()

	tx, err := database.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin explain transaction: %v", err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, "set local enable_seqscan = off"); err != nil {
		t.Fatalf("disable sequential scans: %v", err)
	}

	var planJSON []byte
	if err := tx.QueryRow(ctx, "explain (format json) "+listingTextsV1.walk.unpaged, "", []string{}, "", nil, []string{}, false, []int16{}, false, nil, nil, []string{}, false, false, false, false, "", "").Scan(&planJSON); err != nil {
		t.Fatalf("explain list query: %v", err)
	}

	var plans []struct {
		Plan json.RawMessage `json:"Plan"`
	}
	if err := json.Unmarshal(planJSON, &plans); err != nil {
		t.Fatalf("decode explain output: %v", err)
	}
	if len(plans) != 1 {
		t.Fatalf("explain plans = %#v, want one plan", plans)
	}
	if explaintest.SeqScansRelation(t, plans[0].Plan, "asks") {
		t.Fatalf("list query plan sequentially scans asks; want an index scan via asks_open:\n%s", planJSON)
	}
}

// GET /issues/{key}/asks?state=open must also stay on an index of asks even after Postgres
// switches the underlying prepared statement from a per-execution custom plan (built for that
// call's actual bound values) to a cached generic plan, which it automatically considers
// starting on a statement's 6th execution. The open list picks the issue's asks by their node's
// state (asks.NodeStateOf, R3), which no index of asks holds, so it reaches them through the
// issue's own index, asks_issue_key (20261101182426), keyed on the issue the statement binds,
// and filters each by its node: the partial index asks_open (0001) is keyed on the row's state,
// which this read no longer tests. The test's name is from when it read asks_open; what it holds
// is that no plan kind reads asks whole. queryOwnerAsks still writes the state into the query text
// as a literal rather than a bound parameter, so the statement's text, and with it every plan
// pgx caches for it, is one for each state.
//
// plan_cache_mode = force_generic_plan pins every execution (including the first) to a
// generic plan instead of relying on Postgres's cost-based custom/generic switch, which
// this test's otherwise-empty table cannot trigger reliably: with enable_seqscan = off
// also active, the cost comparison that decides whether to switch sees a near-zero custom
// plan (using the index) against an artificially inflated generic-plan estimate (assuming
// the seq scan the buggy query would need), so Postgres keeps the cheap custom plan and
// never organically reaches the generic plan this test exists to catch.
func TestListIssueAsksOpenQueryUsesAsksOpenIndex(t *testing.T) {
	t.Parallel()
	_, database := newTestHandlerWithStore(t)
	ctx := context.Background()

	tx, err := database.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin explain transaction: %v", err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, "set local enable_seqscan = off"); err != nil {
		t.Fatalf("disable sequential scans: %v", err)
	}
	if _, err := tx.Exec(ctx, "set local plan_cache_mode = force_generic_plan"); err != nil {
		t.Fatalf("force generic plan mode: %v", err)
	}
	if _, err := tx.Exec(ctx, "prepare list_open_asks (text) as "+listIssueAsksQueryOpen); err != nil {
		t.Fatalf("prepare open asks query: %v", err)
	}
	for i := range 6 {
		if _, err := tx.Exec(ctx, "execute list_open_asks('nonexistent-issue')"); err != nil {
			t.Fatalf("execute open asks query %d: %v", i, err)
		}
	}

	var planJSON []byte
	if err := tx.QueryRow(ctx, "explain (format json) execute list_open_asks('nonexistent-issue')").Scan(&planJSON); err != nil {
		t.Fatalf("explain execute open asks query: %v", err)
	}
	var plans []struct {
		Plan json.RawMessage `json:"Plan"`
	}
	if err := json.Unmarshal(planJSON, &plans); err != nil {
		t.Fatalf("decode explain output: %v", err)
	}
	if len(plans) != 1 {
		t.Fatalf("explain plans = %#v, want one plan", plans)
	}
	if explaintest.SeqScansRelation(t, plans[0].Plan, "asks") {
		t.Fatalf("open asks generic query plan sequentially scans asks; want an index scan via asks_issue_key:\n%s", planJSON)
	}
}

func TestListIssuesPinnedFilterAndLabels(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	if response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/projects", map[string]string{
		"key": "CORE", "name": "Core",
	}, "alice"); response.Code != http.StatusCreated {
		t.Fatalf("create project: status=%d body=%s", response.Code, response.Body.String())
	}
	firstResponse := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]string{
		"project": "CORE", "title": "First",
	}, "alice")
	if firstResponse.Code != http.StatusCreated {
		t.Fatalf("create first issue: status=%d body=%s", firstResponse.Code, firstResponse.Body.String())
	}
	first := decodeBody[model.Issue](t, firstResponse)
	if response := dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+first.Key, map[string][]string{"labels": {"repo:x"}}, "alice"); response.Code != http.StatusOK {
		t.Fatalf("set issue labels: status=%d body=%s", response.Code, response.Body.String())
	}
	secondResponse := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]string{
		"project": "CORE", "title": "Second",
	}, "alice")
	if secondResponse.Code != http.StatusCreated {
		t.Fatalf("create second issue: status=%d body=%s", secondResponse.Code, secondResponse.Body.String())
	}
	second := decodeBody[model.Issue](t, secondResponse)

	listed := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues?project=CORE", nil, "alice")
	if listed.Code != http.StatusOK {
		t.Fatalf("list project issues: status=%d body=%s", listed.Code, listed.Body.String())
	}
	var listedIssues []model.IssueSummary
	if listedIssues = decodeBody[[]model.IssueSummary](t, listed); len(listedIssues) != 2 {
		t.Fatalf("project issues = %#v, want two", listedIssues)
	}
	foundLabels := false
	for _, issue := range listedIssues {
		if issue.Key == first.Key && len(issue.Labels) == 1 && issue.Labels[0] == "repo:x" {
			foundLabels = true
		}
	}
	if !foundLabels {
		t.Fatalf("project issue labels = %#v, want repo:x on %s", listedIssues, first.Key)
	}

	pinned := dispatchRequest(t, handler, http.MethodPut, "/api/v1/me/issues/"+second.Key+"/state", map[string]bool{"pinned": true}, "alice")
	if pinned.Code != http.StatusOK {
		t.Fatalf("pin second issue: status=%d body=%s", pinned.Code, pinned.Body.String())
	}
	onlyPinned := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues?pinned=true", nil, "alice")
	if onlyPinned.Code != http.StatusOK {
		t.Fatalf("list pinned issues: status=%d body=%s", onlyPinned.Code, onlyPinned.Body.String())
	}
	if issues := decodeBody[[]model.IssueSummary](t, onlyPinned); len(issues) != 1 || issues[0].Key != second.Key {
		t.Fatalf("alice pinned issues = %#v, want %s", issues, second.Key)
	}
	if other := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues?pinned=true", nil, "bob"); other.Code != http.StatusOK || len(decodeBody[[]model.IssueSummary](t, other)) != 0 {
		t.Fatalf("bob pinned issues: status=%d body=%s", other.Code, other.Body.String())
	}
	// `?pinned=true` reads the calling person's pins, so the shared token, which holds no scope,
	// is turned away.
	if bearer := agentRequest(t, handler, http.MethodGet, "/api/v1/issues?pinned=true", nil, "agent-token"); bearer.Code != http.StatusForbidden ||
		!strings.Contains(bearer.Body.String(), `"code":"`+apicode.OAuthScopeRequired.V1Name()+`"`) {
		t.Fatalf("the shared token's pinned issues: status=%d body=%s, want 403 %s", bearer.Code, bearer.Body.String(), apicode.OAuthScopeRequired.V1Name())
	}
}

func TestIssueLabelsCreateNormalizePatchAndFilter(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	if response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/projects", map[string]string{
		"key": "CORE", "name": "Core",
	}, "alice"); response.Code != http.StatusCreated {
		t.Fatalf("create project: status=%d body=%s", response.Code, response.Body.String())
	}
	create := func(title string, labels []string) model.Issue {
		t.Helper()
		response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]any{
			"project": "CORE", "title": title, "labels": labels,
		}, "alice")
		if response.Code != http.StatusCreated {
			t.Fatalf("create %q: status=%d body=%s", title, response.Code, response.Body.String())
		}
		return decodeBody[model.Issue](t, response)
	}
	expectLabels := func(got []string, want ...string) {
		t.Helper()
		if strings.Join(got, "\x00") != strings.Join(want, "\x00") {
			t.Fatalf("labels = %#v, want %#v", got, want)
		}
	}

	first := create("First", []string{"Frontend", "frontend", "api"})
	expectLabels(first.Labels, "Frontend", "api")
	second := create("Second", []string{"frontend", "docs"})
	third := create("Third", []string{"backend", "docs"})
	crossCase := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues?project=CORE&label=frontend&label=api", nil, "alice")
	if crossCase.Code != http.StatusOK {
		t.Fatalf("filter labels case-insensitively: status=%d body=%s", crossCase.Code, crossCase.Body.String())
	}
	if issues := decodeBody[[]model.IssueSummary](t, crossCase); len(issues) != 1 || issues[0].Key != first.Key {
		t.Fatalf("issues matching frontend and api = %#v, want only %s", issues, first.Key)
	}
	duplicateLabel := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues?project=CORE&label=Frontend&label=frontend&label=api", nil, "alice")
	if duplicateLabel.Code != http.StatusOK {
		t.Fatalf("filter duplicate labels case-insensitively: status=%d body=%s", duplicateLabel.Code, duplicateLabel.Body.String())
	}
	if issues := decodeBody[[]model.IssueSummary](t, duplicateLabel); len(issues) != 1 || issues[0].Key != first.Key {
		t.Fatalf("issues matching duplicated frontend and api = %#v, want only %s", issues, first.Key)
	}

	updatedResponse := sessionRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+first.Key, map[string]any{
		"labels": []string{" urgent ", "URGENT", "api"},
		"actor":  sessionActor(),
	})
	if updatedResponse.Code != http.StatusOK {
		t.Fatalf("update labels: status=%d body=%s", updatedResponse.Code, updatedResponse.Body.String())
	}
	updated := decodeBody[model.Issue](t, updatedResponse)
	expectLabels(updated.Labels, "urgent", "api")

	// An additive patch runs under the issue row lock and merges the labels that are on the row at
	// that instant, unlike a replacement labels write made from an earlier GET.
	addedResponse := sessionRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+first.Key, map[string]any{
		"labels_add": []string{" urgent ", "legion"},
		"actor":      sessionActor(),
	})
	if addedResponse.Code != http.StatusOK {
		t.Fatalf("add labels: status=%d body=%s", addedResponse.Code, addedResponse.Body.String())
	}
	added := decodeBody[model.Issue](t, addedResponse)
	expectLabels(added.Labels, "urgent", "api", "legion")

	stale := sessionRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+first.Key, map[string]any{
		"status": "todo", "labels_add": []string{"legion"}, "expected_sequence": first.LastSeq, "actor": sessionActor(),
	})
	if stale.Code != http.StatusConflict || !strings.Contains(stale.Body.String(), `"code":"ISSUE_CHANGED"`) {
		t.Fatalf("stale additive label patch = %d %s, want ISSUE_CHANGED", stale.Code, stale.Body.String())
	}
	// A caller that needs to know whether Dispatch knows labels_add probes it by its effect. A
	// Dispatch that predates the member ignores it, as it ignores every member its route does not
	// declare, and answers the issue without the label; this Dispatch adds it.
	probe := sessionRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+third.Key, map[string]any{
		"labels_add": []string{"probed"}, "actor": sessionActor(),
	})
	if probe.Code != http.StatusOK {
		t.Fatalf("labels_add probe: status=%d body=%s", probe.Code, probe.Body.String())
	}
	expectLabels(decodeBody[model.Issue](t, probe).Labels, "backend", "docs", "probed")

	eventsResponse := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues/"+first.Key+"/events", nil, "alice")
	if eventsResponse.Code != http.StatusOK {
		t.Fatalf("list label update events: status=%d body=%s", eventsResponse.Code, eventsResponse.Body.String())
	}
	var events []struct {
		Type    string `json:"type"`
		Payload struct {
			Labels []string `json:"labels"`
		} `json:"payload"`
	}
	if err := json.NewDecoder(eventsResponse.Body).Decode(&events); err != nil {
		t.Fatalf("decode label update events: %v", err)
	}
	foundLabelUpdate := false
	for _, event := range events {
		if event.Type == "issue.updated" {
			foundLabelUpdate = true
			expectLabels(event.Payload.Labels, "urgent", "api")
			break
		}
	}
	if !foundLabelUpdate {
		t.Fatal("label update did not append an issue.updated event")
	}

	filtered := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues?project=CORE&label=frontend&label=docs", nil, "alice")
	if filtered.Code != http.StatusOK {
		t.Fatalf("filter labels: status=%d body=%s", filtered.Code, filtered.Body.String())
	}
	issues := decodeBody[[]model.IssueSummary](t, filtered)
	if len(issues) != 1 || issues[0].Key != second.Key {
		t.Fatalf("issues matching frontend and docs = %#v, want only %s (not %s)", issues, second.Key, third.Key)
	}

	// The filter matches a label where strings.EqualFold matches it (labelKey), whatever the
	// collation of the labels column. ä lists the issue labelled Ä. legion lists the issue
	// labelled legion, but not the issue labelled only LEGİON (with U+0130), which
	// strings.ToLower, and lower() in a glibc collation, map to legion.
	umlaut := create("Umlaut", []string{"\u00c4"})
	if listed := listedKeys(t, handler, "project=CORE&label=%C3%A4"); !slices.Equal(listed, []string{umlaut.Key}) {
		t.Fatalf("issues matching \u00e4 = %v, want only %s", listed, umlaut.Key)
	}
	lookAlike := create("Look-alike", []string{"LEG\u0130ON"})
	labelled := create("Labelled", []string{"legion"})
	if listed := listedKeys(t, handler, "project=CORE&label=legion"); !slices.Contains(listed, labelled.Key) || slices.Contains(listed, lookAlike.Key) {
		t.Fatalf("issues matching legion = %v, want %s listed and %s not listed", listed, labelled.Key, lookAlike.Key)
	}
}

// Two builds of Dispatch serve one database while a release rolls out, so a body built for the
// newer build reaches the older one. A member the route does not declare is ignored: the issue is
// stored exactly as the same body without it stores it.
func TestIssueCreateIgnoresAMemberItDoesNotDeclare(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	if response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/projects", map[string]string{
		"key": "CORE", "name": "Core",
	}, "alice"); response.Code != http.StatusCreated {
		t.Fatalf("create project: status=%d body=%s", response.Code, response.Body.String())
	}
	create := func(body map[string]any) model.Issue {
		t.Helper()
		response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", body, "alice")
		if response.Code != http.StatusCreated {
			t.Fatalf("create %v: status=%d body=%s", body, response.Code, response.Body.String())
		}
		created := decodeBody[model.Issue](t, response)
		read := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues/"+created.Key, nil, "alice")
		if read.Code != http.StatusOK {
			t.Fatalf("read %s: status=%d body=%s", created.Key, read.Code, read.Body.String())
		}
		stored := decodeBody[model.Issue](t, read)
		// What differs between any two issues, whatever their bodies said.
		stored.Key, stored.Number, stored.Rank, stored.PrimaryArtifactID, stored.LastSeq = "", 0, "", "", 0
		stored.CreatedAt, stored.UpdatedAt = time.Time{}, time.Time{}
		return stored
	}
	// force: the second issue shares the first one's title, which is the point of the comparison.
	body := func() map[string]any {
		return map[string]any{"project": "CORE", "title": "Ship the widgets", "labels": []string{"api"}, "priority": 1, "force": true}
	}
	plain := create(body())
	extended := body()
	extended["deadline"] = "2026-11-01"
	extended["reviewers"] = map[string]any{"required": 2}
	withExtra := create(extended)
	if !reflect.DeepEqual(withExtra, plain) {
		t.Fatalf("issue created with members the route does not declare = %+v, want it stored as without them: %+v", withExtra, plain)
	}
}

// The members a body carries that its route does not declare are logged at debug with the route,
// so a client that sends one is found. encoding/json matches a member to a field ignoring case, so
// `Title` is the declared `title`, not an ignored member.
func TestAnIgnoredMemberIsLoggedAtDebugWithItsRoute(t *testing.T) {
	// Not parallel: it swaps the default logger (logtest.SetDefault).
	handler := newTestHandler(t)
	if response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/projects", map[string]string{
		"key": "CORE", "name": "Core",
	}, "alice"); response.Code != http.StatusCreated {
		t.Fatalf("create project: status=%d body=%s", response.Code, response.Body.String())
	}
	logs := &bytes.Buffer{}
	logtest.SetDefault(t, slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))

	response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]any{
		"project": "CORE", "Title": "Ship the widgets", "reviewers": 2, "deadline": "2026-11-01",
	}, "alice")
	if response.Code != http.StatusCreated {
		t.Fatalf("create: status=%d body=%s", response.Code, response.Body.String())
	}
	var found []string
	for line := range strings.Lines(logs.String()) {
		var record struct {
			Level   string   `json:"level"`
			Msg     string   `json:"msg"`
			Route   string   `json:"route"`
			Members []string `json:"members"`
		}
		if json.Unmarshal([]byte(line), &record) != nil || record.Members == nil {
			continue
		}
		if record.Level != "DEBUG" || record.Route != "POST /api/v1/issues" {
			t.Fatalf("ignored members logged as %s", line)
		}
		found = append(found, record.Members...)
	}
	if !reflect.DeepEqual(found, []string{"deadline", "reviewers"}) {
		t.Fatalf("ignored members logged = %v, want [deadline reviewers]; logs:\n%s", found, logs.String())
	}
}

func TestIssueLabelsRejectInvalidInput(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	if response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/projects", map[string]string{
		"key": "CORE", "name": "Core",
	}, "alice"); response.Code != http.StatusCreated {
		t.Fatalf("create project: status=%d body=%s", response.Code, response.Body.String())
	}
	created := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]string{
		"project": "CORE", "title": "Labels",
	}, "alice")
	if created.Code != http.StatusCreated {
		t.Fatalf("create issue: status=%d body=%s", created.Code, created.Body.String())
	}
	issue := decodeBody[model.Issue](t, created)

	for _, labels := range [][]string{
		{" "},
		{strings.Repeat("x", 41)},
		strings.Fields(strings.Repeat("label ", 21)),
	} {
		response := dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+issue.Key, map[string][]string{
			"labels": labels,
		}, "alice")
		if response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), `"code":"LABELS_INPUT"`) {
			t.Fatalf("reject labels %#v: status=%d body=%s", labels, response.Code, response.Body.String())
		}
	}
}

// A labels_add counts the labels the issue holds and every label it names before a label the
// issue already holds is folded away, as c8a44f97's merge counted them (normalizeIssueLabels over
// both lists): a labels_add of a held label on an issue at twenty labels is 400 LABELS_INPUT with
// the count, on both versions.
func TestALabelsAddCountsAHeldLabelBeforeFoldingIt(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	if response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/projects", map[string]string{
		"key": "CORE", "name": "Core",
	}, "alice"); response.Code != http.StatusCreated {
		t.Fatalf("create project: status=%d body=%s", response.Code, response.Body.String())
	}
	labels := make([]string, 20)
	for index := range labels {
		labels[index] = fmt.Sprintf("label-%02d", index+1)
	}
	created := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]any{
		"project": "CORE", "title": "Twenty labels", "labels": labels,
	}, "alice")
	if created.Code != http.StatusCreated {
		t.Fatalf("create issue: status=%d body=%s", created.Code, created.Body.String())
	}
	issue := decodeBody[model.Issue](t, created)
	if len(issue.Labels) != 20 {
		t.Fatalf("the issue holds %d labels, want 20", len(issue.Labels))
	}
	const want = "labels is 1 over the 20-item limit (21/20)"
	for _, version := range []string{"v1", "v2"} {
		response := dispatchRequest(t, handler, http.MethodPatch, "/api/"+version+"/issues/"+issue.Key, map[string]any{
			"labels_add": []string{"LABEL-01"},
		}, "alice")
		if code, text := refusalOf(t, response); response.Code != http.StatusBadRequest || code != "LABELS_INPUT" || text != want {
			t.Errorf("%s: a labels_add of a held label on an issue at twenty labels answered %d %s %q, want 400 LABELS_INPUT %q",
				version, response.Code, code, text, want)
		}
	}
}

// A URL links exactly one issue; a second issue asking for it gets a 409 naming the
// owner instead of the unique-index violation surfacing as a 500.
func TestIssuePatchExternalLinkTakenByAnotherIssue(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	if response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/projects", map[string]string{
		"key": "CORE", "name": "Core",
	}, "alice"); response.Code != http.StatusCreated {
		t.Fatalf("create project: status=%d body=%s", response.Code, response.Body.String())
	}
	create := func(title string) model.Issue {
		t.Helper()
		response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]string{
			"project": "CORE", "title": title,
		}, "alice")
		if response.Code != http.StatusCreated {
			t.Fatalf("create %q: status=%d body=%s", title, response.Code, response.Body.String())
		}
		return decodeBody[model.Issue](t, response)
	}
	first := create("First")
	second := create("Second")
	pullRequest := "https://github.com/owner/repo/pull/7"
	link := func(key string) *httptest.ResponseRecorder {
		t.Helper()
		return sessionRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+key, map[string]any{
			"external_links": []map[string]string{{"url": pullRequest}},
			"actor":          sessionActor(),
		})
	}
	if response := link(first.Key); response.Code != http.StatusOK {
		t.Fatalf("link %s: status=%d body=%s", first.Key, response.Code, response.Body.String())
	}
	// Re-linking the same URL on its owner is idempotent, not a conflict with itself.
	if response := link(first.Key); response.Code != http.StatusOK {
		t.Fatalf("re-link %s: status=%d body=%s", first.Key, response.Code, response.Body.String())
	}
	taken := link(second.Key)
	if taken.Code != http.StatusConflict {
		t.Fatalf("link taken URL on %s: status=%d body=%s", second.Key, taken.Code, taken.Body.String())
	}
	body := taken.Body.String()
	if !strings.Contains(body, `"code":"EXTERNAL_LINK_TAKEN"`) || !strings.Contains(body, first.Key) || !strings.Contains(body, pullRequest) {
		t.Fatalf("conflict body = %s, want EXTERNAL_LINK_TAKEN naming %s and %s", body, first.Key, pullRequest)
	}
	unchanged := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues/"+second.Key, nil, "alice")
	if unchanged.Code != http.StatusOK {
		t.Fatalf("read %s: status=%d body=%s", second.Key, unchanged.Code, unchanged.Body.String())
	}
	if links := decodeBody[model.Issue](t, unchanged).ExternalLinks; len(links) != 0 {
		t.Fatalf("%s external links = %#v, want none after the refused link", second.Key, links)
	}
}

// A patch that names one URL twice is refused 409 EXTERNAL_LINK_TAKEN naming the URL and the
// issue itself, as the second insert of the URL would be: the links' owners are read once before
// the first write (refuseTakenExternalLinks), and the request's own repeat is refused there, in
// the request's order, with nothing written.
func TestIssuePatchExternalLinksNamingAURLTwiceIsRefusedNamingTheIssue(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	if response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/projects", map[string]string{
		"key": "CORE", "name": "Core",
	}, "alice"); response.Code != http.StatusCreated {
		t.Fatalf("create project: status=%d body=%s", response.Code, response.Body.String())
	}
	created := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]string{"project": "CORE", "title": "Twice"}, "alice")
	if created.Code != http.StatusCreated {
		t.Fatalf("create the issue: status=%d body=%s", created.Code, created.Body.String())
	}
	issue := decodeBody[model.Issue](t, created)
	repeated := "https://github.com/owner/repo/pull/8"
	answer := sessionRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+issue.Key, map[string]any{
		"external_links": []map[string]string{
			{"url": "https://github.com/owner/repo/pull/7"}, {"url": repeated}, {"url": repeated},
		},
		"actor": sessionActor(),
	})
	if answer.Code != http.StatusConflict {
		t.Fatalf("a URL named twice: status=%d body=%s, want 409", answer.Code, answer.Body.String())
	}
	want := repeated + " is already linked from " + issue.Key
	if code, text := refusalOf(t, answer); code != "EXTERNAL_LINK_TAKEN" || text != want {
		t.Fatalf("a URL named twice answered %s %q, want EXTERNAL_LINK_TAKEN %q", code, text, want)
	}
	read := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues/"+issue.Key, nil, "alice")
	if links := decodeBody[model.Issue](t, read).ExternalLinks; len(links) != 0 {
		t.Fatalf("%s external links = %#v, want none after the refused patch", issue.Key, links)
	}
}

// A URL another issue takes after the patch read the links' owners and before its insert is the
// unique index's refusal (issue_external_links_url), answered 409 EXTERNAL_LINK_TAKEN naming the
// URL, with none of the patch's links written. The other issue's insert is held uncommitted while
// the patch reads the owners, so the read does not see it and the patch's insert waits on it; its
// commit is the race.
func TestIssuePatchExternalLinkTakenWhileThePatchRunsIsRefused(t *testing.T) {
	t.Parallel()
	handler, database, _ := newTestServer(t, testServerOptions{})
	if response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/projects", map[string]string{
		"key": "CORE", "name": "Core",
	}, "alice"); response.Code != http.StatusCreated {
		t.Fatalf("create project: status=%d body=%s", response.Code, response.Body.String())
	}
	create := func(title string) model.Issue {
		t.Helper()
		response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]string{"project": "CORE", "title": title}, "alice")
		if response.Code != http.StatusCreated {
			t.Fatalf("create %q: status=%d body=%s", title, response.Code, response.Body.String())
		}
		return decodeBody[model.Issue](t, response)
	}
	first := create("First")
	second := create("Second")
	raced := "https://github.com/owner/repo/pull/9"
	ctx := context.Background()
	other, err := database.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin the other issue's link: %v", err)
	}
	t.Cleanup(func() { _ = other.Rollback(context.Background()) })
	if _, err := other.Exec(ctx, `insert into issue_external_links (issue_key, url, kind) values ($1, $2, 'url')`, first.Key, raced); err != nil {
		t.Fatalf("link %s to %s uncommitted: %v", raced, first.Key, err)
	}
	answered := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		answered <- sessionRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+second.Key, map[string]any{
			"external_links": []map[string]string{{"url": "https://github.com/owner/repo/pull/10"}, {"url": raced}},
			"actor":          sessionActor(),
		})
	}()
	waitForLockWait(t, database, "%insert into issue_external_links%", answered)
	if err := other.Commit(ctx); err != nil {
		t.Fatalf("commit the other issue's link: %v", err)
	}
	answer := awaitResponse(t, answered)
	if answer.Code != http.StatusConflict {
		t.Fatalf("a URL taken while the patch ran: status=%d body=%s, want 409", answer.Code, answer.Body.String())
	}
	// The message names the URL the unique index refused, read from the violation's detail
	// (takenExternalLink), not every URL the patch named.
	want := raced + " is already linked from another issue"
	if code, text := refusalOf(t, answer); code != "EXTERNAL_LINK_TAKEN" || text != want {
		t.Fatalf("a URL taken while the patch ran answered %s %q, want EXTERNAL_LINK_TAKEN %q", code, text, want)
	}
	read := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues/"+second.Key, nil, "alice")
	if links := decodeBody[model.Issue](t, read).ExternalLinks; len(links) != 0 {
		t.Fatalf("%s external links = %#v, want none after the refused patch", second.Key, links)
	}
}

// A patch setting twenty external links reads their owners in one statement before its first
// write, so the read holds no transaction id (refuseTakenExternalLinks), reads no link by its URL
// on either side of that write, and writes the links in one statement, the batch that carries the
// delete of the links the issue held and the insert of every link it names (writeExternalLinks).
// A read or a write per link after the first write is twenty statements more in the transaction's
// xid window, which this test fails on; so does a patch that reads the owners a link at a time,
// or not before that write.
func TestIssuePatchExternalLinksReadTheirOwnersBeforeTheFirstWrite(t *testing.T) {
	// Not parallel: the xid rig's Measure refuses a test that runs beside another test of the
	// process (a parallel one fails before it measures).
	tracer := storetest.NewXidTracer()
	handler, database, _ := newTestServer(t, testServerOptions{tracer: tracer})
	if response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/projects", map[string]string{
		"key": "CORE", "name": "Core",
	}, "alice"); response.Code != http.StatusCreated {
		t.Fatalf("create project: status=%d body=%s", response.Code, response.Body.String())
	}
	created := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]string{"project": "CORE", "title": "Twenty links"}, "alice")
	if created.Code != http.StatusCreated {
		t.Fatalf("create the issue: status=%d body=%s", created.Code, created.Body.String())
	}
	issue := decodeBody[model.Issue](t, created)
	links := make([]map[string]string, 20)
	for index := range links {
		links[index] = map[string]string{"url": fmt.Sprintf("https://github.com/acme/widgets/pull/%d", index+1)}
	}
	marked := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handler.ServeHTTP(w, r.WithContext(storetest.MarkXid(r.Context())))
	})
	var answer *httptest.ResponseRecorder
	report := tracer.Measure(t, database.Pool, func() {
		answer = dispatchRequest(t, marked, http.MethodPatch, "/api/v1/issues/"+issue.Key, map[string]any{"external_links": links}, "alice")
	})
	if answer.Code != http.StatusOK {
		t.Fatalf("set twenty external links: status=%d body=%s, want 200", answer.Code, answer.Body.String())
	}
	if patched := decodeBody[model.Issue](t, answer); len(patched.ExternalLinks) != len(links) {
		t.Fatalf("the patched issue holds %d external links, want %d", len(patched.ExternalLinks), len(links))
	}

	var transactions []storetest.XidTransaction
	for _, window := range report.Windows {
		transactions = append(transactions, window.Transaction)
	}
	transactions = append(transactions, report.Unsighted...)
	var appending []storetest.XidTransaction
	for _, transaction := range transactions {
		if slices.ContainsFunc(transaction.Statements, func(statement storetest.XidStatement) bool {
			return strings.Contains(statement.SQL, "insert into events")
		}) {
			appending = append(appending, transaction)
		}
	}
	if len(appending) != 1 {
		t.Fatalf("the patch committed %d transactions appending an event, want 1", len(appending))
	}
	statements := make([]string, len(appending[0].Statements))
	for index, statement := range appending[0].Statements {
		statements[index] = strings.Join(strings.Fields(statement.SQL), " ")
	}
	first := slices.IndexFunc(statements, xidTakingStatement.MatchString)
	var listing strings.Builder
	for index, sql := range statements {
		listing.WriteString("\n  ")
		if index == first {
			listing.WriteString("-> ")
		}
		if len(sql) > 160 {
			sql = sql[:160] + "…"
		}
		listing.WriteString(sql)
	}
	if first < 0 {
		t.Fatalf("the event's transaction ran no write:%s", listing.String())
	}
	// Every read of issue_external_links by URL over the whole transaction: the owners read alone,
	// before the first write, and no read of one link on either side of it.
	var byURL []int
	for index, sql := range statements {
		if strings.Contains(sql, "issue_external_links where url") {
			byURL = append(byURL, index)
		}
	}
	switch {
	case len(byURL) != 1:
		t.Errorf("the transaction read issue_external_links by URL in statements %v, want one, the owners read:%s", byURL, listing.String())
	case byURL[0] >= first:
		t.Errorf("the transaction read the links' owners in statement %d, not before its first write in statement %d:%s", byURL[0], first, listing.String())
	case !strings.Contains(statements[byURL[0]], "issue_external_links where url = any"):
		t.Errorf("statement %d reads issue_external_links by one URL, want the read of every URL's owner (url = any):%s", byURL[0], listing.String())
	}
	var linkWrites []string
	for _, sql := range statements[first:] {
		if strings.Contains(sql, "delete from issue_external_links") || strings.Contains(sql, "insert into issue_external_links") {
			linkWrites = append(linkWrites, sql)
		}
	}
	if len(linkWrites) != 1 || !strings.Contains(linkWrites[0], "delete from issue_external_links") ||
		!strings.Contains(linkWrites[0], "insert into issue_external_links") {
		t.Errorf("the write phase wrote issue_external_links in %d statements, want 1 carrying its delete and its insert:%s", len(linkWrites), listing.String())
	}
}

// A patch naming a URL another issue holds and a component the project's model does not hold is
// answered 409 EXTERNAL_LINK_TAKEN, not the components' 400 COMPONENTS_INPUT: the links' owners
// are read before the patch's first write (refuseTakenExternalLinks), and the components in its
// write phase (writeIssueComponents). The patched issue keeps the link and the component it held
// and its sequence, so nothing of the refused patch was written.
func TestIssuePatchExternalLinkTakenIsRefusedBeforeAnUnknownComponent(t *testing.T) {
	t.Parallel()
	handler, _ := newComponentTreeServer(t)
	create := func(title string) model.Issue {
		t.Helper()
		response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]string{"project": "CORE", "title": title}, "alice")
		if response.Code != http.StatusCreated {
			t.Fatalf("create %q: status=%d body=%s", title, response.Code, response.Body.String())
		}
		return decodeBody[model.Issue](t, response)
	}
	holder := create("Holder")
	patched := create("Patched")
	held := "https://github.com/owner/repo/pull/11"
	kept := "https://github.com/owner/repo/pull/12"
	if response := dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+holder.Key, map[string]any{
		"external_links": []map[string]string{{"url": held}},
	}, "alice"); response.Code != http.StatusOK {
		t.Fatalf("link %s to %s: status=%d body=%s", held, holder.Key, response.Code, response.Body.String())
	}
	before := dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+patched.Key, map[string]any{
		"external_links": []map[string]string{{"url": kept}},
		"components":     map[string]any{"mode": "explicit", "ids": []string{"daemon"}},
	}, "alice")
	if before.Code != http.StatusOK {
		t.Fatalf("give %s its link and component: status=%d body=%s", patched.Key, before.Code, before.Body.String())
	}
	original := decodeBody[model.Issue](t, dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues/"+patched.Key, nil, "alice"))

	answer := dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+patched.Key, map[string]any{
		"external_links": []map[string]string{{"url": held}},
		"components":     map[string]any{"mode": "explicit", "ids": []string{"nope"}},
	}, "alice")
	want := held + " is already linked from " + holder.Key
	if code, text := refusalOf(t, answer); answer.Code != http.StatusConflict || code != "EXTERNAL_LINK_TAKEN" || text != want {
		t.Fatalf("a taken link beside an unknown component answered %d %s %q, want 409 EXTERNAL_LINK_TAKEN %q", answer.Code, code, text, want)
	}
	after := decodeBody[model.Issue](t, dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues/"+patched.Key, nil, "alice"))
	if !reflect.DeepEqual(after.ExternalLinks, original.ExternalLinks) || len(after.ExternalLinks) != 1 || after.ExternalLinks[0].URL != kept {
		t.Errorf("%s external links = %#v after the refused patch, want the one it held, %s", patched.Key, after.ExternalLinks, kept)
	}
	if after.Components.Mode != "explicit" || !slices.Equal(after.Components.IDs, []string{"daemon"}) {
		t.Errorf("%s components = %+v after the refused patch, want explicit [daemon]", patched.Key, after.Components)
	}
	if after.LastSeq != original.LastSeq {
		t.Errorf("%s last_seq = %d after the refused patch, want %d", patched.Key, after.LastSeq, original.LastSeq)
	}
}

// A patch's links are refused at the first of them, in the request's order, that it cannot
// write (refuseTakenExternalLinks): a URL that is no absolute HTTP(S) URL ahead of one another
// issue holds is 400 INVALID_URL, and the same two links the other way round are 409
// EXTERNAL_LINK_TAKEN naming the issue that holds the URL. Neither writes anything: the patched
// issue keeps no link and its sequence, and the holder keeps its link.
func TestIssuePatchExternalLinksAreRefusedAtTheFirstBadLinkInRequestOrder(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	if response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/projects", map[string]string{
		"key": "CORE", "name": "Core",
	}, "alice"); response.Code != http.StatusCreated {
		t.Fatalf("create project: status=%d body=%s", response.Code, response.Body.String())
	}
	create := func(title string) model.Issue {
		t.Helper()
		response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]string{"project": "CORE", "title": title}, "alice")
		if response.Code != http.StatusCreated {
			t.Fatalf("create %q: status=%d body=%s", title, response.Code, response.Body.String())
		}
		return decodeBody[model.Issue](t, response)
	}
	holder := create("Holder")
	patched := create("Patched")
	held := "https://github.com/owner/repo/pull/13"
	if response := dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+holder.Key, map[string]any{
		"external_links": []map[string]string{{"url": held}},
	}, "alice"); response.Code != http.StatusOK {
		t.Fatalf("link %s to %s: status=%d body=%s", held, holder.Key, response.Code, response.Body.String())
	}
	sequence := readTestIssue(t, handler, patched.Key).LastSeq
	for _, row := range []struct {
		name       string
		urls       []string
		status     int
		code, text string
	}{
		{"the invalid link first", []string{"not a url", held}, http.StatusBadRequest, "INVALID_URL", "external link URL must be an absolute HTTP(S) URL"},
		{"the held link first", []string{held, "not a url"}, http.StatusConflict, "EXTERNAL_LINK_TAKEN", held + " is already linked from " + holder.Key},
	} {
		links := make([]map[string]string, len(row.urls))
		for index, address := range row.urls {
			links[index] = map[string]string{"url": address}
		}
		answer := dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+patched.Key, map[string]any{"external_links": links}, "alice")
		if code, text := refusalOf(t, answer); answer.Code != row.status || code != row.code || text != row.text {
			t.Errorf("%s: answered %d %s %q, want %d %s %q", row.name, answer.Code, code, text, row.status, row.code, row.text)
		}
		if after := readTestIssue(t, handler, patched.Key); len(after.ExternalLinks) != 0 || after.LastSeq != sequence {
			t.Errorf("%s: %s holds links %#v at last_seq %d, want none at %d", row.name, patched.Key, after.ExternalLinks, after.LastSeq, sequence)
		}
		if links := readTestIssue(t, handler, holder.Key).ExternalLinks; len(links) != 1 || links[0].URL != held {
			t.Errorf("%s: %s holds links %#v, want %s alone", row.name, holder.Key, links, held)
		}
	}
}

// Two patches of two issues that name the same new URLs in opposite orders, run at once, are
// answered one 200 and one 409 EXTERNAL_LINK_TAKEN, and never 500. Neither read of the links'
// owners sees the other's uncommitted links, so both reach their inserts; an insert that takes
// the URLs in the order the request gave them could hold one URL the other waits for while it
// waits for one the other holds, which Postgres ends by killing one of them (40P01), a valid
// patch answered 500. Every round names fresh URLs, since only a URL not yet linked is one two
// inserts wait on each other for.
func TestIssuePatchesNamingTheSameNewLinksInOppositeOrdersNeverDeadlock(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	if response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/projects", map[string]string{
		"key": "CORE", "name": "Core",
	}, "alice"); response.Code != http.StatusCreated {
		t.Fatalf("create project: status=%d body=%s", response.Code, response.Body.String())
	}
	create := func(title string) model.Issue {
		t.Helper()
		response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]string{"project": "CORE", "title": title}, "alice")
		if response.Code != http.StatusCreated {
			t.Fatalf("create %q: status=%d body=%s", title, response.Code, response.Body.String())
		}
		return decodeBody[model.Issue](t, response)
	}
	keys := []string{create("First").Key, create("Second").Key}
	const rounds, size = 40, 16
	for round := range rounds {
		links := make([]map[string]string, size)
		for index := range links {
			links[index] = map[string]string{"url": fmt.Sprintf("https://github.com/acme/widgets/pull/%d", round*size+index+1)}
		}
		reversed := slices.Clone(links)
		slices.Reverse(reversed)
		requests := []*http.Request{
			newDispatchRequest(t, http.MethodPatch, "/api/v1/issues/"+keys[0], map[string]any{"external_links": links}, "alice"),
			newDispatchRequest(t, http.MethodPatch, "/api/v1/issues/"+keys[1], map[string]any{"external_links": reversed}, "alice"),
		}
		answers := make([]*httptest.ResponseRecorder, len(requests))
		start := make(chan struct{})
		var patches sync.WaitGroup
		for index, request := range requests {
			answers[index] = httptest.NewRecorder()
			patches.Go(func() {
				<-start
				handler.ServeHTTP(answers[index], request)
			})
		}
		close(start)
		patches.Wait()
		landed := 0
		for index, answer := range answers {
			switch answer.Code {
			case http.StatusOK:
				landed++
			case http.StatusConflict:
				if code, _ := refusalOf(t, answer); code != "EXTERNAL_LINK_TAKEN" {
					t.Fatalf("round %d: the patch of %s answered 409 %s, want EXTERNAL_LINK_TAKEN: %s", round, keys[index], code, answer.Body.String())
				}
			default:
				t.Fatalf("round %d: the patch of %s beside one naming the same new links in the opposite order answered %d, want 200 or 409: %s",
					round, keys[index], answer.Code, answer.Body.String())
			}
		}
		if landed != 1 {
			t.Fatalf("round %d: %d of the two patches naming the same new links landed, want 1", round, landed)
		}
	}
}

// A closed issue can give up an external link — a write that adds no URL it does not already
// have, whether a full clear, a partial removal, or a same-set resend — so a link can move to
// the issue that replaced it, but still refuses to gain a new one or to touch any other field
// alongside the removal.
func TestIssuePatchExternalLinksRemovalOnClosedIssue(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	if response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/projects", map[string]string{
		"key": "CORE", "name": "Core",
	}, "alice"); response.Code != http.StatusCreated {
		t.Fatalf("create project: status=%d body=%s", response.Code, response.Body.String())
	}
	create := func(title string) model.Issue {
		t.Helper()
		response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]string{
			"project": "CORE", "title": title,
		}, "alice")
		if response.Code != http.StatusCreated {
			t.Fatalf("create %q: status=%d body=%s", title, response.Code, response.Body.String())
		}
		return decodeBody[model.Issue](t, response)
	}
	issue := create("Moved")
	pullRequest := "https://github.com/owner/repo/pull/7"
	secondLink := "https://github.com/owner/repo/pull/9"
	if response := dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+issue.Key, map[string]any{
		"external_links": []map[string]string{{"url": pullRequest}, {"url": secondLink}},
	}, "alice"); response.Code != http.StatusOK {
		t.Fatalf("link: status=%d body=%s", response.Code, response.Body.String())
	}
	if response := dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+issue.Key, map[string]any{
		"status": "done",
	}, "alice"); response.Code != http.StatusOK {
		t.Fatalf("close: status=%d body=%s", response.Code, response.Body.String())
	}

	// Adding a new link to a closed issue is still refused, like any other content write, even
	// when the same request also drops an existing one.
	newLink := "https://github.com/owner/repo/pull/8"
	if response := dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+issue.Key, map[string]any{
		"external_links": []map[string]string{{"url": pullRequest}, {"url": newLink}},
	}, "alice"); response.Code != http.StatusConflict || !strings.Contains(response.Body.String(), `"code":"ISSUE_CLOSED"`) {
		t.Fatalf("add link on closed issue: status=%d body=%s, want 409 ISSUE_CLOSED", response.Code, response.Body.String())
	}
	// A removal beside another field is still refused: only a removal alone passes.
	if response := dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+issue.Key, map[string]any{
		"external_links": []map[string]string{}, "title": "Renamed",
	}, "alice"); response.Code != http.StatusConflict || !strings.Contains(response.Body.String(), `"code":"ISSUE_CLOSED"`) {
		t.Fatalf("clear beside title on closed issue: status=%d body=%s, want 409 ISSUE_CLOSED", response.Code, response.Body.String())
	}

	// Dropping just one of two links (a partial removal, not a full clear) is allowed too: the
	// request is still a subset of what the issue already holds.
	partial := dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+issue.Key, map[string]any{
		"external_links": []map[string]string{{"url": pullRequest}},
	}, "alice")
	if partial.Code != http.StatusOK {
		t.Fatalf("partial removal on closed issue: status=%d body=%s", partial.Code, partial.Body.String())
	}
	if links := decodeBody[model.Issue](t, partial).ExternalLinks; len(links) != 1 || links[0].URL != pullRequest {
		t.Fatalf("external links after partial removal = %#v, want only %s", links, pullRequest)
	}

	// Clearing the one remaining link is a full removal: it is allowed too.
	cleared := dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+issue.Key, map[string]any{
		"external_links": []map[string]string{},
	}, "alice")
	if cleared.Code != http.StatusOK {
		t.Fatalf("clear link on closed issue: status=%d body=%s", cleared.Code, cleared.Body.String())
	}
	if links := decodeBody[model.Issue](t, cleared).ExternalLinks; len(links) != 0 {
		t.Fatalf("external links after clear = %#v, want none", links)
	}

	// Both URLs are now free for the replacement issue to claim.
	replacement := create("Replacement")
	if response := dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+replacement.Key, map[string]any{
		"external_links": []map[string]string{{"url": pullRequest}, {"url": secondLink}},
	}, "alice"); response.Code != http.StatusOK {
		t.Fatalf("re-link freed URLs: status=%d body=%s", response.Code, response.Body.String())
	}
}

// PATCH `parent` is tri-state: a key moves the issue, null clears it. The issue's own
// issue.updated carries the new parent, the old parent hears child.removed, and the new
// parent hears child.added.
func TestIssuePatchParentSetClearAndEvents(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	if response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/projects", map[string]string{
		"key": "CORE", "name": "Core",
	}, "alice"); response.Code != http.StatusCreated {
		t.Fatalf("create project: status=%d body=%s", response.Code, response.Body.String())
	}
	create := func(title string, fields map[string]any) model.Issue {
		t.Helper()
		body := map[string]any{"project": "CORE", "title": title, "force": true}
		for name, value := range fields {
			body[name] = value
		}
		response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", body, "alice")
		if response.Code != http.StatusCreated {
			t.Fatalf("create %q: status=%d body=%s", title, response.Code, response.Body.String())
		}
		return decodeBody[model.Issue](t, response)
	}
	oldParent := create("Old parent", nil)
	newParent := create("New parent", nil)
	child := create("Child", map[string]any{"parent": oldParent.Key})

	moved := dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+child.Key, map[string]any{
		"parent": newParent.Key,
	}, "alice")
	if moved.Code != http.StatusOK {
		t.Fatalf("reparent: status=%d body=%s", moved.Code, moved.Body.String())
	}
	if parent := decodeBody[model.Issue](t, moved).Parent; parent == nil || *parent != newParent.Key {
		t.Fatalf("reparented issue parent = %v, want %s", parent, newParent.Key)
	}
	updatedEvents := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues/"+child.Key+"/events", nil, "alice")
	var childLog []struct {
		Type    string `json:"type"`
		Payload struct {
			Parent *string `json:"parent"`
		} `json:"payload"`
	}
	if err := json.NewDecoder(updatedEvents.Body).Decode(&childLog); err != nil {
		t.Fatalf("decode child events: %v", err)
	}
	last := childLog[len(childLog)-1]
	if last.Type != "issue.updated" || last.Payload.Parent == nil || *last.Payload.Parent != newParent.Key {
		t.Fatalf("child's newest event = %#v, want issue.updated carrying parent %s", last, newParent.Key)
	}
	childEvents := func(key string) map[string]string {
		t.Helper()
		response := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues/"+key+"/events", nil, "alice")
		var log []struct {
			Type    string `json:"type"`
			Payload struct {
				ChildKey string `json:"child_key"`
			} `json:"payload"`
		}
		if err := json.NewDecoder(response.Body).Decode(&log); err != nil {
			t.Fatalf("decode %s events: %v", key, err)
		}
		found := map[string]string{}
		for _, event := range log {
			if event.Type == "child.added" || event.Type == "child.removed" {
				found[event.Type] = event.Payload.ChildKey
			}
		}
		return found
	}
	if events := childEvents(oldParent.Key); events["child.removed"] != child.Key {
		t.Fatalf("old parent events = %#v, want child.removed for %s", events, child.Key)
	}
	if events := childEvents(newParent.Key); events["child.added"] != child.Key {
		t.Fatalf("new parent events = %#v, want child.added for %s", events, child.Key)
	}

	cleared := dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+child.Key, map[string]any{
		"parent": nil,
	}, "alice")
	if cleared.Code != http.StatusOK {
		t.Fatalf("clear parent: status=%d body=%s", cleared.Code, cleared.Body.String())
	}
	if parent := decodeBody[model.Issue](t, cleared).Parent; parent != nil {
		t.Fatalf("cleared issue parent = %q, want null", *parent)
	}
	if events := childEvents(newParent.Key); events["child.removed"] != child.Key {
		t.Fatalf("new parent events after clear = %#v, want child.removed for %s", events, child.Key)
	}
}

func TestIssuePatchParentValidation(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	for _, project := range []string{"CORE", "SIDE"} {
		if response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/projects", map[string]string{
			"key": project, "name": project,
		}, "alice"); response.Code != http.StatusCreated {
			t.Fatalf("create project %s: status=%d body=%s", project, response.Code, response.Body.String())
		}
	}
	create := func(project, title string, fields map[string]any) model.Issue {
		t.Helper()
		body := map[string]any{"project": project, "title": title, "force": true}
		for name, value := range fields {
			body[name] = value
		}
		response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", body, "alice")
		if response.Code != http.StatusCreated {
			t.Fatalf("create %q: status=%d body=%s", title, response.Code, response.Body.String())
		}
		return decodeBody[model.Issue](t, response)
	}
	patchParent := func(key string, parent any) *httptest.ResponseRecorder {
		t.Helper()
		return dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+key, map[string]any{
			"parent": parent,
		}, "alice")
	}
	issueA := create("CORE", "A", nil)
	issueB := create("CORE", "B", map[string]any{"parent": issueA.Key})
	issueC := create("CORE", "C", map[string]any{"parent": issueB.Key})
	foreign := create("SIDE", "Elsewhere", nil)

	expectRefusal := func(name string, response *httptest.ResponseRecorder, status int, fragment string) {
		t.Helper()
		body := response.Body.String()
		if response.Code != status || !strings.Contains(body, `"code":"PARENT_INPUT"`) || !strings.Contains(body, fragment) {
			t.Fatalf("%s: status=%d body=%s, want %d PARENT_INPUT containing %q", name, response.Code, body, status, fragment)
		}
	}
	expectRefusal("self parent", patchParent(issueA.Key, issueA.Key), http.StatusBadRequest, "own parent")
	expectRefusal("unknown parent", patchParent(issueA.Key, "CORE-999"), http.StatusBadRequest, "CORE-999 not found")
	// A parent of another project is taken, so it is no refusal; the cycle row below still reads
	// A's chain through it.
	if moved := patchParent(issueA.Key, foreign.Key); moved.Code != http.StatusOK {
		t.Fatalf("foreign project: status=%d body=%s, want 200", moved.Code, moved.Body.String())
	}
	expectRefusal("blank parent", patchParent(issueA.Key, "  "), http.StatusBadRequest, "blank")
	// A ← B ← C stands; making C the parent of A closes the loop.
	expectRefusal("cycle", patchParent(issueA.Key, issueC.Key), http.StatusConflict, "would create a cycle")

	closed := create("CORE", "Closed", nil)
	if response := dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+closed.Key, map[string]string{
		"status": "done",
	}, "alice"); response.Code != http.StatusOK {
		t.Fatalf("close issue: status=%d body=%s", response.Code, response.Body.String())
	}
	refused := patchParent(closed.Key, issueA.Key)
	if refused.Code != http.StatusConflict || !strings.Contains(refused.Body.String(), `"code":"ISSUE_CLOSED"`) {
		t.Fatalf("reparent closed issue: status=%d body=%s, want 409 ISSUE_CLOSED", refused.Code, refused.Body.String())
	}
}

// Creating with a bad parent is a named 400, not the FK's opaque 500, and a parent from
// another project is taken.
func TestIssueCreateParentValidation(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	for _, project := range []string{"CORE", "SIDE"} {
		if response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/projects", map[string]string{
			"key": project, "name": project,
		}, "alice"); response.Code != http.StatusCreated {
			t.Fatalf("create project %s: status=%d body=%s", project, response.Code, response.Body.String())
		}
	}
	foreignResponse := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]any{
		"project": "SIDE", "title": "Elsewhere",
	}, "alice")
	if foreignResponse.Code != http.StatusCreated {
		t.Fatalf("create foreign issue: status=%d body=%s", foreignResponse.Code, foreignResponse.Body.String())
	}
	foreign := decodeBody[model.Issue](t, foreignResponse)
	response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]any{
		"project": "CORE", "title": "Child", "parent": "CORE-999", "force": true,
	}, "alice")
	if response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), `"code":"PARENT_INPUT"`) {
		t.Fatalf("unknown parent: status=%d body=%s, want 400 PARENT_INPUT", response.Code, response.Body.String())
	}
	created := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]any{
		"project": "CORE", "title": "Child", "parent": foreign.Key, "force": true,
	}, "alice")
	if created.Code != http.StatusCreated {
		t.Fatalf("foreign parent: status=%d body=%s, want 201", created.Code, created.Body.String())
	}
	if parent := decodeBody[model.Issue](t, created).Parent; parent == nil || *parent != foreign.Key {
		t.Fatalf("foreign parent: the created issue's parent = %v, want %s", parent, foreign.Key)
	}
}

// Each Children row rolls up its whole subtree: the child itself plus every descendant,
// done = status 'done', active_at = the subtree's newest updated_at, and the child's own
// external links ride along.
func TestIssueChildrenSubtreeRollup(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	if response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/projects", map[string]string{
		"key": "CORE", "name": "Core",
	}, "alice"); response.Code != http.StatusCreated {
		t.Fatalf("create project: status=%d body=%s", response.Code, response.Body.String())
	}
	create := func(title string, fields map[string]any) model.Issue {
		t.Helper()
		body := map[string]any{"project": "CORE", "title": title, "force": true}
		for name, value := range fields {
			body[name] = value
		}
		response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", body, "alice")
		if response.Code != http.StatusCreated {
			t.Fatalf("create %q: status=%d body=%s", title, response.Code, response.Body.String())
		}
		return decodeBody[model.Issue](t, response)
	}
	root := create("Root", nil)
	branch := create("Branch", map[string]any{"parent": root.Key})
	grandchild := create("Grandchild", map[string]any{"parent": branch.Key})
	leaf := create("Leaf", map[string]any{"parent": root.Key})

	pullRequest := "https://github.com/owner/repo/pull/12"
	if response := dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+branch.Key, map[string]any{
		"external_links": []map[string]string{{"url": pullRequest, "kind": "github_pr"}},
	}, "alice"); response.Code != http.StatusOK {
		t.Fatalf("link branch: status=%d body=%s", response.Code, response.Body.String())
	}
	closedResponse := dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+grandchild.Key, map[string]string{
		"status": "done",
	}, "alice")
	if closedResponse.Code != http.StatusOK {
		t.Fatalf("close grandchild: status=%d body=%s", closedResponse.Code, closedResponse.Body.String())
	}
	closedGrandchild := decodeBody[model.Issue](t, closedResponse)

	detail := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues/"+root.Key, nil, "alice")
	if detail.Code != http.StatusOK {
		t.Fatalf("read root: status=%d body=%s", detail.Code, detail.Body.String())
	}
	children := decodeBody[struct {
		Children []model.IssueChild `json:"children"`
	}](t, detail).Children
	if len(children) != 2 {
		t.Fatalf("root children = %#v, want branch and leaf", children)
	}
	rows := map[string]model.IssueChild{}
	for _, child := range children {
		rows[child.Key] = child
	}
	branchRow := rows[branch.Key]
	if branchRow.SubtreeDone != 1 || branchRow.SubtreeTotal != 2 {
		t.Fatalf("branch rollup = %d/%d, want 1/2", branchRow.SubtreeDone, branchRow.SubtreeTotal)
	}
	if !branchRow.ActiveAt.Equal(closedGrandchild.UpdatedAt) {
		t.Fatalf("branch active_at = %s, want the done grandchild's %s", branchRow.ActiveAt, closedGrandchild.UpdatedAt)
	}
	if len(branchRow.ExternalLinks) != 1 || branchRow.ExternalLinks[0].URL != pullRequest {
		t.Fatalf("branch external links = %#v, want %s", branchRow.ExternalLinks, pullRequest)
	}
	leafRow := rows[leaf.Key]
	if leafRow.SubtreeDone != 0 || leafRow.SubtreeTotal != 1 {
		t.Fatalf("leaf rollup = %d/%d, want 0/1", leafRow.SubtreeDone, leafRow.SubtreeTotal)
	}
	if !leafRow.ActiveAt.Equal(leaf.UpdatedAt) {
		t.Fatalf("leaf active_at = %s, want its own %s", leafRow.ActiveAt, leaf.UpdatedAt)
	}
	if len(leafRow.ExternalLinks) != 0 {
		t.Fatalf("leaf external links = %#v, want none", leafRow.ExternalLinks)
	}
}
