package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/agentstream"
	"github.com/sjawhar/envoy/internal/dispatch/api/apicode"
	"github.com/sjawhar/envoy/internal/dispatch/model"
)

const (
	agentHistoryPath      = "/agents/" + plannerSessionID + "/stream/history"
	agentHistoryEmptyPage = `{"v":1,"kind":"history","session_id":"` + plannerSessionID + `","frames":[]}`
)

type historyTestSource struct {
	*agentstream.Memory
	history func(context.Context, string, string) (agentstream.Frame, error)
}

func (s *historyTestSource) History(ctx context.Context, sessionID, before string) (agentstream.Frame, error) {
	return s.history(ctx, sessionID, before)
}

func requireHistoryRefusal(t *testing.T, response *httptest.ResponseRecorder, code apicode.Code) {
	t.Helper()
	if got, _ := refusalOf(t, response); response.Code != code.Status() || got != code.Name() {
		t.Fatalf("answered %d %s, want %d %s", response.Code, response.Body, code.Status(), code.Name())
	}
}

func requireHistoryPage(t *testing.T, response *httptest.ResponseRecorder, page string) {
	t.Helper()
	if response.Code != http.StatusOK || response.Body.String() != page {
		t.Fatalf("answered %d %s, want 200 with %q unchanged", response.Code, response.Body, page)
	}
	if contentType := response.Header().Get("Content-Type"); contentType != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", contentType)
	}
	if cache := response.Header().Get("Cache-Control"); cache != "private, no-store" {
		t.Errorf("Cache-Control = %q, want private, no-store", cache)
	}
}

func TestAgentStreamHistoryRequiresBeforeInOpenAPI(t *testing.T) {
	t.Parallel()
	eachOpenAPIVersion(t, func(t *testing.T, version apiVersion) {
		tree, _ := readOpenAPITreeOf(t, version)
		path := fmt.Sprintf("/api/v%d/agents/{session_id}/stream/history", version)
		parameters, _ := openAPIAt(tree.(map[string]any), "paths", path, "get")["parameters"].([]any)
		for _, parameter := range parameters {
			declared, _ := parameter.(map[string]any)
			if declared["name"] != "before" || declared["in"] != "query" {
				continue
			}
			if declared["required"] != true {
				t.Fatalf("GET %s declares before as %v, want a required query parameter", path, declared)
			}
			return
		}
		t.Fatalf("GET %s declares no before query parameter", path)
	})
}

func TestAgentStreamHistoryRequiresTheLiveViewCredentialBeforeRequesting(t *testing.T) {
	t.Parallel()
	calls := 0
	source := &historyTestSource{Memory: agentstream.NewMemory(), history: func(context.Context, string, string) (agentstream.Frame, error) {
		calls++
		return agentstream.Frame(agentHistoryEmptyPage), nil
	}}
	handler, database, _ := newTestServer(t, testServerOptions{agentStream: source})
	person := personalTokenHolding(t, database, model.ScopePerson)
	scopeless := personalTokenHolding(t, database)
	readOnly := mintPersonalToken(t, handler, "alice", "history reader", []string{model.ScopeRead, model.ScopePerson}).Token

	for _, version := range []string{"/api/v1", "/api/v2"} {
		target := version + agentHistoryPath + "?before=probe"
		for _, token := range []string{scopeless, "agent-token"} {
			response := bearerTokenRequest(t, handler, http.MethodGet, target, token, nil)
			requireHistoryRefusal(t, response, apicode.OAuthScopeRequired)
			if challenge := response.Header().Get("WWW-Authenticate"); !strings.Contains(challenge, `scope="person"`) {
				t.Errorf("%s challenge = %q, want the person scope", version, challenge)
			}
		}
		requireHistoryRefusal(t, bearerTokenRequest(t, handler, http.MethodGet, target, readOnly, nil), apicode.ReadOnlyToken)
	}
	if calls != 0 {
		t.Fatalf("refused credentials reached history %d times", calls)
	}
	for _, version := range []string{"/api/v1", "/api/v2"} {
		response := bearerTokenRequest(t, handler, http.MethodGet, version+agentHistoryPath+"?before=probe", person, nil)
		requireHistoryPage(t, response, agentHistoryEmptyPage)
	}
	if calls != 2 {
		t.Fatalf("authorized requests reached history %d times, want 2", calls)
	}
}

func TestAgentStreamHistoryRelaysTheRequestedPageUnchanged(t *testing.T) {
	t.Parallel()
	const page = "{\n  \"frames\" : [{\"kind\":\"opaque\",\"seq\":2},{\"kind\":\"opaque\",\"seq\":1}]," +
		`"earlier":"next cursor","session_id":"` + plannerSessionID + `","kind":"history","v":1}`
	const cursorStart = " +/& "
	before := cursorStart + strings.Repeat("é", (contracts.AgentStreamHistoryCursorBytes-len(cursorStart))/2) + "!"
	calls := 0
	source := &historyTestSource{Memory: agentstream.NewMemory(), history: func(ctx context.Context, session, cursor string) (agentstream.Frame, error) {
		calls++
		if _, bounded := ctx.Deadline(); !bounded {
			t.Error("history request did not have a deadline")
		}
		if session != plannerSessionID || cursor != before {
			t.Errorf("history requested (%q, %q), want (%q, %q)", session, cursor, plannerSessionID, before)
		}
		return agentstream.Frame(page), nil
	}}
	handler, _, _ := newTestServer(t, testServerOptions{agentStream: source})
	for _, version := range []string{"/api/v1", "/api/v2"} {
		response := dispatchRequest(t, handler, http.MethodGet, version+agentHistoryPath, nil, "alice")
		requireHistoryRefusal(t, response, apicode.InvalidQuery)
	}
	target := "/api/v2" + agentHistoryPath + "?before="
	for _, query := range []string{"", url.QueryEscape(before + "é"), "probe&before=second"} {
		response := dispatchRequest(t, handler, http.MethodGet, target+query, nil, "alice")
		requireHistoryRefusal(t, response, apicode.InvalidQuery)
	}
	if calls != 0 {
		t.Fatalf("invalid cursors reached history %d times", calls)
	}
	response := dispatchRequest(t, handler, http.MethodGet, target+url.QueryEscape(before), nil, "alice")
	requireHistoryPage(t, response, page)
	if calls != 1 || source.Watches(plannerSessionID) != 0 || source.Viewers(plannerSessionID) != 0 {
		t.Fatal("history must request one page without attaching a viewer")
	}
}

func TestAgentStreamHistoryRejectsInvalidOrOversizeReplies(t *testing.T) {
	t.Parallel()
	const envelope = `{"v":1,"kind":"history","session_id":"` + plannerSessionID + `",`
	source := agentstream.NewMemory()
	handler, _, _ := newTestServer(t, testServerOptions{agentStream: source})
	for name, reply := range map[string]string{
		"replay":            `{"v":1,"session_id":"` + plannerSessionID + `","frames":[]}`,
		"another session":   strings.Replace(agentHistoryEmptyPage, plannerSessionID, reviewerSessionID, 1),
		"another version":   strings.Replace(agentHistoryEmptyPage, `"v":1`, `"v":2`, 1),
		"wrong kind":        strings.Replace(agentHistoryEmptyPage, `"history"`, `"replay"`, 1),
		"case changed":      strings.Replace(agentHistoryEmptyPage, `"session_id"`, `"SESSION_ID"`, 1),
		"duplicate session": envelope + `"frames":[],"session_id":"` + plannerSessionID + `"}`,
		"no frames member":  strings.TrimSuffix(envelope, ",") + `}`,
		"null frames":       envelope + `"frames":null}`,
		"non-array frames":  envelope + `"frames":{}}`,
		"malformed frame":   envelope + `"frames":[{"text":}]}`,
		"null earlier":      envelope + `"frames":[],"earlier":null}`,
		"empty earlier":     envelope + `"frames":[],"earlier":""}`,
		"too many frames":   envelope + `"frames":[` + strings.Repeat(`{},`, contracts.AgentStreamHistoryMessages) + `{}]}`,
		"array too big":     envelope + `"frames":[{"text":"` + strings.Repeat("x", contracts.AgentStreamHistoryBytes) + `"}]}`,
		"envelope too big":  envelope + `"frames":[],"extension":"` + strings.Repeat("x", 1<<20) + `"}`,
		"earlier too long":  envelope + `"frames":[],"earlier":"` + strings.Repeat("é", contracts.AgentStreamHistoryCursorBytes/2+1) + `"}`,
	} {
		t.Run(name, func(t *testing.T) {
			source.SetHistory(plannerSessionID, "cursor", agentstream.Frame(reply))
			response := dispatchRequest(t, handler, http.MethodGet, "/api/v2"+agentHistoryPath+"?before=cursor", nil, "alice")
			requireHistoryRefusal(t, response, apicode.AgentHistoryNoAnswer)
		})
	}
}

// A session caps a text part at 16,000 UTF-16 units (capAgentStreamText), and a cap that falls
// between the two halves of an emoji keeps the first half alone, which JSON.stringify writes as
// a lone \ud83d escape. The live socket relays that frame, and the turn shows; the page that
// carries the same frame must be relayed too, or that page and every older one never load.
func TestAgentStreamHistoryRelaysAPageWhoseTextWasCutInsideAnEmoji(t *testing.T) {
	t.Parallel()
	frame := `{"v":1,"kind":"message","seq":1,"message":{"id":"u1","role":"user","at":1,"streaming":false,` +
		`"parts":[{"type":"text","text":"` + strings.Repeat("x", 15999) + `\ud83d\n… truncated"}]}}`
	page := `{"v":1,"kind":"history","session_id":"` + plannerSessionID + `","frames":[` + frame + `],"earlier":"next"}`
	source := agentstream.NewMemory()
	handler, _, _ := newTestServer(t, testServerOptions{agentStream: source})
	source.SetHistory(plannerSessionID, "cursor", agentstream.Frame(page))
	response := dispatchRequest(t, handler, http.MethodGet, "/api/v2"+agentHistoryPath+"?before=cursor", nil, "alice")
	requireHistoryPage(t, response, page)
}

func TestAgentStreamHistoryDistinguishesNoAnswerFromAnEmptyPageAndRelayFailure(t *testing.T) {
	t.Parallel()
	memory := agentstream.NewMemory()
	// An older host can answer replay without understanding history.
	memory.SetResponder(plannerSessionID, true)
	source := &historyTestSource{Memory: memory, history: func(ctx context.Context, session, cursor string) (agentstream.Frame, error) {
		switch cursor {
		case "slow":
			return nil, context.DeadlineExceeded
		case "failed":
			return nil, errors.New("private source diagnostic")
		default:
			return memory.History(ctx, session, cursor)
		}
	}}
	handler, _, _ := newTestServer(t, testServerOptions{agentStream: source})
	target := "/api/v2" + agentHistoryPath + "?before="
	get := func(cursor string) *httptest.ResponseRecorder {
		return dispatchRequest(t, handler, http.MethodGet, target+cursor, nil, "alice")
	}
	requireHistoryRefusal(t, get("probe"), apicode.AgentHistoryNoAnswer)
	requireHistoryRefusal(t, get("slow"), apicode.AgentHistoryNoAnswer)
	failure := get("failed")
	requireHistoryRefusal(t, failure, apicode.StreamUnavailable)
	if strings.Contains(failure.Body.String(), "private source diagnostic") {
		t.Error("relay failure exposed the source's error text")
	}
	memory.SetHistory(plannerSessionID, "probe", agentstream.Frame(agentHistoryEmptyPage))
	requireHistoryPage(t, get("probe"), agentHistoryEmptyPage)
}

func TestAgentStreamHistoryFixtureFansOutAndResets(t *testing.T) {
	t.Parallel()
	handler, database, _ := newTestServer(t, testServerOptions{testHooks: true, agentStream: agentstream.NewMemory()})
	second := secondHookProcess(t, database)
	const fixture = "/api/v1/agents/" + plannerSessionID + "/stream/_test/publish?as=history&before="
	const cursor = "first +/ é"
	seed := func(cursor, body string) {
		t.Helper()
		request := httptest.NewRequest(http.MethodPost, fixture+url.QueryEscape(cursor), strings.NewReader(body))
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("X-Dispatch-User", "alice")
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code != http.StatusOK {
			t.Fatalf("seed history: %d %s", response.Code, response.Body)
		}
	}
	get := func(cursor string) *httptest.ResponseRecorder {
		return dispatchRequest(t, second.Config.Handler, http.MethodGet, "/api/v1"+agentHistoryPath+"?before="+url.QueryEscape(cursor), nil, "alice")
	}
	firstPage := strings.Replace(agentHistoryEmptyPage, `[]`, `[{"text":"first turn"}]`, 1)
	seed(cursor, firstPage)
	seed("probe", agentHistoryEmptyPage)
	requireHistoryPage(t, get(cursor), firstPage)
	requireHistoryPage(t, get("probe"), agentHistoryEmptyPage)
	seed(cursor, "")
	requireHistoryRefusal(t, get(cursor), apicode.AgentHistoryNoAnswer)
	requireHistoryPage(t, get("probe"), agentHistoryEmptyPage)
	reset := dispatchRequest(t, handler, http.MethodPost, "/api/v1/artifacts/_test/quiesce", nil, "alice")
	if reset.Code != http.StatusOK {
		t.Fatalf("reset fixture history: %d %s", reset.Code, reset.Body)
	}
	requireHistoryRefusal(t, get("probe"), apicode.AgentHistoryNoAnswer)
}
