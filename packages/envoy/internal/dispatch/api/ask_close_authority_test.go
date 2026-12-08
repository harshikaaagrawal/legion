// ask_close_authority_test.go holds the rule that a resolve or a retract of an open approval
// request, on /api/v1 and on /api/v2, by a session that is not the request's author and holds no
// person scope, is refused 403 NOT_AUTHOR inside the transition (recordResolution's Apply) and
// writes nothing, so the request stays in the person's Inbox. The author still retracts its own
// request, a person and a person's own credential still close one, a credential of another project
// is refused as it was, and an ask that is no approval request is closed by any caller as before.
package api

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/sjawhar/envoy/internal/dispatch/api/apicode"
	"github.com/sjawhar/envoy/internal/dispatch/model"
)

const (
	// closeAuthorityAsker is session A, which opens every approval request of the test: the
	// session sessionActor names, as requestApproval opens one.
	closeAuthorityAsker = "session-0123456789abcdef"
	// closeAuthorityOther is session B, another session of the same project, with no person scope.
	closeAuthorityOther = "session-not-the-asker"
	// closeAuthorityReason is the reason every close of the test gives.
	closeAuthorityReason = "Closed without an answer."
)

// closeOnV1 is the body of POST /api/v1/asks/{id}/resolve with kind and actor (nil for none).
func closeOnV1(kind string, actor map[string]any) map[string]any {
	body := map[string]any{"kind": kind, "reason": closeAuthorityReason}
	if actor != nil {
		body["actor"] = actor
	}
	return body
}

// closeOnV2 is the body of PUT /api/v2/asks/{id}/state with state and actor (nil for none).
func closeOnV2(state string, actor map[string]any) map[string]any {
	body := map[string]any{"state": state, "reason": closeAuthorityReason}
	if actor != nil {
		body["actor"] = actor
	}
	return body
}

// TestAnotherSessionCannotCloseAnApprovalRequest: session A opens approval requests, each on a
// document of its own so that no refusal is ASK_RESOLVED. Session B, with no person scope, resolves
// and retracts them on /api/v1 and on /api/v2, and each is 403 NOT_AUTHOR: the request reads open,
// its issue holds no ask.resolved for it, and the person's Inbox lists it. A retracts its own on
// both versions; the person resolves one in her browser, and her own token holding the person
// scope, naming B, resolves another on /api/v2, recorded as B as before. A token of another project
// gets the answer it got before: a private project's request answers as an ask nobody has, and a
// public project's reaches the handler, which refuses its session NOT_AUTHOR. A request A retracted
// is 409 ASK_RESOLVED to B, the state check of the locked read answering before the author check.
// B closes a question that is no approval request as before, and the v2 route row declares the
// refusal.
func TestAnotherSessionCannotCloseAnApprovalRequest(t *testing.T) {
	t.Parallel()
	handler, _ := newTestHandlerWithStore(t)
	issue := createInteractionIssue(t, handler, "CLOSE", "Who closes an approval request", "A spec")
	documents := 0
	// openRequest is a fresh approval request of A, on a document of its own: a document holds
	// one open request at a time, and a second request of it hands the first back.
	openRequest := func(t *testing.T) string {
		t.Helper()
		documents++
		document := createIssueDocument(t, handler, issue.Key, fmt.Sprintf("request-%d.md", documents),
			fmt.Sprintf("# Request %d\n\nA passage the person approves.\n", documents))
		return requestApproval(t, handler, document.ID).ID
	}
	onV1 := func(askID string, body map[string]any) *httptest.ResponseRecorder {
		return sessionRequest(t, handler, http.MethodPost, "/api/v1/asks/"+askID+"/resolve", body)
	}
	onV2 := func(askID string, body map[string]any) *httptest.ResponseRecorder {
		return sessionRequest(t, handler, http.MethodPut, "/api/v2/asks/"+askID+"/state", body)
	}
	// requireStillOpen is row 5: what a refused close leaves of the request.
	requireStillOpen := func(t *testing.T, askID string) {
		t.Helper()
		if ask := readBlockAsk(t, handler, askID); ask.State != "open" || ask.Resolution != nil {
			t.Fatalf("the request after the refused close: state=%q resolution=%#v, want open with no resolution", ask.State, ask.Resolution)
		}
		if resolved := askEventCounts(t, handler, issue.Key, askID)["ask.resolved"]; resolved != 0 {
			t.Fatalf("the issue holds %d ask.resolved events for the request after the refused close, want none", resolved)
		}
		inbox := dispatchRequest(t, handler, http.MethodGet, "/api/v1/inbox?project=CLOSE", nil, "alice")
		if inbox.Code != http.StatusOK || !strings.Contains(inbox.Body.String(), `"id":"`+askID+`"`) {
			t.Fatalf("alice's Inbox after the refused close: status=%d body=%s, want it to list %s", inbox.Code, inbox.Body.String(), askID)
		}
	}
	// requireClosed fails t unless the request is closed with kind, by the actor named.
	requireClosed := func(t *testing.T, askID, kind string, by model.Actor) {
		t.Helper()
		ask := readBlockAsk(t, handler, askID)
		if ask.State != "resolved" || ask.Resolution == nil || ask.Resolution.Kind != kind {
			t.Fatalf("the request after the close: state=%q resolution=%#v, want resolved with kind %s", ask.State, ask.Resolution, kind)
		}
		if !ask.Resolution.Actor.SameAs(by) {
			t.Fatalf("the close is recorded as %s:%s, want %s:%s", ask.Resolution.Actor.Kind, ask.Resolution.Actor.ID, by.Kind, by.ID)
		}
	}
	other := map[string]any{"kind": "session", "id": closeAuthorityOther}
	asker := model.Actor{Kind: "session", ID: closeAuthorityAsker}

	for _, row := range []struct {
		name  string
		close func(askID string) *httptest.ResponseRecorder
	}{
		{"row 1: B resolves it on /api/v1", func(askID string) *httptest.ResponseRecorder {
			return onV1(askID, closeOnV1("resolved", other))
		}},
		{"row 2: B retracts it on /api/v1", func(askID string) *httptest.ResponseRecorder {
			return onV1(askID, closeOnV1("retracted", other))
		}},
		{"row 3: B sends state resolved on /api/v2", func(askID string) *httptest.ResponseRecorder {
			return onV2(askID, closeOnV2("resolved", other))
		}},
		{"row 4: B sends state retracted on /api/v2", func(askID string) *httptest.ResponseRecorder {
			return onV2(askID, closeOnV2("retracted", other))
		}},
	} {
		t.Run(row.name, func(t *testing.T) {
			askID := openRequest(t)
			requireRefused(t, row.close(askID), http.StatusForbidden, apicode.NotAuthor.Name())
			requireStillOpen(t, askID)
		})
	}

	t.Run("row 6: A retracts its own request on both versions", func(t *testing.T) {
		onFirst := openRequest(t)
		requireTaken(t, "A's retraction on /api/v1", onV1(onFirst, closeOnV1("retracted", sessionActor())), http.StatusOK)
		requireClosed(t, onFirst, "retracted", asker)
		onSecond := openRequest(t)
		requireTaken(t, "A's retraction on /api/v2", onV2(onSecond, closeOnV2("retracted", sessionActor())), http.StatusOK)
		requireClosed(t, onSecond, "retracted", asker)
	})

	t.Run("row 7: the person and her own token resolve one each", func(t *testing.T) {
		inBrowser := openRequest(t)
		requireTaken(t, "alice's resolve in her browser",
			dispatchRequest(t, handler, http.MethodPost, "/api/v1/asks/"+inBrowser+"/resolve", closeOnV1("resolved", nil), "alice"), http.StatusOK)
		requireClosed(t, inBrowser, "resolved", model.Actor{Kind: "user", ID: "alice"})
		// The person scope alone, without approve: closing a request records no review.
		token := mintPersonalToken(t, handler, "alice", actingTokenName, []string{model.ScopePerson})
		byToken := openRequest(t)
		requireTaken(t, "alice's token, naming B, resolving on /api/v2",
			agentRequest(t, handler, http.MethodPut, "/api/v2/asks/"+byToken+"/state", closeOnV2("resolved", other), token.Token), http.StatusOK)
		// Recorded as the session it names, as a close always was: only an edit of another
		// session's ask is recorded as the person.
		requireClosed(t, byToken, "resolved", model.Actor{Kind: "session", ID: closeAuthorityOther})
	})

	t.Run("row 8: a token of another project on a private project answers as an ask nobody has", func(t *testing.T) {
		rig := newPrivateProjectRig(t, testServerOptions{})
		private := createdIssue(t, "file the private project's issue", rig.asPerson(t, http.MethodPost, "/api/v1/issues", map[string]any{
			"project": privateTestProject, "title": "A private project's approval", "spec": "# Spec\n\nA passage.", "force": true,
		}))
		requested := map[string]string{}
		for _, version := range []string{"v1", "v2"} {
			document := createIssueDocument(t, rig.handler, private.Key, "request-"+version+".md", "# Request\n\nA passage the person approves.\n")
			requested[version] = requestApproval(t, rig.handler, document.ID).ID
		}
		rig.makePrivate(t)
		missing := uuid.NewString()
		resolve := func(askID string) func() *httptest.ResponseRecorder {
			return func() *httptest.ResponseRecorder {
				return rig.send(t, scopedToken, http.MethodPost, "/api/v1/asks/"+askID+"/resolve", closeOnV1("resolved", nil))
			}
		}
		retract := func(askID string) func() *httptest.ResponseRecorder {
			return func() *httptest.ResponseRecorder {
				return rig.send(t, scopedToken, http.MethodPut, "/api/v2/asks/"+askID+"/state", closeOnV2("retracted", nil))
			}
		}
		rig.refusedAsMissing(t, []string{private.Key}, http.StatusForbidden, apicode.ProjectScope.V1Name(), requested["v1"], missing,
			resolve(requested["v1"]), resolve(missing))
		rig.refusedAsMissing(t, []string{private.Key}, http.StatusForbidden, apicode.ProjectScope.Name(), requested["v2"], missing,
			retract(requested["v2"]), retract(missing))
		for version, askID := range requested {
			requireAskState(t, rig.database, "the "+version+" request after the other project's close", askID, "open")
		}
	})

	t.Run("row 8: a token of another project on a public project is the session rule's NOT_AUTHOR", func(t *testing.T) {
		rig := newBrokerTokenRig(t)
		caller := newBrokerCaller(t)
		const token = "a-token-naming-another-project"
		rig.broker.Says(token, liveNamedToken(caller.jkt))
		if created := rig.asPerson(t, http.MethodPost, "/api/v1/projects", map[string]any{"key": brokerTestProject, "name": "Broker"}); created.Code != http.StatusCreated {
			t.Fatalf("create the token's own project: status=%d body=%s", created.Code, created.Body.String())
		}
		public := createInteractionIssue(t, rig.handler, "OTH", "Another project's approval", "A spec")
		for index, attempt := range []struct {
			name string
			send func(askID string) *httptest.ResponseRecorder
		}{
			{"resolve on /api/v1", func(askID string) *httptest.ResponseRecorder {
				return rig.serve(caller.presenting(t, http.MethodPost, "/api/v1/asks/"+askID+"/resolve", token, closeOnV1("resolved", nil)))
			}},
			{"retraction on /api/v2", func(askID string) *httptest.ResponseRecorder {
				return rig.serve(caller.presenting(t, http.MethodPut, "/api/v2/asks/"+askID+"/state", token, closeOnV2("retracted", nil)))
			}},
		} {
			document := createIssueDocument(t, rig.handler, public.Key, fmt.Sprintf("request-%d.md", index), "# Request\n\nA passage the person approves.\n")
			askID := requestApproval(t, rig.handler, document.ID).ID
			requireRefused(t, attempt.send(askID), http.StatusForbidden, apicode.NotAuthor.Name())
			requireAskState(t, rig.database, "the request after the other project's "+attempt.name, askID, "open")
		}
	})

	t.Run("row 9: a request A retracted is ASK_RESOLVED to B, not NOT_AUTHOR", func(t *testing.T) {
		askID := openRequest(t)
		requireTaken(t, "A's retraction", onV1(askID, closeOnV1("retracted", sessionActor())), http.StatusOK)
		requireRefused(t, onV1(askID, closeOnV1("resolved", other)), http.StatusConflict, apicode.AskResolved.V1Name())
		requireRefused(t, onV2(askID, closeOnV2("retracted", other)), http.StatusConflict, apicode.AskResolved.Name())
		requireClosed(t, askID, "retracted", asker)
	})

	t.Run("row 10: B closes a question that is no approval request, as before", func(t *testing.T) {
		resolved := openAskAs(t, handler, issue.Key, closeAuthorityAsker, "Which transport, resolved by another session?")
		requireTaken(t, "B's resolve of A's question on /api/v1", onV1(resolved, closeOnV1("resolved", other)), http.StatusOK)
		requireClosed(t, resolved, "resolved", model.Actor{Kind: "session", ID: closeAuthorityOther})
		retracted := openAskAs(t, handler, issue.Key, closeAuthorityAsker, "Which transport, retracted by another session?")
		requireTaken(t, "B's retraction of A's question on /api/v2", onV2(retracted, closeOnV2("retracted", other)), http.StatusOK)
		requireClosed(t, retracted, "retracted", model.Actor{Kind: "session", ID: closeAuthorityOther})
	})

	t.Run("row 11: the v2 route row declares NOT_AUTHOR", func(t *testing.T) {
		const route = "PUT /api/v2/asks/{id}/state"
		mounted := false
		for _, served := range (&server{deps: Deps{TestHooksEnabled: true}}).routes() {
			if served.Version != apiV2 || served.Method+" "+served.Pattern != route {
				continue
			}
			mounted = true
			if !slices.Contains(served.Refusals, notAuthorRefusal) {
				t.Errorf("%s declares no %s, which it answers another session's close of an approval request", route, notAuthorRefusal.Code)
			}
		}
		if !mounted {
			t.Fatalf("the table serves no %s", route)
		}
	})
}
