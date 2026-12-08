package api

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/asof"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/sessionanswers"
	"github.com/sjawhar/envoy/internal/dispatch/store"
)

const waitingForCost = "/cost is still running: it waits for the turn this session is in, or for an answer at the session's own terminal. Its output follows in another reply."

type commandReplyFixture struct {
	t       *testing.T
	handler http.Handler
	db      *store.Store
	version int
}

func newCommandReplyFixture(t *testing.T, version int) commandReplyFixture {
	t.Helper()
	listener := newRoleRouteListener(t)
	listener.replace("s1", "s2")
	handler, db := newTargetedMessageHandler(t, listener.server.URL)
	return commandReplyFixture{t, handler, db, version}
}

func (f commandReplyFixture) send(body, mode string, accept bool) model.Message {
	f.t.Helper()
	created := postAgentMessage(f.t, f.handler, "s1", map[string]any{"body": body, "delivery": mode}, "alice")
	if created.Code != http.StatusCreated {
		f.t.Fatalf("send: status=%d body=%s", created.Code, created.Body.String())
	}
	message := decodeBody[model.Message](f.t, created)
	if accept {
		if response := acceptDelivery(f.t, f.handler, message.ID, 1, "s1"); response.Code != http.StatusOK {
			f.t.Fatalf("accept: status=%d body=%s", response.Code, response.Body.String())
		}
	}
	return message
}

func (f commandReplyFixture) reply(id string, attempt int, session string, followUp bool, input map[string]any) *httptest.ResponseRecorder {
	f.t.Helper()
	path := "/api/v1/messages/" + id + "/reply"
	if f.version == 2 {
		path = "/api/v2/messages/" + id + "/replies"
	}
	if followUp {
		path += "?follow_up=true"
	}
	input["attempt"] = attempt
	input["actor"] = model.Actor{Kind: "session", ID: session}
	return bearerRequest(f.t, f.handler, http.MethodPost, path, input)
}

func (f commandReplyFixture) body(id, body, outcome string, followUp bool, status int) model.Message {
	f.t.Helper()
	input := map[string]any{"body": body}
	if outcome != "" {
		input["command_outcome"] = outcome
	}
	response := f.reply(id, 1, "s1", followUp, input)
	if response.Code != status {
		f.t.Fatalf("reply: status=%d body=%s, want %d", response.Code, response.Body.String(), status)
	}
	return decodeBody[model.Message](f.t, response)
}

func (f commandReplyFixture) fail(id, message, outcome string) model.MessageDelivery {
	f.t.Helper()
	response := f.reply(id, 1, "s1", false, map[string]any{"error": message, "command_outcome": outcome})
	if response.Code != http.StatusOK {
		f.t.Fatalf("error reply: status=%d body=%s", response.Code, response.Body.String())
	}
	receipt := decodeBody[model.MessageDelivery](f.t, response)
	if receipt.State != "failed" || receipt.Error == nil || *receipt.Error != message {
		f.t.Fatalf("error reply: got %+v, want a failed receipt with error %q", receipt, message)
	}
	return receipt
}

func requireCommandAnswer(t *testing.T, items []model.SessionAnswer, message model.Message, want model.SessionAnswerCommandOutcome) {
	t.Helper()
	for _, item := range items {
		if item.ID == message.ID {
			if item.CommandOutcome != want || item.Text != message.Body {
				t.Fatalf("answer for %s: text=%q outcome=%q, want %q and %q", message.ID, item.Text, item.CommandOutcome, message.Body, want)
			}
			return
		}
	}
	t.Fatalf("no answer for %s in %+v", message.ID, items)
}

func (f commandReplyFixture) answers() []model.SessionAnswer {
	f.t.Helper()
	response := dispatchRequest(f.t, f.handler, http.MethodGet, fmt.Sprintf("/api/v%d/agents/s1/answers?command_outcomes=true", f.version), nil, "alice")
	if response.Code != http.StatusOK {
		f.t.Fatalf("answers: status=%d body=%s", response.Code, response.Body.String())
	}
	return decodeBody[model.SessionAnswersResponse](f.t, response).Items
}

func TestCommandReplyRecordsTerminalMetadata(t *testing.T) {
	t.Parallel()
	for _, version := range []int{1, 2} {
		t.Run(fmt.Sprintf("v%d", version), func(t *testing.T) {
			f := newCommandReplyFixture(t, version)
			refused := f.send("/new", "steer", true)
			const refusal = "/new ran in this session and printed nothing."
			if reply := f.body(refused.ID, refusal, "refused", false, http.StatusCreated); reply.Body != refusal {
				t.Fatalf("reply body was changed: %q", reply.Body)
			}
			stopped := f.send("!echo hello", "steer", true)
			failure := f.fail(stopped.ID, "Canceled before handoff.", "not_sent")
			f.fail(stopped.ID, *failure.Error, "ran") // A repeated failed receipt does not replace the fact.

			deferred := f.send("/cost", "steer", true)
			waiting := f.body(deferred.ID, waitingForCost, "", false, http.StatusCreated)
			f.body(deferred.ID, "An attempted retry.", "refused", false, http.StatusOK)
			const ordinary = "I can explain the output later."
			f.body(deferred.ID, ordinary, "", true, http.StatusCreated)
			f.body(deferred.ID, ordinary, "refused", true, http.StatusOK)
			requireCommandAnswer(t, f.answers(), deferred, "not_known")

			const output = "123 tokens; 0 errors."
			terminal := f.body(deferred.ID, output, "ran", true, http.StatusCreated)
			if terminal.Body != output || terminal.InReplyTo == nil || *terminal.InReplyTo != waiting.ID {
				t.Fatalf("terminal reply = %+v, want unchanged output under %s", terminal, waiting.ID)
			}
			f.body(deferred.ID, output, "refused", true, http.StatusOK)
			f.body(deferred.ID, "An ordinary follow-up.", "", true, http.StatusCreated)
			f.body(deferred.ID, "A second claimed result.", "not_sent", true, http.StatusCreated)

			items := f.answers()
			requireCommandAnswer(t, items, refused, "refused")
			requireCommandAnswer(t, items, stopped, "not_sent")
			requireCommandAnswer(t, items, deferred, "ran")

			for _, mode := range []string{"steer", "aside"} {
				for _, tc := range []struct {
					name, body string
				}{
					{"bare slash", "/"},
					{"slash before words", "/ reply with one word"},
					{"slash before whitespace", "/ \t\r\n\u00a0\ufeff"},
					{"bare bang", "!"},
					{"bang before whitespace", "! \t\r\n\u00a0\ufeff"},
				} {
					t.Run("nameless/"+mode+"/"+tc.name, func(t *testing.T) {
						command := f.send(tc.body, mode, true)
						const result = "A reported refusal."
						if reply := f.body(command.ID, result, "refused", false, http.StatusCreated); reply.Body != result {
							t.Fatalf("reply body was changed: %q", reply.Body)
						}
						requireCommandAnswer(t, f.answers(), command, "refused")
					})
				}
			}
		})
	}
}

func TestCommandReplyOnlyTheAcceptedOriginalSessionMayReportAnOutcome(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		version int
		mode    string
	}{
		{1, "steer"}, {1, "aside"}, {2, "steer"}, {2, "aside"},
	} {
		t.Run(fmt.Sprintf("v%d/%s", tc.version, tc.mode), func(t *testing.T) {
			f := newCommandReplyFixture(t, tc.version)
			refuse := func(id string, attempt int, session, outcome string, followUp bool, status int, code string) {
				t.Helper()
				response := f.reply(id, attempt, session, followUp, map[string]any{"body": "A reported result.", "command_outcome": outcome})
				if response.Code != status || responseCode(t, response) != code {
					t.Fatalf("reply from %s to attempt %d: status=%d body=%s, want %d %s", session, attempt, response.Code, response.Body.String(), status, code)
				}
			}
			for _, tc := range []struct {
				body, mode string
				accept     bool
			}{
				{"Please run /cost.", "steer", true},
				{" !\u00a0\t", "steer", true},
				{"/cost", "aside", false},
				{"/cost", "btw", false},
				{"/cost", "steer", false},
			} {
				message := f.send(tc.body, tc.mode, tc.accept)
				refuse(message.ID, 1, "s1", "ran", false, http.StatusForbidden, "REPLY_FORBIDDEN")
				f.body(message.ID, "Ordinary reply is still allowed.", "", false, http.StatusCreated)
			}

			command := f.send("/cost", tc.mode, true)
			for _, invalid := range []string{"", "unknown", "not_known"} {
				refuse(command.ID, 1, "s1", invalid, false, http.StatusBadRequest, "INVALID_MESSAGE")
			}
			retry := retryDelivery(t, f.handler, command.ID, "steer", "alice")
			if retry.Code != http.StatusCreated || decodeBody[model.MessageDelivery](t, retry).Attempt != 2 {
				t.Fatalf("retry: status=%d body=%s, want attempt 2", retry.Code, retry.Body.String())
			}
			refuse(command.ID, 2, "s1", "ran", false, http.StatusForbidden, "REPLY_FORBIDDEN")
			refuse(command.ID, 1, "s2", "ran", false, http.StatusForbidden, "REPLY_FORBIDDEN")
			// The listener does allow this successor's ordinary reply. That reply cannot
			// start a command-outcome thread even if the original session comes back.
			if ordinary := f.reply(command.ID, 1, "s2", false, map[string]any{"body": "A plain reply from the successor."}); ordinary.Code != http.StatusCreated {
				t.Fatalf("successor's plain reply: status=%d body=%s", ordinary.Code, ordinary.Body.String())
			}
			refuse(command.ID, 1, "s1", "ran", true, http.StatusForbidden, "REPLY_FORBIDDEN")
			requireCommandAnswer(t, f.answers(), command, "not_known")
		})
	}
}

func TestCommandReplyOutcomeAppearsAtItsSettlementCut(t *testing.T) {
	t.Parallel()
	f := newCommandReplyFixture(t, 1)
	deferred := f.send("/cost", "aside", true)
	stopped := f.send("!echo hello", "aside", true)
	f.body(deferred.ID, waitingForCost, "", false, http.StatusCreated)
	cut := func() time.Time {
		t.Helper()
		var at time.Time
		if err := f.db.Pool.QueryRow(t.Context(), `select clock_timestamp()`).Scan(&at); err != nil {
			t.Fatal(err)
		}
		return at
	}
	before := cut()
	f.body(deferred.ID, "123 tokens; 0 errors.", "ran", true, http.StatusCreated)
	f.fail(stopped.ID, "Canceled before handoff.", "not_sent")
	after := cut()

	for _, tc := range []struct {
		at                time.Time
		deferred, stopped model.SessionAnswerCommandOutcome
	}{
		{before, "not_known", "not_known"},
		{after, "ran", "not_sent"},
	} {
		items, err := sessionanswers.List(asof.WithCut(t.Context(), asof.CutAt(tc.at)), f.db.Pool, "s1", before.Add(-time.Hour), true)
		if err != nil {
			t.Fatalf("answers at %s: %v", tc.at, err)
		}
		requireCommandAnswer(t, items, deferred, tc.deferred)
		requireCommandAnswer(t, items, stopped, tc.stopped)
		legacy, err := sessionanswers.List(asof.WithCut(t.Context(), asof.CutAt(tc.at)), f.db.Pool, "s1", before.Add(-time.Hour), false)
		if err != nil {
			t.Fatalf("legacy answers at %s: %v", tc.at, err)
		}
		requireCommandAnswer(t, legacy, deferred, tc.deferred)
		if tc.stopped == "not_known" {
			requireCommandAnswer(t, legacy, stopped, tc.stopped)
		} else {
			for _, item := range legacy {
				if item.ID == stopped.ID {
					t.Fatalf("legacy answers at %s include a failed-only command: %+v", tc.at, item)
				}
			}
		}
	}
}

func TestCommandAnswersRequireCapabilityForFailedReceipts(t *testing.T) {
	t.Parallel()
	for _, version := range []int{1, 2} {
		t.Run(fmt.Sprintf("v%d", version), func(t *testing.T) {
			f := newCommandReplyFixture(t, version)
			ordinary := f.send("Please wait.", "steer", true)
			sent := f.send("/cost", "aside", true)
			failed := f.send("/new", "aside", true)
			f.fail(failed.ID, "Canceled before handoff.", "not_sent")
			stopped := f.send("/compact", "steer", true)
			if response := f.reply(stopped.ID, 1, "s1", false, map[string]any{
				"error": "The message was not sent: this session closed before the command ran.",
			}); response.Code != http.StatusOK {
				t.Fatalf("stopped command: status=%d body=%s", response.Code, response.Body.String())
			}
			read := func(query string) model.SessionAnswersResponse {
				t.Helper()
				response := dispatchRequest(t, f.handler, http.MethodGet,
					fmt.Sprintf("/api/v%d/agents/s1/answers%s", version, query), nil, "alice")
				if response.Code != http.StatusOK {
					t.Fatalf("answers %s: status=%d body=%s", query, response.Code, response.Body.String())
				}
				return decodeBody[model.SessionAnswersResponse](t, response)
			}
			for _, query := range []string{"", "?command_outcomes=false"} {
				legacy := read(query)
				if legacy.Total != 2 || len(legacy.Items) != 2 {
					t.Fatalf("legacy answers %s = %+v, want only the two taken messages", query, legacy)
				}
				requireCommandAnswer(t, legacy.Items, ordinary, "")
				requireCommandAnswer(t, legacy.Items, sent, "not_known")
			}
			capable := read("?command_outcomes=true")
			if capable.Total != 4 || len(capable.Items) != 4 {
				t.Fatalf("capable answers = %+v, want all four messages", capable)
			}
			requireCommandAnswer(t, capable.Items, ordinary, "")
			requireCommandAnswer(t, capable.Items, sent, "not_known")
			requireCommandAnswer(t, capable.Items, failed, "not_sent")
			requireCommandAnswer(t, capable.Items, stopped, "not_sent")
			capped := read("?command_outcomes=true&max_chars=1")
			if capped.Total != capable.Total || len(capped.Items) != 1 || capped.Items[0].ID != capable.Items[0].ID {
				t.Fatalf("capped answers = %+v, want the newest item and total %d", capped, capable.Total)
			}
			if version == 2 {
				paged := read("?command_outcomes=true&limit=1&offset=1")
				if paged.Total != capable.Total || len(paged.Items) != 1 || paged.Items[0].ID != capable.Items[1].ID {
					t.Fatalf("paged answers = %+v, want the second item and total %d", paged, capable.Total)
				}
			}
			for _, query := range []string{
				"?command_outcomes=", "?command_outcomes=yes", "?command_outcomes=true&command_outcomes=false",
			} {
				response := dispatchRequest(t, f.handler, http.MethodGet,
					fmt.Sprintf("/api/v%d/agents/s1/answers%s", version, query), nil, "alice")
				if response.Code != http.StatusBadRequest || responseCode(t, response) != "INVALID_QUERY" {
					t.Fatalf("invalid capability %s: status=%d body=%s", query, response.Code, response.Body.String())
				}
			}
		})
	}
}

// A person's command that the session took and never accepted is listed as a command with no
// known outcome whoever asked for the attempt it took: another person's retry or a session's
// bearer retry marks it too, though the accept route refuses to make either the session's turn.
func TestARetryOfAPersonsCommandByAnyoneElseIsListedAsACommand(t *testing.T) {
	t.Parallel()
	for _, version := range []int{1, 2} {
		t.Run(fmt.Sprintf("v%d", version), func(t *testing.T) {
			f := newCommandReplyFixture(t, version)
			for _, tc := range []struct {
				name  string
				retry func(t *testing.T, handler http.Handler, messageID, delivery, by string) *httptest.ResponseRecorder
				by    string
				code  string
			}{
				{"another person's retry", retryDelivery, "bob", "ACCEPT_NOT_REQUESTED_BY_AUTHOR"},
				{"a session's bearer retry", bearerRetryDelivery, "s-other", "ACCEPT_NOT_REQUESTED_BY_PERSON"},
			} {
				message := f.send("/cost", "steer", false)
				retry := tc.retry(t, f.handler, message.ID, "steer", tc.by)
				if retry.Code != http.StatusCreated {
					t.Fatalf("%s: status=%d body=%s", tc.name, retry.Code, retry.Body.String())
				}
				if attempt := decodeBody[model.MessageDelivery](t, retry); attempt.Attempt != 2 || attempt.SessionID != "s1" || !model.DeliveryTaken(attempt.State) {
					t.Fatalf("%s = %+v, want attempt 2 taken by s1", tc.name, attempt)
				}
				refused := acceptDelivery(t, f.handler, message.ID, 2, "s1")
				if refused.Code != http.StatusConflict || responseCode(t, refused) != tc.code {
					t.Fatalf("accept of %s: status=%d body=%s, want 409 %s", tc.name, refused.Code, refused.Body.String(), tc.code)
				}
				requireCommandAnswer(t, f.answers(), message, "not_known")
			}
		})
	}
}
