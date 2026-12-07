package api

import (
	"net/http"

	"github.com/sjawhar/envoy/internal/dispatch/api/apicode"
)

var _ = declareRow(func(s *server) routeRow {
	return routeRow{
		Method: http.MethodPost, Pattern: "/agents/{session_id}/interrupts", Auth: authAny,
		Description: "Stop the turn named by turn_id under the same caller rules as sending the session a message. " +
			"Answers 200 with the turn_id and outcome. A stopped answer includes withdrawn, the IDs of the recorded " +
			"withdrawals, possibly empty. A cannot_stop answer includes the session's reason. A session with no " +
			"responder, a timed-out answer or an invalid answer is 409 AGENT_NO_ANSWER with cause no_responder, " +
			"timeout or unreadable, respectively. On timeout, the turn may still stop. While serving, Dispatch " +
			"accepts valid late answers for up to one minute after the timeout and records their withdrawals. " +
			"Shutdown cancels late collection and recording. A relay failure is 503 STREAM_UNAVAILABLE.",
		Handler:  s.createAgentInterrupt,
		Resource: "interrupts", Kind: kindCollection,
		Body: requestBody{Kind: bodyJSON, Type: agentInterruptInput{}},
		Shape: routeShape{
			Status: http.StatusOK, Response: agentInterruptResponse{},
			Refusals: []routeAnswer{{Status: http.StatusConflict, Body: agentInterruptNoAnswerResponse{}}},
		},
		OAuthScopes: v2PersonScope,
		Scope:       scopeSession, SessionPath: "session_id",
		Refusals: []apicode.Refusal{
			undeclaredKeyRefusal,
			{Condition: apicode.InterruptSessionNotUUID, Code: apicode.SessionIDInput},
			{Condition: apicode.InterruptTurnInvalid, Code: apicode.InterruptInput},
			{Condition: apicode.InterruptUnanswered, Code: apicode.AgentNoAnswer},
			{Condition: apicode.InterruptUnavailable, Code: apicode.StreamUnavailable},
		},
	}
})
