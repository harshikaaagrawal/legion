package api

import (
	"net/http"

	"github.com/sjawhar/envoy/internal/dispatch/api/apicode"
)

var _ = declareRow(func(s *server) routeRow {
	return routeRow{
		Method: http.MethodPost, Pattern: "/asks/{id}/rewrites", Auth: authAny,
		Description: "Rewrite an open question for its reader: answers 202 at once with {ask_id, started, " +
			"rewrite} and rewrites in the background. rewrite is {state, by, at, original, reason?} as every ask read carries " +
			"it: rewriting while the rewrite runs. One rewrite of an ask runs at a time: a request while one runs starts none " +
			"(started false) and gets that run's result. The rewrite reads Dispatch's record and, where the session that asked " +
			"it is running or unresponsive and its host advertises btw, its answer to one side question Dispatch sends it as a " +
			"message on its own conversation, waited for at most 60 s. A rewrite that changes an option's label, their number " +
			"or order, the choice, a short first line, a `Ref: ` line, a picture line, a link or a decision block's option " +
			"line is not applied, nor one written over a wording the asking agent changed meanwhile; the ask then stays as it " +
			"was, and ask.rewrite_failed carries why. An applied rewrite keeps each option's id, and is a quiet ask.edited " +
			"from Dispatch holding the old wording, who asked, and whether the agent's answer was read; ask.rewriting, " +
			"ask.edited and ask.rewrite_failed reach no session as a card. Each request is recorded rewrite_requested. A " +
			"question that is not open is 409 ASK_NOT_OPEN, an approval request 409 ASK_KIND_FIXED, an id no ask has 404 " +
			"NOT_FOUND; it needs the person scope, and with no model group for Rewrite and Define " +
			"(DISPATCH_REWRITE_DEFINE_MODEL_*) it is 503 REWRITE_NO_MODEL. A Dispatch-Test-Model header is 400 " +
			"TEST_MODEL_REFUSED but on a server with its test hooks that lists the model it names (DISPATCH_TEST_MODELS).",
		Handler:  s.rewriteAsk,
		Resource: "rewrites", Kind: kindCollection,
		Shape:       routeShape{Status: http.StatusAccepted, Response: askRewriteAnswer{}},
		OAuthScopes: v2PersonScope,
		Scope:       scopeProject, ProjectOf: projectPathAsk,
		IDs: &idRoute{Kind: "ask", NotFound: apicode.NotFound},
		Refusals: []apicode.Refusal{
			undeclaredKeyRefusal, actingSessionMismatchRefusal, testModelRefusal, rewriteModelRefusal,
			rewriteNotOpenRefusal, rewriteApprovalRefusal,
		},
	}
})
