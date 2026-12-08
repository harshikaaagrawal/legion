package api

import (
	"net/http"

	"github.com/sjawhar/envoy/internal/dispatch/api/apicode"
)

var _ = declareRow(func(s *server) routeRow {
	return routeRow{
		Method: http.MethodGet, Pattern: "/definitions/{id}", Auth: authAny,
		Read: readNoHistory, // Reads one of the caller's definitions rows.
		Description: "One of the caller's own definitions (POST /definitions), the asking session's answer with it once it " +
			"came. Another person's, or none, is 404 DEFINITION_NOT_FOUND. It needs the person scope.",
		Handler:  s.getDefinition,
		Resource: "definitions", Kind: kindItem, Key: "{id}",
		Shape:       routeShape{Status: http.StatusOK, Response: definitionRead{}},
		OAuthScopes: v2PersonScope,
		IDs:         &idRoute{Reason: "a definition's id: a uuid of one person's definition, of no kind a prefix resolves"},
		Refusals:    []apicode.Refusal{undeclaredKeyRefusal, actingSessionMismatchRefusal, definitionMissingRefusal},
	}
})
