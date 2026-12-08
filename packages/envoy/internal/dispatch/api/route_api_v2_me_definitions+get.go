package api

import (
	"net/http"
)

var _ = declareRow(func(s *server) routeRow {
	return routeRow{
		Method: http.MethodGet, Pattern: "/me/definitions", Auth: authAny,
		Read: readNoHistory, // Pages the caller's definitions rows.
		Description: "The caller's own definitions (POST /definitions), one page of them, the newest first: {items, total, " +
			"limit, offset}, items limit definitions (1 to 200, default 50) from offset, and total how many the caller has; " +
			"no other person's. It needs the person scope.",
		Handler:  s.listMyDefinitions,
		Resource: "definitions", Kind: kindCollection,
		Query:       myDefinitionsQuery{},
		Shape:       routeShape{Status: http.StatusOK, Response: page[definitionRead]{}},
		OAuthScopes: v2PersonScope,
		Refusals:    listRefusals(actingSessionMismatchRefusal),
	}
})
