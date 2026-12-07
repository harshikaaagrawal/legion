package api

import (
	"net/http"

	"github.com/sjawhar/envoy/internal/dispatch/api/apicode"
)

var _ = declareRow(func(s *server) routeRow {
	return routeRow{
		Method: http.MethodGet, Pattern: "/issues/{key}/role-holder-session-set", Auth: authAny, Versions: onlyV2,
		Read: readNoHistory, // Reads the issue's stored by-session role holders.
		Description: "The session that holds each role of this issue by session, as the Legion daemon last " +
			"published it: " + issueRoleHoldersText + ", two sessions of one role among them, each {role, session, " +
			"claim, works_step, recorded_at}, ordered by role then session. The one-session-per-role fold is at GET " +
			"/api/v2/issues/{key}/role-holder-set and GET /api/v1/issues/{key}/role-holders. A closed issue's read " +
			"too. 404 ISSUE_NOT_FOUND for an issue that does not exist.",
		Handler:  s.getIssueRoleHolderSessionSet,
		Resource: "role-holder-session-set", Kind: kindSingleton,
		Shape:    routeShape{Status: http.StatusOK, Response: issueRoleHolderSet{}},
		Refusals: []apicode.Refusal{undeclaredKeyRefusal, issueMissingRefusal},
	}
})
