package api

import (
	"fmt"
	"net/http"

	"github.com/sjawhar/envoy/internal/dispatch/api/apicode"
)

var _ = declareRow(func(s *server) routeRow {
	return routeRow{
		Method: http.MethodPut, Pattern: "/issues/{key}/role-holder-session-set", Auth: authAny, Versions: onlyV2,
		Description: fmt.Sprintf("Publish the session that holds each role of this issue by session, two "+
			"sessions of one role among them, a bearer naming its session in actor: role one of architect, planner, "+
			"implementer, tester, reviewer and merger or a role the deployment defines (a name of the role grammar, "+
			"^[a-z][a-z0-9-]{0,31}$, other than controller), session a session id of at most %d bytes, claim the "+
			"Legion claim token of an agent of the issue it holds the role by (named at most once, left out for a "+
			"holder with none) and works_step whether that claim works the role's step, or [] for an issue where no "+
			"session holds a role. This is the whole set with each holder's claim; the one-session-per-role "+
			"/api/v2/issues/{key}/role-holder-set and /api/v1/issues/{key}/role-holders answer the fold of it, the "+
			"holder whose claim works the role's step, else the newest, with no claim. legion-daemon:<project> is "+
			"the session the Legion daemon of the issue's project writes as, <project> the key up to its first -. "+
			"With DISPATCH_LEGION_STATUS_SCOPE on, only a Legion daemon's own broker token publishes: a credential "+
			"that holds legion-status and proves session legion-daemon:<project>, or one that holds legion-status, "+
			"proves session legion-daemon:<P> of another project's daemon and names that project P. Every other "+
			"credential is 403 ROLE_HOLDER_FORBIDDEN, the shared token whose actor names that session included. With "+
			"it off, the actor must be session legion-daemon:<project>, or session legion-daemon:<P> of another "+
			"project's daemon whose broker token holds legion-status, names P and proves that session, and any other "+
			"actor is 403 ROLE_HOLDER_FORBIDDEN; a bearer caller names its own session, so a caller whose credential "+
			"proves no session and acts for no person, such as the shared token, can name the session of the issue's "+
			"project's daemon, and a credential that acts for a person, a sign-in, a personal agent token or a "+
			"broker token that holds person, is 403 ROLE_HOLDER_FORBIDDEN whatever session it names, as is a broker "+
			"token that proves the session of the issue's project's daemon and holds no legion-status. While the "+
			"project's proven_sessions is on (PATCH /api/v2/projects/{key}), the route takes a write only on a "+
			"credential that proves that session, a broker token of it, and any other is 403 ROLE_HOLDER_NOT_PROVEN, "+
			"after the 400 refusals below. Every write the route takes marks the issue's project, an empty set included, and from then on a "+
			"write of the spec or the Verification document of an issue of the project that Legion runs needs a "+
			"person or an architect of the issue or of an issue above it (403 DOCUMENT_WRITER_NOT_ARCHITECT). The "+
			"body is the issue's whole set by session and replaces the stored set under the issue's owner lock, so a "+
			"session that it does not name holds no role of the issue, two writes at once store the set of the one "+
			"that finishes last, and a pair that did not change keeps its recorded_at. A write that changes the fold "+
			"appends one issue event, issue.role_holders_changed, in the fold's one-session-per-role shape; a write "+
			"that keeps every fold pair appends nothing. The event is quiet and notifies nobody, and the write takes "+
			"a closed issue. Answers 200 the stored set by session, %s, each {role, session, claim, works_step, "+
			"recorded_at} ordered by role then session; a body naming the stored set already, in any order, on a "+
			"project a write has marked, whose fold already records what this write's credential would record and "+
			"matches the fold of that set, "+
			"answers that set and writes nothing. A body without holders, a session that is not a session id or is "+
			"over %d bytes, a session or a claim named twice, a claim that is not of the issue, an empty session "+
			"and works_step with no claim are each 400 INVALID_ROLE_HOLDER, and nothing is stored. The session of an ended claim keeps "+
			"its role until the daemon's next publication lands, and its process can still run in that window. 404 "+
			"ISSUE_NOT_FOUND for an issue that does not exist.", maxRoleHolderSessionBytes, issueRoleHoldersText, maxRoleHolderSessionBytes),
		Handler:  s.putIssueRoleHolderSessionSet,
		Resource: "role-holder-session-set", Kind: kindSingleton,
		Body:  requestBody{Kind: bodyJSON, Type: issueRoleHolderSetInput{}},
		Shape: routeShape{Status: http.StatusOK, Response: issueRoleHolderSet{}},
		Scope: scopeProject, ProjectOf: projectPathIssue,
		Refusals: []apicode.Refusal{
			undeclaredKeyRefusal, issueMissingRefusal,
			{Condition: apicode.RoleHolderNotTheDaemon, Code: apicode.RoleHolderForbidden},
			{Condition: apicode.RoleHoldersInvalid, Code: apicode.InvalidRoleHolder},
			{Condition: apicode.RoleHolderSessionUnproven, Code: apicode.RoleHolderNotProven},
		},
	}
})
