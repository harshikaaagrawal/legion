package api

import (
	"fmt"
	"net/http"

	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/model"
)

var _ = declareRoute(routeDecl{
	Method:  http.MethodPost,
	Pattern: "/api/v1/issues",
	Auth:    authAny,
	Description: fmt.Sprintf("Create an issue (native, or from a GitHub owner/repo#n ref); assignee defaults to the creating person, the personal token's owner, the parent's assignee when the parent is of the issue's own project, or the project's default assignee. due_date sets an optional calendar day (YYYY-MM-DD, 0001-01-01 to 9999-12-31, or null; a day in the past is taken; any other value is 400 DUE_DATE_INPUT). Every create names its project, a create from a ref included: external with no project, or an empty one, is 400 INVALID_ISSUE. A title over %d characters is 400 CAP_EXCEEDED. "+
		"A priority of 0 needs the p0 scope or the project's registered controller on its own broker credential. A create that names priority 0 without either authority is 403 OAUTH_SCOPE_REQUIRED naming p0, under a WWW-Authenticate challenge for p0, and writes nothing. A person at a browser holds p0, a personal token holds it only where its maker gave it, a Dispatch sign-in's token only where its person ticked it, and a create that names a priority of 1 to 3 needs no scope; a priority that an issue above the new issue has is none of its own. "+
		"A new issue with no priority of its own takes its parent's resolved_priority: the parent's own priority if set, or the nearest priority above it in any project otherwise. "+
		"A new issue with no priority under a P0 parent needs the p0 scope unless the parent's own architect qualifies or the controller registered for the new issue's project uses its own broker credential. "+
		"The controller's credential must prove the registered session. The parent's architect must be a session in one of the parent's own architect rows of issue_role_session_holders (PUT /api/v2/issues/{key}/role-holder-session-set), in whatever project the parent is. If that project requires proven sessions, the architect's credential must prove that session. "+
		"An architect further above, a holder of another role of the parent and the parent's claim holder do not qualify as the parent's architect. "+
		"Without the p0 scope or either exception, Dispatch returns 403 OAUTH_SCOPE_REQUIRED with a WWW-Authenticate challenge for p0 before the near-copy check and writes nothing. A parent that does not exist, or one of a private project that the credential does not name, gets the normal parent refusal. "+
		"A create with no priority needs no p0 scope if it has no parent or its parent does not resolve to P0. A create from a ref that Dispatch already imported answers that issue and sets no priority. "+
		"advances is the priorities the new issue advances, a list of priority ids: more than %d of them, counted before duplicates are removed, an id no priority carries, and one whose priority is gone are each 400 ADVANCES_INPUT, and the create writes nothing; a create carries no advances_revision and is never refused for one, since the new issue holds no relation yet. With DISPATCH_PARENT_STATUS_RULE on, a parent that the new issue would leave out of line with its children (a done parent) is 409 PARENT_STATUS_CONFLICT {code, error, issues: [{key, title, status, relation}]}, issues naming each issue that holds the rule. When Legion runs the new issue, because it or an issue of its own project above it carries the label legion, a create under a parent by a session that is no person and no architect of the parent or of an issue above it is 403 DOCUMENT_WRITER_NOT_ARCHITECT. A create under a parent of another project is judged as a root of the new issue's own project, which this check does not judge. After the write commits, a related-item check searches the project by meaning and by its rarest words and waits at most 5 seconds; the response's advice.suggestions says whether it found related items (outcome found, none or not_made with the reason in missing), how it searched (search, search_note), the three items most like the new issue, one per owner, with each ask item's answer state, words to search with by hand (search_query), and under force the near copies forced past (title_matches), or the likely duplicate an unforced create was told (likely_duplicate).", contracts.IssueTitleMax, contracts.MaxIssueAdvances),
	Handler:   (*server).createIssue,
	Successor: successorIs(http.MethodPost, "/issues"),
	// The issue create is the one write of a project's own objects whose project its address
	// does not name: createIssue reads it from the body and makes the check itself.
	WriteClass: scopeProjectInBody,
	Shape: routeShape{
		Status: http.StatusCreated, Response: model.Issue{}, Request: createIssueInput{}, Advice: writeAdvice{},
		// A ref whose external issue already has a Dispatch issue answers that issue, 200.
		Also: []routeAnswer{{Status: http.StatusOK, Body: model.Issue{}}},
		// A 409 is a possible duplicate, or, with DISPATCH_PARENT_STATUS_RULE on, a create under a
		// done parent (parent_status_rule.go).
		Refusals: []routeAnswer{
			{Status: http.StatusConflict, Body: issueDuplicateError{}},
			{Status: http.StatusConflict, Body: parentStatusConflictBody{}},
		},
	},
})
