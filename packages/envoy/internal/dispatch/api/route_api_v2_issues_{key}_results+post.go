package api

import (
	"net/http"

	"github.com/sjawhar/envoy/internal/dispatch/api/apicode"
)

var _ = declareRow(func(s *server) routeRow {
	return routeRow{
		Method: http.MethodPost, Pattern: "/issues/{key}/results", Auth: authAny, Versions: onlyV2,
		Description: "Record one result of one check, a bearer naming its session in actor. " +
			"{key} is the issue the result is recorded on; check names a check block of its Verification document or " +
			"of one of its ancestors', by block id or, where a block id is not unique in that set, by its canonical " +
			"reference (409 CHECK_AMBIGUOUS); any other is 400 UNKNOWN_CHECK, and a check CI proves 409 " +
			"CHECK_PROVED_BY_CI. role is optional and never stored: the stored role is the role the recording session " +
			"holds on {key}, as the Legion daemon last published it (GET /api/v2/issues/{key}/role-holder-session-set), and " +
			"the empty string for a session that holds none and for a person. While the project of {key} records " +
			"proven sessions (PATCH /api/v2/projects/<project>), a session's role is taken only from a credential " +
			"that proves that session, and a credential that proves no session, such as the shared token, records " +
			"with no role whatever session it names. A role the request names is at most 32 characters of a-z and -, " +
			"verdict pass or fail, commit 40 lowercase " +
			"hex (400 RESULT_INPUT otherwise), and the counts default to 0; a pass counting any failed, skipped or " +
			"excluded case is 400 RESULT_CONTRADICTS. The commit must be held by the repository the check's issue " +
			"resolves to, by the repository of a pull request attributed to the issue (an open or merged head Dispatch " +
			"stores at the commit decides with no read), or by one in which the issue's external links name an open or " +
			"merged GitHub pull request " +
			"(https://github.com/<owner>/<repo>/pull/<n>) and that Dispatch's GitHub App is installed on and can read; " +
			"a record reads at most 10 linked pull requests. A commit no such repository holds is 400 " +
			"RESULT_COMMIT_UNKNOWN, naming the commit, each repository asked and each linked pull request Dispatch " +
			"could not read or set aside. A read of a linked pull request or a linked repository that did not answer " +
			"(a rate limit, a 5xx, a transport failure), where no repository is shown to hold the commit, is 502 " +
			"GITHUB_UNREADABLE naming that repository, and records nothing: record the result again, after the " +
			"Retry-After a rate limit carries. An issue that resolves to no repository takes any commit, and one " +
			"whose repository, or an attributed pull request's repository, Dispatch cannot read takes it unless such a " +
			"linked read did not answer. A result at the commit of a linked or an attributed pull request's repository " +
			"keeps that repository, which GET /api/v2/issues/{key}/checks compares it in. " +
			"A closed issue takes a result only for an after_merge or default_branch check " +
			"(409 ISSUE_CLOSED). A pass of a before_merge check states the negative control that would have caught " +
			"its failure: one whose negative_control is empty or whitespace alone is 400 NEGATIVE_CONTROL_REQUIRED, " +
			"naming the field and the check's block id, asked after the closed-issue refusal; a pass of an " +
			"after_merge or default_branch check and any fail may leave it empty. A check reworded by a document " +
			"version at each of the two attempts this write makes " +
			"is 409 CHECK_CONTENDED with Retry-After: 1, and nothing recorded: read the check and retry. Answers 201, " +
			"line the pull-request body line the result implies, and appends result.recorded on the " +
			"check's issue; the answer carries role_notice where the request named a role, saying which role " +
			"Dispatch recorded instead, and where a session's result is stored with no role, saying why (the " +
			"project's proven-sessions setting where the credential does not prove the session, else that the session " +
			"is not among the role holders the Legion daemon last published) and when a second record helps; " +
			"role_not_taken is the named role where it is not the role stored. 404 ISSUE_NOT_FOUND.",
		Handler:  s.recordIssueResultV2,
		Resource: "results", Kind: kindCollection, Key: "{id}",
		Body:  requestBody{Kind: bodyJSON, Type: checkResultInput{}},
		Shape: routeShape{Status: http.StatusCreated, Response: checkResultRecorded{}},
		Scope: scopeProject, ProjectOf: projectPathIssue,
		Refusals: checkResultRefusals(issueClosedRefusal, apicode.Refusal{Condition: apicode.CheckReworded, Code: apicode.CheckContended}),
	}
})
