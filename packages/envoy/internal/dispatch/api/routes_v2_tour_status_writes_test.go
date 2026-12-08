package api

import (
	"net/http"
	"testing"

	"github.com/google/uuid"

	"github.com/sjawhar/envoy/internal/dispatch/api/apicode"
)

func init() { addTourSteps("status-writes", statusWritesTourSteps) }

// statusWritesTourSteps are the route tour's steps of the marked status write: a person's move of
// a new issue to todo, fenced at the sequence the issue stands at, under a UUID of the step's own.
func statusWritesTourSteps() []tourStep {
	return []tourStep{{
		Method: http.MethodPost, Pattern: "/issues/{key}/status-writes", Status: http.StatusOK,
		Setup: func(t *testing.T, tour *routeTour) tourRequest {
			issue := tour.issue(t)
			return tourRequest{Path: map[string]string{"key": issue.Key}, Body: map[string]any{
				"status": "todo", "expected_sequence": readMarkedIssueState(t, tour.database, issue.Key).lastSeq,
				"write_id": uuid.NewString(),
			}, As: tourPerson("alice")}
		},
		Missing: []tourMissing{{Param: "key", Value: "NOPE-404", Code: apicode.IssueNotFound}},
	}}
}
