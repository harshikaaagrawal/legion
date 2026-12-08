package api

import (
	"net/http"
	"net/url"
	"testing"

	"github.com/google/uuid"

	"github.com/sjawhar/envoy/internal/dispatch/api/apicode"
)

func init() { addTourSteps("rewrite-define", rewriteDefineTourSteps) }

// rewriteDefineTourSteps are the route tour's steps of a person's Rewrite and Define and of the
// reader's words: a Rewrite of an ask, a Define of words in an ask, the read of one definition and
// of the caller's definitions, and the read of a reader's words. A repeat of the Rewrite under its
// Idempotency-Key is answered the first answer and starts no second run, and a repeat of the
// Define the stored definition, with no second model call: the replays subtest holds both, by the
// answer and by the events.
func rewriteDefineTourSteps() []tourStep {
	alice := tourPerson("alice")
	return []tourStep{
		{
			Method: http.MethodPost, Pattern: "/asks/{id}/rewrites", Status: http.StatusAccepted,
			Setup: func(t *testing.T, tour *routeTour) tourRequest {
				return tourRequest{Path: map[string]string{"id": tour.ask(t, tour.issue(t))}, As: alice}
			},
			Missing: []tourMissing{{Param: "id", Value: uuid.NewString(), Code: apicode.NotFound}},
		},
		{
			Method: http.MethodPost, Pattern: "/definitions", Status: http.StatusCreated,
			Setup: func(t *testing.T, tour *routeTour) tourRequest {
				return tourRequest{Body: map[string]any{"ask_id": tour.ask(t, tour.issue(t)), "words": []string{"tour"}}, As: alice}
			},
		},
		{
			Method: http.MethodGet, Pattern: "/definitions/{id}", Status: http.StatusOK,
			Setup: func(t *testing.T, tour *routeTour) tourRequest {
				return tourRequest{Path: map[string]string{"id": tour.definition(t)}, As: alice}
			},
			Missing: []tourMissing{{Param: "id", Value: uuid.NewString(), Code: apicode.DefinitionNotFound}},
		},
		{
			Method: http.MethodGet, Pattern: "/me/definitions", Status: http.StatusOK,
			Setup: func(t *testing.T, tour *routeTour) tourRequest {
				tour.definition(t)
				return tourRequest{As: alice}
			},
		},
		{
			Method: http.MethodGet, Pattern: "/words", Status: http.StatusOK,
			Setup: func(t *testing.T, tour *routeTour) tourRequest {
				tour.definition(t)
				return tourRequest{Query: url.Values{"reader": {"alice"}}, As: alice}
			},
		},
	}
}

// definition is alice's Define of `tour` in an ask of the tour's own, answering the definition's
// id.
func (tour *routeTour) definition(t *testing.T) string {
	t.Helper()
	created := dispatchRequest(t, tour.handler, http.MethodPost, "/api/v1/definitions", map[string]any{
		"ask_id": tour.ask(t, tour.issue(t)), "words": []string{"tour"},
	}, "alice")
	if created.Code != http.StatusCreated {
		t.Fatalf("define the tour's words: %d %s", created.Code, created.Body.String())
	}
	return decodeBody[struct {
		ID string `json:"id"`
	}](t, created).ID
}
