package api

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

// Both versions' edit routes run the one edit (applyEdits) and answer its refusals through one
// writer (writeHandlerError), so POST /api/v2/artifacts/{id}/edits answers the doc-edit refusals
// as POST /api/v1/artifacts/{id}/edits does: a find across a link's edge is
// 400 FIND_CROSSES_SPAN, an insert a requirement cannot hold is 400 INSERT_DOES_NOT_FIT, and a
// marker delete guarded on its item's paragraph alone is 409 PRECONDITION_FAILED whose
// unguarded_blocks names the nested list the delete would remove, at the token it carries now.
// Each refusal leaves the document as it was.
func TestBothVersionsOfTheEditRouteAnswerTheEditRefusalsAlike(t *testing.T) {
	t.Parallel()
	for _, version := range []string{"/api/v1", "/api/v2"} {
		t.Run(version, func(t *testing.T) {
			handler, _, _ := preconditionTestHandler(t)
			edit := func(artifactID string, body map[string]any) *httptest.ResponseRecorder {
				t.Helper()
				return dispatchRequest(t, handler, http.MethodPost, version+"/artifacts/"+artifactID+"/edits", body, "alice")
			}
			refused := func(name, artifactID string, body map[string]any, status int, code string) {
				t.Helper()
				before := readDocumentPrecondition(t, handler, artifactID).Markdown
				response := edit(artifactID, body)
				if got := decodeBody[struct {
					Code string `json:"code"`
				}](t, response).Code; response.Code != status || got != code {
					t.Fatalf("%s: status=%d body=%s, want %d %s", name, response.Code, response.Body.String(), status, code)
				}
				if after := readDocumentPrecondition(t, handler, artifactID).Markdown; after != before {
					t.Fatalf("%s: document after the refusal = %q, want %q unchanged", name, after, before)
				}
			}

			link := createInteractionIssue(t, handler, "LINK", "Link edge", "Sami wrote [this](https://example.com/Sami) today.\n")
			refused("a find across a link's edge", link.PrimaryArtifactID, map[string]any{
				"ops": []map[string]any{{"op": "replace", "find": "wrote this", "with": "wrote that"}},
			}, http.StatusBadRequest, "FIND_CROSSES_SPAN")

			typed := createInteractionIssue(t, handler, "TYPED", "Typed insert", typedInsertSpec)
			refused("a heading inserted in a requirement", typed.PrimaryArtifactID, map[string]any{
				"ops": []map[string]any{{
					"op": "insert", "after": "block:" + paragraphIDOf(t, handler, typed.PrimaryArtifactID, "The read succeeds."), "markdown": "## Latency",
				}},
			}, http.StatusBadRequest, "INSERT_DOES_NOT_FIT")

			list := createInteractionIssue(t, handler, "LIST", "Marker delete guard", "- Parent\n  - Child\n- Other\n")
			artifact := list.PrimaryArtifactID
			before := readDocumentPrecondition(t, handler, artifact)
			parent := listedBlock(t, handler, artifact, "paragraph", "Parent")
			nested := listedBlock(t, handler, artifact, "bullet_list", "- Child")
			response := edit(artifact, map[string]any{
				"ops":          []map[string]string{{"op": "delete", "find": "- Parent"}},
				"precondition": map[string]any{"blocks": []map[string]string{{"id": parent.ID, "token": parent.Token}}},
			})
			if !refusedUnguarded(t, response, before.Token, nested) {
				t.Fatalf("a marker delete guarded on the item's paragraph alone: status=%d body=%s, want 409 PRECONDITION_FAILED naming the nested list %s at its token %s",
					response.Code, response.Body.String(), nested.ID, nested.Token)
			}
			if after := readDocumentPrecondition(t, handler, artifact).Markdown; after != before.Markdown {
				t.Fatalf("document after the refused delete = %q, want %q unchanged", after, before.Markdown)
			}
		})
	}
}
