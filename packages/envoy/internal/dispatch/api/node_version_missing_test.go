package api

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/sjawhar/envoy/internal/dispatch/api/apicode"
	"github.com/sjawhar/envoy/internal/dispatch/api/apitest"
	"github.com/sjawhar/envoy/internal/dispatch/docs"
	"github.com/sjawhar/envoy/internal/dispatch/files"
	"github.com/sjawhar/envoy/internal/dispatch/files/filestest"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/store"
)

// A document can hold a version that stores no Markdown: a Markdown upload under the name of an
// issue's role document that an earlier upload stored as a file or an image makes that artifact
// the document and keeps the file's versions (storeArtifact), and a row can hold neither its
// bytes nor the hash its object is read by. The change set (GET /api/v1/artifacts/{id}/changes and
// GET /api/v2/artifacts/{id}/changes) reads each version's type from its row before it reads its
// text: a version that stores a file is 400 NOT_DOCUMENT naming it, decided from the row with no
// read of the file store, and a row that stores no Markdown, no bytes and no hash answers what GET
// …/versions/{number} answers it. Neither is compared as the empty text; a version recorded as ""
// is. GET …/versions/{number} serves each of these rows as it serves any file's version: its bytes,
// or the refusal of a file whose bytes cannot be had. The upload route refuses a file under a
// role's name, so each test seeds that row by SQL (apitest.SeedRoleDocumentAsFile) and converts it
// through the Markdown upload.

// planFileType is the type the plan stored as a file is seeded under.
const planFileType = "text/plain; charset=utf-8"

// apiRead is one address of a read that both APIs serve: the API, "/api/v1" or "/api/v2", and the
// path with its query.
type apiRead struct {
	api  string
	path string
}

// changesAtBothAPIs is the change set from version from to version to of artifactID at both APIs:
// /api/v1's from and to, then /api/v2's version_from and version_to.
func changesAtBothAPIs(artifactID string, from, to int) []apiRead {
	return []apiRead{
		{api: "/api/v1", path: changesPath(artifactID, from, to)},
		{api: "/api/v2", path: fmt.Sprintf("/api/v2/artifacts/%s/changes?version_from=%d&version_to=%d", artifactID, from, to)},
	}
}

// versionReadsAtBothAPIs is GET of version number of artifactID at both APIs: /api/v1's without
// and with ?blocks=true, then /api/v2's.
func versionReadsAtBothAPIs(artifactID string, number int) []apiRead {
	path := fmt.Sprintf("/artifacts/%s/versions/%d", artifactID, number)
	return []apiRead{
		{api: "/api/v1", path: "/api/v1" + path},
		{api: "/api/v1", path: "/api/v1" + path + "?blocks=true"},
		{api: "/api/v2", path: "/api/v2" + path},
	}
}

// codeAnsweredOn is the status and the name api answers code with.
func codeAnsweredOn(api string, code apicode.Code) (int, string) {
	if api == "/api/v1" {
		return code.V1Status(), code.V1Name()
	}
	return code.Status(), code.Name()
}

// requireRefusedAt holds the answer to read to code under the status and the name its API
// answers it with, its message holding each of naming.
func requireRefusedAt(t *testing.T, handler http.Handler, read apiRead, code apicode.Code, naming ...string) {
	t.Helper()
	response := dispatchRequest(t, handler, http.MethodGet, read.path, nil, "alice")
	status, name := codeAnsweredOn(read.api, code)
	refusal := decodeBody[refusedAnswer](t, response)
	if response.Code != status || refusal.Code != name {
		t.Errorf("GET %s: status=%d body=%s; want %d %s", read.path, response.Code, response.Body.String(), status, name)
		return
	}
	for _, words := range naming {
		if !strings.Contains(refusal.Error, words) {
			t.Errorf("GET %s: answered %d %s %q; want its message to name %q", read.path, response.Code, refusal.Code, refusal.Error, words)
		}
	}
}

// requireChangesRefused holds the change set from version from to version to of artifactID, on
// both APIs, to code, its message holding each of naming.
func requireChangesRefused(t *testing.T, handler http.Handler, artifactID string, from, to int, code apicode.Code, naming ...string) {
	t.Helper()
	for _, read := range changesAtBothAPIs(artifactID, from, to) {
		requireRefusedAt(t, handler, read, code, naming...)
	}
}

// requireChangesAnswered holds the change set from version from to version to of artifactID to
// 200 on both APIs, one body under both naming the document and the two versions, and answers it.
func requireChangesAnswered(t *testing.T, handler http.Handler, artifactID string, from, to int) servedChanges {
	t.Helper()
	var bodies [2]*httptest.ResponseRecorder
	for index, read := range changesAtBothAPIs(artifactID, from, to) {
		response := dispatchRequest(t, handler, http.MethodGet, read.path, nil, "alice")
		if response.Code != http.StatusOK {
			t.Fatalf("GET %s: status=%d body=%s; want 200 and the change set", read.path, response.Code, response.Body.String())
		}
		bodies[index] = response
	}
	if v1, v2 := bodies[0].Body.String(), bodies[1].Body.String(); v1 != v2 {
		t.Fatalf("changes from %d to %d: /api/v2 answered %s, want /api/v1's body %s", from, to, v2, v1)
	}
	changes := decodeBody[servedChanges](t, bodies[0])
	if changes.ArtifactID != artifactID || changes.From != from || changes.To != to {
		t.Fatalf("changes from %d to %d name artifact %q versions %d to %d, want %q", from, to, changes.ArtifactID, changes.From, changes.To, artifactID)
	}
	return changes
}

// requireVersionRefused holds GET of version number of artifactID to v1 on /api/v1, with and
// without ?blocks=true, and to v2 on /api/v2.
func requireVersionRefused(t *testing.T, handler http.Handler, artifactID string, number int, v1, v2 apicode.Code) {
	t.Helper()
	for _, read := range versionReadsAtBothAPIs(artifactID, number) {
		code := v1
		if read.api == "/api/v2" {
			code = v2
		}
		requireRefusedAt(t, handler, read, code)
	}
}

// requireVersionBytes holds GET of version number of artifactID, on both APIs and with ?blocks=true
// on /api/v1, to the file it stores: 200, its bytes under its own type.
func requireVersionBytes(t *testing.T, handler http.Handler, artifactID string, number int, contentType string, content []byte) {
	t.Helper()
	for _, read := range versionReadsAtBothAPIs(artifactID, number) {
		response := dispatchRequest(t, handler, http.MethodGet, read.path, nil, "alice")
		if response.Code != http.StatusOK || response.Header().Get("Content-Type") != contentType || !bytes.Equal(response.Body.Bytes(), content) {
			t.Errorf("GET %s: status=%d Content-Type=%q body=%q; want 200 and the %q bytes %q",
				read.path, response.Code, response.Header().Get("Content-Type"), response.Body.String(), contentType, content)
		}
	}
}

// requireVersionMarkdown checks the stored text on both APIs and the rendered text and blocks
// on /api/v1's ?blocks=true read.
func requireVersionMarkdown(t *testing.T, handler http.Handler, artifactID string, number int, markdown string) {
	t.Helper()
	for _, read := range versionReadsAtBothAPIs(artifactID, number) {
		response := dispatchRequest(t, handler, http.MethodGet, read.path, nil, "alice")
		if response.Code != http.StatusOK || !strings.HasPrefix(response.Header().Get("Content-Type"), "application/json") {
			t.Errorf("GET %s: status=%d Content-Type=%q body=%s; want 200 JSON", read.path, response.Code, response.Header().Get("Content-Type"), response.Body.String())
			continue
		}
		answered := decodeBody[artifactVersionText](t, response)
		want := markdown
		if strings.HasSuffix(read.path, "?blocks=true") {
			rendered, _, err := docs.VersionBlocks(markdown)
			if err != nil {
				t.Fatalf("render the expected version blocks: %v", err)
			}
			want = rendered
			if answered.Blocks == nil {
				t.Errorf("GET %s omitted the version's blocks: %s", read.path, response.Body.String())
			}
		}
		if answered.Markdown != want {
			t.Errorf("GET %s answered the Markdown %q, want %q", read.path, answered.Markdown, want)
		}
	}
}

// requireConvertedPlan holds an upload's answer to that of a Markdown upload under plan.md that
// made plan, the file apitest.SeedRoleDocumentAsFile stored there, the issue's plan document at
// version 2.
func requireConvertedPlan(t *testing.T, converted *httptest.ResponseRecorder, plan string) {
	t.Helper()
	answer := decodeBody[uploadedArtifact](t, converted)
	if converted.Code != http.StatusCreated || answer.Artifact.ID != plan || answer.Artifact.Kind != "doc" ||
		answer.Artifact.Role != model.ArtifactRolePlan || answer.Version.Number != 2 {
		t.Fatalf("a Markdown upload under plan.md onto the plan stored as a file: status=%d body=%s; want 201, %s the issue's plan document at version 2",
			converted.Code, converted.Body.String(), plan)
	}
}

// convertThePlan stores markdown under plan.md on issueKey through /api/v1's JSON upload, which
// makes plan, the file apitest.SeedRoleDocumentAsFile stored there, the issue's plan document at
// version 2.
func convertThePlan(t *testing.T, handler http.Handler, issueKey, plan, markdown string) {
	t.Helper()
	requireConvertedPlan(t, dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues/"+issueKey+"/artifacts", map[string]string{
		"name": "plan.md", "content": markdown, "summary": "The plan as Markdown",
	}, "alice"), plan)
}

// seedPlanNamingItsObject seeds plan.md on issueKey as a file whose version 1 names its object by
// its hash alone, the row an upload wrote where a store held the bytes or backfill-files left once
// it moved them there: content cleared, sha256 kept. Where memory is not nil the object is put in
// it under that hash. It answers the artifact's id.
func seedPlanNamingItsObject(t *testing.T, database *store.Store, memory *filestest.Memory, issueKey string, content []byte) string {
	t.Helper()
	plan := apitest.SeedRoleDocumentAsFile(t, database.Pool, issueKey, "plan.md", "file", planFileType, content)
	seedExec(t, database, "plan.md's version 1 by its hash alone", `
		update artifact_versions set content = null where artifact_id = $1 and number = 1`, plan)
	if memory != nil {
		if err := memory.Put(context.Background(), files.SHA256(content), planFileType, content); err != nil {
			t.Fatalf("put plan.md's object in the store: %v", err)
		}
	}
	return plan
}

// TestVersionChangesRefuseByteEndpointsAfterConversion holds the change set of a plan stored as
// a file that a Markdown upload made the issue's plan: its version 1 holds the file's bytes in its
// row and no Markdown, so 1 to 2 is 400 NOT_DOCUMENT naming version 1, never a change set against
// an empty first version, and 2 to 3, two Markdown versions, is their change set. A number the
// document has no version of is 404 NOT_FOUND, though the other number is that file, and a file
// artifact is 400 NOT_DOCUMENT for the artifact. GET …/versions/{number} answers the file's version
// with its bytes and each Markdown version with its text.
func TestVersionChangesRefuseByteEndpointsAfterConversion(t *testing.T) {
	t.Parallel()
	handler, database, deps := newTestServer(t, testServerOptions{files: filestest.NewMemory()})
	issue := createInteractionIssue(t, handler, "ROLE", "A plan stored as a file", roleDocumentSpec)
	planText := []byte("The plan, typed in an editor and saved as plan.txt.\n")
	plan := apitest.SeedRoleDocumentAsFile(t, database.Pool, issue.Key, "plan.md", "file", planFileType, planText)
	second := "# Plan\n\n## Goal\n\nShip the service.\n"
	convertThePlan(t, handler, issue.Key, plan, second)
	if _, err := (&server{deps: deps}).documentMarkdownAt(t.Context(), plan, 1); err == nil || !strings.Contains(err.Error(), "version 1") {
		t.Errorf("read footnotes' Markdown from the byte version: error=%v; want an error naming version 1", err)
	}
	third := "# Plan\n\n## Goal\n\nShip the service behind a flag.\n\n## Rollout\n\nOne region a day.\n"
	if later := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues/"+issue.Key+"/artifacts", map[string]any{
		"name": "plan.md", "content": third, "precondition": uploadBase(t, handler, plan),
	}, "alice"); later.Code != http.StatusCreated || decodeBody[uploadedArtifact](t, later).Version.Number != 3 {
		t.Fatalf("a later Markdown upload under plan.md: status=%d body=%s; want 201 version 3", later.Code, later.Body.String())
	}

	requireChangesRefused(t, handler, plan, 1, 2, apicode.NotDocument, "version 1", "stores a file")
	requireChanges(t, requireChangesAnswered(t, handler, plan, 2, 3), []servedSection{
		{Heading: "Goal", Occurrence: 0, Change: "changed"},
		{Heading: "Rollout", Occurrence: 0, Change: "added"},
	}, []servedBlockRef{})
	requireVersionBytes(t, handler, plan, 1, planFileType, planText)
	requireVersionMarkdown(t, handler, plan, 2, second)
	requireVersionMarkdown(t, handler, plan, 3, third)

	// A row that holds bytes and no hash is a byte version too, as the later version of a change set.
	seedExec(t, database, "a content-only version 4", `
		insert into artifact_versions (artifact_id, number, content, mime, size, authors)
		select artifact_id, 4, content, mime, size, authors
		from artifact_versions where artifact_id = $1 and number = 1`, plan)
	requireChangesRefused(t, handler, plan, 2, 4, apicode.NotDocument, "version 4", "stores a file")
	requireChangesRefused(t, handler, plan, 1, 4, apicode.NotDocument, "version 1", "stores a file")
	requireVersionBytes(t, handler, plan, 4, planFileType, planText)

	// 9 is no version of the document, and that is the answer whatever version 1 stores.
	requireChangesRefused(t, handler, plan, 1, 9, apicode.NotFound, "the document has no version 9")
	requireVersionRefused(t, handler, plan, 9, apicode.NotFound, apicode.VersionNotFound)

	// A file is no document, whatever its versions hold.
	report := []byte("a report's bytes")
	uploaded := multipartRequest(t, handler, "/api/v1/issues/"+issue.Key+"/artifacts", map[string]string{"name": "report.bin"},
		"report.bin", "application/octet-stream", report, "alice")
	file := decodeBody[uploadedArtifact](t, uploaded)
	if uploaded.Code != http.StatusCreated || file.Artifact.Kind != "file" {
		t.Fatalf("upload report.bin: status=%d body=%s; want 201 a file", uploaded.Code, uploaded.Body.String())
	}
	requireChangesRefused(t, handler, file.Artifact.ID, 1, 2, apicode.NotDocument, "artifact is not a document")
	requireVersionBytes(t, handler, file.Artifact.ID, 1, "application/octet-stream", report)
}

// TestObjectBackedVersionIsNotEmptyMarkdown holds the change set of a plan stored as a file whose
// version 1 names its object by hash alone, which a Markdown upload then made the issue's plan, to
// 400 NOT_DOCUMENT naming version 1 in each state of the object: in the store, missing from it, in
// a store this server is not configured to read, and in a store that fails. The row says the
// version is a file, so the change set reads no store: with the failing store, which fails every
// read, it answers the refusal too. GET …/versions/1 answers what each state serves: the object's
// bytes, 500 FILE_MISSING, the 503 of a store not configured (FILE_STORE_UNAVAILABLE on /api/v1,
// FILE_STORE_UNCONFIGURED on /api/v2), and 502 FILE_STORE_UNAVAILABLE.
func TestObjectBackedVersionIsNotEmptyMarkdown(t *testing.T) {
	t.Parallel()
	planText := []byte("The plan, its bytes in the file store.\n")
	for _, row := range []struct {
		name string
		// store is whether the server has a file store, which holds the object once seeded.
		store bool
		// after changes that store once the plan is a document; nil changes nothing.
		after func(memory *filestest.Memory)
		// read is what GET …/versions/1 answers on both APIs, and the zero Code the object's bytes.
		read apicode.Code
	}{
		{name: "the object is in the store", store: true},
		{
			name: "the object is missing from the store", store: true,
			after: func(memory *filestest.Memory) { memory.Delete(files.SHA256(planText)) },
			read:  apicode.FileMissing,
		},
		{name: "no file store is configured", read: apicode.FileStoreUnconfigured},
		{
			name: "the file store fails", store: true,
			after: func(memory *filestest.Memory) { memory.SetFailure(errors.New("the bucket does not answer")) },
			read:  apicode.FileStoreUnavailable,
		},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			var memory *filestest.Memory
			options := testServerOptions{}
			if row.store {
				memory = filestest.NewMemory()
				options.files = memory
			}
			handler, database, _ := newTestServer(t, options)
			issue := createInteractionIssue(t, handler, "ROLE", "A plan stored in the file store", roleDocumentSpec)
			plan := seedPlanNamingItsObject(t, database, memory, issue.Key, planText)
			second := "# Plan\n\n## Goal\n\nShip the service.\n"
			convertThePlan(t, handler, issue.Key, plan, second)
			if row.after != nil {
				row.after(memory)
			}

			requireChangesRefused(t, handler, plan, 1, 2, apicode.NotDocument, "version 1", "stores a file")
			if row.read.IsZero() {
				requireVersionBytes(t, handler, plan, 1, planFileType, planText)
			} else {
				requireVersionRefused(t, handler, plan, 1, row.read, row.read)
			}
			requireVersionMarkdown(t, handler, plan, 2, second)
		})
	}
}

// TestMissingVersionIsNotEmptyPlan holds the change set of the issue's plan whose version 1
// stores no Markdown, no bytes and no hash, and whose version 2, the Markdown upload that made the
// file the plan, is recorded as "": GET …/versions/1 serves that row as a file whose bytes cannot
// be had, and the change set answers what it answers, on each API: 500 FILE_MISSING with a file
// store, and with none the 503 of a store not configured (FILE_STORE_UNAVAILABLE on /api/v1,
// FILE_STORE_UNCONFIGURED on /api/v2). It is never NOT_DOCUMENT, which would name a type the row
// does not hold, and never a 200 unchanged, which would compare a text no version holds. A number
// the document has no version of is 404 NOT_FOUND first.
func TestMissingVersionIsNotEmptyPlan(t *testing.T) {
	t.Parallel()
	for _, row := range []struct {
		name  string
		store bool
		// read is what GET …/versions/1 answers on both APIs.
		read apicode.Code
	}{
		{name: "with a file store", store: true, read: apicode.FileMissing},
		{name: "with no file store", read: apicode.FileStoreUnconfigured},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			options := testServerOptions{}
			if row.store {
				options.files = filestest.NewMemory()
			}
			handler, database, _ := newTestServer(t, options)
			issue := createInteractionIssue(t, handler, "ROLE", "A plan whose first version stores nothing", roleDocumentSpec)
			plan := apitest.SeedRoleDocumentAsFile(t, database.Pool, issue.Key, "plan.md", "file", planFileType, []byte("The plan's lost bytes.\n"))
			seedExec(t, database, "plan.md's version 1 with no bytes and no hash", `
				update artifact_versions set content = null, sha256 = null where artifact_id = $1 and number = 1`, plan)
			requireConvertedPlan(t, multipartRequest(t, handler, "/api/v1/issues/"+issue.Key+"/artifacts", map[string]string{"name": "plan.md"},
				"plan.md", "text/markdown", nil, "alice"), plan)
			requireVersionMarkdown(t, handler, plan, 2, "")
			requireVersionRefused(t, handler, plan, 1, row.read, row.read)

			for _, read := range changesAtBothAPIs(plan, 1, 2) {
				first := read.api + "/artifacts/" + plan + "/versions/1"
				version := dispatchRequest(t, handler, http.MethodGet, first, nil, "alice")
				versionRefusal := decodeBody[refusedAnswer](t, version)
				changes := dispatchRequest(t, handler, http.MethodGet, read.path, nil, "alice")
				answered := decodeBody[struct {
					refusedAnswer
					Unchanged bool `json:"unchanged"`
				}](t, changes)
				switch {
				case changes.Code == http.StatusOK && answered.Unchanged:
					t.Errorf("GET %s answered 200 unchanged, comparing a version that stores nothing as the empty text: %s", read.path, changes.Body.String())
				case answered.Code == apicode.NotDocument.Name():
					t.Errorf("GET %s answered %d NOT_DOCUMENT, naming a type version 1 does not store: %s", read.path, changes.Code, changes.Body.String())
				case changes.Code != version.Code || answered.Code != versionRefusal.Code || answered.Error != versionRefusal.Error:
					t.Errorf("GET %s answered %d %s; want what GET %s answers, %d %s",
						read.path, changes.Code, changes.Body.String(), first, version.Code, version.Body.String())
				}
				if status, code := codeAnsweredOn(read.api, row.read); changes.Code != status || answered.Code != code {
					t.Errorf("GET %s: status=%d body=%s; want %d %s", read.path, changes.Code, changes.Body.String(), status, code)
				}
			}

			requireChangesRefused(t, handler, plan, 1, 9, apicode.NotFound, "the document has no version 9")
			requireVersionRefused(t, handler, plan, 9, apicode.NotFound, apicode.VersionNotFound)

			// A later unknown row gets the same refusal; a missing earlier number wins first.
			seedExec(t, database, "an unknown version 10", `
				insert into artifact_versions (artifact_id, number, authors)
				select artifact_id, 10, authors from artifact_versions where artifact_id = $1 and number = 1`, plan)
			requireChangesRefused(t, handler, plan, 2, 10, row.read)
			requireVersionRefused(t, handler, plan, 10, row.read, row.read)
			requireChangesRefused(t, handler, plan, 9, 10, apicode.NotFound, "the document has no version 9")
			requireChangesRefused(t, handler, plan, 8, 9, apicode.NotFound, "the document has no version 8")
		})
	}
}

// TestRecordedEmptyMarkdownRemainsValid holds the change set of a document whose versions are
// recorded as "": a document made with no content, which a person then wrote, answers the
// change set naming what the later version added, and two versions recorded as "" answer
// unchanged. The empty text a version recorded is a text like any other; only a version that
// records no Markdown is no text.
func TestRecordedEmptyMarkdownRemainsValid(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	issue := createArtifactIssue(t, handler)
	owner := "/api/v1/issues/" + issue.Key
	made := dispatchRequest(t, handler, http.MethodPost, owner+"/artifacts", map[string]any{"name": "Launch notes"}, "alice")
	document := decodeBody[uploadedArtifact](t, made)
	if made.Code != http.StatusCreated || document.Version.Number != 1 {
		t.Fatalf("create Launch notes with no content: status=%d body=%s; want 201 version 1", made.Code, made.Body.String())
	}
	written := "# Launch notes\n\n## Goal\n\nShip it.\n"
	if second := uploadDocument(t, handler, owner, "Launch notes", written); second.Version.Number != 2 {
		t.Fatalf("write Launch notes: version %d, want 2", second.Version.Number)
	}
	emptied := multipartRequest(t, handler, owner+"/artifacts", map[string]string{"name": "Launch notes"}, "launch-notes.md", "text/markdown", nil, "alice")
	if emptied.Code != http.StatusCreated || decodeBody[uploadedArtifact](t, emptied).Version.Number != 3 {
		t.Fatalf("upload an empty Launch notes: status=%d body=%s; want 201 version 3", emptied.Code, emptied.Body.String())
	}
	id := document.Artifact.ID
	requireVersionMarkdown(t, handler, id, 1, "")
	requireVersionMarkdown(t, handler, id, 2, written)
	requireVersionMarkdown(t, handler, id, 3, "")

	requireChanges(t, requireChangesAnswered(t, handler, id, 1, 2), []servedSection{
		runBeforeTheFirstSection("added"),
		{Heading: "Goal", Occurrence: 0, Change: "added"},
	}, []servedBlockRef{})
	if unchanged := requireChangesAnswered(t, handler, id, 1, 3); !unchanged.Unchanged || unchanged.DecisionOnly ||
		len(unchanged.Sections) != 0 || len(unchanged.Blocks) != 0 {
		t.Fatalf("changes from 1 to 3, both recorded as \"\": %+v; want unchanged and nothing named", unchanged)
	}
}
