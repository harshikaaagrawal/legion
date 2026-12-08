package daemon

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/dispatch"
)

// storedJSONFile is a file a person saved as JSON whose bytes spell what a document version's JSON
// answers: Markdown "", version 1 and no blocks. Dispatch serves it as the file it is, its bytes
// under its own type, application/json, with Content-Disposition: attachment (serveFileVersion),
// so that header alone tells it from a document version that holds "".
const storedJSONFile = `{"markdown":"","number":1,"version":{"number":1},"blocks":[]}`

// storedTextFile is a plan typed in an editor and saved as text: a file that is no JSON at all.
const storedTextFile = "The plan, typed in an editor and saved as plan.txt.\n"

// convertedPlanMarkdown is the Markdown upload under plan.md that makes a stored file the issue's
// plan document at version 2. It holds one plan task, so a plan read from it holds a block.
const convertedPlanMarkdown = "# Plan\n\n:::plan_task{#t1 steps=\"implementer reviewer\"}\nRead each version by what it stores.\n:::\n"

// The daemon's two readers of a document version, DocumentVersion and PlanDocument, read no version
// that stores no Markdown as an empty document or an empty plan. They run against a real Dispatch
// built from this tree, with no file store, serving a database of the test's own. A document keeps
// the versions of the file it was before a Markdown upload under its role's name made it the
// issue's plan (storeArtifact), and Dispatch serves each such version as the file's bytes. The
// upload route refuses a file under a role's name, so SQL seeds plan.md on an issue as a file with
// no role, as envoy's apitest.SeedRoleDocumentAsFile does; every other version is written through
// Dispatch's own uploads:
//
//   - a file saved as JSON (storedJSONFile), which reads as a document version's JSON holding "":
//     each reader answers dispatch.ErrStoredFile, never "" and never a plan with no blocks;
//   - a file saved as text, stored in its row with no hash, which the schema allows:
//     dispatch.ErrStoredFile;
//   - a version whose row records no Markdown, no bytes and no hash: Dispatch's own 503
//     FILE_STORE_UNAVAILABLE, the answer it gives such a row with no file store;
//   - a version the plan lacks: Dispatch's 404 (Missing);
//   - the Markdown version 2: its text, and its plan task with the task's steps and its body;
//   - a version recorded as "", which an upload of an empty Markdown file writes: "" and a plan
//     with no blocks, since "" is a document's text.
//
// The change sets of the same pairs are Dispatch's own refusals, never ErrDocumentNotFound, which
// the daemon reads as a deleted document: 400 NOT_DOCUMENT from the JSON file to its Markdown, 404
// NOT_FOUND to a version the plan lacks, and 503 from the row that stores nothing to "", never an
// unchanged change set.
//
// The fault is a reader that decodes every successful answer as JSON: the JSON file then reads as
// an empty document and as a plan with no blocks. The test logs what Dispatch serves for that
// version first, its status, type, disposition and bytes, so a failure shows the answer the
// readers were given.
func TestTheDaemonReadsNoVersionThatStoresNoMarkdownAsEmptyAgainstScratchDispatch(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	d := startScratchDispatchOn(t, scratchDispatchOptions{})
	conn, err := pgx.Connect(ctx, d.database)
	if err != nil {
		t.Fatalf("seed: connect to the scratch Dispatch's database: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })

	// An issue holds one plan.md, so each stored file is the plan of an issue of its own.
	jsonIssue := createScratchDispatchIssue(t, d.base)
	issueOf := func(title string) string {
		t.Helper()
		var created struct {
			Key string `json:"key"`
		}
		dispatchCall(t, d.base, http.MethodPost, "/api/v1/issues", map[string]string{"project": "LEGION", "title": title}, &created)
		if created.Key == "" {
			t.Fatalf("seed: Dispatch created the issue %q with no key", title)
		}
		return created.Key
	}
	textIssue := issueOf("A plan saved as text")
	lostIssue := issueOf("A plan whose file stores nothing")
	planUpload := []byte(mustJSON(t, map[string]string{"name": "plan.md", "content": convertedPlanMarkdown, "summary": "The plan as Markdown"}))

	jsonPlan := seedPlanFile(t, ctx, conn, jsonIssue, "application/json", []byte(storedJSONFile), true)
	convertPlanFile(t, d.base, jsonIssue, jsonPlan, "application/json", planUpload)
	textPlan := seedPlanFile(t, ctx, conn, textIssue, "text/plain; charset=utf-8", []byte(storedTextFile), false)
	convertPlanFile(t, d.base, textIssue, textPlan, "application/json", planUpload)
	lostPlan := seedPlanFile(t, ctx, conn, lostIssue, "text/plain; charset=utf-8", nil, false)
	empty, contentType := emptyMarkdownUpload(t)
	convertPlanFile(t, d.base, lostIssue, lostPlan, contentType, empty)

	status, header, body := scratchVersionAnswer(t, d, jsonPlan, 1)
	t.Logf("GET /api/v1/artifacts/%s/versions/1, the plan's file saved as JSON: status %d, Content-Type %q, Content-Disposition %q, body %s",
		jsonPlan, status, header.Get("Content-Type"), header.Get("Content-Disposition"), body)
	if status != http.StatusOK || header.Get("Content-Type") != "application/json" ||
		!strings.HasPrefix(header.Get("Content-Disposition"), "attachment;") || string(body) != storedJSONFile {
		t.Fatalf("seed: version 1 of the plan %s is not served as the JSON file it stores", jsonPlan)
	}
	status, header, body = scratchVersionAnswer(t, d, textPlan, 1)
	t.Logf("GET /api/v1/artifacts/%s/versions/1, the plan's file saved as text: status %d, Content-Type %q, Content-Disposition %q, body %q",
		textPlan, status, header.Get("Content-Type"), header.Get("Content-Disposition"), body)

	transport := &http.Transport{}
	t.Cleanup(transport.CloseIdleConnections)
	client := dispatch.New(d.base, dispatch.BearerTransport(d.token, transport))
	for _, stored := range []struct{ what, artifact string }{
		{what: "the file saved as JSON", artifact: jsonPlan},
		{what: "the file saved as text", artifact: textPlan},
	} {
		if markdown, err := client.DocumentVersion(ctx, stored.artifact, 1); !errors.Is(err, dispatch.ErrStoredFile) {
			t.Errorf("DocumentVersion of version 1, %s = %q, %v; want dispatch.ErrStoredFile, never a document", stored.what, markdown, err)
		}
		if plan, err := client.PlanDocument(ctx, stored.artifact, 1); !errors.Is(err, dispatch.ErrStoredFile) {
			t.Errorf("PlanDocument of version 1, %s = %+v, %v; want dispatch.ErrStoredFile, never a plan", stored.what, plan, err)
		}
	}

	if got, err := client.DocumentVersion(ctx, jsonPlan, 2); err != nil || got != convertedPlanMarkdown {
		t.Errorf("DocumentVersion of the plan's Markdown version 2 = %q, %v; want %q", got, err, convertedPlanMarkdown)
	}
	plan, err := client.PlanDocument(ctx, jsonPlan, 2)
	if err != nil || plan.ArtifactID != jsonPlan || plan.IssueKey != jsonIssue || plan.Version != 2 || len(plan.Blocks) != 1 {
		t.Errorf("PlanDocument of the plan's Markdown version 2 = %+v, %v; want version 2 of %s on %s with its one task", plan, err, jsonPlan, jsonIssue)
	} else if task := plan.Blocks[0]; task.ID != "t1" || task.Type != "plan_task" || task.Attributes["steps"] != "implementer reviewer" ||
		task.Text != "Read each version by what it stores." {
		t.Errorf("the plan's task = %+v; want plan_task t1 whose steps are implementer reviewer, with its body", task)
	}

	if got, err := client.DocumentVersion(ctx, lostPlan, 2); err != nil || got != "" {
		t.Errorf("DocumentVersion of the version recorded as \"\" = %q, %v; want \"\"", got, err)
	}
	if plan, err := client.PlanDocument(ctx, lostPlan, 2); err != nil || plan.IssueKey != lostIssue || plan.Version != 2 || len(plan.Blocks) != 0 {
		t.Errorf("PlanDocument of the version recorded as \"\" = %+v, %v; want version 2 of %s with no blocks", plan, err, lostIssue)
	}

	_, err = client.DocumentVersion(ctx, lostPlan, 1)
	requireDispatchRefusal(t, "DocumentVersion of the version that stores nothing", err, http.StatusServiceUnavailable, "FILE_STORE_UNAVAILABLE", 0)
	_, err = client.PlanDocument(ctx, lostPlan, 1)
	requireDispatchRefusal(t, "PlanDocument of the version that stores nothing", err, http.StatusServiceUnavailable, "FILE_STORE_UNAVAILABLE", 0)
	if got, err := client.DocumentVersion(ctx, jsonPlan, 9); !dispatch.Missing(err) {
		t.Errorf("DocumentVersion of a version the plan lacks = %q, %v; want Dispatch's 404", got, err)
	}
	if got, err := client.PlanDocument(ctx, jsonPlan, 9); !dispatch.Missing(err) {
		t.Errorf("PlanDocument of a version the plan lacks = %+v, %v; want Dispatch's 404", got, err)
	}

	changes, err := client.ArtifactChanges(ctx, jsonPlan, 1, 2)
	requireDispatchRefusal(t, fmt.Sprintf("the change set from the JSON file to its Markdown (%+v)", changes), err,
		http.StatusBadRequest, "NOT_DOCUMENT", 1)
	changes, err = client.ArtifactChanges(ctx, jsonPlan, 2, 9)
	requireDispatchRefusal(t, fmt.Sprintf("the change set to a version the plan lacks (%+v)", changes), err,
		http.StatusNotFound, "NOT_FOUND", 9)
	changes, err = client.ArtifactChanges(ctx, lostPlan, 1, 2)
	requireDispatchRefusal(t, fmt.Sprintf("the change set from the version that stores nothing to \"\" (%+v)", changes), err,
		http.StatusServiceUnavailable, "FILE_STORE_UNAVAILABLE", 0)
}

// requireDispatchRefusal fails the test unless err is Dispatch's refusal with status and code,
// whose message names version where it is not 0, the version Dispatch refused, and is not
// ErrDocumentNotFound, which the daemon reads as a deleted document.
func requireDispatchRefusal(t *testing.T, what string, err error, status int, code string, version int) {
	t.Helper()
	var refusal *dispatch.Error
	if !errors.As(err, &refusal) || refusal.Status != status || refusal.Code != code ||
		(version != 0 && !strings.Contains(refusal.Message, fmt.Sprintf("version %d", version))) || errors.Is(err, dispatch.ErrDocumentNotFound) {
		t.Errorf("%s = %v; want Dispatch's %d %s naming version %d, and never ErrDocumentNotFound", what, err, status, code, version)
	}
}

// seedPlanFile stores plan.md on issueKey by SQL as a file with no role, a row the upload route
// refuses to write under a role's name: an artifact of kind file whose version 1 holds content in
// its row under contentType, with its hash beside it where hashed says so. A nil content stores no
// bytes and no hash: a row that records nothing. The statements are envoy's
// apitest.SeedRoleDocumentAsFile's (packages/envoy/internal/dispatch/api/apitest/role_file.go). It
// answers the artifact's id.
func seedPlanFile(t *testing.T, ctx context.Context, conn *pgx.Conn, issueKey, contentType string, content []byte, hashed bool) string {
	t.Helper()
	var id string
	if err := conn.QueryRow(ctx, `
		insert into artifacts (issue_key, project_key, slug, name, kind, created_by)
		select key, project_key, 'plan-md', 'plan.md', 'file', '{"kind":"user","id":"alice"}' from issues where key = $1
		returning id::text`, issueKey).Scan(&id); err != nil {
		t.Fatalf("seed: store plan.md on %s as a file: %v", issueKey, err)
	}
	var hash *string
	if hashed {
		sum := sha256.Sum256(content)
		encoded := hex.EncodeToString(sum[:])
		hash = &encoded
	}
	if _, err := conn.Exec(ctx, `
		insert into artifact_versions (artifact_id, number, content, mime, size, sha256, authors)
		values ($1, 1, $2, $3, $4, $5, '[{"kind":"user","id":"alice"}]')`,
		id, content, contentType, len(content), hash); err != nil {
		t.Fatalf("seed: store version 1 of %s's plan.md: %v", issueKey, err)
	}
	return id
}

// emptyMarkdownUpload is the multipart body of an empty plan.md, typed text/markdown, and the
// Content-Type to send it with: an upload Dispatch records as "", where a JSON upload with no
// content onto an artifact that exists is refused.
func emptyMarkdownUpload(t *testing.T) ([]byte, string) {
	t.Helper()
	var body bytes.Buffer
	form := multipart.NewWriter(&body)
	if err := form.WriteField("name", "plan.md"); err != nil {
		t.Fatalf("seed: write the empty plan.md's name: %v", err)
	}
	if _, err := form.CreatePart(textproto.MIMEHeader{
		"Content-Disposition": {`form-data; name="file"; filename="plan.md"`},
		"Content-Type":        {"text/markdown"},
	}); err != nil {
		t.Fatalf("seed: write the empty plan.md: %v", err)
	}
	if err := form.Close(); err != nil {
		t.Fatalf("seed: finish the empty plan.md's body: %v", err)
	}
	return body.Bytes(), form.FormDataContentType()
}

// convertPlanFile posts body, an upload of contentType under plan.md, to the upload route of
// issueKey on the scratch Dispatch at baseURL as the person, and fails the seeding unless Dispatch
// answers that it made plan, the file seedPlanFile stored there, the issue's plan document at
// version 2.
func convertPlanFile(t *testing.T, baseURL, issueKey, plan, contentType string, body []byte) {
	t.Helper()
	request, err := http.NewRequest(http.MethodPost, baseURL+"/api/v1/issues/"+issueKey+"/artifacts", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("seed: build the upload onto %s: %v", issueKey, err)
	}
	request.Header.Set("Content-Type", contentType)
	request.Header.Set("X-Dispatch-User", "smoke")
	response, err := scratchDispatchClient.Do(request)
	if err != nil {
		t.Fatalf("seed: upload onto %s: %v", issueKey, err)
	}
	defer response.Body.Close()
	answer, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("seed: read the answer to the upload onto %s: %v", issueKey, err)
	}
	var uploaded struct {
		Artifact struct {
			ID   string `json:"id"`
			Kind string `json:"kind"`
			Role string `json:"role"`
		} `json:"artifact"`
		Version struct {
			Number int `json:"number"`
		} `json:"version"`
	}
	if response.StatusCode != http.StatusCreated || json.Unmarshal(answer, &uploaded) != nil || uploaded.Artifact.ID != plan ||
		uploaded.Artifact.Kind != "doc" || uploaded.Artifact.Role != "plan" || uploaded.Version.Number != 2 {
		t.Fatalf("seed: a Markdown upload under plan.md onto the file %s answers %s %s; want 201, that artifact the issue's plan document at version 2",
			plan, response.Status, answer)
	}
}

// scratchVersionAnswer is GET /api/v1/artifacts/{artifactID}/versions/{number} on the scratch
// Dispatch d as its agent token, as Dispatch answers it: the status, the headers and the body.
func scratchVersionAnswer(t *testing.T, d *scratchDispatch, artifactID string, number int) (int, http.Header, []byte) {
	t.Helper()
	request, err := http.NewRequest(http.MethodGet, fmt.Sprintf("%s/api/v1/artifacts/%s/versions/%d", d.base, artifactID, number), nil)
	if err != nil {
		t.Fatalf("build the read of version %d of %s: %v", number, artifactID, err)
	}
	request.Header.Set("Authorization", "Bearer "+d.token)
	response, err := scratchDispatchClient.Do(request)
	if err != nil {
		t.Fatalf("read version %d of %s: %v", number, artifactID, err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read the body of version %d of %s: %v", number, artifactID, err)
	}
	return response.StatusCode, response.Header, body
}
