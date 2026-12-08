package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/api/apicode"
	"github.com/sjawhar/envoy/internal/dispatch/docs"
	"github.com/sjawhar/envoy/internal/dispatch/events"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/store"
)

type approvalRead struct {
	Approval *struct {
		State         string  `json:"state"`
		LatestVersion int     `json:"latest_version"`
		Version       *int    `json:"version"`
		Reason        *string `json:"reason"`
		AskID         *string `json:"ask_id"`
		WaitingOn     string  `json:"waiting_on"`
		By            *struct {
			ID string `json:"id"`
		} `json:"by"`
		// CarriesVersion is the latest review's carries_version: the version of the approval the
		// person gave that Dispatch carried to it, nil where it is no carry.
		CarriesVersion *int `json:"carries_version"`
	} `json:"approval"`
}

func readApproval(t *testing.T, handler http.Handler, artifactID string) approvalRead {
	t.Helper()
	response := dispatchRequest(t, handler, http.MethodGet, "/api/v1/artifacts/"+artifactID, nil, "alice")
	if response.Code != http.StatusOK {
		t.Fatalf("read artifact: status=%d body=%s", response.Code, response.Body.String())
	}
	return decodeBody[approvalRead](t, response)
}

type reviewEvent struct {
	Type    string          `json:"type"`
	Payload json.RawMessage `json:"payload"`
}

func issueEvents(t *testing.T, handler http.Handler, issueKey string) []reviewEvent {
	t.Helper()
	response := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues/"+issueKey+"/events", nil, "alice")
	if response.Code != http.StatusOK {
		t.Fatalf("read events: status=%d body=%s", response.Code, response.Body.String())
	}
	return decodeBody[[]reviewEvent](t, response)
}

// askEventCounts counts issueKey's events about askID by type: the ask.* events, whose payload is
// the ask, and the artifact review events that carry it as ask_id.
func askEventCounts(t *testing.T, handler http.Handler, issueKey, askID string) map[string]int {
	t.Helper()
	counts := map[string]int{}
	for _, event := range issueEvents(t, handler, issueKey) {
		var payload struct {
			ID    string  `json:"id"`
			AskID *string `json:"ask_id"`
		}
		if err := json.Unmarshal(event.Payload, &payload); err != nil {
			t.Fatalf("decode %s payload: %v", event.Type, err)
		}
		if payload.ID == askID || (payload.AskID != nil && *payload.AskID == askID) {
			counts[event.Type]++
		}
	}
	return counts
}

func TestApprovalRequestOpensAnAskWhoseAnswerPinsAReviewToTheDocumentVersion(t *testing.T) {
	t.Parallel()
	var documentService *docs.Service
	handler, database := newInteractionHandler(t, func(database *store.Store) docs.API {
		documentService = docs.New(docs.Deps{Store: database, Settle: time.Hour})
		t.Cleanup(func() { _ = documentService.Shutdown(context.Background()) })
		return documentService
	})
	issue := createInteractionIssue(t, handler, "TEST", "Approve me", "A spec")
	if got := readApproval(t, handler, issue.PrimaryArtifactID); got.Approval == nil || got.Approval.State != "draft" || got.Approval.LatestVersion != 1 {
		t.Fatalf("fresh document approval = %#v, want draft at version 1", got.Approval)
	}

	// The agent requests approval: a fixed-option ask lands in the Inbox.
	requested := sessionRequest(t, handler, http.MethodPost, "/api/v1/artifacts/"+issue.PrimaryArtifactID+"/approval-requests", map[string]any{"actor": sessionActor()})
	if requested.Code != http.StatusCreated {
		t.Fatalf("request approval: status=%d body=%s", requested.Code, requested.Body.String())
	}
	request := decodeBody[struct {
		Ask struct {
			ID       string `json:"id"`
			Kind     string `json:"kind"`
			Question string `json:"question"`
			Options  []struct {
				Label string `json:"label"`
			} `json:"options"`
			Approval struct {
				ArtifactID string `json:"artifact_id"`
				Version    int    `json:"version"`
			} `json:"approval"`
		} `json:"ask"`
		Version int `json:"version"`
	}](t, requested)
	if request.Ask.Kind != "approval" || len(request.Ask.Options) != 2 || request.Ask.Options[0].Label != "Approve" || request.Ask.Options[1].Label != "Request changes" || request.Ask.Approval.ArtifactID != issue.PrimaryArtifactID || request.Version != 1 {
		t.Fatalf("approval ask = %#v", request)
	}
	if got := readApproval(t, handler, issue.PrimaryArtifactID); got.Approval.State != "awaiting" || got.Approval.AskID == nil || *got.Approval.AskID != request.Ask.ID {
		t.Fatalf("approval after request = %#v, want awaiting with the ask id", got.Approval)
	}
	inbox := dispatchRequest(t, handler, http.MethodGet, "/api/v1/inbox?project=TEST", nil, "alice")
	if !strings.Contains(inbox.Body.String(), `"kind":"approval"`) {
		t.Fatalf("inbox = %s, want the approval ask", inbox.Body.String())
	}
	// A second request while one is open returns the same ask.
	again := sessionRequest(t, handler, http.MethodPost, "/api/v1/artifacts/"+issue.PrimaryArtifactID+"/approval-requests", map[string]any{"actor": sessionActor()})
	if again.Code != http.StatusOK || !strings.Contains(again.Body.String(), request.Ask.ID) {
		t.Fatalf("repeat request: status=%d body=%s", again.Code, again.Body.String())
	}
	// Its wording cannot be edited, and the refusal names the command that hands it back.
	if edited := sessionRequest(t, handler, http.MethodPatch, "/api/v1/asks/"+request.Ask.ID, map[string]any{"question": "Other", "actor": sessionActor()}); edited.Code != http.StatusConflict || !strings.Contains(edited.Body.String(), "hand the request back with `dispatch request-approval`") {
		t.Fatalf("edit approval ask: status=%d body=%s", edited.Code, edited.Body.String())
	}
	// Agents cannot answer it.
	if agent := sessionRequest(t, handler, http.MethodPost, "/api/v1/asks/"+request.Ask.ID+"/answer", map[string]any{"selected": []string{"Approve"}, "actor": sessionActor()}); agent.Code < 400 {
		t.Fatalf("agent answered an approval ask: status=%d", agent.Code)
	}
	// Request changes without a reason is refused; with one it is a review.
	if noReason := dispatchRequest(t, handler, http.MethodPost, "/api/v1/asks/"+request.Ask.ID+"/answer", map[string]any{"selected": []string{"Request changes"}}, "alice"); noReason.Code != http.StatusBadRequest {
		t.Fatalf("request changes without reason: status=%d body=%s", noReason.Code, noReason.Body.String())
	}
	answered := dispatchRequest(t, handler, http.MethodPost, "/api/v1/asks/"+request.Ask.ID+"/answer", map[string]any{"selected": []string{"Approve"}}, "alice")
	if answered.Code != http.StatusOK {
		t.Fatalf("approve: status=%d body=%s", answered.Code, answered.Body.String())
	}
	got := readApproval(t, handler, issue.PrimaryArtifactID)
	if got.Approval.State != "approved" || got.Approval.Version == nil || *got.Approval.Version != 1 || got.Approval.By == nil || got.Approval.By.ID != "alice" || got.Approval.AskID == nil || *got.Approval.AskID != request.Ask.ID {
		t.Fatalf("approval after answer = %#v, want approved at v1 by alice via the ask", got.Approval)
	}
	events := issueEvents(t, handler, issue.Key)
	var approvedPayload map[string]any
	for _, event := range events {
		if event.Type == "artifact.approved" {
			if err := json.Unmarshal(event.Payload, &approvedPayload); err != nil {
				t.Fatalf("decode artifact.approved: %v", err)
			}
		}
	}
	if approvedPayload == nil || approvedPayload["artifact_id"] != issue.PrimaryArtifactID || approvedPayload["version"] != float64(1) || approvedPayload["ask_id"] != request.Ask.ID || approvedPayload["name"] != "spec.md" {
		t.Fatalf("artifact.approved payload = %#v", approvedPayload)
	}

	// A request while the current version is approved returns the approval and opens nothing.
	satisfied := sessionRequest(t, handler, http.MethodPost, "/api/v1/artifacts/"+issue.PrimaryArtifactID+"/approval-requests", map[string]any{"actor": sessionActor()})
	if satisfied.Code != http.StatusOK || !strings.Contains(satisfied.Body.String(), `"ask":null`) || !strings.Contains(satisfied.Body.String(), `"state":"approved"`) {
		t.Fatalf("request on an approved document: status=%d body=%s", satisfied.Code, satisfied.Body.String())
	}
	if got := readApproval(t, handler, issue.PrimaryArtifactID); got.Approval.State != "approved" {
		t.Fatalf("approval after a satisfied request = %#v, want still approved", got.Approval)
	}

	// A new version makes the approval stale; nothing is emitted for that.
	if _, err := replaceDocumentText(database, documentService, issue.PrimaryArtifactID, "A revised spec", model.Actor{Kind: "user", ID: "alice"}); err != nil {
		t.Fatalf("revise document: %v", err)
	}
	if named := dispatchRequest(t, handler, http.MethodPost,
		"/api/v1/artifacts/"+issue.PrimaryArtifactID+"/versions",
		map[string]string{"summary": "revised"}, "alice"); named.Code != http.StatusCreated {
		t.Fatalf("settle revised version: status=%d body=%s", named.Code, named.Body.String())
	}
	got = readApproval(t, handler, issue.PrimaryArtifactID)
	if got.Approval.State != "stale" || got.Approval.LatestVersion != 2 || *got.Approval.Version != 1 {
		t.Fatalf("approval after edit = %#v, want stale (approved v1, latest v2)", got.Approval)
	}

	// Re-approving from the header, with no request open, pins the new version and names no ask.
	header := dispatchRequest(t, handler, http.MethodPost, "/api/v1/artifacts/"+issue.PrimaryArtifactID+"/reviews", map[string]any{"state": "approved"}, "alice")
	if header.Code != http.StatusCreated {
		t.Fatalf("header approve: status=%d body=%s", header.Code, header.Body.String())
	}
	got = readApproval(t, handler, issue.PrimaryArtifactID)
	if got.Approval.State != "approved" || *got.Approval.Version != 2 || got.Approval.AskID != nil {
		t.Fatalf("approval after header approve = %#v, want approved v2 with no ask", got.Approval)
	}
	reviews := dispatchRequest(t, handler, http.MethodGet, "/api/v1/artifacts/"+issue.PrimaryArtifactID+"/reviews", nil, "alice")
	var history []struct {
		Version int    `json:"version"`
		State   string `json:"state"`
	}
	if err := json.NewDecoder(reviews.Body).Decode(&history); err != nil {
		t.Fatalf("decode reviews: %v", err)
	}
	if len(history) != 2 || history[0].Version != 2 || history[1].Version != 1 {
		t.Fatalf("review history = %#v, want v2 then v1", history)
	}
}

// An approval request's question carries the requester's summary of what the human is approving,
// within the ask cap at every version the request can reach. While the request waits on the human,
// a repeat with a different summary is refused and changes nothing, so the card the human is
// reading keeps its question and revision and an answer started from it is saved.
func TestApprovalRequestSummaryAndARepeatWithANewSummary(t *testing.T) {
	t.Parallel()
	var documentService *docs.Service
	handler, _ := newInteractionHandler(t, func(database *store.Store) docs.API {
		documentService = docs.New(docs.Deps{Store: database, Settle: time.Hour})
		t.Cleanup(func() { _ = documentService.Shutdown(context.Background()) })
		return documentService
	})
	type approvalAsk struct {
		ID       string  `json:"id"`
		State    string  `json:"state"`
		Question string  `json:"question"`
		EditedAt *string `json:"edited_at"`
		Approval struct {
			Version          int `json:"version"`
			RequestedVersion int `json:"requested_version"`
		} `json:"approval"`
	}
	type requestResponse struct {
		Ask     approvalAsk `json:"ask"`
		Version int         `json:"version"`
	}
	request := func(artifactID string, summary *string) *httptest.ResponseRecorder {
		body := map[string]any{"actor": sessionActor()}
		if summary != nil {
			body["summary"] = *summary
		}
		return sessionRequest(t, handler, http.MethodPost, "/api/v1/artifacts/"+artifactID+"/approval-requests", body)
	}

	// A request without a summary asks what it always has.
	plain := createInteractionIssue(t, handler, "TEST", "Unsummarised approval", "Another spec")
	unsummarised := request(plain.PrimaryArtifactID, nil)
	if unsummarised.Code != http.StatusCreated {
		t.Fatalf("request without a summary: status=%d body=%s", unsummarised.Code, unsummarised.Body.String())
	}
	if got := decodeBody[requestResponse](t, unsummarised).Ask.Question; got != "Approve spec.md (version 1)?" {
		t.Fatalf("question without a summary = %q", got)
	}

	issue := createInteractionIssue(t, handler, "SUM", "Summarised approval", "A spec")
	for _, blank := range []string{"", " \n\t "} {
		if refused := request(issue.PrimaryArtifactID, &blank); refused.Code != http.StatusBadRequest || !strings.Contains(refused.Body.String(), `"code":"SUMMARY_INPUT"`) || !strings.Contains(refused.Body.String(), "summary is blank") {
			t.Fatalf("summary %q: status=%d body=%s", blank, refused.Code, refused.Body.String())
		}
	}
	// "Approve spec.md (version 9999999999)?", the question at the longest version a request can
	// reach, the space after it and the fixed options leave the rest of the ask bound for the
	// summary; each "é" is one UTF-16 unit and two bytes, and the padding around a summary is
	// not part of it.
	room := contracts.DispatchEventBodyMax -
		docs.AskWordingUnits(docs.ApprovalQuestion(approvalOf("spec.md", maxApprovalVersion), ""), approvalAskOptions) - 1
	over := strings.Repeat("é", room+1)
	overCap := "summary is 1 characters over the " + strconv.Itoa(room) + "-character limit (" + strconv.Itoa(room+1) + "/" + strconv.Itoa(room) + ")"
	if refused := request(issue.PrimaryArtifactID, &over); refused.Code != http.StatusBadRequest || !strings.Contains(refused.Body.String(), `"code":"CAP_EXCEEDED"`) || !strings.Contains(refused.Body.String(), overCap) {
		t.Fatalf("summary over the cap: status=%d body=%s", refused.Code, refused.Body.String())
	}
	if got := readApproval(t, handler, issue.PrimaryArtifactID); got.Approval.State != "draft" {
		t.Fatalf("approval after refused requests = %#v, want draft with nothing opened", got.Approval)
	}
	atCap := strings.Repeat("é", room)
	padded := "  " + atCap + "\n"
	first := request(issue.PrimaryArtifactID, &padded)
	if first.Code != http.StatusCreated {
		t.Fatalf("summary at the cap: status=%d body=%s", first.Code, first.Body.String())
	}
	opened := decodeBody[requestResponse](t, first).Ask
	if opened.Question != "Approve spec.md (version 1)? "+atCap || opened.Approval.Version != 1 {
		t.Fatalf("summarised approval ask = %#v", opened)
	}

	// The request waits on the human, so a different summary would rewrite the card they are
	// reading: it is refused, and the card keeps its question and its revision.
	other := "A different summary."
	reworded := request(issue.PrimaryArtifactID, &other)
	if reworded.Code != http.StatusConflict || !strings.Contains(reworded.Body.String(), `"code":"APPROVAL_WAITS_ON_HUMAN"`) || !strings.Contains(reworded.Body.String(), "a different summary or another document would rewrite the card they are reading") {
		t.Fatalf("a different summary while the request waits on the human: status=%d body=%s", reworded.Code, reworded.Body.String())
	}
	if shown := readAskDetail(t, handler, opened.ID); shown.Question != opened.Question || shown.EditedAt != nil || shown.WaitingOn != "human" {
		t.Fatalf("ask after a refused rewording = %#v, want %q unedited and waiting on the human", shown, opened.Question)
	}
	if counts := askEventCounts(t, handler, issue.Key, opened.ID); counts["ask.opened"] != 1 || counts["ask.edited"] != 0 || counts["ask.handed_back"] != 0 {
		t.Fatalf("ask events after a refused rewording = %#v, want the opening alone", counts)
	}
	// The cap is checked before the turn, as on every request.
	if refused := request(issue.PrimaryArtifactID, &over); refused.Code != http.StatusBadRequest || !strings.Contains(refused.Body.String(), `"code":"CAP_EXCEEDED"`) {
		t.Fatalf("summary over the cap on a repeat at the same version: status=%d body=%s", refused.Code, refused.Body.String())
	}

	// The human answers from the card as they loaded it before the refused repeat, and it is saved.
	if approved := dispatchRequest(t, handler, http.MethodPost, "/api/v1/asks/"+opened.ID+"/answer", map[string]any{
		"selected": []string{"Approve"}, "expected_edited_at": opened.EditedAt,
	}, "alice"); approved.Code != http.StatusOK {
		t.Fatalf("approve version 1 from the card shown before the repeat: status=%d body=%s", approved.Code, approved.Body.String())
	}

	// Once the latest version is approved a request opens nothing, and its summary is still checked.
	if refused := request(issue.PrimaryArtifactID, &over); refused.Code != http.StatusBadRequest || !strings.Contains(refused.Body.String(), `"code":"CAP_EXCEEDED"`) {
		t.Fatalf("summary over the cap on an approved document: status=%d body=%s", refused.Code, refused.Body.String())
	}
	if satisfied := request(issue.PrimaryArtifactID, &other); satisfied.Code != http.StatusOK || !strings.Contains(satisfied.Body.String(), `"ask":null`) || !strings.Contains(satisfied.Body.String(), `"state":"approved"`) {
		t.Fatalf("request on an approved document: status=%d body=%s", satisfied.Code, satisfied.Body.String())
	}
}

// approvalOf is the one-document list an approval request names, for the question tests.
func approvalOf(name string, version int) []model.AskApprovalDocument {
	return []model.AskApprovalDocument{{ArtifactID: "artifact-1", Name: name, Version: version, RequestedVersion: version}}
}

// A version move rebuilds an approval request's question at the document's new version without
// asking again, so the summary is budgeted against the longest version a request can reach: the
// longest summary the route accepts keeps the ask's question and options within the ask bound
// however many digits the version gains, and that budget is the tightest that does.
func TestTheLongestAcceptedSummaryFitsTheBoundAtEveryVersion(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"spec.md", "a", strings.Repeat("n", 100)} {
		for _, requested := range []int{1, 9, 12345} {
			// The longest summary approvalQuestion accepts, by binary search over its verdict:
			// it accepts every length up to that one and refuses every length past it.
			refused := sort.Search(contracts.DispatchEventBodyMax+2, func(length int) bool {
				_, err := approvalQuestion(approvalOf(name, requested), strings.Repeat("é", length))
				return err != nil
			})
			limit := refused - 1
			summary := strings.Repeat("é", limit)
			if _, err := approvalQuestion(approvalOf(name, requested), summary+"é"); err == nil || !strings.Contains(err.Error(), "summary is 1 characters over") {
				t.Fatalf("%s at version %d: one past the %d-unit limit = %v, want CAP_EXCEEDED", name, requested, limit, err)
			}
			// A move to the first version of each digit count, then to the longest of all.
			for boundary := 9; boundary < maxApprovalVersion; boundary = boundary*10 + 9 {
				moved := docs.ApprovalQuestion(approvalOf(name, boundary+1), summary)
				if units := docs.AskWordingUnits(moved, approvalAskOptions); units > contracts.DispatchEventBodyMax {
					t.Fatalf("%s requested at version %d, moved to %d: question and options are %d units, past the %d bound", name, requested, boundary+1, units, contracts.DispatchEventBodyMax)
				}
			}
			longest := docs.ApprovalQuestion(approvalOf(name, maxApprovalVersion), summary)
			if units := docs.AskWordingUnits(longest, approvalAskOptions); units != contracts.DispatchEventBodyMax {
				t.Fatalf("%s requested at version %d, moved to the longest version: question and options are %d units, want exactly the %d bound", name, requested, units, contracts.DispatchEventBodyMax)
			}
		}
	}
}

// The longest summary the route accepts at version 1 still fits the ask bound once a version
// move rebuilds the question at version 10, whose number is one character longer.
func TestAVersionMoveKeepsTheLongestAcceptedSummaryWithinTheAskBound(t *testing.T) {
	t.Parallel()
	var documentService *docs.Service
	handler, database := newInteractionHandler(t, func(database *store.Store) docs.API {
		documentService = docs.New(docs.Deps{Store: database, Settle: time.Hour})
		t.Cleanup(func() { _ = documentService.Shutdown(context.Background()) })
		return documentService
	})
	issue := createInteractionIssue(t, handler, "TEST", "Long summary", "A spec")
	request := func(summary string) *httptest.ResponseRecorder {
		return sessionRequest(t, handler, http.MethodPost,
			"/api/v1/artifacts/"+issue.PrimaryArtifactID+"/approval-requests",
			map[string]any{"actor": sessionActor(), "summary": summary})
	}
	refused := request(strings.Repeat("é", contracts.DispatchEventBodyMax))
	match := regexp.MustCompile(`the (\d+)-character limit`).FindStringSubmatch(refused.Body.String())
	if refused.Code != http.StatusBadRequest || match == nil {
		t.Fatalf("summary past the cap: status=%d body=%s, want CAP_EXCEEDED naming the limit", refused.Code, refused.Body.String())
	}
	limit, err := strconv.Atoi(match[1])
	if err != nil {
		t.Fatalf("parse the summary limit %q: %v", match[1], err)
	}
	summary := strings.Repeat("é", limit)
	requested := request(summary)
	if requested.Code != http.StatusCreated {
		t.Fatalf("request approval with the longest summary: status=%d body=%s", requested.Code, requested.Body.String())
	}
	askID := decodeBody[struct {
		Ask struct {
			ID string `json:"id"`
		} `json:"ask"`
	}](t, requested).Ask.ID
	// Versions 2 to 9 are written directly, so the next version a route writes is the first with
	// two digits.
	if _, err := database.Pool.Exec(context.Background(), `
		insert into artifact_versions (artifact_id, number, markdown, authors)
		select v.artifact_id, n, v.markdown, '[]'
		from artifact_versions v, generate_series(2, 9) n
		where v.artifact_id = $1 and v.number = 1
	`, issue.PrimaryArtifactID); err != nil {
		t.Fatalf("write versions 2 to 9: %v", err)
	}
	if named := dispatchRequest(t, handler, http.MethodPost,
		"/api/v1/artifacts/"+issue.PrimaryArtifactID+"/versions",
		map[string]string{"summary": "revised"}, "alice"); named.Code != http.StatusCreated {
		t.Fatalf("name version 10: status=%d body=%s", named.Code, named.Body.String())
	}
	moved := readAskDetail(t, handler, askID)
	if moved.Question != "Approve spec.md (version 10)? "+summary {
		t.Fatalf("moved question = %q, want version 10 with the summary unchanged", moved.Question)
	}
	if units := docs.AskWordingUnits(moved.Question, approvalAskOptions); units > contracts.DispatchEventBodyMax {
		t.Fatalf("the moved question and its options are %d units, past the %d-unit ask bound", units, contracts.DispatchEventBodyMax)
	}
}

func TestEditedLegacyTableCellPipeDocumentStalesApproval(t *testing.T) {
	t.Parallel()
	var documentService *docs.Service
	handler, database := newInteractionHandler(t, func(database *store.Store) docs.API {
		documentService = docs.New(docs.Deps{Store: database, Settle: time.Hour})
		t.Cleanup(func() { _ = documentService.Shutdown(context.Background()) })
		return documentService
	})
	issue := createInteractionIssue(t, handler, "TEST", "Approved table", "| header |\n| :--- |\n| `one\\|two` |\n")
	approved := dispatchRequest(t, handler, http.MethodPost, "/api/v1/artifacts/"+issue.PrimaryArtifactID+"/reviews", map[string]string{"state": "approved"}, "alice")
	if approved.Code != http.StatusCreated {
		t.Fatalf("approve document: status=%d body=%s", approved.Code, approved.Body.String())
	}
	if _, err := database.Pool.Exec(context.Background(), `
		update artifact_versions set markdown = $2 where artifact_id = $1 and number = 1
	`, issue.PrimaryArtifactID, "| header |\n| :--- |\n| `one|two` |\n"); err != nil {
		t.Fatalf("seed legacy canonical markdown: %v", err)
	}
	if _, err := replaceDocumentText(database, documentService, issue.PrimaryArtifactID, "| header |\n| :--- |\n| `one\\|three` |\n", model.Actor{Kind: "user", ID: "alice"}); err != nil {
		t.Fatalf("edit legacy document: %v", err)
	}
	if named := dispatchRequest(t, handler, http.MethodPost,
		"/api/v1/artifacts/"+issue.PrimaryArtifactID+"/versions",
		map[string]string{"summary": "human edit"}, "alice"); named.Code != http.StatusCreated {
		t.Fatalf("record human version: status=%d body=%s", named.Code, named.Body.String())
	}
	got := readApproval(t, handler, issue.PrimaryArtifactID)
	if got.Approval == nil || got.Approval.State != "stale" || got.Approval.LatestVersion != 2 || got.Approval.Version == nil || *got.Approval.Version != 1 {
		t.Fatalf("approval after editing legacy table = %#v, want stale review v1 at latest v2", got.Approval)
	}
}
func TestHeaderChangesRequestedAnswersTheOpenApprovalAskAndNeedsAReason(t *testing.T) {
	t.Parallel()
	handler, _ := newTestHandlerWithStore(t)
	issue := createInteractionIssue(t, handler, "TEST", "Needs work", "A spec")
	requested := sessionRequest(t, handler, http.MethodPost, "/api/v1/artifacts/"+issue.PrimaryArtifactID+"/approval-requests", map[string]any{"actor": sessionActor()})
	if requested.Code != http.StatusCreated {
		t.Fatalf("request approval: status=%d body=%s", requested.Code, requested.Body.String())
	}
	askID := decodeBody[struct {
		Ask struct {
			ID string `json:"id"`
		} `json:"ask"`
	}](t, requested).Ask.ID

	if missing := dispatchRequest(t, handler, http.MethodPost, "/api/v1/artifacts/"+issue.PrimaryArtifactID+"/reviews", map[string]any{"state": "changes_requested"}, "alice"); missing.Code != http.StatusBadRequest {
		t.Fatalf("changes requested without reason: status=%d body=%s", missing.Code, missing.Body.String())
	}
	if agent := sessionRequest(t, handler, http.MethodPost, "/api/v1/artifacts/"+issue.PrimaryArtifactID+"/reviews", map[string]any{"state": "approved", "actor": sessionActor()}); agent.Code < 400 {
		t.Fatalf("agent wrote a review: status=%d", agent.Code)
	}
	review := dispatchRequest(t, handler, http.MethodPost, "/api/v1/artifacts/"+issue.PrimaryArtifactID+"/reviews", map[string]any{"state": "changes_requested", "reason": "Name the rollback path."}, "alice")
	if review.Code != http.StatusCreated {
		t.Fatalf("request changes: status=%d body=%s", review.Code, review.Body.String())
	}
	got := readApproval(t, handler, issue.PrimaryArtifactID)
	if got.Approval.State != "changes_requested" || got.Approval.Reason == nil || *got.Approval.Reason != "Name the rollback path." || got.Approval.AskID == nil || *got.Approval.AskID != askID {
		t.Fatalf("approval = %#v, want changes_requested with the reason, via the open ask", got.Approval)
	}
	ask := dispatchRequest(t, handler, http.MethodGet, "/api/v1/asks/"+askID, nil, "alice")
	if !strings.Contains(ask.Body.String(), `"state":"answered"`) || !strings.Contains(ask.Body.String(), `"selected":["Request changes"]`) {
		t.Fatalf("approval ask after header review = %s, want answered with Request changes", ask.Body.String())
	}
	log := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues/"+issue.Key+"/events", nil, "alice")
	if !strings.Contains(log.Body.String(), `"type":"artifact.changes_requested"`) || !strings.Contains(log.Body.String(), `"reason":"Name the rollback path."`) {
		t.Fatalf("events = %s, want artifact.changes_requested with the reason", log.Body.String())
	}
}

// specMovedToVersionTwo answers a handler, and the key of an issue there and the id of its spec,
// which has two settled versions, the second an agent's written while a person read the first.
func specMovedToVersionTwo(t *testing.T) (http.Handler, string, string) {
	t.Helper()
	var documentService *docs.Service
	handler, database := newInteractionHandler(t, func(database *store.Store) docs.API {
		documentService = docs.New(docs.Deps{Store: database, Settle: time.Hour})
		t.Cleanup(func() { _ = documentService.Shutdown(context.Background()) })
		return documentService
	})
	issue := createInteractionIssue(t, handler, "TEST", "Review a version", "A spec")
	if _, err := replaceDocumentText(database, documentService, issue.PrimaryArtifactID, "A revised spec", model.Actor{Kind: "session", ID: "session-0123456789abcdef"}); err != nil {
		t.Fatalf("revise document: %v", err)
	}
	if named := dispatchRequest(t, handler, http.MethodPost, "/api/v1/artifacts/"+issue.PrimaryArtifactID+"/versions", map[string]string{"summary": "revised"}, "alice"); named.Code != http.StatusCreated {
		t.Fatalf("settle revised version: status=%d body=%s", named.Code, named.Body.String())
	}
	return handler, issue.Key, issue.PrimaryArtifactID
}

// versionReviewPath is the review route that names the version its caller read, as number
// spells it in the path.
func versionReviewPath(artifactID, number string) string {
	return "/api/v1/artifacts/" + artifactID + "/versions/" + number + "/reviews"
}

// approvalShown is a document's approval as its read serves it, encoded, so a refused review can
// be held to leaving it exactly as it was.
func approvalShown(t *testing.T, handler http.Handler, artifactID string) string {
	t.Helper()
	encoded, err := json.Marshal(readApproval(t, handler, artifactID).Approval)
	if err != nil {
		t.Fatalf("encode the approval: %v", err)
	}
	return string(encoded)
}

// A review that names the version its reviewer read records it only when it is the version the
// review would record, which with no approval request open is the latest settled version. A
// version the document has moved past is refused 409 REVIEW_VERSION_MOVED, naming the version to
// read, and nothing is written - no review, no event, the approval as it was - so `dispatch
// review --version 1` never records version 2 in a person's name.
func TestAReviewNamingAVersionRecordsOnlyTheVersionTheReviewWouldRecord(t *testing.T) {
	t.Parallel()
	handler, issueKey, artifactID := specMovedToVersionTwo(t)
	reviewEvents := func() []string {
		t.Helper()
		var written []string
		for _, event := range issueEvents(t, handler, issueKey) {
			if event.Type != "artifact.approved" && event.Type != "artifact.changes_requested" {
				continue
			}
			var payload struct {
				ArtifactID string `json:"artifact_id"`
				Version    int    `json:"version"`
			}
			if err := json.Unmarshal(event.Payload, &payload); err != nil {
				t.Fatalf("decode %s payload: %v", event.Type, err)
			}
			if payload.ArtifactID == artifactID {
				written = append(written, event.Type+" at version "+strconv.Itoa(payload.Version))
			}
		}
		return written
	}
	approvalBefore := approvalShown(t, handler, artifactID)
	eventsBefore := len(issueEvents(t, handler, issueKey))

	for _, review := range []struct {
		state  string
		reason string
	}{
		{state: "approved"},
		{state: "changes_requested", reason: "Name the rollback path."},
	} {
		moved := dispatchRequest(t, handler, http.MethodPost, versionReviewPath(artifactID, "1"), map[string]any{"state": review.state, "reason": review.reason}, "alice")
		code, text := refusalOf(t, moved)
		if moved.Code != http.StatusConflict || code != "REVIEW_VERSION_MOVED" ||
			text != "the review would record version 2 of spec.md, not version 1: read version 2 and review it" {
			t.Fatalf("%s naming version 1 of a document at version 2: status=%d body=%s, want 409 REVIEW_VERSION_MOVED naming version 2", review.state, moved.Code, moved.Body.String())
		}
	}
	if reviews := listReviews(t, handler, artifactID); len(reviews) != 0 {
		t.Fatalf("reviews after the refusals = %#v, want none", reviews)
	}
	if appended := len(issueEvents(t, handler, issueKey)) - eventsBefore; appended != 0 {
		t.Fatalf("the refused reviews appended %d events, want none", appended)
	}
	if approval := approvalShown(t, handler, artifactID); approval != approvalBefore {
		t.Fatalf("approval after the refusals = %s, want it unchanged from %s", approval, approvalBefore)
	}

	matched := dispatchRequest(t, handler, http.MethodPost, versionReviewPath(artifactID, "2"), map[string]any{"state": "approved"}, "alice")
	if matched.Code != http.StatusCreated {
		t.Fatalf("review naming version 2: status=%d body=%s", matched.Code, matched.Body.String())
	}
	if review := decodeBody[model.ArtifactReview](t, matched); review.Version != 2 || review.State != "approved" || review.Actor.ID != "alice" || review.AskID != nil {
		t.Fatalf("review = %#v, want alice's approval of version 2 answering no ask", review)
	}
	if reviews := listReviews(t, handler, artifactID); len(reviews) != 1 || reviews[0].Version != 2 || reviews[0].State != "approved" {
		t.Fatalf("reviews = %#v, want the one approval of version 2", reviews)
	}
	if written := reviewEvents(); len(written) != 1 || written[0] != "artifact.approved at version 2" {
		t.Fatalf("review events = %v, want the one artifact.approved at version 2", written)
	}
	if got := readApproval(t, handler, artifactID); got.Approval == nil || got.Approval.State != "approved" || got.Approval.Version == nil || *got.Approval.Version != 2 {
		t.Fatalf("approval = %#v, want approved at version 2", got.Approval)
	}
}

// A {number} that is no version of any document, whether zero, a negative number or a word, is
// refused 400 INVALID_REVIEW before the document is read, and nothing is written.
func TestAReviewNamingNoVersionOfTheDocumentIsRefusedWithNothingWritten(t *testing.T) {
	t.Parallel()
	handler, issueKey, artifactID := specMovedToVersionTwo(t)
	approvalBefore := approvalShown(t, handler, artifactID)
	eventsBefore := len(issueEvents(t, handler, issueKey))

	for _, number := range []string{"0", "-1", "two"} {
		refused := dispatchRequest(t, handler, http.MethodPost, versionReviewPath(artifactID, number), map[string]any{"state": "approved"}, "alice")
		if code, _ := refusalOf(t, refused); refused.Code != http.StatusBadRequest || code != "INVALID_REVIEW" {
			t.Fatalf("review naming version %q: status=%d body=%s, want 400 INVALID_REVIEW", number, refused.Code, refused.Body.String())
		}
	}
	if reviews := listReviews(t, handler, artifactID); len(reviews) != 0 {
		t.Fatalf("reviews after the refusals = %#v, want none", reviews)
	}
	if appended := len(issueEvents(t, handler, issueKey)) - eventsBefore; appended != 0 {
		t.Fatalf("the refused reviews appended %d events, want none", appended)
	}
	if approval := approvalShown(t, handler, artifactID); approval != approvalBefore {
		t.Fatalf("approval after the refusals = %s, want it unchanged from %s", approval, approvalBefore)
	}
}

// The version a review names is read only once the credential is known to be that of a person who
// may review (recordArtifactReview), so a caller who may not review is told that, and never that
// its {number} is no version. A credential without the person scope - a machine's broker token
// that names no person, or a personal token holding no scope - and a person's broker token on a
// machine, which holds the person scope and never approve (brokerTokenActor), are each refused 403
// OAUTH_SCOPE_REQUIRED by the row's scope gate (gateRouteScopes), which runs before the handler.
// The person's broker token is refused the same on POST /api/v2/artifacts/{id}/reviews, the
// /api/v2 route that answers this one, with the version in its body, before its decoder reads it.
// A personal token of the same person holding approve
// passes that gate and is refused 400 INVALID_REVIEW, so the number check is live for the callers
// the 403 turned away. None of them writes a review.
func TestAReviewByACallerWhoMayNotReviewIsRefusedForItsCredentialBeforeItsNumber(t *testing.T) {
	t.Parallel()
	rig := newBrokerTokenRig(t)
	caller := newBrokerCaller(t)
	const personToken = "a-person-token-that-would-review"
	rig.broker.Says(personToken, personScopedTokenAnswer(caller.jkt))
	const machineToken = "a-machine-token-naming-no-person"
	rig.broker.Says(machineToken, serviceOnlyToken(caller.jkt))
	unscoped := personalTokenOwnedBy(t, rig.database, brokerTestPerson)
	reviewer := personalTokenOwnedBy(t, rig.database, brokerTestPerson, model.ScopePerson, model.ScopeApprove)

	if created := rig.asPerson(t, http.MethodPost, "/api/v1/projects", map[string]any{
		"key": "REV", "name": "Reviews",
	}); created.Code != http.StatusCreated {
		t.Fatalf("create the project: status=%d body=%s", created.Code, created.Body.String())
	}
	issue := rig.asPerson(t, http.MethodPost, "/api/v1/issues", map[string]any{
		"project": "REV", "title": "Reviewed by callers who may not review", "spec": "# Spec\n\nA passage.",
	})
	if issue.Code != http.StatusCreated {
		t.Fatalf("create the issue: status=%d body=%s", issue.Code, issue.Body.String())
	}
	artifactID := decodeBody[struct {
		PrimaryArtifactID string `json:"primary_artifact_id"`
	}](t, issue).PrimaryArtifactID
	body := map[string]any{"state": "approved"}

	for _, number := range []string{"0", "two"} {
		path := versionReviewPath(artifactID, number)
		// The /api/v2 review names the version in its body, as JSON spells number there.
		var version any = number
		if whole, err := strconv.Atoi(number); err == nil {
			version = whole
		}
		for _, row := range []struct {
			caller string
			send   func() *httptest.ResponseRecorder
			code   string
		}{
			{
				caller: "a machine's broker token naming no person",
				send: func() *httptest.ResponseRecorder {
					return rig.serve(caller.presenting(t, http.MethodPost, path, machineToken, body))
				},
				code: apicode.OAuthScopeRequired.V1Name(),
			},
			{
				caller: "a personal token holding no scope",
				send: func() *httptest.ResponseRecorder {
					return agentRequest(t, rig.handler, http.MethodPost, path, body, unscoped)
				},
				code: apicode.OAuthScopeRequired.V1Name(),
			},
			{
				caller: "a person's broker token on a machine, which never holds approve",
				send: func() *httptest.ResponseRecorder {
					return rig.serve(caller.presenting(t, http.MethodPost, path, personToken, body))
				},
				code: apicode.OAuthScopeRequired.V1Name(),
			},
			{
				caller: "a person's broker token on the /api/v2 route that answers this one",
				send: func() *httptest.ResponseRecorder {
					return rig.serve(caller.presenting(t, http.MethodPost, "/api/v2/artifacts/"+artifactID+"/reviews", personToken,
						map[string]any{"state": "approved", "version": version}))
				},
				code: apicode.OAuthScopeRequired.V1Name(),
			},
		} {
			refused := row.send()
			if code, _ := refusalOf(t, refused); refused.Code != http.StatusForbidden || code != row.code {
				t.Fatalf("%s reviewing version %q: status=%d body=%s, want 403 %s", row.caller, number, refused.Code, refused.Body.String(), row.code)
			}
		}
		live := agentRequest(t, rig.handler, http.MethodPost, path, body, reviewer)
		if code, _ := refusalOf(t, live); live.Code != http.StatusBadRequest || code != "INVALID_REVIEW" {
			t.Fatalf("the person's own personal token holding approve reviewing version %q: status=%d body=%s, want 400 INVALID_REVIEW", number, live.Code, live.Body.String())
		}
	}
	if reviews := listReviews(t, rig.handler, artifactID); len(reviews) != 0 {
		t.Fatalf("reviews after the refusals = %#v, want none", reviews)
	}
}

// With an approval request open, the review answers it at the version the request names for the
// document, so that is the version a review naming one must name. Every route that writes a
// version moves the open request to it (TestANewVersionMovesTheOpenApprovalAsk), so the two part
// only for a version written straight into artifact_versions, as an older build wrote one; that
// row holds them apart here, and the review is held to the request's version, not the latest. A
// refused review leaves the request open and unanswered, writes no review and appends no event.
func TestAReviewUnderAnOpenRequestMustNameTheVersionTheRequestNames(t *testing.T) {
	t.Parallel()
	handler, database := newTestHandlerWithStore(t)
	issue := createInteractionIssue(t, handler, "TEST", "Review under a request", "A spec")
	requested := sessionRequest(t, handler, http.MethodPost, "/api/v1/artifacts/"+issue.PrimaryArtifactID+"/approval-requests", map[string]any{"actor": sessionActor()})
	if requested.Code != http.StatusCreated {
		t.Fatalf("request approval: status=%d body=%s", requested.Code, requested.Body.String())
	}
	askID := decodeBody[struct {
		Ask struct {
			ID string `json:"id"`
		} `json:"ask"`
	}](t, requested).Ask.ID
	if _, err := database.Pool.Exec(context.Background(), `
		insert into artifact_versions (artifact_id, number, markdown, authors)
		select artifact_id, 2, markdown, authors from artifact_versions where artifact_id = $1 and number = 1
	`, issue.PrimaryArtifactID); err != nil {
		t.Fatalf("write version 2 as an older build would: %v", err)
	}
	askState := func() string {
		t.Helper()
		return decodeBody[struct {
			Ask struct {
				State string `json:"state"`
			} `json:"ask"`
		}](t, dispatchRequest(t, handler, http.MethodGet, "/api/v1/asks/"+askID, nil, "alice")).Ask.State
	}
	approvalBefore := approvalShown(t, handler, issue.PrimaryArtifactID)
	eventsBefore := len(issueEvents(t, handler, issue.Key))

	latest := dispatchRequest(t, handler, http.MethodPost, versionReviewPath(issue.PrimaryArtifactID, "2"), map[string]any{"state": "approved"}, "alice")
	code, text := refusalOf(t, latest)
	if latest.Code != http.StatusConflict || code != "REVIEW_VERSION_MOVED" ||
		text != "the review would record version 1 of spec.md, not version 2: read version 1 and review it" {
		t.Fatalf("review naming the latest version under a request for version 1: status=%d body=%s, want 409 REVIEW_VERSION_MOVED naming version 1", latest.Code, latest.Body.String())
	}
	if reviews := listReviews(t, handler, issue.PrimaryArtifactID); len(reviews) != 0 {
		t.Fatalf("reviews after the refusal = %#v, want none", reviews)
	}
	if state := askState(); state != "open" {
		t.Fatalf("approval request after the refusal is %s, want it still open", state)
	}
	if appended := len(issueEvents(t, handler, issue.Key)) - eventsBefore; appended != 0 {
		t.Fatalf("the refused review appended %d events, want none", appended)
	}
	if approval := approvalShown(t, handler, issue.PrimaryArtifactID); approval != approvalBefore {
		t.Fatalf("approval after the refusal = %s, want it unchanged from %s", approval, approvalBefore)
	}

	answered := dispatchRequest(t, handler, http.MethodPost, versionReviewPath(issue.PrimaryArtifactID, "1"), map[string]any{"state": "approved"}, "alice")
	if answered.Code != http.StatusCreated {
		t.Fatalf("review naming the request's version: status=%d body=%s", answered.Code, answered.Body.String())
	}
	if review := decodeBody[model.ArtifactReview](t, answered); review.Version != 1 || review.State != "approved" || review.AskID == nil || *review.AskID != askID {
		t.Fatalf("review = %#v, want an approval of version 1 answering %s", review, askID)
	}
	if state := askState(); state != "answered" {
		t.Fatalf("approval request after the review is %s, want it answered", state)
	}
	if counts := askEventCounts(t, handler, issue.Key, askID); counts["ask.answered"] != 1 || counts["artifact.approved"] != 1 {
		t.Fatalf("events of the request after the review = %#v, want it answered once and one approval carrying it", counts)
	}
}

// An architect writes a spec whose decisions are ask blocks and a human approves it straight
// away. Settlement indexes those blocks seconds later, over words nobody has touched since. A
// version minted for that indexing staled an approval a human had just given and closed Legion's
// design gate with nothing in the event log to explain it (LEGION-273); the approval carry would
// now carry the approval to it instead, a version and an artifact.approved event nothing explains,
// so settlement mints none and the approval stays at the version the human approved.
func TestApprovedSpecStaysApprovedThroughItsAskBlockSettlement(t *testing.T) {
	t.Parallel()
	handler, _ := blockAskHandler(t)
	issue := createInteractionIssue(t, handler, "TEST", "Approve the decisions", "Context\n\n"+transportAsk)
	approved := dispatchRequest(t, handler, http.MethodPost, "/api/v1/artifacts/"+issue.PrimaryArtifactID+"/reviews", map[string]any{"state": "approved"}, "alice")
	if approved.Code != http.StatusCreated {
		t.Fatalf("approve the spec: status=%d body=%s", approved.Code, approved.Body.String())
	}
	if got := readApproval(t, handler, issue.PrimaryArtifactID); got.Approval.State != "approved" || got.Approval.LatestVersion != 1 {
		t.Fatalf("approval of the spec as written = %#v, want approved at version 1", got.Approval)
	}

	// The settlement has run once it has indexed the ask block.
	awaitIndexedAskBlock(t, handler, issue.PrimaryArtifactID, "decision", "Which transport?")
	got := readApproval(t, handler, issue.PrimaryArtifactID)
	if got.Approval.State != "approved" || got.Approval.LatestVersion != 1 || got.Approval.Version == nil || *got.Approval.Version != 1 {
		t.Fatalf("approval after the settlement that indexed the block = %#v, want it still approved at version 1", got.Approval)
	}
}

// Each review keeps the sequence of the artifact.* event it appended on its issue, and the
// approval read returns the latest review's as `seq` beside its `at`, which equals the event's own
// created_at: one transaction writes both. A person who requests changes twice with the same
// reason at one version writes two reviews the read tells apart by their sequences. A review
// recorded before Dispatch kept the sequence reads with its `at` and no `seq`.
func TestTheApprovalReadNamesTheLatestReviewsEventSequence(t *testing.T) {
	t.Parallel()
	handler, database := newTestHandlerWithStore(t)
	issue := createInteractionIssue(t, handler, "TEST", "Review twice", "A spec")
	type sequencedRead struct {
		Approval struct {
			State string  `json:"state"`
			At    *string `json:"at"`
			Seq   *int64  `json:"seq"`
		} `json:"approval"`
	}
	type reviewEvent struct {
		Seq       int64     `json:"seq"`
		Type      string    `json:"type"`
		CreatedAt time.Time `json:"created_at"`
	}
	latestReviewEvent := func() reviewEvent {
		t.Helper()
		response := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues/"+issue.Key+"/events?order=desc&limit=1", nil, "alice")
		if response.Code != http.StatusOK {
			t.Fatalf("read events: status=%d body=%s", response.Code, response.Body.String())
		}
		events := decodeBody[[]reviewEvent](t, response)
		if len(events) != 1 || events[0].Type != "artifact.changes_requested" {
			t.Fatalf("newest event = %#v, want the review's artifact.changes_requested", events)
		}
		return events[0]
	}
	var seqs []int64
	for range 2 {
		review := dispatchRequest(t, handler, http.MethodPost, "/api/v1/artifacts/"+issue.PrimaryArtifactID+"/reviews",
			map[string]any{"state": "changes_requested", "reason": "Name the rollback path."}, "alice")
		if review.Code != http.StatusCreated {
			t.Fatalf("request changes: status=%d body=%s", review.Code, review.Body.String())
		}
		event := latestReviewEvent()
		read := decodeBody[sequencedRead](t, dispatchRequest(t, handler, http.MethodGet, "/api/v1/artifacts/"+issue.PrimaryArtifactID, nil, "alice"))
		if read.Approval.State != "changes_requested" || read.Approval.Seq == nil || *read.Approval.Seq != event.Seq {
			t.Fatalf("approval = %#v, want changes_requested naming its event's sequence %d", read.Approval, event.Seq)
		}
		at, err := time.Parse(time.RFC3339Nano, *read.Approval.At)
		if err != nil || !at.Equal(event.CreatedAt) {
			t.Fatalf("approval at = %v (%v), want its event's created_at %s", read.Approval.At, err, event.CreatedAt)
		}
		seqs = append(seqs, event.Seq)
	}
	if seqs[1] <= seqs[0] {
		t.Fatalf("review sequences = %v, want the second review's later than the first's", seqs)
	}

	// A review recorded before the column (event_seq null) reads with its time and no sequence.
	if _, err := database.Pool.Exec(context.Background(), `update artifact_reviews set event_seq = null where artifact_id = $1`, issue.PrimaryArtifactID); err != nil {
		t.Fatalf("clear the reviews' sequences: %v", err)
	}
	read := decodeBody[sequencedRead](t, dispatchRequest(t, handler, http.MethodGet, "/api/v1/artifacts/"+issue.PrimaryArtifactID, nil, "alice"))
	if read.Approval.Seq != nil || read.Approval.At == nil {
		t.Fatalf("approval of a review with no recorded sequence = %#v, want its at and no seq", read.Approval)
	}
}

// The approval read names the review whose event committed last, not the one whose transaction
// started last. Two reviews are written here as two real transactions: the second begins first and
// takes the document owner's lock after the first commits, so it carries the earlier created_at
// (its transaction's start) and the later event sequence. The read must name it, since every
// reader of the approval — the Legion daemon's design gate above all — decides from the newest
// review.
func TestTheApprovalReadNamesTheReviewThatCommittedLast(t *testing.T) {
	t.Parallel()
	handler, database, deps := newTestServer(t, testServerOptions{})
	issue := createInteractionIssue(t, handler, "TEST", "Review order", "A spec")
	artifact := decodeBody[model.Artifact](t, dispatchRequest(t, handler, http.MethodGet, "/api/v1/artifacts/"+issue.PrimaryArtifactID, nil, "alice"))
	ctx := context.Background()
	// The delayed transaction begins before the first review, so its now() — the artifact_reviews
	// created_at default — is earlier than that review's.
	delayed, err := database.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin the delayed review's transaction: %v", err)
	}
	defer func() { _ = delayed.Rollback(ctx) }()
	if _, err := delayed.Exec(ctx, "select now()"); err != nil {
		t.Fatalf("start the delayed review's transaction clock: %v", err)
	}
	response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/artifacts/"+issue.PrimaryArtifactID+"/reviews",
		map[string]any{"state": "changes_requested", "reason": "Name the rollback path."}, "alice")
	if response.Code != http.StatusCreated {
		t.Fatalf("request changes: status=%d body=%s", response.Code, response.Body.String())
	}
	first := decodeBody[model.ArtifactReview](t, response)
	// The production statements, sent as one batch of their own, so no time or sequence is
	// fabricated: a route sends them in its write phase instead (docs.Ledger.Commit).
	reason := "And name who runs the restore."
	second, event, err := writeReviewInTx(ctx, delayed, deps.Events, artifact, first.Version, "changes_requested",
		docs.ReviewKindPerson, model.Actor{Kind: "user", ID: "alice"}, &reason, nil)
	if err != nil {
		t.Fatalf("write the delayed review: %v", err)
	}
	if err := delayed.Commit(ctx); err != nil {
		t.Fatalf("commit the delayed review: %v", err)
	}
	// The HTTP review response carries no sequence (EventSeq is not serialized), so read the first
	// review's from its row.
	var firstSeq int64
	if err := database.Pool.QueryRow(ctx, `select event_seq from artifact_reviews where id = $1`, first.ID).Scan(&firstSeq); err != nil {
		t.Fatalf("read the first review's sequence: %v", err)
	}
	if !second.CreatedAt.Before(first.CreatedAt) || second.EventSeq == nil || *second.EventSeq <= firstSeq {
		t.Fatalf("delayed review at=%s seq=%v, first at=%s seq=%d; want the delayed one earlier in time and later in sequence",
			second.CreatedAt, second.EventSeq, first.CreatedAt, firstSeq)
	}
	type orderedRead struct {
		Approval struct {
			Reason *string `json:"reason"`
			Seq    *int64  `json:"seq"`
		} `json:"approval"`
	}
	got := decodeBody[orderedRead](t, dispatchRequest(t, handler, http.MethodGet, "/api/v1/artifacts/"+issue.PrimaryArtifactID, nil, "alice"))
	if got.Approval.Seq == nil || *got.Approval.Seq != int64(event.Seq) || got.Approval.Reason == nil || *got.Approval.Reason != reason {
		t.Fatalf("approval = %#v, want the review that committed last (sequence %d, reason %q)", got.Approval, event.Seq, reason)
	}
	// The reviews list names the same order: the delayed review, which committed last, first.
	listed := documentReviews(t, handler, issue.PrimaryArtifactID)
	if len(listed) != 2 || listed[0].ID != second.ID || listed[1].ID != first.ID {
		ids := make([]string, len(listed))
		for i, review := range listed {
			ids[i] = review.ID
		}
		t.Fatalf("reviews listed %v, want the delayed review %s, which committed last, before %s", ids, second.ID, first.ID)
	}
}

// writeReviewInTx writes one review of kind in tx through the statements every production review
// goes through (docs.QueueReview), sent as a batch of their own (store.RunWrite) rather than in a
// route's write phase, for a test that holds a transaction of its own open. The review is no carry,
// as every review but writeCarriedReview's: its insert names carries_version null. It returns the
// review and its event as the batch left them; the caller commits tx and publishes the event.
func writeReviewInTx(
	ctx context.Context,
	tx pgx.Tx,
	broker *events.Broker,
	artifact model.Artifact,
	version int,
	state, kind string,
	actor model.Actor,
	reason *string,
	askID *string,
) (model.ArtifactReview, model.Event, error) {
	var review model.ArtifactReview
	var event model.Event
	if err := store.RunWrite(ctx, tx, func(b *store.WriteBatch) error {
		return docs.QueueReview(b, broker, artifact, version, state, kind, actor, reason, askID, func(written model.ArtifactReview, appended model.Event) {
			review, event = written, appended
		})
	}); err != nil {
		return model.ArtifactReview{}, model.Event{}, err
	}
	return review, event, nil
}

// All three review routes carry the body session on the person's act, as an answer does.
// The review, its event and the approval answer must agree; a direct person's review has no act.
func TestAReviewBodyNamesTheActingSessionWithoutChangingThePerson(t *testing.T) {
	t.Parallel()
	rig := newApproveOnlyRig(t, testServerOptions{})
	personal := mintPersonalToken(t, rig.handler, "alice", actingTokenName, nil)
	for _, route := range []struct {
		name, project, prefix string
		versioned             bool
	}{
		{"unversioned", "RAA", "/api/v1", false},
		{"versioned", "RAB", "/api/v1", true},
		{"v2", "RAC", "/api/v2", false},
	} {
		t.Run(route.name, func(t *testing.T) {
			issue := createInteractionIssue(t, rig.handler, route.project, "The review names its agent", "A spec")
			path := route.prefix + "/artifacts/" + issue.PrimaryArtifactID + "/reviews"
			if route.versioned {
				path = versionReviewPath(issue.PrimaryArtifactID, "1")
			}
			body := func(session string) map[string]any {
				input := map[string]any{
					"state": "approved",
					"actor": map[string]any{"kind": "session", "id": session, "owner": "mallory", "proven": true},
				}
				if route.prefix == "/api/v2" {
					input["version"] = 1
				}
				return input
			}
			before := len(issueEvents(t, rig.handler, issue.Key))
			refused := rig.send(t, rig.approveOnly, http.MethodPost, path, body("another-session"))
			if refused.Code != http.StatusForbidden || responseCode(t, refused) != "ACTOR_SESSION_MISMATCH" {
				t.Fatalf("review naming another session: status=%d body=%s, want 403 ACTOR_SESSION_MISMATCH", refused.Code, refused.Body.String())
			}
			if reviews := listReviews(t, rig.handler, issue.PrimaryArtifactID); len(reviews) != 0 {
				t.Fatalf("the refused review wrote reviews: %+v", reviews)
			}
			if after := len(issueEvents(t, rig.handler, issue.Key)); after != before {
				t.Fatalf("the refused review appended %d events", after-before)
			}
			// A supplied session grants no approve scope to the box's person-scoped token.
			refused = rig.send(t, rig.person, http.MethodPost, path, body(brokerTestSession))
			assertScopeRefused(t, "a body session without approve", refused, model.ScopeApprove)

			requested := sessionRequest(t, rig.handler, http.MethodPost,
				"/api/v1/artifacts/"+issue.PrimaryArtifactID+"/approval-requests",
				map[string]any{"actor": sessionActor()})
			if requested.Code != http.StatusCreated {
				t.Fatalf("request approval: status=%d body=%s", requested.Code, requested.Body.String())
			}
			request := decodeBody[struct {
				Ask model.Ask `json:"ask"`
			}](t, requested)
			reviewed := agentRequest(t, rig.handler, http.MethodPost, path, body(actingSession), personal.Token)
			if reviewed.Code != http.StatusCreated {
				t.Fatalf("review with the session in the body: status=%d body=%s", reviewed.Code, reviewed.Body.String())
			}
			review := decodeBody[model.ArtifactReview](t, reviewed)
			if review.AskID == nil || *review.AskID != request.Ask.ID {
				t.Fatalf("review = %+v, want it to answer approval ask %s", review, request.Ask.ID)
			}
			for what, actor := range map[string]model.Actor{
				"the review":          review.Actor,
				"the stored review":   listReviews(t, rig.handler, issue.PrimaryArtifactID)[0].Actor,
				"the review event":    newestEventActor(t, rig.handler, issue.Key, "artifact.approved"),
				"the approval answer": latestAskEventActor(t, rig.database, request.Ask.ID, "ask.answered"),
			} {
				requirePersonActor(t, what, actor, "alice")
				requireActingToken(t, what, actor.Act, actingSession, personal, model.ScopePerson, model.ScopeApprove)
				if actor.Act.SessionProven {
					t.Fatalf("%s proved a session the body alone named", what)
				}
			}
			requireActingToken(t, "the stored approval answer", storedAskAnswer(t, rig.database, request.Ask.ID).Act,
				actingSession, personal, model.ScopePerson, model.ScopeApprove)

			agreed := rig.send(t, rig.approveOnly, http.MethodPost, path, body(brokerTestSession))
			if agreed.Code != http.StatusCreated {
				t.Fatalf("review naming the credential's own session: status=%d body=%s", agreed.Code, agreed.Body.String())
			}
			brokerReview := decodeBody[model.ArtifactReview](t, agreed)
			requirePersonActor(t, "the broker review", brokerReview.Actor, brokerTestPerson)
			if act := brokerReview.Actor.Act; act == nil || act.Session != brokerTestSession || !act.SessionProven {
				t.Fatalf("broker review's act = %+v, want its proven session %s", act, brokerTestSession)
			}

			for _, supplied := range []bool{false, true} {
				direct := body(actingSession)
				if !supplied {
					delete(direct, "actor")
				}
				reviewed = dispatchRequest(t, rig.handler, http.MethodPost, path, direct, "alice")
				if reviewed.Code != http.StatusCreated {
					t.Fatalf("direct review (body actor %t): status=%d body=%s", supplied, reviewed.Code, reviewed.Body.String())
				}
				directReview := decodeBody[model.ArtifactReview](t, reviewed)
				requirePersonActor(t, "the direct review", directReview.Actor, "alice")
				if directReview.Actor.Act != nil {
					t.Fatalf("the direct review carries an act: %+v", directReview.Actor.Act)
				}
			}
		})
	}
}
