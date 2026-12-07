package api

import (
	"net/http"
	"net/url"
	"slices"
	"testing"
	"time"
)

// TestTheIssueReadAtACutSendsTheCandidateForms reads an issue at a cut through the handler,
// GET /api/v1/issues/{key}?as_of=, the one issue read that takes a cut, and holds that the
// statements the read sends carry this change's three statements at the cut (issueRowStatementAtCut
// with issueProgressLateralAtCut, issueChildrenStatementAtCut and issueBlocksStatementAtCut, each
// bound to the cut) and none of main's. At a cut the store sends a batch one statement at a time
// in its read-only transaction (store's cutBatchResults), so each is a statement the counter
// counts on its own. ao-bounded and ao-same read the statements themselves, bound by hand: a read
// that sent main's statements at a cut would answer what this change's answer, pass both, and
// build the state of every issue in the database on each call.
func TestTheIssueReadAtACutSendsTheCandidateForms(t *testing.T) {
	t.Parallel()
	requireTheRowAtCutArguments(t)
	counter := &roundTrips{}
	options, database := tracedIssueReadOptions(t, counter)
	options.testHooks = true
	handler, _, _, served := newRegisteredTestServer(t, options)
	settle := func() {
		t.Helper()
		asOfWrite(t, handler, http.MethodPost, "/api/v1/artifacts/_test/quiesce", nil, "alice")
		awaitBackgroundWrites(t, served)
		safeHorizon(t, served)
	}
	asOfWrite(t, handler, http.MethodPost, "/api/v1/projects", map[string]string{"key": "AORT", "name": "The read at a cut, through the route"}, "alice")
	subject := createAtCutIssue(t, handler, "AORT", "The subject", nil)
	createAtCutIssue(t, handler, "AORT", "A child", map[string]any{"parent": subject})
	blocked := createAtCutIssue(t, handler, "AORT", "Blocked by the subject", nil)
	asOfWrite(t, handler, http.MethodPatch, "/api/v1/issues/"+blocked, map[string]any{"blocked_by": []string{subject}}, "alice")
	cut := cutAfterSettling(t, database, settle)
	counter.takeBatched()

	candidates, mains := candidateCutReads.at(t, cut), mainCutReads.at(t, cut)
	asOf := url.QueryEscape(cut.Time().Format(time.RFC3339Nano))
	target := "/api/v1/issues/" + subject + "?as_of=" + asOf
	response := countedGet(t, handler, target)
	sent, _ := counter.takeBatched()
	if response.Code != http.StatusOK {
		t.Fatalf("GET %s: status=%d body=%s", target, response.Code, response.Body.String())
	}
	for _, read := range []struct{ name, candidate, main string }{
		{cutRowRead, candidates.row, mains.row},
		{cutChildrenRead, candidates.children, mains.children},
		{cutBlockedRead, candidates.blocks, mains.blocks},
	} {
		if !slices.Contains(sent, read.candidate) {
			t.Errorf("GET %s sent no %s read in its candidate form at the cut; it sent %v",
				target, read.name, issueReadStatementNames(sent))
		}
		if slices.Contains(sent, read.main) {
			t.Errorf("GET %s sent main's %s read at the cut, which builds the state of every issue", target, read.name)
		}
	}
}
