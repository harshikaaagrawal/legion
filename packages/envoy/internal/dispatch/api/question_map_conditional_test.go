package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/access"
	"github.com/sjawhar/envoy/internal/dispatch/auth"
	"github.com/sjawhar/envoy/internal/dispatch/graphstore"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
)

// conditionalQuestionMapServer is a test server with an untraced identity pool, a traced store
// pool, and a wire-level SentStatements recorder so each question-map poll records its exact
// statements and verifies the revision-table and conditional-read invariants.
type conditionalQuestionMapServer struct {
	handler  http.Handler
	database *store.Store
	served   *server
	sent     *storetest.SentStatements
	counter  *roundTrips
	seal     questionMapETagSeal
}

func newConditionalQuestionMapServer(t *testing.T, opts testServerOptions) conditionalQuestionMapServer {
	t.Helper()
	database := opts.store
	if database == nil {
		database = storetest.Open(t)
	}
	sent := &storetest.SentStatements{}
	counter := &roundTrips{}
	recorded := storetest.SentStore(t, database, sent)
	traced := &store.Store{Pool: storetest.Traced(t, recorded.Pool, counter, nil)}
	opts.store = traced
	if opts.identity == nil {
		opts.identity = headerIdentity(database)
	}
	handler, _, deps, served := newRegisteredTestServer(t, opts)
	return conditionalQuestionMapServer{
		handler:  handler,
		database: database,
		served:   served,
		sent:     sent,
		counter:  counter,
		seal:     newQuestionMapETagSeal(deps.QuestionMapETagKeys),
	}
}

func (s conditionalQuestionMapServer) poll(t *testing.T, login, kind, id string, ifNoneMatch ...string) (*httptest.ResponseRecorder, []storetest.SentStatement) {
	t.Helper()
	return s.pollPath(t, login, "/api/v1/references/questions?kind="+url.QueryEscape(kind)+"&id="+url.QueryEscape(id), ifNoneMatch...)
}

func (s conditionalQuestionMapServer) pollPath(t *testing.T, login, target string, ifNoneMatch ...string) (*httptest.ResponseRecorder, []storetest.SentStatement) {
	t.Helper()
	before := len(s.sent.Statements())
	s.counter.take()
	ctx := context.WithValue(context.Background(), countedRead{}, true)
	req := httptest.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if login != "" {
		req.Header.Set("X-Dispatch-User", login)
	}
	for _, value := range ifNoneMatch {
		req.Header.Add("If-None-Match", value)
	}
	rec := httptest.NewRecorder()
	s.handler.ServeHTTP(rec, req)
	traced := s.counter.take()
	if blind := s.sent.Blind(); len(blind) != 0 {
		t.Fatalf("SentStatements blind: %q", blind)
	}
	recorded := s.sent.Statements()[before:]
	matched := make([]bool, len(recorded))
	var statements []storetest.SentStatement
	for _, sql := range traced {
		if transactionControl(sql) {
			continue
		}
		for i, stmt := range recorded {
			if matched[i] || stmt.SQL != sql {
				continue
			}
			matched[i] = true
			statements = append(statements, stmt)
			break
		}
	}
	return rec, statements
}

func (s conditionalQuestionMapServer) pollAsAgent(t *testing.T, kind, id string, ifNoneMatch ...string) *httptest.ResponseRecorder {
	t.Helper()
	target := "/api/v1/references/questions?kind=" + url.QueryEscape(kind) + "&id=" + url.QueryEscape(id)
	req := httptest.NewRequest(http.MethodGet, target, nil)
	req.Header.Set("Authorization", "Bearer agent-token")
	for _, value := range ifNoneMatch {
		req.Header.Add("If-None-Match", value)
	}
	rec := httptest.NewRecorder()
	s.handler.ServeHTTP(rec, req)
	return rec
}

var qmSQLTablePattern = regexp.MustCompile(`(?i)\b(?:from|join)\s+([a-z_][a-z0-9_]*)`)

func requireOnlyRevisionTablesSQL(t *testing.T, stmts []storetest.SentStatement, what string) {
	t.Helper()
	if len(stmts) != 1 {
		var sqls []string
		for _, st := range stmts {
			sqls = append(sqls, st.SQL)
		}
		t.Fatalf("%s: 304 sent %d statements, want exactly 1: %q", what, len(stmts), sqls)
	}
	allowed := map[string]bool{
		"question_document_revisions": true,
		"question_owner_revisions":    true,
		"question_project_revisions":  true,
	}
	matches := qmSQLTablePattern.FindAllStringSubmatch(stmts[0].SQL, -1)
	if len(matches) == 0 {
		t.Fatalf("%s: 304 SQL named no tables: %s", what, stmts[0].SQL)
	}
	for _, m := range matches {
		tbl := strings.ToLower(m[1])
		if !allowed[tbl] {
			t.Fatalf("%s: 304 SQL named table %q outside the three revision tables: %s", what, tbl, stmts[0].SQL)
		}
	}
}

func require304(t *testing.T, s conditionalQuestionMapServer, login, kind, id, tag, what string) {
	t.Helper()
	res, stmts := s.poll(t, login, kind, id, tag)
	if res.Code != http.StatusNotModified {
		t.Fatalf("%s: status=%d body=%s, want 304", what, res.Code, res.Body.String())
	}
	if res.Body.Len() != 0 {
		t.Errorf("%s: 304 body=%q, want empty", what, res.Body.String())
	}
	if got := res.Header().Get("ETag"); got != tag {
		t.Errorf("%s: 304 ETag=%q, want %q", what, got, tag)
	}
	if kind != "artifact" {
		if got := res.Header().Get("Cache-Control"); got != sourceQuestionsCacheControl {
			t.Errorf("%s: 304 Cache-Control=%q, want %q", what, got, sourceQuestionsCacheControl)
		}
		if !variesOnCookie(res.Header()) {
			t.Errorf("%s: 304 Vary=%q missing Cookie", what, res.Header().Values("Vary"))
		}
	} else {
		if got := res.Header().Get("Cache-Control"); got != "" {
			t.Errorf("%s: artifact 304 Cache-Control=%q, want empty", what, got)
		}
		if variesOnCookie(res.Header()) {
			t.Errorf("%s: artifact 304 Vary=%q should not name Cookie", what, res.Header().Values("Vary"))
		}
	}
	requireOnlyRevisionTablesSQL(t, stmts, what)
}

func requireFreshTag(t *testing.T, s conditionalQuestionMapServer, login, kind, id, what string) (string, questionMapAnswer) {
	t.Helper()
	res, _ := s.poll(t, login, kind, id)
	if res.Code != http.StatusOK {
		t.Fatalf("%s: status=%d body=%s, want 200", what, res.Code, res.Body.String())
	}
	etag := res.Header().Get("ETag")
	if !strings.HasPrefix(etag, `"qm3.`) || !strings.HasSuffix(etag, `"`) {
		t.Fatalf("%s: ETag=%q, want quoted \"qm3....\"", what, etag)
	}
	return etag, decodeBody[questionMapAnswer](t, res)
}

func requireInvalidatedMatchesNoTag(t *testing.T, s conditionalQuestionMapServer, login, kind, id, oldTag, what string) string {
	t.Helper()
	withTag, _ := s.poll(t, login, kind, id, oldTag)
	noTag, _ := s.poll(t, login, kind, id)
	if withTag.Code == http.StatusNotModified {
		t.Fatalf("%s: old tag answered 304, want fresh answer (%d)", what, noTag.Code)
	}
	if withTag.Code != noTag.Code {
		t.Fatalf("%s: with old tag status=%d body=%s, without tag status=%d body=%s",
			what, withTag.Code, withTag.Body.String(), noTag.Code, noTag.Body.String())
	}
	if withTag.Body.String() != noTag.Body.String() {
		t.Fatalf("%s: with old tag body=%s, without tag body=%s", what, withTag.Body.String(), noTag.Body.String())
	}
	newTag := withTag.Header().Get("ETag")
	if withTag.Code == http.StatusOK && newTag != "" {
		require304(t, s, login, kind, id, newTag, what+" (re-poll with new tag)")
	}
	return newTag
}

func qmInsertVersion(t *testing.T, db *store.Store, artifactID, markdown string) int {
	t.Helper()
	var num int
	if err := db.Pool.QueryRow(context.Background(), `
		insert into artifact_versions (artifact_id, number, markdown)
		values ($1::uuid, (select coalesce(max(number), 0) + 1 from artifact_versions where artifact_id = $1::uuid), $2)
		returning number
	`, artifactID, markdown).Scan(&num); err != nil {
		t.Fatalf("insert version for %s: %v", artifactID, err)
	}
	return num
}

func qmSeedBlockAndCopyTuple(t *testing.T, db *store.Store, artifactID, blockID, blockType, nodeAddr, sourceAskID string, asserted bool) {
	t.Helper()
	seedExec(t, db, "block graph_node "+nodeAddr, `
		insert into graph_nodes (kind, id, supertag, visibility, state, made_at, made_by, source_event)
		values ('block', $1, 'block', 'project', 'live', now(), '{"kind":"user","id":"alice"}'::jsonb, 0)
		on conflict (kind, id) do nothing
	`, nodeAddr)
	seedExec(t, db, "document_blocks "+blockID, `
		insert into document_blocks (artifact_id, block_id, node_id, type, text_sha256, excerpt, changed_version, changed_at, node_kind, node_address)
		values ($1::uuid, $2, $3, $4, 'sha', 'excerpt', 1, now(), 'block', $5)
		on conflict (artifact_id, block_id) do update
		set type = excluded.type, node_kind = excluded.node_kind, node_address = excluded.node_address
	`, artifactID, blockID, artifactID+"/"+blockID, blockType, nodeAddr)
	seedExec(t, db, "copied_from tuple "+nodeAddr, `
		insert into graph_tuples (from_kind, from_id, kind, to_kind, to_id, at, who, source_event, asserted)
		values ('block', $1, 'copied_from', 'ask', $2, now(), '{"kind":"user","id":"alice"}'::jsonb, 0, $3)
	`, nodeAddr, sourceAskID, asserted)
}

func qmSetNodeVisibility(t *testing.T, db *store.Store, kind, id, vis, madeByJSON string) {
	t.Helper()
	seedExec(t, db, "set node visibility "+kind+"/"+id, `
		insert into graph_nodes (kind, id, supertag, visibility, state, made_at, made_by, source_event)
		values ($1, $2, $1, $3, 'live', now(), $4::jsonb, 0)
		on conflict (kind, id) do update
		set visibility = excluded.visibility, made_by = excluded.made_by
	`, kind, id, vis, madeByJSON)
}

func qmArtifactRefKey(t *testing.T, db *store.Store, artifactID string) string {
	t.Helper()
	var refKey string
	if err := db.Pool.QueryRow(context.Background(), `select ref_key from artifacts where id = $1::uuid`, artifactID).Scan(&refKey); err != nil {
		t.Fatalf("read ref_key for %s: %v", artifactID, err)
	}
	return refKey
}

func qmDocRevision(t *testing.T, db *store.Store, artifactID string) int64 {
	t.Helper()
	var rev int64
	if err := db.Pool.QueryRow(context.Background(), `select coalesce(sum(weight), 0)::bigint from question_document_revisions where artifact_id = $1::uuid`, artifactID).Scan(&rev); err != nil {
		t.Fatalf("read doc rev for %s: %v", artifactID, err)
	}
	return rev
}

// qmCreateIssue ensures project exists (tolerating 409 PROJECT_EXISTS) and creates an issue,
// waiting for its primary spec to settle.
func qmCreateIssue(t *testing.T, handler http.Handler, db *store.Store, project, title, spec string) struct {
	Key               string `json:"key"`
	PrimaryArtifactID string `json:"primary_artifact_id"`
} {
	t.Helper()
	projRes := dispatchRequest(t, handler, http.MethodPost, "/api/v1/projects", map[string]string{
		"key": project, "name": project + " project",
	}, "alice")
	if projRes.Code != http.StatusCreated && projRes.Code != http.StatusConflict {
		t.Fatalf("create project %s: status=%d body=%s", project, projRes.Code, projRes.Body.String())
	}
	issRes := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]any{
		"project": project, "title": title, "spec": spec, "force": true,
	}, "alice")
	if issRes.Code != http.StatusCreated {
		t.Fatalf("create issue in %s: status=%d body=%s", project, issRes.Code, issRes.Body.String())
	}
	issue := decodeBody[struct {
		Key               string `json:"key"`
		PrimaryArtifactID string `json:"primary_artifact_id"`
	}](t, issRes)
	awaitSettled(t, db, issue.PrimaryArtifactID)
	return issue
}

// qmNewDocument uploads a uniquely named document on issueKey and waits for it to settle.
func qmNewDocument(t *testing.T, handler http.Handler, db *store.Store, issueKey, label string) string {
	t.Helper()
	name := fmt.Sprintf("%s-%s.md", label, uuid.NewString()[:8])
	upload := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues/"+issueKey+"/artifacts", map[string]any{
		"content": "# " + label + "\n", "name": name,
	}, "alice")
	if upload.Code != http.StatusCreated {
		t.Fatalf("upload document %s on %s: status=%d body=%s", name, issueKey, upload.Code, upload.Body.String())
	}
	docID := decodeBody[struct {
		Artifact struct {
			ID string `json:"id"`
		} `json:"artifact"`
	}](t, upload).Artifact.ID
	awaitSettled(t, db, docID)
	return docID
}

// TestAQuestionMapPollAnswers304UntilAnInputChanges verifies the conditional-read state table:
// every source shape answers 304 from one statement touching the three revision tables alone,
// every input change invalidates to match a tagless read, every non-input write stays 304,
// and every ineligible shape answers 200 (or 404) with no ETag.
func TestAQuestionMapPollAnswers304UntilAnInputChanges(t *testing.T) {
	t.Parallel()
	srv := newConditionalQuestionMapServer(t, testServerOptions{buildCommit: "build-v1"})
	db := srv.database
	handler := srv.handler

	issue := qmCreateIssue(t, handler, db, "QMC1", "Conditional map primary", "# Spec\n\n"+questionBlockText("q1", "First question?"))
	specID := issue.PrimaryArtifactID
	awaitIndexedAskBlock(t, handler, specID, "q1", "First question?")
	askQ1 := blockAskID(t, handler, issue.Key, "q1")

	// Second document of the same issue holding a copy of askQ1.
	copyDoc := qmNewDocument(t, handler, db, issue.Key, "copy")
	qmInsertVersion(t, db, copyDoc, "# Copy\n\n"+questionBlockText("cq1", "First question?"))
	copyDocRef := qmArtifactRefKey(t, db, copyDoc)
	copyBlockAddr := copyDocRef + "#cq1"
	qmSeedBlockAndCopyTuple(t, db, copyDoc, "cq1", "ask", copyBlockAddr, askQ1, true)

	// Comment chain of depth 3 (root at depth 0, reply at depth 3), comment replying to askQ1, and issue message.
	chain := replyChain(t, db, issue.Key, "", 3)
	askReplyComment := uuid.NewString()
	seedExec(t, db, "comment replying to ask", `
		insert into comments (id, issue_key, author, body, ask_id)
		values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'About #q1', $3::uuid)
	`, askReplyComment, issue.Key, askQ1)
	issueMsg := uuid.NewString()
	seedExec(t, db, "issue message", `
		insert into messages (id, issue_key, author, body)
		values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'Message noting #q1')
	`, issueMsg, issue.Key)

	// 1. All seven source shapes answer 200 with ETag, then 304 from 1 revision-table-only statement.
	t.Run("all source shapes answer 304 from one revision statement", func(t *testing.T) {
		shapes := []struct{ name, kind, id string }{
			{"artifact", "artifact", specID},
			{"artifact with copy", "artifact", copyDoc},
			{"ask", "ask", askQ1},
			{"comment depth 0", "comment", chain[0]},
			{"comment depth 3", "comment", chain[3]},
			{"comment replying to ask", "comment", askReplyComment},
			{"issue message", "message", issueMsg},
		}
		for _, sh := range shapes {
			tag, _ := requireFreshTag(t, srv, "alice", sh.kind, sh.id, sh.name)
			require304(t, srv, "alice", sh.kind, sh.id, tag, sh.name)
		}
	})

	// 2. Changed-input rows.
	t.Run("changed inputs invalidate the tag to match a tagless read", func(t *testing.T) {
		// 2a. New version of the document.
		tag, _ := requireFreshTag(t, srv, "alice", "artifact", specID, "before new version")
		qmInsertVersion(t, db, specID, "# Spec\n\n"+questionBlockText("q1", "First question?")+"\n"+questionBlockText("q2", "Second question?"))
		requireInvalidatedMatchesNoTag(t, srv, "alice", "artifact", specID, tag, "new version of document")

		// 2b. Question text via new version, and via PATCH /api/v1/asks/{id}.
		tag, _ = requireFreshTag(t, srv, "alice", "artifact", specID, "before question text version")
		qmInsertVersion(t, db, specID, "# Spec\n\n"+questionBlockText("q1", "Reworded via version?"))
		requireInvalidatedMatchesNoTag(t, srv, "alice", "artifact", specID, tag, "question text via new version")

		tag, _ = requireFreshTag(t, srv, "alice", "artifact", specID, "before PATCH ask question")
		patched := dispatchRequest(t, handler, http.MethodPatch, "/api/v1/asks/"+askQ1, map[string]any{"question": "Reworded via PATCH?"}, "alice")
		if patched.Code != http.StatusOK {
			t.Fatalf("PATCH ask question: status=%d body=%s", patched.Code, patched.Body.String())
		}
		// The PATCH can answer before settlement versions the live tree and moves the document's
		// revision. Wait for settlement to finish before asserting a stable 304 with the new tag.
		awaitSettledDocuments(t, db)
		requireInvalidatedMatchesNoTag(t, srv, "alice", "artifact", specID, tag, "PATCH ask question")

		// 2c. Block ask state: answered, then resolved (reopen or second block ask resolved).
		tag, _ = requireFreshTag(t, srv, "alice", "artifact", specID, "before answer block ask")
		readAsk := readBlockAsk(t, handler, askQ1)
		ans := dispatchRequest(t, handler, http.MethodPost, "/api/v1/asks/"+askQ1+"/answer", map[string]any{
			"text": "Option A.", "expected_edited_at": readAsk.EditedAt,
		}, "alice")
		if ans.Code != http.StatusOK {
			t.Fatalf("answer block ask: status=%d body=%s", ans.Code, ans.Body.String())
		}
		// A settlement deletes its pending row before its callback ends, so awaitSettled can return early.
		// A later live write, even askQRes's resolve with no room change, can take over the
		// running settlement and rearm its callback. The late callback can overwrite raw fixture
		// versions with the live tree. Wait for all document work before the stable-tag assertion
		// and askQRes insertion. The room must leave askQRes alone because its live tree lacks
		// askQRes's block.
		awaitSettledDocuments(t, db)
		requireInvalidatedMatchesNoTag(t, srv, "alice", "artifact", specID, tag, "block ask answered")

		askQRes := uuid.NewString()
		qmInsertVersion(t, db, specID, "# Spec\n\n"+questionBlockText("q1", "Reworded via PATCH?")+"\n"+questionBlockText("qres", "Resolve me?"))
		seedExec(t, db, "block ask qres", `
			insert into asks (id, issue_key, author, question, block_artifact_id, block_id)
			values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'Resolve me?', $3::uuid, 'qres')
		`, askQRes, issue.Key, specID)
		seedAskOpenedEvent(t, db, issue.Key, askQRes)
		tag, _ = requireFreshTag(t, srv, "alice", "artifact", specID, "before resolve block ask")
		resAsk := dispatchRequest(t, handler, http.MethodPost, "/api/v1/asks/"+askQRes+"/resolve", map[string]any{
			"kind": "resolved", "reason": "No longer needed.",
		}, "alice")
		if resAsk.Code != http.StatusOK {
			t.Fatalf("resolve block ask: status=%d body=%s", resAsk.Code, resAsk.Body.String())
		}
		requireInvalidatedMatchesNoTag(t, srv, "alice", "artifact", specID, tag, "block ask resolved")

		// 2d. Ask moved into a block and out of it (raw SQL).
		freeAsk := uuid.NewString()
		seedExec(t, db, "free ask", `
			insert into asks (id, issue_key, author, question)
			values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'Moved?')
		`, freeAsk, issue.Key)
		qmInsertVersion(t, db, specID, "# Spec\n\n"+questionBlockText("q1", "Reworded via PATCH?")+"\n"+questionBlockText("qmove", "Moved?"))
		tag, _ = requireFreshTag(t, srv, "alice", "artifact", specID, "before ask moved into block")
		seedExec(t, db, "move ask into block", `update asks set block_artifact_id = $1::uuid, block_id = 'qmove' where id = $2::uuid`, specID, freeAsk)
		tag = requireInvalidatedMatchesNoTag(t, srv, "alice", "artifact", specID, tag, "ask moved into block")
		seedExec(t, db, "move ask out of block", `update asks set block_artifact_id = null, block_id = null where id = $1::uuid`, freeAsk)
		requireInvalidatedMatchesNoTag(t, srv, "alice", "artifact", specID, tag, "ask moved out of block")

		// 2e. Copy tuple asserted, then retracted.
		qmInsertVersion(t, db, copyDoc, "# Copy\n\n"+questionBlockText("cq1", "First?")+"\n"+questionBlockText("cq2", "Second?"))
		copyAddr2 := copyDocRef + "#cq2"
		tag, _ = requireFreshTag(t, srv, "alice", "artifact", copyDoc, "before copy tuple asserted")
		qmSeedBlockAndCopyTuple(t, db, copyDoc, "cq2", "ask", copyAddr2, askQ1, true)
		tag = requireInvalidatedMatchesNoTag(t, srv, "alice", "artifact", copyDoc, tag, "copy tuple asserted")
		seedExec(t, db, "retract cq2 tuple", `
			insert into graph_tuples (from_kind, from_id, kind, to_kind, to_id, at, who, source_event, asserted)
			values ('block', $1, 'copied_from', 'ask', $2, now(), '{"kind":"user","id":"alice"}'::jsonb, 0, false)
		`, copyAddr2, askQ1)
		requireInvalidatedMatchesNoTag(t, srv, "alice", "artifact", copyDoc, tag, "copy tuple retracted")

		// 2f. Copying document renamed (raw SQL), fresh tag read, then tuple retracted at block's stored address (no opening-line source).
		renDoc := qmNewDocument(t, handler, db, issue.Key, "ren")
		qmInsertVersion(t, db, renDoc, "# RenCopy\n\n"+questionBlockText("rc1", "Copied ask?"))
		renAddr := qmArtifactRefKey(t, db, renDoc) + "#rc1"
		qmSeedBlockAndCopyTuple(t, db, renDoc, "rc1", "ask", renAddr, askQ1, true)
		tag, _ = requireFreshTag(t, srv, "alice", "artifact", renDoc, "before raw rename copying doc")
		seedExec(t, db, "raw rename copying doc", `update artifacts set slug = 'ren-copy-after' where id = $1::uuid`, renDoc)
		tag = requireInvalidatedMatchesNoTag(t, srv, "alice", "artifact", renDoc, tag, "copying doc raw renamed")
		seedExec(t, db, "retract tuple at stored address after rename", `
			insert into graph_tuples (from_kind, from_id, kind, to_kind, to_id, at, who, source_event, asserted)
			values ('block', $1, 'copied_from', 'ask', $2, now(), '{"kind":"user","id":"alice"}'::jsonb, 0, false)
		`, renAddr, askQ1)
		requireInvalidatedMatchesNoTag(t, srv, "alice", "artifact", renDoc, tag, "tuple retracted at stored address after rename")

		// 2g. Copy block's block_id changed (raw SQL, no opening-line source).
		bidDoc := qmNewDocument(t, handler, db, issue.Key, "bid")
		qmInsertVersion(t, db, bidDoc, "# BidCopy\n\n"+questionBlockText("cb1", "Copied?"))
		bidAddr := qmArtifactRefKey(t, db, bidDoc) + "#cb1"
		qmSeedBlockAndCopyTuple(t, db, bidDoc, "cb1", "ask", bidAddr, askQ1, true)
		tag, _ = requireFreshTag(t, srv, "alice", "artifact", bidDoc, "before block_id changed")
		seedExec(t, db, "change copy block_id", `update document_blocks set block_id = 'cb1_renamed' where artifact_id = $1::uuid and block_id = 'cb1'`, bidDoc)
		requireInvalidatedMatchesNoTag(t, srv, "alice", "artifact", bidDoc, tag, "copy block_id changed")

		// 2h. Copy block whose document_blocks row has type != 'ask' while markdown declares question (raw SQL), read with tag, then deleted.
		ntDoc := qmNewDocument(t, handler, db, issue.Key, "nonask")
		qmInsertVersion(t, db, ntDoc, "# NonAskType\n\n"+questionBlockText("nt1", "Copied?"))
		ntAddr := qmArtifactRefKey(t, db, ntDoc) + "#nt1"
		qmSeedBlockAndCopyTuple(t, db, ntDoc, "nt1", "paragraph", ntAddr, askQ1, true)
		tag, beforeNT := requireFreshTag(t, srv, "alice", "artifact", ntDoc, "non-ask document_blocks row")
		if len(beforeNT.Questions) != 1 || beforeNT.Questions[0].BlockID != "nt1" {
			t.Fatalf("expected non-ask block row copy to show in map, got %+v", beforeNT)
		}
		seedExec(t, db, "delete non-ask document_blocks row", `delete from document_blocks where artifact_id = $1::uuid and block_id = 'nt1'`, ntDoc)
		requireInvalidatedMatchesNoTag(t, srv, "alice", "artifact", ntDoc, tag, "non-ask document_blocks row deleted")

		// 2i. Copied ask's source answered, and its document renamed (raw SQL).
		srcDoc := qmNewDocument(t, handler, db, issue.Key, "src")
		qmInsertVersion(t, db, srcDoc, "# Src\n\n"+questionBlockText("sq1", "Source ask?"))
		srcAsk := uuid.NewString()
		seedExec(t, db, "source ask", `
			insert into asks (id, issue_key, author, question, block_artifact_id, block_id)
			values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'Source ask?', $3::uuid, 'sq1')
		`, srcAsk, issue.Key, srcDoc)
		seedAskOpenedEvent(t, db, issue.Key, srcAsk)
		dstDoc := qmNewDocument(t, handler, db, issue.Key, "dst")
		qmInsertVersion(t, db, dstDoc, "# Dst\n\n"+questionBlockText("dq1", "Source ask?"))
		qmSeedBlockAndCopyTuple(t, db, dstDoc, "dq1", "ask", qmArtifactRefKey(t, db, dstDoc)+"#dq1", srcAsk, true)
		// dstDoc's tag includes srcDoc's revision because dstDoc copies an ask from srcDoc.
		// Wait for srcDoc to settle before answering its ask. The answer's live write can take
		// over a running settlement and rearm its callback. The late callback can version srcDoc
		// and change dstDoc's tag.
		awaitSettledDocuments(t, db)
		tag, _ = requireFreshTag(t, srv, "alice", "artifact", dstDoc, "before source ask answered")
		srcAskRead := readBlockAsk(t, handler, srcAsk)
		if r := dispatchRequest(t, handler, http.MethodPost, "/api/v1/asks/"+srcAsk+"/answer", map[string]any{
			"text": "Yes.", "expected_edited_at": srcAskRead.EditedAt,
		}, "alice"); r.Code != http.StatusOK {
			t.Fatalf("answer source ask: status=%d body=%s", r.Code, r.Body.String())
		}
		tag = requireInvalidatedMatchesNoTag(t, srv, "alice", "artifact", dstDoc, tag, "copied ask source answered")
		seedExec(t, db, "raw rename source doc", `update artifacts set slug = 'src-doc-renamed' where id = $1::uuid`, srcDoc)
		requireInvalidatedMatchesNoTag(t, srv, "alice", "artifact", dstDoc, tag, "copied ask source document renamed")

		// 2j. Comment's reply_to changed (raw SQL).
		altDoc := qmNewDocument(t, handler, db, issue.Key, "alt")
		qmInsertVersion(t, db, altDoc, "# Alt\n\n"+questionBlockText("aq1", "Alt?"))
		altChain := replyChain(t, db, issue.Key, altDoc, 1)
		movableReply := uuid.NewString()
		seedExec(t, db, "movable reply", `
			insert into comments (id, issue_key, author, body, reply_to)
			values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'Reply', $3::uuid)
		`, movableReply, issue.Key, chain[0])
		tag, _ = requireFreshTag(t, srv, "alice", "comment", movableReply, "before reply_to changed")
		seedExec(t, db, "change reply_to", `update comments set reply_to = $1::uuid where id = $2::uuid`, altChain[0], movableReply)
		requireInvalidatedMatchesNoTag(t, srv, "alice", "comment", movableReply, tag, "comment reply_to changed")

		// 2k. Tagged document's project given project_access row, and visibility changed (raw SQL).
		tag, _ = requireFreshTag(t, srv, "alice", "artifact", specID, "before project_access insert")
		seedExec(t, db, "insert project_access", `
			insert into project_access (project_key, principal_kind, principal, added_by)
			values ('QMC1', 'person', 'bob', '{"kind":"user","id":"alice"}'::jsonb)
		`)
		tag = requireInvalidatedMatchesNoTag(t, srv, "alice", "artifact", specID, tag, "project_access inserted")
		seedExec(t, db, "change project visibility", `update projects set visibility = 'private', owner = 'alice' where key = 'QMC1'`)
		requireInvalidatedMatchesNoTag(t, srv, "alice", "artifact", specID, tag, "project visibility changed")
		seedExec(t, db, "restore project visibility", `update projects set visibility = 'public' where key = 'QMC1'`)

		// 2l. Middle comment of chain reserved for its author (bob reads 404).
		bobChainTag, _ := requireFreshTag(t, srv, "bob", "comment", chain[3], "bob comment depth 3 before middle reserved")
		qmSetNodeVisibility(t, db, graphstore.KindComment, chain[1], graphstore.VisibilityAuthor, `{"kind":"user","id":"alice"}`)
		requireInvalidatedMatchesNoTag(t, srv, "bob", "comment", chain[3], bobChainTag, "middle comment reserved for author")
		qmSetNodeVisibility(t, db, graphstore.KindComment, chain[1], graphstore.VisibilityProject, `{"kind":"user","id":"alice"}`)

		// 2m. Primary spec swapped (raw SQL) for message, doc-less ask, and doc-less comment.
		issueSwap := qmCreateIssue(t, handler, db, "QMC1", "Swap primary", "# Spec A")
		otherSpec := qmNewDocument(t, handler, db, issueSwap.Key, "other-spec")
		qmInsertVersion(t, db, otherSpec, "# Spec B\n\n"+questionBlockText("sb1", "Spec B?"))
		swapMsg := uuid.NewString()
		seedExec(t, db, "swap msg", `insert into messages (id, issue_key, author, body) values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'm')`, swapMsg, issueSwap.Key)
		swapAsk := uuid.NewString()
		seedExec(t, db, "swap docless ask", `insert into asks (id, issue_key, author, question) values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'No doc?')`, swapAsk, issueSwap.Key)
		swapComment := uuid.NewString()
		seedExec(t, db, "swap docless comment", `insert into comments (id, issue_key, author, body) values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'c')`, swapComment, issueSwap.Key)
		tagMsg, _ := requireFreshTag(t, srv, "alice", "message", swapMsg, "swap msg before")
		tagAsk, _ := requireFreshTag(t, srv, "alice", "ask", swapAsk, "swap ask before")
		tagCmt, _ := requireFreshTag(t, srv, "alice", "comment", swapComment, "swap comment before")
		seedExec(t, db, "unset old primary", `update artifacts set is_primary = false where id = $1::uuid`, issueSwap.PrimaryArtifactID)
		seedExec(t, db, "set new primary", `update artifacts set is_primary = true where id = $1::uuid`, otherSpec)
		requireInvalidatedMatchesNoTag(t, srv, "alice", "message", swapMsg, tagMsg, "primary spec swapped (message)")
		requireInvalidatedMatchesNoTag(t, srv, "alice", "ask", swapAsk, tagAsk, "primary spec swapped (doc-less ask)")
		requireInvalidatedMatchesNoTag(t, srv, "alice", "comment", swapComment, tagCmt, "primary spec swapped (doc-less comment)")

		// 2n. Primary spec moved to another issue (raw SQL) under a message.
		issueMoveFrom := qmCreateIssue(t, handler, db, "QMC1", "Move spec from", "# MoveFrom")
		issueMoveTo := qmCreateIssue(t, handler, db, "QMC1", "Move spec to", "# MoveTo")
		moveMsg := uuid.NewString()
		seedExec(t, db, "moveMsg", `insert into messages (id, issue_key, author, body) values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'm')`, moveMsg, issueMoveFrom.Key)
		tagMoveMsg, _ := requireFreshTag(t, srv, "alice", "message", moveMsg, "move primary spec before")
		seedExec(t, db, "unset target primary", `update artifacts set is_primary = false where id = $1::uuid`, issueMoveTo.PrimaryArtifactID)
		seedExec(t, db, "move primary spec to other issue", `update artifacts set slug = 'moved-spec', issue_key = $1 where id = $2::uuid`, issueMoveTo.Key, issueMoveFrom.PrimaryArtifactID)
		requireInvalidatedMatchesNoTag(t, srv, "alice", "message", moveMsg, tagMoveMsg, "primary spec moved to another issue")

		// 2o. Ask naming no document moved from issue A to issue B (raw SQL), each with its own primary spec.
		issueA := qmCreateIssue(t, handler, db, "QMC1", "Issue A", "# Spec A")
		issueB := qmCreateIssue(t, handler, db, "QMC1", "Issue B", "# Spec B")
		doclessAsk := uuid.NewString()
		seedExec(t, db, "docless ask on A", `insert into asks (id, issue_key, author, question) values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'Which issue?')`, doclessAsk, issueA.Key)
		tagDocless, beforeDocless := requireFreshTag(t, srv, "alice", "ask", doclessAsk, "docless ask on A")
		if beforeDocless.Document != issueA.PrimaryArtifactID {
			t.Fatalf("docless ask on A doc=%q, want %q", beforeDocless.Document, issueA.PrimaryArtifactID)
		}
		seedExec(t, db, "move docless ask A->B", `update asks set issue_key = $1 where id = $2::uuid`, issueB.Key, doclessAsk)
		requireInvalidatedMatchesNoTag(t, srv, "alice", "ask", doclessAsk, tagDocless, "docless ask moved A->B")
		_, afterDocless := requireFreshTag(t, srv, "alice", "ask", doclessAsk, "docless ask on B")
		if afterDocless.Document != issueB.PrimaryArtifactID {
			t.Fatalf("docless ask on B doc=%q, want %q", afterDocless.Document, issueB.PrimaryArtifactID)
		}

		// 2p. Spec deleted under a message -> 404.
		issueDel := qmCreateIssue(t, handler, db, "QMC1", "Del spec", "# Del")
		delMsg := uuid.NewString()
		seedExec(t, db, "delMsg", `insert into messages (id, issue_key, author, body) values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'm')`, delMsg, issueDel.Key)
		tagDelMsg, _ := requireFreshTag(t, srv, "alice", "message", delMsg, "before spec deleted")
		seedExec(t, db, "delete spec doc_updates", `delete from doc_updates where artifact_id = $1::uuid`, issueDel.PrimaryArtifactID)
		seedExec(t, db, "delete spec doc_snapshots", `delete from doc_snapshots where artifact_id = $1::uuid`, issueDel.PrimaryArtifactID)
		seedExec(t, db, "delete spec blocks", `delete from document_blocks where artifact_id = $1::uuid`, issueDel.PrimaryArtifactID)
		seedExec(t, db, "delete spec versions", `delete from artifact_versions where artifact_id = $1::uuid`, issueDel.PrimaryArtifactID)
		seedExec(t, db, "delete spec artifact", `delete from artifacts where id = $1::uuid`, issueDel.PrimaryArtifactID)
		requireInvalidatedMatchesNoTag(t, srv, "alice", "message", delMsg, tagDelMsg, "spec deleted under message")

		// 2q. Document reserved for its author.
		visDoc := qmNewDocument(t, handler, db, issue.Key, "vis")
		qmInsertVersion(t, db, visDoc, "# Vis\n\n"+questionBlockText("vq1", "Visible?"))
		visAsk := uuid.NewString()
		seedExec(t, db, "vis ask", `insert into asks (id, issue_key, author, question, block_artifact_id, block_id) values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'Visible?', $3::uuid, 'vq1')`, visAsk, issue.Key, visDoc)
		bobVisTag, _ := requireFreshTag(t, srv, "bob", "artifact", visDoc, "bob before doc reserved")
		qmSetNodeVisibility(t, db, graphstore.KindArtifact, qmArtifactRefKey(t, db, visDoc), graphstore.VisibilityAuthor, `{"kind":"user","id":"alice"}`)
		requireInvalidatedMatchesNoTag(t, srv, "bob", "artifact", visDoc, bobVisTag, "document reserved for author")

		// 2r. Ask of the map reserved for its author: read with author's tag by bob (200), unproved caller (200), and author (304).
		resDoc := qmNewDocument(t, handler, db, issue.Key, "res")
		qmInsertVersion(t, db, resDoc, "# ResAsk\n\n"+questionBlockText("rq1", "Secret?"))
		resAskID := uuid.NewString()
		seedExec(t, db, "secret ask", `insert into asks (id, issue_key, author, question, block_artifact_id, block_id) values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'Secret?', $3::uuid, 'rq1')`, resAskID, issue.Key, resDoc)
		bobPreResTag, _ := requireFreshTag(t, srv, "bob", "artifact", resDoc, "bob before ask reserved")
		qmSetNodeVisibility(t, db, graphstore.KindAsk, resAskID, graphstore.VisibilityAuthor, `{"kind":"user","id":"alice"}`)
		requireInvalidatedMatchesNoTag(t, srv, "bob", "artifact", resDoc, bobPreResTag, "bob after ask reserved")
		aliceTag, _ := requireFreshTag(t, srv, "alice", "artifact", resDoc, "alice tag over reserved ask")
		require304(t, srv, "alice", "artifact", resDoc, aliceTag, "author reads with own tag")
		requireInvalidatedMatchesNoTag(t, srv, "bob", "artifact", resDoc, aliceTag, "other reader presents author's tag")
		unprovedRes := srv.pollAsAgent(t, "artifact", resDoc, aliceTag)
		if unprovedRes.Code != http.StatusOK {
			t.Fatalf("unproved caller presenting author's tag: status=%d body=%s, want 200", unprovedRes.Code, unprovedRes.Body.String())
		}

		// 2s. Another build commit (testServerOptions.buildCommit -> 200).
		tagBuild1, _ := requireFreshTag(t, srv, "alice", "artifact", specID, "build-v1 tag")
		srvBuild2 := newConditionalQuestionMapServer(t, testServerOptions{store: db, buildCommit: "build-v2"})
		resBuild2, _ := srvBuild2.poll(t, "alice", "artifact", specID, tagBuild1)
		if resBuild2.Code != http.StatusOK {
			t.Fatalf("build-v1 tag on build-v2 server: status=%d body=%s, want 200", resBuild2.Code, resBuild2.Body.String())
		}

		// 2t. Route-driven rows: answering a block ask whose stored anchor artifact_id is
		// "not-a-uuid" or JSON number 5 through POST /api/v1/asks/{id}/answer, and removing an
		// untouched document through DELETE /api/v1/artifacts/{id}.
		for _, tc := range []struct {
			name, rawJSON string
		}{
			{"anchor not-a-uuid", `"not-a-uuid"`},
			{"anchor json number 5", `5`},
		} {
			anchorDoc := qmNewDocument(t, handler, db, issue.Key, "anchor")
			qmInsertVersion(t, db, anchorDoc, "# WeirdAnchor\n\n"+questionBlockText("wa1", "Weird?"))
			waAsk := uuid.NewString()
			seedExec(t, db, "block ask "+tc.name, `
				insert into asks (id, issue_key, author, question, block_artifact_id, block_id, anchor)
				values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'Weird?', $3::uuid, 'wa1',
				        jsonb_build_object('artifact_id', $4::jsonb, 'mark_id', 'm1'))
			`, waAsk, issue.Key, anchorDoc, tc.rawJSON)
			seedAskOpenedEvent(t, db, issue.Key, waAsk)
			// No settlement of anchorDoc may still run when the answer opens its live write, which
			// changes nothing here: the write would take it over and arm another (2c), whose
			// version moves the revision measured below.
			awaitSettledDocuments(t, db)
			beforeRev := qmDocRevision(t, db, anchorDoc)
			tagBefore, _ := requireFreshTag(t, srv, "alice", "artifact", anchorDoc, "before answer "+tc.name)
			readWA := readBlockAsk(t, handler, waAsk)
			answered := dispatchRequest(t, handler, http.MethodPost, "/api/v1/asks/"+waAsk+"/answer", map[string]any{
				"text": "Answered.", "expected_edited_at": readWA.EditedAt,
			}, "alice")
			if answered.Code != http.StatusOK {
				t.Fatalf("answer block ask (%s): status=%d body=%s, want 200", tc.name, answered.Code, answered.Body.String())
			}
			if gotRev := qmDocRevision(t, db, anchorDoc); gotRev != beforeRev+1 {
				t.Errorf("answer block ask (%s): doc rev=%d, want %d", tc.name, gotRev, beforeRev+1)
			}
			requireInvalidatedMatchesNoTag(t, srv, "alice", "artifact", anchorDoc, tagBefore, "answer block ask "+tc.name)
		}

		untouchedUpload := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues/"+issue.Key+"/artifacts", map[string]any{
			"content": "", "name": fmt.Sprintf("untouched-%s.md", uuid.NewString()[:8]),
		}, "alice")
		if untouchedUpload.Code != http.StatusCreated {
			t.Fatalf("upload untouched doc: status=%d body=%s", untouchedUpload.Code, untouchedUpload.Body.String())
		}
		untouchedDoc := decodeBody[struct {
			Artifact struct {
				ID string `json:"id"`
			} `json:"artifact"`
		}](t, untouchedUpload).Artifact.ID
		awaitSettled(t, db, untouchedDoc)
		beforeRemRev := qmDocRevision(t, db, untouchedDoc)
		tagRem, _ := requireFreshTag(t, srv, "alice", "artifact", untouchedDoc, "before DELETE untouched doc")
		removed := dispatchRequest(t, handler, http.MethodDelete, "/api/v1/artifacts/"+untouchedDoc, nil, "alice")
		if removed.Code != http.StatusOK && removed.Code != http.StatusNoContent {
			t.Fatalf("DELETE untouched artifact: status=%d body=%s", removed.Code, removed.Body.String())
		}
		if gotRev := qmDocRevision(t, db, untouchedDoc); gotRev <= beforeRemRev {
			t.Errorf("DELETE untouched artifact: doc rev=%d, want > %d", gotRev, beforeRemRev)
		}
		requireInvalidatedMatchesNoTag(t, srv, "alice", "artifact", untouchedDoc, tagRem, "DELETE untouched doc")

		// 2u. Message moved between issues (raw SQL), each with a primary spec alice may see.
		messageFrom := qmCreateIssue(t, handler, db, "QMC1", "Message from", "# Message from")
		messageTo := qmCreateIssue(t, handler, db, "QMC1", "Message to", "# Message to")
		movedMessage := uuid.NewString()
		seedExec(t, db, "message before move", `insert into messages (id, issue_key, author, body) values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'Which issue?')`, movedMessage, messageFrom.Key)
		movedMessageTag, _ := requireFreshTag(t, srv, "alice", "message", movedMessage, "kind message before move")
		t.Run("2u message moved between issues", func(t *testing.T) {
			seedExec(t, db, "move message between issues", `update messages set issue_key = $1 where id = $2::uuid`, messageTo.Key, movedMessage)
			requireInvalidatedMatchesNoTag(t, srv, "alice", "message", movedMessage, movedMessageTag, "2u kind message moved between issues")
			_, moved := requireFreshTag(t, srv, "alice", "message", movedMessage, "kind message after move")
			if moved.Document != messageTo.PrimaryArtifactID {
				t.Fatalf("kind message after move document=%q, want %q", moved.Document, messageTo.PrimaryArtifactID)
			}
		})

		// 2v. Message deleted (raw SQL) -> 404 with no ETag.
		movedMessageTag, _ = requireFreshTag(t, srv, "alice", "message", movedMessage, "kind message before delete")
		t.Run("2v message deleted", func(t *testing.T) {
			seedExec(t, db, "delete moved message", `delete from messages where id = $1::uuid`, movedMessage)
			if tag := requireInvalidatedMatchesNoTag(t, srv, "alice", "message", movedMessage, movedMessageTag, "2v kind message deleted"); tag != "" {
				t.Errorf("kind message deleted ETag=%q, want none", tag)
			}
			deleted, _ := srv.poll(t, "alice", "message", movedMessage)
			if deleted.Code != http.StatusNotFound || deleted.Header().Get("ETag") != "" {
				t.Fatalf("kind message deleted status=%d ETag=%q body=%s, want 404 with no ETag", deleted.Code, deleted.Header().Get("ETag"), deleted.Body.String())
			}
		})
	})

	// 3. Stay-304 rows.
	t.Run("non-input writes stay 304", func(t *testing.T) {
		issueStayA := qmCreateIssue(t, handler, db, "STAY1", "Stay A", "# Stay A")
		issueStayB := qmCreateIssue(t, handler, db, "STAY2", "Stay B", "# Stay B")

		unrelDocA := qmNewDocument(t, handler, db, issueStayA.Key, "unrel-a")
		unrelDocB := qmNewDocument(t, handler, db, issueStayB.Key, "unrel-b")
		otherDocA := qmNewDocument(t, handler, db, issueStayA.Key, "other-a")
		msgStayA := uuid.NewString()
		seedExec(t, db, "msgStayA", `insert into messages (id, issue_key, author, body) values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'a')`, msgStayA, issueStayA.Key)
		msgStayB := uuid.NewString()
		seedExec(t, db, "msgStayB", `insert into messages (id, issue_key, author, body) values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'b')`, msgStayB, issueStayB.Key)

		// 3a. Non-input writes that leave the map's revisions unchanged:
		// (i) new version of another document of same issue with no copy in map
		tagSpecA, _ := requireFreshTag(t, srv, "alice", "artifact", issueStayA.PrimaryArtifactID, "stay before other doc version")
		qmInsertVersion(t, db, otherDocA, "# Other\n\nUpdated.")
		require304(t, srv, "alice", "artifact", issueStayA.PrimaryArtifactID, tagSpecA, "new version of unrelated doc of same issue")

		// (ii) answer of ask on another document of same issue with no copy in map
		qmInsertVersion(t, db, otherDocA, "# Other\n\n"+questionBlockText("oq1", "Other?"))
		otherAskA := uuid.NewString()
		seedExec(t, db, "other ask on otherDocA", `
			insert into asks (id, issue_key, author, question, block_artifact_id, block_id)
			values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'Other?', $3::uuid, 'oq1')
		`, otherAskA, issueStayA.Key, otherDocA)
		seedAskOpenedEvent(t, db, issueStayA.Key, otherAskA)
		tagSpecA, _ = requireFreshTag(t, srv, "alice", "artifact", issueStayA.PrimaryArtifactID, "stay before other doc ask answered")
		if r := dispatchRequest(t, handler, http.MethodPost, "/api/v1/asks/"+otherAskA+"/answer", map[string]any{
			"text": "Fine.", "expected_edited_at": readBlockAsk(t, handler, otherAskA).EditedAt,
		}, "alice"); r.Code != http.StatusOK {
			t.Fatalf("answer otherAskA: status=%d body=%s", r.Code, r.Body.String())
		}
		require304(t, srv, "alice", "artifact", issueStayA.PrimaryArtifactID, tagSpecA, "answer of ask on unrelated doc of same issue")

		// (iii) answer of ask on another issue
		askOnB := uuid.NewString()
		qmInsertVersion(t, db, issueStayB.PrimaryArtifactID, "# Stay B\n\n"+questionBlockText("bq1", "B?"))
		seedExec(t, db, "ask on B", `
			insert into asks (id, issue_key, author, question, block_artifact_id, block_id)
			values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'B?', $3::uuid, 'bq1')
		`, askOnB, issueStayB.Key, issueStayB.PrimaryArtifactID)
		seedAskOpenedEvent(t, db, issueStayB.Key, askOnB)
		tagSpecA, _ = requireFreshTag(t, srv, "alice", "artifact", issueStayA.PrimaryArtifactID, "stay before other issue ask answered")
		if r := dispatchRequest(t, handler, http.MethodPost, "/api/v1/asks/"+askOnB+"/answer", map[string]any{
			"text": "B.", "expected_edited_at": readBlockAsk(t, handler, askOnB).EditedAt,
		}, "alice"); r.Code != http.StatusOK {
			t.Fatalf("answer askOnB: status=%d body=%s", r.Code, r.Body.String())
		}
		require304(t, srv, "alice", "artifact", issueStayA.PrimaryArtifactID, tagSpecA, "answer of ask on another issue")

		// 3b. Another project's project_access row added and visibility changed.
		tagSpecA, _ = requireFreshTag(t, srv, "alice", "artifact", issueStayA.PrimaryArtifactID, "stay before other project access")
		seedExec(t, db, "other project access", `insert into project_access (project_key, principal_kind, principal, added_by) values ('STAY2', 'person', 'bob', '{"kind":"user","id":"alice"}'::jsonb)`)
		seedExec(t, db, "other project visibility", `update projects set visibility = 'private', owner = 'alice' where key = 'STAY2'`)
		require304(t, srv, "alice", "artifact", issueStayA.PrimaryArtifactID, tagSpecA, "other project access & visibility")

		// 3c. PutGroup removing reader from the one group a private project lists -> stays 304.
		seedPeople(t, db, "alice@example.com", "bob@example.com")
		seedExec(t, db, "private project STAY1", `update projects set visibility = 'private', owner = 'alice@example.com' where key = 'STAY1'`)
		ctx := context.Background()
		if err := pgx.BeginFunc(ctx, db.Pool, func(tx pgx.Tx) error {
			_, _, err := access.PutGroup(ctx, tx, srv.served.deps.Events, "stay1-team", "alice@example.com", []string{"bob@example.com"}, model.Actor{Kind: "user", ID: "alice@example.com"})
			return err
		}); err != nil {
			t.Fatalf("PutGroup add bob: %v", err)
		}
		seedExec(t, db, "list stay1-team on STAY1", `insert into project_access (project_key, principal_kind, principal, added_by) values ('STAY1', 'group', 'stay1-team', '{"kind":"user","id":"alice@example.com"}'::jsonb)`)
		bobPrivTag, bobBefore := requireFreshTag(t, srv, "bob@example.com", "artifact", issueStayA.PrimaryArtifactID, "bob before PutGroup removal")
		if err := pgx.BeginFunc(ctx, db.Pool, func(tx pgx.Tx) error {
			_, _, err := access.PutGroup(ctx, tx, srv.served.deps.Events, "stay1-team", "alice@example.com", []string{}, model.Actor{Kind: "user", ID: "alice@example.com"})
			return err
		}); err != nil {
			t.Fatalf("PutGroup remove bob: %v", err)
		}
		require304(t, srv, "bob@example.com", "artifact", issueStayA.PrimaryArtifactID, bobPrivTag, "PutGroup removes reader from private project's group")
		_, bobAfter := requireFreshTag(t, srv, "bob@example.com", "artifact", issueStayA.PrimaryArtifactID, "bob tagless after PutGroup")
		if bobBefore.Document != bobAfter.Document || !slices.Equal(bobBefore.Questions, bobAfter.Questions) {
			t.Fatalf("PutGroup changed tagless map: before=%+v after=%+v", bobBefore, bobAfter)
		}

		// 3d. Non-primary doc of issueStayA moved to issueStayB: unrelated docs & messages of both stay 304, moved doc answers 200.
		movedDoc := qmNewDocument(t, handler, db, issueStayA.Key, "moved")
		tagUnrelA, _ := requireFreshTag(t, srv, "alice", "artifact", unrelDocA, "unrelDocA before non-primary move")
		tagUnrelB, _ := requireFreshTag(t, srv, "alice", "artifact", unrelDocB, "unrelDocB before non-primary move")
		tagMsgA, _ := requireFreshTag(t, srv, "alice", "message", msgStayA, "msgStayA before non-primary move")
		tagMsgB, _ := requireFreshTag(t, srv, "alice", "message", msgStayB, "msgStayB before non-primary move")
		tagMoved, _ := requireFreshTag(t, srv, "alice", "artifact", movedDoc, "movedDoc before non-primary move")
		seedExec(t, db, "move non-primary doc A->B", `update artifacts set issue_key = $1 where id = $2::uuid`, issueStayB.Key, movedDoc)
		require304(t, srv, "alice", "artifact", unrelDocA, tagUnrelA, "unrelDocA after non-primary move")
		require304(t, srv, "alice", "artifact", unrelDocB, tagUnrelB, "unrelDocB after non-primary move")
		require304(t, srv, "alice", "message", msgStayA, tagMsgA, "msgStayA after non-primary move")
		require304(t, srv, "alice", "message", msgStayB, tagMsgB, "msgStayB after non-primary move")
		requireInvalidatedMatchesNoTag(t, srv, "alice", "artifact", movedDoc, tagMoved, "moved non-primary doc own map")

		// 3e. Column outside every WHEN (document's name), delete mark on comment, made_by on non-author node.
		tagSpecA, _ = requireFreshTag(t, srv, "alice", "artifact", issueStayA.PrimaryArtifactID, "before non-WHEN writes")
		seedExec(t, db, "update artifact name", `update artifacts set name = 'Renamed Display Name' where id = $1::uuid`, issueStayA.PrimaryArtifactID)
		delMarkComment := uuid.NewString()
		seedExec(t, db, "insert comment for delete mark", `insert into comments (id, issue_key, author, body) values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'hello')`, delMarkComment, issueStayA.Key)
		seedExec(t, db, "mark comment deleted", `update comments set body = '', deleted_at = now() where id = $1::uuid`, delMarkComment)
		require304(t, srv, "alice", "artifact", issueStayA.PrimaryArtifactID, tagSpecA, "document name write and delete mark on comment")
		specARef := qmArtifactRefKey(t, db, issueStayA.PrimaryArtifactID)
		qmSetNodeVisibility(t, db, graphstore.KindArtifact, specARef, graphstore.VisibilityProject, `{"kind":"user","id":"alice"}`)
		tagSpecA, _ = requireFreshTag(t, srv, "alice", "artifact", issueStayA.PrimaryArtifactID, "before made_by on project-visible node")
		seedExec(t, db, "change made_by on non-author node", `
			update graph_nodes set made_by = '{"kind":"user","id":"bob"}'::jsonb
			where kind = 'artifact' and id = $1
		`, specARef)
		require304(t, srv, "alice", "artifact", issueStayA.PrimaryArtifactID, tagSpecA, "made_by on non-author node")
	})

	// 4. No-tag rows.
	t.Run("ineligible shapes answer with no ETag", func(t *testing.T) {
		requireNoETag := func(res *httptest.ResponseRecorder, wantCode int, what string) {
			t.Helper()
			if res.Code != wantCode {
				t.Fatalf("%s: status=%d body=%s, want %d", what, res.Code, res.Body.String(), wantCode)
			}
			if got := res.Header().Get("ETag"); got != "" {
				t.Errorf("%s: ETag=%q, want none", what, got)
			}
		}

		// 4a. Prefix id.
		res, _ := srv.poll(t, "alice", "artifact", specID[:8])
		requireNoETag(res, http.StatusOK, "prefix id")

		// 4b. Opening-line-only copy.
		olDoc := qmNewDocument(t, handler, db, issue.Key, "opening-line")
		qmInsertVersion(t, db, olDoc, fmt.Sprintf("# OL\n\n:::ask{#ol1 copied_from=%q}\nCopied?\n:::\n", askQ1))
		res, _ = srv.poll(t, "alice", "artifact", olDoc)
		requireNoETag(res, http.StatusOK, "opening-line-only copy")

		// 4c. Copy whose source ask raw SQL moved off its block to another issue with no document.
		unbIssue := qmCreateIssue(t, handler, db, "QMC1", "Unbacked dest", "# Dest")
		unbSrcDoc := qmNewDocument(t, handler, db, issue.Key, "unb-src")
		unbAsk := uuid.NewString()
		seedExec(t, db, "unbAsk", `insert into asks (id, issue_key, author, question, block_artifact_id, block_id) values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'Unb?', $3::uuid, 'uq1')`, unbAsk, issue.Key, unbSrcDoc)
		unbCopyDoc := qmNewDocument(t, handler, db, issue.Key, "unb-copy")
		qmInsertVersion(t, db, unbCopyDoc, "# UnbCopy\n\n"+questionBlockText("uc1", "Unb?"))
		qmSeedBlockAndCopyTuple(t, db, unbCopyDoc, "uc1", "ask", qmArtifactRefKey(t, db, unbCopyDoc)+"#uc1", unbAsk, true)
		tagBeforeMove, _ := requireFreshTag(t, srv, "alice", "artifact", unbCopyDoc, "copy before source ask moved off doc")
		seedExec(t, db, "move source ask off doc", `update asks set block_artifact_id = null, block_id = null, issue_key = $1 where id = $2::uuid`, unbIssue.Key, unbAsk)
		res, _ = srv.poll(t, "alice", "artifact", unbCopyDoc, tagBeforeMove)
		requireNoETag(res, http.StatusOK, "copy with docless source ask (with prior tag)")
		ans := decodeBody[questionMapAnswer](t, res)
		if len(ans.Questions) != 1 || ans.Questions[0].Ask != unbAsk {
			t.Fatalf("docless source ask copy should still show, got %+v", ans)
		}
		res, _ = srv.poll(t, "alice", "artifact", unbCopyDoc)
		requireNoETag(res, http.StatusOK, "copy with docless source ask (no tag)")

		// 4d. Copy tuple naming missing ask -> 200 no ETag without copy; then raw SQL inserts ask -> 200 WITH copy & ETag -> 304.
		missingAskID := uuid.NewString()
		missDoc := qmNewDocument(t, handler, db, issue.Key, "miss")
		qmInsertVersion(t, db, missDoc, "# Miss\n\n"+questionBlockText("mc1", "Missing?"))
		qmSeedBlockAndCopyTuple(t, db, missDoc, "mc1", "ask", qmArtifactRefKey(t, db, missDoc)+"#mc1", missingAskID, true)
		res, _ = srv.poll(t, "alice", "artifact", missDoc)
		requireNoETag(res, http.StatusOK, "copy naming missing ask")
		if got := decodeBody[questionMapAnswer](t, res); len(got.Questions) != 0 {
			t.Fatalf("missing copy ask should not appear, got %+v", got)
		}
		seedExec(t, db, "insert previously missing ask", `
			insert into asks (id, issue_key, author, question, block_artifact_id, block_id)
			values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'Now exists?', $3::uuid, 'mq1')
		`, missingAskID, issue.Key, specID)
		restoredTag, restoredMap := requireFreshTag(t, srv, "alice", "artifact", missDoc, "after missing ask inserted")
		if len(restoredMap.Questions) != 1 || restoredMap.Questions[0].Ask != missingAskID {
			t.Fatalf("restored copy ask missing from map: %+v", restoredMap)
		}
		require304(t, srv, "alice", "artifact", missDoc, restoredTag, "restored copy ask 304")

		// 4e. Cross-owner comment replying to ask: comment of A replies to docless ask moved to B -> no ETag even after anchoring & B comment delete.
		issueXA := qmCreateIssue(t, handler, db, "QMC1", "Cross A", "# XA")
		issueXB := qmCreateIssue(t, handler, db, "QMC1", "Cross B", "# XB")
		xAsk := uuid.NewString()
		seedExec(t, db, "xAsk on XA", `insert into asks (id, issue_key, author, question) values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'Cross?')`, xAsk, issueXA.Key)
		xComment := uuid.NewString()
		seedExec(t, db, "xComment on XA replying to xAsk", `insert into comments (id, issue_key, author, body, ask_id) values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'Reply', $3::uuid)`, xComment, issueXA.Key, xAsk)
		xTagBefore, _ := requireFreshTag(t, srv, "alice", "comment", xComment, "cross-owner ask comment before move")
		seedExec(t, db, "move xAsk XA->XB", `update asks set issue_key = $1 where id = $2::uuid`, issueXB.Key, xAsk)
		res, _ = srv.poll(t, "alice", "comment", xComment, xTagBefore)
		requireNoETag(res, http.StatusOK, "cross-owner ask comment with old tag")
		res, _ = srv.poll(t, "alice", "comment", xComment)
		requireNoETag(res, http.StatusOK, "cross-owner ask comment with no tag")
		seedExec(t, db, "anchor xAsk to XB spec", `update asks set anchor = jsonb_build_object('artifact_id', $1::text, 'mark_id', 'm1') where id = $2::uuid`, issueXB.PrimaryArtifactID, xAsk)
		res, _ = srv.poll(t, "alice", "comment", xComment, xTagBefore)
		requireNoETag(res, http.StatusOK, "cross-owner ask comment after anchor on B")
		bComment := uuid.NewString()
		seedExec(t, db, "insert B comment", `insert into comments (id, issue_key, author, body) values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'b')`, bComment, issueXB.Key)
		seedExec(t, db, "delete B comment", `delete from comments where id = $1::uuid`, bComment)
		res, _ = srv.poll(t, "alice", "comment", xComment, xTagBefore)
		requireNoETag(res, http.StatusOK, "cross-owner ask comment after B comment deleted")

		// 4f. Cross-owner comment reply_to pointing at comment of issue B.
		parentOnB := uuid.NewString()
		seedExec(t, db, "parent comment on XB", `insert into comments (id, issue_key, author, body) values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'parent B')`, parentOnB, issueXB.Key)
		childOnA := uuid.NewString()
		seedExec(t, db, "child comment on XA", `insert into comments (id, issue_key, author, body) values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'child A')`, childOnA, issueXA.Key)
		xReplyTag, _ := requireFreshTag(t, srv, "alice", "comment", childOnA, "cross-owner reply before reparent")
		seedExec(t, db, "reparent childOnA to parentOnB", `update comments set reply_to = $1::uuid where id = $2::uuid`, parentOnB, childOnA)
		res, _ = srv.poll(t, "alice", "comment", childOnA, xReplyTag)
		requireNoETag(res, http.StatusOK, "cross-owner reply_to with old tag")
		bComment2 := uuid.NewString()
		seedExec(t, db, "insert B comment 2", `insert into comments (id, issue_key, author, body) values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'b2')`, bComment2, issueXB.Key)
		seedExec(t, db, "delete B comment 2", `delete from comments where id = $1::uuid`, bComment2)
		res, _ = srv.poll(t, "alice", "comment", childOnA, xReplyTag)
		requireNoETag(res, http.StatusOK, "cross-owner reply_to after B comment deleted")

		// 4g. 404.
		res, _ = srv.poll(t, "alice", "message", uuid.NewString())
		requireNoETag(res, http.StatusNotFound, "404 unknown message")

		// 4h. GET /api/v2/asks?source= with v1 tag -> 200, no ETag, map's asks.
		v1Tag, _ := requireFreshTag(t, srv, "alice", "artifact", specID, "v1 tag for v2 check")
		res, _ = srv.pollPath(t, "alice", "/api/v2/asks?source=artifact:"+specID, v1Tag)
		requireNoETag(res, http.StatusOK, "GET /api/v2/asks?source= with v1 tag")
		v2Page := decodeBody[struct {
			Items []struct {
				ID              string `json:"id"`
				ScopeArtifactID string `json:"scope_artifact_id"`
			} `json:"items"`
		}](t, res)
		if len(v2Page.Items) == 0 {
			t.Fatalf("GET /api/v2/asks?source= returned no asks, want map asks")
		}
		for _, item := range v2Page.Items {
			if item.ScopeArtifactID != specID {
				t.Errorf("GET /api/v2/asks?source= item %s scope_artifact_id = %q, want %q", item.ID, item.ScopeArtifactID, specID)
			}
		}

		// 4i. GET /api/v1/agents/{session_id}/answers with question-map tag -> 200, no ETag.
		ansReq := httptest.NewRequest(http.MethodGet, "/api/v1/agents/sess-qm-1/answers", nil)
		ansReq.Header.Set("Authorization", "Bearer agent-token")
		ansReq.Header.Set("If-None-Match", v1Tag)
		ansRec := httptest.NewRecorder()
		handler.ServeHTTP(ansRec, ansReq)
		requireNoETag(ansRec, http.StatusOK, "GET /api/v1/agents/{session_id}/answers with question-map tag")
	})
}

// TestAQuestionMapsTagIsReadInTheSnapshotOfItsBody proves that every multi-statement map read runs
// in one repeatable-read snapshot so a write committed between statements never produces a tag
// certifying a newer revision over an older body (or vice versa), including cold documents with
// copies and concurrent markdown rewrites at the same version number on a shared cache.
func TestAQuestionMapsTagIsReadInTheSnapshotOfItsBody(t *testing.T) {
	t.Parallel()
	cache := refs.NewQuestionBlocksCache()
	var (
		hooksMu sync.Mutex
		hooks   questionMapReadHooks
	)
	runHook := func(fn func()) {
		if fn != nil {
			fn()
		}
	}
	dispatcher := &questionMapReadHooks{
		afterScope: func() {
			hooksMu.Lock()
			fn := hooks.afterScope
			hooksMu.Unlock()
			runHook(fn)
		},
		beforeCopy: func() {
			hooksMu.Lock()
			fn := hooks.beforeCopy
			hooksMu.Unlock()
			runHook(fn)
		},
		beforeCopySnapshot: func() {
			hooksMu.Lock()
			fn := hooks.beforeCopySnapshot
			hooksMu.Unlock()
			runHook(fn)
		},
	}
	setHooks := func(h questionMapReadHooks) {
		hooksMu.Lock()
		hooks = h
		hooksMu.Unlock()
	}

	srv := newConditionalQuestionMapServer(t, testServerOptions{
		questionBlocksCache: cache,
		questionMapHooks:    dispatcher,
	})
	db := srv.database
	handler := srv.handler

	// Helper: arm one hook to pause once, run a concurrent read, invoke mutate while paused, resume.
	pauseDuringRead := func(t *testing.T, arm func(entered, release chan struct{}), login, kind, id string, mutate func()) *httptest.ResponseRecorder {
		t.Helper()
		entered := make(chan struct{})
		release := make(chan struct{})
		arm(entered, release)
		defer setHooks(questionMapReadHooks{})
		done := make(chan *httptest.ResponseRecorder, 1)
		go func() {
			res, _ := srv.poll(t, login, kind, id)
			done <- res
		}()
		select {
		case <-entered:
		case res := <-done:
			t.Fatalf("read finished (status=%d) without entering snapshot hook", res.Code)
		}
		mutate()
		close(release)
		return <-done
	}

	// 1. Paused between scope & map: new version of map's document.
	t.Run("between scope and map: new version of document", func(t *testing.T) {
		issue := qmCreateIssue(t, handler, db, "SNAP1", "Snap version", "# V1")
		qmInsertVersion(t, db, issue.PrimaryArtifactID, "# V1\n\n"+questionBlockText("q1", "Q1?"))
		ask1 := uuid.NewString()
		seedExec(t, db, "ask1", `insert into asks (id, issue_key, author, question, block_artifact_id, block_id) values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'Q1?', $3::uuid, 'q1')`, ask1, issue.Key, issue.PrimaryArtifactID)
		ask2 := uuid.NewString()
		seedExec(t, db, "ask2", `insert into asks (id, issue_key, author, question, block_artifact_id, block_id) values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'Q2?', $3::uuid, 'q2')`, ask2, issue.Key, issue.PrimaryArtifactID)
		msg := uuid.NewString()
		seedExec(t, db, "msg", `insert into messages (id, issue_key, author, body) values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'm')`, msg, issue.Key)

		res := pauseDuringRead(t, func(entered, release chan struct{}) {
			var once sync.Once
			setHooks(questionMapReadHooks{afterScope: func() {
				once.Do(func() { close(entered); <-release })
			}})
		}, "alice", "message", msg, func() {
			qmInsertVersion(t, db, issue.PrimaryArtifactID, "# V2\n\n"+questionBlockText("q1", "Q1?")+"\n"+questionBlockText("q2", "Q2?"))
		})
		if res.Code != http.StatusOK {
			t.Fatalf("paused read status=%d body=%s", res.Code, res.Body.String())
		}
		got := decodeBody[questionMapAnswer](t, res)
		if len(got.Questions) != 1 || got.Questions[0].BlockID != "q1" {
			t.Fatalf("paused read should see snapshot V1 (1 question), got %+v", got)
		}
		tag := res.Header().Get("ETag")
		if tag == "" {
			t.Fatalf("paused read returned no ETag")
		}
		requireInvalidatedMatchesNoTag(t, srv, "alice", "message", msg, tag, "tag from snapshot V1 must not 304 after V2")
	})

	// 2. Paused between scope & map: document reserved for its author under message and comment sources.
	for _, kind := range []string{"message", "comment"} {
		t.Run("between scope and map: doc reserved under "+kind, func(t *testing.T) {
			issue := qmCreateIssue(t, handler, db, "SNAP1", "Snap vis "+kind, "# Vis")
			qmInsertVersion(t, db, issue.PrimaryArtifactID, "# Vis\n\n"+questionBlockText("q1", "Q1?"))
			ask1 := uuid.NewString()
			seedExec(t, db, "ask1", `insert into asks (id, issue_key, author, question, block_artifact_id, block_id) values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'Q1?', $3::uuid, 'q1')`, ask1, issue.Key, issue.PrimaryArtifactID)
			srcID := uuid.NewString()
			if kind == "message" {
				seedExec(t, db, "msg", `insert into messages (id, issue_key, author, body) values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'm')`, srcID, issue.Key)
			} else {
				seedExec(t, db, "cmt", `insert into comments (id, issue_key, author, body) values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'c')`, srcID, issue.Key)
			}
			refKey := qmArtifactRefKey(t, db, issue.PrimaryArtifactID)

			res := pauseDuringRead(t, func(entered, release chan struct{}) {
				var once sync.Once
				setHooks(questionMapReadHooks{afterScope: func() {
					once.Do(func() { close(entered); <-release })
				}})
			}, "bob", kind, srcID, func() {
				qmSetNodeVisibility(t, db, graphstore.KindArtifact, refKey, graphstore.VisibilityAuthor, `{"kind":"user","id":"alice"}`)
			})
			if res.Code != http.StatusOK {
				t.Fatalf("paused read status=%d body=%s", res.Code, res.Body.String())
			}
			got := decodeBody[questionMapAnswer](t, res)
			if len(got.Questions) != 1 {
				t.Fatalf("paused read should see snapshot before reservation, got %+v", got)
			}
			tag := res.Header().Get("ETag")
			requireInvalidatedMatchesNoTag(t, srv, "bob", kind, srcID, tag, "tag before reservation must answer 404 after reservation")
		})
	}

	// 3. Paused between scope & map: reply chain changed.
	t.Run("between scope and map: reply chain changed", func(t *testing.T) {
		issue := qmCreateIssue(t, handler, db, "SNAP1", "Snap reply", "# Spec")
		otherDoc := qmNewDocument(t, handler, db, issue.Key, "other")
		rootSpec := uuid.NewString()
		seedExec(t, db, "rootSpec", `insert into comments (id, issue_key, author, body) values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'r1')`, rootSpec, issue.Key)
		rootOther := uuid.NewString()
		seedExec(t, db, "rootOther", `insert into comments (id, issue_key, author, body, anchor) values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'r2', jsonb_build_object('artifact_id', $3::text))`, rootOther, issue.Key, otherDoc)
		child := uuid.NewString()
		seedExec(t, db, "child", `insert into comments (id, issue_key, author, body, reply_to) values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'ch', $3::uuid)`, child, issue.Key, rootSpec)

		res := pauseDuringRead(t, func(entered, release chan struct{}) {
			var once sync.Once
			setHooks(questionMapReadHooks{afterScope: func() {
				once.Do(func() { close(entered); <-release })
			}})
		}, "alice", "comment", child, func() {
			seedExec(t, db, "reparent child", `update comments set reply_to = $1::uuid where id = $2::uuid`, rootOther, child)
		})
		if res.Code != http.StatusOK {
			t.Fatalf("paused read status=%d body=%s", res.Code, res.Body.String())
		}
		if got := decodeBody[questionMapAnswer](t, res); got.Document != issue.PrimaryArtifactID {
			t.Fatalf("paused read doc=%q, want snapshot doc %q", got.Document, issue.PrimaryArtifactID)
		}
		requireInvalidatedMatchesNoTag(t, srv, "alice", "comment", child, res.Header().Get("ETag"), "tag before reply_to change")
	})

	// 4. Paused between map & copy: copy's source ask answered.
	t.Run("between map and copy: source ask answered", func(t *testing.T) {
		issue := qmCreateIssue(t, handler, db, "SNAP1", "Snap copy", "# Src")
		srcAsk := uuid.NewString()
		qmInsertVersion(t, db, issue.PrimaryArtifactID, "# Src\n\n"+questionBlockText("sq1", "Src?"))
		seedExec(t, db, "srcAsk", `insert into asks (id, issue_key, author, question, block_artifact_id, block_id) values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'Src?', $3::uuid, 'sq1')`, srcAsk, issue.Key, issue.PrimaryArtifactID)
		seedAskOpenedEvent(t, db, issue.Key, srcAsk)
		copyDoc := qmNewDocument(t, handler, db, issue.Key, "copy")
		qmInsertVersion(t, db, copyDoc, "# Copy\n\n"+questionBlockText("cq1", "Src?"))
		qmSeedBlockAndCopyTuple(t, db, copyDoc, "cq1", "ask", qmArtifactRefKey(t, db, copyDoc)+"#cq1", srcAsk, true)
		msg := uuid.NewString()
		seedExec(t, db, "msg on issue", `insert into comments (id, issue_key, author, body, anchor) values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'c', jsonb_build_object('artifact_id', $3::text))`, msg, issue.Key, copyDoc)

		res := pauseDuringRead(t, func(entered, release chan struct{}) {
			var once sync.Once
			setHooks(questionMapReadHooks{beforeCopy: func() {
				once.Do(func() { close(entered); <-release })
			}})
		}, "alice", "comment", msg, func() {
			if r := dispatchRequest(t, handler, http.MethodPost, "/api/v1/asks/"+srcAsk+"/answer", map[string]any{
				"text": "Done.", "expected_edited_at": readBlockAsk(t, handler, srcAsk).EditedAt,
			}, "alice"); r.Code != http.StatusOK {
				t.Fatalf("answer srcAsk: status=%d body=%s", r.Code, r.Body.String())
			}
		})
		if res.Code != http.StatusOK {
			t.Fatalf("paused read status=%d body=%s", res.Code, res.Body.String())
		}
		requireInvalidatedMatchesNoTag(t, srv, "alice", "comment", msg, res.Header().Get("ETag"), "tag before source ask answered")
	})

	// 5. Cold document source whose first map statement shows a copy, with a new version committed
	// between that statement and the transaction's: body and tag are the transaction's snapshot.
	t.Run("cold document with copy: new version between probe and tx", func(t *testing.T) {
		issue := qmCreateIssue(t, handler, db, "SNAP1", "Cold copy", "# Src")
		srcAsk := uuid.NewString()
		seedExec(t, db, "srcAsk", `insert into asks (id, issue_key, author, question, block_artifact_id, block_id) values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'Src?', $3::uuid, 'sq1')`, srcAsk, issue.Key, issue.PrimaryArtifactID)
		copyDoc := qmNewDocument(t, handler, db, issue.Key, "cold-copy")
		qmInsertVersion(t, db, copyDoc, "# V1\n\n"+questionBlockText("cq1", "Src?"))
		qmSeedBlockAndCopyTuple(t, db, copyDoc, "cq1", "ask", qmArtifactRefKey(t, db, copyDoc)+"#cq1", srcAsk, true)
		ownAsk := uuid.NewString()
		seedExec(t, db, "ownAsk", `insert into asks (id, issue_key, author, question, block_artifact_id, block_id) values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'Own?', $3::uuid, 'oq2')`, ownAsk, issue.Key, copyDoc)

		res := pauseDuringRead(t, func(entered, release chan struct{}) {
			var once sync.Once
			setHooks(questionMapReadHooks{beforeCopySnapshot: func() {
				once.Do(func() { close(entered); <-release })
			}})
		}, "alice", "artifact", copyDoc, func() {
			qmInsertVersion(t, db, copyDoc, "# V2\n\n"+questionBlockText("cq1", "Src?")+"\n"+questionBlockText("oq2", "Own?"))
		})
		if res.Code != http.StatusOK {
			t.Fatalf("cold copy read status=%d body=%s", res.Code, res.Body.String())
		}
		got := decodeBody[questionMapAnswer](t, res)
		if len(got.Questions) != 2 {
			t.Fatalf("cold copy read should see transaction snapshot V2 (2 questions), got %+v", got)
		}
		tag := res.Header().Get("ETag")
		if tag == "" {
			t.Fatalf("cold copy read returned no ETag")
		}
		// Since the tag is from the transaction's snapshot (V2), polling again with it answers 304!
		require304(t, srv, "alice", "artifact", copyDoc, tag, "cold copy tx snapshot tag answers 304")
	})

	// 6. Comment read paused between scope & map while raw SQL rewrites markdown at the same
	// version number and a second reader of the same cache reads the map.
	t.Run("comment read paused across same-number markdown rewrite with concurrent cache reader", func(t *testing.T) {
		issue := qmCreateIssue(t, handler, db, "SNAP1", "Cache stamp snap", "# Initial")
		vNum := qmInsertVersion(t, db, issue.PrimaryArtifactID, "# V\n\n"+questionBlockText("q1", "Q1?"))
		ask1 := uuid.NewString()
		seedExec(t, db, "ask1", `insert into asks (id, issue_key, author, question, block_artifact_id, block_id) values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'Q1?', $3::uuid, 'q1')`, ask1, issue.Key, issue.PrimaryArtifactID)
		ask2 := uuid.NewString()
		seedExec(t, db, "ask2", `insert into asks (id, issue_key, author, question, block_artifact_id, block_id) values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'Q2?', $3::uuid, 'q2')`, ask2, issue.Key, issue.PrimaryArtifactID)
		cmt := uuid.NewString()
		seedExec(t, db, "cmt", `insert into comments (id, issue_key, author, body) values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'c')`, cmt, issue.Key)

		var (
			secondRes       *httptest.ResponseRecorder
			parsesBeforeOld uint64
			parsesAfterOld  uint64
		)
		oldRes := pauseDuringRead(t, func(entered, release chan struct{}) {
			var once sync.Once
			setHooks(questionMapReadHooks{afterScope: func() {
				once.Do(func() { close(entered); <-release })
			}})
		}, "alice", "comment", cmt, func() {
			seedExec(t, db, "rewrite markdown at same version number", `
				update artifact_versions set markdown = $1
				where artifact_id = $2::uuid and number = $3
			`, "# V\n\n"+questionBlockText("q1", "Q1?")+"\n"+questionBlockText("q2", "Q2?"), issue.PrimaryArtifactID, vNum)
			// Second reader reads the newer markdown on the same cache (without hitting the pause hook).
			secondRes, _ = srv.poll(t, "alice", "artifact", issue.PrimaryArtifactID)
			parsesBeforeOld = cache.BlockParses()
		})
		parsesAfterOld = cache.BlockParses()

		if secondRes.Code != http.StatusOK || oldRes.Code != http.StatusOK {
			t.Fatalf("second=%d old=%d, want 200", secondRes.Code, oldRes.Code)
		}
		oldBody := decodeBody[questionMapAnswer](t, oldRes)
		secondBody := decodeBody[questionMapAnswer](t, secondRes)
		if len(oldBody.Questions) != 1 || oldBody.Questions[0].BlockID != "q1" {
			t.Fatalf("older snapshot should have 1 question (q1), got %+v", oldBody)
		}
		if len(secondBody.Questions) != 2 {
			t.Fatalf("newer snapshot should have 2 questions, got %+v", secondBody)
		}
		if parsesAfterOld != parsesBeforeOld+1 {
			t.Errorf("older snapshot read moved BlockParses by %d, want 1", parsesAfterOld-parsesBeforeOld)
		}
		// Older tag must NOT answer 304 now.
		requireInvalidatedMatchesNoTag(t, srv, "alice", "comment", cmt, oldRes.Header().Get("ETag"), "older snapshot tag invalidated")
		// Third read binds the newer stamp and parses nothing (neither MarkdownReads nor BlockParses moves).
		mdBefore3 := cache.MarkdownReads()
		parsesBefore3 := cache.BlockParses()
		thirdRes, _ := srv.poll(t, "alice", "artifact", issue.PrimaryArtifactID)
		if thirdRes.Code != http.StatusOK {
			t.Fatalf("third read status=%d body=%s", thirdRes.Code, thirdRes.Body.String())
		}
		if got := decodeBody[questionMapAnswer](t, thirdRes); len(got.Questions) != 2 {
			t.Fatalf("third read should see 2 questions, got %+v", got)
		}
		if cache.MarkdownReads() != mdBefore3 || cache.BlockParses() != parsesBefore3 {
			t.Errorf("third read moved counters: markdown +%d parses +%d, want 0/0",
				cache.MarkdownReads()-mdBefore3, cache.BlockParses()-parsesBefore3)
		}
	})
}

// TestAForgedQuestionMapTagIsNotAnswered304 checks key/ciphertext/AAD forgery resistance, two-key
// rotation, and RFC 9110 §13.1.2 If-None-Match list forms, weak comparison, bound of 8, and *.
func TestAForgedQuestionMapTagIsNotAnswered304(t *testing.T) {
	t.Parallel()
	key1 := auth.SingleSigningKey("signing-key-1")
	key2 := auth.SingleSigningKey("signing-key-2")
	rotated, err := auth.ParseSigningKeys("signing-key-2 signing-key-1")
	if err != nil {
		t.Fatalf("ParseSigningKeys: %v", err)
	}

	srv := newConditionalQuestionMapServer(t, testServerOptions{
		buildCommit:         "commit-A",
		questionMapETagKeys: key1.Derive(QuestionMapETagKeyInfo),
	})
	db := srv.database
	handler := srv.handler

	issue := qmCreateIssue(t, handler, db, "FORGE", "Forge tests", "# Spec")
	specID := issue.PrimaryArtifactID
	qmInsertVersion(t, db, specID, "# Spec\n\n"+questionBlockText("q1", "Q?"))
	askID := uuid.NewString()
	seedExec(t, db, "ask", `insert into asks (id, issue_key, author, question, block_artifact_id, block_id) values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'Q?', $3::uuid, 'q1')`, askID, issue.Key, specID)
	otherDoc := qmNewDocument(t, handler, db, issue.Key, "other")

	staleTag, _ := requireFreshTag(t, srv, "alice", "artifact", specID, "stale tag v1")
	qmInsertVersion(t, db, specID, "# Spec v2\n\n"+questionBlockText("q1", "Q?"))
	currentTag, _ := requireFreshTag(t, srv, "alice", "artifact", specID, "current tag v2")

	// Forged key.
	srvOtherKey := newConditionalQuestionMapServer(t, testServerOptions{
		store:               db,
		buildCommit:         "commit-A",
		questionMapETagKeys: key2.Derive(QuestionMapETagKeyInfo),
	})
	otherKeyTag, _ := requireFreshTag(t, srvOtherKey, "alice", "artifact", specID, "other key tag")
	if res, _ := srv.poll(t, "alice", "artifact", specID, otherKeyTag); res.Code != http.StatusOK {
		t.Errorf("tag sealed under another key: status=%d, want 200", res.Code)
	}

	// Flipped byte inside ciphertext.
	flipped := []byte(currentTag)
	mid := len(flipped) / 2
	if flipped[mid] == 'A' {
		flipped[mid] = 'B'
	} else {
		flipped[mid] = 'A'
	}
	if res, _ := srv.poll(t, "alice", "artifact", specID, string(flipped)); res.Code != http.StatusOK {
		t.Errorf("tag with flipped byte: status=%d, want 200", res.Code)
	}

	// Other source (different kind/id pointing to same doc, and different doc).
	if res, _ := srv.poll(t, "alice", "ask", askID, currentTag); res.Code != http.StatusOK {
		t.Errorf("artifact tag sent for ask source: status=%d, want 200", res.Code)
	}
	if res, _ := srv.poll(t, "alice", "artifact", otherDoc, currentTag); res.Code != http.StatusOK {
		t.Errorf("tag sent for other doc: status=%d, want 200", res.Code)
	}

	// Other reader.
	if res, _ := srv.poll(t, "bob", "artifact", specID, currentTag); res.Code != http.StatusOK {
		t.Errorf("alice's tag sent by bob: status=%d, want 200", res.Code)
	}

	// Other build.
	srvBuildB := newConditionalQuestionMapServer(t, testServerOptions{
		store:               db,
		buildCommit:         "commit-B",
		questionMapETagKeys: key1.Derive(QuestionMapETagKeyInfo),
	})
	if res, _ := srvBuildB.poll(t, "alice", "artifact", specID, currentTag); res.Code != http.StatusOK {
		t.Errorf("commit-A tag sent to commit-B: status=%d, want 200", res.Code)
	}

	// Other prefix.
	wrongPrefix := strings.Replace(currentTag, `"qm3.`, `"qm2.`, 1)
	if res, _ := srv.poll(t, "alice", "artifact", specID, wrongPrefix); res.Code != http.StatusOK {
		t.Errorf("wrong prefix tag: status=%d, want 200", res.Code)
	}

	// Two-key rotation: server with [key2, key1] answers 304 for tag sealed under key1.
	srvRotated := newConditionalQuestionMapServer(t, testServerOptions{
		store:               db,
		buildCommit:         "commit-A",
		questionMapETagKeys: rotated.Derive(QuestionMapETagKeyInfo),
	})
	require304(t, srvRotated, "alice", "artifact", specID, currentTag, "two-key rotation accepts second key")

	// RFC 9110 §13.1.2 list forms:
	// 1. Stale + current -> 304 with current tag from 1 revision statement.
	res, stmts := srv.poll(t, "alice", "artifact", specID, staleTag+", "+currentTag)
	if res.Code != http.StatusNotModified || res.Header().Get("ETag") != currentTag {
		t.Fatalf("stale + current list: status=%d etag=%q, want 304 with %q", res.Code, res.Header().Get("ETag"), currentTag)
	}
	requireOnlyRevisionTablesSQL(t, stmts, "stale + current list")

	// 2. Same list with current in W/ form -> 304.
	res, stmts = srv.poll(t, "alice", "artifact", specID, staleTag+", W/"+currentTag)
	if res.Code != http.StatusNotModified || res.Header().Get("ETag") != currentTag {
		t.Fatalf("stale + W/current list: status=%d etag=%q, want 304 with %q", res.Code, res.Header().Get("ETag"), currentTag)
	}
	requireOnlyRevisionTablesSQL(t, stmts, "stale + W/current list")

	// 3. Two stale tags -> 200.
	if res, _ := srv.poll(t, "alice", "artifact", specID, staleTag+", "+staleTag); res.Code != http.StatusOK {
		t.Errorf("two stale tags: status=%d, want 200", res.Code)
	}

	// 4. Nine tags with current last (past bound of 8) -> 200.
	nine := strings.Repeat(staleTag+", ", 8) + currentTag
	if res, _ := srv.poll(t, "alice", "artifact", specID, nine); res.Code != http.StatusOK {
		t.Errorf("nine tags with current last: status=%d, want 200", res.Code)
	}

	// 5. * on a map with a tag -> 200 with ETag.
	if res, _ := srv.poll(t, "alice", "artifact", specID, "*"); res.Code != http.StatusOK || res.Header().Get("ETag") == "" {
		t.Errorf("If-None-Match: * on tagged map: status=%d etag=%q, want 200 with ETag", res.Code, res.Header().Get("ETag"))
	}

	// 6. * on a map with no validator (prefix id) -> 200 with no ETag.
	if res, _ := srv.poll(t, "alice", "artifact", specID[:8], "*"); res.Code != http.StatusOK || res.Header().Get("ETag") != "" {
		t.Errorf("If-None-Match: * on untagged map: status=%d etag=%q, want 200 with no ETag", res.Code, res.Header().Get("ETag"))
	}
}

// runTwoConnsInBothOrders runs two concurrent database transactions held at a barrier before
// commit, commits one, invokes betweenCommits (which reads a tag), commits the other, and runs
// afterBoth, for both commit orders (A-then-B and B-then-A).
func runTwoConnsInBothOrders(
	t *testing.T,
	db *store.Store,
	setup func(t *testing.T) (txA, txB func(context.Context, pgx.Tx) error, between func() string, verify func(tag string)),
) {
	t.Helper()
	for _, order := range []struct {
		name   string
		aFirst bool
	}{{"A then B", true}, {"B then A", false}} {
		t.Run(order.name, func(t *testing.T) {
			ctx := context.Background()
			fnA, fnB, between, verify := setup(t)
			readyA, commitA, doneA := make(chan struct{}), make(chan struct{}), make(chan error, 1)
			readyB, commitB, doneB := make(chan struct{}), make(chan struct{}), make(chan error, 1)
			var closeAOnce, closeBOnce sync.Once
			releaseA := func() { closeAOnce.Do(func() { close(commitA) }) }
			releaseB := func() { closeBOnce.Do(func() { close(commitB) }) }
			var aWaited, bWaited bool
			defer func() {
				releaseA()
				releaseB()
				if !aWaited {
					if err := <-doneA; err != nil {
						t.Errorf("tx A after the test stopped: %v", err)
					}
				}
				if !bWaited {
					if err := <-doneB; err != nil {
						t.Errorf("tx B after the test stopped: %v", err)
					}
				}
			}()

			run := func(fn func(context.Context, pgx.Tx) error, ready, goCommit chan struct{}, done chan error) {
				tx, err := db.Pool.Begin(ctx)
				if err != nil {
					done <- err
					return
				}
				if err := fn(ctx, tx); err != nil {
					_ = tx.Rollback(ctx)
					done <- err
					return
				}
				close(ready)
				<-goCommit
				done <- tx.Commit(ctx)
			}

			go run(fnA, readyA, commitA, doneA)
			go run(fnB, readyB, commitB, doneB)
			select {
			case <-readyA:
			case err := <-doneA:
				aWaited = true
				t.Fatalf("tx A before barrier: %v", err)
			}
			select {
			case <-readyB:
			case err := <-doneB:
				bWaited = true
				t.Fatalf("tx B before barrier: %v", err)
			}

			if order.aFirst {
				releaseA()
				aWaited = true
				if err := <-doneA; err != nil {
					t.Fatalf("commit A: %v", err)
				}
				tag := between()
				releaseB()
				bWaited = true
				if err := <-doneB; err != nil {
					t.Fatalf("commit B: %v", err)
				}
				verify(tag)
			} else {
				releaseB()
				bWaited = true
				if err := <-doneB; err != nil {
					t.Fatalf("commit B: %v", err)
				}
				tag := between()
				releaseA()
				aWaited = true
				if err := <-doneA; err != nil {
					t.Fatalf("commit A: %v", err)
				}
				verify(tag)
			}
		})
	}
}

// TestACopysTagMovesWithItsSourceWhicheverCommitsFirst proves that creating a copy and renaming/
// reserving its source document & ask invalidate the copy's tag in either commit order.
func TestACopysTagMovesWithItsSourceWhicheverCommitsFirst(t *testing.T) {
	t.Parallel()
	srv := newConditionalQuestionMapServer(t, testServerOptions{})
	db := srv.database
	handler := srv.handler

	runTwoConnsInBothOrders(t, db, func(t *testing.T) (func(context.Context, pgx.Tx) error, func(context.Context, pgx.Tx) error, func() string, func(string)) {
		issue := qmCreateIssue(t, handler, db, "CORDER", "Copy commit order", "# Src")
		srcDoc := issue.PrimaryArtifactID
		qmInsertVersion(t, db, srcDoc, "# Src\n\n"+questionBlockText("sq1", "Q?"))
		srcAsk := uuid.NewString()
		seedExec(t, db, "srcAsk", `insert into asks (id, issue_key, author, question, block_artifact_id, block_id) values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'Q?', $3::uuid, 'sq1')`, srcAsk, issue.Key, srcDoc)
		copyDoc := qmNewDocument(t, handler, db, issue.Key, "copy")
		blockAddr := qmArtifactRefKey(t, db, copyDoc) + "#cq1"
		seedExec(t, db, "block node", `insert into graph_nodes (kind, id, supertag, visibility, state, made_at, made_by, source_event) values ('block', $1, 'block', 'project', 'live', now(), '{"kind":"user","id":"alice"}'::jsonb, 0) on conflict do nothing`, blockAddr)

		txMakeCopy := func(ctx context.Context, tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `insert into artifact_versions (artifact_id, number, markdown) values ($1::uuid, (select coalesce(max(number), 0)+1 from artifact_versions where artifact_id = $1::uuid), $2)`, copyDoc, "# Copy\n\n"+questionBlockText("cq1", "Q?")); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `insert into document_blocks (artifact_id, block_id, node_id, type, text_sha256, excerpt, changed_version, changed_at, node_kind, node_address) values ($1::uuid, 'cq1', $2, 'ask', 'sha', 'ex', 1, now(), 'block', $3) on conflict (artifact_id, block_id) do update set node_kind = excluded.node_kind, node_address = excluded.node_address`, copyDoc, copyDoc+"/cq1", blockAddr); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, `insert into graph_tuples (from_kind, from_id, kind, to_kind, to_id, at, who, source_event, asserted) values ('block', $1, 'copied_from', 'ask', $2, now(), '{"kind":"user","id":"alice"}'::jsonb, 0, true)`, blockAddr, srcAsk)
			return err
		}
		txRenameAndReserve := func(ctx context.Context, tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `update artifacts set slug = $1 where id = $2::uuid`, "spec-renamed-"+uuid.NewString()[:8], srcDoc); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, `insert into graph_nodes (kind, id, supertag, visibility, state, made_at, made_by, source_event) values ('ask', $1, 'ask', 'author', 'live', now(), '{"kind":"user","id":"alice"}'::jsonb, 0) on conflict (kind, id) do update set visibility = 'author', made_by = excluded.made_by`, srcAsk)
			return err
		}
		between := func() string {
			tag, _ := requireFreshTag(t, srv, "bob", "artifact", copyDoc, "between commits")
			return tag
		}
		verify := func(tag string) {
			requireInvalidatedMatchesNoTag(t, srv, "bob", "artifact", copyDoc, tag, "after both commits")
		}
		return txMakeCopy, txRenameAndReserve, between, verify
	})
}

// TestACopysRetractionAndItsDocumentsRenameInvalidateItsTagInEitherOrder proves that renaming the
// copying document (raw SQL) and retracting its copy tuple at the block's stored address
// invalidate the copying document's tag in either commit order.
func TestACopysRetractionAndItsDocumentsRenameInvalidateItsTagInEitherOrder(t *testing.T) {
	t.Parallel()
	srv := newConditionalQuestionMapServer(t, testServerOptions{})
	db := srv.database
	handler := srv.handler

	runTwoConnsInBothOrders(t, db, func(t *testing.T) (func(context.Context, pgx.Tx) error, func(context.Context, pgx.Tx) error, func() string, func(string)) {
		issue := qmCreateIssue(t, handler, db, "RORDER", "Retract vs rename", "# Src")
		srcAsk := uuid.NewString()
		seedExec(t, db, "srcAsk", `insert into asks (id, issue_key, author, question, block_artifact_id, block_id) values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'Q?', $3::uuid, 'sq1')`, srcAsk, issue.Key, issue.PrimaryArtifactID)
		copyDoc := qmNewDocument(t, handler, db, issue.Key, "copy")
		qmInsertVersion(t, db, copyDoc, "# Copy\n\n"+questionBlockText("cq1", "Q?"))
		storedAddr := qmArtifactRefKey(t, db, copyDoc) + "#cq1"
		qmSeedBlockAndCopyTuple(t, db, copyDoc, "cq1", "ask", storedAddr, srcAsk, true)

		txRename := func(ctx context.Context, tx pgx.Tx) error {
			_, err := tx.Exec(ctx, `update artifacts set slug = $1 where id = $2::uuid`, "renamed-"+uuid.NewString()[:8], copyDoc)
			return err
		}
		txRetract := func(ctx context.Context, tx pgx.Tx) error {
			_, err := tx.Exec(ctx, `insert into graph_tuples (from_kind, from_id, kind, to_kind, to_id, at, who, source_event, asserted) values ('block', $1, 'copied_from', 'ask', $2, now(), '{"kind":"user","id":"alice"}'::jsonb, 0, false)`, storedAddr, srcAsk)
			return err
		}
		between := func() string {
			tag, _ := requireFreshTag(t, srv, "alice", "artifact", copyDoc, "between commits")
			return tag
		}
		verify := func(tag string) {
			requireInvalidatedMatchesNoTag(t, srv, "alice", "artifact", copyDoc, tag, "after both commits")
			_, after := requireFreshTag(t, srv, "alice", "artifact", copyDoc, "final map")
			if len(after.Questions) != 0 {
				t.Fatalf("copy should have left the map after retraction, got %+v", after)
			}
		}
		return txRename, txRetract, between, verify
	})
}

// TestACopyBetweenTwoProjectDocumentsMovesItsTag checks two unlinked project documents A and B
// where B copies an ask of A: B's tag opens to A and owner B, hides A's uuid in ciphertext,
// moves on ask reservation/reveal, A's new version, and new copy tuple on B, while A stays 304.
func TestACopyBetweenTwoProjectDocumentsMovesItsTag(t *testing.T) {
	t.Parallel()
	srv := newConditionalQuestionMapServer(t, testServerOptions{})
	db := srv.database
	handler := srv.handler

	// Create project via an issue, then two unlinked project documents A and B.
	_ = qmCreateIssue(t, handler, db, "PJC", "Seed project", "# Seed")
	docA := createProjectDocument(t, handler, "PJC", "doc-a.md", "# A\n")
	docB := createProjectDocument(t, handler, "PJC", "doc-b.md", "# B\n")
	awaitSettled(t, db, docA.ID, docB.ID)
	qmInsertVersion(t, db, docA.ID, "# A\n\n"+questionBlockText("pq1", "Project question?"))
	qmInsertVersion(t, db, docB.ID, "# B\n\n"+questionBlockText("pb1", "Project question?"))

	askA := uuid.NewString()
	seedExec(t, db, "project ask on docA", `
		insert into asks (id, artifact_id, author, question, block_artifact_id, block_id)
		values ($1::uuid, $2::uuid, '{"kind":"user","id":"alice"}'::jsonb, 'Project question?', $2::uuid, 'pq1')
	`, askA, docA.ID)
	qmSeedBlockAndCopyTuple(t, db, docB.ID, "pb1", "ask", qmArtifactRefKey(t, db, docB.ID)+"#pb1", askA, true)

	// Open B's tag with the test key -> contains document A and owner docB, the document no issue owns.
	bobTagB, bobMapBefore := requireFreshTag(t, srv, "bob", "artifact", docB.ID, "bob reads B before reservation")
	if len(bobMapBefore.Questions) != 1 || bobMapBefore.Questions[0].Ask != askA {
		t.Fatalf("bob before reservation should see copy of askA, got %+v", bobMapBefore)
	}
	bobAAD := srv.served.questionMapAAD(false, "artifact", docB.ID, model.Actor{Kind: "user", ID: "bob"})
	opened, err := srv.seal.open(bobAAD, bobTagB)
	if err != nil {
		t.Fatalf("open B's tag: %v", err)
	}
	if opened.OwnerArtifactID != docB.ID || opened.OwnerIssueKey != "" {
		t.Errorf("B's tag owner=(issue %q, document %q), want document %q alone", opened.OwnerIssueKey, opened.OwnerArtifactID, docB.ID)
	}
	hasDocA := false
	for _, cd := range opened.CopyDocs {
		if cd.ID == docA.ID {
			hasDocA = true
		}
	}
	if !hasDocA {
		t.Errorf("B's tag CopyDocs=%+v missing docA %s", opened.CopyDocs, docA.ID)
	}

	// Reserve askA for alice -> bob's tag answers 200 without copy.
	qmSetNodeVisibility(t, db, graphstore.KindAsk, askA, graphstore.VisibilityAuthor, `{"kind":"user","id":"alice"}`)
	bobHiddenTag := requireInvalidatedMatchesNoTag(t, srv, "bob", "artifact", docB.ID, bobTagB, "bob after askA reserved")
	_, bobHiddenMap := requireFreshTag(t, srv, "bob", "artifact", docB.ID, "bob tagless while hidden")
	if len(bobHiddenMap.Questions) != 0 {
		t.Fatalf("bob while askA reserved should see empty map, got %+v", bobHiddenMap)
	}

	// While askA is still reserved, bob's tag holds no uuid of A or askA in its text, and opens to docA.
	if strings.Contains(bobHiddenTag, docA.ID) || strings.Contains(bobHiddenTag, askA) {
		t.Errorf("B's sealed tag leaked docA or askA uuid in clear: %s", bobHiddenTag)
	}
	openedHidden, err := srv.seal.open(bobAAD, bobHiddenTag)
	if err != nil {
		t.Fatalf("open bob's hidden tag: %v", err)
	}
	hasDocAHidden := false
	for _, cd := range openedHidden.CopyDocs {
		if cd.ID == docA.ID {
			hasDocAHidden = true
		}
	}
	if !hasDocAHidden {
		t.Errorf("bob's tag while askA hidden CopyDocs=%+v missing docA %s", openedHidden.CopyDocs, docA.ID)
	}

	// New version of A makes bob's tag answer 200 with the same (empty) map.
	qmInsertVersion(t, db, docA.ID, "# A v2\n\n"+questionBlockText("pq1", "Project question?"))
	bobAfterA := requireInvalidatedMatchesNoTag(t, srv, "bob", "artifact", docB.ID, bobHiddenTag, "new version of A while askA hidden")

	// Make askA visible again -> bob's fresh tag answers 200 with the copy back!
	qmSetNodeVisibility(t, db, graphstore.KindAsk, askA, graphstore.VisibilityProject, `{"kind":"user","id":"alice"}`)
	requireInvalidatedMatchesNoTag(t, srv, "bob", "artifact", docB.ID, bobAfterA, "askA made visible again")
	_, bobBack := requireFreshTag(t, srv, "bob", "artifact", docB.ID, "bob after reveal")
	if len(bobBack.Questions) != 1 || bobBack.Questions[0].Ask != askA {
		t.Fatalf("bob after reveal should see copy back, got %+v", bobBack)
	}

	// New copy tuple on B invalidates B's tag while A's tag stays 304!
	tagA, _ := requireFreshTag(t, srv, "alice", "artifact", docA.ID, "A before B's new copy tuple")
	tagB, _ := requireFreshTag(t, srv, "alice", "artifact", docB.ID, "B before B's new copy tuple")
	qmInsertVersion(t, db, docB.ID, "# B\n\n"+questionBlockText("pb1", "Project question?")+"\n"+questionBlockText("pb2", "Project question?"))
	qmSeedBlockAndCopyTuple(t, db, docB.ID, "pb2", "ask", qmArtifactRefKey(t, db, docB.ID)+"#pb2", askA, true)
	requireInvalidatedMatchesNoTag(t, srv, "alice", "artifact", docB.ID, tagB, "B after new copy tuple")
	require304(t, srv, "alice", "artifact", docA.ID, tagA, "A stays 304 through B's copy")
}

// TestABlockAsksMoveAndVisibilityInvalidateTheMapInEitherOrder proves that moving a block ask
// from document A to document B and reserving it for its author invalidate both A's and B's tags
// in either commit order.
func TestABlockAsksMoveAndVisibilityInvalidateTheMapInEitherOrder(t *testing.T) {
	t.Parallel()
	srv := newConditionalQuestionMapServer(t, testServerOptions{})
	db := srv.database
	handler := srv.handler

	runTwoConnsInBothOrders(t, db, func(t *testing.T) (func(context.Context, pgx.Tx) error, func(context.Context, pgx.Tx) error, func() string, func(string)) {
		issue := qmCreateIssue(t, handler, db, "MORDER", "Move vs vis", "# A")
		docA := issue.PrimaryArtifactID
		docB := qmNewDocument(t, handler, db, issue.Key, "doc-b")
		qmInsertVersion(t, db, docA, "# A\n\n"+questionBlockText("q1", "Q?"))
		qmInsertVersion(t, db, docB, "# B\n\n"+questionBlockText("q1", "Q?"))
		askID := uuid.NewString()
		seedExec(t, db, "ask on A", `insert into asks (id, issue_key, author, question, block_artifact_id, block_id) values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'Q?', $3::uuid, 'q1')`, askID, issue.Key, docA)

		var tagA, tagB string
		txMove := func(ctx context.Context, tx pgx.Tx) error {
			_, err := tx.Exec(ctx, `update asks set block_artifact_id = $1::uuid where id = $2::uuid`, docB, askID)
			return err
		}
		txReserve := func(ctx context.Context, tx pgx.Tx) error {
			_, err := tx.Exec(ctx, `insert into graph_nodes (kind, id, supertag, visibility, state, made_at, made_by, source_event) values ('ask', $1, 'ask', 'author', 'live', now(), '{"kind":"user","id":"alice"}'::jsonb, 0) on conflict (kind, id) do update set visibility = 'author', made_by = excluded.made_by`, askID)
			return err
		}
		between := func() string {
			tagA, _ = requireFreshTag(t, srv, "bob", "artifact", docA, "bob reads A between commits")
			tagB, _ = requireFreshTag(t, srv, "bob", "artifact", docB, "bob reads B between commits")
			return tagB
		}
		verify := func(string) {
			requireInvalidatedMatchesNoTag(t, srv, "bob", "artifact", docA, tagA, "A after both commits")
			requireInvalidatedMatchesNoTag(t, srv, "bob", "artifact", docB, tagB, "B after both commits")
		}
		return txMove, txReserve, between, verify
	})
}

// TestAMapOfManyCopiesTakesATag proves a document with 17 copies of asks from 17 other documents
// answers 200 with a tag opening to all 17 documents, answers 304 from one revision statement, and
// invalidates when one source ask is answered.
func TestAMapOfManyCopiesTakesATag(t *testing.T) {
	t.Parallel()
	srv := newConditionalQuestionMapServer(t, testServerOptions{})
	db := srv.database
	handler := srv.handler

	issue := qmCreateIssue(t, handler, db, "MANY17", "17 copies", "# Spec")

	const numCopies = 17
	srcDocs := make([]string, numCopies)
	srcAsks := make([]string, numCopies)
	var copyMD strings.Builder
	copyMD.WriteString("# Many copies\n\n")
	for i := range numCopies {
		doc := qmNewDocument(t, handler, db, issue.Key, fmt.Sprintf("src-%d", i))
		bid := fmt.Sprintf("src%d", i)
		qmInsertVersion(t, db, doc, "# Src\n\n"+questionBlockText(bid, fmt.Sprintf("Question %d?", i)))
		askID := uuid.NewString()
		seedExec(t, db, fmt.Sprintf("src ask %d", i), `
			insert into asks (id, issue_key, author, question, block_artifact_id, block_id)
			values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, $3, $4::uuid, $5)
		`, askID, issue.Key, fmt.Sprintf("Question %d?", i), doc, bid)
		seedAskOpenedEvent(t, db, issue.Key, askID)
		srcDocs[i] = doc
		srcAsks[i] = askID
		copyMD.WriteString(questionBlockText(fmt.Sprintf("cp%d", i), fmt.Sprintf("Question %d?", i)))
	}

	copyDoc := qmNewDocument(t, handler, db, issue.Key, "many-copies")
	qmInsertVersion(t, db, copyDoc, copyMD.String())
	copyRef := qmArtifactRefKey(t, db, copyDoc)
	for i := range numCopies {
		bid := fmt.Sprintf("cp%d", i)
		qmSeedBlockAndCopyTuple(t, db, copyDoc, bid, "ask", copyRef+"#"+bid, srcAsks[i], true)
	}

	tag, body := requireFreshTag(t, srv, "alice", "artifact", copyDoc, "17 copies map")
	if len(body.Questions) != numCopies {
		t.Fatalf("17 copies map returned %d questions, want %d", len(body.Questions), numCopies)
	}
	aad := srv.served.questionMapAAD(false, "artifact", copyDoc, model.Actor{Kind: "user", ID: "alice"})
	opened, err := srv.seal.open(aad, tag)
	if err != nil {
		t.Fatalf("open 17-copy tag: %v", err)
	}
	if len(opened.CopyDocs) != numCopies {
		t.Fatalf("opened 17-copy tag holds %d CopyDocs, want %d", len(opened.CopyDocs), numCopies)
	}
	gotIDs := make([]string, len(opened.CopyDocs))
	for i, cd := range opened.CopyDocs {
		gotIDs[i] = cd.ID
	}
	wantIDs := slices.Clone(srcDocs)
	slices.Sort(wantIDs)
	if !slices.Equal(gotIDs, wantIDs) {
		t.Errorf("opened 17-copy tag docs=%v, want %v", gotIDs, wantIDs)
	}

	require304(t, srv, "alice", "artifact", copyDoc, tag, "17 copies 304")

	// Answer one source ask -> 200.
	readTarget := readBlockAsk(t, handler, srcAsks[9])
	if r := dispatchRequest(t, handler, http.MethodPost, "/api/v1/asks/"+srcAsks[9]+"/answer", map[string]any{
		"text": "Answered #9.", "expected_edited_at": readTarget.EditedAt,
	}, "alice"); r.Code != http.StatusOK {
		t.Fatalf("answer source ask #9: status=%d body=%s", r.Code, r.Body.String())
	}
	requireInvalidatedMatchesNoTag(t, srv, "alice", "artifact", copyDoc, tag, "17 copies after source ask #9 answered")
}

// TestADocumentsRenameAndVisibilityInvalidateItsTag proves that raw SQL slug rename and reserving
// the document's node for its author invalidate a non-author reader's tag in either sequential order.
func TestADocumentsRenameAndVisibilityInvalidateItsTag(t *testing.T) {
	t.Parallel()
	srv := newConditionalQuestionMapServer(t, testServerOptions{})
	db := srv.database
	handler := srv.handler

	for _, renameFirst := range []bool{true, false} {
		name := "visibility then rename"
		if renameFirst {
			name = "rename then visibility"
		}
		t.Run(name, func(t *testing.T) {
			issue := qmCreateIssue(t, handler, db, "RENVIS", name, "# Spec")
			doc := qmNewDocument(t, handler, db, issue.Key, "doc")
			qmInsertVersion(t, db, doc, "# Doc\n\n"+questionBlockText("q1", "Q?"))
			askID := uuid.NewString()
			seedExec(t, db, "ask", `insert into asks (id, issue_key, author, question, block_artifact_id, block_id) values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'Q?', $3::uuid, 'q1')`, askID, issue.Key, doc)

			if renameFirst {
				tag1, _ := requireFreshTag(t, srv, "bob", "artifact", doc, "bob before rename")
				seedExec(t, db, "raw rename", `update artifacts set slug = $1 where id = $2::uuid`, "ren-"+uuid.NewString()[:8], doc)
				tag2 := requireInvalidatedMatchesNoTag(t, srv, "bob", "artifact", doc, tag1, "after rename")
				newRef := qmArtifactRefKey(t, db, doc)
				qmSetNodeVisibility(t, db, graphstore.KindArtifact, newRef, graphstore.VisibilityAuthor, `{"kind":"user","id":"alice"}`)
				requireInvalidatedMatchesNoTag(t, srv, "bob", "artifact", doc, tag2, "after visibility reserved")
			} else {
				tag1, _ := requireFreshTag(t, srv, "bob", "artifact", doc, "bob before visibility")
				origRef := qmArtifactRefKey(t, db, doc)
				qmSetNodeVisibility(t, db, graphstore.KindArtifact, origRef, graphstore.VisibilityAuthor, `{"kind":"user","id":"alice"}`)
				tag2 := requireInvalidatedMatchesNoTag(t, srv, "bob", "artifact", doc, tag1, "after visibility reserved")
				seedExec(t, db, "raw rename", `update artifacts set slug = $1 where id = $2::uuid`, "ren-"+uuid.NewString()[:8], doc)
				requireInvalidatedMatchesNoTag(t, srv, "bob", "artifact", doc, tag2, "after rename")
			}
		})
	}
}

// TestAHiddenDocumentsQuestionMapAnswersAsAMissingOnesDoes holds the map route to its rule for a
// document the reader may not see, here one reserved for its author. Read as a document
// (kind=artifact) by its whole id, it answers as a document no row holds does, 200 with its id, no
// question and no ETag, so no validator tells the two apart. Read through an ask on one of its
// blocks, a comment anchored to it or a message of the issue whose spec it is, it answers 404
// NOT_FOUND with no ETag and no cache header, as a source whose text belongs to no document does.
// Either way, writes that move the hidden document's revision leave that answer as it was; a tag
// the reader took while it could see the document answers no 304 once the document is hidden, nor
// after those writes; the author reads the map with a tag all along; and once the reader may see
// the document again, the map answers with its questions and a tag that answers 304, where the tag
// from before it was hidden still answers none.
func TestAHiddenDocumentsQuestionMapAnswersAsAMissingOnesDoes(t *testing.T) {
	t.Parallel()
	srv := newConditionalQuestionMapServer(t, testServerOptions{})
	db := srv.database
	handler := srv.handler

	// answer is what bob's read of the map of id answers, with the tags given, as he sees it: the
	// status, the body with id written as <id>, and the validator and cache headers. A document no
	// row holds answers emptyUntagged and then the headers every answer of the route carries.
	answer := func(id string, tags ...string) string {
		t.Helper()
		res, _ := srv.poll(t, "bob", "artifact", id, tags...)
		body := strings.ReplaceAll(strings.TrimSpace(res.Body.String()), id, "<id>")
		return fmt.Sprintf("%d %s etag=%q cache-control=%q vary=%q",
			res.Code, body, res.Header().Get("ETag"), res.Header().Get("Cache-Control"), res.Header().Values("Vary"))
	}
	const emptyUntagged = `200 {"document":"<id>","questions":[]} etag="" cache-control="" `
	askOn := func(t *testing.T, issueKey, doc, blockID string) string {
		t.Helper()
		id := uuid.NewString()
		seedExec(t, db, "the ask of "+blockID, `
			insert into asks (id, issue_key, author, question, block_artifact_id, block_id)
			values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'Hidden?', $3::uuid, $4)
		`, id, issueKey, doc, blockID)
		return id
	}

	issue := qmCreateIssue(t, handler, db, "HIDE", "Hidden map", "# Spec")
	doc := qmNewDocument(t, handler, db, issue.Key, "hidden")
	qmInsertVersion(t, db, doc, "# Hidden\n\n"+questionBlockText("hq1", "Hidden?"))
	firstAsk := askOn(t, issue.Key, doc, "hq1")
	refKey := qmArtifactRefKey(t, db, doc)
	missing := uuid.NewString()

	missingAnswer := answer(missing)
	if !strings.HasPrefix(missingAnswer, emptyUntagged) {
		t.Fatalf("bob's read of a document no row holds answers %s, want %s and the route's headers", missingAnswer, emptyUntagged)
	}
	visibleTag, visible := requireFreshTag(t, srv, "bob", "artifact", doc, "bob while he may see the document")
	if len(visible.Questions) != 1 || visible.Questions[0].Ask != firstAsk {
		t.Fatalf("control: bob reads %+v while he may see the document, want hq1's ask %s", visible, firstAsk)
	}

	qmSetNodeVisibility(t, db, graphstore.KindArtifact, refKey, graphstore.VisibilityAuthor, `{"kind":"user","id":"alice"}`)
	if got := answer(doc); got != missingAnswer {
		t.Errorf("bob's read of the hidden document answers %s, want %s, as a document no row holds answers", got, missingAnswer)
	}
	if got := answer(doc, visibleTag); got != missingAnswer {
		t.Errorf("bob's read of the hidden document with the tag he took while he could see it answers %s, want %s", got, missingAnswer)
	}
	if _, own := requireFreshTag(t, srv, "alice", "artifact", doc, "alice reads the document hidden from bob"); len(own.Questions) != 1 {
		t.Errorf("control: alice reads %+v of the document hidden from bob, want hq1's ask", own)
	}

	before := qmDocRevision(t, db, doc)
	qmInsertVersion(t, db, doc, "# Hidden v2\n\n"+questionBlockText("hq1", "Hidden?")+"\n"+questionBlockText("hq2", "Hidden?"))
	askOn(t, issue.Key, doc, "hq2")
	if after := qmDocRevision(t, db, doc); after <= before {
		t.Fatalf("control: a new version and an ask block left the hidden document's revision at %d, want above %d", after, before)
	}
	if got := answer(doc); got != missingAnswer {
		t.Errorf("bob's read of the hidden document after it changed answers %s, want %s, as a document no row holds answers", got, missingAnswer)
	}
	if got := answer(doc, visibleTag); got != missingAnswer {
		t.Errorf("bob's read of the changed hidden document with his old tag answers %s, want %s", got, missingAnswer)
	}
	if got := answer(missing); got != missingAnswer {
		t.Errorf("bob's read of a document no row holds answers %s after the hidden one changed, want %s", got, missingAnswer)
	}

	qmSetNodeVisibility(t, db, graphstore.KindArtifact, refKey, graphstore.VisibilityProject, `{"kind":"user","id":"alice"}`)
	shownTag, shown := requireFreshTag(t, srv, "bob", "artifact", doc, "bob once he may see the document again")
	if len(shown.Questions) != 2 {
		t.Fatalf("bob reads %+v once he may see the document again, want hq1 and hq2", shown)
	}
	require304(t, srv, "bob", "artifact", doc, shownTag, "bob's tag once he may see the document again")
	if res, _ := srv.poll(t, "bob", "artifact", doc, visibleTag); res.Code != http.StatusOK || res.Header().Get("ETag") == "" {
		t.Errorf("bob's tag from before the document was hidden: status=%d ETag=%q, want 200 with a fresh ETag", res.Code, res.Header().Get("ETag"))
	}

	// requireNotFound holds bob's read of the map of the source kind and id names, with the tags
	// given, to the answer of a source whose text belongs to no document he may see: 404 NOT_FOUND
	// with no validator and no cache header.
	requireNotFound := func(t *testing.T, kind, id, what string, tags ...string) {
		t.Helper()
		res, _ := srv.poll(t, "bob", kind, id, tags...)
		if code := responseCode(t, res); res.Code != http.StatusNotFound || code != "NOT_FOUND" {
			t.Errorf("%s: status=%d code=%q body=%s, want 404 NOT_FOUND", what, res.Code, code, res.Body.String())
		}
		if got := res.Header().Get("ETag"); got != "" {
			t.Errorf("%s: ETag=%q, want none", what, got)
		}
		if got := res.Header().Get("Cache-Control"); got != "" {
			t.Errorf("%s: Cache-Control=%q, want none", what, got)
		}
	}

	// Each row reads a source whose text belongs to an issue's spec, which is the document hidden
	// from bob: an ask on one of its blocks, a comment anchored to it, or a message of its issue.
	// The source itself stays visible to bob all along.
	for _, kind := range []string{"ask", "comment", "message"} {
		t.Run(kind, func(t *testing.T) {
			owner := qmCreateIssue(t, handler, db, "HIDE", "Hidden "+kind+" map", "# Spec")
			spec := owner.PrimaryArtifactID
			qmInsertVersion(t, db, spec, "# Hidden spec\n\n"+questionBlockText("sq1", "Hidden?"))
			specAsk := askOn(t, owner.Key, spec, "sq1")
			var source string
			switch kind {
			case "ask":
				source = specAsk
			case "comment":
				source = replyChain(t, db, owner.Key, spec, 0)[0]
			case "message":
				source = uuid.NewString()
				seedExec(t, db, "a message of the issue", `
					insert into messages (id, issue_key, author, body)
					values ($1::uuid, $2, '{"kind":"user","id":"alice"}'::jsonb, 'About the spec')
				`, source, owner.Key)
			}
			specRef := qmArtifactRefKey(t, db, spec)

			visibleTag, visible := requireFreshTag(t, srv, "bob", kind, source, "bob's "+kind+" while he may see the spec")
			if visible.Document != spec || len(visible.Questions) != 1 || visible.Questions[0].Ask != specAsk {
				t.Fatalf("control: bob reads %+v of the %s while he may see the spec, want spec %s with sq1's ask %s", visible, kind, spec, specAsk)
			}
			require304(t, srv, "bob", kind, source, visibleTag, "bob's "+kind+" tag while he may see the spec")

			qmSetNodeVisibility(t, db, graphstore.KindArtifact, specRef, graphstore.VisibilityAuthor, `{"kind":"user","id":"alice"}`)
			requireNotFound(t, kind, source, "bob's read of the "+kind+" once its spec is hidden")
			requireNotFound(t, kind, source, "bob's read of the "+kind+" once its spec is hidden, with the tag he took while he could see it", visibleTag)
			if _, own := requireFreshTag(t, srv, "alice", kind, source, "alice reads the "+kind+" whose spec is hidden from bob"); len(own.Questions) != 1 {
				t.Errorf("control: alice reads %+v of the %s whose spec is hidden from bob, want sq1's ask", own, kind)
			}

			before := qmDocRevision(t, db, spec)
			qmInsertVersion(t, db, spec, "# Hidden spec v2\n\n"+questionBlockText("sq1", "Hidden?")+"\n"+questionBlockText("sq2", "Hidden?"))
			askOn(t, owner.Key, spec, "sq2")
			if after := qmDocRevision(t, db, spec); after <= before {
				t.Fatalf("control: a new version and an ask block left the hidden spec's revision at %d, want above %d", after, before)
			}
			requireNotFound(t, kind, source, "bob's read of the "+kind+" after its hidden spec changed")
			requireNotFound(t, kind, source, "bob's read of the "+kind+" after its hidden spec changed, with his old tag", visibleTag)

			qmSetNodeVisibility(t, db, graphstore.KindArtifact, specRef, graphstore.VisibilityProject, `{"kind":"user","id":"alice"}`)
			shownTag, shown := requireFreshTag(t, srv, "bob", kind, source, "bob's "+kind+" once he may see the spec again")
			if shown.Document != spec || len(shown.Questions) != 2 {
				t.Fatalf("bob reads %+v of the %s once he may see the spec again, want spec %s with sq1 and sq2", shown, kind, spec)
			}
			require304(t, srv, "bob", kind, source, shownTag, "bob's "+kind+" tag once he may see the spec again")
			if res, _ := srv.poll(t, "bob", kind, source, visibleTag); res.Code != http.StatusOK || res.Header().Get("ETag") == "" {
				t.Errorf("bob's %s tag from before the spec was hidden: status=%d ETag=%q, want 200 with a fresh ETag", kind, res.Code, res.Header().Get("ETag"))
			}
		})
	}
}

// open opens a quoted question-map ETag under aad, as checkQuestionMapNotModified opens each
// element of If-None-Match, so a test can read the revisions a tag holds.
func (s questionMapETagSeal) open(aad []byte, quoted string) (questionMapTagState, error) {
	if len(quoted) < 2 || quoted[0] != '"' || quoted[len(quoted)-1] != '"' {
		return questionMapTagState{}, errors.New("question-map ETag is not quoted")
	}
	return s.openOpaque(aad, quoted[1:len(quoted)-1])
}
