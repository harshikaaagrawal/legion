package api

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/graphstore"
	"github.com/sjawhar/envoy/internal/dispatch/graphstore/graphseedtest"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/testwait"
)

type questionMapAnswer struct {
	Document  string             `json:"document"`
	Questions []questionMapEntry `json:"questions"`
}

type questionMapEntry struct {
	BlockID   string `json:"block_id"`
	Ask       string `json:"ask"`
	Reference string `json:"reference"`
}

// threeQuestionBlocks are the three question blocks the cost test's spec declares, by block id,
// each as a person writes it: a copy of one of them, uploaded as another document of the same
// issue, asks exactly what its source asks, so settlement makes it a copy of that source's ask
// (copied_from) rather than an ask of its own.
var threeQuestionBlocks = []struct{ id, question string }{
	{"q1", "Which region goes first?"},
	{"q2", "Which owner holds the rollout?"},
	{"q3", "Ship on Monday?"},
}

func questionBlockText(id, question string) string {
	return ":::ask{#" + id + " urgency=\"med\" multiple=\"false\"}\n" + question + "\n:::\n"
}

// GET /api/v1/references/questions reads the question map of a document with one statement to
// Postgres: whether the reader may see the document, its latest version and the asks of its
// blocks the reader may see. It sends a second statement only for a block copied from another
// document, whose ask it reads there, and the read of a comment's map adds the one statement that
// finds the comment's document. Each read answers the questions of its document the reader may
// see: alice may see every ask, and q2's ask is reserved for its author, so bob's map holds no q2,
// nor the copy of it.
func TestAQuestionMapOfADocumentCostsOneStatement(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	counter := &roundTrips{}
	traced := &store.Store{Pool: storetest.Traced(t, database.Pool, counter, nil)}
	handler, _, _ := newTestServer(t, testServerOptions{
		store: traced,
		// The caller's identity is resolved on the untraced pool, so the count is the read's own
		// statements and not the sign-in lookup every request makes on the request's context.
		identity: headerIdentity(database),
	})

	spec := "# Spec\n\nThe rollout plan.\n\n"
	for _, block := range threeQuestionBlocks {
		spec += "\n" + questionBlockText(block.id, block.question)
	}
	issue := createInteractionIssue(t, handler, "QMAP", "Three questions", spec)
	asks := map[string]string{}
	for _, block := range threeQuestionBlocks {
		awaitIndexedAskBlock(t, handler, issue.PrimaryArtifactID, block.id, block.question)
		asks[block.id] = blockAskID(t, handler, issue.Key, block.id)
	}

	created := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]string{
		"project": "QMAP", "title": "No question", "spec": "# Spec\n\nNo question block here, though it names #q1.\n",
	}, "alice")
	if created.Code != http.StatusCreated {
		t.Fatalf("create the issue with no question block: status=%d body=%s", created.Code, created.Body.String())
	}
	plain := decodeBody[struct {
		PrimaryArtifactID string `json:"primary_artifact_id"`
	}](t, created).PrimaryArtifactID

	uploaded := sessionRequest(t, handler, http.MethodPost, "/api/v1/issues/"+issue.Key+"/artifacts", map[string]any{
		"actor": sessionActor(), "name": "rollout-record.md", "content": questionBlockText("q2", threeQuestionBlocks[1].question),
	})
	if uploaded.Code != http.StatusCreated {
		t.Fatalf("upload the copy of q2: status=%d body=%s", uploaded.Code, uploaded.Body.String())
	}
	copied := decodeBody[struct {
		Artifact model.Artifact `json:"artifact"`
	}](t, uploaded).Artifact.ID
	awaitDocumentText(t, handler, copied, "the copy of q2", contains(`copied_from="`+asks["q2"]+`"`), nil)

	commented := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues/"+issue.Key+"/comments", map[string]any{
		"body": "Settle #q2 before #6224 lands.",
	}, "alice")
	if commented.Code != http.StatusCreated {
		t.Fatalf("comment on the issue: status=%d body=%s", commented.Code, commented.Body.String())
	}
	comment := decodeBody[struct {
		ID string `json:"id"`
	}](t, commented).ID

	reserveAskForItsAuthor(t, database, asks["q2"], privateNodeAuthor())
	awaitSettled(t, database, issue.PrimaryArtifactID, plain, copied)

	ask := func(block string) questionMapEntry {
		return questionMapEntry{BlockID: block, Ask: asks[block], Reference: "dispatch://" + issue.Key + "/ask/" + asks[block]}
	}
	everyAsk := []questionMapEntry{ask("q1"), ask("q2"), ask("q3")}
	withoutQ2 := []questionMapEntry{ask("q1"), ask("q3")}
	counter.take()
	for _, read := range []struct {
		name, kind, id string
		statements     int
		document       string
		alice, bob     []questionMapEntry
	}{
		{"a document with no question block", "artifact", plain, 1, plain, nil, nil},
		{"a document with three settled question blocks", "artifact", issue.PrimaryArtifactID, 1, issue.PrimaryArtifactID, everyAsk, withoutQ2},
		// A document source sends its map statement alone first; only when it sees a copy does it
		// open a RepeatableRead transaction and re-read map + copy in one snapshot.
		{"a document with a copied block", "artifact", copied, 3, copied, []questionMapEntry{ask("q2")}, nil},
		// Non-artifact sources run scope + map inside a RepeatableRead read-only transaction.
		{"a comment that names its document", "comment", comment, 2, issue.PrimaryArtifactID, everyAsk, withoutQ2},
	} {
		t.Run(read.name, func(t *testing.T) {
			for _, reader := range []struct {
				login string
				want  []questionMapEntry
			}{{"alice", read.alice}, {"bob", read.bob}} {
				response := countedQuestionMapRead(handler, reader.login, read.kind, read.id)
				rawStatements := counter.take()
				if response.Code != http.StatusOK {
					t.Fatalf("%s reads the question map of %s %s: status=%d body=%s", reader.login, read.kind, read.id, response.Code, response.Body.String())
				}
				var statements []string
				for _, sql := range rawStatements {
					if read.statements > 1 && transactionControl(sql) {
						continue
					}
					statements = append(statements, sql)
				}
				if len(statements) != read.statements {
					t.Errorf("%s's read of the question map of %s %s sent %d statements, want %d: %q",
						reader.login, read.kind, read.id, len(statements), read.statements, rawStatements)
				}
				answer := decodeBody[questionMapAnswer](t, response)
				want := reader.want
				if want == nil {
					want = []questionMapEntry{}
				}
				if answer.Document != read.document || !slices.Equal(answer.Questions, want) {
					t.Errorf("%s reads the question map of %s %s as %+v, want document %s with questions %+v",
						reader.login, read.kind, read.id, answer, read.document, want)
				}
			}
		})
	}
}

func countedQuestionMapRead(handler http.Handler, login, kind, id string) *httptest.ResponseRecorder {
	ctx := context.WithValue(context.Background(), countedRead{}, true)
	request := httptest.NewRequestWithContext(ctx, http.MethodGet,
		"/api/v1/references/questions?kind="+url.QueryEscape(kind)+"&id="+url.QueryEscape(id), nil)
	request.Header.Set("X-Dispatch-User", login)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	return response
}

// reserveAskForItsAuthor moves the store's node of ask to visibility author, as
// TestAPersonPageDecidesAndListsInOneSnapshot reserves a comment. The store's writers take no ask
// reserved for its author (graphstore.ErrVisibilityNotAdmitted), so the move is seeded straight
// into the store as such a write would store it (graphseedtest.SeedAuthorOnly). The node must be
// author's own, or no reader would see the ask and the read of the reader who may see it would
// prove nothing.
func reserveAskForItsAuthor(t *testing.T, database *store.Store, ask string, author model.Actor) {
	t.Helper()
	ctx := context.Background()
	if err := pgx.BeginFunc(ctx, database.Pool, func(tx pgx.Tx) error {
		node, found, err := graphstore.ReadNode(ctx, tx, graphstore.KindAsk, ask)
		if err != nil {
			return err
		}
		if !found {
			return fmt.Errorf("the store holds no node of ask %s", ask)
		}
		if node.MadeBy.Kind != author.Kind || node.MadeBy.ID != author.ID {
			return fmt.Errorf("the node of ask %s was made by %+v, not by %+v", ask, node.MadeBy, author)
		}
		return graphseedtest.SeedAuthorOnly(ctx, tx, node)
	}); err != nil {
		t.Fatalf("reserve ask %s for its author: %v", ask, err)
	}
}

// sentQuestionMapServer is a test server whose store records every statement on the wire
// (storetest.SentStatements, with the bytes of the rows each answered) and traces the statements
// of a counted read on the request's own context (roundTrips), with the caller's identity read on
// an untraced pool, so the statements of a read are its own and not the sign-in lookup.
type sentQuestionMapServer struct {
	handler  http.Handler
	database *store.Store
	sent     *storetest.SentStatements
	counter  *roundTrips
}

func newSentQuestionMapServer(t *testing.T) sentQuestionMapServer {
	t.Helper()
	database := storetest.Open(t)
	sent := &storetest.SentStatements{}
	counter := &roundTrips{}
	recorded := storetest.SentStore(t, database, sent)
	traced := &store.Store{Pool: storetest.Traced(t, recorded.Pool, counter, nil)}
	handler, _, _ := newTestServer(t, testServerOptions{store: traced, identity: headerIdentity(database)})
	return sentQuestionMapServer{handler: handler, database: database, sent: sent, counter: counter}
}

// read is one counted read of the question map of the source kind and id by login, and the
// statements it sent as the server ran them (SentStatements), each with the bytes of the rows it
// answered. The server's own workers send statements on the same store while the read runs, so
// the read's are the ones the trace of its request names, each matched by its SQL to one statement
// the recorder saw meanwhile. A transaction's begin and its commit read no row of the map and are
// left out, so a read inside a transaction counts the statements a read outside one counts.
func (s sentQuestionMapServer) read(t *testing.T, login, kind, id string) (*httptest.ResponseRecorder, []storetest.SentStatement) {
	t.Helper()
	before := len(s.sent.Statements())
	s.counter.take()
	response := countedQuestionMapRead(s.handler, login, kind, id)
	traced := s.counter.take()
	if blind := s.sent.Blind(); len(blind) != 0 {
		t.Fatalf("the recorder could not read %q, so a statement of the read may be missing", blind)
	}
	recorded := s.sent.Statements()[before:]
	matched := make([]bool, len(recorded))
	var statements []storetest.SentStatement
	for _, sql := range traced {
		if transactionControl(sql) {
			continue
		}
		found := false
		for index, statement := range recorded {
			if matched[index] || statement.SQL != sql {
				continue
			}
			if statement.Failed {
				t.Fatalf("the server refused the read's statement with %s: %s", statement.Code, sql)
			}
			matched[index], found = true, true
			statements = append(statements, statement)
			break
		}
		if !found {
			t.Fatalf("the read sent a statement the recorder did not see run: %s", sql)
		}
	}
	return response, statements
}

// transactionControl is whether sql opens or ends a transaction.
func transactionControl(sql string) bool {
	sql = strings.ToLower(strings.TrimSpace(sql))
	return strings.HasPrefix(sql, "begin") || sql == "commit" || sql == "rollback"
}

// resultBytes is the bytes of the rows statements answered, in all.
func resultBytes(statements []storetest.SentStatement) int {
	total := 0
	for _, statement := range statements {
		total += statement.ResultBytes
	}
	return total
}

// replyChain writes, by raw SQL, a thread of issueKey's comments depth replies deep: its root,
// anchored to anchor where anchor is not empty and else naming no document, then each reply to the
// one before, none naming a document. The comment route stores every reply under its thread's
// head, so no route writes such a chain; a reply's scope is its parent's all the same, up to the
// root. It answers the comments by their depth, the root at 0.
func replyChain(t *testing.T, database *store.Store, issueKey, anchor string, depth int) []string {
	t.Helper()
	ctx := context.Background()
	chain := make([]string, depth+1)
	var anchorDocument any
	if anchor != "" {
		anchorDocument = anchor
	}
	if err := database.Pool.QueryRow(ctx, `
		insert into comments (issue_key, author, body, anchor)
		values ($1, '{"kind":"user","id":"alice"}', 'The root of a deep thread.',
		        case when $2::text is not null then jsonb_build_object('artifact_id', $2::text, 'mark_id', 'deep') end)
		returning id::text
	`, issueKey, anchorDocument).Scan(&chain[0]); err != nil {
		t.Fatalf("write the root of the thread: %v", err)
	}
	for index := 1; index <= depth; index++ {
		if err := database.Pool.QueryRow(ctx, `
			insert into comments (issue_key, author, body, reply_to)
			values ($1, '{"kind":"user","id":"alice"}', $2, $3::uuid)
			returning id::text
		`, issueKey, fmt.Sprintf("Reply %d of a deep thread.", index), chain[index-1]).Scan(&chain[index]); err != nil {
			t.Fatalf("write reply %d of the thread: %v", index, err)
		}
	}
	return chain
}

// The question map of a comment costs the same statements at every reply depth: one that finds
// the document the comment's text belongs to, however far up its thread that is, and one that reads
// that document's map, plus the one that reads the asks of copied blocks where the map holds a copy.
// Here two threads 50 replies deep, one whose root names no document, so its replies belong to the
// issue's spec, and one whose root is anchored to a document copying q2; the map of the reply at
// depth 1, 5 and 50 of each answers the root's document and its questions, from the same number of
// statements. The test reads only the statements the server ran and the route's answers, so a copy
// of it runs at an earlier commit, where each reply hop costs one more statement (c-map-cost's
// negative control).
func TestAQuestionMapReadForACommentSendsTheSameStatementsAtEveryDepth(t *testing.T) {
	t.Parallel()
	server := newSentQuestionMapServer(t)
	spec := "# Spec\n\nThe rollout plan.\n\n"
	for _, block := range threeQuestionBlocks {
		spec += "\n" + questionBlockText(block.id, block.question)
	}
	issue := createInteractionIssue(t, server.handler, "QDEEP", "Three questions", spec)
	asks := map[string]string{}
	for _, block := range threeQuestionBlocks {
		awaitIndexedAskBlock(t, server.handler, issue.PrimaryArtifactID, block.id, block.question)
		asks[block.id] = blockAskID(t, server.handler, issue.Key, block.id)
	}
	uploaded := sessionRequest(t, server.handler, http.MethodPost, "/api/v1/issues/"+issue.Key+"/artifacts", map[string]any{
		"actor": sessionActor(), "name": "rollout-record.md", "content": questionBlockText("q2", threeQuestionBlocks[1].question),
	})
	if uploaded.Code != http.StatusCreated {
		t.Fatalf("upload the copy of q2: status=%d body=%s", uploaded.Code, uploaded.Body.String())
	}
	copied := decodeBody[struct {
		Artifact model.Artifact `json:"artifact"`
	}](t, uploaded).Artifact.ID
	awaitDocumentText(t, server.handler, copied, "the copy of q2", contains(`copied_from="`+asks["q2"]+`"`), nil)
	awaitSettled(t, server.database, issue.PrimaryArtifactID, copied)

	ask := func(block string) questionMapEntry {
		return questionMapEntry{BlockID: block, Ask: asks[block], Reference: "dispatch://" + issue.Key + "/ask/" + asks[block]}
	}
	depths := []int{1, 5, 50}
	for _, thread := range []struct {
		name       string
		anchor     string
		document   string
		questions  []questionMapEntry
		statements int
	}{
		{"a thread whose root names no document", "", issue.PrimaryArtifactID, []questionMapEntry{ask("q1"), ask("q2"), ask("q3")}, 2},
		{"a thread whose root is anchored to a document holding a copy", copied, copied, []questionMapEntry{ask("q2")}, 3},
	} {
		t.Run(thread.name, func(t *testing.T) {
			chain := replyChain(t, server.database, issue.Key, thread.anchor, depths[len(depths)-1])
			counts := make([]int, len(depths))
			for index, depth := range depths {
				response, statements := server.read(t, "alice", "comment", chain[depth])
				if response.Code != http.StatusOK {
					t.Fatalf("read the question map of the reply at depth %d: status=%d body=%s", depth, response.Code, response.Body.String())
				}
				answer := decodeBody[questionMapAnswer](t, response)
				if answer.Document != thread.document || !slices.Equal(answer.Questions, thread.questions) {
					t.Errorf("the question map of the reply at depth %d is %+v, want document %s with questions %+v",
						depth, answer, thread.document, thread.questions)
				}
				counts[index] = len(statements)
			}
			for _, count := range counts {
				if count != thread.statements {
					t.Fatalf("the question maps of the replies at depths %v sent %v statements, want %d at every depth",
						depths, counts, thread.statements)
				}
			}
		})
	}
}

// A second read of a document's question map at one version reads none of the version's markdown:
// here the production shape's spec of 45,793 bytes with three settled question blocks
// (productionSpec), read twice through the route. Both reads answer the same three questions, and
// the rows the second read's statements answer are under 1 KiB in all, where the markdown alone is
// 45,793 bytes. The test reads only the statements the server ran, with the bytes of their rows,
// and the route's answers.
func TestASecondReadOfAMapAtOneVersionReadsNoMarkdown(t *testing.T) {
	t.Parallel()
	server := newSentQuestionMapServer(t)
	issue := createInteractionIssue(t, server.handler, "QBYTES", "A spec of the production shape", productionSpec(len(productionQuestionBlocks)))
	ctx := context.Background()
	testwait.Until(t, "the spec to owe no settlement, hold its three asks and stand at the production shape's size", func() (string, bool) {
		var pending, asks, stored int
		if err := server.database.Pool.QueryRow(ctx, `
			select (select count(*) from doc_settlements_pending where artifact_id = $1::uuid),
			       (select count(*) from asks where block_artifact_id = $1::uuid),
			       coalesce((select octet_length(markdown) from artifact_versions
			                 where artifact_id = $1::uuid and markdown is not null order by number desc limit 1), 0)
		`, issue.PrimaryArtifactID).Scan(&pending, &asks, &stored); err != nil {
			t.Fatalf("read the settlement of the spec: %v", err)
		}
		return fmt.Sprintf("%d settlements pending, %d asks, latest version %d bytes", pending, asks, stored),
			pending == 0 && asks == len(productionQuestionBlocks) && stored == productionSpecBytes
	})

	var answers [2]questionMapAnswer
	var statements [2][]storetest.SentStatement
	for index := range answers {
		var response *httptest.ResponseRecorder
		response, statements[index] = server.read(t, "alice", "artifact", issue.PrimaryArtifactID)
		if response.Code != http.StatusOK {
			t.Fatalf("read %d of the spec's question map: status=%d body=%s", index+1, response.Code, response.Body.String())
		}
		answers[index] = decodeBody[questionMapAnswer](t, response)
	}
	if len(answers[0].Questions) != len(productionQuestionBlocks) || !slices.Equal(answers[0].Questions, answers[1].Questions) {
		t.Fatalf("the two reads answered the questions %+v and %+v, want the spec's three both times", answers[0].Questions, answers[1].Questions)
	}
	if second := resultBytes(statements[1]); len(statements[1]) == 0 || second >= 1024 {
		t.Fatalf("the second read's %d statements answered %d bytes of rows (the first read's %d answered %d), want under 1 KiB with the spec's %d-byte markdown unread",
			len(statements[1]), second, len(statements[0]), resultBytes(statements[0]), productionSpecBytes)
	}
}
