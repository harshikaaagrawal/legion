package api

//ci:reads packages/contracts/src/dispatch-api*.ts declaredShapesUnchanged reads each version's module (contractsOf: dispatch-api.ts and dispatch-api-v2.ts), runtime-relative to the repository root (repositoryRoot)
//ci:reads packages/contracts/schemas/dispatch-openapi*.json committedDocument reads each version's committed OpenAPI document (openAPIDocumentPathOf: dispatch-openapi.json and dispatch-openapi-v2.json), runtime-relative to the repository root (repositoryRoot)

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/api/apicode"
	"github.com/sjawhar/envoy/internal/dispatch/graphcensus"
	"github.com/sjawhar/envoy/internal/dispatch/graphstore"
	"github.com/sjawhar/envoy/internal/dispatch/legion"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
)

// personNodesRoute is the one route the node and tuple store adds to the table: a person's own
// page. Everything else this child did is behind reads the table already held.
const personNodesRoute = "GET /api/v1/people/{login}/nodes"

// traversalWords are the words a caller would hand a route to walk the graph itself: a node
// kind, a filter, an edge, a direction, a depth. The person read takes none of them, and the
// three bad requests below send every one of them to every route to prove no route takes them
// from a caller either.
var traversalWords = []string{
	"depth", "direction", "edge", "edges", "filter", "kind", "kinds",
	"node", "nodes", "relation", "relations", "traverse", "via",
}

// contractsModule and contractsModuleV2 are the modules the dashboard's wire shapes are declared
// in, relative to the repository root, one per version: the module every consumer of /api/v1
// imports, and the one a client of /api/v2 imports. Each re-exports the module generated from its
// version's document, which every `bun install` renders and git does not hold
// (packages/contracts/scripts/gen-api.ts), so this package reads the document instead.
const (
	contractsModule   = "packages/contracts/src/dispatch-api.ts"
	contractsModuleV2 = "packages/contracts/src/dispatch-api-v2.ts"
)

// versionContracts is the module of one version's wire shapes and the specifier of the generated
// module it re-exports whole.
type versionContracts struct{ module, generated string }

// contractsOf is each version's contracts module: a route is held to that of the version it is
// mounted under, as it is held to that version's document (openAPIDocumentPathOf).
var contractsOf = map[apiVersion]versionContracts{
	apiV1: {module: contractsModule, generated: "./dispatch-api.generated"},
	apiV2: {module: contractsModuleV2, generated: "./dispatch-api-v2.generated"},
}

// TestTheStoreAddsNoReachAndNoReadChangesShape is this child's negative control. The node and
// tuple store is a second way to hold what Dispatch already held, so the risk it carries is
// reach: a new read that answers more than the read it stands beside, or an old read that
// quietly answers something else. Each sub-test holds one half of that.
func TestTheStoreAddsNoReachAndNoReadChangesShape(t *testing.T) {
	t.Parallel()
	t.Run("the person read is one route and takes no kind, filter or traversal", onePersonRead)
	t.Run("the person read admits a person and nobody else", personReadReach)
	t.Run("every route the table held before this child keeps the shape the contracts declare", declaredShapesUnchanged)
	t.Run("a declared shape is not an authorization", threeBadRequests)
	t.Run("a build that cannot address the new kinds reads what it read before", olderBuildReadsTheGraph)
	t.Run("the comment read and the block read are unchanged, in answer and in plan", readsUnchanged)
	t.Run("an ask's followers who never commented read the same before and after the backfill", followersAcrossTheBackfill)
}

// onePersonRead: the store's one new read is one row of the table, with its own description and
// its own auth mode, and nothing in it lets a caller choose what the store is asked.
func onePersonRead(t *testing.T) {
	rows := (&server{deps: Deps{TestHooksEnabled: true}}).routes()
	var found []apiRoute
	for _, route := range rows {
		if strings.HasPrefix(route.Pattern, "/api/v1/people/") {
			found = append(found, route)
		}
	}
	if len(found) != 1 {
		t.Fatalf("the table holds %d person route(s), want exactly one: %v", len(found), routeNames(found))
	}
	read := found[0]
	if name := read.Method + " " + read.Pattern; name != personNodesRoute {
		t.Fatalf("the person read is %q, want %q", name, personNodesRoute)
	}
	if strings.TrimSpace(read.Description) == "" {
		t.Fatal("the person read carries no description")
	}
	for _, other := range rows {
		if other.Pattern != read.Pattern && other.Description == read.Description {
			t.Fatalf("%s %s shares its description with the person read", other.Method, other.Pattern)
		}
	}
	if read.Auth != authAny {
		t.Fatalf("the person read is %q, want %q: a person reaches it and nobody else", read.Auth, authAny)
	}
	if want := []string{model.ScopePerson}; !slices.Equal([]string(read.OAuthScopes), want) {
		t.Fatalf("the person read needs %v, want %v, which is how gateRouteScopes refuses the shared token",
			read.OAuthScopes, want)
	}
	// What a caller may hand it: the login the path names, and the page. A node kind, a filter
	// or an edge to walk is what this route exists not to take.
	if !read.Shape.stated() {
		t.Fatalf("%s declares no shape", personNodesRoute)
	}
	shape := read.Shape
	keys := queryTagsOf(shape.Params)
	sort.Strings(keys)
	if want := []string{"limit", "offset"}; !slices.Equal(keys, want) {
		t.Fatalf("the person read takes the query %v, want %v", keys, want)
	}
}

// personReadReach: who the person read answers. The deployment's shared agent bearer holds no
// scope and is refused before the handler runs; an anonymous caller is refused earlier still;
// a person's own credential reads their page; and a login the store holds no person for is a
// 404 that says nothing about whether that person exists.
func personReadReach(t *testing.T) {
	handler, database := newTestHandlerWithStore(t)
	issue := createInteractionIssue(t, handler, "TEST", "A person's page", "Spec.\n")
	created := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues/"+issue.Key+"/comments",
		map[string]any{"body": "Alice wrote this."}, "alice")
	if created.Code != http.StatusCreated {
		t.Fatalf("seed a comment: status=%d body=%s", created.Code, created.Body.String())
	}
	comment := decodeBody[struct {
		ID string `json:"id"`
	}](t, created)
	personal := personalTokenHolding(t, database, model.ScopePerson)
	const page = "/api/v1/people/alice/nodes"

	anonymous := personPageRequest(t, handler, page, "")
	if anonymous.Code != http.StatusUnauthorized {
		t.Fatalf("an anonymous caller: status=%d body=%s, want 401", anonymous.Code, anonymous.Body.String())
	}
	shared := personPageRequest(t, handler, page, "agent-token")
	if shared.Code != http.StatusForbidden {
		t.Fatalf("the shared agent bearer: status=%d body=%s, want 403", shared.Code, shared.Body.String())
	}
	if refusal := decodeBody[refusalAnswer](t, shared); refusal.Code != apicode.OAuthScopeRequired.V1Name() {
		t.Fatalf("the shared agent bearer is refused %+v, want %s", refusal, apicode.OAuthScopeRequired.V1Name())
	}

	answered := personPageRequest(t, handler, page, personal)
	if answered.Code != http.StatusOK {
		t.Fatalf("a person-scoped credential: status=%d body=%s, want 200", answered.Code, answered.Body.String())
	}
	read := decodeBody[personNodes](t, answered)
	if read.Person != "alice" || read.Total != 1 || len(read.Rows) != 1 {
		t.Fatalf("the page = %+v, want alice's one authored comment", read)
	}
	row := read.Rows[0]
	if row.Kind != "comment" || row.ID != comment.ID {
		t.Fatalf("the row = %+v, want the comment %s", row, comment.ID)
	}
	if !slices.Equal(row.Relations, []string{"authored_by"}) {
		t.Fatalf("the row's relations = %v, want authored_by alone", row.Relations)
	}
	if want := "/issues/" + issue.Key + "/comments/" + comment.ID; row.Href != want {
		t.Fatalf("the row opens at %q, want %q", row.Href, want)
	}
	// The same page through the dashboard's own credential, which is the way a person reaches it.
	if cookie := dispatchRequest(t, handler, http.MethodGet, page, nil, "alice"); cookie.Code != http.StatusOK {
		t.Fatalf("alice reading her own page: status=%d body=%s, want 200", cookie.Code, cookie.Body.String())
	}

	// An unknown login, and a login that has signed in but whose person the store does not
	// hold, answer the same 404: the read says nothing about which of the two it met.
	unknown := personPageRequest(t, handler, "/api/v1/people/nobody-at-all/nodes", personal)
	signedIn := personPageRequest(t, handler, "/api/v1/people/bob/nodes", personal)
	for _, answer := range []*httptest.ResponseRecorder{unknown, signedIn} {
		if answer.Code != http.StatusNotFound {
			t.Fatalf("an unknown login: status=%d body=%s, want 404", answer.Code, answer.Body.String())
		}
	}
	if unknown.Body.String() != signedIn.Body.String() {
		t.Fatalf("the two 404s differ:\n %s\n %s", unknown.Body.String(), signedIn.Body.String())
	}
	if body := unknown.Body.String(); strings.Contains(body, "nobody-at-all") || strings.Contains(body, "person") {
		t.Fatalf("the 404 tells the caller something: %s", body)
	}

	// The caller's own login is the one login with no node that is no 404: a person who has
	// written nothing and been reached by nothing opens their own page from the signed-in login
	// and reads it empty, which tells them nothing they did not know. Another person's credential
	// still reads that same login as the 404 above.
	carol := personalTokenOwnedBy(t, database, "carol", model.ScopePerson)
	for _, own := range []*httptest.ResponseRecorder{
		personPageRequest(t, handler, "/api/v1/people/carol/nodes", carol),
		dispatchRequest(t, handler, http.MethodGet, "/api/v1/people/Carol/nodes", nil, "carol"),
	} {
		if own.Code != http.StatusOK {
			t.Fatalf("carol reading her own page with no node: status=%d body=%s, want 200", own.Code, own.Body.String())
		}
		if read := decodeBody[personNodes](t, own); read.Person != "carol" || read.Total != 0 || len(read.Rows) != 0 {
			t.Fatalf("carol's own page with no node = %+v, want carol's page with no rows", read)
		}
	}
	if other := personPageRequest(t, handler, "/api/v1/people/carol/nodes", personal); other.Code != http.StatusNotFound ||
		other.Body.String() != unknown.Body.String() {
		t.Fatalf("alice reading carol's page with no node: status=%d body=%s, want the same 404 an unknown login reads",
			other.Code, other.Body.String())
	}
}

// followersAcrossTheBackfill: an ask opened by a session that never commented, and followed by a
// second such session, answers the same followed_by edges from GET /api/v1/references and the
// same Follower rows (GET /api/v1/asks/{id}/followers) before and after the backfill. A session
// is a node of the store from the first write that records it, and an ask it opened or follows is
// such a write, so neither follower edge needs a comment to answer a node. The case is seeded
// twice, so each path is proved on its own: one ask opened and followed through this release's
// API, which proves the node the follow writes (asks.Follow), and one written as the previous
// release writes it, rows alone, which proves the backfill. The previous release built each
// follower's node out of its row's session id, so what it answered for the second ask is one
// followed_by edge per follower row, and that is what this release answers once the backfill has
// given those sessions their nodes.
func followersAcrossTheBackfill(t *testing.T) {
	ctx := context.Background()
	handler, database := newTestHandlerWithStore(t)
	issue := createInteractionIssue(t, handler, "TEST", "Followers", "Spec.\n")
	asker := map[string]any{"kind": "session", "id": "019a1c0c-1111-7000-8000-000000000001"}
	follower := "019a1c0c-1111-7000-8000-000000000002"
	opened := decodeBody[model.Ask](t, created(t, "a session's ask", sessionRequest(t, handler, http.MethodPost,
		"/api/v1/issues/"+issue.Key+"/asks", map[string]any{"question": "Who follows?", "actor": asker})))
	if followed := sessionRequest(t, handler, http.MethodPut, "/api/v1/asks/"+opened.ID+"/followers/"+follower,
		map[string]any{"actor": map[string]any{"kind": "session", "id": follower}}); followed.Code != http.StatusNoContent {
		t.Fatalf("follow the ask as %s: status=%d body=%s", follower, followed.Code, followed.Body.String())
	}

	// The second ask as the previous release writes it: the ask row and its two follower rows,
	// and no node of either session.
	previousAsker, previousFollower := "019a1c0c-2222-7000-8000-000000000001", "019a1c0c-2222-7000-8000-000000000002"
	var previous string
	if err := database.Pool.QueryRow(ctx, `
		insert into asks (issue_key, author, question) values ($1, $2, 'Who followed before?') returning id::text
	`, issue.Key, `{"kind":"session","id":"`+previousAsker+`"}`).Scan(&previous); err != nil {
		t.Fatalf("write the previous release's ask: %v", err)
	}
	for _, session := range []string{previousAsker, previousFollower} {
		if _, err := database.Pool.Exec(ctx,
			`insert into ask_followers (ask_id, session_id) values ($1, $2)`, previous, session); err != nil {
			t.Fatalf("write the previous release's follower %s: %v", session, err)
		}
	}

	type answer struct{ edges, followers string }
	read := func(ask string) answer {
		t.Helper()
		edges := readGraph(t, handler, url.Values{"from": {"dispatch://" + issue.Key + "/ask/" + ask}, "kind": {"followed_by"}}).Edges
		encodedEdges, err := json.Marshal(edges)
		if err != nil {
			t.Fatalf("encode the followed_by edges of %s: %v", ask, err)
		}
		listed := dispatchRequest(t, handler, http.MethodGet, "/api/v1/asks/"+ask+"/followers", nil, "alice")
		if listed.Code != http.StatusOK {
			t.Fatalf("list the followers of %s: status=%d body=%s", ask, listed.Code, listed.Body.String())
		}
		return answer{edges: string(encodedEdges), followers: listed.Body.String()}
	}
	followedBy := func(ask string) []string {
		t.Helper()
		var sessions []string
		for _, edge := range readGraph(t, handler, url.Values{"from": {"dispatch://" + issue.Key + "/ask/" + ask}, "kind": {"followed_by"}}).Edges {
			sessions = append(sessions, edge.Node.Kind+":"+edge.Node.ID)
		}
		sort.Strings(sessions)
		return sessions
	}
	followerRows := func(ask string) []string {
		t.Helper()
		var sessions []string
		for _, row := range decodeBody[askFollowersRead](t, dispatchRequest(t, handler, http.MethodGet, "/api/v1/asks/"+ask+"/followers", nil, "alice")).Followers {
			sessions = append(sessions, "session:"+row.SessionID)
		}
		sort.Strings(sessions)
		return sessions
	}

	apiBefore, previousBefore := read(opened.ID), read(previous)
	if got, want := followedBy(opened.ID), []string{"session:" + asker["id"].(string), "session:" + follower}; !slices.Equal(got, want) {
		t.Fatalf("the ask opened and followed through the API answers followed_by %v before the backfill, want %v", got, want)
	}
	if _, err := graphcensus.Backfill(ctx, database, io.Discard); err != nil {
		t.Fatalf("backfill: %v", err)
	}
	apiAfter, previousAfter := read(opened.ID), read(previous)
	if apiAfter != apiBefore {
		t.Fatalf("the ask opened through the API reads differently after the backfill:\nbefore %+v\nafter  %+v", apiBefore, apiAfter)
	}
	if previousAfter.followers != previousBefore.followers {
		t.Fatalf("the previous release's ask lists other Follower rows after the backfill:\nbefore %s\nafter  %s",
			previousBefore.followers, previousAfter.followers)
	}
	if got, want := followedBy(previous), followerRows(previous); len(want) != 2 || !slices.Equal(got, want) {
		t.Fatalf("the previous release's ask answers followed_by %v after the backfill, want one edge per Follower row %v, as the previous release answered them",
			got, want)
	}
}

// personPageRequest reads one route with one credential: the empty one is an anonymous caller.
func personPageRequest(t *testing.T, handler http.Handler, target, credential string) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, target, nil)
	if credential != "" {
		request.Header.Set("Authorization", "Bearer "+credential)
	}
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	return response
}

func routeNames(routes []apiRoute) []string {
	names := make([]string, len(routes))
	for i, route := range routes {
		names[i] = route.Method + " " + route.Pattern
	}
	return names
}

// routesBeforeThisChild is every row of the table but the one this child added.
func routesBeforeThisChild(t *testing.T, testHooks bool) []apiRoute {
	t.Helper()
	var rows []apiRoute
	for _, route := range (&server{deps: Deps{TestHooksEnabled: testHooks}}).routes() {
		if route.Method+" "+route.Pattern == personNodesRoute {
			continue
		}
		rows = append(rows, route)
	}
	if len(rows) < 100 {
		t.Fatalf("the table holds %d rows before this child, which is too few to be the table", len(rows))
	}
	return rows
}

// declaredShapesUnchanged walks every route the table held before this child and reads the shape
// it answers out of what the contracts package declares for the version it is mounted under: an
// /api/v1 route out of `schemas/dispatch-openapi.json`, which `dispatch-api.ts` publishes, an
// /api/v2 route out of `schemas/dispatch-openapi-v2.json`, which `dispatch-api-v2.ts` publishes.
//
// The chain is three links for each version. The emitter renders the version's rows of the table
// into its document, so a committed document that differs from a fresh render is a table whose
// shapes nobody published; this test holds that link, and every route below to a path and a
// method of its version's document. The version's generated module (`dispatch-api.generated.ts`,
// `dispatch-api-v2.generated.ts`) is rendered from that document by every `bun install` and
// committed nowhere, so it cannot be left stale beside a table that moved, and
// packages/contracts/scripts/gen-api.test.ts holds the generator to declaring every path and
// every schema of each document, field for field. And the version's module re-exports its
// generated module whole, which this test holds, so what a consumer imports is what the table
// answers.
func declaredShapesUnchanged(t *testing.T) {
	root := repositoryRoot(t)
	routes := routesBeforeThisChild(t, true)
	eachOpenAPIVersion(t, func(t *testing.T, version apiVersion) {
		files := contractsOf[version]
		documentPath := openAPIDocumentPathOf(version)
		document := committedDocument(t, root, version)
		module := readRepositoryFile(t, root, files.module)
		if !strings.Contains(module, `export type * from "`+files.generated+`";`) {
			t.Fatalf("%s no longer re-exports the generated module, so what it declares is not what the table answers",
				files.module)
		}
		for _, route := range servedAt(version, routes) {
			operations, held := document.Paths[route.Pattern]
			if !held {
				t.Errorf("%s %s is in the table and in no path of %s", route.Method, route.Pattern, documentPath)
				continue
			}
			if _, served := operations[strings.ToLower(route.Method)]; !served {
				t.Errorf("%s %s is in the table and %s declares no %s for it",
					route.Method, route.Pattern, documentPath, strings.ToLower(route.Method))
			}
		}
	})
}

// committedOpenAPIShapes is the committed document as this test reads it: what each path serves,
// and each schema as far as an answer is held to it. The name is the shapes and not the document
// because committedOpenAPI is already this package's reader of the document's own bytes
// (openapi_test.go).
type committedOpenAPIShapes struct {
	Paths      map[string]map[string]json.RawMessage `json:"paths"`
	Components struct {
		Schemas map[string]openAPISchema `json:"schemas"`
	} `json:"components"`
}

// openAPISchema is one schema of the committed document, as far as an answer is held to it: the
// fields an object declares and the ones it always carries, the schema of an array's rows, the
// branches of a union, and the component a reference names.
type openAPISchema struct {
	Ref        string                   `json:"$ref"`
	Properties map[string]openAPISchema `json:"properties"`
	Required   []string                 `json:"required"`
	Items      *openAPISchema           `json:"items"`
	AnyOf      []openAPISchema          `json:"anyOf"`
	OneOf      []openAPISchema          `json:"oneOf"`
}

// committedDocument is the committed OpenAPI document of version, which that version's contracts
// module is generated from, held to a fresh render of the route table first: a committed document
// that differs from the render is a table whose shapes nobody published, and every comparison
// below would be against the wrong thing.
func committedDocument(t *testing.T, root string, version apiVersion) committedOpenAPIShapes {
	t.Helper()
	documentPath := openAPIDocumentPathOf(version)
	rendered := renderOpenAPI(t, version)
	committed, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(documentPath)))
	if err != nil {
		t.Fatalf("read the committed /api/v%d OpenAPI document: %v", version, err)
	}
	if !bytes.Equal(committed, rendered) {
		t.Fatalf("%s is not what the table renders: run `envoy-dispatch openapi --version %d`", documentPath, version)
	}
	var document committedOpenAPIShapes
	if err := json.Unmarshal(committed, &document); err != nil {
		t.Fatalf("decode the committed /api/v%d OpenAPI document: %v", version, err)
	}
	return document
}

// schemaFields is every schema of the document with the sorted names of its own fields: what the
// module rendered from the document declares for each (gen-api.test.ts holds the two equal).
func schemaFields(document committedOpenAPIShapes) map[string][]string {
	schemas := make(map[string][]string, len(document.Components.Schemas))
	for name, schema := range document.Components.Schemas {
		schemas[name] = slices.Sorted(maps.Keys(schema.Properties))
	}
	return schemas
}

func readRepositoryFile(t *testing.T, root, path string) string {
	t.Helper()
	source, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(path)))
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return string(source)
}

// threeBadRequests sends every route the table held before this child three requests a declared
// shape does not authorize.
//
//   - An unauthorized actor: an anonymous request, which every row but a public one refuses.
//   - An identifier of another project: a route addressing one project's object under another
//     project's key, which answers that object to nobody. Each route of cybermonklabs/legion#4193
//     under /issues/{key} is sent a request it would take whole under the object's own issue
//     (reasoningCrossProject), so its refusal is the issue comparison's 404; one that names no
//     object of any project answers under the other issue, naming nothing of this project.
//   - An undeclared traversal parameter: every word a caller would walk the graph with that the
//     route does not declare, handed to it at once, at objects the route has a row of. A route
//     that honoured one would answer something else, so the answer must be the answer it gives
//     without them, status and rows alike, as the base build answered it; and a route the /api/v2
//     decoder reads (decoded), which refuses every query key its row does not declare (R4),
//     must answer that refusal, 400 QUERY_KEY_UNKNOWN naming one of the words.
func threeBadRequests(t *testing.T) {
	// The store of the dashboard builds' files holds one source map, which the traversal probe's
	// read of GET /api/v2/source-maps/{file} answers (seededProbePath).
	handler, database, _, served := newRegisteredTestServer(t, testServerOptions{dashboardAssets: holdingSourceMap(storedSourceMapName)})
	// The production table: a test hook is mounted only where Deps.TestHooksEnabled is set, and
	// a route the server does not serve answers 404 to every caller rather than refusing one.
	rows := routesBeforeThisChild(t, false)

	for _, route := range rows {
		if route.Auth == authPublic {
			continue
		}
		response := personPageRequest(t, handler, routeProbePath(route.Pattern), "")
		if route.Method != http.MethodGet {
			response = probeWithoutCredential(t, handler, route)
		}
		if refused, _ := authRefusal(response); !refused {
			t.Errorf("%s %s answers an anonymous caller %d %s, want a refusal",
				route.Method, route.Pattern, response.Code, firstLine(response.Body.String()))
		}
	}

	owned := seedTwoProjects(t, handler, database)
	reasoning := reasoningCrossProject(owned)
	// The coverage route answers 503 SEARCH_COVERAGE_NOT_FILLED until a fill has ended, as a
	// server's counts loop fills it after it listens.
	fillCoverageCounts(t, database)
	var probed []string
	for _, route := range rows {
		name := route.Method + " " + route.Pattern
		if request, ours := reasoning[name]; ours {
			delete(reasoning, name)
			probed = append(probed, name)
			probeAcrossProjects(t, handler, name, request, owned)
			continue
		}
		target, addressable := crossProjectPath(t, route, owned)
		if !addressable {
			continue
		}
		probed = append(probed, route.Method+" "+target)
		response := crossProjectRequest(t, handler, route, target, owned)
		// The source's removal and its sync find a source by the key and the repository together
		// (deleteArchitectureSource, architecture.Importer.loadSourceByRepo), so under another
		// project's key each finds none and answers 404 SOURCE_NOT_FOUND, and nothing else. One
		// that matched the repository alone would act on this project's source: the removal
		// would delete it (204), and the sync would load it and, the test server holding no
		// GitHub App, answer 409 SOURCE_ACCESS (syncArchitectureSource), which the checks below
		// would pass as a refusal.
		if strings.Contains(route.Pattern, "/architecture-sources/{owner}/{repo}") {
			if code := responseCode(t, response); response.Code != http.StatusNotFound || code != "SOURCE_NOT_FOUND" {
				t.Errorf("%s answers %d %s for another project's architecture source, want 404 SOURCE_NOT_FOUND: %s",
					route.Method+" "+target, response.Code, code, firstLine(response.Body.String()))
			}
			continue
		}
		if response.Code < 400 {
			t.Errorf("%s answers %d for an identifier of another project: %s",
				route.Method+" "+target, response.Code, firstLine(response.Body.String()))
			continue
		}
		// A server error is no refusal: a route that let another project's object past its key
		// fails further in, where it reads that object as its key's - the step write's and the
		// rating write's read of the key's issue's runs, which does not list a run of another issue,
		// answers 500 - and a 5xx from a route that refused nothing would pass the check above as a
		// refusal.
		if response.Code >= 500 {
			t.Errorf("%s fails %d for an identifier of another project rather than refusing it: %s",
				route.Method+" "+target, response.Code, firstLine(response.Body.String()))
			continue
		}
		// A refusal of the caller comes before the identifier is read, so it says nothing about
		// whether the route would answer another project's object: each route is sent as a caller
		// its own checks admit (crossProjectRequest), and one that refuses that caller all the same
		// proves nothing about the identifier. Nor does a refusal of the body: the step routes
		// refuse 400 STEP_INPUT a value outside its form before they read the identifier, and a run
		// of a kind the route does not write (the rating write's ratingOfKind) only after the
		// identifier has passed the check of its issue, so a STEP_INPUT is never that check's
		// refusal.
		if code := responseCode(t, response); code == contracts.StepWriterCode {
			t.Errorf("%s refuses the probe's caller %d %s before it reads the identifier, so the probe proves nothing about it",
				route.Method+" "+target, response.Code, code)
		} else if code == contracts.StepInputCode {
			t.Errorf("%s refuses the probe's body %d %s rather than the identifier's project, so the probe proves nothing about it: %s",
				route.Method+" "+target, response.Code, code, firstLine(response.Body.String()))
		} else if refused, why := authRefusal(response); refused {
			t.Errorf("%s refuses the probe's caller %s before it reads the identifier, so the probe proves nothing about it",
				route.Method+" "+target, why)
		}
	}
	// A removal that answered 404 but deleted the source all the same would pass the check
	// above, so the source the probe sent under another project's key must still be listed.
	if sources := listSources(t, handler, "TEST"); !slices.ContainsFunc(sources, func(source architectureSourceResponse) bool {
		return source.Repo == owned.architectureSource
	}) {
		t.Errorf("GET /api/v1/projects/TEST/architecture-sources lists %q after the probe, without the source %s it sent under OTH",
			sourceStrings(sources), owned.architectureSource)
	}
	if len(reasoning) > 0 {
		t.Fatalf("the table holds no row of %v, so the request about another project each was written for went to no route",
			slices.Sorted(maps.Keys(reasoning)))
	}
	// The same for the spec source: its removal under another project's key must leave it listed.
	if sources := listSpecSources(t, handler, "TEST"); !slices.ContainsFunc(sources, func(source specSourceRead) bool {
		return source.Repo == owned.specSource
	}) {
		t.Errorf("GET /api/v1/projects/TEST/spec-sources lists %v after the probe, without the source %s it sent under OTH", specSourceStrings(sources), owned.specSource)
	}
	if len(probed) < 5 {
		t.Fatalf("only %d route(s) were probed with another project's identifier, which is too few to prove anything", len(probed))
	}
	t.Logf("%d routes were probed with another project's identifier: %s", len(probed), strings.Join(probed, ", "))

	// The traversal probe reads each route at the objects seedTwoProjects wrote, with the query
	// a route requires (routeProbeQueries), so a route with a row to answer answers it, and a
	// route that honoured a traversal word would answer different rows. A route that answers no
	// row at all - a 404 for a placeholder id - answers the same 404 whatever the query holds,
	// and proves nothing; so every route reads a row here, but the few listed in
	// routesNoSeedAnswers, each of which needs something no seed of this test holds.
	//
	// Each route is sent the traversal words it does not declare (declaredQueryOf). A route the
	// /api/v2 decoder reads refuses an undeclared query key before its handler runs (R4), so its
	// walked read must answer that refusal, naming one of the words it was sent and every key
	// the route declares, whatever its plain read answered. No other route
	// refuses an undeclared query parameter, and the base
	// build answered each of them as it answers the plain read, so the walked read must answer
	// exactly that: a refusal is an answer production never gave, and fails as any other. A word
	// a route does declare - `kind` on GET /api/v1/me/replies and GET /api/v2/me/threads - is
	// that route's own parameter, which it answers by its own rule, and is no traversal the
	// caller handed it. A read whose rows can grow between the two reads (growingReads) is
	// walked under a parameter it declares that holds it to the rows its plain read answered, so
	// the two answers differ only where the walk did.
	//
	// The event log answers only the events at or below the server's safe horizon, which an
	// event write of the server's database holds back while it is open (events.Horizon): under
	// load its first read can answer none of the seeded events and its next read every one of
	// them. Awaiting a horizon proven after the seed puts every seeded event at or below it
	// before the log is read, and the horizon never falls, so its plain read answers them all
	// and its bound holds its walked read to them.
	if _, err := served.horizon().Await(t.Context()); err != nil {
		t.Fatalf("await an event horizon above the seeded events: %v", err)
	}
	queries := routeProbeQueries(owned)
	answered := 0
	for _, route := range rows {
		if route.Method != http.MethodGet {
			continue
		}
		name := route.Method + " " + route.Pattern
		target := seededProbePath(route.Pattern, owned)
		if query, held := queries[name]; held {
			target += "?" + query
		}
		plain := dispatchRequest(t, handler, route.Method, target, nil, "alice")
		walk := undeclaredTraversal(route)
		if bound, grows := growingReads[name]; grows && plain.Code < 400 {
			held, readRows := bound(plain.Body.Bytes())
			if !readRows {
				t.Errorf("%s answers %s at %s on its own, so no bound holds its traversal probe to the rows it read",
					name, answerShape(plain.Body.Bytes()), target)
				continue
			}
			walk = held + "&" + walk
		}
		walkedTarget := target + "?" + walk
		if _, held := queries[name]; held {
			walkedTarget = target + "&" + walk
		}
		walked := dispatchRequest(t, handler, route.Method, walkedTarget, nil, "alice")
		if reason, exempt := routesNoSeedAnswers[name]; exempt {
			if plain.Code < 400 {
				t.Errorf("%s answers %d at %s, and routesNoSeedAnswers holds it as a route no seed answers (%s): take it off that list",
					name, plain.Code, target, reason)
			}
		} else if plain.Code >= 400 {
			t.Errorf("%s answers %d at %s on its own, so its traversal probe reads no row: %s",
				name, plain.Code, target, firstLine(plain.Body.String()))
		} else {
			answered++
		}
		if route.decoded() {
			code, _, _ := codePair(route.Version, apicode.QueryKeyUnknown)
			sent, _ := url.ParseQuery(walk)
			var refusal queryKeyUnknownBody
			_ = json.Unmarshal(walked.Body.Bytes(), &refusal)
			if declared := declaredQueryOf(route); walked.Code != http.StatusBadRequest || refusal.Code != code ||
				!sent.Has(refusal.Key) || !slices.Equal(refusal.Declared, declared) {
				t.Errorf("%s answers %d at %s with a traversal parameter, want 400 %s naming one of the words it was sent and %v: %s",
					name, walked.Code, target, code, declared, firstLine(walked.Body.String()))
			}
			continue
		}
		if plain.Code != walked.Code {
			t.Errorf("%s answers %d at %s on its own and %d with a traversal parameter: %s",
				name, plain.Code, target, walked.Code, firstLine(walked.Body.String()))
			continue
		}
		if before, after := answerShape(plain.Body.Bytes()), answerShape(walked.Body.Bytes()); before != after {
			t.Errorf("%s answers %s at %s on its own and %s with a traversal parameter",
				name, before, target, after)
		}
	}
	if answered < 60 {
		t.Fatalf("only %d read answered a row for the traversal probe, which is too few to prove anything", answered)
	}
	t.Logf("%d reads answered a row for the traversal probe", answered)
}

// routesNoSeedAnswers are the reads no object seedTwoProjects writes lets answer a row, each
// with what it would need, of each version. Their traversal probe still runs, and still has to
// answer as the plain read answers - or, on a route the /api/v2 decoder reads, the refusal of an
// undeclared key - but reads nothing.
var routesNoSeedAnswers = map[string]string{
	"GET /api/v1/github/app-installation/{owner}/{repo}":                 "a GitHub App private key",
	"GET /api/v1/delivery/timeline":                                      "delivery settings",
	"GET /api/v1/delivery/measures":                                      "delivery settings",
	"GET /api/v1/delivery/pipeline":                                      "delivery settings",
	"GET /api/v1/delivery/runs/{id}":                                     "a delivery run",
	"GET /api/v1/issues/{key}/subscribers":                               "an Envoy listener (ENVOY_URL)",
	"GET /api/v1/artifacts/{id}/subscribers":                             "an Envoy listener (ENVOY_URL)",
	"GET /api/v1/agents":                                                 "an Envoy listener (ENVOY_URL)",
	"GET /api/v1/issues/{key}/handoffs/{phase}/latest":                   "a handoff",
	"GET /api/v1/handoffs/{id}":                                          "a handoff",
	"GET /api/v1/going/requests/{id}/stream":                             "a going request's answer run",
	"GET /api/v1/agents/{session_id}/artifacts/{slug}":                   "a session's own document",
	"GET /api/v1/agents/{session_id}/artifacts/{slug}/versions/{number}": "a session's own document",
	"GET /api/v1/agents/{session_id}/stream/history":                     "a live session that answers its cursor through the agent stream relay (NATS)",
	"GET /api/v1/broadcasts/{id}":                                        "a broadcast",
	"GET /api/v1/credential-grants":                                      "the agent-secrets broker",
	"GET /api/v1/machine-logins":                                         "the agent-secrets broker",
	"GET /api/v1/signins":                                                "the agent-secrets broker",
	"GET /api/v1/projects/{key}/results":                                 "a stored result of a spec check, which a CI run's results token or Dispatch's read of a CI-results run writes, and the commit it is read by (?commit=)",
	"GET /api/v1/merge-window/repos/{owner}/{name}/tail":                 "a repository the merge window serves (DISPATCH_MERGE_WINDOW_REPOS)",

	"GET /api/v2/repositories/{owner}/{repo}/app-installation": "a GitHub App private key",
	"GET /api/v2/delivery/timeline":                            "delivery settings",
	"GET /api/v2/delivery/measures":                            "delivery settings",
	"GET /api/v2/delivery/pipeline":                            "delivery settings",
	"GET /api/v2/deploy-runs/{id}":                             "a run of the deploy repository",
	"GET /api/v2/issues/{key}/subscribers":                     "an Envoy listener (ENVOY_URL)",
	"GET /api/v2/artifacts/{id}/subscribers":                   "an Envoy listener (ENVOY_URL)",
	"GET /api/v2/agents":                                       "an Envoy listener (ENVOY_URL)",
	"GET /api/v2/agents/{session_id}/stream/history":           "a live session that answers its cursor through the agent stream relay (NATS)",
	"GET /api/v2/handoffs/{id}":                                "a handoff",
	"GET /api/v2/going-requests/{id}/stream":                   "a going request's answer run",
	"GET /api/v2/broadcasts/{id}":                              "a broadcast",
	"GET /api/v2/credential-grants":                            "the agent-secrets broker",
	"GET /api/v2/credential-requests":                          "the agent-secrets broker",
	"GET /api/v2/machine-logins":                               "the agent-secrets broker",
	"GET /api/v2/me/signins":                                   "the agent-secrets broker",
	"GET /api/v2/artifacts/{id}/changes":                       "two stored versions of one document",

	// Served at both versions by one row each.
	"GET /api/v1/definitions/{id}": "a definition of alice's, which only a Define on a model group writes",
	"GET /api/v2/definitions/{id}": "a definition of alice's, which only a Define on a model group writes",
}

// routeProbeQueries are the queries the reads of each version that require one are sent, each
// naming the objects seedTwoProjects wrote, so the read answers a row rather than refusing the
// request that names nothing.
func routeProbeQueries(owned crossProject) map[string]string {
	spec := "dispatch://" + owned.issue + "/spec"
	// The search records' window, which the read requires: the hour on each side of the probe,
	// so the records of the probe's own searches above are in it.
	now := time.Now().UTC()
	searchedWindow := url.Values{"from": {now.Add(-time.Hour).Format(time.RFC3339Nano)}, "to": {now.Add(time.Hour).Format(time.RFC3339Nano)}}.Encode()
	return map[string]string{
		"GET /api/v1/search-records":         searchedWindow,
		"GET /api/v1/search":                 url.Values{"q": {"project"}}.Encode(),
		"GET /api/v1/search/results":         url.Values{"q": {"project"}}.Encode(),
		"GET /api/v1/references":             url.Values{"to": {"dispatch://" + owned.issue}}.Encode(),
		"GET /api/v1/references/questions":   url.Values{"kind": {"comment"}, "id": {owned.comment}}.Encode(),
		"GET /api/v1/reference-targets":      url.Values{"ref": {"dispatch://" + owned.issue, spec}}.Encode(),
		"GET /api/v1/block-links":            url.Values{"from": {spec}, "to": {spec}}.Encode(),
		"GET /api/v1/lenses":                 url.Values{"on": {spec}}.Encode(),
		"GET /api/v1/issues/resolve":         url.Values{"ref": {owned.issue}}.Encode(),
		"GET /api/v1/asks/open":              url.Values{"project": {"TEST"}}.Encode(),
		"GET /api/v1/credential-requests":    url.Values{"approver": {"me"}}.Encode(),
		"GET /api/v1/near-copy-checks":       url.Values{"project": {"TEST"}}.Encode(),
		"GET /api/v1/deploys":                url.Values{"repo": {owned.deployRepo}}.Encode(),
		"GET /api/v1/artifacts/{id}/changes": url.Values{"from": {"1"}, "to": {"2"}}.Encode(),
		// The session that opened the seeded ask (createIssueAsk writes it as sessionActor): its
		// ask.opened event and its follow of the ask are records knownSessionsStatement counts.
		"GET /api/v1/agents/known": url.Values{"id": {sessionActor()["id"].(string)}}.Encode(),
		// A handoff id no seed writes: the read still reads the issue and its handoffs, and
		// answers the id null.
		"GET /api/v1/issues/{key}/handoffs/bodies": url.Values{"ids": {"00000000-0000-0000-0000-000000000001"}}.Encode(),

		"GET /api/v2/search-results":    url.Values{"q": {"project"}}.Encode(),
		"GET /api/v2/references":        url.Values{"to": {"dispatch://" + owned.issue}}.Encode(),
		"GET /api/v2/reference-targets": url.Values{"ref": {"dispatch://" + owned.issue}}.Encode(),
		"GET /api/v2/block-links":       url.Values{"from": {spec}, "to": {spec}}.Encode(),
		"GET /api/v2/nodes":             url.Values{"person": {"alice"}}.Encode(),
		"GET /api/v2/known-sessions":    url.Values{"id": {sessionActor()["id"].(string)}}.Encode(),
		"GET /api/v2/deploys":           url.Values{"repo": {owned.deployRepo}}.Encode(),
		"GET /api/v2/search-records":    searchedWindow,

		// The probe cursor, beside the session id seededProbePath gives, so each read reaches
		// the relay, which this server has none of (routesNoSeedAnswers).
		"GET /api/v1/agents/{session_id}/stream/history": url.Values{"before": {"probe"}}.Encode(),
		"GET /api/v2/agents/{session_id}/stream/history": url.Values{"before": {"probe"}}.Encode(),
		// The reader's words, of both versions: alice reads her own.
		"GET /api/v1/words": url.Values{"reader": {"alice"}}.Encode(),
		"GET /api/v2/words": url.Values{"reader": {"alice"}}.Encode(),
	}
}

// growingReads are the reads the traversal probe walks whose rows can grow between its plain
// read and its walked one, each with the query, of parameters the route declares, that holds the
// walked read to the rows the plain read answered, or false when that read answered no row to
// hold it to. All three read the event log. The server's own background work appends to it after
// the request that caused the work has been answered (a document's settlement, a keyed write
// whose client left), and the whole log is read only up to the safe horizon, which moves on
// whenever an event write of the server's database that held it ends. Every other read the probe
// walks either lists rows that only a write request adds - the inbox's open asks, an issue's
// comments, messages and asks, the broadcasts - and the probe sends only reads, or answers an
// object, whose shape is its keys (answerShape), which a row added beneath it leaves as they were:
// search, the replies, the answers, a person's nodes, the related checks. The /api/v2 reads of
// the event log need no bound: the decoder refuses their walked read before it reads a row.
var growingReads = map[string]func(answered []byte) (string, bool){
	"GET /api/v1/events/log":            eventLogBound,
	"GET /api/v1/issues/{key}/events":   eventFeedBound,
	"GET /api/v1/artifacts/{id}/events": eventFeedBound,
}

// eventFeedBound holds a read of one issue's or one project document's events to the events
// answered holds: before= one past the newest sequence among them. An issue and a project
// document number their events under their own row, which each append locks until it commits,
// so an event the plain read did not see has a later sequence than every event it did, and
// before= leaves it out. The page keeps the route's default limit, above the rows answered, so
// a walk that reached another owner's events would still answer more rows.
func eventFeedBound(answered []byte) (string, bool) {
	var events []struct {
		Seq int `json:"seq"`
	}
	if err := json.Unmarshal(answered, &events); err != nil || len(events) == 0 {
		return "", false
	}
	newest := 0
	for _, event := range events {
		newest = max(newest, event.Seq)
	}
	return url.Values{"before": {strconv.Itoa(newest + 1)}}.Encode(), true
}

// eventLogBound holds a read of the whole event log to the events answered holds: limit=, the
// one bound the log declares besides after=, set to how many there are. The log is read oldest
// first by id, every event at or below the horizon is final, and the horizon never falls, so the
// first that many events of a later read are the events the plain read answered. The log
// already answers every event, so a traversal word it honoured as a filter would answer fewer
// rows, and one it honoured by adding rows past its limit would answer more.
func eventLogBound(answered []byte) (string, bool) {
	var events []json.RawMessage
	if err := json.Unmarshal(answered, &events); err != nil || len(events) == 0 {
		return "", false
	}
	return url.Values{"limit": {strconv.Itoa(len(events))}}.Encode(), true
}

// seededProbePath is the route's path at the objects seedTwoProjects wrote under their own
// project, in either version: each wildcard takes the seeded object its place names, and a
// wildcard no seeded object fills takes routeProbePath's placeholder. A route under
// /artifacts/{id} reads the project's own document, which every such route answers for; one of an
// issue's documents is read through the issue's routes, which is where those send a reader. The
// /api/v2 read of one mark reads the caller's mark of the project's own issue, and the read of a
// source map the one map threeBadRequests' store of the dashboard builds' files holds.
func seededProbePath(pattern string, owned crossProject) string {
	path := pattern
	for _, replacement := range []struct{ from, to string }{
		{"/issues/{key}/artifacts/{slug}", "/issues/" + owned.issue + "/artifacts/" + owned.slug},
		{"/projects/{key}/artifacts/{slug}", "/projects/TEST/artifacts/" + owned.documentSlug},
		{"/projects/{key}", "/projects/TEST"},
		{"/issues/{key}", "/issues/" + owned.issue},
		{"/comments/{id}", "/comments/" + owned.comment},
		{"/asks/{id}", "/asks/" + owned.ask},
		{"/messages/{id}", "/messages/" + owned.message},
		{"/artifacts/{id}", "/artifacts/" + owned.document},
		{"/documents/{id}", "/documents/" + owned.document},
		{"/priorities/{id}", "/priorities/" + owned.priority},
		{"/near-copy-checks/{id}", "/near-copy-checks/" + owned.nearCopyCheck},
		{"{block_id}", owned.documentBlock},
		{"/me/marks/{kind}/{id}", "/me/marks/issue/" + owned.issue},
		{"/source-maps/{file}", "/source-maps/" + storedSourceMapName},
		{"/agents/{session_id}/stream/history", "/agents/" + plannerSessionID + "/stream/history"},
	} {
		path = strings.ReplaceAll(path, replacement.from, replacement.to)
	}
	return routeProbePath(path)
}

// undeclaredTraversal is the traversal one route is sent: every traversal word the route does
// not declare as a query parameter of its own (declaredQueryOf), each with a value a traversal
// would take.
func undeclaredTraversal(route apiRoute) string {
	declared := declaredQueryOf(route)
	query := url.Values{}
	for _, word := range traversalWords {
		if !slices.Contains(declared, word) {
			query.Set(word, "comment")
		}
	}
	return query.Encode()
}

// declaredQueryOf is every query key route declares: for a route the /api/v2 decoder reads
// (decoded), the keys its refusal of an undeclared one names, session among them
// (declaredQueryKeys); for every other,
// the query tags of its shape (its declaration's Shape for the /api/v1 table), as it reads
// them.
func declaredQueryOf(route apiRoute) []string {
	if route.decoded() {
		return declaredQueryKeys(route.Query)
	}
	return queryTagsOf(route.shape().Params)
}

// probeWithoutCredential sends a mutating route its probe body and no credential.
func probeWithoutCredential(t *testing.T, handler http.Handler, route apiRoute) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequestWithContext(t.Context(), route.Method,
		routeProbePath(route.Pattern), strings.NewReader(routeProbeBody(route)))
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	return response
}

// routeProbeBodyValue is routeProbeBody as dispatchRequest takes it: nil for a read, which
// sends no body at all.
func routeProbeBodyValue(route apiRoute) any {
	if route.Method == http.MethodGet {
		return nil
	}
	var body map[string]any
	if err := json.Unmarshal([]byte(routeProbeBody(route)), &body); err != nil {
		return nil
	}
	return body
}

// crossProject is one project's objects, for the probe that addresses them under another
// project's key and for the probe that reads each of them under its own.
type crossProject struct {
	otherKey, otherIssue  string
	issue, comment, ask   string
	artifact, slug, block string
	// message is an issue message, and document a project document, with its slug and one of
	// its blocks: the objects a route of the project's own documents and messages reads. The
	// message is also the id the cross-project probe sends a route that names a message, and the
	// document's slug the slug it sends a route of a project document (crossProjectPath), so each
	// route is sent another project's object of its own kind; slug, the issue's design.md, is
	// what it sends a route of an issue document.
	message, document, documentSlug, documentBlock string
	// step is the id of a run of a step of the issue, written as the project's Legion daemon
	// writes one: the id the cross-project probe sends the step write. retro is the id of the run
	// of the issue's retro, written the same way: the id it sends the rating write, which rates a
	// retro's run alone and refuses a run of any other kind 400 STEP_INPUT under every key alike
	// (ratingOfKind). plan is the id of the plan of a run of the issue, written the same way: the
	// id it sends the plan write.
	step, retro, plan string
	// priority is the id of a priority. A priority belongs to no project, so no project's key
	// addresses it, and only the probe that reads each object at its own address reads it.
	priority string
	// architectureSource is the repository, owner/repo, of the project's architecture source,
	// which a route of a source addresses by its project's key and that repository together: the
	// {owner}/{repo} the cross-project probe sends the source's removal and its sync
	// (crossProjectPath).
	architectureSource string
	// specSource is the repository, owner/repo, of the project's spec source: what the
	// cross-project probe sends the source's removal, which addresses it by the key and the
	// repository together (crossProjectPath).
	specSource string
	// nearCopyCheck is the id of the near-copy gate's record of one of the project's creates.
	nearCopyCheck string
	// deployRepo is the repository, owner/repo, of the one deploy seedTwoProjects records: the
	// repository the read of deploys is sent, so that read answers a row.
	deployRepo string
	// The nodes of the reasoning kinds under the project's issue, each by its
	// dispatch:// address and its store id: a trade-off analysis on the spec, at proposed; a
	// pre-mortem on the spec; and a constraint under the issue.
	tradeoff, premortem, constraint lensOrConstraint
}

// lensOrConstraint is one node a reasoning route wrote: its dispatch:// address and its id.
type lensOrConstraint struct{ address, id string }

// storeAddress is the node's store address, as a /nodes/{id} route takes one: `<kind>/<id>`.
func (node lensOrConstraint) storeAddress() string {
	return strings.TrimPrefix(node.address, "dispatch://")
}

// seedTwoProjects writes one project with an issue, a document of the issue (design.md), a
// comment, an ask, a message, a run of a step of the issue and a run of its retro, a project
// document at two versions and a block of each document, a lens of each of two kinds and a
// constraint, an architecture source, a spec source, and the Legion daemon it names with a read of
// it; a second project with an issue, which the cross-project probe addresses them under; one
// priority, which belongs to neither project and is read at its own id; and one deploy of a
// repository, which belongs to no project and is read by its repository. Under the second
// project's key the probe sends each route the object of the first its path names
// (crossProjectPath): design.md to a route of an issue document, the project document to a route
// of a project document, the message to the message read, the run of a step to the step write, the
// retro's run to the rating write, the architecture source's repository to the source's removal
// and its sync, and the spec source's repository to its removal.
func seedTwoProjects(t *testing.T, handler http.Handler, database *store.Store) crossProject {
	t.Helper()
	createDuplicateTestProject(t, handler, "OTH")
	other := requireCreatedIssue(t, dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues",
		map[string]any{"project": "OTH", "title": "Another project's issue", "spec": "Other.\n"}, "alice"))
	issue := createInteractionIssue(t, handler, "TEST", "A project's own issue", "Introduction.\n\nTarget passage.\n")
	// A document this project alone holds: `spec` is every issue's own, so addressing it under
	// another issue's key addresses that issue's spec and nothing crosses a project.
	uploaded := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues/"+issue.Key+"/artifacts",
		map[string]any{"name": "design.md", "content": "A design of this project.\n"}, "alice")
	if uploaded.Code != http.StatusCreated {
		t.Fatalf("seed a document: status=%d body=%s", uploaded.Code, uploaded.Body.String())
	}
	design := decodeBody[struct {
		Artifact model.Artifact `json:"artifact"`
	}](t, uploaded).Artifact
	owned := crossProject{
		otherKey: "OTH", otherIssue: other.Key,
		issue: issue.Key, artifact: issue.PrimaryArtifactID, slug: design.Slug,
	}
	comment := decodeBody[struct {
		ID string `json:"id"`
	}](t, dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues/"+issue.Key+"/comments",
		map[string]any{"body": "A comment of this project."}, "alice"))
	owned.comment = comment.ID
	owned.ask = createIssueAsk(t, handler, issue.Key, "A question of this project?")
	owned.block = firstBlockOf(t, handler, issue.PrimaryArtifactID)
	message := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues/"+issue.Key+"/messages",
		map[string]any{"body": "A message of this project."}, "alice")
	if message.Code != http.StatusCreated {
		t.Fatalf("seed a message: status=%d body=%s", message.Code, message.Body.String())
	}
	owned.message = decodeBody[struct {
		ID string `json:"id"`
	}](t, message).ID
	// A run of a step of the issue, written over the credential the deployment configures for
	// its daemon and naming that daemon's session (putStepOK), as Legion writes one: an id the
	// step write answers for under its own issue's key, so its refusal under another project's
	// key is the refusal of an id outside that key.
	owned.step = uuid.NewString()
	putStepOK(t, handler, issue.Key, owned.step, implementerStart(daemonSessionOf("TEST")))
	// The run of the issue's retro, written the same way (as plans_test.go seeds one): the rating
	// write rates a retro's run alone, and refuses a run of a step 400 STEP_INPUT for its kind
	// under its own issue's key too, so only a retro's run makes the rating write's refusal under
	// another project's key the refusal of an id outside that key.
	owned.retro = uuid.NewString()
	putStepOK(t, handler, issue.Key, owned.retro, withFields(retroIdentity(daemonSessionOf("TEST"), 1), map[string]any{"started_at": stepStart}))
	// The plan of a run of the issue, written the same way (putPlanRecordOK).
	owned.plan = uuid.NewString()
	putPlanRecordOK(t, handler, issue.Key, owned.plan, defaultPlanBody(daemonSessionOf("TEST"), 1))
	document := createProjectDocument(t, handler, "TEST", "Notes", "# Notes\n\nA passage of the project's own document.\n")
	owned.document, owned.documentSlug = document.ID, document.Slug
	// A second version of the project document: what changed between two of its versions is a
	// read of its own (GET /api/v1/artifacts/{id}/changes, from=1&to=2 in routeProbeQueries), which
	// answers no row for a document holding one version alone. It is written before the block is
	// read, so the block is one the latest version holds.
	if revised := uploadDocument(t, handler, "/api/v1/projects/TEST", "Notes",
		"# Notes\n\nA passage of the project's own document, revised.\n"); revised.Version.Number != 2 {
		t.Fatalf("the project document's second upload = version %d, want 2", revised.Version.Number)
	}
	owned.documentBlock = firstBlockOf(t, handler, document.ID)
	// An architecture source, written into its table as the other tests of this package seed one
	// (node_facts_test.go): the route that adds one first proves the GitHub App can read the
	// repository (putArchitectureSource), and the test server holds no App. Its id is the column's
	// own identity, so it collides with no row.
	owned.architectureSource = "acme/arch"
	if _, err := database.Pool.Exec(t.Context(), `
		insert into architecture_sources (project_key, repo, branch, installation_id, created_by)
		values ('TEST', $1, 'main', 1, '{"kind":"system","id":"test"}')`, owned.architectureSource); err != nil {
		t.Fatalf("seed an architecture source: %v", err)
	}
	// A spec source, written into its table as the architecture source above is: the route that
	// names one first proves the GitHub App can read the repository (putSpecSource), and the test
	// server holds no App.
	owned.specSource = "acme/spec"
	if _, err := database.Pool.Exec(t.Context(), `
		insert into spec_sources (project_key, repo, branch, created_by)
		values ('TEST', $1, 'main', '{"kind":"system","id":"test"}')`, owned.specSource); err != nil {
		t.Fatalf("seed a spec source: %v", err)
	}
	// A priority is written through its own route, as a person writes one, because its history
	// answers a row only for a priority the store holds: at a placeholder id it answers 404, and
	// its traversal probe would read nothing.
	owned.priority = createTestPriority(t, handler, map[string]any{"title": "A priority of the deployment"}, "alice").ID
	// A deploy is written through its route, as a person writes one, because the read of a
	// repository's deploys answers an empty list for a repository Dispatch holds none of, and its
	// traversal probe would read nothing.
	owned.deployRepo = "acme/widgets"
	postDeploy(t, handler, map[string]any{"repo": owned.deployRepo, "program": "worker", "commit": headCommit}, http.StatusCreated)
	// Every create records the near-copy gate's answer (issue_create.go, recordNearCopyCheck), so
	// the project's own creates above left records; one of them is the row the read of a record
	// by its id answers, which at a placeholder id answers 404 and reads nothing.
	checks := decodeBody[model.NearCopyChecksPage](t, dispatchRequest(t, handler, http.MethodGet,
		"/api/v1/near-copy-checks?project=TEST", nil, "alice"))
	if len(checks.Checks) == 0 {
		t.Fatalf("the project's creates left no near-copy check record, so its read by id has no row to answer")
	}
	owned.nearCopyCheck = checks.Checks[0].ID
	// The nodes of the reasoning kinds, which their routes name by their address in the
	// path or in the body: a trade-off analysis on the spec, proposed so that a settle has a
	// proposal to settle, a pre-mortem a risk may stand under, and a constraint of the issue.
	reasoned := func(path string, body map[string]any) lensOrConstraint {
		t.Helper()
		written := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues/"+issue.Key+path, body, "alice")
		if written.Code != http.StatusCreated {
			t.Fatalf("seed %s: status=%d body=%s", path, written.Code, written.Body.String())
		}
		node := decodeBody[struct {
			Address string `json:"address"`
			ID      string `json:"id"`
		}](t, written)
		return lensOrConstraint{address: node.Address, id: node.ID}
	}
	spec := "dispatch://" + issue.Key + "/spec"
	owned.tradeoff = reasoned("/lenses", map[string]any{"on": spec, "kind": "trade-off"})
	owned.premortem = reasoned("/lenses", map[string]any{"on": spec, "kind": graphstore.LensKindPreMortem})
	owned.constraint = reasoned("/constraints", map[string]any{"standard": "A standard of this project", "reference": "Its own notes"})
	if proposed := dispatchRequest(t, handler, http.MethodPost,
		"/api/v1/issues/"+issue.Key+nodePath(owned.tradeoff.storeAddress(), "state"),
		map[string]any{"state": graphstore.StateProposed}, "alice"); proposed.Code != http.StatusOK {
		t.Fatalf("seed the proposed trade-off analysis: status=%d body=%s", proposed.Code, proposed.Body.String())
	}
	// The Legion board answers 404 LEGION_NOT_CONFIGURED for a project that names no Legion
	// daemon, and its cards are what the sampler recorded of the daemon a project names. So the
	// project names one, and a good read of it recorded the project's issue in a phase, written as
	// the sampler writes them, and the board answers that issue's card.
	nameLegionDaemon(t, handler, "TEST", "http://legion.invalid:13370")
	sampled := time.Now().UTC()
	seedLegionObservation(t, database, "TEST", issue.Key, legion.FieldPhase, `"implementing"`, sampled)
	seedLegionRead(t, database, "TEST", sampled, "")
	return owned
}

// firstBlockOf is the id of the first block GET /api/v1/artifacts/{id}/blocks lists.
func firstBlockOf(t *testing.T, handler http.Handler, artifactID string) string {
	t.Helper()
	blocks := decodeBody[[]struct {
		ID string `json:"id"`
	}](t, dispatchRequest(t, handler, http.MethodGet, "/api/v1/artifacts/"+artifactID+"/blocks", nil, "alice"))
	if len(blocks) == 0 {
		t.Fatalf("the seeded document %s holds no block", artifactID)
	}
	return blocks[0].ID
}

// crossProjectPath is the route's path under another project's key, each other place of it
// filled with this project's object of the kind that place names, or false for a route that
// addresses no object of a project under a key at all. A route under /issues/{key} takes the
// other project's issue as its key, and every other route the other project's key. A route of
// either version is read by its version-free pattern (unversionedRoute). What each place takes:
//
//   - {slug} of /issues/{key}/artifacts/{slug}: the issue's design.md, a document of the issue,
//     where the issue's spec would be every issue's own slug and cross nothing;
//   - {slug} of /projects/{key}/artifacts/{slug}: the project's own document, so a read that
//     served a project document under whatever project's key it was sent answers a row;
//   - {number} beside either: 1, the first version, which each of the two documents holds;
//   - {id} of /issues/{key}/messages/{id}: the issue's message;
//   - {id} of /issues/{key}/steps/{id}: the run of a step of the issue its project's daemon
//     wrote, which the experiment write's path, /issues/{key}/steps/{id}/experiment, and the
//     commits write's, /issues/{key}/steps/{id}/commit-set, take too;
//   - {id} of /issues/{key}/steps/{id}/rating: the run of the issue's retro its project's daemon
//     wrote, the one kind of run the rating write rates;
//   - {id} of /issues/{key}/plans/{id}: the plan of a run of the issue its project's daemon
//     wrote;
//   - {owner}/{repo} of /projects/{key}/architecture-sources/{owner}/{repo}: the repository of
//     the project's architecture source, which the source's removal and its sync address by the
//     key and the repository together. The source write (PUT) takes none and answers false: its
//     {owner}/{repo} names the repository it adds as a source of the key's own project, an
//     upsert on the key and the repository, and no object of another project;
//   - {owner}/{repo} of /projects/{key}/spec-sources/{owner}/{repo}: the repository of the
//     project's spec source, which the source's removal addresses by the key and the repository
//     together. Its write (PUT) answers false, as the architecture source's does: an upsert of a
//     source of the key's own project.
//
// A route under a key whose {slug}, {id} or {owner}/{repo} is of a kind no line above names fails
// the test: an identifier of another kind is refused under every key alike, and would prove
// nothing about this one.
func crossProjectPath(t *testing.T, route apiRoute, owned crossProject) (string, bool) {
	t.Helper()
	pattern := route.Pattern
	// addressesObject reports whether a path holds a place an object of a project sits in:
	// {slug}, {id} or {owner}/{repo}. A route under a key whose path holds none addresses no
	// object of a project, and one whose path still holds one once every place below is filled
	// addresses an object of a kind this function sends none of.
	addressesObject := func(path string) bool {
		return slices.ContainsFunc([]string{"{slug}", "{id}", "{owner}/{repo}"}, func(place string) bool {
			return strings.Contains(path, place)
		})
	}
	if !strings.Contains(pattern, "{key}") || !addressesObject(pattern) {
		return "", false
	}
	// A source write's {owner}/{repo} is the repository it adds as a source of the key's own
	// project (putArchitectureSourceFrom, which both versions' PUT runs, and putSpecSource, each an
	// upsert on the key and the repository), so under another project's key it writes a source of
	// that project and addresses no object of this one.
	switch unversionedRoute(route) {
	case "PUT /projects/{key}/architecture-sources/{owner}/{repo}", "PUT /projects/{key}/spec-sources/{owner}/{repo}":
		return "", false
	}
	for _, place := range []struct{ named, wildcard, object string }{
		{"/issues/{key}/artifacts/{slug}", "{slug}", owned.slug},
		{"/projects/{key}/artifacts/{slug}", "{slug}", owned.documentSlug},
		{"/artifacts/{slug}/versions/{number}", "{number}", "1"},
		{"/issues/{key}/messages/{id}", "{id}", owned.message},
		// The rating's place comes before the step write's, whose path its own path holds: the
		// first replaces its {id} with the retro's run, and the second finds none left.
		{"/issues/{key}/steps/{id}/rating", "{id}", owned.retro},
		{"/issues/{key}/steps/{id}", "{id}", owned.step},
		{"/issues/{key}/plans/{id}", "{id}", owned.plan},
		// The source's removal and its sync, whose path holds the removal's.
		{"/projects/{key}/architecture-sources/{owner}/{repo}", "{owner}/{repo}", owned.architectureSource},
		{"/projects/{key}/spec-sources/{owner}/{repo}", "{owner}/{repo}", owned.specSource},
	} {
		if strings.Contains(route.Pattern, place.named) {
			pattern = strings.ReplaceAll(pattern, place.wildcard, place.object)
		}
	}
	if addressesObject(pattern) {
		t.Errorf("%s %s addresses an object under a key of a kind crossProjectPath sends none of: seed one (seedTwoProjects) and name its place there",
			route.Method, route.Pattern)
		return "", false
	}
	switch {
	case strings.Contains(pattern, "/issues/{key}"), strings.Contains(pattern, "/me/issues/{key}"):
		pattern = strings.ReplaceAll(pattern, "{key}", owned.otherIssue)
	default:
		pattern = strings.ReplaceAll(pattern, "{key}", owned.otherKey)
	}
	if strings.Contains(pattern, "{") {
		return "", false
	}
	return pattern, true
}

// reasoningProbe is one request a route of cybermonklabs/legion#4193 is sent under another
// project's issue: its target and its body, and what it must answer.
type reasoningProbe struct {
	target string
	body   map[string]any
	// refused is the code of the 404 the route must refuse the request with, where the request
	// names a node or a document of this project: the answer of the comparison of that object's
	// issue with the issue the path names, since the request is one the route takes whole under
	// the object's own issue. Empty for a route whose request names no object of any project,
	// which answers under the other project's issue as it answers under its own, and must answer
	// nothing of this project (ownedNamed).
	refused string
}

// reasoningCrossProject is the request each route of cybermonklabs/legion#4193 under /issues/{key}
// is sent under the other project's issue, about owned's objects. Every route
// that pull request adds gets one, so each gets all three of threeBadRequests' requests
// (Verification's c-no-reach): crossProjectPath answers none of the routes that take only {key}
// and gives a /nodes/{id} route a bare uuid, which decodeNodeAddress refuses before any issue is
// compared. Each request here is well formed and names a node or a document that exists - a node
// by its store address, as /nodes/{id} takes one, or by its dispatch:// address in a body - so
// the only thing wrong with it is the issue.
func reasoningCrossProject(owned crossProject) map[string]reasoningProbe {
	under := "/api/v1/issues/" + owned.otherIssue
	node := func(of lensOrConstraint, route string) string { return under + nodePath(of.storeAddress(), route) }
	return map[string]reasoningProbe{
		"POST /api/v1/issues/{key}/lenses": {target: under + "/lenses", refused: "NOT_FOUND",
			body: map[string]any{"on": "dispatch://" + owned.issue + "/spec", "kind": "trade-off"}},
		"POST /api/v1/issues/{key}/risks": {target: under + "/risks", refused: "NOT_FOUND", body: map[string]any{
			"lens": owned.premortem.address, "heading": "A failure.", "early_warning": "A sign.", "prevention": "A guard.",
		}},
		"POST /api/v1/issues/{key}/nodes/{id}/findings": {target: node(owned.tradeoff, "findings"), refused: "NOT_FOUND",
			body: map[string]any{"text": "A finding written under another project's issue."}},
		"POST /api/v1/issues/{key}/nodes/{id}/pointers": {target: node(owned.tradeoff, "pointers"), refused: "NOT_FOUND",
			body: map[string]any{"kind": graphstore.TupleHasKind, "action": "retarget", "from": "trade-off", "to": "botec"}},
		"POST /api/v1/issues/{key}/nodes/{id}/state": {target: node(owned.premortem, "state"), refused: "NOT_FOUND",
			body: map[string]any{"state": graphstore.StateOvertaken}},
		"POST /api/v1/issues/{key}/nodes/{id}/settle": {target: node(owned.tradeoff, "settle"), refused: "NOT_FOUND",
			body: map[string]any{}},
		"POST /api/v1/issues/{key}/artifacts/{slug}/premortem-convert": {
			target: under + "/artifacts/" + owned.slug + "/premortem-convert", refused: "ARTIFACT_NOT_FOUND",
			body: map[string]any{"prevented_by": []any{}, "dry_run": true},
		},
		"POST /api/v1/issues/{key}/constraints": {target: under + "/constraints",
			body: map[string]any{"standard": "A standard of the other project", "reference": "Its notes"}},
		"GET /api/v1/issues/{key}/constraints": {target: under + "/constraints"},
		"GET /api/v1/issues/{key}/proposed":    {target: under + "/proposed"},
	}
}

// probeAcrossProjects sends route its request under the other project's issue as alice, who may
// read and write both projects, and holds the answer to what the request says it must be.
func probeAcrossProjects(t *testing.T, handler http.Handler, route string, request reasoningProbe, owned crossProject) {
	t.Helper()
	method, _, _ := strings.Cut(route, " ")
	var body any
	if request.body != nil {
		body = request.body
	}
	response := dispatchRequest(t, handler, method, request.target, body, "alice")
	t.Logf("%s at %s: status=%d body=%s", route, request.target, response.Code, firstLine(response.Body.String()))
	if request.refused == "" {
		if response.Code >= 400 {
			t.Errorf("%s answers %d at %s, under another project's issue: %s; want what it answers under its own",
				route, response.Code, request.target, firstLine(response.Body.String()))
		} else if named := ownedNamed(response.Body.String(), owned); named != "" {
			t.Errorf("%s answers %s under another project's issue, naming %s of this project", route, firstLine(response.Body.String()), named)
		}
		return
	}
	var refusal struct {
		Code string `json:"code"`
	}
	_ = json.Unmarshal(response.Body.Bytes(), &refusal)
	if response.Code != http.StatusNotFound || refusal.Code != request.refused {
		t.Errorf("%s answers %d %s at %s, for an object of another project, want 404 %s",
			route, response.Code, firstLine(response.Body.String()), request.target, request.refused)
	}
}

// ownedNamed is the first thing of owned's project an answer names - its issue, or one of its
// nodes of the reasoning kinds - and empty where it names none of them.
func ownedNamed(answer string, owned crossProject) string {
	for _, named := range []string{owned.issue, owned.tradeoff.id, owned.premortem.id, owned.constraint.id} {
		if strings.Contains(answer, named) {
			return named
		}
	}
	return ""
}

// crossProjectRequest sends one route its cross-project path (crossProjectPath) as a caller the
// route's own checks admit, with a body that passes what the route checks before it reads the
// object, so what refuses it is the object and not the caller or the body. Every route is sent
// as alice, a person, with its probe body (routeProbeBody), but these, read by their version-free
// pattern (unversionedRoute):
//
//   - the step write, its commits write, its rating, its experiment and the plan write each record
//     only for the session of the Legion daemon of the key's project and refuse any other writer
//     403 STEP_WRITER before they read the id (putIssueStep, putIssueStepCommits, the rating's,
//     the experiment's and putIssuePlan's requireIssueDaemon, and the /api/v2 handlers alike),
//     so each is sent over the deployment's shared agent credential, which proves no session,
//     naming the session of the other project's daemon, with a body each accepts: the rating
//     carries one, the experiment write an experiment and its variant, and the plan write the
//     default plan of a run (defaultPlanBody);
//   - a named version requires a summary and refuses a body without one 400 INVALID_VERSION before
//     it reads the slug (createNamedVersion), so its body carries one.
func crossProjectRequest(t *testing.T, handler http.Handler, route apiRoute, target string, owned crossProject) *httptest.ResponseRecorder {
	t.Helper()
	switch unversionedRoute(route) {
	case "PUT /issues/{key}/steps/{id}", "PUT /issues/{key}/steps/{id}/commit-set":
		return sessionRequest(t, handler, route.Method, target, map[string]any{"actor": daemonSessionOf(owned.otherKey)})
	case "PUT /issues/{key}/steps/{id}/rating":
		return sessionRequest(t, handler, route.Method, target, map[string]any{
			"actor": daemonSessionOf(owned.otherKey), "rating": 3, "rating_reason": "A rating under another project's key.",
		})
	case "PUT /issues/{key}/steps/{id}/experiment":
		return sessionRequest(t, handler, route.Method, target, map[string]any{
			"actor": daemonSessionOf(owned.otherKey), "experiment": "planning", "variant": "b",
		})
	case "PUT /issues/{key}/plans/{id}":
		return sessionRequest(t, handler, route.Method, target, defaultPlanBody(daemonSessionOf(owned.otherKey), 1))
	case "POST /issues/{key}/artifacts/{slug}/versions", "POST /projects/{key}/artifacts/{slug}/versions":
		return dispatchRequest(t, handler, route.Method, target, map[string]any{"summary": "A version under another project's key."}, "alice")
	}
	return dispatchRequest(t, handler, route.Method, target, routeProbeBodyValue(route), "alice")
}

// unversionedRoute is the route's method and its pattern without the prefix of the version it is
// mounted under, "PUT /issues/{key}/steps/{id}": the name one route reads by at /api/v1 and at
// /api/v2 alike.
func unversionedRoute(route apiRoute) string {
	return route.Method + " " + strings.TrimPrefix(route.Pattern, versionPrefix(route.Version))
}

// answerShape renders an answer as what it answered rather than what it said: an object as its
// keys, an array as how many rows it holds. A route that honoured a traversal parameter answers
// a different number of rows or a different set of keys; a route that read the clock answers the
// same shape twice.
func answerShape(body []byte) string {
	var answer any
	if err := json.Unmarshal(body, &answer); err != nil {
		return "not JSON"
	}
	switch value := answer.(type) {
	case map[string]any:
		return "{" + strings.Join(slices.Sorted(maps.Keys(value)), ",") + "}"
	case []any:
		return fmt.Sprintf("[%d rows]", len(value))
	default:
		return fmt.Sprintf("%T", answer)
	}
}

func firstLine(text string) string {
	line, _, _ := strings.Cut(text, "\n")
	return line
}

// olderBuildReadsTheGraph: a build that cannot address a node kind skips it rather than refusing
// the read. The store's own kinds - a person, a session, a role and a page - are the kinds this
// child added, and a node of a kind no build knows stands for the kinds the children after it
// will add.
func olderBuildReadsTheGraph(t *testing.T) {
	handler, database := newTestHandlerWithStore(t)
	issue := createInteractionIssue(t, handler, "TEST", "A graph read", "Introduction.\n\nTarget passage.\n")
	created := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues/"+issue.Key+"/comments", map[string]any{
		"anchor": map[string]string{"artifact": "spec", "quote": "Target passage"},
		"body":   "Please clarify this.",
	}, "alice")
	if created.Code != http.StatusCreated {
		t.Fatalf("seed a comment: status=%d body=%s", created.Code, created.Body.String())
	}
	// The read a `dispatch://` address is read by, in both directions at the issue. It reads
	// graph_edges, whose first arm is the refs table, so an edge written there is one this read
	// lists, or, for a kind this build cannot address, skips (refs.resolveNodes).
	address := "dispatch://" + issue.Key
	read := func(when string) [2]string {
		t.Helper()
		var answers [2]string
		for index, direction := range []string{"to", "from"} {
			response := dispatchRequest(t, handler, http.MethodGet,
				"/api/v1/references?"+url.Values{direction: {address}}.Encode(), nil, "alice")
			if response.Code != http.StatusOK {
				t.Fatalf("read the issue's edges (%s) %s: status=%d body=%s", direction, when, response.Code, response.Body.String())
			}
			answers[index] = response.Body.String()
		}
		return answers
	}
	now := read("before any unknown kind")

	// A node of a kind nothing in this build can address, an edge from it at the issue and an
	// edge from the issue at it, written where this read's edges come from. A newer build's kind
	// reads exactly like this one to this build, and an older build meets the edge at it where a
	// later child adds a kind: refs.resolveNodes drops that end rather than refusing the read.
	ctx := context.Background()
	if _, err := database.Pool.Exec(ctx, `
		insert into graph_nodes (kind, id, supertag, visibility, state, made_at, made_by, source_event)
		values ('telepathy', 'a-kind-no-build-knows', 'telepathy', 'project', 'live', now(), '{}'::jsonb, 0)`); err != nil {
		t.Fatalf("write a node of an unknown kind: %v", err)
	}
	if _, err := database.Pool.Exec(ctx, `
		insert into refs (from_kind, from_id, kind, to_kind, to_id) values
			('telepathy', 'a-kind-no-build-knows', 'mentions', 'issue', $1),
			('issue', $1, 'mentions', 'telepathy', 'a-kind-no-build-knows')`, issue.Key); err != nil {
		t.Fatalf("write the edges of an unknown kind: %v", err)
	}
	// The view answers both edges, so the read below meets them and has to skip them.
	var listed int
	if err := database.Pool.QueryRow(ctx, `
		select count(*) from graph_edges
		where (from_kind = 'telepathy' and to_kind = 'issue' and to_id = $1)
		   or (from_kind = 'issue' and from_id = $1 and to_kind = 'telepathy')`, issue.Key).Scan(&listed); err != nil {
		t.Fatalf("read the unknown kind's edges out of graph_edges: %v", err)
	}
	if listed != 2 {
		t.Fatalf("graph_edges holds %d of the two edges of the unknown kind, so the read below never meets them", listed)
	}
	if after := read("beside an unknown kind"); after != now {
		t.Fatalf("the unknown kind changed the read:\n before %v\n after  %v", now, after)
	}

	// The same edge from a kind this build does address changes the answer, so the comparison
	// above is of a read that lists what the refs table holds, and not of one that reads past it.
	other := requireCreatedIssue(t, dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues",
		map[string]any{"project": "TEST", "title": "An issue this build addresses", "spec": "Other.\n"}, "alice"))
	if _, err := database.Pool.Exec(ctx, `
		insert into refs (from_kind, from_id, kind, to_kind, to_id) values ('issue', $1, 'mentions', 'issue', $2)`,
		other.Key, issue.Key); err != nil {
		t.Fatalf("write an edge of a known kind: %v", err)
	}
	if known := read("beside a known kind"); known[0] == now[0] {
		t.Fatalf("an edge from an issue this build addresses left the read unchanged, so the comparison above read nothing the refs table holds:\n %s", known[0])
	}
	// Every kind this child's reads resolve answers a visibility predicate, which is what makes
	// an unknown kind the one case the reads skip rather than one they never meet.
	for _, kind := range []string{"person", "session", "role", "page"} {
		if !slices.Contains(refs.VisibilityKinds(), kind) {
			t.Errorf("the kind %s answers no visibility predicate", kind)
		}
	}
	if slices.Contains(refs.VisibilityKinds(), "telepathy") {
		t.Error("the registry holds a predicate for the kind this test invented")
	}
}

// readRelations are the tables each of the two reads touches, which is its plan as this test
// holds it: a read that gained a join, lost an index or started reading the store would name a
// different set. They are pinned rather than derived, because a derivation from the same
// statement would move with it. One table is not the fork point's: artifact_retirements, which the
// block read's read of its document (docs.ArtifactColumns) probes by its primary key, the
// retirement read of this child (migration 20261117002045_artifact_retirements).
var readRelations = map[string][]string{
	"GET /api/v1/comments/{id}":         {"comment_deliveries", "comment_mentions", "comments", "doc_updates"},
	"GET /api/v1/artifacts/{id}/blocks": {"artifact_retirements", "artifacts", "asks", "comments", "doc_updates", "embeddings"},
}

// readAnswerPaths are the fields each of the two reads answers for the seed readsUnchanged
// writes, at every depth, as the fork-point build answered them for that seed. A field's path is
// the path of the object holding it, a dot and its name; the rows of an array sit under the
// array's path and `[]`, so the blocks the block read lists are `[]` and a cell of a table block
// is `[].table.rows[].cells[]`. They are pinned rather than read off the answer, as readRelations
// is, so a field the answer drops fails naming its path however deep it sits, where a check of
// the top level alone, or of the fields the document requires, passes a nested field and one Go
// leaves out where it is empty (`omitempty`).
//
// Four paths are not the fork point's, and each is named where it stands: deleted_at and
// deleted_by of the comment and of its replies, which pull request #3512 (INFRA-1523) adds to
// every comment by its R3 and not this child. Every other path is the fork point's, so a field
// the store adds to either read still fails here as one the read did not answer.
var readAnswerPaths = map[string][]string{
	"GET /api/v1/comments/{id}": {
		"comment",
		"comment.anchor", "comment.anchor.artifact_id", "comment.anchor.block_id", "comment.anchor.mark_id",
		"comment.anchor.orphaned", "comment.anchor.quote", "comment.anchor.version",
		"comment.anchor_block", "comment.anchor_block.id", "comment.anchor_block.type",
		"comment.anchor_block.path", "comment.anchor_block.path[].id", "comment.anchor_block.path[].index",
		"comment.anchor_block.path[].type",
		"comment.anchor_block.table", "comment.anchor_block.table.cells", "comment.anchor_block.table.column",
		"comment.anchor_block.table.header", "comment.anchor_block.table.id", "comment.anchor_block.table.row",
		"comment.answers", "comment.artifact_id", "comment.ask_id",
		"comment.author", "comment.author.id", "comment.author.kind", "comment.author.proven",
		"comment.body", "comment.created_at",
		// INFRA-1523's R3, not #3178: the delete mark every read of a comment carries
		// (model.Comment's DeletedAt and DeletedBy, no omitempty). A comment that stands, as this
		// seed's does, answers each as null, and answerWalk.object counts a field it carries as
		// null.
		"comment.deleted_at", "comment.deleted_by",
		"comment.deliveries", "comment.deliveries[].attempt", "comment.deliveries[].comment_id",
		"comment.deliveries[].created_at", "comment.deliveries[].delivery", "comment.deliveries[].duplicate",
		"comment.deliveries[].envelope_id", "comment.deliveries[].error", "comment.deliveries[].reply_id",
		"comment.deliveries[].resolve_error", "comment.deliveries[].session_id", "comment.deliveries[].state",
		"comment.deliveries[].target",
		"comment.edited_at", "comment.id", "comment.issue_key",
		"comment.mentions", "comment.mentions[].delivery", "comment.mentions[].session_id", "comment.mentions[].target",
		"comment.reply_block", "comment.reply_to", "comment.resolved", "comment.resolved_at",
		"comment.resolved_by", "comment.resolved_by.id", "comment.resolved_by.kind", "comment.resolved_by.proven",
		"comment.suggestion", "comment.suggestion.accepted", "comment.suggestion.replace_with",
		"comment.turn",
		"replies",
		"replies[].anchor", "replies[].answers", "replies[].artifact_id", "replies[].ask_id",
		"replies[].author", "replies[].author.id", "replies[].author.kind", "replies[].author.proven",
		"replies[].body", "replies[].created_at", "replies[].deliveries", "replies[].edited_at", "replies[].id",
		// INFRA-1523's R3, not #3178: the reply's delete mark, null on this seed's reply, as
		// comment.deleted_at and comment.deleted_by above.
		"replies[].deleted_at", "replies[].deleted_by",
		"replies[].issue_key", "replies[].mentions", "replies[].reply_block", "replies[].reply_to",
		"replies[].resolved", "replies[].resolved_at", "replies[].resolved_by", "replies[].suggestion",
		"replies[].turn",
	},
	"GET /api/v1/artifacts/{id}/blocks": {
		"[].id", "[].type", "[].from", "[].to", "[].token", "[].embedding",
		"[].attributes", "[].attributes[].kind", "[].attributes[].name", "[].attributes[].value",
		"[].references", "[].references.asks", "[].references.comments",
		"[].table", "[].table.rows", "[].table.rows[].id", "[].table.rows[].index", "[].table.rows[].cells",
		"[].table.rows[].cells[].column", "[].table.rows[].cells[].header", "[].table.rows[].cells[].id",
		"[].table.rows[].cells[].row", "[].table.rows[].cells[].text",
	},
}

// readsUnchangedSpec is the document readsUnchanged seeds. Each part of it gives a field of the
// two reads a value: the table gives the block read a table block's rows and cells, and the
// comment anchored in one of its cells that cell's place in the table; the callout gives a typed
// block's attributes.
const readsUnchangedSpec = "Introduction.\n\n" +
	"| Step | Due |\n| --- | --- |\n| Target passage | Today |\n\n" +
	":::callout{kind=\"note\" title=\"Heads up\"}\nA note.\n:::\n"

// readsUnchanged reads one comment and one document block through the reads the table already
// held, and holds each to its answer and to its plan. The answer is held to what the contracts
// declare at every depth, and to the fields the fork-point build answered for the same seed
// (readAnswerPaths); the plan is the tables the statements of that read touch.
func readsUnchanged(t *testing.T) {
	recorder := &statementRecorder{}
	database := storetest.TracedStore(t, storetest.Open(t), recorder)
	// A listener that holds no session: the comment's mention is stored and its attempt settles
	// failed, so the comment answers a mention and a delivery, each with every field it has.
	listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/v1/sessions" {
			_, _ = w.Write([]byte(`[]`))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(listener.Close)
	handler, _, _ := newTestServer(t, testServerOptions{store: database, envoyURL: listener.URL})
	issue := createInteractionIssue(t, handler, "TEST", "An unchanged read", readsUnchangedSpec)
	// A field whose value is empty is one an answer may leave out, so the comment gives each of
	// its fields a value: an anchor in a table cell, a suggestion, a mention and a reply, and the
	// rejection of the suggestion, which resolves it.
	created := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues/"+issue.Key+"/comments", map[string]any{
		"anchor":     map[string]string{"artifact": "spec", "quote": "Target passage"},
		"body":       "Please clarify this.",
		"suggestion": map[string]string{"replace_with": "Clearer passage"},
		"mentions":   []map[string]string{{"target": "session:gone"}},
	}, "alice")
	if created.Code != http.StatusCreated {
		t.Fatalf("seed a comment: status=%d body=%s", created.Code, created.Body.String())
	}
	comment := decodeBody[struct {
		ID string `json:"id"`
	}](t, created)
	if reply := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues/"+issue.Key+"/comments", map[string]any{
		"body": "It reads clearly to me.", "reply_to": comment.ID,
	}, "bob"); reply.Code != http.StatusCreated {
		t.Fatalf("seed a reply: status=%d body=%s", reply.Code, reply.Body.String())
	}
	if rejected := dispatchRequest(t, handler, http.MethodPost, "/api/v1/comments/"+comment.ID+"/reject", nil, "alice"); rejected.Code != http.StatusOK {
		t.Fatalf("reject the suggestion: status=%d body=%s", rejected.Code, rejected.Body.String())
	}
	settledCommentDeliveries(t, database, comment.ID)

	root := repositoryRoot(t)
	document := committedDocument(t, root, apiV1)
	declared := schemaFields(document)
	for _, read := range []struct{ name, target string }{
		{"GET /api/v1/comments/{id}", "/api/v1/comments/" + comment.ID},
		{"GET /api/v1/artifacts/{id}/blocks", "/api/v1/artifacts/" + issue.PrimaryArtifactID + "/blocks"},
	} {
		t.Run(read.name, func(t *testing.T) {
			var answered []string
			statements := recorder.record(func() {
				answer := recordedRequest(t, handler, read.target, recorder)
				if answer.Code != http.StatusOK {
					t.Fatalf("%s: status=%d body=%s", read.name, answer.Code, answer.Body.String())
				}
				answered = answerFieldPaths(t, document, declared, read.name, answer.Body.Bytes())
			})
			want := readAnswerPaths[read.name]
			for _, path := range want {
				if !slices.Contains(answered, path) {
					t.Errorf("%s no longer carries %s, which it answered for this seed before this child", read.name, path)
				}
			}
			for _, path := range answered {
				if !slices.Contains(want, path) {
					t.Errorf("%s carries %s, which it did not answer for this seed before this child", read.name, path)
				}
			}
			if len(statements) == 0 {
				t.Fatalf("%s issued no statement", read.name)
			}
			relations := relationsOf(t, database, statements)
			if want := readRelations[read.name]; !slices.Equal(relations, want) {
				t.Fatalf("%s reads %v, and read %v before this child", read.name, relations, want)
			}
		})
	}
}

// componentSchemaRef is how the document refers to one of its own component schemas.
const componentSchemaRef = "#/components/schemas/"

// answerFieldPaths holds one answer of a GET route to the schema the committed document declares
// for its 200, at every depth, and answers the path of every field the answer carries
// (readAnswerPaths). Each object is held to the schema its field declares, through a reference
// or a union, as the top-level one is: a field that schema does not declare fails, and so does a
// field it requires and the answer leaves out.
func answerFieldPaths(t *testing.T, document committedOpenAPIShapes, declared map[string][]string, route string, body []byte) []string {
	t.Helper()
	method, pattern, _ := strings.Cut(route, " ")
	operation, served := document.Paths[pattern][strings.ToLower(method)]
	if !served {
		t.Fatalf("the document declares no %s", route)
	}
	var declaration struct {
		Responses map[string]struct {
			Content map[string]struct {
				Schema openAPISchema `json:"schema"`
			} `json:"content"`
		} `json:"responses"`
	}
	if err := json.Unmarshal(operation, &declaration); err != nil {
		t.Fatalf("decode the document's %s: %v", route, err)
	}
	success, declaresSuccess := declaration.Responses["200"].Content["application/json"]
	if !declaresSuccess {
		t.Fatalf("the document declares no JSON answer of %s for 200", route)
	}
	var answer any
	if err := json.Unmarshal(body, &answer); err != nil {
		t.Fatalf("decode the answer of %s: %v", route, err)
	}
	walk := answerWalk{t: t, document: document, declared: declared, paths: map[string]bool{}}
	walk.value("", answer, success.Schema)
	return slices.Sorted(maps.Keys(walk.paths))
}

// answerWalk is one answer held to its schema: the document and the contracts module it is held
// to, and the path of every field it has met.
type answerWalk struct {
	t        *testing.T
	document committedOpenAPIShapes
	declared map[string][]string
	paths    map[string]bool
}

// value holds the value at path to schema. A null holds no field; an array holds each row to the
// schema of its rows; an object holds its fields to the ones schema declares.
func (w *answerWalk) value(path string, value any, schema openAPISchema) {
	if value == nil {
		return
	}
	schema, name := w.resolve(path, schema, value)
	switch typed := value.(type) {
	case map[string]any:
		w.object(path, typed, schema, name)
	case []any:
		if schema.Items == nil {
			w.t.Errorf("the answer carries an array at %s, where the contracts declare none", path)
			return
		}
		for _, row := range typed {
			w.value(path+"[]", row, *schema.Items)
		}
	}
}

// resolve follows a reference to the component schema it names, and a union to its branch that
// declares what value is, an object's fields or an array's rows. It answers the schema and the
// name of the component it is, "" for a schema declared in place. A union with no such branch
// answers itself, which declares no field, so every field of the value fails rather than passing
// unread.
func (w *answerWalk) resolve(path string, schema openAPISchema, value any) (openAPISchema, string) {
	if schema.Ref != "" {
		name, local := strings.CutPrefix(schema.Ref, componentSchemaRef)
		component, held := w.document.Components.Schemas[name]
		if !local || !held {
			w.t.Fatalf("the schema at %s refers to %s, which the document does not declare", path, schema.Ref)
		}
		resolved, inner := w.resolve(path, component, value)
		if inner != "" {
			return resolved, inner
		}
		return resolved, name
	}
	_, isList := value.([]any)
	for _, branch := range slices.Concat(schema.AnyOf, schema.OneOf) {
		resolved, name := w.resolve(path, branch, value)
		if (isList && resolved.Items != nil) || (!isList && resolved.Properties != nil) {
			return resolved, name
		}
	}
	return schema, ""
}

// object holds one object to its schema. A field of a component schema is held to the fields
// the contracts module declares for that component as well as to the document's, so what a
// consumer imports is what the answer carries.
func (w *answerWalk) object(path string, object map[string]any, schema openAPISchema, name string) {
	holder := name
	if holder == "" {
		holder = "the object at " + cmp.Or(path, "the top")
	}
	for _, field := range slices.Sorted(maps.Keys(object)) {
		fieldPath := field
		if path != "" {
			fieldPath = path + "." + field
		}
		fieldSchema, held := schema.Properties[field]
		if !held || (name != "" && !slices.Contains(w.declared[name], field)) {
			w.t.Errorf("the answer carries %s, which %s does not declare for %s", fieldPath, OpenAPIDocumentPath, holder)
			continue
		}
		w.paths[fieldPath] = true
		w.value(fieldPath, object[field], fieldSchema)
	}
	for _, field := range schema.Required {
		if _, answered := object[field]; !answered {
			w.t.Errorf("%s declares %s.%s, which the answer does not carry at %s", OpenAPIDocumentPath, holder, field, cmp.Or(path, "the top"))
		}
	}
}

// statementRecorder keeps the statements one request issued. It records on the request's own
// context alone, so the background work of a running server is no part of the record.
type statementRecorder struct {
	mu         sync.Mutex
	statements []recordedStatement
}

type recordedStatement struct {
	SQL  string
	Args []any
}

// recordingKey marks the one request whose statements are recorded.
type recordingKey struct{}

func (r *statementRecorder) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if ctx.Value(recordingKey{}) == nil {
		return ctx
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.statements = append(r.statements, recordedStatement{SQL: data.SQL, Args: data.Args})
	return ctx
}

func (r *statementRecorder) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// record runs read and answers the statements it issued.
func (r *statementRecorder) record(read func()) []recordedStatement {
	r.mu.Lock()
	r.statements = nil
	r.mu.Unlock()
	read()
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.statements)
}

// recordedRequest reads one route as alice, on a context the recorder watches.
func recordedRequest(t *testing.T, handler http.Handler, target string, _ *statementRecorder) *httptest.ResponseRecorder {
	t.Helper()
	ctx := context.WithValue(t.Context(), recordingKey{}, true)
	request := httptest.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	request.Header.Set("X-Dispatch-User", "alice")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	return response
}

// relationsOf is every table the statements of one read touch, sorted and without repeats: the
// plan of that read, as this test holds it.
func relationsOf(t *testing.T, database *store.Store, statements []recordedStatement) []string {
	t.Helper()
	seen := map[string]bool{}
	for _, statement := range statements {
		opening := strings.ToLower(strings.TrimSpace(statement.SQL))
		if !strings.HasPrefix(opening, "select") && !strings.HasPrefix(opening, "with") {
			continue
		}
		for _, relation := range planRelations(planWithoutSeqScans(t, database, statement.SQL, statement.Args...)) {
			seen[relation] = true
		}
	}
	return slices.Sorted(maps.Keys(seen))
}

// planRelations reads every relation a plan names, however deep the plan nests.
func planRelations(plan json.RawMessage) []string {
	var node any
	if err := json.Unmarshal(plan, &node); err != nil {
		return nil
	}
	var found []string
	var walk func(value any)
	walk = func(value any) {
		switch typed := value.(type) {
		case map[string]any:
			if name, named := typed["Relation Name"].(string); named {
				found = append(found, name)
			}
			for _, key := range slices.Sorted(maps.Keys(typed)) {
				walk(typed[key])
			}
		case []any:
			for _, item := range typed {
				walk(item)
			}
		}
	}
	walk(node)
	return found
}
