//go:build twobuild

// The reference-excerpt half of the two-build suite: proves that this tree's document-level
// excerpt freshness (reference_excerpt_freshness, migration 20261204150510) and write-on-change
// record rule keep GET /api/v1/references and GET /api/v2/references answering identically to the
// previous build both when each build serves its own database alone and across every commit of a
// rolling deploy, a restart of the previous build, and a rollback. A version too large to cut, or
// an unrendered one, owes its document in one row where no process of a build before that row
// serves (reference_excerpt_owed, migration 20261205112557), so a mention is owed where its stamp
// is null or its document is owed whole (excerptRowOwed), and the drift of a database the previous
// build alone migrated is read with that build's query (driftedExcerptsOn). A rollback to the
// previous build after this build alone owed a document whole answers as that build does on a
// database it served alone (TestTheRolledBackBuildAnswersAlikeForADocumentThisBuildAloneOwedWhole).
//
// Every row uses the harness in twobuild_harness_test.go (openPreviousBuild, newTwoBuilds,
// migrateInOrder, stop, jsonBody) and the process helpers in processes_test.go and
// shutdown_test.go.

package main

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/cmdtest"
	"github.com/sjawhar/envoy/internal/dispatch/docs"
	"github.com/sjawhar/envoy/internal/dispatch/duty"
	"github.com/sjawhar/envoy/internal/dispatch/graphstore"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/processes"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/testwait"
)

const (
	// excerptLeaseNamespace is the first key every leased loop takes its session advisory lock
	// under (duty.leaseNamespace, the four bytes of "LOOP"); the second key is hashtext(name).
	excerptLeaseNamespace int32 = 0x4C4F4F50
	// previousRefsFormsLease is the lease the release before runs its forms duty under. That duty
	// drains refs_forms_owed and the Decisions page's queues. legacyRefsFormsLease is the lease an
	// older build can drain refs_forms_owed alone under. This build's forms drain runs under
	// docs.RefsFormsLease, which neither takes (cmd/dispatch's README, "The duty's lease,
	// `refs-forms-store`"). So a row that holds the forms drain of a database an earlier build
	// serves holds all three names (formsLeases).
	previousRefsFormsLease = "refs-forms-decisions"
	legacyRefsFormsLease   = "refs-forms"

	// excerptLeaseRan matches the log line duty.Exclusive writes once a leased pass runs.
	// multiprocess_test.go declares the same line behind the multiprocess build tag.
	excerptLeaseRan = `msg="dispatch duty: leased pass ran"`

	// excerptItemsOverBlockBound is 2,000 list items (2,001 blocks, one over
	// deferBlockIndexBlocks in docs/reference_excerpts.go), matching
	// api/block_index_deferral_test.go.
	excerptItemsOverBlockBound = 2_000

	// excerptHiddenReader is a person other than dispatchTestLogin ("alice") who may not see a
	// document reserved for its author (graphstore.VisibilityAuthor).
	excerptHiddenReader = "bob"
)

// excerptSide is one Dispatch server process serving a database of its own on a NATS server of
// its own: used by TestEachBuildAloneAnswersTheReferencesRoutesAlike for each build alone, by
// TestTwoBuildsAnswerAlikeAfterEachCommitOfTheRoll for the rollback twin database, and by
// TestTheRolledBackBuildAnswersAlikeForADocumentThisBuildAloneOwedWhole for the twin and for each
// build serving the shared database alone in turn.
type excerptSide struct {
	name        string
	database    *store.Store
	databaseURL string
	nats        string
	binary      string
	webDist     string
	process     *dispatchProcess
}

// newExcerptSide prepares a database migrated by binary alone and a dedicated NATS server,
// starting nothing yet.
func newExcerptSide(t *testing.T, name, templateKey, binary, webDist string) *excerptSide {
	t.Helper()
	database := soloDatabase(t, templateKey, binary)
	_, natsURL := multiprocessNATS(t)
	return &excerptSide{
		name:        name,
		database:    database,
		databaseURL: databaseURLOf(t, database),
		nats:        natsURL,
		binary:      binary,
		webDist:     webDist,
	}
}

// soloDatabase returns a clone of a template database migrated by binary alone, with any
// owner_lock_legacy_mark cleared if the schema binary migrated holds that table.
func soloDatabase(t *testing.T, key, binary string) *store.Store {
	t.Helper()
	return storetest.OpenFrom(t, key, func(rawURL string) error {
		migrateInOrder(t, rawURL, binary)
		ctx := context.Background()
		config, err := store.ConnConfig(rawURL)
		if err != nil {
			return err
		}
		conn, err := pgx.ConnectConfig(ctx, config)
		if err != nil {
			return err
		}
		defer conn.Close(ctx)
		var hasLegacyMark bool
		if err := conn.QueryRow(ctx, `select to_regclass('owner_lock_legacy_mark') is not null`).Scan(&hasLegacyMark); err != nil {
			return err
		}
		if hasLegacyMark {
			if _, err := conn.Exec(ctx, `delete from owner_lock_legacy_mark`); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *excerptSide) start(t *testing.T) {
	t.Helper()
	options := dispatchOptions{
		NATSURL:    s.nats,
		SigningKey: multiprocessSigningKey,
		Binary:     s.binary,
		WebDist:    s.webDist,
		Env:        referenceEnv(),
	}
	s.process = startDispatchProcessWith(t, s.databaseURL, options)
	s.process.waitHealthy(t)
}

func (s *excerptSide) stop(t *testing.T) {
	t.Helper()
	if s.process == nil {
		return
	}
	stop(t, s.process)
	s.process = nil
}

// rebuildRefs runs s.binary's `rebuild-refs` subcommand against s.database with referenceServerURL.
func (s *excerptSide) rebuildRefs(t *testing.T) string {
	t.Helper()
	home := t.TempDir()
	cmd := exec.CommandContext(testwait.Context(t), s.binary, "rebuild-refs")
	cmd.Dir = home
	cmd.Env = []string{
		"HOME=" + home, "XDG_CONFIG_HOME=" + home, "XDG_DATA_HOME=" + home,
		"DATABASE_URL=" + s.databaseURL, "DISPATCH_SERVER_URL=" + referenceServerURL,
	}
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("%s: rebuild-refs: %v\n%s", s.name, err, output)
	}
	return string(output)
}

func hasTable(t *testing.T, database *store.Store, table string) bool {
	t.Helper()
	var exists bool
	if err := database.Pool.QueryRow(context.Background(), `select to_regclass($1) is not null`, table).Scan(&exists); err != nil {
		t.Fatalf("probe table %s: %v", table, err)
	}
	return exists
}

// processOutputs is the output of each of its processes, a nil one skipped, read when it is
// printed: a wait that returns it in its reading (readWith) prints it when it gives up, and no
// attempt of the wait copies it.
type processOutputs []*dispatchProcess

func (o processOutputs) String() string {
	var out strings.Builder
	for i, p := range o {
		if p == nil {
			continue
		}
		if i > 0 {
			out.WriteString("\n---\n")
		}
		out.WriteString(p.Output.String())
	}
	return out.String()
}

// unlockExcerptWorkerLeases gives back, in one statement, the session-level advisory locks of the
// leases $2 names under the namespace $1, and answers true only where the session held every one
// of them: duty.FreeSessionLock scans the one boolean pg_advisory_unlock answers.
const unlockExcerptWorkerLeases = `select bool_and(pg_advisory_unlock($1, hashtext(n))) from unnest($2::text[]) n`

// formsLeases holds each name a build of the pair can take the forms drain's lease by. They are
// this build's docs.RefsFormsLease, the release before's previousRefsFormsLease and an older
// build's legacyRefsFormsLease.
var formsLeases = []string{docs.RefsFormsLease, previousRefsFormsLease, legacyRefsFormsLease}

// holdExcerptWorkerLeases takes, on one dedicated session of database, the session-level two-key
// advisory locks of the three background drains (reference-excerpts, block-index and the forms
// drain, under each of its three names, formsLeases), keyed exactly as duty.takeLease keys them
// (holdWorkerLeases). While held, any server serving database skips those passes ("leased pass
// skipped"). The returned release function frees all five locks once, requiring the session held
// each of them, and is also registered with t.Cleanup.
func holdExcerptWorkerLeases(t *testing.T, label string, database *store.Store, processes ...*dispatchProcess) func() {
	t.Helper()
	return holdWorkerLeases(t, label, database, append([]string{docs.ReferenceExcerptLease, docs.BlockIndexLease}, formsLeases...), processes...)
}

// holdWorkerLeases takes, on one dedicated session of database, the session-level two-key advisory
// lock of each lease leases names, in order, keyed exactly as duty.takeLease keys them, waiting
// (testwait.Until) for a pass in flight to give each back. While held, any server serving database
// skips those passes ("leased pass skipped"). The returned release function frees every one of
// them once, requiring the session held each, and is also registered with t.Cleanup.
func holdWorkerLeases(t *testing.T, label string, database *store.Store, leases []string, processes ...*dispatchProcess) func() {
	t.Helper()
	ctx := context.Background()
	conn, err := database.Pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("%s: acquire a connection to hold worker leases: %v", label, err)
	}
	// taken is the leases the session holds so far. A failure before it holds every one, a read's
	// or the wait's give-up, ends this goroutine through t.Fatalf, which runs the deferred call
	// below: it gives back the leases taken, or the connection as it is where none was taken.
	var taken []string
	defer func() {
		if len(taken) == len(leases) {
			return
		}
		if len(taken) == 0 {
			conn.Release()
			return
		}
		_ = duty.FreeSessionLock(conn, unlockExcerptWorkerLeases, excerptLeaseNamespace, taken)
	}()
	for _, name := range leases {
		testwait.Until(t, fmt.Sprintf("%s: the %q lease to come free", label, name), func() (withOutput[string], bool) {
			var held bool
			if err := conn.QueryRow(ctx, `select pg_try_advisory_lock($1, hashtext($2))`,
				excerptLeaseNamespace, name).Scan(&held); err != nil {
				t.Fatalf("%s: take the %q lease: %v", label, name, err)
			}
			return readWith("pg_try_advisory_lock answered false: another session holds it", processOutputs(processes)), held
		})
		taken = append(taken, name)
	}
	var once sync.Once
	release := func() {
		once.Do(func() {
			if err := duty.FreeSessionLock(conn, unlockExcerptWorkerLeases, excerptLeaseNamespace, leases); err != nil {
				t.Errorf("%s: free held worker leases: %v", label, err)
			}
		})
	}
	t.Cleanup(release)
	return release
}

// waitForExcerptSettlement waits (testwait.Until) for database to settle, its drift read as a build
// of database's own schema reads it (waitForExcerptSettlementAs, withOwed where that schema holds
// reference_excerpt_owed).
func waitForExcerptSettlement(t *testing.T, label string, database *store.Store, docIDs []string, processes ...*dispatchProcess) {
	t.Helper()
	waitForExcerptSettlementAs(t, label, database, hasTable(t, database, "reference_excerpt_owed"), docIDs, processes...)
}

// waitForExcerptSettlementAs waits (testwait.Until) for database to settle, and its give-up prints
// the last state it read and the processes' output:
//   - the drift (driftedExcerptsOn, read with the owed row where withOwed says the build serving
//     database reads it) lists no document;
//   - each document in docIDs has its document_block_versions row at its latest version;
//   - no refs_forms_owed row names any document in docIDs (where the table exists).
//
// withOwed is the serving build's, not the schema's: on a database this tree migrated, a build
// before the owed row that serves it alone can leave a document's owed row above its freshness
// for good (a release before reference_excerpt_freshness writes no freshness), which no reader of
// that build reads, and refs.DriftedExcerptsAt would list that document for good.
func waitForExcerptSettlementAs(t *testing.T, label string, database *store.Store, withOwed bool, docIDs []string, processes ...*dispatchProcess) {
	t.Helper()
	ctx := context.Background()
	checkForms := hasTable(t, database, "refs_forms_owed")
	testwait.Until(t, label+": the database to settle (no drifted excerpt, each document indexed at its latest version, no refs_forms_owed row for them)", func() (withOutput[string], bool) {
		drifted, err := driftedExcerptsOn(t, database, withOwed, 100)
		if err != nil {
			t.Fatalf("%s: read DriftedExcerptsAt: %v", label, err)
		}
		var unindexed []string
		if len(docIDs) > 0 {
			var id string
			var latest int
			var indexed *int
			rows, err := database.Pool.Query(ctx, `
				select d.id,
				       coalesce((select max(v.number) from artifact_versions v where v.artifact_id = d.id::uuid), 0),
				       (select b.version from document_block_versions b where b.artifact_id = d.id::uuid)
				from unnest($1::text[]) with ordinality d(id, n)
				order by d.n
			`, docIDs)
			if err == nil {
				_, err = pgx.ForEachRow(rows, []any{&id, &latest, &indexed}, func() error {
					if latest == 0 || indexed == nil || *indexed != latest {
						unindexed = append(unindexed, fmt.Sprintf("%s(indexed=%v latest=%d)", id, indexed, latest))
					}
					return nil
				})
			}
			if err != nil {
				t.Fatalf("%s: read the block index versions of the documents: %v", label, err)
			}
		}
		var formsOwedCount int
		if checkForms && len(docIDs) > 0 {
			if err := database.Pool.QueryRow(ctx, `
				select count(*) from refs_forms_owed where kind = 'artifact' and id = any($1::uuid[])
			`, docIDs).Scan(&formsOwedCount); err != nil {
				t.Fatalf("%s: count refs_forms_owed: %v", label, err)
			}
		}
		if len(drifted) == 0 && len(unindexed) == 0 && formsOwedCount == 0 {
			return withOutput[string]{}, true
		}
		return readWith(fmt.Sprintf("drifted=%+v unindexed=%v refs_forms_owed=%d", drifted, unindexed, formsOwedCount), processOutputs(processes)), false
	})
}

// uploadedExcerptDoc is the artifact metadata returned by POST /api/v1/issues/{key}/artifacts.
type uploadedExcerptDoc struct {
	ID     string
	RefKey string
	Slug   string
}

// uploadExcerptDoc uploads content under name to issueKey through p, supplying the current
// document precondition token when replacing an existing document.
func uploadExcerptDoc(t *testing.T, p *dispatchProcess, issueKey, name, content string) uploadedExcerptDoc {
	t.Helper()
	ownerPath := "/api/v1/issues/" + issueKey + "/artifacts"
	body := map[string]any{"name": name, "content": content}
	if base := p.uploadBase(t, ownerPath, name); base != nil {
		body["precondition"] = base
	}
	answer := p.send(t, http.MethodPost, ownerPath, jsonBody(t, body), asUser(dispatchTestLogin))
	if answer.status != http.StatusCreated && answer.status != http.StatusOK {
		t.Fatalf("upload %s to %s: %s", name, issueKey, answer)
	}
	var decoded struct {
		Artifact struct {
			ID     string `json:"id"`
			RefKey string `json:"ref_key"`
			Slug   string `json:"slug"`
		} `json:"artifact"`
	}
	if err := json.Unmarshal(answer.body, &decoded); err != nil || decoded.Artifact.ID == "" {
		t.Fatalf("decode upload %s to %s: %v: %s", name, issueKey, err, answer.body)
	}
	return uploadedExcerptDoc{
		ID:     decoded.Artifact.ID,
		RefKey: decoded.Artifact.RefKey,
		Slug:   decoded.Artifact.Slug,
	}
}

// editExcerptDoc applies ops to artifactID through POST /api/v1/artifacts/{id}/edits with summary
// (writing a named rendered version synchronously) and returns the new version number.
func editExcerptDoc(t *testing.T, p *dispatchProcess, artifactID string, ops []map[string]any, summary string) int {
	t.Helper()
	body := jsonBody(t, map[string]any{"ops": ops, "summary": summary})
	answer := p.call(t, http.MethodPost, "/api/v1/artifacts/"+artifactID+"/edits", body, http.StatusOK)
	var decoded struct {
		Version *struct {
			Number int `json:"number"`
		} `json:"version"`
	}
	if err := json.Unmarshal(answer, &decoded); err != nil || decoded.Version == nil || decoded.Version.Number == 0 {
		t.Fatalf("decode edit of %s (%s): %v: %s", artifactID, summary, err, answer)
	}
	return decoded.Version.Number
}

// createExcerptIssue creates an issue in project bypassing the near-copy gate and returns its key.
func createExcerptIssue(t *testing.T, p *dispatchProcess, project, title string) string {
	t.Helper()
	key, _ := p.createIssueIn(t, project, title, "")
	return key
}

// orderedBlock is one block of a document version in GET /api/v1/artifacts/{id}/blocks order.
type orderedBlock struct {
	Position int
	ID       string
	Text     string
}

// readDocumentBlocks reads a document's blocks in version order together with each block's text
// from GET /api/v1/artifacts/{id}/text and GET /api/v1/artifacts/{id}/blocks.
func readDocumentBlocks(t *testing.T, p *dispatchProcess, artifactID string) (map[string]orderedBlock, map[string]orderedBlock) {
	t.Helper()
	var textResp struct {
		Markdown string `json:"markdown"`
	}
	getJSON(t, p, "/api/v1/artifacts/"+artifactID+"/text", &textResp)
	var blocks []model.ArtifactBlock
	getJSON(t, p, "/api/v1/artifacts/"+artifactID+"/blocks", &blocks)
	byID := make(map[string]orderedBlock, len(blocks))
	byText := make(map[string]orderedBlock, len(blocks))
	for i, b := range blocks {
		var slice string
		if b.From >= 0 && b.To <= len(textResp.Markdown) && b.From <= b.To {
			slice = textResp.Markdown[b.From:b.To]
		}
		ob := orderedBlock{Position: i, ID: b.ID, Text: slice}
		byID[b.ID] = ob
		if _, exists := byText[slice]; !exists {
			byText[slice] = ob
		}
	}
	return byID, byText
}

// twoBuildRouteAnswer is one server's combined reading of GET /api/v1/references and
// GET /api/v2/references for one query and one login.
type twoBuildRouteAnswer struct {
	Status int
	Node   model.GraphNode
	Edges  []model.GraphEdge
}

// readBothReferencesRoutes reads GET /api/v1/references and GET /api/v2/references as login on p
// and requires both routes to agree on status, queried node (kind, ref, pin) and every edge's
// logical fields, excerpt, and created_at.
func readBothReferencesRoutes(t *testing.T, label string, p *dispatchProcess, login string, query url.Values) twoBuildRouteAnswer {
	t.Helper()
	encoded := query.Encode()
	v1Resp := p.send(t, http.MethodGet, "/api/v1/references?"+encoded, "", asUser(login))
	v2Resp := p.send(t, http.MethodGet, "/api/v2/references?"+encoded, "", asUser(login))
	if v1Resp.status != v2Resp.status {
		t.Fatalf("%s (%s ?%s): /api/v1 status=%d, /api/v2 status=%d\nv1=%s\nv2=%s",
			label, login, encoded, v1Resp.status, v2Resp.status, v1Resp.body, v2Resp.body)
	}
	if v1Resp.status != http.StatusOK {
		return twoBuildRouteAnswer{Status: v1Resp.status}
	}
	var v1 model.GraphReferences
	if err := json.Unmarshal(v1Resp.body, &v1); err != nil {
		t.Fatalf("%s: decode /api/v1/references?%s: %v\nbody=%s", label, encoded, err, v1Resp.body)
	}
	var v2 struct {
		Node  model.GraphNode   `json:"node"`
		Items []model.GraphEdge `json:"items"`
	}
	if err := json.Unmarshal(v2Resp.body, &v2); err != nil {
		t.Fatalf("%s: decode /api/v2/references?%s: %v\nbody=%s", label, encoded, err, v2Resp.body)
	}
	if v1.Node.Kind != v2.Node.Kind || v1.Node.Ref != v2.Node.Ref || !sameBlockPin(v1.Node.Pin, v2.Node.Pin) {
		t.Fatalf("%s (%s ?%s): node differs between v1 (%#v) and v2 (%#v)", label, login, encoded, v1.Node, v2.Node)
	}
	v1Edges := sortedGraphEdges(v1.Edges)
	v2Edges := sortedGraphEdges(v2.Items)
	if len(v1Edges) != len(v2Edges) {
		t.Fatalf("%s (%s ?%s): v1 listed %d edges, v2 listed %d\nv1=%#v\nv2=%#v",
			label, login, encoded, len(v1Edges), len(v2Edges), v1Edges, v2Edges)
	}
	for i := range v1Edges {
		a, b := v1Edges[i], v2Edges[i]
		if a.Kind != b.Kind || a.Direction != b.Direction ||
			a.Node.Kind != b.Node.Kind || a.Node.ID != b.Node.ID ||
			a.Node.BlockID != b.Node.BlockID || a.Node.Ref != b.Node.Ref ||
			a.Node.Document != b.Node.Document || !a.CreatedAt.Equal(b.CreatedAt) ||
			!sameGraphExcerpt(a.Excerpt, b.Excerpt) {
			t.Fatalf("%s (%s ?%s): edge[%d] differs between v1 and v2:\nv1=%#v\nv2=%#v",
				label, login, encoded, i, a, b)
		}
	}
	return twoBuildRouteAnswer{Status: v1Resp.status, Node: v1.Node, Edges: v1Edges}
}

func sameBlockPin(a, b *model.BlockPin) bool {
	return a == b || (a != nil && b != nil && *a == *b)
}

func sameGraphExcerpt(a, b *model.GraphExcerpt) bool {
	return a == b || (a != nil && b != nil && *a == *b)
}

func sortedGraphEdges(in []model.GraphEdge) []model.GraphEdge {
	out := slices.Clone(in)
	slices.SortFunc(out, func(a, b model.GraphEdge) int {
		return cmp.Or(
			strings.Compare(a.Direction, b.Direction),
			strings.Compare(a.Kind, b.Kind),
			strings.Compare(a.Node.Kind, b.Node.Kind),
			strings.Compare(edgeCitingRefKey(a.Node), edgeCitingRefKey(b.Node)),
			strings.Compare(excerptTextOf(a.Excerpt), excerptTextOf(b.Excerpt)),
		)
	})
	return out
}

func edgeCitingRefKey(node model.GraphNode) string {
	if node.Kind == "block" {
		return node.Document
	}
	return node.Ref
}

func excerptTextOf(e *model.GraphExcerpt) string {
	if e == nil {
		return ""
	}
	return e.Text
}

// withHiddenDocuments reserves citingRefKey and its block nodes for dispatchTestLogin ("alice")
// on every database in dbs while fn runs, then restores project visibility.
func withHiddenDocuments(t *testing.T, citingRefKey string, fn func(), dbs ...*store.Store) {
	t.Helper()
	if citingRefKey == "" {
		fn()
		return
	}
	ctx := context.Background()
	setVisibility := func(visibility string) {
		t.Helper()
		for _, db := range dbs {
			if _, err := db.Pool.Exec(ctx, `
				update graph_nodes set visibility = $2
				where (kind = 'artifact' and id = $1) or (kind = 'block' and starts_with(id, $1 || '#'))
			`, citingRefKey, visibility); err != nil {
				t.Fatalf("set visibility %q on %s: %v", visibility, citingRefKey, err)
			}
		}
	}
	setVisibility(graphstore.VisibilityAuthor)
	defer setVisibility(graphstore.VisibilityProject)
	fn()
}

// verifyEdgeCreatedAtOnOwnDatabase checks an edge's created_at on the database it was read from,
// never against another database:
//   - an artifact mention's created_at equals its stored refs.created_at, and when inserted by a
//     version write (insertVersion > 0) equals that version's artifact_versions.created_at; when
//     inserted by rebuild-refs (insertVersion == 0) it equals its stored refs.created_at;
//   - a block edge's created_at equals its block_refs.created_version's artifact_versions.created_at
//     or, on the document's first indexing, the refs.created_at of the document's own mention of
//     that target.
func verifyEdgeCreatedAtOnOwnDatabase(
	t *testing.T, stage, sideName string, database *store.Store,
	docID, targetKind, targetID string, insertVersion int, edge model.GraphEdge,
) {
	t.Helper()
	ctx := context.Background()
	if edge.CreatedAt.IsZero() {
		t.Fatalf("%s (%s): edge %#v has zero created_at", stage, sideName, edge)
	}
	var refsCreatedAt time.Time
	if err := database.Pool.QueryRow(ctx, `
		select created_at from refs
		where from_kind = 'artifact' and from_id = $1 and to_kind = $2 and to_id = $3 and kind = $4
	`, docID, targetKind, targetID, edge.Kind).Scan(&refsCreatedAt); err != nil {
		t.Fatalf("%s (%s): read refs.created_at for (%s -> %s:%s %s): %v",
			stage, sideName, docID, targetKind, targetID, edge.Kind, err)
	}
	switch edge.Node.Kind {
	case "artifact":
		if !edge.CreatedAt.Equal(refsCreatedAt) {
			t.Fatalf("%s (%s): artifact edge created_at=%s, want refs.created_at=%s",
				stage, sideName, edge.CreatedAt.Format(time.RFC3339Nano), refsCreatedAt.Format(time.RFC3339Nano))
		}
		if insertVersion > 0 {
			var versionCreatedAt time.Time
			if err := database.Pool.QueryRow(ctx, `
				select created_at from artifact_versions where artifact_id = $1::uuid and number = $2
			`, docID, insertVersion).Scan(&versionCreatedAt); err != nil {
				t.Fatalf("%s (%s): read artifact_versions.created_at for %s v%d: %v",
					stage, sideName, docID, insertVersion, err)
			}
			if !edge.CreatedAt.Equal(versionCreatedAt) {
				t.Fatalf("%s (%s): version-inserted artifact edge created_at=%s, want v%d created_at=%s",
					stage, sideName, edge.CreatedAt.Format(time.RFC3339Nano), insertVersion, versionCreatedAt.Format(time.RFC3339Nano))
			}
		}
	case "block":
		var createdVersion int
		var versionCreatedAt time.Time
		if err := database.Pool.QueryRow(ctx, `
			select br.created_version, av.created_at
			from block_refs br
			join artifact_versions av on av.artifact_id = br.artifact_id and av.number = br.created_version
			where br.artifact_id = $1::uuid and br.block_id = $2
			  and br.to_kind = $3 and br.to_id = $4 and br.kind = $5
		`, docID, edge.Node.BlockID, targetKind, targetID, edge.Kind).Scan(&createdVersion, &versionCreatedAt); err != nil {
			t.Fatalf("%s (%s): read block_refs source time for (%s#%s -> %s:%s %s): %v",
				stage, sideName, docID, edge.Node.BlockID, targetKind, targetID, edge.Kind, err)
		}
		if !edge.CreatedAt.Equal(versionCreatedAt) && !edge.CreatedAt.Equal(refsCreatedAt) {
			t.Fatalf("%s (%s): block edge created_at=%s, want either v%d created_at=%s or document mention refs.created_at=%s",
				stage, sideName,
				edge.CreatedAt.Format(time.RFC3339Nano),
				createdVersion, versionCreatedAt.Format(time.RFC3339Nano),
				refsCreatedAt.Format(time.RFC3339Nano))
		}
	default:
		t.Fatalf("%s (%s): unexpected edge node kind %q", stage, sideName, edge.Node.Kind)
	}
}

// crossSideCheck describes the expected shape of one references check across two separate
// databases served by two builds.
type crossSideCheck struct {
	stage           string
	toRef           string
	targetKind      string
	targetID        string
	citingRefKey    string
	prevDocID       string
	currDocID       string
	insertVersion   int    // >0 when the document mention was inserted by that version write; 0 for rebuild-refs
	wantStatus      int    // defaults to 200 when 0
	wantPinState    string // when non-empty, requires node.pin.state == wantPinState
	wantNodeKind    string // "", "artifact", or "block" for alice
	wantExcerptText string // exact expected excerpt text for alice when wantNodeKind != ""
	wantBlockText   string // expected live block text on each side when excerpt/node carries a block id (defaults to wantExcerptText)
	wantBlockID     bool   // whether excerpt.block_id must be non-empty when wantNodeKind == "artifact"
}

// compareAcrossSides reads GET /api/v1/references and GET /api/v2/references on both prev and
// curr for both alice (sees all) and bob (may not see citingRefKey), verifies every invariant on
// each database individually (minted block ids, edge created_at against its own source), and
// requires the two builds' answers to be equal in status, logical edge identity, reader
// visibility, block position/text, and exact excerpt text.
func compareAcrossSides(t *testing.T, prev, curr *excerptSide, check crossSideCheck) {
	t.Helper()
	wantStatus := check.wantStatus
	if wantStatus == 0 {
		wantStatus = http.StatusOK
	}
	wantBlockText := check.wantBlockText
	if wantBlockText == "" {
		wantBlockText = check.wantExcerptText
	}
	query := url.Values{"to": {check.toRef}, "kind": {"mentions"}}
	withHiddenDocuments(t, check.citingRefKey, func() {
		for _, login := range []string{dispatchTestLogin, excerptHiddenReader} {
			prevAns := readBothReferencesRoutes(t, check.stage+" / "+prev.name, prev.process, login, query)
			currAns := readBothReferencesRoutes(t, check.stage+" / "+curr.name, curr.process, login, query)
			if prevAns.Status != currAns.Status || prevAns.Status != wantStatus {
				t.Fatalf("%s (%s): status prev=%d curr=%d, want %d",
					check.stage, login, prevAns.Status, currAns.Status, wantStatus)
			}
			if wantStatus != http.StatusOK {
				continue
			}
			if prevAns.Node.Kind != currAns.Node.Kind || prevAns.Node.Ref != currAns.Node.Ref ||
				!sameBlockPin(prevAns.Node.Pin, currAns.Node.Pin) {
				t.Fatalf("%s (%s): queried node differs: prev=%#v curr=%#v",
					check.stage, login, prevAns.Node, currAns.Node)
			}
			if check.wantPinState != "" {
				if prevAns.Node.Pin == nil || prevAns.Node.Pin.State != check.wantPinState {
					t.Fatalf("%s (%s): node.pin=%#v, want state %q",
						check.stage, login, prevAns.Node.Pin, check.wantPinState)
				}
			}
			if len(prevAns.Edges) != len(currAns.Edges) {
				t.Fatalf("%s (%s): edge count prev=%d curr=%d\nprev=%#v\ncurr=%#v",
					check.stage, login, len(prevAns.Edges), len(currAns.Edges), prevAns.Edges, currAns.Edges)
			}
			wantEdges := 0
			if login == dispatchTestLogin && check.wantNodeKind != "" {
				wantEdges = 1
			}
			if len(prevAns.Edges) != wantEdges {
				t.Fatalf("%s (%s): listed %d edges, want %d\nprev=%#v\ncurr=%#v",
					check.stage, login, len(prevAns.Edges), wantEdges, prevAns.Edges, currAns.Edges)
			}
			if wantEdges == 0 {
				continue
			}
			var prevBlocks, currBlocks map[string]orderedBlock
			ensureBlocks := func() {
				if prevBlocks == nil {
					prevBlocks, _ = readDocumentBlocks(t, prev.process, check.prevDocID)
					currBlocks, _ = readDocumentBlocks(t, curr.process, check.currDocID)
				}
			}
			for i := range prevAns.Edges {
				pe, ce := prevAns.Edges[i], currAns.Edges[i]
				if pe.Kind != ce.Kind || pe.Kind != "mentions" || pe.Direction != ce.Direction || pe.Direction != "in" {
					t.Fatalf("%s (%s): edge[%d] kind/direction differs: prev=(%q,%q) curr=(%q,%q)",
						check.stage, login, i, pe.Kind, pe.Direction, ce.Kind, ce.Direction)
				}
				if pe.Node.Kind != ce.Node.Kind || pe.Node.Kind != check.wantNodeKind {
					t.Fatalf("%s (%s): edge[%d] node.kind prev=%q curr=%q, want %q",
						check.stage, login, i, pe.Node.Kind, ce.Node.Kind, check.wantNodeKind)
				}
				switch pe.Node.Kind {
				case "artifact":
					if pe.Node.ID != check.prevDocID || ce.Node.ID != check.currDocID {
						t.Fatalf("%s (%s): artifact edge node.id prev=%q (want %q) curr=%q (want %q)",
							check.stage, login, pe.Node.ID, check.prevDocID, ce.Node.ID, check.currDocID)
					}
					if pe.Node.Ref == "" || pe.Node.Ref != ce.Node.Ref {
						t.Fatalf("%s (%s): artifact edge ref differs: prev=%q curr=%q",
							check.stage, login, pe.Node.Ref, ce.Node.Ref)
					}
				case "block":
					if pe.Node.Document == "" || pe.Node.Document != ce.Node.Document {
						t.Fatalf("%s (%s): block edge document ref differs: prev=%q curr=%q",
							check.stage, login, pe.Node.Document, ce.Node.Document)
					}
					if !strings.HasPrefix(pe.Node.ID, check.citingRefKey+"#") || !strings.HasPrefix(ce.Node.ID, check.citingRefKey+"#") {
						t.Fatalf("%s (%s): block edge node.id prev=%q curr=%q, want prefix %q",
							check.stage, login, pe.Node.ID, ce.Node.ID, check.citingRefKey+"#")
					}
					ensureBlocks()
					pb, pok := prevBlocks[pe.Node.BlockID]
					cb, cok := currBlocks[ce.Node.BlockID]
					if !pok || !cok {
						t.Fatalf("%s (%s): block edge minted id missing in own document blocks: prev=%q(ok=%t) curr=%q(ok=%t)",
							check.stage, login, pe.Node.BlockID, pok, ce.Node.BlockID, cok)
					}
					if pb.Position != cb.Position || pb.Text != cb.Text || pb.Text != wantBlockText {
						t.Fatalf("%s (%s): block edge block mismatch: prev=(pos=%d text=%q) curr=(pos=%d text=%q) want=%q",
							check.stage, login, pb.Position, pb.Text, cb.Position, cb.Text, wantBlockText)
					}
				}
				if pe.Excerpt == nil || ce.Excerpt == nil {
					t.Fatalf("%s (%s): nil excerpt: prev=%#v curr=%#v", check.stage, login, pe.Excerpt, ce.Excerpt)
				}
				if pe.Excerpt.Text != ce.Excerpt.Text || pe.Excerpt.Text != check.wantExcerptText {
					t.Fatalf("%s (%s): excerpt text mismatch: prev=%q curr=%q want=%q",
						check.stage, login, pe.Excerpt.Text, ce.Excerpt.Text, check.wantExcerptText)
				}
				wantHasBlockID := check.wantNodeKind == "block" || check.wantBlockID
				if (pe.Excerpt.BlockID != "") != wantHasBlockID || (ce.Excerpt.BlockID != "") != wantHasBlockID {
					t.Fatalf("%s (%s): excerpt block_id presence prev=%q curr=%q, want non-empty=%t",
						check.stage, login, pe.Excerpt.BlockID, ce.Excerpt.BlockID, wantHasBlockID)
				}
				if wantHasBlockID {
					ensureBlocks()
					pb, pok := prevBlocks[pe.Excerpt.BlockID]
					cb, cok := currBlocks[ce.Excerpt.BlockID]
					if !pok || !cok {
						t.Fatalf("%s (%s): excerpt minted block_id missing in own document blocks: prev=%q(ok=%t) curr=%q(ok=%t)",
							check.stage, login, pe.Excerpt.BlockID, pok, ce.Excerpt.BlockID, cok)
					}
					if pb.Position != cb.Position || pb.Text != cb.Text || pb.Text != wantBlockText {
						t.Fatalf("%s (%s): excerpt block mismatch: prev=(pos=%d text=%q) curr=(pos=%d text=%q) want=%q",
							check.stage, login, pb.Position, pb.Text, cb.Position, cb.Text, wantBlockText)
					}
				}
				verifyEdgeCreatedAtOnOwnDatabase(t, check.stage, prev.name, prev.database,
					check.prevDocID, check.targetKind, check.targetID, check.insertVersion, pe)
				verifyEdgeCreatedAtOnOwnDatabase(t, check.stage, curr.name, curr.database,
					check.currDocID, check.targetKind, check.targetID, check.insertVersion, ce)
			}
		}
	}, prev.database, curr.database)
}

type storedExcerptRow struct {
	BlockID *string
	Text    *string
	Version *int
}

func readStoredExcerptRow(t *testing.T, label string, database *store.Store, docID, targetKind, targetID string) (storedExcerptRow, bool) {
	t.Helper()
	var row storedExcerptRow
	err := database.Pool.QueryRow(context.Background(), `
		select excerpt_block_id, excerpt_text, excerpt_version from refs
		where from_kind = 'artifact' and from_id = $1 and to_kind = $2 and to_id = $3 and kind = 'mentions'
	`, docID, targetKind, targetID).Scan(&row.BlockID, &row.Text, &row.Version)
	if err == pgx.ErrNoRows {
		return storedExcerptRow{}, false
	}
	if err != nil {
		t.Fatalf("%s: read refs row (%s -> %s:%s): %v", label, docID, targetKind, targetID, err)
	}
	return row, true
}

// excerptRowOwed reports whether the mention of the issue targetID that docID writes is owed its
// excerpt: its stamp is null, as every build owes a row, or, where withOwed says the schema holds
// reference_excerpt_owed, its document is owed whole, its owed row above its freshness, as this
// build owes a version too large to cut, or an unrendered one, while no process of a build before
// that row serves the database (dispatch://INFRA-7808). It fails the test where the document
// writes no such mention.
func excerptRowOwed(t *testing.T, label string, database *store.Store, withOwed bool, docID, targetID string) bool {
	t.Helper()
	row, ok := readStoredExcerptRow(t, label, database, docID, "issue", targetID)
	if !ok {
		t.Fatalf("%s: %s writes no mention of %s", label, docID, targetID)
	}
	if row.Version == nil {
		return true
	}
	if !withOwed {
		return false
	}
	var owed bool
	if err := database.Pool.QueryRow(context.Background(), `
		select coalesce((select o.version from reference_excerpt_owed o where o.artifact_id = $1::uuid), 0)
		     > coalesce((select f.version from reference_excerpt_freshness f where f.artifact_id = $1::uuid), 0)
	`, docID).Scan(&owed); err != nil {
		t.Fatalf("%s: read whether %s is owed whole: %v", label, docID, err)
	}
	return owed
}

// previousDriftedExcerptsAtQuery is the drift query of the releases before the owed row
// (dispatch://INFRA-7790 at 9329b4b176af, as main before it): in id order and at most $1, the
// documents some of whose mentions are owed, through refs_excerpt_drift, less those waiting out a
// backoff of their latest version that is not due by $2 (the database's now() where null). It
// names no reference_excerpt_owed, which a database the previous build alone migrated lacks.
const previousDriftedExcerptsAtQuery = `
	select d.from_id,
	       (select coalesce(max(v.number), 0) from artifact_versions v where v.artifact_id = d.from_id::uuid),
	       exists (select 1 from reference_excerpt_backoff b where b.artifact_id = d.from_id::uuid)
	from (
		select distinct r.from_id from refs r
		where r.from_kind = 'artifact' and r.excerpt_version is null
		  and not exists (
			select 1 from reference_excerpt_backoff b
			where b.artifact_id = r.from_id::uuid and b.next_attempt_at > coalesce($2::timestamptz, now())
			  and b.version = (select coalesce(max(v.number), 0) from artifact_versions v where v.artifact_id = b.artifact_id)
		  )
		order by r.from_id
		limit $1
	) d
	order by d.from_id`

// driftedExcerptsOn is the drift of database at the database's now(), at most limit documents:
// refs.DriftedExcerptsAt where withOwed says the schema holds reference_excerpt_owed (migration
// 20261205112557), which lists the documents owed whole as well, and the releases before's query
// (previousDriftedExcerptsAtQuery) on a database whose schema holds no such table, which the
// previous build alone migrated.
func driftedExcerptsOn(t *testing.T, database *store.Store, withOwed bool, limit int) ([]refs.ExcerptDrift, error) {
	t.Helper()
	if withOwed {
		return refs.DriftedExcerptsAt(context.Background(), database.Pool, limit, nil)
	}
	rows, err := database.Pool.Query(context.Background(), previousDriftedExcerptsAtQuery, limit, nil)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[refs.ExcerptDrift])
}

func readDocumentBlockIndexVersion(t *testing.T, label string, database *store.Store, docID string) *int {
	t.Helper()
	var version *int
	if err := database.Pool.QueryRow(context.Background(),
		`select version from document_block_versions where artifact_id = $1::uuid`, docID).Scan(&version); err != nil {
		t.Fatalf("%s: read document_block_versions of %s: %v", label, docID, err)
	}
	return version
}

func readFreshnessVersion(t *testing.T, label string, database *store.Store, docID string) *int {
	t.Helper()
	var version int
	err := database.Pool.QueryRow(context.Background(),
		`select version from reference_excerpt_freshness where artifact_id = $1::uuid`, docID).Scan(&version)
	if err == pgx.ErrNoRows {
		return nil
	}
	if err != nil {
		t.Fatalf("%s: read reference_excerpt_freshness of %s: %v", label, docID, err)
	}
	return &version
}

func writeBackoffOneHour(t *testing.T, label string, database *store.Store, docID string, version int) {
	t.Helper()
	if _, err := database.Pool.Exec(context.Background(), `
		insert into reference_excerpt_backoff (artifact_id, version, attempts, next_attempt_at)
		values ($1::uuid, $2, 1, now() + interval '1 hour')
		on conflict (artifact_id) do update set
			version = excluded.version,
			attempts = excluded.attempts,
			next_attempt_at = excluded.next_attempt_at
	`, docID, version); err != nil {
		t.Fatalf("%s: write reference_excerpt_backoff for %s v%d: %v", label, docID, version, err)
	}
}

func clearBackoffAndNotify(t *testing.T, label string, database *store.Store, docID string) {
	t.Helper()
	ctx := context.Background()
	if err := refs.ClearExcerptBackoff(ctx, database.Pool, docID); err != nil {
		t.Fatalf("%s: %v", label, err)
	}
	if _, err := database.Pool.Exec(ctx, `select pg_notify($1, '')`, docs.ExcerptsOwedChannel); err != nil {
		t.Fatalf("%s: notify %s: %v", label, docs.ExcerptsOwedChannel, err)
	}
}

// owedMentionKeysByRefKey returns every null-stamped document mention as "<ref_key> <to_kind>:<to_id>",
// sorted, so two separate databases can be compared without comparing document UUIDs.
func owedMentionKeysByRefKey(t *testing.T, label string, database *store.Store) []string {
	t.Helper()
	rows, err := database.Pool.Query(context.Background(), `
		select a.ref_key || ' ' || r.to_kind || ':' || r.to_id
		from refs r
		join artifacts a on a.id = r.from_id::uuid
		where r.from_kind = 'artifact' and r.excerpt_version is null
		order by 1
	`)
	if err != nil {
		t.Fatalf("%s: list owed mentions: %v", label, err)
	}
	defer rows.Close()
	keys, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatalf("%s: scan owed mentions: %v", label, err)
	}
	return keys
}

func largeListTail(items int) string {
	var b strings.Builder
	for i := 1; i <= items; i++ {
		fmt.Fprintf(&b, "- item %d\n", i)
	}
	return b.String()
}

// TestEachBuildAloneAnswersTheReferencesRoutesAlike proves that the previous build and this build,
// each serving a database migrated by that build alone and taking the same writes in the same
// order under the same names, answer GET /api/v1/references (direction in) and
// GET /api/v2/references identically across every excerpt state for both a reader who sees all
// (alice) and one who may not see the citing document (bob):
//   - a target no document mentions;
//   - a recorded mention, a version changing no excerpt, and a version changing an excerpt;
//   - an upload of a version over 2,000 blocks before and after its drains (held by taking the
//     advisory leases of the reference-excerpts, block-index and forms drains);
//   - an edit of a document over 2,000 blocks through POST /api/v1/artifacts/{id}/edits;
//   - an unrendered upload (identical markdown replacement) before and after its drains;
//   - an owed mention inserted by rebuild-refs before and after its drains;
//   - a deleted target block (before deletion, unpinned 404 after deletion, pinned @v1 removed);
//   - a document behind its latest version: before restart (older text), after restart with
//     reconciliation held by reference_excerpt_backoff (document's name), and after clearing
//     backoff and waking reconciliation (new text).
//
// Negative control: if this build's write-on-change rule skipped writing a changed excerpt or
// failed to owe a stale document on restart (e.g., MarkStaleExcerpts leaving a freshness-behind
// row unmarked), the current build's answer diverges from the previous build's on the changed
// excerpt or the behind state's post-restart read.
func TestEachBuildAloneAnswersTheReferencesRoutesAlike(t *testing.T) {
	ctx := context.Background()
	prevBuild := openPreviousBuild(t)
	currBinary := cmdtest.Build(t, "envoy-dispatch")

	prev := newExcerptSide(t, "previous build ("+shortCommit(prevBuild.commit)+")",
		"solo previous "+prevBuild.dir, prevBuild.path("envoy-dispatch"), prevBuild.path("web"))
	curr := newExcerptSide(t, "current build", "solo current", currBinary, "")
	prev.start(t)
	curr.start(t)

	targetProject := uniqueProjectKey(t, "EXT")
	holderProject := uniqueProjectKey(t, "EXH")
	for _, side := range []*excerptSide{prev, curr} {
		side.process.createProject(t, targetProject, "Excerpt targets")
		side.process.createProject(t, holderProject, "Excerpt holders")
	}
	holderPrev := createExcerptIssue(t, prev.process, holderProject, "Citing documents holder")
	holderCurr := createExcerptIssue(t, curr.process, holderProject, "Citing documents holder")
	if holderPrev != holderCurr {
		t.Fatalf("holder issue key differs across databases: prev=%q curr=%q", holderPrev, holderCurr)
	}
	holderKey := holderPrev

	targetCount := 0
	newTarget := func(label string) string {
		t.Helper()
		targetCount++
		title := fmt.Sprintf("Target %d %s", targetCount, label)
		kp := createExcerptIssue(t, prev.process, targetProject, title)
		kc := createExcerptIssue(t, curr.process, targetProject, title)
		if kp != kc {
			t.Fatalf("target %q key differs across databases: prev=%q curr=%q", label, kp, kc)
		}
		return kp
	}

	// State 1: a target no document mentions (no edge).
	tUnmentioned := newTarget("unmentioned")
	compareAcrossSides(t, prev, curr, crossSideCheck{
		stage:      "unmentioned target",
		toRef:      "dispatch://" + tUnmentioned,
		targetKind: "issue",
		targetID:   tUnmentioned,
	})

	// State 2, 3, 4: recorded mention, version changing no excerpt, version changing excerpt.
	tSmall := newTarget("small")
	smallRef := "dispatch://" + tSmall
	smallText1 := "The plan lives in " + smallRef + " today."
	smallText3 := "The plan now lives in " + smallRef + " tomorrow."
	notesPrev := uploadExcerptDoc(t, prev.process, holderKey, "notes.md", "# Notes\n\n"+smallText1+"\n\nAn uncited paragraph.\n")
	notesCurr := uploadExcerptDoc(t, curr.process, holderKey, "notes.md", "# Notes\n\n"+smallText1+"\n\nAn uncited paragraph.\n")
	compareAcrossSides(t, prev, curr, crossSideCheck{
		stage:           "recorded mention (v1)",
		toRef:           smallRef,
		targetKind:      "issue",
		targetID:        tSmall,
		citingRefKey:    notesCurr.RefKey,
		prevDocID:       notesPrev.ID,
		currDocID:       notesCurr.ID,
		insertVersion:   1,
		wantNodeKind:    "block",
		wantExcerptText: smallText1,
	})

	// State 3: version that changes no excerpt.
	uploadExcerptDoc(t, prev.process, holderKey, "notes.md", "# Notes\n\n"+smallText1+"\n\nAnother uncited paragraph.\n")
	uploadExcerptDoc(t, curr.process, holderKey, "notes.md", "# Notes\n\n"+smallText1+"\n\nAnother uncited paragraph.\n")
	compareAcrossSides(t, prev, curr, crossSideCheck{
		stage:           "version changing no excerpt (v2)",
		toRef:           smallRef,
		targetKind:      "issue",
		targetID:        tSmall,
		citingRefKey:    notesCurr.RefKey,
		prevDocID:       notesPrev.ID,
		currDocID:       notesCurr.ID,
		insertVersion:   1,
		wantNodeKind:    "block",
		wantExcerptText: smallText1,
	})
	if row, ok := readStoredExcerptRow(t, curr.name, curr.database, notesCurr.ID, "issue", tSmall); !ok || row.Version == nil || *row.Version != 1 {
		t.Fatalf("current build notes.md v2 refs row = %+v (ok=%t), want unchanged stamp 1", row, ok)
	}
	if fresh := readFreshnessVersion(t, curr.name, curr.database, notesCurr.ID); fresh == nil || *fresh != 2 {
		t.Fatalf("current build notes.md v2 freshness = %v, want 2", fresh)
	}

	// State 4: version that changes the excerpt.
	uploadExcerptDoc(t, prev.process, holderKey, "notes.md", "# Notes\n\n"+smallText3+"\n\nAnother uncited paragraph.\n")
	uploadExcerptDoc(t, curr.process, holderKey, "notes.md", "# Notes\n\n"+smallText3+"\n\nAnother uncited paragraph.\n")
	compareAcrossSides(t, prev, curr, crossSideCheck{
		stage:           "version changing excerpt (v3)",
		toRef:           smallRef,
		targetKind:      "issue",
		targetID:        tSmall,
		citingRefKey:    notesCurr.RefKey,
		prevDocID:       notesPrev.ID,
		currDocID:       notesCurr.ID,
		insertVersion:   1,
		wantNodeKind:    "block",
		wantExcerptText: smallText3,
	})

	// State 5: an upload of a version over 2,000 blocks, before and after its drains.
	tLargeKeep := newTarget("large-keep")
	tLargeEdit := newTarget("large-edit")
	largeKeepRef := "dispatch://" + tLargeKeep
	largeEditRef := "dispatch://" + tLargeEdit
	largeKeepText := "Kept passage cites " + largeKeepRef + "."
	largeEditBefore := "Initial passage cites " + largeEditRef + "."
	largeEditAfter := "Edited passage cites " + largeEditRef + "."
	heavyMarkdown := "# Heavy\n\n" + largeKeepText + "\n\n" + largeEditBefore + "\n\n" + largeListTail(excerptItemsOverBlockBound)

	releasePrev := holdExcerptWorkerLeases(t, prev.name, prev.database, prev.process)
	releaseCurr := holdExcerptWorkerLeases(t, curr.name, curr.database, curr.process)
	heavyPrev := uploadExcerptDoc(t, prev.process, holderKey, "heavy.md", heavyMarkdown)
	heavyCurr := uploadExcerptDoc(t, curr.process, holderKey, "heavy.md", heavyMarkdown)
	for _, s := range []struct {
		side *excerptSide
		doc  uploadedExcerptDoc
	}{{prev, heavyPrev}, {curr, heavyCurr}} {
		if idx := readDocumentBlockIndexVersion(t, s.side.name, s.side.database, s.doc.ID); idx != nil {
			t.Fatalf("%s: large upload indexed at %d before drains, want nil", s.side.name, *idx)
		}
		for _, target := range []string{tLargeKeep, tLargeEdit} {
			if row, ok := readStoredExcerptRow(t, s.side.name, s.side.database, s.doc.ID, "issue", target); !ok || row.Version != nil {
				t.Fatalf("%s: large upload refs row for %s = %+v (ok=%t), want null stamp (owed)", s.side.name, target, row, ok)
			}
		}
	}
	compareAcrossSides(t, prev, curr, crossSideCheck{
		stage:           "large upload before drains (keep)",
		toRef:           largeKeepRef,
		targetKind:      "issue",
		targetID:        tLargeKeep,
		citingRefKey:    heavyCurr.RefKey,
		prevDocID:       heavyPrev.ID,
		currDocID:       heavyCurr.ID,
		insertVersion:   1,
		wantNodeKind:    "artifact",
		wantExcerptText: "heavy.md",
	})
	compareAcrossSides(t, prev, curr, crossSideCheck{
		stage:           "large upload before drains (edit)",
		toRef:           largeEditRef,
		targetKind:      "issue",
		targetID:        tLargeEdit,
		citingRefKey:    heavyCurr.RefKey,
		prevDocID:       heavyPrev.ID,
		currDocID:       heavyCurr.ID,
		insertVersion:   1,
		wantNodeKind:    "artifact",
		wantExcerptText: "heavy.md",
	})
	releasePrev()
	releaseCurr()
	waitForExcerptSettlement(t, prev.name, prev.database, []string{notesPrev.ID, heavyPrev.ID}, prev.process)
	waitForExcerptSettlement(t, curr.name, curr.database, []string{notesCurr.ID, heavyCurr.ID}, curr.process)
	compareAcrossSides(t, prev, curr, crossSideCheck{
		stage:           "large upload after drains (keep)",
		toRef:           largeKeepRef,
		targetKind:      "issue",
		targetID:        tLargeKeep,
		citingRefKey:    heavyCurr.RefKey,
		prevDocID:       heavyPrev.ID,
		currDocID:       heavyCurr.ID,
		insertVersion:   1,
		wantNodeKind:    "block",
		wantExcerptText: largeKeepText,
	})
	compareAcrossSides(t, prev, curr, crossSideCheck{
		stage:           "large upload after drains (edit)",
		toRef:           largeEditRef,
		targetKind:      "issue",
		targetID:        tLargeEdit,
		citingRefKey:    heavyCurr.RefKey,
		prevDocID:       heavyPrev.ID,
		currDocID:       heavyCurr.ID,
		insertVersion:   1,
		wantNodeKind:    "block",
		wantExcerptText: largeEditBefore,
	})

	// State 6: an edit of a document over 2,000 blocks through POST /api/v1/artifacts/{id}/edits.
	// Renders and records in its own request, owing nothing.
	largeEditOps := []map[string]any{{"op": "replace", "find": "Initial passage", "with": "Edited passage"}}
	editExcerptDoc(t, prev.process, heavyPrev.ID, largeEditOps, "Edit one cited paragraph of a large document")
	editExcerptDoc(t, curr.process, heavyCurr.ID, largeEditOps, "Edit one cited paragraph of a large document")
	for _, side := range []*excerptSide{prev, curr} {
		withOwed := hasTable(t, side.database, "reference_excerpt_owed")
		if drifted, err := driftedExcerptsOn(t, side.database, withOwed, 50); err != nil || len(drifted) != 0 {
			t.Fatalf("%s: DriftedExcerptsAt after large document edit = %+v (%v), want none", side.name, drifted, err)
		}
	}
	compareAcrossSides(t, prev, curr, crossSideCheck{
		stage:           "large document edit (unchanged target)",
		toRef:           largeKeepRef,
		targetKind:      "issue",
		targetID:        tLargeKeep,
		citingRefKey:    heavyCurr.RefKey,
		prevDocID:       heavyPrev.ID,
		currDocID:       heavyCurr.ID,
		insertVersion:   1,
		wantNodeKind:    "block",
		wantExcerptText: largeKeepText,
	})
	compareAcrossSides(t, prev, curr, crossSideCheck{
		stage:           "large document edit (edited target)",
		toRef:           largeEditRef,
		targetKind:      "issue",
		targetID:        tLargeEdit,
		citingRefKey:    heavyCurr.RefKey,
		prevDocID:       heavyPrev.ID,
		currDocID:       heavyCurr.ID,
		insertVersion:   1,
		wantNodeKind:    "block",
		wantExcerptText: largeEditAfter,
	})
	if row, ok := readStoredExcerptRow(t, curr.name, curr.database, heavyCurr.ID, "issue", tLargeKeep); !ok || row.Version == nil || *row.Version != 1 {
		t.Fatalf("current build large edit unchanged row = %+v (ok=%t), want stamp 1", row, ok)
	}
	if row, ok := readStoredExcerptRow(t, curr.name, curr.database, heavyCurr.ID, "issue", tLargeEdit); !ok || row.Version == nil || *row.Version != 2 {
		t.Fatalf("current build large edit changed row = %+v (ok=%t), want stamp 2", row, ok)
	}
	if fresh := readFreshnessVersion(t, curr.name, curr.database, heavyCurr.ID); fresh == nil || *fresh != 2 {
		t.Fatalf("current build large edit freshness = %v, want 2", fresh)
	}

	// State 7: an unrendered upload (identical markdown replacement), before and after its drains.
	tUnrendered := newTarget("unrendered")
	unrenderedRef := "dispatch://" + tUnrendered
	unrenderedText := "Unrendered line cites " + unrenderedRef + "."
	samePrev := uploadExcerptDoc(t, prev.process, holderKey, "same.md", "# Same\n\n"+unrenderedText+"\n")
	sameCurr := uploadExcerptDoc(t, curr.process, holderKey, "same.md", "# Same\n\n"+unrenderedText+"\n")
	var sameMarkdownPrev, sameMarkdownCurr string
	if err := prev.database.Pool.QueryRow(ctx,
		`select markdown from artifact_versions where artifact_id = $1::uuid and number = 1`, samePrev.ID).Scan(&sameMarkdownPrev); err != nil {
		t.Fatalf("%s: read stored v1 markdown of same.md: %v", prev.name, err)
	}
	if err := curr.database.Pool.QueryRow(ctx,
		`select markdown from artifact_versions where artifact_id = $1::uuid and number = 1`, sameCurr.ID).Scan(&sameMarkdownCurr); err != nil {
		t.Fatalf("%s: read stored v1 markdown of same.md: %v", curr.name, err)
	}
	releasePrev = holdExcerptWorkerLeases(t, prev.name, prev.database, prev.process)
	releaseCurr = holdExcerptWorkerLeases(t, curr.name, curr.database, curr.process)
	// Remove v1's block_refs while leases are held so the artifact mentions edge is visible before
	// drains (falling back to the document's name) and replaced by the block edge after drains.
	for _, s := range []struct {
		side *excerptSide
		doc  uploadedExcerptDoc
		md   string
	}{{prev, samePrev, sameMarkdownPrev}, {curr, sameCurr, sameMarkdownCurr}} {
		if _, err := s.side.database.Pool.Exec(ctx, `delete from block_refs where artifact_id = $1::uuid`, s.doc.ID); err != nil {
			t.Fatalf("%s: delete block_refs before unrendered upload: %v", s.side.name, err)
		}
		uploadExcerptDoc(t, s.side.process, holderKey, "same.md", s.md)
		if idx := readDocumentBlockIndexVersion(t, s.side.name, s.side.database, s.doc.ID); idx != nil {
			t.Fatalf("%s: unrendered upload indexed at %d before drains, want nil", s.side.name, *idx)
		}
		withOwed := hasTable(t, s.side.database, "reference_excerpt_owed")
		if !excerptRowOwed(t, s.side.name, s.side.database, withOwed, s.doc.ID, tUnrendered) {
			t.Fatalf("%s: unrendered upload left the mention of %s served, want it owed: a null stamp, or its document owed whole", s.side.name, tUnrendered)
		}
	}
	compareAcrossSides(t, prev, curr, crossSideCheck{
		stage:           "unrendered upload before drains",
		toRef:           unrenderedRef,
		targetKind:      "issue",
		targetID:        tUnrendered,
		citingRefKey:    sameCurr.RefKey,
		prevDocID:       samePrev.ID,
		currDocID:       sameCurr.ID,
		insertVersion:   1,
		wantNodeKind:    "artifact",
		wantExcerptText: "same.md",
	})
	releasePrev()
	releaseCurr()
	waitForExcerptSettlement(t, prev.name, prev.database, []string{notesPrev.ID, heavyPrev.ID, samePrev.ID}, prev.process)
	waitForExcerptSettlement(t, curr.name, curr.database, []string{notesCurr.ID, heavyCurr.ID, sameCurr.ID}, curr.process)
	compareAcrossSides(t, prev, curr, crossSideCheck{
		stage:           "unrendered upload after drains",
		toRef:           unrenderedRef,
		targetKind:      "issue",
		targetID:        tUnrendered,
		citingRefKey:    sameCurr.RefKey,
		prevDocID:       samePrev.ID,
		currDocID:       sameCurr.ID,
		insertVersion:   1,
		wantNodeKind:    "block",
		wantExcerptText: unrenderedText,
	})

	// State 8: an owed mention inserted by rebuild-refs, before and after its drains.
	futureKey := fmt.Sprintf("%s-%d", targetProject, targetCount+1)
	rebuiltRef := "dispatch://" + futureKey
	rebuiltText := "Track " + futureKey + " closely."
	rebuiltPrev := uploadExcerptDoc(t, prev.process, holderKey, "rebuilt.md", "# Rebuilt\n\n"+rebuiltText+"\n")
	rebuiltCurr := uploadExcerptDoc(t, curr.process, holderKey, "rebuilt.md", "# Rebuilt\n\n"+rebuiltText+"\n")
	for _, s := range []struct {
		side *excerptSide
		doc  uploadedExcerptDoc
	}{{prev, rebuiltPrev}, {curr, rebuiltCurr}} {
		if _, ok := readStoredExcerptRow(t, s.side.name, s.side.database, s.doc.ID, "issue", futureKey); ok {
			t.Fatalf("%s: mention of %s exists before issue creation", s.side.name, futureKey)
		}
	}
	releasePrev = holdExcerptWorkerLeases(t, prev.name, prev.database, prev.process)
	releaseCurr = holdExcerptWorkerLeases(t, curr.name, curr.database, curr.process)
	createdFuture := newTarget("rebuilt")
	if createdFuture != futureKey {
		t.Fatalf("created future target key = %q, want %q", createdFuture, futureKey)
	}
	t.Logf("previous rebuild-refs: %s", strings.TrimSpace(prev.rebuildRefs(t)))
	t.Logf("current rebuild-refs: %s", strings.TrimSpace(curr.rebuildRefs(t)))
	for _, s := range []struct {
		side *excerptSide
		doc  uploadedExcerptDoc
	}{{prev, rebuiltPrev}, {curr, rebuiltCurr}} {
		if row, ok := readStoredExcerptRow(t, s.side.name, s.side.database, s.doc.ID, "issue", futureKey); !ok || row.Version != nil {
			t.Fatalf("%s: after rebuild-refs, row for %s = %+v (ok=%t), want owed (null stamp)", s.side.name, futureKey, row, ok)
		}
	}
	compareAcrossSides(t, prev, curr, crossSideCheck{
		stage:           "rebuilt mention before drains",
		toRef:           rebuiltRef,
		targetKind:      "issue",
		targetID:        futureKey,
		citingRefKey:    rebuiltCurr.RefKey,
		prevDocID:       rebuiltPrev.ID,
		currDocID:       rebuiltCurr.ID,
		insertVersion:   0, // rebuilt mention's created_at is refs.created_at (rebuild transaction time)
		wantNodeKind:    "artifact",
		wantExcerptText: "rebuilt.md",
	})
	releasePrev()
	releaseCurr()
	waitForExcerptSettlement(t, prev.name, prev.database, []string{notesPrev.ID, heavyPrev.ID, samePrev.ID, rebuiltPrev.ID}, prev.process)
	waitForExcerptSettlement(t, curr.name, curr.database, []string{notesCurr.ID, heavyCurr.ID, sameCurr.ID, rebuiltCurr.ID}, curr.process)
	compareAcrossSides(t, prev, curr, crossSideCheck{
		stage:           "rebuilt mention after drains",
		toRef:           rebuiltRef,
		targetKind:      "issue",
		targetID:        futureKey,
		citingRefKey:    rebuiltCurr.RefKey,
		prevDocID:       rebuiltPrev.ID,
		currDocID:       rebuiltCurr.ID,
		insertVersion:   0,
		wantNodeKind:    "block",
		wantExcerptText: rebuiltText,
	})

	// State 9: a deleted target block. The target block carries an explicit id so both databases
	// take identical markdown and identical target references while each server still mints its
	// own id for the citing paragraph.
	citedMarkdown1 := "# Cited\n\n:::callout{#cited-passage kind=\"note\" title=\"\"}\nThe cited passage.\n:::\n\nKeep this passage.\n"
	citedPrev := uploadExcerptDoc(t, prev.process, holderKey, "cited.md", citedMarkdown1)
	citedCurr := uploadExcerptDoc(t, curr.process, holderKey, "cited.md", citedMarkdown1)
	if citedPrev.Slug != citedCurr.Slug || citedPrev.RefKey != citedCurr.RefKey {
		t.Fatalf("cited.md identity differs across databases: prev=(%q,%q) curr=(%q,%q)",
			citedPrev.Slug, citedPrev.RefKey, citedCurr.Slug, citedCurr.RefKey)
	}
	targetBlockRef := refs.BlockRef("dispatch://"+holderKey+"/artifact/"+citedCurr.Slug, "cited-passage")
	citingText := "Referencing " + targetBlockRef + " directly."
	citingPrev := uploadExcerptDoc(t, prev.process, holderKey, "citing.md", "# Citing\n\n"+citingText+"\n")
	citingCurr := uploadExcerptDoc(t, curr.process, holderKey, "citing.md", "# Citing\n\n"+citingText+"\n")
	compareAcrossSides(t, prev, curr, crossSideCheck{
		stage:           "target block before deletion",
		toRef:           targetBlockRef,
		targetKind:      "block",
		targetID:        citedCurr.RefKey + "#cited-passage",
		citingRefKey:    citingCurr.RefKey,
		prevDocID:       citingPrev.ID,
		currDocID:       citingCurr.ID,
		insertVersion:   1,
		wantNodeKind:    "block",
		wantExcerptText: citingText,
	})
	uploadExcerptDoc(t, prev.process, holderKey, "cited.md", "# Cited\n\nKeep this passage.\n")
	uploadExcerptDoc(t, curr.process, holderKey, "cited.md", "# Cited\n\nKeep this passage.\n")
	compareAcrossSides(t, prev, curr, crossSideCheck{
		stage:        "deleted target block (unpinned 404)",
		toRef:        targetBlockRef,
		targetKind:   "block",
		targetID:     citedCurr.RefKey + "#cited-passage",
		citingRefKey: citingCurr.RefKey,
		prevDocID:    citingPrev.ID,
		currDocID:    citingCurr.ID,
		wantStatus:   http.StatusNotFound,
	})
	compareAcrossSides(t, prev, curr, crossSideCheck{
		stage:        "deleted target block (pinned @v1 removed)",
		toRef:        targetBlockRef + "@v1",
		targetKind:   "block",
		targetID:     citedCurr.RefKey + "#cited-passage",
		citingRefKey: citingCurr.RefKey,
		prevDocID:    citingPrev.ID,
		currDocID:    citingCurr.ID,
		wantStatus:   http.StatusOK,
		wantPinState: "removed",
	})

	// State 10: a document behind its latest version, built on each database through its own edit
	// route and then rewound in one SQL transaction: block_refs deleted, the refs_forms_owed row
	// that delete queues deleted with it, the Decisions and store forms queue rows that second
	// delete relays deleted after it, the mention row set back to v1's cut and stamp, and
	// reference_excerpt_freshness set to 1 wherever that table exists.
	tBehind := newTarget("behind")
	behindRef := "dispatch://" + tBehind
	behindOld := "The older plan is " + behindRef + "."
	behindNew := "The newer plan is " + behindRef + "."
	behindPrev := uploadExcerptDoc(t, prev.process, holderKey, "behind.md", "# Behind\n\n"+behindOld+"\n")
	behindCurr := uploadExcerptDoc(t, curr.process, holderKey, "behind.md", "# Behind\n\n"+behindOld+"\n")

	behindV1RowPrev, okPrev := readStoredExcerptRow(t, prev.name, prev.database, behindPrev.ID, "issue", tBehind)
	behindV1RowCurr, okCurr := readStoredExcerptRow(t, curr.name, curr.database, behindCurr.ID, "issue", tBehind)
	if !okPrev || behindV1RowPrev.BlockID == nil || behindV1RowPrev.Text == nil || *behindV1RowPrev.Text != behindOld {
		t.Fatalf("%s: behind.md v1 row = %+v (ok=%t), want %q", prev.name, behindV1RowPrev, okPrev, behindOld)
	}
	if !okCurr || behindV1RowCurr.BlockID == nil || behindV1RowCurr.Text == nil || *behindV1RowCurr.Text != behindOld {
		t.Fatalf("%s: behind.md v1 row = %+v (ok=%t), want %q", curr.name, behindV1RowCurr, okCurr, behindOld)
	}

	behindOps := []map[string]any{{"op": "replace", "find": "older", "with": "newer"}}
	editExcerptDoc(t, prev.process, behindPrev.ID, behindOps, "Advance behind.md to version 2")
	editExcerptDoc(t, curr.process, behindCurr.ID, behindOps, "Advance behind.md to version 2")

	rewindBehind := func(side *excerptSide, docID string, v1Row storedExcerptRow) {
		t.Helper()
		// The owed queues this side's schema holds, in the order the rewind empties them. The
		// delete from refs_forms_owed relays its row into the Decisions and store forms queues
		// (migrations 20261126040100 and 20261206140100) at the end of its statement. Either
		// queue's drain (docs.drainFormsDocument) re-indexes the document at its latest version,
		// which writes back the block_refs this rewind deleted: the side whose drain ran first
		// would answer the mention from its block. So the relayed rows go too, each in a
		// statement of its own after the one that relayed them.
		var owedQueues []string
		for _, queue := range []string{
			"refs_forms_owed",
			// kept for one release: decisions-ref-repair
			"refs_decisions_forms_owed",
			// kept for one release: store-forms-ref-repair
			"refs_store_forms_owed",
		} {
			if hasTable(t, side.database, queue) {
				owedQueues = append(owedQueues, queue)
			}
		}
		hasFreshness := hasTable(t, side.database, "reference_excerpt_freshness")
		if err := pgx.BeginFunc(ctx, side.database.Pool, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `delete from block_refs where artifact_id = $1::uuid`, docID); err != nil {
				return err
			}
			for _, queue := range owedQueues {
				if _, err := tx.Exec(ctx, `delete from `+queue+` where kind = 'artifact' and id = $1::uuid`, docID); err != nil {
					return err
				}
			}
			if _, err := tx.Exec(ctx, `
				update refs set excerpt_block_id = $2, excerpt_text = $3, excerpt_version = 1
				where from_kind = 'artifact' and from_id = $1
			`, docID, *v1Row.BlockID, *v1Row.Text); err != nil {
				return err
			}
			if hasFreshness {
				if _, err := tx.Exec(ctx, `
					update reference_excerpt_freshness set version = 1 where artifact_id = $1::uuid
				`, docID); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("%s: rewind behind.md in one transaction: %v", side.name, err)
		}
		// Assert the rewound state before restart.
		row, ok := readStoredExcerptRow(t, side.name, side.database, docID, "issue", tBehind)
		if !ok || row.Version == nil || *row.Version != 1 {
			t.Fatalf("%s: behind.md rewound stamp = %+v (ok=%t), want 1 (< latest 2)", side.name, row, ok)
		}
		if hasFreshness {
			if fresh := readFreshnessVersion(t, side.name, side.database, docID); fresh == nil || *fresh != 1 {
				t.Fatalf("%s: behind.md rewound freshness = %v, want 1 (< latest 2)", side.name, fresh)
			}
		}
		var blockRefCount int
		if err := side.database.Pool.QueryRow(ctx, `select count(*) from block_refs where artifact_id = $1::uuid`, docID).Scan(&blockRefCount); err != nil || blockRefCount != 0 {
			t.Fatalf("%s: behind.md block_refs count = %d (%v), want 0", side.name, blockRefCount, err)
		}
		for _, queue := range owedQueues {
			var owedCount int
			if err := side.database.Pool.QueryRow(ctx, `select count(*) from `+queue+` where kind = 'artifact' and id = $1::uuid`, docID).Scan(&owedCount); err != nil || owedCount != 0 {
				t.Fatalf("%s: behind.md %s count = %d (%v), want 0", side.name, queue, owedCount, err)
			}
		}
	}
	rewindBehind(prev, behindPrev.ID, behindV1RowPrev)
	rewindBehind(curr, behindCurr.ID, behindV1RowCurr)

	// Before restart: both serve the older text on the artifact mentions edge.
	compareAcrossSides(t, prev, curr, crossSideCheck{
		stage:           "behind latest version before restart",
		toRef:           behindRef,
		targetKind:      "issue",
		targetID:        tBehind,
		citingRefKey:    behindCurr.RefKey,
		prevDocID:       behindPrev.ID,
		currDocID:       behindCurr.ID,
		insertVersion:   1,
		wantNodeKind:    "artifact",
		wantExcerptText: behindOld,
		wantBlockText:   behindNew,
		wantBlockID:     true,
	})

	// Stop both processes, insert a reference_excerpt_backoff row an hour away while no process
	// runs, then restart both so each first pass runs MarkStaleExcerpts while reconciliation stays
	// held: both serve the document's name.
	prev.stop(t)
	curr.stop(t)
	writeBackoffOneHour(t, prev.name, prev.database, behindPrev.ID, 2)
	writeBackoffOneHour(t, curr.name, curr.database, behindCurr.ID, 2)
	prev.start(t)
	curr.start(t)
	prev.process.awaitLog(t, excerptLeaseRan, "lease="+docs.ReferenceExcerptLease)
	curr.process.awaitLog(t, excerptLeaseRan, "lease="+docs.ReferenceExcerptLease)

	compareAcrossSides(t, prev, curr, crossSideCheck{
		stage:           "behind latest version after restart MarkStaleExcerpts (reconciliation held)",
		toRef:           behindRef,
		targetKind:      "issue",
		targetID:        tBehind,
		citingRefKey:    behindCurr.RefKey,
		prevDocID:       behindPrev.ID,
		currDocID:       behindCurr.ID,
		insertVersion:   1,
		wantNodeKind:    "artifact",
		wantExcerptText: "behind.md",
	})

	// Delete the backoff rows and wake each reconciliation; once each records, both serve the new
	// text on the artifact mentions edge.
	clearBackoffAndNotify(t, prev.name, prev.database, behindPrev.ID)
	clearBackoffAndNotify(t, curr.name, curr.database, behindCurr.ID)
	waitForExcerptSettlement(t, prev.name, prev.database, nil, prev.process)
	waitForExcerptSettlement(t, curr.name, curr.database, nil, curr.process)

	compareAcrossSides(t, prev, curr, crossSideCheck{
		stage:           "behind latest version after reconciliation",
		toRef:           behindRef,
		targetKind:      "issue",
		targetID:        tBehind,
		citingRefKey:    behindCurr.RefKey,
		prevDocID:       behindPrev.ID,
		currDocID:       behindCurr.ID,
		insertVersion:   1,
		wantNodeKind:    "artifact",
		wantExcerptText: behindNew,
		wantBlockID:     true,
	})
}

// compareBothBuildsOnShared reads GET /api/v1/references and GET /api/v2/references through both
// prev and curr on their one shared database for every target in targets, for both alice (sees
// all) and bob (may not see citingRefKey), requiring byte-equal logical answers from both builds.
// When wantCuts is non-nil (settled state), it also asserts that every stamped mention row of
// docID on the shared database holds the latest cut.
func compareBothBuildsOnShared(
	t *testing.T, stage string, database *store.Store,
	prev, curr *dispatchProcess, prevName, currName string,
	citingRefKey, docID string, targets []string, wantCuts map[string]string,
) {
	t.Helper()
	withHiddenDocuments(t, citingRefKey, func() {
		for _, target := range targets {
			query := url.Values{"to": {"dispatch://" + target}, "kind": {"mentions"}}
			for _, login := range []string{dispatchTestLogin, excerptHiddenReader} {
				prevAns := readBothReferencesRoutes(t, stage+" / "+prevName+" / "+target, prev, login, query)
				currAns := readBothReferencesRoutes(t, stage+" / "+currName+" / "+target, curr, login, query)
				if prevAns.Status != currAns.Status || prevAns.Status != http.StatusOK {
					t.Fatalf("%s (%s %s): status prev=%d curr=%d, want 200",
						stage, target, login, prevAns.Status, currAns.Status)
				}
				if len(prevAns.Edges) != len(currAns.Edges) {
					t.Fatalf("%s (%s %s): edge count prev=%d curr=%d\nprev=%#v\ncurr=%#v",
						stage, target, login, len(prevAns.Edges), len(currAns.Edges), prevAns.Edges, currAns.Edges)
				}
				if login == excerptHiddenReader {
					if len(prevAns.Edges) != 0 {
						t.Fatalf("%s (%s %s): hidden reader saw %#v, want none", stage, target, login, prevAns.Edges)
					}
					continue
				}
				if len(prevAns.Edges) != 1 {
					t.Fatalf("%s (%s %s): edges = %#v, want 1", stage, target, login, prevAns.Edges)
				}
				pe, ce := prevAns.Edges[0], currAns.Edges[0]
				if pe.Kind != ce.Kind || pe.Direction != ce.Direction ||
					pe.Node.Kind != ce.Node.Kind || pe.Node.ID != ce.Node.ID ||
					pe.Node.BlockID != ce.Node.BlockID || pe.Node.Ref != ce.Node.Ref ||
					pe.Node.Document != ce.Node.Document || !pe.CreatedAt.Equal(ce.CreatedAt) ||
					!sameGraphExcerpt(pe.Excerpt, ce.Excerpt) {
					t.Fatalf("%s (%s %s): builds differ on shared database:\nprev=%#v\ncurr=%#v",
						stage, target, login, pe, ce)
				}
				if wantCuts != nil {
					if wantText, ok := wantCuts[target]; ok {
						if pe.Excerpt == nil || pe.Excerpt.Text != wantText {
							t.Fatalf("%s (%s): served excerpt = %#v, want %q", stage, target, pe.Excerpt, wantText)
						}
					}
				}
			}
		}
	}, database)

	if wantCuts == nil {
		return
	}
	// Verify every stamped mention row of docID holds the latest cut.
	rows, err := database.Pool.Query(context.Background(), `
		select to_kind, to_id, excerpt_block_id, excerpt_text, excerpt_version
		from refs where from_kind = 'artifact' and from_id = $1 and excerpt_version is not null
	`, docID)
	if err != nil {
		t.Fatalf("%s: read stamped mention rows of %s: %v", stage, docID, err)
	}
	defer rows.Close()
	_, blocksByText := readDocumentBlocks(t, curr, docID)
	seen := 0
	for rows.Next() {
		var toKind, toID string
		var blockID, text *string
		var version int
		if err := rows.Scan(&toKind, &toID, &blockID, &text, &version); err != nil {
			t.Fatalf("%s: scan stamped mention row: %v", stage, err)
		}
		wantText, known := wantCuts[toID]
		if !known {
			continue
		}
		seen++
		if text == nil || *text != wantText {
			t.Fatalf("%s: stamped row (%s:%s v%d) excerpt_text = %v, want latest cut %q",
				stage, toKind, toID, version, text, wantText)
		}
		wantBlock, ok := blocksByText[wantText]
		if !ok {
			t.Fatalf("%s: live blocks of %s missing %q", stage, docID, wantText)
		}
		if blockID == nil || *blockID != wantBlock.ID {
			t.Fatalf("%s: stamped row (%s:%s v%d) excerpt_block_id = %v, want %q",
				stage, toKind, toID, version, blockID, wantBlock.ID)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("%s: iterate stamped mention rows: %v", stage, err)
	}
	if seen != len(wantCuts) {
		t.Fatalf("%s: found %d stamped mention rows for %s, want %d", stage, seen, docID, len(wantCuts))
	}
}

// TestTwoBuildsAnswerAlikeAfterEachCommitOfTheRoll proves that the previous build and this build
// serving one database answer GET /api/v1/references and GET /api/v2/references alike after every
// commit of a rolling deploy, across a restart of the previous build, and after a rollback:
//   - both builds take turns writing versions of the same document: edits of uncited and cited
//     blocks, an upload over 2,000 blocks (read before and after its drains under held worker
//     leases), edits of that large document, and an unrendered upload (before and after drains);
//   - this build writes a rendered version that changes no excerpt (rows keep older stamps while
//     freshness advances), then both processes stop, a reference_excerpt_backoff row is written an
//     hour away, the previous build restarts and runs its first excerpt pass, and this build
//     starts and runs its first pass; whether the previous binary owes those rows is decided by
//     probing to_regclass('reference_excerpt_freshness') on the rollback twin database that the
//     previous binary alone migrated (false for an older release, true in the merge group's
//     same-build pairing);
//   - after clearing the backoff and waking reconciliation, both builds serve the latest excerpts;
//   - on rollback (this build stopped), the previous build alone writes a version changing one
//     excerpt and then a version changing none; after each drain, both routes and the owed mention
//     keys equal those of the twin database that the previous build alone served and that took the
//     same writes in the same order (with its restarted process's first pass run too).
//
// Negative control: if this build's write-on-change rule left a stale cut on an older-stamped row
// (breaking invariant I) or if a rollback left residual owed rows or differing excerpts relative
// to the previous-only twin, either the shared-database reads or the rollback comparison fails.
func TestTwoBuildsAnswerAlikeAfterEachCommitOfTheRoll(t *testing.T) {
	ctx := context.Background()
	builds := newTwoBuilds(t)

	// Make the rollback twin at the start of the test: migrated and served by the previous binary
	// alone, which also decides directly from the binary itself whether it holds
	// reference_excerpt_freshness (distinguishing a previous release from the merge group's
	// same-build pairing in any test order).
	twin := newExcerptSide(t, "rollback twin ("+shortCommit(builds.build.commit)+")",
		"solo previous "+builds.build.dir, builds.build.path("envoy-dispatch"), builds.build.path("web"))
	prevHasFreshness := hasTable(t, twin.database, "reference_excerpt_freshness")
	t.Logf("previous build (%s) migrated reference_excerpt_freshness = %t", shortCommit(builds.build.commit), prevHasFreshness)

	prev := builds.startPrevious(t, referenceEnv())
	curr := builds.startCurrent(t, referenceEnv())
	twin.start(t)

	targetProject := uniqueProjectKey(t, "RLT")
	holderProject := uniqueProjectKey(t, "RLH")
	prev.createProject(t, targetProject, "Roll excerpt targets")
	prev.createProject(t, holderProject, "Roll excerpt holders")
	twin.process.createProject(t, targetProject, "Roll excerpt targets")
	twin.process.createProject(t, holderProject, "Roll excerpt holders")

	holderShared := createExcerptIssue(t, prev, holderProject, "Roll document holder")
	holderTwin := createExcerptIssue(t, twin.process, holderProject, "Roll document holder")
	if holderShared != holderTwin {
		t.Fatalf("holder issue key differs: shared=%q twin=%q", holderShared, holderTwin)
	}
	holderKey := holderShared

	newTarget := func(label string) string {
		t.Helper()
		ks := createExcerptIssue(t, prev, targetProject, "Roll target "+label)
		kt := createExcerptIssue(t, twin.process, targetProject, "Roll target "+label)
		if ks != kt {
			t.Fatalf("target %q key differs: shared=%q twin=%q", label, ks, kt)
		}
		return ks
	}
	tKeep := newTarget("keep")
	tEdit := newTarget("edit")
	tSecond := newTarget("second")
	keepRef := "dispatch://" + tKeep
	editRef := "dispatch://" + tEdit
	secondRef := "dispatch://" + tSecond

	keepText := "Keep " + keepRef + " steady."
	editV1 := "Edit " + editRef + " version one."
	editV3 := "Edit " + editRef + " version three."
	editV4 := "Edit " + editRef + " version four."
	editV5 := "Edit " + editRef + " version five."
	editV6 := "Edit " + editRef + " version six."
	editV7 := "Edit " + editRef + " version seven."
	editV10 := "Edit " + editRef + " version ten."
	// The second target's sentence holds no "version five.", so the quote v6 replaces is the edit
	// target's alone.
	secondV5 := "Second " + secondRef + " added in version 5."

	// v1: initial upload by previous build.
	v1MD := "# Roll\n\n" + keepText + "\n\n" + editV1 + "\n\nUncited paragraph alpha.\n"
	rollDoc := uploadExcerptDoc(t, prev, holderKey, "roll.md", v1MD)
	twinDoc := uploadExcerptDoc(t, twin.process, holderKey, "roll.md", v1MD)
	compareBothBuildsOnShared(t, "v1 upload by previous", builds.database, prev, curr,
		builds.previousName(), builds.currentName(), rollDoc.RefKey, rollDoc.ID,
		[]string{tKeep, tEdit}, map[string]string{tKeep: keepText, tEdit: editV1})

	// v2: edit of an uncited block by this build.
	v2Ops := []map[string]any{{"op": "replace", "find": "Uncited paragraph alpha.", "with": "Uncited paragraph beta."}}
	editExcerptDoc(t, curr, rollDoc.ID, v2Ops, "Edit uncited block on current")
	editExcerptDoc(t, twin.process, twinDoc.ID, v2Ops, "Edit uncited block on current")
	compareBothBuildsOnShared(t, "v2 uncited edit by current", builds.database, prev, curr,
		builds.previousName(), builds.currentName(), rollDoc.RefKey, rollDoc.ID,
		[]string{tKeep, tEdit}, map[string]string{tKeep: keepText, tEdit: editV1})

	// v3: edit of a cited block by previous build.
	v3Ops := []map[string]any{{"op": "replace", "find": "version one.", "with": "version three."}}
	editExcerptDoc(t, prev, rollDoc.ID, v3Ops, "Edit cited block on previous")
	editExcerptDoc(t, twin.process, twinDoc.ID, v3Ops, "Edit cited block on previous")
	compareBothBuildsOnShared(t, "v3 cited edit by previous", builds.database, prev, curr,
		builds.previousName(), builds.currentName(), rollDoc.RefKey, rollDoc.ID,
		[]string{tKeep, tEdit}, map[string]string{tKeep: keepText, tEdit: editV3})

	// v4: edit of a cited block by this build.
	v4Ops := []map[string]any{{"op": "replace", "find": "version three.", "with": "version four."}}
	editExcerptDoc(t, curr, rollDoc.ID, v4Ops, "Edit cited block on current")
	editExcerptDoc(t, twin.process, twinDoc.ID, v4Ops, "Edit cited block on current")
	compareBothBuildsOnShared(t, "v4 cited edit by current", builds.database, prev, curr,
		builds.previousName(), builds.currentName(), rollDoc.RefKey, rollDoc.ID,
		[]string{tKeep, tEdit}, map[string]string{tKeep: keepText, tEdit: editV4})

	// v5: upload of a version over 2,000 blocks by this build; read before and after drains.
	v5MD := "# Roll\n\n" + keepText + "\n\n" + editV5 + "\n\n" + secondV5 + "\n\nUncited large marker five.\n\n" + largeListTail(excerptItemsOverBlockBound)
	releaseShared := holdExcerptWorkerLeases(t, "shared database", builds.database, prev, curr)
	uploadExcerptDoc(t, curr, holderKey, "roll.md", v5MD)
	uploadExcerptDoc(t, twin.process, holderKey, "roll.md", v5MD)
	if idx := readDocumentBlockIndexVersion(t, "shared database", builds.database, rollDoc.ID); idx != nil {
		t.Fatalf("v5 large upload indexed at %d before drains, want nil", *idx)
	}
	sharedWithOwed := hasTable(t, builds.database, "reference_excerpt_owed")
	for _, target := range []string{tKeep, tEdit, tSecond} {
		if !excerptRowOwed(t, "shared database", builds.database, sharedWithOwed, rollDoc.ID, target) {
			t.Fatalf("v5 large upload left the mention of %s served, want it owed: a null stamp, or its document owed whole", target)
		}
	}
	// Before drains, tSecond has no block_refs yet so both builds answer its artifact mentions
	// edge with the document's name; all three targets answer identically across both builds.
	compareBothBuildsOnShared(t, "v5 large upload before drains", builds.database, prev, curr,
		builds.previousName(), builds.currentName(), rollDoc.RefKey, rollDoc.ID,
		[]string{tKeep, tEdit, tSecond}, nil)
	beforeSecond := readBothReferencesRoutes(t, "v5 before drains tSecond", curr, dispatchTestLogin,
		url.Values{"to": {secondRef}, "kind": {"mentions"}})
	if len(beforeSecond.Edges) != 1 || beforeSecond.Edges[0].Node.Kind != "artifact" ||
		beforeSecond.Edges[0].Excerpt == nil || beforeSecond.Edges[0].Excerpt.Text != "roll.md" {
		t.Fatalf("v5 large upload before drains tSecond = %#v, want artifact edge with document name roll.md", beforeSecond.Edges)
	}
	releaseShared()
	waitForExcerptSettlement(t, "shared database", builds.database, []string{rollDoc.ID}, prev, curr)
	waitForExcerptSettlement(t, twin.name, twin.database, []string{twinDoc.ID}, twin.process)
	compareBothBuildsOnShared(t, "v5 large upload after drains", builds.database, prev, curr,
		builds.previousName(), builds.currentName(), rollDoc.RefKey, rollDoc.ID,
		[]string{tKeep, tEdit, tSecond}, map[string]string{tKeep: keepText, tEdit: editV5, tSecond: secondV5})

	// v6 and v7: edits of the large document (> 2,000 blocks) in turn by previous and current
	// builds; each renders and records in its own request, owing nothing.
	v6Ops := []map[string]any{{"op": "replace", "find": "version five.", "with": "version six."}}
	editExcerptDoc(t, prev, rollDoc.ID, v6Ops, "Edit large document on previous")
	editExcerptDoc(t, twin.process, twinDoc.ID, v6Ops, "Edit large document on previous")
	if drifted, err := refs.DriftedExcerptsAt(ctx, builds.database.Pool, 50, nil); err != nil || len(drifted) != 0 {
		t.Fatalf("shared database DriftedExcerptsAt after v6 large edit = %+v (%v), want none", drifted, err)
	}
	compareBothBuildsOnShared(t, "v6 large edit by previous", builds.database, prev, curr,
		builds.previousName(), builds.currentName(), rollDoc.RefKey, rollDoc.ID,
		[]string{tKeep, tEdit, tSecond}, map[string]string{tKeep: keepText, tEdit: editV6, tSecond: secondV5})

	v7Ops := []map[string]any{{"op": "replace", "find": "version six.", "with": "version seven."}}
	editExcerptDoc(t, curr, rollDoc.ID, v7Ops, "Edit large document on current")
	editExcerptDoc(t, twin.process, twinDoc.ID, v7Ops, "Edit large document on current")
	if drifted, err := refs.DriftedExcerptsAt(ctx, builds.database.Pool, 50, nil); err != nil || len(drifted) != 0 {
		t.Fatalf("shared database DriftedExcerptsAt after v7 large edit = %+v (%v), want none", drifted, err)
	}
	compareBothBuildsOnShared(t, "v7 large edit by current", builds.database, prev, curr,
		builds.previousName(), builds.currentName(), rollDoc.RefKey, rollDoc.ID,
		[]string{tKeep, tEdit, tSecond}, map[string]string{tKeep: keepText, tEdit: editV7, tSecond: secondV5})

	// v8: unrendered upload (identical markdown replacement) by this build, before and after drains.
	var v7MDShared, v7MDTwin string
	if err := builds.database.Pool.QueryRow(ctx,
		`select markdown from artifact_versions where artifact_id = $1::uuid and number = 7`, rollDoc.ID).Scan(&v7MDShared); err != nil {
		t.Fatalf("read stored v7 markdown on shared database: %v", err)
	}
	if err := twin.database.Pool.QueryRow(ctx,
		`select markdown from artifact_versions where artifact_id = $1::uuid and number = 7`, twinDoc.ID).Scan(&v7MDTwin); err != nil {
		t.Fatalf("read stored v7 markdown on twin database: %v", err)
	}
	releaseShared = holdExcerptWorkerLeases(t, "shared database", builds.database, prev, curr)
	uploadExcerptDoc(t, curr, holderKey, "roll.md", v7MDShared)
	uploadExcerptDoc(t, twin.process, holderKey, "roll.md", v7MDTwin)
	if idx := readDocumentBlockIndexVersion(t, "shared database", builds.database, rollDoc.ID); idx != nil {
		t.Fatalf("v8 unrendered upload indexed at %d before drains, want nil", *idx)
	}
	for _, target := range []string{tKeep, tEdit, tSecond} {
		if !excerptRowOwed(t, "shared database", builds.database, sharedWithOwed, rollDoc.ID, target) {
			t.Fatalf("v8 unrendered upload left the mention of %s served, want it owed: a null stamp, or its document owed whole", target)
		}
	}
	compareBothBuildsOnShared(t, "v8 unrendered upload before drains", builds.database, prev, curr,
		builds.previousName(), builds.currentName(), rollDoc.RefKey, rollDoc.ID,
		[]string{tKeep, tEdit, tSecond}, nil)
	releaseShared()
	waitForExcerptSettlement(t, "shared database", builds.database, []string{rollDoc.ID}, prev, curr)
	waitForExcerptSettlement(t, twin.name, twin.database, []string{twinDoc.ID}, twin.process)
	compareBothBuildsOnShared(t, "v8 unrendered upload after drains", builds.database, prev, curr,
		builds.previousName(), builds.currentName(), rollDoc.RefKey, rollDoc.ID,
		[]string{tKeep, tEdit, tSecond}, map[string]string{tKeep: keepText, tEdit: editV7, tSecond: secondV5})

	// v9: this build writes one rendered version that changes no excerpt, so every mention row
	// keeps its older stamp (8) while reference_excerpt_freshness advances to 9.
	v9Ops := []map[string]any{{"op": "replace", "find": "Uncited large marker five.", "with": "Uncited large marker nine."}}
	v9Num := editExcerptDoc(t, curr, rollDoc.ID, v9Ops, "Uncited edit leaving older stamps")
	v9TwinNum := editExcerptDoc(t, twin.process, twinDoc.ID, v9Ops, "Uncited edit leaving older stamps")
	if v9Num != 9 || v9TwinNum != 9 {
		t.Fatalf("v9 version numbers shared=%d twin=%d, want 9", v9Num, v9TwinNum)
	}
	for _, target := range []string{tKeep, tEdit, tSecond} {
		row, ok := readStoredExcerptRow(t, "shared database", builds.database, rollDoc.ID, "issue", target)
		if !ok || row.Version == nil || *row.Version >= v9Num {
			t.Fatalf("after v9 uncited edit on current, %s row = %+v (ok=%t), want stamp < %d", target, row, ok, v9Num)
		}
	}
	if fresh := readFreshnessVersion(t, "shared database", builds.database, rollDoc.ID); fresh == nil || *fresh != v9Num {
		t.Fatalf("after v9 uncited edit on current, freshness = %v, want %d", fresh, v9Num)
	}
	compareBothBuildsOnShared(t, "v9 rendered version changing no excerpt", builds.database, prev, curr,
		builds.previousName(), builds.currentName(), rollDoc.RefKey, rollDoc.ID,
		[]string{tKeep, tEdit, tSecond}, map[string]string{tKeep: keepText, tEdit: editV7, tSecond: secondV5})

	// Restart of the previous build's process: stop both processes on the shared database, write a
	// reference_excerpt_backoff row of version 9 an hour away (so reconciliation is held without
	// blocking MarkStaleExcerpts), start the previous build and wait for its first excerpt pass,
	// then start this build and wait for its first pass. Also restart the twin's previous-build
	// process and wait for its first pass so both sides have run a restarted pass before rollback.
	stop(t, prev)
	stop(t, curr)
	twin.stop(t)
	twin.start(t)
	twin.process.awaitLog(t, excerptLeaseRan, "lease="+docs.ReferenceExcerptLease)

	writeBackoffOneHour(t, "shared database", builds.database, rollDoc.ID, v9Num)
	prev = builds.startPrevious(t, referenceEnv())
	prev.awaitLog(t, excerptLeaseRan, "lease="+docs.ReferenceExcerptLease)
	curr = builds.startCurrent(t, referenceEnv())
	curr.awaitLog(t, excerptLeaseRan, "lease="+docs.ReferenceExcerptLease)

	gotOwed := owedMentionKeysByRefKey(t, "shared database after restart", builds.database)
	var wantOwed []string
	if !prevHasFreshness {
		wantOwed = []string{
			rollDoc.RefKey + " issue:" + tKeep,
			rollDoc.RefKey + " issue:" + tEdit,
			rollDoc.RefKey + " issue:" + tSecond,
		}
		slices.Sort(wantOwed)
	}
	if !slices.Equal(gotOwed, wantOwed) {
		t.Fatalf("after previous build restart (prevHasFreshness=%t), owed mentions = %v, want %v",
			prevHasFreshness, gotOwed, wantOwed)
	}
	compareBothBuildsOnShared(t, "after previous build restart while backoff holds reconciliation",
		builds.database, prev, curr, builds.previousName(), builds.currentName(),
		rollDoc.RefKey, rollDoc.ID, []string{tKeep, tEdit, tSecond}, nil)

	// Delete the backoff row, notify dispatch_excerpts_owed, and once drift lists no document read
	// both routes through both builds again: both answer the latest excerpts.
	clearBackoffAndNotify(t, "shared database", builds.database, rollDoc.ID)
	waitForExcerptSettlement(t, "shared database", builds.database, nil, prev, curr)
	compareBothBuildsOnShared(t, "after previous build restart reconciliation settled",
		builds.database, prev, curr, builds.previousName(), builds.currentName(),
		rollDoc.RefKey, rollDoc.ID, []string{tKeep, tEdit, tSecond},
		map[string]string{tKeep: keepText, tEdit: editV7, tSecond: secondV5})

	// Rollback: stop this build's process; the previous build alone writes a version changing one
	// excerpt (v10) and then a version changing none (v11), draining each, and after each drain
	// both routes and the owed mention keys equal the twin database's (compared across databases as
	// TestEachBuildAloneAnswersTheReferencesRoutesAlike compares them, never comparing created_at
	// across databases).
	stop(t, curr)
	rolledBack := &excerptSide{
		name:        "rolled-back " + builds.previousName(),
		database:    builds.database,
		databaseURL: builds.databaseURL(t),
		nats:        builds.nats,
		binary:      builds.build.path("envoy-dispatch"),
		webDist:     builds.build.path("web"),
		process:     prev,
	}

	compareRollbackAgainstTwin := func(stage string, wantCuts map[string]string) {
		t.Helper()
		waitForExcerptSettlement(t, rolledBack.name, rolledBack.database, []string{rollDoc.ID}, rolledBack.process)
		waitForExcerptSettlement(t, twin.name, twin.database, []string{twinDoc.ID}, twin.process)
		for _, target := range []string{tKeep, tEdit, tSecond} {
			insertVer := 1
			if target == tSecond {
				insertVer = 5
			}
			compareAcrossSides(t, rolledBack, twin, crossSideCheck{
				stage:           stage + " (" + target + ")",
				toRef:           "dispatch://" + target,
				targetKind:      "issue",
				targetID:        target,
				citingRefKey:    rollDoc.RefKey,
				prevDocID:       rollDoc.ID,
				currDocID:       twinDoc.ID,
				insertVersion:   insertVer,
				wantNodeKind:    "block",
				wantExcerptText: wantCuts[target],
			})
		}
		rolledOwed := owedMentionKeysByRefKey(t, rolledBack.name, rolledBack.database)
		twinOwed := owedMentionKeysByRefKey(t, twin.name, twin.database)
		if !slices.Equal(rolledOwed, twinOwed) {
			t.Fatalf("%s: owed mention keys differ: rolled-back=%v twin=%v", stage, rolledOwed, twinOwed)
		}
	}

	v10Ops := []map[string]any{{"op": "replace", "find": "version seven.", "with": "version ten."}}
	editExcerptDoc(t, prev, rollDoc.ID, v10Ops, "Rollback edit changing one excerpt")
	editExcerptDoc(t, twin.process, twinDoc.ID, v10Ops, "Rollback edit changing one excerpt")
	compareRollbackAgainstTwin("rollback v10 changing one excerpt",
		map[string]string{tKeep: keepText, tEdit: editV10, tSecond: secondV5})

	v11Ops := []map[string]any{{"op": "replace", "find": "Uncited large marker nine.", "with": "Uncited large marker eleven."}}
	editExcerptDoc(t, prev, rollDoc.ID, v11Ops, "Rollback edit changing no excerpt")
	editExcerptDoc(t, twin.process, twinDoc.ID, v11Ops, "Rollback edit changing no excerpt")
	compareRollbackAgainstTwin("rollback v11 changing no excerpt",
		map[string]string{tKeep: keepText, tEdit: editV10, tSecond: secondV5})
}

// TestTheRolledBackBuildAnswersAlikeForADocumentThisBuildAloneOwedWhole proves the rollback half
// of dispatch://INFRA-7808 R3, that after a rollback to the previous build every read of excerpts
// answers as that build answers, for a document this build owed whole in its owed row alone. In
// TestTwoBuildsAnswerAlikeAfterEachCommitOfTheRoll the previous build's process is live at every
// write, so a version that owes its document always sets its mention rows null as well
// (processes.ExcerptsOwedByRow, refs.ClearExcerpts); here this build serves the shared database
// alone, so that roll gate is off and the owed row (reference_excerpt_owed) is all such a version
// writes. A twin database the previous build migrated and serves alone takes the same writes in
// the same order:
//   - a document's version 1, rendered, cites two targets, so each mention row is stamped 1. Its
//     block_refs are deleted under held drains, as the unrendered state of
//     TestEachBuildAloneAnswersTheReferencesRoutesAlike deletes them, so the routes list each
//     mention's artifact edge, which serves the mention's stored excerpt or the document's name.
//     Version 2, an upload over 2,000 blocks, changes one cited paragraph and cites a third
//     target, and version 3 is an unrendered upload of version 2's markdown;
//   - on the shared database the document is owed whole: the two older mention rows keep their
//     stamps, the third is null, as every build inserts a mention, and the owed row is above the
//     freshness (excerptRowOwed), while this build's routes answer the document's name for each
//     mention, as the previous build answers on the twin before its drains;
//   - with the block-index and forms drains still held, and a reference_excerpt_backoff row
//     an hour away holding the reconciliation, this build's process stops and leaves the
//     registry, and the previous build starts on the shared database and runs its first excerpt
//     pass. A previous build that reads no owed row (its schema, probed on the twin, holds no
//     reference_excerpt_owed) has then owed every stamped row by row (a null stamp), its
//     MarkStaleExcerpts finding the document's freshness below its latest version; one that
//     reads it, the same-build pairing, leaves them stamped and the document owed whole. Either
//     way its routes answer the document's name for each mention, as on the twin, and the owed
//     mention keys equal the twin's;
//   - once the backoff row is deleted and every drain released, each database settles, its drift
//     read as the build serving it reads it (waitForExcerptSettlementAs); the routes answer the
//     latest version's cut of each mention as on the twin, and the owed mention keys equal the
//     twin's.
//
// Negative control: were the previous build's first pass not to owe the stamped rows, the shared
// database would keep serving their excerpts of version 1 after the rollback, the edit target's
// older paragraph among them, where the twin answers the document's name: the null-stamp check and
// the comparison with the twin both fail. Were this build to set the rows null with the gate off,
// the stamps read before the rollback would be null, and that check fails.
func TestTheRolledBackBuildAnswersAlikeForADocumentThisBuildAloneOwedWhole(t *testing.T) {
	ctx := context.Background()
	builds := newTwoBuilds(t)

	// The twin, migrated and served by the previous binary alone. Its schema says whether that
	// build reads the owed row: a release before migration 20261205112557 holds no
	// reference_excerpt_owed, and the same-build pairing does.
	twin := newExcerptSide(t, "rollback twin ("+shortCommit(builds.build.commit)+")",
		"solo previous "+builds.build.dir, builds.build.path("envoy-dispatch"), builds.build.path("web"))
	prevReadsOwed := hasTable(t, twin.database, "reference_excerpt_owed")
	t.Logf("previous build (%s) migrated reference_excerpt_owed = %t", shortCommit(builds.build.commit), prevReadsOwed)

	curr := builds.startCurrent(t, referenceEnv())
	twin.start(t)
	alone := &excerptSide{
		name:        builds.currentName() + " serving the shared database alone",
		database:    builds.database,
		databaseURL: builds.databaseURL(t),
		nats:        builds.nats,
		binary:      builds.binary,
		process:     curr,
	}

	targetProject := uniqueProjectKey(t, "OWT")
	holderProject := uniqueProjectKey(t, "OWH")
	for _, side := range []*excerptSide{alone, twin} {
		side.process.createProject(t, targetProject, "Owed excerpt targets")
		side.process.createProject(t, holderProject, "Owed excerpt holders")
	}
	holderShared := createExcerptIssue(t, curr, holderProject, "Owed document holder")
	holderTwin := createExcerptIssue(t, twin.process, holderProject, "Owed document holder")
	if holderShared != holderTwin {
		t.Fatalf("holder issue key differs: shared=%q twin=%q", holderShared, holderTwin)
	}
	holderKey := holderShared
	newTarget := func(label string) string {
		t.Helper()
		ks := createExcerptIssue(t, curr, targetProject, "Owed target "+label)
		kt := createExcerptIssue(t, twin.process, targetProject, "Owed target "+label)
		if ks != kt {
			t.Fatalf("target %q key differs: shared=%q twin=%q", label, ks, kt)
		}
		return ks
	}
	tKeep := newTarget("keep")
	tEdit := newTarget("edit")
	tSecond := newTarget("second")
	targets := []string{tKeep, tEdit, tSecond}
	keepText := "Keep dispatch://" + tKeep + " steady."
	editV1 := "Edit dispatch://" + tEdit + " version one."
	editV2 := "Edit dispatch://" + tEdit + " version two."
	secondV2 := "Second dispatch://" + tSecond + " added in version 2."
	// insertedAt is the version whose write inserted each target's mention row, and so dated it
	// (verifyEdgeCreatedAtOnOwnDatabase).
	insertedAt := map[string]int{tKeep: 1, tEdit: 1, tSecond: 2}
	const docName = "owed.md"
	named := map[string]string{tKeep: docName, tEdit: docName, tSecond: docName}
	latestCuts := map[string]string{tKeep: keepText, tEdit: editV2, tSecond: secondV2}
	// owedVersion is the document's latest version once both uploads that cannot cut their
	// excerpts are written: the version its owed row holds on the shared database.
	const owedVersion = 3

	// Version 1, rendered by each build, stamps each mention row 1.
	v1MD := "# Owed\n\n" + keepText + "\n\n" + editV1 + "\n\nUncited paragraph alpha.\n"
	doc := uploadExcerptDoc(t, curr, holderKey, docName, v1MD)
	twinDoc := uploadExcerptDoc(t, twin.process, holderKey, docName, v1MD)
	if doc.RefKey != twinDoc.RefKey {
		t.Fatalf("%s reference key differs: shared=%q twin=%q", docName, doc.RefKey, twinDoc.RefKey)
	}
	sides := []struct {
		side  *excerptSide
		docID string
	}{{alone, doc.ID}, {twin, twinDoc.ID}}
	for _, s := range sides {
		for _, target := range []string{tKeep, tEdit} {
			if row, ok := readStoredExcerptRow(t, s.side.name, s.side.database, s.docID, "issue", target); !ok || row.Version == nil || *row.Version != 1 {
				t.Fatalf("%s: version 1's mention of %s = %+v (ok=%t), want stamp 1", s.side.name, target, row, ok)
			}
		}
	}

	// compareWithTwin requires side's routes to answer each target as the twin's do: one edge of
	// nodeKind, whose excerpt is excerpts' text for the target.
	compareWithTwin := func(stage string, side *excerptSide, nodeKind string, excerpts map[string]string) {
		t.Helper()
		for _, target := range targets {
			compareAcrossSides(t, side, twin, crossSideCheck{
				stage:           stage + " (" + target + ")",
				toRef:           "dispatch://" + target,
				targetKind:      "issue",
				targetID:        target,
				citingRefKey:    doc.RefKey,
				prevDocID:       doc.ID,
				currDocID:       twinDoc.ID,
				insertVersion:   insertedAt[target],
				wantNodeKind:    nodeKind,
				wantExcerptText: excerpts[target],
			})
		}
	}
	// requireOwedLikeTwin requires side's null-stamped mentions to be the twin's.
	requireOwedLikeTwin := func(stage string, side *excerptSide) {
		t.Helper()
		sideOwed := owedMentionKeysByRefKey(t, side.name, side.database)
		twinOwed := owedMentionKeysByRefKey(t, twin.name, twin.database)
		if !slices.Equal(sideOwed, twinOwed) {
			t.Fatalf("%s: owed mention keys differ: %s=%v twin=%v", stage, side.name, sideOwed, twinOwed)
		}
	}

	// Hold every drain on both databases, on the shared one the reference-excerpts lease on a
	// session of its own, so the rollback below gives that lease back alone. Under the hold,
	// delete version 1's block_refs, so each mention's artifact edge is listed until a block-index
	// pass indexes the latest version.
	releaseSharedExcerpts := holdWorkerLeases(t, alone.name, alone.database, []string{docs.ReferenceExcerptLease}, curr)
	releaseSharedIndex := holdWorkerLeases(t, alone.name, alone.database, append([]string{docs.BlockIndexLease}, formsLeases...), curr)
	releaseTwin := holdExcerptWorkerLeases(t, twin.name, twin.database, twin.process)
	for _, s := range sides {
		if _, err := s.side.database.Pool.Exec(ctx, `delete from block_refs where artifact_id = $1::uuid`, s.docID); err != nil {
			t.Fatalf("%s: delete version 1's block_refs: %v", s.side.name, err)
		}
	}

	// The roll gate is off: no live process on the shared database is of a build before the owed
	// row.
	if byRow, err := processes.ExcerptsOwedByRow(ctx, builds.database.Pool); err != nil || byRow {
		t.Fatalf("shared database: a live process owes excerpts by row = %t (%v), want false: the %s serves it alone",
			byRow, err, builds.currentName())
	}

	// Version 2, an upload over 2,000 blocks, and version 3, an unrendered upload of version 2's
	// stored markdown: neither write cuts its excerpts.
	v2MD := "# Owed\n\n" + keepText + "\n\n" + editV2 + "\n\n" + secondV2 + "\n\nUncited large marker two.\n\n" +
		largeListTail(excerptItemsOverBlockBound)
	for _, s := range sides {
		uploadExcerptDoc(t, s.side.process, holderKey, docName, v2MD)
		var v2Stored string
		if err := s.side.database.Pool.QueryRow(ctx,
			`select markdown from artifact_versions where artifact_id = $1::uuid and number = 2`, s.docID).Scan(&v2Stored); err != nil {
			t.Fatalf("%s: read stored version 2 markdown of %s: %v", s.side.name, docName, err)
		}
		uploadExcerptDoc(t, s.side.process, holderKey, docName, v2Stored)
		var latest int
		if err := s.side.database.Pool.QueryRow(ctx,
			`select coalesce(max(number), 0) from artifact_versions where artifact_id = $1::uuid`, s.docID).Scan(&latest); err != nil {
			t.Fatalf("%s: read the latest version of %s: %v", s.side.name, docName, err)
		}
		if latest != owedVersion {
			t.Fatalf("%s: %s is at version %d, want %d", s.side.name, docName, latest, owedVersion)
		}
		if idx := readDocumentBlockIndexVersion(t, s.side.name, s.side.database, s.docID); idx != nil {
			t.Fatalf("%s: unrendered upload indexed at %d before drains, want nil", s.side.name, *idx)
		}
		withOwed := hasTable(t, s.side.database, "reference_excerpt_owed")
		for _, target := range targets {
			if !excerptRowOwed(t, s.side.name, s.side.database, withOwed, s.docID, target) {
				t.Fatalf("%s: version %d left the mention of %s served, want it owed: a null stamp, or its document owed whole",
					s.side.name, owedVersion, target)
			}
		}
	}
	// On the shared database the document is owed in its owed row alone: the older rows keep
	// their stamps, so excerptRowOwed found each owed through that row, above the freshness
	// version 1 left, and the third target's row is null, as every build inserts a mention.
	for _, target := range []string{tKeep, tEdit} {
		if row, _ := readStoredExcerptRow(t, alone.name, alone.database, doc.ID, "issue", target); row.Version == nil || *row.Version != 1 {
			t.Fatalf("%s: the mention of %s = %+v, want its stamp kept at 1: with the roll gate off a version that owes its document writes its owed row alone",
				alone.name, target, row)
		}
	}
	if row, _ := readStoredExcerptRow(t, alone.name, alone.database, doc.ID, "issue", tSecond); row.Version != nil {
		t.Fatalf("%s: the mention of %s, which version 2 inserted, = %+v, want a null stamp", alone.name, tSecond, row)
	}
	if fresh := readFreshnessVersion(t, alone.name, alone.database, doc.ID); fresh == nil || *fresh != 1 {
		t.Fatalf("%s: the freshness of %s = %v, want 1", alone.name, docName, fresh)
	}
	compareWithTwin("owed whole while this build serves alone, drains held", alone, "artifact", named)

	// The rollback. The block-index and forms drains stay held, and a backoff row of the
	// latest version an hour away holds the reconciliation of the document without holding the
	// first excerpt pass's MarkStaleExcerpts. This build's process stops and leaves the registry;
	// the reference-excerpts lease is given back, and the previous build starts on the shared
	// database and runs its first excerpt pass.
	stop(t, curr)
	if live, err := processes.Live(ctx, builds.database.Pool); err != nil || len(live) != 0 {
		t.Fatalf("shared database: live server processes once the %s stopped = %+v (%v), want none",
			builds.currentName(), live, err)
	}
	writeBackoffOneHour(t, "shared database", builds.database, doc.ID, owedVersion)
	releaseSharedExcerpts()
	prev := builds.startPrevious(t, referenceEnv())
	prev.awaitLog(t, excerptLeaseRan, "lease="+docs.ReferenceExcerptLease)
	rolledBack := &excerptSide{
		name:        "rolled-back " + builds.previousName(),
		database:    builds.database,
		databaseURL: builds.databaseURL(t),
		nats:        builds.nats,
		binary:      builds.build.path("envoy-dispatch"),
		webDist:     builds.build.path("web"),
		process:     prev,
	}
	for _, target := range targets {
		row, ok := readStoredExcerptRow(t, rolledBack.name, rolledBack.database, doc.ID, "issue", target)
		switch {
		case !ok:
			t.Fatalf("%s: %s writes no mention of %s", rolledBack.name, docName, target)
		case target == tSecond || !prevReadsOwed:
			if row.Version != nil {
				t.Fatalf("%s: after its first excerpt pass the mention of %s = %+v, want it owed by row (a null stamp): its MarkStaleExcerpts owes the rows of a document whose freshness is below its latest version",
					rolledBack.name, target, row)
			}
		case row.Version == nil:
			t.Fatalf("%s: after its first excerpt pass the mention of %s = %+v, want its stamp kept: a build that reads the owed row leaves the document owed whole",
				rolledBack.name, target, row)
		case !excerptRowOwed(t, rolledBack.name, rolledBack.database, true, doc.ID, target):
			t.Fatalf("%s: after its first excerpt pass the mention of %s is served, want its document owed whole", rolledBack.name, target)
		}
	}
	compareWithTwin("after the rollback's first excerpt pass, drains held", rolledBack, "artifact", named)
	requireOwedLikeTwin("after the rollback's first excerpt pass, drains held", rolledBack)

	// Delete the backoff row, wake the reconciliation and give back every drain: once each
	// database settles, the rolled-back build answers the latest version's cut of each mention as
	// the twin does.
	clearBackoffAndNotify(t, "shared database", builds.database, doc.ID)
	releaseSharedIndex()
	releaseTwin()
	waitForExcerptSettlementAs(t, rolledBack.name, rolledBack.database, prevReadsOwed, []string{doc.ID}, prev)
	waitForExcerptSettlement(t, twin.name, twin.database, []string{twinDoc.ID}, twin.process)
	compareWithTwin("after the rollback's drains", rolledBack, "block", latestCuts)
	requireOwedLikeTwin("after the rollback's drains", rolledBack)
}
