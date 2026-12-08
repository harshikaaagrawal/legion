package refs

import (
	"context"
	"encoding/json"
	"maps"
	"testing"

	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/refs/refstest"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/explaintest"
)

// issueCountBuffers is, for each plan, the most shared buffers the issue's count may read on
// TestIssueBacklinkCountReadsInProportionToItsSources's seed: 3,000 block mentions and 2,500
// document mentions the blocks hold. Measured on that seed in two Jobs of the builds namespace
// (Postgres 18.7), under the custom plan and the generic one: this statement read 12,468 buffers
// in both runs and 28,789 and 31,283; the same with the mentions' visibility test run before the
// rows a block holds are left out, 24,958 to 24,962 and 41,285; with the block-tuples arm of
// main's statement at 16d6d3e2, 1,188,316 to 1,188,336 and 1,207,566 to 1,207,578; main's
// statement at 16d6d3e2, about 1,200,820 and 1,220,000. Each bound stands between this
// statement's read and the nearest of the others.
var issueCountBuffers = map[string]float64{"custom": 18_000, "generic": 35_000}

// The issue's count reads buffers in proportion to the sources it counts, not to their square nor
// to every tuple's history. The seed is one issue cited by 3,000 blocks of 2,500 documents, each
// block's mention stated twice in the store and carried by its block_refs row, and by each of the
// 2,500 documents' own mentions, which the blocks hold; beside it, 10,000 other issues cited twice
// each, so the planner's statistics read a cited issue as the few rows production's do. The count
// answers 3,000, and `EXPLAIN (ANALYZE, BUFFERS)` of it reads at most issueCountBuffers under a
// custom plan and under a generic one. Main's statement at 16d6d3e2, which tests each tuple for
// being its relation's newest by sorting that relation's history, and runs the visibility test of
// each held mention before dropping it, reads more than the bound under each: that is the control
// the bound must fail.
func TestIssueBacklinkCountReadsInProportionToItsSources(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	ctx := context.Background()
	seedInOneTransaction(t, ctx, database.Pool, "seed", []struct{ what, statement string }{
		{"create the project", `insert into projects (key, name, default_assignee) values ('COST', 'COST', 'alice')`},
		{"create the issues", `
			insert into issues (key, project_key, number, title, created_by, rank)
			values ('COST-1', 'COST', 1, 'Cited', '{"kind":"user","id":"alice"}', 'U'),
			       ('COST-2', 'COST', 2, 'Citing', '{"kind":"user","id":"alice"}', 'U')`},
		{"create the citing documents", `
			insert into artifacts (issue_key, project_key, slug, name, kind, created_by)
			select 'COST-2', 'COST', 'doc-' || n, 'doc-' || n, 'doc', '{"kind":"user","id":"alice"}'
			from generate_series(1, 2500) n`},
		// One block for each document and a second for 500 of them: 3,000 blocks.
		{"list the citing blocks", `
			create temporary table cost_blocks on commit drop as
			select a.id as artifact_id, 'b' || b as block_id, a.ref_key || '#b' || b as node_id
			from artifacts a cross join generate_series(1, 2) b
			where a.issue_key = 'COST-2' and (b = 1 or substr(a.slug, 5)::int <= 500)`},
		{"index the blocks", `
			insert into document_blocks (artifact_id, block_id, node_id, type, text_sha256, excerpt, changed_version, changed_at)
			select artifact_id, block_id, node_id, 'paragraph', 'sha', 'excerpt', 1, now() from cost_blocks`},
		{"store the blocks' nodes", `
			insert into graph_nodes (kind, id, supertag, visibility, state, made_at, made_by, source_event)
			select 'block', node_id, 'paragraph', 'project', 'live', now(), '{"kind":"user","id":"alice"}', 0 from cost_blocks`},
		{"state each block's mention twice", `
			insert into graph_tuples (from_kind, from_id, kind, to_kind, to_id, at, who, source_event, asserted)
			select 'block', node_id, 'mentions', 'issue', 'COST-1', now(), '{"kind":"user","id":"alice"}', 0, true
			from cost_blocks cross join generate_series(1, 2) version order by version, node_id`},
		{"carry each block's mention", `
			insert into block_refs (artifact_id, block_id, from_node, to_kind, to_id, kind, created_version, node_kind, node_address)
			select artifact_id, block_id, node_id, 'issue', 'COST-1', 'mentions', 1, 'block', node_id from cost_blocks`},
		{"mention the issue from each document", `
			insert into refs (from_kind, from_id, to_kind, to_id)
			select 'artifact', id::text, 'issue', 'COST-1' from artifacts where issue_key = 'COST-2'`},
		// The other issues, each cited twice, in each relation the count reads.
		{"state the other issues' tuples", `
			insert into graph_tuples (from_kind, from_id, kind, to_kind, to_id, at, who, source_event, asserted)
			select 'block', 'COST-2/noise#b' || n || '-' || k, 'mentions', 'issue', 'OTHER-' || n, now(), '{"kind":"user","id":"alice"}', 0, true
			from generate_series(1, 10000) n cross join generate_series(1, 2) k`},
		{"carry the other issues' links", `
			insert into block_refs (artifact_id, block_id, from_node, to_kind, to_id, kind, created_version)
			select (select id from artifacts where ref_key = 'COST-2/doc-1'), 'noise-' || n || '-' || k, 'COST-2/doc-1#noise', 'issue', 'OTHER-' || n, 'mentions', 1
			from generate_series(1, 10000) n cross join generate_series(1, 2) k`},
		{"mention the other issues", `
			insert into refs (from_kind, from_id, to_kind, to_id)
			select 'comment', md5(n::text || '-' || k), 'issue', 'OTHER-' || n
			from generate_series(1, 10000) n cross join generate_series(1, 2) k`},
	})
	if _, err := database.Pool.Exec(ctx, `analyze graph_tuples, block_refs, refs, graph_nodes, document_blocks, artifacts`); err != nil {
		t.Fatalf("analyze the seeded tables: %v", err)
	}

	reader := model.Actor{Kind: "user", ID: "alice"}
	counts, err := BacklinkCounts(ctx, database.Pool, reader, "issue", []string{"COST-1"}, nil)
	if err != nil {
		t.Fatalf("count the issue's backlinks: %v", err)
	}
	if counts["COST-1"] != 3000 {
		t.Fatalf("the issue's count = %d; the seed's 3,000 blocks cite it once each, and their documents' own mentions are held", counts["COST-1"])
	}

	statement, args, err := backlinkCountStatement(ctx, reader, "issue", []string{"COST-1"}, nil)
	if err != nil {
		t.Fatalf("build the issue's count: %v", err)
	}
	mainStatement, ok := refstest.Main16d6d3e2BacklinkCountSQL("issue", nil, true)
	if !ok {
		t.Fatal("no statement of main's at 16d6d3e2 for an issue's count")
	}
	seen, _ := VisibilityArg(reader).([]byte)
	// The second of backlinkAddressShapes is the one address, which the statement binds as itself.
	address := backlinkAddressShapes([]string{"COST-1"})[1]
	types := []string{address.sqlType, "text[]", "jsonb"}
	literals := []string{address.literal, textArrayLiteral(nodeKinds), `'` + string(seen) + `'::jsonb`}
	connection, err := database.Pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire a connection for the plans: %v", err)
	}
	defer connection.Release()
	for _, mode := range []string{"custom", "generic"} {
		read, plan := planBuffers(t, ctx, connection, database.Pool, mode, "issue_count", statement, types, literals, args...)
		atMain, atMainPlan := planBuffers(t, ctx, connection, database.Pool, mode, "issue_count_main", mainStatement, types, literals, args...)
		t.Logf("the issue's count under its %s plan reads %.0f buffers; main's statement at 16d6d3e2 reads %.0f", mode, read, atMain)
		if read > issueCountBuffers[mode] {
			t.Errorf("the issue's count under its %s plan reads %.0f buffers, more than %.0f, for 3,000 counted sources:\n%s",
				mode, read, issueCountBuffers[mode], explaintest.Outline(t, plan))
		}
		if atMain <= issueCountBuffers[mode] {
			t.Errorf("main's statement at 16d6d3e2 under its %s plan reads %.0f buffers, within the bound of %.0f, so the bound cannot tell it from this one:\n%s",
				mode, atMain, issueCountBuffers[mode], explaintest.Outline(t, atMainPlan))
		}
	}
}

// askCountBuffers is, for each plan, the most shared buffers the count of six asks may read on
// TestAskBacklinkCountStaysKeyedUnderStaleStatistics's seed: 20,000 block nodes its statistics
// predate, five of which cite the asks. Measured on that seed on the issue pod's test server
// (Postgres 18.7), under the custom plan and the generic one: this statement read 67 buffers
// under each; with the tuples' from-kind test written under the default collation, which
// graph_tuples_as_of_out takes as its key (currentRelations), 58,019 under each; with the test of
// a tuple's source node free to be pulled up into a join, which graph_nodes_pkey then reads on the
// kind alone (liveVisibleNode without its offset 0), 769,340 under each; with both, no answer
// inside 120 s. Each bound stands between this statement's read and the nearest of the others.
var askCountBuffers = map[string]float64{"custom": 2_000, "generic": 2_000}

// askCountTimeout is the statement timeout every read of that test runs under, on the one
// connection it reads through. The count answers in milliseconds there; one that loses its keys
// runs for minutes, and the timeout ends it as the test's failure rather than its hang.
const askCountTimeout = "10s"

// The count of an issue's asks stays keyed on the asks and their parts under statistics an
// analyze took before the store held any block, the state a fresh database is in until autoanalyze
// reaches the store's tables. The seed is six asks of one issue, each with two current parts,
// analyzed while the store holds no block; then, with autovacuum off on the tables the blocks land
// in, so no analyze follows, 20,000 blocks of one document, each a live node of the store with its
// in_document tuple and its document_blocks row naming that node, three of which mention the first
// ask and two the first part of the second, each mention stated in the store and carried by its
// block_refs row. Under those statistics `kind = 'block'` on graph_nodes and `from_kind = 'block'`
// on graph_tuples each read as about one row. The count answers 3 for the first ask and 2 for the
// second, and `EXPLAIN (ANALYZE, BUFFERS)` of it reads at most askCountBuffers under a custom plan
// and under a generic one, every read under askCountTimeout. A count that lets the planner key the
// test of a tuple's source node on that kind alone drives the arm from every block node in the
// database, one that lets it key the read of the tuples on it reads and sorts every block tuple for
// each current part, and one that does both runs for minutes.
func TestAskBacklinkCountStaysKeyedUnderStaleStatistics(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	ctx := context.Background()
	seedInOneTransaction(t, ctx, database.Pool, "asks", []struct{ what, statement string }{
		{"create the project", `insert into projects (key, name, default_assignee) values ('STAT', 'STAT', 'alice')`},
		{"create the issue", `
			insert into issues (key, project_key, number, title, created_by, rank)
			values ('STAT-1', 'STAT', 1, 'Asked', '{"kind":"user","id":"alice"}', 'U')`},
		{"create the document", `
			insert into artifacts (issue_key, project_key, slug, name, kind, created_by)
			values ('STAT-1', 'STAT', 'doc', 'doc', 'doc', '{"kind":"user","id":"alice"}')`},
		{"ask the six questions", `
			insert into asks (issue_key, author, question)
			select 'STAT-1', '{"kind":"user","id":"alice"}', 'question ' || n from generate_series(1, 6) n`},
		{"give each ask two current parts", `
			insert into ask_blocks (ask_id, block_id, node_id, position, type, text_sha256, excerpt, made_at, changed_revision, changed_at)
			select k.id, 'b' || p, 'ask/' || k.id || '#b' || p, p - 1, 'paragraph', 'sha', 'excerpt', now(), 1, now()
			from asks k cross join generate_series(1, 2) p`},
	})
	// The statistics every read below is planned under, taken while the store holds no block, and
	// kept: with autovacuum off on the tables the blocks land in, nothing analyzes them again.
	for _, statement := range []string{
		`analyze`,
		`alter table graph_nodes set (autovacuum_enabled = false)`,
		`alter table graph_tuples set (autovacuum_enabled = false)`,
		`alter table block_refs set (autovacuum_enabled = false)`,
		`alter table document_blocks set (autovacuum_enabled = false)`,
	} {
		if _, err := database.Pool.Exec(ctx, statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	seedInOneTransaction(t, ctx, database.Pool, "blocks", []struct{ what, statement string }{
		{"list the document's blocks", `
			create temporary table stat_blocks on commit drop as
			select a.id as artifact_id, a.ref_key, n, 'b' || n as block_id, a.ref_key || '#b' || n as node_id
			from artifacts a cross join generate_series(1, 20000) n
			where a.issue_key = 'STAT-1'`},
		{"store the blocks' nodes", `
			insert into graph_nodes (kind, id, supertag, visibility, state, made_at, made_by, source_event)
			select 'block', node_id, 'paragraph', 'project', 'live', now(), '{"kind":"user","id":"alice"}', 0 from stat_blocks`},
		{"index the blocks, each row naming its node", `
			insert into document_blocks (artifact_id, block_id, node_id, type, text_sha256, excerpt, changed_version, changed_at, node_kind, node_address)
			select artifact_id, block_id, node_id, 'paragraph', 'sha', 'excerpt', 1, now(), 'block', node_id from stat_blocks`},
		{"state each block's membership of the document", `
			insert into graph_tuples (from_kind, from_id, kind, to_kind, to_id, at, who, source_event, asserted)
			select 'block', node_id, 'in_document', 'artifact', ref_key, now(), '{"kind":"user","id":"alice"}', 0, true from stat_blocks`},
		// The first three blocks mention the first ask, and the next two the first part of the second.
		{"list the blocks' mentions", `
			create temporary table stat_mentions on commit drop as
			select b.artifact_id, b.block_id, b.node_id, 'ask' as to_kind, k.id::text as to_id
			from stat_blocks b join asks k on k.question = 'question 1'
			where b.n <= 3
			union all
			select b.artifact_id, b.block_id, b.node_id, 'ask_block', part.node_id
			from stat_blocks b join asks k on k.question = 'question 2' join ask_blocks part on part.ask_id = k.id and part.block_id = 'b1'
			where b.n in (4, 5)`},
		{"state each mention", `
			insert into graph_tuples (from_kind, from_id, kind, to_kind, to_id, at, who, source_event, asserted)
			select 'block', node_id, 'mentions', to_kind, to_id, now(), '{"kind":"user","id":"alice"}', 0, true from stat_mentions`},
		{"carry each mention", `
			insert into block_refs (artifact_id, block_id, from_node, to_kind, to_id, kind, created_version, node_kind, node_address)
			select artifact_id, block_id, node_id, to_kind, to_id, 'mentions', 1, 'block', node_id from stat_mentions`},
	})

	var asks []string
	if err := database.Pool.QueryRow(ctx, `select array_agg(id::text order by question) from asks`).Scan(&asks); err != nil {
		t.Fatalf("read the asks: %v", err)
	}
	if len(asks) != 6 {
		t.Fatalf("the seed holds %d asks, want 6", len(asks))
	}

	connection, err := database.Pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire a connection for the count and its plans: %v", err)
	}
	defer connection.Release()
	if _, err := connection.Exec(ctx, `set statement_timeout = '`+askCountTimeout+`'`); err != nil {
		t.Fatalf("set the statement timeout: %v", err)
	}

	reader := model.Actor{Kind: "user", ID: "alice"}
	counts, err := BacklinkCounts(ctx, connection, reader, "ask", asks, AskBacklinkExclusions)
	if err != nil {
		t.Fatalf("count the asks' backlinks: %v", err)
	}
	if want := map[string]int{asks[0]: 3, asks[1]: 2}; !maps.Equal(counts, want) {
		t.Fatalf("the asks' counts = %v; want %v: three blocks mention the first ask and two the second's first part", counts, want)
	}

	statement, args, err := backlinkCountStatement(ctx, reader, "ask", asks, AskBacklinkExclusions)
	if err != nil {
		t.Fatalf("build the asks' count: %v", err)
	}
	seen, _ := VisibilityArg(reader).([]byte)
	// The first of backlinkAddressShapes is every address, which six asks bind as an array.
	address := backlinkAddressShapes(asks)[0]
	types := []string{address.sqlType, "text[]", "jsonb", "text[]"}
	literals := []string{address.literal, textArrayLiteral(nodeKinds), `'` + string(seen) + `'::jsonb`, textArrayLiteral(AskBacklinkExclusions)}
	for _, mode := range []string{"custom", "generic"} {
		read, plan := planBuffers(t, ctx, connection, connection, mode, "ask_count", statement, types, literals, args...)
		t.Logf("the asks' count under its %s plan reads %.0f buffers", mode, read)
		if read > askCountBuffers[mode] {
			t.Errorf("the asks' count under its %s plan reads %.0f buffers, more than %.0f, for five citing blocks of 20,000:\n%s",
				mode, read, askCountBuffers[mode], explaintest.Outline(t, plan))
		}
	}
}

// seedInOneTransaction runs steps on pool in one transaction and commits it. A step that fails
// fails t with its own what; what names the seed in a failure to begin or commit.
func seedInOneTransaction(t *testing.T, ctx context.Context, pool *store.Pool, what string, steps []struct{ what, statement string }) {
	t.Helper()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin the %s's transaction: %v", what, err)
	}
	defer tx.Rollback(ctx)
	for _, step := range steps {
		if _, err := tx.Exec(ctx, step.statement); err != nil {
			t.Fatalf("%s: %v", step.what, err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit the %s: %v", what, err)
	}
}

// planBuffers is what statement reads in shared buffers, hit and read, at the root of its plan
// under mode, with that plan, whose outline a failure prints: the generic plan prepared as name
// on connection with types and literals (explaintest.AnalyzedGenericPlan), or else the custom
// plan for args, read on db (explaintest.AnalyzedPlanUnder).
func planBuffers(
	t *testing.T,
	ctx context.Context,
	connection explaintest.Session,
	db explaintest.Beginner,
	mode, name, statement string,
	types, literals []string,
	args ...any,
) (float64, json.RawMessage) {
	t.Helper()
	var plan json.RawMessage
	if mode == "generic" {
		plan = explaintest.AnalyzedGenericPlan(t, ctx, connection, name, statement, types, literals)
	} else {
		plan = explaintest.AnalyzedPlanUnder(t, ctx, db, statement, nil, args...)
	}
	root := explaintest.Nodes(t, plan)[0]
	return root.SharedHitBlocks + root.SharedReadBlocks, plan
}
