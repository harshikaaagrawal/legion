package api

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/refs"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
)

// How the corpus the two speed tests are measured over is built, and what is in it. It is a file
// of its own because none of it is a measurement: a reader asking what each number is held to
// reads api/priority_speed_test.go, and a reader asking what was in the database when it was
// taken reads this one.
//
// The whole corpus is five COPY statements into the database storetest.Open cloned from the
// server's migrated template (priority_fixture_test.go): 2,500 open issues over 18 projects,
// two events on every one of them, 20 priorities and 400 `advances` relations, one chain as deep
// as the parent-depth cap, and the cap of 20 relations on one issue. Written through the routes
// it would be some 8,000 requests and the minutes they cost. The fill of priority_members runs
// after them (fillPriorityMembers), so the read reads the stored membership as a filled
// deployment's does, and one VACUUM (ANALYZE) follows (settleSpeedCorpus), so every read is
// planned from the corpus's own statistics. Once every other reading is taken, the Go side's
// growth is read over speedCorpusMoreRelations relations more (growSpeedPriorities), which a sixth
// COPY writes and the triggers of priority_members fold into it.
//
// Twenty priorities rather than the sixteen the work is spread over: one issue carries the most
// relations a write allows (contracts.MaxIssueAdvances, 20), and an issue cannot hold twenty
// distinct priorities where the store holds sixteen. So the store holds twenty, the 380 spread
// relations name the first sixteen of them, and the heaviest issue names all twenty.
const (
	speedCorpusProjects   = 18
	speedCorpusIssues     = 2500
	speedCorpusPriorities = 20
	speedCorpusSpread     = 16
	speedCorpusRelations  = 400
	speedCorpusEvents     = 2 * speedCorpusIssues
	// speedCorpusChain is the chain as deep as the parent-depth cap: its root and the
	// refs.IssueDepthCap issues below it, which is the deepest tree a write allows
	// (refuseParentTooDeep) and the deepest the inheritance walk climbs.
	speedCorpusChain = refs.IssueDepthCap + 1
	// speedCorpusFanout is how many children an issue of the trees below takes, so the corpus
	// is trees an inheritance walk climbs rather than 2,500 roots.
	speedCorpusFanout = 4
	// speedCorpusPage is the page the listing is read over, the most issues one page holds
	// (contracts.MaxIssuePageLimit).
	speedCorpusPage = 250
	// speedCorpusMoreRelations is how many `advances` relations the Go side's growth is read
	// over (growSpeedPriorities): written after every other reading, they double the store's
	// relations, each on a leaf issue in `triage` that held none (seedSpeedCorpus).
	speedCorpusMoreRelations = speedCorpusRelations
)

// speedCorpusStatuses are the statuses the corpus's issues stand in: every status of the
// lifecycle work is open in. None of them is `done`, because every issue of the corpus is open.
var speedCorpusStatuses = []string{"triage", "icebox", "backlog", "todo", "in_progress", "testing", "needs_review", "retro"}

// speedCorpusShape is the corpus as the readings address it: the server over it, the issue
// carrying the most relations, the chain as deep as the cap and the priorities' ids; the
// database under the server, which the counts explain each statement on, and the trace of what
// the server sends for a counted request. The server reads through a traced pool of that
// database, and the caller's identity is resolved on the untraced one, so a count is the read's
// own statements and not the sign-in lookup every request makes.
type speedCorpusShape struct {
	handler    http.Handler
	server     *server
	heaviest   string
	chain      []string
	priorities []string
	database   *store.Store
	trace      *speedTrace
	// moreRelations are the speedCorpusMoreRelations tuples growSpeedPriorities writes, once
	// every other reading is taken.
	moreRelations [][]any
}

// seedSpeedCorpus writes the corpus and answers the server over it. Every issue of the first
// page the readings take stands in `triage` with the lowest board keys, so that page is the
// chain as deep as the cap, the issue carrying twenty relations and the issues below them —
// the heaviest page the corpus holds, which is the one worth reading.
func seedSpeedCorpus(t *testing.T) speedCorpusShape {
	t.Helper()
	database := storetest.Open(t)
	at := time.Now().UTC().Add(-time.Hour)

	projectKeys := make([]string, speedCorpusProjects)
	projectCounts := make([]int, speedCorpusProjects)
	projectTrees := make([][]string, speedCorpusProjects)
	for index := range projectKeys {
		projectKeys[index] = fmt.Sprintf("SPD%02d", index+1)
	}

	issues := make([][]any, 0, speedCorpusIssues)
	events := make([][]any, 0, speedCorpusEvents)
	keys := make([]string, 0, speedCorpusIssues)
	statuses := make([]string, 0, speedCorpusIssues)
	parented := make(map[string]bool, speedCorpusIssues)
	chain := make([]string, 0, speedCorpusChain)
	for index := range speedCorpusIssues {
		project := 0
		if index >= speedCorpusChain {
			project = index % speedCorpusProjects
		}
		projectCounts[project]++
		key := seededIssueKey(projectKeys[project], projectCounts[project])
		var parent *string
		switch {
		case index > 0 && index < speedCorpusChain:
			// The chain: each issue the child of the one before it, so the last stands
			// refs.IssueDepthCap links below its root.
			above := keys[index-1]
			parent = &above
		case index >= speedCorpusChain:
			// The trees: each project's work under roots of its own, one issue the parent of
			// the next speedCorpusFanout.
			if ordinal := len(projectTrees[project]); ordinal > 0 {
				above := projectTrees[project][(ordinal-1)/speedCorpusFanout]
				parent = &above
			}
			projectTrees[project] = append(projectTrees[project], key)
		}
		status := "triage"
		if index >= speedCorpusPage {
			status = speedCorpusStatuses[index%len(speedCorpusStatuses)]
		}
		written := at.Add(time.Duration(index) * time.Second)
		issues = append(issues, seededIssueRow{
			key: key, project: projectKeys[project], number: projectCounts[project],
			title: fmt.Sprintf("Corpus work %04d", index), status: status, parent: parent,
			rank: seededRank(index), at: written, lastSeq: 2,
		}.values())
		events = append(events,
			seededEvent(key, 1, "issue.created", `{"seeded":true}`, written),
			seededEvent(key, 2, "comment.created", `{"seeded":true}`, written.Add(time.Second)))
		keys = append(keys, key)
		statuses = append(statuses, status)
		if parent != nil {
			parented[*parent] = true
		}
		if index < speedCorpusChain {
			chain = append(chain, key)
		}
	}

	priorities := make([][]any, 0, speedCorpusPriorities)
	priorityIDs := make([]string, 0, speedCorpusPriorities)
	for index := range speedCorpusPriorities {
		id := fmt.Sprintf("goal-%02d", index)
		priorityIDs = append(priorityIDs, id)
		priorities = append(priorities, seededPriorityNode(t, id, fmt.Sprintf("Goal %02d", index),
			"What this goal is for.", "alice", fmt.Sprintf("s%02d", index), at))
	}

	// The heaviest issue is the chain's root: it states every priority the store holds, so the
	// 32 issues below it each inherit twenty.
	heaviest := chain[0]
	tuples := make([][]any, 0, speedCorpusRelations)
	for _, id := range priorityIDs {
		tuples = append(tuples, seededAdvancesTuple(heaviest, id, at))
	}
	// The rest, spread over the corpus by a stride that reaches its far end, each naming one of
	// the sixteen priorities the work is spread over.
	stride := (speedCorpusIssues - speedCorpusChain) / (speedCorpusRelations - len(tuples))
	for spread := 0; len(tuples) < speedCorpusRelations; spread++ {
		tuples = append(tuples, seededAdvancesTuple(
			keys[speedCorpusChain+spread*stride], priorityIDs[spread%speedCorpusSpread], at))
	}

	// The relations the Go side's growth is read over (growSpeedPriorities), on issues off the
	// first page that stand in `triage`, which neither fault reads, hold no relation yet and have
	// no issue below them to inherit one: so a second read answers the same faults, and every
	// priority already counts work in `triage` (the chain's), so the counts answer the same rows.
	// Each leaf names priorities one after another, a different one on each pass over the
	// leaves, so no pair is written twice.
	holding := make(map[string]bool, speedCorpusRelations)
	for _, tuple := range tuples {
		holding[tuple[1].(string)] = true
	}
	leaves := []string{}
	for index, key := range keys {
		if index >= speedCorpusPage && statuses[index] == "triage" && !parented[key] && !holding[key] {
			leaves = append(leaves, key)
		}
	}
	if len(leaves)*speedCorpusPriorities < speedCorpusMoreRelations {
		t.Fatalf("the corpus has %d leaf issues in triage without a relation, too few for %d relations more over %d priorities",
			len(leaves), speedCorpusMoreRelations, speedCorpusPriorities)
	}
	more := make([][]any, 0, speedCorpusMoreRelations)
	for index := range speedCorpusMoreRelations {
		leaf, pass := index%len(leaves), index/len(leaves)
		more = append(more, seededAdvancesTuple(leaves[leaf], priorityIDs[(leaf+pass)%speedCorpusPriorities], at))
	}

	projects := make([][]any, 0, speedCorpusProjects)
	for index, key := range projectKeys {
		projects = append(projects, seededProject(key, projectCounts[index], at))
	}
	copySeededRows(t, database, "projects", seededProjectColumns, projects)
	copySeededRows(t, database, "issues", seededIssueColumns, issues)
	copySeededRows(t, database, "events", seededEventColumns, events)
	copySeededRows(t, database, "priority_nodes", seededNodeColumns, priorities)
	copySeededRows(t, database, "priority_tuples", seededTupleColumns, tuples)
	// A deployment-sized corpus needs deployment planner statistics. Fresh COPY-loaded tables
	// otherwise retain reltuples=-1 until an unrelated autovacuum happens to analyze them,
	// changing the relation plan (and the ratio) independently of the code being measured.
	if _, err := database.Pool.Exec(context.Background(), "ANALYZE projects, issues, events, priority_nodes, priority_tuples"); err != nil {
		t.Fatalf("analyze the speed corpus: %v", err)
	}
	assertSpeedCorpus(t, database)
	fillPriorityMembers(t, database)
	settleSpeedCorpus(t, database)

	trace := &speedTrace{}
	handler, _, _, srv := newRegisteredTestServer(t, testServerOptions{store: database, tracer: trace, identity: headerIdentity(database)})
	requirePriorityMembersRead(t, srv, true, true, "the speed corpus")
	return speedCorpusShape{
		handler: handler, server: srv, heaviest: heaviest, chain: chain, priorities: priorityIDs,
		database: database, trace: trace, moreRelations: more,
	}
}

// bootFill answers a helper that runs each of passes over a database in turn, as a deployment's
// boot runs them once this release has migrated the store, and stops the test unless each fill
// then reads done. The rows a corpus wrote by COPY fired the triggers that keep the projection, so
// each fill recomputes the rows they wrote and records itself done, and a server over the corpus
// then reads the projection, as a filled deployment's does.
//
// Every corpus it fills was written after the migrations, with the triggers in place, so no write
// can have missed them, and each fill's wait for write transactions older than its migration_xid
// guards nothing here. That wait counts the write transactions of every database on the server, and
// other tests write theirs on it at the same time, some as one long transaction, so each record's
// migration_xid is set below every transaction id first, which ends the wait at its first read.
func bootFill(passes ...*store.CursorFill) func(testing.TB, *store.Store) {
	return func(t testing.TB, database *store.Store) {
		t.Helper()
		ctx := context.Background()
		for _, pass := range passes {
			if _, err := database.Pool.Exec(ctx, `update `+pass.Table()+` set migration_xid = '0'::xid8`); err != nil {
				t.Fatalf("set %s's migration_xid below every transaction: %v", pass.Table(), err)
			}
			if _, err := pass.Run(ctx, database); err != nil {
				t.Fatalf("run the %s fill: %v", pass.Name(), err)
			}
			if finished, err := pass.Done(ctx, database); err != nil || !finished {
				t.Fatalf("after the fill, %s reads done = %t (%v), want done", pass.Table(), finished, err)
			}
		}
	}
}

// fillPriorityMembers runs the two fills of priority_members, the membership's
// (store.FillPriorityMembers) and then its fields' (store.FillPriorityMembersFields), after which a
// server reads the stored membership and its fields (priorityMembersFilled,
// priorityMembersFieldsFilled); fillIssueResolved runs the fill of issue_resolved
// (store.FillIssueResolved), after which a listing that names an `advances` key reads each row's
// resolved values from the table (issueResolvedFilled).
var (
	fillPriorityMembers = bootFill(&store.PriorityMembersFill, &store.PriorityMembersFieldsFill)
	fillIssueResolved   = bootFill(&store.IssueResolvedFill)
)

// requirePriorityMembersRead stops the test unless s reads the fill of priority_members done
// where members is set and not done where it is not, so its reads take the stored membership or
// walk the issues (priorityMembersFilled); and, where members is set, unless it reads the fill of
// the fields priority_members stores done where fields is set and not done where it is not, so
// those reads take the fields from the table or from issues (priorityMembersFieldsFilled). over
// names the store s serves, for the message.
func requirePriorityMembersRead(t testing.TB, s *server, members, fields bool, over string) {
	t.Helper()
	if got := s.priorityMembersFilled(context.Background()); got != members {
		t.Fatalf("the server over %s reads the fill of priority_members done = %t, want %t", over, got, members)
	}
	if !members {
		return
	}
	if got := s.priorityMembersFieldsFilled(context.Background()); got != fields {
		t.Fatalf("the server over %s reads the fill of the fields of priority_members done = %t, want %t", over, got, fields)
	}
}

// settleSpeedCorpus leaves the corpus as a deployment's database stands between writes: every
// table vacuumed and analyzed, which autovacuum does for a deployment some time after its writes.
// Left to autovacuum here, each read runs the plan Postgres makes from no statistics until
// autovacuum reaches this database, and when that is depends on how busy the server is: a reading
// taken before it and one taken after are readings of two different plans. With the corpus's few
// thousand rows, ANALYZE reads every row rather than a sample, so the statistics, and the plans
// made from them, are the same on every run.
func settleSpeedCorpus(t *testing.T, database *store.Store) {
	t.Helper()
	if _, err := database.Pool.Exec(context.Background(), "vacuum (analyze)"); err != nil {
		t.Fatalf("vacuum and analyze the corpus: %v", err)
	}
}

// assertSpeedCorpus holds the corpus to its own counts before anything is measured: a measurement
// over a corpus that landed short is a measurement of a corpus nobody meant to build.
func assertSpeedCorpus(t *testing.T, database *store.Store) {
	t.Helper()
	for _, counted := range []struct {
		what  string
		table string
		query string
		want  int
	}{
		{"projects", "projects", `select count(*) from projects`, speedCorpusProjects},
		{"open issues", "issues", `select count(*) from issues where closed_at is null`, speedCorpusIssues},
		{"events", "events", `select count(*) from events`, speedCorpusEvents},
		{"priorities", "priority_nodes", `select count(*) from priority_nodes`, speedCorpusPriorities},
		{"advances relations", "priority_tuples", `select count(*) from priority_tuples`, speedCorpusRelations},
	} {
		got := 0
		if err := database.Pool.QueryRow(context.Background(), counted.query).Scan(&got); err != nil {
			t.Fatalf("count the corpus's %s: %v", counted.what, err)
		}
		if got != counted.want {
			t.Fatalf("the corpus holds %d %s, want %d", got, counted.what, counted.want)
		}
		var estimated int64
		if err := database.Pool.QueryRow(context.Background(), `select reltuples::bigint from pg_class where oid = $1::regclass`, counted.table).Scan(&estimated); err != nil {
			t.Fatalf("read the corpus planner statistics for %s: %v", counted.what, err)
		}
		if estimated != int64(counted.want) {
			t.Fatalf("the planner sees %d of the corpus's %s, want %d; analyze the seeded corpus before timing it", estimated, counted.what, counted.want)
		}
	}
}
