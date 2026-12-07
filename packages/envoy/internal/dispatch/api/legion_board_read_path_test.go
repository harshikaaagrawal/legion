package api

//ci:reads packages/envoy/internal/dispatch/legion/*.go !**/*_test.go TestNoCodeOnTheBoardsReadPathComputesAFact lists the Legion package.
//ci:reads packages/envoy/internal/dispatch/legionfacts/*.go !**/*_test.go TestNoCodeOnTheBoardsReadPathComputesAFact scans the stored facts reads and the computation used as a control.
//ci:reads packages/envoy/internal/dispatch/legion/metrics/grow.go TestNoCodeOnTheBoardsReadPathComputesAFact scans the stored row's growth rule.
//ci:reads packages/envoy/internal/dispatch/legion/legiontest/legiontest.go TestNoCodeOnTheBoardsReadPathComputesAFact scans the fixture's elapsed-time calculation as a control.

import (
	"context"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/build"
	"go/parser"
	"go/token"
	"maps"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/legionfacts"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/explaintest"
)

// What checks k2 of dispatch://INFRA-2915 and k23 of dispatch://INFRA-2916 hold the board's read
// path to, measured here: the facts are read as rows, each plan is an index read of issue_facts,
// no plan reads the event log or legion_observations, nothing on the request path computes a fact
// or holds a cached population, and the one computation it makes is the close of each open part
// of a row at the read's own clock (legionfacts.Row.At), the one place a length of time meets a
// stored value; two reads at clocks 30 s apart with the consumer stopped answer each open issue's
// work time grown by the clock time between them and each closed issue's unchanged, and a fresh
// process's first read runs the statements of the stored facts a warm one runs.
//
// No test here holds a time to a bound: the rig's size is too small for the shapes they guard to
// cost anything a loaded machine's noise would not hide, so a bound trips on load alone. Each
// records the times it took, and k14 measures the read's time at root R14's size.
//
// Each of the tests below is one of those readings. They share the rig
// legion_board_payload_test.go builds (boardAtInfraSize): one project of the rig's 252 issues, the
// facts consumer run over it once and then stopped.

// statementLog records every statement run on the pool it traces (storetest.Traced), with the
// arguments it was given, which is what lets a plan be taken of the statement the request itself
// made rather than of a copy of it.
type statementLog struct {
	mutex sync.Mutex
	ran   []sentStatement
}

func (l *statementLog) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.ran = append(l.ran, sentStatement{sql: data.SQL, args: slices.Clone(data.Args)})
	return ctx
}

func (l *statementLog) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// reset drops what the log holds, so the statements after it are one request's own.
func (l *statementLog) reset() {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.ran = nil
}

// statements is every statement the log has recorded, in the order they started.
func (l *statementLog) statements() []sentStatement {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	return slices.Clone(l.ran)
}

// factsTableRead matches a statement that reads the issue_facts table itself, and never the
// cursor table beside it: `issue_facts` followed by anything but another name character.
var factsTableRead = regexp.MustCompile(`\bissue_facts\b`)

// otherFactsProjects and otherFactsRows are the rows of other projects this test puts in
// issue_facts before it takes the second plan. A deployment holds many projects' rows in the one
// table, and which plan Postgres takes for `where project_key = $1` depends on how much of the
// table one project is. The first plan is taken over the one project's rows alone, the second
// over ten projects' rows, and both are recorded.
const (
	otherFactsProjects = 9
	otherFactsRows     = 210
)

// boardFactsReads is every statement of the recorded request that reads the issue_facts table.
func boardFactsReads(ran []sentStatement) []sentStatement {
	reads := []sentStatement{}
	for _, statement := range ran {
		if factsTableRead.MatchString(statement.sql) {
			reads = append(reads, statement)
		}
	}
	return reads
}

// TestTheBoardsFactsReadIsAnIndexReadOfIssueFacts: the board's reads of the stored facts read
// issue_facts through index ranges of the one project they name, in three arms that share no row
// and are keyed on closed_at (R22), the arm of the open rows a read of its own that tests no list
// of cards or roots on them; they scan the table nowhere and read the project's range under no
// condition nowhere; and they read neither the event log nor the daemon's observations.
//
// Which index serves each arm is the planner's at the size it is given, and this rig is the facts'
// own (210 rows of the board's project, 42 of them open, beside nine other projects' 210): every
// index of issue_facts leads with project_key, so at this size the planner may answer an arm
// through another of them, and it still reads one project's rows through an index. The arms are
// held to their own indexes — issue_facts_closed for the open rows, issue_facts_root for the
// trees and the primary key for the cards — where the question is answered, at a size like
// INFRA's 13,000 rows (legionfacts' TestTheBoardsReadReadsItsRowsByKeyAndByRootAlone, over
// 14,000 rows).
//
// The statement explained is the statement the request itself ran: the server reads through a
// traced pool, the request's statements are recorded with their arguments, and every one of them
// that names issue_facts is explained with those arguments. So no copy of the read can drift from
// the read.
//
// Two plans are taken. The first is over the one project's rows alone, which is what a deployment
// of one project holds; the second is over ten projects' rows, which is what Dispatch holds: which
// plan Postgres takes depends on how much of the table the one project is, and reading a whole
// table every row of which is wanted is the right plan for that table, so the second is the one
// held to reading by index.
func TestTheBoardsFactsReadIsAnIndexReadOfIssueFacts(t *testing.T) {
	t.Parallel()
	log := &statementLog{}
	handler, database, fixture := boardAtInfraSize(t, testServerOptions{store: storetest.TracedStore(t, storetest.Open(t), log)})
	target := "/api/v1/projects/" + fixture.Project + "/legion/board"
	analyzeFacts := func() {
		if _, err := database.Pool.Exec(t.Context(), `analyze issue_facts`); err != nil {
			t.Fatalf("analyze issue_facts: %v", err)
		}
	}

	// The plans of the request's own reads, at each of the two populations.
	examined := 0
	for _, population := range []string{"one project's rows", "ten projects' rows"} {
		analyzeFacts()
		log.reset()
		if response := dispatchRequest(t, handler, http.MethodGet, target, nil, "alice"); response.Code != http.StatusOK {
			t.Fatalf("GET the board: status=%d body=%s", response.Code, response.Body.String())
		}
		reads := boardFactsReads(log.statements())
		if len(reads) == 0 {
			t.Fatalf("the board read of %s ran no statement naming issue_facts, so there is no plan to judge", population)
		}
		var rows int
		if err := database.Pool.QueryRow(t.Context(), `select count(*) from issue_facts`).Scan(&rows); err != nil {
			t.Fatalf("count the stored rows: %v", err)
		}
		openReads := 0
		for _, read := range reads {
			plan := customBoardRead(t, database, read)
			text := explaintest.Outline(t, plan)
			examined++
			relations := planRelations(plan)
			t.Logf("over %s (%d rows in issue_facts), the board's read\n%s\nplans as:\n%s",
				population, rows, strings.TrimSpace(read.sql), text)
			for _, forbidden := range []string{"events", "legion_observations"} {
				if slices.Contains(relations, forbidden) {
					t.Errorf("the board's read of the stored facts reads %s:\n%s", forbidden, text)
				}
			}
			scans := explaintest.IndexScans(t, plan)
			if population != "ten projects' rows" {
				continue
			}
			if explaintest.SeqScansRelation(t, plan, "issue_facts") {
				t.Errorf("over ten projects' rows the board's read of the stored facts scans issue_facts:\n%s", text)
			}
			if unkeyed := explaintest.ScansWithoutIndexCond(t, plan); len(unkeyed) > 0 {
				t.Errorf("over ten projects' rows the board's read of the stored facts reads %v under no index condition:\n%s",
					unkeyed, text)
			}
			for _, scan := range scans {
				if !strings.Contains(scan.Cond, "project_key") {
					t.Errorf("over ten projects' rows the board's read takes %s keyed by %q, which names no project: it reads more than the board's project:\n%s",
						scan, scan.Cond, text)
				}
				t.Logf("the read takes %s, keyed by %s", scan, scan.Cond)
			}
			openReads += openRowsTestNoList(t, plan, text)
		}
		if population == "ten projects' rows" && openReads == 0 {
			t.Errorf("over ten projects' rows no read of the board's request reads the open rows under a condition naming closed_at IS NULL")
		}
		if population == "one project's rows" {
			seedOtherProjectsFacts(t, database, fixture.Project)
		}
	}
	if examined == 0 {
		t.Fatal("no plan was examined, so this measurement counts nothing")
	}
	t.Logf("%d plans examined, each of a statement the board's own request ran", examined)
}

// listTest matches a condition that tests a value against a list, `= ANY (…)` or `<> ALL (…)`.
var listTest = regexp.MustCompile(`\b(ANY|ALL) \(`)

// openRowsTestNoList holds a plan of one of the board's reads of the stored facts to answering the
// open rows with no list tested on them, and answers how many of its nodes read them: an open row
// is answered whatever cards and trees the board shows, so its read names neither list, and a
// filter that did would test each of the project's open rows against every card or root, which
// under a generic plan scans the list for each row rather than hashing it.
//
// The open arm is the node that names closed_at IS NULL, in its index condition where the index
// answers it and in its filter where the node tests it (`closed_at IS NOT NULL`, the other arms',
// holds no such text). Which index serves it is the planner's, so the node is found by that
// condition and not by an index name.
func openRowsTestNoList(t *testing.T, plan json.RawMessage, text string) int {
	t.Helper()
	open := 0
	for _, node := range explaintest.Nodes(t, plan) {
		conditions := node.IndexCond + " " + node.RecheckCond + " " + node.Filter
		if !strings.Contains(conditions, "closed_at IS NULL") {
			continue
		}
		open++
		if listTest.MatchString(conditions) {
			t.Errorf("the board's read of the open rows tests a list on each of them (%s under %q, filter %q):\n%s",
				node, node.IndexCond, node.Filter, text)
		}
	}
	return open
}

// boardReadRuns is how many times TestTheBoardsFactsReadUnderAGenericPlanStaysWithinItsBudget
// runs the read under each plan mode, of which it takes the median.
const boardReadRuns = 11

// planMilliseconds is how long an analyzed plan's root node ran, in milliseconds: the time the
// statement's execution took, less the planning.
func planMilliseconds(t *testing.T, plan json.RawMessage) float64 {
	t.Helper()
	var node struct {
		Total float64 `json:"Actual Total Time"`
	}
	if err := json.Unmarshal(plan, &node); err != nil {
		t.Fatalf("read a plan's time: %v", err)
	}
	return node.Total
}

// customBoardRead runs the statement the board's request ran, with its arguments, under
// `explain (analyze, buffers)` in a transaction it rolls back, under the settings each of the
// board's reads of the stored facts runs with (legionfacts.BoardReadSettings), so the test and the
// read cannot differ in them, and answers its plan. An EXPLAIN that binds its own arguments is
// planned for their values whatever the plan cache's mode, so this is the plan with the values,
// beside the generic plan the read itself runs.
func customBoardRead(t *testing.T, database *store.Store, ran sentStatement) json.RawMessage {
	t.Helper()
	return explaintest.AnalyzedPlanUnder(t, t.Context(), database.Pool, ran.sql, []string{legionfacts.BoardReadSettings}, ran.args...)
}

// boardReadLiterals is a board read's arguments, written as the literals an EXECUTE of the
// prepared statement takes, each quoted by Postgres itself, and their types: the project, for the
// read of the open rows, and the project and the lists of the cards' keys and of their trees'
// roots, for the read of the closed rows.
func boardReadLiterals(t *testing.T, database *store.Store, args []any) (types, literals []string) {
	t.Helper()
	switch len(args) {
	case 1:
		var project string
		if err := database.Pool.QueryRow(t.Context(), `select quote_literal($1::text)`, args...).Scan(&project); err != nil {
			t.Fatalf("quote the board read's argument: %v", err)
		}
		return []string{"text"}, []string{project}
	case 3:
		var project, keys, roots string
		if err := database.Pool.QueryRow(t.Context(),
			`select quote_literal($1::text), quote_literal($2::text[]::text), quote_literal($3::text[]::text)`,
			args...).Scan(&project, &keys, &roots); err != nil {
			t.Fatalf("quote the board read's arguments: %v", err)
		}
		return []string{"text", "text[]", "text[]"}, []string{project, keys + "::text[]", roots + "::text[]"}
	}
	t.Fatalf("a board read of the stored facts ran with %d arguments, want the project alone or the project, the keys and the roots", len(args))
	return nil, nil
}

// TestTheBoardsFactsReadUnderAGenericPlanStaysWithinItsBudget: the board's two reads of the
// stored facts, the statements its request runs with their own arguments, the read of the open
// rows and the read of the closed rows of what it shows, keep their shape under the generic plan,
// the plan the reads run (legionfacts.BoardReadSettings forces it): the read of the open rows
// tests no list of cards or roots on them (openRowsTestNoList). An earlier shape left the rows of
// the cards and the trees out of the open rows, which tested both lists on every open row, and a
// generic plan scans a list for each row it tests rather than hashing it: over 4,300 open rows that
// read took 119 to 168 ms (legionfacts' openWhere). That shape is the budget this test holds.
//
// Each read runs boardReadRuns times under each mode, under the reads' own settings
// (legionfacts.BoardReadSettings), and its median execution is recorded with the plan, so the
// record of each run says whether the plan mode moves a read's cost. No time is held to a bound:
// at the rig's 42 open rows the shape above costs a few milliseconds at most, which a loaded
// machine's noise hides, so a bound would trip on load and never on the shape. k14 measures the
// two reads' time at root R14's size.
func TestTheBoardsFactsReadUnderAGenericPlanStaysWithinItsBudget(t *testing.T) {
	// Not parallel: the medians it records compare the wall-clock cost of the two plan modes, which
	// the package's parallel tests would share the machine with.
	log := &statementLog{}
	handler, database, fixture := boardAtInfraSize(t, testServerOptions{store: storetest.TracedStore(t, storetest.Open(t), log)})
	ctx := t.Context()
	if _, err := database.Pool.Exec(ctx, `analyze issue_facts`); err != nil {
		t.Fatalf("analyze issue_facts: %v", err)
	}
	log.reset()
	if response := dispatchRequest(t, handler, http.MethodGet, "/api/v1/projects/"+fixture.Project+"/legion/board", nil, "alice"); response.Code != http.StatusOK {
		t.Fatalf("GET the board: status=%d body=%s", response.Code, response.Body.String())
	}
	reads := boardFactsReads(log.statements())
	if len(reads) != 2 {
		t.Fatalf("the board's request ran %d statements naming issue_facts, want its two reads of the stored facts", len(reads))
	}
	var open, rows int
	if err := database.Pool.QueryRow(ctx, `select count(*) filter (where closed_at is null), count(*) from issue_facts where project_key = $1`,
		fixture.Project).Scan(&open, &rows); err != nil {
		t.Fatalf("count the stored rows: %v", err)
	}
	connection, err := database.Pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire a connection for the generic plans: %v", err)
	}
	defer connection.Release()

	medians := map[string]float64{}
	keys, roots, openArms := 0, 0, 0
	for index, read := range reads {
		types, literals := boardReadLiterals(t, database, read.args)
		if len(read.args) == 3 {
			keys, roots = len(read.args[1].([]string)), len(read.args[2].([]string))
		}
		for _, mode := range []struct {
			name string
			plan func(run int) json.RawMessage
		}{
			{"custom", func(int) json.RawMessage { return customBoardRead(t, database, read) }},
			{"generic", func(run int) json.RawMessage {
				return explaintest.AnalyzedGenericPlan(t, ctx, connection, fmt.Sprintf("board_facts_read_%d_%d", index, run), read.sql,
					types, literals, legionfacts.BoardReadSettings)
			}},
		} {
			taken := make([]float64, 0, boardReadRuns)
			var last json.RawMessage
			for run := range boardReadRuns {
				last = mode.plan(run)
				taken = append(taken, planMilliseconds(t, last))
			}
			slices.Sort(taken)
			median := taken[len(taken)/2]
			medians[mode.name] += median
			t.Logf("under the %s plan the board's read\n%s\nran %d times, median %.3f ms, fastest %.3f ms, slowest %.3f ms; its last plan:\n%s",
				mode.name, strings.TrimSpace(read.sql), boardReadRuns, median, taken[0], taken[len(taken)-1], explaintest.Outline(t, last))
			for _, node := range explaintest.Nodes(t, last) {
				if node.Relation == "issue_facts" {
					t.Logf("  %s: condition %q, filter %q, %g rows a loop over %g loops, %g removed by the filter a loop",
						node, node.IndexCond, node.Filter, node.Rows, node.Loops, node.RowsRemovedByFilter)
				}
			}
			if mode.name == "generic" {
				openArms += openRowsTestNoList(t, last, explaintest.Outline(t, last))
			}
		}
	}
	if openArms == 0 {
		t.Errorf("under the generic plan no read of the board's request reads the open rows under a condition naming closed_at IS NULL, so the shape this test holds is not where it reads it")
	}
	t.Logf("project %s: %d stored rows, %d open; the read of the closed rows names %d card keys and %d roots; medians %.3f ms together under the custom plan and %.3f ms under the generic plan; %d nodes of the generic plans read the open rows, testing no list",
		fixture.Project, rows, open, keys, roots, medians["custom"], medians["generic"], openArms)
}

// eventLogRead and observationsRead match a statement that reads the event log and one that
// reads the daemon's observations.
var (
	eventLogRead     = regexp.MustCompile(`\bevents\b`)
	observationsRead = regexp.MustCompile(`\blegion_observations\b`)
)

// TestTheBoardsFactsReadStandsApartFromItsCardReads: no statement of the board's request reads
// the stored facts and the event log, or the stored facts and the daemon's observations,
// together.
//
// The board answers two things: the stored facts, which it reads from issue_facts, and the cards,
// which the daemon's state draws (dispatch://INFRA-1077). The card half reads the daemon's
// observations, and the tree walk's phase-work read reads the event log, so the request does
// reach both tables. This records every statement it ran and holds the two halves apart: a
// statement that read a fact out of the event log would be a fact computed on the request path,
// and there is none.
func TestTheBoardsFactsReadStandsApartFromItsCardReads(t *testing.T) {
	t.Parallel()
	log := &statementLog{}
	handler, _, fixture := boardAtInfraSize(t, testServerOptions{store: storetest.TracedStore(t, storetest.Open(t), log)})

	log.reset()
	if response := dispatchRequest(t, handler, http.MethodGet,
		"/api/v1/projects/"+fixture.Project+"/legion/board", nil, "alice"); response.Code != http.StatusOK {
		t.Fatalf("GET the board: status=%d", response.Code)
	}

	ran := log.statements()
	facts, eventLog, observations := 0, 0, 0
	for _, statement := range ran {
		reads := []string{}
		if factsTableRead.MatchString(statement.sql) {
			facts++
			reads = append(reads, "issue_facts")
		}
		if eventLogRead.MatchString(statement.sql) {
			eventLog++
			reads = append(reads, "events")
		}
		if observationsRead.MatchString(statement.sql) {
			observations++
			reads = append(reads, "legion_observations")
		}
		if len(reads) < 2 {
			continue
		}
		t.Errorf("one statement of the board's request reads %s together:\n%s",
			strings.Join(reads, " and "), strings.TrimSpace(statement.sql))
	}
	if facts == 0 {
		t.Fatal("the board's request ran no statement reading issue_facts, so this measurement counts nothing")
	}
	t.Logf("the board's request ran %d statements: %d read issue_facts, %d read the event log, %d read legion_observations, and none reads the stored facts beside either",
		len(ran), facts, eventLog, observations)
}

// seedOtherProjectsFacts writes the stored rows of nine other projects, so the board's project is
// a tenth of the table rather than the whole of it: the deployment holds many projects, and which
// plan Postgres takes for one project's rows depends on that.
func seedOtherProjectsFacts(t *testing.T, database *store.Store, except string) {
	t.Helper()
	keys := make([]string, 0, otherFactsProjects)
	for index := range otherFactsProjects {
		keys = append(keys, fmt.Sprintf("OTHER%d", index))
	}
	if slices.Contains(keys, except) {
		t.Fatalf("the filler projects name the board's own project %s", except)
	}
	if _, err := database.Pool.Exec(t.Context(), `
		insert into issue_facts (project_key, issue_key, opened_at, hours_by_phase, work_hours,
		                         review_rounds, root_key, tree_depth, slot_hours, updated_at)
		select project, project || '-' || number, now() - interval '30 days', '{}'::jsonb, 1.5,
		       1, project || '-1', 1, 0.5, now()
		from unnest($1::text[]) as project, generate_series(1, $2::int) as number
	`, keys, otherFactsRows); err != nil {
		t.Fatalf("write the other projects' stored rows: %v", err)
	}
}

// TestTwoLegionBoardReadsThirtySecondsApartGrowEachOpenIssueByTheClock: with the facts consumer
// stopped, two board reads at clocks thirty seconds apart answer each open issue's work time grown
// by the clock time between them at the rate its row stores, and each closed issue's unchanged,
// and no row is written between them (k23).
//
// That is the one computation the read makes: an open issue's row holds its facts closed at the
// newest input they read and how fast each grows after it, and the read closes each at its own
// clock (legionfacts.Row.At). The consumer is the one writer of the rows, and the rig stopped it,
// so nothing moved the rows between the two reads, and the clock is all that moved the answers.
// The two reads are the GET's own read and compute (readLegionBoard, legionBoardCompute), given
// the two clocks, so the test waits for no clock to pass; at least one open issue must grow, or
// the two reads compare nothing the clock moves.
func TestTwoLegionBoardReadsThirtySecondsApartGrowEachOpenIssueByTheClock(t *testing.T) {
	t.Parallel()
	_, database, fixture := boardAtInfraSize(t, testServerOptions{})
	rates := map[string]float64{}
	rows, err := database.Pool.Query(t.Context(),
		`select issue_key, coalesce((growth->>'work_hours')::double precision, 0) from issue_facts where project_key = $1`, fixture.Project)
	if err != nil {
		t.Fatalf("read the stored growth: %v", err)
	}
	var key string
	var rate float64
	if _, err := pgx.ForEachRow(rows, []any{&key, &rate}, func() error {
		rates[key] = rate
		return nil
	}); err != nil {
		t.Fatalf("read the stored growth: %v", err)
	}
	written := func() (count int64, newest time.Time) {
		t.Helper()
		if err := database.Pool.QueryRow(t.Context(),
			`select count(*), coalesce(max(updated_at), 'epoch') from issue_facts`).Scan(&count, &newest); err != nil {
			t.Fatalf("read the stored rows' writes: %v", err)
		}
		return count, newest
	}
	countBefore, newestBefore := written()

	served := directServer(Deps{Store: database})
	read := func(at time.Time) legionBoardResponse {
		t.Helper()
		population, err := served.readLegionBoard(t.Context(), fixture.Project, at)
		if err != nil {
			t.Fatalf("read the board at %s: %v", at, err)
		}
		return legionBoardCompute(population, at)
	}
	firstAt := time.Now().UTC()
	first, second := read(firstAt), read(firstAt.Add(30*time.Second))
	apart := second.ComputedAt.Sub(first.ComputedAt)

	open, grew, closed, wrong := 0, 0, 0, 0
	for _, key := range slices.Sorted(maps.Keys(first.Issues)) {
		was := first.Issues[key]
		now, has := second.Issues[key]
		if !has {
			t.Errorf("%s holds an entry in the first read and none in the second", key)
			continue
		}
		want := was.WorkHours
		if was.ClosedAt == nil {
			open++
			want += rates[key] * apart.Hours()
		} else {
			closed++
		}
		if math.Abs(now.WorkHours-want) > 1e-3 {
			wrong++
			t.Errorf("%s (closed %t): the first read says %g work hours and the second, %s later, says %g, want %g",
				key, was.ClosedAt != nil, was.WorkHours, apart, now.WorkHours, want)
		}
		if was.ClosedAt == nil && rates[key] > 0 && now.WorkHours > was.WorkHours {
			grew++
		}
	}
	if open == 0 || closed == 0 {
		t.Fatalf("the board holds %d open and %d closed issues, so the two reads compare too little", open, closed)
	}
	if grew == 0 {
		t.Errorf("no open issue's work time grew between the two reads, %s apart, so they show nothing of the clock: %d open issues, none with a stored rate it grew by", apart, open)
	}
	if countAfter, newestAfter := written(); countAfter != countBefore || !newestAfter.Equal(newestBefore) {
		t.Errorf("a row was written between the two reads: %d rows newest %s before, %d newest %s after",
			countBefore, newestBefore, countAfter, newestAfter)
	}
	t.Logf("two reads %s apart, the consumer stopped: %d open issues, %d of them grown by their rate times the time between, %d closed issues unchanged, %d wrong; no row written between them; the project holds %d issues",
		apart, open, grew, closed, wrong, len(fixture.Keys))
}

// storedFactsRead matches a statement that reads the stored facts or the facts consumer's
// cursors, which is what a process that held the facts between calls would read on its first
// read and not on the reads after it.
var storedFactsRead = regexp.MustCompile(`\bissue_facts(_cursor)?\b`)

// boardWarmReads is how many reads the warm process serves before the read of record: more than
// the five runs after which pgx's cached statements may settle on a generic plan.
const boardWarmReads = 10

// TestAFreshProcessFirstBoardReadIsAsFastAsAWarmOne: the first board read of a process that has
// served none runs the statements of the stored facts that the read of a process that has served
// reads for a while runs, one for one.
//
// A process that held the facts between calls would read them on its first read and not on the
// reads after it, because the first would fill what the rest read, so a warm read would run fewer
// statements of them than a fresh one. The second process here is the deployment's second
// envoy-dispatch task: the same database, a pool of its own (storetest.TracedStore) and every
// cache of its own empty. Each read's time is recorded beside its statements and held to no
// bound: one sample of each after a loaded machine's other work says nothing of the order of
// either, and k14 measures the read's time at root R14's size.
func TestAFreshProcessFirstBoardReadIsAsFastAsAWarmOne(t *testing.T) {
	// Not parallel: it records the wall-clock time of a warm read and of a fresh process's first
	// read, which the package's parallel tests would share the machine with.
	warmLog, freshLog := &statementLog{}, &statementLog{}
	handler, database, fixture := boardAtInfraSize(t, testServerOptions{store: storetest.TracedStore(t, storetest.Open(t), warmLog)})
	target := "/api/v1/projects/" + fixture.Project + "/legion/board"
	read := func(served http.Handler, log *statementLog) ([]string, time.Duration) {
		t.Helper()
		log.reset()
		started := time.Now()
		if response := dispatchRequest(t, served, http.MethodGet, target, nil, "alice"); response.Code != http.StatusOK {
			t.Fatalf("GET the board: status=%d body=%s", response.Code, response.Body.String())
		}
		took := time.Since(started)
		facts := []string{}
		for _, statement := range log.statements() {
			if storedFactsRead.MatchString(statement.sql) {
				facts = append(facts, strings.TrimSpace(statement.sql))
			}
		}
		slices.Sort(facts)
		return facts, took
	}

	// The warm process: it has served reads for a while, and the read of record is the one after
	// them.
	for range boardWarmReads {
		read(handler, warmLog)
	}
	warm, warmTook := read(handler, warmLog)

	// The fresh process: a second server on the same database, its own pool and its own caches,
	// on the first read it ever serves.
	other, _, _ := newTestServer(t, testServerOptions{store: storetest.TracedStore(t, database, freshLog)})
	fresh, freshTook := read(other, freshLog)

	if len(warm) == 0 {
		t.Fatal("the warm read ran no statement of the stored facts, so the two reads compare nothing")
	}
	if !slices.Equal(fresh, warm) {
		t.Errorf("the fresh process's first read runs the statements of the stored facts\n%s\nand a warm read\n%s\nwant the same statements: a process holds no facts between calls",
			strings.Join(fresh, "\n---\n"), strings.Join(warm, "\n---\n"))
	}
	t.Logf("after %d reads served, a warm read of %s's board ran %d statements of the stored facts in %s; a fresh process's first read of the same board ran %d in %s",
		boardWarmReads, fixture.Project, len(warm), warmTook.Round(100*time.Microsecond), len(fresh), freshTook.Round(100*time.Microsecond))
}

// sourceHit is one line one search matched.
type sourceHit struct {
	file string
	line int
	text string
}

func (h sourceHit) String() string {
	return fmt.Sprintf("%s:%d: %s", h.file, h.line, strings.TrimSpace(h.text))
}

// searchSource answers every line of files that matches want, and also matches with where with is
// given, with how many lines it read. A search over files it cannot read fails the test rather
// than answering nothing: a search that examined nothing is no evidence.
func searchSource(t *testing.T, files []string, want, with *regexp.Regexp) ([]sourceHit, int) {
	t.Helper()
	hits, read := []sourceHit{}, 0
	for _, file := range files {
		body, err := os.ReadFile(file)
		if err != nil {
			t.Fatalf("read %s for the search: %v", file, err)
		}
		for index, line := range strings.Split(string(body), "\n") {
			read++
			if !want.MatchString(line) {
				continue
			}
			if with != nil && !with.MatchString(line) {
				continue
			}
			hits = append(hits, sourceHit{file: file, line: index + 1, text: line})
		}
	}
	if read == 0 {
		t.Fatalf("the search read no line of %v", files)
	}
	return hits, read
}

// boardReadPathFiles is every file that holds a function the board's GET runs below the router:
//
//   - the api package's own files, the handler, the reads it makes and the body it writes among
//     them (legion_board.go, and legion_board_json.go's encoding of each issues entry), the read
//     of the phase work of the issues its tree walk climbs onto as well (readPhaseWork);
//   - the legion package's own files, every rule the board calls: the settings read, the column an
//     issue stands in, why a card waits and its place in the waiting line (waiting_line.go), and
//     the tree walk;
//   - legionfacts/store.go, which holds ReadOpen and ReadShownClosed, the board's two reads of the
//     stored rows, and legionfacts/stored_numbers.go, the decode of a read row's hours and growth;
//   - legionfacts/close.go and legion/metrics/grow.go, the close of each open part of a row at the
//     read's own clock (boardCloseFiles), the one computation the read makes.
//
// The api and legion packages are listed from the packages themselves (packageGoFiles) and taken
// whole rather than by the files the board reaches, so the search is wider than the path rather
// than narrower, and a file either package gains is searched once it exists.
func boardReadPathFiles(t *testing.T) []string {
	t.Helper()
	files := append(packageGoFiles(t, "."), packageGoFiles(t, "../legion")...)
	files = append(files, "../legionfacts/store.go", "../legionfacts/stored_numbers.go")
	return append(files, boardCloseFiles...)
}

// packageGoFiles is every Go file of the package in dir that go build compiles, its test files
// left out, each as a path from this package's directory. go/build reads the directory and the
// files' build constraints itself, and starts no go command.
func packageGoFiles(t *testing.T, dir string) []string {
	t.Helper()
	listed, err := build.ImportDir(dir, 0)
	if err != nil {
		t.Fatalf("list the Go files of the package in %s: %v", dir, err)
	}
	files := make([]string, 0, len(listed.GoFiles))
	for _, name := range listed.GoFiles {
		files = append(files, filepath.Join(dir, name))
	}
	return files
}

// boardCloseFiles is the close of a stored row at the read's own clock (legionfacts.Row.At and
// metrics.IssueFacts.Grown), the one place on the read path a length of time may meet a stored
// fact (R21).
var boardCloseFiles = []string{"../legionfacts/close.go", "../legion/metrics/grow.go"}

var (
	// computesAFact matches a call into the one computation of the Legion facts: an exported
	// function of the metrics package, or legionfacts' own Compute or ComputeProject.
	computesAFact = regexp.MustCompile(`\bmetrics\.[A-Z]\w*\(|\blegionfacts\.Compute\w*\(|(?:^|[^.\w])Compute(?:Project)?\(`)
	// elapsedTime matches a line that turns the clock into a length: what an open issue's hours
	// are made of.
	elapsedTime = regexp.MustCompile(`time\.Since\(|\.Sub\(|\.Hours\(\)|\.Minutes\(\)|\.Seconds\(\)`)
	// storedValue matches a line that names one of the stored facts, by the wire's name or the
	// computation's (PhaseHours, which the board's HoursByPhase carries). A line that matches both
	// this and elapsedTime adds elapsed time to a stored value.
	storedValue = regexp.MustCompile(`WorkHours|HoursByPhase|PhaseHours|SlotHours|ReviewRounds|TreeDepth|RootKey|work_hours|hours_by_phase|slot_hours`)
	// cachedFacts matches a struct field whose type holds the stored facts or the population
	// they are computed from.
	cachedFacts = regexp.MustCompile(`legionfacts\.Row|metrics\.Population|\[\]Row\b|map\[string\]Row\b`)
)

// TestNoCodeOnTheBoardsReadPathComputesAFact: three searches over the board's read path, each
// with the control that shows it finds what it looks for.
//
// The three are what checks k2 and k23 name: no code on the request path computes a fact, none
// adds elapsed time to a stored value but the close of each open part at the read's own clock
// (boardCloseFiles), and none holds a cached population. Each search prints every line it
// matched, so a reader judges the finding rather than taking a count. Each control runs the same
// search over code that does hold what the search looks for, so finding nothing on the read path
// is a reading and not an empty answer.
func TestNoCodeOnTheBoardsReadPathComputesAFact(t *testing.T) {
	t.Parallel()
	files := boardReadPathFiles(t)
	t.Logf("the board's read path: %d files, %s", len(files), strings.Join(files, ", "))
	// 1. A call that computes a fact.
	hits, lines := searchSource(t, files, computesAFact, nil)
	for _, hit := range hits {
		t.Errorf("the board's read path computes a fact: %s", hit)
	}
	t.Logf("search 1, a call into the fact computation (%s): %d lines of %d files read, %d matched",
		computesAFact, lines, len(files), len(hits))
	control, controlLines := searchSource(t, []string{"../legionfacts/facts.go"}, computesAFact, nil)
	if len(control) == 0 {
		t.Errorf("the control found no call in legionfacts/facts.go, which computes the facts, so search 1 proves nothing")
	}
	for _, hit := range control {
		t.Logf("search 1's control (legionfacts/facts.go, the consumer's computation): %s", hit)
	}
	t.Logf("search 1's control read %d lines and matched %d", controlLines, len(control))

	// 2. Elapsed time added to a stored value, anywhere but the close.
	elapsed, lines := searchSource(t, files, elapsedTime, nil)
	hits = nil
	for _, hit := range elapsed {
		if !storedValue.MatchString(hit.text) {
			continue
		}
		hits = append(hits, hit)
		if !slices.Contains(boardCloseFiles, hit.file) {
			t.Errorf("the board's read path adds elapsed time to a stored value outside the close: %s", hit)
		}
	}
	t.Logf("search 2, elapsed time on a line that names a stored fact (%s, with %s): %d lines read, %d lines make a length at all, %d of them name a stored fact",
		elapsedTime, storedValue, lines, len(elapsed), len(hits))
	closing := 0
	for _, hit := range elapsed {
		if slices.Contains(boardCloseFiles, hit.file) {
			closing++
			t.Logf("search 2 read this line of the close, the one computation of the read: %s", hit)
			continue
		}
		t.Logf("search 2 read this line, which makes a length and names no stored fact: %s", hit)
	}
	if closing == 0 {
		t.Errorf("no line of %v makes a length of time, so the close the read makes is not where search 2 reads it", boardCloseFiles)
	}
	if closes, _ := searchSource(t, []string{"../legionfacts/store.go"}, regexp.MustCompile(`\.At\(at\)`), nil); len(closes) == 0 {
		t.Errorf("legionfacts/store.go closes no row it reads at the read's clock (Row.At), so the board would serve the rows as stored")
	}
	control, controlLines = searchSource(t, []string{"../legion/legiontest/legiontest.go"}, elapsedTime, storedValue)
	if len(control) == 0 {
		t.Errorf("the control found no line in legiontest.go, which makes a slot's hours out of two moments, so search 2 proves nothing")
	}
	for _, hit := range control {
		t.Logf("search 2's control (legiontest.go, which makes hours from elapsed time): %s", hit)
	}
	t.Logf("search 2's control read %d lines and matched %d", controlLines, len(control))

	// 3. A cached population: a field of the server, which is what lives between requests.
	fields := serverFields(t)
	if !slices.ContainsFunc(fields, func(field sourceHit) bool {
		return strings.Contains(field.text, "searchPipeline")
	}) {
		t.Fatal("serverFields did not read searchPipeline from serverSearchState")
	}
	if len(fields) == 0 {
		t.Fatal("no field of type server was read, so search 3 counts nothing")
	}
	held := []sourceHit{}
	for _, field := range fields {
		if cachedFacts.MatchString(field.text) {
			held = append(held, field)
		}
	}
	for _, hit := range held {
		t.Errorf("the server holds the facts between requests: %s", hit)
	}
	t.Logf("search 3, a field of type server whose type holds the facts or the population (%s): %d fields read, %d matched",
		cachedFacts, len(fields), len(held))
	for _, field := range fields {
		if strings.Contains(strings.ToLower(field.text), "legion") {
			t.Logf("search 3 read this Legion field of the server, which holds issue keys and no fact: %s", field)
		}
	}
	control, controlLines = searchSource(t, []string{"legion_board.go"}, cachedFacts, nil)
	if len(control) == 0 {
		t.Errorf("the control found no field holding the facts in legion_board.go, whose per-request population holds them, so search 3 proves nothing")
	}
	for _, hit := range control {
		t.Logf("search 3's control (legion_board.go's per-request population, which does hold the rows): %s", hit)
	}
	t.Logf("search 3's control read %d lines and matched %d", controlLines, len(control))
}

// serverFields is every named field server holds between requests, including fields promoted
// through the state structs it embeds. An embedded state struct the package cannot read fails the
// search rather than leaving a future cached fact unseen.
func serverFields(t *testing.T) []sourceHit {
	t.Helper()
	type structDecl struct {
		file   string
		body   []byte
		fields *ast.FieldList
	}

	fset := token.NewFileSet()
	structs := map[string]structDecl{}
	for _, path := range packageGoFiles(t, ".") {
		body, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		parsed, err := parser.ParseFile(fset, path, body, parser.SkipObjectResolution)
		if err != nil {
			t.Fatalf("parse %s: %v", path, err)
		}
		for _, declaration := range parsed.Decls {
			general, ok := declaration.(*ast.GenDecl)
			if !ok || general.Tok != token.TYPE {
				continue
			}
			for _, specification := range general.Specs {
				typeSpec, ok := specification.(*ast.TypeSpec)
				if !ok {
					continue
				}
				structType, ok := typeSpec.Type.(*ast.StructType)
				if !ok {
					continue
				}
				structs[typeSpec.Name.Name] = structDecl{
					file: filepath.Base(path), body: body, fields: structType.Fields,
				}
			}
		}
	}

	fields := []sourceHit{}
	visited := map[string]bool{}
	var addFields func(string)
	addFields = func(name string) {
		if visited[name] {
			return
		}
		visited[name] = true
		declaration, ok := structs[name]
		if !ok {
			t.Fatalf("server field state %s has no struct declaration in this package", name)
		}
		lines := strings.Split(string(declaration.body), "\n")
		for _, field := range declaration.fields.List {
			if len(field.Names) == 0 {
				embedded, ok := field.Type.(*ast.Ident)
				if !ok {
					t.Fatalf("server field state %s embeds a non-local type", name)
				}
				addFields(embedded.Name)
				continue
			}
			start := fset.Position(field.Pos()).Line
			end := fset.Position(field.End()).Line
			if start < 1 || end < start || end > len(lines) {
				t.Fatalf("server field %s has unreadable source position", field.Names[0].Name)
			}
			for line := start; line <= end; line++ {
				text := lines[line-1]
				trimmed := strings.TrimSpace(text)
				if trimmed == "" || strings.HasPrefix(trimmed, "//") {
					continue
				}
				fields = append(fields, sourceHit{file: declaration.file, line: line, text: text})
			}
		}
	}
	addFields("server")
	return fields
}
