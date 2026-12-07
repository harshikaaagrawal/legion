//go:build !race

package api

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/store"
)

// What R1 of dispatch://INFRA-5791 reads the priorities read at: 200 reads of each form on one
// connection, after the reads that warm it (prioritiesReadWarmReads), and the 90th percentile of
// them, which the bound of 200 ms is on. The bound is a time, which the race detector stretches,
// so this file is out of the race build, and envoy-go-race-impossible's step "Test what the race
// build cannot run at all or at full size" runs it, on the Postgres its step "Start a Postgres
// that preloads pg_stat_statements" starts (ci_job_reads.py derives the test step's -run list from
// this tag). The test holds no time: c-both-forms' step holds the bound, on the median of three
// build Jobs' readings.
const (
	prioritiesReadReads    = 200
	prioritiesReadQuantile = 0.9
)

// TestThePrioritiesReadAnswersWithinItsBoundOnEveryPlan reads GET /api/v1/priorities and GET
// /api/v1/priorities?summary=true, with no project as the pages send them, on the corpus of
// production's counts (seedPrioritiesReadCorpus), under each of the two plans a connection runs a
// statement with: the generic plan and the plan made for its values, each forced on the one
// connection of the server's pool (newPrioritiesReadServer), which runs with JIT off as
// production's Cloud SQL does.
//
// For each form it first holds the answer to the counts the corpus was built to hold
// (readCorpusAnswerFaults), because a time of a wrong answer shows nothing. Then it times 200
// reads through the server, sign-in and encoding included, and reads the database's time of each
// statement over them from pg_stat_statements. It holds that the connection ran every statement
// of every read under the plan named (requirePlansRun), and then reads each statement's plan on
// that connection under EXPLAIN (ANALYZE, BUFFERS). For each form and plan it prints, once and
// on the test binary's standard output so the line starts with it, as c-both-forms' step reads it,
//
//	c-both-forms: reading: form=<full|summary> plan=<generic|custom> p50=<ms> p90=<ms> db=<ms>
//
// where db is the database's time a read, executing and planning, summed over the read's
// statements, and beside it each statement's database time, its EXPLAIN time and shared buffers,
// the walk's share of both (prioritiesStatementPlan.walk), each part's time and shared buffers
// (prioritiesStatementPlan.partsRead), and its plan. It fails on a wrong answer, on JIT not off,
// on a database time it cannot read and on a read under another plan.
//
// It also holds the shape of each read, and prints it for each form and plan, as c-both-forms'
// step reads it:
//
//	c-both-forms: shape: form=full plan=<generic|custom> statements=<n> round_trips=<n> event_probes=<n> fields=<source> pair=<source>
//	c-both-forms: shape: form=summary plan=<generic|custom> statements=<n> round_trips=<n> event_probes=<n> fields=<source>
//
// statements and round_trips are what the server sent for the counted read, as the trace of
// TestPrioritiesReadSpeed counts them (speedTrace), and event_probes the runs of every scan of
// events_issue_key_seq_key in the read's plans (prioritiesStatementPlan.eventProbes). fields and
// pair say where the form's statement takes its member issues' fields and their newest-event pair
// from, priority_members or issues, as a write of them onto priority_members alone shows
// (prioritiesReadSources). The seed ran both fills of priority_members, so this is the steady
// state: the test fails where a form sends other than 2 statements in 2 round trips, where it
// probes an event, and where it takes a member issue's fields or its pair from anything but
// priority_members.
//
// Last, it holds each form's own statement to the two plans reading alike, the rule this read is
// held under wherever its plans are read (planBuffersRatio), which this test holds for the
// statement each form sends with no project named: it reads at most twice the shared buffers on
// the generic plan that it reads on the plan made for its values. The counts are the top node's,
// hit plus read, of the plan each form's statement was read under above - the EXPLAIN (ANALYZE,
// BUFFERS) that runs on each plan's one connection after that plan's warm reads - so nothing is
// read twice, and it prints one line a form:
//
//	c-both-forms: buffers: form=<full|summary> generic=<n> custom=<n> ratio=<generic/custom>
//
// TestThePrioritiesReadKeepsItsPlansWithAProjectNamed holds every statement of both forms to the
// same ratio with the largest project named; this holds the statement each form sends with none,
// which is what the pages send.
func TestThePrioritiesReadAnswersWithinItsBoundOnEveryPlan(t *testing.T) {
	// Not parallel: it times reads with a wall clock and reads shared-buffer counts, and the
	// clock, the cores and Postgres's shared buffers are the whole process's and server's, which
	// the package's parallel tests use at the same time; it runs before them, alone.
	corpus := seedPrioritiesReadCorpus(t)
	t.Log(corpus.census)
	corpus.census.hold(t)
	buffers := map[string]map[string]float64{}
	for _, plan := range prioritiesReadPlans {
		read := map[string]float64{}
		buffers[plan.name] = read
		t.Run(plan.called, func(t *testing.T) {
			served := newPrioritiesReadServer(t, corpus.database, plan)
			for _, form := range prioritiesReadForms {
				read[form.name] = measurePrioritiesRead(t, corpus, served, form)
			}
		})
	}
	holdPrioritiesReadBuffers(t, buffers)
}

// holdPrioritiesReadBuffers prints what each form's own statement read under the two plans and
// holds the two to planBuffersRatio, from buffers, which the readings above filled: the shared
// buffers of each plan's top node by the plan's name and the form's. A form whose reading is
// missing is one whose subtest stopped, and it is named rather than passed over.
func holdPrioritiesReadBuffers(t *testing.T, buffers map[string]map[string]float64) {
	t.Helper()
	for _, form := range prioritiesReadForms {
		generic, readGeneric := buffers["generic"][form.name]
		custom, readCustom := buffers["custom"][form.name]
		if !readGeneric || !readCustom {
			t.Errorf("%s was not read under both plans (read under the generic plan: %t, under the plan made for its values: %t), so its buffers hold nothing",
				form.called, readGeneric, readCustom)
			continue
		}
		if custom <= 0 {
			t.Errorf("%s reads %.0f shared buffers under the plan made for its values, so the ratio to the generic plan's %.0f is no ratio", form.called, custom, generic)
			continue
		}
		ratio := generic / custom
		fmt.Printf("c-both-forms: buffers: form=%s generic=%.0f custom=%.0f ratio=%.2f\n", form.name, generic, custom, ratio)
		if ratio > planBuffersRatio {
			t.Errorf("%s reads %.0f shared buffers on the generic plan, %.2f times the %.0f it reads on the plan made for its values, want at most %dx",
				form.called, generic, ratio, custom, planBuffersRatio)
		}
	}
}

// measurePrioritiesRead reads form with no project named on served's connection, prints its
// reading, and answers the shared buffers, hit plus read, that the form's own statement read
// under the plan served forces (prioritiesReadFormBuffers).
func measurePrioritiesRead(t *testing.T, corpus readCorpus, served prioritiesReadServer, form prioritiesReadForm) float64 {
	t.Helper()
	target := form.target(nil)
	described := form.called + " under " + served.plan.called
	answer, statements, roundTrips := served.warm(t, target)
	if faults := readCorpusAnswerFaults(decodeBody[model.Priorities](t, answer), form.summary); len(faults) > 0 {
		t.Fatalf("%s answers what the corpus was not built to answer, so its time would show nothing: %v", described, faults)
	}

	ids := prioritiesReadQueryIDs(t, corpus.database, statements)
	before := prioritiesReadStatementTimes(t, corpus.database, ids)
	reads := make([]time.Duration, 0, prioritiesReadReads)
	for range prioritiesReadReads {
		reads = append(reads, served.read(t, target))
	}
	after := prioritiesReadStatementTimes(t, corpus.database, ids)
	served.requirePlansRun(t, statements, prioritiesReadWarmReads+prioritiesReadReads)

	// The database's time of a read is the time its statements took over the reads, which
	// pg_stat_statements must count once a read each: a count of any other number means the
	// reading looked at a statement the reads did not run as one, and its time would be no time.
	database := make([]prioritiesStatementTime, len(statements))
	var executing, planned float64
	for index, statement := range statements {
		counted := prioritiesStatementTime{
			calls:     after[ids[index]].calls - before[ids[index]].calls,
			executing: after[ids[index]].executing - before[ids[index]].executing,
			planned:   after[ids[index]].planned - before[ids[index]].planned,
		}
		if counted.calls != prioritiesReadReads {
			t.Fatalf("cannot read the database's time of %s: pg_stat_statements counted %d calls of %s (query id %d) over %d reads",
				described, counted.calls, statement.name, ids[index], prioritiesReadReads)
		}
		database[index] = counted
		executing += counted.executing
		planned += counted.planned
	}
	plans := make([]prioritiesStatementPlan, len(statements))
	for index, statement := range statements {
		plans[index] = served.explain(t, statement)
	}

	sorted := slices.Clone(reads)
	slices.Sort(sorted)
	p50, p90 := nearestRank(sorted, 0.5), nearestRank(sorted, prioritiesReadQuantile)
	perRead := (executing + planned) / prioritiesReadReads
	fmt.Printf("c-both-forms: reading: form=%s plan=%s p50=%.1f p90=%.1f db=%.1f\n",
		form.name, served.plan.name, readMilliseconds(p50), readMilliseconds(p90), perRead)
	t.Logf("%s: %d reads of %s through the server on one connection after %d warm ones: p50 %.1f ms, p90 %.1f ms, fastest %.1f ms, slowest %.1f ms; the database's time %.1f ms a read, %.1f executing and %.1f planning (pg_stat_statements, %d statements a read)",
		described, len(reads), target, prioritiesReadWarmReads, readMilliseconds(p50), readMilliseconds(p90),
		readMilliseconds(sorted[0]), readMilliseconds(sorted[len(sorted)-1]), perRead,
		executing/prioritiesReadReads, planned/prioritiesReadReads, len(statements))
	for index, statement := range statements {
		plan := plans[index]
		counted := database[index]
		t.Logf("c-both-forms: statement: form=%s plan=%s %s: the database's time %.2f ms a read (%.2f executing, %.2f planning, %d calls); EXPLAIN (ANALYZE, BUFFERS) %.1f ms executing and %.1f planning, %.0f shared buffers (hit %.0f, read %.0f); %s\n%s",
			form.name, served.plan.name, statement.name,
			(counted.executing+counted.planned)/float64(counted.calls), counted.executing/float64(counted.calls), counted.planned/float64(counted.calls), counted.calls,
			plan.milliseconds, plan.planning, plan.buffers(), plan.hit, plan.read, plan.walk(), indentPlan(plan.text))
		t.Logf("c-both-forms: parts: form=%s plan=%s %s: %s", form.name, served.plan.name, statement.name, plan.partsRead())
	}

	probes := 0.0
	for _, plan := range plans {
		probes += plan.eventProbes
	}
	sources := prioritiesReadSources(t, corpus, served, form, target)
	fmt.Printf("c-both-forms: shape: form=%s plan=%s statements=%d round_trips=%d event_probes=%.0f%s\n",
		form.name, served.plan.name, len(statements), roundTrips, probes, sources.shape())
	wantStatements := priorityBodyStatements
	if form.summary {
		wantStatements = prioritySummaryStatements
	}
	if len(statements) != wantStatements || roundTrips != priorityReadRoundTrips {
		t.Errorf("%s sends %d statements in %d round trips, want %d in %d", form.called, len(statements), roundTrips, wantStatements, priorityReadRoundTrips)
	}
	if probes != 0 {
		t.Errorf("%s under %s probes %s %.0f times, want 0 in steady state", form.called, served.plan.called, newestEventIndex, probes)
	}
	sources.hold(t, form.called+" under "+served.plan.called)
	return prioritiesReadFormBuffers(t, form, statements, plans)
}

// prioritiesReadFormBuffers is the shared buffers, hit plus read, that the top node of form's own
// statement read under EXPLAIN (ANALYZE, BUFFERS) on the plan's connection: of the statements the
// read sent, the one whose text is the form's (priorityReadQuery or prioritySummaryQuery), which
// is the statement prioritiesReadStatements names the full or the summary statement. A read that
// sent no such statement is one whose buffers would be another statement's, and stops the test.
func prioritiesReadFormBuffers(t *testing.T, form prioritiesReadForm, statements []prioritiesReadStatement, plans []prioritiesStatementPlan) float64 {
	t.Helper()
	own := priorityReadQuery
	if form.summary {
		own = prioritySummaryQuery
	}
	for index, statement := range statements {
		if statement.sql == own {
			return plans[index].buffers()
		}
	}
	t.Fatalf("%s sent none of its own statement's text, so the buffers held would be another statement's", form.called)
	return 0
}

// prioritiesReadProbe is one value priority_members stores on each row of a member issue
// (migration 20261206010100), with an assignment that writes it otherwise than the issue holds it
// and moves what a read counts or dates from it.
type prioritiesReadProbe struct {
	value, set string
}

// The probes of each form. The fields are those a form reads of its member issues with no project
// named: the full read counts each priority's open issues by status, those of them claimed and
// those closed within the window, and the summary keeps the open issues in backlog or icebox among
// the relations' own. The project is read only where a request names one, and this test names
// none. The pair is the full read's alone, which dates each priority by its member issues' newest
// events; a time later than every event of the corpus, on a row whose pair names its last_seq, is
// the newest event of each priority the issue advances wherever the statement takes the pair from
// the row.
var (
	prioritiesReadFullFieldProbes = []prioritiesReadProbe{
		{"status", "status = 'todo'"},
		{"closed_at", "closed_at = now() - interval '1 day'"},
		{"claimed", "claimed = not claimed"},
	}
	prioritiesReadSummaryFieldProbes = []prioritiesReadProbe{
		{"status", "status = 'todo'"},
		{"closed_at", "closed_at = now() - interval '1 day'"},
	}
	prioritiesReadPairProbe = prioritiesReadProbe{"the newest-event pair", "last_event_at = '2999-12-31 00:00:00+00'"}
)

// prioritiesReadSourced is where a form's statement takes its member issues' fields and their
// newest-event pair from (prioritiesReadSources): priority_members, issues, or, for the fields,
// mixed where it takes some from each. pair is empty for the summary, which reads no pair.
type prioritiesReadSourced struct {
	fields, pair string
	fromIssues   []string
}

// shape is what the shape line prints of s.
func (s prioritiesReadSourced) shape() string {
	shape := " fields=" + s.fields
	if s.pair != "" {
		shape += " pair=" + s.pair
	}
	return shape
}

// hold fails the test where the statement read, which described names, took a member issue's
// field or pair from issues rather than from priority_members.
func (s prioritiesReadSourced) hold(t *testing.T, described string) {
	t.Helper()
	if len(s.fromIssues) > 0 {
		t.Errorf("%s takes %s of its member issues from issues: a write of each onto priority_members alone leaves its answer as it was, want each from priority_members",
			described, strings.Join(s.fromIssues, ", "))
	}
}

// prioritiesReadSources answers where form's statement, as served sends it, takes the fields of its
// member issues and their newest-event pair from. For each value the form reads (the probes above),
// it reads target, writes the value otherwise onto every row of priority_members of one member
// issue and nowhere else, reads target again, writes the issue's own values back onto those rows,
// and reads target a third time. A statement that takes the value from priority_members answers
// otherwise after the write, and one that takes it from issues, as main's text does
// (priorityReadIssuesQuery, prioritySummaryIssuesQuery), answers the same. The third read must
// answer as the first, or a value moved that the probe did not write, and the test stops. The
// member issue is the first by key, of the live priorities' rows, that the probes move: for the
// full read an open issue out of todo whose pair names its last_seq, for the summary an open issue
// in backlog or icebox that states a live priority and inherits none. The probes run after the
// form's readings and plans, and vacuum priority_members after them, so the readings after them
// read the table without the row versions they left.
func prioritiesReadSources(t *testing.T, corpus readCorpus, served prioritiesReadServer, form prioritiesReadForm, target string) prioritiesReadSourced {
	t.Helper()
	ctx := context.Background()
	exec := func(what, sql string, args ...any) {
		t.Helper()
		if _, err := corpus.database.Pool.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	}
	answer := func() []byte {
		t.Helper()
		response := dispatchRequest(t, served.handler, http.MethodGet, target, nil, "alice")
		if response.Code != http.StatusOK {
			t.Fatalf("read %s under %s: status=%d body=%.300s", target, served.plan.called, response.Code, response.Body.String())
		}
		return bytes.Clone(response.Body.Bytes())
	}

	fieldProbes, probes := prioritiesReadFullFieldProbes, append(slices.Clone(prioritiesReadFullFieldProbes), prioritiesReadPairProbe)
	chosen := `select issue_key from priority_members
		where priority_id = any($1::text[]) and closed_at is null and status <> 'todo'
			and last_seq > 0 and last_event_at_seq = last_seq
		order by issue_key collate "C" limit 1`
	if form.summary {
		fieldProbes, probes = prioritiesReadSummaryFieldProbes, prioritiesReadSummaryFieldProbes
		chosen = `select issue_key from priority_members
			where priority_id = any($1::text[]) and own and not inherited and closed_at is null
				and status in (` + store.QuoteLiterals(priorityBacklogStatuses) + `)
			order by issue_key collate "C" limit 1`
	}
	var issue string
	if err := corpus.database.Pool.QueryRow(ctx, chosen, livePriorityIDs(t, corpus.database)).Scan(&issue); err != nil {
		t.Fatalf("choose the member issue whose rows of priority_members the probes of %s write: %v", form.called, err)
	}

	moved := map[string]bool{}
	for _, probe := range probes {
		before := answer()
		exec("write "+probe.value+" of "+issue+" onto its rows of priority_members alone",
			`update priority_members set `+probe.set+` where issue_key = $1`, issue)
		after := answer()
		exec("write "+issue+"'s own values back onto its rows of priority_members", `
			update priority_members m
			set project_key = i.project_key, status = i.status, closed_at = i.closed_at, claimed = i.claimed_by is not null,
			    last_seq = i.last_seq, last_event_at = i.last_event_at, last_event_at_seq = i.last_event_at_seq
			from issues i
			where i.key = m.issue_key and m.issue_key = $1`, issue)
		if again := answer(); !bytes.Equal(again, before) {
			t.Fatalf("%s under %s answers %d bytes once %s's rows of priority_members hold its own values again, where it answered %d before %s was written onto them: a value moved that the probe did not write",
				form.called, served.plan.called, len(again), issue, len(before), probe.value)
		}
		moved[probe.value] = !bytes.Equal(after, before)
	}
	exec("vacuum priority_members after the probes", `vacuum priority_members`)

	var sourced prioritiesReadSourced
	var fromTable int
	for _, probe := range fieldProbes {
		if moved[probe.value] {
			fromTable++
		} else {
			sourced.fromIssues = append(sourced.fromIssues, probe.value)
		}
	}
	switch fromTable {
	case len(fieldProbes):
		sourced.fields = "priority_members"
	case 0:
		sourced.fields = "issues"
	default:
		sourced.fields = "mixed"
	}
	if !form.summary {
		sourced.pair = "priority_members"
		if !moved[prioritiesReadPairProbe.value] {
			sourced.pair = "issues"
			sourced.fromIssues = append(sourced.fromIssues, prioritiesReadPairProbe.value)
		}
	}
	t.Logf("c-both-forms: sources: form=%s plan=%s, probed on the rows of %s: %v", form.name, served.plan.name, issue, moved)
	return sourced
}
