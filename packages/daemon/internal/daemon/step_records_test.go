// The whole daemon writes the record of each step of an issue onto the real Dispatch of this
// package's tests (startScratchDispatchOn), and a reader reads the records of the issue back with
// GET /api/v1/issues/{key}/steps, the read `dispatch steps` and the tab Steps make.
//
// Each test boots the whole daemon (startDaemonLogging) over the package's broker, the real store,
// the real outbox and the real Dispatch client, and walks an issue, from planning to done or
// through the part of the walk the records it reads need (planning alone, or a child of the walk's
// issue from its review to its retro), through the transports production has: each role's agent
// over the worker stream and the daemon's HTTP routes, its handoff record written to Dispatch under
// its own session, a person's review and the merge as GitHub's envelopes on the stream, and the
// architect's sign-off through its own route.
// What is stood in for is outside the records: GitHub's REST API (stepRecordsGitHub), and the
// panes, which the fake runtime launches and the test plays.
package daemon

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/api"
	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/shimwire"
	"github.com/sjawhar/legion/daemon/internal/store"
	"github.com/sjawhar/legion/daemon/internal/store/migrations"
	"github.com/sjawhar/legion/daemon/internal/supervise"
	"github.com/sjawhar/legion/daemon/internal/testwait"
	"github.com/sjawhar/legion/daemon/internal/workflow"
)

const (
	// stepRecordsHead is the head of the issue's pull request, which every completion and review
	// of the walk names.
	stepRecordsHead = "5e7f00d5a1b2c3d4e5f60718293a4b5c6d7e8f90"
	// stepRecordsPerson is the account with write access whose reviews decide each round.
	stepRecordsPerson = "a-person"
	// stepRecordsModel is the model an agent of the walk answers with until its test gives the
	// agent another (stepClaimant.model), as Oh My Pi's message_end names it: provider and model.
	stepRecordsModel = "stand-in/model"
	// stepRecordsWait bounds each wait of the walk on the daemon, which a loaded machine slows.
	stepRecordsWait = 2 * time.Minute
)

// stepRecordsTen is the walk's ten records, as a walk to done with one failed review leaves them:
// each of the task default; the failed review returns the issue to step 2, implementing. The
// owner's sign-off starts the merge and the retro beside it in one transition.
var stepRecordsTen = []stepWant{
	{kind: "step", step: 1, attempt: 1, role: "planner", typ: "planning", result: "passed"},
	{kind: "step", step: 2, attempt: 1, role: "implementer", typ: "implementation", result: "passed"},
	{kind: "step", step: 2, attempt: 2, role: "implementer", typ: "implementation", result: "passed"},
	{kind: "step", step: 3, attempt: 1, role: "tester", typ: "testing", result: "passed"},
	{kind: "step", step: 3, attempt: 2, role: "tester", typ: "testing", result: "passed"},
	{kind: "step", step: 4, attempt: 1, role: "reviewer", typ: "review", result: "failed", returnedTo: new(2)},
	{kind: "step", step: 4, attempt: 2, role: "reviewer", typ: "review", result: "passed"},
	{kind: "step", step: 5, attempt: 1, role: "acceptance", typ: "review", result: "passed"},
	{kind: "merge", step: 0, attempt: 1, role: "merger", result: "passed"},
	{kind: "retro", step: 0, attempt: 1, role: "implementer", result: "passed"},
}

// The read of an issue's steps: one issue walks to done with one failed review, and the read of the
// issue lists its ten steps, each with its role, type, agent, attempt, start, end and result, and
// each record of kind step with the model that answered it. The run started after the retro beside
// the merge, so the read lists the merge and the retro as the owner's sign-off starts them, in its
// one transition (besideTheMerge), and the retro's record names its rating of the plan. The walk
// reads no line past the sign-off: the implementer does its retro wherever the sign-off moved the
// issue, so the read alone says how the two ran. The control deletes the failed review's record
// from Dispatch's store, its node and its tuples, and the same assertion must then name the
// missing record.
func TestTheReadOfAnIssueListsEachStepThatRan(t *testing.T) {
	t.Parallel()
	r := newStepRecordsRig(t, 1)
	r.plan()
	r.implement()
	r.test()
	r.review("CHANGES_REQUESTED", phase.Implementing)
	r.implement()
	r.test()
	r.review("APPROVED", phase.Accepting)
	into, rating := r.signOff(r.key), stepRecordsRating
	r.work(claim.RoleImplementer, "", retroCompletionIn(into, &rating), phase.Merging)
	r.merge()
	var read stepRecordsRead
	r.waitSteps("the ten records of the walk, the merge and the retro started together", func(got stepRecordsRead) error {
		read = got
		if err := stepsHold(got, stepRecordsTen); err != nil {
			return err
		}
		return besideTheMerge(got, stepRecordsRating)
	})
	failed := read.find("step", 4, 1)

	t.Run("control", func(t *testing.T) {
		r.deleteNode(failed.ID)
		read, err := r.readSteps()
		if err != nil {
			t.Fatalf("read the issue's steps after the delete: %v", err)
		}
		err = stepsHold(read, stepRecordsTen)
		if err == nil || !strings.Contains(err.Error(), "step 4 attempt 1") {
			t.Fatalf("the assertion over a read without the failed review's record = %v, want an error naming step 4 attempt 1", err)
		}
	})
}

// stepRecordsRating is the rating the walk's retro gives the plan (retro).
var stepRecordsRating = record.PlanRating{Rating: 4, Reason: "The plan fit the work."}

// besideTheMerge says whether read lists the merge and the retro of the run as the owner's sign-off
// starts them, in its one transition: the retro ends after the merge started, each starts once the
// acceptance has ended and before the other ends, and the retro's record names rating with its
// reason. The error names the first that does not hold.
func besideTheMerge(read stepRecordsRead, rating record.PlanRating) error {
	acceptance, merge, retro := read.find("step", 5, 1), read.find("merge", 0, 1), read.find("retro", 0, 1)
	for _, got := range []stepRecordRead{acceptance, merge, retro} {
		if got.StartedAt == nil || got.EndedAt == nil {
			return fmt.Errorf("the %s record of step %d started %v and ended %v, want both", got.Kind, got.Step, got.StartedAt, got.EndedAt)
		}
	}
	// A start is written to the microsecond (workflow's startStep), and the end before it to the
	// nanosecond.
	signedOff := acceptance.EndedAt.Truncate(time.Microsecond)
	switch {
	case !retro.EndedAt.After(*merge.StartedAt):
		return fmt.Errorf("the retro ended at %s, before the merge started at %s: the merge waited for the retro", retro.EndedAt, merge.StartedAt)
	case merge.StartedAt.Before(signedOff) || retro.StartedAt.Before(signedOff):
		return fmt.Errorf("the merge started at %s and the retro at %s, before the acceptance ended at %s", merge.StartedAt, retro.StartedAt, acceptance.EndedAt)
	case !retro.StartedAt.Before(*merge.EndedAt):
		return fmt.Errorf("the retro started at %s, once the merge had ended at %s, want it started beside the merge", retro.StartedAt, merge.EndedAt)
	case retro.Rating == nil || retro.RatingReason == nil || *retro.Rating != rating.Rating || *retro.RatingReason != rating.Reason:
		return fmt.Errorf("the retro's record names the rating %v with the reason %v, want %d %q", retro.Rating, retro.RatingReason, rating.Rating, rating.Reason)
	}
	return nil
}

// Dispatch does not answer while step records are due, and nothing of the walk waits for it but the
// architect's sign-off and the merge's records. The handoff records of planning, implementing and
// testing are Dispatch's own, which the daemon reads at each of those completions, so Dispatch
// stops once the issue is in reviewing, with the record of every step from there on still to be
// written; the review walks the issue to accepting. The architect's sign-off is the one act of the
// walk that writes Dispatch before it records (the acceptance, which every other project's daemon
// reads there), so while Dispatch is stopped it is refused with a coded 502 and records nothing,
// and it is taken once Dispatch is back: it moves the issue to merging and starts the merger and
// the retro beside it while Dispatch answers. Dispatch then stops again, and the retro completes.
// During that second outage the retro's record and the merge's records wait in the outbox, and
// once Dispatch is back on the same database the merge walks the issue to done and its seven
// records reach it, each ended. The merger's start reads Dispatch's approval of the tree's spec
// before it acts (the outbox's designGateStandsInDispatch), so where the outbox runs it during the
// second outage it waits too; the walk does not hold that it does, since the sign-off queues it
// before the outage. The control holds the second outage real: while Dispatch is stopped, the
// outbox holds the issue's step records unfinished and the read finds no server.
func TestOnlyTheSignOffAndTheMergeWaitForDispatch(t *testing.T) {
	t.Parallel()
	r := newStepRecordsRig(t, 1)
	r.plan()
	r.implement()
	r.test()
	r.dispatch.stop()
	r.review("APPROVED", phase.Accepting)
	architect := r.worker(claim.RoleArchitect)
	architect.ownTurn()
	status, body := r.d.request(http.MethodPost, "/legion/v1/signoff", map[string]any{"grantId": architect.grant(), "issue": r.key}, false)
	if status != http.StatusBadGateway || !strings.Contains(string(body), `"DISPATCH_FAILED"`) {
		t.Fatalf("the architect's sign-off of %s while Dispatch is stopped = %d %s, want 502 DISPATCH_FAILED", r.key, status, body)
	}
	if got := recordOf(t, r.st.Pool(), record.NewStore(), r.key).Phase; got != phase.Accepting {
		t.Fatalf("%s after the refused sign-off stands at %s, want accepting: nothing is recorded", r.key, got)
	}
	r.dispatch.start()
	r.accept()
	r.dispatch.stop()
	r.retro()

	t.Run("control", func(t *testing.T) {
		if unfinished := r.unfinishedRows(record.OutboxKindStepRecord); unfinished == 0 {
			t.Fatal("the outbox holds no unfinished step record of the issue while Dispatch is stopped: either Dispatch took each record (no outage) or the daemon wrote none")
		}
		if _, err := r.readSteps(); err == nil {
			t.Fatal("GET steps answered while Dispatch is stopped, so the walk rode through no outage")
		}
	})

	r.dispatch.start()
	r.merge()
	want := stepRecordsSeven
	// A row Dispatch refused while it was stopped waits out its backoff, at most
	// record.RetryBackoffMost, before it runs again, and the sweep finds a lease that lapsed within
	// one more lease.
	within := record.RetryBackoffMost + outboxLease
	started := time.Now()
	if !testwait.Holds(within, time.Second, func() bool { got, err := r.readSteps(); return err == nil && stepsHold(got, want) == nil }) {
		got, err := r.readSteps()
		t.Fatalf("within %s of Dispatch's start the issue's steps read %+v (%v), and the assertion says: %v", within, got, err, stepsHold(got, want))
	}
	t.Logf("the seven records reached Dispatch %s after its start", time.Since(started).Round(time.Second))
}

// The daemon restarts in the middle of a step. It stops while the issue is in
// testing, with the tester at work, and boots again on the same store and the same Dispatch; each
// pane outlives the daemon, as a tmux pane does, and its shim connects to the new daemon with the
// boot token it holds. The tester answers again and completes, the walk ends at done, and the read
// holds exactly one record of testing for that run, ended, under the id its start wrote.
func TestTheDaemonRestartsInTheMiddleOfAStep(t *testing.T) {
	t.Parallel()
	r := newStepRecordsRig(t, 1)
	r.plan()
	r.implement()
	tester := r.worker(claim.RoleTester)
	tester.take()
	var started stepRecordsRead
	r.waitSteps("the start of testing", func(got stepRecordsRead) error {
		started = got
		if found := got.find("step", 3, 1); found.ID == "" || found.StartedAt == nil {
			return errors.New("no started record of step 3 attempt 1")
		}
		return nil
	})
	r.restart()
	// A restarted daemon knows no model until the agent answers again (supervise.StreamAnswered).
	tester.ownTurn()
	r.finish(tester, "test", testCompletion, phase.Reviewing)
	r.review("APPROVED", phase.Accepting)
	r.accept()
	r.retro()
	r.merge()
	var read stepRecordsRead
	r.waitSteps("the seven records of the walk across the restart", func(got stepRecordsRead) error { read = got; return stepsHold(got, stepRecordsSeven) })
	if before, after := started.find("step", 3, 1), read.find("step", 3, 1); before.ID != after.ID {
		t.Fatalf("the testing record read after the restart is %s, want the one its start wrote before it, %s", after.ID, before.ID)
	}
}

// stepRecordsSeven is the seven records of a walk whose first review approves.
var stepRecordsSeven = []stepWant{
	{kind: "step", step: 1, attempt: 1, role: "planner", typ: "planning", result: "passed"},
	{kind: "step", step: 2, attempt: 1, role: "implementer", typ: "implementation", result: "passed"},
	{kind: "step", step: 3, attempt: 1, role: "tester", typ: "testing", result: "passed"},
	{kind: "step", step: 4, attempt: 1, role: "reviewer", typ: "review", result: "passed"},
	{kind: "step", step: 5, attempt: 1, role: "acceptance", typ: "review", result: "passed"},
	{kind: "merge", step: 0, attempt: 1, role: "merger", result: "passed"},
	{kind: "retro", step: 0, attempt: 1, role: "implementer", result: "passed"},
}

// A rollback of this release and its roll forward, through the whole daemon and the store it
// left. The walk stops with Dispatch down and the review sent back, so the implementer's second
// run is open and the outbox holds the issue's step records and its other writes unsent, beside a
// count of starts of each step that ran. With the daemon stopped, the operator's ways back run,
// newest first: the production check of each merge's, the claim launch failure times'
// (rollBackClaimLaunchFailureTimes), the release holds' (rollBackReleaseCyberPolicyHolds),
// the starting time's (rollBackClaimStartingSince), the stacked merge snapshots' and the tree
// run's (rollBackStackedSnapshotsAndTreeRun), the delivery branch's (rollBackDeliveryBranch), the
// waited starts' and the step wait's (rollBackStepWaits), then the held task's (rollBackHeldTask),
// then the claim session agent's (rollBackClaimSessionAgent), then the key of a phases row by its
// step's (rollBackStepKey), then the roll forward's as its header carries it (internal/textcheck
// holds it to docs/kubernetes.md), and every outbox row and every count stands after the last two
// as it stood before them. This test runs no way back of 20261204085751_cap_prompt, which runs
// between the starting time's and the stacked merge snapshots'. The earlier release came before
// the owner's plan and the outbox kinds too, so the rollback also takes, once this release's
// reads of the walk's rows are done, newest first (rollBackOwnersPlans), the outbox kinds' way
// back, which writes the outbox's kind check again in place of its foreign key, and then the way
// back of the plan's migration and of the other later migrations of its tables, the task copies'
// first of those, which drops the issue's plan rows: kept, the place of its task would stand at
// implementing while the earlier release moves the issue to testing. The earlier release's move
// is then written as the rows this release reads of it: the issue in testing, and the tester's
// entry raised again with its last handoff cleared; none of that release's deliveries stands
// in the store. The newer image boots, its Migrate applying the roll forward, those migrations,
// the key by step, the claim session agent's, the held task's, the step wait's two, the delivery
// branch's, the tree run's, the stacked merge snapshots', the starting time's, the release holds',
// the claim launch failure times' and the production check of each merge's again, which leaves the
// issue with no plan rows, so it walks today's line.
// The walk ends at done, and the read holds the implementer's run that the earlier release ended
// stopped at the moment the way back kept, under the id its start wrote, the tester's run that
// release started as a record of its own at the next count, started when its entry was raised,
// and the tester's run this release counted under its own id.
func TestARollbackAndItsRollForwardKeepEveryRecordOfTheWalk(t *testing.T) {
	t.Parallel()
	r := newStepRecordsRig(t, 1)
	r.plan()
	r.implement()
	r.test()
	r.dispatch.stop()
	r.review("CHANGES_REQUESTED", phase.Implementing)
	// The implementer's second run: its pane holds the task the review sent back, and no turn of it
	// reaches this release.
	implementer := r.worker(claim.RoleImplementer)
	implementer.receive()
	r.d.stop()

	starts := r.storeRows(stepRecordsStartRows)
	var stepRows, otherRows int
	if err := r.st.Pool().QueryRow(context.Background(), `select count(*) filter (where kind = $1), count(*) filter (where kind <> $1) from outbox`,
		string(record.OutboxKindStepRecord)).Scan(&stepRows, &otherRows); err != nil {
		t.Fatalf("count the outbox's rows: %v", err)
	}
	if stepRows == 0 || otherRows == 0 || !slices.ContainsFunc(starts, func(row string) bool {
		return strings.Contains(row, `"place":2`) && strings.Contains(row, `"starts":2`) && strings.Contains(row, `"run":"open"`)
	}) {
		t.Fatalf("at the rollback the outbox holds %d step records and %d other rows and step_starts holds %q; want both kinds of row unsent and implementing's second start open, or the way back runs over nothing it could lose",
			stepRows, otherRows, starts)
	}
	var tasks int
	if err := r.st.Pool().QueryRow(context.Background(), `select count(*) from plan_tasks where issue = $1`, r.key).Scan(&tasks); err != nil || tasks != 1 {
		t.Fatalf("at the rollback %s holds %d plan tasks (%v), want its one task default: a way back that drops nothing proves nothing", r.key, tasks, err)
	}
	// The ways back run newest first, as the guide gives them (docs/kubernetes.md), but for one
	// this test does not run: the cap prompt's, which runs after the starting time's. So here the
	// production check of each merge's runs first of all, which restores one check per issue and
	// strips openedAt from the bound rows it keeps, then the claim launch failure times', which
	// takes the key readmission off each queued supervise row and drops its two claims columns, its
	// three issues columns, its two plan_tasks columns and its version row, then the release of the
	// cyber_policy holds', which deletes only its version row, then the starting time's, which drops
	// claims.starting_since, which nothing below reads, then the stacked merge snapshots', which
	// deletes only its version row, then the tree run's, which gives the queued pod rows their root's
	// generation and writes step_run_witness back as the step records' release wrote it, so the
	// witness the step records' way back keeps below is that release's; then the delivery branch's,
	// which takes branch off each queued start and drops a column of pending_task_deliveries, then
	// the step wait's two, which drop columns of plan_tasks alone, which nothing below reads, then
	// the held task's, which takes planTask off each queued start, then the claim session agent's,
	// which takes the key agent off each queued supervise row (none of this walk's carries one,
	// since nothing writes record.SuperviseRequest.Agent yet) and drops claims.session_agent and the
	// function claim_agent_from_steps, which nothing below reads before the roll forward adds them
	// again, so the outbox that the two ways back after it must leave as they find it is read after
	// them all.
	// The witness the step records' way back keeps reads one phases row of each role
	// (step_run_witness), so the step key's way back, which keeps one, runs next, before the step
	// records': this issue has one row of each role, but the database is the whole run's, whose other
	// issues can hold a role at two steps.
	r.exec(r.wayBackEnding("_production_check_of_each_merge.up.sql"))
	r.rollBackClaimLaunchFailureTimes()
	r.rollBackReleaseCyberPolicyHolds()
	r.rollBackClaimStartingSince()
	r.rollBackStackedSnapshotsAndTreeRun()
	r.rollBackDeliveryBranch()
	r.rollBackStepWaits()
	r.rollBackHeldTask()
	r.rollBackClaimSessionAgent()
	outbox := r.storeRows(stepRecordsOutboxRows)
	r.rollBackStepKey()
	r.rollBackStepRecords()
	// The way back keeps the moment of the rollback beside the issue's witness, and the roll forward
	// writes it as the end of a run the earlier release ended (step_starts_rollback.taken_at).
	var rolledBackAt time.Time
	if err := r.st.Pool().QueryRow(context.Background(), `select taken_at from step_starts_rollback where issue = $1`, r.key).Scan(&rolledBackAt); err != nil {
		t.Fatalf("read the moment the way back kept for %s: %v", r.key, err)
	}
	if after := r.storeRows(stepRecordsOutboxRows); !slices.Equal(after, outbox) {
		t.Fatalf("the way back changed the outbox:\nbefore %q\nafter  %q", outbox, after)
	}
	if after := r.storeRows(stepRecordsStartRows); !slices.Equal(after, starts) {
		t.Fatalf("the way back changed step_starts:\nbefore %q\nafter  %q", starts, after)
	}

	// The earlier release: the implementer works that task and completes, which ends its turn,
	// moves the issue to testing, clears the tester's last handoff and raises the tester's entry,
	// whose run it starts and counts nowhere.
	testerRow := r.phaseOf(claim.RoleTester)
	if testerRow.CompletedAt.IsZero() || testerRow.HandoffRecord == "" {
		t.Fatalf("at the rollback the tester's row is %+v, want its first round completed: a clear of nothing proves nothing", testerRow)
	}
	implementer.endTurnUnseen()
	earlierStart := time.Now().UTC().Truncate(time.Millisecond)
	r.exec(`update issues set phase = 'testing' where key = $1`, r.key)
	r.exec(`update phases set handoff_commit = '', handoff_record = '', handoff_version = 0, verdict = '', summary = '', decision = null,
		completed_at = $3, entry = entry + 1, entry_raised_at = $2 where issue = $1 and role = 'tester'`, r.key, earlierStart, time.Time{})
	// A transition into testing clears the handoff the tester reported for its last round
	// (workflow's clearHandoff, which empties what its phaseHandoff lists) before it raises the
	// tester's entry, so the new entry reads as not completed; the claim, the record the tester
	// last named and the rounds stand.
	if got := r.phaseOf(claim.RoleTester); got.HandoffCommit != "" || got.HandoffRecord != "" || got.HandoffVersion != 0 ||
		got.Verdict != "" || got.Summary != "" || got.Decision != nil || !got.CompletedAt.IsZero() ||
		got.Claim != testerRow.Claim || got.LastHandoff != testerRow.LastHandoff || got.Rounds != testerRow.Rounds || got.Pass != testerRow.Pass ||
		got.Entry != testerRow.Entry+1 || !got.EntryRaisedAt.Equal(earlierStart) {
		t.Fatalf("the tester's row the earlier release moved into testing is %+v, want its last round's handoff cleared and its entry raised at %s, the rest of %+v kept",
			got, earlierStart, testerRow)
	}
	// The way back of the plan's migration drops the columns this release's read of a phases row
	// names, so it runs once the reads above are done; the earlier release's writes name neither
	// those columns nor the plan's tables, so the store is the same as had it run first.
	r.rollBackOwnersPlans()
	var left *string
	if err := r.st.Pool().QueryRow(context.Background(), `select to_regclass('plan_tasks')::text`).Scan(&left); err != nil || left != nil {
		t.Fatalf("after the way back of the owner's plan the store holds the table %v (%v), want none", left, err)
	}
	r.dispatch.start()
	r.reboot()
	// With no plan rows the run walks today's line, phase.Order, whose sign-off moves the issue into
	// its retro.
	r.onTodaysLine(true)
	// No delivery of the earlier release stands in the store, so the tester's claim still serves
	// the entry it confirmed before the rollback, and the boot's admission sends it the task of the
	// entry its row names (workflow's SendOwedEntry), which the tester works. That send starts no
	// run: only a raise of the entry does (workflow's enter).
	tester := r.worker(claim.RoleTester)
	tester.take()
	r.finish(tester, "test", testCompletion, phase.Reviewing)
	r.review("APPROVED", phase.Accepting)
	r.accept()
	r.retro()
	r.merge()

	// The roll forward wrote the end of the implementer's run open at the rollback: no agent was
	// read for that run, so its record names the implementer's claim and no session and no model.
	want := slices.Clone(stepRecordsTen)
	want[2].result, want[2].owner = "stopped", &stepOwner{agent: string(r.token(claim.RoleImplementer))}
	var read stepRecordsRead
	r.waitSteps("the walk's records across the rollback", func(got stepRecordsRead) error { read = got; return stepsHold(got, want) })
	id := func(step int, count int64) string {
		return workflow.StepID(r.key, 1, record.StepPlace{Task: "default", Kind: "step", Place: step}, count)
	}
	if ended := read.find("step", 2, 2); ended.ID != id(2, 2) || ended.EndedAt == nil || !ended.EndedAt.Equal(rolledBackAt) {
		t.Fatalf("the implementer's run open at the rollback reads %+v (ended %v), want the record %s its start wrote, the implementer's, stopped at the moment the way back kept, %s",
			ended, ended.EndedAt, id(2, 2), rolledBackAt)
	}
	if counted := read.find("step", 3, 1); counted.ID != id(3, 1) {
		t.Fatalf("the tester's run this release counted reads %+v, want its own record %s", counted, id(3, 1))
	}
	if earlier := read.find("step", 3, 2); earlier.ID != id(3, 2) || earlier.Agent != string(r.token(claim.RoleTester)) ||
		!earlier.StartedAt.Equal(earlierStart) {
		t.Fatalf("the tester's run the earlier release started reads %+v (started %v), want the record %s of the next count, the tester's, started at %s",
			earlier, earlier.StartedAt, id(3, 2), earlierStart)
	}
}

const (
	// stepRecordsOutboxRows is every row of the daemon's outbox, whole, in its order.
	stepRecordsOutboxRows = `select row_to_json(o)::text from outbox o order by id`
	// stepRecordsStartRows is every row of step_starts, whole, in its key's order.
	stepRecordsStartRows = `select row_to_json(s)::text from step_starts s order by issue, task, kind, place`
)

// storeRows is each row query answers on the daemon's store, as text.
func (r *stepRecordsRig) storeRows(query string) []string {
	r.t.Helper()
	rows, err := r.st.Pool().Query(context.Background(), query)
	if err != nil {
		r.t.Fatalf("%s: %v", query, err)
	}
	all, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		r.t.Fatalf("%s: %v", query, err)
	}
	return all
}

// exec runs one statement with args on the daemon's store, as the earlier release's writes land.
func (r *stepRecordsRig) exec(statement string, args ...any) {
	r.t.Helper()
	if _, err := r.st.Pool().Exec(context.Background(), statement, args...); err != nil {
		r.t.Fatalf("%s: %v", statement, err)
	}
}

// phaseOf is the phases row of role on the walk's issue, as the store holds it.
func (r *stepRecordsRig) phaseOf(role claim.Role) record.PhaseRow {
	r.t.Helper()
	ctx := context.Background()
	var rows []record.PhaseRow
	if err := store.Transact(ctx, r.st.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		var err error
		rows, err = r.records.Phases(ctx, tx, r.key)
		return err
	}); err != nil {
		r.t.Fatalf("read the phases of %s: %v", r.key, err)
	}
	for _, row := range rows {
		if row.Role == role {
			return row
		}
	}
	r.t.Fatalf("%s has no phases row of %s", r.key, role)
	return record.PhaseRow{}
}

// rollBackStepRecords runs the way back the roll forward's migration carries in its header
// (migrations.WayBack), as an operator runs it with the daemon stopped.
func (r *stepRecordsRig) rollBackStepRecords() {
	r.t.Helper()
	block, err := migrations.WayBack(migrations.StepRecordsRollForward)
	if err != nil {
		r.t.Fatalf("read the way back of the roll forward: %v", err)
	}
	r.exec(block)
}

// rollBackClaimLaunchFailureTimes runs the way back of the claim launch failure times, in the header
// of the migration whose name ends _claim_launch_failure_times.up.sql, as an operator runs it with
// the daemon stopped, after the production check of each merge's and before every other way back
// of the rollback, since that migration stands above every other but that one (docs/kubernetes.md,
// docs/rollbacks/20261205212853_claim_launch_failure_times.md): it takes the key readmission off
// each queued supervise row and the keys paced_due, paced_passed_by, paced_left_ahead and
// paced_late off each queued notice, drops claims.launch_failure_times, claims.readmissions,
// issues.readmitted_generation, issues.readmitted_seq, issues.children_wait_readmission,
// plan_tasks.children_wait_readmission and plan_tasks.start_readmission and deletes its version
// row, so the roll forward adds the columns again. It touches nothing any way back after it reads.
func (r *stepRecordsRig) rollBackClaimLaunchFailureTimes() {
	r.t.Helper()
	r.exec(r.wayBackEnding("_claim_launch_failure_times.up.sql"))
}

// rollBackReleaseCyberPolicyHolds runs the way back of the release of the cyber_policy holds, in the
// header of the migration whose name ends _release_cyber_policy_holds.up.sql, as an operator runs it
// with the daemon stopped, after the production check of each merge's and the claim launch failure
// times' (rollBackClaimLaunchFailureTimes) and before every other way back of the rollback, since
// that migration stands above every other but those two (docs/kubernetes.md,
// docs/rollbacks/20261205174728_release_cyber_policy_holds.md): it deletes only its version row, so
// the roll forward runs it again.
func (r *stepRecordsRig) rollBackReleaseCyberPolicyHolds() {
	r.t.Helper()
	r.exec(r.wayBackEnding("_release_cyber_policy_holds.up.sql"))
}

// rollBackClaimStartingSince runs the way back of the starting time, in the header of the
// migration whose name ends _claim_starting_since.up.sql, as an operator runs it with the daemon
// stopped, after the production check of each merge's, the claim launch failure times' and the
// release holds' (rollBackClaimLaunchFailureTimes, rollBackReleaseCyberPolicyHolds) and before
// every other way back of the rollback, since that migration stands above every other but those
// three (docs/kubernetes.md, docs/rollbacks/20261205154717_claim_starting_since.md): it drops
// claims.starting_since and deletes its version row, so the roll forward adds the column again. It
// touches no outbox row, no plan row, no phases row and no count of starts, which the ways back
// after it read.
func (r *stepRecordsRig) rollBackClaimStartingSince() {
	r.t.Helper()
	r.exec(r.wayBackEnding("_claim_starting_since.up.sql"))
}

// rollBackStackedSnapshotsAndTreeRun runs the ways back of the stacked merge snapshots' and the
// tree run's migrations as an operator runs them with the daemon stopped, newest first, after the
// production check of each merge's, the claim launch failure times', the release holds' and the
// starting time's (rollBackClaimLaunchFailureTimes, rollBackReleaseCyberPolicyHolds,
// rollBackClaimStartingSince) and the cap prompt's, which this test does not run, and before every
// other way back of the rollback, since they stand above every other but those five
// (docs/kubernetes.md,
// docs/rollbacks/20261204000500_stacked_merge_snapshots.md, docs/rollbacks/20261204000400_tree_run.md):
// the stacked merge snapshots', in the header of the migration whose name ends
// _stacked_merge_snapshots.up.sql, which deletes only its version row, then the tree run's, in the
// header of the one whose name ends _tree_run.up.sql, which writes design_news_current,
// design_news_credits, design_news_openings and step_run_witness back as earlier releases wrote
// them and deletes its version row. So the witness the step records' way back keeps is read by the
// step records' release's own step_run_witness, as the guide's order gives it.
func (r *stepRecordsRig) rollBackStackedSnapshotsAndTreeRun() {
	r.t.Helper()
	for _, suffix := range []string{"_stacked_merge_snapshots.up.sql", "_tree_run.up.sql"} {
		r.exec(r.wayBackEnding(suffix))
	}
}

// rollBackDeliveryBranch runs the way back of the delivery branch, in the header of the migration
// whose name ends _delivery_branch.up.sql, as an operator runs it with the daemon stopped, after
// the production check of each merge's, the claim launch failure times', the release holds', the
// starting time's and the stacked merge snapshots' and tree run's two
// (rollBackClaimLaunchFailureTimes, rollBackReleaseCyberPolicyHolds, rollBackClaimStartingSince,
// rollBackStackedSnapshotsAndTreeRun) and before every other way back of the rollback, since that
// migration stands above every other but those six and 20261204085751_cap_prompt
// (docs/kubernetes.md,
// docs/rollbacks/20261204000300_delivery_branch.md): it takes branch off each queued supervise
// start, drops pending_task_deliveries.branch and deletes its version row, so the roll forward adds
// the column again. It touches no plan row, no phases row and no count of starts, which the ways
// back after it read.
func (r *stepRecordsRig) rollBackDeliveryBranch() {
	r.t.Helper()
	r.exec(r.wayBackEnding("_delivery_branch.up.sql"))
}

// rollBackStepWaits runs the ways back of the step wait's two migrations as an operator runs them
// with the daemon stopped, newest first, after the delivery branch's (rollBackDeliveryBranch) and
// before every other way back of the rollback, since they stand above every other migration but
// the production check of each merge's, the claim launch failure times', the release holds', the
// starting time's, the cap prompt's, the stacked merge snapshots', the tree run's and the delivery
// branch's (docs/kubernetes.md, "Rolling back the release whose owner's plan picks the steps"):
// the waited starts', in the header of the migration whose name ends _waited_starts.up.sql,
// which drops the columns a step that waits for its agent keeps for its start after the wait
// (plan_tasks.step_wait_from, start_report, start_task and start_moved_back) and deletes its
// version row, then the step wait's, in the header of the one whose name ends _step_wait.up.sql,
// which drops plan_tasks.step_wait, step_wait_since and start_reason with their checks and deletes
// its version row. So the roll forward adds the columns again to the plan_tasks it creates: left
// standing, either version row would keep its migration from running again, and every read of the
// plan rows would fail.
func (r *stepRecordsRig) rollBackStepWaits() {
	r.t.Helper()
	for _, suffix := range []string{"_waited_starts.up.sql", "_step_wait.up.sql"} {
		r.exec(r.wayBackEnding(suffix))
	}
}

// rollBackHeldTask runs the way back of the held task, in the header of the migration whose name
// ends _task_held.up.sql, as an operator runs it with the daemon stopped, after the step wait's two
// (rollBackStepWaits) and before the claim session agent's (rollBackClaimSessionAgent) and every
// other way back, since that migration is the newest of the others the rollback undoes
// (docs/kubernetes.md, docs/rollbacks/20261204000100_task_held.md): it takes planTask off each
// queued supervise start, drops pending_task_deliveries.plan_task and the columns of a task's held
// start (plan_tasks.children_wait_start, children_wait_task and children_wait_reason), writes each
// held task running again, drops plan_tasks.hold_reason, writes the state check again without held
// and deletes its version row, so the roll forward adds the columns and the state again to the
// plan_tasks it creates. It touches no phases row and no count of starts, which the ways back
// after it read.
func (r *stepRecordsRig) rollBackHeldTask() {
	r.t.Helper()
	r.exec(r.wayBackEnding("_task_held.up.sql"))
}

// rollBackClaimSessionAgent runs the way back of the claim session agent, in the header of the
// migration whose name ends _claim_session_agent.up.sql, as an operator runs it with the daemon
// stopped, after the held task's (rollBackHeldTask) and before the way back of the key of a phases
// row by its step (rollBackStepKey) and every older one (docs/kubernetes.md,
// docs/rollbacks/20261203110224_claim_session_agent.md): it takes the key agent off each queued
// supervise row, drops the function claim_agent_from_steps and claims.session_agent, and deletes
// its version row, so the roll forward adds the column and the function again. It touches no
// phases row, no count of starts and no step record, which the ways back after it read, and no
// queued row of the walk carries the key (nothing writes record.SuperviseRequest.Agent yet), so
// the outbox stands as it was.
func (r *stepRecordsRig) rollBackClaimSessionAgent() {
	r.t.Helper()
	r.exec(r.wayBackEnding("_claim_session_agent.up.sql"))
}

// rollBackStepKey runs the way back of the key of a phases row by its step (phaseStepKeyMigration)
// as an operator runs it with the daemon stopped, before the way back of any older release
// (docs/rollbacks/20261203085337_phase_step_key.md, "Rolling back the release that keys a phases
// row by its step"): it keeps the row of each role with the highest entry and writes the key
// (issue, role) again. The step records' way back reads one row of each role (step_run_witness),
// and the owner's plan's drops step_task and step_place, and the key by step with them: left
// recorded, that key's version would keep the roll forward from writing it again, and every later
// write of a phases row would fail for a conflict target no unique index answers.
func (r *stepRecordsRig) rollBackStepKey() {
	r.t.Helper()
	r.exec(r.wayBackEnding(phaseStepKeyMigration))
}

// rollBackOwnersPlans runs the way back of the migration that adds the plan rows
// (inFlightPlanMigration) as an operator runs it with the daemon stopped: the transaction that
// ends its header (migrations.WayBack), with <PROJECT> the run's project. A rollback of the
// release whose owner's plan picks the steps to any release before it takes that way back too
// (docs/kubernetes.md, "Rolling back the release whose owner's plan picks the steps"), which drops
// the plan's tables and columns, so the roll forward creates them again empty. The way back of the
// key of a phases row by its step runs before it (rollBackStepKey,
// docs/rollbacks/20261203085337_phase_step_key.md), since this one drops step_task and step_place,
// and that key with them. The ways back of the later migrations of those tables run too, newest
// first as their migrations' headers give them, before it, but for the claim launch failure
// times', the delivery branch's, the step wait's two and the held task's, which run before them
// with the production check of each merge's, the release holds', the starting time's, the stacked
// merge snapshots' and the tree run's, newest first (rollBackClaimLaunchFailureTimes,
// rollBackReleaseCyberPolicyHolds, rollBackClaimStartingSince, rollBackStackedSnapshotsAndTreeRun,
// rollBackDeliveryBranch, rollBackStepWaits, rollBackHeldTask). The first of these
// this helper runs is the way back of the outbox kinds, in the header of the migration whose name
// ends _outbox_kinds.up.sql, which drops the outbox's foreign key to outbox_kinds, writes
// outbox_kind_check again from the table's rows, and drops the table and deletes its version row:
// that migration stands above the task copies', whose way back writes the check again, and run
// while the outbox kinds' version stayed recorded, that way back would leave the check and the
// foreign key together. Then the task copies', in the header of the one whose name ends
// _task_copies.up.sql, which drops plan_tasks.branch, plan_tasks.join_conflicts and plan_branches
// and deletes its version row; then the name of each step's agent, in the header of the one whose
// name ends _plan_step_agent.up.sql, which drops plan_steps.agent and deletes its version row; and
// then the givers of a plan version's, in the header of the one whose name ends
// _plan_earlier_givers.up.sql. So the roll forward adds their columns and table again to the
// tables it creates, which this release reads, and puts the outbox kinds' table and foreign key
// back: left standing, a version row would keep its migration from running again, and every read
// of the plan rows would fail.
func (r *stepRecordsRig) rollBackOwnersPlans() {
	r.t.Helper()
	for _, suffix := range []string{"_outbox_kinds.up.sql", "_task_copies.up.sql", "_plan_step_agent.up.sql", "_plan_earlier_givers.up.sql", inFlightPlanMigration} {
		r.exec(strings.ReplaceAll(r.wayBackEnding(suffix), "<PROJECT>", r.cfg.Project))
	}
}

// wayBackEnding is the way back the header of the embedded migration whose name ends with suffix
// carries (migrations.WayBack). It fails the test where no embedded migration ends so.
func (r *stepRecordsRig) wayBackEnding(suffix string) string {
	r.t.Helper()
	all, err := migrations.All()
	if err != nil {
		r.t.Fatalf("read the embedded migrations: %v", err)
	}
	at := slices.IndexFunc(all, func(migration migrations.Migration) bool { return strings.HasSuffix(migration.Name, suffix) })
	if at < 0 {
		r.t.Fatalf("no embedded migration ends %s", suffix)
	}
	block, err := migrations.WayBack(all[at].Version)
	if err != nil {
		r.t.Fatalf("read the way back of %s: %v", all[at].Name, err)
	}
	return block
}

// phaseStepKeyMigration is the migration that keys a phases row by its step, so a role that
// stands at two steps of a task keeps a row for each; its way back writes the key (issue, role)
// again, which every release before it writes its phases rows by.
const phaseStepKeyMigration = "_phase_step_key.up.sql"

// The record of a member of a tree: a child's acceptance is the work of the child's own architect,
// the owner of its acceptance (record.OwnerClaim), never of an architect above it, so the record of
// its step 5 names that architect, with the session its claim holds and the model that answered it
// last. The child stands in reviewing under the walk's root, on a pull request of its own; a
// person's approval moves it to accepting. It holds no plan rows, so it walks today's line, and its
// sign-off moves it into its retro.
//   - The child's own architect holds its role: a launch an earlier daemon began, which the boot
//     relaunches. It signs the child off through its own route while its last answer waits on its
//     claim's feed (heldRequest), so the record's model is the one its stream read ahead of the
//     request: the request waited for the child architect's stream, which the record names.
//   - The child's own architect was never started, so it holds no role. The record still names it,
//     with no session and no model, since it has no claim to read them from, and the tree's
//     architect, which keeps its sign_off, signs the child off.
func TestAChildsAcceptanceRecordNamesItsOwnArchitect(t *testing.T) {
	t.Parallel()
	acceptance := func(r *stepRecordsRig, child string, agent claim.Token, session, model string) {
		r.t.Helper()
		r.waitStepsOf(child, "the child's acceptance as its own architect's", func(read stepRecordsRead) error {
			got := read.find("step", 5, 1)
			switch {
			case got.ID == "":
				return fmt.Errorf("the read of %s holds no record of step 5: %+v", child, read)
			case got.Role != "acceptance" || got.EndedAt == nil || got.Result != "passed":
				return fmt.Errorf("the acceptance of %s is %+v, want role acceptance, ended passed", child, got)
			case got.Agent != string(agent) || got.Session != session || got.Model != model:
				return fmt.Errorf("the acceptance of %s names agent %q, session %q and model %q; want %s, %s and %s", child, got.Agent, got.Session, got.Model, agent, session, model)
			}
			return nil
		})
	}
	t.Run("the child's own architect holds its role", func(t *testing.T) {
		r := newStepRecordsRig(t, 1)
		child, number := r.seedChildInReviewing()
		own := r.tokenOf(child, claim.RoleArchitect)
		if _, err := r.st.AdmitClaim(context.Background(), supervise.Claim{
			Token: own, Project: r.project, Tree: r.key, Issue: child, Role: claim.RoleArchitect,
			Generation: 1, State: supervise.StateLaunching, BootTokenHash: supervise.HashBootToken("interrupted-" + randomSuffix(t)),
		}); err != nil {
			t.Fatalf("record the unfinished launch of %s's own architect: %v", child, err)
		}
		writePrompt(t, r.cfg, own)
		r.restart()
		architect := r.workerOf(child, claim.RoleArchitect)
		r.publishReview(number, "APPROVED")
		r.waitPhaseOf(child, phase.Accepting)
		architect.model = "stand-in/child-architect-first"
		architect.answer()
		architect.send(shimwire.AgentStart{})
		architect.waitState(supervise.StateWorking)
		if status, body := r.heldRequest(architect, "stand-in/child-architect-second", "/legion/v1/signoff", map[string]any{
			"grantId": architect.grant(), "issue": child,
		}); status != http.StatusOK {
			t.Fatalf("the sign-off of %s by its own architect = %d %s, want 200", child, status, body)
		}
		r.waitPhaseOf(child, phase.Retro)
		acceptance(r, child, own, architect.session, "stand-in/child-architect-second")
	})
	t.Run("the child's own architect was never started", func(t *testing.T) {
		r := newStepRecordsRig(t, 1)
		child := r.childInAccepting()
		if into := r.signOff(child); into != phase.Retro {
			t.Fatalf("the sign-off of %s, which holds no plan rows, moved it into %s, want retro", child, into)
		}
		acceptance(r, child, r.tokenOf(child, claim.RoleArchitect), "", "")
	})
}

// childInAccepting seeds a child of the walk's root in reviewing (seedChildInReviewing) and has a
// person approve its pull request's head (publishReview), which moves it to accepting, the step of
// the architect that owns it; it answers the child's key once the child stands there.
func (r *stepRecordsRig) childInAccepting() string {
	r.t.Helper()
	child, number := r.seedChildInReviewing()
	r.publishReview(number, "APPROVED")
	r.waitPhaseOf(child, phase.Accepting)
	return child
}

// A step's record, by the daemon's own wiring: the planner's completion reaches the daemon on its
// HTTP request while the answer its model gave last has been read by the stream and not yet
// decided by the claim's machine (heldRequest). The completion route waits for that machine
// (api.Options.AwaitStream, which serve gives the daemon's awaitStream), so the record of planning
// ends naming the planner's session and that answer's model, not the model of the answer before.
func TestACompletionNamesTheModelItsStreamReadAheadOfIt(t *testing.T) {
	t.Parallel()
	r := newStepRecordsRig(t, 1)
	planner := r.worker(claim.RolePlanner)
	planner.model = "stand-in/planner-first"
	planner.take()
	req := api.HandoffCompleteRequest{Summary: "planned"}
	req.HandoffID, req.HandoffVersion = r.writeHandoff(planner.session, "plan")
	req.GrantID = planner.grant()
	if status, body := r.heldRequest(planner, "stand-in/planner-second", "/legion/v1/handoff/complete", req); status != http.StatusOK {
		t.Fatalf("the planner's completion = %d %s, want 200", status, body)
	}
	planner.endTurn()
	r.waitPhase(phase.Implementing)
	r.waitSteps("the end of planning", func(got stepRecordsRead) error {
		switch found := got.find("step", 1, 1); {
		case found.ID == "" || found.EndedAt == nil || found.Result != "passed":
			return fmt.Errorf("planning reads %+v, want it ended passed", found)
		case found.Session != planner.session || found.Model != "stand-in/planner-second":
			return fmt.Errorf("planning names session %q and model %q; want %q and the model that answered last, stand-in/planner-second",
				found.Session, found.Model, planner.session)
		}
		return nil
	})
}

// The record of the architect's own step: a move back out of accepting ends the acceptance, the
// step of the child's own architect, the owner of its acceptance (record.OwnerClaim), as its
// sign-off does, so its record names the model whose answer the owner's stream read ahead of the
// request, though the claim's machine has not decided that answer yet when the request arrives
// (heldRequest). The child's own architect holds its role: a launch an earlier daemon began, which
// the boot relaunches. It answers with one model and then with another, and the child's
// acceptance ends failed, back at implementing, with its session and the second model.
func TestAnArchitectsMoveBackOutOfAcceptingNamesTheModelThatAnsweredLast(t *testing.T) {
	t.Parallel()
	r := newStepRecordsRig(t, 1)
	child, number := r.seedChildInReviewing()
	own := r.tokenOf(child, claim.RoleArchitect)
	if _, err := r.st.AdmitClaim(context.Background(), supervise.Claim{
		Token: own, Project: r.project, Tree: r.key, Issue: child, Role: claim.RoleArchitect,
		Generation: 1, State: supervise.StateLaunching, BootTokenHash: supervise.HashBootToken("interrupted-" + randomSuffix(t)),
	}); err != nil {
		t.Fatalf("record the unfinished launch of %s's own architect: %v", child, err)
	}
	writePrompt(t, r.cfg, own)
	r.restart()
	architect := r.workerOf(child, claim.RoleArchitect)
	r.publishReview(number, "APPROVED")
	r.waitPhaseOf(child, phase.Accepting)
	architect.model = "stand-in/architect-first"
	architect.answer()
	architect.send(shimwire.AgentStart{})
	architect.waitState(supervise.StateWorking)
	grant := architect.grant()
	if status, body := r.heldRequest(architect, "stand-in/architect-second", "/legion/v1/phase/backward", map[string]any{
		"grantId": grant, "issue": child, "to": "implementing", "reason": "the acceptance found a gap",
	}); status != http.StatusOK {
		t.Fatalf("the move back of %s by its own architect = %d %s, want 200", child, status, body)
	}
	r.waitPhaseOf(child, phase.Implementing)
	r.waitStepsOf(child, "the acceptance the architect moved back", func(read stepRecordsRead) error {
		switch got := read.find("step", 5, 1); {
		case got.ID == "" || got.EndedAt == nil || got.Result != "failed" || got.ReturnedTo == nil || *got.ReturnedTo != 2:
			return fmt.Errorf("the acceptance of %s is %+v, want it ended failed, returned to step 2", child, got)
		case got.Agent != string(own) || got.Session != architect.session || got.Model != "stand-in/architect-second":
			return fmt.Errorf("the acceptance of %s names agent %q, session %q and model %q; want %s, %s and the model that answered last, stand-in/architect-second",
				child, got.Agent, got.Session, got.Model, own, architect.session)
		}
		return nil
	})
}

// heldRequest sends c's request to path, one that ends c's step, while the answer c's model gave
// last waits on the claim's feed, and answers the request's status and body. c's model answers as
// model, which c.model holds from then on, and the feed stops before the machine decides that
// answer (overrides.beforeDecision): the stream has read it, so whatever the stream reads after it
// comes after it, and the machine holds no lock while it waits, so the request reads the claim's
// machine as it reads any live claim's. A hold inside a decision would not do: the request's grant
// check reads the claim (supervise.Machine.Claim), which waits for the decision in flight. The
// request is sent once the answer is held; the hold ends once the daemon says the request began
// its wait for c's machine (overrides.streamWaitBegan), or once the request has answered without
// one; r.waited says which.
func (r *stepRecordsRig) heldRequest(c *stepClaimant, model, path string, body any) (int, []byte) {
	t := r.t
	t.Helper()
	held := &heldAnswer{token: c.token, model: model, reached: make(chan struct{}), release: make(chan struct{})}
	r.held.Store(held)
	release := sync.OnceFunc(func() {
		r.held.Store(nil)
		close(held.release)
	})
	t.Cleanup(release)
	c.model = model
	c.answer()
	select {
	case <-held.reached:
	case <-time.After(stepRecordsWait):
		t.Fatalf("the feed of %s never came to the answer of %s within %s", c.token, model, stepRecordsWait)
	}
	encoded, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	request, err := http.NewRequest(http.MethodPost, r.d.base+path, bytes.NewReader(encoded))
	if err != nil {
		t.Fatal(err)
	}
	for len(r.waits) > 0 {
		<-r.waits
	}
	type answer struct {
		status int
		body   []byte
		err    error
	}
	answered := make(chan answer, 1)
	go func() {
		response, err := r.d.client.Do(request)
		if err != nil {
			answered <- answer{err: err}
			return
		}
		defer response.Body.Close()
		read, err := io.ReadAll(response.Body)
		answered <- answer{status: response.StatusCode, body: read, err: err}
	}()
	r.waited = false
	deadline := time.After(stepRecordsWait)
	for {
		select {
		case token := <-r.waits:
			if token == c.token {
				r.waited = true
				release()
			}
		case got := <-answered:
			release()
			if got.err != nil {
				t.Fatalf("POST %s: %v", path, got.err)
			}
			return got.status, got.body
		case <-deadline:
			t.Fatalf("POST %s for %s neither began its wait nor answered within %s", path, c.token, stepRecordsWait)
		}
	}
}

// seedChildInReviewing records a child of the walk's root on the pull request after the walk's
// (seedChildOn). It answers the child's key and its pull request's number.
func (r *stepRecordsRig) seedChildInReviewing() (string, int) {
	r.t.Helper()
	number := r.number + 1
	return r.seedChildOn(number, "A child in the walk's tree"), number
}

// seedChildOn records a child of the walk's root titled title, created in Dispatch and held by the
// daemon's store in reviewing at generation 1. It stands on open pull request number at
// stepRecordsHead, which GitHub reports clean, with its reviewer's round completed, so a person's
// approval ends the round (workflow's reviewRound). It answers the child's key.
func (r *stepRecordsRig) seedChildOn(number int, title string) string {
	t := r.t
	t.Helper()
	var created createdIssue
	r.person(http.MethodPost, "/api/v1/issues", map[string]string{"project": r.cfg.Project, "title": title}, http.StatusCreated, &created)
	parent := r.key
	ctx := context.Background()
	if err := store.Transact(ctx, r.st.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		if err := r.records.PutIssue(ctx, tx, record.Issue{
			Key: created.Key, Repo: liveRepo, DefaultBranch: "main", GitHubRepo: liveRepo, Tree: r.key, Parent: &parent, Project: r.cfg.Project,
			Title: title, Phase: phase.Reviewing, Generation: 1, Status: "needs_review", DispatchStatus: "needs_review",
			Rank: created.Rank, LastDispatchSeq: created.LastSeq, HandedOver: true,
		}); err != nil {
			return err
		}
		if err := r.records.PutPhase(ctx, tx, record.PhaseRow{Issue: created.Key, Role: claim.RoleReviewer, Claim: "seeded-reviewer",
			HandoffCommit: stepRecordsHead, HandoffRecord: "review-1", HandoffVersion: 1, Summary: "reviewed"}); err != nil {
			return err
		}
		return r.records.PutPullRequest(ctx, tx, stepRecordsPullRequest(created.Key, number))
	}); err != nil {
		t.Fatalf("seed %s: %v", created.Key, err)
	}
	return created.Key
}

// A model whose name holds U+0000 is a name no store can hold: PostgreSQL's text and jsonb, the
// daemon's outbox payload and Dispatch's record among them, refuse that character. The planner's
// model answers with a storable name and then with one holding U+0000, and the planner completes:
// the completion moves the issue on, and the record of planning reaches Dispatch ended, with the
// planner's session and no model, as for an agent that named none. The model that answered first
// did not answer last, so the record does not name it.
func TestAModelHoldingANulIsNotKept(t *testing.T) {
	t.Parallel()
	r := newStepRecordsRig(t, 1)
	planner := r.worker(claim.RolePlanner)
	planner.model = "stand-in/first"
	planner.answer()
	planner.model = "stand-in/mo\x00del"
	r.plan()
	r.waitSteps("the end of planning", func(got stepRecordsRead) error {
		switch found := got.find("step", 1, 1); {
		case found.ID == "" || found.EndedAt == nil || found.Result != "passed":
			return fmt.Errorf("planning reads %+v, want it ended passed", found)
		case found.Session != planner.session || found.Model != "":
			return fmt.Errorf("planning names session %q and model %q, want %q and no model", found.Session, found.Model, planner.session)
		}
		return nil
	})
}

// Whose record is whose: each role's agent answers with a model of its own, and the
// implementer, the tester and the reviewer with another on each later attempt, so a record that
// took another claim's session or model, or an earlier attempt's model, names the wrong one. The
// read names, for each of the walk's ten records, the claim token of its agent, that claim's
// session and the model that answered it last; the merger the merge launches never registers, so
// the merge names its token and no session and no model. A step that runs names no session yet:
// its end names the session and the model together.
func TestEachRecordNamesItsOwnAgentsSessionAndModel(t *testing.T) {
	t.Parallel()
	r := newStepRecordsRig(t, 1)
	planner := r.worker(claim.RolePlanner)
	planner.model = "stand-in/planner"
	planner.take()
	r.waitSteps("the start of planning", func(got stepRecordsRead) error {
		switch found := got.find("step", 1, 1); {
		case found.ID == "" || found.StartedAt == nil:
			return errors.New("no started record of planning")
		case found.Session != "" || found.Model != "":
			return fmt.Errorf("planning, still running, names session %q and model %q, want neither", found.Session, found.Model)
		}
		return nil
	})
	r.finish(planner, "plan", api.HandoffCompleteRequest{Summary: "planned"}, phase.Implementing)
	// answering gives role's agent the model its next answers name.
	answering := func(role claim.Role, model string) { r.worker(role).model = model }
	answering(claim.RoleImplementer, "stand-in/implementer")
	r.implement()
	answering(claim.RoleTester, "stand-in/tester")
	r.test()
	answering(claim.RoleReviewer, "stand-in/reviewer")
	r.review("CHANGES_REQUESTED", phase.Implementing)
	answering(claim.RoleImplementer, "stand-in/implementer-2")
	r.implement()
	answering(claim.RoleTester, "stand-in/tester-2")
	r.test()
	answering(claim.RoleReviewer, "stand-in/reviewer-2")
	r.review("APPROVED", phase.Accepting)
	answering(claim.RoleArchitect, "stand-in/architect")
	r.accept()
	answering(claim.RoleImplementer, "stand-in/implementer-3")
	r.retro()
	r.merge()

	own := func(role claim.Role, model string) *stepOwner {
		c := r.claims[r.token(role)]
		return &stepOwner{agent: string(c.token), session: c.session, model: model}
	}
	want := withOwners(t, stepRecordsTen,
		own(claim.RolePlanner, "stand-in/planner"),
		own(claim.RoleImplementer, "stand-in/implementer"),
		own(claim.RoleImplementer, "stand-in/implementer-2"),
		own(claim.RoleTester, "stand-in/tester"),
		own(claim.RoleTester, "stand-in/tester-2"),
		own(claim.RoleReviewer, "stand-in/reviewer"),
		own(claim.RoleReviewer, "stand-in/reviewer-2"),
		own(claim.RoleArchitect, "stand-in/architect"),
		&stepOwner{agent: string(r.token(claim.RoleMerger))},
		own(claim.RoleImplementer, "stand-in/implementer-3"),
	)
	r.waitSteps("the ten records of the walk, each its own agent's", func(got stepRecordsRead) error { return stepsHold(got, want) })
}
