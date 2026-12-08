package api

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/store"
	"github.com/sjawhar/legion/daemon/internal/supervise"
	"github.com/sjawhar/legion/daemon/internal/workflow"
)

// retroStepStartedAt is when the retro step row of seedRetroAfterClose's run started: the moment
// the retro after the close counts its bound from (workflow.RetroAfterCloseBound). The run itself
// started a day before, and the close opened the retro a minute after its step row's start.
var retroStepStartedAt = time.Date(2026, 11, 25, 8, 0, 0, 0, time.UTC)

// retroRating and retroReason are the rating of the plan, and its reason, a retro's report in these
// tests carries.
const (
	retroRating = 4
	retroReason = "The plan named the tests the change needed before the code."
)

// seedRetroAfterClose records the run key stands on as started, its retro step row as started,
// and the retro Legion runs after key's close as open on that run, its agent the claim token
// agent: what the close leaves for a run that had no retro (workflow's openRetroAfterClose), and
// what the completion route reads to take the retro's report (INFRA-5602's P2). key is a root, its
// own tree, as seedIssueAt records it. It answers the run.
func seedRetroAfterClose(t *testing.T, h *harness, key string, agent claim.Token) uint64 {
	t.Helper()
	run := issueGeneration(t, h, key)
	records := record.NewStore()
	if err := store.Transact(context.Background(), h.store.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		if err := records.MarkRunStarted(ctx, tx, key, run, key, retroStepStartedAt.Add(-24*time.Hour)); err != nil {
			return err
		}
		if err := records.MarkRetroStarted(ctx, tx, key, run, key, retroStepStartedAt); err != nil {
			return err
		}
		return records.OpenRetroAfterClose(ctx, tx, key, run, key, retroStepStartedAt.Add(time.Minute),
			retroStepStartedAt.Add(workflow.RetroAfterCloseBound), agent, 0)
	}); err != nil {
		t.Fatalf("open the retro after the close of %s: %v", key, err)
	}
	return run
}

// worksRetro hands c's claim the task of the retro after its issue's close of run and starts its
// turn, as the retro's own start row does (a task of no phase carrying the run,
// record.SuperviseRequest.RetroRun), by worksTask.
func (c liveClaim) worksRetro(t *testing.T, run uint64) {
	t.Helper()
	machine := c.worksTask(t, supervise.RequestDeliver{Task: retroTaskOf(c.issue), ID: fmt.Sprintf("outbox:retro:%s:%d", c.token, run),
		Generation: issueGeneration(t, c.h, c.issue), RetroRun: supervise.RetroRun(run)})
	if got := machine.Claim().ServingRetro(); got != supervise.RetroRun(run) {
		t.Fatalf("the claim serves retro run %d, want run %d", got, run)
	}
}

// retroTaskOf is the first line of the retro's task on key, as every retro task opens.
func retroTaskOf(key string) string {
	return fmt.Sprintf("Continue %s. Issue: %s. Phase: retro.", key, key)
}

// retroReportBy is the report of the retro after a close the plugin posts for grant: the summary
// and the rating of the plan with its reason, and no verdict, no commit and no wake.
func retroReportBy(grant string) HandoffCompleteRequest {
	rating, reason := retroRating, retroReason
	return HandoffCompleteRequest{GrantID: grant, Summary: "the retro of the closed run", PlanRating: &rating, PlanReason: &reason}
}

// newRetroAfterCloseClaim records LEGION-208 done with its retro after the close open on its run,
// the implementer's (the agent of the retro on main), and answers the implementer's live claim
// working that retro's task, and the run.
func newRetroAfterCloseClaim(t *testing.T, h *harness) (liveClaim, uint64) {
	t.Helper()
	seedIssueAt(t, h, "LEGION-208", phase.Done)
	implementer := newLiveClaim(t, h, "LEGION-208", claim.RoleImplementer)
	run := seedRetroAfterClose(t, h, "LEGION-208", implementer.token)
	implementer.worksRetro(t, run)
	return implementer, run
}

// The report of the retro Legion runs after a done issue's close (INFRA-5602's s2, s3). The
// claim whose worker took that retro's task completes with the rating of the plan and its reason
// and with no verdict: the route answers 200 and applies the one fact of that report, carrying
// the run the claim serves, and does nothing else: no status write, since the status stays as
// the close left it, and no read of GitHub, since the retro pushed nothing. The same report sent
// again is answered as already recorded, with nothing more applied.
//
// Each other shape is refused before the fact is applied, with nothing recorded, so the same
// report sent again in its right shape is then taken under the key the refused one would have
// taken: one with no rating (PLAN_RATING_REQUIRED, since the report of a retro rates the plan),
// and one that carries what no retro's report carries: a verdict, a commit, or the wake of a
// production check's pending report. Each refusal names the field.
func TestACompletionOfADoneIssuesRetroAfterItsCloseIsTakenWithItsRating(t *testing.T) {
	t.Run("a rating and its reason, and no verdict", func(t *testing.T) {
		github := newHandoffGitHub(t)
		h, facts := newHandoffHarness(t, github, nil, nil)
		implementer, run := newRetroAfterCloseClaim(t, h)

		completion(t, h.complete(retroReportBy(implementer.grant(t))))
		want := intake.RetroReport{Issue: "LEGION-208", Claim: implementer.token, Generation: run,
			PlanRating: record.PlanRating{Rating: retroRating, Reason: retroReason}}
		if got := facts.recorded(); len(got) != 1 || got[0] != want {
			t.Fatalf("facts = %#v, want the one report %#v", got, want)
		}
		if got := h.handoffs.writes; len(got) != 0 {
			t.Fatalf("status writes = %+v, want none: the retro after a close moves the issue nowhere", got)
		}
		if served := github.serves(); len(served) != 0 {
			t.Fatalf("GitHub was asked for %v, want nothing: the retro pushed nothing", served)
		}

		message := refused(t, h.complete(retroReportBy(implementer.grant(t))), http.StatusConflict, "HANDOFF_ALREADY_RECORDED")
		if !strings.Contains(message, "retro") {
			t.Fatalf("the refusal of the report sent again is %q, want it to name the retro it already recorded", message)
		}
		if got := facts.recorded(); len(got) != 1 {
			t.Fatalf("facts after the report sent again = %#v, want the first alone", got)
		}
	})

	for _, tc := range []struct {
		name   string
		change func(req *HandoffCompleteRequest)
		status int
		code   string
		field  string
	}{
		{name: "no rating", change: func(req *HandoffCompleteRequest) { req.PlanRating, req.PlanReason = nil, nil },
			status: http.StatusBadRequest, code: "PLAN_RATING_REQUIRED", field: "planRating"},
		{name: "a verdict", change: func(req *HandoffCompleteRequest) { req.Verdict = "pass" },
			status: http.StatusBadRequest, code: "RETRO_VERDICT_UNEXPECTED", field: "verdict"},
		{name: "a commit", change: func(req *HandoffCompleteRequest) { req.Commit = headSHA },
			status: http.StatusBadRequest, code: "RETRO_COMMIT_UNEXPECTED", field: "commit"},
		{name: "a wake", change: func(req *HandoffCompleteRequest) { req.WakeAt = &checkWakeAt },
			status: http.StatusBadRequest, code: "CHECK_WAKE_UNEXPECTED", field: "wakeAt"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, facts := newHandoffHarness(t, newHandoffGitHub(t), nil, nil)
			implementer, run := newRetroAfterCloseClaim(t, h)

			req := retroReportBy(implementer.grant(t))
			tc.change(&req)
			if message := refused(t, h.complete(req), tc.status, tc.code); !strings.Contains(message, tc.field) {
				t.Fatalf("the %s refusal is %q, want it to name %s", tc.code, message, tc.field)
			}
			if got := facts.recorded(); len(got) != 0 {
				t.Fatalf("facts = %#v, want none: the refusal is written before any fact is applied", got)
			}

			completion(t, h.complete(retroReportBy(implementer.grant(t))))
			got := facts.recorded()
			if len(got) != 1 {
				t.Fatalf("facts after the report in its right shape = %#v, want its one report of run %d: the refusal spent nothing", got, run)
			}
			if report, ok := got[0].(intake.RetroReport); !ok || report.Generation != run {
				t.Fatalf("the fact after the report in its right shape = %#v, want the report of run %d", got[0], run)
			}
		})
	}
}

// The retro Legion runs after a done issue's close is what its agent owes while the record holds
// it open (owedBy, by the rule the completion route takes the retro's report on: servedRetroRun),
// as an open look of a check is what a tester owes there: the end-of-turn reminder of the claim
// whose worker took the retro's task names that retro, where the issue's phase, done, names
// nothing. Once the record ends the retro, here at its bound, the claim owes nothing, though it
// still serves the retro's run.
func TestClaimOwedIsTheRetroAfterTheCloseItsAgentWorks(t *testing.T) {
	h, _, _ := newEntryHarness(t)
	implementer, run := newRetroAfterCloseClaim(t, h)
	implementer.owes(t, "the retro after the close of LEGION-208")

	if err := store.Transact(context.Background(), h.store.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		_, _, err := record.NewStore().EndRetroAfterClose(ctx, tx, "LEGION-208", run, retroStepStartedAt.Add(workflow.RetroAfterCloseBound),
			record.RetroOutcomeStopped, record.RetroEndBound)
		return err
	}); err != nil {
		t.Fatalf("end the retro after the close of LEGION-208 at its bound: %v", err)
	}
	implementer.owesNothing(t)
}

// A completion that carries no rating, from a claim that still serves a retro of no phase whose
// report the record already holds, is no second report of that retro (answerCompletion,
// retroReportRecorded): in implementing, the route reads it as the phase completion it is, and
// every report of a retro answers as before. The claim keeps the retro's marker until a turn
// confirms a phase's or a look's task (supervise.Claim.ServingRetro), so a worker whose retro after
// the close was reported, and whose issue then moved on to a new run in implementing, holds that
// run's task queued behind the retro's turn while it still serves the retro. The test holds that it
// does before step 1, which proves nothing without the marker.
//
//  1. The worker's completion of implementing, with no rating, is refused HANDOFF_STALE_GENERATION,
//     naming the queued task, with nothing recorded: no fact and no processed event under the
//     completion's key. The step reports with t.Errorf, so the steps after it run where it fails.
//  2. The retro's report sent again, rated, still reaches the retro's route and is answered as
//     already recorded, with no new fact: the marker stays for it.
//  3. Once the queued task's turn starts, the same completion is taken as generation 2's one
//     completion: step 1 spent no key of it.
//
// An open retro, one beside the merge, answers as before, in the one order a single retro allows,
// since its rated report ends it:
//
//  4. Its report with no rating is refused PLAN_RATING_REQUIRED, with nothing recorded and the
//     retro left open.
//  5. Its rated report, carrying a commit, a handoffId and a handoffVersion, fields the contract
//     of the retro beside the merge takes and ignores, is taken as one RetroReport, and no phase
//     completion is recorded.
func TestAnUnratedCompletionAfterItsRetrosReportIsAPhaseCompletion(t *testing.T) {
	const key = "LEGION-208"
	t.Run("a retro already reported, with the next run's task queued", func(t *testing.T) {
		h, _, facts := newEntryHarness(t)
		implementer, run := newRetroAfterCloseClaim(t, h)
		completion(t, h.complete(retroReportBy(implementer.grant(t))))
		if retro := runRetroRow(t, h, key, run); retro.EndedAt == nil || retro.EndedBy != record.RetroEndReport {
			t.Fatalf("the record of %s run %d after the report = %+v, want the retro ended by its report", key, run, retro)
		}
		// The issue moves on to generation 2 in implementing, its pull request open at headSHA,
		// the head GitHub's stand-in lists. The retro's turn ends, and generation 2's task of
		// implementing is queued, its turn not started.
		h.recordIssue(record.Issue{Key: key, Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: key, Project: testProject, Title: key,
			Phase: phase.Implementing, Generation: 2, Status: "in_progress"})
		seedPullRequest(t, h, key, headSHA)
		const queued = "outbox:implement:2"
		deliverPhaseTask(t, h, implementer.token, queued, "the task", phase.Implementing, 0, 2)
		machine, ok := h.supervisor.Machine(implementer.token)
		if !ok {
			t.Fatalf("no machine for %s", implementer.token)
		}
		if got := machine.Claim().ServingRetro(); got != supervise.RetroRun(run) {
			t.Fatalf("with generation 2's task queued the claim serves retro run %d, want run %d: without the marker this case proves nothing", got, run)
		}
		reported := len(facts.recorded())

		recorder := h.complete(completionOf(t, implementer, "implement", headSHA, 1))
		if recorder.Code != http.StatusConflict {
			t.Errorf("step 1: the unrated completion of implementing = %d %s, want 409 HANDOFF_STALE_GENERATION: it is no report of the retro already reported", recorder.Code, recorder.Body)
		} else {
			var failure Failure
			decodeInto(t, recorder, &failure)
			if failure.Code != "HANDOFF_STALE_GENERATION" || !strings.Contains(failure.Error, queued) || !strings.Contains(failure.Error, "generation-2 task") {
				t.Errorf("step 1: the refusal of the unrated completion of implementing = %+v, want HANDOFF_STALE_GENERATION naming generation 2's task %s", failure, queued)
			}
		}
		if got := facts.recorded(); len(got) != reported {
			t.Errorf("step 1: facts = %#v, want the retro's report alone: the refusal is written before any fact is applied", got)
		}
		if keys := completionKeys(t, h, key); len(keys) != 0 {
			t.Errorf("step 1: the refused completion left the processed_events keys %v, want none", keys)
		}

		if message := refused(t, h.complete(retroReportBy(implementer.grant(t))), http.StatusConflict, "HANDOFF_ALREADY_RECORDED"); !strings.Contains(message, "retro") {
			t.Fatalf("step 2: the refusal of the report sent again is %q, want it to name the retro it already recorded", message)
		}
		if got := facts.recorded(); len(got) != reported {
			t.Fatalf("step 2: facts after the report sent again = %#v, want the first report alone", got)
		}

		if err := machine.Handle(context.Background(), supervise.StreamTurnStart{Claim: implementer.token, DeliveryID: queued}); err != nil {
			t.Fatalf("start generation 2's turn: %v", err)
		}
		completion(t, h.complete(completionOf(t, implementer, "implement", headSHA, 1)))
		var runs []uint64
		for _, fact := range facts.recorded() {
			if done, ok := fact.(intake.HandoffComplete); ok {
				runs = append(runs, done.Generation)
			}
		}
		if len(runs) != 1 || runs[0] != 2 {
			t.Fatalf("step 3: the completions recorded are of runs %v, want generation 2's one", runs)
		}
	})

	t.Run("an open retro beside the merge", func(t *testing.T) {
		const handoffID = "00000000-0000-0000-0000-000000000001"
		h, _, facts := newEntryHarness(t)
		implementer, run := newRetroBesideMergeClaim(t, h)

		unrated := retroReportBy(implementer.grant(t))
		unrated.PlanRating, unrated.PlanReason = nil, nil
		if message := refused(t, h.complete(unrated), http.StatusBadRequest, "PLAN_RATING_REQUIRED"); !strings.Contains(message, "planRating") {
			t.Fatalf("step 4: the PLAN_RATING_REQUIRED refusal is %q, want it to name planRating", message)
		}
		if got := facts.recorded(); len(got) != 0 {
			t.Fatalf("step 4: facts = %#v, want none: the refusal is written before any fact is applied", got)
		}
		if retro := runRetroRow(t, h, key, run); !retro.Open() {
			t.Fatalf("step 4: the record of %s run %d after the refusal = %+v, want the retro beside the merge still open", key, run, retro)
		}

		rated := retroReportBy(implementer.grant(t))
		rated.Commit, rated.HandoffID, rated.HandoffVersion = headSHA, handoffID, 1
		completion(t, h.complete(rated))
		want := intake.RetroReport{Issue: key, Claim: implementer.token, Generation: run,
			PlanRating: record.PlanRating{Rating: retroRating, Reason: retroReason}}
		if got := facts.recorded(); len(got) != 1 || got[0] != want {
			t.Fatalf("step 5: facts = %#v, want the one report %#v and no phase completion", got, want)
		}
	})
}

// A late report with no rating of the retro beside the merge that the merger's return stopped is
// refused RETRO_NOT_OPEN, naming that stop, with nothing recorded, as the rated one is
// (TestTheReportOfARetroBesideTheMergeIsTaken). The route reads an unrated completion as no
// report only of a retro its own report ended (retroReportRecorded), so a retro that ended any
// other way still answers its agent's late report, rated or not, with the stop.
func TestAnUnratedLateReportOfARetroTheMergersReturnStoppedIsRefusedNotOpen(t *testing.T) {
	const key = "LEGION-208"
	h, _, facts := newEntryHarness(t)
	implementer, run := newRetroBesideMergeClaim(t, h)
	if err := store.Transact(context.Background(), h.store.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		_, _, err := record.NewStore().EndRetroAfterClose(ctx, tx, key, run, retroStepStartedAt.Add(time.Hour),
			record.RetroOutcomeStopped, record.RetroEndReturn)
		return err
	}); err != nil {
		t.Fatalf("end the retro beside the merge by the merger's return: %v", err)
	}

	unrated := retroReportBy(implementer.grant(t))
	unrated.PlanRating, unrated.PlanReason = nil, nil
	message := refused(t, h.complete(unrated), http.StatusConflict, "RETRO_NOT_OPEN")
	if !strings.Contains(message, "stopped when the merger sent the work back") {
		t.Fatalf("the RETRO_NOT_OPEN refusal is %q, want it to name the merger's return stop", message)
	}
	if got := facts.recorded(); len(got) != 0 {
		t.Fatalf("facts = %#v, want none: the refusal is written before any fact is applied", got)
	}
}
