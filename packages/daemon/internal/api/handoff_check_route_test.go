package api

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/config"
	"github.com/sjawhar/legion/daemon/internal/credential"
	"github.com/sjawhar/legion/daemon/internal/dispatch"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/store"
	"github.com/sjawhar/legion/daemon/internal/supervise"
	"github.com/sjawhar/legion/daemon/internal/workflow"
)

// newWorkflowHarness serves the daemon's routes with the workflow of cfg deciding every fact they
// apply, over a real Postgres and the GitHub stand-in a completing implementer reads, and with the
// workflow's own table of which role works each phase (workflow.RoleFor), as the daemon wires it.
// The workflow judges sign_off and close_root before they write in Dispatch (Options.Acceptance),
// as the daemon wires it too. It answers the engine the test applies its own facts with — a
// settlement, a status a person set, a failed claim — and the recorder of every fact the routes
// applied.
func newWorkflowHarness(t *testing.T, cfg workflow.Config) (*harness, *workflow.Engine, *factRecorder) {
	t.Helper()
	h := newHarness(t)
	h.handoffs = &statusRecorder{}
	github := newHandoffGitHub(t)
	facts := &factRecorder{}
	engine := workflow.New(record.NewStore(), cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	h.handler = NewServer("127.0.0.1", 8437, Options{
		Steps:      cfg.Steps,
		Supervisor: h.supervisor, BootTokens: h.tokens, Project: testProject, OperatorToken: testOperatorToken,
		Controller: h.store, Grants: credential.New(nil), Pool: h.store.Pool(), Record: record.NewStore(),
		Handlers: []intake.Handler{engine, facts}, Dispatch: h.handoffs,
		Acceptance: engine, AcceptanceRetryWait: time.Millisecond,
		Tokens: handoffTokens{}, GitHubAPI: github.url,
	}).Handler
	return h, engine, facts
}

// worksTask hands c's claim the task deliver names (its Claim is c's) and starts its turn on that
// task, as a start row's delivery and the turn the agent takes on it do: worksLook's look of a
// production check and worksRetro's retro after a close. The turn the claim is in ends first,
// which retires the task it held: a machine refuses a second delivery while one is pending, so
// the outbox's delivery waits for that anyway. It answers the claim's machine.
func (c liveClaim) worksTask(t *testing.T, deliver supervise.RequestDeliver) *supervise.Machine {
	t.Helper()
	machine, ok := c.h.supervisor.Machine(c.token)
	if !ok {
		t.Fatalf("no machine for %s", c.token)
	}
	ctx := context.Background()
	if machine.Claim().State == supervise.StateWorking {
		if err := machine.Handle(ctx, supervise.StreamTurnEnd{Claim: c.token}); err != nil {
			t.Fatalf("end the turn of %s: %v", c.token, err)
		}
	}
	deliver.Claim = c.token
	if err := machine.Handle(ctx, deliver); err != nil {
		t.Fatalf("deliver %s to %s: %v", deliver.ID, c.token, err)
	}
	if err := machine.Handle(ctx, supervise.StreamTurnStart{Claim: c.token, DeliveryID: deliver.ID}); err != nil {
		t.Fatalf("start the turn of %s on %s: %v", deliver.ID, c.token, err)
	}
	return machine
}

// worksLook hands c's claim the task of look of the production check opened at openedAt and starts
// its turn, as the look's own start row does (workflow's startLook: a task of no phase carrying
// the look, the check instance and the look id the record holds for that look, when it holds
// one), by worksTask. The turn match this drives is what the owed route reads (owedBy). The report
// route reads none of it: it takes a report's look from the report's look id alone (checkReport).
func (c liveClaim) worksLook(t *testing.T, look int, openedAt time.Time) {
	t.Helper()
	var lookID string
	if err := store.Transact(context.Background(), c.h.store.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		check, err := record.NewStore().ProductionCheckAt(ctx, tx, c.issue, openedAt)
		if check != nil && check.Looks == look && check.OpenedAt.Equal(openedAt) {
			lookID = check.CurrentLookID()
		}
		return err
	}); err != nil {
		t.Fatalf("read the production check of %s: %v", c.issue, err)
	}
	machine := c.worksTask(t, supervise.RequestDeliver{Task: "Production check of " + c.issue + ".",
		ID: fmt.Sprintf("outbox:look:%s:%d:%d", c.token, openedAt.UnixMicro(), look), Generation: issueGeneration(t, c.h, c.issue),
		CheckLook: supervise.CheckLook{Look: look, OpenedAt: openedAt}, LookID: lookID})
	if got := machine.Claim().ServingCheck(); got.Look != look {
		t.Fatalf("the claim serves look %+v, want look %d of the check opened %s", got, look, openedAt)
	}
}

// newCheckLookClaim is the live claim of role on key whose worker took look of key's production
// check, the check seedCheck records, in a turn of the look's own task: the claim a report comes
// from in production. The report route reads none of that turn, and records a report that gives
// checkLookID however the turn stands.
func newCheckLookClaim(t *testing.T, h *harness, key string, role claim.Role, look int) liveClaim {
	t.Helper()
	c := newLiveClaim(t, h, key, role)
	c.worksLook(t, look, checkOpenedAt)
	return c
}

// mergedCloseBehindATestingTurn drives the reviewer's trace as far as the close. A child's pull
// request merges while the child is still in testing, before it reaches merging, and a person
// sets the issue done from Dispatch while the tester's testing turn is still running: the close
// spares the check's role (workflow's linger.go, `except = e.checkRole()`), opens the tester's
// production check and starts look 1 behind that running turn. It answers the harness, its
// record of every fact the routes applied, and the tester's claim with the machine that holds it.
func mergedCloseBehindATestingTurn(t *testing.T) (*harness, *factRecorder, liveClaim, *supervise.Machine) {
	t.Helper()
	now := time.Date(2026, 10, 19, 6, 0, 0, 0, time.UTC)
	h, engine, facts := newWorkflowHarness(t, workflow.Config{Project: testProject, Repositories: testRepositories,
		Steps:          config.DesignGateRootIssues.Steps(),
		ReviewRoundCap: 3, ProductionCheckRole: claim.RoleTester, ProductionCheckBound: 48 * time.Hour,
		Clock: func() time.Time { return now }})
	ctx := context.Background()
	h.recordIssue(record.Issue{Key: "LEGION-208", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: "LEGION-208",
		Project: testProject, Title: "LEGION-208", Phase: phase.Accepting, Generation: 1, Status: "in_progress"})
	h.recordIssue(record.Issue{Key: "LEGION-209", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: "LEGION-208",
		Project: testProject, Title: "LEGION-209", Phase: phase.Testing, Generation: 1, Status: "in_progress", DispatchStatus: "in_progress"})
	if err := store.Transact(ctx, h.store.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		return record.NewStore().PutPullRequest(ctx, tx, record.PullRequest{State: record.PullRequestMerged, Issue: "LEGION-209", Repo: "acme/widgets",
			Number: 42, Branch: "legion/LEGION-209", HeadSHA: "head", MergeSHA: "a1b2c3d4e5f6a7b8c9d0a1b2c3d4e5f6a7b8c9d0", Failing: []string{}})
	}); err != nil {
		t.Fatalf("record the merged pull request: %v", err)
	}
	seedEntry(t, h, "LEGION-209", claim.RoleTester, 1)
	tester := newLiveClaimIn(t, h, "LEGION-208", "LEGION-209", claim.RoleTester)
	takeTask(t, h, tester.token, "outbox:testing-1", "Continue Workflow. Issue: LEGION-209. Phase: testing.", 1, 1)

	// The person's done reaches the daemon while that turn runs.
	applyEntryFact(t, h, engine, "done", intake.DispatchIssue{Key: "LEGION-209", Status: "done", Title: "LEGION-209", ResolvedRepo: "acme/widgets"})
	opened := recordedCheck(t, h, "LEGION-209")
	if !opened.Open() || opened.Role != claim.RoleTester || opened.Looks != 1 || !opened.LookOpen {
		t.Fatalf("the check the merged close opened = %+v, want the tester's, open at look 1 with the look open", opened)
	}
	machine, ok := h.supervisor.Machine(tester.token)
	if !ok {
		t.Fatal("no machine for the tester")
	}
	return h, facts, tester, machine
}

// theCheckIsUntouched is what a refused completion leaves behind on LEGION-209's check, whichever
// refusal it is and whether or not the completion names the check: the refusal is written before
// the fact is applied, so no report of any kind reached the workflow, no check event is recorded
// as processed, and the check still stands open at look 1 with the look open.
func theCheckIsUntouched(t *testing.T, h *harness, facts *factRecorder) {
	t.Helper()
	for _, fact := range facts.recorded() {
		if report, isReport := fact.(intake.CheckReport); isReport {
			t.Fatalf("the testing verdict reached the workflow as %#v, want no report on production: nobody looked at it", report)
		}
	}
	if got := checkEvents(t, h, "LEGION-209"); got != 0 {
		t.Fatalf("processed check events = %d, want none", got)
	}
	after := recordedCheck(t, h, "LEGION-209")
	if !after.Open() || after.Looks != 1 || !after.LookOpen || after.Outcome != "" {
		t.Fatalf("the check after the testing verdict = %+v, want it still open at look 1 with the look open", after)
	}
}

// namesTheRuleAndNoLookID fails the test unless message, the refusal of a done issue's completion
// that names no check, says that nothing was recorded and that a report gives check_opened_at and
// look_id from the task of its look, and holds neither the look id of key's check nor the old
// pointer to read_record, which serves no look id.
func namesTheRuleAndNoLookID(t *testing.T, h *harness, key, message string) {
	t.Helper()
	for _, want := range []string{"checkOpenedAt", "recorded nothing", intake.LookIDRule} {
		if !strings.Contains(message, want) {
			t.Fatalf("the refusal is %q, want it to say %q", message, want)
		}
	}
	if strings.Contains(message, "read_record") || strings.Contains(message, "works no look") {
		t.Fatalf("the refusal is %q, want no read_record and no \"works no look\": the look's task gives a report its values", message)
	}
	if id := recordedCheck(t, h, key).LookID; id == "" || strings.Contains(message, id) {
		t.Fatalf("the refusal is %q, and the check's look id is %q: want a look id that the answer does not hold", message, id)
	}
}

// A tester ends its testing turn after the merge closed the issue. Its verdict also names a
// valid check outcome, but only checkOpenedAt selects a check report. This fieldless call is a
// phase completion, and a done issue runs no phase. The route refuses it with
// CHECK_LOOK_NOT_SERVED, which says that a report gives check_opened_at and look_id from the
// task of its look. It records nothing and leaves the check untouched.
func TestATestingVerdictAfterTheMergedCloseIsNoReportOnTheProductionCheck(t *testing.T) {
	h, facts, tester, machine := mergedCloseBehindATestingTurn(t)
	if p := machine.Claim().Pending; p == nil || p.ConfirmedAt.IsZero() || p.Entry != 1 {
		t.Fatalf("the tester's delivery after the close is %+v, want the testing task still confirmed and pending: the look's start waits for it", p)
	}
	if look := machine.Claim().ServingCheck(); look.Look != 0 {
		t.Fatalf("the tester serves check look %+v, want none: its live assignment is the testing task's", look)
	}

	// The testing turn ends with the verdict a check report also names.
	message := refused(t, h.complete(HandoffCompleteRequest{GrantID: tester.grant(t), Summary: "tests pass", Verdict: "pass",
		HandoffID: tester.writeHandoff("test", 1), HandoffVersion: 1}), http.StatusConflict, "CHECK_LOOK_NOT_SERVED")
	namesTheRuleAndNoLookID(t, h, "LEGION-209", message)
	theCheckIsUntouched(t, h, facts)
}

// The same trace one turn later. The tester's testing turn ends, which retires its task and
// leaves the claim serving run 1 and entry 1; look 1's task is then sent and acknowledged, and no
// turn starts within the daemon's wait for it (the wait and its take-back are driven in
// internal/supervise, where the clock moves: TestOnlyTheTurnBoundLeavesTheTaskMarkedAsRead). An
// Envoy notice — a CI answer — then starts a turn of the tester's own, which confirms nothing, and
// the tester reports the testing verdict it still owes in it.
//
// That verdict names no check and gives no look id, so it is no report on production: read as
// one, it would close the production check as a pass with nobody having looked at production.
// Which task the claim holds and whether a turn confirmed it decide nothing of that. And a done
// issue runs no phase for the verdict to complete either: it is refused CHECK_LOOK_NOT_SERVED,
// before the phase path, with nothing recorded and the check left open at its look.
func TestATestingVerdictBehindAnUnreadLooksTaskIsNoReportOnTheProductionCheck(t *testing.T) {
	h, facts, tester, machine := mergedCloseBehindATestingTurn(t)
	ctx := context.Background()
	if err := machine.Handle(ctx, supervise.StreamTurnEnd{Claim: tester.token}); err != nil {
		t.Fatalf("end the tester's testing turn: %v", err)
	}
	opened := recordedCheck(t, h, "LEGION-209")
	look := supervise.CheckLook{Look: 1, OpenedAt: opened.OpenedAt}
	id := "outbox:look:1"
	if err := machine.Handle(ctx, supervise.RequestDeliver{Claim: tester.token, Task: "Production check of LEGION-209.", ID: id,
		Generation: 1, CheckLook: look, LookID: opened.CurrentLookID()}); err != nil {
		t.Fatalf("deliver look 1 to the tester: %v", err)
	}
	if err := machine.Handle(ctx, supervise.PromptAcked{Claim: tester.token, Generation: machine.Claim().Generation, DeliveryID: id}); err != nil {
		t.Fatalf("acknowledge the look's prompt: %v", err)
	}
	c := machine.Claim()
	if p := c.Pending; p == nil || p.DeliveredAt.IsZero() || !p.ConfirmedAt.IsZero() || p.CheckLook != look {
		t.Fatalf("the tester's delivery is %+v, want look 1's task read and unconfirmed", p)
	}
	if c.ServingRun() != 1 || c.ServingEntry() != 1 || c.ServingCheck() != (supervise.CheckLook{}) {
		t.Fatalf("the tester serves run %d, entry %d, look %+v; want run 1, entry 1 and no look: one serving, not three",
			c.ServingRun(), c.ServingEntry(), c.ServingCheck())
	}

	message := refused(t, h.complete(HandoffCompleteRequest{GrantID: tester.grant(t), Summary: "tests pass", Verdict: "pass",
		HandoffID: tester.writeHandoff("test", 1), HandoffVersion: 1}), http.StatusConflict, "CHECK_LOOK_NOT_SERVED")
	namesTheRuleAndNoLookID(t, h, "LEGION-209", message)
	theCheckIsUntouched(t, h, facts)
}

// A done issue's completion that names no check with checkOpenedAt, from a session that works no
// retro Legion runs after the close, completes nothing: the issue runs no phase, and whatever the
// claim serves, a call with no checkOpenedAt is no report. Held to the phase path, an
// implementer's and a merger's completion that carries no commit is refused for it
// (MISSING_FIELD), an answer that names a field rather than the cause. The route names the cause
// instead and says what the agent does next: a report gives check_opened_at and look_id from the
// task of its look. A late implementer or merger turn after the close lands here, and so does a
// look's report that left out checkOpenedAt. Nothing is recorded either way, so the answer is the
// whole of it, and it names whose report the issue takes (INFRA-5602's s4): the check's role,
// which reports on a look, and the agent of the retro after the close, which reports that retro,
// so a report of either from any other session says who has one to make. A retro's report from a
// claim that is not the retro's agent, and a look's report that left out checkOpenedAt where only
// that retro is open, name that agent rather than saying no role has anything to report.
func TestACompletionOfADoneIssueFromASessionWorkingNoRetroOrLookIsRefused(t *testing.T) {
	retroReport := retroReportBy("")
	for _, tc := range []struct {
		name string
		// check is the tester's production check open on the issue, and retro the implementer's
		// retro after the close open on its run.
		check, retro bool
		// role is the session that completes.
		role  claim.Role
		req   HandoffCompleteRequest
		wants []string
		never []string
	}{
		{name: "the plugin's done branch, which sends no commit", check: true, role: claim.RoleImplementer,
			req:   HandoffCompleteRequest{Summary: "production carries it", Verdict: "pass"},
			wants: []string{"LEGION-208 is done", "checkOpenedAt", "recorded nothing", "pass, pending or fail"}},
		{name: "a phase completion at its commit", check: true, role: claim.RoleImplementer,
			req:   HandoffCompleteRequest{Summary: "merged", Commit: headSHA},
			wants: []string{"LEGION-208 is done", "checkOpenedAt", "recorded nothing", "pass, pending or fail"}},
		{name: "a retro's report from a claim that is not the retro's agent", retro: true, role: claim.RoleTester,
			req:   retroReport,
			wants: []string{"LEGION-208 is done", "recorded nothing", "retro", "implementer"},
			never: []string{"nothing here for any role to report"}},
		{name: "a look's report where the retro after the close is open", retro: true, role: claim.RoleTester,
			req:   HandoffCompleteRequest{Summary: "production carries it", Verdict: "pass"},
			wants: []string{"LEGION-208 is done", "recorded nothing", "retro", "implementer"},
			never: []string{"nothing here for any role to report"}},
		{name: "a look's report where the check and the retro after the close are both open", check: true, retro: true, role: claim.RoleReviewer,
			req:   HandoffCompleteRequest{Summary: "production carries it", Verdict: "pass"},
			wants: []string{"LEGION-208 is done", "recorded nothing", "tester", "pass, pending or fail", "retro", "implementer"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, facts := newHandoffHarness(t, newHandoffGitHub(t), nil, nil)
			seedIssueAt(t, h, "LEGION-208", phase.Done)
			if tc.check {
				seedCheck(t, h, "LEGION-208", claim.RoleTester, false, false)
			}
			if tc.retro {
				agent, err := claim.NewToken(testProject, "LEGION-208", claim.RoleImplementer)
				if err != nil {
					t.Fatal(err)
				}
				seedRetroAfterClose(t, h, "LEGION-208", agent)
			}
			session := newLiveClaim(t, h, "LEGION-208", tc.role)
			req := tc.req
			req.GrantID = session.grant(t)

			message := refused(t, h.complete(req), http.StatusConflict, "CHECK_LOOK_NOT_SERVED")
			for _, want := range tc.wants {
				if !strings.Contains(message, want) {
					t.Fatalf("the refusal is %q, want it to say %q", message, want)
				}
			}
			if tc.check {
				namesTheRuleAndNoLookID(t, h, "LEGION-208", message)
			}
			for _, never := range tc.never {
				if strings.Contains(message, never) {
					t.Fatalf("the refusal is %q, want it not to say %q: the retro's agent has a report to make here", message, never)
				}
			}
			if got := facts.recorded(); len(got) != 0 {
				t.Fatalf("facts = %#v, want none: the refusal is written before any fact is applied", got)
			}
			if got := checkEvents(t, h, "LEGION-208"); got != 0 {
				t.Fatalf("processed check events = %d, want none", got)
			}
		})
	}

	// INFRA-5602's s20, driven through the workflow's own close: the agent the close keeps for the
	// retro is mid-turn in another phase, and that turn's completion is of a phase the done issue no
	// longer runs. It is refused with nothing recorded, naming the retro, whose task the outbox
	// queued behind the running turn; once that turn ends, the retro's own turn reports it.
	t.Run("a turn of another phase after the close", func(t *testing.T) {
		h, facts, implementer := closedBehindAnImplementingTurn(t)
		// The setup's own routes applied facts (the owner's plan); what this subtest holds is
		// every fact recorded after them.
		before := len(facts.recorded())
		since := func() []intake.Fact { return facts.recorded()[before:] }
		machine, ok := h.supervisor.Machine(implementer.token)
		if !ok {
			t.Fatal("no machine for the implementer")
		}
		ctx := context.Background()
		retroID := "outbox:retro-after-close"
		if err := machine.Handle(ctx, supervise.RequestDeliver{Claim: implementer.token, Task: retroTaskOf("LEGION-208"), ID: retroID,
			Generation: 1, RetroRun: 1}); err != nil {
			t.Fatalf("deliver the retro's task behind the implementing turn: %v", err)
		}
		if p := machine.Claim().Pending; p == nil || p.ID != retroID || !p.ConfirmedAt.IsZero() || machine.Claim().State != supervise.StateWorking {
			t.Fatalf("the implementer's delivery is %+v in %s, want the retro's task queued unconfirmed behind the running turn", p, machine.Claim().State)
		}

		message := refused(t, h.complete(HandoffCompleteRequest{GrantID: implementer.grant(t), Summary: "implemented", Commit: headSHA,
			HandoffID: implementer.writeHandoff("implement", 1), HandoffVersion: 1}), http.StatusConflict, "CHECK_LOOK_NOT_SERVED")
		for _, want := range []string{"LEGION-208 is done", "recorded nothing", "retro", "implementer"} {
			if !strings.Contains(message, want) {
				t.Fatalf("the refusal of the implementing turn's completion is %q, want it to say %q", message, want)
			}
		}
		if got := since(); len(got) != 0 {
			t.Fatalf("facts = %#v, want none: the implementing turn's completion records nothing", got)
		}
		if row := phaseRowOf(t, h, "LEGION-208", claim.RoleImplementer); row != nil && row.Completed() {
			t.Fatalf("the implementer's row after the refusal = %+v, want no completion recorded", *row)
		}

		// The turn ends, and the retro's task the close queued behind it is the next turn's.
		if err := machine.Handle(ctx, supervise.StreamTurnEnd{Claim: implementer.token}); err != nil {
			t.Fatalf("end the implementing turn: %v", err)
		}
		if err := machine.Handle(ctx, supervise.StreamTurnStart{Claim: implementer.token, DeliveryID: retroID}); err != nil {
			t.Fatalf("start the retro's turn: %v", err)
		}
		completion(t, h.complete(retroReportBy(implementer.grant(t))))
		want := intake.RetroReport{Issue: "LEGION-208", Claim: implementer.token, Generation: 1,
			PlanRating: record.PlanRating{Rating: retroRating, Reason: retroReason}}
		if got := since(); len(got) != 1 || got[0] != want {
			t.Fatalf("facts after the retro's own turn = %#v, want the one report %#v", got, want)
		}
	})
}

// closedBehindAnImplementingTurn drives a root's run as far as its close while the implementer's
// turn of implementing runs (INFRA-5602's s20). LEGION-208's owner gives its plan, `implementer
// reviewer`, and its first step starts as the admission pass starts it, which starts the run; the
// implementer takes its implementing task, and a person sets the issue done while that turn runs.
// The run had no retro, so the close keeps the implementer, the agent of the retro on main, for
// the retro it owes, whose start waits behind the running turn. It answers the harness, its
// record of every fact the routes applied, and the implementer's claim.
func closedBehindAnImplementingTurn(t *testing.T) (*harness, *factRecorder, liveClaim) {
	t.Helper()
	const root = "LEGION-208"
	h, engine, facts := newWorkflowHarness(t, workflow.Config{Project: testProject, Repositories: testRepositories,
		Steps: config.DesignGateRootIssues.Steps(), ReviewRoundCap: 3, Linger: time.Hour})
	seedIssueAt(t, h, root, phase.Admitted)
	h.handoffs.documents = map[string]string{planDoc: root}
	h.handoffs.approvals = map[string]dispatch.Approval{planDoc: {State: "none", LatestVersion: 1}}
	h.handoffs.plans = map[string]dispatch.DocumentVersion{}
	h.handoffs.givePlan(planDoc, 1, taskBlock("a", "implementer reviewer"))
	architect := newLiveClaim(t, h, root, claim.RoleArchitect)
	if given := registerPlan(h, architect.grant(t), root, planDoc, 1); given.Code != http.StatusOK {
		t.Fatalf("the owner's plan = %d %s, want 200", given.Code, given.Body)
	}
	if err := store.Transact(context.Background(), h.store.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		ctx = engine.OpenFact(ctx)
		issue, err := record.NewStore().Issue(ctx, tx, root)
		if err != nil {
			return err
		}
		if err := engine.StartFirstPhase(ctx, tx, *issue, nil); err != nil {
			return err
		}
		return engine.SettleFact(ctx, tx)
	}); err != nil {
		t.Fatalf("start the first step of %s: %v", root, err)
	}
	if got := recordedChild(t, h, root); got == nil || got.Phase != phase.Implementing {
		t.Fatalf("%s once its first step started = %#v, want implementing, the plan's first step", root, got)
	}
	implementer := newLiveClaim(t, h, root, claim.RoleImplementer)
	takeStart(t, h, implementer.token, root, claim.RoleImplementer)

	// The person's done reaches the daemon while that turn runs.
	applyEntryFact(t, h, engine, "done", intake.DispatchIssue{Key: root, Status: "done", Title: root, ResolvedRepo: "acme/widgets"})
	return h, facts, implementer
}

// The other arm of the same refusal, which the sibling above does not reach: a done issue whose
// production check has closed, or that never had one, has no look to send anybody. So the role
// that completes here is told it has nothing to report, rather than being pointed at a look task
// of its own that will never arrive — the answer the open arm gives, where the check names one
// role, only that role reports on it, and its report gives check_opened_at and look_id from the
// task of its look. Both ways of having no open check read alike: a check its last report closed,
// and an issue with no check row at all. Nothing of the call is recorded either way.
func TestACompletionOfADoneIssueWithNoOpenProductionCheckIsRefused(t *testing.T) {
	for _, tc := range []struct {
		name  string
		check func(t *testing.T, h *harness)
	}{
		{name: "a production check that opened and has since closed", check: func(t *testing.T, h *harness) {
			seedCheck(t, h, "LEGION-208", claim.RoleTester, true, false)
		}},
		{name: "an issue that never had a production check", check: nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, facts := newHandoffHarness(t, newHandoffGitHub(t), nil, nil)
			seedIssueAt(t, h, "LEGION-208", phase.Done)
			if tc.check != nil {
				tc.check(t, h)
			}
			implementer := newLiveClaim(t, h, "LEGION-208", claim.RoleImplementer)

			message := refused(t, h.complete(HandoffCompleteRequest{GrantID: implementer.grant(t),
				Summary: "production carries it", Verdict: "pass"}), http.StatusConflict, "CHECK_LOOK_NOT_SERVED")
			for _, want := range []string{"LEGION-208 is done", "checkOpenedAt", "recorded nothing",
				"no open production check", "nothing here for any role to report"} {
				if !strings.Contains(message, want) {
					t.Fatalf("the refusal is %q, want it to say %q", message, want)
				}
			}
			if strings.Contains(message, "pass, pending or fail") {
				t.Fatalf("the refusal is %q, want none of the open check's arm: no look of this issue reaches any role, so there is no verdict to name", message)
			}
			if got := facts.recorded(); len(got) != 0 {
				t.Fatalf("facts = %#v, want none: the refusal is written before any fact is applied", got)
			}
			if got := checkEvents(t, h, "LEGION-208"); got != 0 {
				t.Fatalf("processed check events = %d, want none", got)
			}
		})
	}
}

// A phase completion carries no wakeAt: the field names when a production check's next look is
// due, and a phase ends with no look to follow it. The contract says so for every client, so the
// daemon refuses one rather than dropping the field unread, before any fact is applied, and the
// same completion without a time is taken.
func TestAPhaseCompletionNamingAWakeIsRefused(t *testing.T) {
	h, facts := newHandoffHarness(t, newHandoffGitHub(t), nil, nil)
	seedIssueAt(t, h, "LEGION-208", phase.Testing)
	tester := newLiveClaim(t, h, "LEGION-208", claim.RoleTester)

	handoff := tester.writeHandoff("test", 1)
	message := refused(t, h.complete(HandoffCompleteRequest{GrantID: tester.grant(t), Summary: "tests pass", Verdict: "pass",
		HandoffID: handoff, HandoffVersion: 1, WakeAt: &checkWakeAt}), http.StatusBadRequest, "CHECK_WAKE_UNEXPECTED")
	if !strings.Contains(message, "wakeAt") || !strings.Contains(message, "pending report") || !strings.Contains(message, "nothing was recorded") {
		t.Fatalf("the refusal is %q, want it to name the field, say a wake belongs to a check's pending report, and say nothing was recorded", message)
	}
	if got := facts.recorded(); len(got) != 0 {
		t.Fatalf("facts = %#v, want none: the refusal is written before the fact is applied", got)
	}
	completion(t, h.complete(HandoffCompleteRequest{GrantID: tester.grant(t), Summary: "tests pass", Verdict: "pass",
		HandoffID: handoff, HandoffVersion: 1}))
	if got := facts.recorded(); len(got) != 1 {
		t.Fatalf("facts after the completion without a time = %#v, want the one completion", got)
	}
}

// A report carries the look its look id names, the check's current one, and not the look the
// claim serves: the claim's turn is on look 1's task, the record is at look 2, and the report
// that gives look 2's id is recorded on look 2, with the check it named.
func TestACheckReportCarriesTheLookItsIDNamesNotTheLookTheClaimServes(t *testing.T) {
	h, facts := newHandoffHarness(t, newHandoffGitHub(t), nil, nil)
	seedIssueAt(t, h, "LEGION-208", phase.Done)
	seedCheck(t, h, "LEGION-208", claim.RoleImplementer, false, false)
	implementer := newCheckLookClaim(t, h, "LEGION-208", claim.RoleImplementer, 1)

	completion(t, h.complete(HandoffCompleteRequest{GrantID: implementer.grant(t), Summary: "looked", Verdict: "pass", CheckOpenedAt: &checkOpenedAt, LookID: checkLookID}))
	want := intake.CheckReport{Issue: "LEGION-208", Claim: implementer.token, Look: 2, OpenedAt: checkOpenedAt, Verdict: "pass", Summary: "looked"}
	if got := lastCheckReport(t, facts); !sameCheckReport(got, want) {
		t.Fatalf("check report = %+v, want %+v: the record is at look 2, which the report's look id names, and this worker's turn is on look 1", got, want)
	}
}

// A report that names an opening at which the issue has no check is no look of the check the issue
// holds now, whose looks count from one: its report is refused CHECK_NOT_OPEN, with nothing
// recorded, rather than taken for the open check's look of the same number. The answer names the
// open check's current look and the rule in the one sentence the engine's refusal gives too
// (intake.AnotherCheckOpen), and holds neither look id.
func TestACheckReportOfAReplacedChecksLookIsRefused(t *testing.T) {
	h, facts := newHandoffHarness(t, newHandoffGitHub(t), nil, nil)
	seedIssueAt(t, h, "LEGION-208", phase.Done)
	seedCheck(t, h, "LEGION-208", claim.RoleImplementer, false, false)
	implementer := newLiveClaim(t, h, "LEGION-208", claim.RoleImplementer)
	opened := checkOpenedAt.Add(-24 * time.Hour)
	implementer.worksLook(t, 2, opened)

	const replacedLookID = "REPLACEDCHECKLOOKTWOABCDEF"
	message := refused(t, h.complete(HandoffCompleteRequest{GrantID: implementer.grant(t), Summary: "looked", Verdict: "pass", CheckOpenedAt: &opened, LookID: replacedLookID}),
		http.StatusConflict, "CHECK_NOT_OPEN")
	for _, want := range []string{opened.UTC().Format(time.RFC3339Nano), intake.AnotherCheckOpen(2)} {
		if !strings.Contains(message, want) {
			t.Fatalf("the refusal is %q, want it to say %q", message, want)
		}
	}
	for _, id := range []string{replacedLookID, checkLookID} {
		if strings.Contains(message, id) {
			t.Fatalf("the refusal is %q, which holds the look id %q", message, id)
		}
	}
	if got := facts.recorded(); len(got) != 0 {
		t.Fatalf("facts = %#v, want none", got)
	}
}

func TestAReportOfTheFirstOfTwoOpenChecksClosesTheFirst(t *testing.T) {
	h, _, _ := newWorkflowHarness(t, workflow.Config{Project: testProject, Repositories: testRepositories,
		Steps: config.DesignGateRootIssues.Steps(), ProductionCheckRole: claim.RoleImplementer, ProductionCheckBound: 336 * time.Hour,
		Clock: func() time.Time { return checkOpenedAt.Add(2 * time.Hour) }})
	const issue = "LEGION-208"
	seedIssueAt(t, h, issue, phase.Done)
	first, second := checkOpenedAt, checkOpenedAt.Add(time.Hour)
	lookIDs := [...]string{"FIRSTCHECKLOOKIDABCDEFGHIJ", "SECONDCHECKLOOKIDABCDEFGHI"}
	if err := store.Transact(t.Context(), h.store.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		for i, opened := range []time.Time{first, second} {
			if err := record.NewStore().PutProductionCheck(t.Context(), tx, record.ProductionCheck{
				Issue: issue, Project: testProject, Tree: issue, Repo: "acme/widgets", Number: 42 + i, Role: claim.RoleImplementer,
				OpenedAt: opened, BoundAt: opened.Add(336 * time.Hour), Looks: 1, LookOpen: true, LookWakeAt: &opened, Generation: 1,
				LookID: lookIDs[i], LookIDLook: 1, LookIDOpenedAt: opened,
			}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	implementer := newLiveClaim(t, h, issue, claim.RoleImplementer)
	implementer.worksLook(t, 1, first)
	completion(t, completeCheck(h, HandoffCompleteRequest{GrantID: implementer.grant(t), Summary: "driven in production", Verdict: "pass", LookID: lookIDs[0]}, first))
	if err := store.Transact(t.Context(), h.store.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		checks, err := record.NewStore().ProductionChecksOf(t.Context(), tx, issue, 1)
		if err != nil {
			return err
		}
		if len(checks) != 2 || !checks[0].OpenedAt.Equal(first) || checks[0].Open() || checks[0].Outcome != record.CheckRecorded ||
			!checks[1].OpenedAt.Equal(second) || !checks[1].Open() || !checks[1].LookOpen {
			t.Fatalf("checks after the first pass = %+v, want the first recorded and the second still open at look 1", checks)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
