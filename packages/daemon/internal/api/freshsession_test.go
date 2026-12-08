package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/blockers"
	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/config"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/runtime"
	"github.com/sjawhar/legion/daemon/internal/runtime/fake"
	"github.com/sjawhar/legion/daemon/internal/store"
	"github.com/sjawhar/legion/daemon/internal/supervise"
	"github.com/sjawhar/legion/daemon/internal/workflow"
)

// freshSessionHarness is the one daemon both doors are driven against: the operator's bearer and
// a controller grant on the same server, with the workflow's facts recorded and the role of each
// phase known (phase.RoleFor), which the start of a phase worker whose process is gone reads.
func freshSessionHarness(t *testing.T, handler intake.Handler) *harness {
	t.Helper()
	return freshSessionHarnessStopping(t, handler, context.Background(), NewRouteDecisions())
}

// freshSessionHarnessStopping is freshSessionHarness with the daemon's stop and the set the
// routes record their decisions in handed to the test (Options.Stopping, Options.Decisions),
// which is how the race below is driven.
func freshSessionHarnessStopping(t *testing.T, handler intake.Handler, stopping context.Context, decisions *RouteDecisions) *harness {
	t.Helper()
	h := newHarness(t)
	h.handler = NewServer("127.0.0.1", 8437, Options{
		Supervisor: h.supervisor, BootTokens: h.tokens, Project: testProject, OperatorToken: testOperatorToken, Controller: h.store,
		Pool: h.store.Pool(), Record: record.NewStore(), Releaser: h.runtime, Trees: h.store,
		Handlers: []intake.Handler{handler},
		Stopping: stopping, Decisions: decisions,
	}).Handler
	return h
}

// freshSessionDoor is one of the two ways a fresh session is asked for: the operator's
// `legion claims retry --fresh-session`, which names the claim by its token, and the
// controller's fresh_session, which names it by its issue and role and carries a controller
// grant. One effect stands behind both (api's freshSession), so every case runs through both.
// by is who asks through the door, which decides the suspensions it is refused at the door
// itself (wantHeldRefusal). stated is the header the request carries beside the door's own
// credential, such as the contract a caller states (pluginContractHeader), and nil for a request
// that carries none.
type freshSessionDoor struct {
	name string
	by   supervise.SuspendSource
	ask  func(t *testing.T, h *harness, issue string, role claim.Role, stated http.Header) *httptest.ResponseRecorder
}

func freshSessionDoors() []freshSessionDoor {
	return []freshSessionDoor{
		{"the operator's retry --fresh-session", supervise.SuspendedByOperator, func(t *testing.T, h *harness, issue string, role claim.Role, stated http.Header) *httptest.ResponseRecorder {
			t.Helper()
			header := stated.Clone()
			if header == nil {
				header = http.Header{}
			}
			header.Set("Authorization", "Bearer "+testOperatorToken)
			return h.request(http.MethodPost, "/legion/v1/operator/claims/"+string(freshSessionToken(t, issue, role))+"/retry",
				RetryRequest{FreshSession: true}, header)
		}},
		{"the controller's fresh_session", supervise.SuspendedByController, func(t *testing.T, h *harness, issue string, role claim.Role, stated http.Header) *httptest.ResponseRecorder {
			t.Helper()
			grant := controllerGrant(t, h)
			return h.request(http.MethodPost, "/legion/v1/claims/fresh-session",
				ClaimRequest{GrantID: grant.GrantID, Issue: issue, Role: string(role)}, stated)
		}},
	}
}

// wantHeldRefusal holds the answer this door gave the fresh session of token's agent, over which
// a suspension by heldBy is held, to the refusal it gives such an agent: the held suspension's
// own, code and message (refuseHeldSuspension), except where the suspension outranks the door's
// caller. The agent door refuses the controller the operator's suspension, held or landed,
// before the fresh session reads anything of the claim (agentDoor, SUSPENDED_BY_OPERATOR), and
// nothing outranks the operator.
func (d freshSessionDoor) wantHeldRefusal(t *testing.T, recorder *httptest.ResponseRecorder, token claim.Token,
	heldBy supervise.SuspendSource, code, message string) {
	t.Helper()
	if d.by == supervise.SuspendedByController && heldBy == supervise.SuspendedByOperator {
		code, message = suspendedByOperator, operatorHoldRefusal(token, "a fresh session", "the controller")
	}
	refusedSaying(t, recorder, http.StatusConflict, code, message)
}

func freshSessionToken(t *testing.T, issue string, role claim.Role) claim.Token {
	t.Helper()
	token, err := claim.NewToken(testProject, issue, role)
	if err != nil {
		t.Fatalf("token of %s's %s: %v", issue, role, err)
	}
	return token
}

// idleOnTheLadder is the claim the provider-errors notice names: a phase worker that worked its
// task, whose turn ended in a provider error, so the task is kept and the claim waits out the
// ladder with nothing running. It is live and idle, which is why a recovery that reached only
// stopped and failed claims would miss it.
func idleOnTheLadder(t *testing.T, h *harness) claim.Token {
	t.Helper()
	token, _ := h.launchIn("LEGION-208", "LEGION-209", claim.RoleImplementer)
	h.ready(token, "ses_implementer", 1)
	workingIssue(t, h, phase.Implementing)
	if recorder := h.operator(http.MethodPost, "/legion/v1/operator/claims/"+string(token)+"/deliver",
		DeliverRequest{Task: "Continue implementing."}); recorder.Code != http.StatusOK {
		t.Fatalf("deliver = %d, want 200; body %s", recorder.Code, recorder.Body)
	}
	m, _ := h.supervisor.Machine(token)
	pending := m.Claim().Pending
	if pending == nil {
		t.Fatal("the delivered task is on no claim")
	}
	if err := m.Handle(h.ctx, supervise.StreamTurnStart{Claim: token, DeliveryID: pending.ID}); err != nil {
		t.Fatalf("start the turn: %v", err)
	}
	if err := m.Handle(h.ctx, supervise.StreamPromptResult{
		Claim: token, DeliveryID: pending.ID, AgentInvoked: true, Error: "overloaded_error", HTTPStatus: 529,
	}); err != nil {
		t.Fatalf("the turn's provider error: %v", err)
	}
	if err := m.Handle(h.ctx, supervise.StreamTurnEnd{Claim: token}); err != nil {
		t.Fatalf("end the turn: %v", err)
	}
	if c := m.Claim(); c.State != supervise.StateIdle || c.ProviderErrorRun != 1 {
		t.Fatalf("the claim is %s with a run of %d provider errors, want it idle on the ladder after one", c.State, c.ProviderErrorRun)
	}
	return token
}

// readyImplementer is LEGION-209's implementer registered on a session and ready, the state
// every live case below starts from.
func readyImplementer(t *testing.T, h *harness) claim.Token {
	t.Helper()
	token, _ := h.launchIn("LEGION-208", "LEGION-209", claim.RoleImplementer)
	h.ready(token, "ses_implementer", 1)
	workingIssue(t, h, phase.Implementing)
	return token
}

// suspendedImplementer is readyImplementer suspended by source: what the daemon's own suspend
// leaves, and what the release of an idle issue pod leaves. Neither suspension holds against a
// rule, so a start the phase's restart queues can reach such a claim while this route works.
func suspendedImplementer(t *testing.T, h *harness, by supervise.SuspendSource) claim.Token {
	t.Helper()
	token := readyImplementer(t, h)
	m, _ := h.supervisor.Machine(token)
	if err := m.Handle(h.ctx, supervise.RequestSuspend{Claim: token, Reason: string(by) + " suspended the claim", By: by}); err != nil {
		t.Fatalf("suspend %s by %s: %v", token, by, err)
	}
	if got := h.stored(token); got.State != supervise.StateSuspended || got.SuspendedBy != by {
		t.Fatalf("the worker is %s suspended by %q, want it suspended by %q", got.State, got.SuspendedBy, by)
	}
	return token
}

// freshSessionCase is one claim the operation reaches, in the state `c-r3-operator` names.
type freshSessionCase struct {
	name  string
	issue string
	role  claim.Role
	// start leaves the claim in that state and answers its token.
	start func(t *testing.T, h *harness) claim.Token
	// facts is how many workflow facts the start applies: a phase worker that comes back owing
	// no task is started through its issue's phase, which is what hands it that phase's task,
	// and a claim that owes one keeps it and needs no phase.
	facts int
	// launches is whether the request itself asks the runtime to launch the claim: the daemon
	// resumes a claim it suspended, where a claim the workflow's phase start relaunches is
	// launched by the outbox lane long after this answer.
	launches bool
}

func freshSessionCases() []freshSessionCase {
	return []freshSessionCase{
		{
			name: "a phase worker idle on the provider-error ladder", issue: "LEGION-209", role: claim.RoleImplementer, launches: true,
			start: idleOnTheLadder,
		},
		{
			// The controller's suspension, which both doors lift: the operator's lifts every
			// suspension, and the controller's its own. The operator's own suspension is the
			// controller door's SUSPENDED_BY_OPERATOR, which
			// TestTheControllerCannotGetPastTheOperatorsSuspension holds, and the operator's door
			// is held to it in TestTheOperatorLiftsItsOwnSuspensionAndTheControllers.
			name: "a suspended phase worker", issue: "LEGION-209", role: claim.RoleImplementer, facts: 1, launches: true,
			start: controllerSuspendedImplementer,
		},
		{
			name: "a phase worker an operator stopped", issue: "LEGION-209", role: claim.RoleImplementer, facts: 1,
			start: func(t *testing.T, h *harness) claim.Token {
				t.Helper()
				token := readyImplementer(t, h)
				if recorder := h.operator(http.MethodPost, "/legion/v1/operator/claims/"+string(token)+"/stop", nil); recorder.Code != http.StatusOK {
					t.Fatalf("stop = %d, want 200; body %s", recorder.Code, recorder.Body)
				}
				return token
			},
		},
		{
			name: "a failed phase worker", issue: "LEGION-209", role: claim.RoleImplementer, facts: 1,
			start: func(t *testing.T, h *harness) claim.Token {
				t.Helper()
				token := readyImplementer(t, h)
				refused := fake.SpawnResult{Err: errors.New("the runtime refused the launch")}
				h.runtime.ScriptResume(refused, refused, refused)
				m, _ := h.supervisor.Machine(token)
				loc := m.Claim().Locator
				if loc == nil {
					t.Fatal("the ready worker runs no process")
				}
				if err := m.Handle(h.ctx, supervise.RuntimeObservation{
					Observation: runtime.Observation{Locator: *loc, Kind: runtime.Gone},
				}); err == nil {
					t.Fatal("the relaunches the runtime refused answered no error")
				}
				if got := m.Claim().State; got != supervise.StateFailed {
					t.Fatalf("the worker is %s, want failed", got)
				}
				return token
			},
		},
		{
			name: "an idle root architect", issue: "LEGION-208", role: claim.RoleArchitect, launches: true,
			start: func(t *testing.T, h *harness) claim.Token {
				t.Helper()
				if recorder := h.operator(http.MethodPost, "/legion/v1/operator/claims", spawnBody()); recorder.Code != http.StatusCreated {
					t.Fatalf("spawn the root = %d, want 201; body %s", recorder.Code, recorder.Body)
				}
				token := freshSessionToken(t, "LEGION-208", claim.RoleArchitect)
				h.ready(token, "ses_architect", 1)
				m, _ := h.supervisor.Machine(token)
				if err := m.Handle(h.ctx, supervise.StreamTurnStart{Claim: token}); err != nil {
					t.Fatalf("start the architect's turn: %v", err)
				}
				if err := m.Handle(h.ctx, supervise.StreamTurnEnd{Claim: token}); err != nil {
					t.Fatalf("end the architect's turn: %v", err)
				}
				if got := m.Claim().State; got != supervise.StateIdle {
					t.Fatalf("the root architect is %s, want idle", got)
				}
				return token
			},
		},
	}
}

// Every claim of the project that is not in a turn gets a new session through either door: the
// claim forgets the session it recorded and starts again, and the run of provider errors it carried
// starts again with it, so the provider-errors notice can be sent a second time (internal/daemon's
// providerErrorRunReached says to whom). A phase worker that comes back owing no task is started
// through its issue's phase, which is what hands it that phase's task: without it a tester waiting
// on CI, or a worker an idle release suspended, would come back in a new session with nothing to
// do. A claim that still owes a task keeps it, and a root architect works no phase at all.
func TestAFreshSessionStartsEveryClaimThatIsNotInATurn(t *testing.T) {
	for _, door := range freshSessionDoors() {
		for _, tc := range freshSessionCases() {
			t.Run(door.name+": "+tc.name, func(t *testing.T) {
				facts := &phaseRestarter{}
				h := freshSessionHarness(t, facts)
				token := tc.start(t, h)
				before := h.stored(token)
				if before.Session == "" {
					t.Fatalf("the %s records no session to leave behind", tc.name)
				}
				calls := len(h.runtime.Calls())

				recorder := door.ask(t, h, tc.issue, tc.role, nil)

				if recorder.Code != http.StatusOK && recorder.Code != http.StatusAccepted {
					t.Fatalf("the fresh session = %d, want 200 or 202; body %s", recorder.Code, recorder.Body)
				}
				after := h.stored(token)
				if after.Session != "" || after.SessionFile != "" {
					t.Errorf("the fresh session left session %q (%q) on the claim, want both forgotten", after.Session, after.SessionFile)
				}
				if after.ProviderErrorRun != 0 {
					t.Errorf("the claim's run of provider errors is %d, want 0: the new session has had no turn refused", after.ProviderErrorRun)
				}
				if applied := facts.recorded(); len(applied) != tc.facts {
					t.Fatalf("the fresh session applied %#v, want %d facts", applied, tc.facts)
				}
				if tc.facts > 0 {
					if fact, ok := facts.recorded()[0].(intake.RestartPhase); !ok || fact.Issue != tc.issue || fact.Role != tc.role {
						t.Errorf("the fresh session applied %#v, want RestartPhase{%s, %s}", facts.recorded()[0], tc.issue, tc.role)
					}
				}
				if !tc.launches {
					return
				}
				// The daemon started the claim itself, and with no recorded session the launch
				// is a spawn rather than a resume of the session being dropped. The answer is
				// given once the start is written launching, and the start goes on past it
				// (startUnderWay), so the runtime's calls are read once it has ended.
				startEnded(h, token)
				launches := h.runtime.Calls()[calls:]
				if len(launches) == 0 {
					t.Fatalf("the fresh session asked the runtime nothing, want the claim launched again")
				}
				for _, call := range launches {
					if call.Method == "Resume" {
						t.Errorf("the fresh session resumed %q, want a new session spawned", call.Spec.ResumeSessionFile)
					}
				}
			})
		}
	}
}

// freshSessionWorkflow is the fresh session driven against the daemon's own workflow engine
// rather than a recorder of the facts it applies, which is what a case about the waiting line
// needs: the line is read from the rows the restart writes (workflow.StartOrOwe), and a fake
// that records the fact and writes nothing would leave every such case passing on a line that
// was never built.
func freshSessionWorkflow(t *testing.T) (*harness, record.Store) {
	t.Helper()
	records := record.NewStore()
	engine := workflow.New(records, workflow.Config{Project: testDispatchProject, Repositories: testRepositories,
		Steps: config.DesignGateRootIssues.Steps()}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	return freshSessionHarness(t, engine), records
}

// stoppedWaitingImplementer is the claim this case is about: LEGION-209's implementer stopped by
// an operator, so it is retired with its process gone, while its issue stands in implementing
// holding no slot. The issue owes its worker no start either — the owed start row of a retired
// phase worker is what admission's repair ends (admit's finishFencedStarts) — and that row is
// the one record through which the waiting line reads an issue standing in a worker phase
// (record.Waiting over LineFacts.Owed). So the issue waits for a slot in no part of the line:
// until a start is written again, no promotion can ever reach it.
func stoppedWaitingImplementer(t *testing.T, h *harness) claim.Token {
	t.Helper()
	root := "LEGION-208"
	h.recordIssue(record.Issue{Key: root, Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: root,
		Project: testProject, Title: root, Phase: phase.Planning, Generation: 1, Status: "in_progress", Rank: "U"})
	token, _ := h.launchIn(root, "LEGION-209", claim.RoleImplementer)
	h.ready(token, "ses_implementer", 1)
	workingIssue(t, h, phase.Implementing)
	if recorder := h.operator(http.MethodPost, "/legion/v1/operator/claims/"+string(token)+"/stop", nil); recorder.Code != http.StatusOK {
		t.Fatalf("stop = %d, want 200; body %s", recorder.Code, recorder.Body)
	}
	if got := h.stored(token).State; got != supervise.StateRetired {
		t.Fatalf("the stopped worker is %s, want retired", got)
	}
	return token
}

// freshSessionLine is admission's waiting line and the facts it is read from, judged by
// blockers.JudgeLine from the stored state: the held set, the children-first waits and the waits
// of started issues (record.LineFacts.Held, ChildWaits and Waits). It runs none of the releases
// a pass runs before it judges the line.
func freshSessionLine(t *testing.T, h *harness, records record.Store) ([]record.LineEntry, record.LineFacts) {
	t.Helper()
	var (
		line  []record.LineEntry
		facts record.LineFacts
	)
	if err := store.Transact(h.ctx, h.store.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		issues, err := records.Issues(h.ctx, tx)
		if err != nil {
			return err
		}
		slots, err := records.Slots(h.ctx, tx)
		if err != nil {
			return err
		}
		// The Dispatch project key is what the starts a project owes are read under
		// (record.Store.OwedStarts), and the tree lifecycles under the claim token derived from
		// it (record.ReadLifecycles), so this passes the one key the daemon passes.
		if facts, err = record.ReadLineFacts(h.ctx, tx, records, testDispatchProject, issues, config.DesignGateRootIssues.Steps()); err != nil {
			return err
		}
		_, facts, line, _, err = blockers.JudgeLine(h.ctx, tx, records, testDispatchProject, issues, slots, facts, nil, time.Now())
		return err
	}); err != nil {
		t.Fatalf("read the waiting line: %v", err)
	}
	return line, facts
}

// lineEntryOf is issue's place in the waiting line, and nil when the line does not hold it.
func lineEntryOf(line []record.LineEntry, issue string) *record.LineEntry {
	for i, entry := range line {
		if entry.Issue.Key == issue {
			return &line[i]
		}
	}
	return nil
}

// lineKeys is the keys of the waiting line, in the line's own order.
func lineKeys(line []record.LineEntry) []string {
	keys := make([]string, len(line))
	for i, entry := range line {
		keys[i] = entry.Issue.Key
	}
	return keys
}

// A stopped phase worker whose issue was waiting for a slot, rather than holding one, comes back
// to an issue that can get one. The claim relaunching is not enough and not the point: an issue
// standing in a worker phase reaches the waiting line only through the start it owes that worker
// (record.Waiting over LineFacts.Owed), and the admission repair ended that row when the worker
// retired. So the fresh session has to apply the phase's restart, whose start is written as an
// owed row (workflow.StartOrOwe), and not merely revive the claim: a worker brought back to an
// issue admission can never offer a slot to does nothing, with no record saying anything is
// wrong. Both doors are held to it, since the effect behind them is one. That start waits for the
// slot, so the answer names the wait (dispatch://INFRA-5649 R1): an empty answer would say the
// start ran.
func TestAFreshSessionLeavesAStoppedWorkersWaitingIssueAbleToGetASlot(t *testing.T) {
	for _, door := range freshSessionDoors() {
		t.Run(door.name, func(t *testing.T) {
			h, records := freshSessionWorkflow(t)
			token := stoppedWaitingImplementer(t, h)
			line, facts := freshSessionLine(t, h, records)
			if owed, owes := facts.Owed["LEGION-209"]; owes {
				t.Fatalf("LEGION-209 already owes its worker the start %+v, so what this case asks of the route is already there", owed)
			}
			if entry := lineEntryOf(line, "LEGION-209"); entry != nil {
				t.Fatalf("LEGION-209 is already in the waiting line as kind %d, so this case proves nothing", entry.Kind)
			}

			recorder := door.ask(t, h, "LEGION-209", claim.RoleImplementer, nil)

			if recorder.Code != http.StatusOK && recorder.Code != http.StatusAccepted {
				t.Fatalf("the fresh session = %d, want 200 or 202; body %s", recorder.Code, recorder.Body)
			}
			want := string(token) + " stays retired with its recorded session ses_implementer left behind, and the start of its phase " +
				"implementing waits for an admission slot of LEGION-209, which holds none; `read_state` (`legion claims list`) shows its state"
			if note := freshSessionNote(t, recorder); note != want {
				t.Fatalf("the answer says %q, want %q: the phase was restarted, and its start waits for the slot", note, want)
			}
			if after := h.stored(token); after.Session != "" || after.SessionFile != "" {
				t.Errorf("the fresh session left session %q (%q) on the claim, want both forgotten", after.Session, after.SessionFile)
			}
			line, facts = freshSessionLine(t, h, records)
			owed, owes := facts.Owed["LEGION-209"]
			if !owes {
				t.Fatal("LEGION-209 owes its worker no start after the fresh session: that row is the whole of what puts an issue standing in a worker phase in the waiting line, so admission would never offer it a slot and the worker would come back to an issue that never runs")
			}
			if owed.Role != claim.RoleImplementer || owed.Phase != phase.Implementing || owed.Generation != 1 {
				t.Errorf("the start LEGION-209 owes is %+v, want the implementer's own, stamped implementing at generation 1", owed)
			}
			entry := lineEntryOf(line, "LEGION-209")
			if entry == nil {
				t.Fatalf("LEGION-209 stands in no part of the waiting line %v after the fresh session", lineKeys(line))
			}
			if entry.Kind != record.LineReturning {
				t.Errorf("LEGION-209 waits as line kind %d, want %d (record.LineReturning): its work came back", entry.Kind, record.LineReturning)
			}
		})
	}
}

// refusedRestart is the phase's restart the workflow refuses, in the words it refuses it with.
func refusedRestart() *phaseRestarter {
	facts := &phaseRestarter{}
	facts.refusal = &intake.Refusal{
		Status: http.StatusConflict, Code: "PHASE_REFUSED",
		Message: "LEGION-209 works no phase the implementer can be restarted on",
	}
	return facts
}

// freshSessionNote is the sentence both doors carry when the claim is back in a new session and
// nothing restarted its phase (api.FreshSessionResponse, api.OperatorClaim), and empty when the
// answer carries none. The operator's door answers the whole claim, so this reads the one member
// rather than the body.
func freshSessionNote(t *testing.T, recorder *httptest.ResponseRecorder) string {
	t.Helper()
	var answer struct {
		PhaseNotRestarted string `json:"phaseNotRestarted"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &answer); err != nil {
		t.Fatalf("decode the answer %s: %v", recorder.Body, err)
	}
	return answer.PhaseNotRestarted
}

// A phase worker that owes no task is started through its issue's phase, and a restart the
// workflow refuses is no refusal of the fresh session: the resume runs first, so the claim is
// back in a new session whatever the workflow answers, and that is what the caller is told. The
// answer names the refused restart, because nothing in the claim's state records that its phase
// was not restarted. A refusal here instead would tell the caller nothing happened for a worker
// this route had just relaunched, and, for the worker it suspended itself, leave it stopped
// behind a hold no rule of the daemon's can lift. The hold here is the controller's, which both
// doors lift; the controller's door refuses the operator's own
// (TestTheControllerCannotGetPastTheOperatorsSuspension).
func TestAFreshSessionStartsTheClaimWhenThePhaseRestartIsRefused(t *testing.T) {
	for _, door := range freshSessionDoors() {
		for _, tc := range []struct {
			name  string
			start func(t *testing.T, h *harness) claim.Token
		}{
			{"an agent the controller suspended", controllerSuspendedImplementer},
			{"a claim the daemon suspended", func(t *testing.T, h *harness) claim.Token {
				t.Helper()
				return suspendedImplementer(t, h, supervise.SuspendedByDaemon)
			}},
			{"a claim an idle release suspended", func(t *testing.T, h *harness) claim.Token {
				t.Helper()
				return suspendedImplementer(t, h, supervise.SuspendedByReleased)
			}},
			{"a ready worker owing no task", readyImplementer},
		} {
			t.Run(door.name+": "+tc.name, func(t *testing.T) {
				facts := refusedRestart()
				h := freshSessionHarness(t, facts)
				token := tc.start(t, h)
				spawns, resumes := len(h.runtime.CallsOf("Spawn")), len(h.runtime.CallsOf("Resume"))

				recorder := door.ask(t, h, "LEGION-209", claim.RoleImplementer, nil)

				if recorder.Code != http.StatusOK {
					t.Fatalf("the fresh session = %d, want 200: the claim started, and only its phase did not; body %s", recorder.Code, recorder.Body)
				}
				want := string(token) + " is back in a new session owing no task, and nothing restarted its phase: " +
					"LEGION-209 works no phase the implementer can be restarted on"
				if got := freshSessionNote(t, recorder); got != want {
					t.Errorf("the answer says %q, want %q", got, want)
				}
				if applied := facts.recorded(); len(applied) != 1 {
					t.Fatalf("the fresh session applied %#v, want the phase's restart alone", applied)
				}
				after := h.stored(token)
				if after.State != supervise.StateLaunching || after.Session != "" || after.SessionFile != "" {
					t.Errorf("the claim is %s recording session %q (%q), want it launching in a new session", after.State, after.Session, after.SessionFile)
				}
				// The answer is given once the start is written launching, and the start goes on
				// past it (startUnderWay), so the runtime's calls are read once it has ended.
				startEnded(h, token)
				if got := len(h.runtime.CallsOf("Spawn")); got != spawns+1 {
					t.Errorf("the fresh session made %d spawns, want one more than the %d before it", got, spawns)
				}
				if got := len(h.runtime.CallsOf("Resume")); got != resumes {
					t.Errorf("the fresh session resumed a session %d times, want the %d before it: the claim records none", got, resumes)
				}
			})
		}
	}
}

// ruleResumingRestart is the phase's restart with the outbox lane behind it: the fact's own
// commit hook posts the rule's resume that lane posts once the fact commits (store.OnCommit,
// which is how the lane is woken), and that resume is what relaunches a claim no operator
// suspended. The hook runs after the commit, as the lane does, because a machine event posted
// inside the fact's transaction would wait on the fact lock that transaction holds.
type ruleResumingRestart struct {
	phaseRestarter
	resume func() error
	posted bool
	failed error
}

func (r *ruleResumingRestart) Apply(ctx context.Context, tx pgx.Tx, fact intake.Fact) (intake.Result, error) {
	store.OnCommit(ctx, func() {
		r.posted = true
		r.failed = r.resume()
	})
	return r.phaseRestarter.Apply(ctx, tx, fact)
}

// The resume runs before the phase's restart, so the start that restart queues finds the claim
// already relaunched and does nothing. Run the other way round, the lane's rule resume reached
// the suspended claim first — neither the daemon's suspension nor an idle release's holds
// against a rule — and this route's own resume then met a launching claim, which the machine
// refuses: the caller read a 409 for a claim that was relaunching.
func TestAFreshSessionOutrunsTheRuleResumeThePhaseFactWakes(t *testing.T) {
	for _, door := range freshSessionDoors() {
		for _, by := range []supervise.SuspendSource{supervise.SuspendedByDaemon, supervise.SuspendedByReleased} {
			t.Run(door.name+": suspended by "+string(by), func(t *testing.T) {
				facts := &ruleResumingRestart{}
				h := freshSessionHarness(t, facts)
				token := suspendedImplementer(t, h, by)
				// The issue holds its admission slot, so the restart's start waits for none and the
				// answer names no wait (TestAFreshSessionOfASuspendedWorkerWhoseTaskWaitsForASlotSaysItRuns).
				slotOf(t, h, "LEGION-209")
				m, _ := h.supervisor.Machine(token)
				facts.resume = func() error {
					return m.Handle(h.ctx, supervise.RequestRuleResume{Claim: token, Reason: "it owns its issue's phase"})
				}
				spawns := len(h.runtime.CallsOf("Spawn"))

				recorder := door.ask(t, h, "LEGION-209", claim.RoleImplementer, nil)

				if recorder.Code != http.StatusOK && recorder.Code != http.StatusAccepted {
					t.Fatalf("the fresh session = %d, want 200 or 202; body %s", recorder.Code, recorder.Body)
				}
				if !facts.posted {
					t.Fatal("the fresh session applied no fact, so no lane's resume raced it")
				}
				if facts.failed != nil {
					t.Fatalf("the lane's resume under the fact: %v", facts.failed)
				}
				if note := freshSessionNote(t, recorder); note != "" {
					t.Errorf("the answer says %q, want nothing: the phase was restarted", note)
				}
				after := h.stored(token)
				if after.State != supervise.StateLaunching || after.Session != "" {
					t.Errorf("the claim is %s recording session %q, want it launching in a new session", after.State, after.Session)
				}
				if got := len(h.runtime.CallsOf("Spawn")); got != spawns+1 {
					t.Errorf("the fresh session made %d spawns, want one more than the %d before it: the lane's resume finds the claim launching", got, spawns)
				}
			})
		}
	}
}

// A phase worker that holds only the daemon's own delivery of a relaunch's record owes no task:
// that delivery carries no run, phase or entry, only the sentence of what the relaunch ended
// (supervise.Delivery.Relaunch). So its fresh session restarts its issue's phase
// (restartWorkedPhase), as the fresh session of a worker holding nothing does, rather than bring
// it back in a new session with nothing to do. Both doors are held to it, since the effect behind
// them is one.
func TestAFreshSessionOfAWorkerHoldingOnlyARelaunchDeliveryRestartsItsPhase(t *testing.T) {
	for _, door := range freshSessionDoors() {
		t.Run(door.name, func(t *testing.T) {
			facts := &phaseRestarter{}
			h := freshSessionHarness(t, facts)
			token := readyImplementer(t, h)
			slotOf(t, h, "LEGION-209")
			m, _ := h.supervisor.Machine(token)
			// The worker's process dies in a turn of the agent's own, so the relaunch records what
			// it cut off, and the relaunched agent's ready, holding no task, is given the daemon's
			// own delivery of that record (supervise's queueRelaunch). No shim is connected, so
			// that delivery waits unsent.
			if err := m.Handle(h.ctx, supervise.StreamTurnStart{Claim: token}); err != nil {
				t.Fatalf("start the agent's own turn: %v", err)
			}
			h.relaunch(token)
			h.ready(token, "ses_implementer", 2)
			if held := h.stored(token).Pending; held == nil || !held.Relaunch() {
				t.Fatalf("the relaunched worker holds %+v, want the daemon's own delivery of the relaunch's record alone", held)
			}

			recorder := door.ask(t, h, "LEGION-209", claim.RoleImplementer, nil)

			if recorder.Code != http.StatusOK && recorder.Code != http.StatusAccepted {
				t.Fatalf("the fresh session = %d, want 200 or 202; body %s", recorder.Code, recorder.Body)
			}
			if note := freshSessionNote(t, recorder); note != "" {
				t.Errorf("the answer says %q, want nothing: the phase was restarted", note)
			}
			applied := facts.recorded()
			if len(applied) != 1 {
				t.Fatalf("the fresh session applied %#v, want the phase's restart alone", applied)
			}
			if fact, ok := applied[0].(intake.RestartPhase); !ok || fact.Issue != "LEGION-209" || fact.Role != claim.RoleImplementer {
				t.Errorf("the fresh session applied %#v, want RestartPhase{LEGION-209, implementer}", applied[0])
			}
			if after := h.stored(token); after.Session != "" || after.State != supervise.StateLaunching {
				t.Errorf("the claim is %s recording session %q, want it launching in a new session", after.State, after.Session)
			}
		})
	}
}

// A phase worker that holds only a task of news of the approved design alone owes no task of its
// phase either: such a task asks the worker to read what changed, and holds no work of the claim's
// (supervise.HoldsWork). So its fresh session restarts its issue's phase as for a worker holding
// nothing, and the restart's task, which carries the entry its row names, then takes the untaken
// news task's place and carries that news itself (supervise's Machine.supersedes;
// dispatch://INFRA-175's census, item 10). Both doors are held to it, since the effect behind them
// is one.
func TestAFreshSessionOfAWorkerHoldingOnlyANewsTaskRestartsItsPhase(t *testing.T) {
	for _, door := range freshSessionDoors() {
		t.Run(door.name, func(t *testing.T) {
			facts := &phaseRestarter{}
			h := freshSessionHarness(t, facts)
			token := readyImplementer(t, h)
			slotOf(t, h, "LEGION-209")
			m, _ := h.supervisor.Machine(token)
			// A news-only start reached the worker between turns. No shim is connected, so the
			// task waits unsent.
			news := []byte(`{"items":[{"issue":"LEGION-209","audience":"holder","step":"spec","artifact":"artifact-spec","from":3,"to":5}]}`)
			if err := m.Handle(h.ctx, supervise.RequestDeliver{Claim: token, ID: "outbox:91", Task: "The approved design changed.",
				Phase: phase.Implementing, Generation: h.stored(token).Generation, News: news, NewsOnly: true}); err != nil {
				t.Fatalf("queue the news task: %v", err)
			}
			if held := h.stored(token).Pending; held == nil || !held.NewsOnly {
				t.Fatalf("the worker holds %+v, want the task of news alone", held)
			}

			recorder := door.ask(t, h, "LEGION-209", claim.RoleImplementer, nil)

			if recorder.Code != http.StatusOK && recorder.Code != http.StatusAccepted {
				t.Fatalf("the fresh session = %d, want 200 or 202; body %s", recorder.Code, recorder.Body)
			}
			if note := freshSessionNote(t, recorder); note != "" {
				t.Errorf("the answer says %q, want nothing: the phase was restarted", note)
			}
			applied := facts.recorded()
			if len(applied) != 1 {
				t.Fatalf("the fresh session applied %#v, want the phase's restart alone: a task of news alone is no task of the phase", applied)
			}
			if fact, ok := applied[0].(intake.RestartPhase); !ok || fact.Issue != "LEGION-209" || fact.Role != claim.RoleImplementer {
				t.Errorf("the fresh session applied %#v, want RestartPhase{LEGION-209, implementer}", applied[0])
			}
		})
	}
}

// A tester that holds only the task of a production check look owes no task of its phase once its
// issue runs again (record.LookHolds, owesTask): the look's task is one its send drops, even while
// the check stays open at that look. So its fresh session restarts its issue's phase
// (restartWorkedPhase), as the fresh session of a worker holding nothing does, rather than bring it
// back in a new session with nothing to do: the carried live case of INFRA-3084. The look stays
// open, since the issue that runs again alone ends the hold: record.LookHolds is false for an
// issue in the workflow whatever its look is, so a look that had ended too would change nothing.
// Both doors are held to it, since the effect behind them is one.
func TestAFreshSessionOfATesterHoldingALooksTaskOfAnIssueThatRunsAgainRestartsItsPhase(t *testing.T) {
	opened := time.Date(2026, 11, 27, 9, 0, 0, 0, time.UTC)
	const lookID = "LOOKIDFRESHSESSION00000001"
	for _, door := range freshSessionDoors() {
		t.Run(door.name, func(t *testing.T) {
			facts := &phaseRestarter{}
			h := freshSessionHarness(t, facts)
			token, _ := h.launchIn("LEGION-208", "LEGION-209", claim.RoleTester)
			h.ready(token, "ses_tester", 1)
			workingIssue(t, h, phase.Testing)
			// The issue holds its admission slot, so the restart's start waits for none and the
			// answer names no wait (TestAFreshSessionOfASuspendedWorkerWhoseTaskWaitsForASlotSaysItRuns).
			slotOf(t, h, "LEGION-209")
			if err := store.Transact(h.ctx, h.store.Pool(), func(ctx context.Context, tx pgx.Tx) error {
				return record.NewStore().PutProductionCheck(ctx, tx, record.ProductionCheck{
					Issue: "LEGION-209", Project: testProject, Tree: "LEGION-208", Repo: "acme/widgets", Number: 42, MergeSHA: "merge-42",
					Role: claim.RoleTester, OpenedAt: opened, BoundAt: opened.Add(48 * time.Hour),
					Looks: 1, LookOpen: true, LookWakeAt: &opened, LastWakeKind: "merge", LastWakeDetail: "merge-42", LastWakeAt: &opened,
					LookID: lookID, LookIDLook: 1, LookIDOpenedAt: opened,
				})
			}); err != nil {
				t.Fatalf("seed the production check of LEGION-209: %v", err)
			}
			m, _ := h.supervisor.Machine(token)
			// Look 1's task reached the tester before the issue ran again. No shim is
			// connected, so the task waits unsent.
			if err := m.Handle(h.ctx, supervise.RequestDeliver{Claim: token, ID: "outbox:57", Task: "Production check of LEGION-209: look 1.",
				Generation: h.stored(token).Generation, CheckLook: supervise.CheckLook{Look: 1, OpenedAt: opened}, LookID: lookID}); err != nil {
				t.Fatalf("queue look 1's task: %v", err)
			}
			if held := h.stored(token).Pending; held == nil || held.CheckLook.Look != 1 || held.LookID != lookID {
				t.Fatalf("the tester holds %+v, want look 1's task alone", held)
			}

			recorder := door.ask(t, h, "LEGION-209", claim.RoleTester, nil)

			if recorder.Code != http.StatusOK && recorder.Code != http.StatusAccepted {
				t.Fatalf("the fresh session = %d, want 200 or 202; body %s", recorder.Code, recorder.Body)
			}
			if note := freshSessionNote(t, recorder); note != "" {
				t.Errorf("the answer says %q, want nothing: the phase was restarted", note)
			}
			applied := facts.recorded()
			if len(applied) != 1 {
				t.Fatalf("the fresh session applied %#v, want the phase's restart alone: the task of a look that no longer holds is no task of the phase", applied)
			}
			if fact, ok := applied[0].(intake.RestartPhase); !ok || fact.Issue != "LEGION-209" || fact.Role != claim.RoleTester {
				t.Errorf("the fresh session applied %#v, want RestartPhase{LEGION-209, tester}", applied[0])
			}
			if strings.Contains(recorder.Body.String(), lookID) {
				t.Errorf("the answer %s carries the look id", recorder.Body)
			}
		})
	}
}

// A claim in a turn is refused through either door, word for word: suspending it would cut the
// turn off, and that turn may be the one that ends the run of provider errors. The claim is left
// exactly as it was, its session included.
func TestAFreshSessionIsRefusedForAClaimInATurn(t *testing.T) {
	for _, door := range freshSessionDoors() {
		t.Run(door.name, func(t *testing.T) {
			h := freshSessionHarness(t, &phaseRestarter{})
			token := readyImplementer(t, h)
			m, _ := h.supervisor.Machine(token)
			if err := m.Handle(h.ctx, supervise.StreamTurnStart{Claim: token}); err != nil {
				t.Fatalf("start the turn: %v", err)
			}

			recorder := door.ask(t, h, "LEGION-209", claim.RoleImplementer, nil)

			refusedSaying(t, recorder, http.StatusConflict, claimInATurn,
				inATurnRefusal(token, "a fresh session would cut that turn off", wantFreshSessionReaches))
			if after := h.stored(token); after.Session != "ses_implementer" || after.State != supervise.StateWorking {
				t.Errorf("the refused claim is %s recording session %q, want it working on the session it had", after.State, after.Session)
			}
		})
	}
}

// A ready claim a suspension is held over is answered in this route's own words rather than
// started: a fresh session suspends a ready claim as the operator and then resumes it, and
// the suspension it runs lets the held request go with the process (supervise's letGo), so
// the operator's own suspend — answered 202 and still waiting on its retry — would be
// dropped unrun and the worker started again in a new session. The hold is the operator's, so
// the controller's door refuses it first, in the hold's own code (wantHeldRefusal). The
// compaction's answer to the same claim is its own route's (compact_test.go), and the fixture
// both read is shared (recovery_refusals_test.go).
func TestAFreshSessionOfAReadyClaimUnderAHeldSuspensionIsRefused(t *testing.T) {
	for _, door := range freshSessionDoors() {
		t.Run(door.name, func(t *testing.T) {
			h := compactHarness(t, nil)
			token := suspensionHeldOverAReadyAgent(t, h)
			launches := len(h.runtime.CallsOf("Resume")) + len(h.runtime.CallsOf("Spawn"))

			recorder := door.ask(t, h, "LEGION-209", claim.RoleImplementer, nil)

			door.wantHeldRefusal(t, recorder, token, supervise.SuspendedByOperator, claimUnsettled,
				heldSuspensionRefusal(token, freshSessionName, "a fresh session", wantFreshSessionLive))
			m, _ := h.supervisor.Machine(token)
			if view := m.View(); view.State != supervise.StateReady || !view.SuspensionHeld {
				t.Errorf("the refused claim is %s holding %v, want the ready claim with the operator's own hold, still waiting on its retry",
					view.State, view.SuspensionHeld)
			}
			if after := h.stored(token); after.Session != "ses_implementer" {
				t.Errorf("the refused claim records session %q, want the session it had", after.Session)
			}
			if got := len(h.runtime.CallsOf("Resume")) + len(h.runtime.CallsOf("Spawn")); got != launches {
				t.Errorf("the runtime was asked for %d launches, want the %d made before the refusal", got, launches)
			}
		})
	}
}

// turnStartingStop is a daemon that is not stopping, and the one seam a test has for starting a
// turn in the instant the fresh session's suspend races: the suspend asks Options.Stopping
// whether the daemon is stopping (api's stopped) on the statement between freshSession's read of
// the claim's state and the machine's lock, and nothing else either door runs asks it at all. The
// first question starts the turn and then answers that the daemon runs on, so the suspension
// reaches a machine whose claim is working. Production code knows nothing of it, and the check on
// the route's own decision keeps it honest: a question asked before the suspend began its
// decision is one from somewhere else, and the test fails rather than proving the wrong gap.
type turnStartingStop struct {
	context.Context
	decisions *RouteDecisions
	token     claim.Token
	// startTurn runs once, inside the gap; failed is what it reported, which the test reads
	// after the request is answered.
	startTurn func() error
	once      sync.Once
	failed    error
}

func (s *turnStartingStop) Err() error {
	s.once.Do(func() {
		if !s.decisions.Holds(s.token) {
			s.failed = fmt.Errorf("the daemon's stop was read outside the suspend's own decision of %s, so this test no longer rides the gap between the route's read and the machine's lock", s.token)
			return
		}
		s.failed = s.startTurn()
	})
	return s.Context.Err()
}

// A turn that starts after the fresh session read the claim in none is refused through either
// door, in the words the read a moment earlier would have given, and the claim is left exactly as
// that read found it: working on the session it had, no phase fact applied, and no suspension
// held. The suspension the route posts may not be held (supervise.RequestSuspend.NeverHold),
// because the answer the caller gets says nothing happened: held, it would stop the worker when
// its turn ended, behind that answer, with the session it was told was kept.
func TestAFreshSessionRefusedForATurnThatStartedUnderItHoldsNoSuspension(t *testing.T) {
	for _, door := range freshSessionDoors() {
		t.Run(door.name, func(t *testing.T) {
			facts := &phaseRestarter{}
			decisions := NewRouteDecisions()
			race := &turnStartingStop{Context: context.Background(), decisions: decisions}
			h := freshSessionHarnessStopping(t, facts, race, decisions)
			token := readyImplementer(t, h)
			m, _ := h.supervisor.Machine(token)
			race.token = token
			race.startTurn = func() error { return m.Handle(h.ctx, supervise.StreamTurnStart{Claim: token}) }

			recorder := door.ask(t, h, "LEGION-209", claim.RoleImplementer, nil)

			if race.failed != nil {
				t.Fatalf("start the turn under the route: %v", race.failed)
			}
			refusedSaying(t, recorder, http.StatusConflict, claimInATurn,
				inATurnRefusal(token, "a fresh session would cut that turn off", wantFreshSessionReaches))
			if c := m.Claim(); c.State != supervise.StateWorking || c.SuspensionHeld || c.Session != "ses_implementer" {
				t.Fatalf("the refused claim is %s recording session %q, suspension held %t; want it working on the session it had with none held",
					c.State, c.Session, c.SuspensionHeld)
			}
			if applied := facts.recorded(); len(applied) != 0 {
				t.Errorf("the refused fresh session applied %#v, want no fact", applied)
			}

			if err := m.Handle(h.ctx, supervise.StreamTurnEnd{Claim: token}); err != nil {
				t.Fatalf("end the turn: %v", err)
			}

			if c := m.Claim(); c.State != supervise.StateIdle {
				t.Fatalf("the claim is %s once its turn ended, want it idle: the refused suspension stopped nothing", c.State)
			}
		})
	}
}

// `controller` is no role the controller's own tool may name: the roles are the six a claim can
// be on, and the project's controller is none of them. The refusal comes before the grant is
// redeemed, as every check of this route's body does.
func TestTheControllersFreshSessionRefusesTheRoleController(t *testing.T) {
	h := freshSessionHarness(t, &phaseRestarter{})
	grant := controllerGrant(t, h)

	recorder := h.request(http.MethodPost, "/legion/v1/claims/fresh-session",
		ClaimRequest{GrantID: grant.GrantID, Issue: "LEGION-209", Role: "controller"}, nil)

	refusedSaying(t, recorder, http.StatusBadRequest, "INVALID_ROLE",
		"role must be one of architect, planner, implementer, tester, reviewer, merger; "+
			"the project's controller is none of them, and its own agent takes no fresh session")
}

// The controller's own claim is refused through the operator's door too, which names a claim by
// its token and so can name the controller's: the daemon's controller keeper is what starts the
// controller in every state, so no fresh session is run on it here.
func TestAFreshSessionRefusesTheControllersOwnClaim(t *testing.T) {
	h := freshSessionHarness(t, &phaseRestarter{})
	// The refusal comes before any state is read, so the launched claim needs no agent: the
	// controller is refused whatever it is doing.
	token, _ := h.launchController()

	recorder := h.operator(http.MethodPost, "/legion/v1/operator/claims/"+string(token)+"/retry", RetryRequest{FreshSession: true})

	refused(t, recorder, http.StatusConflict, "NOT_THE_CONTROLLER")
}

// A controller that failed on OpenAI's cyber-policy refusal is no exception to the rule above: an
// earlier daemon held it, its keeper retried it no more and the operator's `legion claims retry`
// was its way back, but no hold is left, so its keeper retries it as any failed controller and
// both forms of the operator's retry are refused, leaving the claim failed with its session.
func TestTheOperatorsRetryOfAControllerFailedForCyberPolicyIsRefused(t *testing.T) {
	for _, tc := range []struct {
		name  string
		fresh bool
		code  string
	}{{"asking for a new session", true, "NOT_THE_CONTROLLER"}, {"asking for none", false, ""}} {
		t.Run(tc.name, func(t *testing.T) {
			h := freshSessionHarness(t, &phaseRestarter{})
			token := claim.ControllerToken(testProject)
			m, _, err := h.supervisor.Create(h.ctx, supervise.Claim{
				Token: token, Project: testProject, Role: claim.RoleController, Generation: 1, State: supervise.StateFailed,
				Session: "ses_controller", SessionFile: "/tmp/controller.jsonl", FailureCause: supervise.CauseCyberPolicy,
				Failure: "a provider error that cannot clear ended this claim's turn: OpenAI's cyber_policy refusal of this session's content",
			}, "")
			if err != nil {
				t.Fatalf("create the failed controller: %v", err)
			}

			recorder := h.operator(http.MethodPost, "/legion/v1/operator/claims/"+string(token)+"/retry", RetryRequest{FreshSession: tc.fresh})

			if tc.code != "" {
				refused(t, recorder, http.StatusConflict, tc.code)
			} else if recorder.Code != http.StatusConflict {
				t.Fatalf("the operator's retry of the failed controller = %d %s, want 409: its keeper retries it", recorder.Code, recorder.Body)
			}
			m.Wait()
			if c := m.Claim(); c.State != supervise.StateFailed || c.Session != "ses_controller" {
				t.Fatalf("the controller is %s recording session %q, want it failed with ses_controller as before", c.State, c.Session)
			}
		})
	}
}

// A fresh session is refused for a claim no launch has registered yet: its suspension would be
// held for the agent it is still waiting for, and the request would answer long after the claim
// moved on. The refusal says the claim is launching and which states a fresh session does
// reach, and names no moment the launch will bring (api's freshSession, askAgainLater).
func TestAFreshSessionIsRefusedForAClaimWhoseLaunchIsInFlight(t *testing.T) {
	h := freshSessionHarness(t, &phaseRestarter{})
	token, _ := h.launchIn("LEGION-208", "LEGION-209", claim.RoleImplementer)
	if got := h.stored(token).State; got != supervise.StateLaunching {
		t.Fatalf("the launched worker is %s, want launching", got)
	}

	recorder := h.operator(http.MethodPost, "/legion/v1/operator/claims/"+string(token)+"/retry", RetryRequest{FreshSession: true})

	refusedSaying(t, recorder, http.StatusConflict, claimUnsettled,
		unsettledRefusal(token, supervise.StateLaunching, wantFreshSessionReaches))
}

// The controller's door refuses a grant that is not the controller's, as every controller route
// does, and names a claim the daemon does not supervise with a 404 of its own.
func TestTheControllersFreshSessionNeedsAControllerGrantAndAClaim(t *testing.T) {
	h := freshSessionHarness(t, &phaseRestarter{})
	token, _ := h.launchIn("LEGION-208", "LEGION-209", claim.RoleImplementer)
	registered := h.registered(h.bootToken(token), "ses_implementer")
	var worker GrantResponse
	minted := h.request(http.MethodPost, "/legion/v1/grants", GrantRequest{
		SessionID: "ses_implementer", Secret: registered.Secret, Tree: "LEGION-208", Issue: "LEGION-209",
	}, nil)
	if minted.Code != http.StatusOK {
		t.Fatalf("mint the worker's grant = %d; body %s", minted.Code, minted.Body)
	}
	decodeInto(t, minted, &worker)

	refused(t, h.request(http.MethodPost, "/legion/v1/claims/fresh-session",
		ClaimRequest{GrantID: worker.GrantID, Issue: "LEGION-209", Role: string(claim.RoleImplementer)}, nil),
		http.StatusForbidden, "CONTROLLER_REQUIRED")

	refused(t, h.request(http.MethodPost, "/legion/v1/claims/fresh-session",
		ClaimRequest{GrantID: controllerGrant(t, h).GrantID, Issue: "LEGION-777", Role: string(claim.RoleTester)}, nil),
		http.StatusNotFound, "NO_CLAIM")
}

// Each step of a fresh session is a decision of its own, so the operator's suspension can take the
// agent over between them: after the controller's own suspension of a live agent, and after the
// read at the request of an agent the controller suspended earlier. The forget reads the hold
// again in its own decision (supervise.RequestForgetSession.By) and is refused, so the claim keeps
// the session it recorded under the operator's suspension, nothing is started, and the controller
// is answered that hold's refusal, which says whether its own suspension ran. Let through, the
// forget would drop the session of an agent whose resume the machine then refuses, and the
// controller would read a 200 for an agent only the operator can start.
func TestAFreshSessionKeepsTheSessionOfAnAgentASuspensionAboveTheCallerTookOver(t *testing.T) {
	for _, tc := range []struct {
		name   string
		start  func(t *testing.T, h *harness) claim.Token
		by     supervise.SuspendSource
		holder supervise.SuspendSource
		code   string
		want   func(token claim.Token) string
	}{
		{
			name: "the operator's over the controller's own suspension of a ready worker", start: readyImplementer,
			by: supervise.SuspendedByController, holder: supervise.SuspendedByOperator, code: suspendedByOperator,
			want: func(token claim.Token) string {
				return string(token) + " is held by the operator's own suspension, which only the operator lifts, so a fresh session " +
					"by the controller went no further than its own suspension of the agent, which that suspension then took over, " +
					"and the agent keeps the session its claim recorded. Ask the operator: `legion claims resume --claim " + string(token) +
					"` is theirs to run"
			},
		},
		{
			name: "the operator's over an agent the controller suspended before the request", start: controllerSuspendedImplementer,
			by: supervise.SuspendedByController, holder: supervise.SuspendedByOperator, code: suspendedByOperator,
			want: func(token claim.Token) string {
				return operatorHoldRefusal(token, "a fresh session", "the controller")
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := freshSessionHarness(t, &phaseRestarter{})
			token := tc.start(t, h)
			m, _ := h.supervisor.Machine(token)
			s := routeServer(h)
			tookOver := false
			s.beforeForgetSessionHandle = func() {
				tookOver = true
				if err := m.Handle(h.ctx, supervise.RequestSuspend{
					Claim: token, Reason: "a suspension above the caller takes the agent over", By: tc.holder,
				}); err != nil {
					t.Errorf("the takeover before the forget: %v", err)
				}
			}
			launches := len(h.runtime.CallsOf("Resume")) + len(h.runtime.CallsOf("Spawn"))
			recorder := httptest.NewRecorder()

			_, _, _, ok := s.freshSession(recorder, httptest.NewRequest(http.MethodPost, "/", nil), m, token, tc.by)

			if !tookOver {
				t.Fatalf("the fresh session reached no forget, so nothing took the agent over before one; body %s", recorder.Body)
			}
			if ok {
				t.Fatalf("the fresh session reported success; body %s", recorder.Body)
			}
			refusedSaying(t, recorder, http.StatusConflict, tc.code, tc.want(token))
			if got := h.stored(token); got.State != supervise.StateSuspended || got.SuspendedBy != tc.holder || got.Session != "ses_implementer" {
				t.Fatalf("the claim is %s suspended by %q on session %q, want it suspended by %s on ses_implementer",
					got.State, got.SuspendedBy, got.Session, tc.holder)
			}
			if got := len(h.runtime.CallsOf("Resume")) + len(h.runtime.CallsOf("Spawn")); got != launches {
				t.Errorf("the runtime was asked for %d launches, want the %d made before the request", got, launches)
			}
		})
	}
}

// A suspension above the caller can take the agent over after the fresh session's forget dropped
// the session it recorded and before its resume: the resume is refused that hold. The forget has
// changed the claim, so the refusal is answered as every refusal after the forget is
// (dispatch://INFRA-5649 R2): 200, with the hold, who lifts it and the session left behind in
// phaseNotRestarted. Said as an error, or as "nothing of the claim changed", the caller would read
// the agent as resumable on the session it can no longer reach.
func TestAFreshSessionWhoseResumeAHoldRefusesAfterTheForgetSaysTheSessionWasLeftBehind(t *testing.T) {
	h := freshSessionHarness(t, &phaseRestarter{})
	token := controllerSuspendedImplementer(t, h)
	m, _ := h.supervisor.Machine(token)
	s := routeServer(h)
	tookOver := false
	s.beforeFreshSessionResume = func() {
		tookOver = true
		if err := m.Handle(h.ctx, supervise.RequestSuspend{
			Claim: token, Reason: "a suspension above the caller takes the agent over", By: supervise.SuspendedByOperator,
		}); err != nil {
			t.Errorf("the takeover before the resume: %v", err)
		}
	}
	launches := len(h.runtime.CallsOf("Resume")) + len(h.runtime.CallsOf("Spawn"))
	recorder := httptest.NewRecorder()

	status, notRestarted, _, ok := s.freshSession(recorder, httptest.NewRequest(http.MethodPost, "/", nil), m, token, supervise.SuspendedByController)

	if !tookOver {
		t.Fatalf("the fresh session reached no resume, so nothing took the agent over before one; body %s", recorder.Body)
	}
	if !ok || status != http.StatusOK {
		t.Fatalf("the fresh session = %d (ok %v), want 200: the forget changed the claim; body %s", status, ok, recorder.Body)
	}
	if want := string(token) + " left its recorded session ses_implementer behind for a fresh session, and its start was refused: " +
		"it is held by the operator's own suspension, which only the operator lifts. Ask the operator: `legion claims resume --claim " +
		string(token) + "` is theirs to run. It is suspended now, with no session recorded; `read_state` (`legion claims list`) shows its state"; notRestarted != want {
		t.Fatalf("the answer says %q, want %q", notRestarted, want)
	}
	if got := h.stored(token); got.State != supervise.StateSuspended || got.SuspendedBy != supervise.SuspendedByOperator || got.Session != "" {
		t.Fatalf("the claim is %s suspended by %q on session %q, want it suspended by the operator with no session",
			got.State, got.SuspendedBy, got.Session)
	}
	if got := len(h.runtime.CallsOf("Resume")) + len(h.runtime.CallsOf("Spawn")); got != launches {
		t.Errorf("the runtime was asked for %d launches, want the %d made before the request", got, launches)
	}
}

// The same hold, to a caller below the claim start entry: it is answered as before that entry,
// the hold's own refusal, 409 with the session left behind (dispatch://INFRA-5649 R3).
func TestAFreshSessionWhoseResumeAHoldRefusesAfterTheForgetAnswersACallerBelowTheEntryAsBefore(t *testing.T) {
	h := freshSessionHarness(t, &phaseRestarter{})
	token := controllerSuspendedImplementer(t, h)
	m, _ := h.supervisor.Machine(token)
	s := routeServer(h)
	s.beforeFreshSessionResume = func() {
		if err := m.Handle(h.ctx, supervise.RequestSuspend{
			Claim: token, Reason: "a suspension above the caller takes the agent over", By: supervise.SuspendedByOperator,
		}); err != nil {
			t.Errorf("the takeover before the resume: %v", err)
		}
	}
	request := httptest.NewRequest(http.MethodPost, "/", nil)
	request.Header = stating(slotBaseContract())
	recorder := httptest.NewRecorder()

	if _, _, _, ok := s.freshSession(recorder, request, m, token, supervise.SuspendedByController); ok {
		t.Fatalf("the fresh session asked at %d reported success; body %s", slotBaseContract(), recorder.Body)
	}
	refusedSaying(t, recorder, http.StatusConflict, suspendedByOperator, string(token)+
		" is held by the operator's own suspension, which only the operator lifts, so a fresh session by the controller "+
		"went no further than leaving behind the session the claim recorded before that suspension took the agent over, "+
		"so the agent starts in a new session once it is started. Ask the operator: `legion claims resume --claim "+
		string(token)+"` is theirs to run")
}

// A plugin below contract 104 reads the 200 of a fresh session as a claim that runs again
// (api's processReadContract). So a fresh session that stopped the claim and could not start it
// again answers such a caller as the daemon did before 104: the failure of the refused start,
// 500 and `resume <claim>: <the machine's error>` in the `error` body, with no
// `phaseNotRestarted` (api's readsTheStopAsAFailure). A caller at 104 or above gets the 200 with
// that refusal in `phaseNotRestarted`.
//
// The daemon writes one Info line for the caller it served that failure, and no line for the
// caller it served the 200 (api's refusedAfterTheStop). The line names the caller's address, its
// pod, which is empty for a caller its header placed, the contract the decision followed, the
// contract the daemon declares, the claim, the step and what was served.
//
// The rows are one request over one dead process, the start the store would not answer
// (refusingCheckLaunchStore), and differ only in the contract the caller states. The claim is
// stopped and left suspended with no session in each row, because the answer changes and the
// effect does not.
func TestAFreshSessionThatCouldNotStartTheClaimAgainAnswersACallerBelow104AsBefore(t *testing.T) {
	for _, door := range freshSessionDoors() {
		for _, contract := range []int{103, shapedAnswersContract} {
			t.Run(door.name+" stating "+strconv.Itoa(contract), func(t *testing.T) {
				var logged bytes.Buffer
				h := compactHarnessLogging(t, nil, slog.New(slog.NewJSONHandler(&logged, nil)))
				token := workingAfterTheRelaunchWasRefused(t, h, aDeath())
				h.runtime.ScriptProbe(fake.ProbeResult{Kind: runtime.Gone})

				recorder := door.ask(t, h, "LEGION-209", claim.RoleImplementer,
					http.Header{pluginContractHeader: {strconv.Itoa(contract)}})

				servedDown := servedTheStopAsAFailureLines(t, &logged)
				refusal := fmt.Sprintf("check the launch of %s: the store did not answer", token)
				if contract < processReadContract {
					if recorder.Code != http.StatusInternalServerError {
						t.Fatalf("the fresh session asked at %d = %d, want the 500 a refused start answered before 104; body %s",
							contract, recorder.Code, recorder.Body)
					}
					var body map[string]string
					decodeInto(t, recorder, &body)
					if want := "resume " + string(token) + ": " + refusal; len(body) != 1 || body["error"] != want {
						t.Errorf("the fresh session asked at %d answered %v, want the one member error %q", contract, body, want)
					}
					if len(servedDown) != 1 {
						t.Fatalf("the log carries %d lines %q for the caller at %d, want one; log:\n%s",
							len(servedDown), servedTheStopAsAFailure, contract, logged.String())
					}
					want := map[string]any{
						"level": "INFO", "caller": "192.0.2.1:1234", "pod": "",
						"pluginContract": float64(restoreContract(contract)), "daemonApiVersion": float64(DaemonAPIVersion()),
						"follows": followsRestore, "claim": string(token), "request": "resume", "served": servedTheRefusedStep,
					}
					for key, value := range want {
						if servedDown[0][key] != value {
							t.Errorf("the line %v has %s %v, want %v", servedDown[0], key, servedDown[0][key], value)
						}
					}
				} else {
					if recorder.Code != http.StatusOK {
						t.Fatalf("the fresh session asked at %d = %d, want the 200 of a claim that was stopped; body %s",
							contract, recorder.Code, recorder.Body)
					}
					if note := freshSessionNote(t, recorder); !strings.Contains(note, refusal) || !strings.HasSuffix(note, wantSuspendedClaimStarts) {
						t.Errorf("the answer says %q, want the store's refusal %q in it and the end %q", note, refusal, wantSuspendedClaimStarts)
					}
					if len(servedDown) != 0 {
						t.Errorf("the log says %q for the caller at %d, which was served the 200: %v",
							servedTheStopAsAFailure, contract, servedDown)
					}
				}
				if after := h.stored(token); after.State != supervise.StateSuspended || after.Session != "" {
					t.Errorf("the claim is %s recording session %q, want the suspended claim with no session the refused start left",
						after.State, after.Session)
				}
			})
		}
	}
}

// servedTheStopAsAFailureLines is every line of logged whose message is the one the daemon
// writes for a fresh session it answered as contract 103 did (api's servedTheStopAsAFailure),
// each as its JSON record.
func servedTheStopAsAFailureLines(t *testing.T, logged *bytes.Buffer) []map[string]any {
	t.Helper()
	var lines []map[string]any
	for _, written := range strings.Split(strings.TrimSpace(logged.String()), "\n") {
		if written == "" {
			continue
		}
		var line map[string]any
		if err := json.Unmarshal([]byte(written), &line); err != nil {
			t.Fatalf("the daemon logged %q, which is not one JSON record: %v", written, err)
		}
		if line["msg"] == servedTheStopAsAFailure {
			lines = append(lines, line)
		}
	}
	return lines
}

// podSupervisor is the harness's supervisor with the project's claims answered from claims, so
// a caller that states no contract is placed by a pod whose claims record what a row picks. The
// machines stay the harness's own, so the fresh session acts on the claim it always does.
type podSupervisor struct {
	*testSupervisor
	claims []supervise.Claim
}

func (s podSupervisor) Claims(context.Context) ([]supervise.Claim, error) {
	return s.claims, nil
}

// podPlacedHarness is compactHarness with every request placed in statePodUID: httptest asks
// from 192.0.2.1, and Options.CallerPod puts that address in the pod. The pod's claims are
// claims, which the fresh session reads to place a caller that states no contract.
func podPlacedHarness(t *testing.T, claims []supervise.Claim) *harness {
	t.Helper()
	h := newHarness(t)
	h.handler = NewServer("127.0.0.1", 8437, Options{
		Supervisor: podSupervisor{testSupervisor: h.supervisor, claims: claims}, BootTokens: h.tokens, Project: testProject,
		OperatorToken: testOperatorToken, Controller: h.store, Pool: h.store.Pool(), Record: record.NewStore(), Releaser: h.runtime,
		Trees: h.store, Handlers: []intake.Handler{&phaseRestarter{}},
		CallerPod: func(addr netip.Addr) (string, bool) {
			return statePodUID, addr == netip.MustParseAddr("192.0.2.1")
		},
	}).Handler
	return h
}

// A caller that states no contract is placed by its pod, and the fresh session's answer follows
// the pod's lowest contract, as a value strip does (api's readsTheStopAsAFailure). The pod's
// claims record 103, 104 and 193. A claim that records 193 states its contract in the header,
// so the pod's reading leaves it out (api's podContracts). The pod reads as lowest 103 and
// highest 104, and the two readings give different answers: the 103 process reads the 200 as a
// claim that runs again, so the whole pod gets the failure that the daemon gave before 104.
func TestAFreshSessionAnswersAPodBelow104ByItsLowestContract(t *testing.T) {
	pod := []supervise.Claim{
		claimInPod("legion-legion-legion-208-planner", statePodUID, 103),
		claimInPod("legion-legion-legion-208-implementer", statePodUID, processReadContract),
		claimInPod("legion-legion-legion-208-tester", statePodUID, shapedAnswersContract),
	}
	if lowest, highest, _ := podContracts(pod, statePodUID); lowest != 103 || highest != processReadContract {
		t.Fatalf("the pod reads as lowest %d and highest %d, want 103 and %d", lowest, highest, processReadContract)
	}
	for _, door := range freshSessionDoors() {
		t.Run(door.name, func(t *testing.T) {
			h := podPlacedHarness(t, pod)
			token := workingAfterTheRelaunchWasRefused(t, h, aDeath())
			h.runtime.ScriptProbe(fake.ProbeResult{Kind: runtime.Gone})

			recorder := door.ask(t, h, "LEGION-209", claim.RoleImplementer, nil)

			if recorder.Code != http.StatusInternalServerError {
				t.Fatalf("the fresh session asked from a pod at 103 and 104 = %d, want the 500 a refused start answered before 104; body %s",
					recorder.Code, recorder.Body)
			}
			var body map[string]string
			decodeInto(t, recorder, &body)
			want := fmt.Sprintf("resume %s: check the launch of %s: the store did not answer", token, token)
			if len(body) != 1 || body["error"] != want {
				t.Errorf("the fresh session asked from the pod answered %v, want the one member error %q", body, want)
			}
			if after := h.stored(token); after.State != supervise.StateSuspended || after.Session != "" {
				t.Errorf("the claim is %s recording session %q, want the suspended claim with no session the refused start left",
					after.State, after.Session)
			}
		})
	}
}
