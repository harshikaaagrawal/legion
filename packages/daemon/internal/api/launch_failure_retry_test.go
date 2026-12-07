package api

import (
	"net/http"
	"testing"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/supervise"
)

// A claim whose launches failed launch_failure_limit times within the
// hour is launched no more in that hour until a retry by a person or the controller resets its
// count. The operator's retry of a failed phase worker starts the issue's phase again, and that
// start reaches the claim as the workflow's own retry (supervise.RequestRetry, the outbox's
// startRetry), which leaves the count of the hour. So the route empties the claim's window before
// the restart (Machine.ForgetLaunchFailures), and the start launches the worker at once. A worker
// whose launch the workflow's retry already holds out of the pacing for that hour is launching, not
// failed, so the operator's retry reaches its machine (supervise.RequestAskedRetry) and launches it
// at once there.
//
// failedPhaseWorker's runtime refuses the worker's three launches, the harness's
// launch_failure_limit, all at one moment (stillClock), so the failed worker's window holds the
// limit within the hour.
func TestAPersonsRetryOfAPhaseWorkerHeldForItsFailedLaunchesLaunchesItAtOnce(t *testing.T) {
	retry := func(t *testing.T, h *harness, token claim.Token) {
		t.Helper()
		if recorder := h.operator(http.MethodPost, "/legion/v1/operator/claims/"+string(token)+"/retry", nil); recorder.Code != http.StatusAccepted {
			t.Fatalf("the operator's retry = %d, want 202; body %s", recorder.Code, recorder.Body)
		}
	}
	// workflowRetry is the start the phase's restart writes, as the outbox delivers it to a failed
	// claim (internal/daemon's startRetry).
	workflowRetry := func(t *testing.T, h *harness, token claim.Token) {
		t.Helper()
		m, ok := h.supervisor.Machine(token)
		if !ok {
			t.Fatalf("no machine holds %s", token)
		}
		if err := m.Handle(h.ctx, supervise.RequestRetry{Claim: token}); err != nil {
			t.Fatalf("the workflow's retry of %s: %v", token, err)
		}
	}
	failedWithinTheHour := func(t *testing.T) (*harness, *phaseRestarter, claim.Token) {
		t.Helper()
		facts := &phaseRestarter{}
		h, token := failedPhaseWorker(t, facts, claim.RoleImplementer)
		workingIssue(t, h, phase.Implementing)
		if failed := h.stored(token); failed.State != supervise.StateFailed || len(failed.LaunchFailureTimes) != 3 {
			t.Fatalf("the worker is %s counting the failed launches %v, want failed with the harness's limit of three", failed.State, failed.LaunchFailureTimes)
		}
		return h, facts, token
	}
	wantLaunchedAtOnce := func(t *testing.T, h *harness, token claim.Token, spawns int) {
		t.Helper()
		startEnded(h, token)
		if got := len(h.runtime.CallsOf("Spawn")); got != spawns+1 {
			t.Fatalf("the worker was spawned %d times, want one more than the %d before the retry: a person's retry resets the hour", got, spawns)
		}
		after := h.stored(token)
		if after.State != supervise.StateLaunching || after.Locator == nil || len(after.LaunchFailureTimes) != 0 {
			t.Fatalf("the retried worker is %s over %+v counting the failed launches %v, want it launching a process with none counted",
				after.State, after.Locator, after.LaunchFailureTimes)
		}
		m, _ := h.supervisor.Machine(token)
		if wake := m.View().WakeWaiting; wake != nil && wake.Kind == supervise.WakeLaunchHeld {
			t.Fatalf("the retried worker's view names the wake %+v, want no launch held", wake)
		}
	}

	t.Run("a failed worker's restarted phase launches it", func(t *testing.T) {
		h, facts, token := failedWithinTheHour(t)
		spawns := len(h.runtime.CallsOf("Spawn"))

		retry(t, h, token)
		applied := facts.recorded()
		if len(applied) != 1 {
			t.Fatalf("the retry applied %d facts, want the phase's restart alone: %#v", len(applied), applied)
		}
		if fact, ok := applied[0].(intake.RestartPhase); !ok || fact.Issue != "LEGION-209" || fact.Role != claim.RoleImplementer {
			t.Fatalf("the retry applied %#v, want RestartPhase{LEGION-209, implementer}", applied[0])
		}
		if after := h.stored(token); after.State != supervise.StateFailed || len(after.LaunchFailureTimes) != 0 {
			t.Fatalf("after the retry the worker is %s counting the failed launches %v, want it failed until the phase's start runs, counting none",
				after.State, after.LaunchFailureTimes)
		}

		workflowRetry(t, h, token)
		wantLaunchedAtOnce(t, h, token, spawns)
	})

	t.Run("a worker the workflow's retry holds out of the pacing launches", func(t *testing.T) {
		h, facts, token := failedWithinTheHour(t)
		spawns := len(h.runtime.CallsOf("Spawn"))
		workflowRetry(t, h, token)
		m, _ := h.supervisor.Machine(token)
		if held := h.stored(token); held.State != supervise.StateLaunching || held.Locator != nil {
			t.Fatalf("the workflow's retry left the worker %s over %+v, want it launching with no process: its hour of failed launches holds it", held.State, held.Locator)
		}
		if wake := m.View().WakeWaiting; wake == nil || wake.Kind != supervise.WakeLaunchHeld {
			t.Fatalf("the held worker's view names the wake %+v, want a %s wake", wake, supervise.WakeLaunchHeld)
		}
		if got := len(h.runtime.CallsOf("Spawn")); got != spawns {
			t.Fatalf("the workflow's retry spawned the held worker: %d spawns, want %d", got, spawns)
		}

		retry(t, h, token)
		if applied := facts.recorded(); len(applied) != 0 {
			t.Fatalf("the retry of a launching worker applied %#v, want nothing: its machine retries it", applied)
		}
		wantLaunchedAtOnce(t, h, token, spawns)
	})

	// The fresh session of a held worker is that retry in a new session: the route admits the one
	// launching claim held for its failed launches over no process, which it would answer as
	// unsettled, and the retry's own ask leaves the session behind and spawns a new agent.
	t.Run("a worker the workflow's retry holds, retried in a fresh session, launches in a new session", func(t *testing.T) {
		h, facts, token := failedWithinTheHour(t)
		spawns := len(h.runtime.CallsOf("Spawn"))
		workflowRetry(t, h, token)
		resumes := len(h.runtime.CallsOf("Resume"))
		held := h.stored(token)

		if recorder := h.operator(http.MethodPost, "/legion/v1/operator/claims/"+string(token)+"/retry", RetryRequest{FreshSession: true}); recorder.Code != http.StatusAccepted {
			t.Fatalf("the operator's fresh-session retry = %d, want 202; body %s", recorder.Code, recorder.Body)
		}
		if applied := facts.recorded(); len(applied) != 0 {
			t.Fatalf("the fresh-session retry of a launching worker applied %#v, want nothing: its machine retries it", applied)
		}
		wantLaunchedAtOnce(t, h, token, spawns)
		if got := len(h.runtime.CallsOf("Resume")); got != resumes {
			t.Fatalf("the fresh-session retry resumed the worker: %d resumes, want %d", got, resumes)
		}
		if after := h.stored(token); held.Session != "" && (after.Session == held.Session || after.Abandoned.Session != held.Session) {
			t.Fatalf("after the fresh-session retry the worker records session %q and abandoned %q, want %q left behind", after.Session, after.Abandoned.Session, held.Session)
		}
	})
}
