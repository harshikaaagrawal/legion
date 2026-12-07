package supervise

// A claim whose launches end before ready
// launch_failure_limit times within the hour is launched no more in that hour, and takes no turn of
// either queue of the wake pacing, until the hour has passed or a retry a person or the controller
// asks starts its count over, or a person's re-admission of its issue does, once. A launch that
// reaches ready clears the count. A launch a suspension or the daemon's stop cancels, and an end
// the charge policy exempts (Charges), adds nothing.
//
// The first row below walks a claim whose every launch fails: its launch budget runs out and fails
// the claim, and the workflow's retry of the failed claim (the outbox's RequestRetry), which the
// outbox makes again at each attempt of the claim's start row, starts the budget over.
//
// The negative control is a launch that never reached ready counted nowhere but the budget the
// workflow's retry starts over (chargeLaunch recording no time): the first row then fails at the
// 21st launch, which the retry makes at once.

import (
	"context"
	"errors"
	"maps"
	"testing"
	"time"

	"github.com/sjawhar/legion/daemon/internal/runtime"
	"github.com/sjawhar/legion/daemon/internal/runtime/fake"
)

// failureLimit is the launch_failure_limit these tests hold a claim to.
const failureLimit = 20

// windowLimits sets a machine's launch failure limit to failureLimit.
func windowLimits(d *Deps) { d.Limits.LaunchFailures = failureLimit }

// windowHarnessOf is a harness over c, which the store holds, whose launch budget runs out at
// failureLimit, paced at the shipped rate where paced is set.
func windowHarnessOf(t *testing.T, c Claim, paced bool) *harness {
	t.Helper()
	h := newBareHarness(t)
	if paced {
		h.pace = pacedDeps(wakeRate)
		h.pace(&h.deps)
	}
	windowLimits(&h.deps)
	h.token = c.Token
	if err := h.store.PutClaim(h.ctx, c); err != nil {
		t.Fatal(err)
	}
	h.start(c)
	return h
}

// failBeforeReady ends the launch the claim records before its agent is ready, its process found
// gone, and lets the pacing's next turn come, which a relaunch of that end takes.
func failBeforeReady(h *harness) {
	h.t.Helper()
	h.observe(runtime.Gone)
	h.advance(wakeInterval + wakePart)
}

// wantWaitingOutTheHour fails unless the claim was asked to start starts times, waits launching
// with no process and no failure, holds no place in either queue of the pacing, and its view names
// the held launch due at until, the moment the hold ends.
func wantWaitingOutTheHour(h *harness, starts int, until time.Time) {
	h.t.Helper()
	h.wantStarts(h.token, starts)
	for whose, c := range map[string]Claim{"the claim": h.claim(), "the store": h.store.load(h.token)} {
		if c.State != StateLaunching || c.Locator != nil {
			h.t.Fatalf("%s is %s over %+v, want launching with no process while it waits out the hour", whose, c.State, c.Locator)
		}
	}
	h.wantNoFailure()
	if held := h.m.View().WakeWaiting; held == nil || held.Kind != WakeLaunchHeld || !held.At.Equal(until) {
		h.t.Fatalf("the claim's view names wake %+v, want a %s wake due at %s", held, WakeLaunchHeld, until)
	}
	if first, second := h.deps.WakePace.Pacer.Lengths(); first != 0 || second != 0 {
		h.t.Fatalf("the pacing's queues hold %d and %d places, want none: the claim takes no turn of either", first, second)
	}
}

// failedWithinTheHour is a claim failed at the limit whose last failures failed launches were
// charged one a minute up to a minute ago, as the store holds it.
func failedWithinTheHour(failures int) Claim {
	c := queuedClaim()
	c.State, c.Generation = StateFailed, failureLimit
	c.Budgets.LaunchFailures = failureLimit
	c.Failure, c.FailureCause, c.FailedAt = "launch failures ran out", CauseDied, epoch
	for i := range failures {
		c.LaunchFailureTimes = append(c.LaunchFailureTimes, epoch.Add(time.Duration(i-failures)*time.Minute))
	}
	return c
}

func TestALaunchThatFailsPastTheLimitWaitsOutTheWindow(t *testing.T) {
	t.Run("the launches that end before ready within the hour hold the next one until the hour has passed", func(t *testing.T) {
		h := windowHarnessOf(t, queuedClaim(), true)
		h.launch()
		first := h.clock.Now()
		for launch := 1; launch < failureLimit; launch++ {
			failBeforeReady(h)
			h.wantStarts(h.token, launch+1)
		}
		h.observe(runtime.Gone)
		h.wantState(StateFailed)
		h.wantStarts(h.token, failureLimit)

		// The workflow's retry of the failed claim starts the budget over and launches nothing: the
		// hour of the first failure has not passed.
		h.advance(time.Minute)
		h.must(RequestRetry{Claim: h.token})
		wantWaitingOutTheHour(h, failureLimit, first.Add(time.Hour))
		h.wantBudgets(Budgets{})

		h.advance(first.Add(time.Hour - time.Second).Sub(h.clock.Now()))
		wantWaitingOutTheHour(h, failureLimit, first.Add(time.Hour))

		h.advance(time.Second)
		h.wantStarts(h.token, failureLimit+1)
		h.wantState(StateLaunching)

		// The 21st launch fails as well. The budget the retry started over counts one, but the
		// hour ending now holds the limit again, the second failure's to the 21st, so the claim
		// waits rather than failing, until the second failure is an hour old.
		second := first.Add(wakeInterval + wakePart)
		h.observe(runtime.Gone)
		wantWaitingOutTheHour(h, failureLimit+1, second.Add(time.Hour))
		h.wantBudgets(Budgets{LaunchFailures: 1})

		h.advance(second.Add(time.Hour - time.Millisecond).Sub(h.clock.Now()))
		wantWaitingOutTheHour(h, failureLimit+1, second.Add(time.Hour))
		h.advance(time.Millisecond)
		h.wantStarts(h.token, failureLimit+2)
	})

	t.Run("a controller's retry of the failed claim launches it at once with its count started over", func(t *testing.T) {
		h := windowHarnessOf(t, queuedClaim(), true)
		h.launch()
		for launch := 1; launch < failureLimit; launch++ {
			failBeforeReady(h)
		}
		h.observe(runtime.Gone)
		h.wantState(StateFailed)

		h.advance(time.Minute)
		h.must(RequestAskedRetry{Claim: h.token, By: SuspendedByController})

		h.wantStarts(h.token, failureLimit+1)
		h.wantBudgets(Budgets{})
		if times := h.claim().LaunchFailureTimes; len(times) != 0 {
			t.Fatalf("the retried claim counts the failed launches %v, want none", times)
		}
		failBeforeReady(h)
		h.wantStarts(h.token, failureLimit+2)
	})

	t.Run("a controller's retry of a claim that waits out the hour launches it at once with its count started over", func(t *testing.T) {
		h := windowHarnessOf(t, failedWithinTheHour(failureLimit), true)
		h.must(RequestRetry{Claim: h.token})
		wantWaitingOutTheHour(h, 0, epoch.Add(40*time.Minute))

		h.must(RequestAskedRetry{Claim: h.token, By: SuspendedByController})

		h.wantStarts(h.token, 1)
		h.wantState(StateLaunching)
		h.wantBudgets(Budgets{})
		if times := h.claim().LaunchFailureTimes; len(times) != 0 {
			t.Fatalf("the retried claim counts the failed launches %v, want none", times)
		}
		if stored := h.store.load(h.token); len(stored.LaunchFailureTimes) != 0 {
			t.Fatalf("the store counts the failed launches %v, want none", stored.LaunchFailureTimes)
		}
	})

	// The API's retry of a failed phase worker empties the window before it restarts the phase,
	// whose start reaches the claim as the workflow's retry (internal/api's retryStart). Where that
	// retry held the claim since the API read it failed, the hold ends with the window.
	t.Run("a person's retry that empties the window of a claim the workflow's retry holds launches it", func(t *testing.T) {
		h := windowHarnessOf(t, failedWithinTheHour(failureLimit), true)
		h.must(RequestRetry{Claim: h.token})
		wantWaitingOutTheHour(h, 0, epoch.Add(40*time.Minute))

		if err := h.m.ForgetLaunchFailures(h.ctx, SuspendedByOperator); err != nil {
			t.Fatalf("empty the window: %v", err)
		}
		h.advance(0)

		h.wantStarts(h.token, 1)
		h.wantState(StateLaunching)
		if stored := h.store.load(h.token); len(stored.LaunchFailureTimes) != 0 {
			t.Fatalf("the store counts the failed launches %v, want none", stored.LaunchFailureTimes)
		}
		if wake := h.m.View().WakeWaiting; wake != nil && wake.Kind == WakeLaunchHeld {
			t.Fatalf("the claim's view names the wake %+v, want no launch held", wake)
		}
	})

	t.Run("a person's retry that empties the window of a failed claim lets the workflow's retry launch it", func(t *testing.T) {
		h := windowHarnessOf(t, failedWithinTheHour(failureLimit), true)
		if err := h.m.ForgetLaunchFailures(h.ctx, SuspendedByOperator); err != nil {
			t.Fatalf("empty the window: %v", err)
		}
		h.wantState(StateFailed)
		if stored := h.store.load(h.token); len(stored.LaunchFailureTimes) != 0 {
			t.Fatalf("the store counts the failed launches %v, want none", stored.LaunchFailureTimes)
		}

		h.must(RequestRetry{Claim: h.token})

		h.wantStarts(h.token, 1)
		h.wantState(StateLaunching)
	})

	// The project controller is held as every claim is: its keeper's retry (RequestRetry) leaves
	// the hour, and the operator's retry (RequestAskedRetry), which the controller otherwise refuses
	// to its keeper, starts it over and launches the controller at once.
	t.Run("the project controller over the limit is held, and the operator's retry launches it", func(t *testing.T) {
		held := controllerClaim()
		held.State, held.Generation = StateFailed, failureLimit
		held.Budgets.LaunchFailures = failureLimit
		held.Failure, held.FailureCause, held.FailedAt = "launch failures ran out", CauseDied, epoch
		held.LaunchFailureTimes = failedWithinTheHour(failureLimit).LaunchFailureTimes
		h := windowHarnessOf(t, held, true)

		h.must(RequestRetry{Claim: h.token})
		wantWaitingOutTheHour(h, 0, epoch.Add(40*time.Minute))
		h.wantBudgets(Budgets{})

		h.must(RequestAskedRetry{Claim: h.token, By: SuspendedByOperator})

		h.wantStarts(h.token, 1)
		h.wantState(StateLaunching)
		if times := h.claim().LaunchFailureTimes; len(times) != 0 {
			t.Fatalf("the retried controller counts the failed launches %v, want none", times)
		}
	})

	// A person's re-admission of the claim's issue, a move of it or of its tree's root back to todo,
	// is a person's retry: each start the re-admission produces
	// names it (record.SuperviseRequest.Readmission), and the claim takes it once, which starts the
	// hour of its failed launches over and launches it at once. The outbox attempts a start row
	// again after a refused launch, and that attempt names the same re-admission, which resets
	// nothing: the failures counted after the reset stand, so the row launches the claim once, not
	// once an attempt. A later re-admission starts the hour over again, and so it does for a claim
	// whose launch already waits out the hour, which a re-admission meets where it fenced off the
	// old generation's suspends of its park.
	readmitted := Readmission{Issue: "LEGION-209", Seq: 12}
	took := func(rs ...Readmission) Readmissions {
		taken := Readmissions{}
		for _, r := range rs {
			taken[r.Issue] = r.Seq
		}
		return taken
	}
	t.Run("a re-admission's start the outbox attempts three times within the hour launches the claim once", func(t *testing.T) {
		h := windowHarnessOf(t, failedWithinTheHour(failureLimit), true)
		refused := make([]fake.SpawnResult, failureLimit)
		for i := range refused {
			refused[i].Err = errBoom
		}
		h.rt.ScriptSpawn(refused...)

		for attempt := 1; attempt <= 3; attempt++ {
			// The first attempt's launch is refused at each of its tries, which fail the claim
			// again: its answer is that refusal, which the outbox meets by attempting the row again.
			if err := h.handle(RequestRetry{Claim: h.token, Readmission: readmitted}); err != nil && attempt > 1 {
				t.Fatalf("attempt %d of the re-admission's start answered %v, want nothing: the claim took the re-admission at the first", attempt, err)
			}
			if attempt == 1 {
				h.wantCalls("Spawn", failureLimit)
				h.wantState(StateFailed)
			}
			h.advance(65 * time.Second)
		}

		h.wantCalls("Spawn", failureLimit)
		wantWaitingOutTheHour(h, failureLimit, epoch.Add(time.Hour))
		for whose, c := range map[string]Claim{"the claim": h.claim(), "the store": h.store.load(h.token)} {
			if !maps.Equal(c.Readmissions, took(readmitted)) || len(c.LaunchFailureTimes) != failureLimit {
				t.Fatalf("%s took the re-admissions %v and counts %d failed launches, want %+v taken and the %d failures since its reset",
					whose, c.Readmissions, len(c.LaunchFailureTimes), readmitted, failureLimit)
			}
		}

		// A later re-admission of the issue reaches the claim that waits out the hour, and starts
		// it over: the hold ends and the claim launches at once.
		later := Readmission{Issue: "LEGION-209", Seq: 15}
		h.must(RequestRetry{Claim: h.token, Readmission: later})

		h.wantCalls("Spawn", failureLimit+1)
		h.wantState(StateLaunching)
		if c := h.claim(); c.Locator == nil || !maps.Equal(c.Readmissions, took(later)) || len(c.LaunchFailureTimes) != 0 {
			t.Fatalf("after the later re-admission the claim runs %+v, took %v and counts %v, want a process, %+v taken and no failed launch",
				c.Locator, c.Readmissions, c.LaunchFailureTimes, later)
		}
		if wake := h.m.View().WakeWaiting; wake != nil && wake.Kind == WakeLaunchHeld {
			t.Fatalf("the claim's view names the wake %+v, want no launch held", wake)
		}
	})

	// A claim takes a re-admission only where it is newer than every one of its issue it took: a
	// child's architect takes the child's re-admission C, then its root's R, from the return of the
	// tree's members, and a start that carries C again — the outbox's next attempt of C's start, or
	// the architect's revival at the child's next phase start (workflow's childArchitectStart) —
	// resets nothing; nor does a start of an older re-admission of the root. The claim waits out the
	// hour of the failures counted since R.
	t.Run("a re-admission the claim took resets nothing after another issue's came between", func(t *testing.T) {
		child, root, older := readmitted, Readmission{Issue: "LEGION-208", Seq: 30}, Readmission{Issue: "LEGION-208", Seq: 21}
		h := windowHarnessOf(t, failedWithinTheHour(failureLimit), true)
		refused := make([]fake.SpawnResult, 2*failureLimit)
		for i := range refused {
			refused[i].Err = errBoom
		}
		h.rt.ScriptSpawn(refused...)

		for _, r := range []Readmission{child, root} {
			_ = h.handle(RequestRetry{Claim: h.token, Readmission: r})
			h.wantState(StateFailed)
			h.advance(65 * time.Second)
		}
		h.wantCalls("Spawn", 2*failureLimit)
		if c := h.claim(); len(c.LaunchFailureTimes) != failureLimit {
			t.Fatalf("the claim counts %d failed launches, want the %d since the root's re-admission", len(c.LaunchFailureTimes), failureLimit)
		}

		for _, r := range []Readmission{child, older} {
			_ = h.handle(RequestRetry{Claim: h.token, Readmission: r})
			h.wantCalls("Spawn", 2*failureLimit)
			h.advance(65 * time.Second)
		}

		wantWaitingOutTheHour(h, 2*failureLimit, epoch.Add(time.Hour+65*time.Second))
		for whose, c := range map[string]Claim{"the claim": h.claim(), "the store": h.store.load(h.token)} {
			if !maps.Equal(c.Readmissions, took(child, root)) {
				t.Fatalf("%s holds the re-admissions %v, want %+v and %+v taken", whose, c.Readmissions, child, root)
			}
		}
	})

	// The re-admission's start meets a claim the workflow's retry already holds out of the pacing:
	// the start is a person's retry, which releases the hold and launches the claim at once.
	t.Run("a re-admission's start releases a launch already held for its failed launches", func(t *testing.T) {
		h := windowHarnessOf(t, failedWithinTheHour(failureLimit), true)
		h.must(RequestRetry{Claim: h.token})
		wantWaitingOutTheHour(h, 0, epoch.Add(40*time.Minute))

		h.must(RequestRetry{Claim: h.token, Readmission: readmitted})

		h.wantStarts(h.token, 1)
		h.wantState(StateLaunching)
		h.wantBudgets(Budgets{})
		if stored := h.store.load(h.token); len(stored.LaunchFailureTimes) != 0 || !maps.Equal(stored.Readmissions, took(readmitted)) {
			t.Fatalf("the store counts the failed launches %v and took %v, want none counted and %+v taken", stored.LaunchFailureTimes, stored.Readmissions, readmitted)
		}
	})

	// A start of a re-admission that brings the claim back by no decision has the claim take the
	// re-admission all the same (TakeReadmission), so the failures counted after it stand: here the
	// start finds the claim launching a process, whose launches then fail to the limit, and the
	// workflow's retry of the failed claim that names the same re-admission, as its revive of a failed
	// architect does, waits out the hour.
	t.Run("a re-admission a launching claim took resets nothing at a later start that names it", func(t *testing.T) {
		h := windowHarnessOf(t, queuedClaim(), true)
		h.launch()
		first := h.clock.Now()
		if err := h.m.TakeReadmission(h.ctx, readmitted); err != nil {
			t.Fatalf("take the re-admission: %v", err)
		}
		for launch := 1; launch < failureLimit; launch++ {
			failBeforeReady(h)
		}
		h.observe(runtime.Gone)
		h.wantState(StateFailed)

		h.advance(time.Minute)
		h.must(RequestRetry{Claim: h.token, Readmission: readmitted})

		wantWaitingOutTheHour(h, failureLimit, first.Add(time.Hour))
		for whose, c := range map[string]Claim{"the claim": h.claim(), "the store": h.store.load(h.token)} {
			if !maps.Equal(c.Readmissions, took(readmitted)) || len(c.LaunchFailureTimes) != failureLimit {
				t.Fatalf("%s took the re-admissions %v and counts %d failed launches, want %+v taken and the %d failures since",
					whose, c.Readmissions, len(c.LaunchFailureTimes), readmitted, failureLimit)
			}
		}
	})

	// A claim whose launch waits out the hour and takes a re-admission there, its retry having been
	// refused, empties its window and ends its hold, as a retry a person asks does: the held launch
	// is raised now and launches at its turn. The same re-admission taken again changes nothing.
	t.Run("a re-admission taken by a claim that waits out the hour ends the hold", func(t *testing.T) {
		h := windowHarnessOf(t, failedWithinTheHour(failureLimit), true)
		h.must(RequestRetry{Claim: h.token})
		wantWaitingOutTheHour(h, 0, epoch.Add(40*time.Minute))

		if err := h.m.TakeReadmission(h.ctx, readmitted); err != nil {
			t.Fatalf("take the re-admission: %v", err)
		}
		h.advance(0)

		h.wantStarts(h.token, 1)
		h.wantState(StateLaunching)
		if stored := h.store.load(h.token); len(stored.LaunchFailureTimes) != 0 || !maps.Equal(stored.Readmissions, took(readmitted)) {
			t.Fatalf("the store counts the failed launches %v and took %v, want none counted and %+v taken", stored.LaunchFailureTimes, stored.Readmissions, readmitted)
		}
		if err := h.m.TakeReadmission(h.ctx, readmitted); err != nil {
			t.Fatalf("take the re-admission again: %v", err)
		}
		h.wantStarts(h.token, 1)
	})

	// parkedWhileHeld is a claim whose launch waits out the hour of its failed launches, suspended
	// by its tree's park, as the park's suspend of a held claim decides it at once, and which took
	// taken before the re-admission.
	parkedWhileHeld := func(t *testing.T, taken Readmissions) *harness {
		t.Helper()
		held := failedWithinTheHour(failureLimit)
		held.Readmissions = taken
		h := windowHarnessOf(t, held, true)
		h.must(RequestRetry{Claim: h.token})
		wantWaitingOutTheHour(h, 0, epoch.Add(40*time.Minute))
		h.must(RequestSuspend{Claim: h.token, Reason: "the tree of LEGION-209 is parked", By: SuspendedByDaemon})
		h.wantState(StateSuspended)
		return h
	}

	t.Run("a re-admission's resume of a claim its tree's park suspended while it waited out the hour launches it at once", func(t *testing.T) {
		h := parkedWhileHeld(t, nil)

		h.must(RequestRuleResume{Claim: h.token, Reason: "the re-admission's start", Readmission: readmitted})

		h.wantStarts(h.token, 1)
		h.wantState(StateLaunching)
		if c := h.claim(); len(c.LaunchFailureTimes) != 0 || !maps.Equal(c.Readmissions, took(readmitted)) {
			t.Fatalf("the re-admitted claim counts the failed launches %v and took %v, want none and %+v", c.LaunchFailureTimes, c.Readmissions, readmitted)
		}
	})

	t.Run("a resume by rule of a re-admission the claim took waits out the hour, and a later one launches it", func(t *testing.T) {
		h := parkedWhileHeld(t, took(readmitted))

		h.must(RequestRuleResume{Claim: h.token, Reason: "the re-admission's start again", Readmission: readmitted})
		wantWaitingOutTheHour(h, 0, epoch.Add(40*time.Minute))

		h.must(RequestSuspend{Claim: h.token, Reason: "the tree of LEGION-209 is parked again", By: SuspendedByDaemon})
		h.wantState(StateSuspended)
		later := Readmission{Issue: "LEGION-209", Seq: 15}
		h.must(RequestRuleResume{Claim: h.token, Reason: "the later re-admission's start", Readmission: later})

		h.wantStarts(h.token, 1)
		h.wantState(StateLaunching)
		if c := h.claim(); len(c.LaunchFailureTimes) != 0 || !maps.Equal(c.Readmissions, took(later)) {
			t.Fatalf("the claim counts the failed launches %v and took %v, want none and %+v", c.LaunchFailureTimes, c.Readmissions, later)
		}
	})

	t.Run("a resume by rule no re-admission wrote waits out the hour", func(t *testing.T) {
		h := parkedWhileHeld(t, nil)

		h.must(RequestRuleResume{Claim: h.token, Reason: "a phase start"})

		wantWaitingOutTheHour(h, 0, epoch.Add(40*time.Minute))
	})

	// A death's launch-failure charge is written with its moment and died pending before its
	// relaunch parks in the pacing, which writes nothing over the process the claim records: so a
	// restart's replay of the death finds it charged, charges nothing, and keeps its moment.
	t.Run("a death whose relaunch waits in the pacing keeps its charge's moment across a restart", func(t *testing.T) {
		h := pacedHarness(t, wakeRate)
		h.reach(StateIdle)
		queueAhead(h, 1)
		died := h.clock.Now()
		h.observe(runtime.Gone)
		h.wantWaitingWake(WakeLaunch)
		stored := h.store.load(h.token)
		if len(stored.LaunchFailureTimes) != 1 || !stored.LaunchFailureTimes[0].Equal(died) || stored.PendingCause != CauseDied ||
			stored.Budgets.LaunchFailures != 1 {
			t.Fatalf("while the death's relaunch waits the store counts %+v with the failed launches %v and %q pending, want its one charge at %s with died pending",
				stored.Budgets, stored.LaunchFailureTimes, stored.PendingCause, died)
		}

		restartBehindAWave(t, h)
		h.advance(10 * time.Minute)
		h.must(RecordedDeath{Claim: h.token, Generation: h.claim().Generation})

		if c := h.claim(); len(c.LaunchFailureTimes) != 1 || !c.LaunchFailureTimes[0].Equal(died) || c.Budgets.LaunchFailures != 1 {
			t.Fatalf("after the restart's replay the claim counts %+v with the failed launches %v, want the one death charged once, at %s",
				c.Budgets, c.LaunchFailureTimes, died)
		}
	})

	t.Run("a suspension of a claim that waits out the hour suspends it at once", func(t *testing.T) {
		h := windowHarnessOf(t, failedWithinTheHour(failureLimit), true)
		h.must(RequestRetry{Claim: h.token})
		wantWaitingOutTheHour(h, 0, epoch.Add(40*time.Minute))

		h.must(RequestSuspend{Claim: h.token, Reason: "the operator drains the issue", By: SuspendedByOperator})

		h.wantState(StateSuspended)
		if stored := h.store.load(h.token); stored.State != StateSuspended {
			t.Fatalf("the store holds the claim %s, want it suspended", stored.State)
		}
		h.advance(time.Hour)
		h.wantStarts(h.token, 0)
	})

	// A start the runtime refuses is tried again in the launch's own loop, at no turn of the
	// pacing, so the hour is read there too: the refusal that fills it is the last try.
	t.Run("a launch the runtime refuses is tried no more once the hour holds the limit", func(t *testing.T) {
		h := windowHarnessOf(t, failedWithinTheHour(failureLimit-1), false)
		h.rt.ScriptSpawn(fake.SpawnResult{Err: errBoom}, fake.SpawnResult{Err: errBoom}, fake.SpawnResult{Err: errBoom})

		if err := h.handle(RequestRetry{Claim: h.token}); !errors.Is(err, errBoom) {
			t.Fatalf("the retry answered %v, want the runtime's refusal of its one try", err)
		}

		h.wantCalls("Spawn", 1)
		h.wantState(StateLaunching)
		h.wantNoFailure()
		h.wantBudgets(Budgets{LaunchFailures: 1})
		if times := h.claim().LaunchFailureTimes; len(times) != failureLimit {
			t.Fatalf("the claim counts the failed launches %v, want %d", times, failureLimit)
		}
		// The oldest of the twenty was charged 19 minutes before the retry, so the hold lasts 41.
		h.advance(41*time.Minute - time.Second)
		h.wantCalls("Spawn", 1)
		h.advance(time.Second)
		h.wantCalls("Spawn", 2)
	})

	t.Run("a launch that reaches ready clears the count", func(t *testing.T) {
		h := windowHarnessOf(t, queuedClaim(), true)
		h.launch()
		for launch := 1; launch < failureLimit; launch++ {
			failBeforeReady(h)
		}
		h.connect()
		h.register()
		h.ready()
		if times := h.claim().LaunchFailureTimes; len(times) != 0 {
			t.Fatalf("the ready claim counts the failed launches %v, want none", times)
		}

		failBeforeReady(h)

		h.wantStarts(h.token, failureLimit+1)
		if times := h.claim().LaunchFailureTimes; len(times) != 1 {
			t.Fatalf("the claim counts the failed launches %v after the ready, want the one death since", times)
		}
	})

	t.Run("a launch a suspension cancels adds nothing", func(t *testing.T) {
		h := windowHarnessOf(t, queuedClaim(), false)
		h.launch()
		started, cut := make(chan struct{}), make(chan error, 1)
		h.rt.OnSpawn = func(ctx context.Context) error {
			close(started)
			<-ctx.Done()
			cut <- ctx.Err()
			return ctx.Err()
		}
		dying := make(chan error, 1)
		go func() {
			dying <- h.handle(RuntimeObservation{Observation: runtime.Observation{Locator: h.locator(), Kind: runtime.Gone, At: h.clock.Now()}})
		}()
		<-started
		suspended := make(chan error, 1)
		go func() {
			suspended <- h.handle(RequestSuspend{Claim: h.token, Reason: "the operator suspended it", By: SuspendedByOperator})
		}()
		if err := <-cut; err == nil {
			t.Fatal("the relaunch ran to completion, want it cut short by the suspension")
		}
		<-dying
		if err := <-suspended; err != nil {
			t.Fatalf("the suspend answered %v, want the claim suspended", err)
		}
		h.rt.OnSpawn = nil

		h.wantState(StateSuspended)
		h.wantBudgets(Budgets{LaunchFailures: 1})
		if times := h.claim().LaunchFailureTimes; len(times) != 1 {
			t.Fatalf("the claim counts the failed launches %v, want the one death and not the relaunch the suspension cut short", times)
		}
	})

	t.Run("a launch the daemon's stop cancels adds nothing", func(t *testing.T) {
		h := windowHarnessOf(t, queuedClaim(), false)
		h.launch()
		started := make(chan struct{})
		h.rt.OnSpawn = func(ctx context.Context) error {
			close(started)
			<-ctx.Done()
			return ctx.Err()
		}
		stopping, stop := context.WithCancel(h.ctx)
		dying := make(chan error, 1)
		go func() {
			dying <- h.m.Handle(stopping, RuntimeObservation{Observation: runtime.Observation{Locator: h.locator(), Kind: runtime.Gone, At: h.clock.Now()}})
		}()
		<-started
		stop()
		if err := <-dying; !errors.Is(err, context.Canceled) {
			t.Fatalf("the relaunch the stop cut short answered %v, want its context's cancellation", err)
		}
		h.m.Wait()
		h.rt.OnSpawn = nil

		h.wantState(StateLaunching)
		h.wantBudgets(Budgets{LaunchFailures: 1})
		if times := h.claim().LaunchFailureTimes; len(times) != 1 {
			t.Fatalf("the claim counts the failed launches %v, want the one death and not the relaunch the stop cut short", times)
		}
	})

	t.Run("an end the charge policy exempts adds nothing", func(t *testing.T) {
		r := newByIDRig(t, byIDQueued(0), func(h *harness) {
			olderLauncher(h)
			windowLimits(&h.deps)
		})
		r.startByAgentLookup()

		r.observe(runtime.Gone)

		if ends := r.records.prefixed(unchargedEndLine); len(ends) != 1 {
			t.Fatalf("the end was logged %d times by %q, want once: an end the policy charges nothing", len(ends), unchargedEndLine)
		}
		r.wantBudgets(Budgets{})
		if times := r.claim().LaunchFailureTimes; len(times) != 0 {
			t.Fatalf("the claim counts the failed launches %v, want none for an end the policy exempts", times)
		}
	})
}
