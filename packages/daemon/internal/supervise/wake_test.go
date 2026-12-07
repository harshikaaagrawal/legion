package supervise

// The wake pacing as a consumer sees it: a daemon that must wake many claims at once lets them out
// at the rate its operator set, one claim's wait never costs another its turn, and the requests a
// person is waiting on never wait at all. These tests drive the real limiter (internal/wakepace)
// through supervise.Deps.WakePace, which is how the daemon wires it, on the package's own
// advanceable clock: nothing here sleeps.

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/runtime"
	"github.com/sjawhar/legion/daemon/internal/runtime/fake"
	"github.com/sjawhar/legion/daemon/internal/wakepace"
)

const (
	// wakeRate is the shipped default, eight wakes a minute, and wakeInterval what one costs at it.
	wakeRate     = 8
	wakeInterval = time.Minute / wakeRate
	// wakePart is the jitter every paced release of these tests draws: half an interval, so a
	// test reads an exact schedule out of a jittered limiter.
	wakePart = wakeInterval / 2
)

// secondToken and thirdToken are the other claims a paced claim is paced against: the pacing is a
// property of the daemon's whole queue, so no test of it has one claim only.
const (
	secondToken claim.Token = "legion-LEGION-209-tester"
	thirdToken  claim.Token = "legion-LEGION-209-reviewer"
)

// pacedDeps sets a machine's pacing to one pacer over one limiter of rate wakes a minute in bursts
// of one, every paced release spread by half an interval, on the harness's own clock, as the daemon
// builds its pacer on the machines' clock (internal/daemon's run). A rate of zero is the pacing off,
// and the machine is handed no Pacer at all, which is what the daemon hands it at that rate rather
// than a pacer that paces nothing (the daemon's run, openSupervision): a harness that handed one
// would take a path production never takes, and the line its wakes write would say paced=true of a
// pacing that is off (reserveWake, wakeRan).
func pacedDeps(rate int) func(*Deps) {
	return func(d *Deps) {
		d.WakePace = WakePace{Rate: rate, Burst: 1}
		if rate > 0 {
			limiter := wakepace.New(rate, 1, func(time.Duration) time.Duration { return wakePart })
			d.WakePace.Pacer, d.WakePace.Interval = NewPacer(limiter, d.Clock), limiter.Interval()
		}
	}
}

// pacedHarness is a harness whose machines take their places in one such pacer (pacedDeps), which
// a restart builds afresh (harness.pace). tune is whatever else the test's own Deps need, set
// before the first machine exists, as the daemon sets them (openSupervision, then the machines it
// builds): the stale-plugin refresh gate is set that way (plugin_refresh_gate_test.go).
func pacedHarness(t *testing.T, rate int, tune ...func(*Deps)) *harness {
	t.Helper()
	h := newBareHarness(t)
	h.pace = pacedDeps(rate)
	h.pace(&h.deps)
	for _, set := range tune {
		set(&h.deps)
	}
	c := queuedClaim()
	if err := h.store.PutClaim(h.ctx, c); err != nil {
		t.Fatal(err)
	}
	h.start(c)
	return h
}

// wakeClaim is another claim of the same daemon in state, with the session a resume relaunches: a
// session of its own, since the daemon holds each session's id and file to the first claim that
// recorded them (holdRecorded), and a resume of another claim's session is refused.
func wakeClaim(token claim.Token, state ClaimState) Claim {
	c := queuedClaim()
	c.Token, c.State = token, state
	if state != StateQueued {
		c.Generation = 1
		c.Session, c.SessionFile = "ses_"+string(token), "/state/sessions/"+string(token)+".jsonl"
	}
	if state == StateSuspended {
		c.SuspendedBy = SuspendedByDaemon
	}
	return c
}

// machineFor builds a second machine of the harness's daemon: the same store, clock, runtime and
// wake limiter, over the claim given.
func (h *harness) machineFor(c Claim) *Machine {
	h.t.Helper()
	return h.machineUnder(h.ctx, c)
}

// machineUnder is machineFor with the machine built on ctx, which a test ends for that machine
// alone as a stopping daemon ends every machine's (shutdown); the claim is stored on the
// harness's own.
func (h *harness) machineUnder(ctx context.Context, c Claim) *Machine {
	h.t.Helper()
	if err := h.store.PutClaim(h.ctx, c); err != nil {
		h.t.Fatal(err)
	}
	m, err := NewMachine(ctx, h.deps, c)
	if err != nil {
		h.t.Fatalf("new machine for %s: %v", c.Token, err)
	}
	return m
}

// postTo hands m one event and waits for the decision it starts.
func (h *harness) postTo(m *Machine, ev Event) error {
	h.t.Helper()
	err := m.Handle(h.ctx, ev)
	h.settle(m)
	return err
}

// mustPostTo is postTo for an event the claim must take.
func (h *harness) mustPostTo(m *Machine, ev Event) {
	h.t.Helper()
	if err := h.postTo(m, ev); err != nil {
		h.t.Fatalf("handle %T on %s: %v", ev, m.Claim().Token, err)
	}
}

// starts is how many processes the runtime was asked to start for token, spawned or resumed.
func (h *harness) starts(token claim.Token) int {
	h.t.Helper()
	started := 0
	for _, method := range []string{"Spawn", "Resume"} {
		for _, call := range h.rt.CallsOf(method) {
			if call.Spec.Claim == token {
				started++
			}
		}
	}
	return started
}

func (h *harness) wantStarts(token claim.Token, want int) {
	h.t.Helper()
	if got := h.starts(token); got != want {
		h.t.Fatalf("the runtime was asked to start %s %d times, want %d", token, got, want)
	}
}

// wantWakeLine is the one line a wake writes as it runs (wakeRan), for this claim and no other.
func (h *harness) wantWakeLine(token claim.Token, fields ...string) string {
	h.t.Helper()
	lines := h.logs.lines(append([]string{"supervise: wake ran", "claim=" + string(token)}, fields...)...)
	if len(lines) != 1 {
		h.t.Fatalf("wake lines of %s matching %v = %d (%s), want 1", token, fields, len(lines),
			strings.Join(h.logs.lines("supervise: wake ran"), " | "))
	}
	return lines[0]
}

// wantWaitingWake is the wake the machine holds, of the kind given (WakeWaiting). A test of what
// reaches a claim during its wait reads the moment here and reads it again after, because a wake
// charged a second time is a fresh token at the back of the queue rather than the turn this claim
// already holds (reserveWake, wantWakeDueAt).
func (h *harness) wantWaitingWake(kind WakeKind) WakeWaiting {
	h.t.Helper()
	held := h.m.View().WakeWaiting
	if held == nil || held.Kind != kind {
		h.t.Fatalf("the claim names wake %+v, want a %s wake waiting its turn", held, kind)
	}
	return *held
}

// wantWakeDueAt is the claim still holding the wake it held, at the moment it was given.
func (h *harness) wantWakeDueAt(want WakeWaiting) {
	h.t.Helper()
	if held := h.m.View().WakeWaiting; held == nil || *held != want {
		h.t.Fatalf("the claim names wake %+v, want the one it held, %+v: nothing it met took a second token", held, want)
	}
}

// A daemon that has woken nobody holds nobody back: the first launch runs as it is raised, inside
// the decision that raised it.
func TestALoneWakeLaunchesAtOnce(t *testing.T) {
	h := pacedHarness(t, wakeRate)

	h.must(RequestSpawn{Claim: h.token})

	h.wantState(StateLaunching)
	h.wantStarts(h.token, 1)
}

// The line a wake writes as it runs is what the operator counts the wakes of a minute from, so it
// is one shape whether the wake waited or not: the claim, what kind of wake it was, whether the
// pacing held it and for how long, whether it was paced at all, and the pace it was held to.
func TestTheLineAWakeWritesNamesTheWaitAndThePace(t *testing.T) {
	h := pacedHarness(t, wakeRate)
	second := h.machineFor(wakeClaim(secondToken, StateQueued))

	h.must(RequestSpawn{Claim: h.token})
	h.mustPostTo(second, RequestSpawn{Claim: secondToken})
	h.clock.Advance(wakeInterval + wakePart)
	second.Wait()

	if line := h.wantWakeLine(h.token, "kind=launch", "waited=false", "paced=true", "rate=8", "burst=1"); strings.Contains(line, "waitedFor=") {
		t.Errorf("the wake that did not wait named a waitedFor: %s", line)
	}
	h.wantWakeLine(secondToken, "kind=launch", "waited=true",
		"waitedFor="+(wakeInterval+wakePart).String(), "paced=true", "rate=8", "burst=1")
}

// The second claim of the same moment waits one interval and the part the jitter drew, and then
// launches: that wait is the whole of what keeps a restart's launches inside the organization's
// per-minute cap.
func TestASecondClaimsWakeWaitsOneIntervalAndAPart(t *testing.T) {
	h := pacedHarness(t, wakeRate)
	second := h.machineFor(wakeClaim(secondToken, StateQueued))

	h.must(RequestSpawn{Claim: h.token})
	h.mustPostTo(second, RequestSpawn{Claim: secondToken})

	h.wantStarts(secondToken, 0)
	if state := second.Claim().State; state != StateLaunching {
		t.Fatalf("the waiting claim is %s, want %s", state, StateLaunching)
	}
	h.clock.Advance(wakeInterval + wakePart - time.Nanosecond)
	second.Wait()
	h.wantStarts(secondToken, 0)

	h.clock.Advance(time.Nanosecond)
	second.Wait()

	h.wantStarts(secondToken, 1)
	h.wantWakeLine(secondToken, "waited=true")
}

// A spawn carrying a place its caller took (RequestSpawn.Place) waits at that place, and runs at
// once where the pacer let that place out less than one interval before the spawn reached its gate:
// that is still its own turn. One whose place was let out longer ago joins its queue afresh rather
// than run at once: the boot posts its relaunches together, and those that reach their gates long
// after their places were let out would otherwise all run in one instant, outside the rate and the
// burst. The places are taken here as the boot takes them, from the harness's own pacer, before the
// spawns are posted.
func TestASpawnWhosePlaceWasLetOutLongAgoIsPacedAgain(t *testing.T) {
	h := pacedHarness(t, wakeRate)
	second := h.machineFor(wakeClaim(secondToken, StateQueued))
	third := h.machineFor(wakeClaim(thirdToken, StateQueued))
	pacer, start := h.deps.WakePace.Pacer, h.clock.Now()
	old := pacer.Join(wakepace.Second)
	h.clock.Advance(2 * wakeInterval)
	recent := pacer.Join(wakepace.Second)
	h.clock.Advance(wakeInterval / 2)
	waiting := pacer.Join(wakepace.Second)
	if _, out := old.Let(); !out {
		t.Fatal("the first place the pacer was asked for waits, want it let out at its join")
	}
	if _, out := recent.Let(); !out {
		t.Fatal("the place joined two intervals on waits, want it let out at its join: the bucket refilled")
	}
	turn := start.Add(3*wakeInterval + wakePart)
	if due := waiting.Estimate(); !due.Equal(turn) {
		t.Fatalf("the place joined behind the second let-out is due at %s, want %s", due, turn)
	}

	h.must(RequestSpawn{Claim: h.token, Place: recent})
	h.mustPostTo(second, RequestSpawn{Claim: secondToken, Place: old})
	h.mustPostTo(third, RequestSpawn{Claim: thirdToken, Place: waiting})

	h.wantStarts(h.token, 1)
	h.wantWakeLine(h.token, "paced=true", "queue=other", "turnsWaited=0")
	h.wantStarts(secondToken, 0)
	if held := second.View().WakeWaiting; held == nil || !held.At.Equal(turn.Add(wakeInterval+wakePart)) {
		t.Fatalf("the spawn whose place was let out two and a half intervals ago holds wake %+v, want one joined afresh, due one turn of the pace (an interval and its part) after the place that waits", held)
	}
	if late := h.logs.lines("reached the wake gate an interval or more after the pacing let out the place its caller took"); len(late) != 1 ||
		!strings.Contains(late[0], "claim="+string(secondToken)) {
		t.Fatalf("the lines that say a late place was joined afresh are %v, want one, the second claim's", late)
	}
	if held := third.View().WakeWaiting; held == nil || !held.At.Equal(turn) {
		t.Fatalf("the spawn whose place still waits holds wake %+v, want its own place, due at %s", held, turn)
	}
}

// A parked wake runs at the turn its claim's view names, however far the clock moved between the
// decision's read of it and the arm of the timer of the turn its place waits for (Clock.At). Here
// the pacer's arm moves the clock a second, as the test goroutine of internal/daemon's
// TestNoMinuteOfAFleetsRefreshWaveHoldsMoreThanTheRateAndTheBurst moved the wave clock inside
// another goroutine's park, which failed it with "timed out waiting for the launch of … at its
// turn" (awaitLaunchAtItsTurn).
func TestAWakeRunsAtItsTurnWhenTheClockMovesBeforeItsTimerIsArmed(t *testing.T) {
	const moved = time.Second
	var h *harness
	h = pacedHarness(t, wakeRate, func(d *Deps) {
		limiter, clock := wakepace.New(wakeRate, 1, func(time.Duration) time.Duration { return wakePart }), d.Clock
		d.WakePace.Pacer = wakepace.NewPacer(limiter, clock.Now, func(at time.Time, f func()) {
			if at.After(clock.Now()) {
				h.clock.Advance(moved)
			}
			clock.At(at, f)
		})
	})
	second := h.machineFor(wakeClaim(secondToken, StateQueued))
	start := h.clock.Now()

	h.must(RequestSpawn{Claim: h.token})
	h.mustPostTo(second, RequestSpawn{Claim: secondToken})

	held := second.View().WakeWaiting
	if want := start.Add(wakeInterval + wakePart); held == nil || !held.At.Equal(want) {
		t.Fatalf("the waiting claim names wake %+v, want its turn at %s, one interval and a part after the first", held, want)
	}
	if now := h.clock.Now(); !now.Equal(start.Add(moved)) {
		t.Fatalf("the clock reads %s after the park, want %s: the pacer's arm moved it %s", now, start.Add(moved), moved)
	}
	h.clock.Advance(held.At.Sub(h.clock.Now()) - time.Nanosecond)
	second.Wait()
	h.wantStarts(secondToken, 0)

	h.clock.Advance(time.Nanosecond)
	second.Wait()

	h.wantStarts(secondToken, 1)
	h.wantWakeLine(secondToken, "waited=true", "waitedFor="+(wakeInterval+wakePart).String())
}

// The fake clock arms a moment it has passed, by either arm, for its own time: it fires at the
// clock's next move and never moves the clock back.
func TestTheFakeClockFiresAPassedMomentAtItsOwnTime(t *testing.T) {
	for _, row := range []struct {
		name string
		arm  func(c *fakeClock, passed time.Time, f func())
	}{
		{name: "AfterFunc", arm: func(c *fakeClock, passed time.Time, f func()) { c.AfterFunc(passed.Sub(c.Now()), f) }},
		{name: "At", arm: func(c *fakeClock, passed time.Time, f func()) { c.At(passed, f) }},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := newFakeClock()
			c.Advance(time.Hour)
			before := c.Now()
			var read time.Time
			row.arm(c, before.Add(-time.Minute), func() { read = c.Now() })
			c.Advance(time.Nanosecond)
			if read.IsZero() || read.Before(before) {
				t.Fatalf("the timer %s armed for a passed moment read the clock at %s, want no earlier than %s, the clock's time at the arm", row.name, read, before)
			}
		})
	}
}

// A start request repeated against a claim whose wake is still waiting starts no second launch and
// takes no second token: the claim behind it keeps the turn it already holds.
func TestASecondStartOfAWaitingClaimTakesNoSecondToken(t *testing.T) {
	h := pacedHarness(t, wakeRate)
	second := h.machineFor(wakeClaim(secondToken, StateQueued))
	third := h.machineFor(wakeClaim(thirdToken, StateQueued))

	h.must(RequestSpawn{Claim: h.token})
	h.mustPostTo(second, RequestSpawn{Claim: secondToken})
	if err := h.postTo(second, RequestSpawn{Claim: secondToken}); err == nil {
		t.Fatal("a second spawn of a claim already launching was taken, want a refusal")
	}
	h.mustPostTo(third, RequestSpawn{Claim: thirdToken})

	h.clock.Advance(2*wakeInterval + 2*wakePart)
	second.Wait()
	third.Wait()

	h.wantStarts(secondToken, 1)
	h.wantStarts(thirdToken, 1)
	h.wantWakeLine(secondToken, "waitedFor="+(wakeInterval+wakePart).String())
	h.wantWakeLine(thirdToken, "waitedFor="+(2*wakeInterval+2*wakePart).String())
}

// A wake whose claim may no longer launch by the time its turn comes launches nothing — the stop
// that retired it let the wake go with the process, and gave its place in the pacing up — and the
// claim behind it takes the turn that place would have taken. Before the place-based pacing the
// dropped wake's token stayed spent and the claim behind it kept its own later moment; a waiting
// place has drawn no token, so the turn now goes to the next head (wakepace.Place.Leave).
func TestAWakeDroppedBeforeItsTurnLaunchesNothingAndTheNextTakesItsTurn(t *testing.T) {
	h := pacedHarness(t, wakeRate)
	second := h.machineFor(wakeClaim(secondToken, StateQueued))
	third := h.machineFor(wakeClaim(thirdToken, StateQueued))

	h.must(RequestSpawn{Claim: h.token})
	h.mustPostTo(second, RequestSpawn{Claim: secondToken})
	h.mustPostTo(third, RequestSpawn{Claim: thirdToken})
	h.mustPostTo(second, RequestStop{Claim: secondToken, By: SuspendedByOperator})

	h.clock.Advance(2*wakeInterval + 2*wakePart)
	second.Wait()
	third.Wait()

	if state := second.Claim().State; state != StateRetired {
		t.Fatalf("the stopped claim is %s, want %s", state, StateRetired)
	}
	h.wantStarts(secondToken, 0)
	h.wantStarts(thirdToken, 1)
	h.wantWakeLine(thirdToken, "waitedFor="+(wakeInterval+wakePart).String())
}

// R2 of dispatch://INFRA-976/spec: a wake that waits blocks nothing and loses nothing, and its
// claim "still decides a suspend, a stop, a tree close". A roll or a restart puts hundreds of
// claims in the queue, so a claim far down it waits tens of minutes, and an operator's drain of
// such a claim must not wait with it: the claim records no process, so the suspension has no
// process to protect and nothing to wait for. It must be decided where it arrives, and written,
// since the hold lives in memory alone (holdSuspension) and no outbox row carries an operator's
// suspend — a restart inside the wait would forget it and the boot would relaunch the claim it
// was told to drain. The wake behind it takes the turn the drained claim's place would have taken,
// as it does behind every other wake the pacing drops: a waiting place has drawn no token, so the
// turn goes to the next head (wakepace.Place.Leave), where before this test read the dropped
// token left spent.
func TestASuspendOfAWaitingProcesslessClaimIsDecidedWhereItArrives(t *testing.T) {
	h := pacedHarness(t, wakeRate)
	second := h.machineFor(wakeClaim(secondToken, StateSuspended))
	third := h.machineFor(wakeClaim(thirdToken, StateQueued))

	h.must(RequestSpawn{Claim: h.token})
	h.mustPostTo(second, RequestRuleResume{Claim: secondToken, Reason: "it owns its issue's phase"})
	h.mustPostTo(third, RequestSpawn{Claim: thirdToken})

	err := h.postTo(second, RequestSuspend{Claim: secondToken, Reason: "the operator drains the daemon", By: SuspendedByOperator})

	if suspensionHeld(err) || err != nil {
		t.Fatalf("the suspension of a waiting claim answered %v, want nil: the claim decides it while its wake waits", err)
	}
	if got := second.Claim(); got.State != StateSuspended || got.SuspendedBy != SuspendedByOperator {
		t.Fatalf("the claim is %s suspended by %q, want %s by %q while its wake still waits",
			got.State, got.SuspendedBy, StateSuspended, SuspendedByOperator)
	}
	if stored := h.store.load(secondToken); stored.State != StateSuspended || stored.SuspendedBy != SuspendedByOperator {
		t.Fatalf("the stored claim is %s suspended by %q, want %s by %q: a restart must not relaunch a drained claim",
			stored.State, stored.SuspendedBy, StateSuspended, SuspendedByOperator)
	}

	h.clock.Advance(2*wakeInterval + 2*wakePart)
	second.Wait()
	third.Wait()

	h.wantStarts(secondToken, 0)
	h.wantStarts(thirdToken, 1)
	h.wantWakeLine(thirdToken, "waitedFor="+(wakeInterval+wakePart).String())
}

// The operator's resume never waits: it drops the wake the pacing holds, launches the claim at
// once, and takes nothing from the rate — the dropped wake's place is given up, and the claim that
// joins behind it takes the turn that place would have taken. Before the place-based pacing the
// dropped wake's token stayed spent and the claim behind waited a turn later.
func TestAnExemptResumeOfAWaitingClaimLaunchesAtOnce(t *testing.T) {
	h := pacedHarness(t, wakeRate)
	second := h.machineFor(wakeClaim(secondToken, StateSuspended))
	third := h.machineFor(wakeClaim(thirdToken, StateQueued))

	h.must(RequestSpawn{Claim: h.token})
	h.mustPostTo(second, RequestRuleResume{Claim: secondToken, Reason: "it owns its issue's phase"})
	h.wantStarts(secondToken, 0)

	h.mustPostTo(second, RequestResume{Claim: secondToken, By: SuspendedByOperator})

	h.wantStarts(secondToken, 1)
	if state := second.Claim().State; state != StateLaunching {
		t.Fatalf("the resumed claim is %s, want %s", state, StateLaunching)
	}
	h.wantWakeLine(secondToken, "waited=false", "paced=false")
	h.mustPostTo(third, RequestSpawn{Claim: thirdToken})
	h.clock.Advance(2*wakeInterval + 2*wakePart)
	third.Wait()
	h.wantWakeLine(thirdToken, "waitedFor="+(wakeInterval+wakePart).String())
}

// A message wake that the pacing lets out more than 45 minutes after its mark says so in the line
// it writes, and writes that line as a warning (dispatch://INFRA-5682 R1): Envoy keeps a role's
// message for an hour, so a wake that late brings its role back close to the moment the message is
// dropped, or after it. A message wake let out sooner writes the line as any paced wake does. Both
// name the message queue and the one turn they waited behind the first claim's launch.
func TestAMessageWakeLetOutLongAfterItsMarkSaysItCameLate(t *testing.T) {
	for _, row := range []struct {
		name   string
		marked time.Duration
		late   bool
	}{
		{name: "marked 45 minutes before it joined", marked: 45 * time.Minute, late: true},
		{name: "marked 44 minutes before it joined", marked: 44 * time.Minute},
	} {
		t.Run(row.name, func(t *testing.T) {
			h := pacedHarness(t, wakeRate)
			second := h.machineFor(wakeClaim(secondToken, StateSuspended))

			h.must(RequestSpawn{Claim: h.token})
			h.mustPostTo(second, MessageMarked{Claim: secondToken, At: h.clock.Now().Add(-row.marked)})
			h.mustPostTo(second, RequestRuleResume{Claim: secondToken, Reason: "it owns its issue's phase"})
			h.wantStarts(secondToken, 0)
			h.clock.Advance(wakeInterval + wakePart)
			second.Wait()
			h.wantStarts(secondToken, 1)

			line := h.wantWakeLine(secondToken, "queue=message", "turnsWaited=1", "waitedFor="+(wakeInterval+wakePart).String())
			if late := strings.Contains(line, "lateForMessage=true"); late != row.late {
				t.Fatalf("the wake's line says it came late for its message: %t, want %t: %s", late, row.late, line)
			}
			if warned := strings.Contains(line, "level=WARN"); warned != row.late {
				t.Fatalf("the wake's line is a warning: %t, want %t: %s", warned, row.late, line)
			}
		})
	}
}

// An operator's forget-session of a waiting claim is decided rather than refused — parked
// launching for its turn, the claim would answer "the claim has a live process or launch", which
// it has not — and the wake it dropped keeps its turn, since the forget-session launched nothing:
// the claim comes up at the moment it was given, spawning fresh rather than resuming the session
// the operator dropped.
func TestAnOperatorsForgetSessionOfAWaitingClaimIsDecidedAndTheWakeKeepsItsTurn(t *testing.T) {
	h := pacedHarness(t, wakeRate)
	second := h.machineFor(wakeClaim(secondToken, StateSuspended))

	h.must(RequestSpawn{Claim: h.token})
	h.mustPostTo(second, RequestRuleResume{Claim: secondToken, Reason: "it owns its issue's phase"})
	h.mustPostTo(second, RequestForgetSession{Claim: secondToken, Session: second.Claim().Session, By: SuspendedByOperator})

	if got := second.Claim(); got.Session != "" || got.SessionFile != "" {
		t.Fatalf("the claim records session %q at %q, want neither", got.Session, got.SessionFile)
	}
	if got := second.Claim(); got.State != StateLaunching || got.Locator != nil {
		t.Fatalf("the claim is %s recording %+v, want %s recording no process: its wake still waits",
			got.State, got.Locator, StateLaunching)
	}
	if stored := h.store.load(secondToken); stored.State != StateLaunching || stored.Session != "" {
		t.Fatalf("the stored claim is %s recording session %q, want %s recording none", stored.State, stored.Session, StateLaunching)
	}

	h.clock.Advance(wakeInterval + wakePart)
	second.Wait()

	h.wantStarts(secondToken, 1)
	for _, resumed := range h.rt.CallsOf("Resume") {
		if resumed.Spec.Claim == secondToken {
			t.Fatalf("the claim resumed %+v, want a fresh spawn: the operator dropped its session", resumed.Spec)
		}
	}
}

// An operator's retry of a claim whose launch the pacing holds over no process runs that launch at
// once, whatever state the gate found the claim in. A boot's relaunch of an unfinished launch and
// every spawn park from queued, and the claim reads launching for the whole wait, so a person who
// sees it stuck reaches for `legion claims retry`; answering "a queued claim is spawned, not
// retried" left that claim waiting its turn behind a restart's whole queue (dispatch://INFRA-5482).
// The launch is the one the wake held, so it runs once: the place it held is given up and lets
// nothing out, and the claim that joins behind it takes the turn that place would have taken,
// where before the place-based pacing it waited behind the dropped wake's spent token.
func TestAnOperatorsRetryOfAClaimWaitingFromQueuedLaunchesAtOnce(t *testing.T) {
	h := pacedHarness(t, wakeRate)
	second := h.machineFor(wakeClaim(secondToken, StateQueued))
	third := h.machineFor(wakeClaim(thirdToken, StateQueued))

	h.must(RequestSpawn{Claim: h.token})
	h.mustPostTo(second, RequestSpawn{Claim: secondToken})
	h.wantStarts(secondToken, 0)

	h.mustPostTo(second, RequestAskedRetry{Claim: secondToken, By: SuspendedByOperator})

	h.wantStarts(secondToken, 1)
	if got := second.Claim(); got.State != StateLaunching || got.Locator == nil {
		t.Fatalf("the retried claim is %s recording %+v, want %s recording the process the retry started", got.State, got.Locator, StateLaunching)
	}
	if held := second.View().WakeWaiting; held != nil {
		t.Fatalf("the retried claim still names wake %+v, want none: its launch ran", held)
	}
	h.wantWakeLine(secondToken, "kind=launch", "paced=false")
	h.mustPostTo(third, RequestSpawn{Claim: thirdToken})
	h.clock.Advance(2*wakeInterval + 2*wakePart)
	second.Wait()
	third.Wait()
	h.wantStarts(secondToken, 1)
	h.wantWakeLine(thirdToken, "waitedFor="+(wakeInterval+wakePart).String())
}

// The controller's retry of an agent whose launch waits its turn runs no launch at once. The wake
// pacing lets the operator's retry alone through (exemptWake, dropsWaitingWake): the controller
// asks its retries of as many agents at once as it decides to, so each keeps the turn the pacing
// gave it. Its retry drops no wake, so the decision finds the claim where the park wrote it,
// launching for the whole wait (waitOnMachine), and the retry is refused naming that state, as a
// retry of an agent whose claim's launch is under way is. The agent launches once, at its turn.
//
// The negative control is exemptWake letting every RequestAskedRetry through, whoever asks it: the
// controller's retry then drops the wake, the claim is put back in the state the gate found,
// queued, and the refusal names queued; with runDroppedLaunchForRetry taking every retry as well,
// the agent launches at once, and this test reads that at the runtime's starts.
func TestAControllersRetryOfAnAgentWhoseLaunchWaitsItsTurnKeepsTheTurn(t *testing.T) {
	h := pacedHarness(t, wakeRate)
	second := h.machineFor(wakeClaim(secondToken, StateQueued))

	h.must(RequestSpawn{Claim: h.token})
	h.mustPostTo(second, RequestSpawn{Claim: secondToken})
	held := second.View().WakeWaiting
	if held == nil {
		t.Fatal("the second claim's launch is not waiting its turn")
	}

	err := h.postTo(second, RequestAskedRetry{Claim: secondToken, By: SuspendedByController})

	var refused *RefusedError
	if !errors.As(err, &refused) || refused.State != StateLaunching {
		t.Fatalf("the controller's retry answered %v, want a refusal naming %s", err, StateLaunching)
	}
	h.wantStarts(secondToken, 0)
	if again := second.View().WakeWaiting; again == nil || *again != *held {
		t.Fatalf("the claim holds wake %+v, want the one it held, %+v", again, held)
	}
	h.clock.Advance(wakeInterval + wakePart - time.Nanosecond)
	second.Wait()
	h.wantStarts(secondToken, 0)

	h.clock.Advance(time.Nanosecond)
	second.Wait()
	h.wantStarts(secondToken, 1)
	h.wantWakeLine(secondToken, "waited=true", "waitedFor="+(wakeInterval+wakePart).String())
}

// The same retry of a claim the gate found suspended runs the launch the rule's resume parked —
// the session the claim records, resumed — rather than being refused as a retry of a suspended
// claim: a person waiting on the claim is not made to know which state a launching claim was in
// before the pacing took it.
func TestAnOperatorsRetryOfAClaimWaitingFromSuspendedResumesItAtOnce(t *testing.T) {
	h := pacedHarness(t, wakeRate)
	second := h.machineFor(wakeClaim(secondToken, StateSuspended))

	h.must(RequestSpawn{Claim: h.token})
	h.mustPostTo(second, RequestRuleResume{Claim: secondToken, Reason: "it owns its issue's phase"})
	h.clock.Advance(wakeInterval / 4)
	second.Wait()
	h.wantStarts(secondToken, 0)

	h.mustPostTo(second, RequestAskedRetry{Claim: secondToken, By: SuspendedByOperator})

	resumed := 0
	for _, call := range h.rt.CallsOf("Resume") {
		if call.Spec.Claim == secondToken {
			resumed++
		}
	}
	if resumed != 1 {
		t.Fatalf("the retry resumed %s %d times, want once, the launch its wake held", secondToken, resumed)
	}
	h.wantWakeLine(secondToken, "waited=true", "waitedFor="+(wakeInterval/4).String(), "paced=false")
	h.clock.Advance(wakeInterval + wakePart)
	second.Wait()
	h.wantStarts(secondToken, 1)
}

// The operator's retry runs no parked launch while a project pause holds the claim: the API refuses
// a retry while the project is paused, and a pause that opened after that refusal was read holds
// this launch as it holds every other. The retry is refused naming the state the gate found, and
// the wake keeps the turn it held, for that turn to hand the launch to the pause's gate.
func TestAnOperatorsRetryOfAWaitingClaimAPauseHoldsLaunchesNothing(t *testing.T) {
	flag := &pauseFlag{}
	h := pacedHarness(t, wakeRate, func(d *Deps) { d.Paused = flag.Paused })
	second := h.machineFor(wakeClaim(secondToken, StateQueued))

	h.must(RequestSpawn{Claim: h.token})
	h.mustPostTo(second, RequestSpawn{Claim: secondToken})
	held := second.View().WakeWaiting
	if held == nil {
		t.Fatal("the second claim's launch is not waiting its turn")
	}
	flag.set(7)

	err := h.postTo(second, RequestAskedRetry{Claim: secondToken, By: SuspendedByOperator})

	var refused *RefusedError
	if !errors.As(err, &refused) || refused.State != StateQueued {
		t.Fatalf("the operator's retry under the pause answered %v, want a refusal naming %s", err, StateQueued)
	}
	h.wantStarts(secondToken, 0)
	if again := second.View().WakeWaiting; again == nil || *again != *held {
		t.Fatalf("the claim holds wake %+v, want the one it held, %+v", again, held)
	}
}

// A launch the pause's gate held is refused a retry while the pause holds, and run by a retry once
// the pause has ended and before the gate's own stop or the resume's event has let it out: a
// person retrying a claim just after a resume is not answered "a queued claim is spawned, not
// retried". It runs once, and no stop of the pause's gate is left armed after it.
func TestAnOperatorsRetryOfALaunchThePausesGateHeldRunsItOnceThePauseHasEnded(t *testing.T) {
	flag := &pauseFlag{}
	h := pacedHarness(t, wakeRate, func(d *Deps) { d.Paused = flag.Paused })
	flag.set(7)
	h.must(RequestSpawn{Claim: h.token})
	h.wantStarts(h.token, 0)
	if !h.armed(TimerPause) {
		t.Fatal("the pause's gate holds the launch with no stop armed")
	}

	err := h.postTo(h.m, RequestAskedRetry{Claim: h.token, By: SuspendedByOperator})

	var refused *RefusedError
	if !errors.As(err, &refused) || refused.State != StateQueued {
		t.Fatalf("the operator's retry under the pause answered %v, want a refusal naming %s", err, StateQueued)
	}
	h.wantStarts(h.token, 0)

	flag.set(0)
	h.must(RequestAskedRetry{Claim: h.token, By: SuspendedByOperator})

	h.wantStarts(h.token, 1)
	if h.armed(TimerPause) {
		t.Fatal("the gate's stop is still armed over a launch the retry let out")
	}
	h.wantWakeLine(h.token, "kind=launch", "paced=false")
}

// A try the pause met after its write (pauseHeldTry) is held launching, past the pacing already. A
// retry under the pause is refused as a retry of a launching claim is, and a retry once the pause
// has ended runs a fresh try of that launch, once, with no second wake line and the gate's stop
// disarmed.
func TestAnOperatorsRetryLetsOutATryThePauseMetAfterItsWrite(t *testing.T) {
	flag := &pauseFlag{}
	h := pacedHarness(t, wakeRate, func(d *Deps) { d.Paused = flag.Paused })
	ahead := h.machineFor(wakeClaim(secondToken, StateQueued))
	h.mustPostTo(ahead, RequestSpawn{Claim: secondToken})
	h.must(RequestSpawn{Claim: h.token})
	h.wantStarts(h.token, 0)
	var paused sync.Once
	h.store.onPut = func(c Claim) {
		if c.Token == h.token && c.State == StateLaunching && c.Launched() {
			paused.Do(func() { flag.set(7) })
		}
	}

	h.must(RequestAskedRetry{Claim: h.token, By: SuspendedByOperator})

	h.wantStarts(h.token, 0)
	if !h.armed(TimerPause) {
		t.Fatal("the try the pause met after its write is held with no stop of the pause's gate armed")
	}
	err := h.postTo(h.m, RequestAskedRetry{Claim: h.token, By: SuspendedByOperator})
	var refused *RefusedError
	if !errors.As(err, &refused) || refused.State != StateLaunching {
		t.Fatalf("the operator's retry under the pause answered %v, want a refusal naming %s", err, StateLaunching)
	}
	h.wantStarts(h.token, 0)

	flag.set(0)
	h.must(RequestAskedRetry{Claim: h.token, By: SuspendedByOperator})

	h.wantStarts(h.token, 1)
	if h.armed(TimerPause) {
		t.Fatal("the gate's stop is still armed over a try the retry let out")
	}
	h.wantWakeLine(h.token, "kind=launch", "paced=false")
}

// An operator's request no row of the state the gate found decides, and that is no retry, is
// refused as that state refuses it — a queued claim is spawned, not resumed — and the refusal costs
// the claim nothing: the wake it dropped is taken up again and runs at the moment it already held.
func TestAnOperatorsResumeRefusedByTheParkedClaimLeavesItsWakeItsTurn(t *testing.T) {
	h := pacedHarness(t, wakeRate)
	second := h.machineFor(wakeClaim(secondToken, StateQueued))

	h.must(RequestSpawn{Claim: h.token})
	h.mustPostTo(second, RequestSpawn{Claim: secondToken})
	h.clock.Advance(wakeInterval / 4)
	second.Wait()

	err := h.postTo(second, RequestResume{Claim: secondToken, By: SuspendedByOperator})

	var refused *RefusedError
	if !errors.As(err, &refused) || refused.State != StateQueued {
		t.Fatalf("the operator's resume answered %v, want a refusal naming %s", err, StateQueued)
	}
	h.clock.Advance(wakeInterval + wakePart - wakeInterval/4 - time.Nanosecond)
	second.Wait()
	h.wantStarts(secondToken, 0)

	h.clock.Advance(time.Nanosecond)
	second.Wait()

	h.wantStarts(secondToken, 1)
	h.wantWakeLine(secondToken, "waited=true", "waitedFor="+(wakeInterval+wakePart).String())
}

// Only the operator's own resume and retry are let past the wake pacing, because a person is
// waiting on each. The controller's come through the agent door, which it asks of as many agents
// at once as it decides to — lifting its own holds after a deploy, it asks it of every agent it
// held — so each takes its turn behind the wake ahead of it, as every launch the pacing holds
// does, and launches at that turn.
//
// The negative control is exemptWake letting every RequestResume and RequestAskedRetry
// through whoever names it, as it did: the controller's rows then launch at once, and this test
// reads that at the runtime's starts.
func TestOnlyTheOperatorsResumeAndRetryAreLetPastThePacing(t *testing.T) {
	for _, tc := range []struct {
		name        string
		state       ClaimState
		suspendedBy SuspendSource
		ask         Event
		paced       bool
	}{
		{"the operator's resume", StateSuspended, SuspendedByDaemon, RequestResume{Claim: secondToken, By: SuspendedByOperator}, false},
		{"the controller's resume", StateSuspended, SuspendedByDaemon, RequestResume{Claim: secondToken, By: SuspendedByController}, true},
		{"the operator's retry", StateFailed, "", RequestAskedRetry{Claim: secondToken, By: SuspendedByOperator}, false},
		{"the controller's retry", StateFailed, "", RequestAskedRetry{Claim: secondToken, By: SuspendedByController}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := pacedHarness(t, wakeRate)
			c := wakeClaim(secondToken, tc.state)
			c.SuspendedBy = tc.suspendedBy
			if tc.state == StateFailed {
				c.Failure = "launch failures ran out"
			}
			second := h.machineFor(c)
			// The harness's own claim takes the one token of the burst, so a paced wake behind it
			// waits an interval and the part the jitter draws.
			h.must(RequestSpawn{Claim: h.token})

			h.mustPostTo(second, tc.ask)

			if !tc.paced {
				h.wantStarts(secondToken, 1)
				h.wantWakeLine(secondToken, "waited=false", "paced=false")
				return
			}
			h.wantStarts(secondToken, 0)
			if got := second.View(); got.State != StateLaunching || got.WakeWaiting == nil || got.WakeWaiting.Kind != WakeLaunch {
				t.Fatalf("the claim is %s waiting on %+v, want it launching under a launch wake the pacing holds", got.State, got.WakeWaiting)
			}
			h.clock.Advance(wakeInterval + wakePart - time.Nanosecond)
			second.Wait()
			h.wantStarts(secondToken, 0)

			h.clock.Advance(time.Nanosecond)
			second.Wait()
			h.wantStarts(secondToken, 1)
			h.wantWakeLine(secondToken, "waited=true", "waitedFor="+(wakeInterval+wakePart).String(), "paced=true")
		})
	}
}

// A wake over a claim whose process still runs leaves the claim exactly as it was — its state and
// its locator — so a restart meanwhile finds a running claim rather than a launch with no process.
// The relaunch happens at the wake's turn.
func TestAWakeOverARunningProcessLeavesTheClaimAlone(t *testing.T) {
	h := pacedHarness(t, wakeRate)
	h.reach(StateReady)
	running := h.locator()

	h.observe(runtime.StaleAddress)

	h.wantState(StateReady)
	if got := h.claim().Locator; got == nil || *got != running {
		t.Fatalf("the claim records %+v, want the process it still runs, %+v", got, running)
	}
	if stored := h.store.load(h.token); stored.State != StateReady || stored.Locator == nil {
		t.Fatalf("the stored claim is %s recording %+v, want %s recording its process", stored.State, stored.Locator, StateReady)
	}

	h.advance(wakeInterval + wakePart)

	h.wantState(StateLaunching)
	h.wantStarts(h.token, 2)
}

// A wake of a claim with no process parks it launching with no process and writes it there: the
// outbox's start delivers its task after the launch call, and a claim left failed would be a named
// ignore for that task while a claim left suspended would launch a second time.
func TestAProcesslessWakeParksTheClaimLaunchingAndWritesIt(t *testing.T) {
	h := pacedHarness(t, wakeRate)
	second := h.machineFor(wakeClaim(secondToken, StateQueued))

	h.must(RequestSpawn{Claim: h.token})
	h.mustPostTo(second, RequestSpawn{Claim: secondToken})

	stored := h.store.load(secondToken)
	if stored.State != StateLaunching || stored.Locator != nil {
		t.Fatalf("the stored claim is %s recording %+v, want %s recording no process", stored.State, stored.Locator, StateLaunching)
	}
	if err := h.postTo(second, RequestDeliver{Claim: secondToken, Task: "implement the plan"}); err != nil {
		t.Fatalf("a task delivered to a parked claim: %v", err)
	}
	if second.Claim().Pending == nil {
		t.Fatal("the task delivered to a parked claim was not queued")
	}
}

// Rate 0 is the pacing off: every claim launches as it is raised, however many are raised at
// once, and each line says the pacing could not have held it (paced=false), which is what the
// operator counts a minute's wakes against the rate from (wakeRan).
func TestRateZeroLaunchesEveryClaimAtOnce(t *testing.T) {
	h := pacedHarness(t, 0)
	second := h.machineFor(wakeClaim(secondToken, StateQueued))
	third := h.machineFor(wakeClaim(thirdToken, StateQueued))

	h.must(RequestSpawn{Claim: h.token})
	h.mustPostTo(second, RequestSpawn{Claim: secondToken})
	h.mustPostTo(third, RequestSpawn{Claim: thirdToken})

	for _, token := range []claim.Token{h.token, secondToken, thirdToken} {
		h.wantStarts(token, 1)
		h.wantWakeLine(token, "waited=false", "paced=false", "rate=0")
	}
	h.clock.Advance(time.Minute)
	for _, token := range []claim.Token{h.token, secondToken, thirdToken} {
		h.wantStarts(token, 1)
	}
}

// The project controller launches at once whatever the queue holds: a death, a stale address or a
// displaced pod reaches its launch with no request to mark exempt, and the controller is the one
// session the operator's own read of a running wave relies on.
func TestTheControllersClaimLaunchesAtOnce(t *testing.T) {
	h := pacedHarness(t, wakeRate)
	token := claim.ControllerToken("legion")
	controller := h.machineFor(Claim{Token: token, Project: "legion", Role: claim.RoleController, State: StateQueued})

	h.must(RequestSpawn{Claim: h.token})
	h.mustPostTo(controller, RequestSpawn{Claim: token})

	h.wantStarts(token, 1)
	h.wantWakeLine(token, "kind=launch", "waited=false", "paced=false")
}

// waveToken is the token of the nth claim of a wave: a daemon that must wake forty claims at
// once is what the pacing exists for, and each of them is a claim of its own.
func waveToken(n int) claim.Token {
	return claim.Token(fmt.Sprintf("legion-LEGION-209-worker-%02d", n))
}

// stalePluginClaim is c as a live worker of an earlier release, which is what a plugin wave finds:
// ready, recording the process the stale-plugin lane decides and the session a relaunch resumes,
// at the plugin contract its registration declared. The session is the claim's own (wakeClaim's),
// since a resume of another claim's session is refused (holdRecorded).
func stalePluginClaim(c Claim, contract int) Claim {
	c.State = StateReady
	c.Generation = 1
	c.Session, c.SessionFile = "ses_"+string(c.Token), "/state/sessions/"+string(c.Token)+".jsonl"
	c.PluginContract = contract
	c.Locator = &runtime.Locator{
		Runtime:     runtime.RuntimeTmux,
		Claim:       c.Token,
		Incarnation: "4242:77",
		Tmux:        &runtime.TmuxLocator{Window: "@1", Pane: "%1"},
	}
	return c
}

// A plugin wave is forty stale live claims found in one pass. Each costs one paced wake and no
// ask at all: the lane relaunches the process onto this daemon's plugin, so the wave goes out at
// the spacing every wave of launches does, one claim's process replaced at each turn.
func TestAWaveOfStalePluginsRelaunchesAtThePacedSpacing(t *testing.T) {
	h := pacedHarness(t, wakeRate)
	h.deps.PluginContract = PodUpdateContract + 1
	const wave = 40
	machines := make([]*Machine, wave)
	for i := range machines {
		machines[i] = h.machineFor(stalePluginClaim(wakeClaim(waveToken(i), StateReady), PodUpdateContract))
	}

	for i, m := range machines {
		h.mustPostTo(m, StalePlugin{Claim: waveToken(i), Trigger: "sweep"})
	}

	for i, m := range machines {
		if i > 0 {
			h.wantStarts(waveToken(i), 0)
			h.clock.Advance(wakeInterval + wakePart)
			m.Wait()
		}
		h.wantStarts(waveToken(i), 1)
	}
	for i := range machines {
		h.wantWakeLine(waveToken(i), "kind=plugin-refresh")
		if got := machines[i].Claim().UpdateRound; got != "" {
			t.Fatalf("claim %d holds round %q, want none: the lane asks its worker nothing", i, got)
		}
	}
}

// The sweep posts StalePlugin to every stale live claim at every tick, and a claim whose
// relaunch is merely queued is not one it skips, so the same claim is posted again every minute
// of a wave. Those re-posts must be free: the claim already holds a wake, so each of them
// returns having taken no token and raised no second relaunch. What the limiter did is read
// through the claim behind it — one that waits two turns rather than sixty-two.
func TestAMinuteOfStalePluginRePostsOverAWaitingWakeTakesNoSecondToken(t *testing.T) {
	h := pacedHarness(t, wakeRate)
	h.deps.PluginContract = PodUpdateContract + 1
	stale := h.machineFor(stalePluginClaim(wakeClaim(secondToken, StateReady), PodUpdateContract))
	behind := h.machineFor(wakeClaim(thirdToken, StateQueued))

	h.must(RequestSpawn{Claim: h.token})
	h.mustPostTo(stale, StalePlugin{Claim: secondToken, Trigger: "boot"})
	for range 60 {
		h.mustPostTo(stale, StalePlugin{Claim: secondToken, Trigger: "sweep"})
	}
	h.mustPostTo(behind, RequestSpawn{Claim: thirdToken})

	if stored := h.store.load(secondToken); stored.State != StateReady || stored.Locator == nil || stored.UpdateRound != "" {
		t.Fatalf("the stored claim is %s recording %+v in round %q, want %s recording its process in none: the gate left it as it stands",
			stored.State, stored.Locator, stored.UpdateRound, StateReady)
	}
	h.wantStarts(secondToken, 0)
	h.clock.Advance(wakeInterval + wakePart)
	stale.Wait()

	h.wantStarts(secondToken, 1)
	h.wantWakeLine(secondToken, "kind=plugin-refresh", "waited=true", "waitedFor="+(wakeInterval+wakePart).String())

	h.clock.Advance(wakeInterval + wakePart)
	behind.Wait()

	h.wantStarts(thirdToken, 1)
	h.wantWakeLine(thirdToken, "kind=launch", "waitedFor="+(2*(wakeInterval+wakePart)).String())
}

// The lane reserves nothing of its own in refreshPlugin: the relaunch it raises takes the one
// token every launch takes, at the gate every launch passes (launchAfter). One token, one wake
// line, and the claim behind it waits two turns rather than three.
func TestAStalePluginRelaunchTakesItsOneTokenAtTheLaunchGate(t *testing.T) {
	h := pacedHarness(t, wakeRate)
	h.deps.PluginContract = PodUpdateContract + 1
	stale := h.machineFor(stalePluginClaim(wakeClaim(secondToken, StateReady), PodUpdateContract-1))
	behind := h.machineFor(wakeClaim(thirdToken, StateQueued))

	h.must(RequestSpawn{Claim: h.token})
	h.mustPostTo(stale, StalePlugin{Claim: secondToken, Trigger: "sweep"})
	h.mustPostTo(behind, RequestSpawn{Claim: thirdToken})

	h.wantStarts(secondToken, 0)
	h.clock.Advance(wakeInterval + wakePart)
	stale.Wait()

	h.wantStarts(secondToken, 1)
	if got := stale.Claim().UpdateRound; got != "" {
		t.Fatalf("the relaunched claim holds round %q, want none: a worker that cannot answer is relaunched instead", got)
	}
	h.wantWakeLine(secondToken, "kind=plugin-refresh", "waited=true", "waitedFor="+(wakeInterval+wakePart).String())

	h.clock.Advance(wakeInterval + wakePart)
	behind.Wait()

	h.wantStarts(thirdToken, 1)
	h.wantWakeLine(thirdToken, "kind=launch", "waitedFor="+(2*(wakeInterval+wakePart)).String())
}

// The project controller's own claim is held for no turn and paced by nothing, whatever the
// queue holds. It is relaunched where the lane finds it, mid-turn as well as idle: its pod holds
// no issue workspace, so it has nothing to push and no turn to wait out — and the relaunch takes
// no token, since the operator's own read of a running wave is this one session's.
func TestTheControllersStalePluginIsRelaunchedWhereItIsFound(t *testing.T) {
	for _, state := range []ClaimState{StateReady, StateWorking} {
		t.Run(string(state), func(t *testing.T) {
			h := pacedHarness(t, wakeRate)
			h.deps.PluginContract = PodUpdateContract + 1
			c := stalePluginClaim(controllerClaim(), PodUpdateContract)
			c.State = state
			if state == StateWorking {
				c.Pending = &Delivery{ID: "delivery-1", Task: "Legion controller start", QueuedAt: epoch, DeliveredAt: epoch, ConfirmedAt: epoch}
			}
			controller := h.machineFor(c)

			h.must(RequestSpawn{Claim: h.token})
			h.mustPostTo(controller, StalePlugin{Claim: c.Token, Trigger: "sweep"})

			h.wantStarts(c.Token, 1)
			if got := controller.Claim().UpdateRound; got != "" {
				t.Fatalf("the controller holds round %q, want none: no controller turn can answer one", got)
			}
			h.wantWakeLine(c.Token, "kind=plugin-refresh", "waited=false", "paced=false")
		})
	}
}

// What a machine tells a reader of every claim about the wake it is holding
// (ClaimView.WakeWaiting, which the daemon's state is built from): its kind and the moment the
// pacer estimates for its place, for as long as it waits, and nothing at all once its turn has run
// it. The estimate is the pending turn, which carries its jitter, and one turn of the limiter's
// pace for each place ahead, the interval and the mean of the jitter drawn so far
// (wakepace.Place.Estimate, Limiter.Pace): the harness draws the same part every time, so a place
// two back is estimated exactly. The wake travels on the published view rather than behind the
// machine's lock because the reader asking is asking about every claim at once, and a claim
// mid-relaunch holds its lock for as long as the runtime waits out its pods.
func TestTheViewNamesTheWakeTheMachineHoldsUntilItHasRun(t *testing.T) {
	h := pacedHarness(t, wakeRate)
	h.deps.PluginContract = PodUpdateContract + 1
	launching := h.machineFor(wakeClaim(secondToken, StateQueued))
	stale := h.machineFor(stalePluginClaim(wakeClaim(thirdToken, StateReady), PodUpdateContract))
	reserved := h.clock.Now()

	h.must(RequestSpawn{Claim: h.token})
	h.mustPostTo(launching, RequestSpawn{Claim: secondToken})
	h.mustPostTo(stale, StalePlugin{Claim: thirdToken, Trigger: "sweep"})

	if held := h.m.View().WakeWaiting; held != nil {
		t.Fatalf("the claim the burst let out names wake %+v, want none: it launched as it was raised", held)
	}
	for _, waiting := range []struct {
		m     *Machine
		kind  WakeKind
		turns int
	}{
		{launching, WakeLaunch, 1},
		{stale, WakePluginRefresh, 2},
	} {
		held := waiting.m.View().WakeWaiting
		at := reserved.Add(wakePart + wakeInterval + time.Duration(waiting.turns-1)*(wakeInterval+wakePart))
		if held == nil || held.Kind != waiting.kind || !held.At.Equal(at) {
			t.Fatalf("%s names wake %+v, want a %s wake due at %s", waiting.m.View().Token, held, waiting.kind, at)
		}
	}

	h.advance(2 * (wakeInterval + wakePart))
	launching.Wait()
	stale.Wait()

	for _, m := range []*Machine{launching, stale} {
		if held := m.View().WakeWaiting; held != nil {
			t.Fatalf("%s still names wake %+v once its turn has run it, want none", m.View().Token, held)
		}
	}
	h.wantStarts(secondToken, 1)
	h.wantStarts(thirdToken, 1)
}

// Check c-nonblocking of dispatch://INFRA-976/spec, over a claim the gate parked above a process
// that still runs. Such a claim is handed no task while its launch waits, because that launch
// lets the process go at its turn (launchNow): a worker started on a task moments before its
// process is killed loses both the turn and the work, and the task it had begun is retired as
// served at a turn nothing finished (settle, retirePending). The task waits instead, exactly as
// a launching claim's does, and goes to the process the launch starts.
//
// The path here is a rollout of the plugin contract, which is where the window is widest: a bump
// makes every live claim stale, and the lane relaunches each of them through the paced gate
// (refreshPlugin, relaunchStale), which keeps the process it replaces until its turn. repoint's
// stale address and a pod round's replacement open the same window. The task is the workflow's
// own, named by the outbox row it comes from: an operator's task, which names no row, runs that
// launch where it arrives and is queued for the process the launch starts
// (runParkedLaunchNow, TestAnOperatorsDeliveryOverAParkedLaunchRunsThatLaunchNow).
//
// The negative control is the guard reverted (sendPending's launchWaits): the task is then handed
// to the process the launch replaces, which this test reads at the prompts.
func TestATaskDeliveredWhileALaunchWaitsItsTurnWaitsForTheProcessThatLaunchStarts(t *testing.T) {
	const next = "review the pull request"
	h := pacedHarness(t, wakeRate)
	h.reach(StateIdle)
	// The walk to idle delivers a phase task and works it, so one prompt is already sent.
	sent := len(h.prompts())
	h.m.deps.PluginContract = PodUpdateContract + 1

	h.must(StalePlugin{Claim: h.token, Trigger: "sweep"})

	replaced := h.locator()
	h.wantWaitingWake(WakePluginRefresh)
	if got := h.claim(); got.State != StateIdle || got.Locator == nil || *got.Locator != replaced {
		t.Fatalf("the claim whose relaunch waits is %s recording %+v, want %s recording the process it still runs",
			got.State, got.Locator, StateIdle)
	}

	h.must(RequestDeliver{Claim: h.token, Task: next, ID: "outbox:42", Row: 42, Generation: 7})

	h.wantPrompts(sent)
	if p := h.pending(); p.Task != next || !p.DeliveredAt.IsZero() || !p.ConfirmedAt.IsZero() {
		t.Fatalf("the task delivered while the launch waits is %+v, want %q queued unread: the process it would reach is the one this launch replaces",
			p, next)
	}

	h.advance(wakeInterval + wakePart)

	h.wantState(StateLaunching)
	if resume := h.wantCalls("Resume", 1)[0]; resume.Previous == nil || *resume.Previous != replaced {
		t.Fatalf("the launch at its turn replaced %+v, want the process the gate left running, %+v", resume.Previous, replaced)
	}
	if p := h.pending(); p.Task != next || !p.ConfirmedAt.IsZero() {
		t.Fatalf("the task after the launch's turn is %+v, want %q still waiting: no turn of it ever ran", p, next)
	}

	h.relaunched()

	// The stale process left no report the daemon took (a stale plugin's report is refused), so
	// its let-go at the launch's turn recorded its background work as unknown, and the task
	// carries that sentence in front of it (dispatch://INFRA-3276 R3).
	ended := h.claim().EndedWork
	if ended.Cause != endStalePlugin || !ended.Tells() {
		t.Fatalf("the launch's turn recorded %+v, want an untold end of the stale plugin's process", ended)
	}
	if got, want := h.wantPrompts(sent + 1)[sent], relaunchSentence(ended, true)+"\n\n"+next; got.Message != want {
		t.Fatalf("the prompt after the relaunch is %+v, want the task %q, to the process the launch started", got, want)
	}
}

// The other half of that race, for the turn the gate cannot see: a process parked over by a
// launch can take a turn on a task of its own account — a send already in flight when the wake
// parked, a question a restart armed, or, as here, a reconnecting shim replaying the start of a
// turn it already saw, which is the one start that names its delivery (turnStarted) — and a task
// confirmed by that turn is one settle retires as served the moment the launch writes the claim
// launching, though the turn was cut off by the launch itself (retirePending). So the launch's
// turn takes such a turn back before it lets the process go, exactly as replaceProcess does
// before the relaunch it makes (interrupted): the task goes back unconfirmed under a new id,
// marked interrupted, and the resumed agent is told to carry on from where the turn stopped.
//
// A prompt acknowledged before the park is not one of those turns any more: the park disarms the
// wait for it with the rest of the dead-or-replaced process's timers (waitOnMachine), so a bare
// start in that window is attributed to no delivery and nothing is confirmed for the launch to
// take back.
//
// The negative control is that take-back reverted (wakeNow's interrupted): the task is then gone
// from the claim at its turn, which this test reads where it asks for the pending task.
func TestATurnTheReplacedProcessConfirmedIsTakenBackAtTheLaunchsTurn(t *testing.T) {
	const task = "implement the plan"
	h := pacedHarness(t, wakeRate)
	h.reach(StateReady)
	h.must(RequestDeliver{Claim: h.token, Task: task})
	h.wantPrompts(1)
	sent := h.pending().ID

	h.observe(runtime.StaleAddress)
	h.must(StreamTurnStart{Claim: h.token, DeliveryID: sent})

	if got := h.claim(); got.State != StateWorking {
		t.Fatalf("the claim whose process took the task is %s, want %s while its launch waits", got.State, StateWorking)
	}
	if p := h.pending(); p.ConfirmedAt.IsZero() {
		t.Fatalf("the task is %+v, want it confirmed by the turn the replaced process started", p)
	}

	h.advance(wakeInterval + wakePart)

	h.wantState(StateLaunching)
	p := h.pending()
	if !p.ConfirmedAt.IsZero() || !p.Interrupted || p.ID == sent {
		t.Fatalf("the task at the launch's turn is %+v, want it taken back unconfirmed under a new id and marked interrupted: the launch cut its turn off",
			p)
	}
	if p.Task != task || p.DeliveredAt.IsZero() {
		t.Fatalf("the task taken back is %+v, want %q with the read mark it kept: its turn ran", p, task)
	}
	if stored, ok := h.store.delivery(h.token); !ok || stored.ID != p.ID || !stored.ConfirmedAt.IsZero() {
		t.Fatalf("the stored delivery is %+v (%v), want the task taken back: a restart must not read it as served", stored, ok)
	}
}

// A take-back the store refuses at that turn leaves the claim exactly as it stood, task
// included. The claim here is idle holding a task its turn confirmed, which is the window Oh My
// Pi's result has not closed yet: while the daemon waits for that result, no turn that ends is
// known to be this prompt's, so settle retires nothing (resultPending, turnOver). The launch's
// turn takes that confirmed task back (interrupted) and the store refuses the write, so the
// task is still confirmed under the id the store holds — and the wait for the result is still
// the claim's, because interrupted ends it with the write rather than before it. A claim left
// confirmed with no wait outstanding is one the next settlement retires as served, and that
// settlement runs with the very decision the write failed in (Handle, settle): the task would
// go while its worker was still on it, on the process this turn did not replace.
//
// The negative control is that ordering reverted (interrupted's emptying of Machine.outstanding,
// moved above the write): the settlement that follows the turn then retires the task, which this
// test reads where it asks the claim for it.
func TestATakeBackTheStoreRefusesAtTheTurnRetiresNoTask(t *testing.T) {
	const task = "implement the plan"
	h := pacedHarness(t, wakeRate)
	h.reach(StateReady)
	h.must(RequestDeliver{Claim: h.token, Task: task, ID: "outbox:7", Row: 7, Generation: 7})
	sent := h.pending().ID

	// The launch parks over the process the agent is on, and that process takes a turn on the
	// task it was already handed: the turn starts inside the wait and ends inside it, with Oh
	// My Pi's result for the prompt still to come.
	h.observe(runtime.StaleAddress)
	waiting := h.wantWaitingWake(WakeLaunch)
	h.must(StreamTurnStart{Claim: h.token, DeliveryID: sent})
	h.mustQuiet(StreamTurnEnd{Claim: h.token})

	h.wantState(StateIdle)
	if p := h.pending(); p.ID != sent || p.ConfirmedAt.IsZero() {
		t.Fatalf("the task after the turn ended is %+v, want %s still confirmed: the prompt's result decides whose turn that was", p, sent)
	}

	h.store.fail("PutDelivery", errBoom)
	h.advance(waiting.At.Sub(h.clock.Now()))

	h.wantStarts(h.token, 1)
	p := h.claim().Pending
	if p == nil {
		t.Fatal("the claim holds no task after the take-back its store refused, want the one its worker is on")
	}
	if p.ID != sent || p.Task != task || p.ConfirmedAt.IsZero() {
		t.Fatalf("the task after the refused take-back is %+v, want %s confirmed as the store holds it", p, sent)
	}
	if run := h.claim().ServingRun(); run != 7 {
		t.Fatalf("the claim serves run %d, want the task's 7", run)
	}
}

// A relaunch that same refused take-back abandons leaves no mark. A stale-plugin relaunch marks
// nothing where it is decided: the launch it raises writes PluginRelaunchFor as it starts the
// process that replaces the stale one (markPluginRelaunch, launchNow), so the mark waits in the
// wake while the pacing holds that launch. The turn that cannot take the confirmed turn back
// starts nothing — the process the claim records is kept, the wake is spent and nothing is left
// to run that launch — so no mark is written at all. A mark there would make the next
// registration of that very process the second stale one in a row and charge it toward failed
// for a relaunch that never ran (staleRegistration); with none, that registration is the first
// this claim has had relaunched, so it is relaunched for free.
//
// The negative control is the mark committed at the top of runWake, before its take-back
// (`m.holdPluginRelaunch(waiting.pluginMark); m.commitPluginRelaunch()` ahead of checkLaunch):
// the claim then names this daemon's contract for a relaunch whose take-back the store refused,
// and the re-registration takes the charged path, which this test reads at the mark and at the
// budgets.
func TestATakeBackTheStoreRefusesAtTheTurnLeavesNoMarkBehind(t *testing.T) {
	h := pacedHarness(t, wakeRate)
	h.reach(StateReady)

	// The agent acknowledges a task, the sweep finds the claim's plugin stale and raises the
	// relaunch, and that launch waits its turn over the process the agent is on. The turn of the
	// task starts and ends inside the wait, with Oh My Pi's result still to come, so the launch's
	// turn finds a confirmed task to take back. The daemon's contract moves between the task and
	// the sweep, as it does in life: a task handed to a claim already stale is held rather than
	// sent, since every `legion` call of that process is refused (sendPending's
	// staleRefusesClaim).
	h.must(RequestDeliver{Claim: h.token, Task: "implement the plan", ID: "outbox:7", Row: 7, Generation: 7})
	sent := h.pending().ID
	h.m.deps.PluginContract = 25
	h.m.deps.PluginRelaunchable = true
	h.must(StalePlugin{Claim: h.token, Trigger: "sweep"})
	waiting := h.wantWaitingWake(WakePluginRefresh)
	h.must(StreamTurnStart{Claim: h.token, DeliveryID: sent})
	h.mustQuiet(StreamTurnEnd{Claim: h.token})

	if got := h.claim(); got.State != StateIdle || got.PluginRelaunchFor != 0 {
		t.Fatalf("the claim whose stale-plugin relaunch waits is %s marked for %d, want %s marked for 0: its launch has not run",
			got.State, got.PluginRelaunchFor, StateIdle)
	}

	h.store.fail("PutDelivery", errBoom)
	h.advance(waiting.At.Sub(h.clock.Now()))
	h.store.fail("PutDelivery", nil)

	h.wantStarts(h.token, 1)
	if got := h.claim(); got.PluginRelaunchFor != 0 {
		t.Errorf("the claim is marked for %d after the take-back its store refused, want 0: the launch that mark names never ran",
			got.PluginRelaunchFor)
	}

	// The agent of the process that was never replaced registers again, on the contract it is
	// still running: the first stale registration this claim has had relaunched, so it is
	// relaunched for free and refused as every stale registration is.
	err := h.handle(RequestRegister{Claim: h.token, Generation: h.generation(), Session: session,
		SessionFile: sessionFile, CapabilityHash: []byte("capability"), PluginContract: 24})

	var refusal claim.Refusal
	if !errors.As(err, &refusal) || refusal != claim.StalePluginContract(24, 25) {
		t.Fatalf("the re-registration after the refused take-back = %v, want the stale-plugin refusal naming 24 and 25", err)
	}
	h.wantBudgets(Budgets{})

	// That relaunch waits its turn like the first, and marks the claim where it runs.
	again := h.wantWaitingWake(WakeLaunch)
	h.advance(again.At.Sub(h.clock.Now()))

	h.wantStarts(h.token, 2)
	h.wantBudgets(Budgets{})
	if got := h.claim(); got.PluginRelaunchFor != 25 {
		t.Errorf("the claim after the relaunch that registration raised is marked for %d, want 25", got.PluginRelaunchFor)
	}
}

// One death is charged once, however many reports of it arrive. A claim whose relaunch waits its
// turn still records the process it found dead, so a second report of that same incarnation
// reaches the judgement every report passes through — the runtime's own sweep makes one every
// interval — and before this guard that second report ran the whole death again: another launch
// failure charged, and the waiting relaunch replaced by a fresh token at the back of the queue.
// In a wave a claim with work outstanding then failed after two real deaths rather than at
// launch_failure_limit, and the claim behind it lost the turn the queue had already given it.
// The death itself is charged once wherever its report is judged, on a record of its own
// (died). The four other paths that report a process to that judgement — a closed connection,
// the boot interval, the probe interval and the registration deadline — have a test of their
// own below.
//
// The negative control is the guard reverted (judge's launchWaits): the budgets then read two
// launch failures against the one death, and the claim behind waits a turn longer, both of
// which this test reads.
func TestASecondReportOfTheOneDeathOverAWaitingRelaunchChargesNothing(t *testing.T) {
	h := pacedHarness(t, wakeRate)
	behind := h.machineFor(wakeClaim(secondToken, StateQueued))
	h.reach(StateWorking)
	dead := h.locator()

	h.observe(runtime.Gone)
	h.observe(runtime.Gone)
	h.mustPostTo(behind, RequestSpawn{Claim: secondToken})

	h.wantBudgets(Budgets{LaunchFailures: 1, Deaths: 1})
	if got := h.claim(); got.Locator == nil || *got.Locator != dead {
		t.Fatalf("the claim whose relaunch waits records %+v, want the process it found dead, %+v", got.Locator, dead)
	}
	h.wantStarts(h.token, 1)

	h.advance(wakeInterval + wakePart)

	h.wantState(StateLaunching)
	h.wantStarts(h.token, 2)
	h.wantWakeLine(h.token, "kind=launch", "waited=true", "waitedFor="+(wakeInterval+wakePart).String())

	h.clock.Advance(wakeInterval + wakePart)
	behind.Wait()

	h.wantStarts(secondToken, 1)
	h.wantWakeLine(secondToken, "waitedFor="+(2*(wakeInterval+wakePart)).String())
}

// The same death through the second path that reports one, and the order a restart wave makes:
// the sweep reports the process gone, and the connection it held closes behind it (closed,
// table.go). That path asks the runtime about the process before it judges anything, and while
// the launch waits it asks nothing: probe answers it where it stands (launchWaits), so no call
// is made and the one death stays charged once. The wake keeps the turn the queue gave it
// rather than going to the back with a fresh token.
//
// The negative control is probe's guard reverted (probe's launchWaits): the closed connection
// then probes the process, which this test reads at the runtime's probes. The budgets would not
// read it — judge's guard answers whatever that probe reports — so the probes are where the two
// guards are told apart.
func TestAClosedConnectionAfterTheSweepsDeathChargesNothingMore(t *testing.T) {
	h := pacedHarness(t, wakeRate)
	behind := h.machineFor(wakeClaim(secondToken, StateQueued))
	h.reach(StateWorking)
	dead := h.locator()

	h.observe(runtime.Gone)
	waiting := h.wantWaitingWake(WakeLaunch)
	h.mustPostTo(behind, RequestSpawn{Claim: secondToken})

	// The shim's connection closes behind the process the sweep found gone.
	h.must(StreamClosed{Claim: h.token})

	h.wantCalls("Probe", 0)
	h.wantBudgets(Budgets{LaunchFailures: 1, Deaths: 1})
	h.wantWakeDueAt(waiting)
	if got := h.claim(); got.Locator == nil || *got.Locator != dead {
		t.Fatalf("the claim whose relaunch waits records %+v, want the process it found dead, %+v", got.Locator, dead)
	}
	h.wantStarts(h.token, 1)

	h.advance(wakeInterval + wakePart)

	h.wantStarts(h.token, 2)
	h.clock.Advance(wakeInterval + wakePart)
	behind.Wait()
	h.wantStarts(secondToken, 1)
	h.wantWakeLine(secondToken, "waitedFor="+(2*(wakeInterval+wakePart)).String())
}

// A process that dies while it is booting is the common failure of a restart wave, and the park
// keeps that dead process recorded until the launch's turn (waitOnMachine). Its boot interval goes
// with the rest of that process's timers at the park, so nothing of it falls inside the wait:
// the probe a boot interval makes would be about a process whose fate the waiting relaunch has
// already decided, and the turn is what replaces it and arms the new process's own (armBoot).
// The test reads the timer gone for the whole of the wait and no probe made inside it.
//
// The negative control is the disarm reverted (waitOnMachine's timers): the boot interval is then
// armed over the dead process and fires inside the wait, which this test reads where it asks
// the machine for that timer. Nothing else of the test moves with that one revert — the probe
// such a timer makes is stopped by probe's own guard, and what a probe reported would be
// stopped by judge's — so the disarm is what keeps the timer from firing at all, and those two
// are what keep a timer that did fire from charging the one death a second time.
func TestTheBootIntervalOfADeadProcessIsNotFiredWhileItsRelaunchWaits(t *testing.T) {
	h := pacedHarness(t, wakeRate)
	h.reach(StateShimConnected)

	// The shim said hello and the pod then went: the boot interval is armed from the launch, so
	// what is left of it when the sweep reports the death is less than the wait the queue gives
	// the relaunch. The queue is what makes that wait: the burst the limiter saved over the boot
	// interval goes to a claim of the wave, so the relaunch waits a turn.
	h.advance(testBoot - wakeInterval)
	queueAhead(h, 1)
	h.observe(runtime.Gone)

	// A claim whose agent never reported ready holds no task, so its death charges the launch
	// alone and no death with work outstanding (chargeDeath).
	h.wantBudgets(Budgets{LaunchFailures: 1})
	waiting := h.wantWaitingWake(WakeLaunch)
	h.wantCalls("Probe", 0)
	if _, armed := h.m.timers[TimerBoot]; armed {
		t.Fatal("the boot interval of the dead process is armed, want the park to have disarmed it with the process's other timers")
	}

	// The process really is gone, so that is what the runtime answers anything that probes it.
	h.rt.ScriptProbe(fake.ProbeResult{Kind: runtime.Gone})
	h.advance(wakeInterval + wakePart/2)

	h.wantBudgets(Budgets{LaunchFailures: 1})
	h.wantCalls("Probe", 0)
	h.wantWakeDueAt(waiting)
	if _, armed := h.m.timers[TimerBoot]; armed {
		t.Fatal("the boot interval is armed inside the wait, want nothing of the dead process watching it until the turn")
	}

	h.advance(wakePart)

	h.wantState(StateLaunching)
	h.wantStarts(h.token, 2)
}

// The registration deadline is the other timer of a dead process the park takes: an agent that
// said hello and registered has that long to say it is ready, and a claim whose process dies in
// the middle of it is parked over the dead process with the deadline still to run. Fired inside
// the wait it would be a deadline over a process the waiting relaunch has already decided — it
// would read the death a second time and retire a process already gone — so the park disarms it
// with the boot interval, and the launch at the turn arms the new process's own
// (armRegistration). The test reads the timer gone for the whole of the wait and no probe made
// inside it.
//
// The negative control is the disarm reverted (waitOnMachine's timers): the deadline is then armed
// over the dead process and fires inside the wait, which this test reads where it asks the
// machine for that timer. Nothing else of the test moves with that one revert — the probe the
// deadline makes is stopped by probe's own guard, and what a probe reported would be stopped by
// judge's — so the disarm is what keeps the deadline from firing at all, and those two are what
// keep one that did fire from retiring a process already gone.
func TestTheRegistrationDeadlineOfADeadProcessIsNotFiredWhileItsRelaunchWaits(t *testing.T) {
	h := pacedHarness(t, wakeRate)
	h.reach(StateRegistered)

	// The agent registered and never said it was ready; its deadline has nearly run out when the
	// sweep finds the process gone, and a claim of the wave takes the burst the limiter saved
	// meanwhile, so the relaunch waits a turn.
	h.advance(deadline - wakeInterval)
	queueAhead(h, 1)
	h.observe(runtime.Gone)

	waiting := h.wantWaitingWake(WakeLaunch)
	h.wantBudgets(Budgets{LaunchFailures: 1})
	h.wantCalls("Probe", 0)
	if _, armed := h.m.timers[TimerRegistration]; armed {
		t.Fatal("the registration deadline of the dead process is armed, want the park to have disarmed it with the process's other timers")
	}

	// The process really is gone, so that is what the runtime answers anything that probes it.
	h.rt.ScriptProbe(fake.ProbeResult{Kind: runtime.Gone})
	h.advance(wakeInterval + wakePart/2)

	h.wantBudgets(Budgets{LaunchFailures: 1})
	h.wantCalls("Probe", 0)
	h.wantWakeDueAt(waiting)
	if _, armed := h.m.timers[TimerRegistration]; armed {
		t.Fatal("the registration deadline is armed inside the wait, want nothing of the dead process watching it until the turn")
	}
	if got := h.claim(); got.State == StateRetired {
		t.Fatal("the claim was retired by a deadline inside the wait, want the launch's turn to decide it")
	}

	h.advance(wakePart)

	h.wantState(StateLaunching)
	h.wantStarts(h.token, 2)
}

// The boot's replay of a recorded death (RecordedDeath) raises no second relaunch over a claim
// whose death the sweep already decided: at boot the runtime's first report can reach a machine
// before the replay does — a pod that is gone reads gone at once — and that report raised the
// relaunch the record names. A second launch raised over a waiting wake replaces it and takes a
// token of its own at the back of the queue (reserveWake), so the replay must find the launch
// already raised and decide nothing (relaunchRecordedDeath, launchMet).
//
// The negative control is that guard reverted: the replay then reserves again and the claim's
// wake moves to a later turn, which wantWakeDueAt reads.
func TestARecordedDeathWhoseReportCameFirstTakesNoSecondWake(t *testing.T) {
	h := pacedHarness(t, wakeRate)
	h.reach(StateReady)
	queueAhead(h, 1)
	h.observe(runtime.Gone)
	waiting := h.wantWaitingWake(WakeLaunch)
	h.wantBudgets(Budgets{LaunchFailures: 1})
	if !h.claim().DeathCharged {
		t.Fatal("the claim records no charge for the death the sweep decided, want DeathCharged: the boot's replay reads it")
	}

	h.must(RecordedDeath{Claim: h.token, Generation: h.claim().Generation})

	h.wantWakeDueAt(waiting)
	h.wantBudgets(Budgets{LaunchFailures: 1})
	h.wantStarts(h.token, 1)
}

// One death is charged one launch failure, however many daemons raise its relaunch. The
// relaunch a death raises waits in the pacing in memory, and a write the claim makes while it
// waits — the task a workflow start queues on it, here — stores the claim as the machine holds
// it. After a restart the death's relaunch is raised again, by the boot's replay of the record
// (RecordedDeath) or by the sweep's next report of the same death (died), and neither may charge
// the death a second launch failure: that walks a claim to the launch budget for a process that
// failed once, and fails it with no launch tried.
//
// The negative control is the charge made at every raise of the relaunch (relaunchAfterFailure
// without its deathLaunchFailureCharged guard): the restart reads the stored count with the first
// charge in it and adds a second.
func TestARestartChargesADeathWhoseRelaunchWaitedNoSecondLaunchFailure(t *testing.T) {
	for _, row := range []struct {
		name  string
		again func(h *harness, dead runtime.Locator)
	}{
		{"the boot's replay of the recorded death", func(h *harness, _ runtime.Locator) {
			h.must(RecordedDeath{Claim: h.token, Generation: h.claim().Generation})
		}},
		{"the sweep's next report of the death", func(h *harness, dead runtime.Locator) {
			h.must(RuntimeObservation{Observation: runtime.Observation{Locator: dead, Kind: runtime.Gone, At: h.clock.Now()}})
		}},
	} {
		t.Run(row.name, func(t *testing.T) {
			h := pacedHarness(t, wakeRate)
			h.reach(StateReady)
			queueAhead(h, 1)
			dead := h.locator()
			h.observe(runtime.Gone)
			h.wantWaitingWake(WakeLaunch)
			charged := h.claim().Budgets
			h.must(RequestDeliver{Claim: h.token, Task: "the phase's task", ID: "outbox:7", Row: 7})
			if stored := h.store.load(h.token).Budgets; stored != charged {
				t.Fatalf("the claim is stored with budgets %+v while its relaunch waits, want %+v: the task's write stores the claim as the machine holds it",
					stored, charged)
			}

			h.restart()
			// The restarted daemon's pacer is fresh, so a launch takes its bucket's one turn first
			// and the relaunch raised again waits, as it waited in the queue the old daemon held.
			queueAhead(h, 1)
			row.again(h, dead)

			h.wantWaitingWake(WakeLaunch)
			h.wantBudgets(charged)
		})
	}
}

// The boot's replay of a recorded death relaunches the claim in every live state a death can
// leave it stored in: the park over a dead process writes nothing of the claim, so it is restored
// in the state its process died in — shim_connected or registered for a role that died before it
// was ready, which is where most roles of a pod killed during its relaunch stand.
func TestTheBootsReplayRelaunchesARecordedDeathInEveryStateItCanBeStoredIn(t *testing.T) {
	for _, state := range []ClaimState{StateShimConnected, StateRegistered, StateReady, StateWorking} {
		t.Run(string(state), func(t *testing.T) {
			h := pacedHarness(t, wakeRate)
			h.reach(state)
			queueAhead(h, 1)
			h.observe(runtime.Gone)
			h.wantWaitingWake(WakeLaunch)
			h.restart()
			// The restarted daemon's pacer is fresh, so a launch takes its bucket's one turn first
			// and the replay's relaunch waits, as it waited in the queue the old daemon held.
			queueAhead(h, 1)
			if restored := h.claim(); restored.State != state || !restored.DeathCharged || restored.Locator == nil {
				t.Fatalf("the restored claim is %s, DeathCharged %v, recording %+v; want %s over its dead process with the death charged",
					restored.State, restored.DeathCharged, restored.Locator, state)
			}

			h.must(RecordedDeath{Claim: h.token, Generation: h.claim().Generation})

			h.wantWaitingWake(WakeLaunch)
		})
	}
}

// A report that finds the recorded process running, decided before the boot's replay of its
// death, leaves the replay nothing to relaunch: the report clears the charge (reportedProcess),
// and a replay that relaunched anyway would end a running worker's turn for a death the runtime
// has just said did not happen.
func TestTheBootsReplayOfADeathTheRuntimeSinceFoundRunningRelaunchesNothing(t *testing.T) {
	h := pacedHarness(t, wakeRate)
	h.reach(StateReady)
	queueAhead(h, 1)
	h.observe(runtime.Gone)
	h.restart()
	h.observe(runtime.Alive)
	charged := h.claim().Budgets

	h.must(RecordedDeath{Claim: h.token, Generation: h.claim().Generation})

	if held := h.m.View().WakeWaiting; held != nil {
		t.Fatalf("the claim waits on wake %+v, want none: the runtime found its process running", *held)
	}
	h.wantStarts(h.token, 1)
	h.wantBudgets(charged)
	h.wantState(StateReady)
}

// A suspension held over a restored dead claim keeps the boot's replay of the death from
// relaunching it: the claim reads working, its process unreported since the restart, so an
// operator's suspension is held for a turn that will not end, and the death's own report ends that
// hold as a suspension (died, endHeld). A replay that launched instead — at once, where the pacing
// does not hold it — would let the process go with the hold (letGo), and the claim would run where
// the operator suspended it, with no request left to suspend it again.
//
// The death's relaunch is refused before the restart, so the claim is stored working over its dead
// process with the death charged, which is what the replay reads (relaunchRecordedDeath).
func TestTheBootsReplayLeavesARecordedDeathWithAHeldSuspensionToItsReport(t *testing.T) {
	h := newHarness(t)
	h.reach(StateReady)
	h.must(RequestDeliver{Claim: testToken, Task: "the task"})
	h.must(StreamTurnStart{Claim: testToken})
	dead := h.locator()
	h.m.deps.Store = &unansweredCheckLaunchStore{memStore: h.store, failing: true}
	gone := RuntimeObservation{Observation: runtime.Observation{Locator: dead, Kind: runtime.Gone, At: h.clock.Now()}}
	if err := h.handle(gone); err == nil {
		t.Fatal("the relaunch the death raised was taken, want the lifecycle recheck's refusal of it")
	}
	h.restart()
	if err := h.handle(RequestSuspend{Claim: testToken, By: SuspendedByOperator}); err != nil && !errors.Is(err, ErrSuspendHeld) {
		t.Fatal(err)
	}
	if !h.claim().SuspensionHeld {
		t.Fatalf("the operator's suspension of the restored working claim is not held, state %s", h.state())
	}

	h.must(RecordedDeath{Claim: testToken, Generation: h.claim().Generation})

	h.wantStarts(testToken, 1)
	if !h.claim().SuspensionHeld {
		t.Fatal("the replay dropped the held suspension, want it kept for the death's report to end")
	}
	h.must(gone)
	h.wantState(StateSuspended)
	h.wantStarts(testToken, 1)
}

// The boot's replay names the generation it read, and a claim a launch has moved past it raises
// nothing, even where a death of that later process is charged and its relaunch was refused: that
// relaunch is the later death's, which its own report raises, and the death the replay names was
// relaunched already.
func TestTheBootsReplayOfAnEarlierGenerationRelaunchesNothing(t *testing.T) {
	h := newHarness(t)
	h.reach(StateReady)
	refusing := &unansweredCheckLaunchStore{memStore: h.store, failing: true}
	first := RuntimeObservation{Observation: runtime.Observation{Locator: h.locator(), Kind: runtime.Gone, At: h.clock.Now()}}
	h.m.deps.Store = refusing
	if err := h.handle(first); err == nil {
		t.Fatal("the relaunch the first death raised was taken, want the lifecycle recheck's refusal of it")
	}
	h.restart()
	read := h.claim().Generation
	// The sweep's report of the first death raises its relaunch, which runs at once.
	h.must(first)
	h.wantStarts(h.token, 2)
	// That process dies too, and the lifecycle refuses its relaunch, so the claim stands charged
	// over its dead process at the later generation with no launch raised.
	h.m.deps.Store = refusing
	if err := h.handle(RuntimeObservation{Observation: runtime.Observation{Locator: h.locator(), Kind: runtime.Gone, At: h.clock.Now()}}); err == nil {
		t.Fatal("the relaunch the second death raised was taken, want the lifecycle recheck's refusal of it")
	}
	h.m.deps.Store = h.store
	if c := h.claim(); c.Generation == read || !c.DeathCharged {
		t.Fatalf("the claim is at generation %d with DeathCharged %v, want past %d with the later death charged", c.Generation, c.DeathCharged, read)
	}

	h.must(RecordedDeath{Claim: h.token, Generation: read})

	h.wantStarts(h.token, 2)
}

// firstAhead joins n places in pacer's first queue, none bound to a machine: the places the boot's
// pass takes for the other charged deaths it relaunches, which wait in the first queue ahead of
// whatever joins it after them (WakeQueue, dispatch://INFRA-5682 R2).
func firstAhead(pacer *wakepace.Pacer, n int) {
	for range n {
		pacer.Join(wakepace.First)
	}
}

// A report of a recorded death that reaches the machine after the boot's pass placed that death's
// relaunch and before the pass's replay parks the relaunch at a place of its own, behind every
// place the pass took in the first queue. The replay moves that wake to the place the pass took
// for it (takeEarlierPlace), so a report that lands after the pass costs the relaunch no place in
// its queue, and the relaunch is charged no second launch failure and launches once, at that
// place's turn; the report's own place is given up. Before the place-based pacing this test also
// moved the clock between the replay's read of it and the machine's arm of the moved turn; the
// machine arms no turn any more, since the pacer that holds the place arms it, so that part of
// the premise is gone.
//
// The negative control is the replay deciding nothing over the waiting wake, as it does for a
// relaunch it finds parked at an earlier place: the wake stays at the report's later place.
func TestTheBootsReplayMovesARelaunchItsReportParkedLaterToTheReplaysPlace(t *testing.T) {
	h := pacedHarness(t, wakeRate)
	h.reach(StateReady)
	queueAhead(h, 1)
	dead := h.locator()
	h.observe(runtime.Gone)
	h.restart()
	pacer := h.deps.WakePace.Pacer
	// The first launch after the restart takes the fresh bucket's one turn, so the places after it
	// wait.
	queueAhead(h, 1)
	boot := pacer.Join(wakepace.First)
	firstAhead(pacer, 3)
	h.must(RuntimeObservation{Observation: runtime.Observation{Locator: dead, Kind: runtime.Gone, At: h.clock.Now()}})
	late := h.wantWaitingWake(WakeLaunch)
	turn := boot.Estimate()
	if !turn.Before(late.At) {
		t.Fatalf("the report's relaunch waits for %s, want a turn after %s: the queue ahead of it is too short", late.At, turn)
	}

	h.must(RecordedDeath{Claim: h.token, Generation: h.claim().Generation, Place: boot})

	h.wantWakeDueAt(WakeWaiting{Kind: WakeLaunch, At: turn})
	h.wantBudgets(Budgets{LaunchFailures: 1})
	h.advance(turn.Sub(h.clock.Now()))
	h.wantStarts(h.token, 2)
	if held := h.m.View().WakeWaiting; held != nil {
		t.Fatalf("the claim still waits on wake %+v after its turn, want none: the report's later place is given up, not run", *held)
	}
}

// The replay moves only a wake of the pacing's own, to a place the pacer lets out before that
// wake's own, or let out less than an interval ago (takeEarlierPlace); over any other relaunch the
// report raised, it decides nothing, and the relaunch waits where the report put it. A place behind
// the report's would move the relaunch back; one let out an interval or more ago would let it out
// at once, ahead of every place the boot's pass took after it; and a launch the pause's gate holds
// has no place to move, and moved would run while the project is paused. The carried place the
// replay does not take is given up (Machine.handle).
func TestTheBootsReplayMovesNoRelaunchOutsideItsRule(t *testing.T) {
	for _, row := range []struct {
		name   string
		paused bool
		// early is a carried place taken before the queue ahead of the report, which the pacer
		// lets out at its join an interval before the report; otherwise the carried place is
		// taken after the report, behind it.
		early bool
	}{
		{name: "a place behind the report's"},
		{name: "a place let out an interval or more ago", early: true},
		{name: "a launch the pause's gate holds", paused: true},
	} {
		t.Run(row.name, func(t *testing.T) {
			h := pacedHarness(t, wakeRate)
			h.reach(StateReady)
			queueAhead(h, 1)
			dead := h.locator()
			h.observe(runtime.Gone)
			flag := &pauseFlag{}
			stops := &stopTransaction{store: h.store}
			h.deps.Paused, h.deps.PauseStopped = flag.Paused, stops.PauseStopped
			h.restart()
			pacer := h.deps.WakePace.Pacer
			var carried *wakepace.Place
			if row.early {
				carried = pacer.Join(wakepace.First)
				h.advance(wakeInterval)
			}
			queueAhead(h, 1)
			firstAhead(pacer, 3)
			if row.paused {
				flag.set(7)
			}
			h.must(RuntimeObservation{Observation: runtime.Observation{Locator: dead, Kind: runtime.Gone, At: h.clock.Now()}})
			waiting := h.m.View().WakeWaiting
			if row.paused != (waiting == nil) {
				t.Fatalf("the report's relaunch publishes wake %+v with the project paused %v, want one only where no pause holds it", waiting, row.paused)
			}
			if carried == nil {
				carried = pacer.Join(wakepace.First)
			}

			h.must(RecordedDeath{Claim: h.token, Generation: h.claim().Generation, Place: carried})

			if got := h.m.View().WakeWaiting; (got == nil) != (waiting == nil) || got != nil && *got != *waiting {
				t.Fatalf("the claim names wake %+v after the replay, want the report's %+v: the replay moves nothing outside its rule", got, waiting)
			}
			if _, out := carried.Let(); !out && !carried.Estimate().IsZero() {
				t.Fatalf("the carried place still waits, due %s, want it given up by the replay that did not take it", carried.Estimate())
			}
			h.advance(2 * wakeInterval)
			h.wantStarts(h.token, 1)
		})
	}
}

// Nothing probes the process a waiting launch replaces, so no probe interval ever falls inside
// the wait. The probe interval was the one of the four timers that could still be armed there:
// the park disarms the others (waitOnMachine), and a closed connection whose probe the runtime
// could not answer arms this one again (probe), which would ask the runtime about a process whose
// fate the launch has already decided, every interval of a wait that is tens of minutes long in a
// wave. So the probe makes no call and arms nothing while the launch waits, and the report that
// does arrive — the sweep's own — is the one judge answers (launchWaits).
//
// The wait here is a queue of five turns, which is what a wave looks like from one claim: the
// probe interval would fall inside it, where at the head of an empty queue the turn would come
// first. The relaunch of a charged death waits in the pacing's first queue (WakeQueue, R2), so
// the places ahead of it are a wave of other deaths' relaunches, which wait there too.
//
// The negative control is the guard reverted (probe's launchWaits): the closed connection then
// probes the process, the runtime's error arms the interval, and the probe at that interval asks
// about the process again, which this test reads at the runtime's probes.
func TestTheProcessAWaitingLaunchReplacesIsNotProbedInsideTheWait(t *testing.T) {
	h := pacedHarness(t, wakeRate)
	h.reach(StateWorking)
	firstAhead(h.deps.WakePace.Pacer, 4)
	h.observe(runtime.Gone)
	h.wantWaitingWake(WakeLaunch)
	place := h.m.wake.place

	// The connection closes behind the process the sweep found gone. The runtime would answer
	// that it cannot say what became of the pod, which is the answer that arms the interval.
	h.rt.ScriptProbe(fake.ProbeResult{Err: errors.New("the node the pod ran on is unreachable")})
	h.must(StreamClosed{Claim: h.token})

	h.wantCalls("Probe", 0)
	if _, armed := h.m.timers[TimerProbe]; armed {
		t.Fatal("the closed connection armed the probe interval inside the wait, want nothing of the process the launch replaces")
	}

	h.advance(testProbe)

	h.wantCalls("Probe", 0)
	h.wantBudgets(Budgets{LaunchFailures: 1, Deaths: 1})
	// A turn of the wave ahead ran inside the probe interval, and its jitter moved the moment of
	// every place behind it, so the wake is read by its place: the same one, never a second place
	// at the back of the queue.
	if h.m.wake == nil || h.m.wake.place != place {
		t.Fatalf("the claim holds wake %+v, want the wake it held, at the same place: nothing it met took a second place", h.m.wake)
	}
	h.wantStarts(h.token, 1)

	h.advanceToTurn(h.m)

	h.wantState(StateLaunching)
	h.wantStarts(h.token, 2)
}

// queueAhead puts n claims of a wave in the queue, each taking the turn it is given, so that the
// next wake that joins the pacing's second queue waits n turns more than it would at the head of an
// empty queue. That is what a restart or a plugin wave does to one claim's wait, and it is what
// puts a timer of the process a launch waits over inside that wait.
func queueAhead(h *harness, n int) {
	h.t.Helper()
	for i := range n {
		h.mustPostTo(h.machineFor(wakeClaim(waveToken(i), StateQueued)), RequestSpawn{Claim: waveToken(i)})
	}
}

// advanceToTurn moves the clock until the wake m holds now runs, step by step to the moment the
// pacer estimates for its place, read afresh each step. An estimate counts one interval for each
// place ahead and none of the jitter their turns are still to draw (wakepace.Place.Estimate), so
// it is never later than the let-out and moves the clock no further than it, and by the last step
// the place is the head, whose estimate is its turn. A wake the run raises after it is left
// waiting.
func (h *harness) advanceToTurn(m *Machine) {
	h.t.Helper()
	m.mu.Lock()
	waiting := m.wake
	m.mu.Unlock()
	if waiting == nil || waiting.place == nil {
		h.t.Fatalf("%s holds no wake waiting in the pacing", m.View().Token)
	}
	for range 100 {
		m.mu.Lock()
		held, due := m.wake == waiting, waiting.due()
		m.mu.Unlock()
		if !held {
			return
		}
		h.clock.Advance(max(0, due.Sub(h.clock.Now())))
		m.Wait()
	}
	h.t.Fatalf("%s's wake did not run within a hundred turns of the pacing", m.View().Token)
}

// A launch rechecks the tree lifecycle at its turn, because the turn can come tens of minutes
// after the check that reserved it (checkLaunch, which lifecycle.go states of every launch). The
// gap is an operator's close: it reserves the tree's cleanup before it stops the tree's claims, so
// a wake that fires between the two would launch a process into a tree whose cleanup is reserved,
// and a resume AdmitClaim refused leaves a re-parked wake in the same place (reparkWake). The
// refusal goes where launchAfter's own goes: a reserved cleanup suspends the claim for the daemon,
// its session kept, for the tree's close to retire (relaunchRefused).
//
// The negative control is the recheck reverted (wakeNow's checkLaunch): the turn then starts a
// process in a tree whose cleanup is reserved, which this test reads at the runtime's starts.
func TestAWakeWhoseTreeCleanupWasReservedWhileItWaitedLaunchesNothing(t *testing.T) {
	h := pacedHarness(t, wakeRate)
	second := h.machineFor(wakeClaim(secondToken, StateSuspended))

	h.must(RequestSpawn{Claim: h.token})
	h.mustPostTo(second, RequestRuleResume{Claim: secondToken, Reason: "it owns its issue's phase"})
	if got := second.Claim(); got.State != StateLaunching || got.Locator != nil {
		t.Fatalf("the claim whose wake waits is %s recording %+v, want %s recording no process", got.State, got.Locator, StateLaunching)
	}
	second.deps.Store = &refusableCheckLaunchStore{memStore: h.store, refuse: true}

	h.clock.Advance(wakeInterval + wakePart)
	second.Wait()

	h.wantStarts(secondToken, 0)
	if got := second.Claim(); got.State != StateSuspended || got.SuspendedBy != SuspendedByDaemon {
		t.Fatalf("the claim whose tree cleanup was reserved while its wake waited is %s suspended by %q, want %s by %q: the close retires it",
			got.State, got.SuspendedBy, StateSuspended, SuspendedByDaemon)
	}
	if got := second.Claim(); got.Session == "" {
		t.Fatal("the suspended claim records no session, want the one the tree's close reaps")
	}
}

// unansweredCheckLaunchStore is a store whose lifecycle recheck fails while failing is set, with
// a failure that is not the tree's — the store did not answer — which is the refusal a launch's
// turn can meet over a process the claim still records and the one that clears by itself
// (relaunchRefused, which answers a reserved cleanup differently). A test sets it after the
// launch it means to refuse has parked, since every launch checks the lifecycle before the gate
// as well (launchAfter).
type unansweredCheckLaunchStore struct {
	*memStore
	failing bool
}

func (s *unansweredCheckLaunchStore) CheckLaunch(ctx context.Context, c Claim) error {
	if s.failing {
		return fmt.Errorf("check the launch of %s: the store did not answer", c.Token)
	}
	return s.memStore.CheckLaunch(ctx, c)
}

// A launch refused at its turn over a process the claim still records leaves that process
// watched. The park disarmed the boot interval and the registration deadline of the process the
// launch was to replace (waitOnMachine), the wake is spent by the time the recheck refuses, and the
// refusal keeps the claim exactly as it stands (runWake, relaunchRefused): without the timers
// armed again (watchAgain) a process still booting would have nothing left to retire it, and a
// pod whose agent never registers would sit in shim_connected for the rest of the tree's life.
// With them armed, the deadline retires it and relaunches on the claim's own launch budget,
// which is what an unpaced daemon's refusal left behind.
//
// The negative control is the arming reverted (runWake's watchAgain): the claim then stands
// shim_connected over the booting process with no timer armed for it, and past the deadline
// nothing has retired that process and nothing is charged, which this test reads at the timers
// and at the runtime's suspends.
func TestALaunchRefusedAtItsTurnLeavesItsBootingProcessWatched(t *testing.T) {
	h := pacedHarness(t, wakeRate)
	h.reach(StateShimConnected)
	booting := h.locator()
	store := &unansweredCheckLaunchStore{memStore: h.store}
	h.m.deps.Store = store

	// The runtime reports the process at another address, which relaunches it; the launch waits
	// its turn over the process it is to replace, and the park takes that process's timers.
	h.observe(runtime.StaleAddress)
	waiting := h.wantWaitingWake(WakeLaunch)
	for _, kind := range []TimerKind{TimerBoot, TimerRegistration} {
		if _, armed := h.m.timers[kind]; armed {
			t.Fatalf("the park left the %s timer of the process the launch replaces armed, want it disarmed", kind)
		}
	}

	store.failing = true
	h.advance(waiting.At.Sub(h.clock.Now()))

	h.wantState(StateShimConnected)
	h.wantStarts(h.token, 1)
	h.wantBudgets(Budgets{})
	if got := h.claim(); got.Locator == nil || *got.Locator != booting {
		t.Fatalf("the claim records %+v, want the booting process the refused launch kept, %+v", got.Locator, booting)
	}
	if held := h.m.View().WakeWaiting; held != nil {
		t.Fatalf("the claim names wake %+v, want none: the turn ran and its launch was refused", held)
	}
	for _, kind := range []TimerKind{TimerBoot, TimerRegistration} {
		if _, armed := h.m.timers[kind]; !armed {
			t.Fatalf("the %s timer of the kept process is not armed, want the refusal watching it again", kind)
		}
	}

	// The store answers again, and the agent of that process never registers: its deadline
	// retires the process and relaunches, which is the whole of what still watches the claim.
	store.failing = false
	h.advance(deadline)

	h.wantCalls("Suspend", 1)
	h.wantBudgets(Budgets{LaunchFailures: 1})
	h.wantStarts(h.token, 2)
}

// The third timer the same refusal hands back: the bound a prompt the agent acknowledged waits
// for its turn on (acked). The park takes it with the rest of the process's timers (waitOnMachine)
// because the turn would be cut off by the launch anyway, and a refusal at that turn keeps both
// the process and the prompt — so without the bound armed again (watchAgain) an agent that
// acknowledged a task and started no turn on it would leave that task pending for ever, where
// an unpaced daemon's refusal leaves it charged and waiting (noTurn, promptFailed).
//
// The negative control is the arming reverted (runWake's watchAgain): nothing then bounds the
// acknowledged prompt, so the task keeps its id past the wait and nothing is charged, which
// this test reads at the pending task and the budgets.
func TestALaunchRefusedAtItsTurnBindsTheTurnItsAcknowledgedPromptAwaits(t *testing.T) {
	h := pacedHarness(t, wakeRate)
	h.reach(StateReady)
	store := &unansweredCheckLaunchStore{memStore: h.store}
	h.m.deps.Store = store

	// The task is sent and the agent acknowledges it, which is what arms the bound; the sweep
	// then finds the claim's plugin stale and relaunches it, and that launch waits its turn
	// over the process the agent is on. The contract moves between the two, as it does in life:
	// a task handed to a claim already stale is held rather than sent, so no prompt of it would
	// be acknowledged and no bound armed (sendPending's staleRefusesClaim).
	h.must(RequestDeliver{Claim: h.token, Task: "implement the plan", Row: 7})
	acked := h.wantPrompts(1)[0].DeliveryID
	if _, awaiting := h.m.timers[TimerTurn]; !awaiting {
		t.Fatal("the acknowledged prompt waits for its turn on nothing, want the bound armed")
	}
	h.m.deps.PluginContract = 25
	h.m.deps.PluginRelaunchable = true

	h.must(StalePlugin{Claim: h.token, Trigger: "sweep"})
	waiting := h.wantWaitingWake(WakePluginRefresh)
	if _, awaiting := h.m.timers[TimerTurn]; awaiting {
		t.Fatal("the park left the turn bound of the process the launch replaces armed, want it disarmed")
	}

	store.failing = true
	h.advance(waiting.At.Sub(h.clock.Now()))

	h.wantState(StateReady)
	h.wantStarts(h.token, 1)
	if _, awaiting := h.m.timers[TimerTurn]; !awaiting {
		t.Fatal("the acknowledged prompt the refusal kept waits for its turn on nothing, want the bound armed again")
	}

	// No turn starts within it, so the task goes back to waiting and the prompt is charged.
	h.advance(testRPC)

	h.wantBudgets(Budgets{PromptFailures: 1})
	if p := h.pending(); p.ID == acked || p.DeliveredAt.IsZero() {
		t.Fatalf("the task is %+v, want it back under a new id with its read mark, past the bound of prompt %s", p, acked)
	}
}

// workingOverTheProcessItsRefusedRelaunchKept is the claim both tests below read: one working
// for a turn whose process the runtime found gone, whose relaunch the pacing parked, and whose
// turn the store could not answer the lifecycle recheck of (unansweredCheckLaunchStore). The
// refusal keeps the dead process and the wake is spent, so the claim stands stored working
// over a process nothing is replacing, and what the runtime last reported of that process is
// the one fact that tells it from a claim in a turn (Claim.ProcessGone, reportedProcess).
//
// The store answers again before it returns, so what each path below does to that fact is the
// path's own and not a second refusal's.
func workingOverTheProcessItsRefusedRelaunchKept(t *testing.T) (*harness, runtime.Locator) {
	t.Helper()
	h := pacedHarness(t, wakeRate)
	h.reach(StateWorking)
	dead := h.locator()
	store := &unansweredCheckLaunchStore{memStore: h.store}
	h.m.deps.Store = store

	h.observe(runtime.Gone)
	waiting := h.wantWaitingWake(WakeLaunch)
	store.failing = true
	h.advance(waiting.At.Sub(h.clock.Now()))
	store.failing = false

	h.wantState(StateWorking)
	if held := h.m.View().WakeWaiting; held != nil {
		t.Fatalf("the claim names wake %+v, want none: the turn ran and its launch was refused", held)
	}
	if got := h.claim(); got.Locator == nil || *got.Locator != dead || !got.ProcessGone {
		t.Fatalf("the refused claim records %+v with ProcessGone %v, want the dead process it kept, %+v, reported gone",
			got.Locator, got.ProcessGone, dead)
	}
	return h, dead
}

// The claim a refused relaunch leaves working over a dead process reads, in everything but one
// record, exactly as a claim in a turn reads: its state, the compaction it is not in, the
// suspension nothing holds over it and the wake it no longer has. The one record is what the
// runtime last reported of the process it records, kept where every verdict is judged
// (reportedProcess), so the refusal writes nothing for it. That record is the machine's own:
// a suspension reaching such a claim lands where it arrives on it (holdSuspension), while a
// recovery door, which a restart would leave with nothing, reads the process itself at the
// moment of the request (ReadProcess).
//
// The negative control is the record reverted (reportedProcess's gone verdict dropped): a
// suspension of such a claim is then held for a turn that will never end.
func TestARelaunchRefusedAtItsTurnLeavesTheClaimRecordingWhatBecameOfItsProcess(t *testing.T) {
	h, dead := workingOverTheProcessItsRefusedRelaunchKept(t)

	view := h.m.View()
	if !view.ProcessGone {
		t.Fatal("the refused claim reports nothing of its process, want the gone verdict that raised the relaunch")
	}
	if view.Compacting || view.SuspensionHeld || view.WakeWaiting != nil || view.State != StateWorking {
		t.Fatalf("the claim is %s reporting Compacting %v, a suspension held %v and wake %+v; want the four a claim in a turn reads",
			view.State, view.Compacting, view.SuspensionHeld, view.WakeWaiting)
	}
	if got := view.Locator; got == nil || *got != dead {
		t.Fatalf("the claim records %+v, want the dead process the refusal kept, %+v", got, dead)
	}
}

// Every path that changes what the runtime last reported of the process a refused relaunch
// left the claim over. The record is about one process, so it goes when that process goes
// (letGo) and it is written again by every report the machine judges of it: a verdict that
// found the process running clears it, and a runtime that could not answer leaves the last
// answer standing (judge, reportedProcess). A record that outlived any of them would refuse a
// claim "its process is gone" over a process that is running, or over one the claim no longer
// records at all.
//
// The negative control is each clearing dropped in turn: the row's claim then reports its
// process gone while the runtime has just found it alive, at a stale address, or replaced by
// the launch the row's turn ran.
func TestWhatTheRuntimeLastReportedOfTheKeptProcessGoesWithEveryPathThatChangesIt(t *testing.T) {
	for _, path := range []struct {
		name string
		// run takes the refused claim to the path's end, and want is what the claim reports of
		// its process there.
		run  func(t *testing.T, h *harness, dead runtime.Locator)
		want bool
	}{
		{"the relaunch the next report of the process raises", func(t *testing.T, h *harness, _ runtime.Locator) {
			// The sweep reports the dead process again, which raises the relaunch the refusal
			// left owing; its turn starts the process that replaces it (letGo, launchNow).
			h.observe(runtime.Gone)
			waiting := h.wantWaitingWake(WakeLaunch)
			h.advance(waiting.At.Sub(h.clock.Now()))
			h.relaunched()
		}, false},
		{"a report that finds the process alive after all", func(t *testing.T, h *harness, _ runtime.Locator) {
			h.observe(runtime.Alive)
		}, false},
		{"a report that finds it at a stale address", func(t *testing.T, h *harness, dead runtime.Locator) {
			// The process is running, holding an address a process launched now is not handed,
			// so the claim is relaunched over a live process and that launch waits its turn
			// (repoint, reserveWake). Nothing let the process go, so the record is the report's
			// own doing.
			h.observe(runtime.StaleAddress)
			h.wantWaitingWake(WakeLaunch)
			if got := h.claim().Locator; got == nil || *got != dead {
				t.Fatalf("the claim records %+v, want the process the repoint's launch replaces at its turn, %+v", got, dead)
			}
		}, false},
		{"a runtime that could not answer", func(t *testing.T, h *harness, _ runtime.Locator) {
			h.observe(runtime.Uncertain)
		}, true},
	} {
		t.Run(path.name, func(t *testing.T) {
			h, dead := workingOverTheProcessItsRefusedRelaunchKept(t)

			path.run(t, h, dead)

			if got := h.claim().ProcessGone; got != path.want {
				t.Fatalf("the claim reports ProcessGone %v, want %v", got, path.want)
			}
		})
	}
}

// A verdict the sweep gives while a launch waits its turn decides nothing, but it is still
// what the runtime last reported of the process the claim records: the guard reads the one
// and not the other (judge, reportedProcess). The window that turns on it is a park a stale
// address raised — that verdict found the process alive, so it cleared the record — over a
// process that then dies. If the park's own turn is refused, the claim is left stored working
// over a dead process, and this record is what the machine's own side tells it from a claim in
// a turn by: a suspension reaching it lands where it arrives rather than being held for a turn
// that will never end (Claim.ProcessGone, holdSuspension). The recovery doors read the process
// itself at the request (ReadProcess), so they do not turn on this record.
//
// The negative control is the record put back behind the guard (judge's launchWaits): the
// claim then reports its process running after a death the park dropped, and a suspension of
// it is held for a turn nothing is running until the next sweep reports the death again.
func TestADeathReportedWhileALaunchWaitsItsTurnIsRecordedForTheClaimItMayLeave(t *testing.T) {
	h := pacedHarness(t, wakeRate)
	h.reach(StateWorking)
	dead := h.locator()
	store := &unansweredCheckLaunchStore{memStore: h.store}
	h.m.deps.Store = store

	// The process is alive at a stale address, so its relaunch is raised over a live process
	// and parked, and the verdict clears the record (repoint, reportedProcess).
	h.observe(runtime.StaleAddress)
	waiting := h.wantWaitingWake(WakeLaunch)
	if h.claim().ProcessGone {
		t.Fatal("the claim reports its process gone after a verdict that found it alive at a stale address")
	}

	// The process dies under the park. Nothing is acted on — the launch's turn replaces that
	// process either way — and what the claim records of it is this verdict.
	h.observe(runtime.Gone)

	if !h.claim().ProcessGone {
		t.Fatal("the claim reports nothing of the process that died under the park, want the gone verdict recorded")
	}
	if got := h.m.View().WakeWaiting; got == nil || got.Kind != WakeLaunch {
		t.Fatalf("the claim's waiting wake is %+v, want the parked relaunch the death did not touch", got)
	}

	// The park's turn comes and the store cannot answer its lifecycle recheck, so the relaunch
	// is refused and the claim keeps the dead process with no launch coming for it (runWake,
	// relaunchRefused).
	store.failing = true
	h.advance(waiting.At.Sub(h.clock.Now()))
	store.failing = false

	h.wantState(StateWorking)
	if got := h.claim(); got.Locator == nil || *got.Locator != dead || !got.ProcessGone {
		t.Fatalf("the refused claim records %+v with ProcessGone %v, want the dead process it kept, %+v, reported gone",
			got.Locator, got.ProcessGone, dead)
	}
	if got := h.m.View().WakeWaiting; got != nil {
		t.Fatalf("the claim names wake %+v, want none: the turn ran and its launch was refused", got)
	}
}

// The other side of the same arming: a refusal met where no wake parked anything arms nothing.
// A timer is deleted as it fires (fence), so the boot interval of a process the runtime then
// reports gone is gone by the time the death's relaunch is refused (bootInterval, probe, died,
// relaunchAfterFailure). Arming it again there would probe a dead process at every boot interval
// for as long as the refusal lasts, each probe reaching the same refusal and charging nothing,
// where the claim's registration deadline is the watch that is left: it retires the process and
// relaunches it on the claim's own launch budget once the store answers again.
//
// The negative control is the arming moved to the refusal every launch shares
// (relaunchRefused's first branch): the boot interval is then armed over the dead process and
// fires again, which this test reads at the timer and at the runtime's probes.
func TestARefusalOutsideAWakeArmsNoTimerTheFenceHasFired(t *testing.T) {
	h := pacedHarness(t, wakeRate)
	h.reach(StateShimConnected)
	store := &unansweredCheckLaunchStore{memStore: h.store, failing: true}
	h.m.deps.Store = store

	// The pod went while the agent was booting, so that is what the runtime answers the probe
	// the boot interval makes, and the relaunch the death raises meets a store that cannot
	// answer its lifecycle check.
	h.rt.ScriptProbe(fake.ProbeResult{Kind: runtime.Gone}, fake.ProbeResult{Kind: runtime.Gone})
	h.advance(testBoot)

	h.wantCalls("Probe", 1)
	h.wantStarts(h.token, 1)
	h.wantBudgets(Budgets{})
	if _, armed := h.m.timers[TimerBoot]; armed {
		t.Error("the boot interval that fired into the refusal is armed again, want it left where the fence dropped it")
	}
	if _, armed := h.m.timers[TimerRegistration]; !armed {
		t.Fatal("the registration deadline is not armed, want the watch the refusal never took from the claim")
	}

	h.advance(testBoot)

	h.wantCalls("Probe", 1)
	h.wantBudgets(Budgets{})
	if _, armed := h.m.timers[TimerBoot]; armed {
		t.Fatal("the boot interval is armed a boot interval later, want nothing of the dead process probing it while the refusal lasts")
	}
}

// The other half of the same refusal: a stale-plugin relaunch the lifecycle recheck refuses at
// its turn marks nothing. PluginRelaunchFor says what contract the last relaunch that ran was
// made for, and a registration that still differs once such a relaunch has run is the second in
// a row, charged toward failed (relaunchStale, staleRegistration). The mark is written where
// the launch starts the process that replaces the stale one (launchNow), and a relaunch refused
// at its turn starts none and has nothing left to run it — the error goes back to whoever asked
// — so the claim is left marked exactly as the relaunch found it, which for this claim is not
// at all, and the old process registering afterwards is relaunched for free, as the first stale
// registration of any claim is.
//
// The negative control is the mark committed at the top of runWake, before its lifecycle
// recheck (`m.holdPluginRelaunch(waiting.pluginMark); m.commitPluginRelaunch()` ahead of
// checkLaunch): the claim then names this daemon's contract for a relaunch that started no
// process, which this test reads at the mark.
func TestAStalePluginRelaunchRefusedAtItsTurnLeavesNoMarkBehind(t *testing.T) {
	h := pacedHarness(t, wakeRate)
	h.reach(StateReady)
	h.m.deps.PluginContract = 25
	h.m.deps.PluginRelaunchable = true
	store := &unansweredCheckLaunchStore{memStore: h.store}
	h.m.deps.Store = store

	h.must(StalePlugin{Claim: h.token, Trigger: "sweep"})
	waiting := h.wantWaitingWake(WakePluginRefresh)
	if got := h.claim(); got.PluginRelaunchFor != 0 {
		t.Fatalf("the claim whose stale-plugin relaunch waits is marked for %d, want 0: its launch has not run", got.PluginRelaunchFor)
	}

	store.failing = true
	h.advance(waiting.At.Sub(h.clock.Now()))

	h.wantState(StateReady)
	h.wantStarts(h.token, 1)
	if got := h.claim(); got.PluginRelaunchFor != 0 {
		t.Fatalf("the claim is marked for %d after its relaunch was refused, want 0: that relaunch started no process", got.PluginRelaunchFor)
	}

	// The agent of the process that was never replaced registers again, on the contract it is
	// still running. It is the first stale registration this claim has had relaunched, so it is
	// relaunched and charged nothing, and refused as every stale registration is.
	store.failing = false
	err := h.handle(RequestRegister{Claim: h.token, Generation: h.generation(), Session: session,
		SessionFile: sessionFile, CapabilityHash: []byte("capability"), PluginContract: 24})

	var refusal claim.Refusal
	if !errors.As(err, &refusal) || refusal != claim.StalePluginContract(24, 25) {
		t.Fatalf("the re-registration after the refused relaunch = %v, want the stale-plugin refusal naming 24 and 25", err)
	}
	h.wantBudgets(Budgets{})

	// That relaunch is paced like any other, so it waits its turn over the process it replaces
	// and runs there, this time with nothing refusing it.
	again := h.wantWaitingWake(WakeLaunch)
	h.advance(again.At.Sub(h.clock.Now()))

	h.wantStarts(h.token, 2)
	h.wantBudgets(Budgets{})
	if got := h.claim(); got.PluginRelaunchFor != 25 {
		t.Fatalf("the claim after the relaunch that ran is marked for %d, want 25", got.PluginRelaunchFor)
	}
}

// The mark of a relaunch that did run is not one a later refusal touches. A claim relaunched
// onto this daemon's plugin is marked for its contract (relaunchStale), and a process that
// registers stale after that relaunch has run is the second in a row: it is charged and
// relaunched by the failure path, never relaunched for free again (staleRegistration,
// relaunchAfterFailure). That charged relaunch can itself be refused by a store that cannot
// answer the lifecycle check, and the refusal of it says nothing about the relaunch that ran:
// the mark stands, so the next stale registration is still the second in a row and is charged.
// Clearing it there would hand the claim a free relaunch at every refusal, which is the loop on
// a plugin no launch can move that the mark exists to stop.
//
// The negative control is a clear of the mark added to the refusal every launch shares
// (relaunchRefused's first branch): the third stale registration is then relaunched for free
// and the budgets read no launch failure, which this test reads at the mark and at the budgets.
func TestARefusedRelaunchOnTheChargedPathKeepsTheMarkOfTheRelaunchThatRan(t *testing.T) {
	h := pacedHarness(t, wakeRate)
	h.reach(StateReady)
	h.m.deps.PluginContract = 25
	h.m.deps.PluginRelaunchable = true
	store := &unansweredCheckLaunchStore{memStore: h.store}
	h.m.deps.Store = store

	// The first stale registration of this claim: relaunched for free, and marked for the
	// contract that relaunch is made for. Its turn replaces the process.
	h.must(StalePlugin{Claim: h.token, Trigger: "sweep"})
	waiting := h.wantWaitingWake(WakePluginRefresh)
	h.advance(waiting.At.Sub(h.clock.Now()))

	h.wantStarts(h.token, 2)
	h.wantBudgets(Budgets{})
	if got := h.claim(); got.PluginRelaunchFor != 25 {
		t.Fatalf("the claim after the relaunch that ran is marked for %d, want 25", got.PluginRelaunchFor)
	}

	// The process that relaunch started speaks the old contract too — the plugin it was put on
	// is itself behind this daemon — and registers while the store cannot answer the lifecycle
	// check, so the charged relaunch it asks for is refused.
	h.connect()
	store.failing = true
	staleRegister := RequestRegister{Claim: h.token, Generation: h.generation(), Session: session,
		SessionFile: sessionFile, CapabilityHash: []byte("capability"), PluginContract: 24}
	if err := h.handle(staleRegister); err == nil {
		t.Fatal("the registration whose charged relaunch the store could not answer = nil, want the refusal")
	}

	h.wantStarts(h.token, 2)
	h.wantBudgets(Budgets{})
	if got := h.claim(); got.PluginRelaunchFor != 25 {
		t.Errorf("the claim after the refused charged relaunch is marked for %d, want the 25 the relaunch that ran left: the refusal relaunched nothing",
			got.PluginRelaunchFor)
	}

	// The store answers again and the same process registers again, still on the old contract.
	// It is the second stale registration in a row of a relaunch that did run, so it is charged.
	store.failing = false
	err := h.handle(RequestRegister{Claim: h.token, Generation: h.generation(), Session: session,
		SessionFile: sessionFile, CapabilityHash: []byte("capability"), PluginContract: 24})

	var refusal claim.Refusal
	if !errors.As(err, &refusal) || refusal != claim.StalePluginContract(24, 25) {
		t.Fatalf("the registration after the store answered again = %v, want the stale-plugin refusal naming 24 and 25", err)
	}
	h.wantBudgets(Budgets{LaunchFailures: 1})
}

// The same mark over a claim that runs no process at all. A claim the charged path walked to
// failed carries the mark of the relaunch that put its process on this daemon's plugin, and the
// workflow's retry relaunches it from there (retry, revive). A retry the lifecycle check refuses
// starts nothing and leaves the claim failed, and the mark of the relaunch that did run is no
// more the refusal's to clear than it is over a claim that records a process: the next stale
// registration after the retry does go through must still be read as the second in a row
// (staleRegistration).
//
// The negative control is a clear of the mark added to the refusal every launch shares
// (relaunchRefused's first branch): the failed claim is then left marked for nothing, which
// this test reads at the mark.
func TestARefusedRetryOfAProcesslessClaimKeepsItsPluginMark(t *testing.T) {
	h := pacedHarness(t, wakeRate)
	failed := wakeClaim(secondToken, StateFailed)
	failed.Failure = "launch failures ran out"
	failed.PluginRelaunchFor = h.deps.PluginContract
	retried := h.machineFor(failed)
	retried.deps.Store = &unansweredCheckLaunchStore{memStore: h.store, failing: true}

	if err := h.postTo(retried, RequestRetry{Claim: secondToken}); err == nil {
		t.Fatal("the retry whose lifecycle check the store could not answer = nil, want the refusal")
	}

	h.wantStarts(secondToken, 0)
	if got := retried.Claim(); got.PluginRelaunchFor != h.deps.PluginContract {
		t.Fatalf("the failed claim after its refused retry is marked for %d, want the %d its last relaunch left: the retry relaunched nothing",
			got.PluginRelaunchFor, h.deps.PluginContract)
	}
}

// Check c-spread of dispatch://INFRA-976/spec names two wakes that never wait, and one of them is
// the wake an operator asks for through the daemon's API. Its deliver route is one of those asks
// (api.operator's deliver, which sends a task with no row id): a person is waiting on the task
// they just gave a claim, as they are on the resume and the retry the same route sends. So an
// operator's task launches the claim where it arrives and takes nothing from the rate — whether
// the claim is suspended, or parked by a wake of the daemon's own that the request drops
// (dropsWaitingWake) — and the queue behind it takes the turn the dropped wake's place would have
// taken, where before the place-based pacing that token stayed spent and the queue kept its
// later turns.
//
// The negative control is the exemption reverted (deliverResuming's revive and dropsWaitingWake):
// both claims then wait for a turn of the queue, which this test reads at the runtime's starts.
func TestAnOperatorsDeliveryNeverWaitsForATurn(t *testing.T) {
	const task = "look at the production check"
	h := pacedHarness(t, wakeRate)
	suspended := h.machineFor(wakeClaim(secondToken, StateSuspended))
	parked := h.machineFor(wakeClaim(thirdToken, StateSuspended))
	behind := h.machineFor(wakeClaim(waveToken(0), StateQueued))

	h.must(RequestSpawn{Claim: h.token})
	h.mustPostTo(parked, RequestRuleResume{Claim: thirdToken, Reason: "it owns its issue's phase"})

	h.mustPostTo(suspended, RequestDeliver{Claim: secondToken, Task: task})
	h.mustPostTo(parked, RequestDeliver{Claim: thirdToken, Task: task})

	for _, token := range []claim.Token{secondToken, thirdToken} {
		h.wantStarts(token, 1)
		h.wantWakeLine(token, "kind=launch", "waited=false", "paced=false")
	}
	for _, m := range []*Machine{suspended, parked} {
		got := m.Claim()
		if got.State != StateLaunching || got.Pending == nil || got.Pending.Task != task {
			t.Fatalf("the claim the operator's task reached is %s holding %+v, want %s holding that task: it launches where the task arrives",
				got.State, got.Pending, StateLaunching)
		}
		if held := m.View().WakeWaiting; held != nil {
			t.Fatalf("%s names wake %+v, want none: an operator's task waits for no turn", got.Token, held)
		}
	}

	// The queue behind them is untouched by the deliveries' launches: the burst let one wake out,
	// and the rule's resume took the place behind it, which its delivery then gave up, so the
	// claim raised after the two deliveries takes the turn that place would have taken.
	h.mustPostTo(behind, RequestSpawn{Claim: waveToken(0)})
	h.clock.Advance(2 * (wakeInterval + wakePart))
	behind.Wait()

	h.wantStarts(waveToken(0), 1)
	h.wantWakeLine(waveToken(0), "kind=launch", "waitedFor="+(wakeInterval+wakePart).String())
}

// The other park an operator's task can reach: a claim that is ready with a launch of the
// daemon's own parked over the process it still runs — a stale address here, and a stale-plugin
// relaunch or an answered plugin round in the same place. Two things are owed at once. A person
// is waiting on the task, so it may not wait out a paced turn tens of minutes away in a wave,
// which R1 forbids; and the task may not reach the process that launch is about to let go, since
// the launch would cut the turn it had just begun and settle would retire it as served
// (sendPending's launchWaits, retirePending). Both hold when the task runs the parked launch
// where it arrives, unpaced and by that launch's own steps, and is queued for the process the
// launch starts (runParkedLaunchNow): the claim is left where an unpaced daemon would have left
// it, and the task goes at that process's ready.
//
// The budget is spent before the park, so a turn of its own would be a wake away, and the launch
// run here takes no turn of the pacing: its place is given up, and the claim behind takes the turn
// that place would have taken, where before the place-based pacing it kept its own later turn.
//
// The negative control is the launch dropped where it is run (dropWakeFor widened to a claim
// that records a process, with no run in its place): the task is then read by the process the
// launch was to replace, which this test reads at the prompts, and nothing replaces it at all.
func TestAnOperatorsDeliveryOverAParkedLaunchRunsThatLaunchNow(t *testing.T) {
	const task = "look at the production check"
	h := pacedHarness(t, wakeRate)
	behind := h.machineFor(wakeClaim(waveToken(0), StateQueued))
	h.reach(StateReady)
	replaced := h.locator()

	h.observe(runtime.StaleAddress)
	h.wantWaitingWake(WakeLaunch)
	h.mustPostTo(behind, RequestSpawn{Claim: waveToken(0)})
	if got := h.claim(); got.State != StateReady || got.Locator == nil {
		t.Fatalf("the claim whose relaunch waits is %s recording %+v, want %s recording the process it still runs",
			got.State, got.Locator, StateReady)
	}

	// The task arrives part of the way into the wait, as a person's does.
	h.advance(wakePart)
	h.must(RequestDeliver{Claim: h.token, Task: task})

	h.wantPrompts(0)
	h.wantState(StateLaunching)
	h.wantStarts(h.token, 2)
	if resume := h.wantCalls("Resume", 1)[0]; resume.Previous == nil || *resume.Previous != replaced {
		t.Fatalf("the launch the operator's task ran replaced %+v, want the process the gate left running, %+v",
			resume.Previous, replaced)
	}
	if held := h.m.View().WakeWaiting; held != nil {
		t.Fatalf("the claim names wake %+v, want none: an operator's task waits for no turn", held)
	}
	if p := h.pending(); p.Task != task || !p.DeliveredAt.IsZero() {
		t.Fatalf("the task is %+v, want %q queued unread: it goes to the process this launch starts", p, task)
	}
	h.wantWakeLine(h.token, "kind=launch", "waited=true", "waitedFor="+wakePart.String(), "paced=false")

	h.relaunched()

	sent := h.wantPrompts(1)
	if sent[0].Message != task {
		t.Fatalf("the prompts are %+v, want the operator's task at the process the launch started", sent)
	}

	// The launch took no turn of the pacing, so the claim behind takes the turn its place would
	// have taken.
	h.clock.Advance(2 * (wakeInterval + wakePart))
	behind.Wait()

	h.wantStarts(waveToken(0), 1)
	h.wantWakeLine(waveToken(0), "kind=launch", "waitedFor="+(wakeInterval+wakePart).String())
}

// The same park over a process that is already dead, met by a task the claim refuses. The claim
// is working with a task the death took back, so the operator's own task is answered "a delivery
// is already pending" (queue): a claim that already holds a delivery is the whole of that
// refusal for a task sent with no id and no outbox row, which is what the operator's deliver
// route sends. Nothing runs for a request the claim answers with nothing, so the parked launch
// is left where it waits (runParkedLaunchNow) and the claim is left where the death alone left
// it — working, recording the dead process, with the relaunch due at the moment the queue gave
// it.
//
// Leaving it parked loses nothing. The wake is what holds that process's whole fate, and while
// it waits every report of the process is answered: the sweep's observation at judge's guard,
// and the four timer and closed-connection paths at probe's, so the one death stays charged
// once. The turn relaunches, and the task the claim is still holding goes to the process that
// launch starts.
//
// The negative control is the refusal test reverted (runParkedLaunchNow's pending delivery): the
// launch then runs for a task the row refuses, replacing a live claim's process unpaced for a
// request that was answered with nothing, which this test reads at the state and the runtime's
// starts.
func TestAnOperatorsDeliveryTheClaimRefusesRunsNoParkedRelaunch(t *testing.T) {
	h := pacedHarness(t, wakeRate)
	h.reach(StateWorking)
	dead := h.locator()

	h.observe(runtime.Gone)
	waiting := h.wantWaitingWake(WakeLaunch)
	h.wantBudgets(Budgets{LaunchFailures: 1, Deaths: 1})
	took := h.pending()

	err := h.handle(RequestDeliver{Claim: h.token, Task: "look at the production check"})

	if !errors.Is(err, ErrDeliveryPending) {
		t.Fatalf("the operator's task over a claim already holding one = %v, want %v", err, ErrDeliveryPending)
	}
	h.wantState(StateWorking)
	h.wantStarts(h.token, 1)
	h.wantWakeDueAt(waiting)
	h.wantBudgets(Budgets{LaunchFailures: 1, Deaths: 1})
	if got := h.claim(); got.Locator == nil || *got.Locator != dead {
		t.Fatalf("the claim records %+v, want the process it found dead, %+v: a refused task replaces nothing", got.Locator, dead)
	}
	if p := h.pending(); p.ID != took.ID || p.Task != took.Task {
		t.Fatalf("the pending task is %+v, want the one the death took back, %+v: the refused task queued nothing", p, took)
	}

	// The sweep's next pass reports the same death again, and the wake still waiting over that
	// process is what answers it: one death, charged once.
	h.must(RuntimeObservation{Observation: runtime.Observation{Locator: dead, Kind: runtime.Gone, At: h.clock.Now()}})

	h.wantBudgets(Budgets{LaunchFailures: 1, Deaths: 1})
	h.wantStarts(h.token, 1)
	h.wantWakeDueAt(waiting)

	h.advance(waiting.At.Sub(h.clock.Now()))

	h.wantState(StateLaunching)
	h.wantStarts(h.token, 2)
	h.wantBudgets(Budgets{LaunchFailures: 1, Deaths: 1})
}

// The same park, over a claim that owes the task a provider error took back. Nothing works that
// task, the ladder's next step can be ten minutes away and a run of errors has no end of its
// own, so a newer task does not wait behind it: the owed task is retired and the newer one takes
// its place (replaceable, queue, dispatch://INFRA-956 R2). A task the claim takes this way is a
// task a person is waiting on, exactly as one it takes over no delivery at all, so the launch
// parked above the process that task would reach runs where it arrives rather than at a paced
// turn tens of minutes away in a wave (runParkedLaunchNow).
//
// The owed task is replaced before that launch runs, because the launch takes the ladder's wait
// with the claim's timers (letGo), and that wait is the whole of what makes the owed task
// replaceable: queue, reading the claim the launch leaves, would find a task no newer one may
// replace and answer the operator "a delivery is already pending", having just replaced a live
// process for a request that was answered with nothing.
//
// The negative control is the guard reverted (runParkedLaunchNow's pending delivery): the
// operator's task then replaces the owed one and waits out the paced turn, which this test
// reads at the state and the runtime's starts.
func TestAnOperatorsDeliveryReplacingTheLaddersTaskRunsTheParkedLaunchNow(t *testing.T) {
	const task = "look at the production check"
	h := pacedHarness(t, wakeRate)
	h.reach(StateWorking)
	replaced := h.locator()

	h.errorTurn(StreamPromptResult{Error: "overloaded_error", HTTPStatus: 529})
	// The session reports at the turn's end that nothing of its own runs, as Oh My Pi's does, so
	// the replacement below ends no work and the operator's task goes as it was given (recordEnd).
	h.reportActivity()
	owed := h.pending()
	if !h.m.replaceable(&owed) {
		t.Fatalf("the task the provider error took back is %+v, want one a newer task replaces: this test needs the ladder's wait", owed)
	}

	h.observe(runtime.StaleAddress)
	h.wantWaitingWake(WakeLaunch)

	// The task arrives part of the way into the wait, as a person's does.
	h.advance(wakePart)
	h.must(RequestDeliver{Claim: h.token, Task: task})

	h.wantState(StateLaunching)
	h.wantStarts(h.token, 2)
	if resume := h.wantCalls("Resume", 1)[0]; resume.Previous == nil || *resume.Previous != replaced {
		t.Fatalf("the launch the operator's task ran replaced %+v, want the process the gate left running, %+v",
			resume.Previous, replaced)
	}
	if held := h.m.View().WakeWaiting; held != nil {
		t.Fatalf("the claim names wake %+v, want none: an operator's task waits for no turn", held)
	}
	if p := h.pending(); p.Task != task || p.ID == owed.ID || p.ProviderErrorRetries != 0 {
		t.Fatalf("the task is %+v, want the operator's %q queued in place of the owed one, with a ladder of its own", p, task)
	}
	if _, armed := h.m.timers[TimerPromptRetry]; armed {
		t.Error("the ladder's wait is still armed for a task the claim no longer holds")
	}
	h.wantWakeLine(h.token, "kind=launch", "waited=true", "waitedFor="+wakePart.String(), "paced=false")

	// Only the owed task was ever prompted; the operator's goes at the ready of the process this
	// launch started.
	h.wantPrompts(1)
	h.relaunched()

	sent := h.wantPrompts(2)
	if sent[1].Message != task {
		t.Fatalf("the prompts are %+v, want the operator's task at the process the launch started", sent)
	}
}

// The same park over a dead process, reached by a claim that is ready and holds no task: the
// task the operator gives it is queued for the process the relaunch starts rather than sent to
// the connection of the process that died, which would read nothing and confirm nothing. The
// death is charged once here too, and the claim's second launch failure is the one the sweep's
// repeat of that death would have charged.
//
// The negative control is the launch dropped where it is run (dropWakeFor widened to a claim
// that records a process, with no run in its place): the task is then handed to the dead
// process's connection, which this test reads at the prompts, and the sweep's next report of
// that same death charges a second launch failure.
func TestAnOperatorsDeliveryOverAParkedRelaunchNeverReachesTheDeadProcess(t *testing.T) {
	const task = "look at the production check"
	h := pacedHarness(t, wakeRate)
	h.reach(StateReady)
	dead := h.locator()

	h.observe(runtime.Gone)
	h.wantWaitingWake(WakeLaunch)
	h.wantBudgets(Budgets{LaunchFailures: 1})

	h.must(RequestDeliver{Claim: h.token, Task: task})

	h.wantPrompts(0)
	h.wantState(StateLaunching)
	h.wantStarts(h.token, 2)
	if p := h.pending(); p.Task != task || !p.DeliveredAt.IsZero() {
		t.Fatalf("the task is %+v, want %q queued unread: the process it would have reached is dead", p, task)
	}

	h.must(RuntimeObservation{Observation: runtime.Observation{Locator: dead, Kind: runtime.Gone, At: h.clock.Now()}})

	h.wantBudgets(Budgets{LaunchFailures: 1})

	h.relaunched()

	sent := h.wantPrompts(1)
	if sent[0].Message != task {
		t.Fatalf("the prompts are %+v, want the operator's task at the process the relaunch started", sent)
	}
}

// The park over a process that is still booting, which the launch at its turn would retire: the
// park disarms that process's boot interval and registration deadline (waitOnMachine), so nothing
// but the launch retires it. Running the launch where the operator's task arrives arms the new
// process's own timers (launchTries, armBoot), and the claim goes on being watched: the agent that
// never registers has its deadline, and the deadline retires its process and relaunches.
//
// The negative control is the launch dropped where it is run (dropWakeFor widened to a claim
// that records a process, with no run in its place): the claim then stands shim_connected over
// a booting process with no timer armed for it and nothing charged, past the deadline and four
// boot intervals, which this test reads at the state and the runtime's starts.
func TestAnOperatorsDeliveryOverAParkedLaunchArmsTheNextProcessesTimers(t *testing.T) {
	const task = "look at the production check"
	h := pacedHarness(t, wakeRate)
	h.reach(StateShimConnected)
	booting := h.locator()

	h.observe(runtime.StaleAddress)
	h.wantWaitingWake(WakeLaunch)
	for _, kind := range []TimerKind{TimerBoot, TimerRegistration} {
		if _, armed := h.m.timers[kind]; armed {
			t.Fatalf("the park left the %s timer of the process the launch replaces armed, want it disarmed", kind)
		}
	}

	h.must(RequestDeliver{Claim: h.token, Task: task})

	h.wantState(StateLaunching)
	h.wantStarts(h.token, 2)
	h.wantCalls("Spawn", 2)
	if got := h.claim(); got.Locator == nil || *got.Locator == booting {
		t.Fatalf("the claim records %+v, want a process of its own rather than the booting one the launch let go, %+v",
			got.Locator, booting)
	}
	for _, kind := range []TimerKind{TimerBoot, TimerRegistration} {
		if _, armed := h.m.timers[kind]; !armed {
			t.Fatalf("the %s timer of the process the launch started is not armed, want the launch watching it", kind)
		}
	}

	// The agent of that process never registers either: its deadline retires it and relaunches,
	// where a claim left parked over a process nothing watches would stand there for ever.
	h.advance(deadline)

	h.wantBudgets(Budgets{LaunchFailures: 1})
	h.wantStarts(h.token, 3)
}

// A claim holding a suspension keeps both the hold and the wake. The turn of such a claim ends
// the suspension rather than launching (wakeNow, endHeld), which is not what a task asks for,
// and the suspension is what decides the process either way: it stops it, and the claim's next
// resume launches onto a process the task goes to. So the task is taken where it arrives, queued
// and held exactly as a held claim's task is (sendPending), and the launch keeps its turn.
//
// The negative control is the hold test reverted (runParkedLaunchNow's held): the launch is then
// run inside the hold, which relaunches the claim and drops with the process the suspension the
// operator is waiting on (letGo), where this test reads the claim still working.
func TestAnOperatorsDeliveryOverAHeldSuspensionLeavesTheLaunchParked(t *testing.T) {
	const task = "look at the production check"
	h := pacedHarness(t, wakeRate)
	h.reach(StateReady)
	// A turn of the agent's own, on no task of the claim's: the claim is working with its
	// delivery slot free, which is the one working claim an operator's task is queued on.
	h.must(StreamTurnStart{Claim: h.token})

	h.observe(runtime.StaleAddress)
	waiting := h.wantWaitingWake(WakeLaunch)
	if err := h.handle(RequestSuspend{Claim: h.token, Reason: "its issue left the workflow", By: SuspendedByDaemon}); !suspensionHeld(err) {
		t.Fatalf("the suspend of a claim in a turn answered %v, want the hold for the turn's end", err)
	}

	h.must(RequestDeliver{Claim: h.token, Task: task})

	h.wantState(StateWorking)
	h.wantStarts(h.token, 1)
	h.wantWakeDueAt(waiting)
	if got := h.claim(); !got.SuspensionHeld {
		t.Fatal("the claim holds no suspension, want the one it was handed: an operator's task does not end it")
	}
	if p := h.pending(); p.Task != task || !p.DeliveredAt.IsZero() {
		t.Fatalf("the task is %+v, want %q queued unread: a claim holding a suspension is handed nothing", p, task)
	}
}

// A request the table refuses or ignores runs no launch. The claim here is parked over a process
// it records and is then put in the one live state whose deliver row is an ignore, which no
// decision of this package reaches with a process recorded (the table's launch_uncertain row);
// it is set here because the rule is the table's answer rather than the state, and a row that
// becomes an ignore later must not start a launch either. The launch keeps its turn, and the
// operator is answered the ignore's own refusal.
//
// The negative control is the row test reverted (runParkedLaunchNow's table lookup): the launch
// then runs for a request the table ignores, and the row of the state that launch leaves queues
// the task, so the request is answered with no refusal at all, which this test reads at the
// answer.
func TestADeliveryTheTableIgnoresRunsNoParkedLaunch(t *testing.T) {
	h := pacedHarness(t, wakeRate)
	h.reach(StateReady)

	h.observe(runtime.StaleAddress)
	waiting := h.wantWaitingWake(WakeLaunch)
	h.m.claim.State = StateLaunchUncertain

	err := h.handle(RequestDeliver{Claim: h.token, Task: "look at the production check"})

	var refusal *RefusedError
	if !errors.As(err, &refusal) || refusal.State != StateLaunchUncertain {
		t.Fatalf("the delivery the table ignores = %v, want the refusal of %s", err, StateLaunchUncertain)
	}
	h.wantStarts(h.token, 1)
	h.wantWakeDueAt(waiting)
}

// A registration of the process a stale-plugin relaunch waits over raises nothing and is
// charged nothing. The mark a relaunch leaves (PluginRelaunchFor) names the contract it was
// made for, written where its launch starts the replacement (launchNow), and a registration
// that still differs once such a relaunch has run is the second in a row and is charged toward
// failed (staleRegistration). The pacing puts a wait between the decision and the launch, and a
// process that reconnects inside that wait registers again on the contract it is still running:
// the claim carries no mark yet, so what the guard stops is a second relaunch over the one
// already waiting, which would replace its wake and take a second token for the same launch.
// The registration is refused all the same, as every stale one is, and the turn replaces the
// process and marks the claim.
//
// The negative control is the guard reverted (staleRegistration's launchWaits): the
// re-registration then raises a relaunch of its own, which replaces the wake this claim holds
// with one due a whole interval later and takes a second token for the launch that wake was
// already going to make, which this test reads at the wake the claim still holds.
func TestAReRegistrationInsideAStalePluginRelaunchsWaitIsChargedNothing(t *testing.T) {
	h := pacedHarness(t, wakeRate)
	h.reach(StateReady)
	h.m.deps.PluginContract = 25
	h.m.deps.PluginRelaunchable = true

	h.must(StalePlugin{Claim: h.token, Trigger: "sweep"})

	waiting := h.wantWaitingWake(WakePluginRefresh)
	if got := h.claim(); got.State != StateReady || got.PluginRelaunchFor != 0 {
		t.Fatalf("the claim whose stale-plugin relaunch waits is %s marked for %d, want %s marked for 0: its launch has not run",
			got.State, got.PluginRelaunchFor, StateReady)
	}

	// The shim reconnects inside the wait and the agent registers again, on the plugin contract
	// the process it is still running speaks.
	err := h.handle(RequestRegister{Claim: h.token, Generation: h.generation(), Session: session,
		SessionFile: sessionFile, CapabilityHash: []byte("capability"), PluginContract: 24})

	var refusal claim.Refusal
	if !errors.As(err, &refusal) || refusal != claim.StalePluginContract(24, 25) {
		t.Fatalf("the re-registration inside the wait = %v, want the stale-plugin refusal naming 24 and 25", err)
	}
	h.wantBudgets(Budgets{})
	h.wantStarts(h.token, 1)
	h.wantWakeDueAt(waiting)

	h.advance(waiting.At.Sub(h.clock.Now()))

	h.wantState(StateLaunching)
	h.wantStarts(h.token, 2)
	h.wantBudgets(Budgets{})
	if got := h.claim(); got.PluginRelaunchFor != 25 {
		t.Fatalf("the claim after the turn that replaced its process is marked for %d, want 25", got.PluginRelaunchFor)
	}
}

// The mark itself: a stale-plugin relaunch that runs says so, and what that saying buys is the
// charge on the registration after it. PluginRelaunchFor is written where the launch starts the
// process that replaces the stale one (launchNow, commitPluginRelaunch), with that launch's own
// write, so a claim whose relaunch is still waiting its turn carries no mark and the claim whose
// turn has come carries one the store holds. The process that relaunch starts is the one the
// mark is for: a registration of it that still speaks the old contract means the plugin the
// relaunch put it on is itself behind this daemon, which is the second stale registration in a
// row — charged toward failed rather than relaunched for free, which is the loop the mark exists
// to stop (staleRegistration, relaunchAfterFailure).
//
// The negative control is the commit removed (launchNow's commitPluginRelaunch): the claim is
// marked for nothing after the relaunch that ran, and the registration of the process that
// relaunch started is relaunched free, which this test reads at the mark, at the stored claim
// and at the budgets.
func TestAStalePluginRelaunchThatRunsMarksTheClaim(t *testing.T) {
	h := pacedHarness(t, wakeRate)
	h.reach(StateReady)
	h.m.deps.PluginContract = 25
	h.m.deps.PluginRelaunchable = true

	h.must(StalePlugin{Claim: h.token, Trigger: "sweep"})
	waiting := h.wantWaitingWake(WakePluginRefresh)
	if got := h.claim(); got.PluginRelaunchFor != 0 {
		t.Fatalf("the claim whose stale-plugin relaunch waits is marked for %d, want 0: its launch has not run", got.PluginRelaunchFor)
	}

	h.advance(waiting.At.Sub(h.clock.Now()))

	h.wantStarts(h.token, 2)
	if got := h.claim(); got.PluginRelaunchFor != 25 {
		t.Fatalf("the claim after the relaunch that replaced its process is marked for %d, want 25", got.PluginRelaunchFor)
	}
	if stored := h.store.load(h.token); stored.PluginRelaunchFor != 25 {
		t.Fatalf("the store holds the claim marked for %d, want 25: the launch's own write carries the mark",
			stored.PluginRelaunchFor)
	}

	// The process that relaunch started speaks the old contract too — the plugin it was put on
	// is itself behind this daemon — so its registration is the second stale one in a row.
	h.connect()
	err := h.handle(RequestRegister{Claim: h.token, Generation: h.generation(), Session: session,
		SessionFile: sessionFile, CapabilityHash: []byte("capability"), PluginContract: 24})

	var refusal claim.Refusal
	if !errors.As(err, &refusal) || refusal != claim.StalePluginContract(24, 25) {
		t.Fatalf("the registration of the relaunched process = %v, want the stale-plugin refusal naming 24 and 25", err)
	}
	h.wantBudgets(Budgets{LaunchFailures: 1})
}

// A stale-plugin relaunch a held suspension ends in a suspension marks nothing, whether or not
// the write of that suspension lands. The relaunch replaces no process there: replaceProcess
// stops it and suspends the claim instead (endHeld, suspendedFor), and the resume that follows
// is a launch of its own, raised from the top where the operator or the rule asks for it
// (revive). So the claim comes back from the suspension unmarked, and a resumed process that
// still speaks another contract is relaunched once more for free before the mark that charges it
// is there — one relaunch, since that one marks the claim where it starts its process.
//
// The suspension's own write is the case this test drives failing: the claim is suspended in
// memory whether or not it lands (suspended's letGo and persist), so the mark must read the same
// either way, and here it does — none was written to put back or to leave standing.
//
// The negative control is the mark written where the relaunch is decided
// (markPluginRelaunch setting `m.claim.PluginRelaunchFor = m.deps.PluginContract`): the
// suspended claim then carries the mark of a relaunch that replaced nothing, which this test
// reads at the mark.
func TestAStalePluginRelaunchAHeldSuspensionEndsMarksNothing(t *testing.T) {
	h := newHarness(t)
	h.reach(StateWorking)
	h.m.deps.PluginContract = 25
	h.m.deps.PluginRelaunchable = true

	// The operator's suspend arrives in a turn and is held for that turn's end, and the stop the
	// end runs is refused by the runtime, so the hold stands over a claim that still records its
	// process (holdSuspension, suspendHeld).
	if err := h.handle(RequestSuspend{Claim: h.token, By: SuspendedByOperator}); !suspensionHeld(err) {
		t.Fatalf("the suspend of a claim in a turn = %v, want the hold", err)
	}
	h.rt.FailSuspend(errBoom)
	if err := h.handleQuiet(StreamTurnEnd{Claim: h.token}); err == nil {
		t.Fatal("the turn's end ran the held suspension; this test needs a stop the runtime refuses")
	}
	if h.m.held == nil {
		t.Fatal("the suspension is no longer held; this test needs one held over a live process")
	}

	// The sweep finds the claim's plugin stale. The relaunch ends the held suspension rather
	// than launching, and the write of that suspension fails.
	h.store.fail("PutClaim", errBoom)
	if err := h.handle(StalePlugin{Claim: h.token, Trigger: "sweep"}); !errors.Is(err, errBoom) {
		t.Fatalf("the stale-plugin relaunch whose suspension could not be written = %v, want the store's refusal", err)
	}
	h.store.fail("PutClaim", nil)

	got := h.claim()
	if got.State != StateSuspended || got.Locator != nil {
		t.Fatalf("the claim is %s recording %+v, want suspended with its process let go", got.State, got.Locator)
	}
	if got.PluginRelaunchFor != 0 {
		t.Fatalf("the suspended claim is marked for %d, want 0: its relaunch replaced no process", got.PluginRelaunchFor)
	}
	h.wantCalls("Resume", 0)
}

// suspendHeld is whether err is the answer a suspension held for later gives its caller.
func suspensionHeld(err error) bool { return errors.Is(err, ErrSuspendHeld) }
