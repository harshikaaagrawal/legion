package supervise

// The daemon logs each cause of a gap between the due time a paced
// launch was given and the moment it ran. The test reads the lines by the fields they carry, never
// by their words: the words are for a person and may change, and the fields are what each line
// must carry.

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/runtime"
	"github.com/sjawhar/legion/daemon/internal/treelifecycle"
	"github.com/sjawhar/legion/daemon/internal/wakepace"
)

// joinFields are the fields that tell the line a launch writes as it begins to wait in the pacing
// (wakeQueued), and dropFields those that tell the line of a waiting launch dropped instead of run
// (dropLoggedWake).
var (
	joinFields = []string{"queue", "turnsAhead", "due", "passes", "messageQueue", "otherQueue"}
	dropFields = []string{"due", "waited", "cause"}
)

// linesOf is every record the harness's machines wrote for token that carries each of fields, in
// the order they were written.
func (h *harness) linesOf(token claim.Token, fields ...string) []loggedRecord {
	h.records.mu.Lock()
	defer h.records.mu.Unlock()
	var matched []loggedRecord
	for _, r := range h.records.kept {
		if c, ok := r.attr("claim"); !ok || c.String() != string(token) {
			continue
		}
		carries := true
		for _, field := range fields {
			if _, ok := r.attr(field); !ok {
				carries = false
				break
			}
		}
		if carries {
			matched = append(matched, r)
		}
	}
	return matched
}

// oneLineOf is the one record of token that carries each of fields, which the test names what.
func (h *harness) oneLineOf(token claim.Token, what string, fields ...string) loggedRecord {
	h.t.Helper()
	lines := h.linesOf(token, fields...)
	if len(lines) != 1 {
		h.t.Fatalf("%s of %s: %d lines carry %v (%+v), want 1", what, token, len(lines), fields, lines)
	}
	return lines[0]
}

// ranLinesOf is every wake ran line of token (WakeRanMessage), in the order they were written.
func (h *harness) ranLinesOf(token claim.Token) []loggedRecord {
	var lines []loggedRecord
	for _, r := range h.records.of(WakeRanMessage) {
		if c, ok := r.attr("claim"); ok && c.String() == string(token) {
			lines = append(lines, r)
		}
	}
	return lines
}

// ranLineOf is the one wake ran line of token (WakeRanMessage).
func (h *harness) ranLineOf(token claim.Token) loggedRecord {
	h.t.Helper()
	lines := h.ranLinesOf(token)
	if len(lines) != 1 {
		h.t.Fatalf("the wake ran lines of %s are %+v, want 1", token, lines)
	}
	return lines[0]
}

// field is the value r carries under key, failing the test where r carries none.
func field(t *testing.T, r loggedRecord, key string) slog.Value {
	t.Helper()
	v, ok := r.attr(key)
	if !ok {
		t.Fatalf("the line %q carries no %s: %+v", r.message, key, r.attrs)
	}
	return v
}

func wantInt(t *testing.T, r loggedRecord, key string, want int64) {
	t.Helper()
	if got := field(t, r, key).Int64(); got != want {
		t.Fatalf("the line %q names %s=%d, want %d: %+v", r.message, key, got, want, r.attrs)
	}
}

func wantTime(t *testing.T, r loggedRecord, key string, want time.Time) {
	t.Helper()
	if got := field(t, r, key).Time(); !got.Equal(want) {
		t.Fatalf("the line %q names %s=%s, want %s: %+v", r.message, key, got, want, r.attrs)
	}
}

// wantCause fails the test unless the drop line r names want as its cause (wakeDropCause).
func wantCause(t *testing.T, r loggedRecord, want string) {
	t.Helper()
	if got := field(t, r, "cause").String(); got != want {
		t.Fatalf("the drop line names cause %q, want %q: %+v", got, want, r.attrs)
	}
}

// waitingAt is the due time m's view names for the wake m holds (WakeWaiting), the estimate an
// operator reads.
func waitingAt(t *testing.T, m *Machine) time.Time {
	t.Helper()
	held := m.View().WakeWaiting
	if held == nil {
		t.Fatalf("%s names no waiting wake, want one", m.View().Claim.Token)
	}
	return held.At
}

// wantJoinLine is the one line m's launch wrote as it began to wait: the claim (the machine's
// logger carries it), its queue, the turns ahead of it, the due time its claim's view names right
// after the join, how many waiting wakes it went ahead of, and both queues' lengths. It answers the
// line.
func (h *harness) wantJoinLine(m *Machine, queue string, turnsAhead, passes, messageQueue, otherQueue int64) loggedRecord {
	h.t.Helper()
	token := m.View().Claim.Token
	join := h.oneLineOf(token, "the join line", joinFields...)
	if got := field(h.t, join, "queue").String(); got != queue {
		h.t.Fatalf("the join line of %s names queue %s, want %s: %+v", token, got, queue, join.attrs)
	}
	wantInt(h.t, join, "turnsAhead", turnsAhead)
	wantTime(h.t, join, "due", waitingAt(h.t, m))
	wantInt(h.t, join, "passes", passes)
	wantInt(h.t, join, "messageQueue", messageQueue)
	wantInt(h.t, join, "otherQueue", otherQueue)
	return join
}

// TestAPacedWakeLogsEachCauseOfItsWait runs with a captured logger and the harness's
// fake clock over one pacer at a burst of 1 and a fixed jitter of half an interval:
//
//   - A launch of the other queue joins behind the first claim's, which took the burst's one turn
//     at once: its join line names the claim, the queue, the turns ahead of it, its due time and
//     both queues' lengths.
//   - Two launches of the message queue join after it, and each join line names that it passes one
//     waiting wake.
//   - The first of them, ahead of it under the share rule, leaves.
//   - It runs, and its wake ran line names the due time read at its join, 2 passes and 1 leave,
//     which together make the one turn later than that due time it ran.
//   - The turn of the launch behind it is held back two intervals past the moment the limiter
//     reserved, and that launch's wake ran line names the delay; the turn of the first came on
//     time and names none.
//   - A waiting launch dropped by the project pause's stop, and one dropped by the lifecycle
//     recheck its turn met, each write one line naming the due time they were given and the
//     cause: the pause's stop by its event's kind (kindOf), and the recheck by the refusal it met.
//
// The negative control is the join line removed (wakeQueued), or the pass or leave count dropped
// from the wake ran line (WakeRanFields): the test fails on the missing line or field. A drop
// line's cause named by the Go type of its event (fmt's %T) fails on the pause's stop, which then
// names supervise.RequestSuspend rather than request_suspend.
func TestAPacedWakeLogsEachCauseOfItsWait(t *testing.T) {
	const (
		pausedToken  claim.Token = "legion-LEGION-209-paused"
		refusedToken claim.Token = "legion-LEGION-209-refused"
		otherToken   claim.Token = "legion-LEGION-209-other"
		firstMessage claim.Token = "legion-LEGION-209-first-message"
		nextMessage  claim.Token = "legion-LEGION-209-next-message"
		behindToken  claim.Token = "legion-LEGION-209-behind"
		pause                    = 7
		turnHeld                 = 2 * wakeInterval
	)
	// hold is how long the pacer's timer holds back the turn it arms next past the moment the
	// limiter reserved for it: a timer that fires late, as a busy daemon's can.
	var hold atomic.Int64
	flag := &pauseFlag{}
	h := pacedHarness(t, wakeRate, func(d *Deps) {
		limiter, clock := wakepace.New(wakeRate, 1, func(time.Duration) time.Duration { return wakePart }), d.Clock
		d.WakePace.Pacer = wakepace.NewPacer(limiter, clock.Now, func(at time.Time, f func()) {
			clock.At(at.Add(time.Duration(hold.Load())), f)
		})
		d.Paused = flag.Paused
	})
	// The first claim's launch takes the burst's one turn at once, so every launch after it waits.
	h.must(RequestSpawn{Claim: h.token})
	h.wantStarts(h.token, 1)

	// A waiting launch the project pause's stop drops.
	paused := h.machineFor(wakeClaim(pausedToken, StateQueued))
	h.mustPostTo(paused, RequestSpawn{Claim: pausedToken})
	pausedJoin := h.wantJoinLine(paused, "other", 0, 0, 0, 1)
	flag.set(pause)
	h.mustPostTo(paused, pauseStop(pausedToken, pause))
	flag.set(0)
	dropped := h.oneLineOf(pausedToken, "the drop line of the pause's stop", dropFields...)
	wantTime(t, dropped, "due", field(t, pausedJoin, "due").Time())
	wantCause(t, dropped, string(onSuspend))

	// A waiting launch whose turn meets a refusal of the tree's lifecycle.
	refused := h.machineFor(wakeClaim(refusedToken, StateQueued))
	h.mustPostTo(refused, RequestSpawn{Claim: refusedToken})
	refusedJoin := h.wantJoinLine(refused, "other", 0, 0, 0, 1)
	refused.deps.Store = &refusableCheckLaunchStore{memStore: h.store, refuse: true}
	h.clock.Advance(waitingAt(t, refused).Sub(h.clock.Now()))
	refused.Wait()
	h.wantStarts(refusedToken, 0)
	dropped = h.oneLineOf(refusedToken, "the drop line of the lifecycle refusal", dropFields...)
	wantTime(t, dropped, "due", field(t, refusedJoin, "due").Time())
	if cause := field(t, dropped, "cause").String(); !strings.Contains(cause, treelifecycle.ErrCleanupReserved.Error()) {
		t.Fatalf("the drop line of the lifecycle refusal names cause %q, want the refusal %v: %+v",
			cause, treelifecycle.ErrCleanupReserved, dropped.attrs)
	}

	// The other queue's launch joins; two of the message queue join after it, each passing it.
	other := h.machineFor(wakeClaim(otherToken, StateQueued))
	h.mustPostTo(other, RequestSpawn{Claim: otherToken})
	otherJoin := h.wantJoinLine(other, "other", 0, 0, 0, 1)
	messageWake := func(token claim.Token) *Machine {
		m := h.machineFor(wakeClaim(token, StateSuspended))
		h.mustPostTo(m, MessageMarked{Claim: token, At: h.clock.Now()})
		h.mustPostTo(m, RequestRuleResume{Claim: token, Reason: "an Envoy message waits for its role"})
		return m
	}
	first := messageWake(firstMessage)
	h.wantJoinLine(first, "message", 0, 1, 1, 1)
	second := messageWake(nextMessage)
	h.wantJoinLine(second, "message", 1, 1, 2, 1)
	behind := h.machineFor(wakeClaim(behindToken, StateQueued))
	h.mustPostTo(behind, RequestSpawn{Claim: behindToken})
	h.wantJoinLine(behind, "other", 3, 0, 2, 2)

	// The first message wake, ahead of the other queue's under the share rule, leaves.
	h.mustPostTo(first, RequestSuspend{Claim: firstMessage, Reason: "the operator drains it", By: SuspendedByOperator})

	// The next turn is the second message wake's, and the one after it the other queue's, whose
	// timer arms the turn behind it held back.
	h.clock.Advance(waitingAt(t, second).Sub(h.clock.Now()))
	second.Wait()
	h.wantStarts(nextMessage, 1)
	h.wantStarts(otherToken, 0)
	hold.Store(int64(turnHeld))
	h.clock.Advance(waitingAt(t, other).Sub(h.clock.Now()))
	other.Wait()
	hold.Store(0)
	h.wantStarts(otherToken, 1)

	ran := h.ranLineOf(otherToken)
	wantTime(t, ran, "dueAtJoin", field(t, otherJoin, "due").Time())
	wantInt(t, ran, "passedBy", 2)
	wantInt(t, ran, "leftAhead", 1)
	if got, want := field(t, ran, "laterThanDue").Duration(), wakeInterval+wakePart; got != want {
		t.Fatalf("the wake ran line names laterThanDue=%s, want %s: two passes less one leave is one turn later", got, want)
	}
	if late, held := ran.attr("turnLate"); held {
		t.Fatalf("the wake ran line of a turn that came on time names turnLate=%s", late)
	}
	if lines := h.linesOf(otherToken, dropFields...); len(lines) != 0 {
		t.Fatalf("the launch that ran wrote drop lines %+v, want none", lines)
	}

	// The turn behind it comes two intervals after the moment the limiter reserved for it.
	reserved := waitingAt(t, behind)
	h.clock.Advance(reserved.Sub(h.clock.Now()))
	behind.Wait()
	h.wantStarts(behindToken, 0)
	h.clock.Advance(turnHeld)
	behind.Wait()
	h.wantStarts(behindToken, 1)
	ran = h.ranLineOf(behindToken)
	if got := field(t, ran, "turnLate").Duration(); got != turnHeld {
		t.Fatalf("the wake ran line of a turn held back %s names turnLate=%s", turnHeld, got)
	}
	wantInt(t, ran, "passedBy", 0)
	wantInt(t, ran, "leftAhead", 1)

	t.Run("a launch let out before its bind", func(t *testing.T) { aLaunchLetOutBeforeItsBindLogsItsJoin(t, false) })
	t.Run("a pause's let-out let out before its bind", func(t *testing.T) { aLaunchLetOutBeforeItsBindLogsItsJoin(t, true) })
}

// aLaunchLetOutBeforeItsBindLogsItsJoin is the case of TestAPacedWakeLogsEachCauseOfItsWait where
// the turn a launch's place reserved runs before the machine binds its release: here the timer
// the Join arms runs on the
// joining goroutine, at its moment, as a timer that fires before the joiner is scheduled again
// does. The place waited a turn, so the launch writes its join line, naming the due time its join
// was given (wakepace.Place.Joined), and its wake ran line names that due time and how much later
// than it the launch ran. held is whether the launch is the pause's let-out (letOutHeldLaunch)
// rather than the wake gate's (reserveWake).
//
// The negative control is a place already let out at its bind read as a burst release: the launch
// then writes no join line and its run line no dueAtJoin.
func aLaunchLetOutBeforeItsBindLogsItsJoin(t *testing.T, held bool) {
	const (
		token claim.Token = "legion-LEGION-209-let-out-before-bind"
		pause             = 7
	)
	var inline atomic.Bool
	flag := &pauseFlag{}
	h := pacedHarness(t, wakeRate, func(d *Deps) {
		limiter, clock := wakepace.New(wakeRate, 1, func(time.Duration) time.Duration { return wakePart }), d.Clock.(*fakeClock)
		d.WakePace.Pacer = wakepace.NewPacer(limiter, clock.Now, func(at time.Time, f func()) {
			if !inline.Load() {
				clock.At(at, f)
				return
			}
			clock.mu.Lock()
			if at.After(clock.now) {
				clock.now = at
			}
			clock.mu.Unlock()
			f()
		})
		d.Paused = flag.Paused
	})
	// The first claim's launch takes the burst's one turn at once, so the next launch's join
	// reserves a turn of its own: an interval and the jitter's part after now.
	h.must(RequestSpawn{Claim: h.token})
	h.wantStarts(h.token, 1)
	turn := h.clock.Now().Add(wakeInterval + wakePart)

	m := h.machineFor(wakeClaim(token, StateQueued))
	if held {
		flag.set(pause)
		h.mustPostTo(m, RequestSpawn{Claim: token})
		flag.set(0)
		inline.Store(true)
		h.mustPostTo(m, ResumePause{Claim: token, Pause: pause})
	} else {
		inline.Store(true)
		h.mustPostTo(m, RequestSpawn{Claim: token})
	}
	inline.Store(false)
	h.wantStarts(token, 1)

	join := h.oneLineOf(token, "the join line of the launch let out before its bind", joinFields...)
	wantTime(t, join, "due", turn)
	wantInt(t, join, "turnsAhead", 0)
	ran := h.ranLineOf(token)
	wantTime(t, ran, "dueAtJoin", turn)
	wantInt(t, ran, "passedBy", 0)
	wantInt(t, ran, "leftAhead", 0)
	if got := field(t, ran, "laterThanDue").Duration(); got != 0 {
		t.Fatalf("the launch let out at its turn names laterThanDue=%s, want 0: %+v", got, ran.attrs)
	}
	if lines := h.linesOf(token, dropFields...); len(lines) != 0 {
		t.Fatalf("the launch that ran wrote drop lines %+v, want none", lines)
	}
}

// TestAWakeRanLineReadsWhenItsWorkStarted checks when a wake's line says it
// ran: laterThanDue is read from the moment its work starts, on the machine's clock, and not from
// the pacer's let-out, which a machine busy with another decision can leave well behind, so a
// delay of the decision itself is a cause the line names.
//
//   - A waiting launch an operator's retry runs before its turn names the due time its join was
//     given and how much earlier than that it ran, a negative laterThanDue, though no let-out of
//     the pacer's ran it.
//   - A launch whose turn comes on time, and whose machine takes the decision two intervals later,
//     names those two intervals as laterThanDue and as turnLate.
//
// The negative control is laterThanDue read from the let-out (Let.At) and turnLate from Let.Late
// alone: the operator's launch then names no laterThanDue, and the late decision
// names 0 and no turnLate.
func TestAWakeRanLineReadsWhenItsWorkStarted(t *testing.T) {
	const (
		pulledToken  claim.Token = "legion-LEGION-209-pulled"
		lateToken    claim.Token = "legion-LEGION-209-late"
		decisionLate             = 2 * wakeInterval
	)
	// slowDecision marks the context of the one machine whose next timer decision begins
	// decisionLate after its timer fired, as a machine whose lock another decision holds begins
	// it (Deps.Worker, fire); late arms it once.
	type slowDecision struct{}
	var late atomic.Bool
	h := pacedHarness(t, wakeRate, func(d *Deps) {
		clock := d.Clock.(*fakeClock)
		d.Worker = func(ctx context.Context) context.Context {
			if ctx.Value(slowDecision{}) != nil && late.CompareAndSwap(true, false) {
				clock.mu.Lock()
				clock.now = clock.now.Add(decisionLate)
				clock.mu.Unlock()
			}
			return ctx
		}
	})
	// The first claim's launch takes the burst's one turn at once, so every launch after it waits.
	h.must(RequestSpawn{Claim: h.token})
	h.wantStarts(h.token, 1)

	pulled := h.machineFor(wakeClaim(pulledToken, StateQueued))
	h.mustPostTo(pulled, RequestSpawn{Claim: pulledToken})
	pulledDue := field(t, h.wantJoinLine(pulled, "other", 0, 0, 0, 1), "due").Time()
	h.clock.Advance(wakeInterval / 4)
	h.mustPostTo(pulled, RequestAskedRetry{Claim: pulledToken, By: SuspendedByOperator})
	h.wantStarts(pulledToken, 1)
	ran := h.ranLineOf(pulledToken)
	wantTime(t, ran, "dueAtJoin", pulledDue)
	if got, want := field(t, ran, "laterThanDue").Duration(), h.clock.Now().Sub(pulledDue); got != want || got >= 0 {
		t.Fatalf("the wake ran line of a launch an operator ran before its turn names laterThanDue=%s, want %s, the time before its due time it ran", got, want)
	}
	if lines := h.linesOf(pulledToken, dropFields...); len(lines) != 0 {
		t.Fatalf("the launch an operator ran wrote drop lines %+v, want none", lines)
	}

	// The pending turn the pulled launch's join reserved still comes, and lets this one out.
	slow := h.machineUnder(context.WithValue(h.ctx, slowDecision{}, true), wakeClaim(lateToken, StateQueued))
	h.mustPostTo(slow, RequestSpawn{Claim: lateToken})
	slowDue := field(t, h.wantJoinLine(slow, "other", 0, 0, 0, 1), "due").Time()
	late.Store(true)
	h.clock.Advance(slowDue.Sub(h.clock.Now()))
	slow.Wait()
	h.wantStarts(lateToken, 1)
	ran = h.ranLineOf(lateToken)
	if got := field(t, ran, "laterThanDue").Duration(); got != decisionLate {
		t.Fatalf("the wake ran line of a launch whose decision came %s after its on-time turn names laterThanDue=%s, want %s", decisionLate, got, decisionLate)
	}
	if got := field(t, ran, "turnLate").Duration(); got != decisionLate {
		t.Fatalf("the wake ran line of a launch whose decision came %s after its on-time turn names turnLate=%s, want %s", decisionLate, got, decisionLate)
	}
}

// TestEveryLoggedJoinThatNeverRunsWritesOneDropLine checks the drop
// line: a launch that wrote its join line and is abandoned before it runs writes one line naming
// the due time it was given and the cause, whichever way it is abandoned.
//
//   - A waiting launch whose turn meets the project's pause: the pause's gate holds it, and the
//     gate's own stop then stops the claim, which abandons the launch. The cause is that timer's
//     kind, timer:pause.
//   - A launch whose park the store refuses to write: the decision ends by building the machine
//     again over the claim's row, which holds no wake. The cause is the spawn's kind.
//   - A launch whose join is replaced by a second launch's join before it runs: the second join
//     writes the first one's drop line before its own (wakeQueued). No row of the table raises a
//     second paced launch over a claim whose launch waits, so the case parks both wakes where a
//     decision would (insideDecision), and the cause is that section's name.
//   - A waiting launch whose claim a locked section outside Handle writes, and the store refuses
//     the write: the section ends by building the machine again over the claim's row, which holds
//     no wake. The section decides no event, and the cause is its name, EntryGiven.
//
// The negative control is the drop line written only where the daemon was told the launch waits
// (Machine.queueTold): the turn tells the daemon the wait ended before the pause's
// gate holds the launch, and a refused park ends its decision before the daemon is told of the
// wait, so neither writes a drop line. A record of the join that the second join overwrites
// writes none for the first. A cause named by the Go type of the event in flight (fmt's %T) names
// supervise.Timer for the pause's stop, and <nil> for the two drops outside Handle.
func TestEveryLoggedJoinThatNeverRunsWritesOneDropLine(t *testing.T) {
	const (
		heldToken     claim.Token = "legion-LEGION-209-held-at-its-turn"
		refusedToken  claim.Token = "legion-LEGION-209-park-refused"
		replacedToken claim.Token = "legion-LEGION-209-join-replaced"
		outsideToken  claim.Token = "legion-LEGION-209-dropped-outside-handle"
		pause                     = 7
	)
	flag := &pauseFlag{}
	h := pacedHarness(t, wakeRate, func(d *Deps) { d.Paused = flag.Paused })
	// The first claim's launch takes the burst's one turn at once, so every launch after it waits.
	h.must(RequestSpawn{Claim: h.token})
	h.wantStarts(h.token, 1)

	held := h.machineFor(wakeClaim(heldToken, StateQueued))
	h.mustPostTo(held, RequestSpawn{Claim: heldToken})
	heldJoin := h.wantJoinLine(held, "other", 0, 0, 0, 1)
	flag.set(pause)
	h.clock.Advance(waitingAt(t, held).Sub(h.clock.Now()))
	held.Wait()
	flag.set(0)
	h.wantStarts(heldToken, 0)
	if got := held.Claim(); got.State != StateSuspended || held.View().WakeWaiting != nil {
		t.Fatalf("the launch the pause met at its turn left its claim %s with wake %+v, want it suspended by the gate's stop with no wake",
			got.State, held.View().WakeWaiting)
	}
	dropped := h.oneLineOf(heldToken, "the drop line of the launch the pause's stop abandoned", dropFields...)
	wantTime(t, dropped, "due", field(t, heldJoin, "due").Time())
	wantCause(t, dropped, string(onPauseTimer))

	// The store refuses the one write the park makes, the claim written launching (waitOnMachine).
	refused := h.machineFor(wakeClaim(refusedToken, StateQueued))
	refusing := &refusingStore{memStore: h.store, err: checkRefusal()}
	refusing.refuseWhere(func(method string, c Claim) bool { return method == "PutClaim" && c.State == StateLaunching })
	refused.deps.Store = refusing
	if err := h.postTo(refused, RequestSpawn{Claim: refusedToken}); err == nil {
		t.Fatal("the spawn whose park the store refused answered nil, want the refusal")
	}
	if calls := refusing.since(0); !slices.Contains(calls, "PutClaim"+refusedCall) {
		t.Fatalf("the store was asked %v, want the park's claim write among them, refused", calls)
	}
	h.wantStarts(refusedToken, 0)
	if w := refused.View().WakeWaiting; w != nil {
		t.Fatalf("the claim whose park was refused holds wake %+v, want none: the rebuilt claim holds no wake", w)
	}
	refusedJoin := h.oneLineOf(refusedToken, "the join line of the refused park", joinFields...)
	dropped = h.oneLineOf(refusedToken, "the drop line of the refused park", dropFields...)
	wantTime(t, dropped, "due", field(t, refusedJoin, "due").Time())
	wantCause(t, dropped, string(onSpawn))

	replaced := h.machineFor(wakeClaim(replacedToken, StateQueued))
	var firstDue time.Time
	if err := h.insideDecision(replaced, func() error {
		park := func() (*wake, error) {
			place := replaced.deps.WakePace.Pacer.Join(wakepace.Second)
			if _, out := replaced.bindWake(place); out {
				return nil, errors.New("the place behind the waiting ones was let out at its join")
			}
			w := &wake{place: place, joined: h.clock.Now(), kind: WakeLaunch, state: StateQueued, paid: true,
				run: func(context.Context) error { return nil }}
			replaced.wakeQueued(w, "the test parks it")
			return w, replaced.waitOnMachine(h.ctx, w)
		}
		first, err := park()
		if err != nil {
			return err
		}
		firstDue = first.dueAtJoin
		_, err = park()
		return err
	}); err != nil {
		t.Fatalf("park two launches of %s in one decision: %v", replacedToken, err)
	}
	if joins := h.linesOf(replacedToken, joinFields...); len(joins) != 2 {
		t.Fatalf("the two parks of %s wrote join lines %+v, want two", replacedToken, joins)
	}
	dropped = h.oneLineOf(replacedToken, "the drop line of the replaced join", dropFields...)
	wantTime(t, dropped, "due", firstDue)
	wantCause(t, dropped, "insideDecision")

	outside := h.machineFor(wakeClaim(outsideToken, StateQueued))
	h.mustPostTo(outside, RequestSpawn{Claim: outsideToken})
	outsideJoin := h.oneLineOf(outsideToken, "the join line of the launch a section outside Handle drops", joinFields...)
	refusingOutside := &refusingStore{memStore: h.store, err: checkRefusal()}
	refusingOutside.refuseWhere(func(method string, c Claim) bool { return method == "PutClaim" })
	outside.deps.Store = refusingOutside
	if err := outside.EntryGiven(h.ctx, 1); err == nil {
		t.Fatal("the entry whose claim write the store refused answered nil, want the refusal")
	}
	if calls := refusingOutside.since(0); !slices.Contains(calls, "PutClaim"+refusedCall) {
		t.Fatalf("the store was asked %v, want the entry's claim write among them, refused", calls)
	}
	if w := outside.View().WakeWaiting; w != nil {
		t.Fatalf("the claim whose entry's write was refused holds wake %+v, want none: the rebuilt claim holds no wake", w)
	}
	dropped = h.oneLineOf(outsideToken, "the drop line of the launch a section outside Handle dropped", dropFields...)
	wantTime(t, dropped, "due", field(t, outsideJoin, "due").Time())
	wantCause(t, dropped, "EntryGiven")
}

// TestAWakeTakenUpAgainAtItsPlaceWritesNoDropLine is the other half of the drop line: a launch
// that is taken off the machine and taken up again as the same wake, at its place or after the
// pause's gate held it, and then runs, writes no drop line and one wake ran line naming the due
// time its join was given. The record of the join (Machine.parkedWake) names the wake by its
// pointer, and each of these keeps it:
//
//   - an operator's forget-session takes the waiting launch off the machine and parks it again at
//     its place (dropWakeFor, reparkWake);
//   - the pause meets the launch at its turn, and the gate's own stop finds the pause over and lets
//     the launch out (pauseGate, letOutHeldLaunch);
//   - the pause's gate holds a launch at the wake gate, before it has a place, the resume lets it
//     into the pacing, where it writes its join line, and a second pause meets it at its turn and is
//     over when the gate's own stop reads it.
//
// A drop line here would be a false one: each of these launches ran.
func TestAWakeTakenUpAgainAtItsPlaceWritesNoDropLine(t *testing.T) {
	const (
		forgotToken claim.Token = "legion-LEGION-209-forgot"
		heldToken   claim.Token = "legion-LEGION-209-held-then-let-out"
		gatedToken  claim.Token = "legion-LEGION-209-gated-then-paced"
	)
	flag := &pauseFlag{}
	h := pacedHarness(t, wakeRate, func(d *Deps) { d.Paused = flag.Paused })
	// The first claim's launch takes the burst's one turn at once, so every launch after it waits.
	h.must(RequestSpawn{Claim: h.token})
	h.wantStarts(h.token, 1)
	ranOnce := func(token claim.Token, join loggedRecord) {
		t.Helper()
		h.wantStarts(token, 1)
		if lines := h.linesOf(token, dropFields...); len(lines) != 0 {
			t.Fatalf("the launch of %s that ran wrote drop lines %+v, want none", token, lines)
		}
		wantTime(t, h.ranLineOf(token), "dueAtJoin", field(t, join, "due").Time())
	}

	forgot := h.machineFor(wakeClaim(forgotToken, StateSuspended))
	h.mustPostTo(forgot, RequestRuleResume{Claim: forgotToken, Reason: "it owns its issue's phase"})
	forgotJoin := h.wantJoinLine(forgot, "other", 0, 0, 0, 1)
	h.mustPostTo(forgot, RequestForgetSession{Claim: forgotToken, Session: forgot.Claim().Session, By: SuspendedByOperator})
	h.clock.Advance(waitingAt(t, forgot).Sub(h.clock.Now()))
	forgot.Wait()
	ranOnce(forgotToken, forgotJoin)

	held := h.machineFor(wakeClaim(heldToken, StateQueued))
	h.mustPostTo(held, RequestSpawn{Claim: heldToken})
	heldJoin := h.wantJoinLine(held, "other", 0, 0, 0, 1)
	flag.set(7)
	flag.clearAfterNextRead()
	h.clock.Advance(waitingAt(t, held).Sub(h.clock.Now()))
	held.Wait()
	ranOnce(heldToken, heldJoin)

	gated := h.machineFor(wakeClaim(gatedToken, StateQueued))
	flag.set(7)
	h.mustPostTo(gated, RequestSpawn{Claim: gatedToken})
	flag.set(0)
	h.mustPostTo(gated, ResumePause{Claim: gatedToken, Pause: 7})
	gatedJoin := h.wantJoinLine(gated, "other", 0, 0, 0, 1)
	flag.set(8)
	flag.clearAfterNextRead()
	h.clock.Advance(waitingAt(t, gated).Sub(h.clock.Now()))
	gated.Wait()
	ranOnce(gatedToken, gatedJoin)
}

// TestARelaunchMovedToAnEarlierPlaceLogsThatPlacesWait is the run line of a wake that takes an
// earlier place (takeEarlierPlace): a relaunch that a report of a recorded death parked at a place
// of its own, and that the boot's replay moves to the place the boot took for it, runs from the
// boot's place. Its wake ran line names the due time the boot's place's join was given beside what
// moved the boot's place while the relaunch waited there, here one place ahead of it that left, so
// the due time and the counts are of one join.
//
// The negative control is the move that keeps the due time of the place it gave up: the line then
// names the report's own join's due time, later than the boot's place's, beside the boot's place's
// counts.
func TestARelaunchMovedToAnEarlierPlaceLogsThatPlacesWait(t *testing.T) {
	h := pacedHarness(t, wakeRate)
	h.reach(StateReady)
	queueAhead(h, 1)
	dead := h.locator()
	h.observe(runtime.Gone)
	h.restart()
	pacer := h.deps.WakePace.Pacer
	// The first launch after the restart takes the fresh bucket's one turn, so the places after it
	// wait: one that leaves while the relaunch waits at the boot's place, the boot's place itself,
	// and three the boot's pass took for other deaths, which the report's relaunch joins behind.
	queueAhead(h, 1)
	leaving := pacer.Join(wakepace.First)
	boot := pacer.Join(wakepace.First)
	firstAhead(pacer, 3)
	h.must(RuntimeObservation{Observation: runtime.Observation{Locator: dead, Kind: runtime.Gone, At: h.clock.Now()}})
	joins := h.linesOf(h.token, joinFields...)
	if len(joins) == 0 {
		t.Fatal("the report's relaunch wrote no join line, want one: it waits behind the boot's places")
	}
	reportDue, bootDue := field(t, joins[len(joins)-1], "due").Time(), boot.Joined().Due
	if !bootDue.Before(reportDue) {
		t.Fatalf("the boot's place was given %s at its join and the report's relaunch %s, want the boot's earlier", bootDue, reportDue)
	}

	h.must(RecordedDeath{Claim: h.token, Generation: h.claim().Generation, Place: boot})
	leaving.Leave()
	ranBefore := len(h.ranLinesOf(h.token))
	h.advanceToTurn(h.m)
	h.wantStarts(h.token, 2)

	ranLines := h.ranLinesOf(h.token)
	if len(ranLines) != ranBefore+1 {
		t.Fatalf("the relaunch at the boot's place wrote %d wake ran lines, want 1: %+v", len(ranLines)-ranBefore, ranLines[ranBefore:])
	}
	ran := ranLines[len(ranLines)-1]
	passed, left := boot.Waited()
	if passed != 0 || left != 1 {
		t.Fatalf("the boot's place was passed by %d and left ahead by %d, want 0 and the 1 place that left", passed, left)
	}
	wantTime(t, ran, "dueAtJoin", bootDue)
	wantInt(t, ran, "passedBy", int64(passed))
	wantInt(t, ran, "leftAhead", int64(left))
}
