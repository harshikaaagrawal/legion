package daemon

import (
	"context"
	"sync"
	"time"

	"github.com/sjawhar/legion/daemon/internal/supervise"
)

// hourClock is stillClock with a shift the test moves: the machines read the wall clock moved on
// by the shift, and no timer of theirs fires on its own, as none of stillClock's does. A claim's
// launches that failed launch_failure_limit times within the hour hold it out of every launch a
// workflow's retry raises until the oldest of them is an hour old (supervise.Claim.LaunchFailureTimes),
// so a test whose retry comes after that hour moves the clock on first
// (pass), and a test that must see a held launch run lets its hold end (passTheHold), which runs
// that hold's relaunch and no other timer. At no shift it is stillClock.
type hourClock struct {
	mu     sync.Mutex
	shift  time.Duration
	timers []*hourTimer
}

// hourTimer is one callback a machine armed on an hourClock, due at due, until it is stopped or
// run.
type hourTimer struct {
	clock   *hourClock
	due     time.Time
	f       func()
	stopped bool
}

func (t *hourTimer) Stop() bool {
	t.clock.mu.Lock()
	defer t.clock.mu.Unlock()
	was := !t.stopped
	t.stopped = true
	return was
}

func (c *hourClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return time.Now().Add(c.shift)
}

func (c *hourClock) AfterFunc(d time.Duration, f func()) supervise.Cancel {
	return c.At(c.Now().Add(d), f)
}

// At records f, due at due, and keeps only the timers not yet stopped or run, so a long run holds
// no more than the timers its machines still have armed.
func (c *hourClock) At(due time.Time, f func()) supervise.Cancel {
	c.mu.Lock()
	defer c.mu.Unlock()
	armed := c.timers[:0]
	for _, t := range c.timers {
		if !t.stopped {
			armed = append(armed, t)
		}
	}
	timer := &hourTimer{clock: c, due: due, f: f}
	c.timers = append(armed, timer)
	return timer
}

func (c *hourClock) Sleep(ctx context.Context, _ time.Duration) error { return ctx.Err() }

// pass moves the clock on by d.
func (c *hourClock) pass(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.shift += d
}

// passTheHold moves the clock past until, the moment a launch held for its claim's failed launches
// is raised again (supervise.WakeLaunchHeld's due time), and runs the timer its machine armed for
// that moment (supervise's waitOutLaunchFailures arms it until less its own now, so it is due within
// a second after until), as the hour's end would. Every other timer stays unfired.
func (c *hourClock) passTheHold(until time.Time) {
	c.mu.Lock()
	if now := time.Now().Add(c.shift); !now.After(until.Add(time.Second)) {
		c.shift += until.Add(time.Second).Sub(now) + time.Millisecond
	}
	var due []*hourTimer
	for _, t := range c.timers {
		if !t.stopped && !t.due.Before(until) && t.due.Before(until.Add(time.Second)) {
			t.stopped = true
			due = append(due, t)
		}
	}
	c.mu.Unlock()
	for _, t := range due {
		t.f()
	}
}
