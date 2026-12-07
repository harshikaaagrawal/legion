package wakepace

import (
	"math/rand/v2"
	"slices"
	"testing"
	"time"
)

// seededJitter is the daemon's own jitter — a draw from [0, interval) — from a source seeded with
// a fixed value, so a run of this file draws the same numbers every time. The daemon passes
// math/rand/v2's global rand.N (wakepace.New).
func seededJitter() func(time.Duration) time.Duration {
	source := rand.New(rand.NewPCG(0x8048, 0x5682))
	return func(i time.Duration) time.Duration { return time.Duration(source.Int64N(int64(i))) }
}

// ranAfterItsEstimate samples one place turnsAhead turns back: it joins one place that the
// refilled bucket lets out at once, then turnsAhead filler places, which wait, and then the
// sampled place, which it checks waits behind exactly turnsAhead turns before it reads its
// estimate. It runs the clock until every place is let out, and answers how far the sampled
// place's let-out fell after the estimate its join was given, in intervals. No place passes
// another and none leaves, so the two things that move a waiting place's estimate are out of the
// measure and what is left is the pace and its jitter.
//
// The first place is what keeps the count honest: the clock has run past the last let-out of the
// sample before, so the bucket has refilled and the first join after it waits for nothing. A
// filler in its place would leave the sampled place one turn nearer than asked.
//
// Each sample runs on the caller's pacer and clock, and the clock drops the timers it has fired
// (paceClock.move), so the measure's tens of thousands of turns cost no more than the places
// still waiting.
func ranAfterItsEstimate(t *testing.T, p *Pacer, clock *paceClock, turnsAhead int) float64 {
	t.Helper()
	if _, out := p.Join(Second).Let(); !out {
		t.Fatalf("the first place joined after the last sample's let-outs waits, want it let out at once: the bucket has refilled")
	}
	for range turnsAhead {
		p.Join(Second)
	}
	pl := p.Join(Second)
	if joined := pl.Joined(); !joined.Waited || joined.Ahead != turnsAhead {
		t.Fatalf("the place sampled behind %d filler joins waits %d turns back (waiting %t), want %d", turnsAhead, joined.Ahead, joined.Waited, turnsAhead)
	}
	estimate := pl.Estimate()
	var let Let
	for out := false; !out; let, out = pl.Let() {
		clock.advance(time.Duration(turnsAhead+4) * 2 * interval)
	}
	if let.At.IsZero() {
		t.Fatalf("a place %d turns back was not let out", turnsAhead)
	}
	return float64(let.At.Sub(estimate)) / float64(interval)
}

func median(xs []float64) float64 {
	sorted := slices.Clone(xs)
	slices.Sort(sorted)
	n := len(sorted)
	if n%2 == 1 {
		return sorted[n/2]
	}
	return (sorted[n/2-1] + sorted[n/2]) / 2
}

// TestEstimateCountsTheLimiterMeanSpacing checks that the due time a waiting launch reads
// counts each turn ahead of it at the limiter's mean spacing — the interval plus the mean of the
// jitter the limiter draws — and not at the interval alone.
//
// The measure is the median of the signed difference between the moment a wake ran and the due
// time its join was given, in intervals, over 1,000 wakes at a number of turns ahead drawn from 1
// to 200, and then over 300 wakes at each of 10, 50 and 200 turns ahead. The spread of a single
// wake around its estimate is the jitter and is not bounded: at 200 turns its standard deviation
// is about 4 intervals, so a test that asserted on one wake would be a flake.
//
// The negative control is an estimate that counts one Interval per turn: at 50 turns
// ahead the median is then about 25 intervals late and every group below fails.
func TestEstimateCountsTheLimiterMeanSpacing(t *testing.T) {
	draw := rand.New(rand.NewPCG(0x1464, 0x7985))
	clock := newPaceClock()
	p := NewPacer(New(rate, 1, seededJitter()), clock.Now, clock.At)

	mixed := make([]float64, 0, 1000)
	for range 1000 {
		mixed = append(mixed, ranAfterItsEstimate(t, p, clock, 1+int(draw.Int64N(200))))
	}
	if m := median(mixed); m < -1 || m > 1 {
		t.Errorf("over 1,000 wakes at 1 to 200 turns ahead, the median run less the due time read at the join is %.2f intervals, want it within 1", m)
	}

	for _, ahead := range []int{10, 50, 200} {
		group := make([]float64, 0, 300)
		for range 300 {
			group = append(group, ranAfterItsEstimate(t, p, clock, ahead))
		}
		if m := median(group); m < -1 || m > 1 {
			t.Errorf("over 300 wakes at %d turns ahead, the median run less the due time read at the join is %.2f intervals, want it within 1", ahead, m)
		}
	}
}

// TestAColdWaveIsEstimatedAsItRuns checks the estimate of the first wave a daemon
// paces, the one a restart starts: a fresh limiter with the daemon's own jitter, seeded, and 200
// launches that join it at once with no pass and no leave, each due time read at its join and all
// of them before the clock moves, as an operator reads the due times of a restart's wave. The
// median of the signed difference between each launch's let-out and the due time its join was
// given is within one interval.
//
// It is apart from TestEstimateCountsTheLimiterMeanSpacing because that test samples one limiter
// over tens of thousands of turns, so the turns a limiter has not yet drawn weigh in it as one
// sample in 1,900. Here every estimate is read before the limiter has drawn more than the one
// turn the first waiting launch reserved.
//
// The negative control is a Pace measured from the jitter the limiter has drawn so far: at the
// joins of a cold wave it has drawn one, so every estimate of the wave counts that one draw as
// the mean of all of them, and the median is tens of intervals off.
func TestAColdWaveIsEstimatedAsItRuns(t *testing.T) {
	const wave = 200
	clock := newPaceClock()
	p := NewPacer(New(rate, 1, seededJitter()), clock.Now, clock.At)
	places := make([]*Place, 0, wave)
	estimates := make([]time.Time, 0, wave)
	for range wave {
		pl := p.Join(Second)
		places = append(places, pl)
		estimates = append(estimates, pl.Estimate())
	}
	last := places[wave-1]
	for _, out := last.Let(); !out; _, out = last.Let() {
		clock.advance(time.Duration(wave) * 2 * interval)
	}
	errs := make([]float64, 0, wave)
	for i, pl := range places {
		let, out := pl.Let()
		if !out {
			t.Fatalf("launch %d of the wave was not let out", i)
		}
		errs = append(errs, float64(let.At.Sub(estimates[i]))/float64(interval))
	}
	if m := median(errs); m < -1 || m > 1 {
		t.Errorf("over a cold wave of %d launches, the median run less the due time read at the join is %.2f intervals, want it within 1", wave, m)
	}
}

// TestPaceIsTheIntervalAndTheJittersMean pins what Estimate multiplies by: the interval for a
// limiter with no jitter, and the interval and a half for one with a jitter, whose contract is a
// uniform draw from [0, interval) (New). The jitter here draws nothing near half an interval, and
// the pace is the same before its first draw and after ten: it is the contract's mean, not a mean
// of what the limiter has drawn, which is what a cold wave's estimates read before anything is
// drawn (TestAColdWaveIsEstimatedAsItRuns).
func TestPaceIsTheIntervalAndTheJittersMean(t *testing.T) {
	plain := New(rate, 1, nil)
	if got := plain.Pace(); got != interval {
		t.Errorf("Pace of a limiter with no jitter = %s, want its interval %s", got, interval)
	}

	want := interval * 3 / 2
	jittered := New(rate, 1, func(i time.Duration) time.Duration { return i / 10 })
	if got := jittered.Pace(); got != want {
		t.Errorf("Pace of a jittered limiter before any draw = %s, want %s, the interval and the mean of a draw from [0, interval)", got, want)
	}
	now := origin
	for range 10 {
		now = jittered.Reserve(now)
	}
	if got := jittered.Pace(); got != want {
		t.Errorf("Pace after ten paced releases = %s, want %s: the pace is the jitter's contract, not the draws made so far", got, want)
	}
}
