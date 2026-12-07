// Package cputest reads CPU time, for the tests in this module that time a call. A
// call's wall time counts every moment the scheduler leaves the process off a core, so a loaded
// machine stretches it on either side of a comparison without the call doing more work; CPU time
// leaves that out. It is not immune to load: a busy machine still slows the process's own CPU time
// through shared caches and clock frequency, so a comparison still samples each side more than
// once. pmdoc's one timed growth row, the api's save ladders, the api's bounds on the judgment of
// the form of The Spec, specgraph's linear-time rows and the docs package's chained-clients row
// time calls this way, and the docs row times them with the garbage collector stopped
// (TimedWithoutCollections), so both live here once; it is an ordinary package rather than a
// _test.go file because Go cannot share test-only code across packages (see internal/stacktest's
// identical reasoning).
//
// It reads two clocks. Process is the whole process's, every goroutine's and the garbage
// collector's. OnThread is the clock of the one OS thread a call runs on, which counts that call's
// goroutine alone. Growth compares the work of a call at two sizes on that thread clock.
package cputest

import (
	"fmt"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// Process is this process's total CPU time, user and system, since it started
// (getrusage(RUSAGE_SELF)). It counts every goroutine, so a test that times one call by it runs
// no other measured work beside that call: such a test does not call t.Parallel, and go test
// starts a run's parallel tests only once every serial test of that run has ended, so none of them
// runs beside it.
func Process() time.Duration {
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		panic(fmt.Sprintf("getrusage(RUSAGE_SELF): %v", err))
	}
	return time.Duration(usage.Utime.Nano() + usage.Stime.Nano())
}

// OnThread runs op with the calling goroutine locked to its OS thread and returns the CPU time,
// user and system, that thread spent while op ran (clock_gettime(CLOCK_THREAD_CPUTIME_ID)). It
// counts op's own goroutine alone. Every other goroutine runs on other threads and is left out:
// the garbage collector's mark workers, which mark the whole process's heap whenever a collection
// falls due during op, and whatever other work the process runs. The collector work the runtime
// does on op's own goroutine stays in: the mark assists its allocation is charged, the sweeping
// it pays for as it allocates, the sweep that finishes the last cycle when its allocation starts a
// collection, and the end of a mark phase that one of its assists completes. So does every page
// fault its allocation takes. op must do its work on its own goroutine: work it hands to another
// goroutine is not counted.
func OnThread(op func()) time.Duration {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	start := thread()
	op()
	return thread() - start
}

// thread is the CPU time of the OS thread the calling goroutine runs on; a caller that reads it
// twice and subtracts holds the goroutine on that thread between the readings (OnThread).
func thread() time.Duration {
	var now unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_THREAD_CPUTIME_ID, &now); err != nil {
		panic(fmt.Sprintf("clock_gettime(CLOCK_THREAD_CPUTIME_ID): %v", err))
	}
	return time.Duration(now.Nano())
}

// resolution and threadResolution are the smallest steps Process and the thread clock move in on
// this machine, each measured once (smallestStep). A Linux kernel moves them in steps far under a
// millisecond; gVisor moves both in whole ticks of 10 ms, so there a call shorter than 10 ms reads
// as 0 or 10 ms on either clock.
var (
	resolution       = sync.OnceValue(func() time.Duration { return smallestStep(Process) })
	threadResolution = sync.OnceValue(func() time.Duration {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		return smallestStep(thread)
	})
)

// smallestStep is the fewest nanoseconds between two readings of clock that differ, over
// resolutionSamples spins.
func smallestStep(clock func() time.Duration) time.Duration {
	var step time.Duration
	for range resolutionSamples {
		start := clock()
		next := clock()
		for next == start {
			next = clock()
		}
		if step == 0 || next-start < step {
			step = next - start
		}
	}
	return step
}

// resolutionSamples is how many changes of a clock smallestStep waits for. A sample that also
// counts another goroutine's CPU time reads a larger step, never a smaller one, so the smallest
// of a few is the clock's own step.
const resolutionSamples = 5

// windowSteps is how many steps of its clock's resolution a timed window must last before
// Measure or MeasureThread divides it by its runs. A reading is off by up to one step at each end,
// so this keeps that error near 4% of the reading, where a single call shorter than a step reads
// as 0 or as one whole step.
const windowSteps = 50

// Measure returns the CPU time one run of an operation takes. batch runs the operation runs times
// in one timed window and returns the window's CPU time (Process after less Process before); it
// builds every run's input before the window opens, a fresh one for each run of an operation
// that changes its input, and returns an error that makes the window's time meaningless. Measure
// calls batch with more runs until a window lasts windowSteps steps of resolution, then divides
// that window's time by its runs. A window shorter than that is discarded, never averaged in.
func Measure(batch func(runs int) (time.Duration, error)) (time.Duration, error) {
	return measure(resolution(), batch)
}

// MeasureThread is Measure on the thread clock (OnThread): prepare builds the input of runs runs
// of an operation, untimed, and returns window, which runs them all on the calling goroutine.
// MeasureThread times window on its thread and calls prepare with more runs until a window lasts
// windowSteps steps of the thread clock's resolution, then divides that window's time by its runs.
func MeasureThread(prepare func(runs int) (window func())) time.Duration {
	took, _ := measure(threadResolution(), func(runs int) (time.Duration, error) { // OnThread has no error to report
		return OnThread(prepare(runs)), nil
	})
	return took
}

// measure is Measure and MeasureThread, on a clock whose resolution is resolution.
func measure(resolution time.Duration, batch func(runs int) (time.Duration, error)) (time.Duration, error) {
	want := windowSteps * resolution
	for runs := 1; ; {
		took, err := batch(runs)
		if err != nil {
			return took / time.Duration(runs), err
		}
		if took >= want {
			return took / time.Duration(runs), nil
		}
		if took <= 0 {
			runs *= 10
			continue
		}
		// Aim a quarter past the window, so a run that takes a little longer than this one's
		// average still lands the next window past it.
		runs = max(runs*2, int(int64(runs)*int64(want)*5/(int64(took)*4))+1)
	}
}

// Growth is how many times the work of large grows over the work of small, where the input of
// large is scale times the input of small: about scale for work in proportion to the input, and
// about scale times scale for work for each pair of units. Each side is timed on the thread clock
// (MeasureThread), so its work is that of the goroutine that runs it, user and system, the page
// faults of its allocation among it. A wait for a core is not in it, nor the collector's mark
// workers, the work that a run hands to another goroutine or the work of another process that it
// waits for, such as a database server: a test of such a call bounds that work in another way, such
// as by the count of the statements that it sends to the server.
//
// small and large each build the input of one run, which is not the code under test, and return
// the run, which does its work on the calling goroutine. A run that changes its input, as a write
// into a document does, gets a fresh input from each call, and Again is the small or large of a run
// that changes nothing. A unit of small is scale runs of it and a unit of large one run, so that for
// work in proportion to the input the two windows last about as long, and a load of the machine
// that comes and goes reaches both alike. MeasureThread builds every run of a window before the
// window opens, and Growth collects the heap then (runtime.GC), so that neither window pays for the
// garbage of the other. Each side is measured samples times, the two in turn; a busy machine only
// adds to a side's time, so the least of each is its work. smallWork is the work of scale runs of
// small, and largeWork of one run of large.
func Growth(samples, scale int, small, large func() (run func())) (growth float64, smallWork, largeWork time.Duration) {
	var least [2]time.Duration
	for sample := range samples {
		for side, unit := range [2]struct {
			input func() func()
			runs  int
		}{{small, scale}, {large, 1}} {
			took := MeasureThread(func(units int) func() {
				runs := make([]func(), units*unit.runs)
				for index := range runs {
					runs[index] = unit.input()
				}
				runtime.GC()
				return func() {
					for _, run := range runs {
						run()
					}
				}
			})
			if sample == 0 || took < least[side] {
				least[side] = took
			}
		}
	}
	return float64(scale) * float64(least[1]) / float64(least[0]), least[0], least[1]
}

// Again is the small or large of Growth for run, a run that changes nothing that it reads: each
// run of a window is run itself.
func Again(run func()) func() func() {
	return func() func() { return run }
}

// TimedWithoutCollections is the CPU time this process spends running work (Process after less
// Process before), with the garbage collector settled before work starts and stopped while it
// runs, so the time is work's own.
//
// A collection inside the window adds CPU time that depends on when it lands rather than on work.
// Whether one lands depends on the heap goal the untimed setup and the tests before it leave
// behind, and how long it runs depends on everything the process holds, not on work: its mark
// workers run on every processor work leaves idle, and Process counts them. Stopping the collector
// hides nothing a growth test asks about: work that grows faster than its input does so on its own
// goroutines, inside the window, and allocation that grows faster still pays inside the window
// for the fresh memory it touches.
//
// limit is the most memory, in bytes, the runtime may hold while the collector is stopped, unless
// the process already runs under a lower memory limit, which is kept. Work that allocates without
// bound is then collected rather than killing the process, and its window comes back with an
// error naming its collections, since their time is in its reading. The collector's settings are
// restored when work returns.
//
// It reports through no *testing.T, so a caller may run it on a goroutine that outlives its test
// (testing panics the whole binary on a Fail from such a goroutine) and report the error on the
// test's own.
func TimedWithoutCollections(limit int64, work func()) (time.Duration, error) {
	runtime.GC()
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	limit = min(debug.SetMemoryLimit(-1), limit)
	defer debug.SetMemoryLimit(debug.SetMemoryLimit(limit))
	cycles := gcCycles()
	before := Process()
	work()
	took := Process() - before
	if collected := gcCycles() - cycles; collected != 0 {
		return took, fmt.Errorf("%d collections ran inside a timed window, which grew the memory the runtime holds to the %d MiB limit; their CPU time is in its %s", collected, limit>>20, took.Round(time.Millisecond))
	}
	return took, nil
}

// gcCycles is how many collections this process has completed.
func gcCycles() uint64 {
	sample := []metrics.Sample{{Name: "/gc/cycles/total:gc-cycles"}}
	metrics.Read(sample)
	return sample[0].Value.Uint64()
}
