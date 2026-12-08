//go:build unix

package cputest

import (
	"fmt"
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

// thread is the CPU time, user and system, of the OS thread the calling goroutine runs on
// (clock_gettime(CLOCK_THREAD_CPUTIME_ID)); a caller that reads it twice and subtracts holds the
// goroutine on that thread between the readings (OnThread).
func thread() time.Duration {
	var now unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_THREAD_CPUTIME_ID, &now); err != nil {
		panic(fmt.Sprintf("clock_gettime(CLOCK_THREAD_CPUTIME_ID): %v", err))
	}
	return time.Duration(now.Nano())
}
