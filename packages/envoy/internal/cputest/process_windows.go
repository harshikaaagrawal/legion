//go:build windows

package cputest

import (
	"fmt"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

// Process is this process's total CPU time, user and system, since it started
// (GetProcessTimes on the current process, Windows' getrusage(RUSAGE_SELF)). It counts every
// goroutine, so a test that times one call by it runs no other measured work beside that call:
// such a test does not call t.Parallel, and go test starts a run's parallel tests only once every
// serial test of that run has ended, so none of them runs beside it.
func Process() time.Duration {
	var creation, exit, kernel, user windows.Filetime
	if err := windows.GetProcessTimes(windows.CurrentProcess(), &creation, &exit, &kernel, &user); err != nil {
		panic(fmt.Sprintf("GetProcessTimes: %v", err))
	}
	return filetimeSpan(kernel) + filetimeSpan(user)
}

// getThreadTimes is kernel32's GetThreadTimes, which golang.org/x/sys/windows does not wrap.
var getThreadTimes = windows.NewLazySystemDLL("kernel32.dll").NewProc("GetThreadTimes")

// thread is the CPU time, user and kernel, of the OS thread the calling goroutine runs on
// (GetThreadTimes on the current thread, Windows' clock_gettime(CLOCK_THREAD_CPUTIME_ID)); a
// caller that reads it twice and subtracts holds the goroutine on that thread between the
// readings (OnThread).
func thread() time.Duration {
	var creation, exit, kernel, user windows.Filetime
	ok, _, err := getThreadTimes.Call(uintptr(windows.CurrentThread()),
		uintptr(unsafe.Pointer(&creation)), uintptr(unsafe.Pointer(&exit)),
		uintptr(unsafe.Pointer(&kernel)), uintptr(unsafe.Pointer(&user)))
	if ok == 0 {
		panic(fmt.Sprintf("GetThreadTimes: %v", err))
	}
	return filetimeSpan(kernel) + filetimeSpan(user)
}

// filetimeSpan is a FILETIME that holds a span, not a moment, as a Duration: a count of 100 ns
// intervals. Filetime.Nanoseconds would take 1601's epoch off it, which a span has none of.
func filetimeSpan(span windows.Filetime) time.Duration {
	return time.Duration(int64(span.HighDateTime)<<32|int64(span.LowDateTime)) * 100
}
