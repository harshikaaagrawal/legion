package main

import (
	"testing"
	"time"
)

// A bound the routes wrap (sendRequestBound) is itself at production's budget, to the nanosecond,
// whatever its size, so every deployed build keeps each value; the 350 ms test build
// (shortBudgetListenerBinary) scales each down by a tenth, and the alone rigs' 2 h build
// (aloneListenerBinary) scales each up, so a bound of a second or more is past envoy-go-race's
// 30-minute -timeout for cmd/listener there and still inside the build's own budget. This binary
// sets no sendRequestBudgetBuild, so the known-session record's write keeps its second.
func TestARouteBoundIsExactAtProductionsBudgetAndScalesWithATestBuildsBudget(t *testing.T) {
	t.Parallel()
	for _, bound := range []time.Duration{time.Nanosecond, unwiredRepositoryWarningTimeout, time.Second, roleHolderReadTimeout, sessionConsumerCallTimeout, 1<<62 + 1} {
		if got := boundScaledTo(bound, sendRequestBudget); got != bound {
			t.Fatalf("at production's budget a bound of %d ns is %d ns, want it unchanged", bound, got)
		}
	}
	if got := boundScaledTo(time.Second, 350*time.Millisecond); got != 100*time.Millisecond {
		t.Fatalf("at a 350 ms budget a 1 s bound is %s, want 100ms", got)
	}
	if got := boundScaledTo(time.Second, 2*time.Hour); got <= 30*time.Minute || got >= 2*time.Hour {
		t.Fatalf("at a 2 h budget a 1 s bound is %s, want past 30m0s and inside the 2h0m0s budget", got)
	}
	if got := boundScaledTo(time.Nanosecond, time.Nanosecond); got != time.Nanosecond {
		t.Fatalf("at a 1 ns budget a 1 ns bound is %s, want 1ns, the least a bound takes", got)
	}
	if got := knownRecordWriteBound(); got != knownRecordWriteTimeout {
		t.Fatalf("in a build with no sendRequestBudgetBuild the record's write is bounded by %s, want %s", got, knownRecordWriteTimeout)
	}
}
