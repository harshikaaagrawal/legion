package store

import (
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/clock"
	"github.com/sjawhar/envoy/internal/clock/clocktest"
)

// A Store that Open returned runs its timers on the real clock: its lock discipline's Clock is
// nil, and clk answers clock.Real(). A Store whose Clock a test set answers that test's fake.
func TestAStoreOpenReturnsKeepsTheRealClock(t *testing.T) {
	t.Parallel()
	database := openMigratedTestStore(t, latestVersion)
	if database.locking.Clock != nil {
		t.Fatalf("the Clock of the lock discipline of a Store Open returned = %T, want nil, which clk answers as the real clock", database.locking.Clock)
	}
	if got, want := database.clk(), clock.Real(); got != want {
		t.Fatalf("the clock of a Store Open returned = %T, want clock.Real()'s %T", got, want)
	}

	fake := clocktest.New(time.Date(2026, time.November, 28, 0, 0, 0, 0, time.UTC))
	database.locking.Clock = fake
	if got := database.clk(); got != clock.Clock(fake) {
		t.Fatalf("the clock of a Store whose Clock the test set to a clocktest.Fake = %T %p, want that fake (%p)", got, got, fake)
	}
}
