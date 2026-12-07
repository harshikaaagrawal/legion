package daemon

import (
	"context"
	"testing"
	"time"

	"github.com/sjawhar/legion/daemon/internal/supervise"
)

// A claim whose launches failed launch_failure_limit times within the
// hour takes no turn of either queue of the wake pacing. The boot hands its relaunches their places
// before any machine reaches its hold (placeRelaunches, supervise's launchAfter), and a place
// joined in a fresh pacer takes the turn it lets out at once, which leaving the place does not give
// back. So the boot gives a held claim no place, and the claim beside it takes that first turn.
// The rig's launch_failure_limit is 2.

// wantHeldForFailures fails unless claims[i]'s machine holds its launch for its failed launches.
func (r *bootRig) wantHeldForFailures(i int) {
	r.t.Helper()
	m, _ := r.sup.Machine(r.claims[i].Token)
	if held := m.View().WakeWaiting; held == nil || held.Kind != supervise.WakeLaunchHeld {
		r.t.Fatalf("%s holds wake %+v, want its launch held for its failed launches (%s)", r.claims[i].Token, held, supervise.WakeLaunchHeld)
	}
}

// Two unfinished launches, the one owed longer held for its failed launches: the other takes the
// fresh pacer's first turn and launches at once.
func TestABootGivesNoPlaceToAnUnfinishedLaunchHeldForItsFailedLaunches(t *testing.T) {
	t.Parallel()
	r := newBootRigEdited(t, 2, &outboxClaimStore{}, func(claims []supervise.Claim) {
		now := time.Now().UTC()
		claims[1].LaunchFailureTimes = []time.Time{now.Add(-20 * time.Minute), now.Add(-10 * time.Minute)}
	})

	if refused := r.s.launchUnfinished(context.Background(), waitingLaunches(unfinishedOf(r.claims))); len(refused) != 0 {
		t.Fatalf("the relaunch refused %v", refused)
	}

	r.wantSpawned(0)
	r.wantHeldForFailures(1)
	r.wantNextTurn(1)
}

// A recorded death whose replay's charge fills the hour of its failed launches, beside an
// unfinished launch: the death would take the first queue's place, ahead of the unfinished launch,
// and is given none, so the unfinished launch takes the first turn and launches at once.
func TestABootGivesNoPlaceToARecordedDeathWhoseChargeFillsTheHour(t *testing.T) {
	t.Parallel()
	death := recordedDeathOwed(t, time.Now().UTC().Add(-150*time.Second))
	death.LaunchFailureTimes = []time.Time{time.Now().UTC().Add(-30 * time.Minute)}
	r := newBootRig(t, 1, &outboxClaimStore{}, death)
	dead := 1

	if refused := r.s.launchUnfinished(context.Background(), waitingLaunches(unfinishedOf(r.claims[:1])), r.claims[dead].Token); len(refused) != 0 {
		t.Fatalf("the relaunch refused %v", refused)
	}

	r.wantSpawned(0)
	r.wantHeldForFailures(dead)
	m, _ := r.sup.Machine(r.claims[dead].Token)
	if got := m.View().Claim; got.Budgets.LaunchFailures != 1 || len(got.LaunchFailureTimes) != 2 || got.PendingCause != supervise.CauseDied {
		t.Fatalf("the replayed death's claim counts %+v with the failed launches %v and %q pending, want its replay's one charge, filling the hour, and died pending",
			got.Budgets, got.LaunchFailureTimes, got.PendingCause)
	}
	r.wantNextTurn(1)
}
