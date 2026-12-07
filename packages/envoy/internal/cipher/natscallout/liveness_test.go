//go:build unix

package natscallout

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sjawhar/envoy/internal/cipher/config"
	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
)

// livenessStatus is the status GET /livez answers for service, nil a broker with none.
func livenessStatus(service *Service) int {
	recorder := httptest.NewRecorder()
	Livez(func() *Service { return service }).ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/livez", nil))
	return recorder.Code
}

// A broker that runs no auth service answers /livez 200: nothing of its can stall.
func TestLivezIsLiveWithNoService(t *testing.T) {
	t.Parallel()
	require.Equal(t, http.StatusOK, livenessStatus(nil))
}

// /livez reports a stalled callout loop so the liveness probe can restart it. A stuck decision
// holds the replica's only slot, which the heartbeat needs to renew. The idle replica shares
// its clock and must stay live past the staleness bound. Waiting for the idle heartbeat's next
// tick proves it finished the current beat before the clock advances.
func TestTheLivenessHandlerFailsWhileTheCalloutLoopIsStalled(t *testing.T) {
	t.Parallel()
	const (
		tick  = 20 * time.Millisecond
		bound = 200 * time.Millisecond
	)
	start := time.Now()
	fake := clocktest.New(start)
	keys := testnats.NewCalloutKeys(t)
	idleURL := testnats.StartWithCallout(t, keys)
	stalledURL := testnats.StartWithCallout(t, keys)
	idle := startTuned(t, idleURL, keys, Deps{Clock: fake}, Decide, replicaLiveness(tick, bound))

	entered, release := make(chan struct{}), make(chan struct{})
	wait := testwait.Context(t)
	stuck := func(context.Context, Deps, []config.NATSService, Request) (Decision, error) {
		close(entered)
		select {
		case <-release:
		case <-wait.Done():
		}
		return Decision{}, nil
	}
	stalled := startTuned(t, stalledURL, keys, Deps{Clock: fake}, stuck, replicaLiveness(tick, bound), replicaSlots(1))
	// Registered after startTuned's own Close, so it runs first: Close waits for the decision
	// it holds, which ends only here.
	t.Cleanup(func() { close(release) })
	a := newSession(t, "ses_stuck", 15*time.Minute)
	connectSessionInBackground(t, stalledURL, a)
	testwait.Receive(t, "the stuck decision to take the stalled replica's only slot", entered)

	fake.AwaitArmedCountAt(t, "both replicas' first heartbeat tick", start.Add(tick), 2)
	for k := 1; k <= 11; k++ {
		fake.Advance(tick)
		fake.AwaitArmedAt(t, "the idle replica's next heartbeat tick", start.Add(time.Duration(k+1)*tick))
	}
	require.Equal(t, http.StatusServiceUnavailable, livenessStatus(stalled), "the stalled service still read as live")
	require.Equal(t, http.StatusOK, livenessStatus(idle), "an idle service read as stalled")
}

// Close ends the heartbeat before it returns, so nothing of a closed replica runs on after it: a
// heartbeat that Close only signalled is still running, or ended unseen, when the next test starts.
func TestCloseEndsTheHeartbeatBeforeItReturns(t *testing.T) {
	t.Parallel()
	keys := testnats.NewCalloutKeys(t)
	url := testnats.StartWithCallout(t, keys)
	service := startService(t, url, keys, Deps{}, Decide)
	service.Close()
	select {
	case <-service.beaten:
	default:
		t.Fatal("Close returned with the heartbeat still running")
	}
}
