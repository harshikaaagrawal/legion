//go:build unix

package natscallout

import (
	"net/http"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
)

// hubConnects is how many client connections server has accepted since it last started, the ones
// it then refused included: nats-server counts a connection as it accepts it, before it reads the
// connection's CONNECT (nats-server v2.15.1 server.go createClientEx), and reports the count as
// varz's total_connections.
func hubConnects(t *testing.T, server *testnats.Server) int64 {
	t.Helper()
	varz := readHubVarz(t, server)
	require.NotNil(t, varz.TotalConnections, "the hub's /varz names no total_connections")
	return *varz.TotalConnections
}

// testRedialWait is the wait a replica given a redialRecorder takes in place of each one its
// schedule draws, so no test waits the schedule out. No verdict reads it: a test reads the drawn
// waits the recorder was handed.
const testRedialWait = 10 * time.Millisecond

// redialPass is one wait the redial schedule drew (bus.WithRedialWait), with the pass it was for.
type redialPass struct {
	pass int
	wait time.Duration
}

// redialRecorder keeps the waits the schedule drew, in the order it handed them to take, and has
// the replica wait testRedialWait in place of each (replicaRedialWait).
type redialRecorder struct {
	mu     sync.Mutex
	passes []redialPass
}

func newRedialRecorder() *redialRecorder { return &redialRecorder{} }

func (r *redialRecorder) take(pass int, wait time.Duration) time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.passes = append(r.passes, redialPass{pass: pass, wait: wait})
	return testRedialWait
}

func (r *redialRecorder) mark() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.passes)
}

func (r *redialRecorder) recorded() []redialPass { return r.since(0) }

func (r *redialRecorder) since(mark int) []redialPass {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.passes[mark:])
}

// startRefused starts the auth service against the server at url with keys' seeds, stopped when
// the test ends, without waiting for it to connect: here the hub refuses it.
func startRefused(t *testing.T, url string, keys testnats.CalloutKeys, deps Deps, options ...replicaOption) *Service {
	t.Helper()
	service, err := Start(t.Context(), serviceSettings(t, url, keys).withReplica(options...), deps)
	require.NoError(t, err)
	t.Cleanup(service.Close)
	return service
}

// A refused replica must keep redialling on a backoff and stay live: restarting it would only
// start another replica the hub refuses. Recorded passes must correspond to real refused dials.
// The next heartbeat tick proves the previous beat finished before the clock advances.
// Past the staleness bound, only a replica that can take a decision slot should report live.
func TestAReplicaTheHubRefusesRedialsOnABackoffAndStaysLive(t *testing.T) {
	t.Parallel()
	const (
		tick  = 20 * time.Millisecond
		bound = 200 * time.Millisecond
	)
	for _, row := range []struct {
		name string
		live bool
	}{
		{"the replica", true},
		{"control: no decision slots", false},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			keys := testnats.NewCalloutKeys(t)
			_, other := testnats.User(t)
			server, url := testnats.StartNkeyAuthorizedServer(t, other)

			before := hubConnects(t, server)
			_, err := testnats.ConnectSeed(t, url, keys.ServiceSeed)
			require.ErrorIs(t, err, nats.ErrAuthorization, "the hub admitted the service's user, so nothing here is refused")
			baseline := hubConnects(t, server)
			require.Equal(t, before+1, baseline, "the hub's count missed a refused connect")

			start := time.Now()
			fake := clocktest.New(start)
			recorder := newRedialRecorder()
			options := []replicaOption{replicaLiveness(tick, bound), replicaRedialWait(recorder.take)}
			if !row.live {
				options = append(options, replicaSlots(0))
			}
			service := startRefused(t, url, keys, Deps{Clock: fake}, options...)
			requireRefused := func() {
				require.False(t, service.conn.IsClosed(), "the replica gave up on the hub")
				require.False(t, service.conn.IsConnected(), "the hub admitted the replica, so nothing here was refused")
			}
			if row.live {
				waits := [...]struct{ low, top time.Duration }{
					{0, 50 * time.Millisecond},
					{125 * time.Millisecond, 250 * time.Millisecond},
					{250 * time.Millisecond, 500 * time.Millisecond},
					{500 * time.Millisecond, time.Second},
					{time.Second, 2 * time.Second},
					{time.Second, 2 * time.Second},
					{time.Second, 2 * time.Second},
				}
				checked := 0
				testwait.Until(t, "seven draws of the refused replica's backoff", func() (int, bool) {
					requireRefused()
					passes := recorder.since(checked)
					for _, pass := range passes[:min(len(passes), len(waits)-checked)] {
						want := waits[checked]
						checked++
						require.Equal(t, checked, pass.pass, "redial pass out of order")
						require.True(t, pass.wait >= want.low && pass.wait < want.top,
							"redial pass %d drew %s, want [%s, %s)", pass.pass, pass.wait, want.low, want.top)
						// nats.go v1.55.0's connect makes the first dial before doReconnect.
						// With one server, doReconnect draws pass 1 before redialling, then
						// one pass after each refusal. At pass n, /varz must therefore count
						// at least n dials: the initial one and n-1 redials.
						require.GreaterOrEqual(t, hubConnects(t, server)-baseline, int64(pass.pass),
							"the hub missed a refused dial by redial pass %d", pass.pass)
					}
					return checked, checked == len(waits)
				})
			}

			fake.AwaitArmedAt(t, "the first heartbeat tick", start.Add(tick))
			for k := range 11 {
				fake.Advance(tick)
				if row.live {
					fake.AwaitArmedAt(t, "the next heartbeat tick", start.Add(time.Duration(k+2)*tick))
				}
			}
			requireRefused()
			want := http.StatusOK
			if !row.live {
				want = http.StatusServiceUnavailable
			}
			require.Equal(t, want, livenessStatus(service), "/livez after eleven ticks while the hub refused the replica")
		})
	}
}

// A replica must restart its backoff at pass 1 when an admitted connection drops: every other
// client waits on it. Admission follows waits of at least a second, so keeping the previous
// backoff position cannot pass.
func TestAReplicaRedialsAtOnceWhenItsAdmittedConnectionDrops(t *testing.T) {
	t.Parallel()
	keys := testnats.NewCalloutKeys(t)
	_, other := testnats.User(t)
	server, url := testnats.StartNkeyAuthorizedServer(t, other)
	link := testnats.StartProxy(t, url)

	recorder := newRedialRecorder()
	service := startRefused(t, link.URL(), keys, Deps{}, replicaRedialWait(recorder.take))
	deep := testwait.Until(t, "six draws of the refused replica's backoff", func() ([]redialPass, bool) {
		passes := recorder.recorded()
		return passes, len(passes) >= 6
	})[5]
	require.Equal(t, 6, deep.pass, "the replica never reached pass 6 before admission")
	require.True(t, deep.wait >= time.Second && deep.wait < 2*time.Second,
		"redial pass 6 drew %s before admission, want [1s, 2s)", deep.wait)
	require.False(t, service.conn.IsConnected(), "the hub admitted the replica, so nothing here was refused")
	server.Restart(t, testnats.CalloutConfig(keys))
	require.NoError(t, service.Ready(testwait.Context(t)), "the hub that lists the replica never admitted it")

	mark := recorder.mark()
	link.Cut()
	testwait.Until(t, "the replica's connection dropping", func() (nats.Status, bool) {
		status := service.conn.Status()
		return status, status != nats.CONNECTED
	})
	link.Restore()
	awaitStatus(t, "the replica reconnecting after its link was restored", nats.CONNECTED, service.conn)
	passes := recorder.since(mark)
	require.NotEmpty(t, passes, "no backoff wait was recorded for the new outage")
	first := passes[0]
	require.True(t, first.pass == 1 && first.wait >= 0 && first.wait < 50*time.Millisecond,
		"the new outage started at redial pass %d with a wait of %s, want pass 1 in [0s, 50ms)", first.pass, first.wait)
}

// A replica with no test settings must wait each redial its schedule draws
// (bus.WithPromptReconnect). The recorder-backed tests replace those waits with testRedialWait,
// so they cannot detect a connection that waits something other than the drawn backoff.
func TestAReplicaWithNoTestSettingsWaitsTheBackoffItDraws(t *testing.T) {
	t.Parallel()
	keys := testnats.NewCalloutKeys(t)
	_, other := testnats.User(t)
	_, url := testnats.StartNkeyAuthorizedServer(t, other)
	service, err := Start(t.Context(), serviceSettings(t, url, keys), Deps{})
	require.NoError(t, err)
	t.Cleanup(service.Close)
	delay := service.conn.Opts.CustomReconnectDelayCB
	require.NotNil(t, delay, "the replica's connection redials on nats.go's fixed wait, not the prompt backoff")
	for pass := 1; pass <= 12; pass++ {
		low, top := time.Duration(0), 50*time.Millisecond
		if pass > 1 {
			top = min(250*time.Millisecond<<(pass-2), 2*time.Second)
			low = top / 2
		}
		wait := delay(pass)
		require.True(t, wait >= low && wait < top, "redial pass %d waits %s, want [%s, %s)", pass, wait, low, top)
	}
}
