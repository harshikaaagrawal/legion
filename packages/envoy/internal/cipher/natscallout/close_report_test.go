//go:build unix

package natscallout

import (
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	"github.com/sjawhar/envoy/internal/logtest"
	"github.com/sjawhar/envoy/internal/metrics"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
)

// A replica that closes logs what it counted since its last line, even inside logInterval.
// Each later request waits for the previous one to be counted: the drops row's zero bounds
// make the subscription's pending limit one request, so concurrent sends could lose one to
// nats.go (pending_limit) rather than to the bounds. The clients' waits for the hub still overlap.
func TestAClosingReplicaLogsWhatItCountedSinceItsLastLine(t *testing.T) {
	t.Parallel()
	for name, row := range map[string]struct {
		waitingBound, refusingBound int
		line, count                 string
		quickHub                    bool
		counted                     func(*testing.T, *metrics.Registry) int
	}{
		// Connections holding no credential, each refused in a decision slot.
		"refusals": {
			waitingBound: maxWaiting, refusingBound: maxRefusing,
			line: "refused NATS connections", count: "no_credential=2",
			counted: func(t *testing.T, registry *metrics.Registry) int {
				t.Helper()
				return refusedFor(t, registry, labelNoCredential)
			},
		},
		// Requests past both bounds, each dropped unanswered.
		"drops": {
			line: "dropped authorization requests", count: "past_bounds=2", quickHub: true,
			counted: func(t *testing.T, registry *metrics.Registry) int {
				t.Helper()
				return droppedFor(t, registry, dropPastBounds)
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			keys := testnats.NewCalloutKeys(t)
			var url string
			if row.quickHub {
				_, url = startQuickCalloutServer(t, keys)
			} else {
				url = testnats.StartWithCallout(t, keys)
			}
			log := &logtest.Buffer{}
			registry := metrics.New()
			deps := Deps{Log: slog.New(slog.NewTextHandler(log, nil)), Metrics: NewMetrics(registry)}
			service := startTuned(t, url, keys, deps, Decide,
				replicaWaitingBound(row.waitingBound), replicaRefusingBound(row.refusingBound), replicaLiveness(20*time.Millisecond, 10*time.Second))
			connect := func() <-chan error {
				result := make(chan error, 1)
				go func() {
					nc, err := nats.Connect(url, nats.NoReconnect(), nats.Timeout(5*time.Second))
					if err == nil {
						nc.Close()
					}
					result <- err
				}()
				return result
			}

			results := [3]<-chan error{connect()}
			logtest.AwaitLogged(t, log, "the first report line", row.line)
			for i := 1; i < len(results); i++ {
				results[i] = connect()
				testwait.Until(t, "the request counted before sending another or closing", func() (int, bool) {
					n := row.counted(t, registry)
					return n, n == i+1
				})
			}
			service.Close()
			lines := log.Lines(row.line)
			require.Equal(t, 2, strings.Count(lines, row.line),
				"the replica closed without logging the two it counted after its first line:\n%s", lines)
			require.Contains(t, lines, row.count)
			for _, result := range results {
				require.ErrorIs(t, testwait.Receive(t, "client refusal", result), nats.ErrAuthorization)
			}
		})
	}
}
