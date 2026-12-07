//go:build unix

package natscallout

import (
	"context"
	"fmt"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	"github.com/sjawhar/envoy/internal/metrics"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
)

// countingHandler counts the records being handled at once, and the most there have been. It
// counts at the handler, not at the writer: slog's text handler holds its own mutex across a
// write, so a second goroutine logging behind a stalled write waits on that mutex and never
// reaches the writer, and a count taken there could never pass one.
type countingHandler struct {
	slog.Handler
	inFlight, most *atomic.Int32
}

func newCountingHandler(inner slog.Handler) countingHandler {
	return countingHandler{Handler: inner, inFlight: &atomic.Int32{}, most: &atomic.Int32{}}
}

func (h countingHandler) Handle(ctx context.Context, record slog.Record) error {
	n := h.inFlight.Add(1)
	defer h.inFlight.Add(-1)
	for most := h.most.Load(); n > most && !h.most.CompareAndSwap(most, n); most = h.most.Load() {
	}
	return h.Handler.Handle(ctx, record)
}

func (h countingHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return countingHandler{Handler: h.Handler.WithAttrs(attrs), inFlight: h.inFlight, most: h.most}
}

func (h countingHandler) WithGroup(name string) slog.Handler {
	return countingHandler{Handler: h.Handler.WithGroup(name), inFlight: h.inFlight, most: h.most}
}

func (t *tally) count(key string) int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.counts[key]
}

// A stalled log must hold only the reporter's write and keep at most one count per label.
// A refusal that logged its own line, even after answering, would wait behind the reporter
// and raise the log handler's high-water mark above one record.
func TestAStalledLogHoldsOneWriteAndCountsTheRest(t *testing.T) {
	// Not parallel: each refusal must be heard within half a second (requireRefusedAtOnce).
	keys := testnats.NewCalloutKeys(t)
	server, url := startDebugCalloutServer(t, keys)
	log := newStalledLog()
	handler := newCountingHandler(slog.NewTextHandler(log, nil))
	service := startWithStalledLogger(t, url, keys, Deps{Log: slog.New(handler)}, log)
	stallWithALine(t, server, url, log, noCredentialReason)

	const moreRefusals = 50
	for i := range moreRefusals {
		requireRefusedAtOnce(t, server, url, fmt.Sprintf("#%d after the log stalled", i+1), noCredentialReason)
	}
	refusals := service.answer.refusals
	testwait.Until(t, "all fifty refusals in the tally while the log is stalled", func() (int64, bool) {
		count := refusals.count(labelNoCredential)
		return count, count == moreRefusals
	})
	require.LessOrEqual(t, handler.most.Load(), int32(1), "more than the reporter's one record was logged at once on the stalled log")
	refusals.mu.Lock()
	defer refusals.mu.Unlock()
	require.LessOrEqual(t, len(refusals.counts), 1, "the refusals since the last line are kept by more than their one label: %v", refusals.counts)
}

// The drop metric must advance while the reporter is blocked writing to the log.
// Count the second drop before releasing the write to prove the counter is independent.
func TestTheDropMetricMovesWhileTheLogIsStalled(t *testing.T) {
	t.Parallel()
	keys := testnats.NewCalloutKeys(t)
	_, url := startQuickCalloutServer(t, keys)
	registry := metrics.New()
	log, _ := startWithStalledLog(t, url, keys, Deps{Metrics: NewMetrics(registry)}, replicaWaitingBound(0), replicaRefusingBound(0))
	log.stalled.Store(true)

	for attempt := 1; attempt <= 2; attempt++ {
		go func() {
			if nc, err := nats.Connect(url, nats.NoReconnect(), nats.Timeout(5*time.Second)); err == nil {
				nc.Close()
			}
		}()
		testwait.Until(t, fmt.Sprintf("drop %d in the metric with the log stalled", attempt), func() (int, bool) {
			drops := droppedFor(t, registry, dropPastBounds)
			return drops, drops == attempt
		})
		if attempt == 1 {
			log.awaitStuck(t)
		}
	}
}

// Close must count what nats.go dropped since the counter's last tick. It must read Dropped
// before unsubscribing, since a closed subscription returns an error. The hour-long tick
// prevents a periodic count, so only Close can account for the pending-limit drops.
func TestAClosingReplicaCountsWhatNatsDroppedSinceItsLastTick(t *testing.T) {
	t.Parallel()
	hold := newDeliveryHold()
	keys := testnats.NewCalloutKeys(t)
	_, url := startQuickCalloutServer(t, keys)
	registry := metrics.New()
	service := startTuned(t, url, keys, Deps{Metrics: NewMetrics(registry)}, Decide,
		replicaWaitingBound(0), replicaRefusingBound(0), replicaLiveness(time.Hour, 2*time.Hour), replicaHoldDelivery(hold))
	t.Cleanup(hold.release)
	hold.arm()

	connect := func() {
		if nc, err := nats.Connect(url, nats.NoReconnect(), nats.Timeout(5*time.Second)); err == nil {
			nc.Close()
		}
	}
	go connect()
	testwait.Receive(t, "the first delivery occupying the pending limit", hold.entered)
	go connect()
	go connect()
	testwait.Until(t, "nats.go dropping the two past the limit", func() (int, bool) {
		dropped, err := service.sub.Dropped()
		return dropped, err == nil && dropped == 2
	})
	hold.release()
	testwait.Returns(t, "the replica to close and count the drops", service.Close)
	require.Contains(t, scrape(t, registry), `broker_nats_callout_dropped_total{reason="`+dropLabels[dropPendingLimit]+`"} 2`, "the drops since the last tick never reached the metric")
}

// Each label keeps its own first detail until the next line: a broker-side cause counted after
// another label's refusal in the same minute is in that line, not dropped behind the other's.
func TestATallyKeepsEachLabelsFirstDetail(t *testing.T) {
	t.Parallel()
	var refusals tally
	refusals.add(labelNoCredential, func() string { return "no credential, from 10.0.0.1" })
	refusals.add(labelServiceFailed, func() string { return "the service failed: introspect: connection refused" })
	refusals.add(labelServiceFailed, func() string { return "a second cause, which is not kept" })
	counts, first, ok := refusals.take(true)
	require.True(t, ok)
	require.Equal(t, map[string]int64{labelNoCredential: 1, labelServiceFailed: 2}, counts)
	require.Equal(t, map[string]string{
		labelNoCredential:  "no credential, from 10.0.0.1",
		labelServiceFailed: "the service failed: introspect: connection refused",
	}, first, "a label's first detail was lost behind another label's")
}
