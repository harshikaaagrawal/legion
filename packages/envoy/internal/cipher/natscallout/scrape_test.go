//go:build unix

package natscallout

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/metrics"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
)

// stalledScrape is a scrape's response whose gate holds the write that carries the line of the
// metric name's series: a scrape client that stops reading holds the metrics server's writes once
// the socket's buffers are full, for up to the server's write timeout where it sets one.
type stalledScrape struct {
	*writeGate
	name   string
	header http.Header
}

func (s *stalledScrape) Header() http.Header { return s.header }

func (s *stalledScrape) WriteHeader(int) {}

func (s *stalledScrape) Write(p []byte) (int, error) {
	if bytes.Contains(p, []byte(s.name+"{")) {
		s.hold()
	}
	return len(p), nil
}

// stallScrape waits for the first refusal to create the decision counter's series, then waits
// for a scrape to reach its write of that series. Cleanup releases the write before the
// service closes, so Close can wait for requests even if one is stuck recording a decision.
func stallScrape(t *testing.T, server *testnats.Server, url string, registry *metrics.Registry) {
	t.Helper()
	requireRefusedAtOnce(t, server, url, "first", noCredentialReason)
	const decisionSeries = "broker_nats_callout_decisions_total"
	testwait.Until(t, "the first refusal recorded in the decision counter", func() (string, bool) {
		text := scrape(t, registry)
		return text, strings.Contains(text, decisionSeries+"{")
	})
	stalled := &stalledScrape{writeGate: newWriteGate(), name: decisionSeries, header: http.Header{}}
	t.Cleanup(stalled.release)
	go registry.Handler().ServeHTTP(stalled, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	stalled.awaitHeld(t, "the decision counter's series in the scrape")
}

// A scrape client that stops reading must not hold a decision slot. A metrics lock held across
// the response write would keep Metrics.record from returning and answer from releasing its
// slot, even after sending the reply.
func TestAStalledScrapeHoldsNoDecisionSlot(t *testing.T) {
	// Not parallel: each refusal and the live admission must be heard within half a second (requireRefusedAtOnce, requireLiveAdmittedAtOnce).
	keys := testnats.NewCalloutKeys(t)
	server, url := startDebugCalloutServer(t, keys)
	live := newSession(t, "ses_live", 15*time.Minute)
	registry := metrics.New()
	service := startTuned(t, url, keys, Deps{Introspect: introspector(live), Metrics: NewMetrics(registry)}, Decide, replicaSlots(1))
	stallScrape(t, server, url, registry)

	requireRefusedAtOnce(t, server, url, "second", noCredentialReason)
	requireLiveAdmittedAtOnce(t, url, live, "a refusal recording behind the stopped scrape")
	requireHoldsNothing(t, service)
}

// At the deployed slot count, a stalled scrape must not prevent requests from finishing.
// More than concurrentDecisions refusals would fill every slot if each kept its slot while
// recording its decision.
func TestAStalledScrapeHoldsNoneOfTheDeployedSlots(t *testing.T) {
	// Not parallel: each refusal must be heard within half a second (requireRefusedAtOnce).
	keys := testnats.NewCalloutKeys(t)
	server, url := startDebugCalloutServer(t, keys)
	live := newSession(t, "ses_live", 15*time.Minute)
	registry := metrics.New()
	service := startService(t, url, keys, Deps{Introspect: introspector(live), Metrics: NewMetrics(registry)}, Decide)
	stallScrape(t, server, url, registry)

	for i := range concurrentDecisions + 6 {
		requireRefusedAtOnce(t, server, url, fmt.Sprintf("#%d", i+1), noCredentialReason)
	}
	requireLiveAdmittedAtOnce(t, url, live, "refusals recording behind the stopped scrape")
	requireHoldsNothing(t, service)
}
