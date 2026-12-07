//go:build natslive

package gcp_test

import (
	"errors"
	"fmt"
	"net/url"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	natsgo "github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	"github.com/sjawhar/envoy/infra/gcp"
	"github.com/sjawhar/envoy/internal/cmdtest"
	"github.com/sjawhar/envoy/internal/testnats"
)

// The stream and the durable consumers the exporter test's server holds: one a daemon's, whose
// series the hub's scrape drops, and ossv-find-builder, the OSS Verify find-index runner's, whose
// series it keeps. Each series the exporter serves for a consumer carries its name and its
// description, as consumer_name and consumer_desc (prometheus-nats-exporter 0.20.2,
// collector/jsz.go:111-115), as each daemon's consumer on the hub carries its daemon's name.
const (
	exporterTestStream          = "LIVE_LIMITED"
	exporterTestStreamBytes     = 1 << 20
	exporterTestConsumer        = "live-daemon-consumer"
	exporterTestDescription     = "the live daemon's \"consumer\"\\description\n"
	exporterTestKeptConsumer    = "ossv-find-builder"
	exporterTestKeptDescription = "the find-index builder's \"consumer\"\\description\n"
)

// exporterTestConsumers are the durable consumers of exporterTestStream, each with its
// description.
var exporterTestConsumers = []struct{ name, description string }{
	{exporterTestConsumer, exporterTestDescription},
	{exporterTestKeptConsumer, exporterTestKeptDescription},
}

// exporterConsumerMetrics are the series the exporter serves of each consumer.
var exporterConsumerMetrics = []string{
	"nats_consumer_ack_floor_consumer_seq", "nats_consumer_ack_floor_stream_seq",
	"nats_consumer_delivered_consumer_seq", "nats_consumer_delivered_stream_seq",
	"nats_consumer_last_ack_seconds", "nats_consumer_last_delivery_seconds",
	"nats_consumer_num_ack_pending", "nats_consumer_num_pending",
	"nats_consumer_num_redelivered", "nats_consumer_num_waiting",
}

// The hub's scrape keeps the consumer series of the OSS Verify find-index runner's one consumer
// alone, without its description, and every other series as served, on every render: the
// exporter runs the chart's -jsz=all, which serves a series of each JetStream consumer named by it,
// and the hub's PodMonitoring drops each at the scrape but those of ossv-find-builder, whose
// consumer_desc it removes (the PodMonitoring in clusteredhub_kube.go has why the exporter
// keeps -jsz=all, and the three rules).
//
// For the hub with privateProjects and without, the test runs the exporter with the arguments the
// rendered chart gives it against a nats-server holding a stream with a byte limit and two durable
// consumers with descriptions, live-daemon-consumer and ossv-find-builder, each delivered a message
// and acked, and applies the PodMonitoring's metricRelabeling, as the hub registers it, to every
// series one scrape serves: the series naming live-daemon-consumer or its description are all
// dropped, the ten nats_consumer_ series of ossv-find-builder are kept without consumer_desc and
// without the rules' mark, __tmp_kept_consumer, and every other series is kept as served.
func TestTheHubsScrapeKeepsTheFindIndexConsumersSeriesAloneOnEveryRender(t *testing.T) {
	t.Parallel()
	exporter := installTools(t, t.TempDir(), liveTool{exporterTool, "prometheus-nats-exporter"})[0]
	for _, row := range []struct {
		name string
		args func() *gcp.ClusteredNatsHubArgs
	}{
		{"without privateProjects", clusteredArgs},
		{"with privateProjects", privateClusteredHub},
	} {
		t.Run(row.name, func(t *testing.T) {
			rendered := stringList(t, dig(t, renderClusteredHubArgs(t, liveHubKeys{}, row.args()).container(t, "prom-exporter"), "args"))
			require.Contains(t, rendered, "-jsz=all", "the exporter runs the chart's JetStream arguments")
			served := serveExporter(t, exporter, rendered)
			podMonitoring, rules := hubMetricRelabeling(t, runClusteredHub(t, row.args()))

			// The control uses the same relabeling path, with no rules, before trusting a drop.
			unrelabeled := applyRelabeling(nil, served)
			naming := seriesWhere(unrelabeled, namesConsumer)
			require.ElementsMatch(t, exporterConsumerMetrics, seriesNames(naming), "without relabeling, every consumer metric names the consumer")
			for _, s := range naming {
				require.Equal(t, exporterTestConsumer, s.labels["consumer_name"], seriesText(s))
				require.Equal(t, exporterTestDescription, s.labels["consumer_desc"], seriesText(s))
			}
			findIndex := seriesWhere(unrelabeled, ofKeptConsumer)
			require.ElementsMatch(t, exporterConsumerMetrics, seriesNames(findIndex), "without relabeling, every consumer metric names %s", exporterTestKeptConsumer)
			for _, s := range findIndex {
				require.Equal(t, exporterTestKeptDescription, s.labels["consumer_desc"], seriesText(s))
			}

			kept := applyRelabeling(rules, served)
			if leaked := seriesWhere(kept, namesConsumer); len(leaked) > 0 {
				t.Fatalf("the PodMonitoring %s keeps %d series naming the consumer %q at the hub's scrape, %s among them", podMonitoring, len(leaked), exporterTestConsumer, seriesText(leaked[0]))
			}
			keptFindIndex := seriesWhere(kept, ofKeptConsumer)
			require.Len(t, keptFindIndex, len(exporterConsumerMetrics), "the PodMonitoring %s keeps one series of each consumer metric of %s", podMonitoring, exporterTestKeptConsumer)
			require.ElementsMatch(t, exporterConsumerMetrics, seriesNames(keptFindIndex), "the PodMonitoring %s keeps every consumer metric of %s", podMonitoring, exporterTestKeptConsumer)
			for _, s := range keptFindIndex {
				require.NotContains(t, s.labels, "consumer_desc", "the PodMonitoring %s keeps the consumer's description on %s", podMonitoring, seriesText(s))
				require.NotContains(t, s.labels, "__tmp_kept_consumer", "the PodMonitoring %s leaves its mark on %s", podMonitoring, seriesText(s))
			}
			var want []promSeries
			for _, s := range served {
				switch {
				case namesConsumer(s):
				case ofKeptConsumer(s):
					want = append(want, withoutDescription(s))
				default:
					want = append(want, s)
				}
			}
			require.Equal(t, want, kept, "the scrape drops the series naming %s, keeps those of %s without consumer_desc, and keeps every other series as served", exporterTestConsumer, exporterTestKeptConsumer)
			keptNames := seriesNames(kept)
			require.Contains(t, keptNames, "nats_stream_limit_bytes", "the byte-limit alert's divisor is kept")
			require.Contains(t, keptNames, lastSeqMetric, "the under-replication alert's series is kept")
			t.Logf("the exporter, %s, served %d series; the scrape dropped %d naming the consumer (%s), kept %d of %s without its description and kept %d in all, stream series %s",
				strings.Join(rendered, " "), len(served), len(naming), strings.Join(seriesNames(naming), ", "), len(keptFindIndex), exporterTestKeptConsumer, len(kept),
				strings.Join(seriesNames(seriesWhere(kept, func(s promSeries) bool { return inTestStream(s) && s.labels["consumer_name"] == "" })), ", "))
		})
	}
}

// serveExporter runs exporter with rendered, the hub container's arguments, against a nats-server
// holding exporterTestStream, with a byte limit, and each of exporterTestConsumers on it, and
// returns every series one scrape serves once each consumer's delivery and ack are visible. The
// pod's exporter port, 7777, and its server's monitoring URL, http://localhost:8222/, are replaced
// by this machine's.
func serveExporter(t *testing.T, exporter string, rendered []string) []promSeries {
	t.Helper()
	srv, natsURL := testnats.Start(t)
	conn := testnats.Connect(t, natsURL)
	t.Cleanup(conn.Close)
	js, err := conn.JetStream()
	require.NoError(t, err)
	_, err = js.AddStream(&natsgo.StreamConfig{
		Name: exporterTestStream, Subjects: []string{"live.limited.>"}, Storage: natsgo.FileStorage, MaxBytes: exporterTestStreamBytes,
	})
	require.NoError(t, err)
	for _, consumer := range exporterTestConsumers {
		_, err = js.AddConsumer(exporterTestStream, &natsgo.ConsumerConfig{
			Durable: consumer.name, Description: consumer.description, AckPolicy: natsgo.AckExplicitPolicy,
		})
		require.NoError(t, err)
	}
	_, err = js.Publish("live.limited.one", []byte("one"))
	require.NoError(t, err)
	// Both timestamps are optional until a delivery and an ack (collector/jsz.go:625-631).
	for _, consumer := range exporterTestConsumers {
		sub, err := js.PullSubscribe("live.limited.one", consumer.name, natsgo.Bind(exporterTestStream, consumer.name))
		require.NoError(t, err)
		messages, err := sub.Fetch(1, natsgo.MaxWait(5*time.Second))
		require.NoError(t, err)
		require.Len(t, messages, 1)
		require.NoError(t, messages[0].AckSync())
	}

	monitor, err := url.Parse(srv.MonitorURL())
	require.NoError(t, err)
	port := reservePorts(t, 1)[0]
	args := podArgs(t, rendered, map[string]string{"-port=7777": fmt.Sprintf("-port=%d", port), "localhost:8222": monitor.Host})
	var served []promSeries
	startReady(t, "the exporter", exec.Command(exporter, args...), func(*cmdtest.Process) error {
		series, err := scrape(port)
		if err != nil {
			return err
		}
		// scrape preserves the exposition's escaping. Decode it before checking label values.
		for _, s := range series {
			for label, value := range s.labels {
				decoded, err := strconv.Unquote(`"` + value + `"`)
				if err != nil {
					return fmt.Errorf("decode %s label %s: %w", s.name, label, err)
				}
				s.labels[label] = decoded
			}
		}
		if !slices.ContainsFunc(series, inTestStream) {
			return errors.New("no series of " + exporterTestStream + " yet")
		}
		for _, consumer := range exporterTestConsumers {
			for _, name := range []string{"nats_consumer_last_delivery_seconds", "nats_consumer_last_ack_seconds"} {
				if !slices.ContainsFunc(series, func(s promSeries) bool {
					return s.name == name && inTestStream(s) && s.labels["consumer_name"] == consumer.name && s.labels["consumer_desc"] == consumer.description
				}) {
					return fmt.Errorf("no %s of %s with the consumer's decoded labels yet", name, consumer.name)
				}
			}
		}
		served = series
		return nil
	})
	return served
}

// inTestStream reports whether s is a series of exporterTestStream.
func inTestStream(s promSeries) bool { return s.labels["stream_name"] == exporterTestStream }

// namesConsumer reports whether any label value contains the test consumer's name or description,
// including a name embedded in a subject or another compound value.
func namesConsumer(s promSeries) bool {
	for _, value := range s.labels {
		if strings.Contains(value, exporterTestConsumer) || strings.Contains(value, exporterTestDescription) {
			return true
		}
	}
	return false
}

// ofKeptConsumer reports whether s is a series of exporterTestKeptConsumer of exporterTestStream.
func ofKeptConsumer(s promSeries) bool {
	return inTestStream(s) && s.labels["consumer_name"] == exporterTestKeptConsumer
}
