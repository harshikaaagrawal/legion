package gcp_test

import (
	"fmt"
	"maps"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/sjawhar/envoy/infra/internal/pulumitest"
)

// The hub's scrape keeps the nats_consumer_ series of the OSS Verify find-index runner's one
// consumer alone: for ossv-find-builder, nats_consumer_num_pending and
// nats_consumer_num_ack_pending, which an alert reads, are kept with every label the exporter
// served but consumer_desc, and without the rules' mark, __tmp_kept_consumer. The series of every
// other consumer are dropped: ossv-find-test, which an earlier contract kept beside it, a name
// that only begins or ends with ossv-find-builder, one that holds it beside a ";", another name,
// and an empty or absent consumer_name. The stream's series, which carry no consumer label, are
// kept as served.
//
// The test applies the PodMonitoring's metricRelabeling, as the hub registers it, to written
// series of the exporter's shape. The control applies the single drop the hub registered before,
// of every series named nats_consumer_.+, to the same series: it keeps none of the consumer's
// series, so the test sees what the three rules change.
// TestTheHubsScrapeKeepsTheFindIndexConsumersSeriesAloneOnEveryRender applies the same rules to
// what the exporter serves.
func TestTheHubsScrapeKeepsTheFindIndexConsumersSeriesAlone(t *testing.T) {
	t.Parallel()
	podMonitoring, rules := hubMetricRelabeling(t, runClusteredHub(t, clusteredArgs()))
	const findIndex = "ossv-find-builder"
	pending := []string{"nats_consumer_num_pending", "nats_consumer_num_ack_pending"}
	var served, keptConsumers, stream []promSeries
	for _, metric := range pending {
		s := notificationConsumerSeries(metric, findIndex)
		served = append(served, s)
		keptConsumers = append(keptConsumers, withoutDescription(s))
	}
	for _, consumer := range []string{
		"ossv-find-test", "ossv-find-builder-x", "x-ossv-find-builder", "ossv-find", "delivery-events",
		"x;ossv-find-builder", "ossv-find-builder;x", "",
	} {
		for _, metric := range pending {
			served = append(served, notificationConsumerSeries(metric, consumer))
		}
	}
	for _, metric := range pending {
		absent := notificationConsumerSeries(metric, "")
		delete(absent.labels, "consumer_name")
		served = append(served, absent)
	}
	for _, metric := range []string{"nats_stream_last_seq", "nats_stream_limit_bytes"} {
		stream = append(stream, promSeries{name: metric, labels: notificationStreamLabels(), value: 1})
	}
	served = append(served, stream...)
	texts := func(series []promSeries) []string {
		out := make([]string, len(series))
		for i, s := range series {
			out[i] = seriesText(s)
		}
		return out
	}
	servedTexts := texts(served)

	kept := applyRelabeling(rules, served)
	require.Equal(t, servedTexts, texts(served), "the relabeling changes copies of the served series, never the series themselves")
	if leaked := seriesWhere(kept, func(s promSeries) bool {
		return strings.HasPrefix(s.name, "nats_consumer_") && s.labels["consumer_name"] != findIndex
	}); len(leaked) > 0 {
		t.Fatalf("the PodMonitoring %s keeps %d series of other consumers at the hub's scrape, %s among them", podMonitoring, len(leaked), seriesText(leaked[0]))
	}
	for _, s := range kept {
		require.NotContains(t, s.labels, "__tmp_kept_consumer", "the PodMonitoring %s leaves its mark on %s", podMonitoring, seriesText(s))
		require.NotContains(t, s.labels, "consumer_desc", "the PodMonitoring %s keeps a consumer's description on %s", podMonitoring, seriesText(s))
	}
	require.Equal(t, slices.Concat(keptConsumers, stream), kept,
		"the PodMonitoring %s keeps the consumer's series with every label but consumer_desc, the stream's series as served, and nothing else", podMonitoring)

	// The control goes through the same parse and the same model as the hub's rules.
	before := relabelRules(t, []any{map[string]any{"action": "drop", "sourceLabels": []any{"__name__"}, "regex": "nats_consumer_.+"}})
	require.Equal(t, stream, applyRelabeling(before, served), "the single drop keeps the stream's series alone, none of the consumer's")
}

// notificationStreamLabels is the labels the exporter gives each series of ENVOY_NOTIFICATIONS
// one server serves (prometheus-nats-exporter 0.20.2, collector/jsz.go:92-104), with example
// values.
func notificationStreamLabels() map[string]string {
	return map[string]string{
		"server_id": "NEXAMPLESERVER", "server_name": "envoy-nats-0", "cluster": "envoy-nats", "domain": "",
		"meta_leader": "envoy-nats-1", "is_meta_leader": "false",
		"account": "$G", "account_name": "$G", "account_id": "$G",
		"stream_name": "ENVOY_NOTIFICATIONS", "stream_leader": "envoy-nats-0", "is_stream_leader": "true", "stream_raft_group": "S-R3F-example",
	}
}

// notificationConsumerSeries is the series named name of the consumer of ENVOY_NOTIFICATIONS
// named consumer: the stream's labels and the consumer's (collector/jsz.go:111-115), its name, its
// leader, and a description its creator chose, which names a project.
func notificationConsumerSeries(name, consumer string) promSeries {
	labels := notificationStreamLabels()
	labels["consumer_name"] = consumer
	labels["consumer_leader"] = "envoy-nats-0"
	labels["is_consumer_leader"] = "true"
	labels["consumer_desc"] = "the " + consumer + " consumer of example-project"
	return promSeries{name: name, labels: labels, value: 3}
}

// promSeries is one series of an exporter's scrape.
type promSeries struct {
	name   string
	labels map[string]string
	value  float64
}

// withoutDescription is a copy of s whose labels lack consumer_desc, as the hub's scrape keeps a
// series of the OSS Verify find-index runner's consumer; s is left as it was.
func withoutDescription(s promSeries) promSeries {
	labels := maps.Clone(s.labels)
	delete(labels, "consumer_desc")
	return promSeries{name: s.name, labels: labels, value: s.value}
}

// relabelRule is one entry of a PodMonitoring endpoint's metricRelabeling, of the four actions
// the model applies: a replace sets targetLabel to replacement's expansion where regex matches the
// values of sourceLabels, a keep and a drop remove a series whose values regex does not match or
// does, and a labeldrop removes each label whose name regex matches.
type relabelRule struct {
	action       string
	sourceLabels []string
	regex        *regexp.Regexp
	targetLabel  string
	replacement  string
}

// relabelFields is the fields of each action the model applies, the only fields it accepts of a
// rule of that action.
var relabelFields = map[string][]string{
	"replace":   {"action", "sourceLabels", "regex", "targetLabel", "replacement"},
	"keep":      {"action", "sourceLabels", "regex"},
	"drop":      {"action", "sourceLabels", "regex"},
	"labeldrop": {"action", "regex"},
}

// managedTargetLabels are the target labels Managed Prometheus gives each series of a
// PodMonitoring's scrape (GoogleCloudPlatform/prometheus-engine,
// pkg/operator/apis/monitoring/v1/pod_config.go): those it protects (protectedLabel) and the pod
// metadata labels a PodMonitoring may add (allowedPodMonitoringLabel).
var managedTargetLabels = []string{
	"project_id", "location", "cluster", "namespace", "job", "instance",
	"container", "node", "pod", "top_level_controller_name", "top_level_controller_type",
}

// plainLabelName is the targetLabel Managed Prometheus's RelabelingRule takes (pod_types.go): a
// label name, with no $, so the fork's expansion of it is itself.
var plainLabelName = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)

// TestExporterSourceLabels holds the boundary between the labels the model holds, the exporter's
// and those an earlier rule of the list sets, and the target labels Managed Prometheus adds after
// the scrape, whose values the model does not hold. Removing exporterSourceLabels' check of the
// target labels lets job pass, removing its check of the reserved prefix lets
// __tmp_kept_consumer pass where no earlier rule sets it, and dropping its reading of set refuses
// __tmp_kept_consumer where one does; each makes this test fail.
func TestExporterSourceLabels(t *testing.T) {
	t.Parallel()
	require.True(t, exporterSourceLabels([]string{"__name__"}, nil))
	require.True(t, exporterSourceLabels([]string{"__name__", "consumer_name"}, nil))
	require.True(t, exporterSourceLabels([]string{"__name__", "__tmp_kept_consumer"}, []string{"__tmp_kept_consumer"}))
	require.False(t, exporterSourceLabels([]string{"job"}, nil))
	require.False(t, exporterSourceLabels([]string{"__name__", "job"}, nil))
	require.False(t, exporterSourceLabels([]string{"__name__", "__tmp_kept_consumer"}, nil))
	require.False(t, exporterSourceLabels(nil, nil))
}

// exporterSourceLabels is whether sourceLabels, at least one, are each a label the model holds:
// __name__, a label an earlier rule of the list sets (set), or one of the exporter's own, which is
// neither a target label Managed Prometheus adds (managedTargetLabels) nor another label with the
// reserved prefix __. The model holds no target label's value: the fork's collectors label each
// series with its target's labels, those without the prefix, and only then apply
// metricRelabeling (scrape/scrape.go:589-617, scrape/target.go:183-189), so a rule reading one
// reads Managed Prometheus's value, not the exporter's.
func exporterSourceLabels(sourceLabels, set []string) bool {
	for _, label := range sourceLabels {
		switch {
		case slices.Contains(managedTargetLabels, label):
			return false
		case label == "__name__", slices.Contains(set, label):
		case strings.HasPrefix(label, "__"):
			return false
		}
	}
	return len(sourceLabels) > 0
}

// hubMetricRelabeling is the namespace and name of the PodMonitoring the hub registers under m, as
// <namespace>/<name>, and the metricRelabeling of its one endpoint as the model applies it
// (relabelRules), none when it has none.
func hubMetricRelabeling(t *testing.T, m *pulumitest.Mocks) (string, []relabelRule) {
	t.Helper()
	podMonitoring := m.One(t, podMonitoringType).Inputs.Mappable()
	name := fmt.Sprintf("%v/%v", dig(t, podMonitoring, "metadata", "namespace"), dig(t, podMonitoring, "metadata", "name"))
	endpoints, ok := dig(t, podMonitoring, "spec", "endpoints").([]any)
	require.True(t, ok, "the PodMonitoring's endpoints are a list")
	require.Len(t, endpoints, 1, "the PodMonitoring scrapes one endpoint")
	endpoint, ok := endpoints[0].(map[string]any)
	require.True(t, ok, "the PodMonitoring's endpoint is an object: %v", endpoints[0])
	var entries []any
	if v, set := endpoint["metricRelabeling"]; set {
		entries, ok = v.([]any)
		require.True(t, ok, "the endpoint's metricRelabeling is a list: %v", v)
	}
	return name, relabelRules(t, entries)
}

// dig is the value at path in v, each step a key of an object or an index of an array, failing
// the test when a step is missing.
func dig(t *testing.T, v any, path ...any) any {
	t.Helper()
	for i, step := range path {
		switch key := step.(type) {
		case string:
			object, ok := v.(map[string]any)
			require.True(t, ok, "%v is an object", path[:i])
			v, ok = object[key]
			require.True(t, ok, "%v is set", path[:i+1])
		case int:
			array, ok := v.([]any)
			require.True(t, ok && key < len(array), "%v has an item %d", path[:i], key)
			v = array[key]
		}
	}
	return v
}

// relabelRules is entries, a metricRelabeling list, as the rules the model applies. It accepts the
// actions replace, keep, drop and labeldrop alone, each with the fields it applies and no other
// (relabelFields), and refuses a rule whose regex is unset or empty, a replace without a
// targetLabel or a replacement, or with a targetLabel the fork would expand (plainLabelName), and
// a source label the model does not hold, such as a target label Managed Prometheus adds after
// the scrape (exporterSourceLabels).
func relabelRules(t *testing.T, entries []any) []relabelRule {
	t.Helper()
	var rules []relabelRule
	var set []string
	for _, entry := range entries {
		fields, ok := entry.(map[string]any)
		require.True(t, ok, "each metricRelabeling entry is an object: %v", entry)
		action, _ := fields["action"].(string)
		applied, ok := relabelFields[action]
		require.True(t, ok, "the test applies replace, keep, drop and labeldrop alone: %v", fields)
		for field := range fields {
			require.Contains(t, applied, field, "the test applies a %s rule of the fields %v alone: %v", action, applied, fields)
		}
		pattern, _ := fields["regex"].(string)
		require.NotEmpty(t, pattern, "the test applies rules that set a regex: %v", fields)
		regex, err := regexp.Compile("^(?:" + pattern + ")$")
		require.NoError(t, err, "the rule's regex compiles as the collectors anchor it: %v", fields)
		rule := relabelRule{action: action, regex: regex}
		if slices.Contains(applied, "sourceLabels") {
			list, _ := fields["sourceLabels"].([]any)
			for _, label := range list {
				name, ok := label.(string)
				require.True(t, ok, "each source label is a string: %v", fields)
				rule.sourceLabels = append(rule.sourceLabels, name)
			}
			require.True(t, exporterSourceLabels(rule.sourceLabels, set),
				"the model has the exporter's labels and those an earlier rule sets, not target labels Managed Prometheus adds: %v", fields)
		}
		if action == "replace" {
			rule.targetLabel, _ = fields["targetLabel"].(string)
			rule.replacement, _ = fields["replacement"].(string)
			require.Regexp(t, plainLabelName, rule.targetLabel, "the test applies a replace that names its target label: %v", fields)
			require.NotEmpty(t, rule.replacement, "the test applies a replace that sets its replacement: %v", fields)
			set = append(set, rule.targetLabel)
		}
		rules = append(rules, rule)
	}
	return rules
}

// applyRelabeling is each series of served that rules keep, with its labels as the rules leave
// them, as Managed Prometheus's collectors apply a PodMonitoring's metricRelabeling to a scrape's
// series. Each kept series is a copy: served is left as it was. The collectors run Google's
// Prometheus fork (v2.53.5-gmp.7 in GKE; github.com/GoogleCloudPlatform/prometheus at
// 3f3316d7cf6f, model/relabel/relabel.go), which applies the rules in order to a series' labels,
// __name__ its name, and stops at the first rule that drops it (ProcessBuilder, :232-240).
func applyRelabeling(rules []relabelRule, served []promSeries) []promSeries {
	var kept []promSeries
series:
	for _, s := range served {
		labels := maps.Clone(s.labels)
		if labels == nil {
			labels = map[string]string{}
		}
		labels["__name__"] = s.name
		for _, rule := range rules {
			if !rule.apply(labels) {
				continue series
			}
		}
		name := labels["__name__"]
		delete(labels, "__name__")
		kept = append(kept, promSeries{name: name, labels: labels, value: s.value})
	}
	return kept
}

// apply applies rule to labels, a series' labels with its name as __name__, as the fork's relabel
// does (:242-318), and reports whether the series is kept. The values of the rule's source
// labels, an absent label's empty, are joined by the default separator ";" (:34, :248-251), and
// the regex is anchored at both ends (NewRegexp, :173-175). A drop removes a series whose values
// the regex matches, a keep one whose values it does not (:254-261); a replace whose regex matches
// sets the target label to the regex's expansion of the replacement, deleting the label where the
// expansion is empty, and changes nothing where it does not match (:270-285); a labeldrop removes
// each label whose name the regex matches (:302-307).
func (rule relabelRule) apply(labels map[string]string) bool {
	values := make([]string, len(rule.sourceLabels))
	for i, label := range rule.sourceLabels {
		values[i] = labels[label]
	}
	value := strings.Join(values, ";")
	switch rule.action {
	case "drop":
		return !rule.regex.MatchString(value)
	case "keep":
		return rule.regex.MatchString(value)
	case "replace":
		match := rule.regex.FindStringSubmatchIndex(value)
		if match == nil {
			return true
		}
		if result := rule.regex.ExpandString(nil, rule.replacement, value, match); len(result) > 0 {
			labels[rule.targetLabel] = string(result)
		} else {
			delete(labels, rule.targetLabel)
		}
	case "labeldrop":
		for label := range labels {
			if rule.regex.MatchString(label) {
				delete(labels, label)
			}
		}
	}
	return true
}

// seriesWhere is each series of series for which keep is true, in series' order.
func seriesWhere(series []promSeries, keep func(promSeries) bool) []promSeries {
	var out []promSeries
	for _, s := range series {
		if keep(s) {
			out = append(out, s)
		}
	}
	return out
}

// seriesText is s in the exposition format's form, its labels sorted: name{label="value",...}.
func seriesText(s promSeries) string {
	labels := make([]string, 0, len(s.labels))
	for label, value := range s.labels {
		labels = append(labels, fmt.Sprintf("%s=%q", label, value))
	}
	sort.Strings(labels)
	return s.name + "{" + strings.Join(labels, ",") + "}"
}
