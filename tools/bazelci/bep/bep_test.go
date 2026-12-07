package bep_test

import (
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/legion/tools/bazelci/bep"
	"github.com/sjawhar/legion/tools/bazelci/execlog"
)

// shapeDir is a captured shape, tools/bazelci/testdata/bazel/<shape>; README.md there has the
// commands.
func shapeDir(shape string) string {
	return filepath.Join("..", "testdata", "bazel", shape)
}

func readShape(t *testing.T, shape string) *bep.Stream {
	t.Helper()
	s, err := bep.ReadFile(filepath.Join(shapeDir(shape), "bep.json"))
	if err != nil {
		t.Fatalf("read %s: %v", shape, err)
	}
	return s
}

// result is what a fixture's TestResult must show.
type result struct {
	label               string
	run, shard, attempt int32
	status              string
	cachedLocally       bool
	strategy            string
	cachedRemotely      bool
	exitCode            int32
	outputs             string
}

func (r result) String() string {
	return fmt.Sprintf("%s run %d shard %d attempt %d: %s locally=%v strategy=%q remotely=%v exit=%d outputs=%s",
		r.label, r.run, r.shard, r.attempt, r.status, r.cachedLocally, r.strategy, r.cachedRemotely, r.exitCode, r.outputs)
}

const (
	ext           = "@@ext+//:ext_test"
	plainOutputs  = "test.log,test.xml"
	reportOutputs = "test.log,test.xml,test.outputs/playwright-report.json,test.outputs/screens/note.txt,test.outputs_manifest__MANIFEST"
	flakyOutputs  = "test.log,test.xml,test.outputs/try.txt,test.outputs_manifest__MANIFEST"
)

func TestTestResultsOfEachFixture(t *testing.T) {
	t.Parallel()
	passed := func(label, outputs, strategy string, remotely bool) result {
		return result{label: label, run: 1, shard: 1, attempt: 1, status: "PASSED", strategy: strategy, cachedRemotely: remotely, outputs: outputs}
	}
	three := func(strategy string, remotely bool) []result {
		return []result{
			passed("//:pass_test", plainOutputs, strategy, remotely),
			passed("//:reports_test", reportOutputs, strategy, remotely),
			passed(ext, plainOutputs, strategy, remotely),
		}
	}
	rows := []struct {
		shape    string
		results  []result
		summary  map[string]string // label: TestSummary.overallStatus
		exitName string            // BuildFinished's exit code name
	}{
		{shape: "cold", results: three("linux-sandbox", false), exitName: "SUCCESS"},
		{shape: "disk-hit", results: three("disk cache hit", true), exitName: "SUCCESS"},
		{shape: "remote-hit", results: three("remote cache hit", true), exitName: "SUCCESS"},
		{shape: "failure", results: []result{{label: "//:fail_test", run: 1, shard: 1, attempt: 1, status: "FAILED", strategy: "linux-sandbox", exitCode: 1, outputs: plainOutputs}}, summary: map[string]string{"//:fail_test": "FAILED"}, exitName: "TESTS_FAILED"},
		{shape: "timeout", results: []result{{label: "//:timeout_test", run: 1, shard: 1, attempt: 1, status: "TIMEOUT", strategy: "linux-sandbox", exitCode: 142, outputs: plainOutputs}}, summary: map[string]string{"//:timeout_test": "TIMEOUT"}, exitName: "TESTS_FAILED"},
		{shape: "sharded", results: []result{
			{label: "//:sharded_test", run: 1, shard: 1, attempt: 1, status: "PASSED", strategy: "linux-sandbox", outputs: plainOutputs},
			{label: "//:sharded_test", run: 1, shard: 2, attempt: 1, status: "PASSED", strategy: "linux-sandbox", outputs: plainOutputs},
		}, summary: map[string]string{"//:sharded_test": "PASSED"}, exitName: "SUCCESS"},
		{shape: "flaky", results: []result{
			{label: "//:flaky_test", run: 1, shard: 1, attempt: 1, status: "FAILED", strategy: "linux-sandbox", exitCode: 1, outputs: flakyOutputs},
			{label: "//:flaky_test", run: 1, shard: 1, attempt: 2, status: "PASSED", strategy: "linux-sandbox", outputs: flakyOutputs},
		}, summary: map[string]string{"//:flaky_test": "FLAKY"}, exitName: "SUCCESS"},
		{shape: "audit", results: three("linux-sandbox", false), exitName: "SUCCESS"},
		{shape: "action-cache-hit", results: []result{
			{label: "//:pass_test", run: 1, shard: 1, attempt: 1, status: "PASSED", cachedLocally: true, outputs: plainOutputs},
			{label: "//:reports_test", run: 1, shard: 1, attempt: 1, status: "PASSED", cachedLocally: true, outputs: reportOutputs},
			{label: ext, run: 1, shard: 1, attempt: 1, status: "PASSED", cachedLocally: true, outputs: plainOutputs},
		}, exitName: "SUCCESS"},
	}
	for _, row := range rows {
		t.Run(row.shape, func(t *testing.T) {
			t.Parallel()
			s := readShape(t, row.shape)
			if s.Started == nil || s.Started.UUID == "" || s.Started.Command != "test" {
				t.Fatalf("BuildStarted %+v, want a uuid and the command test", s.Started)
			}
			log, err := execlog.ReadFile(filepath.Join(shapeDir(row.shape), "execution-log.binpb.zst"))
			if err != nil {
				t.Fatal(err)
			}
			if log.Invocation == nil || log.Invocation.ID != s.Started.UUID {
				t.Errorf("BuildStarted.uuid %s, and the compact log's Invocation is %+v", s.Started.UUID, log.Invocation)
			}
			if !s.LastMessage || s.Finished == nil || s.Finished.ExitName != row.exitName {
				t.Errorf("last message %v, BuildFinished %+v, want exit %s", s.LastMessage, s.Finished, row.exitName)
			}
			var got []result
			lastEvent := -1
			for _, r := range s.TestResults {
				if r.Event <= lastEvent {
					t.Errorf("TestResult events out of order: %d after %d", r.Event, lastEvent)
				}
				lastEvent = r.Event
				var names []string
				for _, o := range r.Outputs {
					names = append(names, o.Name)
					if o.Kind != bep.FileURI || !strings.HasPrefix(o.URI, "file:///") {
						t.Errorf("%s %s: reference %+v, want a file:// URI (--nobuild_event_json_file_path_conversion)", r.ID.Label, o.Name, o)
					}
				}
				if r.ID.Configuration == "" {
					t.Errorf("%s: no configuration id", r.ID.Label)
				}
				got = append(got, result{
					label: r.ID.Label, run: r.ID.Run, shard: r.ID.Shard, attempt: r.ID.Attempt, status: r.Status,
					cachedLocally: r.CachedLocally, strategy: r.ExecutionInfo.Strategy, cachedRemotely: r.ExecutionInfo.CachedRemotely,
					exitCode: r.ExecutionInfo.ExitCode, outputs: strings.Join(names, ","),
				})
			}
			order := func(a, b result) int { return strings.Compare(a.String(), b.String()) }
			want := slices.Clone(row.results)
			slices.SortFunc(want, order)
			slices.SortFunc(got, order)
			if !slices.Equal(got, want) {
				t.Errorf("test results:\n got %v\nwant %v", got, want)
			}
			for _, r := range row.results {
				configured := slices.IndexFunc(s.Configured, func(c bep.Configured) bool { return c.Label == r.label && c.Aspect == "" })
				if configured < 0 || s.Configured[configured].TargetKind != "sh_test rule" {
					t.Errorf("%s: no TargetConfigured of kind sh_test rule", r.label)
				}
				completed := slices.IndexFunc(s.Completed, func(c bep.Completed) bool { return c.Label == r.label })
				if completed < 0 || !s.Completed[completed].Success || s.Completed[completed].Configuration == "" {
					t.Errorf("%s: no successful TargetCompleted with a configuration", r.label)
				}
			}
			for label, status := range row.summary {
				summary := slices.IndexFunc(s.TestSummaries, func(ts bep.TestSummary) bool { return ts.Label == label })
				if summary < 0 || s.TestSummaries[summary].OverallStatus != status {
					t.Errorf("%s: TestSummary %v, want overall status %s", label, s.TestSummaries, status)
				}
			}
		})
	}
}

func TestResultIdentityKeepsConfigurationRunShardAndAttempt(t *testing.T) {
	t.Parallel()
	for _, shape := range []string{"flaky", "sharded"} {
		s := readShape(t, shape)
		if len(s.TestResults) != 2 {
			t.Fatalf("%s: %d results, want 2", shape, len(s.TestResults))
		}
		a, b := s.TestResults[0].ID, s.TestResults[1].ID
		if a == b {
			t.Errorf("%s: two results with one identity %+v", shape, a)
		}
		if a.Label != b.Label || a.Configuration != b.Configuration || a.Run != b.Run {
			t.Errorf("%s: %+v and %+v differ in more than shard or attempt", shape, a, b)
		}
		// The configuration id is the one of the target's TargetCompleted, Bazel's own value.
		completed := slices.IndexFunc(s.Completed, func(c bep.Completed) bool { return c.Label == a.Label })
		if completed < 0 || s.Completed[completed].Configuration != a.Configuration || len(a.Configuration) != 64 {
			t.Errorf("%s: configuration %q, and TargetCompleted's is %v", shape, a.Configuration, s.Completed)
		}
	}
	flaky := readShape(t, "flaky")
	if a, b := flaky.TestResults[0].ID, flaky.TestResults[1].ID; a.Attempt != 1 || b.Attempt != 2 || a.Shard != b.Shard {
		t.Errorf("flaky: attempts %d and %d of shards %d and %d, want attempts 1 and 2 of one shard", a.Attempt, b.Attempt, a.Shard, b.Shard)
	}
	sharded := readShape(t, "sharded")
	shards := []int32{sharded.TestResults[0].ID.Shard, sharded.TestResults[1].ID.Shard}
	slices.Sort(shards)
	if !slices.Equal(shards, []int32{1, 2}) || sharded.TestResults[0].ID.Attempt != 1 || sharded.TestResults[1].ID.Attempt != 1 {
		t.Errorf("sharded: %+v, want shards 1 and 2 of attempt 1", sharded.TestResults)
	}
}

// The replay (tools/bazelci/cmd/bazel-replay) takes each test's time from its duration; the start
// is kept beside it.
func TestResultKeepsAttemptStartAndDuration(t *testing.T) {
	t.Parallel()
	s := readShape(t, "cold")
	i := slices.IndexFunc(s.TestResults, func(r bep.TestResult) bool { return r.ID.Label == "//:pass_test" })
	if i < 0 {
		t.Fatalf("cold: no TestResult of //:pass_test in %+v", s.TestResults)
	}
	r := s.TestResults[i]
	if want := time.Date(2026, 12, 5, 22, 23, 53, 503_000_000, time.UTC); !r.Start.Equal(want) || r.Duration != 288*time.Millisecond {
		t.Errorf("cold //:pass_test: start %v and duration %v, want %v and 288ms (testAttemptStart, testAttemptDuration)", r.Start, r.Duration, want)
	}
}

func TestReportReferencesWithSameNameStayDistinct(t *testing.T) {
	t.Parallel()
	s := readShape(t, "flaky")
	first, second := s.TestResults[0], s.TestResults[1]
	if len(first.Outputs) != len(second.Outputs) || len(first.Outputs) == 0 {
		t.Fatalf("%d and %d references", len(first.Outputs), len(second.Outputs))
	}
	for i := range first.Outputs {
		a, b := first.Outputs[i], second.Outputs[i]
		if a.Name != b.Name {
			t.Errorf("reference %d is %s in one attempt and %s in the other", i, a.Name, b.Name)
		}
		if a.URI == b.URI || a.Equal(b) {
			t.Errorf("%s: both attempts reference %s", a.Name, a.URI)
		}
	}
	if !strings.Contains(first.Outputs[0].URI, "/test_attempts/attempt_1.log") {
		t.Errorf("attempt 1's test.log is %s, want test_attempts/attempt_1.log", first.Outputs[0].URI)
	}
	// The retry artifact keeps each reference with its own result and its own copy.
	a := readArtifact(t, "retry")
	paths := map[string]bep.ResultID{}
	for _, r := range a.Manifest.Results {
		for _, rep := range r.Reports {
			if rep.Reference.Name != "test.log" {
				continue
			}
			if other, ok := paths[rep.Path]; ok {
				t.Errorf("%s holds the test.log of %+v and of %+v", rep.Path, other, r.Result)
			}
			paths[rep.Path] = r.Result
		}
	}
	if len(paths) != 2 {
		t.Errorf("test.log copies: %v, want one per attempt", paths)
	}
}

func TestInvocationSetupRejectsNegativeAndOverflowingMilliseconds(t *testing.T) {
	t.Parallel()
	for _, value := range []string{"-1", "-9223372036854775808", "9223372036855", "9223372036854775807", "9223372036854775808"} {
		for _, encoded := range []string{value, `"` + value + `"`} {
			stream := `{"id":{"buildMetrics":{}},"buildMetrics":{"timingMetrics":{"actionsExecutionStartInMs":` + encoded + `}}}`
			if s, err := bep.Read(strings.NewReader(stream)); err == nil || s != nil {
				t.Fatalf("invalid setup %s produced usable measurements: stream %v, error %v", encoded, s, err)
			}
		}
	}
}

func TestInvocationSetupAcceptsZeroAndLargestRepresentableMilliseconds(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		value string
		want  time.Duration
	}{
		{"0", 0},
		{"9223372036854", 9223372036854 * time.Millisecond},
	} {
		for _, encoded := range []string{tc.value, `"` + tc.value + `"`} {
			stream := `{"id":{"buildMetrics":{}},"buildMetrics":{"timingMetrics":{"actionsExecutionStartInMs":` + encoded + `}}}`
			s, err := bep.Read(strings.NewReader(stream))
			if err != nil {
				t.Fatal(err)
			}
			if s.ActionsStart == nil || *s.ActionsStart != tc.want {
				t.Fatalf("valid setup %s: got %v, want %v", encoded, s.ActionsStart, tc.want)
			}
		}
	}
}
