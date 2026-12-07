package main

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/sjawhar/legion/tools/bazelci/execlog"
)

// The fixtures: tools/bazelci/testdata/replay holds real ci.yaml runs as `gh api` printed them
// (its README.md has the commands), and tools/bazelci/testdata/bazel/query holds a real
// `bazel query 'deps(//...)' --output=streamed_jsonproto` of capture-ws, whose sh_test targets
// //:fail_test, //:pass_test, ... each read their own script.
var (
	replayData = filepath.Join("..", "..", "testdata", "replay")
	queryDump  = filepath.Join("..", "..", "testdata", "bazel", "query", "deps.streamed_jsonproto")
)

// The captured merge-group builds: a queue of five, each built on the head of the one ahead
// (runs-merge_group.json).
const (
	buildPR6948 = 47351544112 // started 14:12:51, base e0dd33c2, head 0d51350d
	buildPR6713 = 47351547631 // started 14:12:52, base 0d51350d
	buildPR6762 = 47351551676 // started 14:12:54, base d98e25a0 (PR 6713's head)
	buildPR3729 = 47362507008 // started 15:13:55
	prRun7674   = 47349464817 // a pull-request run of runs-pull_request.json, started 14:00:55
)

func capturedGraph(t *testing.T) *Graph {
	t.Helper()
	g, err := ReadGraphFile(queryDump)
	if err != nil {
		t.Fatal(err)
	}
	return g
}

func capturedFile(parts ...string) string {
	return filepath.Join(append([]string{"..", "..", "testdata", "bazel"}, parts...)...)
}

func capturedLog(t *testing.T, parts ...string) *execlog.Log {
	t.Helper()
	log, err := execlog.ReadFile(capturedFile(append(parts, "execution-log.binpb.zst")...))
	if err != nil {
		t.Fatal(err)
	}
	return log
}

// capturedRuns returns the runs of a capture with the ids given, in that order, each mapped to
// the tree given beside it (the content of each file that differs from the window's base).
func capturedRuns(t *testing.T, file string, ids []int64, trees []map[string]string) []Run {
	t.Helper()
	all, err := ReadRunFiles([]string{filepath.Join(replayData, file)})
	if err != nil {
		t.Fatal(err)
	}
	var out []Run
	for i, id := range ids {
		j := slices.IndexFunc(all, func(r Run) bool { return r.ID == id })
		if j < 0 {
			t.Fatalf("%s holds no run %d", file, id)
		}
		r := all[j]
		r.Tree, r.Mapped = trees[i], true
		r.Merged = r.Event == eventMergeGroup && r.Conclusion == "success"
		for p := range r.Tree {
			r.Change = append(r.Change, p)
		}
		out = append(out, r)
	}
	return out
}

func near(a, b float64) bool { return math.Abs(a-b) < 1e-6 }

// ci is label's configured target in the configuration ci on arch.
func ci(arch, label string) Configured { return Configured{arch, "ci", label} }

// ciJob is a job whose one group tests the labels in the configuration ci.
func ciJob(name, arch string, cores int, fixed float64, labels ...string) Job {
	return Job{Name: name, Arch: arch, Cores: cores, Fixed: fixed, Groups: []Group{{Configuration: "ci", Command: "test", Labels: labels}}}
}

// writeShardPlan writes a shard-plan envelope and each label file at its path relative to the
// plan's directory. It returns the plan's path.
func writeShardPlan(t *testing.T, plan string, labels map[string]string) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "shard-plan")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	for path, body := range labels {
		full := filepath.Join(dir, filepath.FromSlash(path))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	path := filepath.Join(dir, "shard-plan.json")
	if err := os.WriteFile(path, []byte(plan), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

// twoBuilds replays c-replay's fixture: two merge-group builds in flight, the one behind built on
// the one ahead. Both reach T (//:pass_test, 300 s): the build ahead's change edits pass_test.sh,
// which the build behind's tree holds unchanged, so T has one key in both. The build behind's own
// change edits fail_test.sh, so it first runs S (//:fail_test, s seconds) on the same one-core
// shard, and reaches T at its start plus 180 s plus s. The build ahead also runs U
// (//:timeout_test, 1800 s) on a second shard, so it ends at its start plus 1980 s, and its
// upload 300 s later. It returns the seconds of the build behind that run again under the upload
// job and under writes as each test ends.
func twoBuilds(t *testing.T, s float64) (upload, perTest float64) {
	t.Helper()
	runs := capturedRuns(t, "runs-merge_group.json", []int64{buildPR6948, buildPR6713}, []map[string]string{
		{"pass_test.sh": "ahead", "timeout_test.sh": "ahead"},
		{"pass_test.sh": "ahead", "timeout_test.sh": "behind", "fail_test.sh": "behind"},
	})
	if runs[1].BaseSHA != runs[0].HeadSHA || runs[1].Start.Sub(runs[0].Start).Seconds() != 1 {
		t.Fatalf("the build behind is not built on the build ahead and started a second after it: %+v", runs)
	}
	rp := &Replay{
		Runs:  runs,
		Graph: capturedGraph(t),
		Jobs: []Job{
			ciJob("shard-x86-64-1", archX86, 1, 120, "//:fail_test", "//:pass_test"),
			ciJob("shard-x86-64-2", archX86, 1, 120, "//:timeout_test"),
		},
		Times:   Times{ci(archX86, "//:fail_test"): {s}, ci(archX86, "//:pass_test"): {300}, ci(archX86, "//:timeout_test"): {1800}},
		Changes: 60,
		Upload:  300,
	}
	res := replayResult(t, rp)
	return res.Path(pathUpload).Run(buildPR6713).RanAgain, res.Path(pathPerTest).Run(buildPR6713).RanAgain
}

// uploadOnly is c-replay's verdict: T's seconds count as run again under the upload job and not
// under writes as each test ends. Under both paths, or under neither, it fails.
func uploadOnly(upload, perTest, tSeconds float64) error {
	switch {
	case near(upload, tSeconds) && near(perTest, 0):
		return nil
	case near(upload, tSeconds) && near(perTest, tSeconds):
		return fmt.Errorf("T counts under both paths (%v s and %v s)", upload, perTest)
	case near(upload, 0) && near(perTest, 0):
		return fmt.Errorf("T counts under neither path")
	}
	return fmt.Errorf("run again: %v s under the upload job and %v s under writes as each test ends, want %v and 0", upload, perTest, tSeconds)
}

func TestReplayTwoBuildsInFlight(t *testing.T) {
	// S takes 600 s: the build behind reaches T at 781 s, after the build ahead ran T (180 s to
	// 480 s) and before the build ahead ended (1,980 s) and its upload ended (2,280 s).
	upload, perTest := twoBuilds(t, 600)
	if err := uploadOnly(upload, perTest, 300); err != nil {
		t.Errorf("c-replay's fixture: %v", err)
	}
	// The negative control: where the build behind reaches T while the build ahead still runs it
	// (S 100 s, T reached at 281 s), it counts under both; where it reaches T after the build
	// ahead's upload ended (S 3,000 s, at 3,181 s), under neither. The verdict refuses each.
	for _, c := range []struct {
		name            string
		s               float64
		upload, perTest float64
	}{{"both", 100, 300, 300}, {"neither", 3000, 0, 0}} {
		upload, perTest := twoBuilds(t, c.s)
		if !near(upload, c.upload) || !near(perTest, c.perTest) {
			t.Errorf("%s: run again %v s and %v s, want %v and %v", c.name, upload, perTest, c.upload, c.perTest)
		}
		if err := uploadOnly(upload, perTest, 300); err == nil {
			t.Errorf("%s: the verdict passes a fixture that counts T under %s", c.name, c.name)
		}
	}
}

// threeBuildReplay has three merge-group builds in flight. Each changes one test's inputs.
// The jobs run fail (100 s), pass (200 s) and timeout (400 s) on two one-core runners.
func threeBuildReplay(t *testing.T) *Replay {
	t.Helper()
	runs := capturedRuns(t, "runs-merge_group.json", []int64{buildPR6948, buildPR6713, buildPR6762}, []map[string]string{
		{"pass_test.sh": "6948"},
		{"pass_test.sh": "6948", "fail_test.sh": "6713"},
		{"pass_test.sh": "6948", "fail_test.sh": "6713", "timeout_test.sh": "6762"},
	})
	return &Replay{
		Runs:  runs,
		Graph: capturedGraph(t),
		Jobs: []Job{
			ciJob("shard-x86-64-1", archX86, 1, 120, "//:fail_test", "//:pass_test"),
			ciJob("shard-arm64-1", archArm, 1, 120, "//:timeout_test"),
		},
		Times:   Times{ci(archX86, "//:fail_test"): {100}, ci(archX86, "//:pass_test"): {200}, ci(archArm, "//:timeout_test"): {400}},
		Changes: 60,
		Upload:  600,
	}
}

func TestReplayColdAndWarmMinutes(t *testing.T) {
	res := replayResult(t, threeBuildReplay(t))
	if res.Merged != 3 {
		t.Fatalf("%d merged changes, want 3", res.Merged)
	}
	// Cold, each build runs everything: 60 + (120 + 300) + (120 + 400) = 1,000 s.
	// Warm under the upload job (starts 0, 1 and 3 s):
	//   - the first runs pass (180-380 s): 60 + 320 + 120 = 500 s;
	//   - the second runs fail (181-281 s) and pass again (281-481 s), since the first's results
	//     are readable only at 380 + 600 s: 60 + 420 + 120 = 600 s;
	//   - the third runs fail (183-283 s) and pass (283-483 s), neither readable yet, and timeout
	//     (183-583 s): 60 + 420 + 520 = 1,000 s.
	// Under writes as each test ends, no build reaches a test after the one ahead ended it, so
	// the runs are the same.
	want := map[writePath][]float64{pathCold: {1000, 1000, 1000}, pathUpload: {500, 600, 1000}, pathPerTest: {500, 600, 1000}}
	for p, runner := range want {
		var got []float64
		for _, r := range res.Path(p).Runs {
			got = append(got, r.Runner)
		}
		if !slices.EqualFunc(got, runner, near) {
			t.Errorf("%s: runner-seconds of the three builds %v, want %v", p, got, runner)
		}
	}
	for p, minutes := range map[writePath]float64{pathCold: 3000.0 / 60 / 3, pathUpload: 2100.0 / 60 / 3, pathPerTest: 2100.0 / 60 / 3} {
		if got := res.RunnerMinutesPerMerged(p); !near(got, minutes) {
			t.Errorf("%s: %v runner-minutes per merged change, want %v", p, got, minutes)
		}
	}
	// Run again under the upload job: the second build's pass (200 of its 700 test seconds), the
	// third's fail and pass (300 of 700).
	shares := res.Path(pathUpload).RanAgainShares()
	if !slices.EqualFunc(shares, []float64{0, 200.0 / 700, 300.0 / 700}, near) {
		t.Errorf("shares run again under the upload job %v, want 0, 2/7, 3/7", shares)
	}
}

func TestReplayWallTimeIsTheLongestJob(t *testing.T) {
	// One merge-group build whose change edits fail_test.sh, pass_test.sh and timeout_test.sh,
	// which reach two shards. The shard-plan envelope and fixed costs come from their files.
	plan := writeShardPlan(t, `{
  "head": "d679cfeb6efb6d31582c7a8b5ec4502cc63be8fd",
  "ci_base_sha": "0d51350de0ac78891abaf81b031eafd95655e418",
  "registry_mode": "head",
  "query_seconds": 12.5,
  "shard": [
    {
      "entry": "x86-64-1",
      "architecture": "x86-64",
      "runs_on": "ubuntu-24.04",
      "groups": [
        {
          "configuration": "x86-64-ci",
          "command": "test",
          "startup_flags": [],
          "flags": ["--config=ci-x86"],
          "labels_file": "shard-plan-labels/x86-64-1/x86-64-ci.txt",
          "count": 3
        }
      ]
    },
    {
      "entry": "arm64-1",
      "architecture": "arm64",
      "runs_on": "ubuntu-24.04-arm",
      "groups": [
        {
          "configuration": "arm64-ci",
          "command": "test",
          "startup_flags": [],
          "flags": [],
          "labels_file": "shard-plan-labels/arm64-1/arm64-ci.txt",
          "count": 1
        }
      ]
    }
  ],
  "browser": [],
  "lint": []
}
`, map[string]string{
		"shard-plan-labels/x86-64-1/x86-64-ci.txt": "//:fail_test\n//:flaky_test\n//:pass_test\n",
		"shard-plan-labels/arm64-1/arm64-ci.txt":   "//:timeout_test\n",
	})
	costs := filepath.Join(t.TempDir(), "fixed-costs.json")
	if err := os.WriteFile(costs, []byte(`{
  "upload_seconds": 300,
  "cores": {"x86_64": 2, "arm64": 1},
  "jobs": {
    "changes": {"start_to_first_action_seconds": 45, "analysis_seconds": 15},
    "default": {"start_to_first_action_seconds": 100, "analysis_seconds": 20},
    "shard-arm64-1": {"start_to_first_action_seconds": 70, "analysis_seconds": 20}
  }
}`), 0o644); err != nil {
		t.Fatal(err)
	}
	p, err := ReadShardPlan(plan)
	if err != nil {
		t.Fatal(err)
	}
	c, err := ReadFixedCosts(costs)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.apply(p.Jobs); err != nil {
		t.Fatal(err)
	}
	runs := capturedRuns(t, "runs-merge_group.json", []int64{buildPR3729}, []map[string]string{
		{"fail_test.sh": "3729", "pass_test.sh": "3729", "timeout_test.sh": "3729"},
	})
	x86 := func(label string) Configured { return Configured{archX86, "x86-64-ci", label} }
	rp := &Replay{
		Runs:    runs,
		Graph:   capturedGraph(t),
		Jobs:    p.Jobs,
		Times:   Times{x86("//:fail_test"): {200}, x86("//:flaky_test"): {250}, x86("//:pass_test"): {300}, Configured{archArm, "arm64-ci", "//:timeout_test"}: {500}},
		Changes: c.changes(),
		Upload:  c.Upload,
	}
	res := replayResult(t, rp)
	// Analysis is already inside start-to-first-action: changes 45 s, then fixed costs
	// 100 s (x86) and 70 s (arm). The x86 shard runs fail and pass together until 445 s;
	// the arm shard runs timeout from 115 to 615 s and is the longest job.
	r := res.Path(pathUpload).Run(buildPR3729)
	if !near(r.Wall, 615) || r.Longest != "shard-arm64-1" {
		t.Errorf("wall %v s, longest job %s; want 615 s and shard-arm64-1", r.Wall, r.Longest)
	}
	walls := res.WallMinutes(pathUpload, eventMergeGroup)
	if q50, q90 := quantile(walls, .5), quantile(walls, .9); !near(q50, 615.0/60) || !near(q90, 615.0/60) {
		t.Errorf("merge-group wall minutes p50 %v and p90 %v, want %v", q50, q90, 615.0/60)
	}
	// Runner-seconds: 45 + (445 - 45) + (615 - 45) = 1015.
	if !near(r.Runner, 1015) {
		t.Errorf("runner-seconds %v, want 1015", r.Runner)
	}
}

func TestReplayHeldBackSuitesOnlyInMergeGroups(t *testing.T) {
	// //:timeout_test stands for a held-back slow suite's target.
	runs := capturedRuns(t, "runs-pull_request.json", []int64{prRun7674}, []map[string]string{{}})
	runs = append(runs, capturedRuns(t, "runs-merge_group.json", []int64{buildPR3729}, []map[string]string{{}})...)
	rp := &Replay{
		Runs:  runs,
		Graph: capturedGraph(t),
		Jobs: []Job{
			ciJob("shard-x86-64-1", archX86, 1, 120, "//:fail_test", "//:pass_test"),
			ciJob("shard-x86-64-2", archX86, 1, 120, "//:timeout_test"),
		},
		HeldBack: map[string]bool{"//:timeout_test": true},
		Times:    Times{ci(archX86, "//:fail_test"): {100}, ci(archX86, "//:pass_test"): {200}, ci(archX86, "//:timeout_test"): {400}},
		Changes:  60,
		Upload:   300,
	}
	pr, mg := &rp.Runs[0], &rp.Runs[1]
	if pr.Event != eventPullRequest || mg.Event != eventMergeGroup {
		t.Fatalf("events %s and %s", pr.Event, mg.Event)
	}
	res := replayResult(t, rp)
	// Cold: the pull-request run executes 300 s and starts no job for the held-back target alone
	// (60 + 420 runner-seconds); the merge-group build executes 700 s (60 + 420 + 520).
	cold := res.Path(pathCold)
	for _, c := range []struct {
		id               int64
		executed, runner float64
	}{{prRun7674, 300, 480}, {buildPR3729, 700, 1000}} {
		r := cold.Run(c.id)
		if !near(r.Executed, c.executed) || !near(r.Runner, c.runner) || !near(r.TestSeconds, c.executed) {
			t.Errorf("run %d (%s): executed %v s, test seconds %v, runner %v s; want %v, %v and %v", c.id, r.Run.Event, r.Executed, r.TestSeconds, r.Runner, c.executed, c.executed, c.runner)
		}
	}
}
