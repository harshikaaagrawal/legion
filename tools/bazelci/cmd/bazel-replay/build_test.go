package main

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/legion/tools/bazelci/execlog"
)

// buildFixture is a hand-computed scheduler control, not a captured log. One build action
// makes an input of the test. Both labels read BUILD.bazel; only the test reads inputs_test.sh.
func buildFixture(t *testing.T) *Replay {
	t.Helper()
	c := ci(archX86, "//:inputs_test")
	logs := NewLogs()
	logs.spawns = []spawnRec{
		{label: "//:datadir", seconds: 100, timed: true, outs: []blob{{"built", "built-hash", 8}}},
		{label: c.Label, test: true, shard: 1, deps: []dep{{producer: 0, blob: blob{"built", "built-hash", 8}}}},
	}
	logs.tests[c], logs.needs[c] = []int32{1}, []int32{0}
	start := time.Unix(1000000, 0).UTC()
	return &Replay{
		Graph: capturedGraph(t), Logs: logs,
		Runs:  []Run{{ID: 1, PR: 7, Event: eventMergeGroup, Start: start, End: start.Add(time.Hour), Mapped: true, Merged: true, Tree: map[string]string{"BUILD.bazel": "changed"}}},
		Jobs:  []Job{ciJob("shard-x86-64-1", archX86, 1, 120, c.Label)},
		Times: Times{c: {300}}, Upload: 100,
	}
}

func replayResult(t *testing.T, rp *Replay) *Result {
	t.Helper()
	r, err := rp.Run()
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestReplayMeasuredBuildThenTestAndCacheServedBuild(t *testing.T) {
	for _, tc := range []struct {
		name        string
		tree        map[string]string
		build, wall float64
	}{
		{"miss", map[string]string{"BUILD.bazel": "changed"}, 100, 520},
		{"served build", map[string]string{"inputs_test.sh": "changed"}, 0, 420},
		{"all served", nil, 0, 120},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rp := buildFixture(t)
			rp.Runs[0].Tree = tc.tree
			res := replayResult(t, rp)
			for _, p := range []writePath{pathUpload, pathPerTest} {
				r := res.Path(p).Run(1)
				if !near(r.BuildExecuted, tc.build) || !near(r.Wall, tc.wall) || !near(r.Runner, tc.wall) {
					t.Fatalf("%s: %+v; want build %v s, wall and runner %v s", p, r, tc.build, tc.wall)
				}
			}
			// Cold always executes 100 build seconds plus 300 test seconds after 120 fixed.
			if r := res.Path(pathCold).Run(1); r.BuildExecuted != 100 || r.Executed != 300 || r.Wall != 520 || r.Runner != 520 {
				t.Fatalf("cold: %+v", r)
			}
		})
	}
}

func TestReplayMergeGroupRepeatsPRBuildWork(t *testing.T) {
	for _, tc := range []struct {
		name     string
		pr       int
		changed  bool
		repeated float64
	}{
		{"same PR and inputs", 7, false, 100},
		{"different PR", 8, false, 0},
		{"different inputs", 7, true, 0},
		{"unknown PR", 0, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rp := buildFixture(t)
			pr, mg := rp.Runs[0], rp.Runs[0]
			pr.Event, pr.Merged = eventPullRequest, false
			mg.ID, mg.PR, mg.Start = 2, tc.pr, pr.Start.Add(1000*time.Second)
			if tc.changed {
				mg.Tree = map[string]string{"BUILD.bazel": "different"}
			}
			rp.Runs = []Run{pr, mg}
			res := replayResult(t, rp)
			for _, p := range []writePath{pathCold, pathUpload, pathPerTest} {
				r := res.Path(p).Run(2)
				if r.BuildExecuted != 100 || r.BuildRepeatedPR != tc.repeated || r.RanAgain != 0 {
					t.Fatalf("%s: %+v", p, r)
				}
				if !tc.changed && p != pathCold && (r.Executed != 0 || r.Wall != 220) {
					t.Fatalf("PR tests should serve the group, but its build must execute: %+v", r)
				}
			}
			if !tc.changed && !near(res.RunnerMinutesPerMerged(pathUpload), 740.0/60) {
				t.Fatalf("PR 520 + group 220 runner seconds: %v minutes", res.RunnerMinutesPerMerged(pathUpload))
			}
		})
	}
}

func TestReplayBuildMinutesPerMergedChange(t *testing.T) {
	for _, merged := range []bool{false, true} {
		t.Run(fmt.Sprintf("merged=%v", merged), func(t *testing.T) {
			rp := buildFixture(t)
			pr, mg := rp.Runs[0], rp.Runs[0]
			pr.Event, pr.Merged = eventPullRequest, false
			mg.ID, mg.Start, mg.Merged = 2, pr.Start.Add(1000*time.Second), merged
			rp.Runs = []Run{pr, mg}
			res := replayResult(t, rp)
			for _, p := range []writePath{pathCold, pathUpload, pathPerTest} {
				wantExecuted, wantRepeated, wantRunner := 0.0, 0.0, 0.0
				if merged {
					wantExecuted, wantRepeated = 200.0/60, 100.0/60
					wantRunner = 740.0 / 60
					if p == pathCold {
						wantRunner = 1040.0 / 60
					}
				}
				if got := res.RunnerMinutesPerMerged(p); !near(got, wantRunner) {
					t.Errorf("%s: total runner-minutes %v, want %v", p, got, wantRunner)
				}
				executed, repeated := res.BuildMinutesPerMerged(p)
				if !near(executed, wantExecuted) || !near(repeated, wantRepeated) {
					t.Errorf("%s: build runner-minutes %v, %v; want %v, %v", p, executed, repeated, wantExecuted, wantRepeated)
				}
			}
		})
	}
}

func TestResultMinutesPerMergedUsesAllRunsAndOneDenominator(t *testing.T) {
	res := &Result{Merged: 2}
	res.Paths[pathUpload].Runs = []RunResult{
		{Runner: 600, BuildExecuted: 180, BuildRepeatedPR: 60},
		{Runner: 300, BuildExecuted: 120, BuildRepeatedPR: 30},
	}
	if got := res.RunnerMinutesPerMerged(pathUpload); got != 7.5 {
		t.Errorf("runner minutes per merged = %v, want 7.5", got)
	}
	if executed, repeated := res.BuildMinutesPerMerged(pathUpload); executed != 2.5 || repeated != .75 {
		t.Errorf("build minutes per merged = %v, %v; want 2.5, .75", executed, repeated)
	}
	for _, r := range []*Result{res, {}} {
		r.Merged = 0
		if got := r.RunnerMinutesPerMerged(pathUpload); got != 0 {
			t.Errorf("zero merges gave %v runner minutes, want 0", got)
		}
		if executed, repeated := r.BuildMinutesPerMerged(pathUpload); executed != 0 || repeated != 0 {
			t.Errorf("zero merges gave %v, %v build minutes, want 0, 0", executed, repeated)
		}
	}
}

func TestReplayBuildDependenciesUseJobCores(t *testing.T) {
	for _, tc := range []struct {
		cores int
		wall  float64
	}{{1, 600}, {2, 450}, {3, 450}} {
		rp := buildFixture(t)
		rp.Jobs[0].Cores, rp.Jobs[0].Fixed = tc.cores, 0
		// A(100) -> B(200), independent C(150), then D(50) waits for B and C.
		// One core: builds end at 500; two or more: A/C at 0, B at 100, D at 300,
		// then the 100-second test at 350. Dependencies, not a sum/core estimate.
		rp.Logs.spawns = []spawnRec{
			{label: "//:datadir", seconds: 100, timed: true},
			{label: "//:datadir", seconds: 200, timed: true, deps: []dep{{producer: 0}}},
			{label: "//:gen", seconds: 150, timed: true},
			{label: "//:datadir", seconds: 50, timed: true, deps: []dep{{producer: 1}, {producer: 2}}},
			{label: "//:inputs_test", test: true, shard: 1, deps: []dep{{producer: 3}}},
		}
		c := ci(archX86, "//:inputs_test")
		rp.Logs.tests[c], rp.Logs.needs[c], rp.Times[c] = []int32{4}, []int32{0, 1, 2, 3}, []float64{100}
		res := replayResult(t, rp)
		for _, p := range []writePath{pathCold, pathUpload, pathPerTest} {
			r := res.Path(p).Run(1)
			if r.Wall != tc.wall || r.Runner != tc.wall || r.BuildExecuted != 500 || r.Executed != 100 {
				t.Fatalf("%d cores, %s: %+v", tc.cores, p, r)
			}
		}
	}
}

func TestReplayBuildVisibilityStartsAtCompletion(t *testing.T) {
	for _, tc := range []struct{ start, upload, perAction float64 }{{50, 100, 100}, {150, 100, 0}, {750, 0, 0}} {
		rp := buildFixture(t)
		rp.Jobs[0].Fixed = 0
		rp.Times[ci(archX86, "//:inputs_test")] = []float64{500}
		a, b := rp.Runs[0], rp.Runs[0]
		b.ID, b.Start = 2, a.Start.Add(time.Duration(tc.start)*time.Second)
		rp.Runs = []Run{a, b}
		res := replayResult(t, rp)
		for p, want := range map[writePath]float64{pathUpload: tc.upload, pathPerTest: tc.perAction} {
			if got := res.Path(p).Run(2).BuildExecuted; got != want {
				t.Fatalf("arrival %v, %s: build %v s, want %v", tc.start, p, got, want)
			}
		}
	}
}

func TestReplayCancellationDuringBuild(t *testing.T) {
	rp := buildFixture(t)
	rp.Runs[0].Conclusion, rp.Runs[0].End = "cancelled", rp.Runs[0].Start.Add(170*time.Second)
	res := replayResult(t, rp)
	for _, p := range []writePath{pathCold, pathUpload, pathPerTest} {
		r := res.Path(p).Run(1)
		if r.Wall != 170 || r.Runner != 170 || r.BuildExecuted != 50 || r.Executed != 0 || res.Path(p).Cost.Writes != 0 {
			t.Fatalf("cancelled build must charge its partial execution and publish nothing: %s %+v, %+v", p, r, res.Path(p).Cost)
		}
	}
	// A cancelled PR did not finish the action, so it is not completed work the group repeats.
	pr, mg := rp.Runs[0], rp.Runs[0]
	pr.Event, pr.Merged = eventPullRequest, false
	mg.ID, mg.Conclusion, mg.Start = 2, "success", pr.Start.Add(200*time.Second)
	rp.Runs = []Run{pr, mg}
	res = replayResult(t, rp)
	if r := res.Path(pathPerTest).Run(2); r.BuildRepeatedPR != 0 || r.BuildExecuted != 100 {
		t.Fatalf("partial PR build supplied a completed result: %+v", r)
	}
}

func TestReplayExecutedBuildMetricProvenance(t *testing.T) {
	for _, shapes := range [][]string{{"cold"}, {"disk-hit"}, {"cold", "disk-hit"}, {"disk-hit", "cold"}, {"remote-hit", "cold", "disk-hit"}} {
		logs := NewLogs()
		executed := false
		for _, shape := range shapes {
			l := capturedLog(t, shape)
			logs.Add(l, archX86, "ci")
			executed = executed || shape == "cold"
		}
		rp := buildFixture(t)
		rp.Logs, rp.Times = logs, nil
		rp.Jobs = []Job{{Name: "build", Arch: archX86, Cores: 1, Groups: []Group{{"ci", "build", []string{"//:gen"}}}}}
		res := replayResult(t, rp)
		want := 0.0
		if executed {
			want = .218 // Captured cold Genrule's total/execution wall time, not .181 lookup.
		}
		r := res.Path(pathCold).Run(1)
		if !near(r.BuildExecuted, want) || !near(r.Runner, want) || (len(res.Missing) == 0) != executed {
			t.Fatalf("%v: build %+v, missing %v; want %v s and executed=%v", shapes, r, res.Missing, want, executed)
		}
	}
}

// nativeCapture puts unmodified captured streams under the producer's invocation directories.
func nativeCapture(t *testing.T, root, configuration, shape string) {
	t.Helper()
	inv := filepath.Join(root, configuration+"-0000")
	if err := os.MkdirAll(inv, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"bep.json", "execution-log.binpb.zst"} {
		source, err := filepath.Abs(capturedFile(shape, name))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(source, filepath.Join(inv, name)); err != nil {
			t.Fatal(err)
		}
	}
}

func TestReplayCountsFixedSetupOnceAndLaterInvocations(t *testing.T) {
	dir := t.TempDir()
	nativeCapture(t, dir, "first", "cold")
	nativeCapture(t, dir, "later", "cold")
	jobs := []Job{{Name: "build-and-test", Arch: archX86, Groups: []Group{
		{"first", "build", []string{"//:gen"}}, {"later", "test", []string{"//:pass_test"}},
	}}}
	costs := &FixedCosts{Cores: map[string]int{archX86: 1}, Jobs: map[string]fixedCost{
		"changes": {StartToFirstAction: 20, Analysis: 15}, "default": {StartToFirstAction: 120, Analysis: 70},
	}}
	if err := costs.apply(jobs); err != nil {
		t.Fatal(err)
	}
	times, sizes, logs, _, err := ReadResults(dir, jobs)
	if err != nil {
		t.Fatal(err)
	}
	rp := buildFixture(t)
	rp.Jobs, rp.Times, rp.Sizes, rp.Logs, rp.Changes = jobs, times, sizes, logs, costs.changes()
	res := replayResult(t, rp)
	// changes 20 + fixed 120 (not 190) + gen .218 + later invocation 13.138
	// (not analysis 4.184 added to it) + test .288 = 153.644 runner/wall seconds.
	if r := res.Path(pathCold).Run(1); !near(r.Wall, 153.644) || !near(r.Runner, 153.644) || !near(r.BuildExecuted, .218) || !near(r.Executed, .288) || len(res.Missing) != 0 {
		t.Fatalf("sequential measured invocations: %+v; missing %v", r, res.Missing)
	}
	delete(logs.setup, profile{archX86, "later"})
	res = replayResult(t, rp)
	if len(res.Missing) == 0 || res.Estimate(time.Time{}, time.Time{}).Complete {
		t.Fatal("missing later-invocation setup was treated as complete evidence")
	}
}

func TestReplayBuildForksExecuteWithoutCache(t *testing.T) {
	rp := buildFixture(t)
	rp.Runs[0].Event, rp.Runs[0].Fork, rp.Runs[0].Tree = eventPullRequest, true, nil
	res := replayResult(t, rp)
	for _, p := range []writePath{pathCold, pathUpload, pathPerTest} {
		if r := res.Path(p).Run(1); r.BuildExecuted != 100 || r.Executed != 300 || r.Runner != 520 || res.Path(p).Cost != (CacheCost{}) {
			t.Fatalf("fork: %s %+v, cost %+v", p, r, res.Path(p).Cost)
		}
	}
}

func TestReplayCancellationKeepsOnlyCompletedBuildActions(t *testing.T) {
	rp := buildFixture(t)
	rp.Jobs[0].Fixed = 0
	c := ci(archX86, "//:inputs_test")
	rp.Logs.spawns = []spawnRec{
		{label: "//:datadir", seconds: 40, timed: true},
		{label: "//:datadir", seconds: 60, timed: true, deps: []dep{{producer: 0}}},
		{label: c.Label, test: true, shard: 1, deps: []dep{{producer: 1}}},
	}
	rp.Logs.tests[c], rp.Logs.needs[c] = []int32{2}, []int32{0, 1}
	a, b := rp.Runs[0], rp.Runs[0]
	a.Conclusion, a.End = "cancelled", a.Start.Add(80*time.Second)
	b.ID, b.Start = 2, a.Start.Add(90*time.Second)
	rp.Runs = []Run{a, b}
	res := replayResult(t, rp)
	for p, build := range map[writePath]float64{pathUpload: 100, pathPerTest: 60} {
		first, later := res.Path(p).Run(1), res.Path(p).Run(2)
		if first.BuildExecuted != 80 || first.Executed != 0 || first.Wall != 80 || later.BuildExecuted != build {
			t.Fatalf("%s: cancelled %+v; later %+v", p, first, later)
		}
	}
}

func TestReplayBuildProducersUseArtifactPathsNotContentAlone(t *testing.T) {
	for _, collision := range []string{"build_output", "source_input"} {
		t.Run(collision, func(t *testing.T) {
			log := capturedLog(t, "variants", "baseline")
			consumer := log.TestSpawns("//:inputs_test")[0]
			var digest *execlog.Digest
			if collision == "build_output" {
				for _, spawn := range log.Spawns {
					if spawn.TargetLabel == "//:datadir" {
						digest = spawn.OutputFiles[0].Digest
					}
				}
			} else {
				for _, in := range log.Inputs(consumer) {
					if in.Kind == execlog.InputFile && strings.HasSuffix(in.Path, "/inputs_test.sh") {
						digest = in.Digest
						break
					}
				}
			}
			if digest == nil {
				t.Fatal("capture lacks the input whose bytes collide")
			}
			// Derive an unrelated build from the decoded test, preserving every real input
			// association. Its new output has identical bytes at a different artifact path.
			// Appending it last makes a digest-only producer map select this wrong producer.
			derived := *consumer
			derived.TargetLabel, derived.Mnemonic = "//:gen", "DerivedBuild"
			output := "bazel-out/k8-fastbuild/bin/unrelated/" + collision
			derived.Args = append(slices.Clone(consumer.Args), "--derived-output", output)
			derived.Outputs = []string{output}
			derived.OutputFiles = []execlog.Input{{Kind: execlog.InputFile, Path: output, Digest: digest}}
			log.Spawns = append(log.Spawns, derived)
			logs := NewLogs()
			logs.Add(log, archX86, "ci")
			logs.Add(log, archX86, "same-inputs")
			c, shared := ci(archX86, "//:inputs_test"), Configured{archX86, "same-inputs", "//:inputs_test"}
			builds := logs.builds([]Configured{c})
			if len(builds) != 1 || logs.spawns[builds[0]].label != "//:datadir" {
				t.Fatalf("the consumer must retain only its actual datadir producer, not unrelated equal bytes: %v", builds)
			}
			rp := buildFixture(t)
			rp.Logs = logs
			rp.Jobs = []Job{{Name: "build-and-test", Arch: archX86, Cores: 1, Groups: []Group{
				{"ci", "test", []string{c.Label}}, {"same-inputs", "test", []string{shared.Label}},
			}}}
			rp.Times = Times{c: {300}, shared: {300}}
			res := replayResult(t, rp)
			// The real captured datadir takes .105 s. The unrelated derived spawn takes
			// .230 s and must not enter the closure. Equal keys still share across profiles.
			for p, tests := range map[writePath]float64{pathCold: 600, pathPerTest: 300} {
				r := res.Path(p).Run(1)
				if !near(r.BuildExecuted, .105) || !near(r.Executed, tests) || !near(r.Wall, tests+.105) {
					t.Fatalf("%s: wrong producer changed execution: %+v", p, r)
				}
			}
		})
	}
}
