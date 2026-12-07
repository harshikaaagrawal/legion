package main

import (
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestShardPlanReadsEntriesGroupsAndRelativeLabels(t *testing.T) {
	g := func(configuration, command, file string, count int) planGroup {
		return planGroup{Configuration: configuration, Command: command, StartupFlags: []string{"--host_jvm_args=-Xmx1g"}, Flags: []string{"--config=ci"}, RunUnder: "wrapper", LabelsFile: file, Count: count}
	}
	f := planFile{
		Head: "head", CIBaseSHA: "base", RegistryMode: "head", QuerySeconds: 2.5,
		TwoBuildsPrevious: &planPrevious{Named: "previous", Commit: "commit", SHA256: "digest"},
		Shard: []planEntry{
			{"x86-64-1", "x86-64", "ubuntu-24.04", []planGroup{g("x86-test", "test", "labels/test.txt", 2), g("x86-build", "build", "labels/build.txt", 1)}},
			{"arm64-1", "arm64", "ubuntu-24.04-arm", []planGroup{g("arm-test", "test", "labels/arm.txt", 1)}},
		},
		Browser: []planEntry{{"alone", "x86-64", "ubuntu-24.04", []planGroup{g("browser-alone", "test", "labels/browser.txt", 1)}}},
		Lint:    []planEntry{{"lint", "arm64", "ubuntu-24.04-arm", []planGroup{g("lint", "test", "labels/lint.txt", 1), g("lint-base", "test", "labels/lint-base.txt", 1)}}},
	}
	raw, err := json.Marshal(f)
	if err != nil {
		t.Fatal(err)
	}
	path := writeShardPlan(t, string(raw), map[string]string{
		"labels/test.txt": "//:pass_test\n//:fail_test\n", "labels/build.txt": "//:pass_test\n",
		"labels/arm.txt": "//:pass_test\n", "labels/browser.txt": "//:timeout_test\n",
		"labels/lint.txt": "//:pass_test\n", "labels/lint-base.txt": "//:pass_test\n",
	})
	p, err := ReadShardPlan(path)
	if err != nil {
		t.Fatal(err)
	}
	var names, artifacts []string
	for _, j := range p.Jobs {
		names = append(names, j.Name)
		artifacts = append(artifacts, j.Artifact)
	}
	if p.Head != "head" || !slices.Equal(names, []string{"shard-x86-64-1", "shard-arm64-1", "browser-alone", "lint"}) {
		t.Fatalf("plan %+v, jobs %v", p, names)
	}
	if !slices.Equal(artifacts, []string{"shard-x86-64-1", "shard-arm64-1", "browser-alone", "lint-lint"}) {
		t.Fatalf("producer artifact tokens %v", artifacts)
	}
	if !slices.Equal(p.Jobs[0].Groups[0].Labels, []string{"//:pass_test", "//:fail_test"}) || p.Jobs[0].Groups[1].Command != "build" || p.Jobs[3].Groups[1].Configuration != "lint-base" {
		t.Fatalf("group order, build command or label order lost: %+v", p.Jobs)
	}
	costs := &FixedCosts{Cores: map[string]int{archX86: 3, archArm: 2}, Jobs: map[string]fixedCost{
		"shard-x86-64-1": {StartToFirstAction: 11, Analysis: 1}, "shard-arm64-1": {StartToFirstAction: 21, Analysis: 1},
		"browser-alone": {StartToFirstAction: 31, Analysis: 1}, "lint": {StartToFirstAction: 41, Analysis: 1},
	}}
	if err := costs.apply(p.Jobs); err != nil {
		t.Fatal(err)
	}
	rp := &Replay{Jobs: p.Jobs, Graph: capturedGraph(t), Runs: capturedRuns(t, "runs-merge_group.json", []int64{buildPR3729}, []map[string]string{{"BUILD.bazel": "changed"}})}
	res := replayResult(t, rp)
	for name, requests := range map[string]int64{"shard-x86-64-1": 2, "shard-arm64-1": 1, "browser-alone": 1, "lint": 2} {
		if cost := res.Path(pathCold).Jobs[name]; cost == nil || cost.Reads != requests || cost.Misses != requests {
			t.Errorf("job %s: requests %+v, want %d misses", name, cost, requests)
		}
	}
	if res.Builds != 1 || res.Untimed != 6 {
		t.Fatalf("build/test measurement distinction: %d builds, %d untimed", res.Builds, res.Untimed)
	}
	if err := os.WriteFile(filepath.Join(filepath.Dir(path), "labels", "test.txt"), []byte("//:pass_test\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadShardPlan(path); err == nil || !strings.Contains(err.Error(), "holds 1 labels, and the plan says 2") {
		t.Fatalf("count error: %v", err)
	}
}

func TestShardPlanRejectsAJobsEnvelope(t *testing.T) {
	path := writeShardPlan(t, `{"jobs":[{"name":"shard-x64-0","architecture":"x86_64","targets":["//:pass_test"]}]}`, nil)
	if _, err := ReadShardPlan(path); err == nil || !strings.Contains(err.Error(), `unknown field "jobs"`) {
		t.Fatalf("jobs envelope: %v", err)
	}
}

func TestShardPlanAcceptsRegistryMetadataAndRejectsUnknownFields(t *testing.T) {
	for _, mode := range []string{"head", "merged-range"} {
		t.Run(mode, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "plan.json")
			body := `{"head":"registry-head","ci_base_sha":"base","registry_mode":"MODE","dispatch_admission":{"schema_version":1,"future_metadata":{"accepted":true}},"query_seconds":0,"shard":[],"browser":[],"lint":[]}`
			body = strings.ReplaceAll(body, "MODE", mode)
			if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
				t.Fatal(err)
			}
			p, err := ReadShardPlan(path)
			if err != nil {
				t.Fatal(err)
			}
			if p.Head != "registry-head" || len(p.Jobs) != 0 {
				t.Fatalf("registry metadata changed the plan: %+v", p)
			}
			body = strings.Replace(body, `"query_seconds":0`, `"unknown_metadata":true,"query_seconds":0`, 1)
			if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
				t.Fatal(err)
			}
			if _, err := ReadShardPlan(path); err == nil || !strings.Contains(err.Error(), `unknown field "unknown_metadata"`) {
				t.Fatalf("unknown field: %v", err)
			}
		})
	}
}

func TestReplayPreservesConfiguredOccurrences(t *testing.T) {
	const label = "//:pass_test"
	configs := []Configured{{archX86, "ci", label}, {archX86, "race", label}, {archArm, "arm", label}, {archX86, "unmeasured", label}}
	rp := &Replay{
		Runs: capturedRuns(t, "runs-merge_group.json", []int64{buildPR3729}, []map[string]string{{"pass_test.sh": "changed"}}), Graph: capturedGraph(t), Changes: 60,
		Jobs: []Job{
			{Name: "shard-x86-64-1", Arch: archX86, Cores: 2, Fixed: 120, Groups: []Group{{"ci", "test", []string{label}}, {"race", "test", []string{label}}, {"unmeasured", "test", []string{label}}}},
			{Name: "shard-arm64-1", Arch: archArm, Cores: 2, Fixed: 90, Groups: []Group{{"arm", "test", []string{label}}}},
		},
		Times: Times{configs[0]: {100}, configs[1]: {300}, configs[2]: {50}},
		Sizes: Sizes{configs[0]: {{Blobs: 1, Bytes: 10}}, configs[1]: {{Blobs: 2, Bytes: 20}}, configs[2]: {{Blobs: 3, Bytes: 30}}},
	}
	res := replayResult(t, rp)
	if len(res.Targets) != 4 || res.Untimed != 1 || !slices.Contains(res.Missing, "test duration: "+configs[3].String()+" in job shard-x86-64-1") {
		t.Fatalf("configured targets or missing profile lost: %+v", res)
	}
	cold := res.Path(pathCold)
	if cold.Run(buildPR3729).Executed != 450 || cold.Run(buildPR3729).Wall != 580 || cold.Cost.StoredObjects != 10 {
		t.Fatalf("configured execution: run %+v, cost %+v", cold.Run(buildPR3729), cold.Cost)
	}
	if !slices.Equal(cold.Executed, []float64{100, 300, 0, 50}) {
		t.Fatalf("configured accounting %v", cold.Executed)
	}
	var out strings.Builder
	res.Print(&out, rp.Graph)
	for _, c := range configs {
		if !strings.Contains(out.String(), c.String()) {
			t.Errorf("report omits %s", c)
		}
	}
}

func TestReplayUsesCanonicalActionKeysAcrossProfiles(t *testing.T) {
	for _, tc := range []struct {
		variant string
		shared  bool
	}{{"environment", false}, {"cached", true}} {
		t.Run(tc.variant, func(t *testing.T) {
			logs := NewLogs()
			for i, variant := range []string{"baseline", tc.variant} {
				log := capturedLog(t, "variants", variant)
				logs.Add(log, archX86, []string{"first", "second"}[i])
			}
			first, second := Configured{archX86, "first", "//:inputs_test"}, Configured{archX86, "second", "//:inputs_test"}
			a, b := logs.testSpawns(first, 1), logs.testSpawns(second, 1)
			if len(a) == 0 || len(b) == 0 || logs.Unkeyed != 0 {
				t.Fatalf("missing keyed profiles: %v, %v, unkeyed %d", a, b, logs.Unkeyed)
			}
			if equal := logs.entryName(first, 1, a) == logs.entryName(second, 1, b); equal != tc.shared {
				t.Fatalf("shared key %v, want %v", equal, tc.shared)
			}
			rp := &Replay{Runs: capturedRuns(t, "runs-merge_group.json", []int64{buildPR3729}, []map[string]string{{"inputs_test.sh": "changed"}}), Graph: capturedGraph(t), Logs: logs,
				Jobs: []Job{{Name: "shard-x86-64-1", Arch: archX86, Cores: 2, Groups: []Group{{"first", "test", []string{first.Label}}, {"second", "test", []string{second.Label}}}}}, Times: Times{first: {10}, second: {20}},
			}
			res := replayResult(t, rp)
			want := float64(30)
			if tc.shared {
				want = 10
			}
			if got := res.Path(pathPerTest).Run(buildPR3729).Executed; got != want {
				t.Fatalf("executed %v, want %v", got, want)
			}
			if res.Path(pathCold).Cost.StoredObjects == 0 {
				t.Fatal("no recorded actions stored")
			}
		})
	}
}

func TestReplayRunsOrderedGroupsWithExclusiveBarriers(t *testing.T) {
	g := capturedGraph(t)
	g.nodes[g.byLabel["//:timeout_test"]].tags = append(g.nodes[g.byLabel["//:timeout_test"]].tags, "exclusive")
	runs := capturedRuns(t, "runs-merge_group.json", []int64{buildPR3729}, []map[string]string{{"BUILD.bazel": "changed"}})
	cancelled := runs[0]
	cancelled.ID, cancelled.Conclusion, cancelled.End = 9, "cancelled", cancelled.Start.Add(560*time.Second)
	rp := &Replay{Runs: append(runs, cancelled), Graph: g, Changes: 60,
		Jobs: []Job{{Name: "shard-x86-64-1", Arch: archX86, Cores: 2, Fixed: 120, Groups: []Group{
			{"first", "test", []string{"//:fail_test", "//:pass_test", "//:timeout_test"}},
			{"second", "test", []string{"//:flaky_test", "//:sharded_test"}},
		}}},
		Times: Times{{archX86, "first", "//:fail_test"}: {100}, {archX86, "first", "//:pass_test"}: {300}, {archX86, "first", "//:timeout_test"}: {50}, {archX86, "second", "//:flaky_test"}: {60}, {archX86, "second", "//:sharded_test"}: {60}},
	}
	res := replayResult(t, rp)
	cold := res.Path(pathCold)
	if r := cold.Run(buildPR3729); r.Wall != 590 || r.Runner != 590 {
		t.Fatalf("group barriers or fixed costs: %+v", r)
	}
	// Before the cut, first's exclusive target ended (480-530), and both second-group tests
	// ran for 30 s. Flattening the groups or moving exclusives after later groups changes this.
	if r := cold.Run(9); r.Wall != 560 || r.Executed != 510 {
		t.Fatalf("exclusive ordering at cut: %+v", r)
	}
	if !slices.Equal(cold.Executed, []float64{200, 600, 100, 90, 90}) {
		t.Fatalf("ordered per-target work %v", cold.Executed)
	}
}

func TestReplayAttributesConfiguredBuildActions(t *testing.T) {
	logs := NewLogs()
	for i, variant := range []string{"baseline", "data-file"} {
		log := capturedLog(t, "variants", variant)
		logs.Add(log, archX86, []string{"first-build", "second-build"}[i])
	}
	first, second := Configured{archX86, "first-build", "//:datadir"}, Configured{archX86, "second-build", "//:datadir"}
	a, b := logs.builds([]Configured{first}), logs.builds([]Configured{second})
	if len(a) == 0 || len(b) == 0 || slices.Equal(a, b) {
		t.Fatalf("configured build actions lost: %v and %v", a, b)
	}
	rp := &Replay{Graph: capturedGraph(t), Logs: logs, Runs: capturedRuns(t, "runs-merge_group.json", []int64{buildPR3729}, []map[string]string{{"BUILD.bazel": "changed"}}),
		Jobs: []Job{
			{Name: "shard-x86-64-1", Arch: archX86, Cores: 2, Groups: []Group{{first.Configuration, "build", []string{first.Label}}}},
			{Name: "browser-alone", Arch: archX86, Cores: 2, Groups: []Group{{second.Configuration, "build", []string{second.Label}}}},
		},
	}
	res := replayResult(t, rp)
	if res.Builds != 2 || res.Untimed != 0 {
		t.Fatalf("build measurements: %+v", res)
	}
	p := res.Path(pathCold)
	for name, spawns := range map[string][]int32{"shard-x86-64-1": a, "browser-alone": b} {
		if cost := p.Jobs[name]; cost.Reads != int64(len(spawns)) || cost.Misses != int64(len(spawns)) {
			t.Errorf("job %s: %+v, want %d build lookups", name, cost, len(spawns))
		}
	}
	for _, s := range a {
		if logs.spawns[s].test {
			t.Fatal("build group includes a test action")
		}
	}
	var objects int64
	for _, s := range append(slices.Clone(a), b...) {
		objects += int64(1 + len(logs.spawns[s].outs))
	}
	if p.Cost.StoredObjects != objects {
		t.Fatalf("build group wrote test entries or lost configured actions: %+v, want %d objects", p.Cost, objects)
	}
}

func TestReplayRecordsAndPrintsAnUntimedTargetOnce(t *testing.T) {
	rp := buildFixture(t)
	c := ci(archX86, "//:inputs_test")
	rp.Times[c] = []float64{math.NaN(), math.NaN()}
	res := replayResult(t, rp)
	gap := "test duration: " + c.String() + " in job shard-x86-64-1 shards [1 2]"
	var durations []string
	for _, missing := range res.Missing {
		if strings.HasPrefix(missing, "test duration: ") {
			durations = append(durations, missing)
		}
	}
	if res.Untimed != 1 || !slices.Equal(durations, []string{gap}) || res.Estimate(time.Time{}, time.Time{}).Complete {
		t.Fatalf("missing durations were duplicated or lost: %d untimed, %v", res.Untimed, res.Missing)
	}
	var out strings.Builder
	res.Print(&out, rp.Graph)
	if n := strings.Count(out.String(), gap); n != 1 {
		t.Errorf("the report lists the untimed target %d times, want once", n)
	}
}
