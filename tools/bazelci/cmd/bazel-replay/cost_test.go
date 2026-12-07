package main

import (
	"math"
	"path/filepath"
	"testing"
	"time"
)

// executedArtifact is a captured invocation artifact (tools/bazelci/testdata/artifacts/executed,
// whose README rows give its command). Its compact log sizes //:pass_test's test.log (174 bytes,
// an input of its test.xml spawn) and test.xml (527, that spawn's output), and four of
// //:reports_test's five files (222, 41, 49 and 221); its manifest records the fifth, test.log (377).
var executedArtifact = filepath.Join("..", "..", "testdata", "artifacts", "executed", "results")

func readExecutedArtifact(t *testing.T) (Times, Sizes, *Logs) {
	t.Helper()
	times, sizes, logs, read, err := ReadResults(executedArtifact, []Job{{Arch: archX86, Groups: []Group{{Configuration: "executed"}}}})
	if err != nil {
		t.Fatal(err)
	}
	if read.Streams != 1 || read.Manifests != 1 || read.Logs != 1 {
		t.Fatalf("%+v, want one stream, one manifest and one log", read)
	}
	for label, want := range map[string]Size{
		"//:pass_test":    {Blobs: 2, Bytes: 174 + 527},
		"//:reports_test": {Blobs: 5, Bytes: 377 + 221 + 222 + 41 + 49},
	} {
		if got := sizes[Configured{archX86, "executed", label}]; len(got) != 1 || got[0].Blobs != want.Blobs || got[0].Bytes != want.Bytes {
			t.Fatalf("%s: sizes %v, want %d blobs of %d bytes (the manifest's reports)", label, got, want.Blobs, want.Bytes)
		}
	}
	return times, sizes, logs
}

func TestReplayCountsFixtureBytesAndRequests(t *testing.T) {
	// c-replay's second fixture: one merge-group build, warm, whose two jobs download a known
	// number of bytes with a known number of requests. Its change edits fail_test.sh.
	times, sizes, logs := readExecutedArtifact(t)
	runs := capturedRuns(t, "runs-merge_group.json", []int64{buildPR3729}, []map[string]string{{"fail_test.sh": "3729"}})
	rp := &Replay{
		Runs:  runs,
		Graph: capturedGraph(t),
		Jobs: []Job{
			{Name: "shard-x86-64-1", Arch: archX86, Cores: 1, Fixed: 120, Groups: []Group{{"executed", "test", []string{"//:fail_test", "//:pass_test"}}}},
			{Name: "shard-x86-64-2", Arch: archX86, Cores: 1, Fixed: 120, Groups: []Group{{"executed", "test", []string{"//:reports_test"}}}},
		},
		Times:   Times{{archX86, "executed", "//:fail_test"}: {100}, {archX86, "executed", "//:pass_test"}: times[Configured{archX86, "executed", "//:pass_test"}], {archX86, "executed", "//:reports_test"}: times[Configured{archX86, "executed", "//:reports_test"}]},
		Sizes:   sizes,
		Logs:    logs,
		Changes: 60,
		Upload:  300,
	}
	res := replayResult(t, rp)
	// shard-x86-64-1: //:fail_test misses (one request, answered 404, no byte); //:pass_test is
	// served: the ActionResults of its two spawns (the test and its test.xml) and its two blobs,
	// 4 requests and 2 x 330 + 174 + 527 = 1,361 bytes.
	// shard-x86-64-2: //:reports_test is served: 1 + 5 requests, 330 + 910 = 1,240 bytes.
	// The upload job writes //:fail_test's executed result, which no log or manifest sizes: its
	// ActionResult and its index row, and the bucket gains the ActionResult's 330 bytes.
	c := res.Path(pathUpload).Cost
	if c.Reads != 11 || c.Misses != 1 || c.Downloaded != 2601 || c.Writes != 2 || c.Refused != 0 || c.StoredBytes != 330 || c.StoredObjects != 1 {
		t.Errorf("upload job's cost %+v", c)
	}
}

func TestReplayStoresEachBlobOnce(t *testing.T) {
	// Two merge-group builds in flight execute //:pass_test with one key: the build behind
	// reaches it at 181 s, before the build ahead's upload ends (480 + 300 s). Each upload writes
	// the result; the second one's conditional creates are refused, so the bucket holds the result
	// once: the ActionResults of its two spawns and the two blobs the log sizes.
	_, sizes, logs := readExecutedArtifact(t)
	runs := capturedRuns(t, "runs-merge_group.json", []int64{buildPR6948, buildPR6713}, []map[string]string{
		{"pass_test.sh": "6948"},
		{"pass_test.sh": "6948"},
	})
	rp := &Replay{
		Runs:    runs,
		Graph:   capturedGraph(t),
		Jobs:    []Job{{Name: "shard-x86-64-1", Arch: archX86, Cores: 1, Fixed: 120, Groups: []Group{{"executed", "test", []string{"//:pass_test"}}}}},
		Times:   Times{{archX86, "executed", "//:pass_test"}: {300}},
		Sizes:   sizes,
		Logs:    logs,
		Changes: 60,
		Upload:  300,
	}
	res := replayResult(t, rp)
	// Each build looks both spawns up (2 misses each). The first upload: two blobs, two
	// ActionResults and the index row (5 writes); the second: its index row (1 write), the rest
	// refused (4).
	want := CacheCost{Reads: 4, Misses: 4, Writes: 6, Refused: 4, StoredBytes: 2*actionResultBytes + 701, StoredObjects: 4}
	// Under writes as each test ends, the build behind still reaches it while the build ahead
	// runs it (180 to 480 s), so it is stored once there too.
	for _, p := range []writePath{pathCold, pathUpload, pathPerTest} {
		if got := res.Path(p).Cost; got != want {
			t.Errorf("%s: %+v, want %+v", p, got, want)
		}
	}
}

func TestReplayDownloadsTheBuiltInputsOfAMissedTest(t *testing.T) {
	// The baseline variant's compact log (tools/bazelci/testdata/bazel/variants/baseline): the
	// build spawn of //:datadir writes bin/datadir/one.txt (8 bytes), which //:inputs_test reads
	// through its runfiles; the test's two spawns write test.log (192 bytes) and test.xml (549).
	l := capturedLog(t, "variants", "baseline")
	logs := NewLogs()
	logs.Add(l, archX86, "ci")
	replay := func(t *testing.T, file string, id int64, tree map[string]string) CacheCost {
		t.Helper()
		rp := &Replay{
			Runs:    capturedRuns(t, file, []int64{id}, []map[string]string{tree}),
			Graph:   capturedGraph(t),
			Jobs:    []Job{ciJob("shard-x86-64-1", archX86, 1, 120, "//:inputs_test")},
			Times:   Times{ci(archX86, "//:inputs_test"): {60}},
			Logs:    logs,
			Changes: 60,
			Upload:  300,
		}
		return replayResult(t, rp).Path(pathUpload).Cost
	}
	const ac = actionResultBytes
	test := int64(2*ac + 192 + 549)
	// A change to inputs_test.sh: the test misses (its two spawns, 2 requests answered 404) and
	// runs on the runner, and //:datadir's spawn is served (1 request, its ActionResult). Under
	// --remote_download_minimal the served output is fetched only because the test that runs
	// reads it: one more request, 8 bytes. The upload job writes the test's two blobs, its two
	// ActionResults and its index row.
	if got, want := replay(t, "runs-merge_group.json", buildPR3729, map[string]string{"inputs_test.sh": "x"}),
		(CacheCost{Reads: 4, Misses: 2, Downloaded: ac + 8, Writes: 5, StoredBytes: test, StoredObjects: 4}); got != want {
		t.Errorf("a missed test over a served build output: %+v, want %+v", got, want)
	}
	// A change to BUILD.bazel, which both targets read: //:datadir runs on the runner too, so
	// nothing is downloaded. A merge-group build's upload writes every entry: //:datadir's
	// blob and ActionResult besides the test's; a pull-request run's, the test's alone.
	tree := map[string]string{"BUILD.bazel": "y"}
	if got, want := replay(t, "runs-merge_group.json", buildPR3729, tree),
		(CacheCost{Reads: 3, Misses: 3, Writes: 7, StoredBytes: test + ac + 8, StoredObjects: 6}); got != want {
		t.Errorf("merge group, both run: %+v, want %+v", got, want)
	}
	if got, want := replay(t, "runs-pull_request.json", prRun7674, tree),
		(CacheCost{Reads: 3, Misses: 3, Writes: 5, StoredBytes: test, StoredObjects: 4}); got != want {
		t.Errorf("pull request, both run: %+v, want %+v", got, want)
	}
}

func TestReplayCacheCostPerMergedChange(t *testing.T) {
	// The three builds of TestReplayColdAndWarmMinutes, with outputs: fail 2 blobs of 1,000 bytes,
	// pass 3 of 2,000, timeout 1 of 500; no log, so each test is one spawn. The window ends an
	// hour after the first build's start.
	rp := threeBuildReplay(t)
	rp.Sizes = Sizes{ci(archX86, "//:fail_test"): {{Blobs: 2, Bytes: 1000}}, ci(archX86, "//:pass_test"): {{Blobs: 3, Bytes: 2000}}, ci(archArm, "//:timeout_test"): {{Blobs: 1, Bytes: 500}}}
	rp.Since, rp.Until = rp.Runs[0].Start, rp.Runs[0].Start.Add(time.Hour)
	res := replayResult(t, rp)
	const ac = actionResultBytes
	// Cold: each of the nine lookups misses, every build executes its three tests, and each upload
	// writes them at its build's end (580, 581 and 583 s after the first build's start): new
	// results take their blobs, their ActionResult and an index row; a result the bucket holds
	// takes an index row, the rest refused.
	//   first: fail@base 2+2, pass@6948 3+2, timeout@base 1+2;
	//   second: fail@6713 2+2, pass@6948 1 (4 refused), timeout@base 1 (2 refused);
	//   third: fail@6713 1 (3 refused), pass@6948 1 (4 refused), timeout@6762 1+2.
	cold := CacheCost{Reads: 9, Misses: 9, Writes: 23, Refused: 13, StoredBytes: 5*ac + 1000 + 2000 + 500 + 1000 + 500, StoredObjects: 14}
	// Each object stays to the window's end (3,600 s): byte-seconds.
	coldStorage := float64((3*ac+3500)*(3600-580) + (ac+1000)*(3600-581) + (ac+500)*(3600-583))
	// Warm, upload job (as in TestReplayColdAndWarmMinutes):
	//   first: fail and timeout served (1+2 and 1+1 requests, ac+1000 and ac+500 bytes), pass
	//   misses; its upload at 380 s writes pass@6948 (3+2);
	//   second: fail and pass miss, timeout served (2 requests, ac+500 bytes); its upload at 481 s
	//   writes fail@6713 (2+2) and pass@6948's index row (4 refused);
	//   third: all three miss; its upload at 583 s writes two index rows (3 and 4 refused) and
	//   timeout@6762 (1+2).
	warm := CacheCost{Reads: 13, Misses: 6, Downloaded: 3*ac + 1000 + 500 + 500, Writes: 15, Refused: 11, StoredBytes: 3*ac + 2000 + 1000 + 500, StoredObjects: 9}
	warmStorage := float64((ac+2000)*(3600-380) + (ac+1000)*(3600-481) + (ac+500)*(3600-583))
	for _, c := range []struct {
		p       writePath
		want    CacheCost
		storage float64
	}{{pathCold, cold, coldStorage}, {pathUpload, warm, warmStorage}} {
		got := res.Path(c.p).Cost
		if got != c.want {
			t.Errorf("%s: %+v, want %+v", c.p, got, c.want)
		}
		// Per merged change: each total over the 3 merged changes, priced at S3's list prices.
		// Storage: the byte-seconds above in hours, all in December 2026, a month of 744 hours.
		// Requests: every read a GET, every write and refused create a PUT, since S3 bills a 404
		// and a 412. Egress: far under the window's share of the free 100 GB a month, so free.
		per := res.CostPerMerged(c.p)
		byteHours := c.storage / 3600
		gbMonths := byteHours / (1 << 30) / 744
		put, get := float64(c.want.Writes+c.want.Refused), float64(c.want.Reads)
		requests := put*putPerThousand/1000 + get*getPerThousand/1000
		for _, f := range []struct {
			name      string
			got, want float64
		}{
			{"storage byte-hours", per.StorageByteHours, byteHours / 3},
			{"storage GB-months", per.StorageGBMonths, gbMonths / 3},
			{"S3 PUT-class requests", per.PutRequests, put / 3},
			{"S3 GET-class requests", per.GetRequests, get / 3},
			{"downloaded bytes", per.DownloadedBytes, float64(c.want.Downloaded) / 3},
			{"storage dollars", per.StorageDollars, gbMonths * storagePerGBMonth / 3},
			{"request dollars", per.RequestDollars, requests / 3},
			{"egress dollars", per.EgressDollars, 0},
			{"dollars", per.Dollars, (gbMonths*storagePerGBMonth + requests) / 3},
		} {
			if math.Abs(f.got-f.want) > 1e-12*math.Max(1e-9, math.Abs(f.want)) {
				t.Errorf("%s per merged change, %s: %v, want %v", f.name, c.p, f.got, f.want)
			}
		}
	}
}

func TestReplayForkRunsUseNoCache(t *testing.T) {
	// A fork's pull-request run gets no remote cache: it reads nothing, so it executes every
	// target it requests, and the upload job writes nothing of it.
	runs := capturedRuns(t, "runs-pull_request.json", []int64{prRun7674}, []map[string]string{{}})
	runs[0].Fork = true
	rp := &Replay{
		Runs:    runs,
		Graph:   capturedGraph(t),
		Jobs:    []Job{ciJob("shard-x86-64-1", archX86, 1, 120, "//:pass_test")},
		Times:   Times{ci(archX86, "//:pass_test"): {300}},
		Sizes:   Sizes{ci(archX86, "//:pass_test"): {{Blobs: 2, Bytes: 701}}},
		Changes: 60,
		Upload:  300,
	}
	res := replayResult(t, rp)
	for _, p := range []writePath{pathCold, pathUpload, pathPerTest} {
		if got := res.Path(p).Cost; got != (CacheCost{}) {
			t.Errorf("%s: the fork's run costs the cache %+v", p, got)
		}
		if r := res.Path(p).Run(prRun7674); r.Executed != 300 {
			t.Errorf("%s: the fork's run executed %v s, want 300", p, r.Executed)
		}
	}
}
