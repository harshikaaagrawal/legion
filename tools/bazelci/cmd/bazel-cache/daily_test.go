package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/legion/tools/bazelci/bucket"
)

// The daily comparison's harness: the bucket holds what real uploads of the captured fixture pairs
// wrote, and a case adds only the state no captured run gives (a failure entry for a digest whose
// capture passed, a second digest of one input key), named through bucket.Namespace and written as
// the upload writes it. Each daily run reads a real invocation's build events and compact log: the
// audit mode's (artifacts/audit, uploads/daily-fail, whose spawns have no digest) or another run's.

// uploadRun uploads the fixture pair set/name as the first attempt of a new merge-group run.
func uploadRun(t *testing.T, h *harness, id int64, set, name string) result {
	t.Helper()
	h.gh.addRun(runSpec{id: id, event: "merge_group", branch: "gh-readonly-queue/main/pr-2-" + strings.Repeat("b", 40), attempts: oneAttempt("success")})
	h.gh.addJob(id, stage(t, set, name, id, 1).job, t0.Add(10*time.Minute))
	return h.upload(id, 1, "workflow_run")
}

// daily runs bazel-cache daily over the events directory as a scheduled run on main does, with the
// harness's short waits; extra flags (a later --event or --branch) override those.
func (h *harness) daily(events string, extra ...string) result {
	h.t.Helper()
	args := []string{
		"daily", "--events", events,
		"--bucket", testBucket, "--region", testRegion, "--endpoint", h.endpoint, "--request-record", h.record,
		"--event", "schedule", "--branch", "main",
		"--deadline", "1m", "--retry-initial", "20ms", "--retry-max", "100ms", "--try-timeout", "30s",
	}
	args = append(args, extra...)
	var out bytes.Buffer
	status := execute(context.Background(), args, &out, &out)
	h.t.Logf("bazel-cache %s\n%s", strings.Join(args, " "), out.String())
	return result{status: status, out: out.String()}
}

// requireComparisons fails unless the comparison lines of the output (a difference, a missing
// comparison, or the same status) are exactly want, in any order.
func (r result) requireComparisons(t *testing.T, want ...string) {
	t.Helper()
	var got []string
	for _, line := range strings.Split(r.out, "\n") {
		if strings.HasPrefix(line, "difference ") || strings.HasPrefix(line, "missing comparison ") || strings.HasPrefix(line, "same ") {
			got = append(got, line)
		}
	}
	slices.Sort(got)
	want = slices.Sorted(slices.Values(want))
	if !slices.Equal(got, want) {
		t.Errorf("the comparison lines are\n  %s\nwant\n  %s", strings.Join(got, "\n  "), strings.Join(want, "\n  "))
	}
}

// keyOf is the input key of label's test spawn in a fixture.
func keyOf(t *testing.T, set, name, label string) string {
	t.Helper()
	s, a := testSpawn(t, set, name, label)
	key, err := a.Log.InputKey(s)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

// putFailure makes the bucket hold a failure entry for the digest, as the upload of a run that
// failed it writes one: over any entry, with no tag.
func putFailure(h *harness, ns bucket.Namespace, digest string, run int64) {
	h.fake.Put(ns.AC(digest), bucket.FailureEntry(1), bucket.Meta{Kind: bucket.KindFailure, Run: run, Attempt: 1}.Metadata(), nil, time.Time{})
}

// putRow makes the bucket hold the index row r, at the name and in the bytes the upload writes,
// with the tag the upload gives the row of a pass alone.
func putRow(t *testing.T, h *harness, ns bucket.Namespace, r row) {
	t.Helper()
	data, err := r.encode()
	if err != nil {
		t.Fatal(err)
	}
	var tags map[string]string
	if r.Status == statusPass {
		tags = expireTags
	}
	h.fake.Put(ns.IndexRow(r.InputKey, r.Digest, r.Run, r.Attempt, r.InvocationID, r.Shard), data, bucket.Meta{Kind: bucket.KindRow, Run: r.Run, Attempt: r.Attempt}.Metadata(), tags, time.Time{})
}

// The cache holds a failure for D, and the daily run passes on D's inputs: a difference, which
// fails the run. The audit run's spawns record no digest, so D comes from the index by the input
// key; the shard a difference names is Bazel's.
func TestDailyDifferenceAgainstCachedFailure(t *testing.T) {
	t.Run("audit", func(t *testing.T) {
		h := newHarness(t)
		uploadRun(t, h, 601, artifacts, "executed").require(t, 0)
		pass := digestOf(t, artifacts, "executed", "//:pass_test")
		putFailure(h, bucket.Shared, pass, 602)
		r := h.daily(testdata(artifacts, "audit", "results"))
		r.require(t, 1)
		r.requireComparisons(t,
			"difference //:pass_test shard 1: daily pass, cached failure for "+pass,
			"same //:reports_test shard 1: daily pass, cached pass for "+digestOf(t, artifacts, "executed", "//:reports_test"),
			"same @@ext+//:ext_test shard 1: daily pass, cached pass for "+digestOf(t, artifacts, "executed", "@@ext+//:ext_test"),
		)
	})
	t.Run("shard", func(t *testing.T) {
		h := newHarness(t)
		uploadRun(t, h, 603, artifacts, "sharded").require(t, 0)
		a := fixture(t, artifacts, "sharded")
		digests := map[int32]string{}
		for _, s := range a.Log.TestSpawns("//:sharded_test") {
			_, shard := coordinates(testDir(s))
			digests[shard] = s.Digest.Hash
		}
		if len(digests) != 2 {
			t.Fatalf("the sharded fixture's spawns are of shards %v, want 1 and 2", digests)
		}
		putFailure(h, bucket.Shared, digests[2], 604)
		r := h.daily(testdata(artifacts, "sharded", "results"))
		r.require(t, 1)
		r.requireComparisons(t,
			"same //:sharded_test shard 1: daily pass, cached pass for "+digests[1],
			"difference //:sharded_test shard 2: daily pass, cached failure for "+digests[2],
		)
	})
}

// The cache holds a pass for D, and the daily run fails on D's inputs: a difference. The daily
// comparison reads and writes nothing else: the upload records the failure.
func TestDailyDifferenceAgainstCachedPass(t *testing.T) {
	h := newHarness(t)
	flipRun(t, h, 611, "flip-pass", 1).require(t, 0)
	writes := len(h.fake.Writes())
	r := h.daily(testdata(uploads, "daily-fail", "results"))
	r.require(t, 1, "differences: 1, missing comparisons: 0")
	r.requireComparisons(t, "difference //:flaky_test shard 1: daily failure, cached pass for "+flipDigest(t))
	if got := len(h.fake.Writes()); got != writes {
		t.Errorf("the daily comparison wrote %d objects", got-writes)
	}
	h.requirePass(bucket.Shared.AC(flipDigest(t)), flipPassEntry(t))
}

// After D fails, the cache refuses each later pass for D, so the newest row of the key is a pass
// the cache never took: the comparison reads the entry the cache holds, not a row.
func TestDailyComparesTheEntryNotTheNewestRow(t *testing.T) {
	// c-daily's scratch/cache-flaky: a failure, a pass refused, and a daily pass.
	t.Run("daily pass", func(t *testing.T) {
		h := newHarness(t)
		s, _ := testSpawn(t, artifacts, "executed", "//:pass_test")
		key, pass := keyOf(t, artifacts, "executed", "//:pass_test"), s.Digest.Hash
		putFailure(h, bucket.Shared, pass, 621)
		putRow(t, h, bucket.Shared, row{
			InputKey: key, Digest: pass, DigestSize: s.Digest.SizeBytes, Status: statusFailure, Target: "//:pass_test",
			Shard: 1, BazelRun: 1, Run: 621, Attempt: 1, Job: "shard-x64-0", Invocation: "executed-0000",
			InvocationID: "00000000-0000-4000-8000-000000000621", HeadSHA: strings.Repeat("c", 40),
		})
		uploadRun(t, h, 622, artifacts, "executed").require(t, 0, "entry exists at "+bucket.Shared.AC(pass))
		rows := rowsOf(t, h, bucket.Shared, pass)
		newest := slices.MaxFunc(rows, func(a, b row) int { return int(a.Run - b.Run) })
		if len(rows) != 2 || newest.Run != 622 || newest.Status != statusPass {
			t.Fatalf("the rows of %s are %+v, want the failure's and, newest, run 622's refused pass", pass, rows)
		}
		r := h.daily(testdata(artifacts, "audit", "results"))
		r.require(t, 1)
		r.requireComparisons(t,
			"difference //:pass_test shard 1: daily pass, cached failure for "+pass,
			"same //:reports_test shard 1: daily pass, cached pass for "+digestOf(t, artifacts, "executed", "//:reports_test"),
			"same @@ext+//:ext_test shard 1: daily pass, cached pass for "+digestOf(t, artifacts, "executed", "@@ext+//:ext_test"),
		)
	})
	// The same state from real runs of one digest: a failure, then its refused pass, and a daily
	// failure, which the cached failure matches although the newest row is a pass.
	t.Run("daily failure", func(t *testing.T) {
		h := newHarness(t)
		flipRun(t, h, 623, "flip-fail", 1).require(t, 0)
		flipRun(t, h, 624, "flip-pass", 1).require(t, 0, "entry exists")
		rows := rowsOf(t, h, bucket.Shared, flipDigest(t))
		if newest := slices.MaxFunc(rows, func(a, b row) int { return int(a.Run - b.Run) }); newest.Run != 624 || newest.Status != statusPass {
			t.Fatalf("the newest row is %+v, want run 624's refused pass", newest)
		}
		r := h.daily(testdata(uploads, "daily-fail", "results"))
		r.require(t, 0, "no difference")
		r.requireComparisons(t, "same //:flaky_test shard 1: daily failure, cached failure for "+flipDigest(t))
	})
}

// A key no executed row holds (a key that differs between kinds of runs, or a target no run with
// the cache executed) is a missing comparison, which fails the run.
func TestDailyMissingRow(t *testing.T) {
	h := newHarness(t)
	// uploads/build executed //:pass_test alone of the audit run's three tests.
	uploadRun(t, h, 631, uploads, "build").require(t, 0)
	r := h.daily(testdata(artifacts, "audit", "results"))
	r.require(t, 1, "differences: 0, missing comparisons: 2")
	r.requireComparisons(t,
		"same //:pass_test shard 1: daily pass, cached pass for "+digestOf(t, uploads, "build", "//:pass_test"),
		"missing comparison //:reports_test: no executed row for key "+keyOf(t, artifacts, "audit", "//:reports_test"),
		"missing comparison @@ext+//:ext_test: no executed row for key "+keyOf(t, artifacts, "audit", "@@ext+//:ext_test"),
	)
}

// The index holds D and the cache no entry for it (c-daily's scratch/cache-absent: an index row is
// not a cached pass): a missing comparison.
func TestDailyMissingEntry(t *testing.T) {
	h := newHarness(t)
	flipRun(t, h, 641, "flip-pass", 1).require(t, 0)
	d := flipDigest(t)
	h.fake.Delete(bucket.Shared.AC(d))
	if len(rowsOf(t, h, bucket.Shared, d)) != 1 {
		t.Fatalf("the index holds no row of %s", d)
	}
	r := h.daily(testdata(uploads, "daily-fail", "results"))
	r.require(t, 1)
	r.requireComparisons(t, "missing comparison //:flaky_test: no cache entry for "+d)
}

// A key whose rows name two digests: each digest's entry is compared, and both are printed.
func TestDailyTwoDigestsForOneKey(t *testing.T) {
	h := newHarness(t)
	flipRun(t, h, 651, "flip-pass", 1).require(t, 0)
	d, key := flipDigest(t), keyOf(t, uploads, "flip-pass", "//:flaky_test")
	other := sha256Hex([]byte("another action digest of the same inputs"))
	putFailure(h, bucket.Shared, other, 652)
	putRow(t, h, bucket.Shared, row{
		InputKey: key, Digest: other, DigestSize: 140, Status: statusFailure, Target: "//:flaky_test",
		Shard: 1, BazelRun: 1, Run: 652, Attempt: 1, Job: "shard-arm64-0", Invocation: "flip-fail-0000",
		InvocationID: "00000000-0000-4000-8000-000000000652", HeadSHA: strings.Repeat("e", 40),
	})
	r := h.daily(testdata(uploads, "daily-fail", "results"))
	r.require(t, 1)
	r.requireComparisons(t,
		"difference //:flaky_test shard 1: daily failure, cached pass for "+d,
		"same //:flaky_test shard 1: daily failure, cached failure for "+other,
	)
}

// A row's name gives the digest whose entry the comparison reads, so a digest that is no
// lower-case hex SHA-256 names no entry: the comparison takes no digest from such a row, as the
// upload takes none, and reads no object by it.
func TestDailyTakesNoDigestThatIsNoSHA256FromARow(t *testing.T) {
	h := newHarness(t)
	flipRun(t, h, 656, "flip-pass", 1).require(t, 0)
	d, key := flipDigest(t), keyOf(t, uploads, "flip-pass", "//:flaky_test")
	forged := strings.ToUpper(d)
	putRow(t, h, bucket.Shared, row{
		InputKey: key, Digest: forged, DigestSize: 140, Status: statusPass, Target: "//:flaky_test",
		Shard: 1, BazelRun: 1, Run: 657, Attempt: 1, Job: "shard-x64-0", Invocation: "flip-pass-0000",
		InvocationID: "00000000-0000-4000-8000-000000000657", HeadSHA: strings.Repeat("e", 40),
	})
	r := h.daily(testdata(uploads, "daily-fail", "results"))
	r.require(t, 1)
	r.requireComparisons(t, "difference //:flaky_test shard 1: daily failure, cached pass for "+d)
	for _, req := range h.fake.Requests() {
		if strings.Contains(req.Key, forged) && !strings.Contains(req.Key, "index/") {
			t.Errorf("the comparison sent %s %s, named by a row's digest that is no SHA-256", req.Method, req.Key)
		}
	}
}

// A test the daily run fails by the one failure rule is a failure, though Bazel's own status of it
// is no failure: a TestResult with no status (NO_STATUS, as a TestResult Bazel writes with none),
// which the upload records as a failure too. A target the build events name as tested whose test
// never ran in the invocation (here Bazel's persistent action cache served each one, a real
// capture: no test spawn, so no key) has no daily result, a missing comparison.
func TestDailyNoDailyResult(t *testing.T) {
	t.Run("no status", func(t *testing.T) {
		h := newHarness(t)
		uploadRun(t, h, 671, artifacts, "executed").require(t, 0)
		events := filepath.Join(t.TempDir(), "audit")
		copyDir(t, testdata(artifacts, "audit", "results"), events)
		path := filepath.Join(events, "bep.json")
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		lines := strings.Split(string(data), "\n")
		edited := 0
		for i, line := range lines {
			if strings.HasPrefix(line, `{"id":{"testResult":{"label":"//:pass_test"`) {
				lines[i] = strings.Replace(line, `"status":"PASSED",`, "", 1)
				edited += strings.Count(line, `"status":"PASSED",`)
			}
		}
		if edited != 1 {
			t.Fatalf("the audit events hold %d statuses of //:pass_test's result, want 1", edited)
		}
		if err := os.WriteFile(path, []byte(strings.Join(lines, "\n")), 0o644); err != nil {
			t.Fatal(err)
		}
		r := h.daily(events)
		r.require(t, 1)
		r.requireComparisons(t,
			"difference //:pass_test shard 1: daily failure, cached pass for "+digestOf(t, artifacts, "executed", "//:pass_test"),
			"same //:reports_test shard 1: daily pass, cached pass for "+digestOf(t, artifacts, "executed", "//:reports_test"),
			"same @@ext+//:ext_test shard 1: daily pass, cached pass for "+digestOf(t, artifacts, "executed", "@@ext+//:ext_test"),
		)
	})
	t.Run("no test spawn", func(t *testing.T) {
		h := newHarness(t)
		r := h.daily(testdata("bazel", "action-cache-hit"))
		r.require(t, 1)
		r.requireComparisons(t,
			"missing comparison //:pass_test: no daily result",
			"missing comparison //:reports_test: no daily result",
			"missing comparison @@ext+//:ext_test: no daily result",
		)
		if reqs := h.fake.Requests(); len(reqs) != 0 {
			t.Errorf("the bucket got %d requests for tests with no key", len(reqs))
		}
	})
}

// A browser row that failed and passed on its Playwright retry, inside one Bazel try that exited
// 0 and that Bazel records as PASSED, is a failure in the daily comparison as in the upload, which
// records a failure for its digest: the two agree.
func TestDailyTakesAPlaywrightRetryAsAFailure(t *testing.T) {
	h := newHarness(t)
	uploadRun(t, h, 661, uploads, "browser-retry").require(t, 0)
	d := digestOf(t, uploads, "browser-retry", "//:browser_retry_test")
	h.requireFailure(bucket.Shared.AC(d))
	r := h.daily(testdata(uploads, "browser-retry", "results"))
	r.require(t, 0, "no difference")
	r.requireComparisons(t, "same //:browser_retry_test shard 1: daily failure, cached failure for "+d)
}

// An invocation whose compact log is cut short, or whose two files are of two invocations, has no
// comparison, named, and fails the run: its tests after the cut would go uncompared, unsaid.
func TestDailyRefusesACutLogAndTwoInvocations(t *testing.T) {
	h := newHarness(t)
	events := t.TempDir()
	nativePair(t, filepath.Join(events, "cut"), testdata("bazel", "cold", "bep.json"), testdata("bazel", "cut", "execution-log.binpb.zst"))
	nativePair(t, filepath.Join(events, "two"), testdata("bazel", "cold", "bep.json"), testdata("bazel", "remote-hit", "execution-log.binpb.zst"))
	r := h.daily(events)
	r.require(t, 1, "differences: 0, missing comparisons: 2",
		"missing comparison of the invocation cut: ", "so the pair misses each spawn after it",
		"missing comparison of the invocation two: ", "they are two invocations")
	if reqs := h.fake.Requests(); len(reqs) != 0 {
		t.Errorf("the bucket got %d requests for invocations it cannot read", len(reqs))
	}
}

// nativePair puts an invocation's two native files, copies of bep and log, in dir.
func nativePair(t *testing.T, dir, bep, log string) {
	t.Helper()
	for src, name := range map[string]string{bep: "bep.json", log: "execution-log.binpb.zst"} {
		data, err := os.ReadFile(src)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// A build-only target has no test spawn and no comparison, though the bucket holds its entry:
// uploads/build's genrule //:gen beside //:pass_test.
func TestDailyComparesNoBuildOnlyTarget(t *testing.T) {
	h := newHarness(t)
	uploadRun(t, h, 681, uploads, "build").require(t, 0)
	h.object(bucket.Shared.AC(executedDigest(t, uploads, "build", "//:gen", "Genrule")))
	r := h.daily(testdata(uploads, "build", "results"))
	r.require(t, 0, "no difference")
	r.requireComparisons(t, "same //:pass_test shard 1: daily pass, cached pass for "+digestOf(t, uploads, "build", "//:pass_test"))
	if strings.Contains(r.out, "//:gen") {
		t.Errorf("the output names the build-only target //:gen")
	}
}

// A drill's dispatched audit run of a scratch/ branch compares within the scratch/ namespace, which
// only dispatched runs of scratch/ branches write; a run on main reads the shared one.
func TestDailyReadsTheScratchNamespaceOfAScratchDispatch(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 691, event: "workflow_dispatch", branch: "scratch/cache-flaky", attempts: oneAttempt("success")})
	h.gh.addJob(691, stage(t, uploads, "flip-pass", 691, 1).job, t0.Add(10*time.Minute))
	h.upload(691, 1, "workflow_run").require(t, 0, "namespace scratch/")
	events := testdata(uploads, "daily-fail", "results")
	scratch := h.daily(events, "--event", "workflow_dispatch", "--branch", "scratch/cache-flaky")
	scratch.require(t, 1, "namespace scratch/")
	scratch.requireComparisons(t, "difference //:flaky_test shard 1: daily failure, cached pass for "+flipDigest(t))
	shared := h.daily(events)
	shared.require(t, 1, "namespace shared")
	shared.requireComparisons(t, "missing comparison //:flaky_test: no executed row for key "+keyOf(t, uploads, "daily-fail", "//:flaky_test"))
}

// The events directory of a job holds one directory for each of its invocations, as the job keeps
// them (<configuration>-0000/bep.json and execution-log.binpb.zst): each is compared, and one with
// no build events (an invocation that ended before Bazel wrote them) is named and fails the run.
func TestDailyReadsEveryInvocationOfTheJob(t *testing.T) {
	h := newHarness(t)
	uploadRun(t, h, 701, artifacts, "executed").require(t, 0)
	flipRun(t, h, 702, "flip-pass", 1).require(t, 0)
	events := t.TempDir()
	copyDir(t, testdata(artifacts, "audit", "results"), filepath.Join(events, "x86-64-0000"))
	copyDir(t, testdata(uploads, "daily-fail", "results"), filepath.Join(events, "x86-64-flaky-0000"))
	if err := os.Mkdir(filepath.Join(events, "x86-64-race-900-0000"), 0o755); err != nil {
		t.Fatal(err)
	}
	r := h.daily(events)
	r.require(t, 1, "4 test spawns in 3 invocations", "differences: 1, missing comparisons: 1")
	r.requireComparisons(t,
		"same //:pass_test shard 1: daily pass, cached pass for "+digestOf(t, artifacts, "executed", "//:pass_test"),
		"same //:reports_test shard 1: daily pass, cached pass for "+digestOf(t, artifacts, "executed", "//:reports_test"),
		"same @@ext+//:ext_test shard 1: daily pass, cached pass for "+digestOf(t, artifacts, "executed", "@@ext+//:ext_test"),
		"difference //:flaky_test shard 1: daily failure, cached pass for "+flipDigest(t),
		"missing comparison of the invocation x86-64-race-900-0000: it holds no bep.json",
	)
	// A command line without the events directory or the bucket is a usage error.
	for _, args := range [][]string{{"daily", "--bucket", testBucket, "--region", testRegion, "--request-record", filepath.Join(t.TempDir(), "s3-requests")}, {"daily", "--events", events}} {
		var out bytes.Buffer
		if status := execute(context.Background(), args, &out, &out); status != 2 {
			t.Errorf("bazel-cache %s exited %d, want 2:\n%s", strings.Join(args, " "), status, out.String())
		}
	}
}
