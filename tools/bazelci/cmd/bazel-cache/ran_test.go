package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sjawhar/legion/tools/bazelci/bep"
)

func runRan(t *testing.T, args ...string) result {
	t.Helper()
	var out bytes.Buffer
	status := execute(context.Background(), append([]string{"ran"}, args...), &out, &out)
	t.Logf("bazel-cache ran %s\n%s", strings.Join(args, " "), out.String())
	return result{status: status, out: out.String()}
}

// lines is the output's lines that name a target, as a set.
func lines(out string) map[string]bool {
	set := map[string]bool{}
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		set[line] = true
	}
	return set
}

// onRunner puts the captured shape's two native files and its testlogs where a runner holds them
// after the invocation: the testlogs copy in a directory of the test's own and bep.json with each
// file:// reference into Bazel's testlogs directory pointed there, so a report it names is read.
func onRunner(t *testing.T, shape string) string {
	t.Helper()
	dir := t.TempDir()
	copyDir(t, testdata("bazel", shape, "testlogs"), filepath.Join(dir, "testlogs"))
	stream, err := bep.ReadFile(testdata("bazel", shape, "bep.json"))
	if err != nil {
		t.Fatal(err)
	}
	root := ""
	for _, r := range stream.TestResults {
		for _, o := range r.Outputs {
			if before, _, ok := strings.Cut(o.URI, "/testlogs/"); ok && root == "" {
				root = before + "/testlogs/"
			}
		}
	}
	if root == "" {
		t.Fatalf("bazel/%s/bep.json names no file under a testlogs directory", shape)
	}
	data, err := os.ReadFile(testdata("bazel", shape, "bep.json"))
	if err != nil {
		t.Fatal(err)
	}
	data = bytes.ReplaceAll(data, []byte(root), []byte("file://"+filepath.Join(dir, "testlogs")+"/"))
	if err := os.WriteFile(filepath.Join(dir, "bep.json"), data, 0o644); err != nil {
		t.Fatal(err)
	}
	log, err := os.ReadFile(testdata("bazel", shape, "execution-log.binpb.zst"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "execution-log.binpb.zst"), log, 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

// The reader prints, for each target an invocation requested, ran, served or local: a test target
// served by a remote cache (cachedRemotely) is served, one Bazel's persistent action cache served
// (cachedLocally) is local, and any other ran; a build-only target (//:gen) ran where a spawn of it
// executed. It reads a results directory, and the two native files as a runner holds them, whose
// executed test's Playwright report it reads where the build events name it.
func TestRanReadsServedAndRan(t *testing.T) {
	targets := []string{"//:gen", "//:pass_test", "//:reports_test", "@@ext+//:ext_test"}
	cold := runRan(t, onRunner(t, "cold"))
	cold.require(t, 0)
	hit := runRan(t, testdata("bazel", "remote-hit"))
	hit.require(t, 0)
	for _, target := range targets {
		if !lines(cold.out)[target+" ran"] {
			t.Errorf("the cold run's output holds no %q", target+" ran")
		}
		if !lines(hit.out)[target+" served"] {
			t.Errorf("the remote hit's output holds no %q", target+" served")
		}
	}
	// A target that ran in one invocation of the run ran.
	both := runRan(t, testdata("bazel", "remote-hit"), testdata("uploads", "build", "results"))
	both.require(t, 0)
	for _, want := range []string{"//:gen ran", "//:pass_test ran", "//:reports_test served", "@@ext+//:ext_test served"} {
		if !lines(both.out)[want] {
			t.Errorf("the two invocations' output holds no %q", want)
		}
	}
	// After bazel shutdown, Bazel's persistent action cache serves each test: local, its own word,
	// since a job's caches start empty and such a result is no result of the remote cache.
	local := runRan(t, testdata("bazel", "action-cache-hit"))
	local.require(t, 0)
	for _, target := range targets[1:] {
		if !lines(local.out)[target+" local"] {
			t.Errorf("the action-cache hit's output holds no %q", target+" local")
		}
	}
	runRan(t, t.TempDir()).require(t, 1, "bep.json")
}

// A browser row that failed and passed on its Playwright retry, inside one Bazel try that exited
// 0 and that Bazel records as PASSED, is a failure to ran, as to the upload and the daily
// comparison: failed, which outranks ran and is no served target.
func TestRanTakesAPlaywrightRetryAsAFailure(t *testing.T) {
	r := runRan(t, testdata("uploads", "browser-retry", "results"))
	r.require(t, 0)
	if !lines(r.out)["//:browser_retry_test failed"] {
		t.Errorf("the browser retry's output holds no %q", "//:browser_retry_test failed")
	}
	list := filepath.Join(t.TempDir(), "list.txt")
	if err := os.WriteFile(list, []byte("//:browser_retry_test\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runRan(t, "--compare", list, testdata("uploads", "browser-retry", "results")).require(t, 0, "the targets that ran are the list's 1")
}

// A job's downloaded bazel-results-* artifact stands for each invocation directory in it, beside
// the job's request record, which is no invocation: the served invocation's targets read served
// and the browser retry's failed, as each invocation's own directory reads.
func TestRanReadsAJobsResultsArtifact(t *testing.T) {
	j := newJob(t, "shard-x64-0", 1)
	served := j.add(t, "artifacts", "served", 1)
	browser := j.add(t, "uploads", "browser-retry", 1)
	job := runRan(t, j.results)
	job.require(t, 0)
	alone := runRan(t, served.results, browser.results)
	alone.require(t, 0)
	if job.out != alone.out {
		t.Errorf("the job's artifact reads\n%s\nand its invocations' directories\n%s", job.out, alone.out)
	}
	got := lines(job.out)
	for _, want := range []string{"//:pass_test served", "//:reports_test served", "@@ext+//:ext_test served", "//:browser_retry_test failed"} {
		if !got[want] {
			t.Errorf("the job's output holds no %q", want)
		}
	}
}

// An invocation whose compact log is cut short, or whose two files are of two invocations, is
// refused, named: the build-only targets after a cut would read as served.
func TestRanRefusesACutLogAndTwoInvocations(t *testing.T) {
	dir := t.TempDir()
	cut, two := filepath.Join(dir, "cut"), filepath.Join(dir, "two")
	nativePair(t, cut, testdata("bazel", "cold", "bep.json"), testdata("bazel", "cut", "execution-log.binpb.zst"))
	nativePair(t, two, testdata("bazel", "cold", "bep.json"), testdata("bazel", "remote-hit", "execution-log.binpb.zst"))
	r := runRan(t, cut)
	r.require(t, 1, cut, "so the pair misses each spawn after it")
	if strings.Contains(r.out, " served") || strings.Contains(r.out, " ran") {
		t.Errorf("ran printed a status of a cut log's invocation")
	}
	runRan(t, two).require(t, 1, two, "they are two invocations")
}

// The comparison with a drill's list names each listed target that was served (or not requested)
// as missing and each target that ran off the list as unexpected, and fails on either.
func TestRanCompareNamesMissingAndUnexpected(t *testing.T) {
	dir := t.TempDir()
	list := filepath.Join(dir, "list.txt")
	run := []string{testdata("artifacts", "served", "results"), testdata("uploads", "build", "results")}
	if err := os.WriteFile(list, []byte("# the source-file row\n//:pass_test\n//:reports_test\n//:not_requested\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	r := runRan(t, append([]string{"--compare", list}, run...)...)
	r.require(t, 1, "missing //:reports_test", "missing //:not_requested", "unexpected //:gen")
	if strings.Contains(r.out, "missing //:pass_test") || strings.Contains(r.out, "unexpected //:pass_test") {
		t.Errorf("the comparison names //:pass_test, which ran and is listed")
	}
	if err := os.WriteFile(list, []byte("//:pass_test\n//:gen\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	r = runRan(t, append([]string{"--compare", list}, run...)...)
	r.require(t, 0, "the targets that ran are the list's 2")
	if strings.Contains(r.out, "missing") || strings.Contains(r.out, "unexpected") {
		t.Errorf("an equal list printed a difference")
	}
	// A local result is no served one: listed, it is not missing, and off the list it is
	// unexpected.
	if err := os.WriteFile(list, []byte("//:pass_test\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	r = runRan(t, "--compare", list, testdata("bazel", "action-cache-hit"))
	r.require(t, 1, "unexpected //:reports_test", "unexpected @@ext+//:ext_test")
	if strings.Contains(r.out, "missing //:pass_test") {
		t.Errorf("the comparison names //:pass_test, a local result, as missing")
	}
}
