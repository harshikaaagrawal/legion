package main

import (
	"archive/zip"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/sjawhar/legion/tools/bazelci/bep"
	"github.com/sjawhar/legion/tools/bazelci/bucket"
	"github.com/sjawhar/legion/tools/bazelci/bytehours"
	"github.com/sjawhar/legion/tools/bazelci/s3record"
)

// The fixture pairs the cases read, by their set and name.
const (
	artifacts = "artifacts"
	uploads   = "uploads"
)

// A merge group's run takes every first-attempt entry: the genrule's entry and its blob, beside
// the test's own entry and its test.xml generation's.
func TestUploadMergeGroupWritesEveryEntry(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 101, event: "merge_group", branch: "gh-readonly-queue/main/pr-1-" + strings.Repeat("a", 40), attempts: oneAttempt("success")})
	s := stage(t, uploads, "build", 101, 1)
	h.gh.addJob(101, s.job, t0.Add(10*time.Minute))
	h.upload(101, 1, "workflow_run").require(t, 0, "takes every first-attempt entry")

	gen := executedDigest(t, uploads, "build", "//:gen", "Genrule")
	h.requirePass(bucket.Shared.AC(gen), cacheEntry(t, s.cache, "ac", gen))
	h.object(bucket.Shared.CAS(blobOf(t, s.cache, gen)))
	for _, d := range []string{digestOf(t, uploads, "build", "//:pass_test"), xmlDigestOf(t, uploads, "build", "//:pass_test")} {
		h.requirePass(bucket.Shared.AC(d), cacheEntry(t, s.cache, "ac", d))
	}
}

// A pull request's run takes only the entries of test actions and the blobs they name: the
// genrule's entry is left out by that scope and named apart from a refusal, its blob not written,
// and an entry with a test's outputs planted under the genrule's digest is left out too.
func TestUploadPullRequestWritesOnlyTestEntries(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 102, event: "pull_request", branch: "legion/ACME-1", attempts: oneAttempt("success")})
	s := stage(t, uploads, "build", 102, 1)
	h.gh.addJob(102, s.job, t0.Add(10*time.Minute))
	executed := stage(t, artifacts, "executed", 102, 1)
	h.gh.addJob(102, executed.job, t0.Add(11*time.Minute))
	h.upload(102, 1, "workflow_run").require(t, 0, "takes test entries only")

	gen := executedDigest(t, uploads, "build", "//:gen", "Genrule")
	h.absent(bucket.Shared.AC(gen))
	h.absent(bucket.Shared.CAS(blobOf(t, s.cache, gen)))
	test := digestOf(t, uploads, "build", "//:pass_test")
	for _, d := range []string{test, xmlDigestOf(t, uploads, "build", "//:pass_test")} {
		h.requirePass(bucket.Shared.AC(d), cacheEntry(t, s.cache, "ac", d))
	}
	// A test's entry with output files (its own test.xml, its undeclared outputs and their
	// manifest) is a test entry too.
	reports := digestOf(t, artifacts, "executed", "//:reports_test")
	if a, err := bucket.ParseActionResult(cacheEntry(t, executed.cache, "ac", reports)); err != nil || len(a.Files) == 0 || len(a.Directories) == 0 {
		t.Fatalf("the reports_test entry holds %+v (%v), want output files and a directory", a, err)
	}
	h.requirePass(bucket.Shared.AC(reports), cacheEntry(t, executed.cache, "ac", reports))

	// The plant: the test's entry under the genrule's digest, in a second pull request's run.
	h.gh.addRun(runSpec{id: 103, event: "pull_request", branch: "legion/ACME-2", attempts: oneAttempt("success")})
	planted := stage(t, uploads, "build", 103, 1)
	if err := os.WriteFile(filepath.Join(planted.cache, "bazel-new", "ac", gen[:2], gen), cacheEntry(t, s.cache, "ac", test), 0o644); err != nil {
		t.Fatal(err)
	}
	h.gh.addJob(103, planted.job, t0.Add(10*time.Minute))
	h.upload(103, 1, "workflow_run").require(t, 0, "left out "+bucket.Shared.AC(gen)+" of //:gen (Genrule)", "1 entries the run's scope leaves out, 0 entries refused")
	h.absent(bucket.Shared.AC(gen))
}

// Any other run of a branch's own code takes test entries alone too: a dispatched run of a branch
// other than main and scratch/ writes into the shared namespace, and not the genrule's entry.
func TestUploadDispatchOfABranchWritesOnlyTestEntries(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 104, event: "workflow_dispatch", branch: "legion/ACME-8", attempts: oneAttempt("success")})
	s := stage(t, uploads, "build", 104, 1)
	h.gh.addJob(104, s.job, t0.Add(10*time.Minute))
	gen := executedDigest(t, uploads, "build", "//:gen", "Genrule")
	h.upload(104, 1, "workflow_run").require(t, 0, "namespace shared", "takes test entries only", "left out "+bucket.Shared.AC(gen)+" of //:gen (Genrule)")
	h.absent(bucket.Shared.AC(gen))
	test := digestOf(t, uploads, "build", "//:pass_test")
	h.requirePass(bucket.Shared.AC(test), cacheEntry(t, s.cache, "ac", test))
}

// A dispatched run of a scratch/ branch writes every first-attempt entry under scratch/, its
// failure records too, and the write rule holds there: the shared namespace gets nothing of it,
// and a pass after the failure does not restore the digest.
func TestUploadScratchNamespaceHoldsItsOwnFailures(t *testing.T) {
	h := newHarness(t)
	d := digestOf(t, uploads, "flip-pass", "//:flaky_test")
	for i, name := range []string{"flip-pass", "flip-fail", "flip-pass"} {
		id := int64(111 + i)
		h.gh.addRun(runSpec{id: id, event: "workflow_dispatch", branch: "scratch/digest", attempts: oneAttempt("success")})
		h.gh.addJob(id, stage(t, uploads, name, id, 1).job, t0.Add(10*time.Minute))
		h.upload(id, 1, "workflow_run").require(t, 0, "namespace scratch/")
		switch i {
		case 0:
			h.requirePass(bucket.Scratch.AC(d), cacheEntry(t, testdata(uploads, name, "cache"), "ac", d))
		default:
			h.requireFailure(bucket.Scratch.AC(d))
		}
	}
	gen := executedDigest(t, uploads, "build", "//:gen", "Genrule")
	h.gh.addRun(runSpec{id: 114, event: "workflow_dispatch", branch: "scratch/build", attempts: oneAttempt("success")})
	h.gh.addJob(114, stage(t, uploads, "build", 114, 1).job, t0.Add(10*time.Minute))
	h.upload(114, 1, "workflow_run").require(t, 0)
	h.object(bucket.Scratch.AC(gen))
	for _, name := range h.fake.Names() {
		if !strings.HasPrefix(name, string(bucket.Scratch)) {
			t.Errorf("a scratch run wrote %s, outside scratch/", name)
		}
	}
	if !slices.ContainsFunc(h.fake.Names(), func(n string) bool { return strings.HasPrefix(n, string(bucket.Scratch)+"index/v1/") }) {
		t.Errorf("the scratch runs wrote no index row under scratch/index/v1/: %v", h.fake.Names())
	}

	// A pull request's failure of the same digest is the shared namespace's alone.
	h.gh.addRun(runSpec{id: 115, event: "pull_request", branch: "legion/ACME-3", attempts: oneAttempt("failure")})
	h.gh.addJob(115, stage(t, uploads, "flip-fail", 115, 1).job, t0.Add(10*time.Minute))
	h.upload(115, 1, "workflow_run").require(t, 0, "namespace shared")
	h.requireFailure(bucket.Shared.AC(d))
}

// A later attempt takes no pass and no other entry: an executed result of attempt 2 writes its
// index row and nothing else; attempt 1 of the same results writes the entries.
func TestUploadTakesEntriesFromAttemptOneOnly(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 121, event: "merge_group", branch: "gh-readonly-queue/main/pr-2-" + strings.Repeat("b", 40), attempts: twoAttempts("failure", "success")})
	h.gh.addJob(121, stage(t, artifacts, "executed", 121, 2).job, t0.Add(2*time.Hour+10*time.Minute))
	h.upload(121, 2, "workflow_run").require(t, 0, "failures only")
	for _, w := range h.fake.Writes() {
		if w.Kind != bucket.KindRow && w.Kind != bucket.KindMarker {
			t.Errorf("attempt 2's upload wrote %s (%s), and a later attempt writes rows and its marker alone", w.Name, w.Kind)
		}
	}
	pass := digestOf(t, artifacts, "executed", "//:pass_test")
	h.absent(bucket.Shared.AC(pass))
	h.object(bucket.Shared.Marker(121, 2))

	h.gh.addJob(121, stage(t, artifacts, "executed", 121, 1).job, t0.Add(10*time.Minute))
	h.upload(121, 1, "workflow_run").require(t, 0)
	h.requirePass(bucket.Shared.AC(pass), cacheEntry(t, testdata(artifacts, "executed", "cache"), "ac", pass))
}

// Each attempt's artifacts are the ones GitHub made within that attempt's run, by time: the
// upload of attempt 1 downloads attempt 1's pair alone, and attempt 2's its own.
func TestUploadAssignsArtifactsToAttemptsByTime(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 131, event: "merge_group", branch: "gh-readonly-queue/main/pr-3-" + strings.Repeat("c", 40), attempts: twoAttempts("failure", "success")})
	first := stage(t, artifacts, "executed", 131, 1)
	second := stage(t, uploads, "flip-fail", 131, 2)
	h.gh.addJob(131, first.job, t0.Add(59*time.Minute))
	h.gh.addJob(131, second.job, t0.Add(2*time.Hour+time.Minute))

	h.upload(131, 2, "workflow_run").require(t, 0)
	if got := h.gh.Downloads(); !slices.Equal(got, []string{second.job.resultsName()}) {
		t.Errorf("attempt 2's upload downloaded %v, want its results artifact %s alone", got, second.job.resultsName())
	}
	h.requireFailure(bucket.Shared.AC(digestOf(t, uploads, "flip-fail", "//:flaky_test")))

	h.upload(131, 1, "workflow_run").require(t, 0)
	if got := h.gh.Downloads()[1:]; !slices.Equal(got, []string{first.job.resultsName(), first.job.cacheName()}) {
		t.Errorf("attempt 1's upload downloaded %v, want %s and %s", got, first.job.resultsName(), first.job.cacheName())
	}
	pass := digestOf(t, artifacts, "executed", "//:pass_test")
	row := rowsOf(t, h, bucket.Shared, pass)
	if len(row) != 1 || row[0].Attempt != 1 {
		t.Errorf("the index rows of %s are %+v, want one of attempt 1", pass, row)
	}
}

// A failure of attempt 2 counts, and so does one of attempt 1.
func TestUploadRecordsFailuresFromEveryAttempt(t *testing.T) {
	d := digestOf(t, uploads, "flip-fail", "//:flaky_test")
	for _, attempt := range []int{1, 2} {
		h := newHarness(t)
		h.gh.addRun(runSpec{id: 141, event: "pull_request", branch: "legion/ACME-4", attempts: twoAttempts("failure", "failure")})
		created := t0.Add(10 * time.Minute)
		if attempt == 2 {
			created = t0.Add(2*time.Hour + 10*time.Minute)
		}
		h.gh.addJob(141, stage(t, uploads, "flip-fail", 141, attempt).job, created)
		h.upload(141, attempt, "workflow_run").require(t, 0, "failure "+bucket.Shared.AC(d))
		h.requireFailure(bucket.Shared.AC(d))
	}
}

// A fork's run writes nothing: the upload reads no artifact of it, sends the bucket nothing and
// succeeds.
func TestUploadForkRunWritesNothing(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 151, event: "pull_request", branch: "contribution", fork: true, attempts: oneAttempt("success")})
	h.gh.addJob(151, stage(t, artifacts, "executed", 151, 1).job, t0.Add(10*time.Minute))
	h.upload(151, 1, "workflow_run").require(t, 0, "a fork's run (head repository a-contributor/legion): nothing to upload")
	h.requireNoRequest()
	for _, r := range h.gh.Requests() {
		if strings.Contains(r, "/artifacts") {
			t.Errorf("the upload of a fork's run read %s", r)
		}
	}
}

// The upload runs nothing of an artifact: an executable script and a BUILD file in the cache
// artifact are neither run nor written, a blob no entry names is not written, and every file it
// extracts is left without an execute bit.
func TestUploadRunsNothingFromTheArtifacts(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 161, event: "merge_group", branch: "gh-readonly-queue/main/pr-4-" + strings.Repeat("d", 40), attempts: oneAttempt("success")})
	s := stage(t, artifacts, "executed", 161, 1)
	ran := filepath.Join(t.TempDir(), "ran")
	script := []byte("#!/bin/sh\ntouch " + ran + "\n")
	hash := sha256Hex(script)
	for _, f := range []struct {
		path string
		data []byte
	}{
		{"run-me.sh", script},
		{"BUILD", []byte("sh_binary(name = \"run-me\", srcs = [\"run-me.sh\"])\n")},
		{filepath.Join("bazel-new", "cas", hash[:2], hash), script},
		{filepath.Join("bazel-new", "run-me.sh"), script},
	} {
		path := filepath.Join(s.cache, f.path)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, f.data, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	h.gh.addJob(161, s.job, t0.Add(10*time.Minute))
	h.upload(161, 1, "workflow_run").require(t, 0)
	if _, err := os.Stat(ran); err == nil {
		t.Errorf("the planted script ran")
	}
	h.absent(bucket.Shared.CAS(hash))
	for _, name := range h.fake.Names() {
		if o, _ := h.fake.Object(name); bytes.Equal(o.Data, script) {
			t.Errorf("the bucket holds the planted script's bytes at %s", name)
		}
	}
	h.requirePass(bucket.Shared.AC(digestOf(t, artifacts, "executed", "//:pass_test")), cacheEntry(t, s.cache, "ac", digestOf(t, artifacts, "executed", "//:pass_test")))
}

// An entry in the cache artifact that no spawn of the invocation's compact log executed with that
// digest is not copied, though its blobs are all there.
func TestUploadCopiesOnlyEntriesTheLogNames(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 171, event: "merge_group", branch: "gh-readonly-queue/main/pr-5-" + strings.Repeat("e", 40), attempts: oneAttempt("success")})
	s := stage(t, artifacts, "executed", 171, 1)
	pass := digestOf(t, artifacts, "executed", "//:pass_test")
	forged := strings.Repeat("f0", 32)
	if err := os.MkdirAll(filepath.Join(s.cache, "bazel-new", "ac", forged[:2]), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(s.cache, "bazel-new", "ac", forged[:2], forged), cacheEntry(t, s.cache, "ac", pass), 0o644); err != nil {
		t.Fatal(err)
	}
	h.gh.addJob(171, s.job, t0.Add(10*time.Minute))
	h.upload(171, 1, "workflow_run").require(t, 0)
	h.absent(bucket.Shared.AC(forged))
	h.requirePass(bucket.Shared.AC(pass), cacheEntry(t, s.cache, "ac", pass))
}

// A blob whose bytes do not hash to its name is not written, and neither is the entry that names
// it; the other entries are.
func TestUploadRefusesABlobWhoseBytesDoNotMatchItsName(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 181, event: "merge_group", branch: "gh-readonly-queue/main/pr-6-" + strings.Repeat("f", 40), attempts: oneAttempt("success")})
	s := stage(t, artifacts, "executed", 181, 1)
	pass := digestOf(t, artifacts, "executed", "//:pass_test")
	a, err := bucket.ParseActionResult(cacheEntry(t, s.cache, "ac", pass))
	if err != nil {
		t.Fatal(err)
	}
	stdout := a.StdoutDigest.Hash
	if err := os.WriteFile(filepath.Join(s.cache, "bazel-new", "cas", stdout[:2], stdout), []byte("other bytes\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	h.gh.addJob(181, s.job, t0.Add(10*time.Minute))
	h.upload(181, 1, "workflow_run").require(t, 0, "refused "+bucket.Shared.AC(pass), "SHA-256")
	h.absent(bucket.Shared.CAS(stdout))
	h.absent(bucket.Shared.AC(pass))
	xml := xmlDigestOf(t, artifacts, "executed", "//:pass_test")
	h.requirePass(bucket.Shared.AC(xml), cacheEntry(t, s.cache, "ac", xml))
}

// A dispatched upload takes the run and the attempt alone and reads the rest from the API: here
// the API's event, a merge group, makes it take every entry.
func TestDispatchedUploadReadsTheRunFromTheAPI(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 191, event: "merge_group", branch: "gh-readonly-queue/main/pr-7-" + strings.Repeat("1", 40), attempts: oneAttempt("success")})
	s := stage(t, uploads, "build", 191, 1)
	h.gh.addJob(191, s.job, t0.Add(10*time.Minute))
	h.upload(191, 1, "workflow_dispatch").require(t, 0, "merge_group on gh-readonly-queue/main/pr-7-", "takes every first-attempt entry")
	want := []string{"/repos/" + testRepo + "/actions/runs/191", "/repos/" + testRepo + "/actions/runs/191/attempts/1"}
	if got := h.gh.Requests(); len(got) < 2 || !slices.Equal(got[:2], want) {
		t.Errorf("the dispatched upload's first GitHub requests are %v, want %v", got, want)
	}
	h.object(bucket.Shared.AC(executedDigest(t, uploads, "build", "//:gen", "Genrule")))
}

// A dispatched upload of an attempt the run does not have fails, names it and writes nothing.
func TestDispatchedUploadRefusesAMissingAttempt(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 201, event: "pull_request", branch: "legion/ACME-5", attempts: oneAttempt("success")})
	h.gh.addJob(201, stage(t, artifacts, "executed", 201, 1).job, t0.Add(10*time.Minute))
	h.upload(201, 3, "workflow_dispatch").require(t, 1, "run 201 has no attempt 3", "nothing written")
	h.requireNoRequest()
}

// A dispatched upload of another workflow's run fails, names the workflow and writes nothing.
func TestDispatchedUploadRefusesAnotherWorkflowsRun(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 211, event: "pull_request", branch: "legion/ACME-6", path: ".github/workflows/large-pr-label.yaml", attempts: oneAttempt("success")})
	h.gh.addJob(211, stage(t, artifacts, "executed", 211, 1).job, t0.Add(10*time.Minute))
	h.upload(211, 1, "workflow_dispatch").require(t, 1, "run 211 is a run of .github/workflows/large-pr-label.yaml", "nothing written")
	h.requireNoRequest()
}

// A dispatched upload of a fork's run fails, names the fork and writes nothing.
func TestDispatchedUploadRefusesAForkRun(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 221, event: "pull_request", branch: "contribution", fork: true, attempts: oneAttempt("success")})
	h.gh.addJob(221, stage(t, artifacts, "executed", 221, 1).job, t0.Add(10*time.Minute))
	h.upload(221, 1, "workflow_dispatch").require(t, 1, "a fork's run (head repository a-contributor/legion)", "nothing written")
	h.requireNoRequest()
	if got := h.gh.Downloads(); len(got) != 0 {
		t.Errorf("the upload downloaded %v of a fork's run", got)
	}
}

// A dispatched upload of an attempt that has not ended fails, names it and writes nothing: its
// artifacts are not all there yet, and its conclusion decides what a missing cache payload means.
func TestDispatchedUploadRefusesAnAttemptThatHasNotEnded(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 225, event: "merge_group", branch: "gh-readonly-queue/main/pr-22-" + strings.Repeat("a", 40), attempts: oneAttempt("success"), inProgress: true})
	h.gh.addJob(225, stage(t, artifacts, "executed", 225, 1).job, t0.Add(10*time.Minute))
	h.upload(225, 1, "workflow_dispatch").require(t, 1, "attempt 1 of run 225 is in_progress, not completed", "nothing written")
	h.requireNoRequest()
	if got := h.gh.Downloads(); len(got) != 0 {
		t.Errorf("the upload downloaded %v of an attempt that has not ended", got)
	}
}

// The real sharded pair: an entry and an index row for each shard, each row with its shard.
func TestUploadReadsAShardArtifact(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 231, event: "merge_group", branch: "gh-readonly-queue/main/pr-8-" + strings.Repeat("2", 40), attempts: oneAttempt("success")})
	s := stage(t, artifacts, "sharded", 231, 1)
	h.gh.addJob(231, s.job, t0.Add(10*time.Minute))
	h.upload(231, 1, "workflow_run").require(t, 0)
	a := fixture(t, artifacts, "sharded")
	spawns := a.Log.TestSpawns("//:sharded_test")
	if len(spawns) != 2 {
		t.Fatalf("the sharded fixture has %d test spawns", len(spawns))
	}
	shards := map[int32]bool{}
	for _, sp := range spawns {
		h.requirePass(bucket.Shared.AC(sp.Digest.Hash), cacheEntry(t, s.cache, "ac", sp.Digest.Hash))
		for _, r := range rowsOf(t, h, bucket.Shared, sp.Digest.Hash) {
			shards[r.Shard] = true
			if r.Status != statusPass || r.Target != "//:sharded_test" || r.Run != 231 || r.Attempt != 1 {
				t.Errorf("row %+v", r)
			}
		}
	}
	if !shards[1] || !shards[2] {
		t.Errorf("the rows name the shards %v, want 1 and 2", shards)
	}
}

// A cache artifact with no results partner supplies no pass: the upload names it in a warning,
// writes nothing of it, and succeeds, since no new try changes it.
func TestUploadRejectsMissingResultsPair(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 241, event: "merge_group", branch: "gh-readonly-queue/main/pr-9-" + strings.Repeat("3", 40), attempts: oneAttempt("success")})
	s := stage(t, artifacts, "executed", 241, 1)
	h.gh.addArtifact(241, s.job.cacheName(), t0.Add(10*time.Minute), s.job.cache)
	h.upload(241, 1, "workflow_run").requireRefused(t, source{s.job.cacheName(), ""})
	for _, name := range h.fake.Names() {
		if o, _ := h.fake.Object(name); o.Metadata[bucket.MetaKind] == string(bucket.KindPass) || o.Metadata[bucket.MetaKind] == string(bucket.KindBlob) {
			t.Errorf("the orphan cache artifact wrote %s", name)
		}
	}
}

// A cache artifact whose invocation-id.txt is not its results' Bazel UUID supplies no pass, and
// the upload names it in a warning and succeeds; the results' facts are still written, since a
// failure is always safe to record.
func TestUploadRejectsMismatchedArtifactPair(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 251, event: "merge_group", branch: "gh-readonly-queue/main/pr-10-" + strings.Repeat("4", 40), attempts: oneAttempt("success")})
	s := stage(t, artifacts, "executed", 251, 1)
	writeInvocationID(t, s, "00000000-0000-4000-8000-000000000000")
	h.gh.addJob(251, s.job, t0.Add(10*time.Minute))
	h.upload(251, 1, "workflow_run").requireRefused(t, source{s.job.cacheName(), "invocation " + s.invocation + " "})
	pass := digestOf(t, artifacts, "executed", "//:pass_test")
	h.absent(bucket.Shared.AC(pass))
	if len(rowsOf(t, h, bucket.Shared, pass)) != 1 {
		t.Errorf("the results' index row of %s was not written", pass)
	}
	for _, w := range h.fake.Writes() {
		if w.Kind == bucket.KindPass || w.Kind == bucket.KindBlob {
			t.Errorf("the refused cache artifact gave %s (%s)", w.Name, w.Kind)
		}
	}
	h.object(bucket.Shared.Marker(251, 1))
}

// Both members must belong to the selected attempt: a cache artifact named for attempt 1 that
// GitHub made during attempt 2 is refused in a warning, its results' failure is still written, no
// pass comes from it, and the upload succeeds.
func TestUploadPairsOnlyArtifactsOfTheSelectedAttempt(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 261, event: "merge_group", branch: "gh-readonly-queue/main/pr-11-" + strings.Repeat("5", 40), attempts: twoAttempts("failure", "success")})
	s := stage(t, uploads, "browser-retry", 261, 1)
	h.gh.addArtifact(261, s.job.resultsName(), t0.Add(10*time.Minute), s.job.results)
	h.gh.addArtifact(261, s.job.cacheName(), t0.Add(2*time.Hour+10*time.Minute), s.job.cache)
	h.upload(261, 1, "workflow_run").requireRefused(t, source{s.job.cacheName(), ""})
	browser := digestOf(t, uploads, "browser-retry", "//:browser_retry_test")
	h.requireFailure(bucket.Shared.AC(browser))
	h.absent(bucket.Shared.AC(xmlDigestOf(t, uploads, "browser-retry", "//:browser_retry_test")))
	if slices.Contains(h.gh.Downloads(), s.job.cacheName()) {
		t.Errorf("the upload downloaded the refused cache artifact")
	}
}

// Known failures come from validated results before cache blobs are needed: with no cache
// payload, a source attempt that failed ends the upload in success with the summary, and one that
// succeeded ends it in success with a warning that names the missing payload, after its failure
// writes; neither writes a pass.
func TestUploadWritesFailuresWhenCachePayloadIsMissing(t *testing.T) {
	d := digestOf(t, uploads, "flip-fail", "//:flaky_test")
	for _, conclusion := range []string{"failure", "cancelled", "timed_out", "success"} {
		t.Run(conclusion, func(t *testing.T) {
			h := newHarness(t)
			h.gh.addRun(runSpec{id: 271, event: "merge_group", branch: "gh-readonly-queue/main/pr-12-" + strings.Repeat("6", 40), attempts: oneAttempt(conclusion)})
			s := stage(t, uploads, "flip-fail", 271, 1)
			h.gh.addArtifact(271, s.job.resultsName(), t0.Add(10*time.Minute), s.job.results)
			if conclusion == "success" {
				h.upload(271, 1, "workflow_run").requireRefused(t, source{s.job.resultsName(), ""})
			} else {
				h.upload(271, 1, "workflow_run").require(t, 0, "failure records complete; source cache payload missing; no pass entries uploaded")
			}
			h.object(bucket.Shared.Marker(271, 1))
			h.requireFailure(bucket.Shared.AC(d))
			if len(rowsOf(t, h, bucket.Shared, d)) != 1 {
				t.Errorf("the failure's index row was not written")
			}
			for _, w := range h.fake.Writes() {
				if w.Kind == bucket.KindPass || w.Kind == bucket.KindBlob {
					t.Errorf("the upload wrote %s (%s) with no cache payload", w.Name, w.Kind)
				}
			}
		})
	}
}

// The order of writes: every failure record before any blob, pass, row or marker.
func TestUploadWritesFailuresFirst(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 281, event: "merge_group", branch: "gh-readonly-queue/main/pr-13-" + strings.Repeat("7", 40), attempts: oneAttempt("failure")})
	h.gh.addJob(281, stage(t, artifacts, "executed", 281, 1).job, t0.Add(10*time.Minute))
	h.gh.addJob(281, stage(t, uploads, "flip-fail", 281, 1).job, t0.Add(11*time.Minute))
	h.gh.addJob(281, stage(t, uploads, "browser-retry", 281, 1).job, t0.Add(12*time.Minute))
	h.upload(281, 1, "workflow_run").require(t, 0)
	h.requireFailuresFirst(
		bucket.Shared.AC(digestOf(t, uploads, "flip-fail", "//:flaky_test")),
		bucket.Shared.AC(digestOf(t, uploads, "browser-retry", "//:browser_retry_test")))
	kinds := h.kinds()
	if last := kinds[len(kinds)-1]; last != bucket.KindMarker {
		t.Errorf("the last write is a %s, want the marker", last)
	}
}

// A bucket that does not answer for a while costs a wait: each write is tried again until it
// answers, and the upload completes.
func TestUploadRetriesUntilTheBucketAnswers(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 291, event: "merge_group", branch: "gh-readonly-queue/main/pr-14-" + strings.Repeat("8", 40), attempts: oneAttempt("failure")})
	h.gh.addJob(291, stage(t, uploads, "flip-fail", 291, 1).job, t0.Add(10*time.Minute))
	h.fake.StopAnswering(1500 * time.Millisecond)
	r := h.upload(291, 1, "workflow_run", "--try-timeout", "300ms")
	r.require(t, 0, "tried again")
	h.requireFailure(bucket.Shared.AC(digestOf(t, uploads, "flip-fail", "//:flaky_test")))
	h.object(bucket.Shared.Marker(291, 1))
}

// A bucket that answers no write before the deadline: the upload fails, names the run and the
// attempt, and writes nothing.
func TestUploadUnreachableBucketFailsNamingTheRun(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 301, event: "merge_group", branch: "gh-readonly-queue/main/pr-15-" + strings.Repeat("9", 40), attempts: oneAttempt("failure")})
	h.gh.addJob(301, stage(t, uploads, "flip-fail", 301, 1).job, t0.Add(10*time.Minute))
	h.fake.StopAnswering(time.Hour)
	h.upload(301, 1, "workflow_run", "--deadline", "2s", "--try-timeout", "300ms").require(t, 1, "upload of run 301 attempt 1 did not reach the bucket")
	if w := h.fake.Writes(); len(w) != 0 {
		t.Errorf("the bucket was written: %+v", w)
	}
	if names := h.fake.Names(); len(names) != 0 {
		t.Errorf("the bucket holds %v", names)
	}
}

// A blob that a pass entry names and that the bucket already holds is copied onto itself, with
// its bytes, its own metadata and its tags: the copy is a new object, which the lifecycle rules
// count from, so in the shared namespace the blob expires no earlier than the entry that names it.
func TestUploadCopiesAnExistingBlobOntoItself(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 311, event: "merge_group", branch: "gh-readonly-queue/main/pr-16-" + strings.Repeat("a", 40), attempts: oneAttempt("success")})
	s := stage(t, artifacts, "executed", 311, 1)
	pass := digestOf(t, artifacts, "executed", "//:pass_test")
	a, err := bucket.ParseActionResult(cacheEntry(t, s.cache, "ac", pass))
	if err != nil {
		t.Fatal(err)
	}
	stdout := a.StdoutDigest.Hash
	old := time.Now().Add(-20 * 24 * time.Hour).UTC().Truncate(time.Second)
	metadata := bucket.Meta{Kind: bucket.KindBlob, Run: 1, Attempt: 1}.Metadata()
	data := cacheEntry(t, s.cache, "cas", stdout)
	seq := h.fake.Put(bucket.Shared.CAS(stdout), data, metadata, expireTags, old)
	h.gh.addJob(311, s.job, t0.Add(10*time.Minute))
	h.upload(311, 1, "workflow_run").require(t, 0)
	blob := h.object(bucket.Shared.CAS(stdout))
	if blob.Seq == seq || !blob.Created.After(old.Add(19*24*time.Hour)) {
		t.Errorf("the blob is write %d created %s, want a copy made by the upload, not write %d of %s", blob.Seq, blob.Created, seq, old)
	}
	if !bytes.Equal(blob.Data, data) || !maps.Equal(blob.Metadata, metadata) || !maps.Equal(blob.Tags, expireTags) {
		t.Errorf("the copy holds metadata %v and tags %v, want the blob's own bytes, %v and %v", blob.Metadata, blob.Tags, metadata, expireTags)
	}
	copies := 0
	for _, w := range h.fake.Writes() {
		if w.Name == blob.Name {
			copies++
			if w.Op != "copy" {
				t.Errorf("the upload wrote the blob it found with a %s", w.Op)
			}
		}
	}
	if copies != 1 {
		t.Errorf("the upload wrote the blob it found %d times, want one copy", copies)
	}
	entry := h.requirePass(bucket.Shared.AC(pass), cacheEntry(t, s.cache, "ac", pass))
	rules := bytehours.SpecRules()
	blobGone, _ := bytehours.Expiry(rules, blob.Name, int64(len(blob.Data)), blob.Tags, blob.Created)
	entryGone, _ := bytehours.Expiry(rules, entry.Name, int64(len(entry.Data)), entry.Tags, entry.Created)
	if blobGone.Before(entryGone) {
		t.Errorf("the blob expires at %s, before the entry that names it at %s", blobGone, entryGone)
	}
}

// A blob the bucket held when the upload read it and that a lifecycle rule deleted before its
// copy (S3's NoSuchKey to the copy) is written again from the cache artifact, tagged, and the
// entry that names it is written.
func TestUploadWritesABlobTheRulesDeletedBeforeItsCopy(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 312, event: "merge_group", branch: "gh-readonly-queue/main/pr-25-" + strings.Repeat("d", 40), attempts: oneAttempt("success")})
	s := stage(t, artifacts, "executed", 312, 1)
	pass := digestOf(t, artifacts, "executed", "//:pass_test")
	a, err := bucket.ParseActionResult(cacheEntry(t, s.cache, "ac", pass))
	if err != nil {
		t.Fatal(err)
	}
	name := bucket.Shared.CAS(a.StdoutDigest.Hash)
	data := cacheEntry(t, s.cache, "cas", a.StdoutDigest.Hash)
	h.fake.Put(name, data, bucket.Meta{Kind: bucket.KindBlob, Run: 1, Attempt: 1}.Metadata(), expireTags, time.Now().Add(-31*24*time.Hour))
	hold := h.fake.HoldNext(func(n string) bool { return n == name })
	go func() {
		<-hold.Reached()
		h.fake.Delete(name)
		hold.Release()
	}()
	h.gh.addJob(312, s.job, t0.Add(10*time.Minute))
	h.upload(312, 1, "workflow_run").require(t, 0)
	var ops []string
	for _, w := range h.fake.Writes() {
		if w.Name == name {
			ops = append(ops, w.Op)
		}
	}
	blob := h.object(name)
	if !slices.Equal(ops, []string{"create"}) || !bytes.Equal(blob.Data, data) || blob.Metadata[bucket.MetaRun] != "312" || !maps.Equal(blob.Tags, expireTags) {
		t.Errorf("the blob's writes are %v, and it holds metadata %v and tags %v, want one create by run 312, tagged", ops, blob.Metadata, blob.Tags)
	}
	h.requirePass(bucket.Shared.AC(pass), cacheEntry(t, s.cache, "ac", pass))
}

// expireTags are the tags of an object a lifecycle rule may delete.
var expireTags = map[string]string{bucket.ExpireTag: "yes"}

// Each object the upload writes carries its kind, run and attempt as metadata, which HeadObject
// reads (the bucket's write log), and the tag legion-expire=yes where a lifecycle rule may delete
// it: a pass entry, a blob and the index row of a pass; a failure entry, the row of a failure and
// the marker carry no tag.
func TestUploadTagsWhatTheRulesMayDelete(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 381, event: "merge_group", branch: "gh-readonly-queue/main/pr-23-" + strings.Repeat("b", 40), attempts: oneAttempt("failure")})
	h.gh.addJob(381, stage(t, artifacts, "executed", 381, 1).job, t0.Add(10*time.Minute))
	h.gh.addJob(381, stage(t, uploads, "flip-fail", 381, 1).job, t0.Add(11*time.Minute))
	h.upload(381, 1, "workflow_run").require(t, 0)
	seen := map[string]int{}
	for _, name := range h.fake.Names() {
		o, _ := h.fake.Object(name)
		kind := bucket.Kind(o.Metadata[bucket.MetaKind])
		if o.Metadata[bucket.MetaRun] != "381" || o.Metadata[bucket.MetaAttempt] != "1" {
			t.Errorf("%s carries the metadata %v, want run 381 attempt 1", name, o.Metadata)
		}
		expire, what := kind == bucket.KindPass || kind == bucket.KindBlob, string(kind)
		if kind == bucket.KindRow {
			r, err := decodeRow(o.Data)
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			expire, what = r.Status == statusPass, "row of a "+r.Status
		}
		seen[what]++
		var want map[string]string
		if expire {
			want = expireTags
		}
		if !maps.Equal(o.Tags, want) {
			t.Errorf("the %s %s carries the tags %v, want %v", what, name, o.Tags, want)
		}
	}
	for _, what := range []string{"pass", "failure", "blob", "row of a pass", "row of a failure", "marker"} {
		if seen[what] == 0 {
			t.Errorf("the upload wrote no %s, and the case reads one of each kind: %v", what, seen)
		}
	}
}

// Without the role's credentials in the environment the upload fails, says so, and sends the
// bucket nothing.
func TestUploadWithoutCredentialsWritesNothing(t *testing.T) {
	h := newHarness(t)
	t.Setenv("AWS_ACCESS_KEY_ID", "")
	h.gh.addRun(runSpec{id: 391, event: "merge_group", branch: "gh-readonly-queue/main/pr-24-" + strings.Repeat("c", 40), attempts: oneAttempt("failure")})
	h.gh.addJob(391, stage(t, uploads, "flip-fail", 391, 1).job, t0.Add(10*time.Minute))
	h.upload(391, 1, "workflow_run").require(t, 1, "upload of run 391 attempt 1: no AWS credentials", "nothing written")
	h.requireNoRequest()
}

// The real Playwright report of one row that failed and passed on its retry names that row, and
// a report whose rows passed names none.
func TestUploadRecordsARetriedRowAsAFailure(t *testing.T) {
	report, err := os.ReadFile(testdata("playwright", "report.json"))
	if err != nil {
		t.Fatal(err)
	}
	rows, err := retriedRows(report)
	if err != nil || len(rows) != 1 || !strings.Contains(rows[0], "passes once its marker exists (failed on try 1)") {
		t.Errorf("the retried report names %q (%v), want its one row, failed on try 1", rows, err)
	}
	passed, err := os.ReadFile(testdata("artifacts", "executed", "results", "testlogs", "d000003", "test.outputs", "playwright-report.json"))
	if err != nil {
		t.Fatal(err)
	}
	if rows, err := retriedRows(passed); err != nil || len(rows) != 0 {
		t.Errorf("a report whose rows passed names %q (%v)", rows, err)
	}
	if _, err := retriedRows([]byte(`{"config": {}}`)); err == nil {
		t.Errorf("a report with no suites reads as one with no failed row")
	}
}

// End to end: a browser-style target exits 0, and its Playwright report holds a row that failed
// and passed on its retry, so the upload records a failure for its digest and writes no pass for
// it.
func TestUploadRecordsARetriedBrowserRowAsAFailure(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 321, event: "merge_group", branch: "gh-readonly-queue/main/pr-17-" + strings.Repeat("b", 40), attempts: oneAttempt("success")})
	s := stage(t, uploads, "browser-retry", 321, 1)
	h.gh.addJob(321, s.job, t0.Add(10*time.Minute))
	d := digestOf(t, uploads, "browser-retry", "//:browser_retry_test")
	if _, err := os.Stat(filepath.Join(s.cache, "bazel-new", "ac", d[:2], d)); err != nil {
		t.Fatalf("the fixture's cache artifact holds no pass for %s, so the case proves nothing: %v", d, err)
	}
	h.upload(321, 1, "workflow_run").require(t, 0, "failure "+bucket.Shared.AC(d), "passes once its marker exists (failed on try 1)")
	h.requireFailure(bucket.Shared.AC(d))
	for _, w := range h.fake.Writes() {
		if w.Name == bucket.Shared.AC(d) && w.Kind != bucket.KindFailure {
			t.Errorf("the upload wrote a %s at %s", w.Kind, w.Name)
		}
	}
	rows := rowsOf(t, h, bucket.Shared, d)
	if len(rows) != 1 || rows[0].Status != statusFailure {
		t.Errorf("the index rows of %s are %+v, want one failure", d, rows)
	}
}

// withReport puts report in place of the staged browser-retry pair's Playwright report and
// records its SHA-256 and length in the manifest, since the reader refuses a report whose bytes
// differ from the manifest's.
func withReport(t *testing.T, s staged, report []byte) {
	t.Helper()
	const rel = "testlogs/d000001/test.outputs/playwright-report.json"
	if err := os.WriteFile(filepath.Join(s.results, filepath.FromSlash(rel)), report, 0o644); err != nil {
		t.Fatal(err)
	}
	rehash(t, s.results, rel)
}

// End to end on a real Playwright report of the shape packages/dispatch/e2e/playwright.config.ts
// gives one: named projects, a file suite per spec file with a describe suite inside it, and one
// retry of a failed row (testdata/playwright-projects, captured). Staged in place of the
// browser-retry pair's report, its chromium row that failed and passed on its retry makes the
// target's pass a failure of its digest, and no pass is written for it; its rows that passed and
// its skipped rows name nothing. The same report with that row passing on its first try writes the
// pass.
func TestUploadRecordsARetriedDispatchBrowserRowAsAFailure(t *testing.T) {
	report, err := os.ReadFile(testdata("playwright-projects", "report.json"))
	if err != nil {
		t.Fatal(err)
	}
	const row = "projects.e2e.ts > the describe suite > passes on its retry in chromium (failed on try 1)"
	if rows, err := retriedRows(report); err != nil || !slices.Equal(rows, []string{row}) {
		t.Fatalf("the report names %q (%v), want its one flaky row", rows, err)
	}
	d := digestOf(t, uploads, "browser-retry", "//:browser_retry_test")

	h := newHarness(t)
	h.gh.addRun(runSpec{id: 322, event: "merge_group", branch: "gh-readonly-queue/main/pr-17-" + strings.Repeat("e", 40), attempts: oneAttempt("success")})
	s := stage(t, uploads, "browser-retry", 322, 1)
	withReport(t, s, report)
	if _, err := os.Stat(filepath.Join(s.cache, "bazel-new", "ac", d[:2], d)); err != nil {
		t.Fatalf("the fixture's cache artifact holds no pass for %s, so the case proves nothing: %v", d, err)
	}
	h.gh.addJob(322, s.job, t0.Add(10*time.Minute))
	h.upload(322, 1, "workflow_run").require(t, 0, "failure "+bucket.Shared.AC(d), row)
	h.requireFailure(bucket.Shared.AC(d))
	for _, w := range h.fake.Writes() {
		if w.Name == bucket.Shared.AC(d) && w.Kind != bucket.KindFailure {
			t.Errorf("the upload wrote a %s at %s", w.Kind, w.Name)
		}
	}
	if rows := rowsOf(t, h, bucket.Shared, d); len(rows) != 1 || rows[0].Status != statusFailure {
		t.Errorf("the index rows of %s are %+v, want one failure", d, rows)
	}

	// The control: the row passed on its first try, so the report names no failed row and the
	// target's pass is written.
	var r map[string]any
	if err := json.Unmarshal(report, &r); err != nil {
		t.Fatal(err)
	}
	spec := r["suites"].([]any)[0].(map[string]any)["suites"].([]any)[0].(map[string]any)["specs"].([]any)[0].(map[string]any)
	flaky := spec["tests"].([]any)[0].(map[string]any)
	if flaky["projectName"] != "chromium" || flaky["status"] != "flaky" {
		t.Fatalf("the report's first test is %v of %v, want the flaky chromium one", flaky["status"], flaky["projectName"])
	}
	flaky["status"] = "expected"
	flaky["results"] = flaky["results"].([]any)[1:]
	flaky["results"].([]any)[0].(map[string]any)["retry"] = float64(0)
	passed, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	if rows, err := retriedRows(passed); err != nil || len(rows) != 0 {
		t.Fatalf("the control report names %q (%v), want no row", rows, err)
	}
	c := newHarness(t)
	c.gh.addRun(runSpec{id: 323, event: "merge_group", branch: "gh-readonly-queue/main/pr-17-" + strings.Repeat("f", 40), attempts: oneAttempt("success")})
	cs := stage(t, uploads, "browser-retry", 323, 1)
	withReport(t, cs, passed)
	c.gh.addJob(323, cs.job, t0.Add(10*time.Minute))
	c.upload(323, 1, "workflow_run").require(t, 0)
	c.requirePass(bucket.Shared.AC(d), cacheEntry(t, cs.cache, "ac", d))
}

// Under --flaky_test_attempts=2, a test that failed and then passed is a failure of its digest:
// the passing try's entry in the cache artifact is not written.
func TestPassOnALaterTryIsAFailure(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 331, event: "merge_group", branch: "gh-readonly-queue/main/pr-18-" + strings.Repeat("c", 40), attempts: oneAttempt("success")})
	s := stage(t, artifacts, "retry", 331, 1)
	h.gh.addJob(331, s.job, t0.Add(10*time.Minute))
	d := digestOf(t, artifacts, "retry", "//:flaky_test")
	if a, err := bucket.ParseActionResult(cacheEntry(t, s.cache, "ac", d)); err != nil || a.ExitCode != 0 {
		t.Fatalf("the fixture's cache artifact holds no pass of the second try for %s: %v", d, err)
	}
	h.upload(331, 1, "workflow_run").require(t, 0, "failure "+bucket.Shared.AC(d))
	h.requireFailure(bucket.Shared.AC(d))
}

// The audit mode's failure, whose spawn has no digest, takes its digest from the index by its
// input key, so the pass the cache held for that digest becomes a failure; the audit run writes
// no index row. The audit run is a scheduled run on main, whose head commit is one of main's.
func TestUploadRecordsADailyFailureByKey(t *testing.T) {
	h := newHarness(t)
	d := digestOf(t, uploads, "flip-pass", "//:flaky_test")
	h.gh.addRun(runSpec{id: 341, event: "merge_group", branch: "gh-readonly-queue/main/pr-19-" + strings.Repeat("d", 40), attempts: oneAttempt("success")})
	h.gh.addJob(341, stage(t, uploads, "flip-pass", 341, 1).job, t0.Add(10*time.Minute))
	h.upload(341, 1, "workflow_run").require(t, 0)
	h.requirePass(bucket.Shared.AC(d), cacheEntry(t, testdata(uploads, "flip-pass", "cache"), "ac", d))
	rows := len(rowsOf(t, h, bucket.Shared, d))

	h.gh.addRun(runSpec{id: 342, event: "schedule", branch: "main", sha: strings.Repeat("3", 40), attempts: oneAttempt("failure")})
	h.gh.addMainCommit(strings.Repeat("3", 40))
	h.gh.addJob(342, stage(t, uploads, "daily-fail", 342, 1).job, t0.Add(10*time.Minute))
	h.upload(342, 1, "workflow_run").require(t, 0, "failure "+bucket.Shared.AC(d))
	h.requireFailure(bucket.Shared.AC(d))
	if got := len(rowsOf(t, h, bucket.Shared, d)); got != rows {
		t.Errorf("the audit run wrote %d index rows for %s", got-rows, d)
	}
}

// A run with no invocation artifact (any run before the reuse pull request) prints so, writes
// nothing and succeeds.
func TestUploadOfARunWithNoInvocationArtifactsWritesNothing(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 351, event: "pull_request", branch: "legion/ACME-7", attempts: oneAttempt("success")})
	h.gh.addArtifact(351, "go-test-events-1", t0.Add(10*time.Minute), testdata("github"))
	h.upload(351, 1, "workflow_run").require(t, 0, "no invocation artifacts")
	h.requireNoRequest()
}

// The program's record of every request it sent the bucket, made where each request leaves the
// program (s3record's Transport under the S3 client), is the stand-in's own log of what it
// received, request by request: the method, the key, the query's names, the status, the bytes
// each way and an error's code. The case's upload sends each kind of request it has: a HEAD that
// misses a blob and one that finds it, the copy of that blob onto itself, whose answer has a body,
// writes, and a pass's conditional create, which the stand-in refuses with 412.
func TestUploadRecordsEveryBucketRequest(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 361, event: "merge_group", branch: "gh-readonly-queue/main/pr-20-" + strings.Repeat("e", 40), attempts: oneAttempt("failure")})
	s := stage(t, artifacts, "executed", 361, 1)
	pass := digestOf(t, artifacts, "executed", "//:pass_test")
	a, err := bucket.ParseActionResult(cacheEntry(t, s.cache, "ac", pass))
	if err != nil {
		t.Fatal(err)
	}
	stdout := a.StdoutDigest.Hash
	h.fake.Put(bucket.Shared.CAS(stdout), cacheEntry(t, s.cache, "cas", stdout), bucket.Meta{Kind: bucket.KindBlob, Run: 1, Attempt: 1}.Metadata(), expireTags, time.Now().Add(-20*24*time.Hour))
	h.fake.Put(bucket.Shared.AC(pass), cacheEntry(t, s.cache, "ac", pass), bucket.Meta{Kind: bucket.KindPass, Run: 1, Attempt: 1}.Metadata(), expireTags, time.Time{})
	h.gh.addJob(361, s.job, t0.Add(10*time.Minute))
	h.gh.addJob(361, stage(t, uploads, "flip-fail", 361, 1).job, t0.Add(11*time.Minute))
	// One request at a time, so the record and the stand-in's log hold them in one order.
	h.upload(361, 1, "workflow_run", "--writers", "1").require(t, 0, "entry exists at "+bucket.Shared.AC(pass))
	records, files, err := s3record.ReadDir(h.record)
	if err != nil || files != 1 {
		t.Fatalf("the record directory holds %d record files (%v), want the upload's one", files, err)
	}
	served := h.fake.Requests()
	if len(records) != len(served) {
		t.Fatalf("the program recorded %d requests and the stand-in served %d", len(records), len(served))
	}
	seen := map[string]int{}
	for i, r := range records {
		want := served[i]
		if r.Time.IsZero() || r.Time.After(want.Time.Add(time.Second)) {
			t.Errorf("request %d left at %s, and the stand-in got it at %s", i, r.Time, want.Time)
		}
		if r.Method != want.Method || r.Key != want.Key || !slices.Equal(r.Query, want.Query) || r.Status != want.Status ||
			r.RequestBytes != want.RequestBytes || r.ResponseBytes != want.ResponseBytes || r.ErrorCode != want.ErrorCode || r.Error != "" {
			t.Errorf("request %d: recorded %+v, served %+v", i, r, want)
		}
		kind := r.Method + " " + strconv.Itoa(r.Status)
		if r.CopySource != "" && r.ResponseBytes > 0 {
			kind = "copy with a body"
		}
		seen[kind]++
	}
	for _, kind := range []string{"HEAD 404", "HEAD 200", "copy with a body", "PUT 200", "PUT 412"} {
		if seen[kind] == 0 {
			t.Errorf("the record holds no %s, and the case sends one: %v", kind, seen)
		}
	}
}

// The program prints the GitHub ID token's issuer, audience and expiry, for the audience the
// writer role trusts, and the expiry of the AWS credentials the role's session gave, and never a
// token's or a key's value.
func TestUploadPrintsTheCredentialsClaimsAndNoToken(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 371, event: "merge_group", branch: "gh-readonly-queue/main/pr-21-" + strings.Repeat("f", 40), attempts: oneAttempt("success")})
	h.gh.addJob(371, stage(t, artifacts, "executed", 371, 1).job, t0.Add(10*time.Minute))
	idExpiry := time.Date(2026, 12, 5, 23, 0, 0, 0, time.UTC)
	idToken, request := credentialServers(t, "sts.amazonaws.com", idExpiry)
	// configure-aws-credentials' aws-expiration output: the session's expiry as JSON, quotes and
	// all.
	r := h.upload(371, 1, "workflow_run", "--credential-expiry", `"2026-12-06T00:00:00.000Z"`)
	r.require(t, 0,
		"GitHub ID token: issuer https://token.actions.githubusercontent.com, audience sts.amazonaws.com, expires 2026-12-05T23:00:00Z",
		"AWS credentials: expire 2026-12-06T00:00:00Z")
	for _, secret := range []string{idToken, request, testAccessKey, testSecretKey, testSessionToken} {
		if strings.Contains(r.out, secret) {
			t.Errorf("the output holds a token's or a key's value %q", secret)
		}
	}
}

// Content refusals cannot prevent an independently valid invocation's failure records.
func TestUploadKeepsValidFailuresBesideMalformedArtifacts(t *testing.T) {
	for _, kind := range []string{"results", "cache"} {
		payload := "bazel-new/ac/ab/" + strings.Repeat("ab", 32)
		for _, c := range []struct {
			name           string
			names          []string
			negativeOffset bool
			resultsOnly    bool
			checksum       uint32
			refusal        string
		}{
			{name: "parent file", names: []string{"bazel-new/ac/ab", "bazel-new/ac/ab/h"}, resultsOnly: true, refusal: syscall.ENOTDIR.Error()},
			{name: "child file first", names: []string{"bazel-new/ac/ab/h", "bazel-new/ac/ab"}, resultsOnly: true, refusal: syscall.EEXIST.Error()},
			{name: "long component", names: []string{"bazel-new/ac/" + strings.Repeat("x", 300)}, resultsOnly: true, refusal: syscall.ENAMETOOLONG.Error()},
			{name: "nul", names: []string{"bazel-new/ac/x\x00y"}, resultsOnly: true, refusal: syscall.EINVAL.Error()},
			{name: "duplicate payload", names: []string{payload, payload}, refusal: syscall.EEXIST.Error()},
			{name: "checksum", names: []string{payload}, checksum: 1, refusal: zip.ErrChecksum.Error()},
			{name: "negative zip64 offset", names: []string{payload}, negativeOffset: true, refusal: "negative offset"},
		} {
			if kind == "cache" && c.resultsOnly {
				continue
			}
			t.Run(kind+"/"+c.name, func(t *testing.T) {
				h := newHarness(t)
				h.gh.addRun(runSpec{id: 870, event: "merge_group", branch: "gh-readonly-queue/main/pr-40-" + strings.Repeat("a", 40), attempts: oneAttempt("failure")})
				valid := stage(t, uploads, "flip-fail", 870, 1)
				h.gh.addJob(870, valid.job, t0.Add(10*time.Minute))
				malformed := stage(t, artifacts, "executed", 870, 1)
				name := malformed.job.resultsName()
				if kind == "cache" {
					h.gh.addArtifact(870, malformed.job.resultsName(), t0.Add(11*time.Minute), malformed.job.results)
					name = malformed.job.cacheName()
				}
				// The malformed members lie in the invocation's directory, as each member of a
				// job's artifact does.
				var names []string
				for _, n := range c.names {
					names = append(names, malformed.invocation+"/"+n)
				}
				checksum := c.checksum
				if checksum == 0 {
					checksum = crc32.ChecksumIEEE([]byte("bytes"))
				}
				h.gh.addArchive(870, name, t0.Add(11*time.Minute), memberArchive(t, names, checksum, c.negativeOffset))
				r := h.upload(870, 1, "workflow_run")
				r.require(t, 0, "::warning::", "the "+kind+" artifact "+name+" (", c.refusal)
				if kind == "cache" && strings.Contains(r.out, "holds no invocation-id.txt") {
					t.Errorf("the malformed payload was ignored instead of refused:\n%s", r.out)
				}
				h.requireFailure(bucket.Shared.AC(digestOf(t, uploads, "flip-fail", "//:flaky_test")))
				h.object(bucket.Shared.Marker(870, 1))
				for _, label := range []string{"//:pass_test", "//:reports_test"} {
					h.absent(bucket.Shared.AC(digestOf(t, artifacts, "executed", label)))
				}
			})
		}
	}
}

// Results extraction fails before writes; cache extraction fails after failure records.
// Neither environment failure may write the completion marker.
func TestUploadFailsOnALocalExtractionError(t *testing.T) {
	for _, kind := range []string{"results", "cache"} {
		for _, operation := range []string{"write", "close"} {
			t.Run(kind+"/"+operation, func(t *testing.T) {
				h := newHarness(t)
				h.gh.addRun(runSpec{id: 871, event: "merge_group", branch: "gh-readonly-queue/main/pr-41-" + strings.Repeat("a", 40), attempts: oneAttempt("failure")})
				s := stage(t, uploads, "flip-fail", 871, 1)
				h.gh.addJob(871, s.job, t0.Add(10*time.Minute))
				name := s.job.resultsName()
				if kind == "cache" {
					name = s.job.cacheName()
				}
				create := createArtifactFile
				t.Cleanup(func() { createArtifactFile = create })
				createArtifactFile = func(dst string) (io.WriteCloser, error) {
					out, err := create(dst)
					if !strings.Contains(dst, string(filepath.Separator)+name+string(filepath.Separator)) {
						return out, err
					}
					fault := &fs.PathError{Op: operation, Path: dst, Err: syscall.EIO}
					broken := failedOutput{WriteCloser: out}
					if operation == "write" {
						broken.writeErr = fault
					} else {
						broken.closeErr = fault
					}
					return broken, err
				}
				h.upload(871, 1, "workflow_run").require(t, 1)
				h.requireNoWriteOf(bucket.KindPass, bucket.KindBlob, bucket.KindRow, bucket.KindMarker)
				if kind == "results" {
					h.requireNoWriteOf(bucket.KindFailure)
				} else {
					h.requireFailure(bucket.Shared.AC(digestOf(t, uploads, "flip-fail", "//:flaky_test")))
				}
			})
		}
	}
}

func TestUploadFailsOnAResultsArtifactReadError(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 873, event: "merge_group", branch: "gh-readonly-queue/main/pr-43-" + strings.Repeat("c", 40), attempts: oneAttempt("failure")})
	s := stage(t, uploads, "flip-fail", 873, 1)
	h.gh.addJob(873, s.job, t0.Add(10*time.Minute))
	read := readArtifact
	t.Cleanup(func() { readArtifact = read })
	readArtifact = func(dir string) (*bep.Artifact, error) {
		return nil, fmt.Errorf("reading manifest: %w", &fs.PathError{Op: "read", Path: filepath.Join(dir, "manifest.json"), Err: syscall.EIO})
	}
	h.upload(873, 1, "workflow_run").require(t, 1)
	h.requireNoWriteOf(bucket.KindFailure, bucket.KindPass, bucket.KindBlob, bucket.KindRow, bucket.KindMarker)
}

func TestUploadFailsOnAnInvocationIDReadError(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 872, event: "merge_group", branch: "gh-readonly-queue/main/pr-42-" + strings.Repeat("b", 40), attempts: oneAttempt("failure")})
	s := stage(t, uploads, "flip-fail", 872, 1)
	h.gh.addJob(872, s.job, t0.Add(10*time.Minute))
	read := readInvocationID
	t.Cleanup(func() { readInvocationID = read })
	readInvocationID = func(path string) ([]byte, error) {
		return nil, errors.Join(errors.New("reading invocation ID"), &fs.PathError{Op: "read", Path: path, Err: syscall.EIO})
	}
	h.upload(872, 1, "workflow_run").require(t, 1)
	h.requireNoWriteOf(bucket.KindPass, bucket.KindBlob, bucket.KindRow, bucket.KindMarker)
	h.requireFailure(bucket.Shared.AC(digestOf(t, uploads, "flip-fail", "//:flaky_test")))
}

// A cache archive can omit invocation-id.txt; this is content, not a disk failure.
func TestUploadRefusesMissingInvocationID(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 874, event: "merge_group", branch: "gh-readonly-queue/main/pr-44-" + strings.Repeat("d", 40), attempts: oneAttempt("failure")})
	s := stage(t, uploads, "flip-fail", 874, 1)
	if err := os.Remove(filepath.Join(s.cache, "invocation-id.txt")); err != nil {
		t.Fatal(err)
	}
	h.gh.addJob(874, s.job, t0.Add(10*time.Minute))
	h.upload(874, 1, "workflow_run").require(t, 0, "::warning::", s.job.cacheName(), "holds no invocation-id.txt")
	h.requireNoWriteOf(bucket.KindPass, bucket.KindBlob)
	h.requireFailure(bucket.Shared.AC(digestOf(t, uploads, "flip-fail", "//:flaky_test")))
	h.object(bucket.Shared.Marker(874, 1))
}

// executedDigest is the action digest of the first executed spawn of label with the mnemonic given.
func executedDigest(t *testing.T, set, name, label, mnemonic string) string {
	t.Helper()
	a := fixture(t, set, name)
	for i := range a.Log.Spawns {
		if s := &a.Log.Spawns[i]; s.TargetLabel == label && s.Mnemonic == mnemonic && !s.CacheHit && s.Digest != nil {
			return s.Digest.Hash
		}
	}
	t.Fatalf("%s/%s has no executed %s spawn of %s", set, name, mnemonic, label)
	return ""
}

// blobOf is the digest of the one output file of the entry of hash in a cache artifact.
func blobOf(t *testing.T, cache, hash string) string {
	t.Helper()
	a, err := bucket.ParseActionResult(cacheEntry(t, cache, "ac", hash))
	if err != nil || len(a.Files) != 1 {
		t.Fatalf("the entry %s holds %d output files (%v), want one", hash, len(a.Files), err)
	}
	return a.Files[0].Digest.Hash
}

// rowsOf reads the index rows of the digest in the namespace.
func rowsOf(t *testing.T, h *harness, ns bucket.Namespace, digest string) []row {
	t.Helper()
	var rows []row
	for _, o := range rowObjects(h, ns, digest) {
		r, err := decodeRow(o.Data)
		if err != nil {
			t.Fatalf("%s: %v", o.Name, err)
		}
		rows = append(rows, r)
	}
	return rows
}

// s3Of is an S3 client of the harness's stand-in, with the credentials the harness put in the
// environment.
func s3Of(h *harness) *bucket.S3 {
	h.t.Helper()
	creds, err := bucket.EnvironmentCredentials()
	if err != nil {
		h.t.Fatal(err)
	}
	return bucket.NewS3(bucket.S3Options{Bucket: testBucket, Region: testRegion, Endpoint: h.endpoint, Credentials: creds, HTTPClient: http.DefaultClient})
}

func TestUploadFailsWhenDownloadedArchiveCannotOpen(t *testing.T) {
	for _, kind := range []string{"results", "cache"} {
		t.Run(kind, func(t *testing.T) {
			h := newHarness(t)
			h.gh.addRun(runSpec{id: 875, event: "merge_group", branch: "gh-readonly-queue/main/pr-45-" + strings.Repeat("e", 40), attempts: oneAttempt("failure")})
			s := stage(t, uploads, "flip-fail", 875, 1)
			h.gh.addJob(875, s.job, t0.Add(10*time.Minute))
			name := s.job.resultsName()
			if kind == "cache" {
				name = s.job.cacheName()
			}
			open := openArtifactArchive
			t.Cleanup(func() { openArtifactArchive = open })
			openArtifactArchive = func(src string) (*os.File, error) {
				if filepath.Base(src) == name+".zip" {
					// Exercise the open boundary with a real ENOENT, without removing the
					// downloaded file: cleanup must not mask the classification under test.
					return open(src + ".missing")
				}
				return open(src)
			}
			h.upload(875, 1, "workflow_run").require(t, 1)
			h.requireNoWriteOf(bucket.KindPass, bucket.KindBlob, bucket.KindRow, bucket.KindMarker)
			if kind == "results" {
				h.requireNoWriteOf(bucket.KindFailure)
			} else {
				h.requireFailure(bucket.Shared.AC(digestOf(t, uploads, "flip-fail", "//:flaky_test")))
			}
		})
	}
}
