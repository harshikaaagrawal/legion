package main

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/legion/tools/bazelci/bucket"
	"github.com/sjawhar/legion/tools/bazelci/bucket/bucketfake"
	"github.com/sjawhar/legion/tools/bazelci/github"
)

// The cases of a job's two artifacts that hold several invocations. The job of most of them runs
// two real captured invocations: artifacts/executed, whose executed tests name their reports, and
// uploads/browser-retry, whose target passed with a Playwright row that failed and then passed on
// its retry, so it is a failure of its digest beside its test.xml generation's pass.

// twoInvocationJob is job shard-x64-0 of run's first attempt with the executed invocation and the
// browser-retry one.
func twoInvocationJob(t *testing.T, run int64) (j jobArtifacts, executed, browser staged) {
	t.Helper()
	j = newJob(t, "shard-x64-0", 1)
	return j, j.add(t, artifacts, "executed", run), j.add(t, uploads, "browser-retry", run)
}

// bazelUUID is the Bazel invocation UUID of a captured invocation.
func bazelUUID(t *testing.T, set, name string) string {
	t.Helper()
	return fixture(t, set, name).Manifest.Origin.BazelUUID
}

// writeInvocationID makes a staged invocation's cache directory name the Bazel invocation id.
func writeInvocationID(t *testing.T, s staged, id string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(s.cache, "invocation-id.txt"), []byte(id+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
}

// setOrigin sets the given fields of an invocation directory's manifest origin.
func setOrigin(t *testing.T, results string, fields map[string]any) {
	t.Helper()
	path := filepath.Join(results, "manifest.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatal(err)
	}
	for field, value := range fields {
		m["origin"].(map[string]any)[field] = value
	}
	if data, err = json.MarshalIndent(m, "", "  "); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
}

// requireFailuresFirst fails unless the bucket's write log holds the failure records given, each
// once, before any other write, and at least one pass after them.
func (h *harness) requireFailuresFirst(failures ...string) {
	h.t.Helper()
	writes := h.fake.Writes()
	n := 0
	for n < len(writes) && writes[n].Kind == bucket.KindFailure {
		n++
	}
	var names []string
	for _, w := range writes[:n] {
		names = append(names, w.Name)
	}
	slices.Sort(names)
	slices.Sort(failures)
	if !slices.Equal(names, failures) {
		h.t.Errorf("the write log starts with the failure records %v, want %v", names, failures)
	}
	if slices.ContainsFunc(writes[n:], func(w bucketfake.Write) bool { return w.Kind == bucket.KindFailure }) {
		h.t.Errorf("the write log holds a failure record after another write: %v", h.kinds())
	}
	if !slices.ContainsFunc(writes[n:], func(w bucketfake.Write) bool { return w.Kind == bucket.KindPass }) {
		h.t.Errorf("the write log holds no pass after its failure records: %v", h.kinds())
	}
}

// A job's two invocations travel in one pair of artifacts, each in its own directory beside the
// job's request record: the upload downloads each artifact once, refuses nothing, records the
// browser target's retried row as a failure before any pass, writes the executed invocation's
// passes, and writes each invocation's index rows under that invocation's own token and UUID.
func TestUploadReadsATwoInvocationJob(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 901, event: "merge_group", branch: "gh-readonly-queue/main/pr-50-" + strings.Repeat("a", 40), attempts: oneAttempt("success")})
	j, executed, browser := twoInvocationJob(t, 901)
	h.gh.addJob(901, j, t0.Add(10*time.Minute))
	r := h.upload(901, 1, "workflow_run")
	r.require(t, 0, "0 sources refused")
	if strings.Contains(r.out, "::warning::") {
		t.Errorf("the upload of a valid two-invocation job printed a warning")
	}
	if got := h.gh.Downloads(); !slices.Equal(got, []string{j.resultsName(), j.cacheName()}) {
		t.Errorf("the upload downloaded %v, want each of the job's two artifacts once", got)
	}
	failed := digestOf(t, uploads, "browser-retry", "//:browser_retry_test")
	h.requireFailuresFirst(bucket.Shared.AC(failed))
	xml := xmlDigestOf(t, uploads, "browser-retry", "//:browser_retry_test")
	h.requirePass(bucket.Shared.AC(xml), cacheEntry(t, browser.cache, "ac", xml))
	for _, c := range []struct {
		s         staged
		set, name string
		label     string
		status    string
	}{
		{executed, artifacts, "executed", "//:pass_test", statusPass},
		{executed, artifacts, "executed", "//:reports_test", statusPass},
		{executed, artifacts, "executed", "@@ext+//:ext_test", statusPass},
		{browser, uploads, "browser-retry", "//:browser_retry_test", statusFailure},
	} {
		d := digestOf(t, c.set, c.name, c.label)
		if c.status == statusPass {
			h.requirePass(bucket.Shared.AC(d), cacheEntry(t, c.s.cache, "ac", d))
		}
		rows := rowsOf(t, h, bucket.Shared, d)
		if len(rows) != 1 || rows[0].Status != c.status || rows[0].Job != "shard-x64-0" || rows[0].Invocation != c.s.invocation || rows[0].InvocationID != bazelUUID(t, c.set, c.name) {
			t.Errorf("the index rows of %s are %+v, want one %s row of job shard-x64-0, invocation %s", c.label, rows, c.status, c.s.invocation)
		}
	}
}

// A cache directory that is absent, names another invocation's UUID, or lies under another name
// gives no blob and no pass of its own, and takes nothing from its neighbor: the neighbor's
// failure record is still written before any pass, the neighbor's own passes still come from its
// own directory, and the upload names the refusal and succeeds.
func TestUploadKeepsANeighborsFailureBesideABadCacheDirectory(t *testing.T) {
	failed := digestOf(t, uploads, "browser-retry", "//:browser_retry_test")
	xml := xmlDigestOf(t, uploads, "browser-retry", "//:browser_retry_test")
	pass := digestOf(t, artifacts, "executed", "//:pass_test")
	executedUUID := bazelUUID(t, artifacts, "executed")
	for _, c := range []struct {
		name       string
		conclusion string
		spoil      func(t *testing.T, j jobArtifacts, executed, browser staged)
		// executedPass says which invocation's own passes are written.
		executedPass bool
		refused      func(j jobArtifacts, executed, browser staged) []source
	}{
		{"browser directory absent", "success", func(t *testing.T, j jobArtifacts, _, browser staged) {
			if err := os.RemoveAll(browser.cache); err != nil {
				t.Fatal(err)
			}
		}, true, func(j jobArtifacts, _, browser staged) []source {
			return []source{{j.resultsName(), "invocation " + browser.invocation + ", "}}
		}},
		{"browser directory absent from a failed attempt", "failure", func(t *testing.T, j jobArtifacts, _, browser staged) {
			if err := os.RemoveAll(browser.cache); err != nil {
				t.Fatal(err)
			}
		}, true, nil},
		{"executed directory absent", "success", func(t *testing.T, j jobArtifacts, executed, _ staged) {
			if err := os.RemoveAll(executed.cache); err != nil {
				t.Fatal(err)
			}
		}, false, func(j jobArtifacts, executed, _ staged) []source {
			return []source{{j.resultsName(), "invocation " + executed.invocation + ", "}}
		}},
		{"browser directory names the executed invocation", "success", func(t *testing.T, j jobArtifacts, _, browser staged) {
			writeInvocationID(t, browser, executedUUID)
		}, true, func(j jobArtifacts, _, browser staged) []source {
			return []source{{j.cacheName(), "invocation " + browser.invocation + " "}}
		}},
		{"browser directory under another name", "success", func(t *testing.T, j jobArtifacts, _, browser staged) {
			if err := os.Rename(browser.cache, filepath.Join(j.cache, "ghost-0000")); err != nil {
				t.Fatal(err)
			}
		}, true, func(j jobArtifacts, _, browser staged) []source {
			return []source{{j.cacheName(), "invocation ghost-0000, "}, {j.resultsName(), "invocation " + browser.invocation + ", "}}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			h.gh.addRun(runSpec{id: 902, event: "merge_group", branch: "gh-readonly-queue/main/pr-51-" + strings.Repeat("b", 40), attempts: oneAttempt(c.conclusion)})
			j, executed, browser := twoInvocationJob(t, 902)
			c.spoil(t, j, executed, browser)
			h.gh.addJob(902, j, t0.Add(10*time.Minute))
			r := h.upload(902, 1, "workflow_run")
			if c.conclusion == "success" {
				r.requireRefused(t, c.refused(j, executed, browser)...)
			} else {
				r.require(t, 0, "failure records complete; source cache payload missing")
			}
			h.requireFailuresFirst(bucket.Shared.AC(failed))
			h.object(bucket.Shared.Marker(902, 1))
			if len(rowsOf(t, h, bucket.Shared, failed)) != 1 || len(rowsOf(t, h, bucket.Shared, pass)) != 1 {
				t.Errorf("the index rows of both invocations were not written")
			}
			if !c.executedPass {
				h.requirePass(bucket.Shared.AC(xml), cacheEntry(t, browser.cache, "ac", xml))
			} else {
				h.absent(bucket.Shared.AC(xml))
			}
			if c.executedPass {
				h.requirePass(bucket.Shared.AC(pass), cacheEntry(t, executed.cache, "ac", pass))
			} else {
				h.absent(bucket.Shared.AC(pass))
			}
		})
	}
}

// Pairing is by the invocation's directory and its UUID alone: two cache directories that hold
// each other's invocation-id.txt give no pass of either, though each UUID is a valid invocation of
// the job, and the browser invocation's failure record and both invocations' rows are still written.
func TestUploadPairsNoCacheDirectoryAcrossInvocations(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 903, event: "merge_group", branch: "gh-readonly-queue/main/pr-52-" + strings.Repeat("c", 40), attempts: oneAttempt("success")})
	j, executed, browser := twoInvocationJob(t, 903)
	executedUUID, browserUUID := bazelUUID(t, artifacts, "executed"), bazelUUID(t, uploads, "browser-retry")
	writeInvocationID(t, executed, browserUUID)
	writeInvocationID(t, browser, executedUUID)
	h.gh.addJob(903, j, t0.Add(10*time.Minute))
	h.upload(903, 1, "workflow_run").requireRefused(t,
		source{j.cacheName(), "invocation " + executed.invocation + " "}, source{j.cacheName(), "invocation " + browser.invocation + " "})
	h.requireNoWriteOf(bucket.KindPass, bucket.KindBlob)
	failed := digestOf(t, uploads, "browser-retry", "//:browser_retry_test")
	h.requireFailure(bucket.Shared.AC(failed))
	for _, d := range []string{failed, digestOf(t, artifacts, "executed", "//:pass_test")} {
		if len(rowsOf(t, h, bucket.Shared, d)) != 1 {
			t.Errorf("the index row of %s was not written", d)
		}
	}
	h.object(bucket.Shared.Marker(903, 1))
}

// Each invocation is held to its own directory's name and its artifact's job, beside the run, the
// attempt and the repository: an invocation whose directory is not the one its manifest names, or
// whose manifest names another job, is refused alone, and its neighbor's failure and passes are
// written.
func TestUploadHoldsEachInvocationToItsDirectoryAndJob(t *testing.T) {
	failed := digestOf(t, uploads, "browser-retry", "//:browser_retry_test")
	xml := xmlDigestOf(t, uploads, "browser-retry", "//:browser_retry_test")
	pass := digestOf(t, artifacts, "executed", "//:pass_test")
	for _, c := range []struct {
		name, member string
		spoil        func(t *testing.T, j jobArtifacts, executed staged)
	}{
		{"another directory", "other-0000", func(t *testing.T, j jobArtifacts, executed staged) {
			for _, root := range []string{j.results, j.cache} {
				if err := os.Rename(filepath.Join(root, executed.invocation), filepath.Join(root, "other-0000")); err != nil {
					t.Fatal(err)
				}
			}
		}},
		{"another job", fixture(t, artifacts, "executed").Manifest.Origin.Invocation, func(t *testing.T, j jobArtifacts, executed staged) {
			setOrigin(t, executed.results, map[string]any{"job": "shard-x64-1"})
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			h.gh.addRun(runSpec{id: 904, event: "merge_group", branch: "gh-readonly-queue/main/pr-53-" + strings.Repeat("d", 40), attempts: oneAttempt("success")})
			j, executed, browser := twoInvocationJob(t, 904)
			c.spoil(t, j, executed)
			h.gh.addJob(904, j, t0.Add(10*time.Minute))
			h.upload(904, 1, "workflow_run").requireRefused(t, source{j.resultsName(), "invocation " + c.member + " "})
			h.requireFailuresFirst(bucket.Shared.AC(failed))
			h.requirePass(bucket.Shared.AC(xml), cacheEntry(t, browser.cache, "ac", xml))
			h.absent(bucket.Shared.AC(pass))
			if len(rowsOf(t, h, bucket.Shared, pass)) != 0 {
				t.Errorf("the refused invocation's index row was written")
			}
		})
	}
}

// Malformed native results refuse only their invocation, not a validated neighbor's failure
// record or its independently validated passes.
func TestUploadKeepsANeighborsFailureBesideMalformedResults(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 911, event: "merge_group", branch: "gh-readonly-queue/main/pr-60-" + strings.Repeat("5", 40), attempts: oneAttempt("success")})
	j, executed, browser := twoInvocationJob(t, 911)
	if err := os.WriteFile(filepath.Join(executed.results, "bep.json"), []byte("{\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	h.gh.addJob(911, j, t0.Add(10*time.Minute))
	h.upload(911, 1, "workflow_run").requireRefused(t, source{j.resultsName(), "invocation " + executed.invocation + " "})
	failed := digestOf(t, uploads, "browser-retry", "//:browser_retry_test")
	h.requireFailure(bucket.Shared.AC(failed))
	h.requireFailuresFirst(bucket.Shared.AC(failed))
	xml := xmlDigestOf(t, uploads, "browser-retry", "//:browser_retry_test")
	h.requirePass(bucket.Shared.AC(xml), cacheEntry(t, browser.cache, "ac", xml))
	pass := digestOf(t, artifacts, "executed", "//:pass_test")
	h.absent(bucket.Shared.AC(pass))
	if rows := rowsOf(t, h, bucket.Shared, pass); len(rows) != 0 {
		t.Errorf("the malformed invocation wrote %d index rows", len(rows))
	}
}

// Across jobs too, every failure record precedes every blob and pass: two jobs of two invocations
// each, read with as many requests at once as the upload sends, write both failing digests first.
func TestUploadWritesEveryFailureBeforeAnyPassAcrossJobs(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 905, event: "merge_group", branch: "gh-readonly-queue/main/pr-54-" + strings.Repeat("e", 40), attempts: oneAttempt("failure")})
	first, _, _ := twoInvocationJob(t, 905)
	second := newJob(t, "shard-arm64-0", 1)
	second.add(t, uploads, "build", 905)
	second.add(t, uploads, "flip-fail", 905)
	h.gh.addJob(905, first, t0.Add(10*time.Minute))
	h.gh.addJob(905, second, t0.Add(11*time.Minute))
	h.upload(905, 1, "workflow_run").require(t, 0, "0 sources refused")
	h.requireFailuresFirst(
		bucket.Shared.AC(digestOf(t, uploads, "browser-retry", "//:browser_retry_test")),
		bucket.Shared.AC(digestOf(t, uploads, "flip-fail", "//:flaky_test")))
	downloads := h.gh.Downloads()
	slices.Sort(downloads)
	want := []string{first.cacheName(), second.cacheName(), first.resultsName(), second.resultsName()}
	slices.Sort(want)
	if !slices.Equal(downloads, want) {
		t.Errorf("the upload downloaded %v, want each artifact of the two jobs once", downloads)
	}
}

// A job's cache archive counts once against the run's 20 GiB however many invocations it holds:
// one listed at 11 GiB with two invocations is not refused from the listing, so the upload reads
// it, and here fails for a new try when the download ends short of the listing, after the failure
// records and with no marker.
func TestUploadCountsAJobsCacheArchiveOnce(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 906, event: "merge_group", branch: "gh-readonly-queue/main/pr-55-" + strings.Repeat("f", 40), attempts: oneAttempt("success")})
	j, _, _ := twoInvocationJob(t, 906)
	h.gh.addJob(906, j, t0.Add(10*time.Minute))
	h.gh.listSize(j.cacheName(), 11<<30)
	r := h.upload(906, 1, "workflow_run")
	r.require(t, 1)
	if got := h.gh.Downloads(); !slices.Equal(got, []string{j.resultsName(), j.cacheName()}) {
		t.Errorf("the upload downloaded %v, want each of the job's two artifacts once", got)
	}
	h.requireFailure(bucket.Shared.AC(digestOf(t, uploads, "browser-retry", "//:browser_retry_test")))
	h.requireNoWriteOf(bucket.KindPass, bucket.KindBlob, bucket.KindRow, bucket.KindMarker)
}

// The results root holds the job's request record and invocation directories alone. A single
// invocation's files at the root, the layout of no job, are named and not read, and its testlogs
// directory reads as no invocation, so nothing of it is written and its cache artifact is not
// downloaded; a stray file beside a job's invocations is named, and the invocations are read.
func TestUploadReadsNoInvocationAtTheResultsRoot(t *testing.T) {
	t.Run("single invocation layout", func(t *testing.T) {
		h := newHarness(t)
		h.gh.addRun(runSpec{id: 907, event: "merge_group", branch: "gh-readonly-queue/main/pr-56-" + strings.Repeat("1", 40), attempts: oneAttempt("failure")})
		s := stage(t, uploads, "flip-fail", 907, 1)
		h.gh.addArtifact(907, s.job.resultsName(), t0.Add(10*time.Minute), s.results)
		h.gh.addArtifact(907, s.job.cacheName(), t0.Add(10*time.Minute), s.cache)
		h.upload(907, 1, "workflow_run").requireRefused(t,
			source{s.job.resultsName(), "holds bep.json at its root"}, source{s.job.resultsName(), "holds execution-log.binpb.zst at its root"},
			source{s.job.resultsName(), "holds manifest.json at its root"}, source{s.job.resultsName(), "invocation testlogs "})
		h.requireNoWriteOf(bucket.KindFailure, bucket.KindPass, bucket.KindBlob, bucket.KindRow)
		h.object(bucket.Shared.Marker(907, 1))
		if slices.Contains(h.gh.Downloads(), s.job.cacheName()) {
			t.Errorf("the upload downloaded the cache artifact of a results artifact with no valid invocation")
		}
	})
	t.Run("stray file", func(t *testing.T) {
		h := newHarness(t)
		h.gh.addRun(runSpec{id: 908, event: "merge_group", branch: "gh-readonly-queue/main/pr-57-" + strings.Repeat("2", 40), attempts: oneAttempt("failure")})
		s := stage(t, uploads, "flip-fail", 908, 1)
		if err := os.WriteFile(filepath.Join(s.job.results, "stray.txt"), []byte("stray\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		h.gh.addJob(908, s.job, t0.Add(10*time.Minute))
		h.upload(908, 1, "workflow_run").requireRefused(t, source{s.job.resultsName(), "holds stray.txt at its root"})
		h.requireFailure(bucket.Shared.AC(digestOf(t, uploads, "flip-fail", "//:flaky_test")))
	})
}

// A malformed name in either known family is refused without a download. Unrelated families are
// ignored, and the valid job still writes its failure record before its passes.
func TestUploadRefusesMalformedArtifactNames(t *testing.T) {
	for _, family := range []string{github.ResultsPrefix, github.CachePrefix} {
		t.Run(family, func(t *testing.T) {
			h := newHarness(t)
			h.gh.addRun(runSpec{id: 910, event: "merge_group", branch: "gh-readonly-queue/main/pr-59-" + strings.Repeat("4", 40), attempts: oneAttempt("success")})
			j, executed, _ := twoInvocationJob(t, 910)
			h.gh.addJob(910, j, t0.Add(10*time.Minute))
			suffixes := []string{"", "-1", "shard-x64-0", "shard-x64-0-", "shard-x64-0-one", "shard-x64-0-0", "shard-x64-0-01", "shard-x64-0-+1", "shard-x64-0-" + strings.Repeat("9", 30)}
			for _, suffix := range suffixes {
				h.gh.addArchive(910, family+suffix, t0.Add(11*time.Minute), nil)
			}
			unrelated := []string{"cache-upload-results-910-1-1", "bazel-replay-910-1", "bazel-results"}
			for _, name := range unrelated {
				h.gh.addArchive(910, name, t0.Add(11*time.Minute), nil)
			}
			r := h.upload(910, 1, "workflow_run")
			r.require(t, 0)
			if got := strings.Count(r.out, "::warning::"); got != len(suffixes) {
				t.Errorf("the upload printed %d warnings, want one for each of %d malformed artifacts", got, len(suffixes))
			}
			for _, suffix := range suffixes {
				named := false
				for _, line := range strings.Split(r.out, "\n") {
					if strings.HasPrefix(line, "::warning::") && strings.Contains(line, "artifact "+family+suffix+" (") {
						named = true
					}
				}
				if !named {
					t.Errorf("the upload did not name the refused artifact %s", family+suffix)
				}
			}
			for _, name := range unrelated {
				if strings.Contains(r.out, "artifact "+name+" ") {
					t.Errorf("the upload refused unrelated artifact %s", name)
				}
			}
			if got := h.gh.Downloads(); !slices.Equal(got, []string{j.resultsName(), j.cacheName()}) {
				t.Errorf("the upload downloaded %v, want only the valid job's two artifacts", got)
			}
			failed := digestOf(t, uploads, "browser-retry", "//:browser_retry_test")
			h.requireFailure(bucket.Shared.AC(failed))
			h.requireFailuresFirst(bucket.Shared.AC(failed))
			pass := digestOf(t, artifacts, "executed", "//:pass_test")
			h.requirePass(bucket.Shared.AC(pass), cacheEntry(t, executed.cache, "ac", pass))
			h.object("uploads/910-1")
		})
	}
}

// Both namespaces write their marker last at the bucket contract's literal key.
func TestUploadWritesTheDocumentedMarkerKeys(t *testing.T) {
	for _, c := range []struct {
		name, event, branch, key, other string
	}{
		{"shared", "merge_group", "gh-readonly-queue/main/pr-58-" + strings.Repeat("3", 40), "uploads/909-1", "scratch/uploads/909-1"},
		{"scratch", "workflow_dispatch", "scratch/cache-drill", "scratch/uploads/909-1", "uploads/909-1"},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			h.gh.addRun(runSpec{id: 909, event: c.event, branch: c.branch, attempts: oneAttempt("failure")})
			h.gh.addJob(909, stage(t, uploads, "flip-fail", 909, 1).job, t0.Add(10*time.Minute))
			h.upload(909, 1, "workflow_run").require(t, 0)
			marker := h.object(c.key)
			if marker.Metadata[bucket.MetaKind] != string(bucket.KindMarker) || len(marker.Tags) != 0 {
				t.Errorf("the marker at %s has metadata %v and tags %v", c.key, marker.Metadata, marker.Tags)
			}
			writes := h.fake.Writes()
			if last := writes[len(writes)-1]; last.Name != c.key || last.Kind != bucket.KindMarker {
				t.Errorf("the last write is %+v, want marker %s", last, c.key)
			}
			h.absent(c.other)
		})
	}
}

// Skipped cache members name refused invocations but never become filesystem cleanup targets.
// A valid neighbor still supplies failures before passes, both invocations' rows, and the marker.
func TestUploadKeepsValidPayloadsBesideSkippedMembers(t *testing.T) {
	for _, tc := range []struct {
		name        string
		invocations []string
	}{
		{"ordinary", []string{"other"}},
		{"long component", []string{strings.Repeat("a", 300)}},
		{"nul", []string{"bad\x00name"}},
		{"both malformed extras", []string{strings.Repeat("a", 300), "bad\x00name"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			h.gh.addRun(runSpec{id: 912, event: "merge_group", branch: "gh-readonly-queue/main/pr-61-" + strings.Repeat("6", 40), attempts: oneAttempt("success")})
			j, executed, browser := twoInvocationJob(t, 912)
			h.gh.addArtifact(912, j.resultsName(), t0.Add(10*time.Minute), j.results)
			claims := map[string]uint64{}
			var refused []source
			for _, name := range tc.invocations {
				claims[name+"/junk"] = 11
				refused = append(refused, source{j.cacheName(), "invocation " + plain(name) + ", "})
			}
			h.gh.addArchive(912, j.cacheName(), t0.Add(10*time.Minute), zipWith(t, j.cache, claims))
			h.upload(912, 1, "workflow_run").requireRefused(t, refused...)
			failed := digestOf(t, uploads, "browser-retry", "//:browser_retry_test")
			h.requireFailure(bucket.Shared.AC(failed))
			h.requireFailuresFirst(bucket.Shared.AC(failed))
			pass := digestOf(t, artifacts, "executed", "//:pass_test")
			h.requirePass(bucket.Shared.AC(pass), cacheEntry(t, executed.cache, "ac", pass))
			xml := xmlDigestOf(t, uploads, "browser-retry", "//:browser_retry_test")
			h.requirePass(bucket.Shared.AC(xml), cacheEntry(t, browser.cache, "ac", xml))
			for _, d := range []string{failed, pass} {
				if rows := rowsOf(t, h, bucket.Shared, d); len(rows) != 1 {
					t.Errorf("the valid invocation wrote %d index rows for %s, want one", len(rows), d)
				}
			}
			h.object(bucket.Shared.Marker(912, 1))
			writes := h.fake.Writes()
			if last := writes[len(writes)-1]; last.Name != bucket.Shared.Marker(912, 1) || last.Kind != bucket.KindMarker {
				t.Errorf("the last write is %+v, want the completion marker", last)
			}
		})
	}
}

// Refused directories must leave the extracted payload, not just lose their pass entries.
func TestTakeInvocationsRemovesRefusedDirectories(t *testing.T) {
	art, executed, browser := twoInvocationJob(t, 913)
	browserUUID := bazelUUID(t, uploads, "browser-retry")
	writeInvocationID(t, executed, browserUUID)
	const ghost = "ghost-0000"
	copyDir(t, executed.cache, filepath.Join(art.cache, ghost))
	src := filepath.Join(t.TempDir(), "cache.zip")
	if err := os.WriteFile(src, zipDir(t, art.cache), 0o644); err != nil {
		t.Fatal(err)
	}
	inCache := map[string]bool{}
	dst := filepath.Join(t.TempDir(), "payload")
	plan, err := extractArchive(src, dst, maxRunPayloadFiles, payloadExtraction(archiveUsage{bytes: maxRunBlobBytes, files: maxRunPayloadFiles}, inCache))
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{executed.invocation, browser.invocation, ghost} {
		if st, err := os.Stat(filepath.Join(dst, name)); err != nil || !st.IsDir() {
			t.Fatalf("the extraction did not create invocation directory %s: %v", name, err)
		}
	}
	cache := github.Member{Artifact: github.Artifact{Name: art.cacheName()}}
	bad := &invocationFacts{name: executed.invocation, facts: analyze(fixture(t, artifacts, "executed"))}
	good := &invocationFacts{name: browser.invocation, facts: analyze(fixture(t, uploads, "browser-retry"))}
	j := &job{
		pair:        pair{results: github.Member{Artifact: github.Artifact{Name: art.resultsName()}}, cache: &cache},
		invocations: []*invocationFacts{bad, good},
		named:       map[string]bool{executed.invocation: true, browser.invocation: true},
		dir:         dst,
	}
	u := &uploader{att: &github.Run{Conclusion: "success"}}
	if err := u.takeInvocations(j, inCache, plan.members); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{executed.invocation, ghost} {
		if _, err := os.Lstat(filepath.Join(dst, name)); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("the refused invocation directory %s remains on disk: %v", name, err)
		}
	}
	if bad.payload.dir != "" {
		t.Errorf("the mismatched invocation's payload was taken: %s", bad.payload.dir)
	}
	if want := filepath.Join(dst, browser.invocation); good.payload.dir != want {
		t.Errorf("the valid neighbor's payload is %q, want %q", good.payload.dir, want)
	}
	if data, err := os.ReadFile(filepath.Join(good.payload.dir, "invocation-id.txt")); err != nil || string(data) != browserUUID+"\n" {
		t.Errorf("the valid neighbor's invocation-id.txt holds %q (%v), want its UUID", data, err)
	}
	xml := xmlDigestOf(t, uploads, "browser-retry", "//:browser_retry_test")
	file, err := good.payload.path("ac", xml)
	if err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(file); err != nil || string(data) != string(cacheEntry(t, browser.cache, "ac", xml)) {
		t.Errorf("the valid neighbor's pass entry changed or disappeared: %v", err)
	}
	if len(u.problems) != 2 {
		t.Errorf("the upload recorded %d refused sources, want the mismatched and absent invocations", len(u.problems))
	}
}
