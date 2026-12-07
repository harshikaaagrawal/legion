package main

import (
	"archive/zip"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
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
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"

	"github.com/sjawhar/legion/tools/bazelci/bucket"
)

// The upload's refusals of what a run's own code controls: the run's ref, the action digests its
// compact log names, the sizes and counts its artifacts claim, and the text it prints.

// GitHub names a run of a tag by the tag's name, so a dispatched run of a tag named main reads as
// a run on main. Its head commit is no commit of refs/heads/main, so the upload names it in one
// warning and takes of it what it takes of a run of a branch's own code: its failure records, and
// on a first attempt the entries of test actions alone, no build action's. A compare that answers
// 404, as GitHub answers for a commit that shares no history with main or that is gone, is an
// answer and gives the same; a compare GitHub does not answer fails the upload, which then writes
// nothing. A run on main whose head commit is one of main's takes every entry, build actions'
// among them.
func TestUploadTakesARunOfATagNamedMainAsABranchsOwnCode(t *testing.T) {
	gen := executedDigest(t, uploads, "build", "//:gen", "Genrule")
	test := digestOf(t, uploads, "build", "//:pass_test")
	failed := digestOf(t, uploads, "flip-fail", "//:flaky_test")
	tag := func(t *testing.T, id int64, sha string) (*harness, staged) {
		h := newHarness(t)
		h.gh.addRun(runSpec{id: id, event: "workflow_dispatch", branch: "main", sha: sha, attempts: oneAttempt("failure")})
		s := stage(t, uploads, "build", id, 1)
		h.gh.addJob(id, s.job, t0.Add(10*time.Minute))
		h.gh.addJob(id, stage(t, uploads, "flip-fail", id, 1).job, t0.Add(11*time.Minute))
		return h, s
	}
	for _, c := range []struct {
		name   string
		status int
		why    string
	}{
		{"diverged", 0, "GitHub compares it as diverged with main"},
		{"unknown to main", http.StatusNotFound, "GitHub's compare of it with main answers 404"},
	} {
		t.Run(c.name, func(t *testing.T) {
			sha := strings.Repeat("7", 40)
			h, s := tag(t, 801, sha)
			if c.status != 0 {
				h.gh.answerCompare(sha, c.status)
			}
			r := h.upload(801, 1, "workflow_dispatch")
			r.require(t, 0,
				"::warning::upload of run 801 attempt 1: run 801 is a workflow_dispatch run named for main, and its head commit "+sha+" is no commit of refs/heads/main ("+c.why,
				"takes test entries only")
			if n := strings.Count(r.out, "::warning::"); n != 1 {
				t.Errorf("the upload printed %d warnings, want the one that names the run", n)
			}
			h.requireFailure(bucket.Shared.AC(failed))
			h.requirePass(bucket.Shared.AC(test), cacheEntry(t, s.cache, "ac", test))
			h.absent(bucket.Shared.AC(gen))
		})
	}
	t.Run("unanswered compare", func(t *testing.T) {
		sha := strings.Repeat("9", 40)
		h, _ := tag(t, 803, sha)
		h.gh.answerCompare(sha, http.StatusBadGateway)
		h.upload(803, 1, "workflow_dispatch").require(t, 1, "upload of run 803 attempt 1: GET /repos/"+testRepo+"/compare/refs/heads/main..."+sha, "502 Bad Gateway", "nothing written")
		h.requireNoRequest()
		if got := h.gh.Downloads(); len(got) != 0 {
			t.Errorf("the upload downloaded %v before GitHub answered its compare", got)
		}
	})
	t.Run("main", func(t *testing.T) {
		h := newHarness(t)
		h.gh.addRun(runSpec{id: 802, event: "push", branch: "main", sha: strings.Repeat("8", 40), attempts: oneAttempt("success")})
		h.gh.addMainCommit(strings.Repeat("8", 40))
		s := stage(t, uploads, "build", 802, 1)
		h.gh.addJob(802, s.job, t0.Add(10*time.Minute))
		r := h.upload(802, 1, "workflow_run")
		r.require(t, 0, "(a run on main)", "takes every first-attempt entry")
		if strings.Contains(r.out, "::warning::") {
			t.Errorf("the upload of a run on main printed a warning")
		}
		h.requirePass(bucket.Shared.AC(gen), cacheEntry(t, s.cache, "ac", gen))
		compared := slices.ContainsFunc(h.gh.Requests(), func(r string) bool {
			return strings.HasPrefix(r, "/repos/"+testRepo+"/compare/refs/heads/main..."+strings.Repeat("8", 40))
		})
		if !compared {
			t.Errorf("the upload of a run on main read no compare of its head commit with refs/heads/main: %v", h.gh.Requests())
		}
	})
}

// forgeDigest rewrites the compact log of a staged results artifact so that the spawn whose action
// digest is from names to instead, a string of the same length, so the log still parses.
func forgeDigest(t *testing.T, results, from, to string) {
	t.Helper()
	if len(from) != len(to) {
		t.Fatalf("the forged digest %q is not as long as %q", to, from)
	}
	path := filepath.Join(results, "execution-log.binpb.zst")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	dec, err := zstd.NewReader(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer dec.Close()
	raw, err := dec.DecodeAll(data, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(raw, []byte(from)) {
		t.Fatalf("the compact log names no digest %s", from)
	}
	raw = bytes.ReplaceAll(raw, []byte(from), []byte(to))
	enc, err := zstd.NewWriter(nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, enc.EncodeAll(raw, nil), 0o644); err != nil {
		t.Fatal(err)
	}
}

// An action digest comes from the run's own compact log: one that is no lower-case hex SHA-256,
// here a path that climbs out of the payload, is refused as a problem of its artifact, before it
// names a file, an object or an index row. The upload writes nothing of the pair, names it in a
// warning and succeeds.
func TestUploadRefusesADigestThatIsNoSHA256(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 811, event: "merge_group", branch: "gh-readonly-queue/main/pr-30-" + strings.Repeat("a", 40), attempts: oneAttempt("success")})
	s := stage(t, uploads, "build", 811, 1)
	forged := strings.Repeat("../", 21) + "x"
	forgeDigest(t, s.results, digestOf(t, uploads, "build", "//:pass_test"), forged)
	h.gh.addJob(811, s.job, t0.Add(10*time.Minute))
	h.upload(811, 1, "workflow_run").require(t, 0,
		"::warning::upload of run 811 attempt 1: the results artifact "+s.job.resultsName(),
		fmt.Sprintf("names the action digest %q, which is no lower-case hex SHA-256", forged))
	for _, name := range h.fake.Names() {
		if strings.Contains(name, "..") {
			t.Errorf("the bucket holds %s, named by the forged digest", name)
		}
	}
	for _, w := range h.fake.Writes() {
		if w.Kind != bucket.KindMarker {
			t.Errorf("the upload wrote %s (%s) of a pair it refused", w.Name, w.Kind)
		}
	}
	if slices.Contains(h.gh.Downloads(), s.job.cacheName()) {
		t.Errorf("the upload downloaded the cache artifact of a results artifact it refused")
	}
}

// zipWith is a zip archive of dir's files and of the members more given, each written raw: its
// header claims the size given, whatever few bytes it holds, as an archive a run made can claim.
func zipWith(t *testing.T, dir string, claims map[string]uint64) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := copyZip(t, &buf, dir)
	data := []byte("a few bytes")
	for _, name := range slices.Sorted(maps.Keys(claims)) {
		w, err := zw.CreateRaw(&zip.FileHeader{
			Name: name, Method: zip.Store, CRC32: crc32.ChecksumIEEE(data),
			CompressedSize64: uint64(len(data)), UncompressedSize64: claims[name],
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write(data); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// copyZip is a zip writer into buf that holds dir's files, as zipDir writes them.
func copyZip(t *testing.T, buf *bytes.Buffer, dir string) *zip.Writer {
	t.Helper()
	src := zipDir(t, dir)
	r, err := zip.NewReader(bytes.NewReader(src), int64(len(src)))
	if err != nil {
		t.Fatal(err)
	}
	zw := zip.NewWriter(buf)
	for _, f := range r.File {
		if err := zw.Copy(f); err != nil {
			t.Fatal(err)
		}
	}
	return zw
}

// zipWithFiles is a zip archive of dir's files and of n empty files more, under junk/.
func zipWithFiles(t *testing.T, dir string, n int) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := copyZip(t, &buf, dir)
	for i := range n {
		if _, err := zw.CreateHeader(&zip.FileHeader{Name: fmt.Sprintf("junk/%06d", i), Method: zip.Store}); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// requireNoWriteOf fails where the upload wrote any object of the kinds given.
func (h *harness) requireNoWriteOf(kinds ...bucket.Kind) {
	h.t.Helper()
	for _, w := range h.fake.Writes() {
		if slices.Contains(kinds, w.Kind) {
			h.t.Errorf("the upload wrote %s (%s)", w.Name, w.Kind)
		}
	}
}

// A run's cache artifacts that GitHub lists as archives of more than 20 GiB are refused before
// any of them is downloaded: no blob or pass of the run is written, its results' failure records
// and rows are, and the upload names the refusal in a warning and succeeds.
func TestUploadRefusesARunsCacheArtifactsOverTheBoundFromTheListing(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 821, event: "merge_group", branch: "gh-readonly-queue/main/pr-31-" + strings.Repeat("b", 40), attempts: oneAttempt("failure")})
	s := stage(t, uploads, "flip-fail", 821, 1)
	h.gh.addJob(821, s.job, t0.Add(10*time.Minute))
	h.gh.listSize(s.job.cacheName(), 21<<30)
	h.upload(821, 1, "workflow_run").require(t, 0, "::warning::upload of run 821 attempt 1: the run's 1 cache artifacts are archives of 22548578304 bytes, over the 21474836480 a run's blobs may hold")
	if slices.Contains(h.gh.Downloads(), s.job.cacheName()) {
		t.Errorf("the upload downloaded a cache artifact of a run over the bound")
	}
	h.requireNoWriteOf(bucket.KindPass, bucket.KindBlob)
	h.requireFailure(bucket.Shared.AC(digestOf(t, uploads, "flip-fail", "//:flaky_test")))
}

// A cache archive whose headers claim more than 20 GiB of entries and blobs, though GitHub lists a
// small archive, is refused before it is extracted, here with one more header whose size would
// wrap a sum that counted it: the upload names the archive in a warning and succeeds, no blob or
// pass of the run is written, and its results' rows and the marker are.
func TestUploadRefusesARunsCacheArtifactsOverTheBoundFromTheHeaders(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 822, event: "merge_group", branch: "gh-readonly-queue/main/pr-32-" + strings.Repeat("c", 40), attempts: oneAttempt("success")})
	s := stage(t, artifacts, "executed", 822, 1)
	h.gh.addArtifact(822, s.job.resultsName(), t0.Add(10*time.Minute), s.job.results)
	// Eleven blobs of 2 GiB each by their headers, and one more whose header claims nearly 2^64
	// bytes: over the 2 GiB one blob may hold, so the extraction skips it, and a sum that counted
	// it would wrap to nothing and pass the bound.
	claims := map[string]uint64{s.invocation + "/bazel-new/cas/cd/" + strings.Repeat("cd", 32): ^uint64(0) - 22<<30 + 1}
	for i := range 11 {
		claims[fmt.Sprintf("%s/bazel-new/cas/ab/ab%060x%02x", s.invocation, 0, i)] = maxBlobBytes
	}
	h.gh.addArchive(822, s.job.cacheName(), t0.Add(10*time.Minute), zipWith(t, s.job.cache, claims))
	h.upload(822, 1, "workflow_run").require(t, 0, "::warning::", "the run's cache artifacts exceed their extraction bounds", s.job.cacheName())
	h.requireNoWriteOf(bucket.KindPass, bucket.KindBlob)
	if len(rowsOf(t, h, bucket.Shared, digestOf(t, artifacts, "executed", "//:pass_test"))) != 1 {
		t.Errorf("the results' index row was not written")
	}
	h.object(bucket.Shared.Marker(822, 1))
}

// Invalid content must release its header claims before the next archive is checked.
func TestUploadDoesNotChargeAnInvalidCacheArchive(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 825, event: "merge_group", branch: "gh-readonly-queue/main/pr-39-" + strings.Repeat("d", 40), attempts: oneAttempt("success")})
	bad := newJob(t, "shard-a", 1)
	badInvocation := bad.add(t, uploads, "flip-fail", 825)
	good, executed, browser := twoInvocationJob(t, 825)
	goodArchive := zipDir(t, good.cache)
	r, err := zip.NewReader(bytes.NewReader(goodArchive), int64(len(goodArchive)))
	if err != nil {
		t.Fatal(err)
	}
	var goodBytes uint64
	for _, f := range r.File {
		if payloadMember(f.Name) {
			goodBytes += f.UncompressedSize64
		}
	}
	if goodBytes == 0 || goodBytes > maxRunBlobBytes {
		t.Fatalf("the valid fixture claims %d payload bytes, want a nonzero amount within the run's bound", goodBytes)
	}
	// Each forged blob holds eleven bytes. Their headers pass preflight but leave the valid
	// archive one byte short of room if the failed extraction stays charged.
	claims := map[string]uint64{}
	for left, i := uint64(maxRunBlobBytes)-goodBytes+1, 0; left > 0; i++ {
		size := min(left, uint64(maxBlobBytes))
		claims[fmt.Sprintf("%s/bazel-new/cas/ab/ab%062x", badInvocation.invocation, i)] = size
		left -= size
	}
	h.gh.addArtifact(825, bad.resultsName(), t0.Add(10*time.Minute), bad.results)
	h.gh.addArchive(825, bad.cacheName(), t0.Add(10*time.Minute), zipWith(t, t.TempDir(), claims))
	h.gh.addArtifact(825, good.resultsName(), t0.Add(11*time.Minute), good.results)
	h.gh.addArchive(825, good.cacheName(), t0.Add(11*time.Minute), goodArchive)
	result := h.upload(825, 1, "workflow_run")
	result.requireRefused(t, source{bad.cacheName(), ""})
	result.require(t, 0, "unexpected EOF")
	if downloads := h.gh.Downloads(); len(downloads) != 4 || !slices.Equal(downloads[2:], []string{bad.cacheName(), good.cacheName()}) {
		t.Errorf("the upload downloaded %v, want the invalid cache archive before its valid neighbor", downloads)
	}
	flaky := digestOf(t, uploads, "flip-fail", "//:flaky_test")
	browserFailure := digestOf(t, uploads, "browser-retry", "//:browser_retry_test")
	h.requireFailure(bucket.Shared.AC(flaky))
	h.requireFailure(bucket.Shared.AC(browserFailure))
	h.requireFailuresFirst(bucket.Shared.AC(flaky), bucket.Shared.AC(browserFailure))
	for _, label := range []string{"//:pass_test", "//:reports_test", "@@ext+//:ext_test"} {
		d := digestOf(t, artifacts, "executed", label)
		h.requirePass(bucket.Shared.AC(d), cacheEntry(t, executed.cache, "ac", d))
		if rows := rowsOf(t, h, bucket.Shared, d); len(rows) != 1 {
			t.Errorf("the valid neighbor wrote %d index rows for %s, want one", len(rows), label)
		}
	}
	xml := xmlDigestOf(t, uploads, "browser-retry", "//:browser_retry_test")
	h.requirePass(bucket.Shared.AC(xml), cacheEntry(t, browser.cache, "ac", xml))
	for _, d := range []string{flaky, browserFailure} {
		if rows := rowsOf(t, h, bucket.Shared, d); len(rows) != 1 || rows[0].Status != statusFailure {
			t.Errorf("the failure's index rows for %s are %+v, want one failure row", d, rows)
		}
	}
	h.object(bucket.Shared.Marker(825, 1))
	writes := h.fake.Writes()
	if last := writes[len(writes)-1]; last.Name != bucket.Shared.Marker(825, 1) || last.Kind != bucket.KindMarker {
		t.Errorf("the last write is %+v, want the completion marker", last)
	}
}

// A valid archive charges the shared room before the next job's archive is checked. Headers of a
// later job that claim one byte beyond that room are refused before extraction. No blob or pass
// of either job is written, but both jobs' failure records, their results' rows and the marker are.
func TestUploadChargesAValidCacheArchive(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 826, event: "merge_group", branch: "gh-readonly-queue/main/pr-46-" + strings.Repeat("d", 40), attempts: oneAttempt("success")})
	good, _, _ := twoInvocationJob(t, 826)
	goodArchive := zipDir(t, good.cache)
	r, err := zip.NewReader(bytes.NewReader(goodArchive), int64(len(goodArchive)))
	if err != nil {
		t.Fatal(err)
	}
	var goodBytes uint64
	for _, f := range r.File {
		if payloadMember(f.Name) {
			goodBytes += f.UncompressedSize64
		}
	}
	if goodBytes == 0 || goodBytes > maxRunBlobBytes {
		t.Fatalf("the valid fixture claims %d payload bytes, want a nonzero amount within the run's bound", goodBytes)
	}
	over := newJob(t, "shard-y", 1)
	overInvocation := over.add(t, uploads, "flip-fail", 826)
	// Each forged blob holds eleven bytes, not the size its header claims. The claims fit only
	// if the upload forgets to charge the valid archive, in which case extraction is attempted.
	claims := map[string]uint64{}
	for left, i := uint64(maxRunBlobBytes)-goodBytes+1, 0; left > 0; i++ {
		size := min(left, uint64(maxBlobBytes))
		claims[fmt.Sprintf("%s/bazel-new/cas/ab/ab%062x", overInvocation.invocation, i)] = size
		left -= size
	}
	h.gh.addArtifact(826, good.resultsName(), t0.Add(10*time.Minute), good.results)
	h.gh.addArchive(826, good.cacheName(), t0.Add(10*time.Minute), goodArchive)
	h.gh.addArtifact(826, over.resultsName(), t0.Add(11*time.Minute), over.results)
	h.gh.addArchive(826, over.cacheName(), t0.Add(11*time.Minute), zipWith(t, t.TempDir(), claims))
	var goodFiles, overFiles int
	create := createArtifactFile
	t.Cleanup(func() { createArtifactFile = create })
	createArtifactFile = func(dst string) (io.WriteCloser, error) {
		switch {
		case strings.Contains(dst, string(filepath.Separator)+good.cacheName()+string(filepath.Separator)):
			goodFiles++
		case strings.Contains(dst, string(filepath.Separator)+over.cacheName()+string(filepath.Separator)):
			overFiles++
		}
		return create(dst)
	}
	result := h.upload(826, 1, "workflow_run")
	result.requireRefused(t, source{over.cacheName(), ""})
	if downloads := h.gh.Downloads(); len(downloads) != 4 || !slices.Equal(downloads[2:], []string{good.cacheName(), over.cacheName()}) {
		t.Errorf("the upload downloaded %v, want the valid cache archive before its over-bound neighbor", downloads)
	}
	if goodFiles == 0 {
		t.Errorf("the upload extracted no file from the valid cache archive %s", good.cacheName())
	}
	if overFiles != 0 {
		t.Errorf("the upload tried to extract %d files from %s, want refusal before extraction", overFiles, over.cacheName())
	}
	h.requireNoWriteOf(bucket.KindPass, bucket.KindBlob)
	flaky := digestOf(t, uploads, "flip-fail", "//:flaky_test")
	browserFailure := digestOf(t, uploads, "browser-retry", "//:browser_retry_test")
	h.requireFailure(bucket.Shared.AC(flaky))
	h.requireFailure(bucket.Shared.AC(browserFailure))
	for _, d := range []string{flaky, browserFailure} {
		if rows := rowsOf(t, h, bucket.Shared, d); len(rows) != 1 || rows[0].Status != statusFailure {
			t.Errorf("the failure's index rows for %s are %+v, want one failure row", d, rows)
		}
	}
	pass := digestOf(t, artifacts, "executed", "//:pass_test")
	if rows := rowsOf(t, h, bucket.Shared, pass); len(rows) != 1 {
		t.Errorf("the valid archive's results wrote %d index rows for %s, want one", len(rows), pass)
	}
	h.object(bucket.Shared.Marker(826, 1))
	writes := h.fake.Writes()
	for i, w := range writes {
		if w.Kind == bucket.KindFailure && i >= 2 {
			t.Errorf("a failure record followed another write: %v", h.kinds())
		}
	}
	if last := writes[len(writes)-1]; last.Name != bucket.Shared.Marker(826, 1) || last.Kind != bucket.KindMarker {
		t.Errorf("the last write is %+v, want the completion marker", last)
	}
}

// A blob whose header claims more than the 2 GiB one blob may hold is skipped and named, and
// counts nothing against the run's 20 GiB, since it is never written: here one of 21 GiB leaves
// the run's other entries and blobs to be written.
func TestUploadLeavesABlobOverItsBoundOutOfTheRunsSum(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 823, event: "merge_group", branch: "gh-readonly-queue/main/pr-37-" + strings.Repeat("c", 40), attempts: oneAttempt("success")})
	s := stage(t, artifacts, "executed", 823, 1)
	h.gh.addArtifact(823, s.job.resultsName(), t0.Add(10*time.Minute), s.job.results)
	blob := strings.Repeat("ab", 32)
	h.gh.addArchive(823, s.job.cacheName(), t0.Add(10*time.Minute), zipWith(t, s.job.cache, map[string]uint64{s.invocation + "/bazel-new/cas/ab/" + blob: 21 << 30}))
	r := h.upload(823, 1, "workflow_run")
	r.require(t, 0, "refused the blob "+blob+": 22548578304 bytes, over the 2147483648 one blob may hold in "+s.job.cacheName())
	if strings.Contains(r.out, "::warning::") {
		t.Errorf("the upload refused a source, and the one blob over its bound is all it refuses")
	}
	test := digestOf(t, artifacts, "executed", "//:pass_test")
	h.requirePass(bucket.Shared.AC(test), cacheEntry(t, s.cache, "ac", test))
	h.absent(bucket.Shared.CAS(blob))
}

// A cache artifact's invocation-id.txt holds a Bazel UUID and a newline, 37 bytes. One over 64
// bytes, which a small archive holds compressed whatever its size, is neither written to the
// runner's disk nor read into memory, and none of its text reaches the log: the pair supplies no
// pass, the upload names it in a warning and succeeds, and the results' facts are still written.
func TestUploadRefusesAnInvocationIDOverItsBound(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 824, event: "merge_group", branch: "gh-readonly-queue/main/pr-38-" + strings.Repeat("c", 40), attempts: oneAttempt("success")})
	s := stage(t, artifacts, "executed", 824, 1)
	file := filepath.Join(s.cache, "invocation-id.txt")
	id, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	padding := strings.Repeat("0", 1<<20)
	if err := os.WriteFile(file, append(id, padding...), 0o644); err != nil {
		t.Fatal(err)
	}
	h.gh.addJob(824, s.job, t0.Add(10*time.Minute))
	r := h.upload(824, 1, "workflow_run")
	r.requireRefused(t, source{s.job.cacheName(), "invocation " + s.invocation + " "})
	if strings.Contains(r.out, padding[:64]) {
		t.Errorf("the upload printed the text of an invocation-id.txt over its bound")
	}
	pass := digestOf(t, artifacts, "executed", "//:pass_test")
	h.absent(bucket.Shared.AC(pass))
	if len(rowsOf(t, h, bucket.Shared, pass)) != 1 {
		t.Errorf("the results' index row of %s was not written", pass)
	}
	h.requireNoWriteOf(bucket.KindPass, bucket.KindBlob)
}

// A results artifact that GitHub lists as an archive of more than 2 GiB is refused before it is
// downloaded, and so is its cache artifact: nothing of the pair is written, and the upload names it
// in a warning and succeeds.
func TestUploadRefusesAResultsArtifactOverTheBoundFromTheListing(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 831, event: "merge_group", branch: "gh-readonly-queue/main/pr-33-" + strings.Repeat("d", 40), attempts: oneAttempt("failure")})
	s := stage(t, uploads, "flip-fail", 831, 1)
	h.gh.addJob(831, s.job, t0.Add(10*time.Minute))
	h.gh.listSize(s.job.resultsName(), 3<<30)
	h.upload(831, 1, "workflow_run").require(t, 0, "::warning::upload of run 831 attempt 1: the results artifact "+s.job.resultsName(), "is an archive of 3221225472 bytes, over the 2147483648 a results artifact may hold")
	if got := h.gh.Downloads(); len(got) != 0 {
		t.Errorf("the upload downloaded %v of a pair it refused", got)
	}
	h.requireNoWriteOf(bucket.KindFailure, bucket.KindPass, bucket.KindBlob, bucket.KindRow)
}

// A download that ends short of the size GitHub lists is a read of GitHub that did not complete,
// which a new try can change: the upload fails, naming it, and writes nothing, rather than taking
// the cut archive as a refused artifact and dropping the failure records of its results.
func TestUploadFailsOnADownloadThatEndsShort(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 861, event: "merge_group", branch: "gh-readonly-queue/main/pr-36-" + strings.Repeat("a", 40), attempts: oneAttempt("failure")})
	s := stage(t, uploads, "flip-fail", 861, 1)
	archive := zipDir(t, s.job.results)
	h.gh.addArchive(861, s.job.resultsName(), t0.Add(10*time.Minute), archive)
	h.gh.addArtifact(861, s.job.cacheName(), t0.Add(10*time.Minute), s.job.cache)
	h.gh.listSize(s.job.resultsName(), int64(len(archive))+100)
	h.upload(861, 1, "workflow_run").require(t, 1,
		"download of artifact "+s.job.resultsName(),
		fmt.Sprintf("its download ended after %d of the %d bytes its listing gives", len(archive), len(archive)+100))
	h.requireNoWriteOf(bucket.KindFailure, bucket.KindPass, bucket.KindBlob, bucket.KindRow, bucket.KindMarker)
}

// Results byte, member and created-path bounds are checked before extraction creates anything.
// A refused results artifact cannot prevent a valid neighbor's failures or the completion marker.
func TestUploadBoundsTheResultsExtraction(t *testing.T) {
	for _, c := range []struct {
		name    string
		archive func(t *testing.T, dir string) []byte
		why     string
	}{
		{"bytes", func(t *testing.T, dir string) []byte {
			return zipWith(t, dir, map[string]uint64{"testlogs/huge.bin": 3 << 30})
		}, "the archive's files hold more than the 2147483648 bytes an artifact may hold"},
		{"bytes that wrap", func(t *testing.T, dir string) []byte {
			return zipWith(t, dir, map[string]uint64{"testlogs/a.bin": 1 << 30, "testlogs/b.bin": ^uint64(0) - 1<<30 + 1})
		}, "the archive's files hold more than the 2147483648 bytes an artifact may hold"},
		{"members", func(t *testing.T, dir string) []byte { return zipWithFiles(t, dir, maxResultsFiles) }, "the archive holds more than the 50000 members an artifact may hold"},
		{"directories", func(t *testing.T, dir string) []byte {
			claims := make(map[string]uint64)
			for i := range 100 {
				claims[fmt.Sprintf("testlogs/%d/", i)+strings.Repeat("d/", 500)+"file"] = 11
			}
			return zipWith(t, dir, claims)
		}, "the archive needs more than the 50000 files and directories an artifact may create"},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			h.gh.addRun(runSpec{id: 841, event: "merge_group", branch: "gh-readonly-queue/main/pr-34-" + strings.Repeat("e", 40), attempts: oneAttempt("failure")})
			h.gh.addJob(841, stage(t, uploads, "flip-fail", 841, 1).job, t0.Add(11*time.Minute))
			s := stage(t, artifacts, "executed", 841, 1)
			h.gh.addArchive(841, s.job.resultsName(), t0.Add(10*time.Minute), c.archive(t, s.job.results))
			h.gh.addArtifact(841, s.job.cacheName(), t0.Add(10*time.Minute), s.job.cache)
			h.upload(841, 1, "workflow_run").require(t, 0, "::warning::upload of run 841 attempt 1: the results artifact "+s.job.resultsName(), c.why)
			h.requireFailure(bucket.Shared.AC(digestOf(t, uploads, "flip-fail", "//:flaky_test")))
			h.object(bucket.Shared.Marker(841, 1))
			if slices.Contains(h.gh.Downloads(), s.job.cacheName()) {
				t.Error("the refused results artifact's cache payload was downloaded")
			}
		})
	}
}

// Explicit directory members create nothing. Files and each distinct directory they need,
// including the destination root, all count before extraction creates anything.
func TestExtractMakesNoDirectoryBeforeItsBounds(t *testing.T) {
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for i := range 3 {
		if _, err := zw.Create(fmt.Sprintf("empty%d/", i)); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"testlogs/one.txt", "testlogs/two.txt", "testlogs/deep/er/three.txt"} {
		w, err := zw.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write([]byte(name)); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	src := filepath.Join(t.TempDir(), "archive.zip")
	if err := os.WriteFile(src, buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(t.TempDir(), "out")
	if _, err := extractArchive(src, dst, 6, extraction{maxBytes: maxResultsBytes, maxFiles: 6}); err == nil || isLocal(err) {
		t.Errorf("seven created paths under a bound of six extracted with %v, want a content refusal", err)
	}
	if _, err := os.Lstat(dst); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the refused extraction made %s (%v)", dst, err)
	}
	if _, err := extractArchive(src, dst, 7, extraction{maxBytes: maxResultsBytes, maxFiles: 7}); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"testlogs/one.txt", "testlogs/two.txt", "testlogs/deep/er/three.txt"} {
		if data, err := os.ReadFile(filepath.Join(dst, filepath.FromSlash(name))); err != nil || string(data) != name {
			t.Errorf("%s holds %q (%v), want its member's bytes", name, data, err)
		}
	}
	if _, err := os.Lstat(filepath.Join(dst, "empty0")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the extraction made the directory member empty0 (%v)", err)
	}
}

// rehash records the copied file rel of a staged results artifact anew in its manifest: each
// member and report at that path takes the file's SHA-256 and length.
func rehash(t *testing.T, results, rel string) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(results, filepath.FromSlash(rel)))
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(data)
	path := filepath.Join(results, "manifest.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var m any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	found := 0
	var walk func(v any)
	walk = func(v any) {
		switch v := v.(type) {
		case map[string]any:
			if v["path"] == rel {
				v["sha256"], v["bytes"] = hex.EncodeToString(sum[:]), float64(len(data))
				found++
			}
			for _, child := range v {
				walk(child)
			}
		case []any:
			for _, child := range v {
				walk(child)
			}
		}
	}
	walk(m)
	if found == 0 {
		t.Fatalf("the manifest names no %s", rel)
	}
	if raw, err = json.MarshalIndent(m, "", "  "); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
}

// Text the run controls prints on one line of the job's log, where a line that starts with :: is
// a workflow command: a Playwright row's title that holds a newline and ::error:: prints with the
// newline escaped, and no line of the output starts with the forged command.
func TestUploadPrintsTheRunsTextOnOneLine(t *testing.T) {
	h := newHarness(t)
	h.gh.addRun(runSpec{id: 851, event: "merge_group", branch: "gh-readonly-queue/main/pr-35-" + strings.Repeat("f", 40), attempts: oneAttempt("success")})
	s := stage(t, uploads, "browser-retry", 851, 1)
	report := "testlogs/d000001/test.outputs/playwright-report.json"
	file := filepath.Join(s.results, filepath.FromSlash(report))
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	title := `"passes once its marker exists"`
	if !bytes.Contains(data, []byte(title)) {
		t.Fatalf("the report holds no row titled %s", title)
	}
	data = bytes.ReplaceAll(data, []byte(title), []byte(`"passes once\n::error::forged by the run"`))
	if err := os.WriteFile(file, data, 0o644); err != nil {
		t.Fatal(err)
	}
	rehash(t, s.results, report)
	h.gh.addJob(851, s.job, t0.Add(10*time.Minute))
	r := h.upload(851, 1, "workflow_run")
	r.require(t, 0, `passes once\n::error::forged by the run (failed on try 1)`)
	for _, line := range strings.Split(r.out, "\n") {
		if strings.HasPrefix(line, "::error::") {
			t.Errorf("a line of the output is a workflow command the run wrote: %q", line)
		}
	}
	h.requireFailure(bucket.Shared.AC(digestOf(t, uploads, "browser-retry", "//:browser_retry_test")))
}
