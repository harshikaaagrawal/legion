package main

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sjawhar/legion/tools/bazelci/bep"
	"github.com/sjawhar/legion/tools/bazelci/bucket"
	"github.com/sjawhar/legion/tools/bazelci/bucket/bucketfake"
	"github.com/sjawhar/legion/tools/bazelci/execlog"
	"github.com/sjawhar/legion/tools/bazelci/github"
	"github.com/sjawhar/legion/tools/bazelci/s3record"
)

// The upload harness: the program, run as its command line runs it, against bucketfake (at
// --endpoint, so the real S3 client sends every request, signed with the credentials the harness
// puts in the environment as aws-actions/configure-aws-credentials does) and a fake of GitHub's
// REST API whose answers are GitHub's own (testdata/github) with the fields a case sets. Each job's
// two artifacts hold real invocation directories that bep.Bundle wrote after real Bazel runs
// (testdata/artifacts and testdata/uploads), each at <invocation>/ under the job's results and
// cache roots as the job's bundle step places it, with its manifest's run, attempt and job set to
// the case's, and the job's request record at the results root.

const (
	testBucket  = "legion-cache-test"
	testRegion  = "us-east-1"
	testRepo    = "cybermonklabs/legion"
	githubToken = "github-test-token"
	ciWorkflow  = ".github/workflows/ci.yaml"

	// The credentials of the job's role, as the harness hands them to the program: no account's.
	testAccessKey    = "AKIDEXAMPLE"
	testSecretKey    = "not-a-secret"
	testSessionToken = "session-token-example"
)

func testdata(parts ...string) string {
	return filepath.Join(append([]string{"..", "..", "testdata"}, parts...)...)
}

// jsonFile reads a JSON object of testdata.
func jsonFile(t *testing.T, parts ...string) map[string]any {
	t.Helper()
	data, err := os.ReadFile(testdata(parts...))
	if err != nil {
		t.Fatal(err)
	}
	var v map[string]any
	if err := json.Unmarshal(data, &v); err != nil {
		t.Fatal(err)
	}
	return v
}

// clone is a deep copy of a JSON value.
func clone(t *testing.T, v map[string]any) map[string]any {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	var c map[string]any
	if err := json.Unmarshal(data, &c); err != nil {
		t.Fatal(err)
	}
	return c
}

// attemptSpec is one attempt of a fake run: when it ran and how it ended.
type attemptSpec struct {
	start, end time.Time
	conclusion string
}

// runSpec is a fake run of ci.yaml (or of path, where set), at the head commit sha (the captured
// run's where empty).
type runSpec struct {
	id         int64
	event      string
	branch     string
	sha        string
	path       string
	fork       bool
	attempts   []attemptSpec
	inProgress bool
}

// t0 is the start of every fake run's first attempt.
var t0 = time.Date(2026, 12, 6, 1, 0, 0, 0, time.UTC)

// oneAttempt is a first attempt from t0 to an hour later, ended as conclusion.
func oneAttempt(conclusion string) []attemptSpec {
	return []attemptSpec{{start: t0, end: t0.Add(time.Hour), conclusion: conclusion}}
}

// twoAttempts is a first attempt of an hour from t0 and a second from two hours after t0.
func twoAttempts(first, second string) []attemptSpec {
	return []attemptSpec{
		{start: t0, end: t0.Add(time.Hour), conclusion: first},
		{start: t0.Add(2 * time.Hour), end: t0.Add(3 * time.Hour), conclusion: second},
	}
}

// githubFake is a fake of the REST API of one repository's runs and artifacts, and of its compare
// of a commit with main.
type githubFake struct {
	t   *testing.T
	srv *httptest.Server

	mu        sync.Mutex
	runs      map[int64]map[string]any
	attempts  map[string]map[string]any
	artifacts map[int64][]map[string]any
	archives  map[int64][]byte
	// mainCommits are the commits of refs/heads/main: the compare of one with main is behind.
	mainCommits map[string]bool
	// compareStatus is the HTTP status the compare of a commit with main answers in place of 200.
	compareStatus map[string]int
	requests      []string
	downloads     []string
	nextID        int64
}

func newGitHub(t *testing.T) *githubFake {
	g := &githubFake{
		t: t, runs: map[int64]map[string]any{}, attempts: map[string]map[string]any{},
		artifacts: map[int64][]map[string]any{}, archives: map[int64][]byte{}, mainCommits: map[string]bool{}, compareStatus: map[string]int{}, nextID: 9000,
	}
	g.srv = httptest.NewServer(g)
	t.Cleanup(g.srv.Close)
	return g
}

// addMainCommit makes sha a commit of refs/heads/main.
func (g *githubFake) addMainCommit(sha string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.mainCommits[sha] = true
}

// answerCompare makes the compare of sha with main answer the HTTP status given: 404 as GitHub
// answers it, any other with a short body.
func (g *githubFake) answerCompare(sha string, status int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.compareStatus[sha] = status
}

// addRun adds a run, from GitHub's answer for a pull request's run (testdata/github), with the
// fields the spec sets.
func (g *githubFake) addRun(spec runSpec) {
	t := g.t
	t.Helper()
	path := spec.path
	if path == "" {
		path = ciWorkflow
	}
	run := clone(t, jsonFile(t, "github", "run-pull-request.json"))
	head := clone(t, run["repository"].(map[string]any))
	if spec.fork {
		head["id"] = float64(1470000001)
		head["full_name"] = "a-contributor/legion"
		head["name"] = "legion"
		head["fork"] = true
		head["owner"] = map[string]any{"login": "a-contributor", "id": float64(1), "type": "User"}
	}
	last := spec.attempts[len(spec.attempts)-1]
	set := func(m map[string]any, a attemptSpec, n int) {
		m["id"] = float64(spec.id)
		m["event"] = spec.event
		m["head_branch"] = spec.branch
		if spec.sha != "" {
			m["head_sha"] = spec.sha
		}
		m["path"] = path
		m["head_repository"] = head
		m["run_attempt"] = float64(n)
		m["run_started_at"] = github.Stamp(a.start)
		m["updated_at"] = github.Stamp(a.end)
		m["status"] = "completed"
		m["conclusion"] = a.conclusion
		if spec.inProgress && n == len(spec.attempts) {
			m["status"] = "in_progress"
			m["conclusion"] = nil
		}
	}
	set(run, last, len(spec.attempts))
	g.mu.Lock()
	defer g.mu.Unlock()
	g.runs[spec.id] = run
	for i, a := range spec.attempts {
		attempt := clone(t, jsonFile(t, "github", "run-pull-request-attempt-1.json"))
		set(attempt, a, i+1)
		g.attempts[fmt.Sprintf("%d/%d", spec.id, i+1)] = attempt
	}
}

// addArtifact adds an artifact of the run made at created, whose archive holds dir's files.
func (g *githubFake) addArtifact(run int64, name string, created time.Time, dir string) {
	g.t.Helper()
	g.addArchive(run, name, created, zipDir(g.t, dir))
}

// addArchive adds an artifact of the run made at created, whose archive is the bytes given and
// whose listing gives their length as its size.
func (g *githubFake) addArchive(run int64, name string, created time.Time, archive []byte) {
	t := g.t
	t.Helper()
	list := jsonFile(t, "github", "run-pull-request-artifacts.json")["artifacts"].([]any)
	a := clone(t, list[0].(map[string]any))
	g.mu.Lock()
	defer g.mu.Unlock()
	g.nextID++
	id := g.nextID
	a["id"] = float64(id)
	a["name"] = name
	a["size_in_bytes"] = float64(len(archive))
	a["created_at"] = github.Stamp(created)
	a["updated_at"] = github.Stamp(created)
	a["expires_at"] = github.Stamp(created.Add(30 * 24 * time.Hour))
	a["url"] = fmt.Sprintf("https://api.github.com/repos/%s/actions/artifacts/%d", testRepo, id)
	a["archive_download_url"] = a["url"].(string) + "/zip"
	workflowRun := a["workflow_run"].(map[string]any)
	workflowRun["id"] = float64(run)
	g.artifacts[run] = append(g.artifacts[run], a)
	g.archives[id] = archive
}

// listSize makes the listing give the artifact of that name the size given, whatever its archive
// holds.
func (g *githubFake) listSize(name string, size int64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, list := range g.artifacts {
		for _, a := range list {
			if a["name"] == name {
				a["size_in_bytes"] = float64(size)
				return
			}
		}
	}
	g.t.Fatalf("the run has no artifact %s", name)
}

// Downloads answers the name of each artifact downloaded, in order.
func (g *githubFake) Downloads() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]string(nil), g.downloads...)
}

// Requests answers each request's path and query, in order.
func (g *githubFake) Requests() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]string(nil), g.requests...)
}

var (
	runPath      = regexp.MustCompile(`^/repos/` + testRepo + `/actions/runs/([0-9]+)$`)
	attemptPath  = regexp.MustCompile(`^/repos/` + testRepo + `/actions/runs/([0-9]+)/attempts/([0-9]+)$`)
	listPath     = regexp.MustCompile(`^/repos/` + testRepo + `/actions/runs/([0-9]+)/artifacts$`)
	archivePath  = regexp.MustCompile(`^/repos/` + testRepo + `/actions/artifacts/([0-9]+)/zip$`)
	downloadPath = regexp.MustCompile(`^/download/([0-9]+)$`)
	comparePath  = regexp.MustCompile(`^/repos/` + testRepo + `/compare/refs/heads/main\.\.\.([0-9a-f]{40})$`)
)

func (g *githubFake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.requests = append(g.requests, r.URL.RequestURI())
	notFound := func() {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusNotFound)
		data, _ := os.ReadFile(testdata("github", "run-pull-request-attempt-3.json"))
		_, _ = w.Write(data)
	}
	answer := func(v any) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_ = json.NewEncoder(w).Encode(v)
	}
	if m := downloadPath.FindStringSubmatch(r.URL.Path); m != nil {
		id, _ := strconv.ParseInt(m[1], 10, 64)
		for _, list := range g.artifacts {
			for _, a := range list {
				if int64(a["id"].(float64)) == id {
					g.downloads = append(g.downloads, a["name"].(string))
				}
			}
		}
		_, _ = w.Write(g.archives[id])
		return
	}
	if r.Header.Get("Authorization") != "Bearer "+githubToken {
		g.t.Errorf("GitHub request %s carries Authorization %q", r.URL.Path, r.Header.Get("Authorization"))
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	switch {
	case runPath.MatchString(r.URL.Path):
		id, _ := strconv.ParseInt(runPath.FindStringSubmatch(r.URL.Path)[1], 10, 64)
		if run, ok := g.runs[id]; ok {
			answer(run)
			return
		}
		notFound()
	case attemptPath.MatchString(r.URL.Path):
		m := attemptPath.FindStringSubmatch(r.URL.Path)
		if a, ok := g.attempts[m[1]+"/"+m[2]]; ok {
			answer(a)
			return
		}
		notFound()
	case listPath.MatchString(r.URL.Path):
		id, _ := strconv.ParseInt(listPath.FindStringSubmatch(r.URL.Path)[1], 10, 64)
		page, _ := strconv.Atoi(r.URL.Query().Get("page"))
		size, _ := strconv.Atoi(r.URL.Query().Get("per_page"))
		if page < 1 || size < 1 {
			g.t.Errorf("artifact list %s names no page", r.URL.RequestURI())
		}
		all := g.artifacts[id]
		from, to := min((page-1)*size, len(all)), min(page*size, len(all))
		answer(map[string]any{"total_count": len(all), "artifacts": append([]map[string]any{}, all[from:to]...)})
	case archivePath.MatchString(r.URL.Path):
		http.Redirect(w, r, "/download/"+archivePath.FindStringSubmatch(r.URL.Path)[1], http.StatusFound)
	case comparePath.MatchString(r.URL.Path):
		sha := comparePath.FindStringSubmatch(r.URL.Path)[1]
		switch status := g.compareStatus[sha]; status {
		case 0:
		case http.StatusNotFound:
			notFound()
			return
		default:
			w.WriteHeader(status)
			_, _ = fmt.Fprintf(w, `{"message":"the case's answer %d"}`, status)
			return
		}
		// GitHub's own answer of a compare of an older commit of main with main (behind), its
		// status set where the commit is no commit of main.
		cmp := jsonFile(g.t, "github", "compare-main-behind.json")
		if !g.mainCommits[sha] {
			cmp["status"], cmp["ahead_by"] = "diverged", float64(1)
		}
		answer(cmp)
	default:
		g.t.Errorf("unexpected GitHub request %s %s", r.Method, r.URL.RequestURI())
		notFound()
	}
}

// zipDir is a zip archive of dir's files, as GitHub serves an artifact's archive: every file at
// its path within dir.
func zipDir(t *testing.T, dir string) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		header, err := zip.FileInfoHeader(info)
		if err != nil {
			return err
		}
		header.Name = filepath.ToSlash(rel)
		header.Method = zip.Deflate
		w, err := zw.CreateHeader(header)
		if err != nil {
			return err
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		_, err = w.Write(data)
		return err
	})
	if err == nil {
		err = zw.Close()
	}
	if err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// copyDir copies the tree at src into dst.
func copyDir(t *testing.T, src, dst string) {
	t.Helper()
	err := filepath.WalkDir(src, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(target, data, 0o644)
	})
	if err != nil {
		t.Fatal(err)
	}
}

// jobArtifacts is one job attempt's two artifact roots, as the job's upload steps publish them:
// results/, which holds the job's request record, and cache/, each with one directory for each
// invocation of the job.
type jobArtifacts struct {
	results, cache string
	token          string
	attempt        int
}

func (j jobArtifacts) suffix() string      { return fmt.Sprintf("%s-%d", j.token, j.attempt) }
func (j jobArtifacts) resultsName() string { return github.ResultsPrefix + j.suffix() }
func (j jobArtifacts) cacheName() string   { return github.CachePrefix + j.suffix() }

// newJob makes the two artifact roots of the job token's attempt, with no invocation yet, and the
// job's record of one bucket request at the results root, s3-requests.jsonl.
func newJob(t *testing.T, token string, attempt int) jobArtifacts {
	t.Helper()
	dir := t.TempDir()
	j := jobArtifacts{results: filepath.Join(dir, "results"), cache: filepath.Join(dir, "cache"), token: token, attempt: attempt}
	if err := os.MkdirAll(j.cache, 0o755); err != nil {
		t.Fatal(err)
	}
	rec, err := s3record.Open(j.results, "s3-requests")
	if err != nil {
		t.Fatal(err)
	}
	rec.Add(s3record.Record{Time: t0, Method: http.MethodGet, Key: "ac/ab/" + strings.Repeat("ab", 32), Status: http.StatusNotFound})
	if err := rec.Close(); err != nil {
		t.Fatal(err)
	}
	return j
}

// staged is one captured invocation in a job: its two directories, its token and its job.
type staged struct {
	results, cache string
	invocation     string
	job            jobArtifacts
}

// add copies the captured invocation set/name (artifacts/executed, uploads/flip-pass, ...) into
// the job for run, at <invocation>/ under both roots, where <invocation> is the token its capture
// gave it (its manifest's origin.invocation): its manifest's origin names that run, the job's
// attempt and the job's token, as the job of that attempt writes it.
func (j jobArtifacts) add(t *testing.T, set, name string, run int64) staged {
	t.Helper()
	invocation := fixture(t, set, name).Manifest.Origin.Invocation
	s := staged{results: filepath.Join(j.results, invocation), cache: filepath.Join(j.cache, invocation), invocation: invocation, job: j}
	copyDir(t, testdata(set, name, "results"), s.results)
	copyDir(t, testdata(set, name, "cache"), s.cache)
	setOrigin(t, s.results, map[string]any{"run_id": run, "attempt": j.attempt, "job": j.token})
	return s
}

// stage copies the captured invocation set/name for run and attempt as the one invocation of a job
// of its own, shard-<name>, so that each case's jobs have names of their own.
func stage(t *testing.T, set, name string, run int64, attempt int) staged {
	t.Helper()
	return newJob(t, "shard-"+name, attempt).add(t, set, name, run)
}

// addJob adds both artifacts of a job to the run, made at created.
func (g *githubFake) addJob(run int64, j jobArtifacts, created time.Time) {
	g.t.Helper()
	g.addArtifact(run, j.resultsName(), created, j.results)
	g.addArtifact(run, j.cacheName(), created, j.cache)
}

// harness is one case's bucket and GitHub, and the directory the program's request records go in.
type harness struct {
	t        *testing.T
	gh       *githubFake
	fake     *bucketfake.Server
	endpoint string
	record   string
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	fake := bucketfake.New(testBucket)
	srv := httptest.NewServer(signedBy(t, fake))
	t.Cleanup(srv.Close)
	t.Setenv("GITHUB_TOKEN", githubToken)
	t.Setenv("AWS_ACCESS_KEY_ID", testAccessKey)
	t.Setenv("AWS_SECRET_ACCESS_KEY", testSecretKey)
	t.Setenv("AWS_SESSION_TOKEN", testSessionToken)
	t.Setenv("AWS_REGION", "")
	t.Setenv("ACTIONS_ID_TOKEN_REQUEST_URL", "")
	t.Setenv("ACTIONS_ID_TOKEN_REQUEST_TOKEN", "")
	return &harness{t: t, gh: newGitHub(t), fake: fake, endpoint: srv.URL, record: filepath.Join(t.TempDir(), "s3-requests")}
}

// roleSignature is the start of a SigV4 Authorization header by the role's credentials for S3 in
// the test's region.
var roleSignature = regexp.MustCompile(`^AWS4-HMAC-SHA256 Credential=` + testAccessKey + `/[0-9]{8}/` + testRegion + `/s3/aws4_request,`)

// signedBy is the stand-in behind a check that each request is signed by the job's role's
// credentials, with its session token: the program writes as the identity the environment gives it
// and as no other.
func signedBy(t *testing.T, fake *bucketfake.Server) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		if !roleSignature.MatchString(auth) || r.Header.Get("X-Amz-Security-Token") != testSessionToken {
			t.Errorf("the bucket request %s %s is signed %q with the session token %q, want the role's credentials", r.Method, r.URL.Path, auth, r.Header.Get("X-Amz-Security-Token"))
		}
		fake.ServeHTTP(w, r)
	})
}

// result is one run of the program.
type result struct {
	status int
	out    string
}

// upload runs bazel-cache upload for the run's attempt, with the harness's short waits.
func (h *harness) upload(run int64, attempt int, trigger string, extra ...string) result {
	h.t.Helper()
	args := []string{
		"upload", "--run", strconv.FormatInt(run, 10), "--attempt", strconv.Itoa(attempt), "--trigger", trigger,
		"--bucket", testBucket, "--region", testRegion, "--endpoint", h.endpoint, "--request-record", h.record,
		"--repository", testRepo, "--github-api", h.gh.srv.URL,
		"--deadline", "1m", "--retry-initial", "20ms", "--retry-max", "100ms", "--try-timeout", "30s",
	}
	var out bytes.Buffer
	status := execute(context.Background(), append(args, extra...), &out, &out)
	h.t.Logf("bazel-cache %s\n%s", strings.Join(append(args, extra...), " "), out.String())
	return result{status: status, out: out.String()}
}

// object answers the bucket's object of that name, failing the test where there is none.
func (h *harness) object(name string) bucketfake.Object {
	h.t.Helper()
	o, ok := h.fake.Object(name)
	if !ok {
		h.t.Fatalf("the bucket holds no %s; it holds %v", name, h.fake.Names())
	}
	return o
}

// absent fails the test where the bucket holds the object.
func (h *harness) absent(name string) {
	h.t.Helper()
	if _, ok := h.fake.Object(name); ok {
		h.t.Errorf("the bucket holds %s, and the case writes none", name)
	}
}

// entry reads an action-cache entry of the bucket.
func (h *harness) entry(name string) (*bucket.ActionResult, bucketfake.Object) {
	h.t.Helper()
	o := h.object(name)
	a, err := bucket.ParseActionResult(o.Data)
	if err != nil {
		h.t.Fatalf("%s: %v", name, err)
	}
	return a, o
}

// requirePass fails unless the bucket's entry at name is a pass that holds the fixture's bytes and
// carries the tag the lifecycle rules match.
func (h *harness) requirePass(name string, want []byte) bucketfake.Object {
	h.t.Helper()
	a, o := h.entry(name)
	if a.ExitCode != 0 || o.Metadata[bucket.MetaKind] != string(bucket.KindPass) || !bytes.Equal(o.Data, want) {
		h.t.Fatalf("%s holds exit code %d, kind %q, and the case needs the pass entry it uploaded", name, a.ExitCode, o.Metadata[bucket.MetaKind])
	}
	if o.Tags[bucket.ExpireTag] != "yes" {
		h.t.Errorf("the pass %s carries the tags %v, want %s=yes", name, o.Tags, bucket.ExpireTag)
	}
	return o
}

// requireFailure fails unless the bucket's entry at name is a failure entry, which carries no tag.
func (h *harness) requireFailure(name string) bucketfake.Object {
	h.t.Helper()
	a, o := h.entry(name)
	if a.ExitCode == 0 || len(a.Paths()) != 0 || o.Metadata[bucket.MetaKind] != string(bucket.KindFailure) {
		h.t.Fatalf("%s holds exit code %d, %d outputs and kind %q, and the case needs a failure entry", name, a.ExitCode, len(a.Paths()), o.Metadata[bucket.MetaKind])
	}
	if len(o.Tags) != 0 {
		h.t.Errorf("the failure %s carries the tags %v, and a failure carries none", name, o.Tags)
	}
	return o
}

// kinds answers the kind of each write of the bucket's write log, in order.
func (h *harness) kinds() []bucket.Kind {
	var kinds []bucket.Kind
	for _, w := range h.fake.Writes() {
		kinds = append(kinds, w.Kind)
	}
	return kinds
}

// requireNoRequest fails where the bucket got any request or holds any object.
func (h *harness) requireNoRequest() {
	h.t.Helper()
	if reqs := h.fake.Requests(); len(reqs) != 0 {
		h.t.Errorf("the bucket got %d requests, and the case sends none: first %s %s", len(reqs), reqs[0].Method, reqs[0].Key)
	}
	if names := h.fake.Names(); len(names) != 0 {
		h.t.Errorf("the bucket holds %v, and the case writes nothing", names)
	}
}

// require fails unless the program exited status and its output holds each text.
func (r result) require(t *testing.T, status int, texts ...string) {
	t.Helper()
	if r.status != status {
		t.Fatalf("bazel-cache exited %d, want %d:\n%s", r.status, status, r.out)
	}
	for _, text := range texts {
		if !strings.Contains(r.out, text) {
			t.Errorf("the output holds no %q:\n%s", text, r.out)
		}
	}
}

// source is one refused artifact and its exact invocation or root-member token. Artifact-only
// refusals have an empty token and occur in single-source controls.
type source struct{ artifact, token string }

// requireRefused fails unless the program exited 0 with one ::warning:: line for each source given
// and no other, each naming its source's artifact and token, and its summary counted them.
func (r result) requireRefused(t *testing.T, sources ...source) {
	t.Helper()
	r.require(t, 0, fmt.Sprintf("; %d sources refused", len(sources)))
	var warnings []string
	for _, line := range strings.Split(r.out, "\n") {
		if strings.HasPrefix(line, "::warning::") {
			warnings = append(warnings, line)
		}
	}
	if len(warnings) != len(sources) {
		t.Fatalf("the upload printed %d warnings, want one for each of %d refused sources:\n%s", len(warnings), len(sources), strings.Join(warnings, "\n"))
	}
	for _, src := range sources {
		found := false
		for _, line := range warnings {
			if strings.Contains(line, src.artifact) && strings.Contains(line, src.token) {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("no warning names the refused source %s %s:\n%s", src.artifact, src.token, strings.Join(warnings, "\n"))
		}
	}
}

// fixture reads a fixture pair's results artifact.
func fixture(t *testing.T, set, name string) *bep.Artifact {
	t.Helper()
	a, err := bep.ReadArtifact(testdata(set, name, "results"))
	if err != nil {
		t.Fatal(err)
	}
	return a
}

// testSpawn is the one test spawn of label in a fixture's log.
func testSpawn(t *testing.T, set, name, label string) (*execlog.Spawn, *bep.Artifact) {
	t.Helper()
	a := fixture(t, set, name)
	spawns := a.Log.TestSpawns(label)
	if len(spawns) == 0 {
		t.Fatalf("%s/%s has no test spawn of %s", set, name, label)
	}
	return spawns[0], a
}

// digestOf is the action digest of label's test spawn in a fixture.
func digestOf(t *testing.T, set, name, label string) string {
	t.Helper()
	s, _ := testSpawn(t, set, name, label)
	if s.Digest == nil {
		t.Fatalf("%s/%s: %s's test spawn has no digest", set, name, label)
	}
	return s.Digest.Hash
}

// xmlDigestOf is the action digest of label's test.xml generation in a fixture.
func xmlDigestOf(t *testing.T, set, name, label string) string {
	t.Helper()
	a := fixture(t, set, name)
	for i := range a.Log.Spawns {
		if s := &a.Log.Spawns[i]; s.TargetLabel == label && s.IsTestXMLGeneration() && s.Digest != nil {
			return s.Digest.Hash
		}
	}
	t.Fatalf("%s/%s has no test.xml generation of %s", set, name, label)
	return ""
}

// cacheEntry is the bytes of the entry of hash in a fixture's cache artifact.
func cacheEntry(t *testing.T, dir, kind, hash string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, "bazel-new", kind, hash[:2], hash))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// sha256Hex is the lower-case hex SHA-256 of b.
func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
