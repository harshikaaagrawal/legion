package main

//ci:reads .github/workflows/cache-upload.yaml TestTheUploadsRunNameIsTheTitleTheSweepReads reads the upload's run-name under ../../../..

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sjawhar/legion/tools/bazelci/github"
)

// The sweep's harness: the program, run as its command line runs it, against a fake of GitHub's
// REST API whose answers are GitHub's own (testdata/github) with the fields a case sets: the upload
// workflow's runs, from GitHub's answer for a list of a workflow's runs
// (workflow-runs-cancelled.json), their dispatch and the dispatched runs' lives, and the source
// runs, their attempts and their artifacts (run-pull-request.json, its attempts and its
// artifacts). Like GitHub, it lists at most 1,000 runs for one query, whatever total_count says.

const (
	testRepo    = "cybermonklabs/legion"
	githubToken = "github-test-token"
	fakeListCap = 1000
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

// uploadSpec is one run of the upload workflow, for the source run's attempt it names; its event
// is workflow_run where none is set, and its title the upload's run-name of its source where none
// is set.
type uploadSpec struct {
	source     int64
	attempt    int
	title      string
	event      string
	status     string
	conclusion string
	branch     string
	created    time.Time
}

// uploadEnd is how one dispatched upload run ends: after how many reads of the dispatched runs,
// and with which conclusion; -1 polls for never.
type uploadEnd struct {
	polls      int
	conclusion string
}

// sourceRun is a ci.yaml run a failed upload names: its attempts, the last of them unfinished
// where open, its workflow file, and whether a fork made it.
type sourceRun struct {
	attempts int
	open     bool
	path     string
	fork     bool
}

// githubFake is a fake of the REST API of the upload workflow's runs and the source runs, their
// attempts and their artifacts.
type githubFake struct {
	t   *testing.T
	srv *httptest.Server
	// run and artifact are GitHub's answers each fake upload run and artifact starts from.
	run, artifact map[string]any

	mu         sync.Mutex
	nextID     int64
	uploads    []map[string]any
	sources    map[int64]*sourceRun
	artifacts  map[int64][]map[string]any
	dispatches []string
	outcome    func(run, attempt string) (polls int, conclusion string)
	polls      map[int64]int
	ending     map[int64]uploadEnd
}

func newGitHub(t *testing.T) *githubFake {
	t.Setenv("GITHUB_TOKEN", githubToken)
	g := &githubFake{
		t:        t,
		run:      jsonFile(t, "github", "workflow-runs-cancelled.json")["workflow_runs"].([]any)[0].(map[string]any),
		artifact: jsonFile(t, "github", "run-pull-request-artifacts.json")["artifacts"].([]any)[0].(map[string]any),
		nextID:   9000,
		sources:  map[int64]*sourceRun{}, artifacts: map[int64][]map[string]any{}, polls: map[int64]int{}, ending: map[int64]uploadEnd{},
	}
	g.srv = httptest.NewServer(g)
	t.Cleanup(g.srv.Close)
	return g
}

// addUpload adds a run of cache-upload.yaml titled for its source.
func (g *githubFake) addUpload(spec uploadSpec) int64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.addUploadLocked(spec)
}

// addUploadLocked fills a run of the upload workflow; the caller holds g.mu.
func (g *githubFake) addUploadLocked(spec uploadSpec) int64 {
	g.nextID++
	id := 50000000000 + g.nextID
	if spec.branch == "" {
		spec.branch = "main"
	}
	if spec.event == "" {
		spec.event = "workflow_run"
	}
	run := clone(g.t, g.run)
	run["id"] = float64(id)
	run["name"] = "Cache upload"
	run["path"] = ".github/workflows/cache-upload.yaml"
	run["display_title"] = fmt.Sprintf("cache upload of run %d attempt %d", spec.source, spec.attempt)
	if spec.title != "" {
		run["display_title"] = spec.title
	}
	run["event"] = spec.event
	run["head_branch"] = spec.branch
	run["status"] = spec.status
	run["conclusion"] = nil
	if spec.conclusion != "" {
		run["conclusion"] = spec.conclusion
	}
	run["run_attempt"] = float64(1)
	run["created_at"] = github.Stamp(spec.created)
	run["run_started_at"] = github.Stamp(spec.created)
	run["updated_at"] = github.Stamp(spec.created.Add(time.Minute))
	g.uploads = append(g.uploads, run)
	return id
}

// addMember adds an artifact of the run, which the sweep lists and never downloads.
func (g *githubFake) addMember(run int64, name string, created time.Time, expired bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.nextID++
	a := clone(g.t, g.artifact)
	a["id"] = float64(g.nextID)
	a["name"] = name
	a["created_at"] = github.Stamp(created)
	a["updated_at"] = github.Stamp(created)
	a["expires_at"] = github.Stamp(created.Add(30 * 24 * time.Hour))
	a["expired"] = expired
	a["workflow_run"].(map[string]any)["id"] = float64(run)
	g.artifacts[run] = append(g.artifacts[run], a)
}

var (
	artifactsPath  = regexp.MustCompile(`^/repos/` + testRepo + `/actions/runs/([0-9]+)/artifacts$`)
	sourcePath     = regexp.MustCompile(`^/repos/` + testRepo + `/actions/runs/([0-9]+)$`)
	sourceAttempts = regexp.MustCompile(`^/repos/` + testRepo + `/actions/runs/([0-9]+)/attempts/([0-9]+)$`)
)

func (g *githubFake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if r.Header.Get("Authorization") != "Bearer "+githubToken {
		g.t.Errorf("GitHub request %s carries Authorization %q", r.URL.Path, r.Header.Get("Authorization"))
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/repos/"+testRepo+"/actions/workflows/cache-upload.yaml/dispatches":
		g.serveDispatch(w, r)
	case r.Method == http.MethodGet && r.URL.Path == "/repos/"+testRepo+"/actions/workflows/cache-upload.yaml/runs":
		g.serveUploadRuns(w, r)
	case r.Method == http.MethodGet && artifactsPath.MatchString(r.URL.Path):
		id, _ := strconv.ParseInt(artifactsPath.FindStringSubmatch(r.URL.Path)[1], 10, 64)
		all := g.artifacts[id]
		from, to := g.page(r, len(all))
		answer(w, map[string]any{"total_count": len(all), "artifacts": append([]map[string]any{}, all[from:to]...)})
	case r.Method == http.MethodGet && sourcePath.MatchString(r.URL.Path):
		id, _ := strconv.ParseInt(sourcePath.FindStringSubmatch(r.URL.Path)[1], 10, 64)
		g.serveSource(w, id, 0)
	case r.Method == http.MethodGet && sourceAttempts.MatchString(r.URL.Path):
		m := sourceAttempts.FindStringSubmatch(r.URL.Path)
		id, _ := strconv.ParseInt(m[1], 10, 64)
		attempt, _ := strconv.Atoi(m[2])
		g.serveSource(w, id, attempt)
	default:
		g.t.Errorf("unexpected GitHub request %s %s", r.Method, r.URL.RequestURI())
		w.WriteHeader(http.StatusNotFound)
	}
}

// serveSource answers the source run id, or its attempt where attempt is not 0, as GitHub answers
// it, and GitHub's own 404 for a run or an attempt it does not have.
func (g *githubFake) serveSource(w http.ResponseWriter, id int64, attempt int) {
	s, ok := g.sources[id]
	if !ok || attempt > s.attempts {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusNotFound)
		data, _ := os.ReadFile(testdata("github", "run-pull-request-attempt-3.json"))
		_, _ = w.Write(data)
		return
	}
	file, n := "run-pull-request.json", s.attempts
	if attempt > 0 {
		file, n = "run-pull-request-attempt-1.json", attempt
	}
	run := clone(g.t, jsonFile(g.t, "github", file))
	run["id"] = float64(id)
	run["run_attempt"] = float64(n)
	run["path"] = s.path
	run["status"], run["conclusion"] = "completed", "failure"
	if s.open && n == s.attempts {
		run["status"], run["conclusion"] = "in_progress", nil
	}
	if s.fork {
		head := clone(g.t, run["repository"].(map[string]any))
		head["id"] = float64(1470000001)
		head["full_name"] = "a-contributor/legion"
		head["fork"] = true
		run["head_repository"] = head
	}
	answer(w, run)
}

func answer(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	_ = json.NewEncoder(w).Encode(v)
}

// page is the range of a list of n items that the request's page and per_page select.
func (g *githubFake) page(r *http.Request, n int) (from, to int) {
	page, _ := strconv.Atoi(r.URL.Query().Get("page"))
	size, _ := strconv.Atoi(r.URL.Query().Get("per_page"))
	if page < 1 || size < 1 {
		g.t.Errorf("the list %s names no page", r.URL.RequestURI())
		page, size = 1, 100
	}
	return min((page-1)*size, n), min(page*size, n)
}

// serveDispatch answers a dispatch of the upload workflow as GitHub does (204, no body) and starts
// the run it asks for, on the branch its full ref names.
func (g *githubFake) serveDispatch(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	g.dispatches = append(g.dispatches, string(body))
	var d struct {
		Ref    string            `json:"ref"`
		Inputs map[string]string `json:"inputs"`
	}
	branch, full := "", false
	if err := json.Unmarshal(body, &d); err == nil {
		branch, full = strings.CutPrefix(d.Ref, "refs/heads/")
	}
	if !full || branch == "" {
		g.t.Errorf("the dispatch's body %s names no branch's full ref", body)
		w.WriteHeader(http.StatusUnprocessableEntity)
		return
	}
	source, _ := strconv.ParseInt(d.Inputs["run_id"], 10, 64)
	attempt, _ := strconv.Atoi(d.Inputs["attempt"])
	id := g.addUploadLocked(uploadSpec{source: source, attempt: attempt, event: "workflow_dispatch", status: "queued", branch: branch, created: time.Now()})
	polls, conclusion := 1, "success"
	if g.outcome != nil {
		polls, conclusion = g.outcome(d.Inputs["run_id"], d.Inputs["attempt"])
	}
	g.ending[id] = uploadEnd{polls: polls, conclusion: conclusion}
	w.WriteHeader(http.StatusNoContent)
}

// advance moves each dispatched upload run on by one read of the dispatched runs; the caller holds
// g.mu.
func (g *githubFake) advance() {
	for _, run := range g.uploads {
		id := int64(run["id"].(float64))
		end, ok := g.ending[id]
		if !ok {
			continue
		}
		g.polls[id]++
		switch {
		case end.polls >= 0 && g.polls[id] > end.polls:
			run["status"] = "completed"
			run["conclusion"] = end.conclusion
			run["updated_at"] = github.Stamp(time.Now())
		case g.polls[id] > 0:
			run["status"] = "in_progress"
		}
	}
}

// serveUploadRuns answers a list of the upload workflow's runs with GitHub's filters: status (a
// status or a conclusion), created (from..to, both included), event and branch. A list of the
// dispatched runs with no status is the sweep's read of them, which moves each on.
func (g *githubFake) serveUploadRuns(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	first, last, ok := strings.Cut(q.Get("created"), "..")
	from, ferr := time.Parse(time.RFC3339, first)
	to, terr := time.Parse(time.RFC3339, last)
	if !ok || ferr != nil || terr != nil {
		g.t.Errorf("the list's created %q is no from..to range", q.Get("created"))
	}
	status := q.Get("status")
	if q.Get("event") == "workflow_dispatch" && status == "" {
		g.advance()
	}
	var match []map[string]any
	for _, run := range g.uploads {
		created, _ := time.Parse(time.RFC3339, run["created_at"].(string))
		switch {
		case created.Before(from) || created.After(to):
		case q.Get("event") != "" && run["event"] != q.Get("event"):
		case q.Get("branch") != "" && run["head_branch"] != q.Get("branch"):
		case status != "" && run["status"] != status && run["conclusion"] != status:
		default:
			match = append(match, run)
		}
	}
	sort.Slice(match, func(i, j int) bool { return match[i]["id"].(float64) > match[j]["id"].(float64) })
	start, end := g.page(r, len(match))
	start, end = min(start, fakeListCap), min(end, fakeListCap)
	answer(w, map[string]any{"total_count": len(match), "workflow_runs": append([]map[string]any{}, match[start:end]...)})
}

// Dispatches answers each dispatch body the sweep sent.
func (g *githubFake) Dispatches() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]string(nil), g.dispatches...)
}

// dispatched answers the run and attempt of each dispatch, sorted.
func (g *githubFake) dispatched(t *testing.T) []string {
	t.Helper()
	var got []string
	for _, body := range g.Dispatches() {
		var d struct {
			Inputs map[string]string `json:"inputs"`
		}
		if err := json.Unmarshal([]byte(body), &d); err != nil {
			t.Fatal(err)
		}
		got = append(got, d.Inputs["run_id"]+"/"+d.Inputs["attempt"])
	}
	sort.Strings(got)
	return got
}

// result is one run of the program.
type result struct {
	status int
	out    string
}

// require fails unless the program exited status and its output holds each text.
func (r result) require(t *testing.T, status int, texts ...string) {
	t.Helper()
	if r.status != status {
		t.Fatalf("bazel-sweep exited %d, want %d:\n%s", r.status, status, r.out)
	}
	for _, text := range texts {
		if !strings.Contains(r.out, text) {
			t.Errorf("the output holds no %q:\n%s", text, r.out)
		}
	}
}

// sweep runs bazel-sweep against the fake with its short waits.
func (g *githubFake) sweep(extra ...string) result {
	g.t.Helper()
	args := append([]string{"--repository", testRepo, "--github-api", g.srv.URL, "--limit", "20s", "--poll", "10ms"}, extra...)
	var out bytes.Buffer
	status := execute(context.Background(), args, &out, &out)
	g.t.Logf("bazel-sweep %s\n%s", strings.Join(args, " "), out.String())
	return result{status: status, out: out.String()}
}

// source adds the results and cache artifacts of one job of a ci.yaml run's attempt that a failed
// upload names, unexpired unless said, and makes the run one of the repository's own with that
// attempt.
func (g *githubFake) source(run int64, attempt int, results, cache string) {
	g.t.Helper()
	g.sourceRun(run, sourceRun{attempts: attempt})
	created := time.Now().Add(-2 * time.Hour)
	suffix := fmt.Sprintf("shard-x64-0-%d", attempt)
	for _, m := range []struct{ prefix, state string }{{github.ResultsPrefix, results}, {github.CachePrefix, cache}} {
		if m.state != "" {
			g.addMember(run, m.prefix+suffix, created, m.state == "expired")
		}
	}
}

// sourceRun makes run a run GitHub has, as spec says, a run of ci.yaml where spec names no file;
// it keeps the most attempts any call gives.
func (g *githubFake) sourceRun(run int64, spec sourceRun) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if spec.path == "" {
		spec.path = github.CIWorkflow
	}
	if have, ok := g.sources[run]; ok && have.attempts > spec.attempts {
		spec.attempts = have.attempts
	}
	g.sources[run] = &spec
}

// Every failed, cancelled, timed-out and startup-failed upload of the last 90 days whose source
// attempt keeps its results is brought again, once for each source.
func TestSweepFindsFailedUploadsWithArtifacts(t *testing.T) {
	g := newGitHub(t)
	ago := time.Now().Add(-time.Hour)
	for i, conclusion := range []string{"failure", "cancelled", "timed_out", "startup_failure"} {
		source := int64(601 + i)
		g.source(source, 1, "unexpired", "unexpired")
		g.addUpload(uploadSpec{source: source, attempt: 1, status: "completed", conclusion: conclusion, created: ago})
	}
	g.addUpload(uploadSpec{source: 601, attempt: 1, status: "completed", conclusion: "failure", created: ago.Add(10 * time.Minute)})
	g.sweep().require(t, 0, "brought 4 uploads to the bucket")
	if got, want := g.dispatched(t), []string{"601/1", "602/1", "603/1", "604/1"}; !slices.Equal(got, want) {
		t.Errorf("the sweep dispatched %v, want %v", got, want)
	}
}

// A source whose dispatched upload succeeded after its failure, or has an upload still running,
// is left; so is one whose results artifacts expired, a failed upload of another branch's copy and
// one older than 90 days. A success before the failure recovers nothing.
func TestSweepSkipsRecoveredAndExpiredUploads(t *testing.T) {
	g := newGitHub(t)
	ago := time.Now().Add(-3 * time.Hour)
	for source := int64(611); source <= 616; source++ {
		g.source(source, 1, "unexpired", "unexpired")
	}
	g.addUpload(uploadSpec{source: 611, attempt: 1, status: "completed", conclusion: "failure", created: ago})
	g.addUpload(uploadSpec{source: 611, attempt: 1, event: "workflow_dispatch", status: "completed", conclusion: "success", created: ago.Add(10 * time.Minute)})
	g.addUpload(uploadSpec{source: 612, attempt: 1, status: "completed", conclusion: "cancelled", created: ago})
	g.addUpload(uploadSpec{source: 612, attempt: 1, status: "in_progress", created: ago.Add(time.Hour)})
	g.source(613, 2, "expired", "expired")
	g.addUpload(uploadSpec{source: 613, attempt: 2, status: "completed", conclusion: "failure", created: ago})
	g.addUpload(uploadSpec{source: 614, attempt: 1, status: "completed", conclusion: "failure", branch: "legion/ACME-9", created: ago})
	g.addUpload(uploadSpec{source: 615, attempt: 1, status: "completed", conclusion: "failure", created: time.Now().Add(-91 * 24 * time.Hour)})
	g.addUpload(uploadSpec{source: 616, attempt: 1, event: "workflow_dispatch", status: "completed", conclusion: "success", created: ago})
	g.addUpload(uploadSpec{source: 616, attempt: 1, event: "workflow_dispatch", status: "completed", conclusion: "failure", created: ago.Add(time.Hour)})
	r := g.sweep()
	r.require(t, 0, "run 611 attempt 1: recovered by upload run", "run 612 attempt 1: upload run", "is in_progress", "run 613 attempt 2: its results artifacts have expired")
	if got, want := g.dispatched(t), []string{"616/1"}; !slices.Equal(got, want) {
		t.Errorf("the sweep dispatched %v, want %v", got, want)
	}
	if strings.Contains(r.out, "run 614 ") || strings.Contains(r.out, "run 615 ") {
		t.Errorf("the sweep read the failed upload of another branch or of more than 90 days ago")
	}
}

// GitHub lists at most 1,000 runs for one query. A failure older than the newest 1,000 failures is
// still brought, and a recovery older than the newest 1,000 dispatched successes still recovers
// its source.
func TestSweepReadsPastGitHubsCapOfAThousandRuns(t *testing.T) {
	g := newGitHub(t)
	now := time.Now()
	for _, source := range []int64{681, 682, 683} {
		g.source(source, 1, "unexpired", "unexpired")
	}
	g.addUpload(uploadSpec{source: 681, attempt: 1, status: "completed", conclusion: "failure", created: now.Add(-72 * time.Hour)})
	g.addUpload(uploadSpec{source: 683, attempt: 1, status: "completed", conclusion: "failure", created: now.Add(-72 * time.Hour)})
	g.addUpload(uploadSpec{source: 683, attempt: 1, event: "workflow_dispatch", status: "completed", conclusion: "success", created: now.Add(-60 * time.Hour)})
	for i := range fakeListCap {
		at := now.Add(-48*time.Hour + time.Duration(i)*time.Minute)
		g.addUpload(uploadSpec{source: 682, attempt: 1, status: "completed", conclusion: "failure", created: at})
		g.addUpload(uploadSpec{source: 684, attempt: 1, event: "workflow_dispatch", status: "completed", conclusion: "success", created: at})
	}
	g.sweep().require(t, 0, "run 683 attempt 1: recovered by upload run", "brought 2 uploads to the bucket")
	if got, want := g.dispatched(t), []string{"681/1", "682/1"}; !slices.Equal(got, want) {
		t.Errorf("the sweep dispatched %v, want %v", got, want)
	}
}

// The sweep waits for each upload it dispatched within its own limit: one that ends is read to its
// end, and one that does not end within the limit fails the sweep at the limit, named.
func TestSweepDispatchesAndWaitsWithinItsLimit(t *testing.T) {
	t.Run("ends", func(t *testing.T) {
		g := newGitHub(t)
		g.source(621, 1, "unexpired", "unexpired")
		g.addUpload(uploadSpec{source: 621, attempt: 1, status: "completed", conclusion: "failure", created: time.Now().Add(-time.Hour)})
		g.outcome = func(string, string) (int, string) { return 5, "success" }
		g.sweep().require(t, 0, "ended at", "success")
	})
	t.Run("does not end", func(t *testing.T) {
		g := newGitHub(t)
		g.source(622, 1, "unexpired", "unexpired")
		g.addUpload(uploadSpec{source: 622, attempt: 1, status: "completed", conclusion: "failure", created: time.Now().Add(-time.Hour)})
		g.outcome = func(string, string) (int, string) { return -1, "" }
		start := time.Now()
		g.sweep("--limit", "1s").require(t, 1, "cache upload of run 622 attempt 1", "did not end within the sweep's limit")
		if took := time.Since(start); took > 5*time.Second {
			t.Errorf("the sweep took %s with a limit of 1s", took)
		}
	})
}

// The dispatch names main's full ref, refs/heads/main, which no tag named main can stand for, and
// the run and the attempt, and nothing else.
func TestSweepDispatchesOnlyTheRunAndTheAttempt(t *testing.T) {
	g := newGitHub(t)
	g.source(631, 2, "unexpired", "unexpired")
	g.addUpload(uploadSpec{source: 631, attempt: 2, status: "completed", conclusion: "failure", created: time.Now().Add(-time.Hour)})
	g.sweep().require(t, 0)
	dispatches := g.Dispatches()
	if len(dispatches) != 1 {
		t.Fatalf("the sweep sent %d dispatches", len(dispatches))
	}
	var got map[string]any
	if err := json.Unmarshal([]byte(dispatches[0]), &got); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{"ref": "refs/heads/main", "inputs": map[string]any{"run_id": "631", "attempt": "2"}}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("the dispatch is %v, want %v", got, want)
	}
}

// An upload the sweep dispatched that does not succeed fails the sweep, which names it; one that
// succeeded is not named.
func TestSweepFailsNamingUploadsItCouldNotBring(t *testing.T) {
	g := newGitHub(t)
	for _, source := range []int64{641, 642} {
		g.source(source, 1, "unexpired", "unexpired")
		g.addUpload(uploadSpec{source: source, attempt: 1, status: "completed", conclusion: "failure", created: time.Now().Add(-time.Hour)})
	}
	g.outcome = func(run, _ string) (int, string) {
		if run == "641" {
			return 2, "failure"
		}
		return 2, "success"
	}
	r := g.sweep()
	r.require(t, 1, "could not bring 1 upload", "cache upload of run 641 attempt 1 (upload run")
	if strings.Contains(r.out[strings.Index(r.out, "could not bring"):], "run 642") {
		t.Errorf("the failure names run 642, whose upload succeeded")
	}
}

// The sweep's log holds its start, and each dispatched upload's dispatch, start and end.
func TestSweepLogsItsStartAndEachWrite(t *testing.T) {
	g := newGitHub(t)
	g.source(651, 1, "unexpired", "unexpired")
	g.addUpload(uploadSpec{source: 651, attempt: 1, status: "completed", conclusion: "timed_out", created: time.Now().Add(-time.Hour)})
	r := g.sweep()
	r.require(t, 0, "sweep started at "+time.Now().UTC().Format("2006-01-02T"), "dispatched the upload of run 651 attempt 1 at ",
		"of run 651 attempt 1 started at ", "of run 651 attempt 1 ended at ")
}

// A source whose attempt has a results artifact and no cache artifact is brought: its failures
// need no cache blob.
func TestSweepRecoversFailuresWithResultsOnly(t *testing.T) {
	g := newGitHub(t)
	g.source(661, 1, "unexpired", "")
	g.addUpload(uploadSpec{source: 661, attempt: 1, status: "completed", conclusion: "failure", created: time.Now().Add(-time.Hour)})
	g.sweep().require(t, 0, "run 661 attempt 1: 1 results artifacts unexpired, 0 expired; 0 cache artifacts unexpired, 0 expired")
	if got := g.dispatched(t); !slices.Equal(got, []string{"661/1"}) {
		t.Errorf("the sweep dispatched %v", got)
	}
}

// The results artifacts' state decides; the cache artifacts' is read apart: an attempt whose cache
// artifacts expired and whose results did not is brought, and one whose results expired is not,
// whatever its cache artifacts.
func TestSweepChecksBothArtifactRetentionStates(t *testing.T) {
	g := newGitHub(t)
	g.source(671, 1, "unexpired", "expired")
	g.source(672, 1, "expired", "unexpired")
	for _, source := range []int64{671, 672} {
		g.addUpload(uploadSpec{source: source, attempt: 1, status: "completed", conclusion: "failure", created: time.Now().Add(-time.Hour)})
	}
	g.sweep().require(t, 0,
		"run 671 attempt 1: 1 results artifacts unexpired, 0 expired; 0 cache artifacts unexpired, 1 expired",
		"run 672 attempt 1: 0 results artifacts unexpired, 1 expired; 1 cache artifacts unexpired, 0 expired",
		"run 672 attempt 1: its results artifacts have expired")
	if got := g.dispatched(t); !slices.Equal(got, []string{"671/1"}) {
		t.Errorf("the sweep dispatched %v, want 671/1 alone", got)
	}
}

// The sweep never dispatches an input the upload refuses whole, so a refusal costs no repeated
// runs: a run GitHub does not have, another workflow's run, a fork's run and an attempt the run
// does not have are each named once and left, and an attempt that has not ended is left for a
// later sweep, though each keeps an unexpired results artifact. None is a failure of the sweep.
func TestSweepNeverDispatchesAnInputTheUploadRefuses(t *testing.T) {
	g := newGitHub(t)
	ago := time.Now().Add(-time.Hour)
	g.sourceRun(691, sourceRun{attempts: 1, fork: true})
	g.sourceRun(692, sourceRun{attempts: 1})
	g.sourceRun(694, sourceRun{attempts: 1, path: ".github/workflows/large-pr-label.yaml"})
	g.sourceRun(695, sourceRun{attempts: 1, open: true})
	g.source(696, 1, "unexpired", "unexpired")
	for _, s := range []struct {
		run     int64
		attempt int
	}{{691, 1}, {692, 3}, {693, 1}, {694, 1}, {695, 1}, {696, 1}} {
		if s.run != 696 {
			g.addMember(s.run, fmt.Sprintf("%sshard-x64-0-%d", github.ResultsPrefix, s.attempt), ago, false)
		}
		g.addUpload(uploadSpec{source: s.run, attempt: s.attempt, status: "completed", conclusion: "failure", created: ago})
		g.addUpload(uploadSpec{source: s.run, attempt: s.attempt, status: "completed", conclusion: "failure", created: ago.Add(time.Minute)})
	}
	r := g.sweep()
	r.require(t, 0, "brought 1 uploads to the bucket")
	if got := g.dispatched(t); !slices.Equal(got, []string{"696/1"}) {
		t.Errorf("the sweep dispatched %v, want 696/1 alone", got)
	}
	for _, line := range []string{
		"run 691 attempt 1: run 691 is a fork's run (head repository a-contributor/legion): never dispatched",
		"run 692 attempt 3: run 692 has no attempt 3: never dispatched",
		"run 693 attempt 1: " + testRepo + " has no run 693: never dispatched",
		"run 694 attempt 1: run 694 is a run of .github/workflows/large-pr-label.yaml, and the upload takes runs of .github/workflows/ci.yaml alone: never dispatched",
		"run 695 attempt 1: attempt 1 of run 695 is in_progress, not completed: left for a later sweep",
	} {
		if n := strings.Count(r.out, line); n != 1 {
			t.Errorf("the sweep's log names %q %d times, want once:\n%s", line, n, r.out)
		}
	}
}

// A failed upload run whose title names no run and attempt, as every one would after a change of
// the upload's run-name the sweep does not read, fails the sweep, named, after the sweep brought
// the uploads it can name.
func TestSweepFailsOnAFailedUploadItCannotIdentify(t *testing.T) {
	g := newGitHub(t)
	ago := time.Now().Add(-time.Hour)
	unnamed := g.addUpload(uploadSpec{title: "cache upload of run 7 attempt one", status: "completed", conclusion: "failure", created: ago})
	r := g.sweep()
	r.require(t, 1, fmt.Sprintf("upload run %d (failure) is titled %q, which names no run and attempt", unnamed, "cache upload of run 7 attempt one"))

	g.source(701, 1, "unexpired", "unexpired")
	g.addUpload(uploadSpec{source: 701, attempt: 1, status: "completed", conclusion: "timed_out", created: ago})
	r = g.sweep()
	r.require(t, 1, "1 failed upload run(s) name no run and attempt", fmt.Sprintf("upload run %d (failure)", unnamed))
	if got := g.dispatched(t); !slices.Equal(got, []string{"701/1"}) {
		t.Errorf("the sweep dispatched %v, want 701/1", got)
	}
}

// The upload workflow's run-name is the title the sweep reads its source from: each expression of
// it, the run's id and its attempt under either event, put in its place, gives source.title(),
// which parseTitle reads back.
func TestTheUploadsRunNameIsTheTitleTheSweepReads(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "..", "..", ".github", "workflows", "cache-upload.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var runName string
	for _, line := range strings.Split(string(data), "\n") {
		if v, ok := strings.CutPrefix(line, "run-name: "); ok {
			runName = v
		}
	}
	exprs := regexp.MustCompile(`\$\{\{([^}]*)\}\}`)
	got := exprs.FindAllStringSubmatch(runName, -1)
	if len(got) != 2 || strings.TrimSpace(got[0][1]) != "github.event.workflow_run.id || inputs.run_id" || strings.TrimSpace(got[1][1]) != "github.event.workflow_run.run_attempt || inputs.attempt" {
		t.Fatalf("cache-upload.yaml's run-name is %q, want the run's id and then its attempt, each of either event", runName)
	}
	want := source{run: 47573041552, attempt: 3}
	values := []string{strconv.FormatInt(want.run, 10), strconv.Itoa(want.attempt)}
	i := 0
	title := exprs.ReplaceAllStringFunc(runName, func(string) string {
		i++
		return values[i-1]
	})
	if title != want.title() {
		t.Errorf("cache-upload.yaml's run-name gives %q, and the sweep reads %q", title, want.title())
	}
	if s, ok := parseTitle(title); !ok || s != want {
		t.Errorf("parseTitle(%q) = %v, %v, want %v", title, s, ok, want)
	}
}
