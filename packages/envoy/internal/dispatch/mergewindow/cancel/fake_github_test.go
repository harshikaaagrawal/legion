package cancel_test

import (
	"cmp"
	"crypto/rsa"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/dispatch/githubapp/githubapptest"
	"github.com/sjawhar/envoy/internal/githubtest"
)

// The cancel App of these tests, its installation on acme/widgets, and the workflow its entry names.
const (
	testRepo         = "acme/widgets"
	testWorkflow     = "ci.yaml"
	testAppID        = 4242
	testClientID     = "Iv1.cancel"
	testInstallation = 88
	// workerHeader names the worker a request came from: each worker's HTTP client sets it, so the
	// fake attributes every request, a token mint among them, to the worker that sent it.
	workerHeader = "X-Test-Worker"
	repoAPI      = "/repos/" + testRepo
	// oversized is the answer a fault gives for a listing page past the client's 1 MiB limit.
	oversized = -1
)

// fakeRun is one run of the fake's workflow. An empty Event is merge_group. ReadStatus, where set,
// is the status the run's read by ID answers while the listings still name Status, as GitHub's
// listing can lag a run that has just been cancelled. ListedFrom, where set, is the fake moment
// before which no listing names the run.
type fakeRun struct {
	ID                  int64
	Event               string
	HeadBranch, HeadSHA string
	Status              string
	CreatedAt           time.Time
	DisplayTitle, Actor string
	ReadStatus          string
	ListedFrom          time.Time
}

func (run *fakeRun) event() string {
	if run.Event == "" {
		return "merge_group"
	}
	return run.Event
}

// request is one request the fake was sent: the fake moment it came at, the worker that sent it,
// its method, path and query, the identity it carried ("jwt" for the cancel App's JWT, "read" or
// "write" for a token of that set), what it asked for (Kind) and the run it named, and the status
// the fake answered.
type request struct {
	At           time.Time
	Worker       string
	Method, Path string
	Query        url.Values
	Auth         string
	Kind         string
	Run          int64
	Status       int
}

func (r request) String() string {
	line := fmt.Sprintf("%s %s %s %s", r.At.Sub(t0), r.Worker, r.Method, r.Path)
	if len(r.Query) > 0 {
		line += "?" + r.Query.Encode()
	}
	return line + fmt.Sprintf(" %s %d", r.Auth, r.Status)
}

// fakeGitHub is a GitHub of one repository, acme/widgets, and one workflow, ci.yaml, for the cancel
// worker's tests. It answers the cancel App's installation lookup, grant read and token mints,
// every run listing (with GitHub's filters, its newest-first order, its ten-run pages, its Link
// and its 1,000-result limit), a run's read, a branch's ref, a compare, and the force-cancel, each
// in the shape testdata holds of GitHub's own answer. It records every request (requests) and
// fails the test on one it does not plan for, on a JWT another App signed, and on a token that is
// not one it minted for the route's permission set.
type fakeGitHub struct {
	t      *testing.T
	clock  *clocktest.Fake
	public *rsa.PublicKey
	server *httptest.Server
	fixtureShapes

	mu sync.Mutex
	// runs are the workflow's runs.
	runs []*fakeRun
	// grant is the installation's grant.
	grant map[string]string
	// refs answers a branch's ref read at a fake moment: its commit, "" for a branch that is gone
	// (404), or "!<status>" for a failed read. A branch it does not name is gone; "main" is at
	// baseSHA unless it names main.
	refs map[string]func(now time.Time) string
	// merged are the heads the base contains, whose compare answers ahead; every other compare
	// answers diverged.
	merged map[string]bool
	// cancels are the statuses the force-cancels of a run answer in order, the last repeated; a run
	// it does not name answers 202.
	cancels map[int64][]int
	// tokenLife, where set, is how long after its mint each token the fake mints lives, in place of
	// GitHub's hour.
	tokenLife time.Duration
	// fault, where set, answers a request with a status of its own (or oversized), given how many
	// times this method and URL were asked; 0 answers it as GitHub would.
	fault func(req request, attempt int) int
	// hold, where set, holds a request it answers true for until the request's own context ends.
	hold func(req request) bool
	// onCancel, where set, runs before a force-cancel is answered.
	onCancel func(run int64)
	tokens   map[string]string
	mints    int
	attempts map[string]int
	requests []*request
	// closing is closed as the test ends, before the server closes, so a request a hold keeps
	// waiting is let go and a failing row does not hang the server's close.
	closing chan struct{}
}

// baseSHA is main's commit wherever a row names no other.
var baseSHA = strings.Repeat("ba5e", 10)

// fixtureShapes are testdata's shapes: listed, read, ref and compared each answer's, and missing
// the 404 of a branch that is gone.
type fixtureShapes struct {
	listed, read, ref, compared map[string]any
	missing                     []byte
}

// testdataShapes reads and decodes testdata's shapes once per test binary: every fake answers with
// a copy of them (shape, readRef, compare), and none changes them.
var testdataShapes = sync.OnceValues(func() (fixtureShapes, error) {
	var shapes fixtureShapes
	var page struct {
		WorkflowRuns []map[string]any `json:"workflow_runs"`
	}
	for name, into := range map[string]any{"runs-page.json": &page, "run.json": &shapes.read, "ref.json": &shapes.ref, "compare.json": &shapes.compared} {
		data, err := os.ReadFile("testdata/" + name)
		if err != nil {
			return fixtureShapes{}, err
		}
		if err := json.Unmarshal(data, into); err != nil {
			return fixtureShapes{}, fmt.Errorf("decode testdata/%s: %w", name, err)
		}
	}
	if len(page.WorkflowRuns) != 1 {
		return fixtureShapes{}, fmt.Errorf("testdata/runs-page.json holds %d runs, want the one run each listed run is shaped as", len(page.WorkflowRuns))
	}
	shapes.listed = page.WorkflowRuns[0]
	var err error
	shapes.missing, err = os.ReadFile("testdata/ref-missing.json")
	return shapes, err
})

func startFakeGitHub(t *testing.T, clock *clocktest.Fake, public *rsa.PublicKey) *fakeGitHub {
	t.Helper()
	shapes, err := testdataShapes()
	if err != nil {
		t.Fatal(err)
	}
	f := &fakeGitHub{
		t: t, clock: clock, public: public, fixtureShapes: shapes,
		grant:    map[string]string{"actions": "write", "contents": "read", "metadata": "read"},
		refs:     map[string]func(time.Time) string{},
		merged:   map[string]bool{},
		cancels:  map[int64][]int{},
		tokens:   map[string]string{},
		attempts: map[string]int{},
		closing:  make(chan struct{}),
	}
	f.server = githubtest.Serve(t, githubtest.Spec{Handle: f.serve})
	t.Cleanup(func() { close(f.closing) })
	return f
}

// add adds runs to the workflow.
func (f *fakeGitHub) add(runs ...*fakeRun) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.runs = append(f.runs, runs...)
}

// change runs change on the fake under its lock.
func (f *fakeGitHub) change(change func(f *fakeGitHub)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	change(f)
}

// sent is every request the fake was sent, in order.
func (f *fakeGitHub) sent() []request {
	f.mu.Lock()
	defer f.mu.Unlock()
	sent := make([]request, len(f.requests))
	for i, r := range f.requests {
		sent[i] = *r
	}
	return sent
}

// of is the requests of kind, in order.
func (f *fakeGitHub) of(kind string) []request {
	var of []request
	for _, r := range f.sent() {
		if r.Kind == kind {
			of = append(of, r)
		}
	}
	return of
}

// posts is the run of every force-cancel the fake was sent, in order.
func (f *fakeGitHub) posts() []int64 {
	var posts []int64
	for _, r := range f.of("cancel") {
		posts = append(posts, r.Run)
	}
	return posts
}

func (f *fakeGitHub) serve(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		f.t.Errorf("read the request body: %v", err)
	}
	req := &request{
		At: f.clock.Now(), Worker: r.Header.Get(workerHeader), Method: r.Method, Path: r.URL.Path, Query: r.URL.Query(),
	}
	req.Kind, req.Run = kindOf(r)
	f.mu.Lock()
	req.Auth = f.authLocked(r)
	key := r.Method + " " + r.URL.RequestURI()
	f.attempts[key]++
	attempt := f.attempts[key]
	f.requests = append(f.requests, req)
	fault, hold, onCancel := f.fault, f.hold, f.onCancel
	f.mu.Unlock()
	f.checkAuth(*req)
	answer := 0
	if fault != nil {
		answer = fault(*req, attempt)
	}
	if hold != nil && hold(*req) {
		select {
		case <-r.Context().Done():
		case <-f.closing:
		}
		return
	}
	f.setRateHeaders(w)
	switch {
	case answer > 0:
		w.WriteHeader(answer)
		fmt.Fprintf(w, `{"message":"fault %d"}`, answer)
		f.setStatus(req, answer)
		return
	case req.Kind == "installation" || req.Kind == "grant":
		f.mu.Lock()
		grant := maps.Clone(f.grant)
		f.mu.Unlock()
		f.write(w, req, http.StatusOK, map[string]any{"id": testInstallation, "permissions": grant})
	case req.Kind == "mint":
		f.mint(w, req, body)
	case req.Kind == "list":
		f.list(w, req, answer == oversized)
	case req.Kind == "run":
		f.readRun(w, req)
	case req.Kind == "ref":
		f.readRef(w, req)
	case req.Kind == "compare":
		f.compare(w, req)
	case req.Kind == "cancel":
		if onCancel != nil {
			onCancel(req.Run)
		}
		f.forceCancel(w, req)
	default:
		githubtest.Unexpected(f.t, w, r)
		f.setStatus(req, http.StatusNotFound)
	}
}

// kindOf is what r asks for, and the run its path names.
func kindOf(r *http.Request) (string, int64) {
	path, get, post := r.URL.Path, r.Method == http.MethodGet, r.Method == http.MethodPost
	installation := "/app/installations/" + strconv.Itoa(testInstallation)
	switch {
	case post && path == installation+"/access_tokens":
		return "mint", 0
	case get && path == repoAPI+"/installation":
		return "installation", 0
	case get && path == installation:
		return "grant", 0
	case get && path == repoAPI+"/actions/workflows/"+testWorkflow+"/runs":
		return "list", 0
	case get && strings.HasPrefix(path, repoAPI+"/git/ref/heads/"):
		return "ref", 0
	case get && strings.HasPrefix(path, repoAPI+"/compare/"):
		return "compare", 0
	case strings.HasPrefix(path, repoAPI+"/actions/runs/"):
		id, suffix, _ := strings.Cut(strings.TrimPrefix(path, repoAPI+"/actions/runs/"), "/")
		run, err := strconv.ParseInt(id, 10, 64)
		switch {
		case err != nil:
		case get && suffix == "":
			return "run", run
		case post && suffix == "force-cancel":
			return "cancel", run
		}
	}
	return "unexpected", 0
}

// authLocked is the identity r carried: "jwt" for a JWT the cancel App's key signed, the set of a
// token the fake minted, or what it was otherwise.
func (f *fakeGitHub) authLocked(r *http.Request) string {
	bearer, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	switch {
	case !ok:
		return "none"
	case strings.Count(bearer, ".") == 2:
		issuer, verified := githubapptest.JWTIssuer(bearer, f.public)
		switch {
		case !verified:
			return "a JWT the cancel App's key did not sign"
		case issuer != testClientID:
			return "jwt of " + issuer
		}
		return "jwt"
	case f.tokens[bearer] != "":
		return f.tokens[bearer]
	}
	return "an unminted token"
}

// checkAuth fails the test on a request whose identity is not the one its route takes: the cancel
// App's JWT for its installation and its mints, a read token for every read, and the write token
// for the force-cancel alone.
func (f *fakeGitHub) checkAuth(req request) {
	want := map[string]string{
		"installation": "jwt", "grant": "jwt", "mint": "jwt",
		"list": "read", "run": "read", "ref": "read", "compare": "read", "cancel": "write",
	}[req.Kind]
	if want != "" && req.Auth != want {
		f.t.Errorf("%s carried %s, want %s", req, req.Auth, want)
	}
}

func (f *fakeGitHub) setStatus(req *request, status int) {
	f.mu.Lock()
	req.Status = status
	f.mu.Unlock()
}

// setRateHeaders writes the rate-limit headers GitHub answers each request with, the count used
// growing with each request.
func (f *fakeGitHub) setRateHeaders(w http.ResponseWriter) {
	f.mu.Lock()
	used := len(f.requests)
	f.mu.Unlock()
	w.Header().Set("X-RateLimit-Limit", "15000")
	w.Header().Set("X-RateLimit-Remaining", strconv.Itoa(15000-used))
	w.Header().Set("X-RateLimit-Used", strconv.Itoa(used))
	w.Header().Set("X-RateLimit-Reset", "1796530932")
	w.Header().Set("X-RateLimit-Resource", "core")
}

func (f *fakeGitHub) write(w http.ResponseWriter, req *request, status int, body any) {
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(body); err != nil {
		f.t.Errorf("encode the answer to %s: %v", req, err)
	}
	f.setStatus(req, status)
}

// mint answers a token mint: a token of one repository, acme/widgets, named for the worker, its
// set and the mint's number, after the body asks for exactly the read set or the write set.
func (f *fakeGitHub) mint(w http.ResponseWriter, req *request, body []byte) {
	var mint struct {
		Repositories []string          `json:"repositories"`
		Permissions  map[string]string `json:"permissions"`
	}
	if err := json.Unmarshal(body, &mint); err != nil {
		f.t.Errorf("decode the mint body %s: %v", body, err)
	}
	set := ""
	switch {
	case maps.Equal(mint.Permissions, map[string]string{"actions": "read", "contents": "read"}):
		set = "read"
	case maps.Equal(mint.Permissions, map[string]string{"actions": "write"}):
		set = "write"
	}
	if set == "" || !slices.Equal(mint.Repositories, []string{"widgets"}) {
		f.t.Errorf("a mint asked for %s, want widgets alone with the read set or the write set", body)
	}
	f.mu.Lock()
	f.mints++
	token := fmt.Sprintf("ghs_%s_%s_%d", req.Worker, set, f.mints)
	f.tokens[token] = set
	life := cmp.Or(f.tokenLife, time.Hour)
	f.mu.Unlock()
	permissions := maps.Clone(mint.Permissions)
	permissions["metadata"] = "read"
	f.write(w, req, http.StatusCreated, map[string]any{
		"token": token, "expires_at": time.Now().Add(life).UTC(), "permissions": permissions,
		"repository_selection": "selected", "repositories": []map[string]any{{"id": 11, "full_name": testRepo}},
	})
}

// list answers a run listing as GitHub does: the runs of its event, status, branch and head
// created in its window, newest first, ten to a page, no page past the thousandth run, a Link to
// the next page and the last under /repositories/{id}/, and total_count all of them.
func (f *fakeGitHub) list(w http.ResponseWriter, req *request, tooLarge bool) {
	q := req.Query
	since, until, ok := strings.Cut(q.Get("created"), "..")
	from, err1 := time.Parse(time.RFC3339, since)
	to, err2 := time.Parse(time.RFC3339, until)
	perPage, err3 := strconv.Atoi(q.Get("per_page"))
	page, err4 := strconv.Atoi(q.Get("page"))
	if !ok || err1 != nil || err2 != nil || err3 != nil || err4 != nil || perPage != 10 || page < 1 || q.Get("event") == "" {
		f.t.Errorf("%s: a listing names its event, its creation window, ten runs a page and its page", req)
	}
	f.mu.Lock()
	var matched []*fakeRun
	for _, run := range f.runs {
		created := run.CreatedAt.Truncate(time.Second)
		if run.event() != q.Get("event") || q.Has("status") && run.Status != q.Get("status") ||
			q.Has("branch") && run.HeadBranch != q.Get("branch") || q.Has("head_sha") && run.HeadSHA != q.Get("head_sha") ||
			created.Before(from) || created.After(to) || req.At.Before(run.ListedFrom) {
			continue
		}
		matched = append(matched, run)
	}
	f.mu.Unlock()
	slices.SortStableFunc(matched, func(a, b *fakeRun) int {
		if c := b.CreatedAt.Compare(a.CreatedAt); c != 0 {
			return c
		}
		return int(b.ID - a.ID)
	})
	served := min(len(matched), 1000)
	start, end := min((page-1)*perPage, served), min(page*perPage, served)
	runs := make([]map[string]any, 0, end-start)
	for _, run := range matched[start:end] {
		shaped := f.shape(f.listed, run, run.Status)
		if tooLarge {
			// Each run's message long enough that the page passes the client's 1 MiB limit,
			// whatever number of runs it holds.
			shaped["head_commit"].(map[string]any)["message"] = strings.Repeat("x", (1<<20)/max(1, end-start)+1)
		}
		runs = append(runs, shaped)
	}
	if end < served {
		link := func(page int) string {
			next := maps.Clone(q)
			next.Set("page", strconv.Itoa(page))
			return "<" + f.server.URL + "/repositories/11/actions/workflows/" + testWorkflow + "/runs?" + next.Encode() + ">"
		}
		w.Header().Set("Link", link(page+1)+`; rel="next", `+link((served+perPage-1)/perPage)+`; rel="last"`)
	}
	f.write(w, req, http.StatusOK, map[string]any{"total_count": len(matched), "workflow_runs": runs})
}

// shape is run in template's shape, at status.
func (f *fakeGitHub) shape(template map[string]any, run *fakeRun, status string) map[string]any {
	var shaped map[string]any
	data, _ := json.Marshal(template)
	_ = json.Unmarshal(data, &shaped)
	created := run.CreatedAt.UTC().Format(time.RFC3339)
	title, actor := run.DisplayTitle, run.Actor
	if title == "" {
		title = "CI"
	}
	if actor == "" {
		actor = "acme-queue[bot]"
	}
	var conclusion any
	if status == "completed" {
		conclusion = "cancelled"
	}
	maps.Copy(shaped, map[string]any{
		"id": run.ID, "head_branch": run.HeadBranch, "head_sha": run.HeadSHA, "event": run.event(), "status": status,
		"conclusion": conclusion, "display_title": title, "created_at": created, "updated_at": created, "run_started_at": created,
		"url":      "https://api.github.com/repos/acme/widgets/actions/runs/" + strconv.FormatInt(run.ID, 10),
		"html_url": "https://github.com/acme/widgets/actions/runs/" + strconv.FormatInt(run.ID, 10),
	})
	shaped["actor"].(map[string]any)["login"] = actor
	shaped["head_commit"].(map[string]any)["id"] = run.HeadSHA
	return shaped
}

func (f *fakeGitHub) readRun(w http.ResponseWriter, req *request) {
	f.mu.Lock()
	var found *fakeRun
	for _, run := range f.runs {
		if run.ID == req.Run {
			found = run
		}
	}
	f.mu.Unlock()
	if found == nil {
		f.write(w, req, http.StatusNotFound, map[string]any{"message": "Not Found"})
		return
	}
	status := cmp.Or(found.ReadStatus, found.Status)
	f.write(w, req, http.StatusOK, f.shape(f.read, found, status))
}

func (f *fakeGitHub) readRef(w http.ResponseWriter, req *request) {
	branch := strings.TrimPrefix(req.Path, repoAPI+"/git/ref/heads/")
	f.mu.Lock()
	answer, named := f.refs[branch]
	f.mu.Unlock()
	sha := ""
	switch {
	case named:
		sha = answer(req.At)
	case branch == "main":
		sha = baseSHA
	}
	switch {
	case strings.HasPrefix(sha, "!"):
		status, _ := strconv.Atoi(sha[1:])
		w.WriteHeader(status)
		fmt.Fprint(w, `{"message":"Server Error"}`)
		f.setStatus(req, status)
	case sha == "":
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write(f.missing)
		f.setStatus(req, http.StatusNotFound)
	default:
		var shaped map[string]any
		data, _ := json.Marshal(f.ref)
		_ = json.Unmarshal(data, &shaped)
		shaped["ref"] = "refs/heads/" + branch
		shaped["url"] = "https://api.github.com/repos/acme/widgets/git/refs/heads/" + branch
		object := shaped["object"].(map[string]any)
		object["sha"] = sha
		object["url"] = "https://api.github.com/repos/acme/widgets/git/commits/" + sha
		f.write(w, req, http.StatusOK, shaped)
	}
}

// compare answers the compare of a head with a base: ahead where the base contains the head, and
// diverged otherwise.
func (f *fakeGitHub) compare(w http.ResponseWriter, req *request) {
	head, base, ok := strings.Cut(strings.TrimPrefix(req.Path, repoAPI+"/compare/"), "...")
	if !ok {
		f.t.Errorf("%s compares no head with a base", req)
	}
	f.mu.Lock()
	merged := f.merged[head]
	f.mu.Unlock()
	var shaped map[string]any
	data, _ := json.Marshal(f.compared)
	_ = json.Unmarshal(data, &shaped)
	shaped["url"] = "https://api.github.com/repos/acme/widgets/compare/" + head + "..." + base
	shaped["base_commit"].(map[string]any)["sha"] = head
	shaped["merge_base_commit"].(map[string]any)["sha"] = head
	if merged {
		maps.Copy(shaped, map[string]any{"status": "ahead", "ahead_by": 3, "behind_by": 0})
	} else {
		maps.Copy(shaped, map[string]any{"status": "diverged", "ahead_by": 2, "behind_by": 5})
	}
	f.write(w, req, http.StatusOK, shaped)
}

// forceCancel answers a force-cancel with the run's next status: 202 with no body, or 409 as
// GitHub answers it for a completed run.
func (f *fakeGitHub) forceCancel(w http.ResponseWriter, req *request) {
	f.mu.Lock()
	statuses := f.cancels[req.Run]
	status := http.StatusAccepted
	if len(statuses) > 0 {
		status = statuses[0]
		if len(statuses) > 1 {
			f.cancels[req.Run] = statuses[1:]
		}
	}
	f.mu.Unlock()
	switch status {
	case http.StatusAccepted:
		w.WriteHeader(status)
		f.setStatus(req, status)
	case http.StatusConflict:
		f.write(w, req, status, map[string]any{"message": "Cannot cancel a workflow run that is completed."})
	default:
		f.write(w, req, status, map[string]any{"message": "Server Error"})
	}
}
