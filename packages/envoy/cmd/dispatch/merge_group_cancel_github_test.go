package main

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
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/githubapp/githubapptest"
	"github.com/sjawhar/envoy/internal/githubtest"
)

// groupCancelApp is one GitHub App of the fake: its name in the fake's record, the client ID its
// JWT names, its numeric ID, its installation on the repository, what that installation grants and
// the public half of the key the App signs with.
type groupCancelApp struct {
	name         string
	clientID     string
	id           int64
	installation int64
	grant        map[string]string
	key          *rsa.PublicKey
}

// groupCancelRun is one run of the fake's workflow. An empty Event is merge_group.
type groupCancelRun struct {
	ID           int64
	Event        string
	Branch, Head string
	Status       string
	Created      time.Time
	Title, Actor string
}

func (run groupCancelRun) event() string { return cmp.Or(run.Event, "merge_group") }

// shape is the run as GitHub's run listing writes one, limited to the fields a reader of it takes.
func (run groupCancelRun) shape() map[string]any {
	created := run.Created.UTC().Format(time.RFC3339)
	return map[string]any{
		"id": run.ID, "name": "CI", "workflow_id": 61, "path": ".github/workflows/" + groupCancelWorkflow,
		"head_branch": run.Branch, "head_sha": run.Head, "event": run.event(), "status": run.Status, "conclusion": nil,
		"display_title": cmp.Or(run.Title, "CI"), "created_at": created, "updated_at": created, "run_started_at": created,
		"actor":    map[string]any{"login": cmp.Or(run.Actor, "github-merge-queue[bot]")},
		"html_url": "https://github.com/" + groupCancelRepo + "/actions/runs/" + strconv.FormatInt(run.ID, 10),
	}
}

// groupCancelToken is a token the fake minted: the App it was minted for, on that App's
// installation, and its permission set ("read" or "write" for the cancel App's two sets, "primary"
// for a token of the primary App).
type groupCancelToken struct {
	app *groupCancelApp
	set string
}

// groupCancelRequest is one request the fake was sent: when, by which process, its method, path
// (less the process's prefix) and query, the App it went as (primary, cancel or none), how
// (app_jwt or installation_token), the installation (the token's, or the one an App route names,
// 0 for none), the token's permission set, what it asked for (Kind), the run its path names, the
// status the fake answered and the X-RateLimit-Remaining it answered with.
type groupCancelRequest struct {
	At           time.Time
	Process      string
	Method, Path string
	Query        url.Values
	App, Auth    string
	Installation int64
	Set          string
	Kind         string
	Run          int64
	Status       int
	Remaining    int64
}

func (r groupCancelRequest) String() string {
	line := fmt.Sprintf("%s %s %s %s", r.At.Format("15:04:05.000"), r.Process, r.Method, r.Path)
	if len(r.Query) > 0 {
		line += "?" + r.Query.Encode()
	}
	return line + fmt.Sprintf(" (%s %s %d %s) %d", r.App, r.Auth, r.Installation, r.Set, r.Status)
}

// branch is the branch a ref read names.
func (r groupCancelRequest) branch() string {
	return strings.TrimPrefix(r.Path, groupCancelRepoPath+"/git/ref/heads/")
}

// groupCancelGitHub is the loopback GitHub both processes ask, as both Apps. It answers each App's
// installation lookup, grant read and token mints by the key that signed the App's JWT, the run
// listing with GitHub's filters, its newest-first order and its pages, a run's read, the ref reads
// of the base branches (every queue branch reads as gone, as a destroyed group's branch is once
// GitHub has deleted it), a compare (diverged, so no head is merged), the force-cancel (202), the
// primary App's identity, its installations (none) and its webhook's deliveries (none), and 404
// to anything else. It answers every request with the rate headers GitHub sends, and records it.
// It answers the lookup of B's run groupCancelLookupLatency late and every other request at once.
type groupCancelGitHub struct {
	t      *testing.T
	server *httptest.Server
	apps   []*groupCancelApp
	// reset is the X-RateLimit-Reset every answer names, an hour past the fake's start.
	reset int64

	mu       sync.Mutex
	runs     []groupCancelRun
	tokens   map[string]groupCancelToken
	requests []groupCancelRequest
}

func startGroupCancelGitHub(t *testing.T, primary, cancel *rsa.PublicKey) *groupCancelGitHub {
	t.Helper()
	g := &groupCancelGitHub{
		t: t,
		apps: []*groupCancelApp{
			{name: "primary", clientID: groupCancelPrimaryClientID, id: groupCancelPrimaryAppID, installation: groupCancelPrimaryInstallation, key: primary,
				grant: map[string]string{"actions": "read", "checks": "read", "contents": "read", "pull_requests": "read", "metadata": "read"}},
			{name: "cancel", clientID: groupCancelAppClientID, id: groupCancelAppID, installation: groupCancelAppInstallation, key: cancel,
				grant: map[string]string{"actions": "write", "contents": "read", "metadata": "read"}},
		},
		reset:  time.Now().Add(time.Hour).Unix(),
		runs:   groupCancelRuns(time.Now()),
		tokens: map[string]groupCancelToken{},
	}
	g.server = githubtest.Serve(t, githubtest.Spec{Handle: g.serve})
	return g
}

// add adds runs to the workflow.
func (g *groupCancelGitHub) add(runs ...groupCancelRun) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.runs = append(g.runs, runs...)
}

// sent is every request the fake was sent, in order.
func (g *groupCancelGitHub) sent() []groupCancelRequest {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.requests)
}

// where is every request keep holds, in order.
func (g *groupCancelGitHub) where(keep func(groupCancelRequest) bool) []groupCancelRequest {
	var kept []groupCancelRequest
	for _, r := range g.sent() {
		if keep(r) {
			kept = append(kept, r)
		}
	}
	return kept
}

func (g *groupCancelGitHub) serve(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		g.t.Errorf("read the body of %s %s: %v", r.Method, r.URL.Path, err)
	}
	req := groupCancelRequest{At: time.Now(), Method: r.Method, Path: r.URL.Path, Query: r.URL.Query(), App: "none", Auth: "none"}
	if name, rest, ok := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/"); ok && slices.Contains(groupCancelProcesses, name) {
		req.Process, req.Path = name, "/"+rest
	}
	var named int64
	req.Kind, named = groupCancelKind(req.Method, req.Path)
	bearer, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	app := g.signer(bearer)
	g.mu.Lock()
	token, minted := g.tokens[bearer]
	switch {
	case app != nil:
		req.App, req.Auth = app.name, "app_jwt"
		if req.Kind == "grant" || req.Kind == "mint" {
			req.Installation = named
		}
	case minted:
		req.App, req.Auth, req.Installation, req.Set = token.app.name, "installation_token", token.app.installation, token.set
	}
	if req.Kind == "run" || req.Kind == "cancel" {
		req.Run = named
	}
	req.Remaining = groupCancelRateLimit - int64(len(g.requests)) - 1
	g.requests = append(g.requests, req)
	index := len(g.requests) - 1
	g.mu.Unlock()

	header := w.Header()
	header.Set("X-RateLimit-Limit", strconv.Itoa(groupCancelRateLimit))
	header.Set("X-RateLimit-Remaining", strconv.FormatInt(req.Remaining, 10))
	header.Set("X-RateLimit-Used", strconv.FormatInt(groupCancelRateLimit-req.Remaining, 10))
	header.Set("X-RateLimit-Reset", strconv.FormatInt(g.reset, 10))
	header.Set("X-RateLimit-Resource", "core")
	if req.Kind == "list" && req.Query.Get("branch") == groupB.branch() {
		select {
		case <-time.After(groupCancelLookupLatency):
		case <-r.Context().Done():
		}
	}
	status, answer := g.answer(req, app, body)
	g.mu.Lock()
	g.requests[index].Status = status
	g.mu.Unlock()
	w.WriteHeader(status)
	if answer != nil {
		if err := json.NewEncoder(w).Encode(answer); err != nil {
			g.t.Errorf("encode the answer to %s: %v", req, err)
		}
	}
}

// groupCancelKind is what a request of method to path asks for, and the installation or run its
// path names.
func groupCancelKind(method, path string) (string, int64) {
	get, post := method == http.MethodGet, method == http.MethodPost
	switch {
	case get && path == "/app":
		return "app", 0
	case get && path == "/app/installations":
		return "installations", 0
	case get && path == "/app/hook/deliveries":
		return "sweep", 0
	case get && path == groupCancelRepoPath+"/installation":
		return "installation", 0
	case get && path == groupCancelRepoPath+"/actions/workflows/"+groupCancelWorkflow+"/runs":
		return "list", 0
	case get && strings.HasPrefix(path, groupCancelRepoPath+"/git/ref/heads/"):
		return "ref", 0
	case get && strings.HasPrefix(path, groupCancelRepoPath+"/compare/"):
		return "compare", 0
	}
	if rest, ok := strings.CutPrefix(path, "/app/installations/"); ok {
		id, suffix, _ := strings.Cut(rest, "/")
		if n, err := strconv.ParseInt(id, 10, 64); err == nil {
			switch {
			case get && suffix == "":
				return "grant", n
			case post && suffix == "access_tokens":
				return "mint", n
			}
		}
	}
	if rest, ok := strings.CutPrefix(path, groupCancelRepoPath+"/actions/runs/"); ok {
		id, suffix, _ := strings.Cut(rest, "/")
		if n, err := strconv.ParseInt(id, 10, 64); err == nil {
			switch {
			case get && suffix == "":
				return "run", n
			case post && suffix == "force-cancel":
				return "cancel", n
			}
		}
	}
	return "other", 0
}

// signer is the App whose key signed bearer, an App JWT naming that App's client ID, or nil.
func (g *groupCancelGitHub) signer(bearer string) *groupCancelApp {
	for _, app := range g.apps {
		if issuer, ok := githubapptest.JWTIssuer(bearer, app.key); ok && issuer == app.clientID {
			return app
		}
	}
	return nil
}

// answer is the status and the JSON body the fake answers req with, app being the App whose JWT
// it carried.
func (g *groupCancelGitHub) answer(req groupCancelRequest, app *groupCancelApp, body []byte) (int, any) {
	notFound := map[string]any{"message": "Not Found", "documentation_url": "https://docs.github.com/rest"}
	switch req.Kind {
	case "app", "installations", "sweep", "installation", "grant", "mint":
		if app == nil {
			return http.StatusUnauthorized, map[string]any{"message": "A JSON web token could not be decoded"}
		}
	case "list", "run", "ref", "compare", "cancel":
		if req.Auth != "installation_token" {
			return http.StatusUnauthorized, map[string]any{"message": "Bad credentials"}
		}
	}
	installation := func() map[string]any {
		return map[string]any{"id": app.installation, "app_id": app.id, "app_slug": app.name, "account": map[string]any{"login": groupCancelOwner},
			"permissions": app.grant}
	}
	switch req.Kind {
	case "app":
		return http.StatusOK, map[string]any{"id": app.id, "slug": app.name, "name": app.name}
	case "installations", "sweep":
		return http.StatusOK, []any{}
	case "installation":
		return http.StatusOK, installation()
	case "grant":
		if req.Installation != app.installation {
			return http.StatusNotFound, notFound
		}
		return http.StatusOK, installation()
	case "mint":
		if req.Installation != app.installation {
			return http.StatusNotFound, notFound
		}
		return g.mint(req, app, body)
	case "list":
		return g.list(req)
	case "run", "cancel":
		g.mu.Lock()
		found := slices.IndexFunc(g.runs, func(run groupCancelRun) bool { return run.ID == req.Run })
		var run groupCancelRun
		if found >= 0 {
			run = g.runs[found]
		}
		g.mu.Unlock()
		switch {
		case found < 0:
			return http.StatusNotFound, notFound
		case req.Kind == "cancel":
			return http.StatusAccepted, nil
		}
		return http.StatusOK, run.shape()
	case "ref":
		branch := req.branch()
		sha := map[string]string{"main": groupCancelMainSHA, "release": groupCancelReleaseSHA}[branch]
		if sha == "" {
			return http.StatusNotFound, map[string]any{"message": "Not Found", "documentation_url": "https://docs.github.com/rest/git/refs#get-a-reference", "status": "404"}
		}
		return http.StatusOK, map[string]any{
			"ref": "refs/heads/" + branch, "node_id": "REF_" + branch,
			"url":    "https://api.github.com" + groupCancelRepoPath + "/git/refs/heads/" + branch,
			"object": map[string]any{"sha": sha, "type": "commit", "url": "https://api.github.com" + groupCancelRepoPath + "/git/commits/" + sha},
		}
	case "compare":
		return http.StatusOK, map[string]any{"status": "diverged", "ahead_by": 2, "behind_by": 5, "total_commits": 2}
	}
	return http.StatusNotFound, notFound
}

// mint answers a token mint of app's installation: the cancel App's must ask for exactly the read set
// (Actions read, Contents read) or the write set (Actions write) of the repository alone, by its
// name; the primary App's is answered with what it asked for, or its whole grant where it asked for
// nothing. GitHub adds metadata: read to every token.
func (g *groupCancelGitHub) mint(req groupCancelRequest, app *groupCancelApp, body []byte) (int, any) {
	var asked struct {
		Repositories  []string          `json:"repositories"`
		RepositoryIDs []int64           `json:"repository_ids"`
		Permissions   map[string]string `json:"permissions"`
	}
	if err := json.Unmarshal(body, &asked); err != nil {
		g.t.Errorf("decode the body of %s: %v", req, err)
		return http.StatusUnprocessableEntity, map[string]any{"message": "Problems parsing JSON"}
	}
	set := "primary"
	if app.name == "cancel" {
		switch {
		case maps.Equal(asked.Permissions, map[string]string{"actions": "read", "contents": "read"}):
			set = "read"
		case maps.Equal(asked.Permissions, map[string]string{"actions": "write"}):
			set = "write"
		default:
			set = ""
		}
		if set == "" || !slices.Equal(asked.Repositories, []string{groupCancelName}) || len(asked.RepositoryIDs) != 0 {
			g.t.Errorf("%s asked for %s; the cancel App mints the read set or the write set of %s alone, by its name", req, body, groupCancelName)
			return http.StatusUnprocessableEntity, map[string]any{"message": "Validation Failed"}
		}
	}
	permissions := maps.Clone(asked.Permissions)
	if len(permissions) == 0 {
		permissions = maps.Clone(app.grant)
	}
	permissions["metadata"] = "read"
	g.mu.Lock()
	token := fmt.Sprintf("ghs_%s_%s_%d", app.name, set, len(g.tokens)+1)
	g.tokens[token] = groupCancelToken{app: app, set: set}
	g.mu.Unlock()
	answer := map[string]any{"token": token, "expires_at": time.Now().Add(time.Hour).UTC().Format(time.RFC3339),
		"permissions": permissions, "repository_selection": "all"}
	if len(asked.Repositories) > 0 || len(asked.RepositoryIDs) > 0 {
		answer["repository_selection"] = "selected"
		answer["repositories"] = []map[string]any{{"id": groupCancelRepoID, "full_name": groupCancelRepo}}
	}
	return http.StatusCreated, answer
}

// list answers a run listing as GitHub does: the runs of its event, and its status, branch and head
// where it names them, created in its window, newest first, a page of its page size, and
// total_count all of them.
func (g *groupCancelGitHub) list(req groupCancelRequest) (int, any) {
	q := req.Query
	since, until, ok := strings.Cut(q.Get("created"), "..")
	from, fromErr := time.Parse(time.RFC3339, since)
	to, toErr := time.Parse(time.RFC3339, until)
	perPage, perPageErr := strconv.Atoi(q.Get("per_page"))
	page, pageErr := strconv.Atoi(q.Get("page"))
	if !ok || fromErr != nil || toErr != nil || perPageErr != nil || pageErr != nil || perPage < 1 || page < 1 || q.Get("event") == "" {
		g.t.Errorf("%s: a listing names its event, its creation window, its page size and its page", req)
		return http.StatusUnprocessableEntity, map[string]any{"message": "Validation Failed"}
	}
	g.mu.Lock()
	var matched []groupCancelRun
	for _, run := range g.runs {
		created := run.Created.Truncate(time.Second)
		if run.event() != q.Get("event") || q.Has("status") && run.Status != q.Get("status") ||
			q.Has("branch") && run.Branch != q.Get("branch") || q.Has("head_sha") && run.Head != q.Get("head_sha") ||
			created.Before(from) || created.After(to) {
			continue
		}
		matched = append(matched, run)
	}
	g.mu.Unlock()
	slices.SortFunc(matched, func(a, b groupCancelRun) int {
		return cmp.Or(b.Created.Compare(a.Created), cmp.Compare(b.ID, a.ID))
	})
	start, end := min((page-1)*perPage, len(matched)), min(page*perPage, len(matched))
	runs := make([]map[string]any, 0, end-start)
	for _, run := range matched[start:end] {
		runs = append(runs, run.shape())
	}
	return http.StatusOK, map[string]any{"total_count": len(matched), "workflow_runs": runs}
}
