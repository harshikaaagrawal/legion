package cireconcile

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/dispatch/auth"
	"github.com/sjawhar/envoy/internal/dispatch/githubapp"
	"github.com/sjawhar/envoy/internal/dispatch/githubapp/githubapptest"
	"github.com/sjawhar/envoy/internal/githubtest"
)

// fakeGitHub is an httptest stand-in for the GitHub App and REST APIs a read of a head calls,
// built on the shape of delivery's own newFakeGitHub: it mounts the installation lookup and the
// token mint, and over them the three reads this package makes of a commit -- its check runs,
// check suites and commit statuses -- each paged as GitHub pages them, each answered with an ETag
// of its own, and each recorded with the route it was answered by.
//
// Its ETag is a digest of the body the URL (path and query together) would answer with, so the
// ETag of a URL changes exactly when a test changes what that URL answers, and a request whose
// If-None-Match matches is answered 304 with no body, as GitHub answers one.
//
// Every field is held under mu, so two passes may run against one stand-in.
type fakeGitHub struct {
	t   *testing.T
	mux *http.ServeMux

	mu        sync.Mutex
	installID int64
	mints     int
	// repos answers GET /repos/{owner}/{repo}, keyed by the owner/repo the request names, which
	// is not always the full_name the answer gives: a repository read under a name it has been
	// renamed from answers with the name GitHub gives it now.
	repos map[string]fakeRepository
	// runs, suites and statuses are keyed by "owner/repo@sha".
	runs     map[string][]object
	suites   map[string][]object
	statuses map[string][]object
	// granted is the App installation's grant, which the installation lookup answers, as GitHub
	// answers it beside the installation's id. A mint that asks for a permission beyond it is
	// refused, and a token holds what its mint asked for, or the whole grant where the mint names
	// no permission, as GitHub mints one. minted is what each token the stand-in has minted holds:
	// a read of commit statuses with a token that holds no Commit statuses is refused, as GitHub
	// refuses it. refusedStatuses is the commits whose statuses are refused whatever the token
	// holds, which is a grant of Commit statuses taken away while a token minted with it lives.
	granted         map[string]string
	minted          map[string]map[string]string
	refusedStatuses map[string]struct{}
	// etags is the ETag the stand-in last answered each URL with, so a test can read one.
	etags map[string]string
	// requests is every request the stand-in received, oldest first.
	requests []fakeRequest
	// limitEverything answers every request as GitHub's rate limit; limitOnce answers that many
	// more requests to one path so, and no others.
	limitEverything bool
	limitOnce       map[string]int
	// failOnce answers that many more requests to one path with GitHub's 502, which is no rate
	// limit and no answer about anything: GitHub's own trouble (failNext).
	failOnce map[string]int
	// stalls is the paths whose answer is held back until the request ends, which is how a test
	// makes GitHub slower than the pass's own bound (stall).
	stalls map[string]struct{}
	// stalled is called as the stand-in begins holding an answer back (stall), which is the
	// moment a test that ends the pass's bound itself ends it (boundEndsAtTheStall). Nil calls
	// nothing, and the answer waits for its caller's end.
	stalled func()
	// clock is the moment every reset the stand-in answers is stamped from (X-RateLimit-Reset),
	// and the clock its client reads a limit's wait against (client), so the wait a client reads
	// is exactly the one the stand-in names. It stands at harnessStart and no test moves it.
	clock *clocktest.Fake
	// answerCodes is the status one path is answered with in place of its route's answer, which
	// is how a test makes GitHub give up on or refuse that one read (answerStatus).
	answerCodes map[string]int
	// countable makes every answer a route gives name GitHub's core counter and its reset, as
	// GitHub's own answers do, so a client's rate counter counts the call (githubrate.Counter).
	countable bool
	// suspended is the App's other installations GitHub mints no token for, as it refuses one for
	// a suspended installation: each id, as its path names it, and the account it is on
	// (suspendInstallation). The installation list names each after the stand-in's own one.
	suspended map[string]string
}

// fakeRepository is what GET /repos/{owner}/{repo} answers: the name GitHub itself gives the
// repository and its id. unreadable answers that read 404 instead, while the installation
// lookup still answers for the repository: GitHub showing the App a repository it then does not
// answer for.
type fakeRepository struct {
	fullName   string
	id         int64
	unreadable bool
}

// fakePull is one pull request's head a test seeds: its number and its head commit.
type fakePull struct {
	number int64
	sha    string
}

// fakeRequest is one request the stand-in received: the URL is the path and query together, as
// an ETag is held by, and route is the pattern of the stand-in's own mux that answered it.
type fakeRequest struct {
	method      string
	url         string
	route       string
	ifNoneMatch string
}

// The routes of the stand-in's mux, which a test counts requests by (fakeGitHub.byRoute).
const (
	installationRoute = "GET /repos/{owner}/{repo}/installation"
	tokenRoute        = "POST /app/installations/{id}/access_tokens"
	repositoryRoute   = "GET /repos/{owner}/{repo}"
	checkRunsRoute    = "GET /repos/{owner}/{repo}/commits/{sha}/check-runs"
	checkSuitesRoute  = "GET /repos/{owner}/{repo}/commits/{sha}/check-suites"
	statusRoute       = "GET /repos/{owner}/{repo}/commits/{sha}/status"
)

func newFakeGitHub(t *testing.T) *fakeGitHub {
	t.Helper()
	f := &fakeGitHub{
		t:         t,
		mux:       http.NewServeMux(),
		installID: 1,
		clock:     clocktest.New(harnessStart),
		repos:     map[string]fakeRepository{},
		runs:      map[string][]object{},
		suites:    map[string][]object{},
		statuses:  map[string][]object{},
		// The installation's grant, with metadata, which GitHub grants every installation: no
		// Commit statuses, so a pass reads no status unless a test grants it (setGrant).
		granted:         map[string]string{"checks": "read", "contents": "read", "metadata": "read", "pull_requests": "read"},
		minted:          map[string]map[string]string{},
		refusedStatuses: map[string]struct{}{},
		etags:           map[string]string{},
		limitOnce:       map[string]int{},
		failOnce:        map[string]int{},
		stalls:          map[string]struct{}{},
		answerCodes:     map[string]int{},
		suspended:       map[string]string{},
	}
	f.mux.HandleFunc(installationRoute, func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		_, known := f.repos[r.PathValue("owner")+"/"+r.PathValue("repo")]
		installID := f.installID
		granted := maps.Clone(f.granted)
		f.mu.Unlock()
		if !known {
			// GitHub answers 404 for a repository the App is not installed on, which the client
			// reads as ErrNoInstallation.
			http.Error(w, `{"message":"Not Found"}`, http.StatusNotFound)
			return
		}
		f.encode(w, map[string]any{
			"id":          installID,
			"app_slug":    "cireconcile-test",
			"permissions": granted,
		})
	})
	f.mux.HandleFunc(tokenRoute, func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		_, suspended := f.suspended[r.PathValue("id")]
		f.mu.Unlock()
		if suspended {
			http.Error(w, `{"message":"This installation has been suspended"}`, http.StatusForbidden)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			f.t.Errorf("read the access_tokens body: %v", err)
			http.Error(w, `{"message":"Problems parsing JSON"}`, http.StatusBadRequest)
			return
		}
		var asked struct {
			Permissions map[string]string `json:"permissions"`
		}
		if len(body) > 0 {
			if err := json.Unmarshal(body, &asked); err != nil {
				http.Error(w, `{"message":"Problems parsing JSON"}`, http.StatusBadRequest)
				return
			}
		}
		f.mu.Lock()
		permissions := maps.Clone(f.granted)
		if len(asked.Permissions) > 0 {
			for permission, access := range asked.Permissions {
				if held := f.granted[permission]; held != access && (access != "read" || held != "write") {
					f.mu.Unlock()
					// GitHub refuses the whole mint when it asks for more than the installation grants.
					http.Error(w, `{"message":"The permissions requested are not granted to this installation."}`, http.StatusUnprocessableEntity)
					return
				}
			}
			permissions = maps.Clone(asked.Permissions)
		}
		f.mints++
		token := fmt.Sprintf("ghs_fake_%s_%d", r.PathValue("id"), f.mints)
		f.minted[token] = permissions
		f.mu.Unlock()
		w.WriteHeader(http.StatusCreated)
		f.encode(w, map[string]any{
			"token":       token,
			"expires_at":  time.Now().Add(time.Hour).Format(time.RFC3339Nano),
			"permissions": permissions,
		})
	})
	f.mux.HandleFunc(repositoryRoute, func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		repository, known := f.repos[r.PathValue("owner")+"/"+r.PathValue("repo")]
		f.mu.Unlock()
		if !known || repository.unreadable {
			http.Error(w, `{"message":"Not Found"}`, http.StatusNotFound)
			return
		}
		f.answer(w, r, map[string]any{"full_name": repository.fullName, "id": repository.id})
	})
	// The App's installations: the one that covers every repository the stand-in knows, and after
	// it each suspended one (suspendInstallation). The list GET /app/installations answers under
	// the App's JWT, and the repositories GET /installation/repositories answers under the first
	// one's token.
	f.mux.HandleFunc("GET /app/installations", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		installID := f.installID
		granted := maps.Clone(f.granted)
		suspended := maps.Clone(f.suspended)
		f.mu.Unlock()
		if r.URL.Query().Get("page") != "1" {
			f.encode(w, []any{})
			return
		}
		installations := []any{map[string]any{
			"id": installID, "app_id": 1, "app_slug": "cireconcile-test",
			"account": map[string]any{"login": gitHubOwner}, "permissions": granted,
		}}
		for _, id := range slices.Sorted(maps.Keys(suspended)) {
			number, err := strconv.ParseInt(id, 10, 64)
			if err != nil {
				f.t.Errorf("a suspended installation's id %q is no number: %v", id, err)
			}
			installations = append(installations, map[string]any{
				"id": number, "app_id": 1, "app_slug": "cireconcile-test",
				"account": map[string]any{"login": suspended[id]}, "permissions": granted,
			})
		}
		f.encode(w, installations)
	})
	f.mux.HandleFunc("GET /installation/repositories", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		var repositories []any
		for _, repository := range f.repos {
			repositories = append(repositories, map[string]any{"full_name": repository.fullName})
		}
		f.mu.Unlock()
		if r.URL.Query().Get("page") != "1" {
			repositories = nil
		}
		f.encode(w, map[string]any{"total_count": len(repositories), "repositories": repositories})
	})
	f.mux.HandleFunc(checkRunsRoute, func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		runs := f.runs[commitKey(r)]
		f.mu.Unlock()
		page := onePage(r, runs)
		f.answer(w, r, map[string]any{"total_count": len(runs), "check_runs": page})
	})
	f.mux.HandleFunc(checkSuitesRoute, func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		suites := f.suites[commitKey(r)]
		f.mu.Unlock()
		page := onePage(r, suites)
		f.answer(w, r, map[string]any{"total_count": len(suites), "check_suites": page})
	})
	f.mux.HandleFunc(statusRoute, func(w http.ResponseWriter, r *http.Request) {
		if !f.statusesReadable(r, r.PathValue("owner")+"/"+r.PathValue("repo"), r.PathValue("sha")) {
			// GitHub's answer to a read of statuses the token may not make.
			http.Error(w, `{"message":"Resource not accessible by integration"}`, http.StatusForbidden)
			return
		}
		f.mu.Lock()
		statuses := f.statuses[commitKey(r)]
		f.mu.Unlock()
		// GitHub's combined status: the newest status of each context, and the state it makes of
		// them, which the pass does not read.
		f.answer(w, r, map[string]any{
			"state":       combinedState(statuses),
			"sha":         r.PathValue("sha"),
			"total_count": len(statuses),
			"statuses":    onePage(r, statuses),
		})
	})
	return f
}

// statusesReadable reports whether the request's token may read one commit's statuses: the token
// holds Commit statuses at read or write, and the stand-in was not told to refuse that commit's
// statuses (refuseStatuses), which is a grant taken away while the token lives.
func (f *fakeGitHub) statusesReadable(r *http.Request, repository, sha string) bool {
	token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, refused := f.refusedStatuses[repository+"@"+sha]; refused {
		return false
	}
	held := f.minted[token]["statuses"]
	return held == "read" || held == "write"
}

// combinedState is GitHub's state of a commit's statuses taken together: failure where any is a
// failure or an error, pending where any is pending or none was posted, and success otherwise.
func combinedState(statuses []object) string {
	state := "success"
	if len(statuses) == 0 {
		return "pending"
	}
	for _, status := range statuses {
		switch status["state"] {
		case "failure", "error":
			return "failure"
		case "pending":
			state = "pending"
		}
	}
	return state
}

// commitKey is the key a commit's check objects are held under: "owner/repo@sha".
func commitKey(r *http.Request) string {
	return r.PathValue("owner") + "/" + r.PathValue("repo") + "@" + r.PathValue("sha")
}

// serve records one request, answers it as a rate limit, as GitHub's own failure, or with its
// path's status when a test asked for that, and otherwise hands it to the routes above.
func (f *fakeGitHub) serve(w http.ResponseWriter, r *http.Request) {
	_, route := f.mux.Handler(r)
	f.mu.Lock()
	f.requests = append(f.requests, fakeRequest{
		method:      r.Method,
		url:         r.URL.RequestURI(),
		route:       route,
		ifNoneMatch: r.Header.Get("If-None-Match"),
	})
	limited := f.limitEverything
	if left := f.limitOnce[r.URL.Path]; left > 0 {
		f.limitOnce[r.URL.Path] = left - 1
		limited = true
	}
	failed := false
	if left := f.failOnce[r.URL.Path]; left > 0 {
		f.failOnce[r.URL.Path] = left - 1
		failed = true
	}
	_, stall := f.stalls[r.URL.Path]
	stalled := f.stalled
	status := f.answerCodes[r.URL.Path]
	countable := f.countable
	f.mu.Unlock()
	if countable {
		w.Header().Set("X-RateLimit-Resource", "core")
		w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(f.clock.Now().Add(time.Hour).Unix(), 10))
	}
	if stall {
		if stalled != nil {
			stalled()
		}
		// GitHub is slower to answer this than the pass has left. Only the caller giving up on the
		// request ends it: its context closes here, and the answer is abandoned at once, which
		// leaves the server's own Close nothing to wait for at the end of the test.
		<-r.Context().Done()
		return
	}
	if limited {
		// GitHub's own answer to an exhausted rate limit.
		w.Header().Set("X-RateLimit-Remaining", "0")
		w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(f.clock.Now().Add(90*time.Second).Unix(), 10))
		w.WriteHeader(http.StatusForbidden)
		fmt.Fprint(w, `{"message":"API rate limit exceeded"}`)
		return
	}
	if failed {
		http.Error(w, `{"message":"Server Error"}`, http.StatusBadGateway)
		return
	}
	if status != 0 {
		// No rate limit: the answer carries no limit header and no wording of one, so the
		// client reads the status alone.
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		fmt.Fprintf(w, `{"message":%q}`, http.StatusText(status))
		return
	}
	f.mux.ServeHTTP(w, r)
}

// answer writes one JSON answer with the ETag of its body, or 304 and no body when the request
// carries that ETag already.
func (f *fakeGitHub) answer(w http.ResponseWriter, r *http.Request, payload any) {
	body, err := json.Marshal(payload)
	if err != nil {
		f.t.Errorf("encode the answer to %s: %v", r.URL.RequestURI(), err)
		return
	}
	digest := sha256.Sum256(body)
	etag := `"` + hex.EncodeToString(digest[:8]) + `"`
	f.mu.Lock()
	f.etags[r.URL.RequestURI()] = etag
	f.mu.Unlock()
	w.Header().Set("ETag", etag)
	if r.Header.Get("If-None-Match") == etag {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	if _, err := w.Write(body); err != nil {
		f.t.Errorf("write the answer to %s: %v", r.URL.RequestURI(), err)
	}
}

// encode writes one JSON answer that carries no ETag: the App endpoints, which no caller reads
// conditionally.
func (f *fakeGitHub) encode(w http.ResponseWriter, payload any) {
	if err := json.NewEncoder(w).Encode(payload); err != nil {
		f.t.Errorf("encode an App answer: %v", err)
	}
}

// onePage is the slice of items the request's per_page and page name, as GitHub pages a listing.
func onePage[T any](r *http.Request, items []T) []T {
	perPage := queryNumber(r.URL.Query(), "per_page", 30)
	page := queryNumber(r.URL.Query(), "page", 1)
	if perPage < 1 {
		perPage = 30
	}
	if page < 1 {
		page = 1
	}
	from := (page - 1) * perPage
	if from >= len(items) {
		return nil
	}
	return items[from:min(from+perPage, len(items))]
}

func queryNumber(values url.Values, name string, fallback int) int {
	number, err := strconv.Atoi(values.Get(name))
	if err != nil {
		return fallback
	}
	return number
}

// appKeyPEM is the PEM of the one App key every client of this test binary signs with: each
// harness's, each replica's and each counted one's (fakeGitHub.client). No route of the stand-in
// reads the App's JWT (the installation lookup, the token mint and the installation list, which
// GitHub answers under it, answer any), and githubtest.Server compares a bearer only where its Spec
// names a Token, which client's names none: so one key changes no test's verdict, while a fresh
// 2048-bit key for every client costs tens to hundreds of milliseconds each, the time
// rsa.GenerateKey takes to find its primes. TestMain makes it before any test runs, so no test's
// own time carries it.
var appKeyPEM = sync.OnceValues(func() (string, error) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return "", err
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})), nil
})

// client is a githubapp.Client on the binary's App key (appKeyPEM), pointed at this stand-in,
// obeying and recording the shared rate limits as every Dispatch process's client does, with
// options added. It reads a limit's wait against the stand-in's clock, the one each reset is
// stamped from, so the wait it reads and records is exactly the one the stand-in names. Each call
// it sends ends at the test's give-up and not at githubapp.RequestTimeout's 20 s of the wall
// clock, so only the test's own step or its give-up ends a call the stand-in holds (stall).
func (f *fakeGitHub) client(limits githubapp.Limits, options ...githubapp.Option) *githubapp.Client {
	f.t.Helper()
	text, err := appKeyPEM()
	if err != nil {
		f.t.Fatalf("generate App key: %v", err)
	}
	base := githubtest.Server(f.t, githubtest.Spec{Handle: f.serve})
	defaults := []githubapp.Option{githubapp.WithLimits(limits), githubapp.WithRateLimitClock(f.clock),
		githubapp.WithRequestDeadline(githubapptest.RequestDeadlineAtTheGiveUp(f.t))}
	client, err := githubapp.New(&auth.AppConfig{ClientID: "Iv1.cireconcile", PEM: text}, base, append(defaults, options...)...)
	if err != nil {
		f.t.Fatalf("new client: %v", err)
	}
	if client == nil {
		f.t.Fatal("new client: got nil for a configured app")
	}
	return client
}

// setRepository makes GET /repos/{name} answer with fullName and id. name is the owner/repo a
// request names it by, which a renamed repository has two of.
func (f *fakeGitHub) setRepository(name, fullName string, id int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.repos[name] = fakeRepository{fullName: fullName, id: id}
}

// setCheckRuns makes the check runs of one commit exactly these, which changes the ETag of the
// URL that lists them.
func (f *fakeGitHub) setCheckRuns(repository, sha string, runs ...object) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.runs[repository+"@"+sha] = runs
}

// setCheckSuites makes the check suites of one commit exactly these.
func (f *fakeGitHub) setCheckSuites(repository, sha string, suites ...object) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.suites[repository+"@"+sha] = suites
}

// setStatuses makes the commit statuses of one commit exactly these, each the newest of its
// context as GitHub's combined status lists it, which changes the ETag of the URL that lists them.
func (f *fakeGitHub) setStatuses(repository, sha string, statuses ...object) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.statuses[repository+"@"+sha] = statuses
}

// setGrant makes the App's installation grant exactly these permissions from now on. The
// installation lookup answers them, and a token minted from now on holds what its mint asks of
// them. A token minted before keeps the permissions it was minted with.
func (f *fakeGitHub) setGrant(permissions map[string]string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.granted = maps.Clone(permissions)
}

// refuseStatuses makes GitHub refuse one commit's statuses whatever the token holds: the query
// answers that head's status field null with an errors entry against its path, and the REST
// read of its statuses answers 403. It is a grant of Commit statuses taken away while a token
// minted with it lives.
func (f *fakeGitHub) refuseStatuses(repository, sha string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.refusedStatuses[repository+"@"+sha] = struct{}{}
}

// rateLimitEverything answers every request from now on as GitHub answers an exhausted limit.
func (f *fakeGitHub) rateLimitEverything() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.limitEverything = true
}

// rateLimitNext answers the next request to path so, and no other request.
func (f *fakeGitHub) rateLimitNext(path string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.limitOnce[path]++
}

// failNext answers the next request to path with GitHub's 502 Bad Gateway, and no other request.
func (f *fakeGitHub) failNext(path string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failOnce[path]++
}

// stall holds back every answer to path until its request ends, as GitHub answering a poller slowly
// does.
func (f *fakeGitHub) stall(path string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.stalls[path] = struct{}{}
}

// atStall makes the stand-in call stalled as it begins holding an answer back (stall), before it
// waits.
func (f *fakeGitHub) atStall(stalled func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.stalled = stalled
}

// answerStatus answers every request to path with status and GitHub's short message for it,
// in place of what its route would answer, as GitHub answers a read it gave up on (a 5xx) or
// refused (a 4xx). A status of zero answers the path from its route again.
func (f *fakeGitHub) answerStatus(path string, status int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if status == 0 {
		delete(f.answerCodes, path)
		return
	}
	f.answerCodes[path] = status
}

// received is every request the stand-in has been sent, oldest first.
func (f *fakeGitHub) received() []fakeRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]fakeRequest(nil), f.requests...)
}

// count is how many requests the stand-in has been sent.
func (f *fakeGitHub) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.requests)
}

// countPath is how many of them named path.
func (f *fakeGitHub) countPath(path string) int {
	sent := 0
	for _, request := range f.received() {
		if before, _, _ := strings.Cut(request.url, "?"); before == path {
			sent++
		}
	}
	return sent
}

// byRoute is how many of the requests the stand-in has been sent each of its routes answered,
// keyed by the route's pattern: what one pass costs GitHub, read one kind of request at a time.
func (f *fakeGitHub) byRoute() map[string]int {
	sent := map[string]int{}
	for _, request := range f.received() {
		sent[request.route]++
	}
	return sent
}

// sincePath is every request from index from onwards that named path, oldest first: what one
// pass sent to one listing, where from is count() read before that pass.
func (f *fakeGitHub) sincePath(from int, path string) []fakeRequest {
	var found []fakeRequest
	for _, request := range f.received()[from:] {
		if before, _, _ := strings.Cut(request.url, "?"); before == path {
			found = append(found, request)
		}
	}
	return found
}

// etagOf is the ETag the stand-in last answered one URL (path and query together) with.
func (f *fakeGitHub) etagOf(requestURI string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.etags[requestURI]
}

// hideRepository makes GET /repos/{name} answer 404 while the App is still installed on the
// repository, so a pass holds a token for it and GitHub answers nothing about it.
func (f *fakeGitHub) hideRepository(name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.repos[name] = fakeRepository{unreadable: true}
}

// installationID is the installation every token is minted for, the id GitHub budgets this
// stand-in's reads under (githubapp.InstallationScope).
func (f *fakeGitHub) installationID() int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.installID
}

// suspendInstallation adds an installation of the App, of id, on account, for which GitHub mints
// no token: the installation list names it, and a token mint for it is answered 403, as GitHub
// answers one for a suspended installation.
func (f *fakeGitHub) suspendInstallation(id int64, account string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.suspended[strconv.FormatInt(id, 10)] = account
}

// forgetRequests empties the request log, so what a test asserts on afterwards is what the
// passes after it sent and nothing else.
func (f *fakeGitHub) forgetRequests() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.requests = nil
}
