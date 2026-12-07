package mergewindowtest

import (
	"context"
	"crypto/sha1"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/sjawhar/envoy/internal/cistore"
	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/dispatch/auth"
	"github.com/sjawhar/envoy/internal/dispatch/delivery"
	"github.com/sjawhar/envoy/internal/dispatch/githubapp"
	"github.com/sjawhar/envoy/internal/dispatch/githubapp/githubapptest"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow/conflicts"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/githubtest"
)

// Repo is the repository the harness's window judges: the origin fixture's, o/r.
const Repo = "o/r"

// Review is one reviewer's latest opinion of a pull request as the fake GitHub holds it: the
// reviewer, the commit it was given on, and WriteAccess, whether the reviewer can write to Repo. A
// read that asks for the writers' reviews alone (latestOpinionatedReviews(writersOnly: true)) is
// answered only the reviews with WriteAccess, and a read that does not ask is answered every one,
// as GitHub answers them: GitHub counts no approval of an account that cannot write. ID and
// SubmittedAt are the review's id and time, the fake's own where zero; Approve gives them the ones
// its event carries, so the event and the read are of one review. Dismissed is a review dismissed
// since.
type Review struct {
	Reviewer, Commit string
	WriteAccess      bool
	ID               int64
	SubmittedAt      time.Time
	Dismissed        bool
}

// PullStack is the GitHub stack a pull request is in, as the fake answers it: its number and its
// trunk.
type PullStack struct {
	Number int
	Trunk  string
}

// Pull is one pull request as the fake GitHub answers the reconcile's reads of it. Cross is whether
// its head branch is a fork's, Stack its GitHub stack (nil for none), and Approvals its reviewers'
// latest opinions, one per reviewer.
type Pull struct {
	Number                        int
	Head, HeadRef, BaseRef, Title string
	Labels                        []string
	Cross, Queued                 bool
	Stack                         *PullStack
	Approvals                     []Review
}

// PostedCheckRun is one create (POST) or patch (PATCH) of a check run the fake GitHub took, and
// the token it carried.
type PostedCheckRun struct {
	Method                                  string
	ID                                      int64
	Head, Conclusion, Title, Summary, Token string
	CompletedAt                             time.Time
}

// GitHub is the harness's fake GitHub: the App's installation and token mint, the reconcile's
// queue, open pull request list, direct and rules reads, and the check runs the evaluator posts.
// It also answers a search of approved open pull requests, for a negative control whose
// reconcile searches.
type GitHub struct {
	t           *testing.T
	mu          sync.Mutex
	pulls       map[int]Pull
	base        string
	checks      string
	nextRun     int64
	runs        map[int64]string // run id -> head
	posted      []PostedCheckRun
	failMethod  string
	failStatus  int
	failCount   int
	writers     map[string]bool
	scopedRepos []string
	attempts    int
	minted      map[string]bool
	// servePulls, pullReads and pullGates are ServePullReads', PullReads' and HoldPullReads'.
	servePulls bool
	pullReads  []PullRead
	pullGates  map[int]chan struct{}
	// queueFailures and queuePullsHidden are FailQueueReads' and HideQueuePulls', and staleSearch
	// is StaleSearch's.
	queueFailures                                  int
	queuePullsHidden, staleSearch                  bool
	checkCreateFault                               *CheckCreateFault
	publicationReads                               int
	publicationReadStatus, publicationReadFailures int
	publicationAppReads                            int
	// checkMintRepo, checkMintStatus, checkMintFailures and checkMintRetryAfter are
	// RefuseCheckMints' and RefuseCheckMintsAfter's.
	checkMintRepo                      string
	checkMintStatus, checkMintFailures int
	checkMintRetryAfter                time.Duration
	checkMints                         map[string]int
	// installations is SetInstallation's: the App's installation on each owner's repositories.
	installations map[string]int64
	// installationLookupRepo, installationLookupStatus and installationLookupFailures are
	// RefuseInstallationLookups'.
	installationLookupRepo                               string
	installationLookupStatus, installationLookupFailures int
}

// CheckMints counts every Checks write mint requested for repo, including refused mints.
func (g *GitHub) CheckMints(repo string) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.checkMints[repo]
}

// RefuseInstallationLookups makes the next count installation lookups of repo answer status.
func (g *GitHub) RefuseInstallationLookups(repo string, status, count int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.installationLookupRepo, g.installationLookupStatus, g.installationLookupFailures = repo, status, count
}

// SetInstallation makes id the App's installation on every repository of owner, as GitHub's
// installation lookup of a repository answers it, where every owner's is installation 1 at the
// start: the tokens of owner's repositories are then minted on, and scoped to, id.
func (g *GitHub) SetInstallation(owner string, id int64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.installations == nil {
		g.installations = map[string]int64{}
	}
	g.installations[owner] = id
}

// FailQueueReads makes the next n reads of the merge queue answer a GraphQL error and no data, as
// GitHub answers a query it could not run.
func (g *GitHub) FailQueueReads(n int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.queueFailures = n
}

// HideQueuePulls makes each queue read answer every entry without a pull request, as GitHub
// does when the token cannot see the pull request: the read is incomplete, not refused.
func (g *GitHub) HideQueuePulls() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.queuePullsHidden = true
}

// StaleSearch makes each later search of approved open pull requests answer no pull request at
// all, as a search index that trails every approval does. The reconcile reads the list of open
// pull requests, which this leaves as it is, so only a reconcile that searches misses them.
func (g *GitHub) StaleSearch() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.staleSearch = true
}

// SetPull makes p the pull request the fake answers by p.Number.
func (g *GitHub) SetPull(p Pull) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.pulls[p.Number] = p
}

// update changes pull request n as the fake answers it, under the fake's lock: the harness's
// events change GitHub first, as GitHub's own state changes before it sends the event.
func (g *GitHub) update(n int, change func(*Pull)) {
	g.mu.Lock()
	defer g.mu.Unlock()
	p := g.pulls[n]
	p.Number = n
	change(&p)
	g.pulls[n] = p
}

// SetChecksPermission is the access to Checks each token the fake mints holds ("write" at the
// start; "" for none).
func (g *GitHub) SetChecksPermission(access string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.checks = access
}

// RefuseWrites makes the next count writes of method fail after reaching GitHub.
func (g *GitHub) RefuseWrites(method string, status, count int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.failMethod, g.failStatus, g.failCount = method, status, count
}

// RefusePublicationReads refuses only the next count check-run observations, not writes or
// the queue/fact reads that justify a hold.
func (g *GitHub) RefusePublicationReads(status, count int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.publicationReadStatus, g.publicationReadFailures = status, count
}

// RefuseCheckMints makes the next count mints of a Checks write token for repo answer status,
// after reaching GitHub.
func (g *GitHub) RefuseCheckMints(repo string, status, count int) {
	g.RefuseCheckMintsAfter(repo, status, 0, count)
}

// RefuseCheckMintsAfter is RefuseCheckMints with a Retry-After of wait, in whole seconds, on each
// refusal, the wait GitHub names for a rate-limited request; none where wait is zero.
func (g *GitHub) RefuseCheckMintsAfter(repo string, status int, wait time.Duration, count int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.checkMintRepo, g.checkMintStatus, g.checkMintRetryAfter, g.checkMintFailures = repo, status, wait, count
}

// Attempts counts writes received, including refused writes.
func (g *GitHub) Attempts() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.attempts
}

// CheckCreateFault interrupts one matching create at the HTTP boundary. Before runs after the
// request arrives but before GitHub accepts it; After runs after acceptance but before its answer.
// Neither holds the fake's mutex. LoseResponse accepts the run but returns an unreadable answer.
type CheckCreateFault struct {
	Head, Conclusion string
	Before, After    func()
	LoseResponse     bool
}

func (g *GitHub) FaultNextCheckCreate(fault CheckCreateFault) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.checkCreateFault = &fault
}

// LatestCheckRun reads the highest accepted create id at head, including later output patches.
// This is a conservative acceptance-order probe, not a claim about hosted required-check order.
func (g *GitHub) LatestCheckRun(head string) (PostedCheckRun, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.latestCheckRun(head)
}

// PublicationRequests includes the App lookup as well as every filtered/history page.
func (g *GitHub) PublicationRequests() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.publicationReads + g.publicationAppReads
}

func (g *GitHub) PublicationReads() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.publicationReads
}

// latestCheckRun is LatestCheckRun with the mutex already held.
func (g *GitHub) latestCheckRun(head string) (PostedCheckRun, bool) {
	var latest PostedCheckRun
	for _, p := range g.posted {
		if p.Head != head {
			continue
		}
		if p.Method == http.MethodPost && p.ID > latest.ID {
			latest = p
		} else if p.Method == http.MethodPatch && p.ID == latest.ID {
			latest.Title, latest.Summary = p.Title, p.Summary
		}
	}
	return latest, latest.ID != 0
}

// PullRead is one REST read of a pull request the fake was asked (GET /repos/o/r/pulls/...): its
// path and the token it carried.
type PullRead struct{ Path, Token string }

// ServePullReads makes the fake answer the REST read of each pull request it holds, and of its
// commits, as GitHub does, where it answers 404 otherwise: the one read of a pull request
// Dispatch's attribution makes (delivery.Attributor.RefreshPullRequestHead). The pull request is
// open at the head it holds, its head repository Repo unless it is a fork's, its title Title and
// its body empty, and it has no commits to list. A number the fake does not hold is 404.
func (g *GitHub) ServePullReads() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.servePulls = true
}

// Edit changes pull request n as the fake answers it, as a change on GitHub that sends no event.
func (g *GitHub) Edit(n int, change func(*Pull)) { g.update(n, change) }

// HoldPullReads holds each REST read of pull request n, once the fake has recorded it
// (PullReads), until release is called or the read's request ends.
func (g *GitHub) HoldPullReads(n int) (release func()) {
	gate := make(chan struct{})
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.pullGates == nil {
		g.pullGates = map[int]chan struct{}{}
	}
	g.pullGates[n] = gate
	return sync.OnceFunc(func() { close(gate) })
}

// PullReads is every REST read of a pull request the fake was asked, in order, a held one from the
// moment it arrived.
func (g *GitHub) PullReads() []PullRead {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.pullReads)
}

// Minted is whether token is an installation token the fake minted.
func (g *GitHub) Minted(token string) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.minted[token]
}

// recordPullRead records a REST read of a pull request and holds it while HoldPullReads holds its
// number. serve calls it before it takes the fake's lock, so a held read holds no other request.
func (g *GitHub) recordPullRead(r *http.Request) {
	number, _, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/repos/"+Repo+"/pulls/"), "/")
	n, _ := strconv.Atoi(number)
	g.mu.Lock()
	g.pullReads = append(g.pullReads, PullRead{Path: r.URL.Path, Token: strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")})
	gate := g.pullGates[n]
	g.mu.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-r.Context().Done():
		}
	}
}

// pullAnswer answers a REST read of a pull request, or of its commits, as ServePullReads says. The
// caller holds the fake's lock.
func (g *GitHub) pullAnswer(w http.ResponseWriter, path string) {
	number, tail, _ := strings.Cut(strings.TrimPrefix(path, "/repos/"+Repo+"/pulls/"), "/")
	n, err := strconv.Atoi(number)
	p, held := g.pulls[n]
	switch {
	case !g.servePulls || err != nil || !held || (tail != "" && tail != "commits"):
		g.encode(w, http.StatusNotFound, map[string]any{"message": "Not Found"})
	case tail == "commits":
		g.encode(w, http.StatusOK, []any{})
	default:
		headRepo := Repo
		if p.Cross {
			headRepo = "fork/r"
		}
		g.encode(w, http.StatusOK, map[string]any{
			"number": n, "title": p.Title, "body": "", "html_url": fmt.Sprintf("https://github.com/%s/pull/%d", Repo, n),
			"state": "open", "merged": false, "updated_at": "2026-01-01T00:00:00Z",
			"head": map[string]any{"ref": p.HeadRef, "sha": p.Head, "repo": map[string]any{"full_name": headRepo}},
			"base": map[string]any{"ref": p.BaseRef},
		})
	}
}

// CIRecords is the harness's fake of the listener's CI record. A head has no record until
// Failed gives it one; Absent and Refuse can override that record.
type CIRecords struct {
	mu      sync.Mutex
	states  map[string]cistore.State
	next    cistore.Check
	absent  map[string]bool
	refused map[string]bool
}

// Failed gives head's record the failed checks names, a record present again.
func (c *CIRecords) Failed(head string, names ...string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	state := c.states[head]
	if state.Checks == nil {
		state.Checks = map[string]cistore.Check{}
	}
	for _, name := range append([]string{"ci-ok"}, names...) {
		if _, known := state.Checks[name]; !known {
			c.next.CheckRunID++
			state.Checks[name] = cistore.Check{Name: name, CheckRunID: c.next.CheckRunID}
		}
	}
	for name, check := range state.Checks {
		check.Status, check.Conclusion = "completed", "success"
		if slices.Contains(names, name) {
			check.Conclusion = "failure"
		}
		state.Checks[name] = check
	}
	state.Generation++
	state.Owner, state.Repo, state.SHA = "o", "r", head
	c.states[head], c.absent[head], c.refused[head] = state, false, false
}

// Absent makes head's record absent, as before the CI cycle reached it or after it expired.
func (c *CIRecords) Absent(head string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.absent[head], c.refused[head] = true, false
}

// Refuse makes every read of head's record fail.
func (c *CIRecords) Refuse(head string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.refused[head] = true
}

// Head answers head's record as delivery.CIRecords does.
func (c *CIRecords) Head(_ context.Context, _, _, _, sha string) (cistore.State, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case c.refused[sha]:
		return cistore.State{}, false, fmt.Errorf("the CI record of %s cannot be read", sha)
	case c.absent[sha]:
		return cistore.State{}, false, nil
	}
	state, found := c.states[sha]
	if !found {
		return cistore.State{}, false, nil
	}
	state.Checks = maps.Clone(state.Checks)
	return state, true, nil
}

// headRow is what the harness keeps of a pull request's head row, so a later event names its
// branches and its issue as the first one did.
type headRow struct {
	head, headRef, baseRef, issue string
	headRepo                      string
	reviewID                      int
}

// Harness is the merge window end to end over a test database: the intake's record of events
// (Deliver), the reconcile (Reconcile), the evaluator (Pass) with a real conflict worker over the
// origin fixture, and a fake GitHub that records what the evaluator posts (Posted).
type Harness struct {
	t         *testing.T
	Store     *store.Store
	Origin    *Origin
	GitHub    *GitHub
	CI        *CIRecords
	Clock     *clocktest.Fake
	Evaluator *mergewindow.Evaluator
	client    *githubapp.Client
	work      string
	mu        sync.Mutex
	heads     map[int]*headRow
	reviews   int
}

// NewHarness seeds the caller's migrated test database with Repo at the origin's main, read
// just now and requiring ci-ok. It starts a conflict worker over the origin fixture and an
// evaluator for Repo on a held fake clock.
func NewHarness(t *testing.T, database *store.Store) *Harness {
	t.Helper()
	origin := NewOrigin(t)
	worker := httptest.NewServer(conflicts.NewHandler(t.TempDir(), origin.URL(), 4))
	t.Cleanup(worker.Close)
	gh := &GitHub{t: t, pulls: map[int]Pull{}, base: origin.SHA("main"), checks: "write", nextRun: 1000, runs: map[int64]string{}}
	h := &Harness{t: t, Store: database, Origin: origin, GitHub: gh, CI: &CIRecords{states: map[string]cistore.State{}, absent: map[string]bool{}, refused: map[string]bool{}},
		Clock: clocktest.Held(), heads: map[int]*headRow{}}
	h.client = appClient(t, gh)
	h.Evaluator = &mergewindow.Evaluator{
		Pool: database.Pool, GitHub: h.client, Worker: conflicts.NewClient(worker.URL, worker.Client()), Repos: []string{Repo}, Clock: h.Clock,
		Load: func(ctx context.Context, repo string, now time.Time) (mergewindow.Snapshot, error) {
			return delivery.LoadWindowSnapshot(ctx, database.Pool, repo, now)
		},
	}
	h.Exec(`insert into merge_window_repositories (repo, default_branch, base_sha, required_checks, read_at) values ($1, 'main', $2, '{ci-ok}', now())`, Repo, origin.SHA("main"))
	h.work = origin.Clone(t)
	return h
}

// Exec runs statement on the harness's database, failing the test on an error, and answers its
// command tag.
func (h *Harness) Exec(statement string, args ...any) pgconn.CommandTag {
	h.t.Helper()
	tag, err := h.Store.Pool.Exec(h.t.Context(), statement, args...)
	if err != nil {
		h.t.Fatalf("%s: %v", strings.TrimSpace(statement), err)
	}
	return tag
}

// Issue writes issue key of project at priority and board rank, as a new issue or over the one there.
func (h *Harness) Issue(key, project string, priority int, rank string) {
	h.t.Helper()
	number, err := strconv.Atoi(key[strings.LastIndex(key, "-")+1:])
	if err != nil {
		h.t.Fatalf("issue key %q has no number", key)
	}
	h.Exec(`insert into projects (key, name, default_assignee) values ($1, $1, 'alice') on conflict do nothing`, project)
	h.Exec(`
		insert into issues (key, project_key, number, title, status, priority, created_by, rank)
		values ($1, $2, $3, $1, 'todo', $4, '{"kind":"system","id":"merge-window-test"}', $5)
		on conflict (key) do update set priority = excluded.priority, rank = excluded.rank`, key, project, number, priority, rank)
}

// Deliver records one envelope payload of Repo as the intake does: a pr payload first writes the
// pull request's head row (UpsertPullRequestHead), linked to the issue its harness-only field
// issue_key names, a read that found none where that is ""; then the payload goes through
// delivery.RecordWindowEnvelope.
func (h *Harness) Deliver(payload map[string]any) {
	h.t.Helper()
	ctx := h.t.Context()
	payload["repo"] = Repo
	if payload["kind"] == "pr" {
		number, _ := strconv.Atoi(fmt.Sprint(payload["number"]))
		head := delivery.PullRequestHead{
			Repo: Repo, Number: number, HeadSHA: fmt.Sprint(payload["head_sha"]), HeadRef: fmt.Sprint(payload["head_ref"]),
			BaseRef: fmt.Sprint(payload["base_ref"]), State: "open", Title: fmt.Sprint(payload["title"]),
		}
		now := time.Now()
		head.CheckedAt, head.AttributionComplete = &now, true
		if key, _ := payload["issue_key"].(string); key != "" {
			head.IssueKey = &key
		}
		if err := delivery.UpsertPullRequestHead(ctx, h.Store.Pool, nil, head); err != nil {
			h.t.Fatalf("write the head row of #%d: %v", number, err)
		}
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		h.t.Fatal(err)
	}
	if _, err := delivery.RecordWindowEnvelope(ctx, h.Store.Pool, []string{Repo}, string(encoded)); err != nil {
		h.t.Fatalf("record %s: %v", encoded, err)
	}
}

// pr is a pr payload of pull request n's head row as the harness last wrote it, with action.
func (h *Harness) pr(n int, action string) map[string]any {
	h.mu.Lock()
	defer h.mu.Unlock()
	row := h.heads[n]
	if row == nil {
		h.t.Fatalf("pull request #%d was never opened", n)
	}
	payload := map[string]any{"kind": "pr", "action": action, "number": strconv.Itoa(n), "head_sha": row.head, "head_ref": row.headRef,
		"base_ref": row.baseRef, "draft": "false", "issue_key": row.issue, "title": fmt.Sprintf("feat: pull request %d", n), "head_repo": row.headRepo}
	return payload
}

// Open delivers pull request n's opening at head, on branch headRef into baseRef, linked to
// issue ("" for a read that found none), from a branch of Repo.
func (h *Harness) Open(n int, issue, head, headRef, baseRef string) {
	h.t.Helper()
	h.OpenFrom(n, issue, head, headRef, baseRef, Repo)
}

// OpenFrom is Open from a branch of headRepo, a fork where it is not Repo. The fake GitHub holds
// the pull request from then on, and answers isCrossRepository for it whatever the event said: an
// event that names no head repository leaves it unknown to Dispatch, never to GitHub.
func (h *Harness) OpenFrom(n int, issue, head, headRef, baseRef, headRepo string) {
	h.t.Helper()
	h.mu.Lock()
	h.heads[n] = &headRow{head: head, headRef: headRef, baseRef: baseRef, issue: issue, headRepo: headRepo}
	h.mu.Unlock()
	h.GitHub.update(n, func(p *Pull) {
		p.Head, p.HeadRef, p.BaseRef, p.Cross = head, headRef, baseRef, headRepo != Repo
	})
	h.Deliver(h.pr(n, "opened"))
}

// Push delivers a push of pull request n to head. GitHub takes a pushed pull request out of the
// merge queue, so a push of a queued one changes the fake's queue too and drives the refresh its
// event requests (refresh).
func (h *Harness) Push(n int, head string) {
	h.t.Helper()
	if h.PushUnread(n, head) {
		h.refresh()
	}
}

// PushUnread is Push with no refresh: the queue move a push of a queued pull request makes waits
// for a read, as before the reconcile reads the queue the push wakes it for. It answers whether
// the pull request was queued.
func (h *Harness) PushUnread(n int, head string) bool {
	h.t.Helper()
	h.mu.Lock()
	h.heads[n].head = head
	h.mu.Unlock()
	var queued bool
	h.GitHub.update(n, func(p *Pull) { queued, p.Head, p.Queued = p.Queued, head, false })
	h.Deliver(h.pr(n, "synchronize"))
	return queued
}

// Enqueue and Dequeue change the authoritative fake first, deliver the queue invalidation,
// then drive the same queue refresh the reconcile runner drives on its dedicated wake (refresh).
// Enqueue answers the head of the merge group the fake's queue reports for n (queueGroupHead).
func (h *Harness) Enqueue(n int) string {
	h.queue(n, true)
	return queueGroupHead(h.pr(n, "enqueued")["head_sha"].(string))
}
func (h *Harness) Dequeue(n int) { h.queue(n, false) }

func (h *Harness) queue(n int, queued bool) {
	h.t.Helper()
	if err := h.TryQueue(n, queued); err != nil {
		h.t.Fatalf("refresh the window's reads: %v", err)
	}
}

// TryQueue is Enqueue (queued) or Dequeue, answering the error of the refresh the move drives
// rather than failing the test, for a refresh whose read of the queue GitHub refuses.
func (h *Harness) TryQueue(n int, queued bool) error {
	h.t.Helper()
	h.MoveUnread(n, queued)
	return delivery.NewWindowReconcile(h.Store.Pool, h.client, h.CI, []string{Repo}, nil).Refresh(h.t.Context())
}

// MoveUnread is a move of pull request n into the merge queue (queued) or out of it that no read
// has answered yet: it changes the fake's queue and delivers the move, and drives no refresh, as
// before the reconcile reads the queue the move wakes it for. A move that delivers what the last
// read already found, a late delivery of an enqueue, is one too.
func (h *Harness) MoveUnread(n int, queued bool) {
	h.t.Helper()
	payload := h.pr(n, "enqueued")
	if !queued {
		payload["action"] = "dequeued"
	}
	head := payload["head_sha"].(string)
	h.GitHub.update(n, func(p *Pull) { p.Head, p.Queued = head, queued })
	h.Deliver(payload)
}

// Stack delivers the listener's read of pull request n's GitHub stack: stack number, with trunk.
// The fake GitHub answers the same stack.
func (h *Harness) Stack(n, number int, trunk string) {
	h.t.Helper()
	h.GitHub.update(n, func(p *Pull) { p.Stack = &PullStack{Number: number, Trunk: trunk} })
	payload := h.pr(n, "edited")
	payload["stack_read"], payload["stack_number"], payload["stack_base_ref"] = "true", strconv.Itoa(number), trunk
	h.Deliver(payload)
}

// Retarget changes a pull request's base and removes it from the fake GitHub queue.
// Dispatch can request a queue read when the edit changes a queued request's known base.
func (h *Harness) Retarget(n int, base string) {
	h.t.Helper()
	h.mu.Lock()
	h.heads[n].baseRef = base
	h.mu.Unlock()
	h.GitHub.update(n, func(p *Pull) { p.BaseRef, p.Queued = base, false })
	h.Deliver(h.pr(n, "edited"))
}

// Retitle delivers an edit of pull request n's title and labels.
func (h *Harness) Retitle(n int, title string, labels ...string) {
	h.t.Helper()
	payload := h.pr(n, "edited")
	payload["title"], payload["labels"] = title, labels
	h.Deliver(payload)
}

// Approve is alice's approval of pull request n at commit, alice an account that can write to
// Repo. The fake GitHub holds it first, as alice's latest opinion with write access; then its
// review event is delivered, which counts for nothing alone, since an event does not prove write
// access; then the refresh that event requests reads the writers' reviews (refresh), and that read
// alone makes the approval count.
func (h *Harness) Approve(n int, commit string) {
	h.t.Helper()
	h.mu.Lock()
	h.reviews++
	id := h.reviews
	h.heads[n].reviewID = id
	h.mu.Unlock()
	at := time.Now().UTC().Add(time.Duration(id) * time.Millisecond)
	h.GitHub.update(n, func(p *Pull) {
		others := slices.DeleteFunc(slices.Clone(p.Approvals), func(r Review) bool { return r.Reviewer == "alice" })
		p.Approvals = append(others, Review{Reviewer: "alice", Commit: commit, WriteAccess: true, ID: int64(id), SubmittedAt: at})
	})
	h.Deliver(map[string]any{"kind": "review", "action": "submitted", "number": strconv.Itoa(n), "author": "alice", "review_id": strconv.Itoa(id),
		"state": "approved", "commit_id": commit, "head_sha": commit, "submitted_at": at.Format(time.RFC3339Nano)})
	h.refresh()
}

// Dismiss delivers the dismissal of pull request n's last approval, which the fake GitHub holds
// as dismissed first. A dismissal stands as its event delivers it, so it requests no read.
func (h *Harness) Dismiss(n int) {
	h.t.Helper()
	h.mu.Lock()
	row := *h.heads[n]
	h.mu.Unlock()
	h.GitHub.update(n, func(p *Pull) {
		p.Approvals = slices.Clone(p.Approvals)
		for i := range p.Approvals {
			if p.Approvals[i].ID == int64(row.reviewID) {
				p.Approvals[i].Dismissed = true
			}
		}
	})
	h.Deliver(map[string]any{"kind": "review", "action": "dismissed", "number": strconv.Itoa(n), "author": "alice", "review_id": strconv.Itoa(row.reviewID), "head_sha": row.head})
}

// Settle delivers the checks settlement of pull request n at head, failed naming its failed
// checks.
func (h *Harness) Settle(n int, head string, failed ...string) {
	h.t.Helper()
	h.CI.Failed(head, failed...)
	state, _, _ := h.CI.Head(h.t.Context(), "o", "r", strconv.Itoa(n), head)
	zero := cistore.StatusGroup{Checks: []string{}}
	summary := cistore.Summary{Kind: "checks", Repo: Repo, Number: strconv.Itoa(n), SHA: head, Generation: state.Generation, Snapshot: state.Hash(),
		CheckRuns: []cistore.CheckRunRef{}, Failed: zero, Running: zero, Passed: zero, Queued: zero, Cancelled: zero, Skipped: zero, FailingChecks: []cistore.FailingCheck{}}
	names := make([]string, 0, len(state.Checks))
	for name := range state.Checks {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		check := state.Checks[name]
		summary.CheckRuns = append(summary.CheckRuns, cistore.CheckRunRef{Name: name, ID: uint64(check.CheckRunID), Conclusion: check.Conclusion})
		if check.Conclusion == "failure" {
			summary.Failed.Checks = append(summary.Failed.Checks, name)
			summary.Failed.Count++
		} else {
			summary.Passed.Checks = append(summary.Passed.Checks, name)
			summary.Passed.Count++
		}
	}
	raw, err := json.Marshal(summary)
	if err != nil {
		h.t.Fatal(err)
	}
	var payload map[string]any
	if err := json.Unmarshal(raw, &payload); err != nil {
		h.t.Fatal(err)
	}
	h.Deliver(payload)
}

// PushMain delivers a push of the default branch from before to after, which the fake GitHub's
// default branch holds first.
func (h *Harness) PushMain(before, after string) {
	h.t.Helper()
	h.GitHub.mu.Lock()
	h.GitHub.base = after
	h.GitHub.mu.Unlock()
	h.Deliver(map[string]any{"kind": "push", "ref": "refs/heads/main", "before": before, "after": after})
}

// MergeGroup delivers the checks GitHub asks of a merge group at head.
func (h *Harness) MergeGroup(head string) {
	h.t.Helper()
	h.Deliver(map[string]any{"kind": "merge_group", "action": "checks_requested", "head_sha": head, "head_ref": "gh-readonly-queue/main/pr-1", "base_sha": h.Origin.SHA("main")})
}

// Commit commits files, each path with its content, on parent in the origin, and answers its SHA.
func (h *Harness) Commit(parent, message string, files map[string]string) string {
	h.t.Helper()
	return h.Origin.Commit(h.t, h.work, parent, message, files)
}

// TryReconcile is Reconcile answering the reconcile's error, for a pass a read GitHub refuses
// ends.
func (h *Harness) TryReconcile() error {
	h.t.Helper()
	return delivery.NewWindowReconcile(h.Store.Pool, h.client, h.CI, []string{Repo}, nil).Pass(h.t.Context())
}

// Reconcile runs one pass of the window reconcile of Repo against the fake GitHub and CIRecords.
func (h *Harness) Reconcile() {
	h.t.Helper()
	if err := delivery.NewWindowReconcile(h.Store.Pool, h.client, h.CI, []string{Repo}, nil).Pass(h.t.Context()); err != nil {
		h.t.Fatalf("the window reconcile: %v", err)
	}
}

// refresh does what the reconcile's runner (delivery.WindowReconcile.Run) does on a wake of
// delivery.MergeWindowRefreshChannel, which a queue move and a submitted approval notify: one
// WindowReconcile.Refresh, which reads what those events left due, the merge queue's and the
// writers' reviews of each approval no such read has answered, and nothing else. It is the
// harness's one call of the reconcile's refresh, which the runner makes under its lease; the
// harness runs no runner, so its events drive it here.
func (h *Harness) refresh() {
	h.t.Helper()
	if err := delivery.NewWindowReconcile(h.Store.Pool, h.client, h.CI, []string{Repo}, nil).Refresh(h.t.Context()); err != nil {
		h.t.Fatalf("refresh the window's reads: %v", err)
	}
}

// Pass runs one pass of the evaluator and answers when it says the next is due.
func (h *Harness) Pass() time.Time {
	h.t.Helper()
	return h.Evaluator.Pass(h.t.Context())
}

// Posted is every create and patch the fake GitHub took, in order.
func (h *Harness) Posted() []PostedCheckRun {
	h.GitHub.mu.Lock()
	defer h.GitHub.mu.Unlock()
	return append([]PostedCheckRun(nil), h.GitHub.posted...)
}

// appClient is a GitHub App client, signed with a key made for the test, of the fake gh.
func appClient(t *testing.T, gh *GitHub, options ...githubapp.Option) *githubapp.Client {
	t.Helper()
	_, pemText := githubapptest.Key(t)
	client, err := githubapp.New(&auth.AppConfig{ClientID: "Iv1.mergewindow", PEM: pemText}, githubtest.Server(t, githubtest.Spec{Handle: gh.serve}), options...)
	if err != nil || client == nil {
		t.Fatalf("the App client: %v", err)
	}
	return client
}

// GitHubClient is another process's client of the same fake App, with its own token cache.
func (h *Harness) GitHubClient(options ...githubapp.Option) *githubapp.Client {
	return appClient(h.t, h.GitHub, options...)
}

// serve is the fake GitHub's switch.
func (g *GitHub) serve(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path
	if r.Method == http.MethodGet && strings.HasPrefix(path, "/repos/"+Repo+"/pulls/") {
		g.recordPullRead(r)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if strings.Contains(path, "/check-runs") && (r.Method == http.MethodPost || r.Method == http.MethodPatch) {
		g.attempts++
		token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		writer, known := g.writers[token]
		if !known {
			g.t.Error("check write did not use a scoped Checks write token")
			g.encode(w, http.StatusForbidden, map[string]any{"message": "read-only token"})
			return
		}
		if !writer {
			g.encode(w, http.StatusUnauthorized, map[string]any{"message": "bad credentials"})
			return
		}
		if g.failCount > 0 && r.Method == g.failMethod {
			g.failCount--
			if g.failStatus == http.StatusUnauthorized {
				g.writers[token] = false
			}
			if g.failStatus == http.StatusNotFound && r.Method == http.MethodPatch {
				id, _ := strconv.ParseInt(path[strings.LastIndex(path, "/")+1:], 10, 64)
				delete(g.runs, id)
			}
			g.encode(w, g.failStatus, map[string]any{"message": "injected check write refusal"})
			return
		}
	}
	switch {
	case r.Method == http.MethodGet && path == "/app":
		g.publicationAppReads++
		g.encode(w, http.StatusOK, map[string]any{"id": 1, "slug": "merge-window-test"})
	case r.Method == http.MethodGet && strings.HasSuffix(path, "/check-runs") && strings.Contains(path, "/commits/"):
		g.publicationReads++
		filter := r.URL.Query().Get("filter")
		if r.URL.Query().Get("check_name") != mergewindow.CheckRunName || (filter != "latest" && filter != "all") || r.URL.Query().Get("per_page") != "100" {
			g.t.Errorf("unbounded or unfiltered check observation: %s", r.URL)
		}
		if g.publicationReadFailures > 0 {
			g.publicationReadFailures--
			g.encode(w, g.publicationReadStatus, map[string]any{"message": "injected publication read refusal"})
			return
		}
		_, suffix, _ := strings.Cut(path, "/commits/")
		head, _, _ := strings.Cut(suffix, "/")
		accepted := map[int64]PostedCheckRun{}
		var ids []int64
		for _, p := range g.posted {
			if p.Head != head {
				continue
			}
			if _, exists := g.runs[p.ID]; !exists {
				continue
			}
			if p.Method == http.MethodPost {
				accepted[p.ID] = p
				ids = append(ids, p.ID)
			} else {
				run := accepted[p.ID]
				run.Title, run.Summary = p.Title, p.Summary
				accepted[p.ID] = run
			}
		}
		if filter == "latest" && len(ids) > 0 {
			// GitHub documents this filter in completed_at order. ID breaks fixture
			// timestamp ties only; no hosted tie or admission ordering is asserted.
			latest := ids[0]
			for _, id := range ids[1:] {
				a, b := accepted[id], accepted[latest]
				if a.CompletedAt.After(b.CompletedAt) || (a.CompletedAt.Equal(b.CompletedAt) && id > latest) {
					latest = id
				}
			}
			ids = []int64{latest}
		}
		total := len(ids)
		page, _ := strconv.Atoi(r.URL.Query().Get("page"))
		start := min(max(page-1, 0)*100, total)
		end := min(start+100, total)
		runs := []any{}
		for _, id := range ids[start:end] {
			run := accepted[id]
			runs = append(runs, map[string]any{"id": run.ID, "name": mergewindow.CheckRunName, "head_sha": head,
				"conclusion": run.Conclusion, "completed_at": run.CompletedAt, "app": map[string]any{"id": 1},
				"output": map[string]any{"title": run.Title, "summary": run.Summary}})
		}
		g.encode(w, http.StatusOK, map[string]any{"total_count": total, "check_runs": runs})
	case r.Method == http.MethodGet && strings.HasSuffix(path, "/installation"):
		if g.installationLookupFailures > 0 && path == "/repos/"+g.installationLookupRepo+"/installation" {
			g.installationLookupFailures--
			g.encode(w, g.installationLookupStatus, map[string]any{"message": "injected installation lookup refusal"})
			return
		}
		owner, _, _ := strings.Cut(strings.TrimPrefix(path, "/repos/"), "/")
		id := g.installations[owner]
		if id == 0 {
			id = 1
		}
		g.encode(w, http.StatusOK, map[string]any{"id": id, "app_slug": "merge-window-test", "permissions": map[string]string{"contents": "read", "metadata": "read", "pull_requests": "read", "checks": g.checks}})
	case r.Method == http.MethodGet && strings.HasPrefix(path, "/repos/") && strings.Count(path, "/") == 3:
		repo := strings.TrimPrefix(path, "/repos/")
		index := slices.Index(g.scopedRepos, repo)
		if index < 0 {
			index = len(g.scopedRepos)
			g.scopedRepos = append(g.scopedRepos, repo)
		}
		g.encode(w, http.StatusOK, map[string]any{"id": index + 1, "full_name": repo})
	case r.Method == http.MethodPost && strings.HasPrefix(path, "/app/installations/") && strings.HasSuffix(path, "/access_tokens"):
		var grant struct {
			RepositoryIDs []int             `json:"repository_ids"`
			Permissions   map[string]string `json:"permissions"`
		}
		if err := json.NewDecoder(r.Body).Decode(&grant); err != nil || len(grant.Permissions) == 0 {
			g.t.Errorf("token mint must request explicit permissions: %v", err)
			g.encode(w, http.StatusUnprocessableEntity, map[string]any{"message": "permissions required"})
			return
		}
		allowed := map[string]string{"contents": "read", "metadata": "read", "pull_requests": "read", "checks": g.checks}
		for name, access := range grant.Permissions {
			if maximum := allowed[name]; maximum != access && !(maximum == "write" && access == "read") {
				g.encode(w, http.StatusUnprocessableEntity, map[string]any{"message": "permission is not granted to this installation"})
				return
			}
		}
		token := "ghs_merge_window_read"
		var scope []map[string]any
		if len(grant.RepositoryIDs) > 0 {
			id := grant.RepositoryIDs[0]
			if len(grant.RepositoryIDs) != 1 || id <= 0 || id > len(g.scopedRepos) || len(grant.Permissions) != 1 {
				g.t.Errorf("invalid scoped mint: %+v", grant)
				g.encode(w, http.StatusUnprocessableEntity, map[string]any{"message": "token must be scoped"})
				return
			}
			scope = []map[string]any{{"id": id, "full_name": g.scopedRepos[id-1]}}
		}
		switch {
		case grant.Permissions["checks"] == "write":
			if len(scope) != 1 {
				g.t.Error("writer was not scoped to a repository")
				g.encode(w, http.StatusUnprocessableEntity, map[string]any{"message": "writer must be scoped"})
				return
			}
			if g.checkMints == nil {
				g.checkMints = map[string]int{}
			}
			g.checkMints[scope[0]["full_name"].(string)]++
			if g.checkMintFailures > 0 && scope[0]["full_name"] == g.checkMintRepo {
				g.checkMintFailures--
				if g.checkMintRetryAfter > 0 {
					w.Header().Set("Retry-After", strconv.Itoa(int(g.checkMintRetryAfter/time.Second)))
				}
				g.encode(w, g.checkMintStatus, map[string]any{"message": "injected check token mint refusal"})
				return
			}
			if g.writers == nil {
				g.writers = make(map[string]bool)
			}
			token = fmt.Sprintf("ghs_merge_window_checks_%d", len(g.writers)+1)
			g.writers[token] = true
		case len(scope) == 1 && grant.Permissions["contents"] == "read":
			token = "ghs_merge_window_contents"
		}
		if g.minted == nil {
			g.minted = map[string]bool{}
		}
		g.minted[token] = true
		g.encode(w, http.StatusCreated, map[string]any{"token": token, "expires_at": time.Now().Add(time.Hour).Format(time.RFC3339), "permissions": grant.Permissions, "repositories": scope})
	case r.Method == http.MethodPost && path == "/graphql":
		g.graphQL(w, r)
	case r.Method == http.MethodGet && strings.HasSuffix(path, "/rules/branches/main"):
		g.encode(w, http.StatusOK, []any{map[string]any{"type": "required_status_checks", "parameters": map[string]any{"required_status_checks": []any{map[string]any{"context": "ci-ok"}}}}})
	case r.Method == http.MethodPost && strings.HasSuffix(path, "/check-runs"):
		var run struct {
			Name, Status, Conclusion string
			HeadSHA                  string `json:"head_sha"`
			Output                   struct{ Title, Summary string }
			CompletedAt              time.Time `json:"completed_at"`
		}
		if err := json.NewDecoder(r.Body).Decode(&run); err != nil || run.Name != mergewindow.CheckRunName || run.Status != "completed" || len(run.HeadSHA) != 40 {
			g.t.Errorf("a check run create the window should not make: %+v, %v", run, err)
		}
		var fault *CheckCreateFault
		if f := g.checkCreateFault; f != nil && f.Head == run.HeadSHA && f.Conclusion == run.Conclusion {
			fault, g.checkCreateFault = f, nil
			if f.Before != nil {
				g.mu.Unlock()
				f.Before()
				g.mu.Lock()
			}
		}
		g.nextRun++
		id := g.nextRun
		g.runs[id] = run.HeadSHA
		g.posted = append(g.posted, PostedCheckRun{Method: http.MethodPost, ID: id, Head: run.HeadSHA, Conclusion: run.Conclusion, Title: run.Output.Title, Summary: run.Output.Summary,
			Token: strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "), CompletedAt: run.CompletedAt})
		if fault != nil {
			if fault.After != nil {
				g.mu.Unlock()
				fault.After()
				g.mu.Lock()
			}
			if fault.LoseResponse {
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write([]byte(`{"id":`))
				return
			}
		}
		g.encode(w, http.StatusCreated, map[string]any{"id": id})
	case r.Method == http.MethodPatch && strings.Contains(path, "/check-runs/"):
		id, _ := strconv.ParseInt(path[strings.LastIndex(path, "/")+1:], 10, 64)
		var patch struct {
			Output struct{ Title, Summary string }
		}
		head, ok := g.runs[id]
		if err := json.NewDecoder(r.Body).Decode(&patch); err != nil || !ok {
			g.t.Errorf("a patch of run %d: %v (known run %v)", id, err, ok)
		}
		g.posted = append(g.posted, PostedCheckRun{Method: http.MethodPatch, ID: id, Head: head, Title: patch.Output.Title, Summary: patch.Output.Summary,
			Token: strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")})
		g.encode(w, http.StatusOK, map[string]any{"id": id})
	case r.Method == http.MethodGet && strings.HasPrefix(path, "/repos/"+Repo+"/pulls/"):
		g.pullAnswer(w, path)
	default:
		githubtest.Unexpected(g.t, w, r)
	}
}

func (g *GitHub) encode(w http.ResponseWriter, status int, v any) {
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		g.t.Errorf("encode the fake GitHub's answer: %v", err)
	}
}

// node is p as the reconcile's selection reads a pull request: with the writers' reviews alone
// where the read asks GitHub for them (writersOnly), and with every reviewer's otherwise.
func (p Pull) node(writersOnly bool) map[string]any {
	reviews := []any{}
	for i, a := range p.Approvals {
		if writersOnly && !a.WriteAccess {
			continue
		}
		id, at, state := a.ID, a.SubmittedAt, "APPROVED"
		if id == 0 {
			id = int64(100*p.Number + i + 1)
		}
		if at.IsZero() {
			at = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		}
		if a.Dismissed {
			state = "DISMISSED"
		}
		reviews = append(reviews, map[string]any{"databaseId": id, "state": state, "submittedAt": at.Format(time.RFC3339Nano),
			"author": map[string]any{"login": a.Reviewer}, "commit": map[string]any{"oid": a.Commit}})
	}
	var stack any
	if p.Stack != nil {
		stack = map[string]any{"number": p.Stack.Number, "baseRefName": p.Stack.Trunk}
	}
	return map[string]any{"number": p.Number, "state": "OPEN", "headRefOid": p.Head, "headRefName": p.HeadRef, "baseRefName": p.BaseRef,
		"isCrossRepository": p.Cross, "isDraft": false, "isInMergeQueue": p.Queued, "stack": stack,
		"title": p.Title, "labels": map[string]any{"nodes": labelNodes(p.Labels)},
		"latestOpinionatedReviews": map[string]any{"pageInfo": map[string]any{"hasNextPage": false}, "nodes": reviews}}
}

// approved is whether GitHub's search finds p approved: an approval stands of an account that can
// write to Repo, the only approval GitHub counts.
func (p Pull) approved() bool {
	return slices.ContainsFunc(p.Approvals, func(a Review) bool { return a.WriteAccess && !a.Dismissed })
}

// queueGroupHead is the head of the merge group the fake's queue reports for a pull request queued
// at head.
func queueGroupHead(head string) string {
	return fmt.Sprintf("%x", sha1.Sum([]byte("merge group of "+head)))
}

// labelNodes is names as GraphQL's label nodes.
func labelNodes(names []string) []any {
	nodes := make([]any, len(names))
	for i, name := range names {
		nodes[i] = map[string]any{"name": name}
	}
	return nodes
}

// graphQL answers the reconcile's three queries: the queue, the list of open pull requests, and
// the direct read of numbered ones. It also answers a search of approved open pull requests, for
// a negative control whose reconcile searches. A read of reviews that asks for the writers' alone
// (writersOnly:true) is answered those alone.
func (g *GitHub) graphQL(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Query     string         `json:"query"`
		Variables map[string]any `json:"variables"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		g.t.Errorf("decode a GraphQL request: %v", err)
	}
	data := map[string]any{"rateLimit": map[string]any{"cost": 1, "remaining": 4999}}
	var errs []any
	writersOnly := strings.Contains(body.Query, "writersOnly:true")
	switch {
	case strings.Contains(body.Query, "mergeQueue"):
		if g.queueFailures > 0 {
			g.queueFailures--
			g.encode(w, http.StatusOK, map[string]any{"data": nil, "errors": []any{map[string]any{"type": "INTERNAL", "message": "Something went wrong while executing your query."}}})
			return
		}
		var entries []any
		for _, p := range g.sorted() {
			if p.Queued {
				var pull any = map[string]any{"number": p.Number, "headRefOid": p.Head}
				if g.queuePullsHidden {
					pull = nil
				}
				entries = append(entries, map[string]any{"headCommit": map[string]any{"oid": queueGroupHead(p.Head)}, "pullRequest": pull,
					"position": len(entries) + 1, "state": "AWAITING_CHECKS"})
			}
		}
		data["repository"] = map[string]any{"nameWithOwner": Repo, "defaultBranchRef": map[string]any{"name": "main", "target": map[string]any{"oid": g.base}},
			"mergeQueue": map[string]any{"entries": map[string]any{"pageInfo": map[string]any{"hasNextPage": false}, "nodes": entries}}}
	case strings.Contains(body.Query, "pullRequests(states:OPEN"):
		pulls := g.sorted()
		cursor, _ := body.Variables["cursor"].(string)
		start, _ := strconv.Atoi(cursor)
		end := min(start+100, len(pulls))
		nodes := make([]any, end-start)
		for i, p := range pulls[start:end] {
			nodes[i] = p.node(writersOnly)
		}
		data["repository"] = map[string]any{"nameWithOwner": Repo,
			"pullRequests": map[string]any{"pageInfo": map[string]any{"hasNextPage": end < len(pulls), "endCursor": strconv.Itoa(end)}, "nodes": nodes}}
	case strings.Contains(body.Query, "search("):
		var nodes []any
		for _, p := range g.sorted() {
			if p.approved() && !g.staleSearch {
				nodes = append(nodes, p.node(writersOnly))
			}
		}
		data["search"] = map[string]any{"pageInfo": map[string]any{"hasNextPage": false}, "nodes": nodes}
	default:
		// GitHub answers the repository's own spelling beside the aliased pull requests.
		repository := map[string]any{"nameWithOwner": Repo}
		for i := 0; ; i++ {
			n, ok := body.Variables[fmt.Sprintf("n%d", i)].(float64)
			if !ok {
				break
			}
			alias := fmt.Sprintf("p%d", i)
			if p, found := g.pulls[int(n)]; found {
				repository[alias] = p.node(writersOnly)
				continue
			}
			repository[alias] = nil
			errs = append(errs, map[string]any{"type": "NOT_FOUND", "message": fmt.Sprintf("Could not resolve to a PullRequest with the number of %d.", int(n)), "path": []any{"repository", alias}})
		}
		data["repository"] = repository
	}
	response := map[string]any{"data": data}
	if errs != nil {
		response["errors"] = errs
	}
	g.encode(w, http.StatusOK, response)
}

// sorted is the fake's pull requests in number order.
func (g *GitHub) sorted() []Pull {
	var pulls []Pull
	for n := 0; len(pulls) < len(g.pulls); n++ {
		if p, ok := g.pulls[n]; ok {
			pulls = append(pulls, p)
		}
	}
	return pulls
}
