package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/appauth"
	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/config"
	"github.com/sjawhar/legion/daemon/internal/credential"
	"github.com/sjawhar/legion/daemon/internal/dispatch"
	"github.com/sjawhar/legion/daemon/internal/githubtest"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/runtime"
	"github.com/sjawhar/legion/daemon/internal/shimwire"
	"github.com/sjawhar/legion/daemon/internal/store"
	"github.com/sjawhar/legion/daemon/internal/stream"
	"github.com/sjawhar/legion/daemon/internal/supervise"
	"github.com/sjawhar/legion/daemon/internal/workflow"
)

// headSHA is the head of pull request #42, the commit a completion of LEGION-208 reports unless a
// test names another.
const headSHA = "c0de0000000000000000000000000000000000ff"

// pushedSHA is a head pushed to legion/LEGION-208 after headSHA, where a test has the pull
// request and a completion stand at two commits.
const pushedSHA = "b0de0000000000000000000000000000000000ee"

// handoffTokens leases each App a token of its own for each owner, so a test can tell which App's
// token, minted for which owner, reached GitHub.
type handoffTokens struct{}

func (handoffTokens) Token(_ context.Context, role appauth.AppRole, owner string) (appauth.Lease, error) {
	return appauth.Lease{Token: string(role) + "-token-for-" + owner, ExpiresAt: time.Now().Add(time.Hour)}, nil
}

func (t handoffTokens) ReadToken(_ context.Context, role appauth.AppRole, owner string) (appauth.Lease, error) {
	lease := appauth.Lease{Token: string(role) + "-token-for-" + owner + "-read", ExpiresAt: time.Now().Add(time.Hour)}
	return lease, nil
}

// InstalledOwners is the owner accounts each App is installed on, which the controller's gh
// bundle reads at every build (appauth.OwnerInstallations): the two accounts these harnesses'
// project serves repositories under.
func (handoffTokens) InstalledOwners(context.Context, appauth.AppRole) ([]string, error) {
	return []string{"acme", "sjawhar"}, nil
}

// handoffGitHub is GitHub's REST API for one repository, acme/widgets unless a test names another
// (repo), as a completion reads it: pull request #42 on main, and the implementer's completion's
// list of the open pull requests on its branch, which lists #42 while it is open, whatever head
// the list asks for, after a fork's pull request #43 on the same branch when fork is set. A test
// changes what it serves between calls; every call's bearer and every path it is asked for
// (served) are recorded.
type handoffGitHub struct {
	url  string
	mu   sync.Mutex
	repo string
	// fail is the status GitHub answers every route under the given path prefix with instead of
	// its answer: GitHub's trouble.
	fail map[string]int
	// pull request #42, on legion/LEGION-208: its head, its mergeable_state, its state, whether it
	// is merged, and its updated_at. pullFiles is the JSON array GitHub answers for the pull
	// request's changed files.
	pullHead       string
	mergeableState string
	pullState      string
	merged         bool
	pullUpdatedAt  time.Time
	pullFiles      string
	// fork is whether the list also holds #43, whose head is legion/LEGION-208 of a fork the
	// repository's owner made of it (<owner>/widgets-fork), listed first.
	fork    bool
	bearers []string
	// served is each path the stand-in was asked for, relative to the repository.
	served []string
}

func newHandoffGitHub(t *testing.T) *handoffGitHub {
	t.Helper()
	g := &handoffGitHub{
		fail: map[string]int{}, repo: "acme/widgets",
		pullFiles: `[{"filename":"src/main.go"}]`,
		pullHead:  headSHA, mergeableState: "clean", pullState: "open", pullUpdatedAt: time.Date(2026, 9, 23, 0, 0, 0, 0, time.UTC),
	}
	g.url = githubtest.Server(t, githubtest.Spec{Handle: func(w http.ResponseWriter, r *http.Request) {
		g.mu.Lock()
		defer g.mu.Unlock()
		g.bearers = append(g.bearers, r.Header.Get("Authorization"))
		path, ok := strings.CutPrefix(r.URL.Path, "/repos/"+g.repo+"/")
		if !ok {
			http.NotFound(w, r)
			return
		}
		g.served = append(g.served, path)
		for prefix, status := range g.fail {
			if strings.HasPrefix(path, prefix) {
				w.WriteHeader(status)
				_, _ = io.WriteString(w, `{"message":"Server Error"}`)
				return
			}
		}
		switch {
		case path == "pulls/42":
			_, _ = fmt.Fprintf(w, `{"head":{"sha":%q},"base":{"ref":"main"},"mergeable_state":%q,"state":%q,"merged":%t,"updated_at":%q}`,
				g.pullHead, g.mergeableState, g.pullState, g.merged, g.pullUpdatedAt.Format(time.RFC3339))
		case path == "pulls":
			owner, _, _ := strings.Cut(g.repo, "/")
			var listed []string
			if g.fork {
				listed = append(listed, fmt.Sprintf(`{"number":43,"state":"open","html_url":"https://github.com/%s/pull/43","body":"Dispatch: LEGION-208",`+
					`"head":{"ref":"legion/LEGION-208","sha":%q,"repo":{"full_name":%q}},"base":{"ref":"main","repo":{"full_name":%q}},"updated_at":%q}`,
					g.repo, forkHeadSHA, owner+"/widgets-fork", g.repo, g.pullUpdatedAt.Format(time.RFC3339)))
			}
			if g.pullState == "open" {
				listed = append(listed, fmt.Sprintf(`{"number":42,"state":"open","html_url":"https://github.com/%s/pull/42","body":"Dispatch: LEGION-208",`+
					`"head":{"ref":"legion/LEGION-208","sha":%q,"repo":{"full_name":%q}},"base":{"ref":"main","repo":{"full_name":%q}},"updated_at":%q}`,
					g.repo, g.pullHead, g.repo, g.repo, g.pullUpdatedAt.Format(time.RFC3339)))
			}
			_, _ = fmt.Fprintf(w, "[%s]", strings.Join(listed, ","))
		case path == "pulls/42/files":
			_, _ = io.WriteString(w, g.pullFiles)
		default:
			http.NotFound(w, r)
		}
	}})
	return g
}

// set changes what the fake serves, under its lock.
func (g *handoffGitHub) set(change func(g *handoffGitHub)) {
	g.mu.Lock()
	defer g.mu.Unlock()
	change(g)
}

// serves is each path the stand-in was asked for so far, relative to the repository.
func (g *handoffGitHub) serves() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]string(nil), g.served...)
}

// newHandoffHarness serves the daemon's routes over a real Postgres, reading GitHub at github as
// the implement App for the implementer's completion, with facts recording every
// fact the routes apply, refused as refusal says, and every call of the completion route's hook.
// The issue's repository is acme/widgets, so a read minted for anyone but acme shows.
func newHandoffHarness(t *testing.T, github *handoffGitHub, grants *credential.Grants, refusal *intake.Refusal) (*harness, *factRecorder) {
	t.Helper()
	h := newHarness(t)
	if grants == nil {
		grants = credential.New(nil)
	}
	facts := &factRecorder{refusal: refusal}
	h.handoffs = &statusRecorder{}
	h.handler = NewServer("127.0.0.1", 8437, Options{
		Steps:      config.DesignGateRootIssues.Steps(),
		Supervisor: h.supervisor, BootTokens: h.tokens, Project: testProject, DispatchProject: testDispatchProject, OperatorToken: testOperatorToken,
		Controller: h.store, Grants: grants, Pool: h.store.Pool(), Record: record.NewStore(),
		Handlers: []intake.Handler{facts}, Dispatch: h.handoffs, PluginRelaunchable: true,
		Tokens: handoffTokens{}, GitHubAPI: github.url, HandoffCompleted: facts.completed,
	}).Handler
	return h, facts
}

// writeHandoffAs records version of issue's handoff of phase word in the harness's Dispatch, its
// author the session named, as `dispatch handoff-write` run there would, and returns its id.
func (h *harness) writeHandoffAs(issue, word string, version int, session string) string {
	h.t.Helper()
	if h.handoffs.handoffs == nil {
		h.handoffs.handoffs = map[string]dispatch.Handoff{}
	}
	id := fmt.Sprintf("handoff-%s-%s-v%d-%s", issue, word, version, session)
	h.handoffs.handoffs[id] = dispatch.Handoff{ID: id, IssueKey: issue, Phase: word, Version: version, Author: dispatch.HandoffAuthor{Kind: "session", ID: session}}
	return id
}

// writeHandoff is c writing version of its issue's handoff of phase word under its own session.
func (c liveClaim) writeHandoff(word string, version int) string {
	return c.h.writeHandoffAs(c.issue, word, version, c.session)
}

// newWorkflowHandoffHarness is newHandoffHarness with the workflow deciding every fact the routes
// apply, so a completion moves the issue and writes its records as the daemon does, and with the
// server's log written to logs. Each handler of before runs ahead of the workflow, in the fact's
// own transaction.
func newWorkflowHandoffHarness(t *testing.T, github *handoffGitHub, logs io.Writer, before ...intake.Handler) *harness {
	t.Helper()
	h := newHarness(t)
	records := record.NewStore()
	engine := handoffEngine()
	h.handoffs = &statusRecorder{}
	h.handler = NewServer("127.0.0.1", 8437, Options{
		Steps:      config.DesignGateRootIssues.Steps(),
		Supervisor: h.supervisor, BootTokens: h.tokens, Project: testProject, OperatorToken: testOperatorToken,
		Controller: h.store, Grants: credential.New(nil), Pool: h.store.Pool(), Record: records,
		Handlers: append(before, engine), Dispatch: h.handoffs, Log: slog.New(slog.NewTextHandler(logs, nil)),
		Tokens: handoffTokens{}, GitHubAPI: github.url,
	}).Handler
	return h
}

// handoffEngine is the workflow newWorkflowHandoffHarness decides facts with, for a test that
// applies a fact no route of the harness carries, such as a pull request's webhook.
func handoffEngine() *workflow.Engine {
	return workflow.New(record.NewStore(), workflow.Config{Project: testProject, Repositories: testRepositories, Steps: config.DesignGateRootIssues.Steps(), ReviewRoundCap: 3},
		slog.New(slog.NewTextHandler(io.Discard, nil)))
}

// seedIssueAt records key as a root at the given phase, on acme/widgets, which is where the handoff
// route reads the phase a completion finishes.
func seedIssueAt(t *testing.T, h *harness, key string, at phase.Phase) {
	t.Helper()
	seedIssueOn(t, h, key, at, "acme/widgets")
}

// seedIssueOn records key as a root at the given phase on repo, the repository its record names.
func seedIssueOn(t *testing.T, h *harness, key string, at phase.Phase, repo string) {
	t.Helper()
	err := store.Transact(context.Background(), h.store.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		return record.NewStore().PutIssue(context.Background(), tx, record.Issue{
			Key: key, Repo: repo, DefaultBranch: "main", GitHubRepo: repo, Tree: key, Project: testProject, Title: key, Phase: at, Generation: 1, Status: "in_progress",
		})
	})
	if err != nil {
		t.Fatalf("seed %s at %s: %v", key, at, err)
	}
}

// seedPullRequest records acme/widgets#42 as key's open pull request at head.
func seedPullRequest(t *testing.T, h *harness, key, head string) {
	t.Helper()
	seedPullRequestAt(t, h, key, head, time.Time{})
}

// seedPullRequestAt records acme/widgets#42 as key's open pull request at head, at the pull
// request's updated_at at.
func seedPullRequestAt(t *testing.T, h *harness, key, head string, at time.Time) {
	t.Helper()
	err := store.Transact(context.Background(), h.store.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		return record.NewStore().PutPullRequest(context.Background(), tx, record.PullRequest{
			State: record.PullRequestOpen, Issue: key, Repo: "acme/widgets", Number: 42, Branch: "legion/" + key, HeadSHA: head, HeadUpdatedAt: at,
		})
	})
	if err != nil {
		t.Fatalf("seed the pull request of %s: %v", key, err)
	}
}

// seedReviewDecision records decision as key's review round's decision, on its reviewer's row: an
// approval names the head the round approved, and nil is a round that recorded none.
func seedReviewDecision(t *testing.T, h *harness, key string, decision *record.ReviewDecision) {
	t.Helper()
	err := store.Transact(context.Background(), h.store.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		return record.NewStore().PutPhase(context.Background(), tx, record.PhaseRow{Issue: key, Role: claim.RoleReviewer, Claim: "reviewer-claim", Decision: decision})
	})
	if err != nil {
		t.Fatalf("seed the review decision of %s: %v", key, err)
	}
}

// seedApproval records key's review round as approving head.
func seedApproval(t *testing.T, h *harness, key, head string) {
	t.Helper()
	seedReviewDecision(t, h, key, &record.ReviewDecision{State: "approved", Head: head})
}

// complete posts req to the completion route.
func (h *harness) complete(req HandoffCompleteRequest) *httptest.ResponseRecorder {
	h.t.Helper()
	return h.request(http.MethodPost, "/legion/v1/handoff/complete", req, nil)
}

// completeRaw posts to the completion route the body `{"grantId":<grant>,"verdict":""<members>}`,
// written by hand: members, which start with a comma, are what HandoffCompleteRequest cannot write,
// a member null or written twice.
func (h *harness) completeRaw(grant, members string) *httptest.ResponseRecorder {
	h.t.Helper()
	encoded, err := json.Marshal(grant)
	if err != nil {
		h.t.Fatalf("encode the grant: %v", err)
	}
	return h.request(http.MethodPost, "/legion/v1/handoff/complete", fmt.Sprintf(`{"grantId":%s,"verdict":""%s}`, encoded, members), nil)
}

// refused holds a response to the status and the stable code of a coded refusal, a Failure that
// carries a sentence beside its code, and returns that sentence.
func refused(t *testing.T, recorder *httptest.ResponseRecorder, status int, code string) string {
	t.Helper()
	if recorder.Code != status {
		t.Fatalf("status = %d, want %d; body %s", recorder.Code, status, recorder.Body)
	}
	var failure Failure
	decodeInto(t, recorder, &failure)
	if failure.Code != code || failure.Error == "" {
		t.Fatalf("failure = %+v, want code %s and a sentence", failure, code)
	}
	return failure.Error
}

// refusedSaying is refused with the refusal's sentence held to message, whole.
func refusedSaying(t *testing.T, recorder *httptest.ResponseRecorder, status int, code, message string) {
	t.Helper()
	if got := refused(t, recorder, status, code); got != message {
		t.Fatalf("the %s refusal says %q, want %q", code, got, message)
	}
}

// completion asserts recorder is an accepted completion and returns its answer.
func completion(t *testing.T, recorder *httptest.ResponseRecorder) HandoffCompleteResponse {
	t.Helper()
	if recorder.Code != http.StatusOK {
		t.Fatalf("handoff = %d: %s", recorder.Code, recorder.Body)
	}
	var response HandoffCompleteResponse
	decodeInto(t, recorder, &response)
	return response
}

// lastCompletion is the newest completion facts recorded.
func lastCompletion(t *testing.T, facts *factRecorder) intake.HandoffComplete {
	t.Helper()
	recorded := facts.recorded()
	if len(recorded) == 0 {
		t.Fatal("no fact reached the intake")
	}
	fact, ok := recorded[len(recorded)-1].(intake.HandoffComplete)
	if !ok {
		t.Fatalf("the fact recorded is %T, want a completion", recorded[len(recorded)-1])
	}
	return fact
}

// handoffRecord is where key stands in the workflow's records: its phase, its implementer's phase
// row (nil while none is recorded) and its pull request record (nil while none is recorded).
func handoffRecord(t *testing.T, h *harness, key string) (phase.Phase, *record.PhaseRow, *record.PullRequest) {
	t.Helper()
	var at phase.Phase
	var pr *record.PullRequest
	records := record.NewStore()
	if err := store.Transact(context.Background(), h.store.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		issue, err := records.Issue(context.Background(), tx, key)
		if err != nil {
			return err
		}
		at = issue.Phase
		pr, err = records.PullRequest(context.Background(), tx, key)
		return err
	}); err != nil {
		t.Fatalf("read the records of %s: %v", key, err)
	}
	return at, phaseRowOf(t, h, key, claim.RoleImplementer), pr
}

// phaseRowOf is role's phases row on key, nil while none is recorded.
func phaseRowOf(t *testing.T, h *harness, key string, role claim.Role) *record.PhaseRow {
	t.Helper()
	var found *record.PhaseRow
	if err := store.Transact(context.Background(), h.store.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		rows, err := record.NewStore().Phases(context.Background(), tx, key)
		for _, row := range rows {
			if row.Role == role {
				found = &row
			}
		}
		return err
	}); err != nil {
		t.Fatalf("read the phases of %s: %v", key, err)
	}
	return found
}

// The implementer's completion of an implementing round names the handoff record it wrote on the
// Dispatch issue and the commit it pushed, which the route records as reported: it reads the
// record back from Dispatch, and no branch head and no handoff file on GitHub. A request without a
// commit, or without a record, is refused before anything is recorded or read. The completion also
// reads its branch's open pull request on GitHub, as the implement App minted for the repository's
// owner: one the daemon has not recorded - its opened webhook lost, or still waiting behind the
// GitHub consumer's backlog - is recorded, and the completion moves the issue to its task's next
// step, testing in the default steps this issue walks, where without the read it would wait in
// implementing for that webhook.
func TestHandoffCompleteRecordsTheImplementersRecordAndTheOpenPullRequestGitHubShows(t *testing.T) {
	github := newHandoffGitHub(t)
	h := newWorkflowHandoffHarness(t, github, io.Discard)
	seedIssueAt(t, h, "LEGION-208", phase.Implementing)
	implementer := newLiveClaim(t, h, "LEGION-208", claim.RoleImplementer)
	written := implementer.writeHandoff("implement", 2)

	if message := refused(t, h.complete(HandoffCompleteRequest{GrantID: implementer.grant(t), Summary: "implemented", HandoffID: written, HandoffVersion: 2}), http.StatusBadRequest, "MISSING_FIELD"); message != "commit is required" {
		t.Fatalf("a completion naming no commit was refused with %q; want the field named", message)
	}
	message := refused(t, h.complete(HandoffCompleteRequest{GrantID: implementer.grant(t), Summary: "implemented", Commit: headSHA}), http.StatusBadRequest, "HANDOFF_RECORD_REQUIRED")
	if !strings.Contains(message, "dispatch handoff-write --issue LEGION-208 --phase implement") {
		t.Fatalf("a completion naming no record was refused with %q; want the command that writes it", message)
	}
	if served := github.serves(); len(served) != 0 {
		t.Fatalf("GitHub was asked for %v for a completion refused for its fields, want nothing", served)
	}

	completion(t, h.complete(HandoffCompleteRequest{GrantID: implementer.grant(t), Summary: "implemented", Commit: headSHA, HandoffID: written, HandoffVersion: 2}))
	at, row, pr := handoffRecord(t, h, "LEGION-208")
	if at != phase.Testing {
		t.Fatalf("after the completion LEGION-208 is in %s, want testing", at)
	}
	if row == nil || row.HandoffCommit != headSHA || row.HandoffRecord != written || row.HandoffVersion != 2 || row.Summary != "implemented" {
		t.Fatalf("implementer row = %+v, want the completion naming %s version 2 at the commit it reported, %s", row, written, headSHA)
	}
	if pr == nil || pr.State != record.PullRequestOpen || pr.Number != 42 || pr.Repo != "acme/widgets" || pr.Branch != "legion/LEGION-208" || pr.HeadSHA != headSHA {
		t.Fatalf("pull request record = %+v, want acme/widgets#42 open on legion/LEGION-208 at %s", pr, headSHA)
	}
	github.mu.Lock()
	defer github.mu.Unlock()
	if !slices.Equal(github.served, []string{"pulls"}) || !slices.Equal(github.bearers, []string{"Bearer implement-token-for-acme"}) {
		t.Fatalf("GitHub served %v with bearers %v, want one list of the open pull requests as the implement App for acme", github.served, github.bearers)
	}
}

// A retried completion naming the same handoff record is the same fact whatever commit it
// reports: the record is the phase's handoff, and the key the route builds names it in place of
// the commit.
func TestHandoffCompleteRetriedNamingTheSameRecordIsTheSameFact(t *testing.T) {
	github := newHandoffGitHub(t)
	h, facts := newHandoffHarness(t, github, nil, nil)
	seedIssueAt(t, h, "LEGION-208", phase.Implementing)
	implementer := newLiveClaim(t, h, "LEGION-208", claim.RoleImplementer)
	written := implementer.writeHandoff("implement", 2)

	completion(t, h.complete(HandoffCompleteRequest{GrantID: implementer.grant(t), Summary: "implemented", Commit: headSHA, HandoffID: written, HandoffVersion: 2}))
	if fact := lastCompletion(t, facts); fact.Commit != headSHA || fact.HandoffRecord != written || fact.HandoffVersion != 2 || fact.Role != claim.RoleImplementer || fact.Summary != "implemented" {
		t.Fatalf("completion = %+v, want the implementer's naming %s version 2 at the commit it reported, %s", fact, written, headSHA)
	}
	message := refused(t, h.complete(HandoffCompleteRequest{GrantID: implementer.grant(t), Summary: "implemented", Commit: "a-later-push", HandoffID: written, HandoffVersion: 2}), http.StatusConflict, "HANDOFF_ALREADY_RECORDED")
	if !strings.Contains(message, "naming handoff record "+written+" (implement version 2)") {
		t.Fatalf("the retried completion at another commit was refused with %q; want the record named", message)
	}
}

// A plugin from contract 46 to 85 sends `ready` on every handoff_complete, `false` on a phase
// completion and on a check report. The daemon reads `false` by name and ignores it, so such a
// completion is applied as any completion is, rather than refused for a member the request type
// does not name.
func TestHandoffCompleteAsAPluginAt85SendsItWithReadyFalseIsApplied(t *testing.T) {
	h, facts := newHandoffHarness(t, newHandoffGitHub(t), nil, nil)
	seedIssueAt(t, h, "LEGION-208", phase.Implementing)
	implementer := newLiveClaim(t, h, "LEGION-208", claim.RoleImplementer)
	written := implementer.writeHandoff("implement", 2)

	// The body the plugin at 85 builds (pi-shared's legion-phase-ops.ts, completeHandoff): every
	// member its strict request schema names, `verdict` empty for an implementer and `ready`
	// false.
	completion(t, h.request(http.MethodPost, "/legion/v1/handoff/complete", map[string]any{
		"grantId": implementer.grant(t), "summary": "implemented", "verdict": "", "ready": false,
		"commit": headSHA, "handoffId": written, "handoffVersion": 2,
	}, nil))
	if fact := lastCompletion(t, facts); fact.Commit != headSHA || fact.HandoffRecord != written || fact.HandoffVersion != 2 || fact.Role != claim.RoleImplementer || fact.Summary != "implemented" {
		t.Fatalf("completion = %+v, want the implementer's naming %s version 2 at the commit it reported, %s", fact, written, headSHA)
	}
}

// A merger's READY from a plugin below contract 86 sends `ready: true`, which at 85 armed the
// daemon's merge. No daemon at 86 or later merges, so accepting it would record a completion that
// merges nothing: the call is refused with a code of its own, and nothing is recorded.
func TestHandoffCompleteWithReadyTrueIsRefused(t *testing.T) {
	h, facts := newHandoffHarness(t, newHandoffGitHub(t), nil, nil)
	seedIssueAt(t, h, "LEGION-208", phase.Merging)
	merger := newLiveClaim(t, h, "LEGION-208", claim.RoleMerger)

	message := refused(t, h.request(http.MethodPost, "/legion/v1/handoff/complete", map[string]any{
		"grantId": merger.grant(t), "summary": "READY", "verdict": "", "ready": true, "commit": headSHA,
	}, nil), http.StatusBadRequest, "READY_RETIRED")
	if message != readyRetired {
		t.Fatalf("the refusal is %q, want %q", message, readyRetired)
	}
	if got := facts.recorded(); len(got) != 0 {
		t.Fatalf("facts after the refused READY = %#v, want none", got)
	}
}

// `ready` is read by name as a boolean, which is what every plugin from 46 to 85 sends. A `ready`
// of another type is no body any plugin builds, and the decoder's type check refuses it before
// the route reads anything: the refusal names the field's type, and nothing is recorded.
func TestHandoffCompleteWithReadyNotABooleanIsRefused(t *testing.T) {
	h, facts := newHandoffHarness(t, newHandoffGitHub(t), nil, nil)
	seedIssueAt(t, h, "LEGION-208", phase.Merging)
	merger := newLiveClaim(t, h, "LEGION-208", claim.RoleMerger)

	message := refused(t, h.request(http.MethodPost, "/legion/v1/handoff/complete", map[string]any{
		"grantId": merger.grant(t), "summary": "READY", "verdict": "", "ready": "true", "commit": headSHA,
	}, nil), http.StatusBadRequest, "")
	for _, want := range []string{"invalid request body", "HandoffCompleteRequest.ready", "of type bool"} {
		if !strings.Contains(message, want) {
			t.Fatalf("the refusal is %q, want it to say %q", message, want)
		}
	}
	if got := facts.recorded(); len(got) != 0 {
		t.Fatalf("facts after the refused ready of a string = %#v, want none", got)
	}
}

// An implementer's completion with no open pull request on its branch is refused before anything
// is applied: the implementer's phase row and the pull request record stay as they were, so the
// same completion, once the pull request is open, is applied and moves the issue to its task's
// next step (testing, in the default steps this issue walks).
func TestHandoffCompleteWithNoOpenPullRequestRecordsNothing(t *testing.T) {
	github := newHandoffGitHub(t)
	github.set(func(g *handoffGitHub) { g.pullState = "closed" })
	h := newWorkflowHandoffHarness(t, github, io.Discard)
	seedIssueAt(t, h, "LEGION-208", phase.Implementing)
	implementer := newLiveClaim(t, h, "LEGION-208", claim.RoleImplementer)
	written := implementer.writeHandoff("implement", 1)
	complete := func() *httptest.ResponseRecorder {
		t.Helper()
		return h.complete(HandoffCompleteRequest{GrantID: implementer.grant(t), Summary: "implemented", Commit: headSHA, HandoffID: written, HandoffVersion: 1})
	}

	message := refused(t, complete(), http.StatusConflict, "HANDOFF_NO_PULL_REQUEST")
	if want := "no open pull request on acme/widgets legion/LEGION-208; nothing was recorded. Open the pull request and complete again."; message != want {
		t.Fatalf("refusal = %q, want %q", message, want)
	}
	if at, row, pr := handoffRecord(t, h, "LEGION-208"); at != phase.Implementing || row != nil || pr != nil {
		t.Fatalf("after the refusal LEGION-208 is in %s with implementer row %+v and pull request %+v, want implementing with neither", at, row, pr)
	}

	github.set(func(g *handoffGitHub) { g.pullState = "open" })
	completion(t, complete())
	if at, row, pr := handoffRecord(t, h, "LEGION-208"); at != phase.Testing || row == nil || row.HandoffCommit != headSHA || pr == nil || pr.Number != 42 {
		t.Fatalf("after the pull request opened, the same completion left LEGION-208 in %s with implementer row %+v and pull request %+v, want testing at %s on #42", at, row, pr, headSHA)
	}
}

// GitHub failing the read never blocks a completion: the completion is applied as it is with no
// read, the read's failure logged at warn, and the issue waits in implementing for a pull request
// to be recorded, by its opened webhook or the required-checks pass.
func TestHandoffCompleteAppliesTheCompletionWhenGitHubFailsTheRead(t *testing.T) {
	github := newHandoffGitHub(t)
	github.set(func(g *handoffGitHub) { g.fail["pulls"] = http.StatusBadGateway })
	var logs bytes.Buffer
	h := newWorkflowHandoffHarness(t, github, &logs)
	seedIssueAt(t, h, "LEGION-208", phase.Implementing)
	implementer := newLiveClaim(t, h, "LEGION-208", claim.RoleImplementer)
	written := implementer.writeHandoff("implement", 1)

	completion(t, h.complete(HandoffCompleteRequest{GrantID: implementer.grant(t), Summary: "implemented", Commit: headSHA, HandoffID: written, HandoffVersion: 1}))
	if at, row, pr := handoffRecord(t, h, "LEGION-208"); at != phase.Implementing || row == nil || row.HandoffCommit != headSHA || pr != nil {
		t.Fatalf("after the completion LEGION-208 is in %s with implementer row %+v and pull request %+v, want implementing with the completion at %s recorded and no pull request", at, row, pr, headSHA)
	}
	warnings := 0
	for _, line := range strings.Split(logs.String(), "\n") {
		if strings.Contains(line, "level=WARN") && strings.Contains(line, "read the open pull request on a completing implementer's branch") && strings.Contains(line, "status=502") {
			warnings++
		}
	}
	if warnings != 1 {
		t.Fatalf("logged %d warnings naming the failed read, want 1; log:\n%s", warnings, logs.String())
	}
}

// A completion applied with GitHub's read failing is held in implementing (above), and a pull
// request recorded after it moves the issue on it only at the commit it reports: the head its
// handoff record names, which the next step's task names. A pull request that opens at another
// head moves nothing. The implementer's next completion at the held commit is then refused
// HANDOFF_NO_PULL_REQUEST, naming both heads, and records nothing; its completion at the pull
// request's head moves the issue to its task's next step (testing, in the default steps this
// issue walks). A pull request that opens at the held commit moves the issue, as before.
func TestAHeldCompletionWaitsForAPullRequestAtItsOwnHead(t *testing.T) {
	for _, tc := range []struct {
		name   string
		opened string
		want   phase.Phase
	}{
		{"a pull request opened at another head", pushedSHA, phase.Implementing},
		{"a pull request opened at the held commit", headSHA, phase.Testing},
	} {
		t.Run(tc.name, func(t *testing.T) {
			github := newHandoffGitHub(t)
			github.set(func(g *handoffGitHub) { g.fail["pulls"] = http.StatusBadGateway })
			h := newWorkflowHandoffHarness(t, github, io.Discard)
			seedIssueAt(t, h, "LEGION-208", phase.Implementing)
			implementer := newLiveClaim(t, h, "LEGION-208", claim.RoleImplementer)
			complete := func(commit string, version int) *httptest.ResponseRecorder {
				t.Helper()
				return h.complete(HandoffCompleteRequest{GrantID: implementer.grant(t), Summary: "implemented", Commit: commit,
					HandoffID: implementer.writeHandoff("implement", version), HandoffVersion: version})
			}

			completion(t, complete(headSHA, 1))
			if at, row, pr := handoffRecord(t, h, "LEGION-208"); at != phase.Implementing || row == nil || row.HandoffCommit != headSHA || pr != nil {
				t.Fatalf("after the completion GitHub failed the read for, LEGION-208 is in %s with implementer row %+v and pull request %+v, want implementing with the completion at %s held and no pull request",
					at, row, pr, headSHA)
			}

			// The pull request opens, as its webhook tells the workflow.
			applyEntryFact(t, h, handoffEngine(), "opened", intake.PullRequestOpened{Repo: "acme/widgets", Number: 42, Branch: "legion/LEGION-208", Base: "main",
				HeadSHA: tc.opened, UpdatedAt: time.Date(2026, 9, 23, 0, 0, 0, 0, time.UTC)})
			at, row, pr := handoffRecord(t, h, "LEGION-208")
			if at != tc.want || row == nil || row.HandoffCommit != headSHA || pr == nil || pr.State != record.PullRequestOpen || pr.HeadSHA != tc.opened {
				t.Fatalf("after #42 opened at %s, LEGION-208 is in %s with implementer row %+v and pull request %+v, want %s with the completion at %s and #42 open at %s",
					tc.opened, at, row, pr, tc.want, headSHA, tc.opened)
			}
			if tc.want != phase.Implementing {
				return
			}

			// GitHub answers again, and lists #42 open at the head it opened at.
			github.set(func(g *handoffGitHub) {
				delete(g.fail, "pulls")
				g.pullHead = pushedSHA
			})
			message := refused(t, complete(headSHA, 2), http.StatusConflict, "HANDOFF_NO_PULL_REQUEST")
			if want := "the open pull request #42 on acme/widgets legion/LEGION-208 is at head " + pushedSHA + ", not at this completion's commit " + headSHA + "; nothing was recorded. " +
				"If " + pushedSHA + " holds " + headSHA + ", stand on it (`jj -R \"$LEGION_WORKSPACE\" git fetch`, then `jj -R \"$LEGION_WORKSPACE\" new legion/LEGION-208@origin`), write the handoff record with `head` set to " + pushedSHA + ", and complete again. " +
				"If " + headSHA + " is newer, GitHub did not move the pull request onto your push: carry it with an empty commit of your own (`jj -R \"$LEGION_WORKSPACE\" new --no-edit --insert-after @- -m 'LEGION-208: carry the pull request to the pushed commit'`), push it, write the handoff record with `head` set to that new `@-`, and complete there."; message != want {
				t.Fatalf("refusal = %q, want %q", message, want)
			}
			if at, row, _ := handoffRecord(t, h, "LEGION-208"); at != phase.Implementing || row == nil || row.HandoffCommit != headSHA || row.HandoffVersion != 1 {
				t.Fatalf("after the refusal LEGION-208 is in %s with implementer row %+v, want implementing with version 1 at %s still the completion held", at, row, headSHA)
			}

			completion(t, complete(pushedSHA, 3))
			if at, row, pr := handoffRecord(t, h, "LEGION-208"); at != phase.Testing || row == nil || row.HandoffCommit != pushedSHA || row.HandoffVersion != 3 || pr == nil || pr.HeadSHA != pushedSHA {
				t.Fatalf("after the completion at %s, LEGION-208 is in %s with implementer row %+v and pull request %+v, want testing at %s, version 3, on #42 at %s",
					pushedSHA, at, row, pr, pushedSHA, pushedSHA)
			}
		})
	}
}

// A completion applied with GitHub's read failing has only the record to say where its pull
// request stands. With the record holding the pull request open at another head than the
// completion's commit, the completion is held in implementing, as with none recorded, and the
// synchronize that brings the head to its commit moves the issue to its task's next step
// (testing, in the default steps this issue walks).
func TestAnUnreadCompletionWaitsForTheRecordedPullRequestToReachItsCommit(t *testing.T) {
	github := newHandoffGitHub(t)
	github.set(func(g *handoffGitHub) { g.fail["pulls"] = http.StatusBadGateway })
	h := newWorkflowHandoffHarness(t, github, io.Discard)
	seedIssueAt(t, h, "LEGION-208", phase.Implementing)
	seedPullRequest(t, h, "LEGION-208", pushedSHA)
	implementer := newLiveClaim(t, h, "LEGION-208", claim.RoleImplementer)

	completion(t, h.complete(HandoffCompleteRequest{GrantID: implementer.grant(t), Summary: "implemented", Commit: headSHA,
		HandoffID: implementer.writeHandoff("implement", 1), HandoffVersion: 1}))
	if at, row, pr := handoffRecord(t, h, "LEGION-208"); at != phase.Implementing || row == nil || row.HandoffCommit != headSHA || pr == nil || pr.HeadSHA != pushedSHA {
		t.Fatalf("after the completion at %s GitHub failed the read for, LEGION-208 is in %s with implementer row %+v and pull request %+v, want implementing with the completion held and #42 still at %s",
			headSHA, at, row, pr, pushedSHA)
	}

	// The push of the completion's commit reaches the record, as its synchronize tells the workflow.
	applyEntryFact(t, h, handoffEngine(), "synchronize", intake.PullRequestSynchronized{Repo: "acme/widgets", Number: 42, Branch: "legion/LEGION-208",
		Base: "main", Before: pushedSHA, HeadSHA: headSHA, UpdatedAt: time.Date(2026, 9, 23, 0, 0, 0, 0, time.UTC)})
	if at, row, pr := handoffRecord(t, h, "LEGION-208"); at != phase.Testing || row == nil || row.HandoffCommit != headSHA || pr == nil || pr.HeadSHA != headSHA {
		t.Fatalf("after #42 moved to %s, LEGION-208 is in %s with implementer row %+v and pull request %+v, want testing at %s on #42 at %s",
			headSHA, at, row, pr, headSHA, headSHA)
	}
}

// The opened a completion's own read of GitHub applies ahead of that completion tells the
// architect nothing of the completion the issue holds at another commit: the completion in the
// same request decides. Held at headSHA with no pull request recorded, the implementer's completion
// at the head GitHub shows the pull request open at moves the issue to its task's next step
// (testing, in the default steps this issue walks), and no pull-request-missing is queued.
func TestACompletionsOwnReadTellsNothingOfTheCompletionItReplaces(t *testing.T) {
	github := newHandoffGitHub(t)
	github.set(func(g *handoffGitHub) { g.fail["pulls"] = http.StatusBadGateway })
	h := newWorkflowHandoffHarness(t, github, io.Discard)
	seedIssueAt(t, h, "LEGION-208", phase.Implementing)
	implementer := newLiveClaim(t, h, "LEGION-208", claim.RoleImplementer)
	complete := func(commit string, version int) *httptest.ResponseRecorder {
		t.Helper()
		return h.complete(HandoffCompleteRequest{GrantID: implementer.grant(t), Summary: "implemented", Commit: commit,
			HandoffID: implementer.writeHandoff("implement", version), HandoffVersion: version})
	}
	completion(t, complete(headSHA, 1))
	if at, row, pr := handoffRecord(t, h, "LEGION-208"); at != phase.Implementing || row == nil || row.HandoffCommit != headSHA || pr != nil {
		t.Fatalf("after the completion GitHub failed the read for, LEGION-208 is in %s with implementer row %+v and pull request %+v, want implementing with the completion at %s held and no pull request",
			at, row, pr, headSHA)
	}

	// The implementer opens #42 at a later push and completes there before its opened webhook
	// arrives: GitHub answers again, listing #42 open at that head.
	github.set(func(g *handoffGitHub) {
		delete(g.fail, "pulls")
		g.pullHead = pushedSHA
	})
	completion(t, complete(pushedSHA, 2))
	if at, row, pr := handoffRecord(t, h, "LEGION-208"); at != phase.Testing || row == nil || row.HandoffCommit != pushedSHA || pr == nil || pr.HeadSHA != pushedSHA {
		t.Fatalf("after the completion at %s, LEGION-208 is in %s with implementer row %+v and pull request %+v, want testing at %s on #42 at %s",
			pushedSHA, at, row, pr, pushedSHA, pushedSHA)
	}
	var told int
	if err := h.store.Pool().QueryRow(context.Background(), `select count(*) from outbox
		where issue = 'LEGION-208' and kind = 'notice' and payload->>'kind' = 'pull-request-missing'`).Scan(&told); err != nil {
		t.Fatalf("count the pull-request-missing notices: %v", err)
	}
	if told != 0 {
		t.Fatalf("the architect was told pull-request-missing %d times, want none: the completion that moved the issue came in the request whose read applied #42's opened", told)
	}
}

// recordPullRequest records LEGION-208's pull request #42 on acme/widgets in state, at headSHA.
func recordPullRequest(t *testing.T, h *harness, state record.PullRequestState) {
	t.Helper()
	recorded := record.PullRequest{State: state, Issue: "LEGION-208", Repo: "acme/widgets", Number: 42, Branch: "legion/LEGION-208", HeadSHA: headSHA, Failing: []string{}}
	if err := store.Transact(context.Background(), h.store.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		return record.NewStore().PutPullRequest(context.Background(), tx, recorded)
	}); err != nil {
		t.Fatalf("record the %s pull request: %v", state, err)
	}
}

// A recorded pull request closed without merging is no open one: with none open on GitHub the
// completion is refused naming it, since its close told the architect, which decides the issue's
// phase, and nothing is recorded.
func TestHandoffCompleteNamesTheClosedPullRequestTheRecordHolds(t *testing.T) {
	github := newHandoffGitHub(t)
	github.set(func(g *handoffGitHub) { g.pullState = "closed" })
	h := newWorkflowHandoffHarness(t, github, io.Discard)
	seedIssueAt(t, h, "LEGION-208", phase.Implementing)
	recordPullRequest(t, h, record.PullRequestClosed)
	_, _, before := handoffRecord(t, h, "LEGION-208")
	implementer := newLiveClaim(t, h, "LEGION-208", claim.RoleImplementer)
	written := implementer.writeHandoff("implement", 1)

	message := refused(t, h.complete(HandoffCompleteRequest{GrantID: implementer.grant(t), Summary: "implemented", Commit: headSHA, HandoffID: written, HandoffVersion: 1}), http.StatusConflict, "HANDOFF_NO_PULL_REQUEST")
	want := "no open pull request on acme/widgets legion/LEGION-208; nothing was recorded. Open the pull request and complete again. pull request #42 is closed; your architect was told and decides this issue's phase."
	if message != want {
		t.Fatalf("refusal = %q, want %q", message, want)
	}
	at, row, pr := handoffRecord(t, h, "LEGION-208")
	if at != phase.Implementing || row != nil || !reflect.DeepEqual(pr, before) {
		t.Fatalf("after the refusal LEGION-208 is in %s with implementer row %+v and pull request %+v, want implementing with no row and the record as it was, %+v", at, row, pr, before)
	}
}

// A pull request merged while the issue was in implementing told the architect (pr-merged), and
// the workflow runs on: GitHub lists no open pull request on the branch, and the completion is
// applied and moves the issue to its task's next step (testing, in the default steps this issue
// walks) on the merged record, where a refusal would leave it in implementing with nothing
// recorded and nobody told.
func TestHandoffCompleteOnAMergedPullRequestMovesTheIssueToTesting(t *testing.T) {
	github := newHandoffGitHub(t)
	github.set(func(g *handoffGitHub) { g.pullState, g.merged = "closed", true })
	h := newWorkflowHandoffHarness(t, github, io.Discard)
	seedIssueAt(t, h, "LEGION-208", phase.Implementing)
	recordPullRequest(t, h, record.PullRequestMerged)
	implementer := newLiveClaim(t, h, "LEGION-208", claim.RoleImplementer)
	written := implementer.writeHandoff("implement", 1)

	completion(t, h.complete(HandoffCompleteRequest{GrantID: implementer.grant(t), Summary: "implemented", Commit: headSHA, HandoffID: written, HandoffVersion: 1}))
	at, row, pr := handoffRecord(t, h, "LEGION-208")
	if at != phase.Testing || row == nil || row.HandoffCommit != headSHA || pr == nil || pr.State != record.PullRequestMerged || pr.Number != 42 {
		t.Fatalf("after the completion LEGION-208 is in %s with implementer row %+v and pull request %+v, want testing at %s on #42 still merged", at, row, pr, headSHA)
	}
}

// A file-backed phase's completion is held to the handoff record it names, read back from
// Dispatch: the record must be the issue's, of the phase's word, at the version reported, and
// written by the claim's own session. Every refusal is made before the fact is applied, so nothing
// is recorded, and the corrected completion - a planner's here, which names no commit - is then
// applied under the same key.
func TestHandoffCompleteHoldsTheCompletionToTheRecordItNames(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		code   string
		// request builds the refused completion from the planner's own record, plan version 1.
		request func(h *harness, own string) HandoffCompleteRequest
		// dispatchErr is Dispatch's answer to the read instead of the record.
		dispatchErr error
		// says is a part of the refusal's sentence.
		says []string
	}{
		{
			name: "no record", status: http.StatusBadRequest, code: "HANDOFF_RECORD_REQUIRED",
			request: func(*harness, string) HandoffCompleteRequest { return HandoffCompleteRequest{} },
			says:    []string{"dispatch handoff-write --issue LEGION-208 --phase plan"},
		},
		{
			name: "no version", status: http.StatusBadRequest, code: "HANDOFF_RECORD_REQUIRED",
			request: func(_ *harness, own string) HandoffCompleteRequest { return HandoffCompleteRequest{HandoffID: own} },
		},
		{
			name: "a record Dispatch does not have", status: http.StatusNotFound, code: "HANDOFF_RECORD_NOT_FOUND",
			request: func(*harness, string) HandoffCompleteRequest {
				return HandoffCompleteRequest{HandoffID: "00000000-0000-0000-0000-000000000001", HandoffVersion: 1}
			},
			says: []string{"Dispatch has no handoff record 00000000-0000-0000-0000-000000000001", "dispatch handoff-read --issue LEGION-208 --phase plan"},
		},
		{
			name: "another issue's record", status: http.StatusConflict, code: "HANDOFF_RECORD_MISMATCH",
			request: func(h *harness, _ string) HandoffCompleteRequest {
				return HandoffCompleteRequest{HandoffID: h.writeHandoffAs("LEGION-209", "plan", 1, "ses_planner_LEGION-208"), HandoffVersion: 1}
			},
			says: []string{"version 1 of LEGION-209's plan handoff"},
		},
		{
			name: "another phase's record", status: http.StatusConflict, code: "HANDOFF_RECORD_MISMATCH",
			request: func(h *harness, _ string) HandoffCompleteRequest {
				return HandoffCompleteRequest{HandoffID: h.writeHandoffAs("LEGION-208", "implement", 1, "ses_planner_LEGION-208"), HandoffVersion: 1}
			},
			says: []string{"LEGION-208's implement handoff", "LEGION-208's plan handoff at version 1"},
		},
		{
			name: "another version than the record's", status: http.StatusConflict, code: "HANDOFF_RECORD_MISMATCH",
			request: func(_ *harness, own string) HandoffCompleteRequest {
				return HandoffCompleteRequest{HandoffID: own, HandoffVersion: 2}
			},
			says: []string{"is version 1 of LEGION-208's plan handoff", "at version 2"},
		},
		{
			name: "a record another session wrote", status: http.StatusForbidden, code: "HANDOFF_SESSION_MISMATCH",
			request: func(h *harness, _ string) HandoffCompleteRequest {
				return HandoffCompleteRequest{HandoffID: h.writeHandoffAs("LEGION-208", "plan", 1, "ses_someone_else"), HandoffVersion: 1}
			},
			says: []string{"written by session ses_someone_else, not by this claim's session ses_planner_LEGION-208", "dispatch handoff-write --issue LEGION-208 --phase plan"},
		},
		{
			name: "a record carried from before handoffs moved to Dispatch, under the daemon's session", status: http.StatusForbidden, code: "HANDOFF_SESSION_MISMATCH",
			request: func(h *harness, _ string) HandoffCompleteRequest {
				return HandoffCompleteRequest{HandoffID: h.writeHandoffAs("LEGION-208", "plan", 1, "legion-daemon:LEGION"), HandoffVersion: 1}
			},
			says: []string{"the daemon's own session legion-daemon:LEGION", "this claim's session ses_planner_LEGION-208", "read it with `dispatch handoff-read --issue LEGION-208 --phase plan`", "write it again with `dispatch handoff-write --issue LEGION-208 --phase plan"},
		},
		{
			// A person's record whose actor id happens to be the claim's session is still no
			// session's: the kind is held as well as the id.
			name: "a record no session wrote", status: http.StatusForbidden, code: "HANDOFF_SESSION_MISMATCH",
			request: func(h *harness, _ string) HandoffCompleteRequest {
				const id = "handoff-by-a-person"
				h.handoffs.handoffs[id] = dispatch.Handoff{ID: id, IssueKey: "LEGION-208", Phase: "plan", Version: 1, Author: dispatch.HandoffAuthor{Kind: "user", ID: "ses_planner_LEGION-208"}}
				return HandoffCompleteRequest{HandoffID: id, HandoffVersion: 1}
			},
			says: []string{"written by user ses_planner_LEGION-208"},
		},
		{
			name: "Dispatch answering 503", status: http.StatusBadGateway, code: "DISPATCH_READ_FAILED",
			request: func(_ *harness, own string) HandoffCompleteRequest {
				return HandoffCompleteRequest{HandoffID: own, HandoffVersion: 1}
			},
			dispatchErr: &dispatch.Error{Status: http.StatusServiceUnavailable, Message: "database unavailable"},
			says:        []string{"database unavailable", "complete again once Dispatch answers"},
		},
		{
			name: "Dispatch not answering", status: http.StatusBadGateway, code: "DISPATCH_READ_FAILED",
			request: func(_ *harness, own string) HandoffCompleteRequest {
				return HandoffCompleteRequest{HandoffID: own, HandoffVersion: 1}
			},
			dispatchErr: &dispatch.TransientError{Err: errors.New("dial tcp: connection refused")},
			says:        []string{"connection refused", "complete again once Dispatch answers"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, facts := newHandoffHarness(t, newHandoffGitHub(t), nil, nil)
			seedIssueAt(t, h, "LEGION-208", phase.Planning)
			planner := newLiveClaim(t, h, "LEGION-208", claim.RolePlanner)
			own := planner.writeHandoff("plan", 1)
			request := tc.request(h, own)
			request.GrantID, request.Summary = planner.grant(t), "planned"
			h.handoffs.handoffErr = tc.dispatchErr
			message := refused(t, h.complete(request), tc.status, tc.code)
			for _, want := range tc.says {
				if !strings.Contains(message, want) {
					t.Fatalf("refusal %q does not say %q", message, want)
				}
			}
			if got := facts.recorded(); len(got) != 0 {
				t.Fatalf("handoff facts = %#v, want none for a refused record", got)
			}

			h.handoffs.handoffErr = nil
			completion(t, h.complete(HandoffCompleteRequest{GrantID: planner.grant(t), Summary: "planned", HandoffID: own, HandoffVersion: 1}))
			if fact := lastCompletion(t, facts); fact.Role != claim.RolePlanner || fact.HandoffRecord != own || fact.HandoffVersion != 1 || fact.Commit != "" {
				t.Fatalf("the corrected completion = %+v, want the planner's naming %s version 1 with no commit", fact, own)
			}
		})
	}
}

// A completion that arrives after the issue has left its role's phase - the reviewer's, once its
// own request for changes moved the issue to implementing - is of the phase the role left, and the
// engine records it there for the next phase to read (workflow's leftItsPhase). So the route reads
// its record back against that phase's word and the claim's session, as it reads a current
// completion's: a record of another issue or of another phase is refused before the fact and
// nothing is recorded, and the reviewer's own new review record is recorded on its row.
func TestHandoffCompleteHoldsALateCompletionToTheRecordOfThePhaseItLeft(t *testing.T) {
	for _, tc := range []struct {
		name string
		// record is the record the late completion names, written under the reviewer's session.
		record func(h *harness, reviewer liveClaim) string
		// code is the refusal, "" for a completion recorded; says is a part of its sentence.
		code, says string
	}{
		{
			name: "another issue's review record", code: "HANDOFF_RECORD_MISMATCH", says: "version 1 of LEGION-209's review handoff",
			record: func(h *harness, reviewer liveClaim) string {
				return h.writeHandoffAs("LEGION-209", "review", 1, reviewer.session)
			},
		},
		{
			name: "a record of another phase", code: "HANDOFF_RECORD_MISMATCH", says: "LEGION-208's implement handoff",
			record: func(_ *harness, reviewer liveClaim) string { return reviewer.writeHandoff("implement", 1) },
		},
		{
			name:   "its own new review record",
			record: func(_ *harness, reviewer liveClaim) string { return reviewer.writeHandoff("review", 1) },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newWorkflowHandoffHarness(t, newHandoffGitHub(t), io.Discard)
			seedIssueAt(t, h, "LEGION-208", phase.Implementing)
			seedEntry(t, h, "LEGION-208", claim.RoleReviewer, 1)
			reviewer := newLiveClaim(t, h, "LEGION-208", claim.RoleReviewer)
			named := tc.record(h, reviewer)
			recorder := h.complete(HandoffCompleteRequest{GrantID: reviewer.grant(t), Summary: "reviewed", HandoffID: named, HandoffVersion: 1})
			if tc.code == "" {
				completion(t, recorder)
				if row := phaseRowOf(t, h, "LEGION-208", claim.RoleReviewer); row == nil || row.HandoffRecord != named || row.HandoffVersion != 1 {
					t.Fatalf("the reviewer's row after its late completion = %+v, want it naming %s version 1", row, named)
				}
			} else {
				if message := refused(t, recorder, http.StatusConflict, tc.code); !strings.Contains(message, tc.says) {
					t.Fatalf("refusal %q does not say %q", message, tc.says)
				}
				if row := phaseRowOf(t, h, "LEGION-208", claim.RoleReviewer); row != nil && row.Completed() {
					t.Fatalf("the reviewer's row after the refusal = %+v, want nothing recorded", row)
				}
			}
			assertIssuePhase(t, h, phase.Implementing)
		})
	}
}

// The reviewer's own approval moves the issue on as well: the review event takes reviewing to the
// task's next step, accepting in the default steps this issue walks, the architect's sign-off and
// a phase that ends with no handoff record, before the reviewer's completion lands. That
// completion is still of reviewing, the phase the reviewer left, so the route reads its own new
// review record back against reviewing's word rather than refusing a record for accepting, and
// the engine records it on the reviewer's row and leaves the issue in accepting for the architect.
func TestHandoffCompleteRecordsALateCompletionOfReviewingWhileTheIssueIsAccepting(t *testing.T) {
	h := newWorkflowHandoffHarness(t, newHandoffGitHub(t), io.Discard)
	seedIssueAt(t, h, "LEGION-208", phase.Accepting)
	seedApproval(t, h, "LEGION-208", "ccddee")
	reviewer := newLiveClaim(t, h, "LEGION-208", claim.RoleReviewer)
	markPhaseStarted(t, h, "LEGION-208", claim.RoleReviewer)
	own := reviewer.writeHandoff("review", 1)
	completion(t, h.complete(HandoffCompleteRequest{GrantID: reviewer.grant(t), Summary: "approved", HandoffID: own, HandoffVersion: 1}))
	if row := phaseRowOf(t, h, "LEGION-208", claim.RoleReviewer); row == nil || row.HandoffRecord != own || row.HandoffVersion != 1 {
		t.Fatalf("the reviewer's row after its late completion = %+v, want it naming %s version 1", row, own)
	}
	assertIssuePhase(t, h, phase.Accepting)
}

// markPhaseStarted adds the durable start without replacing a fixture's review decision.
func markPhaseStarted(t *testing.T, h *harness, issue string, role claim.Role) {
	t.Helper()
	if _, err := h.store.Pool().Exec(t.Context(), "update phases set entry = 1, entry_task = 'review this change' where issue = $1 and role = $2", issue, string(role)); err != nil {
		t.Fatal(err)
	}
}

// A completion of a phase its role has left that names no record — its commit alone, as the
// `legion` tool sent one before it read the record of the phase the role left — is not asked for
// a record: the engine decides it as every completion of a phase the role no longer works
// (workflow's leftItsPhase). A tester whose completion of testing was taken, and moved the issue
// to reviewing, and a tester of an issue held from testing are each answered
// HANDOFF_NOT_CURRENT_PHASE, and the tester's row and the issue's phase stay as they stood.
func TestHandoffCompleteAnswersALeftCompletionNamingNoRecordAsNoLongerTheRolesPhase(t *testing.T) {
	for _, tc := range []struct {
		name string
		// stand moves LEGION-208 from testing, its tester working, to where the late completion
		// finds it, and answers that phase.
		stand func(t *testing.T, h *harness, tester liveClaim) phase.Phase
	}{
		{
			name: "its completion of testing taken, the issue in reviewing",
			stand: func(t *testing.T, h *harness, tester liveClaim) phase.Phase {
				completion(t, h.complete(HandoffCompleteRequest{GrantID: tester.grant(t), Summary: "tests pass", Verdict: "pass",
					Commit: headSHA, HandoffID: tester.writeHandoff("test", 1), HandoffVersion: 1}))
				return phase.Reviewing
			},
		},
		{
			name: "the issue held from testing",
			stand: func(t *testing.T, h *harness, _ liveClaim) phase.Phase {
				holdFrom(t, h, "LEGION-208", phase.Testing)
				return phase.Held
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newWorkflowHandoffHarness(t, newHandoffGitHub(t), io.Discard)
			seedIssueAt(t, h, "LEGION-208", phase.Testing)
			seedPullRequest(t, h, "LEGION-208", headSHA)
			tester := newLiveClaim(t, h, "LEGION-208", claim.RoleTester)
			at := tc.stand(t, h, tester)
			assertIssuePhase(t, h, at)
			before := phaseRowOf(t, h, "LEGION-208", claim.RoleTester)

			refused(t, h.complete(HandoffCompleteRequest{GrantID: tester.grant(t), Summary: "tests pass", Verdict: "pass", Commit: headSHA}),
				http.StatusConflict, "HANDOFF_NOT_CURRENT_PHASE")
			if after := phaseRowOf(t, h, "LEGION-208", claim.RoleTester); !reflect.DeepEqual(after, before) {
				t.Fatalf("the tester's row after the refusal = %+v, want it as it stood, %+v", after, before)
			}
			assertIssuePhase(t, h, at)
		})
	}
}

// An implementer whose issue has left implementing completes it in the shape the `legion` tool
// sends for an implement record that names no head, or for none at all: the commit its shared
// workspace stands on, a sibling role's, and no record (pi-shared's handoff-record.ts, its module
// doc's left-phase rule). The engine decides it as every completion of a left phase that names no
// record (workflow's leftItsPhase): an implementer that left implementing before it completed - it
// moved the issue back to planning - would have its completion recorded, so one naming no record
// is answered HANDOFF_RECORD_REQUIRED, and one whose completion of implementing was taken is
// answered HANDOFF_NOT_CURRENT_PHASE. The implementer's row stays as it stood either way, so the
// sibling's commit is never recorded as the implementer's handoff commit.
func TestHandoffCompleteRefusesAnImplementersLeftCompletionNamingNoRecord(t *testing.T) {
	sibling := strings.Repeat("c0de", 10)
	for _, tc := range []struct {
		name string
		// stand moves LEGION-208 from implementing, its implementer working, to where the late
		// completion finds it, and answers that phase.
		stand func(t *testing.T, h *harness, implementer liveClaim) phase.Phase
		code  string
	}{
		{
			name: "it left implementing before it completed, moving the issue back to planning",
			stand: func(t *testing.T, h *harness, implementer liveClaim) phase.Phase {
				if moved := h.request(http.MethodPost, "/legion/v1/phase/backward", PhaseBackwardRequest{
					GrantID: implementer.grant(t), To: phase.Planning, Reason: "the plan misses a case",
				}, nil); moved.Code != http.StatusOK {
					t.Fatalf("the implementer's backward move to planning = %d: %s", moved.Code, moved.Body)
				}
				return phase.Planning
			},
			code: "HANDOFF_RECORD_REQUIRED",
		},
		{
			name: "its completion of implementing taken, the issue in testing",
			stand: func(t *testing.T, h *harness, implementer liveClaim) phase.Phase {
				completion(t, h.complete(HandoffCompleteRequest{GrantID: implementer.grant(t), Summary: "implemented",
					Commit: headSHA, HandoffID: implementer.writeHandoff("implement", 1), HandoffVersion: 1}))
				return phase.Testing
			},
			code: "HANDOFF_NOT_CURRENT_PHASE",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newWorkflowHandoffHarness(t, newHandoffGitHub(t), io.Discard)
			seedIssueAt(t, h, "LEGION-208", phase.Implementing)
			seedPullRequest(t, h, "LEGION-208", headSHA)
			seedEntry(t, h, "LEGION-208", claim.RoleImplementer, 1)
			implementer := newLiveClaim(t, h, "LEGION-208", claim.RoleImplementer)
			at := tc.stand(t, h, implementer)
			assertIssuePhase(t, h, at)
			before := phaseRowOf(t, h, "LEGION-208", claim.RoleImplementer)

			// The row is read before the answer, so a completion that was recorded shows what it
			// recorded.
			recorder := h.complete(HandoffCompleteRequest{GrantID: implementer.grant(t), Summary: "implemented", Commit: sibling})
			if after := phaseRowOf(t, h, "LEGION-208", claim.RoleImplementer); !reflect.DeepEqual(after, before) {
				t.Fatalf("the implementer's row after its completion at %s (answered %d) = %+v, want it as it stood, %+v", sibling, recorder.Code, after, before)
			}
			refused(t, recorder, http.StatusConflict, tc.code)
			assertIssuePhase(t, h, at)
		})
	}
}

func TestHandoffCompleteEnforcesRoleSpecificFieldsAndDeduplicatesTheRecord(t *testing.T) {
	github := newHandoffGitHub(t)
	h, facts := newHandoffHarness(t, github, nil, nil)
	seedIssueAt(t, h, "LEGION-208", phase.Testing)

	tester := newLiveClaim(t, h, "LEGION-208", claim.RoleTester)
	written := tester.writeHandoff("test", 1)
	refused(t, h.complete(HandoffCompleteRequest{GrantID: tester.grant(t), Summary: "ran the suite", HandoffID: written, HandoffVersion: 1}), http.StatusBadRequest, "TESTER_VERDICT_REQUIRED")

	implementer := newLiveClaim(t, h, "LEGION-208", claim.RoleImplementer)
	refused(t, h.complete(HandoffCompleteRequest{GrantID: implementer.grant(t), Summary: "implemented", Verdict: "pass", Commit: "bbccdd"}), http.StatusBadRequest, "VERDICT_ROLE_FORBIDDEN")

	request := HandoffCompleteRequest{GrantID: tester.grant(t), Summary: "tests pass", Verdict: "pass", HandoffID: written, HandoffVersion: 1}
	completion(t, h.complete(request))
	// A retried completion of the same phase naming the same record changes nothing, and says so.
	request.GrantID = tester.grant(t)
	if message := refused(t, h.complete(request), http.StatusConflict, "HANDOFF_ALREADY_RECORDED"); !strings.Contains(message, "naming handoff record "+written+" (test version 1)") {
		t.Fatalf("refusal = %q, want it to name the record", message)
	}
	got := facts.recorded()
	if len(got) != 1 {
		t.Fatalf("handoff facts = %#v, want one deduplicated fact", got)
	}
	fact, ok := got[0].(intake.HandoffComplete)
	if !ok || fact.Role != claim.RoleTester || fact.Verdict != "pass" || fact.HandoffRecord != written || fact.Commit != "" {
		t.Fatalf("handoff fact = %#v", got[0])
	}
}

// The implementer's retro writes no handoff, so it reports the commit the workspace stands on, the
// one its implementing round already reported: the completion is retro's own, not a repeat. Retro
// ends with no handoff record, and a completion naming one is refused. Each completion rates the
// plan, as a retro from a plugin at PlanRatingContract must (handoff_rating_test.go).
func TestHandoffCompleteRecordsRetroAtTheCommitItStandsOn(t *testing.T) {
	github := newHandoffGitHub(t)
	h, facts := newHandoffHarness(t, github, nil, nil)
	implementer := newLiveClaim(t, h, "LEGION-208", claim.RoleImplementer)
	seedIssueAt(t, h, "LEGION-208", phase.Retro)
	named := refused(t, h.complete(HandoffCompleteRequest{GrantID: implementer.grant(t), Summary: "retro done", Commit: "c0ffee", HandoffID: implementer.writeHandoff("implement", 3), HandoffVersion: 3,
		PlanRating: new(4), PlanReason: new("The plan fit the work.")}),
		http.StatusConflict, "HANDOFF_RECORD_MISMATCH")
	if !strings.Contains(named, "phase retro of LEGION-208 ends with no handoff record") {
		t.Fatalf("retro naming a record was refused with %q; want the phase named", named)
	}
	recorder := h.complete(HandoffCompleteRequest{GrantID: implementer.grant(t), Summary: "retro done", Commit: "c0ffee",
		PlanRating: new(4), PlanReason: new("The plan fit the work.")})
	if recorder.Code != http.StatusOK {
		t.Fatalf("retro handoff = %d: %s", recorder.Code, recorder.Body)
	}
	got := facts.recorded()
	if len(got) != 1 {
		t.Fatalf("handoff facts = %#v, want the retro completion", got)
	}
	if fact, ok := got[0].(intake.HandoffComplete); !ok || fact.Summary != "retro done" || fact.Commit != "c0ffee" || fact.HandoffRecord != "" {
		t.Fatalf("handoff fact = %#v, want summary %q at c0ffee naming no record", got[0], "retro done")
	}
	if served := github.serves(); len(served) != 0 {
		t.Fatalf("GitHub was asked for %v, want nothing for a phase whose completion reads no pull request", served)
	}
}

// checkOpenedAt is when seedCheck's production check opened: its identity
// (record.ProductionCheck.ID), which the look's own task carries and the route holds a report to.
var checkOpenedAt = time.Date(2026, 10, 19, 6, 0, 0, 0, time.UTC)

// checkLookID is the look id seedCheck's check holds for its current look, look 2, the id the
// look's own task gives and its report gives back (record.ProductionCheck.CurrentLookID): 26
// base32 characters, as workflow's startLook makes one with crypto/rand's Text.
const checkLookID = "SEEDEDLOOKIDOFLOOKTWOABCDE"

// seedCheck records key's production check on acme/widgets#42 at look 2 — open, with its look
// open, unless closed — as the close and a pending first look leave it, with checkLookID as the
// id of look 2. role is the role the check records as its own (record.ProductionCheck.Role), the
// one whose reports it takes, and last marks the check's last look, after which no look follows.
func seedCheck(t *testing.T, h *harness, key string, role claim.Role, closed, last bool) {
	t.Helper()
	opened := checkOpenedAt
	woke := opened.Add(time.Hour)
	check := record.ProductionCheck{
		Issue: key, Project: testProject, Tree: key, Repo: "acme/widgets", Number: 42, MergeSHA: "a1b2c3d4e5f6a7b8c9d0a1b2c3d4e5f6a7b8c9d0",
		OpenedAt: opened, BoundAt: opened.Add(336 * time.Hour), Role: role, Looks: 2, LookOpen: true, LookWakeAt: &woke,
		LastWakeKind: "check wake", LastWakeDetail: "the deploy of the merge commit", LastWakeAt: &woke, Last: last,
		LookID: checkLookID, LookIDLook: 2, LookIDOpenedAt: opened,
	}
	if closed {
		check.LookOpen, check.ClosedAt, check.Outcome = false, &woke, record.CheckRecorded
	}
	err := store.Transact(context.Background(), h.store.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		return record.NewStore().PutProductionCheck(context.Background(), tx, check)
	})
	if err != nil {
		t.Fatalf("seed the production check of %s: %v", key, err)
	}
}

// checkWakeAt is the time a pending report of these tests names for its next look; the route
// reads that a pending names one, and the engine, which clamps it, is not in this harness.
var checkWakeAt = time.Date(2026, 10, 19, 9, 0, 0, 0, time.UTC)

// sameCheckReport says whether got is want, comparing the reports' wake times and check instants
// as instants: the report travels as JSON, so the fact the route applies carries a pointer of its
// own, and the check's OpenedAt is the one the store read back.
func sameCheckReport(got, want intake.CheckReport) bool {
	if (got.WakeAt == nil) != (want.WakeAt == nil) || (got.WakeAt != nil && !got.WakeAt.Equal(*want.WakeAt)) {
		return false
	}
	if !got.OpenedAt.Equal(want.OpenedAt) {
		return false
	}
	got.WakeAt, want.WakeAt = nil, nil
	got.OpenedAt, want.OpenedAt = time.Time{}, time.Time{}
	return got == want
}

// lastCheckReport is the newest check report facts recorded.
func lastCheckReport(t *testing.T, facts *factRecorder) intake.CheckReport {
	t.Helper()
	recorded := facts.recorded()
	if len(recorded) == 0 {
		t.Fatal("no fact reached the intake")
	}
	fact, ok := recorded[len(recorded)-1].(intake.CheckReport)
	if !ok {
		t.Fatalf("the fact recorded is %T, want a check report", recorded[len(recorded)-1])
	}
	return fact
}

// checkOpenedAt selects the check path. The role and the look id then identify which look the
// report records: the look the id names, the check's current one. The look pushed nothing, so it
// carries no commit, and it names one of the three verdicts. No phase run or GitHub read chooses
// the report kind. A repeated report of the same look and verdict is answered as already
// received.
func TestHandoffCompleteRecordsACheckReportOfTheOpenLookWithoutACommit(t *testing.T) {
	github := newHandoffGitHub(t)
	h, facts := newHandoffHarness(t, github, nil, nil)
	seedIssueAt(t, h, "LEGION-208", phase.Done)
	seedCheck(t, h, "LEGION-208", claim.RoleImplementer, false, false)
	implementer := newCheckLookClaim(t, h, "LEGION-208", claim.RoleImplementer, 2)
	token := implementer.token

	for _, verdict := range []string{"pending", "fail", "pass"} {
		report := HandoffCompleteRequest{GrantID: implementer.grant(t), Summary: "looked: " + verdict, Verdict: verdict, CheckOpenedAt: &checkOpenedAt, LookID: checkLookID}
		want := intake.CheckReport{Issue: "LEGION-208", Claim: token, Look: 2, OpenedAt: checkOpenedAt, Verdict: verdict, Summary: "looked: " + verdict}
		if verdict == "pending" {
			report.WakeAt, want.WakeAt = &checkWakeAt, &checkWakeAt
		}
		completion(t, h.complete(report))
		if got := lastCheckReport(t, facts); !sameCheckReport(got, want) {
			t.Fatalf("check report = %+v, want %+v", got, want)
		}
	}
	if got := facts.recorded(); len(got) != 3 {
		t.Fatalf("facts = %#v, want the three reports", got)
	}
	if message := refused(t, h.complete(HandoffCompleteRequest{GrantID: implementer.grant(t), Summary: "looked again", Verdict: "pass", CheckOpenedAt: &checkOpenedAt, LookID: checkLookID}), http.StatusConflict, "HANDOFF_ALREADY_RECORDED"); !strings.Contains(message, "look 2") {
		t.Fatalf("refusal = %q, want it to name the look", message)
	}
	if got := facts.recorded(); len(got) != 3 {
		t.Fatalf("facts = %#v, want the repeated report deduplicated", got)
	}
	github.mu.Lock()
	defer github.mu.Unlock()
	if len(github.bearers) != 0 {
		t.Fatalf("GitHub was called %d times for a check report, want never", len(github.bearers))
	}
}

// A check report names its verdict: one of pass, pending or fail, and nothing else, with nothing
// recorded otherwise.
func TestHandoffCompleteRefusesACheckReportWithoutOneOfTheThreeVerdicts(t *testing.T) {
	h, facts := newHandoffHarness(t, newHandoffGitHub(t), nil, nil)
	seedIssueAt(t, h, "LEGION-208", phase.Done)
	seedCheck(t, h, "LEGION-208", claim.RoleImplementer, false, false)
	implementer := newCheckLookClaim(t, h, "LEGION-208", claim.RoleImplementer, 2)

	for _, verdict := range []string{"", "maybe"} {
		if message := refused(t, h.complete(HandoffCompleteRequest{GrantID: implementer.grant(t), Summary: "looked", Verdict: verdict, CheckOpenedAt: &checkOpenedAt, LookID: checkLookID}), http.StatusBadRequest, "CHECK_VERDICT_REQUIRED"); message != "a production check report names a verdict of pass, pending or fail" {
			t.Fatalf("refusal of verdict %q = %q, want the three named", verdict, message)
		}
	}
	if got := facts.recorded(); len(got) != 0 {
		t.Fatalf("facts = %#v, want none", got)
	}
}

// A call naming checkOpenedAt reports no check when none is open, whether none ever opened or
// an earlier look closed it. The route refuses it before any fact and never falls back to the
// phase path.
func TestHandoffCompleteRefusesALooksCallWhereNoCheckIsOpen(t *testing.T) {
	h, facts := newHandoffHarness(t, newHandoffGitHub(t), nil, nil)
	seedIssueAt(t, h, "LEGION-208", phase.Done)
	implementer := newLiveClaim(t, h, "LEGION-208", claim.RoleImplementer)
	implementer.worksLook(t, 2, checkOpenedAt)

	if message := refused(t, h.complete(HandoffCompleteRequest{GrantID: implementer.grant(t), Summary: "looked", Verdict: "pass", CheckOpenedAt: &checkOpenedAt, LookID: checkLookID}), http.StatusConflict, "CHECK_NOT_OPEN"); !strings.Contains(message, "no open production check opened at") {
		t.Fatalf("refusal with no check = %q", message)
	}
	seedCheck(t, h, "LEGION-208", claim.RoleImplementer, true, false)
	refused(t, h.complete(HandoffCompleteRequest{GrantID: implementer.grant(t), Summary: "looked", Verdict: "pass", CheckOpenedAt: &checkOpenedAt, LookID: checkLookID}), http.StatusConflict, "CHECK_NOT_OPEN")
	if got := facts.recorded(); len(got) != 0 {
		t.Fatalf("facts = %#v, want none", got)
	}
}

// The engine's refusal of a check report — a new look started between the route's read and the
// report's fact — is answered as the engine wrote it.
func TestHandoffCompleteAnswersTheEnginesRefusalOfACheckReport(t *testing.T) {
	h, _ := newHandoffHarness(t, newHandoffGitHub(t), nil, &intake.Refusal{Status: http.StatusConflict, Code: "CHECK_LOOK_NOT_OPEN", Message: "look 2 of LEGION-208's production check is not open"})
	seedIssueAt(t, h, "LEGION-208", phase.Done)
	seedCheck(t, h, "LEGION-208", claim.RoleImplementer, false, false)
	implementer := newCheckLookClaim(t, h, "LEGION-208", claim.RoleImplementer, 2)

	if message := refused(t, h.complete(HandoffCompleteRequest{GrantID: implementer.grant(t), Summary: "looked", Verdict: "pending", WakeAt: &checkWakeAt, CheckOpenedAt: &checkOpenedAt, LookID: checkLookID}), http.StatusConflict, "CHECK_LOOK_NOT_OPEN"); message != "look 2 of LEGION-208's production check is not open" {
		t.Fatalf("refusal = %q, want the engine's sentence", message)
	}
}

// A second production check of the same issue — a rerun's, after the first closed (a child set
// back to todo, a root reopened inside its linger) and its merge opened another — counts its looks
// from one again, so its implementer's report on look 1 is a new fact, not the first check's
// report of the same look and verdict: the event a report is recorded under must tell the two
// checks apart (workflow.openCheck replaces the record; nothing clears processed_events). The
// first check's first look was reported pending, as a first look is; the rerun's must be too.
func TestHandoffCompleteTakesAReportOnALaterChecksLookAsANewFact(t *testing.T) {
	github := newHandoffGitHub(t)
	h, facts := newHandoffHarness(t, github, nil, nil)
	seedIssueAt(t, h, "LEGION-208", phase.Done)
	implementer := newLiveClaim(t, h, "LEGION-208", claim.RoleImplementer)
	put := func(check record.ProductionCheck) {
		t.Helper()
		if err := store.Transact(context.Background(), h.store.Pool(), func(ctx context.Context, tx pgx.Tx) error {
			return record.NewStore().PutProductionCheck(context.Background(), tx, check)
		}); err != nil {
			t.Fatalf("put the production check: %v", err)
		}
	}
	opened := time.Date(2026, 10, 19, 6, 0, 0, 0, time.UTC)
	first := record.ProductionCheck{
		Issue: "LEGION-208", Project: testProject, Tree: "LEGION-208", Repo: "acme/widgets", Number: 42, MergeSHA: "a1b2c3d4e5f6a7b8c9d0a1b2c3d4e5f6a7b8c9d0",
		OpenedAt: opened, BoundAt: opened.Add(336 * time.Hour), Role: claim.RoleImplementer, Looks: 1, LookOpen: true, LookWakeAt: &opened,
		LastWakeKind: "merge", LastWakeDetail: "a1b2c3d4e5f6a7b8c9d0a1b2c3d4e5f6a7b8c9d0", LastWakeAt: &opened,
		LookID: "FIRSTCHECKLOOKONEABCDEFGHI", LookIDLook: 1, LookIDOpenedAt: opened,
	}
	put(first)
	implementer.worksLook(t, 1, opened)
	completion(t, h.complete(HandoffCompleteRequest{GrantID: implementer.grant(t), Summary: "no production carries the merge yet", Verdict: "pending", WakeAt: &checkWakeAt, CheckOpenedAt: &opened, LookID: first.LookID}))
	if got := facts.recorded(); len(got) != 1 {
		t.Fatalf("facts after the first check's report = %#v, want one", got)
	}

	// The first check closed as not run when the child was set back to todo; the rerun merged a
	// day later, and the merge opened the issue's second check at its first look.
	closed := opened.Add(2 * time.Hour)
	first.LookOpen, first.ClosedAt, first.Outcome = false, &closed, record.CheckNotRun
	put(first)
	reopened := opened.Add(24 * time.Hour)
	second := first
	second.MergeSHA, second.OpenedAt, second.BoundAt = "f00dfeedf00dfeedf00dfeedf00dfeedf00dfeed", reopened, reopened.Add(336*time.Hour)
	second.Looks, second.LookOpen, second.LookWakeAt = 1, true, &reopened
	second.LastWakeDetail, second.LastWakeAt = second.MergeSHA, &reopened
	second.ClosedAt, second.Outcome = nil, ""
	second.LookID, second.LookIDOpenedAt = "SECONDCHECKLOOKONEABCDEFGH", reopened
	put(second)
	implementer.worksLook(t, 1, reopened)

	answer := h.complete(HandoffCompleteRequest{GrantID: implementer.grant(t), Summary: "no production carries the rerun's merge yet", Verdict: "pending", WakeAt: &checkWakeAt, CheckOpenedAt: &reopened, LookID: second.LookID})
	if answer.Code != http.StatusOK {
		t.Fatalf("the rerun's first look reported pending = %d: %s; want it taken as the second check's own report, not the first check's", answer.Code, answer.Body)
	}
	want := intake.CheckReport{Issue: "LEGION-208", Claim: implementer.token, Look: 1, OpenedAt: reopened, Verdict: "pending", Summary: "no production carries the rerun's merge yet", WakeAt: &checkWakeAt}
	if got := facts.recorded(); len(got) != 2 || !sameCheckReport(lastCheckReport(t, facts), want) {
		t.Fatalf("facts after the second check's report = %#v, want the first check's report and then %+v", got, want)
	}
}

// recordedCheck is key's production check as the record holds it now.
func recordedCheck(t *testing.T, h *harness, key string) record.ProductionCheck {
	t.Helper()
	var check *record.ProductionCheck
	if err := store.Transact(context.Background(), h.store.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		var err error
		check, err = record.NewStore().NewestProductionCheck(ctx, tx, key)
		return err
	}); err != nil || check == nil {
		t.Fatalf("read the production check of %s = %v, %v", key, check, err)
	}
	return *check
}

// checkEvents is how many check reports of key the intake has marked processed.
func checkEvents(t *testing.T, h *harness, key string) int {
	t.Helper()
	var count int
	if err := h.store.Pool().QueryRow(context.Background(),
		"select count(*) from processed_events where source = 'api' and event_id like $1", "check:"+key+":%").Scan(&count); err != nil {
		t.Fatalf("count the check reports of %s the intake processed: %v", key, err)
	}
	return count
}

// A pending report names when the check is next looked at: the checking agent names its own next
// look, and nothing else would start one. Without it the report is refused CHECK_WAKE_REQUIRED
// before the fact is applied, so no event is marked processed, the look stays open, and the same
// report sent again with a time is recorded under the event the refused one would have taken.
func TestACheckReportOfAPendingWithoutAWakeIsRefusedAndTheSameReportWithOneIsRecorded(t *testing.T) {
	h, facts := newHandoffHarness(t, newHandoffGitHub(t), nil, nil)
	seedIssueAt(t, h, "LEGION-208", phase.Done)
	seedCheck(t, h, "LEGION-208", claim.RoleImplementer, false, false)
	implementer := newCheckLookClaim(t, h, "LEGION-208", claim.RoleImplementer, 2)

	message := refused(t, h.complete(HandoffCompleteRequest{GrantID: implementer.grant(t), Summary: "no deploy carries the merge", Verdict: "pending", CheckOpenedAt: &checkOpenedAt, LookID: checkLookID}),
		http.StatusBadRequest, "CHECK_WAKE_REQUIRED")
	if !strings.Contains(message, "wakeAt") || !strings.Contains(message, "look 2 stays open") {
		t.Fatalf("refusal = %q, want it to name wakeAt and say the look stays open", message)
	}
	if got := facts.recorded(); len(got) != 0 {
		t.Fatalf("facts = %#v, want none", got)
	}
	if got := checkEvents(t, h, "LEGION-208"); got != 0 {
		t.Fatalf("processed check events = %d, want none: the refusal is written before the fact is applied", got)
	}
	if check := recordedCheck(t, h, "LEGION-208"); !check.Open() || !check.LookOpen || check.Looks != 2 {
		t.Fatalf("the check after the refusal = %+v, want it open at look 2 with the look open", check)
	}

	completion(t, h.complete(HandoffCompleteRequest{GrantID: implementer.grant(t), Summary: "no deploy carries the merge", Verdict: "pending", WakeAt: &checkWakeAt, CheckOpenedAt: &checkOpenedAt, LookID: checkLookID}))
	want := intake.CheckReport{Issue: "LEGION-208", Claim: implementer.token, Look: 2, OpenedAt: checkOpenedAt, Verdict: "pending", Summary: "no deploy carries the merge", WakeAt: &checkWakeAt}
	if got := lastCheckReport(t, facts); !sameCheckReport(got, want) {
		t.Fatalf("the report sent again = %+v, want %+v", got, want)
	}
	if got := checkEvents(t, h, "LEGION-208"); got != 1 {
		t.Fatalf("processed check events = %d, want the recorded report's one", got)
	}
}

// A wake has no place on a report no look follows: a pass and a fail each close the check, and a
// pending on the check's last look closes it as not run. Each is refused CHECK_WAKE_UNEXPECTED
// with nothing recorded.
func TestACheckReportNamingAWakeWhereNoLookFollowsIsRefused(t *testing.T) {
	for _, tc := range []struct {
		name    string
		verdict string
		last    bool
	}{
		{name: "a pass", verdict: "pass"},
		{name: "a fail", verdict: "fail"},
		{name: "a pending on the last look", verdict: "pending", last: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, facts := newHandoffHarness(t, newHandoffGitHub(t), nil, nil)
			seedIssueAt(t, h, "LEGION-208", phase.Done)
			seedCheck(t, h, "LEGION-208", claim.RoleImplementer, false, tc.last)
			implementer := newCheckLookClaim(t, h, "LEGION-208", claim.RoleImplementer, 2)

			message := refused(t, h.complete(HandoffCompleteRequest{GrantID: implementer.grant(t), Summary: "looked", Verdict: tc.verdict, WakeAt: &checkWakeAt, CheckOpenedAt: &checkOpenedAt, LookID: checkLookID}),
				http.StatusBadRequest, "CHECK_WAKE_UNEXPECTED")
			if !strings.Contains(message, "wakeAt") {
				t.Fatalf("refusal of %s = %q, want it to name the field", tc.name, message)
			}
			if got := facts.recorded(); len(got) != 0 {
				t.Fatalf("facts = %#v, want none", got)
			}
			if got := checkEvents(t, h, "LEGION-208"); got != 0 {
				t.Fatalf("processed check events = %d, want none", got)
			}
		})
	}
}

// A report is the check's own role's: the role the check records when it opened
// (record.ProductionCheck.Role), which the project's setting decides, and no other role of the
// issue. Another role's report is refused CHECK_ROLE_MISMATCH, naming both roles, with nothing
// recorded and the record unchanged, and the same look's report from the check's own role is
// taken.
//
// The role is read before the look id, and no turn of the claim is read at all, so another
// role's report is refused for its role even when it gives the current look's id, which only
// the look's task gives and so no other role's session holds.
func TestACheckReportFromAnotherRoleIsRefusedAndTheChecksOwnRolesIsRecorded(t *testing.T) {
	h, facts := newHandoffHarness(t, newHandoffGitHub(t), nil, nil)
	seedIssueAt(t, h, "LEGION-208", phase.Done)
	seedCheck(t, h, "LEGION-208", claim.RoleTester, false, false)
	implementer := newLiveClaim(t, h, "LEGION-208", claim.RoleImplementer)
	tester := newCheckLookClaim(t, h, "LEGION-208", claim.RoleTester, 2)
	before := recordedCheck(t, h, "LEGION-208")

	message := refused(t, h.complete(HandoffCompleteRequest{GrantID: implementer.grant(t), Summary: "looked", Verdict: "pass", CheckOpenedAt: &checkOpenedAt, LookID: checkLookID}),
		http.StatusConflict, "CHECK_ROLE_MISMATCH")
	if !strings.Contains(message, "tester") || !strings.Contains(message, "implementer") {
		t.Fatalf("refusal = %q, want both roles named", message)
	}
	if got := facts.recorded(); len(got) != 0 {
		t.Fatalf("facts = %#v, want none", got)
	}
	if got := recordedCheck(t, h, "LEGION-208"); !reflect.DeepEqual(got, before) {
		t.Fatalf("the check after another role's report = %+v, want it unchanged: %+v", got, before)
	}

	completion(t, h.complete(HandoffCompleteRequest{GrantID: tester.grant(t), Summary: "driven in production", Verdict: "pass", CheckOpenedAt: &checkOpenedAt, LookID: checkLookID}))
	want := intake.CheckReport{Issue: "LEGION-208", Claim: tester.token, Look: 2, OpenedAt: checkOpenedAt, Verdict: "pass", Summary: "driven in production"}
	if got := lastCheckReport(t, facts); !sameCheckReport(got, want) {
		t.Fatalf("the check's own role's report = %+v, want %+v", got, want)
	}
}

// The commit is a phase completion's field, read once the grant is redeemed and the record says
// the call is one: an expired grant is refused before the missing commit is, a phase completion
// without a commit is still refused for it, and an implementer's verdict on a phase completion is
// still a tester's field.
func TestHandoffCompleteReadsTheCommitOnlyForAPhaseCompletionAfterTheGrant(t *testing.T) {
	now := time.Date(2026, 10, 19, 12, 0, 0, 0, time.UTC)
	h, facts := newHandoffHarness(t, newHandoffGitHub(t), credential.New(func() time.Time { return now }), nil)
	seedIssueAt(t, h, "LEGION-208", phase.Implementing)
	implementer := newLiveClaim(t, h, "LEGION-208", claim.RoleImplementer)
	expired := implementer.grant(t)
	now = now.Add(time.Minute)
	refused(t, h.complete(HandoffCompleteRequest{GrantID: expired, Summary: "implemented"}), http.StatusForbidden, "GRANT_EXPIRED")
	now = now.Add(-time.Minute)

	if message := refused(t, h.complete(HandoffCompleteRequest{GrantID: implementer.grant(t), Summary: "implemented"}), http.StatusBadRequest, "MISSING_FIELD"); message != "commit is required" {
		t.Fatalf("a phase completion naming no commit was refused with %q; want the field named", message)
	}
	refused(t, h.complete(HandoffCompleteRequest{GrantID: implementer.grant(t), Summary: "implemented", Verdict: "pending", Commit: headSHA}), http.StatusBadRequest, "VERDICT_ROLE_FORBIDDEN")
	if got := facts.recorded(); len(got) != 0 {
		t.Fatalf("facts = %#v, want none", got)
	}
}

func TestHandoffCompleteRefusesAnUnrecordedIssue(t *testing.T) {
	h, facts := newHandoffHarness(t, newHandoffGitHub(t), nil, nil)
	implementer := newLiveClaim(t, h, "LEGION-208", claim.RoleImplementer)
	refused(t, h.complete(HandoffCompleteRequest{GrantID: implementer.grant(t), Summary: "implemented", Commit: "aabbcc"}), http.StatusNotFound, "ISSUE_NOT_FOUND")
	if got := facts.recorded(); len(got) != 0 {
		t.Fatalf("handoff facts = %#v, want none for an unrecorded issue", got)
	}
}

func TestHandoffCompleteRefusesExpiredAndRevokedGrants(t *testing.T) {
	now := time.Date(2026, 9, 23, 12, 0, 0, 0, time.UTC)
	github := newHandoffGitHub(t)
	h, facts := newHandoffHarness(t, github, credential.New(func() time.Time { return now }), nil)
	seedIssueAt(t, h, "LEGION-208", phase.Implementing)
	seedPullRequest(t, h, "LEGION-208", headSHA)
	implementer := newLiveClaim(t, h, "LEGION-208", claim.RoleImplementer)
	expired := implementer.grant(t)
	now = now.Add(time.Minute)
	refused(t, h.complete(HandoffCompleteRequest{GrantID: expired, Summary: "implemented", Commit: "aabbcc"}), http.StatusForbidden, "GRANT_EXPIRED")

	now = now.Add(-time.Minute)
	grant := implementer.grant(t)
	written := implementer.writeHandoff("implement", 1)
	completion(t, h.complete(HandoffCompleteRequest{GrantID: grant, Summary: "implemented", Commit: headSHA, HandoffID: written, HandoffVersion: 1}))
	// The same command's grant still authenticates a second call; the phase's dedupe answers it.
	refused(t, h.complete(HandoffCompleteRequest{GrantID: grant, Summary: "implemented", Commit: headSHA, HandoffID: written, HandoffVersion: 1}), http.StatusConflict, "HANDOFF_ALREADY_RECORDED")

	implementer.replaceRegistration(t)
	refused(t, h.complete(HandoffCompleteRequest{GrantID: grant, Summary: "implemented again", Commit: "ccddee", HandoffID: implementer.writeHandoff("implement", 2), HandoffVersion: 2}), http.StatusForbidden, "GRANT_REVOKED")
	if got := facts.recorded(); len(got) != 1 {
		t.Fatalf("handoff facts = %#v, want only the completion made before the claim was replaced", got)
	}
}

// A completion the workflow refused while the child's tree lingered is recorded as processed under
// its key. Re-admission starts a new generation of the tree, raising the root's generation and the
// tree's run and no member's, and restarts the child's worker in the phase it stood in; the same
// completion there belongs to the new generation, so the key names the tree's run and the
// completion is applied rather than answered already received.
func TestHandoffCompleteAppliesAfterReadmissionTheCompletionALingeringTreeRefused(t *testing.T) {
	github := newHandoffGitHub(t)
	h, facts := newHandoffHarness(t, github, nil, &intake.Refusal{Status: http.StatusConflict, Code: "TREE_LINGERING", Message: "the tree LEGION-208 is lingering after it left the workflow"})
	seedTree(t, h, "LEGION-208", "LEGION-209")
	// A worker's task carries its issue's run, and a claim serving no run is refused before the
	// workflow sees the completion, so the tree is at a run of its own.
	for _, key := range []string{"LEGION-208", "LEGION-209"} {
		setIssue(t, h, key, func(issue *record.Issue) { issue.Generation = 1 })
	}
	planner := newLiveClaim(t, h, "LEGION-209", claim.RolePlanner)
	request := HandoffCompleteRequest{GrantID: planner.grant(t), Summary: "planned", HandoffID: planner.writeHandoff("plan", 1), HandoffVersion: 1}
	refused(t, h.complete(request), http.StatusConflict, "TREE_LINGERING")

	facts.mu.Lock()
	facts.refusal = nil
	facts.mu.Unlock()
	readmitRoot(t, h, "LEGION-208")
	request.GrantID = planner.grant(t)
	completion(t, h.complete(request))
	if got := facts.recorded(); len(got) != 2 {
		t.Fatalf("handoff facts = %#v, want the refused completion and the new generation's", got)
	}
}

// A worker told to wait replies WAITING and its turn ends, which retires the delivery. A notice
// then wakes it — Envoy starts that turn itself — and the completion it reports there is still the
// run's whose task it took: a tester waiting on CI, an implementer waiting on a review, a merger
// waiting on a person. So the claim keeps the run it is serving past the turn that ended, and
// only a claim that has taken no task at all is refused.
func TestHandoffCompleteAcceptsACompletionFromATurnNoDeliveryBacks(t *testing.T) {
	github := newHandoffGitHub(t)
	h, _ := newHandoffHarness(t, github, nil, nil)
	seedIssueAt(t, h, "LEGION-208", phase.Testing)
	tester := newLiveClaim(t, h, "LEGION-208", claim.RoleTester)
	machine, ok := h.supervisor.Machine(tester.token)
	if !ok {
		t.Fatal("no machine for the tester")
	}
	// The WAITING turn ends; its delivery is retired with it.
	if err := machine.Handle(context.Background(), supervise.StreamTurnEnd{Claim: tester.token}); err != nil {
		t.Fatalf("end the waiting turn: %v", err)
	}
	if pending := machine.Claim().Pending; pending != nil {
		t.Fatalf("pending after the turn = %+v, want it retired", pending)
	}

	if recorder := h.complete(HandoffCompleteRequest{GrantID: tester.grant(t), Summary: "tests pass", Verdict: "pass", HandoffID: tester.writeHandoff("test", 1), HandoffVersion: 1}); recorder.Code != http.StatusOK {
		t.Fatalf("completion from a notice-started turn = %d, want 200; body %s", recorder.Code, recorder.Body)
	}
}

// A completion of the run that is over is refused before any fact is applied, so nothing is
// recorded under its key: the retry at the same commit is refused the same way (never answered
// ALREADY_RECORDED, which would tell the worker it was received), and the new run's completion of
// the same phase at the same commit reaches the workflow.
func TestAStaleCompletionDoesNotTakeTheNewRunsKey(t *testing.T) {
	h := newHarness(t)
	github := newHandoffGitHub(t)
	records := record.NewStore()
	engine := workflow.New(records, workflow.Config{Project: testProject, Repositories: testRepositories, Steps: config.DesignGateRootIssues.Steps(), ReviewRoundCap: 3}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	facts := &factRecorder{}
	h.handoffs = &statusRecorder{}
	h.handler = NewServer("127.0.0.1", 8437, Options{
		Steps:      config.DesignGateRootIssues.Steps(),
		Supervisor: h.supervisor, BootTokens: h.tokens, Project: testProject, OperatorToken: testOperatorToken,
		Controller: h.store, Grants: credential.New(nil), Pool: h.store.Pool(), Record: records,
		Handlers: []intake.Handler{engine, facts}, Dispatch: h.handoffs,
		Tokens: handoffTokens{}, GitHubAPI: github.url,
	}).Handler
	// The tester takes run 1's task, and the child is then re-entered at run 2 while it works.
	h.recordIssue(record.Issue{Key: "LEGION-208", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: "LEGION-208", Project: testProject, Title: "LEGION-208",
		Phase: phase.Testing, Generation: 1, Status: "in_progress"})
	tester := newLiveClaim(t, h, "LEGION-208", claim.RoleTester)
	h.recordIssue(record.Issue{Key: "LEGION-208", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: "LEGION-208", Project: testProject, Title: "LEGION-208",
		Phase: phase.Testing, Generation: 2, Status: "in_progress"})
	machine, ok := h.supervisor.Machine(tester.token)
	if !ok {
		t.Fatal("no machine for the tester")
	}
	ctx := context.Background()
	complete := func() *httptest.ResponseRecorder {
		t.Helper()
		return h.complete(HandoffCompleteRequest{GrantID: tester.grant(t), Summary: "tests pass", Verdict: "pass", HandoffID: tester.writeHandoff("test", 1), HandoffVersion: 1})
	}

	// The worker is still on generation 1's task while the issue has moved to 2: refused, and the
	// same call again is refused the same way.
	for attempt := 1; attempt <= 2; attempt++ {
		refused(t, complete(), http.StatusConflict, "HANDOFF_STALE_GENERATION")
	}
	var stored int
	if err := h.store.Pool().QueryRow(ctx, "select count(*) from processed_events where event_id like 'handoff:LEGION-208:%'").Scan(&stored); err != nil {
		t.Fatalf("count the recorded completions: %v", err)
	}
	if stored != 0 {
		t.Fatalf("the stale completions left %d processed_events rows, want 0", stored)
	}
	// Generation 2's task is delivered and its turn starts; the same report is now the new run's.
	if err := machine.Handle(ctx, supervise.StreamTurnEnd{Claim: tester.token}); err != nil {
		t.Fatalf("end the stale run's turn: %v", err)
	}
	id := "outbox:99"
	if err := machine.Handle(ctx, supervise.RequestDeliver{Claim: tester.token, Task: "the task", ID: id, Generation: 2}); err != nil {
		t.Fatalf("deliver generation 2's task: %v", err)
	}
	// Queued but not yet started, generation 2's task is the one the refusal points the worker to.
	if message := refused(t, complete(), http.StatusConflict, "HANDOFF_STALE_GENERATION"); !strings.Contains(message, id) || !strings.Contains(message, "the same handoff_complete in its turn") {
		t.Fatalf("the refusal with generation 2's task queued = %q, want it to name %s and the same completion in that task's turn", message, id)
	}
	if err := machine.Handle(ctx, supervise.StreamTurnStart{Claim: tester.token, DeliveryID: id}); err != nil {
		t.Fatalf("start generation 2's turn: %v", err)
	}
	if recorder := complete(); recorder.Code != http.StatusOK {
		t.Fatalf("the new run's completion = %d, want 200; body %s", recorder.Code, recorder.Body)
	}

	var runs []uint64
	for _, fact := range facts.recorded() {
		if completion, ok := fact.(intake.HandoffComplete); ok {
			runs = append(runs, completion.Generation)
		}
	}
	if len(runs) != 1 || runs[0] != 2 {
		t.Fatalf("the workflow saw runs %v, want [2]", runs)
	}
}

// A pull request waiting to be merged that the merger sends back to the implementer with its own
// backward move is worked again in the same run, with the same claim. The key the route builds
// tells one implementing pass from the last by the pass count, so that move back has to open a
// pass of its own: otherwise a completion that wrote no new handoff names the record of the pass
// before at the same count, takes that completion's key and is answered HANDOFF_ALREADY_RECORDED,
// which tells the worker it was received when nothing moved. The workflow sees it instead and
// refuses it HANDOFF_NOT_NEW, naming the record and the command that writes the pass's own,
// whatever commit the fix pushed; the completion naming a new record moves the issue on to
// testing. The move back is no review, so it counts no review round; the pass it counts is the one
// the key is built on.
func TestAMoveBacksCompletionIsTheNewPassesAndNotTheLastOnes(t *testing.T) {
	github := newHandoffGitHub(t)
	// GitHub lists #42 at the head each pass pushed, the commit its completion reports.
	github.set(func(g *handoffGitHub) { g.pullHead = "head" })
	h := newHarness(t)
	records := record.NewStore()
	engine := workflow.New(records, workflow.Config{Project: testProject, Repositories: testRepositories, Steps: config.DesignGateRootIssues.Steps(), ReviewRoundCap: 3}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	h.handoffs = &statusRecorder{}
	h.handler = NewServer("127.0.0.1", 8437, Options{
		Steps:      config.DesignGateRootIssues.Steps(),
		Supervisor: h.supervisor, BootTokens: h.tokens, Project: testProject, OperatorToken: testOperatorToken,
		Controller: h.store, Grants: credential.New(nil), Pool: h.store.Pool(), Record: records,
		Handlers: []intake.Handler{engine}, Dispatch: h.handoffs,
		Tokens: handoffTokens{}, GitHubAPI: github.url,
	}).Handler
	ctx := context.Background()
	issue := record.Issue{Key: "LEGION-208", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: "LEGION-208", Project: testProject, Title: "LEGION-208",
		Phase: phase.Implementing, Generation: 1, Status: "in_progress"}
	h.recordIssue(issue)
	if err := store.Transact(ctx, h.store.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		return records.PutPullRequest(ctx, tx, record.PullRequest{State: record.PullRequestOpen, Issue: "LEGION-208",
			Repo: "acme/widgets", Number: 42, Branch: "legion/LEGION-208", HeadSHA: "head"})
	}); err != nil {
		t.Fatalf("record the pull request: %v", err)
	}
	implementer := newLiveClaim(t, h, "LEGION-208", claim.RoleImplementer)
	complete := func(commit, handoff string, version int) *httptest.ResponseRecorder {
		t.Helper()
		return h.complete(HandoffCompleteRequest{GrantID: implementer.grant(t), Summary: "implemented", Commit: commit, HandoffID: handoff, HandoffVersion: version})
	}
	phaseNow := func() phase.Phase {
		t.Helper()
		var got phase.Phase
		if err := h.store.Pool().QueryRow(ctx, "select phase from issues where key = 'LEGION-208'").Scan(&got); err != nil {
			t.Fatalf("read the phase: %v", err)
		}
		return got
	}

	// The first pass's handoff is the record it wrote on the Dispatch issue, at its pushed head.
	first := implementer.writeHandoff("implement", 1)
	if recorder := complete("head", first, 1); recorder.Code != http.StatusOK || phaseNow() != phase.Testing {
		t.Fatalf("the first pass's completion = %d (%s), phase %s; want 200 and testing", recorder.Code, recorder.Body, phaseNow())
	}
	// Testing, review and retro pass; the issue stands in merging.
	issue.Phase, issue.Status = phase.Merging, "retro"
	h.recordIssue(issue)
	if result, err := intake.ApplyFact(ctx, h.store.Pool(), "api", "merger-move-back", intake.BackwardMove{Issue: "LEGION-208",
		Requester: claim.RoleMerger, To: phase.Implementing, Reason: "the head drops the migration"}, engine); err != nil || result.Refusal != nil {
		t.Fatalf("apply the merger's move back = %+v, %v", result.Refusal, err)
	}
	if got := phaseNow(); got != phase.Implementing {
		t.Fatalf("after the merger's move back the issue is in %s, want implementing", got)
	}
	// The implementer takes the move back's task, a task of the run it already serves.
	machine, ok := h.supervisor.Machine(implementer.token)
	if !ok {
		t.Fatal("no machine for the implementer")
	}
	if err := machine.Handle(ctx, supervise.StreamTurnEnd{Claim: implementer.token}); err != nil {
		t.Fatalf("end the first pass's turn: %v", err)
	}
	if err := machine.Handle(ctx, supervise.RequestDeliver{Claim: implementer.token, Task: "put the migration back", ID: "outbox:move-back", Generation: 1}); err != nil {
		t.Fatalf("deliver the move back's task: %v", err)
	}
	if err := machine.Handle(ctx, supervise.StreamTurnStart{Claim: implementer.token, DeliveryID: "outbox:move-back"}); err != nil {
		t.Fatalf("start the move back's turn: %v", err)
	}

	// It fixes the head, pushes, and completes without writing a new handoff: the newest record
	// of the phase is still the first pass's.
	github.set(func(g *handoffGitHub) { g.pullHead = "fixed" })
	if message := refused(t, complete("fixed", first, 1), http.StatusConflict, "HANDOFF_NOT_NEW"); !strings.Contains(message,
		"named handoff record "+first+" for its previous phase of LEGION-208; write this phase's handoff with `dispatch handoff-write --issue LEGION-208 --phase implement") {
		t.Fatalf("the completion with no new handoff says %q, want it to name the record and the handoff to write", message)
	}
	if got := phaseNow(); got != phase.Implementing {
		t.Fatalf("after the refused completion the issue is in %s, want implementing", got)
	}
	// With the move back's handoff written, its completion moves the issue on.
	if recorder := complete("fixed", implementer.writeHandoff("implement", 2), 2); recorder.Code != http.StatusOK || phaseNow() != phase.Testing {
		t.Fatalf("the move back's completion = %d (%s), phase %s; want 200 and testing", recorder.Code, recorder.Body, phaseNow())
	}
}

// The wait that follows a task's turn can be hours long — a tester on CI, a merger on a person —
// and a daemon restarted inside it rebuilds the machine from the store. The run the claim serves
// has to be there, or the completion the worker reports when a notice finally wakes it is refused
// by a daemon that has forgotten which run it was working.
func TestTheRunAClaimServesSurvivesARestart(t *testing.T) {
	github := newHandoffGitHub(t)
	h, facts := newHandoffHarness(t, github, nil, nil)
	seedIssueAt(t, h, "LEGION-208", phase.Testing)
	tester := newLiveClaim(t, h, "LEGION-208", claim.RoleTester)
	machine, ok := h.supervisor.Machine(tester.token)
	if !ok {
		t.Fatal("no machine for the tester")
	}
	if err := machine.Handle(context.Background(), supervise.StreamTurnEnd{Claim: tester.token}); err != nil {
		t.Fatalf("end the task's turn: %v", err)
	}

	if restarted := h.supervisor.restart(t, tester.token); restarted.Claim().ServingGeneration != 1 {
		t.Fatalf("the rebuilt claim serves generation %d, want 1", restarted.Claim().ServingGeneration)
	}
	if recorder := h.complete(HandoffCompleteRequest{GrantID: tester.grant(t), Summary: "tests pass", Verdict: "pass", HandoffID: tester.writeHandoff("test", 1), HandoffVersion: 1}); recorder.Code != http.StatusOK {
		t.Fatalf("completion after the restart = %d, want 200; body %s", recorder.Code, recorder.Body)
	}
	if completion := lastCompletion(t, facts); completion.Generation != 1 {
		t.Fatalf("completion generation = %d, want the run's 1", completion.Generation)
	}
}

// Oh My Pi's own agent_start names no prompt, and a turn's completion can reach the route before
// the machine has read any start that would confirm the task, so the claim holds its task
// acknowledged and unconfirmed. A worker on its first task has no earlier run to fall back on,
// and its completion would be refused; the task it holds is the only run it can be working, so
// that is what the completion is attributed to.
func TestACompletionFromATurnThatStartedLateNamesTheTaskTheWorkerHolds(t *testing.T) {
	github := newHandoffGitHub(t)
	h, facts := newHandoffHarness(t, github, nil, nil)
	seedIssueAt(t, h, "LEGION-208", phase.Testing)
	token, boot := h.launch("LEGION-208", claim.RoleTester)
	session := "ses_tester_late"
	registration := h.registered(boot, session)
	tester := liveClaim{h: h, token: token, session: session, secret: registration.Secret, tree: "LEGION-208", issue: "LEGION-208"}
	machine, ok := h.supervisor.Machine(token)
	if !ok {
		t.Fatal("no machine for the tester")
	}
	ctx := context.Background()
	if err := machine.Handle(ctx, supervise.RequestReady{Claim: token, Generation: machine.Claim().Generation, Session: session}); err != nil {
		t.Fatalf("ready: %v", err)
	}
	id := "outbox:42"
	if err := machine.Handle(ctx, supervise.RequestDeliver{Claim: token, Task: "the task", ID: id, Generation: 1}); err != nil {
		t.Fatalf("deliver: %v", err)
	}
	// The prompt is acknowledged and its turn has not been read to start: should the wait for it
	// run out, the task is taken back keeping the mark, because the turn that has not started may
	// still be this task's, and the late start confirms it once it is read (supervise's
	// turnStarted). Until then the task is delivered and unconfirmed, which is the state this
	// completion arrives in.
	if err := machine.Handle(ctx, supervise.PromptAcked{Claim: token, Generation: machine.Claim().Generation, DeliveryID: id}); err != nil {
		t.Fatalf("acknowledge the prompt: %v", err)
	}
	// The wait for the turn is left armed: running out, it takes the task back keeping the mark and
	// the confirmation unset, which is the state the acknowledgement leaves too. The take-back
	// itself is driven below, with a clock this file fires (turnClock,
	// TestACompletionInALateTurnWithABusyResendIsAccepted).
	if p := machine.Claim().Pending; p == nil || p.DeliveredAt.IsZero() || !p.ConfirmedAt.IsZero() {
		t.Fatalf("pending after the acknowledgement = %+v, want it delivered and unconfirmed", p)
	}

	if recorder := h.complete(HandoffCompleteRequest{GrantID: tester.grant(t), Summary: "tests pass", Verdict: "pass", HandoffID: tester.writeHandoff("test", 1), HandoffVersion: 1}); recorder.Code != http.StatusOK {
		t.Fatalf("completion from the late turn = %d, want 200; body %s", recorder.Code, recorder.Body)
	}
	if completion := lastCompletion(t, facts); completion.Generation != 1 {
		t.Fatalf("completion generation = %d, want the task's 1", completion.Generation)
	}
}

// turnClock is the route harness's still clock with timers a test fires: a test whose claim must
// see the wait for an acknowledged prompt's turn run out (supervise's TimerTurn, armed for the RPC
// timeout) fires the timers armed for that wait, and every other wait stays armed and never due,
// as stillClock leaves it. It is the daemon package's heldClock, cut down to that one use.
type turnClock struct {
	stillClock
	mu     sync.Mutex
	timers []*turnTimer
}

type turnTimer struct {
	clock *turnClock
	after time.Duration
	f     func()
	done  bool
}

func (c *turnClock) AfterFunc(d time.Duration, f func()) supervise.Cancel {
	c.mu.Lock()
	defer c.mu.Unlock()
	timer := &turnTimer{clock: c, after: d, f: f}
	c.timers = append(c.timers, timer)
	return timer
}

func (t *turnTimer) Stop() bool {
	t.clock.mu.Lock()
	defer t.clock.mu.Unlock()
	if t.done {
		return false
	}
	t.done = true
	return true
}

// fire runs, once each, every timer armed for after that has neither fired nor been stopped, and
// reports how many it ran.
func (c *turnClock) fire(after time.Duration) int {
	c.mu.Lock()
	var due []*turnTimer
	for _, timer := range c.timers {
		if !timer.done && timer.after == after {
			timer.done = true
			due = append(due, timer)
		}
	}
	c.mu.Unlock()
	for _, timer := range due {
		timer.f()
	}
	return len(due)
}

// dispatch://INFRA-2947's case, which the specification makes R4's own acceptance
// (dispatch://INFRA-3276): a worker whose turn the daemon's task starts, and whose first call in
// it is handoff_complete, is accepted. The tester served an entry of its phase before this one, so
// the completion is the new task's only once the turn confirms that task. The task's prompt is
// acknowledged, Oh My Pi's pre-turn work outlasts the daemon's five-second wait, which takes the
// task back under a new id, and the turn starts late; a busy re-send of the task lands while it
// runs. Before, the late start confirmed nothing and every completion was refused as the earlier
// task's (HANDOFF_STALE_ASSIGNMENT when the case was measured, HANDOFF_STALE_ENTRY since) until a
// relaunch. Now the start is matched to the first prompt, still
// outstanding (supervise's Machine.outstanding), and the re-send's busy answer takes back nothing
// of that turn, in both orders the harness can give one event at a time: the re-send refused at
// its send after the turn's start, and the re-send acknowledged and then answered busy, by a late
// refusal or by its result.
func TestACompletionInALateTurnWithABusyResendIsAccepted(t *testing.T) {
	// Oh My Pi's busy answer as the stream hands it on: its words for the log, and the outcome the
	// stream minted from its code, which is all the daemon decides by.
	const busy = "Agent is already processing. Use steer() or followUp() to queue messages, or wait for completion."
	for _, tc := range []struct {
		name string
		// resend is the busy re-send of the task under id, landing in the late turn.
		resend func(t *testing.T, machine *supervise.Machine, token claim.Token, id string)
	}{
		{name: "the re-send refused at its send, after the turn's start", resend: func(t *testing.T, machine *supervise.Machine, token claim.Token, id string) {
			t.Helper()
			refusal := &stream.RefusedError{Claim: token, Command: shimwire.TypePrompt, Reason: busy, Outcome: runtime.OutcomeAgentBusy}
			if err := machine.Handle(context.Background(), supervise.PromptRefused{Claim: token, Generation: machine.Claim().Generation, DeliveryID: id, Err: refusal}); err != nil {
				t.Fatalf("refuse the re-send: %v", err)
			}
		}},
		{name: "the re-send acknowledged, then refused late", resend: func(t *testing.T, machine *supervise.Machine, token claim.Token, id string) {
			t.Helper()
			if err := machine.Handle(context.Background(), supervise.PromptAcked{Claim: token, Generation: machine.Claim().Generation, DeliveryID: id}); err != nil {
				t.Fatalf("acknowledge the re-send: %v", err)
			}
			if err := machine.Handle(context.Background(), supervise.StreamLateRefusal{Claim: token, DeliveryID: id, Error: busy, Outcome: runtime.OutcomeAgentBusy}); err != nil {
				t.Fatalf("refuse the re-send late: %v", err)
			}
		}},
		{name: "the re-send acknowledged, then answered busy by its result", resend: func(t *testing.T, machine *supervise.Machine, token claim.Token, id string) {
			t.Helper()
			if err := machine.Handle(context.Background(), supervise.PromptAcked{Claim: token, Generation: machine.Claim().Generation, DeliveryID: id}); err != nil {
				t.Fatalf("acknowledge the re-send: %v", err)
			}
			if err := machine.Handle(context.Background(), supervise.StreamPromptResult{Claim: token, DeliveryID: id, Error: busy, Outcome: runtime.OutcomeAgentBusy}); err != nil {
				t.Fatalf("answer the re-send busy: %v", err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, _ := newHandoffHarness(t, newHandoffGitHub(t), nil, nil)
			clock := &turnClock{}
			h.supervisor.deps.Clock = clock
			seedIssueAt(t, h, "LEGION-208", phase.Testing)
			tester := newLiveClaim(t, h, "LEGION-208", claim.RoleTester)
			machine, ok := h.supervisor.Machine(tester.token)
			if !ok {
				t.Fatal("no machine for the tester")
			}
			ctx := context.Background()
			// The tester worked an earlier entry, whose turn ended and retired its task.
			takeTask(t, h, tester.token, "outbox:41", "test the first head", 1, 1)
			if err := machine.Handle(ctx, supervise.StreamTurnEnd{Claim: tester.token}); err != nil {
				t.Fatalf("end the earlier entry's turn: %v", err)
			}
			// The phase hands the tester its next entry, and the daemon sends its task.
			seedEntry(t, h, "LEGION-208", claim.RoleTester, 2)
			first := "outbox:42"
			if err := machine.Handle(ctx, supervise.RequestDeliver{Claim: tester.token, Task: "test the new head", ID: first, Generation: 1, Entry: 2}); err != nil {
				t.Fatalf("deliver the new entry's task: %v", err)
			}
			if err := machine.Handle(ctx, supervise.PromptAcked{Claim: tester.token, Generation: machine.Claim().Generation, DeliveryID: first}); err != nil {
				t.Fatalf("acknowledge the task's prompt: %v", err)
			}
			if fired := clock.fire(h.supervisor.deps.Timeouts.RPC); fired != 1 {
				t.Fatalf("fired %d waits for the prompt's turn, want the one its acknowledgement armed", fired)
			}
			resend := machine.Claim().Pending.ID
			if resend == first {
				t.Fatalf("pending after the wait ran out is still %s, want the task taken back under an id of its own", first)
			}

			if err := machine.Handle(ctx, supervise.StreamTurnStart{Claim: tester.token}); err != nil {
				t.Fatalf("start the task's late turn: %v", err)
			}
			tc.resend(t, machine, tester.token, resend)
			// The late turn confirmed the new entry's task, and the busy answer took none of that
			// back: that confirmation is what makes the completion the new task's.
			if p := machine.Claim().Pending; p == nil || p.ConfirmedAt.IsZero() || p.Entry != 2 {
				t.Fatalf("pending in the late turn after the busy re-send = %+v, want the new entry's task confirmed", p)
			}

			recorder := h.complete(HandoffCompleteRequest{GrantID: tester.grant(t), Summary: "tests pass", Verdict: "pass",
				HandoffID: tester.writeHandoff("test", 1), HandoffVersion: 1})
			if recorder.Code != http.StatusOK {
				t.Fatalf("the completion from the late turn = %d, want 200; body %s", recorder.Code, recorder.Body)
			}
		})
	}
}

// A task the agent refused is not a task it read, whichever way it refused. In a turn of its own
// ("Agent is already processing", the d9194522 sequence) it never saw this prompt; with no turn
// running (a provider answering "No API key found" before any turn began) the prompt did not run
// at all. Either way the refusal leaves the claim serving no run, and what becomes of a
// completion arriving in whatever turn follows is decided by the task the claim still holds
// rather than by the refusal: a task the route can place in the issue's current work — its own
// generation and its own phase — carries the run and the entry that completion is recorded
// against, and a claim holding anything else is refused HANDOFF_NO_RUN. The two refused cases
// here hold a task that names no phase, which places it in no phase's work; the third holds a
// task of the issue's own generation and phase, and the worker that went on and did that phase's
// work in the turn after the refusal is not made to lose it.
func TestACompletionInAForeignTurnIsNotTheRefusedTasksRun(t *testing.T) {
	for _, tc := range []struct {
		name      string
		refusal   string
		turnFirst bool
		taskPhase phase.Phase
		accepted  bool
	}{
		{
			name:      "refused in a turn of the agent's own",
			refusal:   "Agent is already processing. Use steer() or followUp() to queue messages",
			turnFirst: true,
		},
		{name: "refused with no turn running", refusal: "No API key found for provider anthropic"},
		{
			name:      "refused in a turn of the agent's own, holding the issue's own phase's task",
			refusal:   "Agent is already processing. Use steer() or followUp() to queue messages",
			turnFirst: true,
			taskPhase: phase.Testing,
			accepted:  true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, facts := newHandoffHarness(t, newHandoffGitHub(t), nil, nil)
			h.recordIssue(record.Issue{Key: "LEGION-208", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: "LEGION-208", Project: testProject, Title: "LEGION-208",
				Phase: phase.Testing, Generation: 2, Status: "in_progress"})
			token, boot := h.launch("LEGION-208", claim.RoleTester)
			session := "ses_tester_foreign"
			registration := h.registered(boot, session)
			tester := liveClaim{h: h, token: token, session: session, secret: registration.Secret, tree: "LEGION-208", issue: "LEGION-208"}
			machine, ok := h.supervisor.Machine(token)
			if !ok {
				t.Fatal("no machine for the tester")
			}
			ctx := context.Background()
			if err := machine.Handle(ctx, supervise.RequestReady{Claim: token, Generation: machine.Claim().Generation, Session: session}); err != nil {
				t.Fatalf("ready: %v", err)
			}
			// The claim has confirmed no task: run 1's prompt was acknowledged and its turn was
			// never seen. The child re-entered at run 2, whose task is delivered and acknowledged.
			// The phase the task names is the case's own: none, or the one the issue is in.
			second := "outbox:42"
			if err := machine.Handle(ctx, supervise.RequestDeliver{Claim: token, Task: "run 2's task", ID: second, Generation: 2, Phase: tc.taskPhase}); err != nil {
				t.Fatalf("deliver run 2's task: %v", err)
			}
			if err := machine.Handle(ctx, supervise.PromptAcked{Claim: token, Generation: machine.Claim().Generation, DeliveryID: second}); err != nil {
				t.Fatalf("acknowledge run 2's prompt: %v", err)
			}
			// The busy refusal is the agent already being in a turn, so that turn starts first;
			// the provider's refusal arrives with no turn running at all, and the notice's turn —
			// the one the completion is reported from — starts after it.
			notice := func() {
				t.Helper()
				if err := machine.Handle(ctx, supervise.StreamTurnStart{Claim: token}); err != nil {
					t.Fatalf("the notice's turn: %v", err)
				}
			}
			if tc.turnFirst {
				notice()
			}
			if err := machine.Handle(ctx, supervise.StreamLateRefusal{Claim: token, DeliveryID: second, Error: tc.refusal}); err != nil {
				t.Fatalf("refuse run 2's prompt: %v", err)
			}
			if !tc.turnFirst {
				notice()
			}

			request := HandoffCompleteRequest{GrantID: tester.grant(t), Summary: "tests pass", Verdict: "pass", HandoffID: tester.writeHandoff("test", 1), HandoffVersion: 1}
			if !tc.accepted {
				refused(t, h.complete(request), http.StatusConflict, "HANDOFF_NO_RUN")
				return
			}
			if recorder := h.complete(request); recorder.Code != http.StatusOK {
				t.Fatalf("the completion of the refused task's own run and phase = %d, want 200; body %s", recorder.Code, recorder.Body)
			}
			if completion := lastCompletion(t, facts); completion.Generation != 2 {
				t.Fatalf("the completion names generation %d, want the held task's 2", completion.Generation)
			}
		})
	}
}

// An operator's task belongs to no run: it carries no generation, and the operator asked for it
// whatever phase the issue is in. Running one must not cost the worker the run it is serving —
// before, the operator's task became the claim's run and the phase stayed open behind a worker
// whose every completion was refused.
func TestAnOperatorsTaskLeavesTheRunTheClaimIsServing(t *testing.T) {
	github := newHandoffGitHub(t)
	h, facts := newHandoffHarness(t, github, nil, nil)
	seedIssueAt(t, h, "LEGION-208", phase.Testing)
	tester := newLiveClaim(t, h, "LEGION-208", claim.RoleTester)
	machine, ok := h.supervisor.Machine(tester.token)
	if !ok {
		t.Fatal("no machine for the tester")
	}
	ctx := context.Background()
	// The run's task is worked and its turn ends; the run the claim serves is that one.
	if err := machine.Handle(ctx, supervise.StreamTurnEnd{Claim: tester.token}); err != nil {
		t.Fatalf("end the run's turn: %v", err)
	}
	// An operator's task runs and ends in between.
	operator := "outbox:operator"
	if err := machine.Handle(ctx, supervise.RequestDeliver{Claim: tester.token, Task: "say it again", ID: operator}); err != nil {
		t.Fatalf("deliver the operator's task: %v", err)
	}
	if err := machine.Handle(ctx, supervise.StreamTurnStart{Claim: tester.token, DeliveryID: operator}); err != nil {
		t.Fatalf("start the operator's turn: %v", err)
	}
	if err := machine.Handle(ctx, supervise.StreamTurnEnd{Claim: tester.token}); err != nil {
		t.Fatalf("end the operator's turn: %v", err)
	}

	if recorder := h.complete(HandoffCompleteRequest{GrantID: tester.grant(t), Summary: "tests pass", Verdict: "pass", HandoffID: tester.writeHandoff("test", 1), HandoffVersion: 1}); recorder.Code != http.StatusOK {
		t.Fatalf("completion after the operator's task = %d, want 200; body %s", recorder.Code, recorder.Body)
	}
	if completion := lastCompletion(t, facts); completion.Generation != 1 {
		t.Fatalf("completion generation = %d, want the run's 1", completion.Generation)
	}
}

// A confirmation a busy refusal takes back names a turn the delivery never had: the pane was
// working something else, which is the sequence this branch saw live at `d9194522`. The next
// run's task has not been taken, so a completion arriving in that foreign turn is still the old
// run's — and the route refuses it as stale, rather than crediting the new run with a completion
// of a task nobody has read.
func TestATakenBackConfirmationDoesNotMoveTheRunTheClaimIsServing(t *testing.T) {
	github := newHandoffGitHub(t)
	h, facts := newHandoffHarness(t, github, nil, nil)
	// The tester served run 1, and the child is re-entered at run 2 once that turn ends.
	h.recordIssue(record.Issue{Key: "LEGION-208", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: "LEGION-208", Project: testProject, Title: "LEGION-208",
		Phase: phase.Testing, Generation: 1, Status: "in_progress"})
	tester := newLiveClaim(t, h, "LEGION-208", claim.RoleTester)
	machine, ok := h.supervisor.Machine(tester.token)
	if !ok {
		t.Fatal("no machine for the tester")
	}
	ctx := context.Background()
	if err := machine.Handle(ctx, supervise.StreamTurnEnd{Claim: tester.token}); err != nil {
		t.Fatalf("end the first run's turn: %v", err)
	}
	h.recordIssue(record.Issue{Key: "LEGION-208", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: "LEGION-208", Project: testProject, Title: "LEGION-208",
		Phase: phase.Testing, Generation: 2, Status: "in_progress"})
	// The next run's task is sent, a foreign turn confirms it, and the agent refuses it as busy.
	id := "outbox:99"
	if err := machine.Handle(ctx, supervise.RequestDeliver{Claim: tester.token, Task: "the next run's task", ID: id, Generation: 2}); err != nil {
		t.Fatalf("deliver the next run's task: %v", err)
	}
	if err := machine.Handle(ctx, supervise.StreamTurnStart{Claim: tester.token, DeliveryID: id}); err != nil {
		t.Fatalf("start the foreign turn: %v", err)
	}
	if err := machine.Handle(ctx, supervise.StreamLateRefusal{Claim: tester.token, DeliveryID: id,
		Error: "Agent is already processing. Use steer() or followUp() to queue messages"}); err != nil {
		t.Fatalf("refuse the task: %v", err)
	}
	if p := machine.Claim().Pending; p == nil || !p.ConfirmedAt.IsZero() {
		t.Fatalf("pending after the refusal = %+v, want it waiting unconfirmed", p)
	}

	// The completion is the old run's, so it is refused as stale before any fact is applied:
	// crediting the new run would accept a completion of a task the worker has not read. The
	// refusal points the worker to the new run's task, which it has not read yet.
	message := refused(t, h.complete(HandoffCompleteRequest{GrantID: tester.grant(t), Summary: "tests pass", Verdict: "pass", HandoffID: tester.writeHandoff("test", 1), HandoffVersion: 1}), http.StatusConflict, "HANDOFF_STALE_GENERATION")
	if waiting := machine.Claim().Pending; !strings.Contains(message, "generation 1's") || !strings.Contains(message, waiting.ID) {
		t.Fatalf("the refusal = %q, want it to attribute the completion to run 1 and name the waiting task %s", message, waiting.ID)
	}
	if recorded := facts.recorded(); len(recorded) != 0 {
		t.Fatalf("the stale completion reached the workflow as %+v, want no fact", recorded)
	}
}

// A claim that has taken no task cannot say which run a completion belongs to: an operator
// running the command by hand, or a worker that never confirmed a delivery.
func TestHandoffCompleteRefusesACompletionFromAClaimThatTookNoTask(t *testing.T) {
	h, _ := newHandoffHarness(t, newHandoffGitHub(t), nil, nil)
	seedIssueAt(t, h, "LEGION-208", phase.Testing)
	token, boot := h.launch("LEGION-208", claim.RoleTester)
	session := "ses_tester_untasked"
	registration := h.registered(boot, session)
	untasked := liveClaim{h: h, token: token, session: session, secret: registration.Secret, tree: "LEGION-208", issue: "LEGION-208"}

	refused(t, h.complete(HandoffCompleteRequest{GrantID: untasked.grant(t), Summary: "tests pass", Verdict: "pass", HandoffID: untasked.writeHandoff("test", 1), HandoffVersion: 1}), http.StatusConflict, "HANDOFF_NO_RUN")
}

// untaskedClaim launches role's claim on issue and registers its session, with no task delivered
// and no turn started: a worker that has served no run (Claim.ServingRun answers 0, and
// ServingEntry 0).
func untaskedClaim(t *testing.T, h *harness, issue string, role claim.Role) liveClaim {
	t.Helper()
	token, boot := h.launch(issue, role)
	session := "ses_" + string(role) + "_" + issue
	registration := h.registered(boot, session)
	machine, ok := h.supervisor.Machine(token)
	if !ok {
		t.Fatalf("no machine for %s", token)
	}
	if err := machine.Handle(context.Background(), supervise.RequestReady{Claim: token, Generation: machine.Claim().Generation, Session: session}); err != nil {
		t.Fatalf("ready %s: %v", token, err)
	}
	return liveClaim{h: h, token: token, session: session, secret: registration.Secret, tree: issue, issue: issue}
}

// holdingTask hands c the task and leaves it holding it: the prompt is never acknowledged and no
// turn confirms it. That is the state a lost prompt, a busy refusal, a late refusal or a failed
// adoption leaves behind, and the one the completion route takes the run and the entry from
// — a claim that has served no older work answers for the task it holds (supervise's serving,
// rule 3), which is what these tests are about, so the held task's own run and entry are
// what the claim serves here.
func holdingTask(t *testing.T, h *harness, c liveClaim, task supervise.RequestDeliver) {
	t.Helper()
	machine, ok := h.supervisor.Machine(c.token)
	if !ok {
		t.Fatalf("no machine for %s", c.token)
	}
	task.Claim = c.token
	if err := machine.Handle(context.Background(), task); err != nil {
		t.Fatalf("deliver %s to %s: %v", task.ID, c.token, err)
	}
	held := machine.Claim()
	if held.Pending == nil || !held.Pending.DeliveredAt.IsZero() || !held.Pending.ConfirmedAt.IsZero() {
		t.Fatalf("the pending task = %+v, want it held unacknowledged and unconfirmed", held.Pending)
	}
	if run, entry := held.ServingRun(), held.ServingEntry(); run != task.Generation || entry != task.Entry {
		t.Fatalf("the claim serves run %d and entry %d, want the held task's %d and %d", run, entry, task.Generation, task.Entry)
	}
}

// A worker whose task was sent and never acknowledged — a lost prompt, a refusal the agent made
// in a turn of its own, an adoption that failed — does the phase's work anyway, in whatever turn
// follows, and its claim serves no run to attribute the completion to. Refusing it costs the
// issue a phase for nothing, so the route takes the run and the entry from the task the
// claim is holding when that task is the issue's own current generation and phase: the completion
// is recorded against that task's run, not refused and not credited to some other one. The
// entry it adopts with the run is what
// TestHandoffCompleteHoldsAnAdoptedRunToTheHeldTasksOwnEntry pins.
func TestHandoffCompleteAdoptsTheRunOfTheTaskTheClaimIsHolding(t *testing.T) {
	h, facts := newHandoffHarness(t, newHandoffGitHub(t), nil, nil)
	seedIssueAt(t, h, "LEGION-208", phase.Testing)
	seedEntry(t, h, "LEGION-208", claim.RoleTester, 1)
	tester := untaskedClaim(t, h, "LEGION-208", claim.RoleTester)
	holdingTask(t, h, tester, supervise.RequestDeliver{
		Task: "test LEGION-208", ID: "outbox:77", Generation: 1, Phase: phase.Testing, Entry: 1})

	if recorder := h.complete(HandoffCompleteRequest{GrantID: tester.grant(t), Summary: "tests pass", Verdict: "pass",
		HandoffID: tester.writeHandoff("test", 1), HandoffVersion: 1}); recorder.Code != http.StatusOK {
		t.Fatalf("the completion of the held task = %d, want 200; body %s", recorder.Code, recorder.Body)
	}
	if completion := lastCompletion(t, facts); completion.Generation != 1 {
		t.Fatalf("the completion names generation %d, want the held task's 1", completion.Generation)
	}
}

// The fallback is only as wide as the state it was written for: the task the claim holds has to
// be the issue's own current generation and its own current phase. A claim holding no task, one
// of a run the issue has left, or one of another phase is still refused HANDOFF_NO_RUN with
// nothing recorded, and the refusal says what the claim holds — naming the run or the phase of
// the task when it holds one — that nothing was recorded, and what the worker does next, which is
// what skills/legion-worker/SKILL.md tells it for this code: never the work again, never a second
// handoff.
func TestHandoffCompleteRefusesTheCompletionNoTaskOfTheIssuesOwnWorkBacks(t *testing.T) {
	for _, tc := range []struct {
		name       string
		at         phase.Phase
		role       claim.Role
		generation uint64
		pending    *supervise.RequestDeliver
		// confirmed is whether a turn confirmed the held delivery, as the turn that reads it does.
		confirmed bool
		says      []string
	}{
		{
			name: "no task at all", at: phase.Testing, role: claim.RoleTester, generation: 1,
			says: []string{"this claim holds no task at all, and LEGION-208 is on generation 1 in testing"},
		},
		{
			// The relaunched tester holds only the daemon's own delivery of its relaunch's record
			// (supervise's queueRelaunch), which carries no work of the issue's.
			name: "the daemon's own delivery of a relaunch's record", at: phase.Testing, role: claim.RoleTester, generation: 1,
			pending: &supervise.RequestDeliver{Task: "Your previous process ended because its pod was replaced.", ID: "relaunch:WORD"},
			says:    []string{"this claim holds no task, only the daemon's own delivery of what its relaunch ended (relaunch:WORD), and LEGION-208 is on generation 1 in testing"},
		},
		{
			// The same delivery confirmed by the turn that read it: the claim still serves no run,
			// since the delivery carries none, and the reason is still what the claim holds.
			name: "the daemon's own delivery of a relaunch's record, confirmed by its turn", at: phase.Testing, role: claim.RoleTester, generation: 1,
			pending:   &supervise.RequestDeliver{Task: "Your previous process ended because its pod was replaced.", ID: "relaunch:WORD"},
			confirmed: true,
			says:      []string{"this claim holds no task, only the daemon's own delivery of what its relaunch ended (relaunch:WORD), and LEGION-208 is on generation 1 in testing"},
		},
		{
			// An operator's own task the agent's turn confirmed: it carries no run, so the claim
			// serves none, and the refusal says what the task is rather than giving no reason.
			name: "an operator's own task, confirmed by its turn", at: phase.Testing, role: claim.RoleTester, generation: 1,
			pending:   &supervise.RequestDeliver{Task: "look at the flaky test", ID: "operator:77"},
			confirmed: true,
			says:      []string{"the task this claim holds (operator:77) is no run's (an operator's own task carries no generation), and LEGION-208 is on generation 1"},
		},
		{
			// The tester's task of run 1 was never read; the child was re-admitted and the issue
			// is on run 2, whose testing task has not reached this claim.
			name: "a task of the run the issue has left", at: phase.Testing, role: claim.RoleTester, generation: 2,
			pending: &supervise.RequestDeliver{Task: "test run 1", ID: "outbox:77", Generation: 1, Phase: phase.Testing},
			says:    []string{"the task this claim holds (outbox:77) is generation 1's, and LEGION-208 is on generation 2"},
		},
		{
			// The implementer's implementing task was never read, the issue went on without it
			// and came back to the same role in retro: the task it holds is the other phase's.
			name: "a task of another phase", at: phase.Retro, role: claim.RoleImplementer, generation: 1,
			pending: &supervise.RequestDeliver{Task: "implement LEGION-208", ID: "outbox:77", Generation: 1, Phase: phase.Implementing},
			says:    []string{"the task this claim holds (outbox:77) is the implementing phase's, and LEGION-208 is in retro"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, facts := newHandoffHarness(t, newHandoffGitHub(t), nil, nil)
			seedIssueAt(t, h, "LEGION-208", tc.at)
			if tc.generation != 1 {
				setIssue(t, h, "LEGION-208", func(issue *record.Issue) { issue.Generation = tc.generation })
			}
			worker := untaskedClaim(t, h, "LEGION-208", tc.role)
			if tc.pending != nil {
				holdingTask(t, h, worker, *tc.pending)
			}
			if tc.confirmed {
				machine, _ := h.supervisor.Machine(worker.token)
				if err := machine.Handle(context.Background(), supervise.StreamTurnStart{Claim: worker.token, DeliveryID: tc.pending.ID}); err != nil {
					t.Fatalf("start the turn of %s: %v", tc.pending.ID, err)
				}
				if held := machine.Claim().Pending; held == nil || held.ConfirmedAt.IsZero() {
					t.Fatalf("the pending delivery = %+v, want it confirmed by its turn", held)
				}
			}
			request := HandoffCompleteRequest{GrantID: worker.grant(t), Summary: "the work is done", Commit: headSHA}
			if tc.role == claim.RoleTester {
				request = HandoffCompleteRequest{GrantID: worker.grant(t), Summary: "tests pass", Verdict: "pass",
					HandoffID: worker.writeHandoff("test", 1), HandoffVersion: 1}
			}

			message := refused(t, h.complete(request), http.StatusConflict, "HANDOFF_NO_RUN")
			if strings.Contains(message, ": ;") {
				t.Fatalf("the refusal = %q, want it to give its reason", message)
			}
			for _, want := range append(tc.says,
				"nothing was recorded",
				"Push nothing further, end this turn without completing and tell the architect",
				fmt.Sprintf("if the daemon queues this claim a generation-%d %s task", tc.generation, tc.at),
				"call the same handoff_complete in that task's turn, and never redo the work or write a second handoff") {
				if !strings.Contains(message, want) {
					t.Fatalf("the refusal = %q, want it to say %q", message, want)
				}
			}
			if recorded := facts.recorded(); len(recorded) != 0 {
				t.Fatalf("the refused completion reached the workflow as %+v, want no fact", recorded)
			}
		})
	}
}

// The run adopted from the held task never buys that task's completion past the entry fence: the
// tester's first testing task was lost, CI went red while it worked, and the issue came back to
// testing on a second entry its row already names — which the claim cannot be given, since a
// second delivery is refused while the first is pending. So the completion is the earlier
// entry's, and the route reads the entry from the very task it took the run from. Without that,
// the fence would compare the row against the 0 a claim serving no run answers, stop comparing
// for every completion this fallback admits, and take the next testing phase's completion from
// the turn before it.
func TestHandoffCompleteHoldsAnAdoptedRunToTheHeldTasksOwnEntry(t *testing.T) {
	h, facts := newHandoffHarness(t, newHandoffGitHub(t), nil, nil)
	seedIssueAt(t, h, "LEGION-208", phase.Testing)
	seedEntry(t, h, "LEGION-208", claim.RoleTester, 2)
	tester := untaskedClaim(t, h, "LEGION-208", claim.RoleTester)
	holdingTask(t, h, tester, supervise.RequestDeliver{
		Task: "test LEGION-208", ID: "outbox:77", Generation: 1, Phase: phase.Testing, Entry: 1})

	message := refused(t, h.complete(HandoffCompleteRequest{GrantID: tester.grant(t), Summary: "tests pass", Verdict: "pass",
		HandoffID: tester.writeHandoff("test", 1), HandoffVersion: 1}), http.StatusConflict, "HANDOFF_STALE_ENTRY")
	for _, want := range []string{
		"LEGION-208 handed the tester phase testing again: this completion is of entry 1, which is 1 behind the entry 2 the phase is on",
		"nothing was recorded",
		"The task of the entry the phase is on is owed to this claim, and the daemon sends it by itself",
		"complete it with a handoff of its own, never this completion's record, commit or verdict",
	} {
		if !strings.Contains(message, want) {
			t.Fatalf("the refusal = %q, want it to say %q", message, want)
		}
	}
	if recorded := facts.recorded(); len(recorded) != 0 {
		t.Fatalf("the refused completion reached the workflow as %+v, want no fact", recorded)
	}
}

// The run a completion belongs to is the run of the task the worker is working, and the daemon
// reads it from the delivery that turn confirmed rather than from the pane: a live worker is
// handed the next run's task without being relaunched, so its own environment still names the run
// it was launched for. The route refuses a completion attributed to a run the issue has left, and
// its refusal names that run; the engine's own guard (TestACompletionFromAnInterruptedRunIsRefused)
// covers an issue that moves between the route's read and the fact's transaction.
func TestHandoffCompleteCarriesTheRunOfTheTaskBeingWorked(t *testing.T) {
	for _, tc := range []struct {
		name      string
		delivered uint64
		relaunch  bool
	}{
		{name: "the task of the run the issue is on", delivered: 2},
		{name: "the task of the run that is over", delivered: 1},
		{name: "a worker relaunched inside one run", delivered: 2, relaunch: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			delivered := tc.delivered
			github := newHandoffGitHub(t)
			h, facts := newHandoffHarness(t, github, nil, nil)
			h.recordIssue(record.Issue{Key: "LEGION-208", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: "LEGION-208", Project: testProject, Title: "LEGION-208",
				Phase: phase.Testing, Generation: 2, Status: "in_progress"})
			tester := newLiveClaim(t, h, "LEGION-208", claim.RoleTester)
			machine, ok := h.supervisor.Machine(tester.token)
			if !ok {
				t.Fatal("no machine for the tester")
			}
			// The pane keeps working; only the task it holds changes.
			if err := machine.Handle(context.Background(), supervise.StreamTurnEnd{Claim: tester.token}); err != nil {
				t.Fatalf("end the first turn: %v", err)
			}
			id := "outbox:99"
			if err := machine.Handle(context.Background(), supervise.RequestDeliver{Claim: tester.token, Task: "the task", ID: id, Generation: delivered}); err != nil {
				t.Fatalf("deliver: %v", err)
			}
			if err := machine.Handle(context.Background(), supervise.StreamTurnStart{Claim: tester.token, DeliveryID: id}); err != nil {
				t.Fatalf("start the turn: %v", err)
			}
			if tc.relaunch {
				// The claim's own launch counter moves — a crash relaunch, a resume — while the
				// run it is serving does not. A suspension is held for the agent's turn, so the turn
				// ends first.
				if err := machine.Handle(context.Background(), supervise.StreamTurnEnd{Claim: tester.token}); err != nil {
					t.Fatalf("end the turn: %v", err)
				}
				if err := machine.Handle(context.Background(), supervise.RequestSuspend{Claim: tester.token, By: supervise.SuspendedByOperator}); err != nil {
					t.Fatalf("suspend: %v", err)
				}
				if err := machine.Handle(context.Background(), supervise.RequestResume{Claim: tester.token, By: supervise.SuspendedByOperator}); err != nil {
					t.Fatalf("resume: %v", err)
				}
				// The relaunched pane registers its session again, which is what revokes the old
				// grants; the run the claim is serving is not a property of the process.
				tester.replaceRegistration(t)
			}

			request := HandoffCompleteRequest{GrantID: tester.grant(t), Summary: "tests pass", Verdict: "pass", HandoffID: tester.writeHandoff("test", 1), HandoffVersion: 1}
			if delivered != 2 {
				// A completion attributed to the run that is over is refused before the workflow.
				if message := refused(t, h.complete(request), http.StatusConflict, "HANDOFF_STALE_GENERATION"); !strings.Contains(message, fmt.Sprintf("generation %d's", delivered)) {
					t.Fatalf("the refusal = %q, want it to attribute the completion to run %d", message, delivered)
				}
				return
			}
			if recorder := h.complete(request); recorder.Code != http.StatusOK {
				t.Fatalf("handoff = %d; body %s", recorder.Code, recorder.Body)
			}
			if completion := lastCompletion(t, facts); completion.Generation != delivered {
				t.Fatalf("the completion names generation %d, want the delivery's %d", completion.Generation, delivered)
			}
		})
	}
}
