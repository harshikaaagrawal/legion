package delivery

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/events"
	"github.com/sjawhar/envoy/internal/dispatch/store"
)

// compareAnswers is a GitHub stand-in for the compare a deploy's attribution reads: for each pair of
// a deploy's commit and a merge commit, the answer GitHub gave that the pair stands for
// (githubapp/testdata/compare-*.json, captured for cybermonklabs/legion, and for
// google/material-design-icons where GitHub could not build the diff), or one of GitHub's failures.
// It counts each pair it is asked.
type compareAnswers struct {
	t       *testing.T
	mu      sync.Mutex
	answers map[[2]string]string
	asked   map[[2]string]int
}

// The answers a pair can stand for: the deploy holds the merge (behind, identical), or not (ahead,
// diverged, and not available: GitHub's 422 `not_available`, "this diff is taking too long to
// generate", which it answers only where the deploy does not hold the merge), or GitHub cannot
// compute the pair (not found: the 404 GitHub answers for a commit a readable repository does not
// hold, a failure of the pair), or GitHub fails for a reason of the repository: its own failure (a
// 502), its rate limit (a 403 that carries the limit), a refusal (a 403 that is no rate limit: the
// App may not read the repository), or a 422 that says nothing of the pair (GitHub's throttle of
// the endpoint).
const (
	answerBehind       = "compare-behind.json"
	answerIdentical    = "compare-identical.json"
	answerAhead        = "compare-ahead.json"
	answerDiverged     = "compare-diverged.json"
	answerNotAvailable = "compare-not-available.json"
	answerNotFound     = "not found"
	answerFails        = "fails"
	answerRateLimited  = "rate limited"
	answerRefused      = "refused"
	answerThrottled    = "throttled"
)

func newCompareAnswers(t *testing.T, fake *fakeGitHub) *compareAnswers {
	answers := &compareAnswers{t: t, answers: map[[2]string]string{}, asked: map[[2]string]int{}}
	fake.handle("GET /repos/{owner}/{repo}/compare/{basehead}", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("page") != "2" || r.URL.Query().Get("per_page") != "1" {
			t.Errorf("the compare was asked for %s, want page 2 of one commit", r.URL.RawQuery)
		}
		base, head, _ := strings.Cut(r.PathValue("basehead"), "...")
		pair := [2]string{base, head}
		answers.mu.Lock()
		answers.asked[pair]++
		answer, known := answers.answers[pair]
		answers.mu.Unlock()
		switch {
		case !known:
			t.Errorf("the compare of deploy %s with merge %s was asked, which the test does not answer", base, head)
			w.WriteHeader(http.StatusNotFound)
		case answer == answerNotFound:
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"message":"Not Found"}`)
		case answer == answerFails:
			w.WriteHeader(http.StatusBadGateway)
		case answer == answerRateLimited:
			w.Header().Set("X-Ratelimit-Remaining", "0")
			w.Header().Set("X-Ratelimit-Reset", strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 10))
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, `{"message":"API rate limit exceeded for installation ID 1."}`)
		case answer == answerRefused:
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, `{"message":"Resource not accessible by integration"}`)
		case answer == answerThrottled:
			w.WriteHeader(http.StatusUnprocessableEntity)
			_, _ = io.WriteString(w, `{"message":"Validation failed, or the endpoint has been spammed."}`)
		default:
			body, err := os.ReadFile(filepath.Join("..", "githubapp", "testdata", answer))
			if err != nil {
				t.Errorf("read %s: %v", answer, err)
			}
			// compare-not-available.json holds GitHub's body alone, as every compare-*.json holds
			// its own, so its 422 is sent here, as GitHub sent it.
			if answer == answerNotAvailable {
				w.WriteHeader(http.StatusUnprocessableEntity)
			}
			_, _ = w.Write(body)
		}
	})
	return answers
}

// answer makes the compare of deploy with merge answer the fixture fixture.
func (a *compareAnswers) answer(deploy, merge, fixture string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.answers[[2]string{deploy, merge}] = fixture
}

// calls is how many compares were asked, and the most any one pair was asked.
func (a *compareAnswers) calls() (total, most int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, n := range a.asked {
		total += n
		most = max(most, n)
	}
	return total, most
}

// commitNumbered is the commit numbered n.
func commitNumbered(n int) string { return fmt.Sprintf("%040x", n) }

// commitReads is a GitHub stand-in for the read of a deploy's commit the attribution step makes
// where the compare fails for a reason of the pair (readDeployCommit): the repository holds every
// commit. It counts each read by repository and commit.
type commitReads struct {
	mu   sync.Mutex
	read map[[2]string]int
}

func newCommitReads(fake *fakeGitHub) *commitReads {
	reads := &commitReads{read: map[[2]string]int{}}
	fake.handle("GET /repos/{owner}/{repo}/commits/{sha}", func(w http.ResponseWriter, r *http.Request) {
		reads.mu.Lock()
		reads.read[[2]string{r.PathValue("owner") + "/" + r.PathValue("repo"), r.PathValue("sha")}]++
		reads.mu.Unlock()
		_, _ = io.WriteString(w, r.PathValue("sha"))
	})
	return reads
}

// reads is how many times repo's commit was read, and how many reads of any commit were made.
func (c *commitReads) reads(repo, commit string) (reads, total int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, n := range c.read {
		total += n
	}
	return c.read[[2]string{repo, commit}], total
}

// attributionRig is a reconcile whose GitHub answers compares from compareAnswers and the reads of
// a deploy's commit from commitReads, over a database of the test's own.
type attributionRig struct {
	ctx      context.Context
	pool     *store.Pool
	compares *compareAnswers
	commits  *commitReads
	r        *Reconcile
}

func newAttributionRig(t *testing.T) *attributionRig {
	pool, ctx := deliveryTestPool(t)
	seedDeliverySettings(t, ctx, pool)
	fake := newFakeGitHub(t)
	return &attributionRig{
		ctx: ctx, pool: pool, compares: newCompareAnswers(t, fake), commits: newCommitReads(fake),
		r: NewReconcile(pool, fake.newTestClient(), events.NewBroker(), unrenamed()),
	}
}

// merged stores pull request number of repo, merged at merged with the merge commit merge.
func (rig *attributionRig) merged(t *testing.T, repo string, number int, merge string, merged time.Time) {
	t.Helper()
	created := merged.Add(-time.Hour)
	if err := UpsertPullRequest(rig.ctx, rig.pool, DeliveryPullRequest{
		Repo: repo, Number: number, Title: "feat: a change", URL: fmt.Sprintf("https://github.com/%s/pull/%d", repo, number),
		Author: "octocat", CreatedAt: &created, MergedAt: &merged, MergeCommitSHA: new(merge),
	}); err != nil {
		t.Fatalf("store %s#%d: %v", repo, number, err)
	}
}

// deployed stores a deploy of repo's program at commit, deployed at deployedAt and recorded now, and
// answers its id.
func (rig *attributionRig) deployed(t *testing.T, repo, program, commit string, deployedAt time.Time) int64 {
	t.Helper()
	var id int64
	if err := rig.pool.QueryRow(rig.ctx, `insert into deploys (repo, program, commit_sha, deployed_at, source, url, recorded_by)
		values ($1, $2, $3, $4, 'route', '', '{"kind":"system","id":"test"}') returning id`, repo, program, commit, deployedAt).Scan(&id); err != nil {
		t.Fatalf("store the deploy of %s at %s: %v", repo, commit, err)
	}
	return id
}

// pass runs one pass of the attribution step.
func (rig *attributionRig) pass(t *testing.T) {
	t.Helper()
	if err := rig.r.reconcileDeployAttribution(rig.ctx); err != nil {
		t.Fatalf("the attribution pass: %v", err)
	}
}

// deployOf is the deploy stored for repo's pull request number, 0 for none.
func (rig *attributionRig) deployOf(t *testing.T, repo string, number int) int64 {
	t.Helper()
	var deploy int64
	err := rig.pool.QueryRow(rig.ctx, `select coalesce((select deploy_id from pull_request_deploys where repo = lower($1) and number = $2), 0)`, repo, number).Scan(&deploy)
	if err != nil {
		t.Fatal(err)
	}
	return deploy
}

// statusOf is the deployed status the delivery view reads for repo's pull request number.
func (rig *attributionRig) statusOf(t *testing.T, repo string, number int) DeployedStatus {
	t.Helper()
	prs, err := ListPullRequestsInWindow(rig.ctx, rig.pool, time.Unix(0, 0), time.Now())
	if err != nil {
		t.Fatal(err)
	}
	deployedRepos, err := ReadDeployedRepositories(rig.ctx, rig.pool)
	if err != nil {
		t.Fatal(err)
	}
	for _, pr := range prs {
		if pr.Repo == repo && pr.Number == number {
			return ComputeDeployedStatus(pr, "acme/widgets", deployedRepos)
		}
	}
	t.Fatalf("%s#%d is not listed", repo, number)
	return ""
}

// TestAPullRequestOfEitherRepositoryIsDeployedWhenTheDeployedCommitContainsItsMerge: a pull request
// of the deploy repository and one of another repository that has deploys are each deployed by the
// first deploy of their repository whose commit holds their merge, by GitHub's compare answering
// behind or identical.
func TestAPullRequestOfEitherRepositoryIsDeployedWhenTheDeployedCommitContainsItsMerge(t *testing.T) {
	t.Parallel()
	rig := newAttributionRig(t)
	merged := time.Now().Add(-48 * time.Hour)
	rig.merged(t, "acme/widgets", 1, commitNumbered(101), merged)
	rig.merged(t, "acme/legion", 2, commitNumbered(102), merged)
	widgets := rig.deployed(t, "acme/widgets", "renderer", commitNumbered(1), merged.Add(time.Hour))
	legion := rig.deployed(t, "acme/legion", "daemon", commitNumbered(2), merged.Add(time.Hour))
	rig.compares.answer(commitNumbered(1), commitNumbered(101), answerBehind)
	rig.compares.answer(commitNumbered(2), commitNumbered(102), answerIdentical)
	for _, repo := range []string{"acme/widgets", "acme/legion"} {
		if status := rig.statusOf(t, repo, map[string]int{"acme/widgets": 1, "acme/legion": 2}[repo]); status != DeployedStatusWaiting {
			t.Fatalf("before the pass, %s's pull request is %q, want waiting", repo, status)
		}
	}
	rig.pass(t)
	if got := rig.deployOf(t, "acme/widgets", 1); got != widgets {
		t.Errorf("acme/widgets#1 is deployed by %d, want %d, whose commit holds its merge (behind)", got, widgets)
	}
	if got := rig.deployOf(t, "acme/legion", 2); got != legion {
		t.Errorf("acme/legion#2 is deployed by %d, want %d, whose commit is its merge (identical)", got, legion)
	}
	if status := rig.statusOf(t, "acme/legion", 2); status != DeployedStatusDeployed {
		t.Errorf("acme/legion#2 is %q, want deployed: a repository with deploys is tracked", status)
	}
}

// TestAPullRequestIsNotDeployedByACommitThatDoesNotContainItsMergeWhateverTheTimes: a deploy
// recorded and deployed after a merge whose commit does not hold it (GitHub's compare answers ahead)
// ships nothing, and the pull request waits until a deploy that holds the merge.
func TestAPullRequestIsNotDeployedByACommitThatDoesNotContainItsMergeWhateverTheTimes(t *testing.T) {
	t.Parallel()
	rig := newAttributionRig(t)
	merged := time.Now().Add(-48 * time.Hour)
	rig.merged(t, "acme/widgets", 1, commitNumbered(101), merged)
	rig.deployed(t, "acme/widgets", "renderer", commitNumbered(1), merged.Add(time.Hour))
	rig.compares.answer(commitNumbered(1), commitNumbered(101), answerAhead)
	rig.pass(t)
	if got := rig.deployOf(t, "acme/widgets", 1); got != 0 {
		t.Fatalf("acme/widgets#1 is deployed by %d, a deploy after its merge whose commit does not hold it", got)
	}
	if status := rig.statusOf(t, "acme/widgets", 1); status != DeployedStatusWaiting {
		t.Fatalf("acme/widgets#1 is %q, want waiting", status)
	}
	holder := rig.deployed(t, "acme/widgets", "renderer", commitNumbered(3), merged.Add(2*time.Hour))
	rig.compares.answer(commitNumbered(3), commitNumbered(101), answerBehind)
	rig.pass(t)
	if got := rig.deployOf(t, "acme/widgets", 1); got != holder {
		t.Fatalf("acme/widgets#1 is deployed by %d, want %d, the first deploy whose commit holds its merge", got, holder)
	}
}

// TestARollbackDeploysNoPullRequestAgain: once the first deploy that holds a merge ships its pull
// request, a rollback to a commit before the merge and a deploy that holds it again change nothing,
// and a pull request merged after the first deploy is shipped by the deploy that holds it, never
// the rollback.
func TestARollbackDeploysNoPullRequestAgain(t *testing.T) {
	t.Parallel()
	rig := newAttributionRig(t)
	merged := time.Now().Add(-48 * time.Hour)
	rig.merged(t, "acme/widgets", 1, commitNumbered(101), merged)
	first := rig.deployed(t, "acme/widgets", "renderer", commitNumbered(1), merged.Add(time.Hour))
	rig.compares.answer(commitNumbered(1), commitNumbered(101), answerBehind)
	rig.pass(t)
	if got := rig.deployOf(t, "acme/widgets", 1); got != first {
		t.Fatalf("acme/widgets#1 is deployed by %d, want %d", got, first)
	}
	rig.merged(t, "acme/widgets", 2, commitNumbered(102), merged.Add(2*time.Hour))
	rig.deployed(t, "acme/widgets", "renderer", commitNumbered(0), merged.Add(3*time.Hour)) // the rollback
	again := rig.deployed(t, "acme/widgets", "renderer", commitNumbered(4), merged.Add(4*time.Hour))
	rig.compares.answer(commitNumbered(0), commitNumbered(102), answerAhead)
	rig.compares.answer(commitNumbered(1), commitNumbered(102), answerAhead)
	rig.compares.answer(commitNumbered(4), commitNumbered(102), answerBehind)
	rig.pass(t)
	if got := rig.deployOf(t, "acme/widgets", 1); got != first {
		t.Errorf("after the rollback acme/widgets#1 is deployed by %d, want %d still", got, first)
	}
	if got := rig.deployOf(t, "acme/widgets", 2); got != again {
		t.Errorf("acme/widgets#2 is deployed by %d, want %d, the deploy after the rollback that holds it", got, again)
	}
	if _, most := rig.compares.calls(); most > 1 {
		t.Errorf("a pair was asked %d times, want once", most)
	}
}

// TestADivergedDeployHoldsNoMergeOfTheOtherSide: a deploy of a commit on a branch that diverged from
// the merge's (GitHub's compare answers diverged) holds no merge of the other side.
func TestADivergedDeployHoldsNoMergeOfTheOtherSide(t *testing.T) {
	t.Parallel()
	rig := newAttributionRig(t)
	merged := time.Now().Add(-48 * time.Hour)
	rig.merged(t, "acme/widgets", 1, commitNumbered(101), merged)
	rig.deployed(t, "acme/widgets", "renderer", commitNumbered(1), merged.Add(time.Hour))
	rig.compares.answer(commitNumbered(1), commitNumbered(101), answerDiverged)
	rig.pass(t)
	if got := rig.deployOf(t, "acme/widgets", 1); got != 0 {
		t.Fatalf("acme/widgets#1 is deployed by %d, a deploy that diverged from its merge", got)
	}
}

// TestAPullRequestIsAskedAboutOnceForEachDeployAndThenAnsweredFromTheStore: a pair GitHub answered
// is never asked again: the next pass reads its answer from commit_holds and asks only the deploy
// recorded since.
func TestAPullRequestIsAskedAboutOnceForEachDeployAndThenAnsweredFromTheStore(t *testing.T) {
	t.Parallel()
	rig := newAttributionRig(t)
	merged := time.Now().Add(-48 * time.Hour)
	rig.merged(t, "acme/widgets", 1, commitNumbered(101), merged)
	rig.deployed(t, "acme/widgets", "renderer", commitNumbered(1), merged.Add(time.Hour))
	rig.compares.answer(commitNumbered(1), commitNumbered(101), answerAhead)
	rig.pass(t)
	if total, _ := rig.compares.calls(); total != 1 {
		t.Fatalf("the first pass made %d calls, want 1", total)
	}
	rig.pass(t)
	if total, _ := rig.compares.calls(); total != 1 {
		t.Fatalf("a pass with no new deploy made %d more calls, want none: the answer is stored", total-1)
	}
	holder := rig.deployed(t, "acme/widgets", "renderer", commitNumbered(2), merged.Add(2*time.Hour))
	rig.compares.answer(commitNumbered(2), commitNumbered(101), answerBehind)
	rig.pass(t)
	if total, most := rig.compares.calls(); total != 2 || most != 1 {
		t.Fatalf("after the new deploy the passes made %d calls, the most for one pair %d: want 2, each pair once", total, most)
	}
	if got := rig.deployOf(t, "acme/widgets", 1); got != holder {
		t.Fatalf("acme/widgets#1 is deployed by %d, want %d", got, holder)
	}
}

// TestAnAttributionPassSpendsAtMostItsCallAllowance: over 300 pairs, 100 pull requests each held
// by the third of three deploys, each pass makes at most 100 calls, no pair is asked twice, and the
// pass after the last answer makes none.
func TestAnAttributionPassSpendsAtMostItsCallAllowance(t *testing.T) {
	t.Parallel()
	rig := newAttributionRig(t)
	merged := time.Now().Add(-48 * time.Hour)
	for i := range 3 {
		rig.deployed(t, "acme/widgets", "renderer", commitNumbered(i+1), merged.Add(time.Duration(i+1)*time.Hour))
	}
	for number := 1; number <= 100; number++ {
		rig.merged(t, "acme/widgets", number, commitNumbered(1000+number), merged.Add(time.Duration(number)*time.Second))
		rig.compares.answer(commitNumbered(1), commitNumbered(1000+number), answerAhead)
		rig.compares.answer(commitNumbered(2), commitNumbered(1000+number), answerDiverged)
		rig.compares.answer(commitNumbered(3), commitNumbered(1000+number), answerBehind)
	}
	before := 0
	for pass, want := range []int{100, 100, 100, 0} {
		rig.pass(t)
		total, most := rig.compares.calls()
		if total-before != want || most > 1 {
			t.Fatalf("pass %d made %d calls, the most for one pair %d: want %d, each pair once", pass+1, total-before, most, want)
		}
		before = total
	}
	var attributed int
	if err := rig.pool.QueryRow(rig.ctx, `select count(*) from pull_request_deploys`).Scan(&attributed); err != nil || attributed != 100 {
		t.Fatalf("%d pull requests are attributed, %v: want all 100", attributed, err)
	}
}

// TestADeployMadeBeforeTheMergeIsNeverAsked: 150 deploys recorded at one instant after a merge but
// deployed before it, more than a pass's call allowance, and one deployed after it whose commit
// holds the merge: the pass asks GitHub about none of the earlier ones, which cannot hold the
// merge commit, and attributes the pull request to the later one with one call.
func TestADeployMadeBeforeTheMergeIsNeverAsked(t *testing.T) {
	t.Parallel()
	rig := newAttributionRig(t)
	merged := time.Now().Add(-48 * time.Hour)
	merge := commitNumbered(1001)
	rig.merged(t, "acme/widgets", 1, merge, merged)
	const before = 150
	if _, err := rig.pool.Exec(rig.ctx, `insert into deploys (repo, program, commit_sha, deployed_at, source, url, recorded_by)
		select 'acme/widgets', 'renderer', lpad(to_hex(n), 40, '0'), $1::timestamptz - n * interval '1 minute', 'route', '',
			'{"kind":"system","id":"test"}'
		from generate_series(1, $2::int) n`, merged, before); err != nil {
		t.Fatalf("store the deploys deployed before the merge: %v", err)
	}
	for n := 1; n <= before; n++ {
		rig.compares.answer(commitNumbered(n), merge, answerAhead)
	}
	holder := rig.deployed(t, "acme/widgets", "renderer", commitNumbered(500), merged.Add(time.Hour))
	rig.compares.answer(commitNumbered(500), merge, answerBehind)
	rig.pass(t)
	if total, _ := rig.compares.calls(); total != 1 {
		t.Fatalf("the pass made %d calls, want 1: a deploy deployed before the merge is no candidate", total)
	}
	if got := rig.deployOf(t, "acme/widgets", 1); got != holder {
		t.Fatalf("acme/widgets#1 is deployed by %d, want %d, the first deploy after its merge that holds it", got, holder)
	}
}

// TestAHoldUnknownLeavesThePullRequestListed: where GitHub cannot answer for the first deploy, the
// pass attributes nothing, not even to a later deploy that holds the merge, and the next pass that
// can read the first deploy's answer attributes the pull request to it.
func TestAHoldUnknownLeavesThePullRequestListed(t *testing.T) {
	t.Parallel()
	rig := newAttributionRig(t)
	merged := time.Now().Add(-48 * time.Hour)
	rig.merged(t, "acme/widgets", 1, commitNumbered(101), merged)
	first := rig.deployed(t, "acme/widgets", "renderer", commitNumbered(1), merged.Add(time.Hour))
	rig.deployed(t, "acme/widgets", "renderer", commitNumbered(2), merged.Add(2*time.Hour))
	rig.compares.answer(commitNumbered(1), commitNumbered(101), answerFails)
	rig.compares.answer(commitNumbered(2), commitNumbered(101), answerBehind)
	rig.pass(t)
	if got := rig.deployOf(t, "acme/widgets", 1); got != 0 {
		t.Fatalf("acme/widgets#1 is deployed by %d while GitHub could not say whether the first deploy holds it", got)
	}
	pending, err := listUnattributedPullRequests(rig.ctx, rig.pool, attributionPassPullRequests)
	if err != nil || len(pending) != 1 {
		t.Fatalf("the pull requests left to attribute are %+v, %v: want acme/widgets#1", pending, err)
	}
	rig.compares.answer(commitNumbered(1), commitNumbered(101), answerBehind)
	rig.pass(t)
	if got := rig.deployOf(t, "acme/widgets", 1); got != first {
		t.Fatalf("acme/widgets#1 is deployed by %d, want %d, the first deploy that holds its merge", got, first)
	}
}

// TestAnUnreadableRepositoryCostsOneCallAPassAndTheOthersAreStillAttributed: 101 pull requests of
// a repository GitHub cannot answer for, one more than a pass's call allowance, merged before a
// pull request of a readable repository: each pass asks about the first of them alone, one call,
// and leaves all of them listed, and the first pass still attributes the readable repository's
// pull request, with one call more.
func TestAnUnreadableRepositoryCostsOneCallAPassAndTheOthersAreStillAttributed(t *testing.T) {
	t.Parallel()
	rig := newAttributionRig(t)
	merged := time.Now().Add(-48 * time.Hour)
	unreadable := attributionPassCalls + 1
	rig.deployed(t, "acme/gadgets", "renderer", commitNumbered(1), merged.Add(time.Hour))
	for number := 1; number <= unreadable; number++ {
		rig.merged(t, "acme/gadgets", number, commitNumbered(1000+number), merged.Add(time.Duration(number)*time.Second))
		rig.compares.answer(commitNumbered(1), commitNumbered(1000+number), answerFails)
	}
	rig.merged(t, "acme/widgets", 1, commitNumbered(2001), merged.Add(time.Hour))
	holder := rig.deployed(t, "acme/widgets", "renderer", commitNumbered(2), merged.Add(2*time.Hour))
	rig.compares.answer(commitNumbered(2), commitNumbered(2001), answerBehind)
	before := 0
	for pass, want := range []int{2, 1} {
		rig.pass(t)
		total, _ := rig.compares.calls()
		if total-before != want {
			t.Fatalf("pass %d made %d calls, want %d: one for acme/gadgets, which GitHub cannot answer for, and one for each other pull request it can attribute", pass+1, total-before, want)
		}
		before = total
		if got := rig.deployOf(t, "acme/widgets", 1); got != holder {
			t.Fatalf("after pass %d acme/widgets#1 is deployed by %d, want %d", pass+1, got, holder)
		}
		pending, err := listUnattributedPullRequests(rig.ctx, rig.pool, attributionPassPullRequests)
		if err != nil || len(pending) != unreadable {
			t.Fatalf("after pass %d the pull requests left to attribute number %d, %v: want acme/gadgets's %d", pass+1, len(pending), err, unreadable)
		}
	}
}
