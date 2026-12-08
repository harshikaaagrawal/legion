package cancel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/githubapp"
	"github.com/sjawhar/envoy/mergegroupcancel"
)

// The run listing's bounds.
const (
	// runsPageSize is one page of GET /repos/{owner}/{repo}/actions/workflows/{workflow}/runs: the
	// ten runs the delivery run reader asks for (delivery's workflowRunsPageSize), since a run
	// object carries its head commit's whole message and a page of a hundred passes the client's
	// 1 MiB response limit.
	runsPageSize = 10
	// resultCap is GitHub's ceiling on one filtered listing: it serves no result past the
	// thousandth, whatever total_count says, so a window holding more is split.
	resultCap = 1000
	// runLifetime is how far back a listing's creation window reaches: GitHub ends a workflow run
	// at 35 days, so no unfinished run is older.
	runLifetime = 35 * 24 * time.Hour
	// listSkew is how far past this process's clock a listing's creation window reaches, for a run
	// GitHub's clock stamped ahead of it.
	listSkew = 10 * time.Minute
	// readAttempts is how many times a read GitHub answered with an outage (a 408 or a 5xx), or
	// that got no answer, is sent before the pass hands the event off.
	readAttempts = 3
)

// activeStatuses are the statuses of a workflow run that has not completed, each a listing of its
// own (GitHub's status filter takes one), in the order a run moves through them: a run that moves
// on between two listings is found in the later one.
var activeStatuses = []string{"requested", "pending", "waiting", "queued", "in_progress"}

// queueBranch begins the head branch of every merge-queue group, as a run names it (no refs/heads/).
var queueBranch = strings.TrimPrefix(QueueRefPrefix, "refs/heads/")

// runItem is one workflow run as GitHub's run listing and run read answer it, limited to what the
// decision reads (mergegroupcancel.Run).
type runItem struct {
	ID           int64     `json:"id"`
	HeadBranch   string    `json:"head_branch"`
	HeadSHA      string    `json:"head_sha"`
	Status       string    `json:"status"`
	CreatedAt    time.Time `json:"created_at"`
	Event        string    `json:"event"`
	DisplayTitle string    `json:"display_title"`
	Actor        *struct {
		Login string `json:"login"`
	} `json:"actor"`
}

func (item runItem) run() mergegroupcancel.Run {
	run := mergegroupcancel.Run{
		ID: item.ID, HeadBranch: item.HeadBranch, HeadSha: item.HeadSHA, Status: item.Status,
		CreatedAt: item.CreatedAt, Event: item.Event, DisplayTitle: item.DisplayTitle,
	}
	if item.Actor != nil {
		run.Actor = item.Actor.Login
	}
	return run
}

// runsPage is one page of the run listing.
type runsPage struct {
	TotalCount   int       `json:"total_count"`
	WorkflowRuns []runItem `json:"workflow_runs"`
}

// runQuery is one listing of the event's workflow: its event, and where set its status, branch and
// head commit.
type runQuery struct {
	event, status, branch, headSHA string
}

func (q runQuery) String() string {
	parts := []string{"event " + q.event}
	if q.status != "" {
		parts = append(parts, "status "+q.status)
	}
	if q.branch != "" {
		parts = append(parts, "branch "+q.branch)
	}
	if q.headSHA != "" {
		parts = append(parts, "head "+q.headSHA)
	}
	return strings.Join(parts, ", ")
}

// repoPath is the event's repository's API path.
func (p *pass) repoPath() string {
	return githubapp.RepoPath(p.owner, p.name)
}

// runsPath is page of q's listing of runs created in [since, until], whole seconds both ends
// included.
func (p *pass) runsPath(q runQuery, since, until time.Time, page int) string {
	values := url.Values{}
	values.Set("event", q.event)
	if q.status != "" {
		values.Set("status", q.status)
	}
	if q.branch != "" {
		values.Set("branch", q.branch)
	}
	if q.headSHA != "" {
		values.Set("head_sha", q.headSHA)
	}
	values.Set("created", since.UTC().Format(time.RFC3339)+".."+until.UTC().Format(time.RFC3339))
	values.Set("exclude_pull_requests", "true")
	values.Set("per_page", strconv.Itoa(runsPageSize))
	values.Set("page", strconv.Itoa(page))
	return p.repoPath() + "/actions/workflows/" + url.PathEscape(p.ev.Workflow) + "/runs?" + values.Encode()
}

// listRuns is every run of q created within the runs' lifetime, every page of it, read in creation
// windows narrow enough for GitHub to serve whole.
func (p *pass) listRuns(ctx context.Context, kind string, q runQuery) ([]mergegroupcancel.Run, error) {
	now := p.clock.Now()
	return p.listWindow(ctx, kind, q, now.Add(-runLifetime).Truncate(time.Second), now.Add(listSkew).Truncate(time.Second))
}

// listWindow is every run of q created in [since, until]: page after page while GitHub's Link names
// a next one. A window whose first page counts more runs than GitHub serves (resultCap) is split
// at its middle second into two windows that neither overlap nor leave a gap, each read the same
// way; one too narrow to split is an error, as is a page that fails, so no listing is ever handed
// on short.
func (p *pass) listWindow(ctx context.Context, kind string, q runQuery, since, until time.Time) ([]mergegroupcancel.Run, error) {
	var runs []mergegroupcancel.Run
	for page := 1; ; {
		body, status, header, err := p.get(ctx, kind, p.runsPath(q, since, until, page))
		if err != nil {
			return nil, fmt.Errorf("list the runs of %s, page %d: %w", q, page, err)
		}
		if status != http.StatusOK {
			return nil, fmt.Errorf("list the runs of %s, page %d: GitHub answered %d", q, page, status)
		}
		var decoded runsPage
		if err := json.Unmarshal(body, &decoded); err != nil {
			return nil, fmt.Errorf("decode the runs of %s, page %d: %w", q, page, githubapp.ShownErr(err))
		}
		if page == 1 && decoded.TotalCount > resultCap {
			if until.Sub(since) < 2*time.Second {
				return nil, fmt.Errorf("list the runs of %s: %d runs created in [%s, %s], past GitHub's %d-result limit, in a window too narrow to split",
					q, decoded.TotalCount, since.UTC().Format(time.RFC3339), until.UTC().Format(time.RFC3339), resultCap)
			}
			middle := since.Add(until.Sub(since) / 2).Truncate(time.Second)
			older, err := p.listWindow(ctx, kind, q, since, middle)
			if err != nil {
				return nil, err
			}
			newer, err := p.listWindow(ctx, kind, q, middle.Add(time.Second), until)
			if err != nil {
				return nil, err
			}
			return append(older, newer...), nil
		}
		if len(decoded.WorkflowRuns) > runsPageSize {
			return nil, fmt.Errorf("list the runs of %s, page %d: GitHub answered %d runs, more than the %d asked for", q, page, len(decoded.WorkflowRuns), runsPageSize)
		}
		for _, item := range decoded.WorkflowRuns {
			runs = append(runs, item.run())
		}
		next, ok, err := nextPage(header)
		switch {
		case err != nil:
			return nil, fmt.Errorf("list the runs of %s, page %d: %w", q, page, err)
		case !ok:
			return runs, nil
		case next != page+1:
			return nil, fmt.Errorf("list the runs of %s: the Link after page %d names page %d", q, page, next)
		}
		page = next
	}
}

// nextPage is the page the rel="next" link of header's Link names, and false where it names none:
// the last page. The link itself is not followed, since GitHub writes it under /repositories/{id}/,
// which the cancel client's repository-scoped reads refuse; the next request asks the same path
// for that page.
func nextPage(header http.Header) (int, bool, error) {
	for link := range strings.SplitSeq(header.Get("Link"), ",") {
		target, params, _ := strings.Cut(link, ";")
		next := false
		for param := range strings.SplitSeq(params, ";") {
			next = next || strings.TrimSpace(param) == `rel="next"`
		}
		if !next {
			continue
		}
		parsed, err := url.Parse(strings.TrimSuffix(strings.TrimPrefix(strings.TrimSpace(target), "<"), ">"))
		if err != nil {
			return 0, false, fmt.Errorf("parse the next page link: %w", githubapp.ShownErr(err))
		}
		page, err := strconv.Atoi(parsed.Query().Get("page"))
		if err != nil || page < 2 {
			return 0, false, fmt.Errorf("the next page link names no page after the first: %s", githubapp.ShownBody(parsed.RawQuery))
		}
		return page, true, nil
	}
	return 0, false, nil
}

// readRun is run id as GitHub answers its read, and false where GitHub knows no such run (404).
func (p *pass) readRun(ctx context.Context, id int64) (mergegroupcancel.Run, bool, error) {
	body, status, _, err := p.get(ctx, "run_read", p.repoPath()+"/actions/runs/"+strconv.FormatInt(id, 10))
	switch {
	case err != nil:
		return mergegroupcancel.Run{}, false, fmt.Errorf("read run %d: %w", id, err)
	case status == http.StatusNotFound:
		return mergegroupcancel.Run{}, false, nil
	case status != http.StatusOK:
		return mergegroupcancel.Run{}, false, fmt.Errorf("read run %d: GitHub answered %d", id, status)
	}
	var item runItem
	if err := json.Unmarshal(body, &item); err != nil || item.ID != id {
		return mergegroupcancel.Run{}, false, fmt.Errorf("read run %d: GitHub's answer names another run or does not decode", id)
	}
	return item.run(), true, nil
}

// readRef is branch's commit as GitHub's REST ref read answers it (GET
// /repos/{owner}/{repo}/git/ref/heads/{branch}, the exact ref), and "" where the branch is gone
// (404).
func (p *pass) readRef(ctx context.Context, kind, branch string) (string, error) {
	segments := strings.Split(branch, "/")
	for i, segment := range segments {
		segments[i] = url.PathEscape(segment)
	}
	body, status, _, err := p.get(ctx, kind, p.repoPath()+"/git/ref/heads/"+strings.Join(segments, "/"))
	switch {
	case err != nil:
		return "", fmt.Errorf("read refs/heads/%s: %w", branch, err)
	case status == http.StatusNotFound:
		return "", nil
	case status != http.StatusOK:
		return "", fmt.Errorf("read refs/heads/%s: GitHub answered %d", branch, status)
	}
	var ref struct {
		Ref    string `json:"ref"`
		Object struct {
			SHA string `json:"sha"`
		} `json:"object"`
	}
	if err := json.Unmarshal(body, &ref); err != nil || ref.Ref != "refs/heads/"+branch || ref.Object.SHA == "" {
		return "", fmt.Errorf("read refs/heads/%s: GitHub's answer names another ref or no commit", branch)
	}
	return ref.Object.SHA, nil
}

// readRefs is one snapshot of the removed branch and its base: the branch's read (readBranch),
// then the base's right after it (readBase).
func (p *pass) readRefs(ctx context.Context, branch, base string) (RefSnapshot, error) {
	snapshot, err := p.readBranch(ctx, branch)
	if err != nil {
		return RefSnapshot{}, err
	}
	if snapshot.Base, err = p.readBase(ctx, base); err != nil {
		return RefSnapshot{}, err
	}
	return snapshot, nil
}

// readBranch is the removed branch's read, taken at its start, with no base read yet (an empty
// Base). A read that failed, a rate limit, and the pass's end or its process's stop, is an error.
func (p *pass) readBranch(ctx context.Context, branch string) (RefSnapshot, error) {
	snapshot := RefSnapshot{At: p.clock.Now()}
	var err error
	if snapshot.Branch, err = p.readRef(ctx, "branch_ref", branch); err != nil {
		return RefSnapshot{}, err
	}
	return snapshot, nil
}

// readBase is base's commit, read for a snapshot right after its branch. A read that failed or
// found no base answers "", unknown, which the decision refuses to cancel on
// (mergegroupcancel.Decision.Unknown); a rate limit, and the pass's end or its process's stop, is
// an error.
func (p *pass) readBase(ctx context.Context, base string) (string, error) {
	sha, err := p.readRef(ctx, "base_ref", base)
	if err != nil {
		if _, limited := githubapp.AsRateLimit(err); limited || errors.Is(err, errStopped) || errors.Is(err, errDeadline) || errors.Is(err, errShutdown) {
			return "", err
		}
		p.log.Warn("dispatch: merge group cancel: the base read failed, so this snapshot's base is unknown", "base", base, "error", err)
	}
	return sha, nil
}

// merged reports whether base contains head: GitHub's compare of head with base answers identical
// or ahead (base is head, or has head behind it), as CI's removal act reads it.
func (p *pass) merged(ctx context.Context, head, base string) (bool, error) {
	body, status, _, err := p.get(ctx, "compare", p.repoPath()+"/compare/"+url.PathEscape(head)+"..."+url.PathEscape(base))
	switch {
	case err != nil:
		return false, fmt.Errorf("compare %s with %s: %w", head, base, err)
	case status != http.StatusOK:
		return false, fmt.Errorf("compare %s with %s: GitHub answered %d", head, base, status)
	}
	var compared struct {
		Status string `json:"status"`
	}
	if err := json.Unmarshal(body, &compared); err != nil || compared.Status == "" {
		return false, fmt.Errorf("compare %s with %s: GitHub's answer names no status", head, base)
	}
	return compared.Status == "identical" || compared.Status == "ahead", nil
}

// get is GET path with the read token, sent while the pass holds its claim and the event's
// deadline has not passed, each attempt ending by the earlier of the two. A read GitHub answered
// with an outage (a 408 or a 5xx), or that got no answer, is sent again, readAttempts in all. A
// rate limit, held by the limits every process shares or answered by GitHub, is a
// *githubapp.RateLimitError, and the pass's end is errStopped, errDeadline or errShutdown. Every
// other status is the caller's.
func (p *pass) get(ctx context.Context, kind, path string) ([]byte, int, http.Header, error) {
	for attempt := 1; ; attempt++ {
		attemptCtx, cancel, err := p.request(ctx, kind)
		if err != nil {
			return nil, 0, nil, err
		}
		body, status, header, err := p.w.GitHub.Read(attemptCtx, p.owner, p.name, path, "")
		cancel()
		if err != nil {
			if ended := p.ended(); ended != nil {
				return nil, 0, nil, ended
			}
			if _, limited := githubapp.AsRateLimit(err); limited || attempt == readAttempts || !retried(err) {
				return nil, 0, nil, err
			}
			continue
		}
		if limited := githubapp.RateLimit(status, header, body); limited != nil {
			return nil, status, header, limited
		}
		if (status == http.StatusRequestTimeout || status >= 500) && attempt < readAttempts {
			continue
		}
		return body, status, header, nil
	}
}

// retried reports whether a read that failed with err is sent again: an answer past the response
// limit and an installation whose grant cannot read are the same on every attempt.
func retried(err error) bool {
	var tooLarge *githubapp.ResponseTooLargeError
	return !errors.As(err, &tooLarge) && !errors.Is(err, githubapp.ErrNoActionsRead) &&
		!errors.Is(err, githubapp.ErrNoContentsRead) && !errors.Is(err, githubapp.ErrNoAppKey)
}

// request is the context one request of the pass is sent under: the hold's, which ends once the
// claim is lost or the process stops, ending by requestEnd's time, and each of its attempts written
// as a request line of kind. It is requestEnd's error where no request may start.
func (p *pass) request(ctx context.Context, kind string) (context.Context, context.CancelFunc, error) {
	end, err := p.requestEnd()
	if err != nil {
		return nil, nil, err
	}
	bounded, cancel := p.clock.WithDeadline(ctx, end)
	return githubapp.WithRequestObserver(bounded, p.requestLine(kind)), cancel, nil
}

// ended is the pass's end where a request failed because of it: requestEnd's error, and nil where
// the pass may still send.
func (p *pass) ended() error {
	_, err := p.requestEnd()
	return err
}

// requestEnd is the time a request of the pass starting now ends by: the earlier of the claim's
// request deadline as last confirmed and the event's deadline. It is errShutdown once the process
// is stopping, errStopped once the claim has expired as last confirmed or been lost, and
// errDeadline once the event's deadline has passed. A stopping process is checked first, so its
// pass releases the event for another process rather than stop or hand it off.
func (p *pass) requestEnd() (time.Time, error) {
	if p.stopping() {
		return time.Time{}, errShutdown
	}
	now := p.clock.Now()
	end, ok := p.hold.live(now)
	switch {
	case !ok:
		return time.Time{}, errStopped
	case !now.Before(p.deadline):
		return time.Time{}, errDeadline
	case p.deadline.Before(end):
		end = p.deadline
	}
	return end, nil
}

// requestLine writes the line of each HTTP attempt of a request of kind: the App, installation and
// authentication it went under, its method and path template, its answer and GitHub's rate-limit
// headers, each "unknown" where the attempt carried none. No token, query or body is written.
func (p *pass) requestLine(kind string) func(githubapp.RequestAnswer) {
	return func(answer githubapp.RequestAnswer) {
		rate := answer.Rate
		p.log.Info("dispatch: merge group cancel request",
			"app_id", known(answer.AppID, answer.AppID != 0),
			"installation", known(answer.Installation, answer.Installation != 0),
			"auth", authKind(answer.PathTemplate), "call", kind,
			"method", answer.Method, "template", answer.PathTemplate,
			"answer", known(int64(answer.Answer), answer.Answer != 0),
			"rate_resource", known(rate.Resource, rate.HasResource),
			"rate_limit", known(rate.Limit, rate.HasLimit),
			"rate_remaining", known(rate.Remaining, rate.HasRemaining),
			"rate_used", known(rate.Used, rate.HasUsed),
			"rate_reset", known(rate.Reset, rate.HasReset))
	}
}

// known is value, or "unknown" where the attempt did not carry it.
func known[T any](value T, has bool) any {
	if !has {
		return "unknown"
	}
	return value
}

// authKind is how an attempt to template authenticated: the App's JWT for the App's own routes and
// an installation lookup, an installation token for every repository route.
func authKind(template string) string {
	switch {
	case template == "/app" || strings.HasPrefix(template, "/app/") || strings.HasSuffix(template, "/installation"):
		return "app_jwt"
	case template == "/installation/repositories" || strings.HasPrefix(template, "/repos/"):
		return "installation_token"
	}
	return "unknown"
}
