package dispatch

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/sjawhar/envoy/httpoutage"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/redact"
	"github.com/sjawhar/legion/daemon/internal/tlsalert"
)

const requestTimeout = 10 * time.Second

// unstampedUserAgent is the User-Agent of a client given no release (Release).
const unstampedUserAgent = "legion-daemon/(devel)"

const dispatchServer = "Dispatch"

type HTTPClient struct {
	baseURL    string
	userAgent  string
	timeout    time.Duration
	httpClient *http.Client
	// session is the session every write names as its actor (WritesAs). It is empty for a client
	// made with no option, whose writes name the session of the key's project (DaemonSession).
	session string
	// log takes the Warn line IssueRow and IssueChildren log before each read of an issue's
	// detail (Logs).
	log *slog.Logger
}

type Option func(*HTTPClient)

// WritesAs makes every write of the client name session as its actor, on an issue of any project.
// Under dispatch_token_broker the daemon passes the session its broker token proves, because
// Dispatch refuses a write whose actor names another session (403 ACTOR_SESSION_MISMATCH).
func WritesAs(session string) Option {
	return func(c *HTTPClient) { c.session = session }
}

// Release makes every request of the client name release, the build the daemon runs, in its
// User-Agent (`legion-daemon/<release>`), so Dispatch's access log tells the daemon's calls from
// other clients. An empty release names none, and the client keeps `legion-daemon/(devel)`,
// as a client made without this option does.
func Release(release string) Option {
	return func(c *HTTPClient) {
		if release != "" {
			c.userAgent = "legion-daemon/" + release
		}
	}
}

// Logs makes the client log through log: the Warn line IssueRow and IssueChildren log before each
// read of an issue's detail. A nil log names none, and the client keeps slog.Default(), as a
// client made without this option does.
func Logs(log *slog.Logger) Option {
	return func(c *HTTPClient) {
		if log != nil {
			c.log = log
		}
	}
}

func New(baseURL string, transport http.RoundTripper, options ...Option) *HTTPClient {
	c := &HTTPClient{
		baseURL:    strings.TrimRight(baseURL, "/"),
		userAgent:  unstampedUserAgent,
		timeout:    requestTimeout,
		httpClient: &http.Client{Transport: transport},
		log:        slog.Default(),
	}
	for _, option := range options {
		option(c)
	}
	return c
}

// BearerTransport is a RoundTripper that sends each request through base (http.DefaultTransport
// when nil) with `Authorization: Bearer <token>` and changes nothing else, so a request goes on the
// wire as it did when the client set the header itself. A redirect to another host name than the
// request was made to is sent without it, as Go's client sent no Authorization header its caller
// set on such a redirect: the bearer reaches Dispatch's host and no other. Go's client also kept
// it on a redirect to a subdomain of that host; this does not.
func BearerTransport(token string, base http.RoundTripper) http.RoundTripper {
	if base == nil {
		base = http.DefaultTransport
	}
	return bearerTransport{authorization: "Bearer " + token, base: base}
}

type bearerTransport struct {
	authorization string
	base          http.RoundTripper
}

func (b bearerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	presented := r.Clone(r.Context())
	if strings.EqualFold(r.URL.Hostname(), firstRequest(r).URL.Hostname()) {
		presented.Header.Set("Authorization", b.authorization)
	}
	return b.base.RoundTrip(presented)
}

// firstRequest is the request the caller made that r is a redirect of, or r itself: Go's client
// sets each redirect's Response to the answer that redirected it, whose Request is the one before.
func firstRequest(r *http.Request) *http.Request {
	for r.Response != nil && r.Response.Request != nil {
		r = r.Response.Request
	}
	return r
}

// ListIssues reads GET /api/v1/issues?project=<project>: every issue of the project, in the order
// Dispatch lists them (by lifecycle status, then rank). It keeps those whose status is one of
// statuses, every issue where statuses is empty, and keeps that order.
func (c *HTTPClient) ListIssues(ctx context.Context, project string, statuses []string) ([]IssueSummary, error) {
	query := url.Values{}
	query.Set("project", project)
	return c.listIssues(ctx, query, statuses)
}

// ListChildren reads GET /api/v1/issues?parent=<parent> with no project: every issue whose
// Dispatch parent is parent, in any project, in Dispatch's order.
func (c *HTTPClient) ListChildren(ctx context.Context, parent string) ([]IssueSummary, error) {
	query := url.Values{}
	query.Set("parent", parent)
	return c.listIssues(ctx, query, nil)
}

// listIssues reads GET /api/v1/issues with query, and keeps the summaries whose status is one of
// statuses, all of them for none, in Dispatch's order.
func (c *HTTPClient) listIssues(ctx context.Context, query url.Values, statuses []string) ([]IssueSummary, error) {
	var response []issueSummaryResponse
	if err := c.request(ctx, http.MethodGet, "/api/v1/issues?"+query.Encode(), nil, &response); err != nil {
		return nil, err
	}

	wanted := make(map[string]struct{}, len(statuses))
	for _, status := range statuses {
		wanted[status] = struct{}{}
	}
	issues := make([]IssueSummary, 0, len(response))
	for _, issue := range response {
		if len(wanted) > 0 {
			if _, ok := wanted[issue.Status]; !ok {
				continue
			}
		}
		issues = append(issues, issue.summary())
	}
	return issues, nil
}

// DeliveryRank asks Dispatch for one decision without writing a row or appending an event.
func (c *HTTPClient) DeliveryRank(ctx context.Context, project string, returned, starting, holding, waiting []string) (DeliveryRankAnswer, error) {
	if returned == nil {
		returned = []string{}
	}
	if starting == nil {
		starting = []string{}
	}
	if holding == nil {
		holding = []string{}
	}
	if waiting == nil {
		waiting = []string{}
	}
	body := struct {
		Returned []string `json:"returned"`
		Starting []string `json:"starting"`
		Holding  []string `json:"holding"`
		Waiting  []string `json:"waiting"`
	}{returned, starting, holding, waiting}
	var response deliveryRankResponse
	path := "/api/v1/projects/" + url.PathEscape(project) + "/delivery-rank"
	if err := c.request(ctx, http.MethodPost, path, body, &response); err != nil {
		if NoRoute(err) {
			err = fmt.Errorf("%w: %w", ErrNoDeliveryRankRoute, err)
		}
		return DeliveryRankAnswer{}, err
	}
	if response.Unread != nil {
		return DeliveryRankAnswer{Unread: response.Unread}, nil
	}
	return DeliveryRankAnswer{Decision: &response.RankDecision}, nil
}

// ParkedLabelled reads GET /api/v1/issues?project=<project>&label=legion&status=<each of
// ParkedStatuses>: the issues of project that carry LegionLabel and stand in a parked status, in
// Dispatch's order, each as the listing answers it. A person's approval queues a handover only of
// an issue among them (intake.DispatchArtifact.MayQueueHandover). A listing row carries no
// document, ask or child of its issue, where the issue's detail carries each version of each of
// its documents, so this read does not grow with one issue's history. Dispatch matches the label
// without case, as CarriesLegionLabel does.
func (c *HTTPClient) ParkedLabelled(ctx context.Context, project string) ([]IssueSummary, error) {
	query := url.Values{}
	query.Set("project", project)
	query.Set("label", LegionLabel)
	query["status"] = ParkedStatuses

	var response []issueSummaryResponse
	if err := c.request(ctx, http.MethodGet, "/api/v1/issues?"+query.Encode(), nil, &response); err != nil {
		return nil, err
	}
	issues := make([]IssueSummary, len(response))
	for i, issue := range response {
		issues[i] = issue.summary()
	}
	return issues, nil
}

// IssueRow is Client.IssueRow over HTTP. Each read is a request of its own, bounded by
// requestTimeout, and the caller's context bounds them all.
func (c *HTTPClient) IssueRow(ctx context.Context, key string) (Issue, error) {
	var response issueResponse
	if _, err := c.readIssue(ctx, key, issueReads[:], issueRowFallback, &response); err != nil {
		return Issue{}, err
	}
	return response.issue(), nil
}

// IssueChildren is Client.IssueChildren over HTTP, its reads made as IssueRow makes its own.
func (c *HTTPClient) IssueChildren(ctx context.Context, key string) ([]IssueChild, error) {
	var response struct {
		// Children is nil where the answer has no `children` member, and a slice, empty for an
		// issue with no child, where it has one.
		Children *[]IssueChild `json:"children"`
	}
	path, err := c.readIssue(ctx, key, childrenReads[:], issueChildrenFallback, &response)
	if err != nil {
		return nil, err
	}
	if response.Children == nil {
		return nil, fmt.Errorf("Dispatch's answer of GET %s has no children member", path)
	}
	return *response.Children, nil
}

// issueRowFallback and issueChildrenFallback are the Warn lines IssueRow and IssueChildren log
// before each read they make past their first (readIssue).
const (
	issueRowFallback      = "Dispatch does not serve the issue row read; reading the issue's whole detail"
	issueChildrenFallback = "Dispatch does not serve the issue children read; reading the issue's whole detail"
)

// readIssue makes reads of the issue key in their order and decodes into into the answer of the
// last read it makes, whose path it returns with that read's error. It moves to the next read
// only on a refusal issueReadNotServed names, and logs fallback before it, with the issue, the
// refusal and the read it makes next; it returns every other answer of a read as it is.
func (c *HTTPClient) readIssue(ctx context.Context, key string, reads []issueRead, fallback string, into any) (string, error) {
	escaped := url.PathEscape(key)
	path := reads[0].path(escaped)
	for _, next := range reads[1:] {
		err := c.request(ctx, http.MethodGet, path, nil, into)
		refusal, notServed := issueReadNotServed(err)
		if !notServed {
			return path, err
		}
		path = next.path(escaped)
		c.log.Warn(fallback, "issue", key, "refused", refusalName(refusal), "read", http.MethodGet+" "+path)
	}
	return path, c.request(ctx, http.MethodGet, path, nil, into)
}

// issueRead is one read IssueRow or IssueChildren makes of an issue: the route its key follows,
// and the query after the key.
type issueRead struct{ route, query string }

func (r issueRead) path(escaped string) string { return r.route + escaped + r.query }

// issueReads are the reads IssueRow makes of one issue, in its order: the row alone, then the
// /api/v2 detail, which every Dispatch that serves /api/v2 answers, then the /api/v1 detail, for a
// Dispatch with no /api/v2. The /api/v2 detail comes before the /api/v1 detail because it reads an
// issue with many documents in a fraction of the /api/v1 detail's time.
var issueReads = [...]issueRead{
	{route: "/api/v2/issues/", query: "?exclude=artifacts"},
	{route: "/api/v2/issues/"},
	{route: "/api/v1/issues/"},
}

// childrenReads are the reads IssueChildren makes of one issue, in IssueRow's order, each one
// asking for the children: the /api/v2 reads answer them only where include=children asks for
// them, and the /api/v1 detail lists them unasked.
var childrenReads = [...]issueRead{
	{route: "/api/v2/issues/", query: "?exclude=artifacts&include=children"},
	{route: "/api/v2/issues/", query: "?include=children"},
	{route: "/api/v1/issues/"},
}

// IssueResults reads GET /api/v1/issues/{key}/results, with no query: Dispatch's computed state of
// each check of the issue's Verification document, at what Dispatch compares each check with.
func (c *HTTPClient) IssueResults(ctx context.Context, key string) (IssueResults, error) {
	return c.issueResults(ctx, key, "")
}

// IssueResultsAt reads GET /api/v1/issues/{key}/results?at=<commit>: the same states, each check
// compared with the one commit alone. A read that names no commit is refused before it is sent.
// The close reads it at the newest merge's final head, for a before_merge check that has no
// subject there.
func (c *HTTPClient) IssueResultsAt(ctx context.Context, key, commit string) (IssueResults, error) {
	if commit == "" {
		return IssueResults{}, fmt.Errorf("read the results of %s at a commit: no commit is named", key)
	}
	return c.issueResults(ctx, key, commit)
}

// issueResults is the results read of key, at commit where one is named.
func (c *HTTPClient) issueResults(ctx context.Context, key, commit string) (IssueResults, error) {
	path := "/api/v1/issues/" + url.PathEscape(key) + "/results"
	if commit != "" {
		path += "?" + url.Values{"at": {commit}}.Encode()
	}
	var response IssueResults
	if err := c.request(ctx, http.MethodGet, path, nil, &response); err != nil {
		return IssueResults{}, err
	}
	if response.Issue != key {
		return IssueResults{}, fmt.Errorf("read the results of %s: Dispatch answered the results of %q", key, response.Issue)
	}
	return response, nil
}

// issueReadNotServed is IssueRow's rule: whether err is Dispatch refusing a read of one issue as a
// read it does not serve, and that refusal. Such a refusal is a Dispatch *Error whose status is a
// 4xx other than a 404 IssueNotFound, a 408 and a 429: a 400 QUERY_KEY_UNKNOWN from a Dispatch
// older than the row read, a router's 404 for a path it does not serve, a codeless 4xx from a
// proxy, and a 401 or a 403 the row read gives a credential. A 404 IssueNotFound is the issue
// missing, and a 5xx, a 408 and a 429 (httpoutage.Is) say to come back later, as a transport
// failure and a deadline do: another read does not answer any of them.
func issueReadNotServed(err error) (*Error, bool) {
	var refusal *Error
	if !errors.As(err, &refusal) {
		return nil, false
	}
	switch {
	case refusal.Status < http.StatusBadRequest, httpoutage.Is(refusal.Status),
		refusal.Status == http.StatusNotFound && refusal.Code == IssueNotFound:
		return nil, false
	}
	return refusal, true
}

// refusalName is a refusal as the Warn line of IssueRow and IssueChildren names it: its status and
// its code, or its status alone where Dispatch's answer carried no code.
func refusalName(refusal *Error) string {
	if refusal.Code == "" {
		return strconv.Itoa(refusal.Status)
	}
	return strconv.Itoa(refusal.Status) + " " + refusal.Code
}

// WebhookAppInstalled reads GET /api/v1/github/app-installation/{owner}/{repo}: whether
// Dispatch's GitHub App, the one GitHub sends repo's webhook events through to Envoy, is installed
// on repo (owner/name). A Dispatch older than the route answers 404, an *Error Missing reports.
func (c *HTTPClient) WebhookAppInstalled(ctx context.Context, repo string) (bool, error) {
	owner, name, _ := strings.Cut(repo, "/")
	var response struct {
		Installed bool `json:"installed"`
	}
	if err := c.request(ctx, http.MethodGet, "/api/v1/github/app-installation/"+url.PathEscape(owner)+"/"+url.PathEscape(name), nil, &response); err != nil {
		return false, err
	}
	return response.Installed, nil
}

func deref(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

// SetStatusAt updates an issue's status through PATCH /api/v1/issues/{key}, fenced on the issue's
// sequence as the caller read it (expected_sequence), as HandOver fences its own write: Dispatch
// refuses the write with ISSUE_CHANGED when anything was recorded on the issue since that read,
// rather than writing over it. Every event moves the sequence, the daemon's own messages among
// them, so a refusal says only that the read is stale: the caller reads the issue again and decides
// from what it then shows (the outbox's status row), or answers its own caller so (the routes that
// write a status for a caller). It returns the issue as Dispatch answers the write: as the write
// left it, at the sequence of the event the write made (issue.updated, or issue.closed for done).
// Dispatch appends that event for every status it is sent, the issue's own status included.
func (c *HTTPClient) SetStatusAt(ctx context.Context, issue Issue, status string) (Issue, error) {
	var response issueResponse
	if err := c.request(ctx, http.MethodPatch, "/api/v1/issues/"+url.PathEscape(issue.Key), daemonWrite{
		Status:           status,
		ExpectedSequence: issue.LastSeq,
		Actor:            c.actor(issue.Key),
	}, &response); err != nil {
		return Issue{}, err
	}
	return response.issue(), nil
}

// SetAcceptanceStatus makes write, the daemon's own acceptance of an issue — retro, which sign_off
// writes, or done, which close_root writes — under its key (AcceptanceWrite.Key), sent with
// refuse_open_foreign_children, so Dispatch refuses it while a child of another project is open
// under the issue. That refusal is a 409 FOREIGN_CHILD_OPEN *Error whose Issues name each such
// child with its project and status. Dispatch takes the field beside retro or done alone, and
// holds the lock every parent write takes across its check and its write, so no child is filed
// under the issue between the two. The write is fenced on write.Sequence (expected_sequence), as
// SetStatusAt's is: Dispatch refuses it with ISSUE_CHANGED when anything was recorded on the issue
// since, so a person's move after that read is never written over. Dispatch's keyed layer settles
// the request under its key: the error, nil included, reads as a Verdict (VerdictOf), and a
// 2xx that names no key back is answered as an *Error whose verdict is Unsettled.
func (c *HTTPClient) SetAcceptanceStatus(ctx context.Context, write AcceptanceWrite) (Issue, error) {
	var response issueResponse
	if err := c.requestKeyed(ctx, http.MethodPatch, "/api/v1/issues/"+url.PathEscape(write.Issue), write.Key, daemonWrite{
		Status:                    write.Status,
		ExpectedSequence:          write.Sequence,
		RefuseOpenForeignChildren: true,
		Actor:                     c.actor(write.Issue),
	}, &response); err != nil {
		return Issue{}, err
	}
	return response.issue(), nil
}

// SetStatusMarked writes the issue's status as SetStatusAt does, marked with writeID, through POST
// /api/v2/issues/{key}/status-writes with the body {status, expected_sequence, write_id, actor}:
// Dispatch writes the status as its PATCH does, fenced on issue.LastSeq, and stores writeID on the
// write's own issue event (issue.updated, or issue.closed for done) and on no other. It goes
// through Dispatch's keyed layer as SetAcceptanceStatus does, under statusWriteKey(writeID,
// issue.LastSeq, keyRound), so its error, nil included, reads as a Verdict (VerdictOf) and a 2xx
// that names no key back is an *Error whose verdict is Unsettled. It calls the /api/v2 path
// because there a Dispatch that does not serve the route answers its router's own 404 NO_ROUTE
// (NoRouteAtV2), a code no handler answers; under /api/v1 the router's code, NOT_FOUND, is a
// handler's too.
func (c *HTTPClient) SetStatusMarked(ctx context.Context, issue Issue, status, writeID string, keyRound int) (Issue, error) {
	var response issueResponse
	if err := c.requestKeyed(ctx, http.MethodPost, "/api/v2/issues/"+url.PathEscape(issue.Key)+"/status-writes",
		statusWriteKey(writeID, issue.LastSeq, keyRound), markedStatusWrite{
			Status:           status,
			ExpectedSequence: issue.LastSeq,
			WriteID:          writeID,
			Actor:            c.actor(issue.Key),
		}, &response); err != nil {
		return Issue{}, err
	}
	return response.issue(), nil
}

// ReleaseClaim clears the issue's Dispatch claim through DELETE /api/v1/issues/{key}/claim, as
// the daemon's own session. The actor body is required, not an extra: Dispatch's route decodes
// the request and refuses one that carries no Content-Type: application/json, which request sets
// only for a non-nil body. Every other daemonWrite field is omitempty, so what goes over the wire
// is the actor alone, which is all the route accepts. Dispatch answers 409 ISSUE_CLAIMED when
// this caller may not release the holder, and 409 CLAIM_CONTENDED when the holder changed twice
// while the request ran, so nothing was applied.
func (c *HTTPClient) ReleaseClaim(ctx context.Context, key string) error {
	return c.request(ctx, http.MethodDelete, "/api/v1/issues/"+url.PathEscape(key)+"/claim", daemonWrite{Actor: c.actor(key)}, nil)
}

// PutGatedSteps publishes the deployment's design-gate steps onto project's row through PUT
// /api/v1/projects/{key}/gated-steps, as the daemon's own session, the actor every write of this
// client carries. The list is always sent, empty for a deployment that gates nothing: Dispatch
// refuses a body that names no list rather than read it as the empty one, so a nil slice would
// be refused where it means the same thing. A Dispatch older than the route answers its router's
// 404 (NoRoute), which the outbox's row waits on: the route arrives with the next server release,
// and nothing is lost by waiting for it.
func (c *HTTPClient) PutGatedSteps(ctx context.Context, project string, steps []string) error {
	if steps == nil {
		steps = []string{}
	}
	return c.request(ctx, http.MethodPut, "/api/v1/projects/"+url.PathEscape(project)+"/gated-steps", gatedStepsWrite{
		Steps: steps,
		Actor: c.actor(project),
	}, nil)
}

// ProjectControllerRecord is the binding and revision Dispatch retained.
type ProjectControllerRecord struct {
	Session   *string    `json:"session"`
	WrittenAt *time.Time `json:"written_at"`
	Revision  *int64     `json:"revision"`
}

// PutProjectController sends the daemon's current binding and its durable revision.
// A nil session revokes the binding. Only a workflow with a broker credential calls this method.
// Dispatch can retain a different binding or revision when it ignores a stale publication.
func (c *HTTPClient) PutProjectController(ctx context.Context, project string, session *string, revision int64) (ProjectControllerRecord, error) {
	var stored ProjectControllerRecord
	if err := c.request(ctx, http.MethodPut, "/api/v1/projects/"+url.PathEscape(project)+"/controller", struct {
		Session  *string `json:"session"`
		Revision int64   `json:"revision"`
		Actor    actor   `json:"actor"`
	}{Session: session, Revision: revision, Actor: c.actor(project)}, &stored); err != nil {
		return ProjectControllerRecord{}, err
	}
	return stored, nil
}

// PutDesignGates publishes the document each of the issue's design-gate steps records onto its
// row through PUT /api/v1/issues/{key}/design-gates, as the daemon's own session, the actor
// every write of this client carries. The write replaces the issue's whole set, appends no event
// and notifies nobody. The list is always sent, empty for an issue whose gates record no
// document: Dispatch refuses a body that names no list rather than read it as the empty one, so a
// nil slice would be refused where it means the same thing. Dispatch answers 400 INVALID_ISSUE
// for a set it will not take and 404 ISSUE_NOT_FOUND for an issue it does not know; a Dispatch
// older than the route answers its router's 404 (NoRoute), which the outbox's row waits on until
// the server release that has the route. A Dispatch that has the route but not an entry's `holds`
// ignores that member, as it ignores every member a body carries that it does not declare (its
// decodeJSON), and answers 200: the publish finishes, and that Dispatch keeps no `holds` for the
// row. Its advice then reads the row by the project's gated steps, so a `criteria` row a root
// registered beside a deployment whose list names `spec` and not `criteria` is left out of the
// superseded-approval advice until the set is published again, which every daemon boot does
// (queueRecordedGatesPublish). So deploy Dispatch first, or restart the daemon once Dispatch has
// the column.
func (c *HTTPClient) PutDesignGates(ctx context.Context, key string, gates []DesignGateDocument) error {
	if gates == nil {
		gates = []DesignGateDocument{}
	}
	return c.request(ctx, http.MethodPut, "/api/v1/issues/"+url.PathEscape(key)+"/design-gates", designGatesWrite{
		Gates: gates,
		Actor: c.actor(key),
	}, nil)
}

// PutRoleHolders publishes the session of each Legion role of the issue, with the claim it holds the
// role by and whether that claim works the role's step, through PUT
// /api/v2/issues/{key}/role-holder-session-set, as the daemon's own session: the route takes a
// Legion daemon's session alone. That route is new in the server release that carries it, and it
// carries the whole set by session, two sessions of one role among them; the release before served
// /api/v1/issues/{key}/role-holders and /api/v2/issues/{key}/role-holder-set, which keep one session
// per role and refuse a role named twice (400 INVALID_ROLE_HOLDER), so the daemon publishes to the
// new route rather than either of those. The write replaces the issue's whole set. A change to its
// pairs appends quiet issue.role_holders_changed; a publication of the same set appends no event and
// notifies nobody. The list is always sent, empty for an issue where no session holds a role:
// Dispatch refuses a body that names no list, and the empty list is the publication that removes
// every holder. Dispatch answers 400 INVALID_ROLE_HOLDER for a set it will not take and 404
// ISSUE_NOT_FOUND for an issue it does not know; a Dispatch older than the route, which serves no
// path for it, answers its router's 404 NO_ROUTE (the /api/v2 no-route code, not ISSUE_NOT_FOUND),
// which the outbox's row waits on until the server release that has the route, so the daemon and
// Dispatch deploy in either order.
func (c *HTTPClient) PutRoleHolders(ctx context.Context, key string, holders []RoleHolder) error {
	if holders == nil {
		holders = []RoleHolder{}
	}
	return c.request(ctx, http.MethodPut, "/api/v2/issues/"+url.PathEscape(key)+"/role-holder-session-set", roleHoldersWrite{
		Holders: holders,
		Actor:   c.actor(key),
	}, nil)
}

// PutStep writes one start or one end of a step onto Dispatch's record id of the issue key,
// through PUT /api/v1/issues/{key}/steps/{id}, as the daemon's own session: the route takes a
// record of the issue from a Legion daemon's session alone. The write appends no event and
// notifies nobody. Dispatch answers 400 STEP_INPUT for a value it will not take, 403 STEP_WRITER
// for any other writer, 404 ISSUE_NOT_FOUND for an issue it does not know and 409
// STEP_OTHER_ISSUE for an id that is a record of another issue; a Dispatch older than the route
// answers its router's 404 (NoRoute), which the outbox's row waits on until the server release
// that has it.
func (c *HTTPClient) PutStep(ctx context.Context, key, id string, write StepWrite) error {
	return c.request(ctx, http.MethodPut, "/api/v1/issues/"+url.PathEscape(key)+"/steps/"+url.PathEscape(id), stepWrite{
		StepWrite: write,
		Actor:     c.actor(key),
	}, nil)
}

// PutStepRating writes the rating a retro gave the plan onto the retro's record id of the issue
// key, through the record's rating route, PUT /api/v1/issues/{key}/steps/{id}/rating, as the
// daemon's own session. The body is the step write's, with the identity of the retro's run, which
// makes the record where its start and end have not landed yet, and the rating and its reason. The
// rating has a route of its own because the step route ignores a member it does not declare, so a
// rating sent there would be answered 200 and lost. Dispatch answers the step route's refusals,
// and 400 STEP_INPUT for a rating off its rule or on a record that is no retro; a Dispatch older
// than the route answers its router's 404 (NoRoute), which the outbox's row waits on.
func (c *HTTPClient) PutStepRating(ctx context.Context, key, id string, write StepWrite, rating PlanRating) error {
	return c.request(ctx, http.MethodPut, "/api/v1/issues/"+url.PathEscape(key)+"/steps/"+url.PathEscape(id)+"/rating", stepRatingWrite{
		StepWrite:  write,
		PlanRating: rating,
		Actor:      c.actor(key),
	}, nil)
}

// PutStepExperiment writes the experiment and the variant of the record's issue onto the record id
// of the issue key, through the record's experiment route, PUT
// /api/v1/issues/{key}/steps/{id}/experiment, as the daemon's own session. The body is the run's
// identity out of write, of which Dispatch sets each field the record does not hold yet and keeps
// each it holds, and the pair, and no other field: the start, the end and the rating are the
// record's own writes, which the outbox sends first (publishStepRecord), so a Dispatch older than
// this route takes the record and only the pair waits. The pair has a route of its own because the
// step route and the rating route ignore a member they do not declare, so a pair sent there would
// be answered 200 and lost. Dispatch answers the step route's refusals, and 400 STEP_INPUT for a
// pair off its rule; a Dispatch older than the route answers its router's 404 (NoRoute), which the
// outbox's row waits on.
func (c *HTTPClient) PutStepExperiment(ctx context.Context, key, id string, write StepWrite, experiment StepExperiment) error {
	identity := StepWrite{Task: write.Task, Step: write.Step, Kind: write.Kind, Role: write.Role, Type: write.Type,
		Agent: write.Agent, Generation: write.Generation}
	return c.request(ctx, http.MethodPut, "/api/v1/issues/"+url.PathEscape(key)+"/steps/"+url.PathEscape(id)+"/experiment", stepExperimentWrite{
		StepWrite:      identity,
		StepExperiment: experiment,
		Actor:          c.actor(key),
	}, nil)
}

// PutPlan writes the plan one run of the issue key carries out onto Dispatch's plan id of that
// issue, through PUT /api/v1/issues/{key}/plans/{id}, as the daemon's own session: the route takes
// a plan of the issue from a Legion daemon's session alone. The write appends no event and
// notifies nobody. The plan's source, document, version and tasks are one fact: a write whose
// version is above the version Dispatch holds replaces all four, and a write at or below it
// changes nothing, a version left out (the source default) counting as 0, so a plan sent again or
// late changes nothing. Dispatch answers 400 PLAN_INPUT for a plan it will not take, 403
// STEP_WRITER for any other writer, 404 ISSUE_NOT_FOUND for an issue it does not know and 409
// PLAN_OTHER_ISSUE for an id that is a plan of another issue; a Dispatch older than the route
// answers its router's 404 (NoRoute), which the outbox's row waits on until the server release
// that has it.
func (c *HTTPClient) PutPlan(ctx context.Context, key, id string, plan PlanWrite) error {
	return c.request(ctx, http.MethodPut, "/api/v1/issues/"+url.PathEscape(key)+"/plans/"+url.PathEscape(id), planWrite{
		PlanWrite: plan,
		Actor:     c.actor(key),
	}, nil)
}

// HandOver writes issue's status for its hand-over to Legion, on the issue's sequence as the client
// read it (expected_sequence), so a person's move since that read is refused (ISSUE_CHANGED) rather
// than overwritten. An issue that does not yet carry LegionLabel has it added in the same PATCH
// (labels_add, resolved inside Dispatch's row lock so a label another actor adds after this read
// cannot be lost), and the one event the write makes carries both. An issue a person already
// labelled gets the status alone.
func (c *HTTPClient) HandOver(ctx context.Context, issue Issue, status string) error {
	write := daemonWrite{Status: status, ExpectedSequence: issue.LastSeq, Actor: c.actor(issue.Key)}
	if !issue.HandedOver {
		write.LabelsAdd = []string{LegionLabel}
	}
	return c.request(ctx, http.MethodPatch, "/api/v1/issues/"+url.PathEscape(issue.Key), write, nil)
}

// PostMessage writes a durable notice through POST /api/v1/issues/{key}/messages. Dispatch's
// issue-message route has no idempotency-key field, so this method deliberately sends none.
func (c *HTTPClient) PostMessage(ctx context.Context, key, body string) error {
	return c.request(ctx, http.MethodPost, "/api/v1/issues/"+url.PathEscape(key)+"/messages", daemonWrite{
		Body:  body,
		Actor: c.actor(key),
	}, nil)
}

// Artifacts reads GET /api/v1/issues/{key}/artifacts: every document and file the issue holds, in
// the order Dispatch lists them, each with its id, its slug, its kind, its primary flag, its role
// and its latest version, the newest of the versions Dispatch lists for it.
func (c *HTTPClient) Artifacts(ctx context.Context, key string) ([]Artifact, error) {
	var response []issueArtifactResponse
	if err := c.request(ctx, http.MethodGet, "/api/v1/issues/"+url.PathEscape(key)+"/artifacts", nil, &response); err != nil {
		return nil, err
	}
	artifacts := make([]Artifact, len(response))
	for i, artifact := range response {
		latest := 0
		for _, version := range artifact.Versions {
			latest = max(latest, version.Number)
		}
		artifacts[i] = Artifact{
			ID: artifact.ID, Slug: artifact.Slug, Kind: artifact.Kind, Primary: artifact.Primary, Role: artifact.Role,
			LatestVersion: latest,
		}
	}
	return artifacts, nil
}

// UploadArtifact writes a markdown document on the issue through POST
// /api/v1/issues/{key}/artifacts, as the daemon's own session, and returns the slug Dispatch filed
// it under, which a link to it names (dispatch://<key>/artifact/<slug>). The body holds only
// fields Dispatch's JSON upload reads (its jsonArtifactUpload), since its decoder refuses any
// other. It names no token, so it is meant as a first upload, and the outbox uploads only a name
// the issue lists no document under (messageArtifact). Since legion-envoy-v32.36.1 Dispatch stores
// an upload naming no token over a name the issue already holds, as it did before it began to ask
// for one, and counts it (envoy_dispatch_document_replacements_unguarded_total); a token behind
// the live document is still refused 409 PRECONDITION_FAILED.
func (c *HTTPClient) UploadArtifact(ctx context.Context, key, name, content string) (string, error) {
	var response struct {
		Artifact struct {
			Slug string `json:"slug"`
		} `json:"artifact"`
	}
	if err := c.request(ctx, http.MethodPost, "/api/v1/issues/"+url.PathEscape(key)+"/artifacts", artifactUpload{
		Name:    name,
		Content: content,
		Actor:   c.actor(key),
	}, &response); err != nil {
		return "", err
	}
	if response.Artifact.Slug == "" {
		return "", fmt.Errorf("upload Dispatch document %s of %s: the answer names no slug", name, key)
	}
	return response.Artifact.Slug, nil
}

// ArtifactToken reads GET /api/v1/issues/{key}/artifacts/{slug}/text and answers the document's
// whole-document token and the number of its newest version. The route also answers the
// document's markdown, which is not kept. A 404 ARTIFACT_NOT_FOUND, an issue that holds no
// document of that slug, is ErrDocumentNotFound wrapped around Dispatch's own refusal, so a
// caller tells a document never written from a read that failed.
func (c *HTTPClient) ArtifactToken(ctx context.Context, key, slug string) (DocumentToken, error) {
	var response struct {
		Token   string `json:"token"`
		Version *int   `json:"version"`
	}
	if err := c.request(ctx, http.MethodGet, "/api/v1/issues/"+url.PathEscape(key)+"/artifacts/"+url.PathEscape(slug)+"/text", nil, &response); err != nil {
		var refusal *Error
		if errors.As(err, &refusal) && artifactNotFound(refusal) {
			return DocumentToken{}, documentNotFound(err)
		}
		return DocumentToken{}, err
	}
	if response.Token == "" {
		return DocumentToken{}, fmt.Errorf("read the token of Dispatch document %s of %s: the answer names no token", slug, key)
	}
	read := DocumentToken{Token: response.Token}
	if response.Version != nil {
		read.Version = *response.Version
	}
	return read, nil
}

// UploadArtifactOver writes a markdown document on the issue through POST
// /api/v1/issues/{key}/artifacts, as the daemon's own session, over the version whose
// whole-document token it names (precondition.document), and returns the slug Dispatch filed it
// under. An empty token names none, which is the first write of a document. A token the document
// moved past is refused 409 PRECONDITION_FAILED, whose body names the token that stands
// (current.document): that refusal is a *StaleDocument carrying it, so the caller can write again
// over what stands now. Every other refusal is Dispatch's *Error, as every route's is.
func (c *HTTPClient) UploadArtifactOver(ctx context.Context, key, name, content, token string) (string, error) {
	upload := artifactUpload{Name: name, Content: content, Actor: c.actor(key)}
	if token != "" {
		upload.Precondition = &uploadPrecondition{Document: token}
	}
	payload, err := c.call(ctx, http.MethodPost, "/api/v1/issues/"+url.PathEscape(key)+"/artifacts", upload)
	var refusal *Error
	if errors.As(err, &refusal) && refusal.Status == http.StatusConflict && refusal.Code == preconditionFailed {
		var stale struct {
			Current struct {
				Document string `json:"document"`
			} `json:"current"`
		}
		// A body that does not decode names no standing token, which the caller reads as such.
		_ = json.Unmarshal(payload, &stale)
		return "", &StaleDocument{Current: stale.Current.Document, Err: refusal}
	}
	if err != nil {
		return "", err
	}
	var response struct {
		Artifact struct {
			Slug string `json:"slug"`
		} `json:"artifact"`
	}
	if err := json.Unmarshal(payload, &response); err != nil {
		return "", fmt.Errorf("decode Dispatch POST upload of %s of %s response: %w", name, key, err)
	}
	if response.Artifact.Slug == "" {
		return "", fmt.Errorf("upload Dispatch document %s of %s: the answer names no slug", name, key)
	}
	return response.Artifact.Slug, nil
}

// preconditionFailed is Dispatch's own spelling of the 409 a write answers when the token it names
// is not the one that stands (packages/envoy/internal/dispatch/api/handler_errors.go,
// preconditionBody). No mechanism shares a value between this module and Dispatch's, so the
// spellings change together.
const preconditionFailed = "PRECONDITION_FAILED"

// EventsAfter reads the issue's Dispatch event log after sequence after, oldest first, through GET
// /api/v1/issues/{key}/events?after=…, every page of it: each event as Dispatch serves it, which is
// the shape its durable stream carries, so the boot catch-up applies each through the live
// decoder, with its own sequence. A page that holds an event that does not decode, or whose seq is
// not above the sequence read before it, fails the read with an *EventLogError naming that event.
func (c *HTTPClient) EventsAfter(ctx context.Context, key string, after int64) ([]json.RawMessage, error) {
	events := []json.RawMessage{}
	for {
		query := url.Values{}
		query.Set("after", fmt.Sprint(after))
		query.Set("limit", fmt.Sprint(eventPageLimit))
		var page []json.RawMessage
		if err := c.request(ctx, http.MethodGet, "/api/v1/issues/"+url.PathEscape(key)+"/events?"+query.Encode(), nil, &page); err != nil {
			return nil, err
		}
		for _, raw := range page {
			var event struct {
				Seq int64 `json:"seq"`
			}
			if err := json.Unmarshal(raw, &event); err != nil {
				return nil, &EventLogError{Event: len(events) + 1, Err: fmt.Errorf("page issue events for %s: %w", key, err)}
			}
			if event.Seq <= after {
				return nil, &EventLogError{Event: len(events) + 1, Seq: event.Seq,
					Err: fmt.Errorf("page issue events for %s: non-ascending sequence %d after %d", key, event.Seq, after)}
			}
			after = event.Seq
			events = append(events, raw)
		}
		if len(page) < eventPageLimit {
			return events, nil
		}
	}
}

type EventLogError struct {
	Event int
	Seq   int64
	Err   error
}

func (e *EventLogError) Error() string { return e.Err.Error() }
func (e *EventLogError) Unwrap() error { return e.Err }

const eventPageLimit = 200

// MessageBodiesSince reads newest-first issue events until the bounded outbox recovery window.
// Message bodies are carried by message.created events, which hold at most the first part of a
// long body (contracts.DispatchEventBodyMax) and say so with body_truncated; the whole of such a
// body is read from GET /api/v1/issues/{key}/messages/{id}, since the outbox's marker closes a
// body and the cut would drop it. A message its author deleted keeps its message.created event,
// whose every read carries deleted_at and no body: it is no notice the outbox posted, so the read
// passes over it, and any other event with no body is still refused.
func (c *HTTPClient) MessageBodiesSince(ctx context.Context, key string, since time.Time) ([]string, error) {
	before := int64(0)
	bodies := []string{}
	for {
		query := url.Values{}
		query.Set("order", "desc")
		query.Set("limit", fmt.Sprint(eventPageLimit))
		if before != 0 {
			query.Set("before", fmt.Sprint(before))
		}
		var events []issueEventResponse
		path := "/api/v1/issues/" + url.PathEscape(key) + "/events?" + query.Encode()
		if err := c.request(ctx, http.MethodGet, path, nil, &events); err != nil {
			return nil, err
		}
		if len(events) == 0 {
			return bodies, nil
		}
		for _, event := range events {
			if event.CreatedAt.Before(since) {
				return bodies, nil
			}
			if event.Type != "message.created" {
				continue
			}
			var message struct {
				ID            string          `json:"id"`
				Body          string          `json:"body"`
				BodyTruncated bool            `json:"body_truncated"`
				DeletedAt     json.RawMessage `json:"deleted_at"`
			}
			if err := json.Unmarshal(event.Payload, &message); err != nil {
				return nil, fmt.Errorf("decode message.created event %d for %s: %w", event.Seq, key, err)
			}
			if len(message.DeletedAt) > 0 && string(message.DeletedAt) != "null" {
				continue
			}
			if message.Body == "" {
				return nil, fmt.Errorf("decode message.created event %d for %s: payload body is required", event.Seq, key)
			}
			body := message.Body
			if message.BodyTruncated {
				whole, err := c.messageBody(ctx, key, message.ID)
				if err != nil {
					return nil, err
				}
				body = whole
			}
			bodies = append(bodies, body)
		}
		if len(events) < eventPageLimit {
			return bodies, nil
		}
		next := events[len(events)-1].Seq
		if next <= 0 || next >= before && before != 0 {
			return nil, fmt.Errorf("page issue events for %s: non-descending sequence %d", key, next)
		}
		before = next
	}
}

// messageBody is the whole stored body of message id on issue key, read from
// GET /api/v1/issues/{key}/messages/{id}, whose answer is the message with its deliveries and its
// replies (the Dispatch server's messageRead). It is what an event carrying only the first part of
// a long body points at.
func (c *HTTPClient) messageBody(ctx context.Context, key, id string) (string, error) {
	var response struct {
		Message struct {
			Body string `json:"body"`
		} `json:"message"`
	}
	path := "/api/v1/issues/" + url.PathEscape(key) + "/messages/" + url.PathEscape(id)
	if err := c.request(ctx, http.MethodGet, path, nil, &response); err != nil {
		return "", fmt.Errorf("read Dispatch message %s of %s: %w", id, key, err)
	}
	if response.Message.Body == "" {
		return "", fmt.Errorf("read Dispatch message %s of %s: the message carries no body", id, key)
	}
	return response.Message.Body, nil
}

// Approval reads GET /api/v1/artifacts/{id} and returns the document's derived approval state,
// with Dispatch's hash-gate verdict on its latest version where it sends one, the issue carrying
// it, and what the document is on that issue: its primary flag and its role, which is how a
// design-gate step finds the document it binds to, and its slug.
func (c *HTTPClient) Approval(ctx context.Context, artifactID string) (Approval, error) {
	var response artifactResponse
	if err := c.request(ctx, http.MethodGet, "/api/v1/artifacts/"+url.PathEscape(artifactID), nil, &response); err != nil {
		return Approval{}, err
	}
	if response.Approval == nil {
		return Approval{}, fmt.Errorf("Dispatch artifact %q has no approval", artifactID)
	}
	issueKey := ""
	if response.IssueKey != nil {
		issueKey = *response.IssueKey
	}
	approved := Approval{
		IssueKey:      issueKey,
		State:         response.Approval.State,
		LatestVersion: response.Approval.LatestVersion,
		Version:       response.Approval.Version,
		Reason:        response.Approval.Reason,
		Primary:       response.Primary,
		Role:          response.Role,
		Slug:          response.Slug,
		CurrentSHA256: response.Approval.CurrentSHA256,
		DigestOwed:    response.Approval.DigestOwed,
	}
	if response.Approval.At != nil {
		at, err := time.Parse(time.RFC3339Nano, *response.Approval.At)
		if err != nil {
			return Approval{}, fmt.Errorf("Dispatch artifact %q approval has no RFC 3339 at: %w", artifactID, err)
		}
		approved.At = at.UTC()
	}
	if response.Approval.Seq != nil {
		approved.Seq = *response.Approval.Seq
	}
	if response.Approval.By != nil {
		approved.By = Actor(*response.Approval.By)
	}
	// Only an open request is named: Dispatch names the ask an older review answered too, which is
	// no request anyone is asked to act on now.
	if response.Approval.State == "awaiting" {
		approved.AskID, approved.WaitingOn = deref(response.Approval.AskID), response.Approval.WaitingOn
	}
	return approved, nil
}

// Ask reads GET /api/v1/asks/{id}: the ask's state and who closed it (the type Ask), the person
// its answer names for an answered ask and the actor its resolution names for a resolved one. An
// ask Dispatch does not have is its 404 NOT_FOUND (Missing), and an answer that names no state is
// an error, never an ask read as open or closed.
func (c *HTTPClient) Ask(ctx context.Context, id string) (Ask, error) {
	var response askReadResponse
	if err := c.request(ctx, http.MethodGet, "/api/v1/asks/"+url.PathEscape(id), nil, &response); err != nil {
		return Ask{}, err
	}
	if response.Ask.State == "" {
		return Ask{}, fmt.Errorf("Dispatch ask %q answered no state", id)
	}
	read := Ask{State: response.Ask.State}
	switch answer, resolution := response.Ask.Answer, response.Ask.Resolution; {
	case read.State == "answered" && answer != nil && answer.User != "":
		read.ClosedBy = Actor{Kind: "user", ID: answer.User}
	case resolution != nil:
		read.ClosedBy = Actor(resolution.Actor)
	}
	return read, nil
}

// Reviews reads GET /api/v1/artifacts/{id}/reviews: every review Dispatch keeps of the document,
// newest first in the order their events committed, as Dispatch lists them.
func (c *HTTPClient) Reviews(ctx context.Context, artifactID string) ([]Review, error) {
	var response []reviewResponse
	if err := c.request(ctx, http.MethodGet, "/api/v1/artifacts/"+url.PathEscape(artifactID)+"/reviews", nil, &response); err != nil {
		return nil, err
	}
	reviews := make([]Review, len(response))
	for i, review := range response {
		reviews[i] = Review{Version: review.Version, State: review.State, Actor: Actor(review.Actor), At: review.CreatedAt.UTC(),
			Reason: deref(review.Reason)}
	}
	return reviews, nil
}

// DocumentVersion reads GET /api/v1/artifacts/{id}/versions/{number} and returns the markdown that
// version of the document holds, as Dispatch stored it. A version the document does not have is
// Dispatch's 404 (Missing). It reads a document's version alone (Artifact.Document): a stored
// file's version answers ErrStoredFile, never an empty document.
func (c *HTTPClient) DocumentVersion(ctx context.Context, artifactID string, version int) (string, error) {
	var response struct {
		Markdown *string `json:"markdown"`
	}
	if err := c.request(ctx, http.MethodGet, "/api/v1/artifacts/"+url.PathEscape(artifactID)+"/versions/"+strconv.Itoa(version), nil, &response); err != nil {
		return "", err
	}
	if response.Markdown == nil {
		return "", fmt.Errorf("Dispatch artifact %q version %d answered no markdown: it is no document", artifactID, version)
	}
	return *response.Markdown, nil
}

// PlanDocument reads one version of a document with its typed blocks: GET
// /api/v1/artifacts/{id}/versions/{version}?blocks=true, whose blocks Dispatch reads from that
// version's own text, then GET /api/v1/artifacts/{id} for the issue carrying it. Each block's
// text is its body, cut from the markdown of the same answer at the block's byte range, without
// its opening line and its closing fence. A Dispatch that answers no blocks key predates that read
// and gives ErrNoBlocks. An answer for another version, or a block whose range is not a fenced
// block of its markdown, is an error naming it; a refusal of Dispatch's passes through (Missing).
// A stored file's version answers ErrStoredFile, never a plan with no blocks.
func (c *HTTPClient) PlanDocument(ctx context.Context, artifactID string, version int) (DocumentVersion, error) {
	if version < 1 {
		return DocumentVersion{}, fmt.Errorf("read Dispatch document %s at version %d: a version is 1 or more", artifactID, version)
	}
	var response versionBlocksResponse
	path := "/api/v1/artifacts/" + url.PathEscape(artifactID) + "/versions/" + strconv.Itoa(version) + "?blocks=true"
	if err := c.request(ctx, http.MethodGet, path, nil, &response); err != nil {
		return DocumentVersion{}, err
	}
	if response.Blocks == nil {
		return DocumentVersion{}, ErrNoBlocks
	}
	if response.Number != version {
		return DocumentVersion{}, fmt.Errorf("read Dispatch document %s at version %d: Dispatch answered version %d", artifactID, version, response.Number)
	}
	document := DocumentVersion{ArtifactID: artifactID, Version: version, Blocks: make([]DocumentBlock, 0, len(*response.Blocks))}
	for _, block := range *response.Blocks {
		if block.From < 0 || block.To < block.From || block.To > len(response.Markdown) {
			return DocumentVersion{}, fmt.Errorf("read Dispatch document %s at version %d: block %s spans %d to %d of %d bytes", artifactID, version, block.ID, block.From, block.To, len(response.Markdown))
		}
		rendering := response.Markdown[block.From:block.To]
		_, rest, opened := strings.Cut(rendering, "\n")
		closing := strings.LastIndexByte(rest, '\n')
		if !opened || closing < 0 {
			return DocumentVersion{}, fmt.Errorf("read Dispatch document %s at version %d: block %s is %q, not a fenced block", artifactID, version, block.ID, rendering)
		}
		attributes := make(map[string]string, len(block.Attributes))
		for _, attribute := range block.Attributes {
			attributes[attribute.Name] = attribute.Value
		}
		document.Blocks = append(document.Blocks, DocumentBlock{ID: block.ID, Type: block.Type, Attributes: attributes, Text: rest[:closing]})
	}
	var artifact artifactResponse
	if err := c.request(ctx, http.MethodGet, "/api/v1/artifacts/"+url.PathEscape(artifactID), nil, &artifact); err != nil {
		return DocumentVersion{}, err
	}
	if artifact.IssueKey != nil {
		document.IssueKey = *artifact.IssueKey
	}
	return document, nil
}

// ArtifactChanges reads GET /api/v1/artifacts/{id}/changes?from=&to=: what changed in the document
// between versions from and to, both positive and from below to, as Dispatch answers them (a pair
// from 0 has no earlier version to compare, and Dispatch refuses it). A 404 ARTIFACT_NOT_FOUND is
// ErrDocumentNotFound wrapped around Dispatch's own refusal (documentNotFound): Dispatch holds no
// document of that id, a document deleted since its gate recorded it, and the caller records the
// pair unreadable at once, since a deleted document does not come back. The router's `404
// NOT_FOUND` `no route for <METHOD> <path>`, and a 405, are ErrNoChangesRoute wrapped the same
// way: the build that answered has no such route. During a roll of Dispatch two builds answer,
// and the next attempt can reach the one that has it, so the caller retries that answer as any
// other failure within its bounded attempts. Dispatch also answers 404 NOT_FOUND for a version
// the document does not have, which the daemon does not ask for, since the versions it reads are
// the ones its gate recorded; that answer, and every other failure, is the request's own, which a
// caller rides out.
func (c *HTTPClient) ArtifactChanges(ctx context.Context, artifactID string, from, to int) (ArtifactChanges, error) {
	query := url.Values{}
	query.Set("from", fmt.Sprint(from))
	query.Set("to", fmt.Sprint(to))
	var changes ArtifactChanges
	if err := c.request(ctx, http.MethodGet, "/api/v1/artifacts/"+url.PathEscape(artifactID)+"/changes?"+query.Encode(), nil, &changes); err != nil {
		var refusal *Error
		switch {
		case !errors.As(err, &refusal):
		case artifactNotFound(refusal):
			return ArtifactChanges{}, documentNotFound(err)
		case NoRoute(err), refusal.Status == http.StatusMethodNotAllowed:
			return ArtifactChanges{}, fmt.Errorf("%w: %w", ErrNoChangesRoute, err)
		}
		return ArtifactChanges{}, err
	}
	return changes, nil
}

// ApprovedVersionBefore reads GET /api/v1/artifacts/{id}/reviews, every review of the document,
// newest first, and answers the highest version below version that one of them approved, 0 when
// none did: the version a holder whose told version the record does not know is taken to have
// worked from. It takes the highest such version wherever it stands in the list, so the answer
// rests on no order of the list: a changes request names no approved version, and a review of a
// version at or above the one asked about is not before it. A 404 ARTIFACT_NOT_FOUND is
// ErrDocumentNotFound wrapped around Dispatch's own refusal, as ArtifactChanges answers it: a
// document deleted since its gate recorded it, whose review history the caller records unread at
// once rather than read again on its backoff.
func (c *HTTPClient) ApprovedVersionBefore(ctx context.Context, artifactID string, version int) (int, error) {
	var reviews []reviewResponse
	if err := c.request(ctx, http.MethodGet, "/api/v1/artifacts/"+url.PathEscape(artifactID)+"/reviews", nil, &reviews); err != nil {
		var refusal *Error
		if errors.As(err, &refusal) && artifactNotFound(refusal) {
			return 0, documentNotFound(err)
		}
		return 0, err
	}
	approved := 0
	for _, review := range reviews {
		if review.State == "approved" && review.Version < version && review.Version > approved {
			approved = review.Version
		}
	}
	return approved, nil
}

func documentNotFound(err error) error {
	return fmt.Errorf("%w: %w", ErrDocumentNotFound, err)
}

// Handoff reads GET /api/v1/handoffs/{id}: one handoff record with its issue, phase, version and
// author. A record Dispatch does not have is its 404 HANDOFF_NOT_FOUND (Missing).
func (c *HTTPClient) Handoff(ctx context.Context, id string) (Handoff, error) {
	var response handoffResponse
	if err := c.request(ctx, http.MethodGet, "/api/v1/handoffs/"+url.PathEscape(id), nil, &response); err != nil {
		return Handoff{}, err
	}
	return response.handoff(), nil
}

// Whoami reads GET /api/v1/whoami: who Dispatch takes this client's credential for. The boot reads
// it under dispatch_token_broker, to refuse a broker token whose writes Dispatch would refuse.
func (c *HTTPClient) Whoami(ctx context.Context) (Caller, error) {
	var caller Caller
	if err := c.request(ctx, http.MethodGet, "/api/v1/whoami", nil, &caller); err != nil {
		return Caller{}, err
	}
	return caller, nil
}

func (c *HTTPClient) request(ctx context.Context, method, path string, body, into any) error {
	return c.requestKeyed(ctx, method, path, "", body, into)
}

// requestKeyed is request under key (IdempotencyKeyHeader), "" for none. A keyed answer's *Error
// says whether it named the key back (Error.Echoed) and was replayed (Error.Replayed), and a 2xx
// that names no key back is no answer of Dispatch's keyed layer: it is answered as such an *Error,
// not decoded. Where into is not nil, a stored file's bytes answer ErrStoredFile (callKeyed).
func (c *HTTPClient) requestKeyed(ctx context.Context, method, path, key string, body, into any) error {
	payload, err := c.callKeyed(ctx, method, path, key, body, into != nil)
	if err != nil {
		return err
	}
	if into == nil {
		return nil
	}
	if err := json.Unmarshal(payload, into); err != nil {
		return fmt.Errorf("decode Dispatch %s %s response: %w", method, path, err)
	}
	return nil
}

// call makes one request, bounded by the client's timeout, and answers the body Dispatch sent with
// the error: nil for a 2xx answer, Dispatch's refusal (*Error) for any other, with the refusal's
// own body beside it for a caller that reads more of it than its code (UploadArtifactOver), or a
// failure of the transport, with no body.
func (c *HTTPClient) call(ctx context.Context, method, path string, body any) ([]byte, error) {
	return c.callKeyed(ctx, method, path, "", body, false)
}

// callKeyed is call under key (IdempotencyKeyHeader), "" for none. A refusal of a keyed request
// says whether it named the key back (Error.Echoed) and was replayed (Error.Replayed), beside its
// body as call answers it, and a 2xx that names no key back is answered as an *Error with no body.
// decoded says the caller decodes a 2xx's body as Dispatch's JSON (requestKeyed): a stored file's
// bytes then answer ErrStoredFile. call reads every 2xx as it came.
func (c *HTTPClient) callKeyed(ctx context.Context, method, path, key string, body any, decoded bool) ([]byte, error) {
	bounded, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	var encoded []byte
	var err error
	if body != nil {
		encoded, err = json.Marshal(body)
		if err != nil {
			return nil, fmt.Errorf("encode Dispatch %s %s: %w", method, path, err)
		}
	}
	route := c.baseURL + path
	request, err := http.NewRequestWithContext(bounded, method, route, bytes.NewReader(encoded))
	if err != nil {
		return nil, fmt.Errorf("create Dispatch %s %s: %w", method, path, redact.RequestError(dispatchServer, route, err))
	}
	request.Header.Set("Accept", "application/json")
	request.Header.Set("User-Agent", c.userAgent)
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	if key != "" {
		request.Header.Set(IdempotencyKeyHeader, key)
	}

	// A request that got no answer is named through redact.RequestError, before transportFailure
	// reads its class: dispatch_url can carry a user name and a password, and a dial's or a
	// resolver's error names the host, which is a password's tail when it holds an unencoded "@".
	// The error unwraps to the request's own, so TransportRefusal and TransientError read it.
	response, err := c.httpClient.Do(request)
	if err != nil {
		return nil, fmt.Errorf("call Dispatch %s %s: %w", method, path, transportFailure(redact.RequestError(dispatchServer, route, err)))
	}
	defer response.Body.Close()
	echoed := key != "" && response.Header.Get(IdempotencyKeyHeader) == key
	replayed := strings.TrimSpace(response.Header.Get(IdempotencyReplayedHeader)) == "?1"
	// Dispatch names every stored file version's bytes an attachment (serveFileVersion), whatever
	// their type, and none of its JSON answers, so the header and never the body tells a file
	// saved as JSON from Dispatch's answer. A keyed 2xx that names no key back keeps its own answer
	// below, as it is decoded by nobody.
	if decoded && response.StatusCode/100 == 2 && (key == "" || echoed) && attachment(response.Header) {
		return nil, fmt.Errorf("read Dispatch %s %s (%s): %w", method, path, response.Status, ErrStoredFile)
	}
	payload, err := io.ReadAll(response.Body)
	if err != nil {
		return nil, fmt.Errorf("read Dispatch %s %s: %w", method, path, transportFailure(redact.RequestError(dispatchServer, route, err)))
	}
	if response.StatusCode/100 != 2 {
		refusal := dispatchError(response.StatusCode, response.Status, payload)
		refusal.Echoed, refusal.Replayed = echoed, replayed
		return payload, refusal
	}
	if key != "" && !echoed {
		return nil, &Error{Status: response.StatusCode, Message: fmt.Sprintf("Dispatch's %s answer named no key back, so it is no answer of the keyed layer", response.Status), Replayed: replayed}
	}
	return payload, nil
}

// ErrStoredFile is a read of Dispatch's JSON that Dispatch answered with a stored file's bytes: a
// 2xx whose Content-Disposition names an attachment (callKeyed). Dispatch serves every version of a
// file or an image that way, whatever its type, and so each version a document keeps from the file
// it was before a Markdown upload under its name made it one. DocumentVersion and PlanDocument
// answer it for such a version, never an empty document or a plan with no blocks. Reading the
// version again answers it again: only a version written as Markdown holds a document's text.
var ErrStoredFile = errors.New("the answer is a stored file's bytes (Content-Disposition: attachment), not Dispatch's JSON")

// attachment reports whether header's Content-Disposition names the disposition type attachment,
// with or without parameters and in any letter case (RFC 6266), as envoy-client's isAttachment
// reads it.
func attachment(header http.Header) bool {
	disposition, _, _ := strings.Cut(header.Get("Content-Disposition"), ";")
	return strings.EqualFold(strings.TrimSpace(disposition), "attachment")
}

// TransportRefusal reports whether err, anywhere in its chain, is a failure of Dispatch's transport
// that no wait fixes, never an outage: a certificate Go's client refuses to trust (a wrong or
// missing CA, a hostname mismatch, an expired or otherwise invalid certificate — crypto/tls wraps
// every one of these as *tls.CertificateVerificationError, never a bare x509 error, since
// httpClient sets no VerifyPeerCertificate or VerifyConnection of its own), a TLS alert, on the
// handshake or on a later record (tlsalert.In: a front door that demands a client certificate, say,
// or speaks no TLS version the client does; crypto/tls returns it as a *net.OpError), an https://
// dispatch_url pointed at a plain-HTTP port (http.ErrSchemeMismatch), or a TLS record the client
// cannot take (tls.RecordHeaderError, on the handshake or on a later record), most often from a
// port that answers in neither TLS nor HTTP/1.x, such as an SSH server or a server that answers
// the client hello as an HTTP/0.9 request (net/http turns the record error into
// http.ErrSchemeMismatch only when the answer starts with "HTTP/", net/http/client.go).
// dispatchBase's scheme check (internal/config) catches a typo in the scheme itself before boot,
// but not a correct https:// whose port does not serve TLS. transportFailure keeps each of these
// out of TransientError, Unreachable reads it first so it wins over an outage it is joined with,
// and the boot's catch-up of the roots that run or wait on a person (internal/daemon's
// catchUpWithRetries) stops the start on one rather than skip the root.
func TransportRefusal(err error) bool {
	var certErr *tls.CertificateVerificationError
	var record tls.RecordHeaderError
	return errors.As(err, &certErr) || errors.As(err, &record) || tlsalert.In(err) ||
		errors.Is(err, http.ErrSchemeMismatch)
}

func transportFailure(err error) error {
	if TransportRefusal(err) {
		return err
	}
	return &TransientError{Err: err}
}

// DaemonSession is the session of the Legion daemon of the project it is given,
// legion-daemon:<PROJECT>, PROJECT being key up to its first "-": a project key is its own project.
// Every write of a client made with no option names the session of the key it is on, which is how
// the daemon writes with dispatch_token_broker off. Under dispatch_token_broker the daemon makes its
// client WritesAs the session of its own project, the one its broker token proves, and every write
// names that session instead.
func DaemonSession(key string) string {
	project, _, _ := strings.Cut(key, "-")
	return "legion-daemon:" + project
}

func (c *HTTPClient) actor(key string) actor {
	if c.session != "" {
		return actor{Kind: "session", ID: c.session}
	}
	return actor{Kind: "session", ID: DaemonSession(key)}
}

func dispatchError(status int, statusText string, payload []byte) *Error {
	var response struct {
		Code   string          `json:"code"`
		Error  string          `json:"error"`
		Issues json.RawMessage `json:"issues"`
	}
	if err := json.Unmarshal(payload, &response); err != nil {
		response.Error = strings.TrimSpace(string(payload))
	}
	if response.Error == "" {
		response.Error = statusText
	}
	refusal := &Error{Status: status, Code: response.Code, Message: response.Error}
	// Only the issues of the two refusals of an acceptance write are read: another refusal's list
	// has a shape of its own. A list that does not decode leaves Issues empty, and the code and the
	// message stand.
	if len(response.Issues) == 0 {
		return refusal
	}
	switch response.Code {
	case ForeignChildOpen:
		_ = json.Unmarshal(response.Issues, &refusal.Issues)
	case ParentStatusConflict:
		var holding []struct {
			Key      string `json:"key"`
			Status   string `json:"status"`
			Relation string `json:"relation"`
		}
		if json.Unmarshal(response.Issues, &holding) != nil {
			return refusal
		}
		// The rule names the parent too where it holds the rule, which holds no child: only the
		// child entries are the children that hold the write.
		for _, issue := range holding {
			if issue.Relation == "child" {
				refusal.Issues = append(refusal.Issues, ForeignChild{Key: issue.Key, Project: claim.ProjectOfKey(issue.Key), Status: issue.Status})
			}
		}
	}
	return refusal
}
