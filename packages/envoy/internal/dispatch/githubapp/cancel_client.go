package githubapp

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/auth"
)

// ErrNoActionsWrite means the merge-group cancel App's installation has not granted Actions
// write, so no run can be force-cancelled with it.
var ErrNoActionsWrite = errors.New("the installation lacks actions: write")

// ActionsGrantError identifies the installation whose grant lacks actions: write. The cancel
// client sends no mint and no force-cancel for it.
type ActionsGrantError struct {
	InstallationID int64
}

func (e *ActionsGrantError) Error() string {
	return fmt.Sprintf("installation %d lacks actions: write", e.InstallationID)
}

func (e *ActionsGrantError) Unwrap() error { return ErrNoActionsWrite }

// cancelTokenSet is one of the two permission sets a cancel client's tokens hold.
type cancelTokenSet int

const (
	// cancelReads reads a workflow's runs, one run, a branch's ref and a compare: Actions read and
	// Contents read.
	cancelReads cancelTokenSet = iota
	// cancelWrites force-cancels a run: Actions write alone.
	cancelWrites
)

func (s cancelTokenSet) permissions() map[string]string {
	if s == cancelWrites {
		return map[string]string{"actions": "write"}
	}
	return map[string]string{"actions": "read", "contents": "read"}
}

// cancelTokenKey names one token a cancel client caches. The App is the client's own, so the key
// holds the repository the token covers, "owner/repo" lowercased, and its permission set; the
// installation the token was minted for is kept beside it (cancelToken).
type cancelTokenKey struct {
	repository string
	set        cancelTokenSet
}

func cancelKey(owner, repo string, set cancelTokenSet) cancelTokenKey {
	return cancelTokenKey{repository: strings.ToLower(owner + "/" + repo), set: set}
}

// cancelToken is a verified scoped token and the installation it was minted for.
type cancelToken struct {
	scopedToken
	installation int64
}

// CancelClient is the merge-group cancel's own GitHub App client: a second App, apart from the one
// every other part of Dispatch calls GitHub as, built by New for that App and offering the cancel's
// reads and its force-cancel and nothing else. Every token it holds names one repository by its
// name and holds one of two permission sets: Actions read with Contents read, or Actions write
// alone, never the installation-wide token the primary App's Token mints. It sends no GraphQL
// query. Its App JWT calls (installation lookups, grant reads and mints) are held and recorded
// under the App's own scope, AppIDScope, so a limit either App meets holds that App alone; its
// calls with a token are held and recorded under the token's installation (InstallationScope).
//
// Its tokens are cached in this process alone (token). A nil *CancelClient answers ErrNoAppKey.
type CancelClient struct {
	client *Client

	mu     sync.Mutex
	tokens map[cancelTokenKey]cancelToken
}

// NewCancelClient builds the merge-group cancel's client for app with New's base and options, which
// in a deployment are the limits every process shares and the process's rate counter. It needs
// the App's client ID, which names the App in its JWT, its private key, and its numeric ID, which
// names the scope its JWT calls are held and recorded under (AppIDScope); an App without any of
// them is an error, as is a key New cannot parse.
func NewCancelClient(app *auth.AppConfig, base string, options ...Option) (*CancelClient, error) {
	if app == nil || app.ClientID == "" || app.PEM == "" || app.ID <= 0 {
		return nil, errors.New("the merge-group cancel App needs its client ID, its private key and its numeric App ID")
	}
	client, err := New(app, base, options...)
	if err != nil {
		return nil, err
	}
	client.appScope = AppIDScope(app.ID)
	return &CancelClient{client: client, tokens: map[cancelTokenKey]cancelToken{}}, nil
}

// ReadToken takes the cancel's read token for owner/repo and answers GitHub's expiry for it:
// Actions read and Contents read on that repository alone, which read its workflows' runs, one
// run, a branch's ref and a compare (token). The token itself stays in the client. An
// installation whose grant lacks either read mints nothing, and is ErrNoActionsRead or
// ErrNoContentsRead.
func (c *CancelClient) ReadToken(ctx context.Context, owner, repo string) (time.Time, error) {
	token, err := c.token(ctx, owner, repo, cancelReads)
	return token.expires, err
}

// WriteToken takes the cancel's write token for owner/repo and answers GitHub's expiry for it:
// Actions write on that repository alone, which force-cancels its runs (token). The token itself
// stays in the client. An installation whose grant lacks Actions write mints nothing, and is an
// *ActionsGrantError.
func (c *CancelClient) WriteToken(ctx context.Context, owner, repo string) (time.Time, error) {
	token, err := c.token(ctx, owner, repo, cancelWrites)
	return token.expires, err
}

// ForceCancel force-cancels run runID of owner/repo (POST
// /repos/{owner}/{repo}/actions/runs/{run_id}/force-cancel) with the write token and answers
// GitHub's status: 202 where GitHub took the cancel and 409 where the run had already completed,
// both of which leave the run ended, and any other status for the caller to judge. The error is a
// call that got no answer; a limit the shared ledger holds the installation to (a held
// *RateLimitError, with nothing sent) or one GitHub answered (a *RateLimitError beside its
// status); or the write token's own failure, where an installation whose grant lacks Actions write
// is an *ActionsGrantError and sends no force-cancel. A 401, and a 403 that is no rate limit, drop
// the token (refused).
func (c *CancelClient) ForceCancel(ctx context.Context, owner, repo string, runID int64) (int, error) {
	token, err := c.token(ctx, owner, repo, cancelWrites)
	if err != nil {
		return 0, err
	}
	target := c.client.base + RepoPath(owner, repo) + "/actions/runs/" + strconv.FormatInt(runID, 10) + "/force-cancel"
	body, status, header, err := c.client.request(ctx, InstallationScope(token.installation), http.MethodPost, target, "Bearer "+token.token, mediaTypeJSON, "", nil, responseLimit)
	if err != nil {
		return status, err
	}
	limited := rateLimitAt(status, header, body, c.client.limitNow())
	c.refused(owner, repo, cancelWrites, token, status, limited != nil)
	if limited != nil {
		return status, limited
	}
	return status, nil
}

// Read is GET path, an API path with its query under /repos/{owner}/{repo}/ (owner and repo
// path-escaped), with owner/repo's read token: GitHub's complete answer within the client's
// response limit of 1 MiB, past which it is a *ResponseTooLargeError. A non-empty etag is sent as
// If-None-Match, so GitHub answers 304 with no body where nothing changed, at no cost to the rate
// limit. A path outside that repository, or with an empty, `.` or `..` segment, is refused and
// sends nothing. Every status is the caller's to read, as Client.Read's is: a limit GitHub answers
// is recorded under the installation's scope, and a 401, or a 403 that is no rate limit, drops the
// token (refused).
func (c *CancelClient) Read(ctx context.Context, owner, repo, path, etag string) ([]byte, int, http.Header, error) {
	if c == nil {
		return nil, 0, nil, ErrNoAppKey
	}
	if err := cancelReadPath(owner, repo, path); err != nil {
		return nil, 0, nil, err
	}
	token, err := c.token(ctx, owner, repo, cancelReads)
	if err != nil {
		return nil, 0, nil, err
	}
	body, status, header, err := c.client.request(ctx, InstallationScope(token.installation), http.MethodGet, c.client.base+path, "Bearer "+token.token, mediaTypeJSON, etag, nil, responseLimit)
	if err != nil {
		return body, status, header, err
	}
	c.refused(owner, repo, cancelReads, token, status, rateLimitAt(status, header, body, c.client.limitNow()) != nil)
	return body, status, header, nil
}

// cancelReadPath refuses path unless it lies under owner/repo's API path, /repos/{owner}/{repo}/,
// with no empty, `.` or `..` segment, escaped or not, which a server could resolve to another
// repository's path. The query is not judged.
func cancelReadPath(owner, repo, path string) error {
	route, _, _ := strings.Cut(path, "?")
	rest, ok := strings.CutPrefix(route, RepoPath(owner, repo)+"/")
	for _, segment := range strings.Split(rest, "/") {
		decoded, err := url.PathUnescape(segment)
		ok = ok && err == nil && decoded != "" && decoded != "." && decoded != ".."
	}
	if !ok {
		return fmt.Errorf("a merge-group cancel read of %s/%s names %s, which is no path of that repository", owner, repo, ShownBody(path))
	}
	return nil
}

// token is owner/repo's token of set: the cached one while it lives past tokenExpirySlack before
// GitHub's expiry, else one minted now (mint) and cached. The cache is this process's alone, one
// token per repository and set of the client's App, each held with the installation it was
// minted for, so a second use within its life makes no call; a token past its time is minted
// again, never kept as one that cannot serve.
func (c *CancelClient) token(ctx context.Context, owner, repo string, set cancelTokenSet) (cancelToken, error) {
	if c == nil {
		return cancelToken{}, ErrNoAppKey
	}
	key := cancelKey(owner, repo, set)
	c.mu.Lock()
	cached, ok := c.tokens[key]
	c.mu.Unlock()
	if ok && c.client.now().Before(cached.expires.Add(-tokenExpirySlack)) {
		return cached, nil
	}
	minted, err := c.mint(ctx, owner, repo, set)
	if err != nil {
		return cancelToken{}, err
	}
	c.mu.Lock()
	c.tokens[key] = minted
	c.mu.Unlock()
	return minted, nil
}

// mint mints owner/repo's token of set naming the repository by its name (`repositories`), and
// never mints the installation-wide token first, as repositoryScopedToken does to read the
// repository's ID. The installation covering owner/repo and its grant come from the client's
// caches (installation, installationGrant), and a grant that cannot hold set mints nothing.
// mintScoped proves GitHub's answer: set exactly, with metadata: read beside it, on owner/repo
// alone.
func (c *CancelClient) mint(ctx context.Context, owner, repo string, set cancelTokenSet) (cancelToken, error) {
	client := c.client
	id, err := client.installationID(ctx, owner, repo)
	if err != nil {
		return cancelToken{}, err
	}
	jwt, err := client.appJWT()
	if err != nil {
		return cancelToken{}, err
	}
	granted, err := client.installationGrant(ctx, id, jwt)
	if err != nil {
		return cancelToken{}, err
	}
	readable := func(permission string) bool { return granted[permission] == "read" || granted[permission] == "write" }
	switch {
	case set == cancelWrites && granted["actions"] != "write":
		return cancelToken{}, &ActionsGrantError{InstallationID: id}
	case set == cancelReads && !readable("actions"):
		return cancelToken{}, fmt.Errorf("installation %d: %w", id, ErrNoActionsRead)
	case set == cancelReads && !readable("contents"):
		return cancelToken{}, fmt.Errorf("installation %d: %w", id, ErrNoContentsRead)
	}
	name := owner + "/" + repo
	minted, err := client.mintScoped(ctx, id, jwt, name, map[string]any{"repositories": [1]string{repo}}, set.permissions(), scopedRepository{FullName: name})
	if err != nil {
		return cancelToken{}, err
	}
	return cancelToken{scopedToken: minted, installation: id}, nil
}

// refused drops used, owner/repo's token of set, where GitHub refused a use of it: a 401, or a 403
// that is no rate limit (limited). The installation's grant and the repository's installation are
// forgotten with it, so the next use reads both again before it mints: a grant taken away is found
// there, and the token is replaced rather than sent again. A token another call has minted since
// stays.
func (c *CancelClient) refused(owner, repo string, set cancelTokenSet, used cancelToken, status int, limited bool) {
	if status != http.StatusUnauthorized && (status != http.StatusForbidden || limited) {
		return
	}
	key := cancelKey(owner, repo, set)
	c.mu.Lock()
	if c.tokens[key].token == used.token {
		delete(c.tokens, key)
	}
	c.mu.Unlock()
	c.client.grants.forget(used.installation)
	c.client.repositories.forget(owner + "/" + repo)
}
