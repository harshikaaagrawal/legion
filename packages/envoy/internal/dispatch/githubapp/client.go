// Package githubapp mints GitHub App installation tokens and proves the App
// can read a repository before Dispatch stores it as an architecture source.
//
// The RS256 App JWT is signed by internal/githubappjwt, which the secrets
// broker's github-app minter shares.
package githubapp

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/url"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/sjawhar/envoy/githubrate"
	"github.com/sjawhar/envoy/httpoutage"
	"github.com/sjawhar/envoy/internal/clock"
	"github.com/sjawhar/envoy/internal/dispatch/architecture/notes"
	"github.com/sjawhar/envoy/internal/dispatch/auth"
	"github.com/sjawhar/envoy/internal/dispatch/githubapp/ratelimit"
	"github.com/sjawhar/envoy/internal/dispatch/githubreads"
	"github.com/sjawhar/envoy/internal/githubappjwt"
)

// Typed access-check failures. Handlers surface these verbatim to the human
// configuring a source; anything else is a genuine upstream failure.
var (
	// ErrNoAppKey is the "no app credentials yet" boot state: the server has no
	// GitHub App private key, so no installation call can be signed.
	ErrNoAppKey = errors.New("the app has no private key configured")
	// ErrNoInstallation is GitHub's 404 for a repository's App installation.
	ErrNoInstallation = errors.New("the GitHub App is not installed")
	// ErrNoContentsRead is an installation whose Contents permission is missing
	// or "none". Read and write both satisfy read.
	ErrNoContentsRead = errors.New("the installation lacks Contents: read")
	// ErrNoActionsRead is an installation whose Actions permission is missing or
	// "none" (LEGION-567's reconcile needs it to list workflow runs and jobs).
	ErrNoActionsRead = errors.New("the installation lacks Actions: read")
	// ErrNoPullRequestsRead is an installation whose Pull requests permission is
	// missing or "none" (LEGION-567's reconcile needs it to read merged PRs).
	ErrNoPullRequestsRead = errors.New("the installation lacks Pull requests: read")
	// ErrNoBranch is GitHub's 422 for a configured branch that does not exist,
	// or its 404 for a repository it cannot find or the installation cannot see;
	// Branch also answers it for a name that is not exactly a branch's (see Branch).
	ErrNoBranch = errors.New("the branch does not exist")
	// ErrTreeTruncated is GitHub's truncated=true on a tree read: the
	// directory exceeds the tree API caps (100k entries / 7 MB), so the
	// listing is not trustworthy and the sync must fail whole.
	ErrTreeTruncated = errors.New("the directory tree is too large for the GitHub tree API")
	// ErrRepositoryUnreadable is GitHub's 403 or 404 on a repository read the installation may
	// not make, or on a repository or commit it cannot see: the answer the results read takes
	// as unknown rather than as a commit it placed elsewhere (CheckRepositoryResponse, which
	// CommitOnBranch, DefaultBranch and delivery's own pull-request reads all classify their
	// answers by).
	ErrRepositoryUnreadable = errors.New("the GitHub App cannot read the repository")
)

// responseLimit caps a GitHub API response body; a blob response is read
// through blobResponseLimit instead, since base64 with GitHub's line wrapping
// inflates notes.MaxFileSize bytes past responseLimit.
const (
	responseLimit     = 1 << 20
	blobResponseLimit = 2 << 20
)

// The Accept values request sends: GitHub's JSON for every call but Ref, which asks for a
// commit's SHA alone.
const (
	mediaTypeJSON = "application/vnd.github+json"
	mediaTypeSHA  = "application/vnd.github.sha"
)

// commitSHA is the whole of Ref's answer: one full commit SHA, lowercase hex.
var commitSHA = regexp.MustCompile(`^[0-9a-f]{40}$`)

// RequestTimeout bounds one API call -- the request and reading its body -- unless the caller's
// own context ends sooner, which always wins. GitHub terminates a request it has spent about
// ten seconds processing and answers its own error (documented for both the REST and the
// GraphQL API), so a deadline at ten seconds races GitHub's own: an answer that was about to
// arrive, success or GitHub's own timeout, is cut off and reported as a bare client timeout
// instead. This is that bound plus room for the connection and for transferring a response at
// responseLimit.
// A var rather than a const so a test can change it; nothing outside a test writes it. Each client
// reads it at each call unless WithRequestTimeout gives that client a bound of its own
// (Client.requestTimeout, callTimeout).
var RequestTimeout = 20 * time.Second

// LimitRecordTimeout bounds one write of a limit GitHub answered to the shared ledger, and one read
// of the limit in force before a call (limitWait). Each is one statement, which a healthy database
// answers in milliseconds, as the outbox's own records are bounded (outbox's recordTimeout).
const LimitRecordTimeout = 5 * time.Second

// limitRecordContext is the context a limit GitHub answered is written to the shared ledger
// under: the caller's values without its deadline or its cancel, bounded by LimitRecordTimeout on
// the client's limitClock, the real clock in a deployment.
// GitHub's answer is a fact about the App's budget whatever time its caller has left. A caller
// out of time -- a CI reconcile pass at its own bound -- would otherwise cut the write off, and
// every process would go on asking GitHub inside the limit GitHub had just named.
//
// It keeps the caller's values, so a keyed request's commit step (store.WithBeforeCommit, which
// api's request keys install) still runs in the ledger write: while the request's attempt holds
// its key, the write marks that key committed, as ratelimit's Record says. An attempt that has
// lost its key, past api's keyedHandlerLimit, has the mark refused, and the write of the limit
// with it.
func (c *Client) limitRecordContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return c.limitClock.WithTimeout(context.WithoutCancel(ctx), LimitRecordTimeout)
}

// limitWait reads the limit in force on scope from the shared ledger (Limits.Wait), as send does
// before each call and GraphQL before each query, for each of its two GraphQL scopes, bounded by
// LimitRecordTimeout. On a database connection that stopped answering only its context ends the
// read, and the caller's context can carry no deadline: a browser request's does not, and neither
// does a cached lookup's shared fetch, short of its own outer bound (ttlCache.get). A read past
// the bound fails, and the caller sends its call, as it does on any failed read. Unlike the write,
// the read keeps the caller's cancel: a read for a caller that has gone serves nobody. It is armed
// on the real clock, not on limitClock, so a test's fake limit clock, which moves only where the
// test moves it, never cuts a live read short.
func (c *Client) limitWait(ctx context.Context, scope string) (time.Duration, time.Time, error) {
	read, cancel := clock.Real().WithTimeout(ctx, LimitRecordTimeout)
	defer cancel()
	return c.limits.Wait(read, scope)
}

// ResponseTooLargeError reports a response that did not fit inside a caller's configured limit.
type ResponseTooLargeError struct {
	Limit int64
}

func (err *ResponseTooLargeError) Error() string {
	return fmt.Sprintf("GitHub response body exceeds the %d-byte limit", err.Limit)
}

const defaultBase = "https://api.github.com"

// tokenExpirySlack retires a cached installation token this long before
// GitHub's expiry so a token handed to a caller never dies mid-request.
const tokenExpirySlack = 5 * time.Minute

// readPermissions bounds the ordinary installation token to the reads Dispatch uses. A mint asks
// for only those reads the installation grants at read or write. Closing stale pull requests
// uses a separate scoped write token. The merge window mints its repository-scoped check and
// worker tokens separately. Token mints and webhook redelivery use the App JWT.
var readPermissions = map[string]string{
	"actions": "read", "checks": "read", "contents": "read", "issues": "read",
	"metadata": "read", "pull_requests": "read", "statuses": "read",
}

// Installation is the slice of GitHub's repository-installation response
// dispatch inspects. AccountLogin (the installation's own account -- a user or an org) is set
// only by ListInstallations (GET /app/installations), which is account-less in its own answer
// shape; RepositoryToken's own installation()/DeliveryPermissions() lookups never set it, since
// they already know the account from the owner/repo they resolved. AppID is the App's numeric id
// as the installation object names it, 0 where it names none. Permissions is the part of the
// installation's permissions Dispatch reads; Granted is every permission GitHub named for it, with
// its access, as GitHub named it (the rate reading logs them), and is empty, never nil, where
// GitHub named none.
type Installation struct {
	ID           int64
	AppID        int64
	AppSlug      string
	Permissions  auth.AppPerms
	Granted      map[string]string
	AccountLogin string
}

// Source is a successful access check: the installation that covers the
// repository and the slug of the App it belongs to.
type Source struct {
	InstallationID int64
	AppSlug        string
}

type cachedToken struct {
	token   string
	expires time.Time
	// permissions is what GitHub's access_tokens answer said this token holds, checked against
	// that mint's narrowed request before the token is cached or registered with the rate counter.
	permissions auth.AppPerms
}

// mintedToken is what the client remembers of a token it minted: the installation that scopes
// the token's calls, until GitHub's expiry for it.
type mintedToken struct {
	installation int64
	expires      time.Time
}

// ttlCache is a small time-bounded cache keyed by K, shared by ListInstallations (one fixed key),
// ListInstallationRepositoriesByID and installationGrant (one key per installation id) and
// RepositoryToken (one key per "owner/repo"). A singleflight.Group collapses concurrent cold-cache
// fetches for the same key into one network call: two goroutines racing a cold cache for the same
// installation (plausible under the cross-installation errgroup's own concurrency, or two browser
// reads of one repository through the GitHub proxy) share one fetch's answer instead of each
// making its own.
type ttlCache[K comparable, V any] struct {
	ttl time.Duration
	now func() time.Time
	// bound puts one shared fetch's context, for a fetch that sends at most calls API calls, under
	// that fetch's own deadline (get): the client's sharedFetchContext.
	bound func(ctx context.Context, calls int) (context.Context, context.CancelFunc)
	mu    sync.Mutex
	items map[K]ttlCacheEntry[V]
	group singleflight.Group
}

type ttlCacheEntry[V any] struct {
	value V
	at    time.Time
}

func newTTLCache[K comparable, V any](ttl time.Duration, now func() time.Time, bound func(ctx context.Context, calls int) (context.Context, context.CancelFunc)) *ttlCache[K, V] {
	return &ttlCache[K, V]{ttl: ttl, now: now, bound: bound, items: map[K]ttlCacheEntry[V]{}}
}

// fresh returns key's cached value when younger than ttl.
func (c *ttlCache[K, V]) fresh(key K) (V, bool) {
	c.mu.Lock()
	entry, ok := c.items[key]
	c.mu.Unlock()
	if ok && c.now().Sub(entry.at) < c.ttl {
		return entry.value, true
	}
	var zero V
	return zero, false
}

// remember keeps a lookup's answer for the same TTL as a value fetched through get.
func (c *ttlCache[K, V]) remember(key K, value V) {
	c.mu.Lock()
	c.items[key] = ttlCacheEntry[V]{value: value, at: c.now()}
	c.mu.Unlock()
}

// get returns key's cached value when fresh; otherwise it calls fetch exactly once across every
// concurrent caller for this key (singleflight, keyed by key's string form) and caches the
// result for the rest. calls is the most API calls fetch sends one after another, which sizes
// its deadline.
//
// The one fetch serves every waiting caller, so it runs on ctx without its cancellation or
// deadline: whichever caller started it may go away (a closed browser tab, an ended sync) while
// others still wait on the same answer, and one caller's cancellation must not fail them. It runs
// under a deadline of its own instead (bound), the outer bound on the whole fetch. Each step has a
// bound of its own too (the rate-limit read's limitWait, the request's callTimeout), so the outer
// one is met only by a step that outlives its own: without it, such a step would hold the key for
// every later caller until the process restarted. At that deadline, or within LimitRecordTimeout
// of it where a write of a limit GitHub answered is under way, the fetch ends and fails the
// callers still waiting, with an error that says so, and the next caller of the key starts a fresh
// fetch. Each caller stops waiting when its own ctx ends, with ctx's error.
func (c *ttlCache[K, V]) get(ctx context.Context, key K, calls int, fetch func(context.Context) (V, error)) (V, error) {
	var zero V
	if value, ok := c.fresh(key); ok {
		return value, nil
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	results := c.group.DoChan(fmt.Sprint(key), func() (any, error) {
		// Re-check: a sibling caller may have already refreshed this key while this one waited
		// to acquire the singleflight call.
		if value, ok := c.fresh(key); ok {
			return value, nil
		}
		// Armed in the one call that runs, so a caller that joins a running fetch arms nothing.
		shared, cancel := c.bound(context.WithoutCancel(ctx), calls)
		defer cancel()
		fetched, err := fetch(shared)
		if err != nil {
			// Only its deadline ends shared before cancel runs. Say so: the error of the step it
			// cut short names only that step.
			if shared.Err() != nil {
				err = fmt.Errorf("the shared GitHub lookup %v ran past its own deadline: %w", key, err)
			}
			return nil, err
		}
		c.remember(key, fetched)
		return fetched, nil
	})
	select {
	case <-ctx.Done():
		return zero, ctx.Err()
	case result := <-results:
		if result.Err != nil {
			return zero, result.Err
		}
		return result.Val.(V), nil
	}
}

// forget drops key's cached value, so the next get fetches it again.
func (c *ttlCache[K, V]) forget(key K) {
	c.mu.Lock()
	delete(c.items, key)
	c.mu.Unlock()
}

// Limits is the GitHub rate limits every process obeys together (ratelimit.Store, over
// github_rate_limits): GitHub budgets the App and each installation, not a process, so a limit
// one process meets must stop the others from asking too. Scopes are AppScope (or a cancel
// client's AppIDScope), InstallationScope's, GraphQLScope and GraphQLInstallationScope's.
type Limits interface {
	// Wait is how long the limit in force on scope has left, zero when none is, and when that limit
	// was last recorded: the same for one limit however much of it has passed, changed by every
	// recording that makes a new limit or extends one.
	Wait(ctx context.Context, scope string) (wait time.Duration, recorded time.Time, err error)
	// Record records that GitHub asked for wait before the next request under scope.
	Record(ctx context.Context, scope string, wait time.Duration) error
	// Strike records a secondary limit under scope, whose wait doubles with each one met before
	// an hour of quiet (ratelimit.StrikeReset), as GitHub asks of a client that keeps meeting
	// one, and answers the row it wrote. A primary limit is Record's: GitHub's own reset ends it
	// whatever met it, and nothing is gained by holding the scope longer.
	Strike(ctx context.Context, scope string, wait time.Duration) (ratelimit.Limit, error)
}

// AppScope is the scope of every call the primary App's JWT signs: installation lookups, token
// mints and the App webhook's delivery endpoints, which GitHub budgets as the App's. A client
// NewCancelClient builds signs as another App, whose calls GitHub budgets apart, and records them
// under AppIDScope instead.
const AppScope = "app"

// AppIDScope is the scope of every call the JWT of the App whose numeric ID is id signs, for a
// client of an App other than the primary one (NewCancelClient): `app:<id>`, so a limit either App
// meets holds that App's calls alone.
func AppIDScope(id int64) string { return "app:" + strconv.FormatInt(id, 10) }

// InstallationScope is the scope of every call made with installation id's token, which GitHub
// budgets as that installation's. It is exported so a caller outside this package -- a poller
// that budgets its own passes against an installation's limit -- can name the scope its
// requests are counted under.
func InstallationScope(id int64) string { return "installation:" + strconv.FormatInt(id, 10) }

// GraphQLScope is the App's GraphQL scope, which every query reads before it is sent. A query is
// charged in points against a budget apart from the REST calls made with the same token, and
// GitHub answers a query past it with HTTP 200 and an `errors` entry of type RATE_LIMITED rather
// than with the 403 or 429 a REST call over its budget gets (GraphQLRateLimit).
//
// It holds a limit met with a token this client did not mint, which names no installation
// (TokenScope): that limit holds every installation's queries, more than GitHub asks for, and it
// is all this client knows to hold. A limit met with a token this client minted is held for that
// installation alone: a primary limit under GraphQLInstallationScope, a secondary limit under
// InstallationScope (recordGraphQLLimit).
const GraphQLScope = "graphql"

// GraphQLInstallationScope is the scope of the GraphQL queries made with installation id's
// token, which GitHub budgets as that installation's points (recordGraphQLLimit names the
// sources). A limit on it holds that installation's queries alone, and leaves its REST calls and
// every other installation's queries going.
func GraphQLInstallationScope(id int64) string { return graphQLScope(InstallationScope(id)) }

// graphQLScope is the GraphQL scope of the queries made with a token whose installation scope is
// installation (TokenScope): GraphQLScope for "", a token that names no installation, else
// "graphql:" and installation.
func graphQLScope(installation string) string {
	if installation == "" {
		return GraphQLScope
	}
	return "graphql:" + installation
}

// Option configures a Client New builds.
type Option func(*Client)

// WithLimits makes the client obey, and record, the rate limits limits holds. Without it each
// client obeys only the answers GitHub gives it.
func WithLimits(limits Limits) Option {
	return func(c *Client) { c.limits = limits }
}

// WithRateCounter makes the client count its calls to GitHub on counter, for the rate reading
// (githubrate): every request it sends goes through counter's Transport, which New wraps around
// the transport of a copy of the client's HTTP client, so the counter counts whichever HTTP client
// the client sends through (WithHTTPClient), given in either order, and never writes one a caller
// passed. Every installation token the client mints is registered with its installation, so each
// call made with that token is counted under that installation and the caller kind its context
// carries (githubrate.WithCaller). A transport alone could not do the second half, since only the
// mint knows whose token it is. Every client of one process that calls with installation tokens
// takes the one Counter, as Dispatch's two do (the API's, which the architecture importer and the
// delivery intakes and reconcile share, and the CI reconcile's), because GitHub budgets the
// installation and the reading reports what the process spent of it, whichever client spent it. A
// nil counter counts nothing, which is a client built without the option.
func WithRateCounter(counter *githubrate.Counter) Option {
	return func(c *Client) { c.rate = counter }
}

// WithHTTPClient sets the HTTP client every GitHub call is sent through. Without it the client
// builds one of its own, which is what a deployment does; a test passes one whose transport sees
// each request's context.
func WithHTTPClient(httpClient *http.Client) Option {
	return func(c *Client) { c.http = httpClient }
}

// WithRateLimitClock sets the clock the client reads a rate-limited answer's wait against
// (rateLimitAt): the moment GitHub names, a Retry-After date or x-ratelimit-reset, less the
// clock's reading. The write of that limit to the shared ledger is bounded on it too
// (limitRecordContext). Without it the client reads clock.Real(), which is what a deployment
// does; a test passes a clock whose moment is the one its stand-in for GitHub stamps those
// moments from, so the wait is exact, and on which the write's bound falls only where the test
// moves it.
func WithRateLimitClock(c clock.Clock) Option {
	return func(client *Client) { client.limitClock = c }
}

// WithRequestTimeout sets the bound on each API call the client sends (send) to timeout; a timeout
// that is not positive keeps the default. Without it the client takes RequestTimeout as it stands
// at each call, which is what a deployment does; a test whose stand-in for GitHub holds a call
// while the test stages its next step passes one past any run, so only the test's release or the
// caller's own context ends that call.
func WithRequestTimeout(timeout time.Duration) Option {
	return func(c *Client) { c.requestTimeout = timeout }
}

// WithRequestDeadline ends each API call the client sends at deadline, a test's give-up or no end
// (clock.Deadline), in place of the client's own bound after the call began. Each cached lookup's
// shared fetch, which holds those calls, ends at the same deadline in place of its own
// (sharedFetchContext). The zero value keeps both bounds, which is what a deployment runs. It is
// for a test whose stand-in for GitHub holds a call for as long as the test's own waits last.
func WithRequestDeadline(deadline clock.Deadline) Option {
	return func(c *Client) { c.requestDeadline = deadline }
}

// Client calls the GitHub App API as the configured App. A nil *Client is the
// valid "no app credentials yet" state: every method returns ErrNoAppKey.
type Client struct {
	app  auth.AppConfig
	key  *rsa.PrivateKey
	base string
	http *http.Client
	now  func() time.Time
	// oneTrip sends a request as one round trip of http's transport, which follows no redirect and
	// reads no Location of one: the way both requests of ArtifactZip are sent, GitHub's and
	// storage's (fromStorage), so that net/http parses the redirect of neither (roundTrip). Built
	// once by New.
	oneTrip *roundTrip
	// limits is the shared rate limits request obeys and records; nil is no shared limit.
	limits Limits
	// rate counts this client's calls to GitHub for the rate reading (WithRateCounter); nil
	// counts none.
	rate *githubrate.Counter
	// limitClock is the clock a rate-limited answer's wait is read against (limitNow), and the
	// clock the write of that limit to the shared ledger is bounded on (limitRecordContext):
	// clock.Real() unless WithRateLimitClock replaces it. It is apart from now, which signs the
	// App's JWT (appJWT) and ages the token and installation caches (token, ttlCache), so that a
	// test's fake moves the wait and the write's bound and nothing else: the token cache compares
	// now with the expiry GitHub answered, which cireconcile's stand-in for GitHub stamps on the
	// wall clock and not on its fake, and an installation cache entry lapses installationsCacheTTL
	// after its fetch, a span cireconcile's recheck row moves its fake past when it moves it by
	// AbsentAppRecheck.
	limitClock clock.Clock
	// appScope is the scope every call this client signs with its App's JWT is held and recorded
	// under: AppScope, but for a cancel client's AppIDScope (NewCancelClient).
	appScope string
	// requestTimeout bounds each API call the client sends (send, callTimeout): zero, which reads
	// RequestTimeout at each call, unless WithRequestTimeout gives it a timeout of its own.
	requestTimeout time.Duration
	// requestDeadline is the end a test gave each call (WithRequestDeadline) in place of the
	// client's own bounds (callTimeout, sharedFetchTimeout); its zero value, production's, keeps
	// them.
	requestDeadline clock.Deadline

	mu sync.Mutex
	// tokens holds each installation's token in this process alone. GitHub budgets an
	// installation, not a token, so a token per process costs no more of the installation's limit
	// than one shared token would (the limit itself is shared, through limits), and every process's
	// token is valid at once; storing tokens in the database would put live credentials in Postgres
	// and its backups.
	tokens map[int64]cachedToken
	// installationOf maps each token this client minted to its installation and expiry, so a call
	// made with a token is made under that installation's scope (TokenScope). A token keeps its
	// entry until it expires, not only while it is the cached one: a caller that took it before
	// the next mint replaced it in tokens (a long sync, or a concurrent first mint) still holds a
	// token GitHub budgets under that installation. Each mint removes the expired entries, so the
	// map holds no more than the tokens still valid.
	installationOf map[string]mintedToken
	// repositories caches the installation that covers each "owner/repo", for RepositoryToken, for
	// installationsCacheTTL: an App moved to another installation is found within that, whatever
	// the old installation still answers. A token that cannot be minted drops the entry at once.
	repositories *ttlCache[string, int64]
	// installations caches ListInstallations' own answer under one fixed key
	// (installationsCacheKey): the installation list changes only when a human
	// installs/uninstalls the App, far slower than every reconcile pass needs to re-fetch it.
	installations *ttlCache[string, []Installation]
	// grants remembers each installation's complete grant for installationsCacheTTL, populated by
	// repository and list lookups too. A mint needs a separate lookup by ID only on a cold cache.
	grants *ttlCache[int64, map[string]string]
	// installationRepos caches ListInstallationRepositoriesByID's own answer per installation id,
	// for the same reason.
	installationRepos *ttlCache[int64, []string]
}

// RequestDeadline is the end a test gave each API call the client sends (WithRequestDeadline): the
// zero value where none was given, and for a nil *Client, the valid "no app credentials yet"
// state main keeps where no App key is configured. Nothing in this package reads it; its reader,
// cmd/dispatch's settings tests, which read it off each client main builds, comes with #4445's
// cmd/dispatch piece.
func (c *Client) RequestDeadline() clock.Deadline {
	if c == nil {
		return clock.Deadline{}
	}
	return c.requestDeadline
}

// callTimeout is the client's own bound on one API call it sends (send): the timeout
// WithRequestTimeout gave it, else RequestTimeout as it stands when the call is sent.
func (c *Client) callTimeout() time.Duration {
	if c.requestTimeout > 0 {
		return c.requestTimeout
	}
	return RequestTimeout
}

// The most API calls each cached lookup's shared fetch sends one after another (ttlCache.get),
// which sharedFetchTimeout sizes the fetch's deadline by.
const (
	// A repository's installation (installation) and an installation's grant (installationGrant).
	installationLookupCalls = 1
	// Every page of the App's installations up to maxInstallations, and the page past them that
	// finds the list too long (listInstallations).
	installationListCalls = maxInstallations/installationsPerPage + 1
	// The installation's grant and its token's mint (token), then every page of its repositories
	// up to maxInstallationRepositories and the page past them (listInstallationRepositories).
	installationRepositoriesCalls = installationLookupCalls + 1 + maxInstallationRepositories/installationRepositoriesPerPage + 1
)

// sharedFetchTimeout is the deadline of one cached lookup's shared fetch (ttlCache.get) that
// sends at most calls API calls one after another: the most such a fetch takes while each of its
// steps ends within its own bound. Before each call, send reads the shared rate limit within
// LimitRecordTimeout (limitWait); the call itself is bounded by callTimeout; and a limit GitHub
// answers is written once, within LimitRecordTimeout, and ends the fetch. So only a step that
// outlives its own bound meets this deadline. One call is 30 seconds at the default
// RequestTimeout; the App's installations, 530; an installation's repositories, 580.
func (c *Client) sharedFetchTimeout(calls int) time.Duration {
	return time.Duration(calls)*(LimitRecordTimeout+c.callTimeout()) + LimitRecordTimeout
}

// sharedFetchContext is ctx under the deadline of a cached lookup's shared fetch that sends at
// most calls API calls (ttlCache.get): sharedFetchTimeout on the real clock, read as the fetch
// starts, as send reads callTimeout, or the end a test gave each call (WithRequestDeadline).
func (c *Client) sharedFetchContext(ctx context.Context, calls int) (context.Context, context.CancelFunc) {
	return c.requestDeadline.WithTimeout(clock.Real(), ctx, c.sharedFetchTimeout(calls))
}

// installationsCacheKey is the one key installations (a single answer, not per-installation)
// caches under.
const installationsCacheKey = "installations"

// installationsCacheTTL bounds how long ListInstallations, ListInstallationRepositoriesByID and
// RepositoryToken trust their own cached answers before asking GitHub again.
const installationsCacheTTL = 10 * time.Minute

// New builds a client from the loaded App credentials. It returns (nil, nil)
// when app is nil or carries no private key — the caller keeps the nil client
// and methods answer ErrNoAppKey — and an error only for a malformed key, so
// a misconfigured deployment fails at boot. base overrides the GitHub API
// origin (DISPATCH_GITHUB_API_BASE); empty means api.github.com.
func New(app *auth.AppConfig, base string, options ...Option) (*Client, error) {
	if app == nil || app.PEM == "" {
		return nil, nil
	}
	key, err := githubappjwt.ParseKey(app.PEM)
	if err != nil {
		return nil, fmt.Errorf("parse GitHub App private key: %w", err)
	}
	if base == "" {
		base = defaultBase
	}
	c := &Client{
		app:  *app,
		key:  key,
		base: strings.TrimSuffix(base, "/"),
		// No Timeout here: send applies callTimeout to each call's own context instead,
		// so a caller that needs a shorter one sets it on the context it passes.
		http:           &http.Client{},
		now:            time.Now,
		limitClock:     clock.Real(),
		appScope:       AppScope,
		tokens:         map[int64]cachedToken{},
		installationOf: map[string]mintedToken{},
	}
	for _, option := range options {
		option(c)
	}
	// Both observers wrap the transport of a copy, so neither changes a client a caller passed.
	// The request observer sees each redirect and the HTTP status before send reads the body.
	observed := *c.http
	transport := cmp.Or(observed.Transport, http.DefaultTransport)
	if c.rate != nil {
		transport = c.rate.Transport(transport)
	}
	var prefix string
	if endpoint, err := url.Parse(c.base); err == nil {
		prefix = endpoint.EscapedPath()
	}
	observed.Transport = requestObserverTransport{client: c, base: transport, prefix: prefix}
	c.http = &observed
	// ArtifactZip's one round trip goes through the same transport, so the rate counter and the
	// request observer see its requests too.
	c.oneTrip = &roundTrip{transport: observed.Transport}
	nowFunc := func() time.Time { return c.now() }
	c.repositories = newTTLCache[string, int64](installationsCacheTTL, nowFunc, c.sharedFetchContext)
	c.installations = newTTLCache[string, []Installation](installationsCacheTTL, nowFunc, c.sharedFetchContext)
	c.grants = newTTLCache[int64, map[string]string](installationsCacheTTL, nowFunc, c.sharedFetchContext)
	c.installationRepos = newTTLCache[int64, []string](installationsCacheTTL, nowFunc, c.sharedFetchContext)
	return c, nil
}

// appJWT signs the App-authentication JWT. GitHub accepts the App's client ID
// as iss (it is the one identifier LoadAppFromEnv requires; the numeric App ID
// is optional and zero in e2e).
func (c *Client) appJWT() (string, error) {
	return githubappjwt.Sign(c.app.ClientID, c.key, c.now())
}

// Installation resolves the App installation covering owner/repo and checks
// its Contents permission. A GitHub 404 is ErrNoInstallation; a missing or
// "none" Contents permission is ErrNoContentsRead. Does not consult
// RepositoryToken's installationID cache (c.repositories): that cache exists
// so RepositoryToken can skip resolving owner/repo again before minting a
// token by ID, but GitHub's installation-lookup endpoint already takes
// owner/repo directly in one GET -- there is no separate "resolve the ID"
// round trip here to skip, and a permissions check must read GitHub's
// current answer every call regardless (that is this function's whole job;
// a cached ID doesn't carry cached permissions with it, and an org admin can
// revoke a permission between calls).
func (c *Client) Installation(ctx context.Context, owner, repo string) (Installation, error) {
	installation, err := c.installation(ctx, owner, repo)
	if err != nil {
		return Installation{}, err
	}
	if installation.Permissions.Contents != "read" && installation.Permissions.Contents != "write" {
		return Installation{}, fmt.Errorf("%w on %s/%s", ErrNoContentsRead, owner, repo)
	}
	return installation, nil
}

// DeliveryPermissions resolves the App installation covering owner/repo and checks its Actions
// and Pull-requests permissions (LEGION-567's delivery timeline: the reconcile lists workflow
// runs/jobs and merged pull requests, never Contents). A GitHub 404 is ErrNoInstallation; a
// missing or "none" Actions permission is ErrNoActionsRead; a missing or "none" Pull-requests
// permission is ErrNoPullRequestsRead -- checked in that order, so a caller showing one error at
// a time names Actions first.
func (c *Client) DeliveryPermissions(ctx context.Context, owner, repo string) (Installation, error) {
	installation, err := c.installation(ctx, owner, repo)
	if err != nil {
		return Installation{}, err
	}
	if installation.Permissions.Actions != "read" && installation.Permissions.Actions != "write" {
		return Installation{}, fmt.Errorf("%w on %s/%s", ErrNoActionsRead, owner, repo)
	}
	if installation.Permissions.PullRequests != "read" && installation.Permissions.PullRequests != "write" {
		return Installation{}, fmt.Errorf("%w on %s/%s", ErrNoPullRequestsRead, owner, repo)
	}
	return installation, nil
}

// Installed says whether the App is installed on owner/repo, from the same installation lookup
// Installation and DeliveryPermissions make, with no permission check: GitHub's 404 is false. A
// nil client is ErrNoAppKey; any other failure of the lookup is returned as it is.
func (c *Client) Installed(ctx context.Context, owner, repo string) (bool, error) {
	if _, err := c.installation(ctx, owner, repo); err != nil {
		if errors.Is(err, ErrNoInstallation) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func (c *Client) installation(ctx context.Context, owner, repo string) (Installation, error) {
	if c == nil {
		return Installation{}, ErrNoAppKey
	}
	jwt, err := c.appJWT()
	if err != nil {
		return Installation{}, err
	}
	target := c.base + "/repos/" + url.PathEscape(owner) + "/" + url.PathEscape(repo) + "/installation"
	body, status, header, err := c.do(ctx, c.appScope, http.MethodGet, target, "Bearer "+jwt)
	if err != nil {
		return Installation{}, err
	}
	if status == http.StatusNotFound {
		return Installation{}, fmt.Errorf("%w on %s/%s", ErrNoInstallation, owner, repo)
	}
	if limited := rateLimitAt(status, header, body, c.limitNow()); limited != nil {
		return Installation{}, limited
	}
	if status != http.StatusOK {
		return Installation{}, fmt.Errorf("GET %s: %s", ShownBody(target), StatusText(status, body))
	}
	var payload installationPayload
	if err := json.Unmarshal(body, &payload); err != nil {
		return Installation{}, fmt.Errorf("decode installation: %w", ShownErr(err))
	}
	installation := Installation{
		ID: payload.ID, AppID: payload.AppID, AppSlug: payload.AppSlug, Permissions: payload.Permissions.read,
		Granted: payload.Permissions.granted(),
	}
	c.grants.remember(installation.ID, installation.Granted)
	return installation, nil
}

// installationID is the ID of the installation covering owner/repo, from the repository cache
// (repositories) or, past it, an installation lookup.
func (c *Client) installationID(ctx context.Context, owner, repo string) (int64, error) {
	return c.repositories.get(ctx, owner+"/"+repo, installationLookupCalls, func(ctx context.Context) (int64, error) {
		installation, err := c.installation(ctx, owner, repo)
		return installation.ID, err
	})
}

// installationPayload is GitHub's one object shape for an installation, shared by
// GET /repos/{owner}/{repo}/installation (installation()) and GET /app/installations
// (ListInstallations): identical except that only the list form's answer needs Account, since a
// repo-scoped lookup already knows the account from its own owner/repo argument.
type installationPayload struct {
	ID      int64  `json:"id"`
	AppID   int64  `json:"app_id"`
	AppSlug string `json:"app_slug"`
	Account struct {
		Login string `json:"login"`
	} `json:"account"`
	Permissions installationPermissions `json:"permissions"`
}

// installationPermissions is an installation's permissions object as GitHub answers it, decoded
// once into the part Dispatch reads (auth.AppPerms) and once whole, every permission whose access
// is a string with its access.
type installationPermissions struct {
	read  auth.AppPerms
	named map[string]string
}

// UnmarshalJSON decodes GitHub's permissions object into both its forms. The whole form is read
// as values of any kind and keeps the strings: GitHub documents a string for every permission
// today, and a value of another kind, a permission GitHub adds later, must fail no decode of an
// installation, which every path that resolves one shares (RepositoryToken, DeliveryPermissions,
// CheckSource, Installed).
func (p *installationPermissions) UnmarshalJSON(data []byte) error {
	if err := json.Unmarshal(data, &p.read); err != nil {
		return err
	}
	var named map[string]any
	if err := json.Unmarshal(data, &named); err != nil {
		return err
	}
	p.named = make(map[string]string, len(named))
	for permission, access := range named {
		if access, ok := access.(string); ok {
			p.named[permission] = access
		}
	}
	return nil
}

// granted is every permission GitHub named, an empty map where it named none.
func (p installationPermissions) granted() map[string]string {
	if p.named == nil {
		return map[string]string{}
	}
	return p.named
}

// maxInstallations bounds ListInstallations' pagination the same way maxInstallationRepositories
// bounds a single installation's own repository list: a real-world App installed on far more
// accounts than this should fail loudly rather than grow an unbounded page loop forever.
const maxInstallations = 2000

// installationsPerPage is the page size listInstallations asks GET /app/installations for.
const installationsPerPage = 100

// ListInstallations lists every installation of this App (GET /app/installations,
// JWT-authenticated, paginated): LEGION-567's merged-PR search must cover every installation the
// App has, not only the one covering the configured deploy repository, since the population rule
// (an author allowlist) names no installation or org boundary. Cached for installationsCacheTTL,
// as RepositoryToken's owner/repo cache is: the install list changes only when a human
// installs/uninstalls the App, far slower than any reconcile pass needs a fresh answer. Unlike
// this cache's own pre-ttlCache form, a zero-installations answer is now cached too
// (ttlCache.fresh tests presence, not a non-nil slice): an App installed nowhere re-fetches at
// most once per TTL instead of on every call.
func (c *Client) ListInstallations(ctx context.Context) ([]Installation, error) {
	if c == nil {
		return nil, ErrNoAppKey
	}
	return c.installations.get(ctx, installationsCacheKey, installationListCalls, c.listInstallations)
}

// ReadInstallations is ListInstallations as GitHub answers it now, read past the list cache and
// leaving that cache as it was. Like every installation lookup, it refreshes the grants a token
// mint can reuse. The rate reading lists the App's installations at every pass: the list cache's
// ten minutes are the reading's whole interval, so through it a pass could miss a change for up
// to a pass and name a count GitHub no longer answers.
func (c *Client) ReadInstallations(ctx context.Context) ([]Installation, error) {
	if c == nil {
		return nil, ErrNoAppKey
	}
	return c.listInstallations(ctx)
}

// listInstallations reads every page of GET /app/installations under the App's JWT.
func (c *Client) listInstallations(ctx context.Context) ([]Installation, error) {
	jwt, err := c.appJWT()
	if err != nil {
		return nil, err
	}
	var installations []Installation
	for page := 1; ; page++ {
		target := fmt.Sprintf("%s/app/installations?per_page=%d&page=%d", c.base, installationsPerPage, page)
		body, status, header, err := c.request(ctx, c.appScope, http.MethodGet, target, "Bearer "+jwt, mediaTypeJSON, "", nil, responseLimit)
		if err != nil {
			return nil, fmt.Errorf("list installations (page %d): %w", page, err)
		}
		if err := checkResponseAt(status, header, body, c.limitNow()); err != nil {
			return nil, fmt.Errorf("list installations (page %d): %w", page, err)
		}
		var payload []installationPayload
		if err := json.Unmarshal(body, &payload); err != nil {
			return nil, fmt.Errorf("decode installations (page %d): %w", page, ShownErr(err))
		}
		if len(payload) == 0 {
			break
		}
		for _, entry := range payload {
			installations = append(installations, Installation{
				ID: entry.ID, AppID: entry.AppID, AppSlug: entry.AppSlug, Permissions: entry.Permissions.read,
				Granted: entry.Permissions.granted(), AccountLogin: entry.Account.Login,
			})
		}
		if len(installations) > maxInstallations {
			return nil, fmt.Errorf("list installations: the App has more than %d installations", maxInstallations)
		}
		if len(payload) < installationsPerPage {
			break
		}
	}
	for _, installation := range installations {
		c.grants.remember(installation.ID, installation.Granted)
	}
	return installations, nil
}

// AppIdentity is the App's numeric id and its slug as GitHub's GET /app answers them to the App's
// JWT. The configuration's own id and slug can be absent (the JWT names the App by its client ID
// alone, and an end-to-end App has neither), and GitHub's answer is the one each of them is a
// copy of.
func (c *Client) AppIdentity(ctx context.Context) (id int64, slug string, err error) {
	if c == nil {
		return 0, "", ErrNoAppKey
	}
	jwt, err := c.appJWT()
	if err != nil {
		return 0, "", err
	}
	target := c.base + "/app"
	body, status, header, err := c.do(ctx, c.appScope, http.MethodGet, target, "Bearer "+jwt)
	if err != nil {
		return 0, "", err
	}
	if err := checkResponseAt(status, header, body, c.limitNow()); err != nil {
		return 0, "", fmt.Errorf("GET %s: %w", target, err)
	}
	var payload struct {
		ID   int64  `json:"id"`
		Slug string `json:"slug"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return 0, "", fmt.Errorf("decode the App: %w", ShownErr(err))
	}
	if payload.ID <= 0 || payload.Slug == "" {
		return 0, "", fmt.Errorf("GET %s answered no App id or slug", target)
	}
	return payload.ID, payload.Slug, nil
}

// RepositoryToken returns an installation token of the installation covering owner/repo. The
// installation a repository resolves to is remembered for installationsCacheTTL; a token that
// cannot be minted for it forgets it at once, so an App moved between installations is looked up
// again within the TTL, or sooner when the old installation is gone.
func (c *Client) RepositoryToken(ctx context.Context, owner, repo string) (string, error) {
	token, _, err := c.RepositoryTokenWithStatuses(ctx, owner, repo)
	return token, err
}

// RepositoryTokenWithStatuses is RepositoryToken with whether that token holds Commit statuses
// at read. Both answers come from the one cache entry: the permissions GitHub named for that
// token are decoded and kept beside it, so a token is never paired with another mint's grant.
//
// The installation's permissions are remembered separately and can change while a token lives.
// The token's own permissions decide whether CI reconcile reads commit statuses. A grant taken
// away while a token lives can still cause a refused status read, costing the head its statuses
// alone.
func (c *Client) RepositoryTokenWithStatuses(ctx context.Context, owner, repo string) (string, bool, error) {
	if c == nil {
		return "", false, ErrNoAppKey
	}
	name := owner + "/" + repo
	installationID, err := c.installationID(ctx, owner, repo)
	if err != nil {
		return "", false, err
	}
	minted, err := c.token(ctx, installationID)
	if err != nil {
		c.repositories.forget(name)
		return "", false, err
	}
	return minted.token, minted.permissions.Statuses == "read", nil
}

// installationRepositoriesPerPage is GitHub's own page size for GET /installation/repositories.
const installationRepositoriesPerPage = 100

// maxInstallationRepositories bounds ListInstallationRepositoriesByID the same way
// delivery.maxDeliveryWindow/maxRunsPerWindow/maxPullRequestsPerWindow bound their own queries:
// an installation covering a very large org should fail loudly past this rather than build an
// ever-growing, unbounded `repo:` qualifier list on every 5-minute reconcile pass.
const maxInstallationRepositories = 2000

// ListInstallationRepositoriesByID lists every repository ("owner/name") installation installs
// -- GET /installation/repositories (an installation-token endpoint, paginated), under a token
// minted directly by id (ListInstallations already resolved the id; there is no representative
// owner/repo to mint one through RepositoryToken's own owner/repo-keyed cache). LEGION-567's
// merged-PR search needs this to scope its query to exactly each installation's own repositories:
// an unqualified GitHub search query is NOT scoped by the authenticating token for
// public-repository content -- it searches all of public GitHub (confirmed live against a real
// installation token) -- so the caller must supply an explicit repo: qualifier per repository
// instead of relying on the token alone. Cached for installationsCacheTTL per installation id,
// for the same reason ListInstallations caches its own answer: round 4's reconcile pass refetched
// every installation's full repository list on every pass, multiplying the across-installation
// search's own cost by the installation count for data that changes on human timescales, not
// every five minutes.
func (c *Client) ListInstallationRepositoriesByID(ctx context.Context, installationID int64) ([]string, error) {
	return c.installationRepos.get(ctx, installationID, installationRepositoriesCalls, func(ctx context.Context) ([]string, error) {
		token, err := c.Token(ctx, installationID)
		if err != nil {
			return nil, fmt.Errorf("mint token for installation %d: %w", installationID, err)
		}
		return listInstallationRepositories(ctx, c, token)
	})
}

func listInstallationRepositories(ctx context.Context, c *Client, token string) ([]string, error) {
	var names []string
	for page := 1; ; page++ {
		path := fmt.Sprintf("/installation/repositories?per_page=%d&page=%d", installationRepositoriesPerPage, page)
		body, status, header, err := c.Read(ctx, token, path)
		if err != nil {
			return nil, fmt.Errorf("list installation repositories (page %d): %w", page, err)
		}
		if err := checkResponseAt(status, header, body, c.limitNow()); err != nil {
			return nil, fmt.Errorf("list installation repositories (page %d): %w", page, err)
		}
		var payload struct {
			Repositories []struct {
				FullName string `json:"full_name"`
			} `json:"repositories"`
		}
		if err := json.Unmarshal(body, &payload); err != nil {
			return nil, fmt.Errorf("decode installation repositories (page %d): %w", page, ShownErr(err))
		}
		if len(payload.Repositories) == 0 {
			break
		}
		for _, repository := range payload.Repositories {
			names = append(names, repository.FullName)
		}
		if len(names) > maxInstallationRepositories {
			return nil, fmt.Errorf("list installation repositories: installation covers more than %d repositories", maxInstallationRepositories)
		}
		if len(payload.Repositories) < installationRepositoriesPerPage {
			break
		}
	}
	return names, nil
}

// Read performs GET path (an API path with its query, under the API origin) with an
// installation token, returning GitHub's complete answer when it fits within the response limit.
func (c *Client) Read(ctx context.Context, token, path string) ([]byte, int, http.Header, error) {
	return c.ReadWithin(ctx, token, path, responseLimit)
}

// ReadWithin is Read with the caller's own body limit, for a caller that keeps only part of a
// large answer; a body past limit is a *ResponseTooLargeError.
func (c *Client) ReadWithin(ctx context.Context, token, path string, limit int64) ([]byte, int, http.Header, error) {
	return c.ReadConditionalWithin(ctx, token, path, "", limit)
}

// ReadConditionalWithin is ReadWithin with the ETag a caller remembered from this URL's last
// answer: it sends If-None-Match, so GitHub answers 304 Not Modified when nothing changed, which
// costs none of the rate limit. A 304 is a status the caller reads, with an empty body, never an
// error. An empty etag sends no If-None-Match header, which is an unconditional read.
func (c *Client) ReadConditionalWithin(ctx context.Context, token, path, etag string, limit int64) ([]byte, int, http.Header, error) {
	if c == nil {
		return nil, 0, nil, ErrNoAppKey
	}
	return c.request(ctx, c.TokenScope(token), http.MethodGet, c.base+path, "Bearer "+token, mediaTypeJSON, etag, nil, limit)
}

// GraphQL posts query/variables to the API origin's /graphql endpoint with an installation token,
// returning GitHub's complete JSON response body (an `{data, errors}` envelope the caller
// decodes) when it fits within the response limit. Some GitHub Apps' installation tokens can read
// a repository's REST endpoints but are refused by the REST `/search/issues` endpoint for a
// private repository ("cannot be searched... do not have permission") -- GraphQL's `search`
// connection does not share that restriction, which is why delivery/github_prs.go's merged-PR
// search uses this instead of REST search.
//
// It is held by three of the shared rate limits. The token's own installation scope holds it as
// it holds every REST call made with that token (send); the installation's GraphQL scope
// (GraphQLInstallationScope) holds it as that installation's GraphQL budget, and GraphQLScope as
// the App's, which holds a limit no installation names: a query sent while any of them is in
// force is not sent at all and answers a held *RateLimitError, and an answer GraphQLRateLimit
// reads as a GraphQL limit -- which request's own REST detection cannot see, since GitHub answers
// one with HTTP 200 as readily as with 403 -- is recorded and returned as that error rather than
// as an answer. The caller therefore never has to tell a rate-limited 200 from a good one.
//
// Which scope that limit is recorded under is which of GitHub's two limits it is, and whose token
// met it (recordGraphQLLimit), so the query calls send itself rather than request, whose REST
// detection would record both of them under the installation's scope.
//
// A held limit and a limit read in an answer are noted on the attempt ctx carries (githubreads),
// here and not by send, which notes no limit GitHub answers: GitHub answers a spent GraphQL
// budget with 200, which no reading of the status alone can see. The limit GraphQLRateLimit reads
// is noted once recordGraphQLLimit has recorded it, so the cause carries the wait every process
// now holds. A limit read in a 200 is worded in GitHub's own words, never its body, which is
// the query's answer (answeredLimit, graphQLLimitWording): the envelope's entries that name the
// limit, or, for the answer that spends the last point, which carries its data and no error, the
// headers that name the limit. That data can be a private repository's, and GET /healthz serves
// the cause to whoever reaches it, with no credential, so neither the note nor the error the
// caller is given carries it, however a loop wraps and notes that error. The caller is given the
// answer's body as the first result beside the error, and reads the data there if at all.
// A client without Limits reads the answer as request reads a REST call's, and notes the limit
// RateLimit reads, which is only ever a 403 or a 429: GitHub's refusal, which carries no data.
func (c *Client) GraphQL(ctx context.Context, token string, query string, variables map[string]any) ([]byte, int, http.Header, error) {
	if c == nil {
		return nil, 0, nil, ErrNoAppKey
	}
	payload, err := json.Marshal(map[string]any{"query": query, "variables": variables})
	if err != nil {
		return nil, 0, nil, fmt.Errorf("encode GraphQL request: %w", err)
	}
	installation := c.TokenScope(token)
	graphQL := graphQLScope(installation)
	if c.limits != nil {
		for _, scope := range slices.Compact([]string{GraphQLScope, graphQL}) {
			wait, recorded, err := c.limitWait(ctx, scope)
			switch {
			case err != nil:
				slog.Warn("dispatch githubapp: the shared GitHub GraphQL rate limit was not read; the query is sent", "scope", scope, "error", err)
			case wait > 0:
				held := &RateLimitError{Wait: wait, Scope: scope, Held: true, Recorded: recorded}
				noteFailure(ctx, held)
				return nil, 0, nil, held
			}
		}
	}
	target := c.base + "/graphql"
	body, status, header, err := c.send(ctx, c.http, installation, http.MethodPost, target, "Bearer "+token, mediaTypeJSON, "", bytes.NewReader(payload), responseLimit)
	if err != nil {
		return body, status, header, err
	}
	if c.limits == nil {
		if limited := rateLimitAt(status, header, body, c.limitNow()); limited != nil {
			noteFailure(ctx, limitNoted(http.MethodPost, target, limited))
		}
		return body, status, header, nil
	}
	limited, secondary := graphQLRateLimitAt(status, header, body, c.limitNow())
	if limited == nil {
		return body, status, header, nil
	}
	c.recordGraphQLLimit(ctx, installation, limited, secondary)
	// Noted once recorded, so the cause carries the wait every process now holds, which a strike
	// can make longer than GitHub's own.
	noteFailure(ctx, limitNoted(http.MethodPost, target, limited))
	return body, status, header, limited
}

// recordGraphQLLimit records the limit a query met under the scope GitHub budgets it against,
// and names that scope on the error the caller is given: installation is the scope of the query's
// token, InstallationScope's, or "" for a token this client did not mint, which names no
// installation (TokenScope), and graphQLScope maps it to the query's GraphQL scope.
//
// A primary limit is the installation's GraphQL points spent, which GitHub budgets apart from
// the REST calls made with the same token and apart from every other installation of the App: it
// goes under the token's GraphQL scope, where it stops every process's queries with that
// installation's tokens and leaves its REST reads and every other installation's queries going.
// GitHub documents the GraphQL API's primary limit per installation, "5,000 points per hour per
// installation" and up to 12,500, or 10,000 on a GitHub Enterprise Cloud organization
// (https://docs.github.com/en/graphql/overview/rate-limits-and-query-limits-for-the-graphql-api#primary-rate-limit),
// as it documents the REST API's primary limit of an installation token per installation
// (https://docs.github.com/en/rest/using-the-rest-api/rate-limits-for-the-rest-api#primary-rate-limit-for-github-app-installations).
// Dispatch's own rate reading agrees (its github_rate_reading lines): three installations of one
// App answered GraphQL limits of 10,000, 11,850 and 12,500 in one pass, each with a reset of its
// own. A limit met with a token that names no installation holds the App's scope, GraphQLScope:
// all this client knows to hold.
//
// A secondary limit -- too many points a minute, too many requests at once -- is shared between
// REST and GraphQL for the installation whose token met it, so it goes under that installation's
// scope, where it holds that installation's REST reads too; the pass's own queries are held by
// it as well, since every query reads the token's scope before it is sent. It is recorded with
// Strike rather than Record because GitHub asks a client that keeps meeting one to back off
// further each time. Met with a token that names no installation, it too falls back to
// GraphQLScope: holding the App's queries is less than GitHub asks for, and it is all this client
// knows to hold.
func (c *Client) recordGraphQLLimit(ctx context.Context, installation string, limited *RateLimitError, secondary bool) {
	record, cancel := c.limitRecordContext(ctx)
	defer cancel()
	if secondary && installation != "" {
		limited.Scope = installation
		struck, err := c.limits.Strike(record, installation, limited.Wait)
		if err != nil {
			slog.Error("dispatch githubapp: GitHub's secondary rate limit was not recorded; other processes may ask GitHub inside it", "scope", installation, "wait", limited.Wait, "error", err)
			return
		}
		// The caller waits out the limit every process now reads, which the strike's own
		// doubling can make longer than the wait GitHub asked for.
		limited.Wait = max(limited.Wait, struck.Wait)
		return
	}
	graphQL := graphQLScope(installation)
	limited.Scope = graphQL
	if err := c.limits.Record(record, graphQL, limited.Wait); err != nil {
		slog.Error("dispatch githubapp: GitHub's GraphQL rate limit was not recorded; other processes may query inside it", "scope", graphQL, "wait", limited.Wait, "error", err)
	}
}

// installationGrant reuses a grant read less than installationsCacheTTL ago by a repository,
// list or ID lookup. Only a cold cache asks GitHub for the installation's grant by ID. The mint
// supplies its JWT so a cold lookup and the mint share one signature.
func (c *Client) installationGrant(ctx context.Context, id int64, jwt string) (map[string]string, error) {
	return c.grants.get(ctx, id, installationLookupCalls, func(ctx context.Context) (map[string]string, error) {
		target := c.base + "/app/installations/" + strconv.FormatInt(id, 10)
		body, status, header, err := c.do(ctx, c.appScope, http.MethodGet, target, "Bearer "+jwt)
		if err != nil {
			return nil, err
		}
		if err := checkResponseAt(status, header, body, c.limitNow()); err != nil {
			return nil, fmt.Errorf("GET %s: %w", ShownBody(target), err)
		}
		var payload installationPayload
		if err := json.Unmarshal(body, &payload); err != nil {
			return nil, fmt.Errorf("decode installation grant: %w", ShownErr(err))
		}
		return payload.Permissions.granted(), nil
	})
}

// Token returns an installation access token, minting one only when the
// cached token is within tokenExpirySlack of GitHub's expiry.
func (c *Client) Token(ctx context.Context, installationID int64) (string, error) {
	minted, err := c.token(ctx, installationID)
	return minted.token, err
}

// token is Token with the permissions GitHub's access_tokens answer named for the token, which
// are kept in the one cache entry beside the token they came with.
// It requests only readPermissions that the installation grants and refuses a wider answer
// before handing out, caching or registering the token. Without a body, or with no permission in
// it, GitHub grants the whole installation permission set, so a grant that leaves none of
// readPermissions mints nothing. A mint GitHub refuses forgets the installation's grant, as
// RepositoryToken forgets the repository's installation, so the next mint reads it again.
func (c *Client) token(ctx context.Context, installationID int64) (cachedToken, error) {
	if c == nil {
		return cachedToken{}, ErrNoAppKey
	}
	c.mu.Lock()
	cached, ok := c.tokens[installationID]
	c.mu.Unlock()
	if ok && c.now().Before(cached.expires.Add(-tokenExpirySlack)) {
		return cached, nil
	}
	jwt, err := c.appJWT()
	if err != nil {
		return cachedToken{}, err
	}
	installationGranted, err := c.installationGrant(ctx, installationID, jwt)
	if err != nil {
		return cachedToken{}, err
	}
	asked := make(map[string]string, len(readPermissions))
	for permission := range readPermissions {
		if access := installationGranted[permission]; access == "read" || access == "write" {
			asked[permission] = "read"
		}
	}
	if len(asked) == 0 {
		return cachedToken{}, fmt.Errorf("installation %d grants none of the reads Dispatch asks for (%s), so no token is minted: GitHub answers a mint that names no permission with every permission the installation holds", installationID, strings.Join(slices.Sorted(maps.Keys(readPermissions)), ", "))
	}
	encoded, err := json.Marshal(struct {
		Permissions map[string]string `json:"permissions"`
	}{asked})
	if err != nil {
		return cachedToken{}, fmt.Errorf("encode installation token permissions: %w", err)
	}
	target := c.base + "/app/installations/" + strconv.FormatInt(installationID, 10) + "/access_tokens"
	body, status, header, err := c.request(ctx, c.appScope, http.MethodPost, target, "Bearer "+jwt, mediaTypeJSON, "", bytes.NewReader(encoded), responseLimit)
	if err != nil {
		return cachedToken{}, err
	}
	if limited := rateLimitAt(status, header, body, c.limitNow()); limited != nil {
		return cachedToken{}, limited
	}
	if status != http.StatusCreated {
		c.grants.forget(installationID)
		return cachedToken{}, fmt.Errorf("POST %s: %s", ShownBody(target), StatusText(status, body))
	}
	var payload struct {
		Token       string          `json:"token"`
		ExpiresAt   time.Time       `json:"expires_at"`
		Permissions json.RawMessage `json:"permissions"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return cachedToken{}, fmt.Errorf("decode installation token: %w", ShownErr(err))
	}
	var granted map[string]string
	var permissions auth.AppPerms
	if len(payload.Permissions) > 0 {
		if err := json.Unmarshal(payload.Permissions, &granted); err != nil {
			return cachedToken{}, fmt.Errorf("decode installation token permissions: %w", ShownErr(err))
		}
		if err := json.Unmarshal(payload.Permissions, &permissions); err != nil {
			return cachedToken{}, fmt.Errorf("decode installation token permissions: %w", ShownErr(err))
		}
	}
	if past := pastReads(granted, asked); past != "" {
		return cachedToken{}, fmt.Errorf("POST %s: GitHub answered a token wider than the reads asked for: it holds %s", ShownBody(target), past)
	}
	fresh := cachedToken{token: payload.Token, expires: payload.ExpiresAt, permissions: permissions}
	c.mu.Lock()
	c.rememberTokenLocked(payload.Token, installationID, payload.ExpiresAt)
	c.tokens[installationID] = fresh
	c.mu.Unlock()
	return fresh, nil
}

// rememberTokenLocked registers a token before its first use so observers and the rate
// counter can attribute that call. The caller holds c.mu.
func (c *Client) rememberTokenLocked(token string, installationID int64, expires time.Time) {
	if c.rate != nil {
		c.rate.Register(token, strconv.FormatInt(installationID, 10))
	}
	now := c.now()
	for remembered, minted := range c.installationOf {
		if !now.Before(minted.expires) {
			delete(c.installationOf, remembered)
		}
	}
	c.installationOf[token] = mintedToken{installation: installationID, expires: expires}
}

// githubPermissionName bounds the permission names that can appear in a refusal.
var githubPermissionName = regexp.MustCompile(`^[a-z_]{1,64}$`)

// pastReads names the alphabetically first permission beyond this mint's request. An access of
// none holds nothing. Only permission-shaped names and GitHub access words enter the error: a
// bad answer could otherwise put a credential into a refusal served by the health endpoint.
func pastReads(permissions, asked map[string]string) string {
	var past string
	found := false
	for permission, access := range permissions {
		if access == "none" || access == "read" && asked[permission] == "read" {
			continue
		}
		if !found || permission < past {
			past, found = permission, true
		}
	}
	if !found {
		return ""
	}
	if !githubPermissionName.MatchString(past) {
		return "a permission whose name GitHub does not give"
	}
	switch access := permissions[past]; access {
	case "read", "write", "admin":
		return past + ": " + access
	default:
		return past + " at an access GitHub does not give"
	}
}

// CheckSource proves end to end that the App can read owner/repo: the
// installation exists with Contents: read, a token mints, and the repository
// resolves under that token. Failures a human can fix are the typed errors
// above; anything else is an upstream failure.
func (c *Client) CheckSource(ctx context.Context, owner, repo string) (Source, error) {
	if c == nil {
		return Source{}, ErrNoAppKey
	}
	installation, err := c.Installation(ctx, owner, repo)
	if err != nil {
		return Source{}, err
	}
	token, err := c.Token(ctx, installation.ID)
	if err != nil {
		return Source{}, err
	}
	target := c.base + "/repos/" + url.PathEscape(owner) + "/" + url.PathEscape(repo)
	body, status, _, err := c.do(ctx, InstallationScope(installation.ID), http.MethodGet, target, "Bearer "+token)
	if err != nil {
		return Source{}, err
	}
	if status == http.StatusNotFound {
		return Source{}, fmt.Errorf("%w: its token cannot read %s/%s", ErrNoInstallation, owner, repo)
	}
	if status != http.StatusOK {
		return Source{}, fmt.Errorf("GET %s: %s", ShownBody(target), StatusText(status, body))
	}
	return Source{InstallationID: installation.ID, AppSlug: installation.AppSlug}, nil
}

// TokenScope is the shared rate-limit scope of a call made with token: its installation's when
// this client minted the token, until the next mint after its expiry forgets it, and empty
// otherwise, since nothing then says whose it is.
func (c *Client) TokenScope(token string) string {
	if minted, ok := c.mintedToken(token); ok {
		return InstallationScope(minted.installation)
	}
	return ""
}

func (c *Client) mintedToken(token string) (mintedToken, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	minted, ok := c.installationOf[token]
	return minted, ok
}

// RateBucket validates a reading against this process's established counter window.
// A client without a Counter returns the reading unchanged.
func (c *Client) RateBucket(installationID int64, resource string, bucket githubrate.Bucket) (githubrate.Bucket, error) {
	if c == nil || c.rate == nil {
		return bucket, nil
	}
	return c.rate.Observe(strconv.FormatInt(installationID, 10), resource, bucket)
}

// OwnCalls is installation id's own calls on each of its two counters, REST core and GraphQL, by
// caller kind, since each counter's last reset (githubrate.Counter.Own): the calls of every
// client that counts on this client's Counter, which in Dispatch is the whole process's. Both are
// empty, never nil, for a client built without one (WithRateCounter).
func (c *Client) OwnCalls(installationID int64) (core, graphql map[string]int) {
	if c == nil || c.rate == nil {
		return map[string]int{}, map[string]int{}
	}
	return c.rate.Own(strconv.FormatInt(installationID, 10))
}

// SecondaryUntil is the end of the latest secondary limit GitHub answered one of installation
// id's tokens with, as the client's Counter noted it from GitHub's answer
// (githubrate.Counter.SecondaryUntil), and the zero time when none was or the client has no
// Counter. The Counter is the process's, so the limits every client of the process that counts
// through it met are here, and another process's are not.
func (c *Client) SecondaryUntil(installationID int64) time.Time {
	if c == nil || c.rate == nil {
		return time.Time{}
	}
	return c.rate.SecondaryUntil(strconv.FormatInt(installationID, 10))
}

func (c *Client) do(ctx context.Context, scope, method, target, authorization string) ([]byte, int, http.Header, error) {
	return c.doLimited(ctx, scope, method, target, authorization, responseLimit)
}

func (c *Client) doLimited(ctx context.Context, scope, method, target, authorization string, limit int64) ([]byte, int, http.Header, error) {
	return c.request(ctx, scope, method, target, authorization, mediaTypeJSON, "", nil, limit)
}

// request performs one API call under scope asking for the accept media type and returns its
// complete body when it fits within limit, status and headers. Token mints and repository writes,
// including check-run creates and updates, can carry a body. GraphQL sends its query through
// send directly. A non-empty
// ifNoneMatch sends that ETag as If-None-Match, so GitHub answers 304 Not Modified when its
// answer has not changed and charges no rate limit; an empty one sends no such header.
//
// It is send with GitHub's own REST limit read, once (keepAnsweredLimit), through the client's
// http (requestVia). Every REST call of this package goes through here but ReadPastHold's, which
// keeps the limit its answer names the same way, and ArtifactZip's, which goes through requestVia
// with oneTrip. GraphQL calls send itself and reads, notes and records the limit in its answer
// itself, which is another detection and another scope (recordGraphQLLimit).
func (c *Client) request(ctx context.Context, scope, method, target, authorization, accept, ifNoneMatch string, body io.Reader, limit int64) ([]byte, int, http.Header, error) {
	return c.requestVia(ctx, c.http, scope, method, target, authorization, accept, ifNoneMatch, body, limit)
}

// requestVia is request through via, what send sends the call through: send, then
// keepAnsweredLimit on an answer it read. request's via is the client's http and ArtifactZip's
// oneTrip.
func (c *Client) requestVia(ctx context.Context, via doer, scope, method, target, authorization, accept, ifNoneMatch string, body io.Reader, limit int64) ([]byte, int, http.Header, error) {
	responseBody, status, header, err := c.send(ctx, via, scope, method, target, authorization, accept, ifNoneMatch, body, limit)
	if err != nil {
		return responseBody, status, header, err
	}
	c.keepAnsweredLimit(ctx, scope, method, target, status, header, responseBody)
	return responseBody, status, header, nil
}

// keepAnsweredLimit reads GitHub's answer to a REST call, method to target, for a limit, its wait
// read against the client's clock (limitNow): one RateLimit reads in it is noted on the attempt ctx
// carries (githubreads), whatever the client and the scope, and recorded under scope with GitHub's
// own wait where the client has Limits and scope is named, so no process sends GitHub anything
// under that scope before the wait ends.
func (c *Client) keepAnsweredLimit(ctx context.Context, scope, method, target string, status int, header http.Header, body []byte) {
	limited := rateLimitAt(status, header, body, c.limitNow())
	if limited == nil {
		return
	}
	noteFailure(ctx, limitNoted(method, target, limited))
	if c.limits != nil && scope != "" {
		// Recorded past the caller's own end: see limitRecordContext.
		record, cancel := c.limitRecordContext(ctx)
		err := c.limits.Record(record, scope, limited.Wait)
		cancel()
		if err != nil {
			slog.Error("dispatch githubapp: GitHub's rate limit was not recorded; other processes may ask GitHub inside it", "scope", scope, "wait", limited.Wait, "error", err)
		}
	}
}

// ReadPastHold is Read for the rate reading (githubrate): GET path with an installation token,
// sent whatever limit the shared ledger holds the token's installation to. The reading reads an
// installation's counter, and GitHub names the counter in every answer it gives, a refusal at the
// limit among them, so a hold would keep the reading from the hour it is most needed for: one in
// which the installation spent its budget, whose reading before the reset would otherwise be an
// error with no count. GitHub asks that a client send nothing while limited, and this read does
// send past a primary limit: one core request of a held installation a pass (two at its first pass
// and after a 404, when its repository is listed again), and a pass every ten minutes and before
// each counter reset of every installation, so about 6 + 2N core requests of a held installation
// an hour from each process reading, N being the App's installations. The reading sends nothing
// while a secondary limit holds the installation (SecondaryUntil), since GitHub may ban an
// integration that goes on through one. A limit GitHub answers it with is noted and recorded under
// the installation's scope as Read's is (keepAnsweredLimit), so every other read of the
// installation holds, and a refused answer is the caller's, with its status and its headers, never
// an error.
func (c *Client) ReadPastHold(ctx context.Context, token, path string) ([]byte, int, http.Header, error) {
	if c == nil {
		return nil, 0, nil, ErrNoAppKey
	}
	target := c.base + path
	// A concurrent mint can prune this token after its expiry while the request is in flight.
	// Keep the installation that sent it, so a late refusal still holds the right scope.
	scope := c.TokenScope(token)
	// No scope, so send obeys no shared limit; the limit the answer names is kept under the
	// token's own scope below.
	body, status, header, err := c.send(ctx, c.http, "", http.MethodGet, target, "Bearer "+token, mediaTypeJSON, "", nil, responseLimit)
	if err != nil {
		return body, status, header, err
	}
	c.keepAnsweredLimit(ctx, scope, http.MethodGet, target, status, header, body)
	return body, status, header, nil
}

// RequestAnswer is one GitHub HTTP attempt. Answer is the HTTP status, or zero if the transport
// returned no response. Installation is the installation ID, or zero if unknown. AppID is the
// numeric ID of the App whose client sent the attempt, as its configuration names it (zero where it
// names none), and Rate is what the answer's rate-limit headers said, every one absent for an
// attempt with no answer. Every field is a fixed scalar: no header, query or body text.
type RequestAnswer struct {
	Method, PathTemplate string
	Installation         int64
	Answer               int
	AppID                int64
	Rate                 RateHeaders
}

// RateHeaders is what GitHub's X-RateLimit-* headers said of one answer: the budget it was charged
// to (Resource, such as core), that budget's size (Limit), what it had left and had used, and when
// it resets (Reset, in epoch seconds). Each Has field says its header was there and read. A header
// that is absent, or that holds no count (for Resource, no budget's name), leaves its field zero
// and its Has field false, so an answer that named no remaining count never reads as one with none
// left.
type RateHeaders struct {
	Resource                                               string
	Limit, Remaining, Used, Reset                          int64
	HasResource, HasLimit, HasRemaining, HasUsed, HasReset bool
}

// rateResourceName is the shape of a budget's name GitHub's X-RateLimit-Resource carries (core,
// graphql, search, integration_manifest): the one header text a RequestAnswer keeps.
var rateResourceName = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)

// rateHeadersOf reads the X-RateLimit-* headers of header.
func rateHeadersOf(header http.Header) RateHeaders {
	var rate RateHeaders
	if resource := header.Get("X-RateLimit-Resource"); rateResourceName.MatchString(resource) {
		rate.Resource, rate.HasResource = resource, true
	}
	rate.Limit, rate.HasLimit = rateCount(header, "X-RateLimit-Limit")
	rate.Remaining, rate.HasRemaining = rateCount(header, "X-RateLimit-Remaining")
	rate.Used, rate.HasUsed = rateCount(header, "X-RateLimit-Used")
	rate.Reset, rate.HasReset = rateCount(header, "X-RateLimit-Reset")
	return rate
}

// rateCount is the non-negative whole number header's name carries, and whether it carries one.
func rateCount(header http.Header, name string) (int64, bool) {
	value, err := strconv.ParseInt(strings.TrimSpace(header.Get(name)), 10, 64)
	if err != nil || value < 0 {
		return 0, false
	}
	return value, true
}

type requestObserverKey struct{}

// WithRequestObserver reports each HTTP attempt made on ctx, including retries, redirects,
// App installation lookups and token mints. No callback runs for a request held before sending.
// The callback can run on a shared cache fetch's goroutine.
func WithRequestObserver(ctx context.Context, observe func(RequestAnswer)) context.Context {
	return context.WithValue(ctx, requestObserverKey{}, observe)
}

type requestObserverTransport struct {
	client *Client
	base   http.RoundTripper
	prefix string
}

func (t requestObserverTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	observe, _ := req.Context().Value(requestObserverKey{}).(func(RequestAnswer))
	if observe == nil {
		return t.base.RoundTrip(req)
	}
	route := strings.TrimPrefix(req.URL.EscapedPath(), t.prefix)
	template, installation := requestEndpoint(route)
	if installation == 0 {
		// Resolve before sending: a later mint can prune the token while this request runs.
		token := strings.TrimPrefix(req.Header.Get("Authorization"), "Bearer ")
		minted, _ := t.client.mintedToken(token)
		installation = minted.installation
	}
	response, err := t.base.RoundTrip(req)
	answer := RequestAnswer{Method: req.Method, PathTemplate: template, Installation: installation, AppID: t.client.app.ID}
	if response != nil {
		answer.Answer = response.StatusCode
		answer.Rate = rateHeadersOf(response.Header)
	}
	observe(answer)
	return response, err
}

// requestEndpoint recognizes the merge window's and the merge-group cancel's routes by their fixed
// segments. No object names or query strings enter the template. A new or redirected route still
// counts, without logging arbitrary path text. For an App-authenticated route by installation ID,
// the path supplies it.
func requestEndpoint(route string) (template string, installation int64) {
	switch route {
	case "/app", "/graphql", "/app/installations", "/installation/repositories":
		return route, 0
	}
	if rest, ok := strings.CutPrefix(route, "/app/installations/"); ok {
		id, suffix, _ := strings.Cut(rest, "/")
		if n, err := strconv.ParseInt(id, 10, 64); err == nil && n > 0 {
			switch suffix {
			case "access_tokens":
				return "/app/installations/{installation}/access_tokens", n
			case "":
				return "/app/installations/{installation}", n
			}
		}
	}
	if rest, ok := strings.CutPrefix(route, "/repos/"); ok {
		const repo = "/repos/{owner}/{repo}"
		_, rest, _ = strings.Cut(rest, "/")
		_, rest, _ = strings.Cut(rest, "/")
		switch {
		case rest == "":
			return repo, 0
		case rest == "check-runs":
			return repo + "/check-runs", 0
		case strings.HasPrefix(rest, "check-runs/"):
			_, suffix, _ := strings.Cut(strings.TrimPrefix(rest, "check-runs/"), "/")
			if suffix == "" {
				return repo + "/check-runs/{id}", 0
			}
		case strings.HasPrefix(rest, "commits/"):
			_, suffix, _ := strings.Cut(strings.TrimPrefix(rest, "commits/"), "/")
			if suffix == "check-runs" {
				return repo + "/commits/{ref}/check-runs", 0
			}
		case rest == "installation":
			return repo + "/installation", 0
		case strings.HasPrefix(rest, "rules/branches/"):
			return repo + "/rules/branches/{branch}", 0
		case strings.HasPrefix(rest, "pulls/"):
			_, suffix, _ := strings.Cut(strings.TrimPrefix(rest, "pulls/"), "/")
			switch suffix {
			case "commits":
				return repo + "/pulls/{number}/commits", 0
			case "":
				return repo + "/pulls/{number}", 0
			}
		case strings.HasPrefix(rest, "actions/workflows/"):
			workflow, suffix, _ := strings.Cut(strings.TrimPrefix(rest, "actions/workflows/"), "/")
			if workflow != "" && suffix == "runs" {
				return repo + "/actions/workflows/{workflow}/runs", 0
			}
		case strings.HasPrefix(rest, "actions/runs/"):
			id, suffix, _ := strings.Cut(strings.TrimPrefix(rest, "actions/runs/"), "/")
			switch {
			case id == "":
			case suffix == "":
				return repo + "/actions/runs/{id}", 0
			case suffix == "force-cancel":
				return repo + "/actions/runs/{id}/force-cancel", 0
			}
		case strings.HasPrefix(rest, "git/ref/heads/") && rest != "git/ref/heads/":
			return repo + "/git/ref/heads/{branch}", 0
		case strings.HasPrefix(rest, "compare/") && rest != "compare/":
			return repo + "/compare/{range}", 0
		}
	}
	return "/{other}", 0
}

// send is the one function that sends anything to GitHub, so it is where the shared limit on
// scope is obeyed: while a limit is in force on it nothing is sent and a held *RateLimitError is
// returned. A limit that cannot be read (the database failing, or not answering within
// LimitRecordTimeout: limitWait) is logged and the request goes ahead, as
// embedqueue.reserveTokens goes ahead: GitHub still answers each process's own requests with the
// limit. An empty scope, or a client without Limits, is no shared limit, which is how
// ReadPastHold is sent past it.
//
// What GitHub's own answer says about a limit is the caller's to read, note and record, since
// REST and GraphQL read an answer differently and budget it under different scopes: request
// does it for a REST call and GraphQL for a query.
//
// It is also where the attempt ctx carries (githubreads) learns of every request a leased pass
// sends: each request is marked sent, and each failure no caller takes as data, but a limit
// GitHub answers, is noted: no answer at all, a body that could not be read or ran past limit, a
// held limit (noted, though nothing was sent), a 5xx and a 401. A context with no attempt changes
// nothing.
//
// via is what the request goes through: the client's http, which follows a redirect as Go does,
// for every read but ArtifactZip's, which sends through oneTrip, one round trip of http's
// transport, and follows GitHub's redirect itself.
//
// Each error send words itself names target as ShownBody shows it. A target holds names Dispatch
// keeps and text GitHub gave (a blob's sha from a tree answer, a next page link), so none of them
// passes the bound in send's errors.
func (c *Client) send(ctx context.Context, via doer, scope, method, target, authorization, accept, ifNoneMatch string, body io.Reader, limit int64) ([]byte, int, http.Header, error) {
	if c.limits != nil && scope != "" {
		wait, recorded, err := c.limitWait(ctx, scope)
		switch {
		case err != nil:
			slog.Warn("dispatch githubapp: the shared GitHub rate limit was not read; the request is sent", "scope", scope, "error", err)
		case wait > 0:
			held := &RateLimitError{Wait: wait, Scope: scope, Held: true, Recorded: recorded}
			noteFailure(ctx, held)
			return nil, 0, nil, held
		}
	}
	bounded, cancel := c.requestDeadline.WithTimeout(clock.Real(), ctx, c.callTimeout())
	defer cancel()
	request, err := http.NewRequestWithContext(bounded, method, target, body)
	if err != nil {
		return nil, 0, nil, fmt.Errorf("build %s %s: %w", method, ShownBody(target), ShownErr(err))
	}
	request.Header.Set("Authorization", authorization)
	request.Header.Set("Accept", accept)
	if ifNoneMatch != "" {
		request.Header.Set("If-None-Match", ifNoneMatch)
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	githubreads.NoteSent(ctx)
	response, err := via.Do(request)
	if err != nil {
		err = fmt.Errorf("%s %s: %w", method, ShownBody(target), ShownErr(err))
		noteFailure(ctx, err)
		return nil, 0, nil, err
	}
	defer response.Body.Close()
	responseBody, err := io.ReadAll(io.LimitReader(response.Body, limit+1))
	if err != nil {
		err = fmt.Errorf("read %s %s response: %w", method, ShownBody(target), ShownErr(err))
		noteFailure(ctx, err)
		return nil, 0, nil, err
	}
	if int64(len(responseBody)) > limit {
		err := fmt.Errorf("%s %s: %w", method, ShownBody(target), &ResponseTooLargeError{Limit: limit})
		noteFailure(ctx, err)
		return nil, 0, nil, err
	}
	// An outage status (httpoutage.Is: a 408 or a 5xx) and a 401 say GitHub could not answer
	// or did not take the App's credentials; its 429 is a limit, noted as one. Every other status, a
	// limit aside, is left to the caller, because the same answer is data at one point and a failure
	// at another (a 404 is a deleted repository to one caller and a wrong workflow path to the
	// next), and only the caller can tell the two apart.
	if status := response.StatusCode; status != http.StatusTooManyRequests && httpoutage.Is(status) || status == http.StatusUnauthorized {
		noteFailure(ctx, &failedAnswer[[]byte]{method: method, target: target, status: status, detail: responseBody})
	}
	return responseBody, response.StatusCode, response.Header, nil
}

// doer is what send sends a request through: an *http.Client, or ArtifactZip's roundTrip.
type doer interface {
	Do(*http.Request) (*http.Response, error)
}

// noteFailure notes err on the attempt ctx carries (githubreads) while ctx, the caller's own
// context, is live. A request its caller's context ended is no failure of GitHub's: the pass's
// own bound or this process's shutdown cut it off. The client's own request timeout is not the
// caller's, so a request it ends is noted.
func noteFailure(ctx context.Context, err error) {
	if ctx.Err() == nil {
		githubreads.NoteFailure(ctx, err)
	}
}

// failedAnswer is an answer send, request or GraphQL notes as a failure, worded as the client's
// own errors are: "<METHOD> <target>: status <n>: <body>" (StatusText) for a 408, a 5xx or a 401,
// and "<METHOD> <target>: rate-limited by GitHub (status <n>), next request in <wait>: <body>" for
// a limit GitHub answered (limitNoted, RateLimitError), each with target as ShownBody shows it, as
// send shows it, and each ending at its head where there is no body (withBody). Its text is made
// only where the note can still become a cause (githubreads.NoteFailure), so a request outside the
// leased passes formats nothing. The target carries no token: every token travels in the
// Authorization header.
//
// Its text carries a body only as StatusText and RateLimitError word one, never at a 2xx status:
// for a 408, a 5xx or a 401 detail, the body send read, kept as the bytes it read, and for a limit
// its Body, or at a 2xx GitHub's wording of the limit (answeredLimit) and never Body. So no
// failedAnswer has a text that carries a 2xx answer's data.
//
// It is not the only note of a limit. A limit github_rate_limits already holds is noted as its own
// held *RateLimitError (send, and GraphQL for each of its two GraphQL scopes), and a loop that a
// limit stops notes words of its own: the CI reconcile's stop.ended, and the redelivery sweep's
// "a GitHub rate limit stopped the webhook redelivery sweep" (Sweeper.sweepAndReport).
type failedAnswer[Detail string | []byte] struct {
	method, target string
	status         int
	detail         Detail
	// limit is the limit GitHub answered, nil for a 5xx or a 401, and never a held one, which is
	// noted as it is.
	limit *RateLimitError
}

func (f *failedAnswer[Detail]) Error() string {
	if f.limit != nil {
		return f.method + " " + ShownBody(f.target) + ": " + f.limit.Error()
	}
	return f.method + " " + ShownBody(f.target) + ": " + StatusText(f.status, f.detail)
}

// limitNoted is the client's note of limited, a limit GitHub answered method's request to target
// with (request, GraphQL), worded by limited's own text: GitHub's refusal, or at a 2xx GitHub's
// wording of the limit and nothing of the answer's data (RateLimitError). It notes no held limit,
// which is noted as its own error (send, GraphQL), and none of the limits a loop words itself
// (failedAnswer).
func limitNoted(method, target string, limited *RateLimitError) *failedAnswer[string] {
	return &failedAnswer[string]{method: method, target: target, limit: limited}
}

// Ref resolves branch to its commit SHA under an installation token
// (`GET /repos/{owner}/{repo}/commits/{branch}`). That read resolves any
// commit-ish, so a SHA, `main~1` or `refs/heads/main` resolves too: Ref answers
// a head, and it does not prove that branch names a branch. A source's save
// proves that with Branch. GitHub answers a value that resolves to nothing with
// 422 and a repository it cannot find or the installation cannot see with 404;
// both are ErrNoBranch. An empty repository answers 409 per GitHub's docs,
// which passes through as a read error.
// It asks for the SHA alone (`Accept: application/vnd.github.sha`), so the
// commit's file list, which GitHub's JSON answer carries, never counts
// against responseLimit. An answer that is not one 40-hex SHA is an error,
// never a SHA: a Dir read at it would answer an empty model.
func (c *Client) Ref(ctx context.Context, token, owner, repo, branch string) (string, error) {
	if c == nil {
		return "", ErrNoAppKey
	}
	target := c.base + "/repos/" + url.PathEscape(owner) + "/" + url.PathEscape(repo) +
		"/commits/" + url.PathEscape(branch)
	body, status, _, err := c.request(ctx, c.TokenScope(token), http.MethodGet, target, "Bearer "+token, mediaTypeSHA, "", nil, responseLimit)
	if err != nil {
		return "", err
	}
	if status == http.StatusNotFound || status == http.StatusUnprocessableEntity {
		return "", fmt.Errorf("%w: %s on %s/%s", ErrNoBranch, branch, owner, repo)
	}
	if status != http.StatusOK {
		return "", fmt.Errorf("GET %s: %s", ShownBody(target), StatusText(status, body))
	}
	sha := strings.TrimSpace(string(body))
	if !commitSHA.MatchString(sha) {
		return "", fmt.Errorf("commit for %s/%s@%s: GitHub answered no commit SHA (%d bytes)", owner, repo, branch, len(body))
	}
	return sha, nil
}

// Branch proves branch is the name of a branch owner/repo has and answers its head commit SHA,
// with one exact read under an installation token (`GET /repos/{owner}/{repo}/git/ref/heads/{branch}`,
// the name path-escaped so a `/` in it travels as %2F). A source's save checks its branch with
// Branch rather than Ref: Ref's `commits/{ref}` resolves any commit-ish, so a SHA, `main~1`,
// `HEAD` or `refs/heads/main` would pass it and be stored as the branch, while the exact read
// answers 404 for every one of them and for a prefix of a branch's name. 404 (no such branch,
// or a repository GitHub cannot find or the installation cannot see), 409 (an empty repository)
// and 422 are ErrNoBranch. A 200 naming another ref, or carrying no 40-hex SHA, is ErrNoBranch
// too: GitHub's exact read never answers one, but the check does not trust that it cannot.
func (c *Client) Branch(ctx context.Context, token, owner, repo, branch string) (string, error) {
	if c == nil {
		return "", ErrNoAppKey
	}
	target := c.base + "/repos/" + url.PathEscape(owner) + "/" + url.PathEscape(repo) +
		"/git/ref/heads/" + url.PathEscape(branch)
	body, status, _, err := c.do(ctx, c.TokenScope(token), http.MethodGet, target, "Bearer "+token)
	if err != nil {
		return "", err
	}
	noBranch := fmt.Errorf("%w: %s on %s/%s", ErrNoBranch, branch, owner, repo)
	switch status {
	case http.StatusOK:
	case http.StatusNotFound, http.StatusConflict, http.StatusUnprocessableEntity:
		return "", noBranch
	default:
		return "", fmt.Errorf("GET %s: %s", ShownBody(target), StatusText(status, body))
	}
	var ref struct {
		Ref    string `json:"ref"`
		Object struct {
			SHA string `json:"sha"`
		} `json:"object"`
	}
	if err := json.Unmarshal(body, &ref); err != nil {
		return "", fmt.Errorf("decode branch %s of %s/%s: %w", branch, owner, repo, ShownErr(err))
	}
	if ref.Ref != "refs/heads/"+branch || !commitSHA.MatchString(ref.Object.SHA) {
		return "", noBranch
	}
	return ref.Object.SHA, nil
}

// Dir is one directory listing at a commit: the directory's own tree object
// id (identical files give an identical SHA, whatever else the commit
// changed) and the files its keep rule accepts.
type Dir struct {
	// SHA is the subtree object id; empty when the directory does not exist
	// at the commit.
	SHA   string
	Files []DirFile
}

// DirFile is one file directly inside the directory that the listing's keep
// rule accepts.
type DirFile struct {
	Name string // file name inside the directory
	Path string // repo-relative path, for error messages
	SHA  string // blob id
	Size int64
}

// Dir lists the files directly inside dir at commit sha that keep accepts with
// one subtree read (`GET /repos/{owner}/{repo}/git/trees/{sha}:{dir}`): only
// the directory's own entries come back, so a large repository elsewhere
// cannot push the response past the read cap. GitHub's 404 for a commit
// without dir is an empty Dir (a valid, empty model). An entry counts when
// keep accepts its name and its kind, read with notes.GitKind from its type
// and mode, the rule notes.ReadSet takes for a directory on disk: notes.IsNote
// for the notes of .dispatch/architecture, which keeps the regular blobs (mode
// 100644 / 100755) named *.md, and specgraph.IsFile for the spec files of
// .dispatch/spec, which keeps those named *.yaml; each skips symlinks
// (120000), submodules, and nested directories. A listing GitHub answers
// truncated is ErrTreeTruncated — it cannot be trusted, so the sync fails
// whole. dir is a plain repo-relative path, no leading slash.
func (c *Client) Dir(ctx context.Context, token, owner, repo, sha, dir string, keep func(name string, kind notes.Kind) bool) (Dir, error) {
	if c == nil {
		return Dir{}, ErrNoAppKey
	}
	dir = strings.Trim(dir, "/")
	target := c.base + "/repos/" + url.PathEscape(owner) + "/" + url.PathEscape(repo) +
		"/git/trees/" + url.PathEscape(sha+":"+dir)
	body, status, _, err := c.do(ctx, c.TokenScope(token), http.MethodGet, target, "Bearer "+token)
	if err != nil {
		return Dir{}, err
	}
	if status == http.StatusNotFound {
		return Dir{}, nil
	}
	if status != http.StatusOK {
		return Dir{}, fmt.Errorf("GET %s: %s", ShownBody(target), StatusText(status, body))
	}
	var tree struct {
		SHA       string `json:"sha"`
		Truncated bool   `json:"truncated"`
		Tree      []struct {
			Path string `json:"path"`
			Mode string `json:"mode"`
			Type string `json:"type"`
			SHA  string `json:"sha"`
			Size int64  `json:"size"`
		} `json:"tree"`
	}
	if err := json.Unmarshal(body, &tree); err != nil {
		return Dir{}, fmt.Errorf("decode tree %s:%s: %w", sha, dir, ShownErr(err))
	}
	if tree.Truncated {
		return Dir{}, fmt.Errorf("%w: %s/%s@%s:%s", ErrTreeTruncated, owner, repo, sha, dir)
	}
	if tree.SHA == "" {
		return Dir{}, fmt.Errorf("tree %s:%s carries no sha", sha, dir)
	}
	listing := Dir{SHA: tree.SHA}
	for _, entry := range tree.Tree {
		if !keep(entry.Path, notes.GitKind(entry.Type, entry.Mode)) {
			continue
		}
		listing.Files = append(listing.Files, DirFile{
			Name: entry.Path, Path: dir + "/" + entry.Path, SHA: entry.SHA, Size: entry.Size,
		})
	}
	return listing, nil
}

// DirFiles reads every file of a Dir listing (one blob read each, base64),
// keyed by file name. The bounds are the notes package's: a listing over
// notes.MaxFiles files or notes.MaxSetSize bytes in sum is
// notes.ErrSetTooLarge (notes.CheckSet), and a file whose listed size exceeds
// notes.MaxFileSize is notes.ErrFileTooLarge (notes.CheckSize), each before
// any blob is fetched, and so is a decoded blob over MaxFileSize; a blob that
// vanished between the listing and the read fails the whole set. A path is
// GitHub's text (Dir), so the errors of notes.CheckSet and notes.CheckSize
// name it as ShownBody shows it.
func (c *Client) DirFiles(ctx context.Context, token, owner, repo string, listing Dir) (map[string][]byte, error) {
	if c == nil {
		return nil, ErrNoAppKey
	}
	var listed int64
	for _, file := range listing.Files {
		listed += file.Size
	}
	if len(listing.Files) > 0 {
		// Every file of a listing is directly in its directory, so the first one's names it.
		if err := notes.CheckSet(ShownBody(path.Dir(listing.Files[0].Path)), len(listing.Files), listed); err != nil {
			return nil, err
		}
	}
	for _, file := range listing.Files {
		if err := notes.CheckSize(ShownBody(file.Path), file.Size); err != nil {
			return nil, err
		}
	}
	repoBase := c.base + "/repos/" + url.PathEscape(owner) + "/" + url.PathEscape(repo)
	files := make(map[string][]byte, len(listing.Files))
	for _, file := range listing.Files {
		content, err := c.blob(ctx, token, repoBase, file.Path, file.SHA)
		if err != nil {
			return nil, err
		}
		files[file.Name] = content
	}
	return files, nil
}

// blob reads the blob sha, the file at path, under token. sha and path come from GitHub's tree
// answer (Dir), so every error blob answers shows sha, path and the target that holds sha as
// ShownBody shows GitHub's text: blob's own errors, send's (which shows its target so), and
// notes.CheckSize's, which blob gives the path as ShownBody shows it.
func (c *Client) blob(ctx context.Context, token, repoBase, path, sha string) ([]byte, error) {
	target := repoBase + "/git/blobs/" + url.PathEscape(sha)
	body, status, _, err := c.doLimited(ctx, c.TokenScope(token), http.MethodGet, target, "Bearer "+token, blobResponseLimit)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("GET %s (%s): %s", ShownBody(target), ShownBody(path), StatusText(status, body))
	}
	var payload struct {
		Content  string `json:"content"`
		Encoding string `json:"encoding"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, fmt.Errorf("decode blob %s (%s): %w", ShownBody(sha), ShownBody(path), ShownErr(err))
	}
	return decodeContent(fmt.Sprintf("blob %s (%s)", ShownBody(sha), ShownBody(path)), path, payload.Encoding, payload.Content)
}

// decodeContent is the bytes of a file GitHub answers as content in encoding, the one form a blob
// read (blob) and a contents read (File) both answer a file in: base64, wrapped at 60 characters.
// what names the answer in an error, written by the caller with GitHub's text as ShownBody shows
// it, and path names the file in notes.CheckSize's, which this shows so. An encoding other than
// base64, content that is not base64, and content that decodes past notes.MaxFileSize are errors.
func decodeContent(what, path, encoding, content string) ([]byte, error) {
	if encoding != "base64" {
		return nil, fmt.Errorf("%s has encoding %q, want base64", what, ShownBody(encoding))
	}
	decoded, err := base64.StdEncoding.DecodeString(strings.ReplaceAll(content, "\n", ""))
	if err != nil {
		return nil, fmt.Errorf("decode the content of %s: %w", what, err)
	}
	if err := notes.CheckSize(ShownBody(path), int64(len(decoded))); err != nil {
		return nil, err
	}
	return decoded, nil
}
