// Package api serves Dispatch's native workspace HTTP API.
package api

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"golang.org/x/sync/semaphore"

	"github.com/sjawhar/envoy/githubrate"
	"github.com/sjawhar/envoy/internal/ciphertoken"
	"github.com/sjawhar/envoy/internal/clock"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/accesslog"
	"github.com/sjawhar/envoy/internal/dispatch/agentstream"
	"github.com/sjawhar/envoy/internal/dispatch/api/apicode"
	"github.com/sjawhar/envoy/internal/dispatch/architecture"
	"github.com/sjawhar/envoy/internal/dispatch/asof"
	"github.com/sjawhar/envoy/internal/dispatch/auth"
	"github.com/sjawhar/envoy/internal/dispatch/cipher"
	"github.com/sjawhar/envoy/internal/dispatch/delivery"
	"github.com/sjawhar/envoy/internal/dispatch/docs"
	"github.com/sjawhar/envoy/internal/dispatch/embed"
	"github.com/sjawhar/envoy/internal/dispatch/envoy"
	"github.com/sjawhar/envoy/internal/dispatch/events"
	"github.com/sjawhar/envoy/internal/dispatch/files"
	"github.com/sjawhar/envoy/internal/dispatch/githubapp"
	"github.com/sjawhar/envoy/internal/dispatch/githubapp/ratelimit"
	"github.com/sjawhar/envoy/internal/dispatch/graphstore"
	"github.com/sjawhar/envoy/internal/dispatch/identity"
	"github.com/sjawhar/envoy/internal/dispatch/itemblocks"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
	"github.com/sjawhar/envoy/internal/dispatch/reviewer"
	"github.com/sjawhar/envoy/internal/dispatch/sessionanswers"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/text"
	"github.com/sjawhar/envoy/internal/metrics"
	"github.com/sjawhar/envoy/internal/oidc"
)

// issueKeyShape is a Dispatch issue key, `INFRA-431`, unanchored. Go's regular expressions and
// Postgres's read it alike, so issueKeyPattern and the near-copy gate's title rule
// (duplicateTitleKeyPattern) take the same shape from it.
const issueKeyShape = `[A-Z][A-Z0-9]{1,9}-[0-9]+`

var (
	projectKeyPattern = regexp.MustCompile(contracts.ProjectKeyPattern)
	issueKeyPattern   = regexp.MustCompile(`^` + issueKeyShape + `$`)
)

// projectKeyProblem is every route's refusal of a value that is not a project key: the field it
// came in and the rule, worded once in contracts (PROJECT_KEY_RULE) so the dispatch command and
// the server say the same thing.
func projectKeyProblem(field, value string) string {
	return fmt.Sprintf("%s %q is not a project key: %s", field, value, contracts.ProjectKeyRule)
}

// ServiceTokenVerifier verifies a Kubernetes pod's projected service-account token.
// *oidc.LazyVerifier is the one Dispatch serves with: until its issuer is discovered every Verify
// fails with an error matching oidc.ErrIssuerUnavailable.
type ServiceTokenVerifier interface {
	Verify(ctx context.Context, raw string) (oidc.Claims, error)
}

// AgentPublisher is what a person's targeted message is queued through when no store of the
// listener's holds its session (queueForUnknownSession, message_queue_publish.go): the bus client
// (*bus.Client) where the deployment has NATS, and an AgentPublishRecorder in a test process that
// has none.
type AgentPublisher interface {
	// PublishReportingDuplicateWithin publishes the envelope and returns once the stream has
	// acknowledged it, reporting whether the stream already held it. ctx bounds the whole publish,
	// and a publish whose ctx has ended sends nothing.
	PublishReportingDuplicateWithin(context.Context, contracts.Envelope) (bool, error)
}

// Deps are the API's application dependencies.
type Deps struct {
	Store       *store.Store
	Identity    identity.Identity
	AgentTokens *auth.SharedAgentTokens
	// NewIssueLabel and NewIssueSession configure the issue the dashboard's search bar files
	// from the words a person typed when those words match nothing it found
	// (GET /api/v1/settings/new-issue and GET /api/v2/settings/new-issue; cmd/dispatch:
	// DISPATCH_NEW_ISSUE_LABEL, DISPATCH_NEW_ISSUE_SESSION). NewIssueLabel empty is an issue that
	// carries no label; NewIssueSession empty is an issue made with no conversation started on it.
	NewIssueLabel   string
	NewIssueSession string
	// SpecForm is the form of The Spec the API judges with (spec_form.go): the roots that
	// DISPATCH_SPEC_ROOTS names, under which the form gate judges the spec and the Verification
	// document of each issue, and each root's terms.md. The zero SpecForm names no root and covers
	// no document.
	SpecForm SpecForm
	// Origins is the server's web origins, canonical first (text.ServerOrigins of DepsInput's
	// ServerURL, ServedOrigins and FormerOrigins): a dashboard URL of any of them that a text or a
	// request writes is read as the reference its page names.
	Origins text.Origins
	Docs    docs.API
	// WhoamiOrigins is the server's origins as GET /api/v1/whoami names them: the router's one
	// origin table's list (routes: hostOrigins.origins), the list GET /auth/whoami names, so the
	// dispatch command reads the list the page reads and the API keeps no copy of the settings it
	// is built from. nil, where neither list is set or no router built the API, names none.
	WhoamiOrigins []string
	// Embedder embeds a search request's query for meaning search (LEGION-549), and its Identity
	// is the only one search compares queries with (INFRA-393); nil means Dispatch has no
	// embedder, and search answers keyword-only on every request, always setting
	// SearchResponse.Degraded.
	Embedder embed.Embedder
	// Answerer answers one question from what Dispatch holds (INFRA-1279), for the three going
	// routes; nil means the deployment configured no model, where a run is still recorded and
	// its stream carries the error frame contracts.GoingErrorNoModelConfigured, and the
	// capability route says no model is configured.
	Answerer Answerer
	// RewriteDefine is a person's Rewrite and Define (rewrite_define.go); nil is
	// a deployment that sets no model group for them (cmd/dispatch:
	// DISPATCH_REWRITE_DEFINE_MODEL_*), whose Rewrite and Define routes answer 503.
	RewriteDefine *RewriteDefine
	// TestModels are the models a request may name in its Dispatch-Test-Model header in place of
	// Rewrite's and Define's own model (test_model.go; cmd/dispatch: DISPATCH_TEST_MODELS), each
	// with its share of its deployment's pacer. Only a server with TestHooksEnabled reads the
	// header; nil names none.
	TestModels map[string]reviewer.Model
	Envoy      *envoy.Client
	Events     *events.Broker
	// GitHub calls the GitHub App API for architecture-source access checks and the web app's
	// GitHub reads; nil is the "no app credentials yet" state and answers ErrNoAppKey.
	GitHub *githubapp.Client
	// Architecture imports a project's architecture model from its configured
	// sources; the ticker, the Refresh route, and the sync tool share it, so this process never
	// fetches one project twice at once. The source row, not this sharing, orders every process's
	// writes (architecture.Importer).
	Architecture *architecture.Importer
	// Renames is the rename pairs the boot read (store.ReadRepoRenames). The results routes name
	// a check's repository by its canonical name under them, and GET /api/v1/issues/resolve finds
	// a link stored under either name of a pair. The zero value holds no pairs.
	Renames refs.Renames
	// Attributor attributes the pull requests a results read or a recorded result reads through
	// for (delivery.Attributor.ReadThroughCommitPulls), owes the merge window the reads of the
	// pull requests whose links an issue write changes (delivery.Attributor.QueueLinkedReads), and
	// marks their head rows after the write (delivery.Attributor.LeaveLinkedHeadsUnread). NewDeps
	// builds it of Renames and MergeWindowRepos, so it attributes by the same pairs renamedRepo and
	// resolveIssueRef read, and owes the merge window the reads the process's own Attributor does.
	Attributor *delivery.Attributor
	// MergeWindowRepos is the repositories the merge window runs for in this process, as DepsInput
	// names them, and none where it does not run; MergeWindowQueueCaps is each one's queue cap
	// (DepsInput.MergeWindowQueueCaps). GET /api/v1/merge-window/repos/{owner}/{name}/tail plans
	// the removal of a queue's tail for these repositories alone, with that cap.
	MergeWindowRepos     []string
	MergeWindowQueueCaps mergewindow.QueueCaps
	// OIDC verifies a JWT-shaped bearer as a Kubernetes pod's projected
	// service-account token; nil is the unconfigured deployment, where a
	// JWT-shaped bearer is only ever an unknown personal token. A configured
	// verifier stays non-nil while its issuer is undiscovered, so such a bearer
	// is answered 503 then, never taken for a personal token.
	OIDC ServiceTokenVerifier
	// BrokerTokens decides a caller presenting an access token the secrets broker issued, under
	// the DPoP scheme (brokerTokenActor); nil is a deployment with no broker, which has no such
	// credential kind and answers a DPoP presentation exactly as it always has.
	BrokerTokens *ciphertoken.Verifier
	// AgentStream relays a live session's own conversation to a human watching it; nil is a
	// deployment with no NATS, where an agent view is refused STREAM_UNAVAILABLE.
	AgentStream agentstream.Source
	// AgentPublisher queues a person's targeted message on its session's own subject when neither
	// the listener's registry nor its known-session store holds that session. Nil is a deployment
	// with no NATS and no test hooks, where such a message settles failed instead.
	AgentPublisher AgentPublisher
	// AgentSecrets relays the credential-request UI to the secrets broker; nil (the broker URL
	// is unconfigured) means the feature is off: the pending list answers null, and every other
	// handler that needs it answers 404 FEATURE_OFF.
	AgentSecrets *cipher.Client
	// LegionStatusScope turns on the refusal of three writes of a Legion issue (cmd/dispatch:
	// DISPATCH_LEGION_STATUS_SCOPE): a write of its status, the removal of its legion label, and
	// a move that leaves it under no labelled issue. With it on, Dispatch refuses each of them to
	// a credential that holds neither model.ScopePerson nor model.ScopeLegionStatus, but for the
	// status write of the architect of an issue above (legion_status_scope.go). False refuses none
	// of them, which is every deployment that has not turned it on.
	LegionStatusScope bool
	// SearchHedgeAfter is how long a search of the present lets its meaning statement run alone
	// before it starts its keyword statement beside it, on a second connection, under what is left
	// of searchStatementBound (cmd/dispatch: DISPATCH_SEARCH_HEDGE_AFTER; runHedgedMeaningSearch).
	// Zero, which every deployment that has not set it runs, is no hedge: a meaning statement that
	// runs out is followed by one keyword read of searchTimeoutFallbackBudget, the fallback after
	// the bound. A search at a cut keeps its own split whatever it is (searchBoundsAtACut).
	SearchHedgeAfter time.Duration
	// Files holds uploaded files' bytes outside Postgres (cmd/dispatch: DISPATCH_FILE_STORE_BUCKET);
	// nil keeps them in each version's row, and a row that still holds bytes is served from the
	// row either way (files.BackfillRows moves them).
	Files            files.Store
	TestHooksEnabled bool
	// StreamHeartbeat is how often a document socket and a live socket resolve their caller again
	// (whileCallerResolves), each closing once the caller no longer resolves, and a live socket
	// pings its page and sends it a heartbeat frame.
	StreamHeartbeat time.Duration
	// RouteRosterTTL replaces how long a stored listener answer serves issue reads and agents
	// lists (routeRosterTTL, issue_route_status.go). Zero keeps five seconds; only a test process
	// sets another (cmd/dispatch: DISPATCH_TEST_ROUTE_ROSTER_TTL, under the test hooks), so a row
	// that reads two processes inside one answer's life needs no timing window.
	RouteRosterTTL time.Duration
	// ListenerTakeoverWindow replaces how long a sender keeps trying a listener that is being
	// replaced (listenerTakeoverWindow, envoy_resolve.go). Zero keeps twelve seconds; a
	// deployment leaves it zero, and only a test process sets another (cmd/dispatch:
	// DISPATCH_TEST_LISTENER_TAKEOVER_WINDOW, under the test hooks), so a send to a session that
	// is gone settles without sleeping the production window.
	ListenerTakeoverWindow time.Duration
	// HorizonStallAfter and HorizonWarnEvery replace how long a pending event-horizon
	// observation waits before the process logs its stall warning, and how often each of that
	// Horizon's three warnings repeats - the stall warning while the stall stands, the
	// failed-observation warning and the failed-persist warning (events.Horizon.SetStallWarning).
	// Zero keeps the horizon's own five and thirty seconds; a deployment leaves both zero, and
	// only a test process sets another (cmd/dispatch: DISPATCH_TEST_HORIZON_STALL_AFTER and
	// DISPATCH_TEST_HORIZON_WARN_EVERY, under the test hooks), so a test whose wait keys on the
	// stall warning sees it inside its own patience.
	HorizonStallAfter time.Duration
	HorizonWarnEvery  time.Duration
	// LiveSocketAge is how long a GET /ws/live socket lives before it closes with 4001 (max age),
	// drawn as it opens. Nil draws it uniformly from [contracts.LiveSocketMinAge,
	// contracts.LiveSocketMaxAge), so the sockets a deploy opened together do not all end
	// together; a test returns a fixed age.
	LiveSocketAge func() time.Duration
	// LiveSocketClock is what a GET /ws/live socket's read deadlines run on: the pong deadline, two
	// heartbeats after the page's last pong, the wait for the page's close frame once the socket
	// sent its own (liveSocketCloseWait), and the drain's wait for the rest of a frame past the read
	// limit, liveSocketCloseWait too, which takes the pong deadline's place (endReads). Nil is
	// clock.Real(), as a deployment leaves it; only a test sets another, a clocktest fake on which
	// no page's reads end until the test moves it there. It is not Clock, so a test that moves the
	// server's clock through its heartbeats or to a socket's age ends no read with it.
	LiveSocketClock clock.Clock
	// LiveSocketPingClock is what a GET /ws/live socket's heartbeat runs on: the ping, and the
	// heartbeat frame beside it, its writer sends every StreamHeartbeat, arming each next one once
	// the one before it is written (clock.Ticker). Nil is clock.Real(), as a deployment leaves it;
	// only a test sets another, a clocktest fake it moves a heartbeat at a time. It is neither Clock
	// nor LiveSocketClock, so a test that holds a socket's reads or moves the server's clock still
	// has its sockets pinged on the wall clock.
	LiveSocketPingClock clock.Clock
	// GoingStreamPollClock is what an open going stream's poll runs on: the wait of goingStreamPoll
	// between two reads of the record for the frames its run stored since the last
	// (streamGoingAnswer). Nil is clock.Real(), as a deployment leaves it; only a test sets
	// another, a clocktest fake it moves to each poll a stream has armed. It is not Clock, so a
	// test that holds the server's clock, as the going routes' rig does, still has its streams
	// poll on the wall clock.
	GoingStreamPollClock clock.Clock
	// BodyDrainClock is what a drain of a request's body reads its deadline from: the read
	// deadline it sets on the connection is bodyDrainLimit past this clock's now as the drain
	// begins (readFor), and the connection judges it on the wall clock. Nil is clock.Real(), as a
	// deployment leaves it; only a test sets another, a clocktest fake that stands at the moment
	// the test judges the deadline from. It is not Clock, so a test whose server's clock stands at
	// a fixed date still has each drain bounded bodyDrainLimit past the wall clock's now.
	BodyDrainClock clock.Clock
	// ListenerRosterUncached is for end-to-end test processes only: every read of the listener's
	// session list (route_status on an issue read, GET /api/v1/agents and GET /api/v2/agents) asks
	// the listener rather than reading the stored answer every process shares (the route_roster
	// row), so a test that changes the listener's sessions sees the change at its next read. A
	// deployment leaves it false.
	ListenerRosterUncached bool
	// OutboxPublishes is that an outbox publishes this deployment's events: cmd/dispatch sets it
	// unless NATS is disabled (DISPATCH_NATS_DISABLED=1). A mention's send then goes only once no
	// earlier event of its comment's owner still owes a send its session may take
	// (model.MentionCopyHolderSQL, deliverResolvedCommentMention), the order the outbox keeps for its
	// own sends. With no outbox no event is ever sent, so there is no order to keep with them and
	// the wait would never end: the send goes at once, as it does in every test of this package
	// that runs no outbox.
	OutboxPublishes bool
	// Metrics is the process's registry, which register adds the gauges of the mention sends held
	// behind an earlier event to (registerHeldGauges); nil adds none, as this package's tests run.
	Metrics *metrics.Registry
	// AnswersLatency times each answers read this process serves, GET
	// /api/v1/agents/{session_id}/answers and GET /api/v2/agents/{session_id}/answers alike
	// (sessionAnswersRoute, sessionAnswersV2Route), from the moment it enters the route's handler
	// chain, as the access-log line times it (routeHandler), for the keyword fill's pause, which
	// shares it (textversions); nil times none.
	AnswersLatency *sessionanswers.Latency
	// DashboardEntry is the entry chunk (`/assets/index-*.js`) of the dashboard build this process
	// serves, "" when it serves none; GET /api/v1/dashboard/builds answers it as serving, and GET
	// /api/v2/dashboard-builds marks the build whose entry it is as serving.
	DashboardEntry string
	// BuildCommit is the legion commit this process was built from, which cmd/dispatch holds in
	// its own `buildCommit` and the image build stamps (docker/Dockerfile's LEGION_COMMIT). It
	// is hashed into every list validator (listETag), so two builds never answer one ETag for
	// two bodies; a build nothing stamped - every `go test` binary, a devbox `go run` - leaves
	// it empty, which is one identity for every such build and is why a deploy is what it is
	// for rather than a key anything depends on being unique.
	BuildCommit string
	// QuestionMapETagKeys are the 32-byte AES-256 keys derived from DISPATCH_SIGNING_KEY under
	// QuestionMapETagKeyInfo that seal and open GET /api/v1/references/questions ETags
	// (question_map_etag.go): the first seals, and any opens during key rotation. Nil disables
	// question-map ETags.
	QuestionMapETagKeys [][]byte
	// DashboardAssets is the store of the files every dashboard build published, its source maps
	// among them, which GET /api/v2/source-maps/{file} reads (getSourceMap). routes.BuildAppContext
	// adapts the router's asset store to it; nil, as in the Go test rigs that build no store,
	// answers every map 404.
	DashboardAssets DashboardAssets
	// Clock is the clock these timers of this package run on: the heartbeat on which a socket
	// resolves its caller again (whileCallerResolves), a live socket's age (serveLiveSocket), the
	// delivery hub's moments and its one timer, which wakes its worker for a view's recompute, a
	// window's expiry or the freshness verdict's crossing (register's hubClockOf), the bound on
	// each listener lookup of a comment's route and mentions (resolveMentionTarget's
	// mentionLookupTimeout), the read of a role's holder (roleHolderMayBe), the bound on
	// listRouteRoster's read of the listener's session list (routeRosterTimeout, or
	// rosterCache.timeout where a test sets one), the budget of a broadcast's resolution of its
	// recipients (resolveBroadcastSessions, broadcastResolveAllowance), the listener client's
	// window, the take-over's tries (takeoverRetry), the related-item check's allowance
	// (relatedBounds), an agent view's wait for its replay (agentStreamReplayTimeout), its re-arm
	// of the session (agentStreamWatchInterval) and its retry after a failed relay call
	// (agentStreamRetry), a going run's window and its stream's deadline (startGoingRun,
	// streamGoingAnswer), the since read's wait (sinceHorizon), the bounded closure read's start,
	// budget and context bound (inClosureRead), a failed feed's retry (endEventsAfterFailure), a
	// test-hook call's timeout and its poll (testHookFanout.call), the moment each agent-state
	// cutoff is judged against (parseAgentStateCutoff refuses a cutoff that stands more than
	// agentStateCutoffSkew ahead of this clock's reading) and the time each access-log line records
	// (accesslog.HandlerOn), which a test hands AnswersLatency's clock too. A test that hands the
	// server a fake standing at another moment than the wall clock therefore sends its marks from
	// that fake. This clock also runs the keyed run bound (keyedHandlerLimit), the ticker for lease
	// renewals (keyedLeaseRenewal, renewRequestKeyLease), and the slow-write hook's delay
	// (waitSlowWrite). It runs the related-item check's meaning deadline (relatedMeaningAllowance)
	// and cross-project grace (crossProjectGrace), its record and retry bounds
	// (relatedRecordTimeout, relatedRecordRetryTimeout), the bound on embedQuery
	// (searchEmbedTimeout), and the near-copy gate and record bounds (duplicateGate,
	// nearCopyRecordTimeout). Every bound this package puts on a listener lookup runs on it, as
	// the listener client's own window does. The deploy routes (POST /api/v1/deploys and POST
	// /api/v2/deploys) judge a deploy's deployed_at, and stamp a deploy that names none, at
	// Clock's now (recordDeploy, which both call), and each route that takes an
	// agent-state cutoff - a Clear, a read mark or a dismissal mark: the agent-state write and an
	// agent mark under /api/v2, the Inbox's read and dismissal, a thread's read mark, and the
	// /api/v2 thread and Inbox marks - judges it against Clock's now plus agentStateCutoffSkew
	// (parseAgentStateCutoff). A Define use (recordDefineUse) and a Rewrite request's
	// writing_check_events row (recordWritingCheck) are dated at Clock's now, whose UTC day a
	// reader of those records counts them on. GET /api/v1/merge-window/repos/{owner}/{name}/tail
	// makes its plan at Clock's now, which the window's bounds on its reads of GitHub and of the
	// queue are judged from (delivery.ReadWindowTail). Nil, which every deployment leaves it, is
	// clock.Real(), for a server Register builds and for one built directly alike
	// (server.clock); a test passes a clocktest.Fake and moves it.
	Clock clock.Clock
	// ParentStatusRule is DISPATCH_PARENT_STATUS_RULE: while it is on, a write that would leave
	// a parent's status out of line with its children's (R24) is refused 409
	// PARENT_STATUS_CONFLICT. The zero value is off.
	ParentStatusRule ParentStatusRule
}

// defaultStreamHeartbeat is StreamHeartbeat when DepsInput leaves it zero.
const defaultStreamHeartbeat = 15 * time.Second

// DepsInput contains raw boot values used to construct API dependencies.
type DepsInput struct {
	Store       *store.Store
	Identity    identity.Identity
	AgentTokens *auth.SharedAgentTokens
	// NewIssueLabel and NewIssueSession are the two new-issue settings; see Deps. A label longer
	// than one an issue may carry, or a session id that is no session id, refuses startup.
	NewIssueLabel   string
	NewIssueSession string
	// SpecForm is the form of The Spec the process built (NewSpecForm), which set the gate of Docs.
	// Nil builds one that names no root, through NewSpecForm, on Docs.
	SpecForm  *SpecForm
	ServerURL string
	// ServedOrigins are the other addresses the server serves beside ServerURL
	// (DISPATCH_SERVED_ORIGINS), and FormerOrigins the addresses it served before
	// (DISPATCH_FORMER_ORIGINS): Deps.Origins reads dashboard URLs of both, so a link written at a
	// former address keeps its target. Which address a request is answered at is the router's.
	ServedOrigins []string
	FormerOrigins []string
	// WhoamiOrigins is the router's list of the origins GET /api/v1/whoami names; see
	// Deps.WhoamiOrigins.
	WhoamiOrigins []string
	EnvoyURL      string
	// EnvoyToken is the bearer the listener client sends (cmd/dispatch: ENVOY_TOKEN); empty sends
	// none.
	EnvoyToken string
	// EnvoyAccountTokenFile is the file holding Dispatch's own projected service-account token for
	// the listener's audience (cmd/dispatch: ENVOY_ACCOUNT_TOKEN_FILE), which every listener call
	// reads and presents in EnvoyToken's place (envoy.WithAccountTokenFile); empty presents
	// EnvoyToken. It is the one credential the listener takes a send's source dispatch and role
	// mark from.
	EnvoyAccountTokenFile string
	// EnvoyGoogleAudience is the audience of the identity token the metadata server mints for
	// Dispatch's Google Cloud machine (cmd/dispatch: ENVOY_ACCOUNT_GOOGLE_AUDIENCE), which every
	// listener call presents in EnvoyToken's place (envoy.WithGoogleIdentity); empty presents none.
	// With neither it nor EnvoyAccountTokenFile, Dispatch presents no identity and refuses every
	// send (envoy.ErrNoListenerIdentity), since every send carries the source dispatch, which the
	// listener takes from Dispatch's identity alone.
	EnvoyGoogleAudience string
	// EnvoyTimeout replaces the listener client's window. Zero keeps the client's own default;
	// a test exercising a receipt timeout sets a short one rather than waiting that out.
	EnvoyTimeout time.Duration
	// Docs is the document service the API serves documents through, and NewDeps refuses an input
	// without one. Its caller builds it (docs.New; cmd/dispatch's newDocumentService) and shuts it
	// down (docs.Service.Shutdown) once the server is done with it. NewDeps builds none of its own:
	// nothing would hold a service it built to shut it down, and that service's compaction worker
	// (startCompactionQueue) would run for the rest of the process.
	Docs docs.API
	// Embedder embeds a search request's query for meaning search (LEGION-549); nil turns it off.
	Embedder embed.Embedder
	// Answerer answers a going request's question (INFRA-1279); nil means no model is
	// configured. See Deps.Answerer; cmd/dispatch builds it (newAnswerer).
	Answerer Answerer
	// RewriteDefine is Rewrite and Define; nil is none. See Deps.RewriteDefine.
	RewriteDefine *RewriteDefine
	// TestModels are the models the Dispatch-Test-Model header may name; see Deps.TestModels.
	TestModels map[string]reviewer.Model
	Events     *events.Broker
	// Renames is the rename pairs the boot read; see Deps.Renames. The zero value holds none.
	// NewDeps builds Deps.Attributor of them.
	Renames refs.Renames
	// MergeWindowRepos is the repositories the merge window runs for, as the boot reads
	// DISPATCH_MERGE_WINDOW_REPOS, and none where the window does not run (cmd/dispatch's main):
	// Deps.Attributor owes the window a read of an open pull request of one of them whose link an
	// issue write changes (delivery.Attributor.WithMergeWindow), and the tail route serves these
	// alone (Deps.MergeWindowRepos). None is the window off.
	MergeWindowRepos []string
	// MergeWindowQueueCaps is each repository's merge queue cap, as the boot reads
	// DISPATCH_MERGE_WINDOW_QUEUE_CAPS (cmd/dispatch's main); a repository it does not name has
	// none. See Deps.MergeWindowQueueCaps.
	MergeWindowQueueCaps mergewindow.QueueCaps

	// App is the loaded GitHub App credentials (nil when unconfigured);
	// GitHubAPIBase overrides the GitHub API origin (DISPATCH_GITHUB_API_BASE).
	App           *auth.AppConfig
	GitHubAPIBase string
	OIDC          ServiceTokenVerifier
	// GitHubRate is the process's one count of its calls to GitHub, which the GitHub client
	// counts on (githubapp.WithRateCounter) and the rate reading reports; nil counts none.
	GitHubRate *githubrate.Counter
	// BrokerTokens decides a broker-issued DPoP token; nil where no broker is configured. See
	// Deps.BrokerTokens; cmd/dispatch builds it (brokerTokenVerifier).
	BrokerTokens *ciphertoken.Verifier
	// AgentStream is the live agent conversation relay; nil where the deployment has no NATS.
	AgentStream agentstream.Source
	// AgentPublisher queues a targeted message for a session no store of the listener's holds;
	// nil queues none. See Deps.AgentPublisher; cmd/dispatch passes its NATS client.
	AgentPublisher AgentPublisher
	// AgentSecretsURL is the secrets broker's API base URL (DISPATCH_AGENT_SECRETS_URL); empty
	// means the feature is off. AgentSecretsTokenFile is the file holding Dispatch's own
	// projected Kubernetes ServiceAccount token, which the client presents on every broker call.
	AgentSecretsURL       string
	AgentSecretsTokenFile string
	// LegionStatusScope is DISPATCH_LEGION_STATUS_SCOPE. See Deps.LegionStatusScope.
	LegionStatusScope bool
	// SearchHedgeAfter is DISPATCH_SEARCH_HEDGE_AFTER. See Deps.SearchHedgeAfter.
	SearchHedgeAfter time.Duration
	// Files is the uploaded-file store; nil keeps files in Postgres. See Deps.Files.
	Files            files.Store
	TestHooksEnabled bool
	// StreamHeartbeat replaces the heartbeat of the document and live sockets
	// (Deps.StreamHeartbeat). Zero keeps fifteen seconds; a test proving a connection closes
	// sets a short one.
	StreamHeartbeat time.Duration
	// RouteRosterTTL replaces the five seconds a stored listener answer serves issue reads and
	// agents lists; see Deps.RouteRosterTTL.
	RouteRosterTTL time.Duration
	// ListenerTakeoverWindow replaces the twelve-second listener take-over window; see
	// Deps.ListenerTakeoverWindow.
	ListenerTakeoverWindow time.Duration
	// HorizonStallAfter and HorizonWarnEvery replace the five-second stall threshold and the
	// thirty-second repeat of every event-horizon warning; see Deps.HorizonStallAfter.
	HorizonStallAfter time.Duration
	HorizonWarnEvery  time.Duration
	// ListenerRosterUncached is for end-to-end test processes only; see
	// Deps.ListenerRosterUncached.
	ListenerRosterUncached bool
	// OutboxPublishes is that an outbox publishes this deployment's events; see
	// Deps.OutboxPublishes.
	OutboxPublishes bool
	// Metrics is the process's metrics registry; see Deps.Metrics.
	Metrics *metrics.Registry
	// AnswersLatency times the answers reads for the keyword fill's pause; see
	// Deps.AnswersLatency.
	AnswersLatency *sessionanswers.Latency
	// DashboardEntry is this process's dashboard entry chunk; see Deps.DashboardEntry.
	DashboardEntry string
	// BuildCommit is the commit this process was built from; see Deps.BuildCommit.
	BuildCommit string
	// QuestionMapETagKeys are the derived AES-256 keys for question-map ETags; see Deps.QuestionMapETagKeys.
	QuestionMapETagKeys [][]byte
	// DashboardAssets is the store of every dashboard build's files; see Deps.DashboardAssets.
	DashboardAssets DashboardAssets
	// Clock is the clock the API's timers and the listener client's window run on, and the deploy
	// routes' and every agent-state cutoff's now; see Deps.Clock. Nil is clock.Real().
	Clock clock.Clock
	// ParentStatusRule is DISPATCH_PARENT_STATUS_RULE; see Deps.ParentStatusRule.
	ParentStatusRule ParentStatusRule
}

// NewDeps parses boot configuration once and returns API dependencies. It refuses an input with
// no document service (DepsInput.Docs).
func NewDeps(input DepsInput) (Deps, error) {
	newIssue, problem := newIssueSettingsFrom(input.NewIssueLabel, input.NewIssueSession)
	switch problem {
	case "label":
		return Deps{}, fmt.Errorf("invalid DISPATCH_NEW_ISSUE_LABEL %q (at most %d characters)", newIssue.Label, contracts.IssueLabelMax)
	case "session":
		return Deps{}, fmt.Errorf("invalid DISPATCH_NEW_ISSUE_SESSION %q (expected a session id)", newIssue.Session)
	}
	if input.Docs == nil {
		return Deps{}, errors.New("api.NewDeps: Docs is required: the caller builds the document service and shuts it down once its server is done with it")
	}
	// The API reads links against this one list of origins, and so does the form of The Spec that
	// NewDeps builds where input.SpecForm is nil. A form the caller passes (DepsInput.SpecForm)
	// reads the list it was built with. The main of cmd/dispatch passes one, which it builds from
	// the document service's own list.
	origins := text.ServerOrigins(input.ServerURL, input.ServedOrigins, input.FormerOrigins)
	specForm := input.SpecForm
	if specForm == nil {
		built, err := NewSpecForm("", origins, input.Docs)
		if err != nil {
			return Deps{}, err
		}
		specForm = &built
	}
	if input.Events == nil {
		input.Events = events.NewBroker()
	}
	var envoyClient *envoy.Client
	if envoyURL := strings.TrimSpace(input.EnvoyURL); envoyURL != "" {
		options := []envoy.Option{envoy.WithToken(input.EnvoyToken)}
		if input.EnvoyAccountTokenFile != "" {
			options = append(options, envoy.WithAccountTokenFile(input.EnvoyAccountTokenFile))
		}
		if input.EnvoyGoogleAudience != "" {
			options = append(options, envoy.WithGoogleIdentity(input.EnvoyGoogleAudience))
		}
		if input.EnvoyTimeout > 0 {
			options = append(options, envoy.WithTimeout(input.EnvoyTimeout))
		}
		if input.Clock != nil {
			options = append(options, envoy.WithClock(input.Clock))
		}
		envoyClient = envoy.New(envoyURL, options...)
	}
	// The GitHub client counts its calls on the process's one Counter for the rate reading, and
	// obeys and records the rate limits every process shares (github_rate_limits): GitHub budgets
	// the App and each installation, not this process.
	githubOptions := []githubapp.Option{githubapp.WithRateCounter(input.GitHubRate)}
	if input.Store != nil {
		githubOptions = append(githubOptions, githubapp.WithLimits(ratelimit.New(input.Store.Pool)))
	}
	github, err := githubapp.New(input.App, input.GitHubAPIBase, githubOptions...)
	if err != nil {
		return Deps{}, err
	}
	var agentSecretsClient *cipher.Client
	if url := strings.TrimSpace(input.AgentSecretsURL); url != "" {
		agentSecretsClient = cipher.New(url, input.AgentSecretsTokenFile)
	}
	heartbeat := input.StreamHeartbeat
	if heartbeat == 0 {
		heartbeat = defaultStreamHeartbeat
	}
	deps := Deps{
		Store:                  input.Store,
		Identity:               input.Identity,
		AgentTokens:            input.AgentTokens,
		NewIssueLabel:          newIssue.Label,
		NewIssueSession:        newIssue.Session,
		SpecForm:               *specForm,
		Origins:                origins,
		WhoamiOrigins:          input.WhoamiOrigins,
		Docs:                   input.Docs,
		Embedder:               input.Embedder,
		Answerer:               input.Answerer,
		RewriteDefine:          input.RewriteDefine,
		TestModels:             input.TestModels,
		Envoy:                  envoyClient,
		Events:                 input.Events,
		GitHub:                 github,
		Architecture:           architecture.NewImporter(input.Store, github, input.Events),
		Renames:                input.Renames,
		Attributor:             delivery.NewAttributor(input.Renames).WithMergeWindow(input.MergeWindowRepos),
		MergeWindowRepos:       input.MergeWindowRepos,
		MergeWindowQueueCaps:   input.MergeWindowQueueCaps,
		OIDC:                   input.OIDC,
		BrokerTokens:           input.BrokerTokens,
		AgentStream:            input.AgentStream,
		AgentPublisher:         input.AgentPublisher,
		AgentSecrets:           agentSecretsClient,
		LegionStatusScope:      input.LegionStatusScope,
		SearchHedgeAfter:       input.SearchHedgeAfter,
		Files:                  input.Files,
		TestHooksEnabled:       input.TestHooksEnabled,
		StreamHeartbeat:        heartbeat,
		RouteRosterTTL:         input.RouteRosterTTL,
		ListenerTakeoverWindow: input.ListenerTakeoverWindow,
		HorizonStallAfter:      input.HorizonStallAfter,
		HorizonWarnEvery:       input.HorizonWarnEvery,
		ListenerRosterUncached: input.ListenerRosterUncached,
		OutboxPublishes:        input.OutboxPublishes,
		Metrics:                input.Metrics,
		AnswersLatency:         input.AnswersLatency,
		DashboardEntry:         input.DashboardEntry,
		BuildCommit:            input.BuildCommit,
		QuestionMapETagKeys:    input.QuestionMapETagKeys,
		DashboardAssets:        input.DashboardAssets,
		Clock:                  input.Clock,
		ParentStatusRule:       input.ParentStatusRule,
	}
	return deps, nil
}

// server holds the construction fields used by named composite literals and one embedded state
// value for each handler concern. New fields belong to the state file for their concern, so
// independent work does not converge on this declaration.
type server struct {
	deps Deps
	// lifetime bounds every live socket and the loops that serve them: it is the process's own
	// context, cancelled when the server is shutting down, so a deploy closes each live socket
	// with 1012, ending every subscription it carries, and http.Server.Shutdown is not held for
	// its whole budget by a connection that never goes idle. The delivery hub and the event
	// stream relay run on it. It bounds no delivery: a send a request leaves running (a
	// broadcast's recipients) finishes across the signal, and the wait Register returns holds
	// shutdown for it (detached). Register sets it from its lifetime parameter and refuses a nil one, since nothing would
	// ever end the work it bounds; a test passes its own t.Context(). A server a test builds
	// directly has none unless the test sets it (directServer sets context.Background()).
	lifetime context.Context
	// broadcastResolveBudget overrides the budget a broadcast's recipient resolution runs under,
	// on the server's clock (Deps.Clock); zero, which every server the deployment builds leaves it,
	// means broadcastResolveTimeout. Only a test sets it, for a budget already over when the
	// resolution first looks at it, as
	// TestBroadcastWhoseBudgetEndsBeforeEverySessionIsReadWritesNothingAndLeavesItsKeyFree needs:
	// no clock a test moves can give that, since a fake fires a positive budget only once the test
	// moves it, and the resolution looks before any move can.
	broadcastResolveBudget time.Duration
	// rosters is how this process reads and refreshes the stored listener answer every process's
	// issue reads judge routes against and agents lists list (issue_route_status.go). Only
	// register gives it non-zero TTLs.
	rosters rosterCache
	// listAnswers keeps what the comment list and the activity feed last answered, under the ETag
	// each answers with, so a warm read of either writes bytes instead of making them again
	// (list_answers.go). Every server register mounts has one; a server a test builds directly
	// (directServer) has none, and every method of the cache takes a nil one, which keeps
	// nothing.
	listAnswers *listAnswerCache
	serverRouteState
	serverSearchState
	serverSourceMapsState
	serverDeliveryState
	serverCommentsState
	serverEventState
	serverLiveState
	serverWriteState
	serverPrioritiesState
	serverResultsState
	serverQuestionsState
}

// warnedProductionRun keys server.warnedUnmatchedRuns: one deploy run under one configured set of
// production job names and optional apply step.
type warnedProductionRun struct {
	repo      string
	runID     int64
	jobNames  string
	applyStep string
}

// queryer is the pgx surface shared by *store.Pool and pgx.Tx, so one loader
// serves both the plain-read and in-transaction paths. A loader that reads
// several statements at once queues them in one batch on it (loadArtifactDetails,
// loadAskDetails) rather than spending a round trip on each.
type queryer interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults
}

// RouteMux is what Register mounts the routes on: an *http.ServeMux in a server, and in the routes
// package's TestAKeyedWriteNeverRunsUnkeyed one that also keeps the pattern of each, so the test
// reads every route the router mounts from the mounting itself rather than from a list kept beside
// it, and finds a write mounted beside the table, which runs outside keyedWrites.
type RouteMux interface {
	Handle(pattern string, handler http.Handler)
	HandleFunc(pattern string, handler func(http.ResponseWriter, *http.Request))
}

// Register mounts every native-workspace route on mux, at /api/v1 and at /api/v2. Each route is
// declared in a file of its own, route_<path>+<method>.go (routeDecl in routes_table.go for
// /api/v1, and routeRow via declareRow for /api/v2, routes_versions.go); the same table answers
// GET /api/v1 and GET /api/v2, each with the routes of its own version.
//
// Every route is marked so the shared pool can refuse a second connection to a handler that
// already holds one of its transactions (store.ErrNestedAcquire): one caller, one connection is
// what keeps the pool from deadlocking, and a handler that breaks it fails here instead of in
// production.
//
// Every route refuses a path or query parameter holding U+0000 or a byte that is not UTF-8 before
// its handler runs (refuseUnstorableParameters), as decodeJSON refuses a U+0000 in a body.
//
// Every POST and PATCH route, and every PUT and DELETE route the rules of /api/v2 bind
// (apiRoute.v2Bound: neither a test hook nor a row of the INFRA-979 tree), takes an
// Idempotency-Key, and a repeat under one is answered from the key rather than run again
// (keyedWrites, keyedMethod, request_keys.go). Every write route - a POST, PATCH, PUT or DELETE -
// that names its presser in Dispatch-Login runs only as that person (refuseChangedLogin).
//
// Every route apiRoute.decoded names - a routeRow's mount outside the INFRA-979 tree, at /api/v2
// and, for a row served in both versions, at /api/v1 too - reads its query and its body through
// one decoder, from the types its row declares, and holds each value its row gives an authority to
// that authority before its handler runs (decode_v2.go, authorities_v2.go).
//
// Every route outside the read class (routeDecl.Read), GET /ws/live among them, answers a read-only
// token 403 READ_ONLY_TOKEN before anything else it does. A read-only token that carries a cut is
// answered as of its cut on every row of kind answers, and GET /api/v1/whoami and GET /api/v2/me
// name its cut; every other read and GET /ws/live answer it 403 AS_OF_TOKEN_NOT_SERVED (asOfGate).
// Every route whose declaration does not state ResultsScope (routeDecl.ResultsScope), every
// /api/v2 route among them, answers a results token 403 RESULTS_ONLY_TOKEN the same way
// (refuseLimitedToken).
//
// The server holds the delivery hub (LEGION-690), which starts its goroutines on the first
// subscription and runs them until lifetime ends, and mounts GET /ws/live beside the document
// websocket. The live socket takes a bearer as well as a cookie, so it runs under
// decideBrokerToken; the document websocket takes a cookie alone and does not. It also holds the
// event stream relay (INFRA-66), which every events subscription reads and which starts its own
// listening connection on the first of them, also on lifetime. lifetime is the process's own
// context, cancelled when the server is shutting down (server.lifetime says what else it ends).
// With Deps.TestHooksEnabled and a Store, the server also holds the test hooks' listening
// connection (test_hooks_fanout.go), started here, also on lifetime. The returned Background's
// Wait blocks until every keyed write's handler and every delivery a handler detached from its
// request (a broadcast's recipients) has settled, and until the hub, every live socket (and every
// subscription it ran), the relay and the test hooks' listener have ended. Call it only after
// lifetime has been cancelled and before the database pool closes.
// ArmExit sets the deadline for agent subscriptions and queued publishes before the server
// drains HTTP. Wait still joins the database work that prepares and settles delivery.
//
// Register panics when lifetime is nil: the hub, the relay and the test hooks' listener would run
// on no context that ever ends, so they would outlive the process's shutdown, or the test that
// built the server, and the returned wait would block for ever once an events subscription had
// started the relay, or at once under the test hooks.
func Register(mux RouteMux, lifetime context.Context, deps Deps) Background {
	s := register(mux, lifetime, deps)
	return Background{
		Wait:              s.waitBackground,
		ArmExit:           s.natsExit.arm,
		ResumeDeliveries:  s.resumeOwedDeliveries,
		EventHead:         s.eventFeedHead,
		EventHorizon:      s.horizon,
		PostSystemMessage: s.postSystemMessage,
	}
}

// Background is the work a registered server does beside answering its requests, for the process
// that serves it to drive.
type Background struct {
	// Wait is the wait Register describes, for shutdown.
	Wait func()
	// ArmExit starts the absolute deadline for any agent-stream join or queued publish.
	// Call it once, before draining HTTP.
	ArmExit func(time.Time)
	// ResumeDeliveries is one pass of the delivery sweep (resumeOwedDeliveries): every delivery a
	// process that died left owed is sent, once, under its own attempt number. The maintenance loop
	// runs it (RunMaintenanceSweep).
	ResumeDeliveries func(context.Context) error
	// EventHead is the event_head GET /auth/whoami answers (eventFeedHead): an id at or below which
	// every event is already final, which a page resumes its first events subscription from.
	EventHead func(context.Context) (int64, error)
	// EventHorizon answers the server's one events.Horizon (horizon(), event_stream_relay.go),
	// built on the first call: the safe horizon every reader that pages the event log by a global
	// id cursor reads up to. The suggestion outcome sweep takes it (RunSuggestionOutcomeSweep) so
	// it trails that horizon as the live event feed does, rather than observing on a Horizon of
	// its own: one per process is what lets its readers share an observation. Only a server
	// registered with a Store has an event log to answer for.
	EventHorizon func() *events.Horizon
	// PostSystemMessage posts message on its issue under its own id (model.SystemMessage), written
	// by actor, a system actor of Dispatch's own, through the one writer every issue message goes
	// through (postSystemMessage, createStoredMessage), and answers the message's id; a post made
	// again under the same id writes no second message. Dispatch's outbox posts the message that
	// says a role-routed event was recorded undelivered with it (internal/dispatch/outbox,
	// postUndeliveredNotes).
	PostSystemMessage func(ctx context.Context, actor model.Actor, message model.SystemMessage) (string, error)
}

// waitBackground waits for every keyed handler and every delivery a request left running past
// its client, then for every live socket and the subscriptions it ran, serving none that opens from
// then on (liveSocketSet.wait), then for the hub's goroutines, the relay's and the test hooks'
// listener. The detached work comes first because it is the only work lifetime does not stop: a
// keyed handler is bounded by keyedHandlerLimit, and each delivery's listener calls have a
// receipt timeout. Queued publishes also have the NATS exit deadline, if supplied; no such
// deadline changes the database work this wait holds the pool open for.
func (s *server) waitBackground() {
	s.detached.wait()
	s.liveSockets.wait()
	if count := s.natsExit.abandonedSubscriptions.Swap(0); count != 0 {
		slog.Warn("dispatch: stopped waiting for agent-stream subscriptions at exit", "subscriptions", count)
	}
	s.deliveryHub.wait()
	s.eventRelay.wait()
	s.mentions.wait()
	if s.testHooks != nil {
		s.testHooks.wait()
	}
}

// backgroundWork counts the work a server runs past its requests' clients, and waits for none to
// be left. Unlike a sync.WaitGroup, work may start while wait is already waiting: a request still
// in flight when shutdown stops waiting for the HTTP drain starts its keyed run then, and wait
// returns only once it sees nothing running.
type backgroundWork struct {
	mu      sync.Mutex
	running int
	// idle is closed when running last fell to zero, and replaced when work starts again.
	idle chan struct{}
}

func (b *backgroundWork) start() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.running == 0 {
		b.idle = make(chan struct{})
	}
	b.running++
}

func (b *backgroundWork) done() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.running--
	if b.running == 0 {
		close(b.idle)
	}
}

// detachedFrom is ctx for work a request hands to the server's background work (goDetached),
// which runs on past the request: the request's values without its cancellation
// (context.WithoutCancel), and without its access-log line (accesslog.Detached), so the work's
// statements and waits for a connection add nothing to the request's db_ms, db_calls and
// db_wait_ms, whether they run before its line is written or after. None of that work notes a
// caller or a search on the line (accesslog.Note, accesslog.NoteSearch), so the mask takes
// nothing else from it.
func detachedFrom(ctx context.Context) context.Context {
	return accesslog.Detached(context.WithoutCancel(ctx))
}

// goDetached runs work on a goroutine of its own, counted until it returns.
func (b *backgroundWork) goDetached(work func()) {
	b.start()
	go func() {
		defer b.done()
		work()
	}()
}

// goReadWorker counts a read worker for a test that joins it. Production leaves readWorkers nil
// and starts the same goroutine without a counter.
func (s *server) goReadWorker(work func()) {
	if workers := s.readWorkers; workers != nil {
		workers.goDetached(work)
		return
	}
	go work()
}

func (b *backgroundWork) wait() {
	for {
		b.mu.Lock()
		running, idle := b.running, b.idle
		b.mu.Unlock()
		if running == 0 {
			return
		}
		<-idle
	}
}

const meaningSearchLimit = 4
const searchBusyRetryAfterSeconds = 1

// meaningSlots bounds concurrent query embeddings and meaning statements. Interactive
// searches take a shared slot or receive a refusal. The question answerer waits for a
// shared slot within its deadline. Related checks also need one of the relatedWork places,
// so those checks cannot occupy the final shared slot.
type meaningSlots struct {
	shared      *semaphore.Weighted
	relatedWork *semaphore.Weighted
}

// meaningSearchSlots is the process's one meaningSlots, which every route and direct server
// caller shares; the first call makes it.
func (s *server) meaningSearchSlots() meaningSlots {
	s.meaningSlotsOnce.Do(func() {
		s.meaningSlots = meaningSlots{
			shared:      semaphore.NewWeighted(meaningSearchLimit),
			relatedWork: semaphore.NewWeighted(meaningSearchLimit - 1),
		}
	})
	return s.meaningSlots
}

// admitInteractive refuses an interactive search if it cannot take a shared slot at once.
func (s meaningSlots) admitInteractive() *apiError {
	if s.shared.TryAcquire(1) {
		return nil
	}
	refusal := errorf(apicode.SearchBusy, "Search is busy. Try again in %d second.", searchBusyRetryAfterSeconds)
	refusal.retryAfter = searchBusyRetryAfterSeconds
	return refusal
}

// waitForAnswerer gives the question answerer a shared slot within its own deadline.
func (s meaningSlots) waitForAnswerer(ctx context.Context) error {
	return s.shared.Acquire(ctx, 1)
}

// release returns a shared slot held by the caller.
func (s meaningSlots) release() {
	s.shared.Release(1)
}

// errMeaningSlotWait distinguishes a related read that never took a slot from a read
// that started and failed or ran out of time.
var errMeaningSlotWait = errors.New("wait for a meaning-search slot")

// relatedMeaningSlot is a single goroutine's hold on the two places a related read needs.
// The caller can defer release once, then release and take again between reads.
type relatedMeaningSlot struct {
	slots meaningSlots
	held  bool
}

// take reserves a related place and a shared slot unless the hold already has both.
// If the context ends before both are available, take leaves neither held.
func (h *relatedMeaningSlot) take(ctx context.Context) error {
	if h.held {
		return nil
	}
	if err := h.slots.relatedWork.Acquire(ctx, 1); err != nil {
		return fmt.Errorf("%w: %w", errMeaningSlotWait, err)
	}
	if err := h.slots.shared.Acquire(ctx, 1); err != nil {
		h.slots.relatedWork.Release(1)
		return fmt.Errorf("%w: %w", errMeaningSlotWait, err)
	}
	h.held = true
	return nil
}

// release gives back the place and the slot the hold has, if it has them.
func (h *relatedMeaningSlot) release() {
	if !h.held {
		return
	}
	h.held = false
	h.slots.release()
	h.slots.relatedWork.Release(1)
}

const (
	deliveryAcceptSeconds  = "envoy_dispatch_delivery_accept_seconds"
	agentFrameRelaySeconds = "envoy_dispatch_agent_frame_relay_seconds"
)

func registerDeliveryAcceptLatency(registry *metrics.Registry) *metrics.Histogram {
	if registry == nil {
		return nil
	}
	return registry.NewHistogram(
		deliveryAcceptSeconds, "Seconds from a Dispatch delivery attempt's creation to acceptance.",
		[]float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60})
}

func registerAgentFrameRelayLatency(registry *metrics.Registry) *metrics.Histogram {
	if registry == nil {
		return nil
	}
	return registry.NewHistogram(
		agentFrameRelaySeconds, "Seconds from a session publishing live output to Dispatch relaying it over a live socket.",
		[]float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10})
}

// register is Register, answering the server it mounted, whose delivery hub and event stream
// relay a test waits out before its database closes. It is also called with an empty Deps, as
// TestTheDeploymentsRelatedCheckAllowanceIsTheDocumentedBound does, so it must stay cheap and must
// not dial or read the nil Store: whatever reaches the database or the network starts later, from
// a handler, the relay's first subscriber or the hub's, or on a goroutine of its own, as the event
// log's boot mark does (takeBootMark), for a server that has a Store. The test hooks' listener is
// one of those: it needs Deps.TestHooksEnabled and a Store and dials on a goroutine of its own,
// since a process has to be listening before another process calls a hook.
func register(mux RouteMux, lifetime context.Context, deps Deps) *server {
	if lifetime == nil {
		panic("api.Register: the lifetime parameter is required: it is the context that ends the delivery hub, the event stream relay and every live socket (a test passes t.Context())")
	}
	s := &server{deps: deps, lifetime: lifetime, listAnswers: newListAnswerCache(), rosters: rosterCache{
		ttl: cmp.Or(deps.RouteRosterTTL, routeRosterTTL), silenceTTL: routeRosterSilenceTTL,
	}}
	s.questionMapSeal = newQuestionMapETagSeal(deps.QuestionMapETagKeys)
	s.questionBlocksCache = refs.DefaultQuestionBlocksCache()
	s.natsExit.ctx, s.natsExit.expire = context.WithCancel(context.Background())
	s.sourceMapReads = semaphore.NewWeighted(maxSourceMapReads)
	// The search log key, made once for this server: crypto/rand.Read answers no error, since it
	// ends the process when the system's source fails.
	s.searchLogKey = make([]byte, 32)
	_, _ = rand.Read(s.searchLogKey)
	// Every input of the search pipeline's version is fixed for the process's life, so it is
	// computed once here; it reads the embedder's identity, a string, and nothing else of Deps.
	s.searchPipeline = searchPipelineVersion(searchPipelineInputsOf(deps))
	s.liveKinds = map[string]liveKind{
		liveEventsView: {resumes: true, start: s.startEventsView},
		liveAgentView:  {start: s.startAgentView},
	}
	s.eventRelay = newEventStreamRelay(s, lifetime)
	s.takeBootMark()
	s.mentions = s.startMentionSender()
	s.registerHeldGauges(deps.Metrics)
	s.unguardedReplacements = registerUnguardedReplacements(deps.Metrics)
	s.unguardedFileReplacements = registerUnguardedFileReplacements(deps.Metrics)
	s.resultRolesNamed = registerResultRolesNamed(deps.Metrics)
	s.searchRecordFailures = registerSearchRecordFailures(deps.Metrics)
	s.deliveryAcceptLatency = registerDeliveryAcceptLatency(deps.Metrics)
	s.agentFrameRelayLatency = registerAgentFrameRelayLatency(deps.Metrics)
	s.deliveryHub = newDeliveryHub(s, lifetime, hubClockOf{s.clock()})
	if deps.TestHooksEnabled && deps.Store != nil {
		s.testHooks = startTestHookFanout(s, lifetime)
	}
	routes := s.routes()
	if undecidable := s.undecidableWrites(routes); len(undecidable) > 0 {
		// A mutating row the project check cannot decide would serve a project-scoped caller a
		// write nothing judged, so the table is refused rather than mounted (project_scope.go).
		panic("api.Register: the route table holds a mutating row the project-scope check cannot decide: " + strings.Join(undecidable, "; "))
	}
	if refused := readClassRefusals(routes); len(refused) > 0 {
		// A GET route with no class is one nobody has read for what it writes, a GET route stating
		// no as_of kind is one nobody has decided an as_of for, a route that is not a GET stating
		// one would open a write to a token minted only to read, so the table is refused rather
		// than mounted with a read-only token or an as_of served or refused by nothing anyone
		// decided (routeDecl.Read, routeRow.Read).
		panic("api.Register: the route table's read class does not class every GET route exactly once with its as_of kind: " + strings.Join(refused, "; "))
	}
	// The approve list was compiled into the rows as routes built them (applyApprovePolicy), which
	// refused a table it does not map onto; the refusal's wording is read from those rows.
	s.approveRefusal = approveOnlyRefusalFor(routes)
	for _, version := range []apiVersion{apiV1, apiV2} {
		going, err := buildGoingCatalogue(routes, version)
		if err != nil {
			// A catalogue entry naming a row this table does not hold at its version or does not
			// class as a write, a placeholder no argument of the tool fills, or a relation named in
			// neither edge family, is refused rather than mounted (going_catalogue.go).
			panic("api.Register: the route table holds a row the going catalogue cannot hold: " + err.Error())
		}
		if version == apiV2 {
			s.goingV2 = going
		} else {
			s.going = going
		}
	}
	if shapeless := shapelessRoutes(routes); len(shapeless) > 0 {
		// A row with no shape is a row the generated OpenAPI document would leave out, so the
		// one definition of the API would stop being one; the table is refused rather than
		// mounted (routes_shapes.go).
		panic("api.Register: the route table holds a row with no request and response shape: " + strings.Join(shapeless, "; "))
	}
	if undecided := undecidedIDRoutes(routes); len(undecided) > 0 {
		// A route whose id wildcard says neither what it names nor why no prefix is resolved there
		// would answer a short id as no id at all - a route file stating no ID, a routeRow
		// with no IDs column - so the table is refused rather than mounted (routeDecl.ID, a routeRow's IDs).
		panic("api.Register: the route table holds a route whose id the prefix layer cannot decide: " + strings.Join(undecided, "; "))
	}
	if undecodable := undecodableRoutes(routes); len(undecodable) > 0 {
		// A route whose query or body the decoder cannot read, an authority rule that could
		// never hold, or authorities declared on a route the decoder does not read, which no gate
		// holds a request to, would refuse, admit or drop requests by a declaration nothing reads
		// as written, so the table is refused rather than mounted (decode_v2.go).
		panic("api.Register: the route table holds a route whose request declarations the decoder cannot read: " + strings.Join(undecodable, "; "))
	}
	s.routeIndex = routeIndexEntries(servedAt(apiV1, routes))
	s.routeIndexV2 = routeIndexV2Entries(servedAt(apiV2, routes))
	for _, route := range routes {
		mux.HandleFunc(route.Method+" "+route.Pattern, s.routeHandler(route))
	}
	if websocket, ok := deps.Docs.(interface {
		ServeHTTP(http.ResponseWriter, *http.Request)
	}); ok {
		// The document service admits a socket by its sign-in cookie alone, so its heartbeat
		// re-checks that cookie and nothing the request carries beside it (signInStillResolves).
		const pattern = "/ws/doc/{room}"
		mux.Handle("GET "+pattern, accesslog.HandlerOn(pattern, s.whileCallerResolves(s.signInStillResolves,
			trackTransactions(s.refuseUnstorableParameters(pattern, websocket.ServeHTTP))), s.clock()))
	}
	mux.Handle("GET "+liveSocketPattern, s.liveSocketHandler(s.serveLiveSocket))
	return s
}

// routeHandler is the chain register mounts one route of the table behind: the route's own
// handler inside every layer the route runs, in the one order every route runs them. It is the one
// place that order is written, so register, a test that mounts a made-up row to meet the chain a
// real one meets, and a test that walks the table with each row's handler replaced
// (read_only_token_test.go) build the same chain.
func (s *server) routeHandler(route apiRoute) http.HandlerFunc {
	// The route itself rides the request too, for the code behind the layers
	// that reads a fact of it.
	//
	// The decoder and the authority gate hold every route apiRoute.decoded names, a row served
	// in both versions at its /api/v1 path as at its /api/v2 path, so that path reads, gates and
	// answers the row's one declaration as /api/v2 does (R2). The keyed layer does not follow
	// them: keyedMethod keys a PUT and a DELETE on a route the rules of /api/v2 bind alone
	// (apiRoute.v2Bound), since on /api/v1 neither takes an Idempotency-Key
	// (packages/envoy/cmd/dispatch/README.md, "Keyed writes").
	var decoder *v2Decoder
	if route.decoded() {
		decoder = mustV2Decoder(route)
	}
	handler := route.Handler
	if decoder != nil {
		// Just around the handler, inside the keyed layer that spools an upload's body as it
		// spools every upload's: the handler reads the upload's declared fields and its file
		// through the decoder (v2Body, v2Upload), and never r.FormValue.
		handler = s.readV2Upload(decoder, handler)
	}
	keyedWrite := keyedMethod(route)
	if keyedWrite {
		handler = s.keyedWrites(route, handler)
		// Just outside the keyed layer, so an approve-only token's keyed answer of an ask that is no
		// approval request is refused before the layer looks its key up, claims it or replays what
		// it holds (approve_policy.go). Every check outside this one has run before it.
		handler = s.gateApproveOnlyAskAnswer(route, handler)
	}
	if route.RefusesClosedOwner {
		handler = s.refuseUploadToAClosedIssue(handler)
	}
	if decoder != nil {
		// After the decoder has read the body and outside the keyed layer, so a value the
		// credential lacks the scope for is refused before the handler runs and claims no
		// idempotency key (authorities_v2.go).
		handler = s.gateV2Authorities(route, handler)
		// Just outside the authority gate, so an approve-only token's state is judged first, on the
		// body the decoder read within its bound, as the authority gate always judged it
		// (approve_policy.go).
		handler = s.gateApproveOnlyStates(route, handler)
		handler = s.gateCredentialCreationStates(route, handler)
		// After the project, session and login checks and before the state check, the authority
		// gate and the keyed layer: a JSON body is read once, bounded by the route's BodyLimit,
		// decoded, and put back as the bytes the keyed layer fingerprints (decode_v2.go).
		handler = s.readV2Body(decoder, handler)
	}
	if route.Method != http.MethodGet {
		// A write made for a run of the command bar: the one reader of its header, inside the
		// checks below, so a caller they refuse is told that first, and outside the keyed
		// layer and the upload's spool, so a run it refuses claims no key and costs no body
		// (withinGoingRun). A refused request whose key already holds an answer still reaches
		// the keyed layer, which answers it from that key alone and never runs its handler
		// (answerRefusedRun): so a retry after its run ended reads the write it made, and no
		// handler runs a write for a run this check did not admit. Inside the keyed layer the
		// replay would come first by itself, but a refused run would then claim its key, and
		// the same intent sent again without the header would be answered the key reused.
		handler = s.withinGoingRun(handler, keyedWrite)
		// Outside the keyed layer and the upload's spool, so a write to another project's
		// object, into another session's own rows, or by a machine's credential that names no
		// person claims no idempotency key and costs no body (withinProjectScope,
		// withinSessionScope, writeNeedsASignedInPerson).
		handler = s.withinProjectScope(route, handler)
		handler = s.withinSessionScope(route, handler)
		// Outermost of the three, so a machine's credential that names a service and no person,
		// and that no job entry and no personless account entry minted, is told it may make no
		// write at all rather than which session the write it tried belongs to. The project check
		// has nothing to tell it: such a token is held to no one project (broker_token.go). A
		// job's token names a service and no person too, under the project scope named or public,
		// and an account entry's token naming no person does under named; each passes this check
		// to the two inside it, recorded under its service. A read-only token, which may name a
		// service and no person as well, never reaches here: the limited-token gate further out
		// has answered it on every write (refuseLimitedToken).
		handler = s.writeNeedsASignedInPerson(handler)
		handler = s.refuseChangedLogin(handler)
	}
	// Outside the two scope checks and outside the GET test, so it runs before them and
	// before every handler, on a read as on a write: the whole id it resolves a path
	// prefix into is the value the project check resolves and the value the handler
	// addresses its row by, one value for both (resolveIDPrefixes, project_scope.go).
	handler = s.resolveIDPrefixes(route, handler)
	handler = s.refuseUnstorableParameters(route.Pattern, handler)
	if decoder != nil {
		// Just inside the route's scope gate, so a query key the route does not declare is
		// refused 400 QUERY_KEY_UNKNOWN before any lookup or write (R4).
		handler = s.readV2Query(decoder, handler)
	}
	if len(route.OAuthScopes) > 0 {
		// Ahead of the keyed layer and the project and session checks, so the row's own
		// scopes are the first thing a request is held to once the limited-token gate outside it
		// has let it through: a credential that holds none is told so rather than told its
		// write belongs to another project or another session, and its refusal claims no
		// idempotency key, so the person who ticks the scope back is not answered the stored
		// refusal under the same key. It is inside the drain, so a client that asked to be
		// told to continue is handled as it is for every other early answer.
		handler = s.gateRouteScopes(route.OAuthScopes, handler)
	}
	// Outside the scope gate and every layer inside it, so a request that sends as_of to a row
	// that holds no history, or an as_of the row cannot read, is refused before anything the row
	// does: before the row's own scopes, an id prefix's lookup, the stored-text check, the
	// project and session checks and the Idempotency-Key, none of which it reaches, so it claims
	// no key. It is inside the limited-token gate, which resolves the caller first, so the cut a
	// read-only token carries is known before as_of is read (asOfGate).
	handler = s.asOfGate(route, handler)
	// Outside the scope gate and every layer inside it, so a read-only token on a row outside
	// the read class, or one that carries a cut on a read that answers no cut, a results token on
	// a row the results list does not name, or an approve-only token on a row the approve list
	// does not name, is refused before anything the row does: before the row's own scopes, which
	// would name a scope to ask for where no scope makes the row its to call, or which an
	// approve-only token would pass with its person's scopes person and approve; before the
	// sign-in check, which would tell it to sign a person in; and before a Dispatch-Login check,
	// an id prefix's lookup, the project and session checks and the Idempotency-Key, none of which
	// it reaches, so it claims no key. It is inside the drain, as the scope gate is, so a client
	// that asked to be told to continue is handled as for every other early answer.
	handler = s.refuseLimitedToken(route, handler)
	// One place for the whole table: every answer says its body depends on Dispatch-Trees
	// (varyOnDisplayTrees), so no cache between a browser and Dispatch hands a reader with
	// trees an answer written for a reader without them. It is outside the scope gate and the
	// limited-token gate, so a refusal by either carries the header too. The answer's other Vary,
	// on Accept-Encoding, is added outside it, where the encoding is chosen (compressAnswers).
	handler = varyOnDisplayTrees(handler)
	if route.Method != http.MethodGet {
		// Every layer above may answer before the body is read; the answer waits for the body.
		//
		// A client that asked to be told to continue before it sends its body (Expect:
		// 100-continue) and is answered early sends none of it, and its connection closes after
		// the answer, as long as nothing reads that body: net/http sends 100 Continue at the
		// body's first read, and otherwise closes the connection once the answer begins rather
		// than wait on a body that never comes. It decides from the expect-continue reader its
		// own response keeps (go1.27's response.ecReader and reqBody), not from the request's
		// Body, so it is not that routeContext hands this layer a copy of the request: the
		// handling holds with the drain's body put on net/http's own request. What keeps the body
		// unread is the drain's guard (drainingWriter.askedContinue) and the keyed layer's
		// (answerDrainedRepeat), which TestAnEarlyAnswerToAClientWaitingToContinueAsksForNoBody
		// pins: without either, the client is told to continue and the answer waits on its body.
		handler = s.drainBeforeAnswer(route, handler)
	}
	// The row's request context is made once, with its transaction tracking and its calls to
	// GitHub tagged as the API's (routeContext).
	handler = s.decideBrokerToken(routeContext(handler))
	if route.Method+" "+route.Pattern == statusChangeRoute {
		handler = addChangedToRefusals(handler)
	}
	// The access-log line is outermost but for the mount and, on /api/v1, the Link writer
	// (linkSuccessor), which answers nothing itself, so it records what every layer
	// answered - a keyed replay, a refused login, an early answer the drain held - and the
	// caller the first of them resolved. Compression sits just inside it, with nothing between
	// them but the conditional-read layer and the answers read's timing below, so every one of
	// those answers is compressed for a caller that takes gzip and the line counts the bytes that
	// went on the wire. The two websockets register mounts beside the table carry no compressed
	// answer: the upgrade is not a body, and the frames after it are the socket's
	// (compressAnswers). The route and its version are put on the request before any of them, so
	// every layer that refuses answers for the version, and the code behind reads the route rather
	// than the path (withMountedRoute).
	served := compressAnswers(handler)
	if route.tagsItsAnswers() {
		// Just outside compression, so the ETag of a /api/v2 read's JSON answer is the hash of the
		// bytes sent, one tag for each content coding (RFC 9110 §8.8.3.3), and inside the
		// access-log line, so the line records the 304 a reader holding that tag is answered
		// (conditional_reads.go).
		served = tagAnswers(served)
	}
	if name := route.Method + " " + route.Pattern; (name == sessionAnswersRoute || name == sessionAnswersV2Route) && s.deps.AnswersLatency != nil {
		// Just inside the access-log line, so the time of an answers read the keyword fill
		// pauses on is the time the line records for it, every layer of the chain included. The
		// line is timed on the server's clock, which a test hands the Latency too, so the two read
		// one clock.
		served = timedAnswersReads(s.deps.AnswersLatency, served)
	}
	served = accesslog.HandlerFuncOn(route.Pattern, served, s.clock())
	if route.Version == apiV1 {
		// Outermost of the writers, so the Link it sets when the status is written follows every
		// layer's answer - a refusal before the handler, a keyed replay, the handler's own - and
		// reads whatever value the handler resolved for it (v1_successor.go).
		served = linkSuccessor(route, served)
	}
	return withMountedRoute(route, served)
}

// liveSocketPattern is the path of the live socket, which register mounts beside the table: the
// route whose request line reads the page's build off the query (accesslog.LiveSocketRoute).
const liveSocketPattern = accesslog.LiveSocketRoute

// liveSocketHandler is the chain register mounts GET /ws/live behind, around serve, which is
// serveLiveSocket there and a stand-in in a test that walks every mount a limited token can
// reach (results_token_test.go): one place for the order, as routeHandler is for a row.
//
// The limited-token gate sits just inside decideBrokerToken, whose decision it reads, and ahead
// of the upgrade. The socket is no row of the table and no read, since a socket delivers whatever
// its views carry, so it passes the gate the zero route, which the gate names GET /ws/live
// (liveSocketRoute): it classes nothing as a read and states neither ResultsScope nor ApproveOnly.
// A read-only token of every kind is answered 403 before a socket is ever opened for it:
// AS_OF_TOKEN_NOT_SERVED for a token that carries a cut, since the socket holds no past answer,
// and READ_ONLY_TOKEN for every other. A results token is answered 403 RESULTS_ONLY_TOKEN and an
// approve-only token 403 APPROVE_ONLY_TOKEN there too. The socket is admitted by whichever
// credential optionalActor resolves - a bearer, a broker-issued token or a sign-in cookie - so
// its heartbeat resolves that same credential again (callerStillResolves).
func (s *server) liveSocketHandler(serve http.HandlerFunc) http.Handler {
	return accesslog.HandlerOn(liveSocketPattern, s.whileCallerResolves(s.callerStillResolves, s.decideBrokerToken(
		s.refuseLimitedToken(apiRoute{},
			trackTransactions(s.refuseUnstorableParameters(liveSocketPattern, serve))))), s.clock())
}

// trackTransactions marks the request's context for the pool's nested-acquire check
// (store.WithTransactionTracking), for a mount beside the route table: the websockets.
func trackTransactions(handler http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		handler(w, r.WithContext(store.WithTransactionTracking(r.Context())))
	}
}

// routeContext is the request context of a row of the route table, made in one copy of the
// request: transaction tracking, as trackTransactions marks it, and every call to GitHub the row
// makes tagged as the API's (GitHubCaller), as TagGitHubCalls tags it.
func routeContext(handler http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		handler(w, r.WithContext(githubrate.WithCaller(store.WithTransactionTracking(r.Context()), GitHubCaller)))
	}
}

// GitHubCaller is the caller kind of every call to GitHub an API request makes
// (githubrate.WithCaller), which the rate reading counts the process's own calls by: the rows of
// the route table, and the GitHub proxy the routes package mounts beside them.
const GitHubCaller = "api"

// TagGitHubCalls tags the request's calls to GitHub as the API's (GitHubCaller): the handler's
// own, those of the keyed layer's run of it, which keeps the request's values past its cancel,
// and those of an architecture sync a route starts, whose flight keeps its starter's values. The
// route table's rows take it with their transaction tracking (routeContext); the routes package's
// GitHub proxy, which is no row, takes it alone.
func TagGitHubCalls(handler http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		handler(w, r.WithContext(githubrate.WithCaller(r.Context(), GitHubCaller)))
	}
}

// whileCallerResolves serves a connection that outlives its request, a websocket, only while the
// credential it was admitted with resolves: on every StreamHeartbeat it asks stillResolves of the
// request again, and once that refuses (a logout, a membership the sign-in issuer no longer
// confirms, a revoked token) it cancels the connection's context, on which the document server and
// the live socket close the socket. stillResolves is the mount's own admission asked again, never
// a wider one: the live socket's is callerStillResolves, which resolves whichever credential
// admitted it, and the document socket's is signInStillResolves, the browser credential alone
// (a sign-in cookie, or an Identity-Aware Proxy assertion), since that is all the document service
// admits it by. A check that resolved anything the request carries would let a credential that
// admitted nothing keep the socket open once the one that did had ended. The check runs beside
// the handler, which holds pooled connections of its own while it admits the socket, so it marks a
// context of its own for the pool (store.ErrNestedAcquire), and it resolves on a context detached
// from the access-log line, which names the caller the socket was admitted as (accesslog.Detached).
//
// A refusal that is only the credential's own life ending (identity.ErrCredentialExpired: an IAP
// assertion, which lives about ten minutes while IAP signs a fresh one for every request it
// passes, that IAP's key set still verifies and whose person is still admitted) cancels the
// context with errCredentialExpired instead, which each socket closes with a code on which the
// page reopens it at once: the live socket with contracts.LiveSocketMaxAgeClose (liveSocket.write),
// and the document socket with the close frame ygo sends for that cause. The reopened socket's
// upgrade carries a fresh assertion, judged again as any upgrade is, so no socket is served past
// its assertion and none is cut as if its person had gone. An expired assertion that is wrong in
// any other way (a key IAP withdrew, a person no longer admitted) is a refusal like any other.
func (s *server) whileCallerResolves(stillResolves func(*http.Request) error, handler http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, closeConnection := context.WithCancelCause(r.Context())
		defer closeConnection(nil)
		check := r.WithContext(store.WithTransactionTracking(accesslog.Detached(ctx)))
		go func() {
			// The heartbeat runs on the server's clock, so a test that drives a fake decides
			// when the caller is resolved again rather than shortening the interval.
			heartbeat := s.clock().NewTimer(s.deps.StreamHeartbeat)
			defer heartbeat.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-heartbeat.C():
					heartbeat.Reset(s.deps.StreamHeartbeat)
					// The check resolves the admission's credential from a detached copy of
					// the request, which for a broker-issued token on the live socket asks the
					// broker's answer alone rather than the proof the upgrade already spent
					// (callerStillResolves).
					if err := stillResolves(check); err != nil {
						if errors.Is(err, identity.ErrCredentialExpired) {
							closeConnection(errCredentialExpired)
						} else {
							closeConnection(nil)
						}
						return
					}
				}
			}
		}()
		handler(w, r.WithContext(ctx))
	}
}

// errCredentialExpired is the cause whileCallerResolves cancels a socket's context with once the
// credential its upgrade carried has expired (identity.ErrCredentialExpired). ygo reads CloseCode
// off the cause and sends the document socket's peer that close frame, and the live socket reads
// the cause itself (liveSocket.write).
var errCredentialExpired error = credentialExpired{}

// credentialExpired is that cause's type: an error whose CloseCode ygo sends.
type credentialExpired struct{}

func (credentialExpired) Error() string {
	return "the credential this socket was opened with has expired; the page opens it again with a fresh one"
}

// CloseCode is the close frame ygo sends the document socket's peer: the document socket's code
// for a socket whose admission no longer stands, on which the provider reconnects and the
// reconnect is admitted again (contracts.DocumentAdmissionRevokedCloseCode).
func (credentialExpired) CloseCode() (int, string) {
	return contracts.DocumentAdmissionRevokedCloseCode, contracts.DocumentAdmissionRevokedCloseReason
}

// signInStillResolves answers whether the browser credential a document socket was admitted with
// still resolves - the sign-in cookie, or under IAP identity the upgrade's IAP assertion - which
// is what whileCallerResolves asks on that socket's every heartbeat. The document service admits a
// socket by that credential and nothing else (docs.Service.requestActor, Identity.Login), and this
// asks the API's Identity the same question; cmd/dispatch hands the API and the document service
// one Identity, so the two read one credential the same way. It reads no Authorization header. A
// bearer or a broker-issued token sent beside the cookie admitted nothing, so it keeps nothing open
// either: resolved here, it would hold the socket open for the token's whole life after the cookie
// ended, a read-only token's included, which may read a document through the API's reads and
// never through this socket.
func (s *server) signInStillResolves(r *http.Request) error {
	if s.deps.Identity == nil {
		return errorf(apicode.IdentityError, "identity service unavailable")
	}
	_, err := s.deps.Identity.Login(r)
	return err
}

// apiError is a refusal a handler returns rather than writes: its code, which carries the name
// and the status each version answers it with, and its message. writeHandlerError writes it for
// the version of the request it answers.
type apiError struct {
	code           apicode.Code
	message        string
	statusOverride int // ANSWER_NOT_KEPT uses the original answer's status.
	// retryAfter is the Retry-After the answer carries, in whole seconds, and 0 for an answer
	// that carries none. Only a refusal that knows when the caller may come back sets it.
	// writeHandlerError writes the header.
	retryAfter int
	// scope is the OAuth scope a missing-scope refusal names, and is empty for every other
	// refusal. Only missingScopeError sets it; writeHandlerError writes the challenge header
	// from it, so a refusal a handler returns as an error is the same answer refuseMissingScope
	// writes directly.
	scope string
}

func (e *apiError) Error() string { return e.message }

// statusFor is the status e answers r with, in the version r's route serves.
func (e *apiError) statusFor(r *http.Request) int {
	_, status, _ := codePair(requestAPIVersion(r), e.code)
	return status
}

func errorf(code apicode.Code, format string, args ...any) *apiError {
	return &apiError{code: code, message: fmt.Sprintf(format, args...)}
}

// parseQueryInt reads one query parameter as an integer within [min, max]. present is false
// when the caller did not supply the parameter at all; a parameter repeated, not an integer, or
// outside the bound is present with valid false. issue_page.go's parseIssuePage and search.go's
// handler each format their own code and message around a false valid, since the two routes
// disagree on them.
func parseQueryInt(query url.Values, field string, min, max int) (value int, present, valid bool) {
	values, ok := query[field]
	if !ok {
		return 0, false, false
	}
	parsed, err := strconv.Atoi(values[0])
	if len(values) != 1 || err != nil || parsed < min || parsed > max {
		return 0, true, false
	}
	return parsed, true, true
}

// parseQueryBool reads one query parameter as true or false, as parseQueryInt reads one as an
// integer: present is false when the request carried no value the route reads, and a value that
// is neither "true" nor "false" is present with valid false, so each route writes its own code
// and message around it. Three handlers read such a parameter, in two ways: search's
// ?keywords_only= (GET /api/v1/search and GET /api/v1/search/results), the ?keywords_only= of GET
// /api/v1/projects/{key}/related, and the ?planned_or_rated= of GET /api/v1/projects/{key}/plans.
// Both readings are carried here rather than either being changed: trim cuts the value's
// surrounding whitespace before it is read, which search does and the related and plans routes do
// not, and readFirst reads the parameter as url.Values.Get does - the first value, however many
// were sent, and a blank one as no value at all - which the related and plans routes do where
// search refuses a repeated or a blank one.
func parseQueryBool(query url.Values, field string, trim, readFirst bool) (value, present, valid bool) {
	values, ok := query[field]
	if !ok {
		return false, false, false
	}
	first := values[0]
	if trim {
		first = strings.TrimSpace(first)
	}
	if readFirst {
		if first == "" {
			return false, false, false
		}
	} else if len(values) != 1 {
		return false, true, false
	}
	switch first {
	case "false":
		return false, true, true
	case "true":
		return true, true, true
	}
	return false, true, false
}

// refuseChangedLogin runs a write route's handler only for the person who pressed the write, when
// the request names one in DispatchLoginHeader: the page sends the login of whoever was signed in
// at the press with every write, retries included, and another tab may sign someone else in in
// place, so a retry goes out on the new cookie before this tab knows. A request whose caller is
// another person, or no person at all (a bearer), is answered 409 LOGIN_CHANGED before anything
// runs - before its Idempotency-Key is read, so its key is untouched. A caller that resolves to
// nobody (a lapsed cookie) is passed on to the 401 written further in - the keyed layer's for a
// keyed write, the handler's for any other - so a write a session lapsed under waits for the
// sign-in that follows. A request without the header - the dispatch command, an agent, a script -
// is not checked. Logins are compared as model.CanonicalLogin compares them.
func (s *server) refuseChangedLogin(handler http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		pressed := r.Header.Values(contracts.DispatchLoginHeader)
		if len(pressed) == 0 {
			handler(w, r)
			return
		}
		actor, human, err := s.optionalActor(r)
		if err != nil {
			handler(w, r)
			return
		}
		// The caller is resolved once a request: the key layer and the handler read this.
		r = r.WithContext(context.WithValue(r.Context(), resolvedCallerKey{}, resolvedCaller{actor: actor, human: human}))
		login := strings.TrimSpace(pressed[0])
		if len(pressed) == 1 && login != "" && human && model.CanonicalLogin(actor.ID) == model.CanonicalLogin(login) {
			handler(w, r)
			return
		}
		writeError(w, r, apicode.LoginChanged, fmt.Sprintf(
			"this write was pressed by %q and its request is not signed in as them: nothing ran; it goes only as the person who pressed it",
			login))
	}
}

// optionalActor resolves the request's caller. The authentication scheme decides the credential
// before anything reads a token: RFC 9449 Section 7.2 refuses a DPoP-bound token presented under
// any other scheme, so a broker-issued token reaches Dispatch under DPoP alone and a DPoP
// presentation is never retried as another kind. Which credential a request presents is
// credentialOf's to say, which the read-only gate reads too (resolvePersonalToken). Each branch
// names that caller on the request's access-log line (accesslog.Note), which costs the line what
// the authentication already resolved and never a lookup of its own.
func (s *server) optionalActor(r *http.Request) (model.Actor, bool, error) {
	// The caller may already be decided: a keyed write resolves before its handler
	// (keyedWrites), and a DPoP presentation is decided once a request however many layers
	// resolve it (decideBrokerToken), which is why a refusal rides along — a proof spent on
	// the first resolution cannot answer the second.
	if caller, ok := r.Context().Value(resolvedCallerKey{}).(resolvedCaller); ok {
		return caller.actor, caller.human, caller.err
	}
	presented, token := s.credentialOf(r)
	switch presented {
	case credentialBrokerToken:
		return s.brokerTokenActor(r)
	case credentialNoBearer:
		return model.Actor{}, false, errorf(apicode.Unauthorized, "invalid bearer token")
	case credentialSharedToken:
		accesslog.Note(r.Context(), accesslog.KindSharedToken, "")
		// A credential that holds no scope, not the absence of one: the deployment's one
		// shared token is nobody's, so it acts as no person.
		return model.Actor{Credential: scopelessCredential}, false, nil
	case credentialServiceToken:
		return s.serviceTokenActor(r, token)
	case credentialPersonalToken:
		actor, err := s.personalTokenActor(r.Context(), token)
		if err != nil {
			return model.Actor{}, false, err
		}
		if actor.Owner == nil {
			return model.Actor{}, false, errorf(apicode.Unauthorized, "invalid bearer token")
		}
		accesslog.Note(r.Context(), accesslog.KindToken, *actor.Owner)
		return actor, false, nil
	}
	// What is left is credentialSignIn: no Authorization header, or a blank one.
	if s.deps.Identity == nil {
		return model.Actor{}, false, errorf(apicode.IdentityError, "identity service unavailable")
	}
	login, err := s.deps.Identity.Login(r)
	if err != nil {
		return model.Actor{}, false, err
	}
	accesslog.Note(r.Context(), accesslog.KindUser, login)
	// A person at a browser is the person, so their cookie holds every scope and names no agent
	// that acted for them. The cookie proved the login, so the actor is Proven.
	return model.Actor{Kind: "user", ID: login, Credential: personCredential, Proven: true}, true, nil
}

// credentialKind is the credential a request presents, as credentialOf names it.
type credentialKind int

const (
	// credentialSignIn is a request with no Authorization header, or a blank one, whose caller is
	// whoever the deployment's sign-in (Deps.Identity) reads it as, or nobody.
	credentialSignIn credentialKind = iota
	// credentialBrokerToken is an access token the secrets broker issued, under the DPoP scheme.
	credentialBrokerToken
	// credentialNoBearer is an Authorization header Dispatch reads no token from: a scheme other
	// than Bearer and DPoP, or either with no token. No credential matches it.
	credentialNoBearer
	// credentialSharedToken is the deployment's shared agent token (DISPATCH_AGENT_TOKEN).
	credentialSharedToken
	// credentialServiceToken is a bearer shaped as a JWT, where Dispatch verifies service-account
	// tokens (Deps.OIDC).
	credentialServiceToken
	// credentialPersonalToken is every other bearer, which only a personal token can be
	// (personalTokenActor).
	credentialPersonalToken
)

// credentialOf names the credential r presents, with the bearer token it carries where
// optionalActor reads one, in the order optionalActor resolves them. It is the one place that
// order is written: optionalActor resolves a request by it, and the read-only gate resolves a
// personal token before the route does by it too (resolvePersonalToken), so the two cannot
// disagree about which request presents one. It reads r's Authorization header and compares its
// bearer with the shared token's values (auth.MatchesSharedAgentToken, which logs a value on its
// way out), and asks no store, no sign-in and no verifier.
func (s *server) credentialOf(r *http.Request) (credentialKind, string) {
	if _, presented := ciphertoken.Presented(r); presented {
		return credentialBrokerToken, ""
	}
	token, present := auth.BearerToken(r)
	switch {
	case !present:
		return credentialSignIn, ""
	case token == "":
		return credentialNoBearer, ""
	case auth.MatchesSharedAgentToken(r, token, s.deps.AgentTokens):
		return credentialSharedToken, ""
	case s.deps.OIDC != nil && oidc.LooksLikeJWT(token):
		return credentialServiceToken, token
	}
	return credentialPersonalToken, token
}

// The two credentials every request of their kind shares. Each is a fact of the deployment
// rather than of one request — a browser's cookie holds every scope (model.Scopes: person,
// approve and p0), and the shared token and a service-account token hold none — and the cookie's
// is on the dashboard's hottest path, so allocating either per request would be waste. Nothing
// writes a Credential or appends to its Scopes: Holds reads, actScopes copies the slice header
// onto the act it records, and tokenScopes builds a set of its own.
var (
	scopelessCredential = &model.Credential{}
	personCredential    = &model.Credential{Scopes: model.Scopes}
)

// serviceTokenActor authenticates a JWT-shaped bearer as a Kubernetes pod's
// projected service-account token. A rejected token is a 401 of its own: it
// never falls through to the personal-token lookup, so OIDC_TOKEN_INVALID tells
// an operator the token was verified and refused rather than simply unknown. A
// token the verifier could not judge because its issuer has not been discovered
// is a 503 OIDC_ISSUER_UNAVAILABLE, never a 401: the caller retries rather than
// reads its token as refused.
func (s *server) serviceTokenActor(r *http.Request, token string) (model.Actor, bool, error) {
	claims, err := s.deps.OIDC.Verify(r.Context(), token)
	if errors.Is(err, oidc.ErrIssuerUnavailable) {
		return model.Actor{}, false, errorf(apicode.OIDCIssuerUnavailable,
			"the service-account token issuer cannot be reached; try again in a minute")
	}
	if err != nil {
		reason := oidc.Reason(err)
		// The class only. The error carries the token's own unverified iss and
		// aud, which an unauthenticated caller chooses: optionalActor runs
		// before any authorization, so logging them lets anyone write what they
		// like into the operator's log on every request.
		slog.Warn("dispatch: service-account token rejected", "reason", reason)
		return model.Actor{}, false, errorf(apicode.OIDCTokenInvalid,
			"service-account token rejected (%s)", reason)
	}
	accesslog.Note(r.Context(), accesslog.KindService, claims.Subject)
	// A credential that holds no scope, not the absence of one: a pod's projected token proves a
	// workload and no person, so it acts as nobody.
	return model.Actor{Service: &claims.Subject, Credential: scopelessCredential}, false, nil
}

// actorFrom is the actor a write records: the caller optionalActor resolved, or, for a bearer
// that proves no session of its own, the session its body names. The request's credential stops
// here (model.Actor.Recorded): a handler stores this actor and compares it with a stored one,
// which carries none.
func (s *server) actorFrom(r *http.Request, supplied *model.Actor) (model.Actor, error) {
	actor, present, err := s.optionalActor(r)
	if err != nil {
		return model.Actor{}, err
	}
	return recordedActor(r, actor, present, supplied)
}

// recordedActor is actorFrom for a caller that optionalActor already resolved: the caller, when
// present says the caller is a person at a browser, else the session that bearerSessionActor
// resolves, with no credential.
func recordedActor(r *http.Request, caller model.Actor, present bool, supplied *model.Actor) (model.Actor, error) {
	if !present {
		var err error
		if caller, err = bearerSessionActor(r, caller, supplied); err != nil {
			return model.Actor{}, err
		}
	}
	return caller.Recorded(), nil
}

// credentialProvesSession is whether the request's credential proved a session of its own - a
// broker-issued token, which the broker binds to one session - rather than a caller that must
// name its session in the body.
func credentialProvesSession(authenticated model.Actor) bool {
	return authenticated.Kind == "session" && authenticated.ID != ""
}

// actorNamesWriter is whether a request body names a writer at all: an actor carrying a kind or
// an id, either of which is the caller saying who writes. A body that names neither leaves the
// writer to the credential.
func actorNamesWriter(supplied *model.Actor) bool {
	return supplied != nil && (strings.TrimSpace(supplied.ID) != "" || strings.TrimSpace(supplied.Kind) != "")
}

// actScopes is the scopes an act records of credential: the ones of model.Scopes, which an act's
// reader may ask about (ActorAct.Holds; DISPATCH_SCOPES and ActorActSchema in @legion/contracts).
// An act records the credential's whole set, so the act of a personal token that holds p0 records
// p0, though no reader of a recorded act asks for it: they ask for approve alone.
// legion-status, which a Legion daemon's own broker token holds and holds alone, is the
// credential's leave to write a Legion issue's status (legion_status_scope.go), not a grant an act
// carries, so such a credential's act records no scope. No credential holds it beside another
// scope (model.Credential), so every other credential's scopes are recorded whole, with no copy.
func actScopes(credential *model.Credential) []string {
	if credential.Holds(model.ScopeLegionStatus) {
		return nil
	}
	return credential.Scopes
}

// bearerSessionActor resolves the acting session for a bearer caller: the caller names its own
// session in the request body, and what the token itself proved — a personal token's owner, a
// service token's verified subject — stays attached for attribution. Neither is ever taken from
// the body, which a caller controls. The session is the caller the access-log line names, since
// it is the one a reader of the log is looking for; the token's own proof is already noted.
//
// A credential that proved a session of its own — a broker-issued token, which the broker binds
// to one session — decides it instead, so such a caller need not name itself at all. A body
// actor is then only an agreement: one that names the same session is taken, for its Origin,
// which nothing else carries; one that names any other writer is 403 ACTOR_SESSION_MISMATCH,
// naming the session the credential proved, rather than silently recording the write as a
// session the caller merely asked for. Every credential that proves no session — a cookie, a
// personal token, a Kubernetes service-account token — keeps the rule above exactly.
func bearerSessionActor(r *http.Request, authenticated model.Actor, supplied *model.Actor) (model.Actor, error) {
	if credentialProvesSession(authenticated) {
		// A body that names no writer at all leaves the session to the credential; one that names
		// anything else than that same session is the mismatch.
		named := actorNamesWriter(supplied)
		if named && (supplied.Kind != "session" || strings.TrimSpace(supplied.ID) != authenticated.ID) {
			return model.Actor{}, errorf(apicode.ActorSessionMismatch,
				"this request's credential acts for session %s; its actor names another writer", authenticated.ID)
		}
		// Recorded: the actor a handler writes and compares carries no credential, as a stored
		// actor decoded from JSON carries none (model.Actor.Recorded). It keeps the Proven mark
		// brokerTokenActor set, with or without an owner, since the credential, not the body,
		// named this session.
		actor := authenticated.Recorded()
		if supplied != nil {
			actor.Origin = supplied.Origin
		}
		// The credential itself proved this session, and for a token the broker scoped to a
		// person it proved whose session it is too (brokerTokenActor sets Owner from the token
		// and never from a body). That pair is what R14 calls "a session the server itself
		// proved theirs", and the store ties the two with an alias_of tuple on the next write
		// (graphstore.aliases). The act names the session the credential proved, exactly as
		// actingPerson names the agent that acted for a person, and is SessionProven for the same
		// reason actingPerson's is: the credential, not the request, named that session. The
		// actor's kind and id are left as they were, so every stored author, every event and
		// every reader keeps the shape it has.
		//
		// A session named in a request body earns none of this: the branch below, which every
		// credential that proves no session of its own takes, records the session the caller
		// asked for, no act and no Proven mark, because an actor that merely claims a session
		// proves nothing about whose it is (R14).
		if actor.Owner != nil && *actor.Owner != "" && authenticated.Credential != nil &&
			authenticated.Credential.Session == authenticated.ID {
			actor.Act = &model.ActorAct{
				Session:       authenticated.ID,
				SessionProven: true,
				Scopes:        actScopes(authenticated.Credential),
			}
		}
		accesslog.Note(r.Context(), accesslog.KindSession, actor.ID)
		return actor, nil
	}
	if supplied == nil || supplied.Kind != "session" || strings.TrimSpace(supplied.ID) == "" {
		return model.Actor{}, errorf(apicode.ActorKind, "bearer callers require actor.kind session")
	}
	accesslog.Note(r.Context(), accesslog.KindSession, supplied.ID)
	return model.Actor{
		Kind:    "session",
		ID:      supplied.ID,
		Origin:  supplied.Origin,
		Owner:   authenticated.Owner,
		Service: authenticated.Service,
		// No Credential: this actor is one a handler records and compares, and a stored actor
		// was decoded from JSON, which carries none (model.Actor.Recorded). A layer that needs
		// the request's own credential reads it from optionalActor (callerHoldsScope).
		// Not Proven, whatever the body says: the body named this session and the credential
		// proved none.
	}, nil
}

// writeAuthenticationError answers a caller that did not resolve: 401 NO_IDENTITY, or 503
// SIGNIN_UNAVAILABLE for a person whose lapsed confirmation the sign-in issuer could not renew,
// with the code and message identity.Refusal gives each, as identity.WriteError renders them;
// anything else as writeHandlerError does. Only identity's own sentinels reach identity.Refusal,
// so a service-account token's issuer outage (serviceTokenActor's OIDC_ISSUER_UNAVAILABLE) never
// reads as the sign-in issuer's.
func (s *server) writeAuthenticationError(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(err, identity.ErrNoIdentity) || errors.Is(err, identity.ErrSignInUnavailable) {
		code, message := identity.Refusal(err)
		writeError(w, r, code, message)
		return
	}
	s.writeHandlerError(w, r, err)
}

func (s *server) requireAuthenticated(w http.ResponseWriter, r *http.Request) bool {
	if _, _, err := s.optionalActor(r); err != nil {
		s.writeAuthenticationError(w, r, err)
		return false
	}
	return true
}

func (s *server) requireActor(w http.ResponseWriter, r *http.Request, supplied *model.Actor) (model.Actor, bool) {
	actor, err := s.actorFrom(r, supplied)
	if err != nil {
		s.writeAuthenticationError(w, r, err)
		return model.Actor{}, false
	}
	return actor, true
}

// decodeOptionalJSON decodes the request body into dst when the request carries one, so a route
// whose body is optional (a cookie caller sends none; a bearer names its session in `actor`)
// accepts both. It writes the decode error and returns false on a malformed body.
func (s *server) decodeOptionalJSON(w http.ResponseWriter, r *http.Request, dst any) bool {
	if r.ContentLength == 0 {
		return true
	}
	if err := decodeJSON(r, dst); err != nil {
		s.writeHandlerError(w, r, err)
		return false
	}
	return true
}

// insufficientScopeChallenge is the WWW-Authenticate header RFC 6750 section 3.1 gives a refusal
// for a scope the credential does not hold. Both ways of writing that refusal go through it, so
// a caller cannot tell them apart by the challenge.
func insufficientScopeChallenge(scope string) string {
	return fmt.Sprintf("Bearer error=%q, scope=%q", "insufficient_scope", scope)
}

// refuseMissingScope answers 403 OAUTH_SCOPE_REQUIRED for one scope the request's credential
// does not hold, under the challenge RFC 6750 section 3.1 gives that refusal. writeError sets no
// header, so the header goes on here and the body through it, which keeps the refusal the same
// shape as every other.
func refuseMissingScope(w http.ResponseWriter, r *http.Request, scope, message string) {
	w.Header().Set("WWW-Authenticate", insufficientScopeChallenge(scope))
	writeError(w, r, apicode.OAuthScopeRequired, message)
}

// missingScopeError is refuseMissingScope as an error, for a check that cannot run at the gate
// because what it reads is known only once a row is loaded (recordAnswer's approval asks).
// writeHandlerError writes the challenge header from the error's scope, so such a refusal is the
// gate's own answer in every part a caller can see.
func missingScopeError(scope, message string) *apiError {
	return &apiError{code: apicode.OAuthScopeRequired, message: message, scope: scope}
}

// gateRouteScopes is the one place a route's OAuth scopes are enforced: register wraps every row
// that declares any (routeDecl.OAuthScopes) in it, ahead of the keyed, project and session
// layers, so the declaration is what decides and a handler restates nothing. What each
// credential holds is said once, on routeDecl.OAuthScopes. The first scope the credential lacks,
// in the order the row declares them, is 403 OAUTH_SCOPE_REQUIRED (refuseMissingScope); a caller
// that does not resolve at all answers through writeAuthenticationError, as every gate on this
// server does.
//
// The caller it resolved rides along (resolvedCallerKey), so no layer behind it verifies the
// same bearer twice or presents the same DPoP proof twice.
func (s *server) gateRouteScopes(scopes []string, handler http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		actor, human, err := s.optionalActor(r)
		if err != nil {
			s.writeAuthenticationError(w, r, err)
			return
		}
		for _, scope := range scopes {
			if !actor.Credential.Holds(scope) {
				refuseMissingScope(w, r, scope, fmt.Sprintf(
					"this request's credential does not hold the %s scope, which this route requires", scope))
				return
			}
		}
		handler(w, r.WithContext(context.WithValue(
			r.Context(), resolvedCallerKey{}, resolvedCaller{actor: actor, human: human})))
	}
}

// refuseLimitedToken is the one place a limited credential is held to what it may call: a
// read-only credential (model.Credential.ReadOnly) to the read class, a results-only one
// (model.Credential.ResultsOnly) to the routes that state ResultsScope, and an approve-only one
// (model.Credential.ApproveOnly) to the routes the approve list names. register wraps every route
// of the table in it, both versions' alike, with the mounted route, which carries all three: its
// read class (routeRow.Read: a row's own, or a route file's routeDecl.Read, which v1Route copies), whether
// a results token may call it (apiRoute.ResultsScope: a route file's routeDecl.ResultsScope,
// which no /api/v2 row states) and whether an approve-only token may (apiRoute.ApproveOnly, which
// applyApprovePolicy stamps); and GET /ws/live with the zero route, which the gate names GET
// /ws/live (liveSocketRoute) and which classes nothing as a read and states neither. It reads
// every credential that can be limited:
//
//   - A broker-issued token is already decided by decideBrokerToken, which runs outside it and
//     carries its decision on the context (resolvedCallerKey); verifying it again would present
//     the request's DPoP proof twice, and a proof is single use.
//   - A personal token is decided nowhere before the handler, so the gate resolves it once
//     through optionalActor and carries the result on the context, its error included, as
//     decideBrokerToken carries its own (resolvePersonalToken). It knows a personal token by the
//     classifier optionalActor resolves by (credentialOf), so it resolves every request
//     optionalActor would resolve as one. Every layer behind it then reads that result rather
//     than looking the token up again, so a token that did not resolve is answered by the layer
//     that answers it today, with the same refusal.
//   - A cookie, the deployment's shared token and a service-account JWT are never read-only, so
//     the gate resolves none of them: a cookie request costs it a context read and a look at an
//     Authorization header it does not carry, and the gate writes no people row.
//
// A caller whose credential is results-only, which only a broker-issued token's is, is answered
// 403 RESULTS_ONLY_TOKEN on every route that does not state ResultsScope (apiRoute.ResultsScope),
// and one whose credential is approve-only, likewise a broker-issued token's alone, 403
// APPROVE_ONLY_TOKEN on every route the approve list does not name (apiRoute.ApproveOnly), GET
// /ws/live among them for both, and next does not run. Then a caller whose credential is
// read-only (readOnlyCredential, which a results read reads the caller by too) and carries a cut
// (model.Credential.Cut) is answered 403 AS_OF_TOKEN_NOT_SERVED, naming the cut and the row, on
// GET /ws/live and on every read of kind asOfNoHistory: every read but GET /api/v1/whoami and GET
// /api/v2/me (asOfCaller) and the rows of kind answers (asOfAnswers), and next does not run: such
// a row holds no answer at a past time, and it must not answer the token with the present.
// Every other read-only credential is refused with 403 READ_ONLY_TOKEN on every row that is
// not a read (readWritesNothing), every live conversation read, and GET /ws/live.
// In each case next does not run. Other requests run next: whoami and GET /api/v2/me name the
// token's cut, and a row of kind answers answers as of it (asOfGate). The broker's verifier
// marks a credential as at most one of these three kinds (ciphertoken.shapeOf).
//
// No refusal carries a WWW-Authenticate challenge, unlike a missing scope's
// (refuseMissingScope): RFC 6750 Section 3.1 has the challenge name the scope a request needs,
// and no scope makes such a route the token's to call. Their codes are the contract a client
// reads, and the results and approve refusals' messages are the routes each list names, in words
// (resultsOnlyRefusal, and server.approveRefusal, which names both versions' routes).
func (s *server) refuseLimitedToken(route apiRoute, next http.HandlerFunc) http.HandlerFunc {
	read := route.Read.Writes == readWritesNothing
	// The socket passes the zero route (liveSocketHandler); every row states a pattern.
	name := liveSocketRoute
	if route.Pattern != "" {
		name = route.Method + " " + route.Pattern
	}
	// A cut holds no answer on the socket, nor on a read that holds no history (asOfNoHistory).
	// whoami and GET /api/v2/me (asOfCaller) name the cut, and a row of kind answers answers at it.
	refusesACut := name == liveSocketRoute || (read && route.Read.AsOf == asOfNoHistory)
	noPastAnswer := "; " + name + " holds no past answer"
	return func(w http.ResponseWriter, r *http.Request) {
		r = s.resolvePersonalToken(r)
		if !route.ResultsScope && resultsOnlyRequest(r) {
			writeError(w, r, apicode.ResultsOnlyToken, resultsOnlyRefusal())
			return
		}
		if !route.ApproveOnly && approveOnlyRequest(r) {
			writeError(w, r, apicode.ApproveOnlyToken, s.approveRefusal)
			return
		}
		if route.CreatesCredential && signInApproveRequest(r) {
			writeCredentialNeedsBrowser(w, r)
			return
		}
		credential := readOnlyCredential(r.Context())
		if credential == nil {
			next(w, r)
			return
		}
		if refusesACut && !credential.Cut.IsZero() {
			writeError(w, r, apicode.AsOfTokenNotServed, "this token reads Dispatch as of "+cutText(credential.Cut)+noPastAnswer)
			return
		}
		if !read || route.Read.RefuseReadOnly {
			writeError(w, r, apicode.ReadOnlyToken, readOnlyRefusal)
			return
		}
		next(w, r)
	}
}

// signInApproveRequest reports whether the resolved caller holds a confirmed box sign-in token.
func signInApproveRequest(r *http.Request) bool {
	credential := resolvedCredential(r.Context())
	return credential != nil && credential.SignInApprove
}

// writeCredentialNeedsBrowser is the refusal shared by the whole-route and state gates.
func writeCredentialNeedsBrowser(w http.ResponseWriter, r *http.Request) {
	writeError(w, r, apicode.BrowserSignInRequired,
		"this request presents a box sign-in token with approve; sign in to Dispatch in a browser to use this credential route")
}

// resultsOnlyRequest reports whether decideBrokerToken resolved r's caller to a results
// credential (model.Credential.ResultsOnly), read as approveOnlyRequest reads an approve-only
// one. The limited-token gate holds such a caller to the routes that state ResultsScope with it
// (refuseLimitedToken), and the project check to the one project its run writes the results of
// (withinProjectScope).
func resultsOnlyRequest(r *http.Request) bool {
	credential := resolvedCredential(r.Context())
	return credential != nil && credential.ResultsOnly
}

// resultsOnlyRefusal is the message of every 403 RESULTS_ONLY_TOKEN refuseLimitedToken answers:
// the routes that state ResultsScope, in words, in the order routes() mounts them (by pattern and
// then method). It is built once, at its first refusal, from the declarations themselves, which
// are all in routeRegistry before any request: so it names every such route a running Dispatch
// declares, and no other. Only a route file states ResultsScope, so every route it names is a
// /api/v1 route, and no /api/v2 route serves a results token.
var resultsOnlyRefusal = sync.OnceValue(func() string {
	return "this request's credential is a results token, which may call only the routes Dispatch's results list names (" +
		strings.Join(declaredRouteNames(func(route routeDecl) bool { return route.ResultsScope }), ", ") + "): nothing ran"
})

// declaredRouteNames is "<method> <pattern>" of every declared route that states, by pattern and
// then method (byPatternThenMethod).
func declaredRouteNames(states func(routeDecl) bool) []string {
	var listed []routeDecl
	for _, route := range routeRegistry {
		if states(route) {
			listed = append(listed, route)
		}
	}
	slices.SortFunc(listed, byPatternThenMethod)
	names := make([]string, len(listed))
	for index, route := range listed {
		names[index] = route.Method + " " + route.Pattern
	}
	return names
}

// readOnlyRefusal is the message of every 403 READ_ONLY_TOKEN refuseLimitedToken answers: one
// text that names no route, since the read class is the table's own and a refusal that listed it
// would be stale the day a row joins it.
const readOnlyRefusal = "this request's credential is a read-only token, which may call only the GET routes Dispatch classes as reads: nothing ran"

// liveSocketRoute is GET /ws/live as the limited-token gate names it.
const liveSocketRoute = http.MethodGet + " " + liveSocketPattern

// cutText is a cut (model.Credential.Cut) as Dispatch writes it, in the answers of GET
// /api/v1/whoami and GET /api/v2/me and in the refusal of a token that carries a cut: RFC 3339 in
// UTC, with every fractional digit it has.
func cutText(cut time.Time) string {
	return cut.UTC().Format(time.RFC3339Nano)
}

// resolvePersonalToken is r with its personal token resolved through optionalActor and carried on
// its context (resolvedCallerKey), its refusal included, where nothing has decided r's caller yet,
// the server has a store, and r presents a personal token as optionalActor reads it
// (credentialOf); any other r is answered as it is. optionalActor answers a later call with what
// this carried, so the token is looked up once a request, as a DPoP proof is presented once. A
// server with no store holds no personal token, so it resolves none here, and a row that takes no
// credential answers as it did before the gate rather than reach for a store it lacks.
//
// It resolves no other credential, though optionalActor would resolve any: none other can be
// read-only and undecided here, and resolving one would change the rows that take no credential
// (GET /api/v1, GET /api/v1/schema/blocks, GET /api/v2, GET /api/v2/block-schema), which never
// resolve their caller. A sign-in is read from the store, and some sign-ins record their person
// (Deps.Identity); the shared token and a service-account token name their caller on the
// access-log line, and the second is verified.
func (s *server) resolvePersonalToken(r *http.Request) *http.Request {
	if _, decided := r.Context().Value(resolvedCallerKey{}).(resolvedCaller); decided || s.deps.Store == nil {
		return r
	}
	if presented, _ := s.credentialOf(r); presented != credentialPersonalToken {
		return r
	}
	return s.withResolvedCaller(r)
}

// withResolvedCaller is r carrying its caller as optionalActor resolves it, its refusal included
// (resolvedCallerKey): optionalActor answers a later call with what this carried, and every layer
// behind and the handler read that result.
func (s *server) withResolvedCaller(r *http.Request) *http.Request {
	actor, human, err := s.optionalActor(r)
	return r.WithContext(context.WithValue(r.Context(), resolvedCallerKey{}, resolvedCaller{actor: actor, human: human, err: err}))
}

// asOfGate is the one place a request's as_of query parameter is read: register wraps every row
// of the table in it, with the mounted route, whose "<method> <pattern>" names it and whose read
// class (routeRow.Read) holds its as_of kind, the zero kind on every row that is not a GET row.
// It runs just inside the limited-token gate (refuseLimitedToken), which has resolved the caller
// (resolvedCallerKey) and refused a read-only token on every row outside the read class, and
// outside the row's scopes, the prefix layer, the stored-text check and the keyed layer.
//
// A caller whose credential carries a cut (model.Credential.Cut) reads at that cut, whatever
// as_of it sends, so the layer reads no as_of for it: on a row that answers as_of it runs next
// under the token's cut (serveAtCut), as it runs next under an as_of below, and on every other
// row it runs next as it is. The limited-token gate has already refused such a caller every row
// but whoami, GET /api/v2/me and the rows that answer as_of. The caller is already resolved: only
// a broker-issued token carries a cut, and decideBrokerToken resolves it before the limited-token
// gate.
//
// A row whose query the decoder reads (apiRoute.decoded: a /api/v2 row outside the INFRA-979
// tree) declares its query keys, and as_of is none of them: /api/v2 stands at main's freeze,
// which answered no read at a past time (dispatch://INFRA-4071/spec R2). So the layer reads no
// as_of of such a row's query, and the decoder refuses one 400 QUERY_KEY_UNKNOWN as it refuses
// every key the row does not declare (R4). For every other caller on every other row:
//
//   - A request sends as_of when a pair of its query names as_of: the pair's key, as sent or
//     decoded, is as_of. That holds for a pair that url.ParseQuery cannot decode, which it and
//     r.URL.Query() drop: a % that escapes nothing, an escape that is no hex, a semicolon. If the
//     layer read only what r.URL.Query() keeps, such an as_of would read as no as_of, and the row
//     would answer the present with no Dispatch-As-Of, or serve the present where it holds no
//     history.
//   - A request with no as_of runs next as it always did, whatever else in its query does not
//     decode. The layer reads no database and puts nothing on the context.
//   - A request that sends as_of to a row that does not answer it (asOfNoHistory, asOfCaller, and
//     every row that is not a GET row) is answered 400 AS_OF_NOT_SERVED, naming the row, and next
//     does not run. An as_of whose query does not decode gets the same answer: the row refuses
//     every as_of whatever its value, and the answer tells the caller what to change, to send it
//     no as_of.
//   - On a row that answers as_of (asOfAnswers), a query that names as_of and does not decode is
//     answered 400 INVALID_AS_OF: the pair that url.ParseQuery drops can be the as_of, or a second
//     one, so the layer cannot know which cut the caller asks for. Otherwise asof.ParseCut reads
//     the value and rounds it down to the microsecond. A value it cannot read, an as_of sent more
//     than once, and a cut later than the database's now() are answered 400 INVALID_AS_OF, and
//     next does not run. Any other cut goes on the context (asof.WithCut), and next runs under it
//     (serveAtCut): the store binds every statement that next sends under that context to the
//     cut, and refuses every write (store.Pool, asof.Bind), and every answer next writes names the
//     cut and the members it leaves out (pastAnswer). So the layer first resolves the caller, with
//     no cut on the context, where nothing has resolved it yet: a resolution can write the
//     caller's own bookkeeping (the people row a sign-in records, a membership's confirmation),
//     which is no write of the read. It carries the result on the context, its refusal included
//     (resolvedCallerKey), as resolvePersonalToken does, and every layer behind it and the
//     handler read that result (optionalActor).
func (s *server) asOfGate(route apiRoute, next http.HandlerFunc) http.HandlerFunc {
	name := route.Method + " " + route.Pattern
	answers := route.Read.AsOf == asOfAnswers
	queryDecoded := route.decoded()
	notServed := asOfParameter + ": " + name + " holds no history; it answers the present only"
	return func(w http.ResponseWriter, r *http.Request) {
		if credential := readOnlyCredential(r.Context()); credential != nil && !credential.Cut.IsZero() {
			if answers {
				serveAtCut(w, r, name, asof.CutAt(credential.Cut), accesslog.CutFromToken, next)
				return
			}
			next(w, r)
			return
		}
		if queryDecoded {
			next(w, r)
			return
		}
		// A pair names as_of only where the raw query holds as_of, or a percent-escape that can
		// decode to it, so a query that holds neither is not parsed here.
		if raw := r.URL.RawQuery; !strings.Contains(raw, asOfParameter) && !strings.Contains(raw, "%") {
			next(w, r)
			return
		}
		query, undecodable := url.ParseQuery(r.URL.RawQuery)
		values, sent := query[asOfParameter]
		if undecodable != nil && !sent {
			sent = queryNamesAsOf(r.URL.RawQuery)
		}
		if !sent {
			next(w, r)
			return
		}
		if !answers {
			writeError(w, r, apicode.AsOfNotServed, notServed)
			return
		}
		if undecodable != nil {
			writeError(w, r, apicode.InvalidAsOf, fmt.Sprintf(
				"as_of: the query names as_of and does not decode (%v): send a query in which each pair decodes", undecodable))
			return
		}
		if len(values) > 1 {
			writeError(w, r, apicode.InvalidAsOf, fmt.Sprintf(
				"as_of is in the request %d times: send one as_of", len(values)))
			return
		}
		cut, err := asof.ParseCut(values[0])
		if err != nil {
			writeError(w, r, apicode.InvalidAsOf, err.Error())
			return
		}
		// The database's present time, read once a request. The context carries no cut yet, so
		// the store sends the statement as it is written.
		var now time.Time
		if err := s.deps.Store.Pool.QueryRow(r.Context(), `select now()`).Scan(&now); err != nil {
			s.writeHandlerError(w, r, fmt.Errorf("read the database's present time to check as_of: %w", err))
			return
		}
		if cut.Time().After(now) {
			writeError(w, r, apicode.InvalidAsOf, fmt.Sprintf(
				"as_of %s is later than the database's present time, %s: a read at a past time answers only a time that is past",
				cut, cutText(now)))
			return
		}
		if _, decided := r.Context().Value(resolvedCallerKey{}).(resolvedCaller); !decided {
			r = s.withResolvedCaller(r)
		}
		serveAtCut(w, r, name, cut, accesslog.CutFromAsOf, next)
	}
}

// asOfParameter is the query parameter that asks a read for what existed at a past time.
const asOfParameter = "as_of"

// queryNamesAsOf reports whether a pair of the raw query raw names as_of: its key, as sent or
// decoded, is as_of. It reads the pairs that url.ParseQuery drops too. url.ParseQuery splits the
// pairs at & and drops each pair that holds a semicolon, so each part of such a pair between its
// semicolons is read as a pair here.
func queryNamesAsOf(raw string) bool {
	for pair := range strings.SplitSeq(raw, "&") {
		for part := range strings.SplitSeq(pair, ";") {
			key, _, _ := strings.Cut(part, "=")
			if key == asOfParameter {
				return true
			}
			if decoded, err := url.QueryUnescape(key); err == nil && decoded == asOfParameter {
				return true
			}
		}
	}
	return false
}

// actingPerson answers the person a request acts for, on a route gateRouteScopes has already
// held to the `person` scope. It names no scope of the route's own: the table decides those, and
// a handler that repeated them could drift from the row it serves. On a row the table gives the
// `person` scope, the refusal below is a backstop the gate makes unreachable. On the calls whose
// row declares no scope — `GET /api/v1/issues?pinned=true` (issue_queries.go), a reword of
// another session's ask (asks.go) and a follow for another session (ask_followers.go) — it is
// the only check of the scope, and those calls must not lose it.
//
// The actor it hands back is the person and not the agent beside them. Every route this opens
// reads the person from actor.ID (inbox.go, agent_tokens.go, ask_transitions.go), and three
// readers of what such a route records match on the actor being the person: the answers query
// (answerEventsQuery in asks.go), the event broker's notice (events.Broker.Notify) and the
// approval review read (docs/approval_review.go). A personal token's own actor carries no ID at
// all and a broker-issued token's is its session, so either would be recorded as somebody else.
// The person is the cookie caller's own login, and otherwise the owner the credential names,
// which is the one field every credential that holds a scope carries; the login is canonical
// (model.CanonicalLogin), the form everything that compares logins compares.
//
// The agent is not lost: Act names the credential that acted — its scopes, the personal token it
// is, the session a broker-issued token proved — so a write records which credential made it and
// not only whom it was made for. A browser's cookie names no agent, since the person themselves
// acted, and carries none. A credential that proved no session takes the one the `session` query
// parameter names where the caller gives it, the convention messages.go already reads; one that
// proved a session is refused a parameter naming another, 403 ACTOR_SESSION_MISMATCH, which is
// what bearerSessionActor answers the same disagreement in a body. On a /api/v2 route the
// parameter is the one the decoder read (requestSession, R4); on every other route it is read off
// the raw query, as it always was.
func (s *server) actingPerson(w http.ResponseWriter, r *http.Request) (model.Actor, bool) {
	actor, _, err := s.optionalActor(r)
	if err != nil {
		s.writeAuthenticationError(w, r, err)
		return model.Actor{}, false
	}
	if !actor.Credential.Holds(model.ScopePerson) {
		refuseMissingScope(w, r, model.ScopePerson, fmt.Sprintf(
			"this request's credential does not hold the %s scope, which this route requires", model.ScopePerson))
		return model.Actor{}, false
	}
	// Past that check the credential is not nil: Credential.Holds answers false for nothing at
	// all.
	credential := actor.Credential
	person := actor.ID
	if actor.Owner != nil {
		person = *actor.Owner
	}
	var act *model.ActorAct
	if credential.TokenID != "" || credential.Session != "" {
		session := credential.Session
		named := requestSession(r)
		if named != "" {
			if session != "" && named != session {
				writeError(w, r, apicode.ActorSessionMismatch, fmt.Sprintf(
					"this request's credential acts for session %s; its session parameter names another session", session))
				return model.Actor{}, false
			}
			session = named
		}
		act = &model.ActorAct{
			Session: session,
			// Only the session the credential itself proved; one a personal token's `?session=`
			// names is the caller's word.
			SessionProven: session != "" && session == credential.Session,
			TokenID:       credential.TokenID,
			TokenName:     credential.TokenName,
			Scopes:        actScopes(credential),
		}
	}
	// Proven: every credential that holds the person scope proves its person - the cookie its
	// login, a personal or broker-issued token the owner it names.
	return model.Actor{Kind: "user", ID: model.CanonicalLogin(person), Act: act, Proven: true}, true
}

// actSessionFromBody records on actor's act the session the request body names, for the
// person-scope handlers that decode a body actor: an ask's answer and decline (recordAnswer,
// recordDecline), its reword (rewordAsk), document reviews (recordArtifactReview,
// createArtifactReviewV2), the issue state (putUserState), an issue mark's write (planMarkWrite)
// and the follower routes (askFollowerActor). A credential that proved no session of its own -
// a personal token - names its agent nowhere else on a route whose body is
// already read, so the body's actor is taken for it, exactly as `?session=` is taken on every
// other route (actingPerson). A credential that did prove one - a broker-issued token - decides
// it, and a body naming another session is the disagreement bearerSessionActor and actingPerson
// both refuse, 403 ACTOR_SESSION_MISMATCH, rather than a write recorded as a session the caller
// merely asked for. The act keeps SessionProven only when the body names the session the
// credential proved; a session the body alone names is not proven.
//
// Only those routes read it: decodeJSON ignores a member the route's input struct does not
// declare (it logs the member at debug and decodes the rest), so a body actor on any other route
// is dropped unread and the caller's credential alone decides the act, and four of the mutating
// rows a person's scope opened are DELETEs with no body at all. A browser's actor names no agent
// (act is nil), so there is nothing for a body to name, and its body actor is ignored here as it
// always was.
func actSessionFromBody(w http.ResponseWriter, r *http.Request, actor model.Actor, supplied *model.Actor) (model.Actor, bool) {
	named := ""
	if supplied != nil && supplied.Kind == "session" {
		named = strings.TrimSpace(supplied.ID)
	}
	if actor.Act == nil || named == "" {
		return actor, true
	}
	if actor.Act.Session != "" && actor.Act.Session != named {
		writeError(w, r, apicode.ActorSessionMismatch, fmt.Sprintf(
			"this request acts for session %s; its actor names another session", actor.Act.Session))
		return model.Actor{}, false
	}
	// A copy, so a handler holding the actor actingPerson answered keeps the act it was given.
	act := *actor.Act
	act.SessionProven = act.SessionProven && act.Session == named
	act.Session = named
	actor.Act = &act
	return actor, true
}

// callerHoldsScope reports whether this request's credential holds one OAuth scope. It is the
// question every check inside a handler asks that a person's own credential must pass as the
// person at a browser passes it: taking a live holder's claim and releasing anyone's claim
// (issue_claim.go), following or unfollowing an ask for any session (ask_followers.go),
// rewording any ask (asks.go) and reading any direct conversation (messages.go). None of them
// can read it off the actor they hold: a bearer's recorded actor is the session it acts for,
// and actorFrom drops the credential from what it hands back (model.Actor.Recorded). A caller
// that does not resolve at all holds nothing, and the route's own gate answers it.
func (s *server) callerHoldsScope(r *http.Request, scope string) bool {
	actor, _, err := s.optionalActor(r)
	if err != nil {
		return false
	}
	return actor.Credential.Holds(scope)
}

// requireCallerScope refuses a request whose credential does not hold one scope, for a field
// that is not a route's own gate: the claim's `force` (issue_claim.go), which every
// authenticated caller may send and only a person's own credential may set. Where such a check
// passes a caller it lacks the scope for rather than refusing it, callerHoldsScope above is the
// predicate to read instead.
func (s *server) requireCallerScope(w http.ResponseWriter, r *http.Request, scope string) bool {
	actor, _, err := s.optionalActor(r)
	if err != nil {
		s.writeAuthenticationError(w, r, err)
		return false
	}
	if !actor.Credential.Holds(scope) {
		refuseMissingScope(w, r, scope, fmt.Sprintf(
			"this request's credential does not hold the %s scope, which this field requires", scope))
		return false
	}
	return true
}

// capExceededError names how far a text field is over its cap so one trim lands:
// "<field> is N characters over the M-character limit (L/M)". Lengths are UTF-16 units
// (itemblocks.Units16).
func capExceededError(field string, length, limit int) *apiError {
	return errorf(apicode.CapExceeded,
		"%s is %d characters over the %d-character limit (%d/%d)", field, length-limit, limit, length, limit)
}

// countExceededError is capExceededError for item counts (options, labels), under the code of the
// field it counts.
func countExceededError(code apicode.Code, field string, count, limit int) *apiError {
	return errorf(code,
		"%s is %d over the %d-item limit (%d/%d)", field, count-limit, limit, count, limit)
}

// blockBoundError is what a route answers an itemblocks.Check with: nil where the body broke no
// rule, else the refusal the typed error words, under the code that rule is refused by. A bound
// broken (itemblocks.CapExceeded names the block, itemblocks.CountExceeded the count) carries
// CAP_EXCEEDED, the code every cap refusal carries; a body holding an ask block
// (itemblocks.DecisionBlock) carries DECISION_BLOCK_IN_BODY, since what it is refused for is
// what it holds rather than how long it is. Every route that checks a body calls this one
// helper, so a route added later cannot word the same refusal differently.
func blockBoundError(err error) *apiError {
	if err == nil {
		return nil
	}
	var decision *itemblocks.DecisionBlock
	if errors.As(err, &decision) {
		return errorf(apicode.DecisionBlockInBody, "%s", err)
	}
	return errorf(apicode.CapExceeded, "%s", err)
}

func capExceeded(w http.ResponseWriter, r *http.Request, field string, length, limit int) {
	err := capExceededError(field, length, limit)
	writeError(w, r, err.code, err.message)
}

// requireUUIDPath rejects a `{id}` path value that is no id with 400 code, the kind's
// <KIND>_ID_INPUT, before it reaches a uuid column (where pgx would surface it as a 500). kind
// names the id in the message: "ask", "comment", "message", and the kinds idPathProblem words as
// whole uuids.
//
// The value it reads is the one the prefix layer left (resolveIDPrefixes): an id written as a
// unique prefix is already the whole id by the time this runs, and what reaches here is an id
// nothing carries or a value that is no id at all. So the refusal states the rule a caller can
// act on - a whole uuid, or a prefix of it long enough to name one item - rather than telling
// them to write the whole id, which is no longer what the route needs.
//
// A value uuid.Parse reads in one of its other spellings reaches here already rewritten to the
// canonical one: the prefix layer canonicalizes the {id} of every route that takes one
// (canonicalizeUUIDPath), so this parse only decides whether the value is an id at all.
func requireUUIDPath(w http.ResponseWriter, r *http.Request, kind string, code apicode.Code) bool {
	if _, err := uuid.Parse(r.PathValue("id")); err != nil {
		writeError(w, r, code, idPathProblem(kind))
		return false
	}
	return true
}

// idPathProblem is how a route refuses a path id that names nothing, worded once so every route
// that reads one says the same thing. An ask's, a comment's and a message's id is resolved from
// a prefix before a handler sees it (routeDecl.ID), so their rule is a whole uuid or a prefix of
// one long enough to name a single item. A handoff's and a thread's is not, so theirs is the
// whole uuid it has always been.
func idPathProblem(kind string) string {
	switch kind {
	case "ask", "comment", "message":
		return kind + " id must be a whole uuid or a unique prefix of 8 characters or more"
	}
	return kind + " id must be a full uuid"
}

// maxJSONRequestBytes is the most bytes of a JSON body a route reads when its body has no limit of
// its own (routeBody): the contract's bound, contracts.JSONRequestMaxBytes, which the dashboard
// holds a write of a priority's text within, as the int64 http.MaxBytesReader takes.
const maxJSONRequestBytes int64 = contracts.JSONRequestMaxBytes

type maxBytesDiscarder struct{}

func (maxBytesDiscarder) Header() http.Header             { return nil }
func (maxBytesDiscarder) Write(value []byte) (int, error) { return len(value), nil }
func (maxBytesDiscarder) WriteHeader(int)                 {}

// actorInput is the body of every route whose only input is who acts.
type actorInput struct {
	Actor *model.Actor `json:"actor"`
}

// decodeJSON decodes r's body, one JSON value of at most maxJSONRequestBytes, into value. A member
// value does not declare is ignored, because two builds of Dispatch serve one database while a
// release rolls out, and a body a newer build's client sends can reach the older build. A member
// whose loss would change what a request does therefore ships as a new route, never as a member.
// The ignored top-level members are logged at debug with the route (logUndeclaredMembers); the
// test hooks, which no other build calls, refuse them instead (decodeJSONTestHook, and
// refuseUndeclaredMembers for a hook that reads its body itself). A string the body holds
// anywhere that carries U+0000 is refused, naming where it stands (unstorableJSON).
func decodeJSON(r *http.Request, value any) error {
	return decodeJSONWithin(r, value, maxJSONRequestBytes, errJSONTooLarge)
}

// decodeJSONWithin is decodeJSON for a route whose body has a limit of its own (routeBody): a body
// past limit bytes is tooLarge, the 413 that route answers one with.
func decodeJSONWithin(r *http.Request, value any, limit int64, tooLarge *apiError) error {
	body, err := readJSONBody(r, value, limit, tooLarge)
	if err != nil {
		return err
	}
	logUndeclaredMembers(r, value, body)
	return nil
}

// decodeJSONBody is decodeJSON for a route that reads its body's bytes again for what the decoded
// value cannot say, such as whether a member was there at all (replaceFieldsRefusal); it answers
// them.
func decodeJSONBody(r *http.Request, value any) ([]byte, error) {
	body, err := readJSONBody(r, value, maxJSONRequestBytes, errJSONTooLarge)
	if err != nil {
		return nil, err
	}
	logUndeclaredMembers(r, value, body)
	return body, nil
}

// decodeJSONTestHook is decodeJSON for a route this tree alone calls: the test hooks, mounted only
// under Deps.TestHooksEnabled. No page or command of another build reaches one, so a member the
// hook does not declare is a mistake in the test that sent it, and is refused by name rather than
// ignored.
func decodeJSONTestHook(r *http.Request, value any) error {
	body, err := readJSONBody(r, value, maxJSONRequestBytes, errJSONTooLarge)
	if err != nil {
		return err
	}
	return refuseUndeclaredMembers(value, body)
}

// refuseUndeclaredMembers is decodeJSONTestHook's refusal on its own, for a test hook that reads
// its body itself and decodes it after: it answers the error naming the top-level members of body
// that value's type does not declare, and nil when it declares them all.
func refuseUndeclaredMembers(value any, body []byte) error {
	if undeclared := undeclaredMembers(value, body); len(undeclared) > 0 {
		return errorf(apicode.InvalidJSON, "the hook does not take: %s", strings.Join(undeclared, ", "))
	}
	return nil
}

// readJSONBody decodes r's body, at most limit bytes of it, into value and returns the bytes it
// read, for the caller to judge the members value does not declare by. A body past limit is
// tooLarge, the 413 the route answers one with. A string the body holds anywhere that carries
// U+0000 is refused (unstorableJSON).
func readJSONBody(r *http.Request, value any, limit int64, tooLarge *apiError) ([]byte, error) {
	body, err := readJSONBodyAllowingNUL(r, value, limit, tooLarge)
	if err != nil {
		return nil, err
	}
	if refusal := unstorableJSON("", body); refusal != nil {
		return nil, refusal
	}
	return body, nil
}

// readJSONBodyAllowingNUL is readJSONBody without its refusal of U+0000, for the routes that
// check what their body carries as another route checks it, under that route's name for it: the
// markdown round trips of both versions (decodeRoundTrip at /api/v1, and at /api/v2 the decoder,
// since both rows' bodies say TextChecked), the inline one refusing its text's U+0000 as the
// upload refuses its content's (postMarkdownRoundTrip) and the file one its bytes' as the upload
// refuses its file part's (documentTextRefusal). Each of the four ignores a U+0000 in a member its
// body does not declare.
func readJSONBodyAllowingNUL(r *http.Request, value any, limit int64, tooLarge *apiError) ([]byte, error) {
	if refusal := jsonContentTypeRefusal(r); refusal != nil {
		return nil, refusal
	}
	r.Body = http.MaxBytesReader(maxBytesDiscarder{}, r.Body, limit)
	var read bytes.Buffer
	decoder := json.NewDecoder(io.TeeReader(r.Body, &read))
	if err := decoder.Decode(value); err != nil {
		var maxBytes *http.MaxBytesError
		if errors.As(err, &maxBytes) {
			return nil, tooLarge
		}
		return nil, errorf(apicode.InvalidJSON, "invalid JSON body: %v", err)
	}
	if decoder.More() {
		return nil, errorf(apicode.InvalidJSON, "request body must contain one JSON value")
	}
	return read.Bytes(), nil
}

// WriteJSON writes body as the JSON response with the given status.
func WriteJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(body); err != nil {
		slog.Warn("dispatch: write json failed", "error", err)
	}
}

// errorBody is the body of every refusal writeError answers, on every route.
type errorBody struct {
	Code  string `json:"code"`
	Error string `json:"error"`
}

// writeError is the error writer of both API versions: it answers code as the version the
// mount put on the request names it (requestAPIVersion), with its v1 name and status on a
// /api/v1 route and its v2 ones on a /api/v2 route. A code the version does not answer - the
// zero Code, a code of the other version alone, or AnswerNotKept, whose status is the call's
// (writeErrorAt) - is the server's own mistake, answered 500 INTERNAL with the site that wrote
// it logged (renderCode). So a v2-only code written on a /api/v1 route answers 500: a handler or
// helper both versions share must never return or write a v2-only code (one /api/v1 alone answers
// likewise on /api/v2); a refusal only /api/v2 gives is decided on a path only /api/v2 takes.
func writeError(w http.ResponseWriter, r *http.Request, code apicode.Code, message string) {
	writeVersionedError(w, requestAPIVersion(r), code, 0, message)
}

// writeErrorAt is writeError for the code whose status is the call's (apicode.AnswerNotKept,
// the status of the first answer a keyed write could not keep): it answers that code at status,
// and any other code as writeError answers a code the version does not answer.
func writeErrorAt(w http.ResponseWriter, r *http.Request, code apicode.Code, status int, message string) {
	writeVersionedError(w, requestAPIVersion(r), code, status, message)
}

// writeVersionedError is writeError and writeErrorAt for a version given rather than read from a
// request, which the writer that refuses from inside a ResponseWriter needs: the drain holds
// no request, and the mount builds it with the route's version (drainingWriter.begin). status is
// the call's status for a code that takes one, and 0 for every other.
func writeVersionedError(w http.ResponseWriter, version apiVersion, code apicode.Code, status int, message string) {
	name, answered := renderCode(version, code, status)
	WriteJSON(w, answered, errorBody{Code: name, Error: message})
}

// refusalPair is the name and status the request's version answers code with, for a refusal
// whose body carries more than errorBody does (editPreconditionError, issueClaimedError and the
// like): the handler writes that body with this name and status, as writeError would write its
// own.
func refusalPair(r *http.Request, code apicode.Code) (string, int) {
	return renderCode(requestAPIVersion(r), code, 0)
}

// codePair is the name and status code answers with under version, and whether that version
// answers it at all. A code whose status is the call's answers with status 0 here.
func codePair(version apiVersion, code apicode.Code) (string, int, bool) {
	if version == apiV2 {
		return code.Name(), code.Status(), code.InV2()
	}
	return code.V1Name(), code.V1Status(), code.InV1()
}

// renderCode is the name and status code answers with under version. callStatus is the status
// of a code that takes its status from the call, and 0 for any other. A code the version does
// not answer, or one given a status it does not take (or not given the one it does), renders as
// INTERNAL 500, and the site that wrote it - the first caller outside the writers - is logged,
// since only the server's own code can be at fault.
func renderCode(version apiVersion, code apicode.Code, callStatus int) (string, int) {
	name, status, answers := codePair(version, code)
	if code.StatusFromCall() {
		status = callStatus
	}
	if !answers || code.StatusFromCall() != (callStatus != 0) {
		slog.Error("dispatch: a refusal was written with a code its API version does not answer",
			"code", code.String(), "version", int(version), "call_status", callStatus, "site", refusalSite())
		name, status, _ = codePair(version, apicode.InternalError)
	}
	return name, status
}

// refusalSite is the file and line of the first caller outside the error writers, for
// renderCode's log line.
func refusalSite() string {
	pcs := make([]uintptr, 16)
	frames := runtime.CallersFrames(pcs[:runtime.Callers(2, pcs)])
	for {
		frame, more := frames.Next()
		switch frame.Function[strings.LastIndex(frame.Function, ".")+1:] {
		case "renderCode", "writeVersionedError", "writeError", "writeErrorAt", "refusalPair", "writeHandlerError":
		default:
			return frame.File + ":" + strconv.Itoa(frame.Line)
		}
		if !more {
			return "unknown"
		}
	}
}

func encodeJSON(value any) ([]byte, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return nil, fmt.Errorf("encode JSON: %w", err)
	}
	return data, nil
}

func (s *server) appendEvent(ctx context.Context, tx pgx.Tx, event model.Event) (model.Event, error) {
	return s.deps.Events.Append(ctx, tx, event)
}

// appendCausingEvent is appendEvent for an event that causes a write of the node and tuple store
// made before it existed (graphstore.Uncaused): the event's append and the append of what that
// write stated under it, in one batch, the second naming the event's id as the id sequence left it
// (graphstore.LatestEvent). A route that writes as it goes pays one statement for the two, as
// it paid for the event alone.
func (s *server) appendCausingEvent(ctx context.Context, tx pgx.Tx, event model.Event, stated graphstore.Uncaused) (model.Event, error) {
	var appended model.Event
	err := store.RunWrite(ctx, tx, func(b *store.WriteBatch) error {
		if err := s.deps.Events.QueueAppend(b, event, func(written model.Event) { appended = written }); err != nil {
			return err
		}
		graphstore.QueueCaused(b, stated, graphstore.LatestEvent)
		return nil
	})
	return appended, err
}

// publish hands each event to the broker and then stores the display trees of the stored texts
// their payloads carry (storeEventDisplayTrees). ctx is the caller's own: a route's request
// context, which by here has committed and holds no connection of the pool, or a background
// writer's. A caller that publishes while its transaction is still open stores nothing, and loses
// no tree by it: such an event carries a text its own write already stored.
func (s *server) publish(ctx context.Context, events ...model.Event) {
	for _, event := range events {
		s.deps.Events.Publish(event)
	}
	s.storeEventDisplayTrees(ctx, events)
}

// clock is the clock the server's timers run on and the deploy routes and every route that judges
// an agent-state cutoff read their now from (Deps.Clock names each): Deps.Clock, clock.Real()
// where that is nil, for a server Register builds and for one built directly alike, so no server
// literal sets a clock.
// It is also the clock the server stamps the moments it dates itself with, rather than the
// database: a priority's acts (its create, its writes and its removal) and an issue's advances
// relation. A test that judges such a stamp sets Deps.Clock, through clocktest.WithNow where the
// server's timers must keep running on another clock, so its stamps and its timers read one clock,
// as they do in production.
func (s *server) clock() clock.Clock {
	if s.deps.Clock != nil {
		return s.deps.Clock
	}
	return clock.Real()
}

func (s *server) begin(ctx context.Context) (pgx.Tx, error) {
	if s.deps.Store == nil || s.deps.Store.Pool == nil {
		return nil, errorf(apicode.DatabaseUnavailable, "database unavailable")
	}
	tx, err := s.deps.Store.Pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin transaction: %w", err)
	}
	return tx, nil
}

// readyPool is the pool a route reads through before it opens its transaction, with the
// refusal begin would make when there is no database.
func (s *server) readyPool() (*store.Pool, error) {
	if s.deps.Store == nil || s.deps.Store.Pool == nil {
		return nil, errorf(apicode.DatabaseUnavailable, "database unavailable")
	}
	return s.deps.Store.Pool, nil
}

// lockIssue takes the issue's owner lock and returns its lifecycle status, closed or not. It is
// the lock requireOpenOwnerStatus takes, without the closed refusal, for the writes a closed
// issue still takes: a message, its deliveries and the agent's reply to one. The read is the
// statement after the lock, sent with it, so it sees a close the lock's previous holder
// committed while this one waited (store.LockOwnerAndRead).
func (s *server) lockIssue(ctx context.Context, tx pgx.Tx, key string) (string, error) {
	status, _, err := issueStatus(ctx, key, lockedOwnerRead(tx))
	return status, err
}

// issueStatusRead reads an issue's lifecycle status and whether it is open.
const issueStatusRead = `select status, closed_at is null from issues where key = $1`

// issueStatus is that read made through read: under the issue's owner lock for the check that
// decides (lockIssue, ownerStatus), and through the pool for the check a comment makes before
// its transaction opens, which reads exactly what the locked check will. It refuses nothing:
// each write that a closed issue refuses decides that from open.
func issueStatus(ctx context.Context, key string, read ownerRead) (string, bool, error) {
	var status string
	var open bool
	if err := read(ctx, store.IssueOwner(key), issueStatusRead, []any{key}, &status, &open); err != nil {
		return "", false, err
	}
	return status, open, nil
}

// closedWrite says, of one write that takes the owner's lock through ownerStatus, whether a
// closed issue takes it. A closed issue still takes a comment that is not a suggestion, a
// message, their deliveries and an agent's reply to one (takenWhenClosed); every other write that
// asks here -- an ask, a suggestion, an upload, a document edit and a named version (before the
// document service is called), a handoff, a review, an action on an existing comment -- is
// refusedWhenClosed. The writes that read the issue row for themselves never reach this and
// refuse on their own: a claim (issue_claim.go), a PATCH outside a closed issue's allow-list
// (issue_patch.go), a check result, which a closed issue takes for an after_merge or
// default_branch check (results.go), and a document rebuild with supplied markdown
// (artifact_rebuild.go), which the document service refuses with docs.ErrIssueClosed
// (docs/rebuild.go; writeHandlerError turns it into the same 409 ISSUE_CLOSED).
type closedWrite bool

const (
	takenWhenClosed   closedWrite = false
	refusedWhenClosed closedWrite = true
)

// errIssueClosed is the refusal of a write that a closed issue does not take.
var errIssueClosed error = errorf(apicode.IssueClosed, "issue is closed")

// refuseClosed is the one place the writes that take the owner's lock through ownerStatus refuse
// a closed owner: the locked checks (requireOpenOwnerStatus, lockCommentOwner, lockedComment) and
// the pooled pre-check a comment with mentions and an upload make before their transaction opens
// (refuseOwnerBeforeResolving) all decide here. It is not every closed-issue refusal the API
// makes: closedWrite names the writes that decide for themselves. open is what the owner's row
// read (ownerStatus, issueStatus): an issue is open until it closed, and a project document
// always is.
func refuseClosed(open bool, write closedWrite) error {
	if write == refusedWhenClosed && !open {
		return errIssueClosed
	}
	return nil
}

// namedVersionDiff is the diff a named version's event carries: from the version before it to it.
// Either may be the version this transaction has just queued (ledger), which the table holds only
// once Commit has run its insert, so each is taken from the ledger when it is that version, and
// read from the table otherwise (transactionVersionMarkdown). A previous version that stores no
// markdown - the file a document was before an upload made it one (storeArtifact), whose
// converting upload names its version when it carries a summary - is read as the empty text, so
// the diff is the whole of the named version.
func (s *server) namedVersionDiff(ctx context.Context, tx pgx.Tx, ledger *docs.Ledger, artifactID string, version model.Version) (*string, error) {
	if !version.Named || version.Number < 2 {
		return nil, nil
	}
	previous, found, err := transactionVersionMarkdown(ctx, tx, ledger, artifactID, version.Number-1)
	if err != nil {
		return nil, fmt.Errorf("load previous artifact version: %w", err)
	}
	if !found {
		return nil, nil
	}
	current, found, err := transactionVersionMarkdown(ctx, tx, ledger, artifactID, version.Number)
	if err == nil && !found {
		err = pgx.ErrNoRows
	}
	if err != nil {
		return nil, fmt.Errorf("load current artifact version: %w", err)
	}
	diff := text.UnifiedDiff(previous, current)
	return &diff, nil
}

// transactionVersionMarkdown is the markdown of version number of artifactID as tx sees it once its
// queue has run: the ledger's, when it is the version this transaction queued
// (docs.Ledger.PendingVersionMarkdown), else the stored row's, the empty text for a stored file
// version, which holds no markdown. False when neither holds it.
func transactionVersionMarkdown(ctx context.Context, tx pgx.Tx, ledger *docs.Ledger, artifactID string, number int) (string, bool, error) {
	if markdown, pending := ledger.PendingVersionMarkdown(artifactID, number); pending {
		return markdown, true, nil
	}
	var markdown *string
	err := tx.QueryRow(ctx, `
		select markdown from artifact_versions where artifact_id = $1 and number = $2
	`, artifactID, number).Scan(&markdown)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false, nil
	}
	return deref(markdown), err == nil, err
}
