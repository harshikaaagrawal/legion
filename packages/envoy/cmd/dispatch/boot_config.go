package main

import (
	"net/netip"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/auth"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow"
	mergecancel "github.com/sjawhar/envoy/internal/dispatch/mergewindow/cancel"
	"github.com/sjawhar/envoy/internal/dispatch/routes"
	"github.com/sjawhar/envoy/internal/roles"
	"github.com/sjawhar/envoy/listenfd"
)

type bootConfig struct {
	DatabaseURL string
	// AgentTokens is DISPATCH_AGENT_TOKEN parsed: every value the API accepts as the shared agent
	// token, the first the current one. Nil when the setting is unset or empty: the API then
	// accepts no shared agent token.
	AgentTokens *auth.SharedAgentTokens
	// ProjectOwnerFallback is DISPATCH_PROJECT_OWNER_FALLBACK, a lowercase email: the full member
	// the boot makes the owner of every project with no owner (store.EnsureProjectOwners); empty
	// gives none, and the boot then refuses to serve while a project has no owner.
	ProjectOwnerFallback string
	// ParentStatusRule is DISPATCH_PARENT_STATUS_RULE=on: main runs R25's one-time fix at boot
	// (api.RunParentStatusFixAtBoot), and the server it builds refuses a write that leaves a
	// parent's status out of line with its children's. Unset or off is false.
	ParentStatusRule bool
	// NewIssueLabel and NewIssueSession are DISPATCH_NEW_ISSUE_LABEL and
	// DISPATCH_NEW_ISSUE_SESSION: the label an issue the search bar files from a person's typed
	// words carries, and the session that issue is routed to and its first message is sent to.
	// Empty is a deployment that configured neither: the issue carries no label, and no
	// conversation is started on it.
	NewIssueLabel   string
	NewIssueSession string
	// SpecRoots is DISPATCH_SPEC_ROOTS: the issue keys of the roots of The Spec, separated by
	// commas (specRootsSetting), which main builds the form of The Spec from (api.NewSpecForm).
	// Empty names no root.
	SpecRoots     string
	EnvoyURL      string
	GitHubAPIBase string
	// VerdictAppID is DISPATCH_VERDICT_APP_ID or, when it is blank, DISPATCH_REVIEWER_APP_ID.
	// Configure the same App as the listener's ENVOY_VERDICT_APP_ID to keep its suites out of CI.
	// Set or empty, the CI reconcile pass records only the suites whose App can hold a head
	// (contracts.GithubSuiteCanHold).
	VerdictAppID string
	// ClosePullRequests is true only when DISPATCH_CLOSE_PULL_REQUESTS is set to on.
	ClosePullRequests bool
	// MergeWindowRepos is DISPATCH_MERGE_WINDOW_REPOS, the repositories whose merge window facts
	// the intake records, the merge window reconcile reads and the window's evaluator judges
	// (mergeWindowRepos); empty turns the window off.
	MergeWindowRepos []string
	// MergeWindowWorkerURL is DISPATCH_MERGE_WINDOW_WORKER_URL, the conflict worker the window's
	// evaluator asks (mergeWindowWorkerURL); set whenever MergeWindowRepos names a repository.
	MergeWindowWorkerURL string
	// MergeWindowQueueCaps is DISPATCH_MERGE_WINDOW_QUEUE_CAPS, each repository's queue cap, the
	// most entries its merge queue holds before the window's evaluator frees no more pull requests
	// (mergeWindowQueueCaps); a repository it does not name has no cap.
	MergeWindowQueueCaps mergewindow.QueueCaps
	// MergeWindowApprovalCheck is DISPATCH_MERGE_WINDOW_APPROVAL_CHECK and
	// DISPATCH_MERGE_WINDOW_APPROVAL_APP_ID, the approval check whose run by that App is approval
	// in a repository whose rules require it, as the window's evaluator judges
	// (mergeWindowApprovalCheck); Name "" when unset, every repository then in review mode.
	MergeWindowApprovalCheck mergewindow.ApprovalCheck
	// MergeGroupCancels is DISPATCH_MERGE_GROUP_CANCELS, the repositories and workflow files the
	// merge-group cancel acts on (mergeGroupCancels); empty turns the cancel off, and builds no
	// cancel App client (mergeGroupCancelClient). It is apart from MergeWindowRepos.
	MergeGroupCancels []mergecancel.Entry
	// CancelApp is the merge-group cancel's own App, the DISPATCH_CANCEL_APP_* settings
	// (cancelApp): set whenever MergeGroupCancels names an entry, and nil where no such setting is.
	CancelApp      *auth.AppConfig
	IdentityHeader string
	// IAPAudience is DISPATCH_IAP_AUDIENCE under DISPATCH_IDENTITY=iap: the audience
	// Identity-Aware Proxy signs each request's assertion for, which the assertion's aud must
	// name; empty under any other identity. IAPKeySetURL is where IAP's signing keys are read,
	// oidc.IAPKeySetURL, which no setting changes: a test points it at a key set it serves.
	IAPAudience  string
	IAPKeySetURL string
	// SignInIssuer, SignInClientID and SignInClientSecret, with exactly one of SignInGroup and
	// SignInDomain, configure Google sign-in (DISPATCH_SIGNIN_*): through a Cognito sign-in pool
	// for a group, or with Google directly for a Workspace domain; empty means no sign-in.
	SignInIssuer       string
	SignInClientID     string
	SignInClientSecret string
	SignInGroup        string
	SignInDomain       string
	NATSDisabled       bool
	// NATSReplicas is ENVOY_NATS_REPLICAS, the deployment's replica count for the stream and the
	// webhook redelivery bucket, and StreamMaxBytes is ENVOY_STREAM_MAX_BYTES, the stream's byte
	// limit or 0 for none set (bus.ParseNATSReplicas, bus.ParseStreamMaxBytes).
	NATSReplicas     int
	StreamMaxBytes   int64
	TestHooksEnabled bool
	// SettleDelay is how long a document waits after a live change before it settles, zero for the
	// document service's own default; only DISPATCH_TEST_SETTLE_DELAY, under the test hooks, sets it.
	SettleDelay time.Duration
	// MarkWait is how long a mark the browser says it wrote is waited for before the server
	// answers that the document does not hold it, zero for the document service's own 1 s; only
	// DISPATCH_TEST_MARK_WAIT, under the test hooks, sets it.
	MarkWait time.Duration
	// UnrecordedMarkTTL is how long a mark no row records is kept before the settlement sweep
	// expires it, zero for the document service's own minute; only
	// DISPATCH_TEST_UNRECORDED_MARK_TTL, under the test hooks, sets it.
	UnrecordedMarkTTL time.Duration
	// RouteRosterTTL is how long a stored listener answer serves issue reads' route_status, zero
	// for the server's own five seconds; only DISPATCH_TEST_ROUTE_ROSTER_TTL, under the test hooks,
	// sets it.
	RouteRosterTTL time.Duration
	// ListenerTakeoverWindow is how long a sender keeps trying a listener that is being replaced,
	// zero for the server's own twelve seconds; only DISPATCH_TEST_LISTENER_TAKEOVER_WINDOW, under
	// the test hooks, sets it.
	ListenerTakeoverWindow time.Duration
	// HorizonStallAfter is how long a pending event-horizon observation waits before the process
	// logs its stall warning, and HorizonWarnEvery how often every event-horizon warning repeats
	// - that stall warning, the failed-observation warning and the failed-persist warning - both
	// zero for the horizon's own five and thirty seconds; only DISPATCH_TEST_HORIZON_STALL_AFTER
	// and DISPATCH_TEST_HORIZON_WARN_EVERY, under the test hooks, set them, since a test whose
	// wait keys on the stall warning cannot sit out either.
	HorizonStallAfter time.Duration
	HorizonWarnEvery  time.Duration
	// EditNoticeQuiet is how long a document stays quiet after a person's last settled version
	// before its edit notice goes, zero for the document service's own 30 s; only
	// DISPATCH_TEST_EDIT_NOTICE_QUIET, under the test hooks, sets it.
	EditNoticeQuiet time.Duration
	// CIReconcileInterval is how often the CI reconcile pass runs, zero for cireconcile.Interval's
	// five minutes; only DISPATCH_TEST_CI_RECONCILE_INTERVAL, under the test hooks, sets it, since
	// no process-level test can wait five minutes for a pass.
	CIReconcileInterval time.Duration
	// CIReconcileAtStart makes the CI reconcile loop tick at startup instead of waiting one
	// interval. Only DISPATCH_TEST_CI_RECONCILE_AT_START=1, under the test hooks, sets it.
	CIReconcileAtStart bool
	// RedeliveryInterval is how often the webhook redelivery sweep runs, zero for
	// redeliver.Interval's two minutes; only DISPATCH_TEST_REDELIVERY_INTERVAL, under the test
	// hooks, sets it, since no process-level test can wait two minutes for a sweep.
	RedeliveryInterval time.Duration
	// DeliveryReconcileInterval is how often the delivery reconcile pass runs, zero for
	// delivery.ReconcileInterval's five minutes; only DISPATCH_TEST_DELIVERY_RECONCILE_INTERVAL,
	// under the test hooks, sets it, since no end-to-end test can wait five minutes for a pass.
	DeliveryReconcileInterval time.Duration
	// MaintenanceSweepInterval is how often the maintenance sweep runs - the Idempotency-Keys and
	// spent DPoP proofs past their windows, and the deliveries a process that died left owed -
	// zero for api.MaintenanceSweepInterval's minute; only
	// DISPATCH_TEST_MAINTENANCE_SWEEP_INTERVAL, under the test hooks, sets it, since no
	// process-level test can wait a minute for a pass.
	MaintenanceSweepInterval time.Duration
	// ProcessHeartbeat is how often this process stamps its row in the registry of live server
	// processes, zero for processes.HeartbeatInterval's five seconds; only
	// DISPATCH_TEST_PROCESS_HEARTBEAT, under the test hooks, sets it, and processes.LiveWindow
	// keeps its ratio of three beats to it, since no process-level test can wait a live window
	// and a heartbeat for a refusal to stand.
	ProcessHeartbeat time.Duration
	// SearchFillReadTimeout is the client's own deadline on each read of the keyword fill's
	// deferral line (searchFillTableHoldsRow), zero for the one searchFillBounds gives, four seconds
	// past the statement timeout; only DISPATCH_TEST_SEARCH_FILL_READ_TIMEOUT, under the test hooks,
	// sets it, so an end-to-end test can stage it past its run and leave each read to Postgres's own
	// timeouts, however slowly a loaded machine dials. resolveBootConfig refuses one that is not
	// past the statement timeout, so no setting orders the client's deadline before Postgres's.
	SearchFillReadTimeout time.Duration
	// CoverageFillTimeout bounds the whole fill of the search coverage counts in place of
	// embedqueue's own, zero for that; only DISPATCH_TEST_COVERAGE_FILL_TIMEOUT, under the test
	// hooks, sets it, so a test sees a fill reach its timeout without waiting a deployment's out.
	CoverageFillTimeout time.Duration
	// CoverageFillBackoff replaces embedqueue's initial 10 s retry bound so a test can see a
	// failed fill retried promptly. Zero keeps the default. Only DISPATCH_TEST_COVERAGE_FILL_BACKOFF,
	// under the test hooks, sets it.
	CoverageFillBackoff time.Duration
	// CoverageStatementTimeout bounds the search coverage route's statement in place of
	// embedqueue's 10 s, zero for that; only DISPATCH_TEST_COVERAGE_STATEMENT_TIMEOUT, under the
	// test hooks, sets it, so a test sees the route's 503 SEARCH_COVERAGE_TIMEOUT at once.
	CoverageStatementTimeout time.Duration
	// CoverageFillFailures is how many fills of the search coverage counts fail before their first
	// statement, zero for none; only DISPATCH_TEST_COVERAGE_FILL_FAILURES, under the test hooks,
	// sets it, so a test sees a failed fill logged and tried again.
	CoverageFillFailures int
	// SearchFillLockTimeout is the lock timeout of each read the keyword fill's deferral line makes
	// at boot (searchFillTableRows), zero for searchFillTableLockTimeout's five seconds; the
	// statement timeout and the client's deadline keep their margins past it (searchFillBounds).
	// Only DISPATCH_TEST_SEARCH_FILL_LOCK_TIMEOUT, under the test hooks, sets it, since a test whose
	// boot meets a locked or a slow table waits each bound out; resolveBootConfig refuses one below
	// searchFillTableLockTimeoutFloor.
	SearchFillLockTimeout time.Duration
	// SearchFillStandbyRetry replaces the keyword fill's interval between tries for its hold.
	// Zero keeps the default of 10 s. Only DISPATCH_TEST_SEARCH_FILL_STANDBY_RETRY, under the
	// test hooks, sets it, so an end-to-end test can watch for an unexpected fill over several retries.
	SearchFillStandbyRetry time.Duration
	// HTTPDrain is how long shutdown waits for the requests in flight before the document service
	// settles the documents owed with requests still running, zero for httpDrainBeforeDocuments'
	// eleven seconds; only DISPATCH_TEST_HTTP_DRAIN, under the test hooks, sets it, since a test
	// whose request holds the drain waits all of it out; resolveBootConfig refuses one longer than
	// httpDrainBeforeDocuments, so the document service's budget fits before the exit deadline.
	HTTPDrain time.Duration
	// ShutdownProbe bounds each health probe by which the shutdown learns that the database has
	// stopped answering, zero for production's: store.HealthProbeTimeout's two seconds, and
	// drainPollInterval between two; shutdownProbes turns it into the shutdown's silenceBounds. Only
	// DISPATCH_TEST_SHUTDOWN_PROBE_TIMEOUT, under the test hooks, sets it, since a test whose
	// database stops answering waits silentProbes probes out before the process exits;
	// resolveBootConfig refuses one longer than store.HealthProbeTimeout, which no probe runs past
	// whatever its context, so the setting can only shorten a probe.
	ShutdownProbe time.Duration
	// SearchFillReleaseTimeout bounds the keyword fill's release of its hold as the process stops
	// (textversions.Config.ReleaseTimeout), zero for the hold's renewal interval, five seconds; only
	// DISPATCH_TEST_SEARCH_FILL_RELEASE_TIMEOUT, under the test hooks, sets it, since a test whose
	// database stops answering at shutdown waits the release out. resolveBootConfig refuses one
	// longer than that interval (textversions.MaxReleaseTimeout), so it can only shorten the
	// release.
	SearchFillReleaseTimeout time.Duration
	// RateReadingBeforeReset sets how early the GitHub rate reading aims before a reset.
	// Zero keeps githubrate.BeforeReset; only DISPATCH_TEST_RATE_READING_BEFORE_RESET, under the
	// test hooks, sets it.
	RateReadingBeforeReset time.Duration
	// OIDCDiscoveryRetry replaces the first background wait and the spacing between failed
	// discovery attempts for both issuers. Zero keeps the production defaults. Only
	// DISPATCH_TEST_OIDC_DISCOVERY_RETRY, under the test hooks, sets it.
	OIDCDiscoveryRetry time.Duration
	// ListenerRosterUncached makes every read of the listener's session list ask the listener
	// rather than share the process's five-second copy; only DISPATCH_TEST_ROSTER_UNCACHED=1, under
	// the test hooks, sets it.
	ListenerRosterUncached bool
	// EmbedderOff builds no embedder, whatever DISPATCH_EMBEDDER and the AWS SDK's own variables
	// would have built: meaning search answers keyword-only and the embedding queue does nothing.
	// Only DISPATCH_TEST_EMBEDDER_OFF=1, under the test hooks, sets it.
	EmbedderOff bool
	// CreateStaged makes this process create each element its manifest stages for the next
	// version (pmdoc.CreateStagedForTest); only DISPATCH_TEST_CREATE_STAGED=1, under the test
	// hooks, sets it.
	CreateStaged bool
	// ReconcileAtStart makes the delivery reconcile run one pass as it starts rather than only after
	// its jittered first tick; only DISPATCH_TEST_RECONCILE_AT_START=1, under the test hooks, sets
	// it.
	ReconcileAtStart bool
	// HoldDecisionsStep keeps the server from running any phase of the decisions step
	// (docs.DecisionStep), at boot or on its tick, so a test driver's command entry point makes the
	// first move; only DISPATCH_TEST_HOLD_DECISIONS_STEP=1, under the test hooks, sets it.
	// kept for one release: decisions-step
	HoldDecisionsStep bool
	// ArchitectureImportAtStart makes the architecture import run one pass as it starts rather than
	// only after its jittered first tick; only DISPATCH_TEST_ARCHITECTURE_IMPORT_AT_START=1, under
	// the test hooks, sets it.
	ArchitectureImportAtStart bool
	// OIDCIssuer and OIDCAudience configure verification of projected
	// service-account tokens. Both set or neither; empty means no verifier.
	OIDCIssuer   string
	OIDCAudience string
	// AgentSecretsURL is DISPATCH_AGENT_SECRETS_URL, the secrets broker's API; empty means the
	// credential-request feature is off. AgentSecretsTokenFile is
	// DISPATCH_AGENT_SECRETS_ACCOUNT_TOKEN_FILE, the file holding Dispatch's own projected
	// Kubernetes ServiceAccount token (required when AgentSecretsURL is set). The file is read
	// by the broker client on each call, never here: a projected token rotates.
	AgentSecretsURL       string
	AgentSecretsTokenFile string
	// LegionStatusScope is DISPATCH_LEGION_STATUS_SCOPE=on. It turns on the refusal of three
	// writes of a Legion issue from a credential that holds neither the person scope nor
	// legion-status: a write of its status, the removal of its legion label, and a move that
	// leaves it under no labelled issue, but for the status write of the architect of an issue
	// above (api's legion_status_scope.go). Unset or off, it is false (api.Deps.LegionStatusScope).
	LegionStatusScope bool
	// ProofOrigins is DISPATCH_PROOF_ORIGINS read (proofOriginEntries): the origins Dispatch is
	// reached at beside DISPATCH_SERVER_URL's, each written scheme://host, which a broker token's
	// proof may name in its 'htu' (proofOrigins). Empty, unset, adds none.
	ProofOrigins []string
	// ServedOrigins is DISPATCH_SERVED_ORIGINS, the other addresses the server serves beside the
	// canonical origin, and FormerOrigins is DISPATCH_FORMER_ORIGINS, the addresses it served
	// before, each entry as weborigin.Parse returns it; nil for none (parseAddressLists,
	// checkServedOrigins). The router answers by both (routes.AppContextOptions), every reader of a
	// dashboard link reads a link at either as a reference (text.ServerOrigins: the document
	// service, the API, the form of The Spec, rebuild-refs and the backfill commands), and the
	// broker token check takes each served address as an origin a proof may name
	// (brokerTokenVerifier, proofOrigins).
	ServedOrigins []string
	FormerOrigins []string
	// ConversationFrameOrigins is DISPATCH_CONVERSATION_FRAME_ORIGINS, the https origins that may
	// frame an issue's conversation page, each as weborigin.Parse returns it; nil for none, which
	// leaves that page with no frame protection (parseConversationFrameOrigins,
	// checkConversationFrameOrigins). The router renders it (routes.AppContextOptions); every other
	// page refuses every frame whatever it holds.
	ConversationFrameOrigins []string
	// TrustedProxyRanges is DISPATCH_TRUSTED_PROXY_RANGES, the proxies whose X-Forwarded-For
	// Dispatch trusts (parseTrustedProxyRanges): the caller address the router resolves for every
	// request is read under them (routes.AppContextOptions, auth.ResolveForwardedAddress), which
	// the access log, the previous-token line and the broker token check's bucket key on
	// (auth.ForwardedAddress). nil when unset, which trusts none.
	TrustedProxyRanges []netip.Prefix
	// FileStoreBucket is DISPATCH_FILE_STORE_BUCKET: the bucket uploaded files are stored in,
	// gs://<bucket> for Cloud Storage or an S3 bucket's name (files.Open). Empty keeps them in
	// Postgres.
	FileStoreBucket string
	// ListenAddr is the address the server serves on: the inherited socket's own address with
	// DISPATCH_LISTEN_FD, else the one main binds, from DISPATCH_LISTEN_HOST and DISPATCH_PORT
	// (listenAddress). The dev sign-in fence checks this value, so what it checks is what serves.
	ListenAddr string
	// ListenSocket is the listening socket DISPATCH_LISTEN_FD names, inspected but not yet
	// adopted: main serves on it in place of binding ListenAddr. Nil when the variable is unset.
	ListenSocket *listenfd.Socket
	// PprofAddr is where the profiling listener binds, 127.0.0.1 and DISPATCH_PPROF_PORT
	// (pprofAddress); empty, nothing listens.
	PprofAddr string
	// MaxLiveRooms and MaxDocConnections are DISPATCH_MAX_LIVE_ROOMS and
	// DISPATCH_MAX_DOC_CONNECTIONS, the document service's room and connection caps; zero, unset,
	// is the service's own default.
	MaxLiveRooms      int
	MaxDocConnections int
	// DevSignIn (DISPATCH_DEV_SIGNIN=1) mounts GET /auth/_dev/signin behind the dev sign-in
	// fence; the signing key is then per process, or derived from DevSignInSharedKey.
	DevSignIn bool
	// DevSignInSharedKey is DISPATCH_DEV_SIGNIN_SHARED_KEY: under dev sign-in, the secret every
	// process of one local harness derives its cookie key from (sessionSigningKey), so they
	// accept each other's cookies. resolveBootConfig refuses it without dev sign-in.
	DevSignInSharedKey string
	// WebDist is DISPATCH_WEB_DIST: the dashboard directory to serve, or empty to find it from
	// the binary (defaultWebDistDir).
	WebDist string
	// RUM holds the dashboard settings and the server-only intake origin, nil when RUM is off.
	RUM *routes.RUMConfig
	// APIV1End is DISPATCH_API_V1_END, the instant /api/v1 ends, which the router holds the
	// /api/v1 paths to (routes.AppContextOptions.APIV1End); zero, unset, is no end.
	APIV1End time.Time
	// SigningKey is DISPATCH_SIGNING_KEY: the session cookie keys, the current one first, or the
	// empty set to keep one key in the data dir (sessionSigningKey).
	SigningKey auth.SigningKeys
	// InsecureCookie (DISPATCH_INSECURE_COOKIE set to anything) drops Secure from every cookie.
	InsecureCookie bool
	// EnvoyToken is ENVOY_TOKEN, the bearer every Envoy listener call sends.
	EnvoyToken string
	// EnvoyAccountTokenFile is ENVOY_ACCOUNT_TOKEN_FILE, the file holding Dispatch's own projected
	// Kubernetes service-account token for the listener's audience, which every listener call
	// reads and presents in EnvoyToken's place. The file is read by the listener client on each
	// call, never here: a projected token rotates.
	EnvoyAccountTokenFile string
	// EnvoyGoogleAudience is ENVOY_ACCOUNT_GOOGLE_AUDIENCE: on Google Cloud, the audience of the
	// identity token the metadata server mints for Dispatch's machine's service account, which
	// every listener call presents in EnvoyToken's place (envoy.WithGoogleIdentity); the listener's
	// ENVOY_OIDC_GOOGLE_AUDIENCE. At most one of it and EnvoyAccountTokenFile is set.
	EnvoyGoogleAudience string
	// RoleHolderWindows are the session windows a role route's holder is judged by
	// (ENVOY_SESSION_LIVE_WINDOW and ENVOY_SESSION_GONE_HORIZON, roleHolderWindows): what the
	// outbox's reader of the role and session buckets carries (roles.NewBuckets).
	RoleHolderWindows roles.Windows
	// SearchFillOff is DISPATCH_SEARCH_FILL=off: this process does not start the keyword fill
	// (textversions.Run), so it takes no hold and writes no row of search_text_versions or its
	// cursor. Unset or on, it starts the fill.
	SearchFillOff bool
	// SearchHedgeAfter is DISPATCH_SEARCH_HEDGE_AFTER (searchHedgeAfter): how long a search of the
	// present lets its meaning statement run before it starts its keyword statement beside it
	// (api.Deps.SearchHedgeAfter). Zero, unset, is no hedge.
	SearchHedgeAfter time.Duration
	// Embedder is where meaning search embeds text (DISPATCH_EMBEDDER and DISPATCH_AZURE_*),
	// checked whole; newEmbedder builds its client.
	Embedder embedderConfig
	// Answerer is where the server generates text (DISPATCH_ANSWERER, and the DISPATCH_AZURE_CHAT_*
	// or DISPATCH_CHAT_* settings of the place it names), checked whole; an empty Place is no
	// model configured, which the server says at boot rather than refusing to start.
	Answerer answererConfig
	// Writing is Rewrite and Define (DISPATCH_REVIEWER_RULES, the DISPATCH_REWRITE_DEFINE_MODEL_*
	// settings and DISPATCH_MODEL_DEPLOYMENT_QUOTAS) and a test process's stand-in model and test
	// models (DISPATCH_TEST_MODEL_URL and DISPATCH_TEST_MODELS*), checked whole.
	Writing writingSettings
}

// resolveBootConfig is the server's configuration from what the settings table read (env),
// checked before anything connects. It holds the settings main hands on as values; three groups
// reach their readers from env instead, through the table's lookup: the GitHub App credentials
// (loadAppCredentials), the envoy.json overrides (loadEnvoyConfig) and NATS's reach and nkey (the
// bus connects). A new setting goes wherever its reader takes it, and always into the table.
// A variable a release removed (removedSettings) refuses startup before anything else is read.
//
// It reads in three stages, in this order, and answers the first refusal: resolveBootCore, then
// resolveBootTestSettings, which reads the core's TestHooksEnabled, then resolveBootFeatures,
// which reads the core's listen, database, signing-key, NATS, test-hook and sign-in settings.
func resolveBootConfig(env settingValues) (bootConfig, error) {
	boot, err := resolveBootCore(env)
	if err != nil {
		return bootConfig{}, err
	}
	boot, err = resolveBootTestSettings(env, boot)
	if err != nil {
		return bootConfig{}, err
	}
	return resolveBootFeatures(env, boot)
}
