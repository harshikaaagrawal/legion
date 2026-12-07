// Command broker is the secrets broker: it enrolls agent sessions and pods, decides their secret
// requests by policy or, for a request that needs a person, on its own approval page, where the
// approver signs in to the broker itself (BROKER_SIGNIN_*), over a signed credential-request
// record, and releases granted values. Its HTTP API is documented at
// https://cybermonklabs.github.io/legion/broker/reference/api/. The broker opens no Dispatch ask
// and issues nothing in Dispatch: Dispatch's server lists pending requests and links each to the
// broker's page, and relays a machine login's decision with its typed code. The broker reads
// Dispatch in two places, each with its own projected ServiceAccount token: its model judge,
// whether an issue is open (BROKER_JUDGE_DISPATCH_URL), and its project reads, whether a person
// may see the projects a token names and which repositories a project's issues resolve to, which
// it relays to an edge listener (BROKER_PROJECT_ACCESS_URL).
package main

import (
	"cmp"
	"context"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"os/signal"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/google/uuid"
	"golang.org/x/oauth2"

	"github.com/sjawhar/envoy/internal/bus/signedrecord"
	"github.com/sjawhar/envoy/internal/cipher/answer"
	"github.com/sjawhar/envoy/internal/cipher/api"
	"github.com/sjawhar/envoy/internal/cipher/approval"
	"github.com/sjawhar/envoy/internal/cipher/awssdk"
	"github.com/sjawhar/envoy/internal/cipher/config"
	"github.com/sjawhar/envoy/internal/cipher/enroll"
	"github.com/sjawhar/envoy/internal/cipher/groups"
	"github.com/sjawhar/envoy/internal/cipher/hold"
	"github.com/sjawhar/envoy/internal/cipher/identity"
	identityboot "github.com/sjawhar/envoy/internal/cipher/identity/boot"
	"github.com/sjawhar/envoy/internal/cipher/judge"
	"github.com/sjawhar/envoy/internal/cipher/leasetime"
	"github.com/sjawhar/envoy/internal/cipher/logmask"
	"github.com/sjawhar/envoy/internal/cipher/machine"
	"github.com/sjawhar/envoy/internal/cipher/natscallout"
	"github.com/sjawhar/envoy/internal/cipher/oauth"
	"github.com/sjawhar/envoy/internal/cipher/oauthstore"
	"github.com/sjawhar/envoy/internal/cipher/oauthwire"
	"github.com/sjawhar/envoy/internal/cipher/policy"
	"github.com/sjawhar/envoy/internal/cipher/projectaccess"
	"github.com/sjawhar/envoy/internal/cipher/projectrepos"
	"github.com/sjawhar/envoy/internal/cipher/proof"
	"github.com/sjawhar/envoy/internal/cipher/proxy"
	"github.com/sjawhar/envoy/internal/cipher/proxyrules"
	"github.com/sjawhar/envoy/internal/cipher/record"
	"github.com/sjawhar/envoy/internal/cipher/requests"
	"github.com/sjawhar/envoy/internal/cipher/reread"
	"github.com/sjawhar/envoy/internal/cipher/secrets"
	"github.com/sjawhar/envoy/internal/cipher/secretstore"
	"github.com/sjawhar/envoy/internal/cipher/secretstore/backends"
	"github.com/sjawhar/envoy/internal/cipher/settingsfields"
	"github.com/sjawhar/envoy/internal/cipher/store"
	"github.com/sjawhar/envoy/internal/cipher/wake"
	"github.com/sjawhar/envoy/internal/cipher/wire"
	"github.com/sjawhar/envoy/internal/ciphertoken"
	"github.com/sjawhar/envoy/internal/metrics"
	"github.com/sjawhar/envoy/internal/oidc"
	"github.com/sjawhar/envoy/internal/redact"
)

// buildCommit is the legion commit this binary was built from. The image build stamps it
// (packages/envoy/docker/Dockerfile passes its LEGION_COMMIT build argument through -ldflags -X,
// and refuses anything but a full commit sha), as it stamps cmd/dispatch's.
var buildCommit string

// buildRelease is the build the broker's Dispatch reads name themselves by (judge.Dispatch,
// projectaccess.Client's and projectrepos.Client's Commit): the stamped buildCommit, else the
// vcs.revision Go records in a build from a checkout (scripts/dev-broker.sh builds with no
// -ldflags), else empty, which a reader names `(devel)`. The Envoy image is released as a
// build of one commit, and its version is decided after the image is built, so the commit is the
// release the broker can name.
func buildRelease() string {
	if buildCommit != "" {
		return buildCommit
	}
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, setting := range info.Settings {
			if setting.Key == "vcs.revision" {
				return setting.Value
			}
		}
	}
	return ""
}

// machineLoginPendingTTL bounds how long a typed-code machine login waits for a human to decide
// it before the Sweeper expires it. Not a BROKER_* config knob (the shared broker contract's
// Configuration deltas name none for it): 15 minutes comfortably covers the "look at the
// terminal, type the code" UX the confirmation-code flow is built around.
const machineLoginPendingTTL = 15 * time.Minute

// agentSecretPendingTTL bounds how long an agent_secret request waits for approval before the
// Sweeper expires it. Unchanged from the pre-v9 poller's own hardcoded value.
const agentSecretPendingTTL = 12 * time.Hour

// policyRefresh is how often the broker rereads the namespace: every agent secret's owner and tier
// tags, its key, and whether it has a current value.
const policyRefresh = 5 * time.Minute

// rereadListenWait bounds how long the bind waits for the reread listener's first successful
// LISTEN. What it waits on is pglisten.Listener's OnConnected, which runs only once the LISTEN
// statement itself has returned, so while this waits the pod either becomes one the fan-out can
// reach or the bound runs out: a pod whose dial or whose LISTEN failed waits the whole of it,
// logs one warning and serves anyway, which is the other half of what the bound is for - it is
// what keeps a database that takes the connection and then says nothing from holding the boot.
//
// Five seconds is insurance, not a figure a boot spends: in twenty measured boots the LISTEN was
// in place before the wait was reached at all. What a boot that did reach it loses is the
// notifications sent in that window, which costs that one pod its own five-minute reload
// (policyRefresh) and nothing else.
const rereadListenWait = 5 * time.Second

// oauthSecretTimeout bounds oauthstore.Store.Secret, one of the boot calls that run after the
// bind: an insert ... on conflict do nothing and a select on a one-row table. It needs a bound
// of its own because it runs on serving, which no signal cancels - a pod the load balancer may
// already be sending requests to has to drain rather than die mid-request - and a hang there is
// a pod holding a bound listening socket with no srv.Serve behind it until the kubelet's SIGKILL
// at the end of the grace period. Ten seconds is far above any contention two statements against
// a one-row table ever meet, and far below the 60-second shutdownTimeout the grace period
// already has to cover, so it can only fire on a database that has stopped answering.
//
// The headroom is measured, not assumed. Two sessions running these two statements at the same
// moment against a fresh database - the contention a cold two-pod boot makes on
// oauth_provider_secret, where both pods insert the row and one of them loses - take 2.7-6.3 ms
// for the session that waits and 0.8-1.5 ms for the one that does not, over five runs: three
// orders of magnitude inside this bound. The caveat belongs with the figure. That was measured
// with psql against a one-row table of the same shape rather than through the broker's own pgx
// call on the migrated schema, so it is the order of magnitude of the contention and not the
// whole cost of the call. oauth_secret_timeout_test.go measures the call itself, and asserts a
// margin rather than a duration.
const oauthSecretTimeout = 10 * time.Second

// oauthSecretReadTimeout is oauthSecretTimeout in the broker's time unit (config.Config.TimeUnit):
// 10 s where no test sets BROKER_TEST_SECOND, and ten of its units where one does.
func oauthSecretReadTimeout(cfg config.Config) time.Duration {
	return time.Duration(oauthSecretTimeout/time.Second) * cfg.TimeUnit()
}

// clientCheckInterval is how often the broker asks its sign-in provider whether that provider
// still accepts the broker's own client, after the pass it takes at boot. An hour is what the
// answer is worth: a client is deleted or its secret rotated by a person doing it deliberately,
// and the cost of hearing an hour late is an hour of a status page that is out of date, against
// one token request per pod per hour at the provider.
const clientCheckInterval = time.Hour

func main() {
	// The broker's logging (setUpLogging): every line of slog and the log package, masked.
	setUpLogging(os.Stderr)
	// A subcommand is read before flag.Parse, and serves nothing: it is the whole of what this
	// process does. Reading it here is what makes an older image refuse `broker end-sessions`
	// rather than fall through to serving - and so to migrating the database - when a
	// deployment asks it for a subcommand it does not have (cmd/dispatch's own precedent:
	// prepareStartup in cmd/dispatch/startup_preflight.go calls runSubcommand first).
	if len(os.Args) > 1 {
		os.Exit(runSubcommand(context.Background(), os.Args[1:], os.Stdout, os.Stderr))
	}
	// The broker takes no flags; parsing refuses any flag given rather than ignoring it.
	flag.Parse()

	ctx, stopNotify := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopNotify()
	// again carries this process's signals, registered here before any boot work rather than
	// inside the drain where it used to be, and held for the life of the process: so "stop it
	// now" works throughout. signal.NotifyContext's own relay goroutine returns as soon as it has
	// cancelled ctx, while its channel stays registered, so without this registration every
	// signal after the first was swallowed instead of taking SIGTERM's default disposition -
	// kill -TERM twice did nothing at all until the boot had finished. Room for two, because
	// "stop it now" is two signals in quick succession and signal.Notify drops what a full
	// channel cannot take.
	again := make(chan os.Signal, 2)
	signal.Notify(again, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(again)
	// serveStarted is closed once the socket is bound and srv.Serve is about to take it, and
	// drainNow is how the watchdog below hands a second signal to the drain. The watchdog is
	// again's only reader, and it decides once, from serveStarted's state, who a second signal
	// belongs to (secondSignalFindsServing): the drain, through drainNow, or the watchdog's own
	// exit. Room for one, so that handing it over never blocks on a drain that is not reading
	// yet - there is never a second hand-over to make room for.
	serveStarted := make(chan struct{})
	drainNow := make(chan struct{}, 1)
	go func() {
		if secondSignalFindsServing(again, serveStarted) {
			// Serving: ending the drain rather than the process is right once there are
			// in-flight requests for srv.Shutdown to finish.
			drainNow <- struct{}{}
			return
		}
		// A second signal read before serveStarted had closed. Some of the boot runs on a
		// context no signal cancels, and all of it runs with no health endpoint answering, so
		// an operator who has asked twice is owed an exit rather than a process that runs on to
		// bind a socket and drain a server that never served. The lines logged above this one
		// say how far the boot had got; the status is non-zero because this is a boot that did
		// not finish, not a clean stop.
		//
		// The line says what the check established and not what the exit finds: main may close
		// serveStarted and start srv.Serve in the two statements between the two, so "had not
		// begun serving when the second signal was read" is true where "has served nothing"
		// would be a claim about an instant this goroutine never observes.
		slog.Error("broker: a second signal arrived while the broker was still starting up, so it is stopping without a drain: it had not begun serving when that signal was read")
		os.Exit(1)
	}()

	cfg, err := config.Load(os.Getenv)
	fatal(err)
	// The store's registry entry: which store this broker reads, and whether it is a development
	// store (the memory store), the one kind with which a local run's settings start.
	storeBackend, err := backends.Lookup(cfg.Secrets.Store())
	fatal(err)
	fatal(refusePortZeroPublicURLInProduction(cfg.PublicURL, storeBackend))
	fatal(refuseHTTPEdgeURLsInProduction(cfg.EdgeURL, cfg.EdgeMachineLoginURL, storeBackend))
	// And, in the same breath, the airlock's test-only settings: every one of them is a local
	// run's, so a production start that names any of them is refused here rather than running
	// a broker that mints against a stand-in or dials an address no production proxy may.
	fatal(refuseAirlockTestSettingsInProduction(cfg, storeBackend))
	fatal(refuseTestTimeUnitInOrdinaryBuild(cfg, testTimeUnitAllowed))
	// And the NATS writer hold's switch, in the same breath: BROKER_NATS_HOLD_READ on without the
	// operator who writes the hold row, or without the keys it is signed by, would have the auth
	// service refuse every client of the hub for good, so it refuses this start instead, before
	// anything is migrated. A start with the switch on and no row is no refusal.
	fatal(refuseHoldReadWithoutOperator(cfg))
	// The profiles, read here beside the port-0 refusal: before the database is migrated, before
	// the socket is bound and before anything reaches for AWS, so a pod given a file it cannot
	// read or cannot serve refuses to start instead of running without the profiles its operator
	// believes are in force. The file is read once; a change to it rolls the pods. The file's own
	// part of the airlock's rules is its kinds and its dpop blocks (FileRules); which secret is
	// behind which kind is its proxy tag, which every policy load reads again, so the proxy port
	// and every release read the rules from the live policy (requests.Machine.AirlockRules).
	profiles, err := readProfiles(cfg.ProfilesFile, serviceNames(cfg))
	fatal(err)
	fileRules := profiles.FileRules()
	// Each kind's own placeholder prefix joins the log mask's before anything binds or serves: a
	// placeholder opens the proxy port, so one of a kind's prefix, which a command can write into
	// a path or a header the broker logs, is masked as the default prefix's is.
	kindPrefixes := make([]string, 0, len(fileRules.Kinds))
	for _, k := range fileRules.Kinds {
		kindPrefixes = append(kindPrefixes, k.PlaceholderPrefix)
	}
	logmask.AddPrefixes(kindPrefixes)
	// The airlock runs only for a file that declares a kind or holds a dpop block, so its
	// settings are required only then, and refused the same way: a deployment whose file holds
	// neither, such as one that serves GitHub Apps through profiles alone, needs no proxy, no
	// certificate authority and no cluster ranges, and binds no proxy port.
	proxied := config.AirlockSubjects(fileRules)
	fatal(cfg.RequireAirlock(proxied))
	// The dpop blocks, checked on every broker whatever capabilities it grants
	// (config.ResultsEntryRules, config.ProxyMintedRules): every broker with an airlock port serves
	// every minted grant of the database it shares, so a pod that grants none still sends a
	// grant's token, and a proof of its own key, to every host a dpop block binds. Result entries
	// need the results profile DISPATCH_RESULTS_TOKEN, whose kind, dpop, the profiles parser holds
	// it to (policy.ParseProfiles); each dpop block binds one exact host, a private destination's,
	// with an allow list, in Authorization alone, and no kind binds that host; each destination
	// needs a dpop block to bind its host.
	// Whether any provider lists runs that write results is the registry's to answer, since no
	// package outside it names a provider (identity/boot's ResultWorkflows).
	fatal(config.ResultsEntryRules(fileRules, cfg.Identity.ResultWorkflows()))
	fatal(config.ProxyMintedRules(fileRules, cfg.ProxyPrivateUpstreams))
	// And the results entry this broker grants and serves result grants under (resultEntryDigest):
	// the profile and the destination the checks above passed, hashed once, which the token
	// endpoint records in each grant it makes and the results kind compares each grant with.
	entryDigest := resultEntryDigest(profiles, cfg.ProxyPrivateUpstreams)
	// The approve capability, from the dpop block named oauth.ApproveName: a person's sign-in is
	// traded for its placeholder, and the proxy mints a token for the grant on each pod at the
	// grant's first allowed request there, and again there after the policy version moves, and
	// spends it while the grant lives. A file with no such block serves none.
	approve, approveServed := approveCapabilityOf(profiles, fileRules, cfg.ProxyPrivateUpstreams)
	logApproveCapability(approve, approveServed)
	// And the proxy's certificate authority, built in the same breath and refused the same way.
	// With BROKER_PROXY_CA_POOL it starts with no certificate and asks the pool for this pod's
	// intermediate at once, beside the rest of the boot, renewing it for as long as the process
	// runs; until the first answer it signs nothing and GET /healthz answers 503 NO_INTERMEDIATE.
	// Without the pool it is the mounted pair, and the last thing about the airlock that can
	// refuse a boot - a file that is not a certificate, a key that is not that certificate's, a
	// chain that reaches no root, or a certificate that could sign no trusted leaf for a bound
	// host would leave every such handshake failing for every command, found out one command at
	// a time - so it is read before the database is migrated, before the socket is bound and
	// before anything reaches for AWS. nil for a deployment with no airlock, which binds no proxy
	// port. What a release hands the command is the authority's roots (ReleaseRoots), encoded from
	// the certificates this process signs under rather than read out of a file again, so a file
	// that held a key beside its certificate hands every command nothing more.
	var airlockCA *proxy.Authority
	if len(proxied) > 0 {
		airlockCA, err = proxyAuthority(ctx, cfg, fileRules)
		fatal(err)
	}
	// And the extra roots the proxy verifies a service's certificate against on its own calls
	// upstream, which a local stack points at the certificate of its stand-in services. It is
	// read here with the files above and refused the same way: a file that is not a
	// certificate would leave every bound host's call failing.
	airlockTestUpstreamRoots, err := readAirlockTestUpstreamRoots(cfg.AirlockTestUpstreamCAFile)
	fatal(err)
	// The proxy port's own server, built far below once the boot has bound its socket, and none
	// for a deployment with no airlock. It is declared here, and held in a pointer read and
	// written atomically, because the two reread paths below — this pod's own, and a peer's
	// notification — are wired before it is built: the listener's goroutine is already running
	// when it is stored, so the store and those reads are on different goroutines.
	var airlockProxy atomic.Pointer[proxy.Server]
	// dropAirlockName is what one reread of a secret's name does to the proxy, for each name the
	// reread moved the value of (policy.Lookup.Moved): it drops that name's value from every
	// grant the proxy holds values for, so the next request of such a grant reads the value again
	// and mints again from it. The reread of the name is the signal for a stored value, not the
	// policy version: a new version of a secret's value moves neither the policy's version nor
	// the set of names it serves, so nothing else this process sees says that the value the proxy
	// is holding is the old one. Nothing to do when there is no proxy, which is both a deployment
	// with no airlock and the window between the listener starting and the proxy being built.
	dropAirlockName := func(name string) {
		if proxy := airlockProxy.Load(); proxy != nil {
			proxy.DropName(name)
		}
	}
	// The whole stop budget, logged as soon as the configuration naming its first half is loaded,
	// because a deployment's terminationGracePeriodSeconds has to cover it and nothing in this
	// repository can check that it does: the guard this repository would otherwise write — a test
	// in the owning module reading the dependent's rendered manifest — cannot cross repositories,
	// since the Deployment and its grace period live in the deployment's own repository. This line
	// and the operator documentation are that guard's replacement, so total is the figure an
	// operator transcribes: the grace period must cover it in addition to any preStop pause the
	// deployment adds, because the pause and this drain are both paid out of the one grace period.
	drain := time.Duration(cfg.DrainSeconds) * time.Second
	slog.Info("broker stop budget", "drain", wholeSeconds(drain), "shutdown", wholeSeconds(shutdownTimeout),
		"total", wholeSeconds(drain+shutdownTimeout))
	// How the broker signs in to its database, logged before anything reaches for AWS or the
	// database, so an operator reads it from the log rather than the task's environment: rds-iam
	// when each connection signs in with an RDS IAM token the broker mints, and password when it
	// signs in as BROKER_DATABASE_URL and libpq's defaults say (a password in the URL, PGPASSWORD or
	// a passfile, or none for a server that trusts the client).
	signIn := "password"
	if cfg.DatabaseIAM {
		signIn = "rds-iam"
	}
	slog.Info("database sign-in", "method", signIn)
	// Who a person signs in to the approval page as, logged once at boot, or that nobody does
	// (BROKER_SIGNIN=off), so an operator reads from the log which of the two brokers this is.
	// The client's secret is never logged.
	if cfg.SignInOff {
		slog.Info("approval sign-in off", "detail", "BROKER_SIGNIN=off: no approval page is served, and a request a person would approve is denied at once")
	} else {
		slog.Info("approval sign-in on", "issuer", redact.URL(cfg.SignIn.Issuer), "client_id", cfg.SignIn.ClientID, "domain", cfg.SignIn.Domain)
	}
	// The database, and with it the AWS config loaded for an IAM-form BROKER_DATABASE_URL, whose
	// connections sign in with RDS IAM tokens minted from it.
	st, err := openStore(ctx, cfg)
	fatal(err)
	fatal(st.Migrate(ctx))
	// The schema those migrations created their tables in, by which the NATS writer hold's routes
	// and the auth service's read of the hold row name the hold's tables.
	holdSchema, err := migratedSchema(ctx, st)
	fatal(err)
	// This process's one floor of the hold row, which the hold's routes and the auth service's
	// hold view share (api.NATSHold.RowFloor, natscallout.NewHoldView), so neither half trusts a row
	// the other has moved past.
	holdFloor := &signedrecord.Floor{}
	// BROKER_SECRETS_PREFIX: the namespace of the agent secrets. Required. With
	// aws-secrets-manager, a Secrets Manager name prefix ending in "/" (for example
	// production/agent-secrets/); with gcp-secret-manager,
	// projects/<project number>/secrets/<secret-id prefix>- (for example
	// projects/000000000000/secrets/agent-secrets-), the project by its number, since Secret
	// Manager answers every resource name with the number. The broker serves every secret under
	// it that carries an owner and a tier tag (Secret Manager: annotation) and is encrypted with
	// the agent-secrets key, and rereads them every five minutes.

	// The secret store, opened by its registry entry and logged with how it signs in, so an
	// operator reads it from the log: the AWS SDK's credential chain, Application Default
	// Credentials, or the memory secrets file.
	opened, err := storeBackend.OpenStore(ctx, cfg.Secrets)
	fatal(err)
	if opened.Close != nil {
		defer opened.Close()
	}
	secretStore := opened.Store
	slog.Info("secret store", "store", storeBackend.Name(), "credentials", opened.Credentials)
	// The one registry every metric this process serves is built on, and the one the metrics
	// port serves (BROKER_METRICS_LISTEN_ADDR). The policy's store-read counter is built on it
	// here, before the loader that counts through it takes the first load, so the boot's own
	// reads are counted with every read after them; broker_unservable_secrets, which reads the
	// live policy, is registered on it once that first load has answered (LoadPolicy).
	registry := metrics.New()
	// The broker's two clients of the Dispatch at BROKER_PROJECT_ACCESS_URL, both nil when it is
	// unset. Project access is read by the token exchange, every enrollment and secret request, an
	// approval, a release and every airlock connection, so one cache of Dispatch's answers serves
	// them all; the repository answer is what GET /v1/project-repositories relays to an edge
	// listener, and a broker that reads none answers every edge listener 503 REPOSITORIES_UNKNOWN.
	// Both present the broker's own projected ServiceAccount token for Dispatch's audience through
	// one reader, read at call time, so a rotation needs no restart and the broker has one Dispatch
	// address and one account there (projectAccessClients). config.Load holds the two settings to
	// both or neither. Built before the loader, which serves a tagged secret, and each profile of
	// one, only when this broker can ask whether its project is private
	// (policy.Loader.ProjectChecks). Each call of either names the broker's build in its User-Agent
	// (buildRelease). projectAccess is projectClient, for the hold
	// gate below, which reads its person answers (hold.Config.Access) from the cache the token
	// exchange fills. The client keeps each person answer it fetches in one write: its member kind
	// in person_member_kind, so that while Dispatch cannot be asked a person last answered a full
	// member is served as one and everyone else is refused 503 MEMBER_KIND_UNCHECKABLE, as before,
	// and its hold in person_standing, which the hold gate answers from; and it keeps each project
	// answer in project_standing for the request machine's person rule (projectaccess.Client.Keep).
	projectClient, projectRepositories := projectAccessClients(cfg.ProjectAccessURL, cfg.ProjectAccessTokenFile, cfg.ProjectAccessTestFailureTTL)
	var projectAccess projectaccess.Access
	if projectClient != nil {
		projectClient.Keep(st, slog.Default(), registry)
		projectAccess = projectClient
	}
	// The broker's one reader of Google group members, which every decision site asks who is a
	// member of a group: the policy's sets (the loader stamps it on each), the request machine,
	// its chain check and the approval page. A full policy load names its groups to it; it reads
	// each once an hour (Start, below, at the first load) with the reader account's token
	// (BROKER_DIRECTORY_ACCOUNT), minted with this pod's own credential.
	groupReader := newGroupReader(cfg, "", &secrets.OwnGoogleCredential{})
	loader := policyLoader(cfg, secretStore, profiles, registry, groupReader)
	loader.ProjectChecks = projectAccess != nil
	// The broker's identity providers (internal/cipher/identity/boot), one registry built from the
	// settings each provider reads: the issuers whose key sets it reads, once each, the pod
	// verifiers, the API's and the NATS auth service's caller verifiers, the RFC 8693 exchange's
	// token types and decisions, the readers of the subjects and principals enrollment and
	// requests act on, and the listed identities the request machine reads the project an
	// operator's entry maps a pod's or a machine's account to from, the same entries the exchange
	// mints from (exchange.Set.MappedProjects), so a token and a release cannot disagree on a
	// credential's project. Every issuer it trusts is read here, before the bind, so an issuer
	// that cannot be discovered refuses the boot before a socket is bound.
	//
	// Discovery is bounded: an issuer that accepts the connection and never answers refuses the
	// boot instead of hanging it with no health endpoint serving.
	identities, err := identityboot.Open(ctx, cfg.Identity, issuerKeys)
	fatal(err)
	pod := identities.Pods
	// config.Load parsed BROKER_NATS_SERVICES (cfg.NATS.Services); a broker that runs no NATS auth
	// service still answers its edge listeners' entries at GET /v1/project-repositories.
	edgeListeners := cfg.NATS.EdgeListeners()

	// This process's own sender id, minted once at boot. Postgres delivers a notification to every
	// session listening on the channel, this pod's own included, so without an id stamped on what
	// it sends a pod would reread every secret it just reread on behalf of a caller. Both halves of
	// the fan-out take it: the notifier stamps it, and the listener drops what carries it.
	senderID := uuid.NewString()
	started, err := boot(ctx, brokerBoot{
		// The policy and its five-minute reload, on serving rather than on ctx so the backstop
		// the fan-out leans on goes on reloading while the pod drains: stopped at the signal it
		// would leave the one pod the load balancer is still choosing with neither the fan-out
		// nor the reload to narrow the tags it serves. One thing about boot changes with it: the
		// first load no longer ends early on a signal that arrives while it is running, so a pod
		// signalled mid-boot finishes that load and then returns without draining at all, there
		// being nothing bound to drain. NewCurrent's own contract is untouched — its
		// loop logs no failed-load line once its context has ended, which is now the end of the
		// shutdown rather than the signal, so the failed-load line still reports only loads that
		// failed while the broker was meant to be serving.
		//
		// Written down so nobody rediscovers it as a hang: one signal does not interrupt this
		// call. A store that never answers the first load leaves it running - it runs on serving,
		// which no signal cancels, and the boot's ctx.Err() check sits after it returns - so a
		// single SIGTERM is noted and nothing more until the load ends. That is safe, and it
		// stays as it is. A pod here has bound nothing, is in no EndpointSlice and serves no
		// caller, so there is no request to answer and nothing to drain by ending it sooner; what
		// does end it is a second signal, which the watchdog goroutine at the top of main reads
		// from `again` and answers with os.Exit(1) (measured: gone within 30 ms of that signal),
		// or the kubelet's SIGKILL at the end of the grace period.
		LoadPolicy: func(serving context.Context) (*policy.Current, error) {
			return loadFirstPolicy(serving, loader, groupReader, registry, firstGroupReadsWait)
		},
		// The receiving half of the reread fan-out, started after the first policy load (it
		// rereads into that policy) and before the bind, so a pod that cannot hold a LISTEN
		// connection still serves: Run redials forever on its own and never refuses the boot.
		// What such a pod loses while it has no connection is the notifications sent in that
		// window — it goes on serving the tags it last read and catches up at its own five-minute
		// reload (policyRefresh), which is the fan-out's documented backstop. It runs on serving,
		// not on the signal's own context: a draining pod is still being sent requests, so it is
		// still a pod a peer's reread has to reach, and a listener stopped at the signal would
		// leave that pod serving the tags it read before the retag for the whole of its drain.
		// The shutdown ends it instead.
		StartListener: func(serving context.Context, current *policy.Current, onConnected func()) {
			go (&reread.Listener{
				Sender:      senderID,
				Dial:        st.Listener,
				OnConnected: onConnected,
				Refresh:     peerReread(current, dropAirlockName),
			}).Run(serving)
		},
		Listen: listenTCP(cfg.ListenAddr),
		// The proxy port, bound by the same boot and only for a deployment that has an
		// airlock: with no kind and no dpop block in its profiles file no name is ever held
		// back, so there is nothing for a proxy to carry and no port to bind.
		ListenAirlock: airlockListen(cfg, proxied),
		// The edge, bound by the same boot and only for a deployment that names one
		// (BROKER_EDGE_LISTEN_ADDR): with none, the broker binds nothing for it.
		ListenEdge: edgeListen(cfg),
		// The metrics port, bound by the same boot after the others, on every deployment.
		ListenMetrics: listenTCP(cfg.MetricsListenAddr),
		ListenWait:    rereadListenWait,
		Catchup:       func(serving context.Context, current *policy.Current) error { return current.Refresh(serving) },
		Log:           slog.Default(),
	})
	fatal(err)
	// A boot signalled before it had bound anything answers no serving context, having logged the
	// stage it had reached: nothing is bound, nothing is serving and no caller is waiting, so
	// returning here is the whole of such a process's shutdown. The boot has already ended its
	// own serving context on that path, so there is nothing to end here either.
	if started.Serving == nil {
		return
	}
	serving, current, listener := started.Serving, started.Policy, started.Listener
	// A configured BROKER_PUBLIC_URL with port 0 is never itself dialable, so it can only be
	// dev-broker.sh's own "derive my public URL from whatever address I actually bind"
	// convention (its BROKER_PUBLIC_URL mirrors BROKER_LISTEN_ADDR=127.0.0.1:0): resolve it from
	// the real bound address before anything checks a request's audience against it. Every
	// audience-consuming construct below (enr.Chain included) is built after this point, so none
	// ever sees the stale placeholder. refusePortZeroPublicURLInProduction (the dev-vs-production
	// gate) already refused this above, right after config.Load — before st.Migrate, any AWS
	// call, and the boot's bind — so reaching here means it's safe to apply.
	if publicURLPortZero(cfg.PublicURL) {
		cfg.PublicURL = "http://" + listener.Addr().String()
	}
	if storeBackend.Development() && started.AirlockListener != nil {
		if u, parseErr := url.Parse(cfg.AirlockProxyURL); parseErr == nil && u.Port() == "0" {
			cfg.AirlockProxyURL = "http://" + started.AirlockListener.Addr().String()
		}
	}
	slog.Info("broker listening", "addr", listener.Addr().String())
	if started.AirlockListener != nil {
		slog.Info("airlock proxy listening", "addr", started.AirlockListener.Addr().String())
	}
	if started.EdgeListener != nil {
		logEdgeListening(started.EdgeListener.Addr().String(), &cfg)
	}
	// Logged as the API's line is, once its bind has succeeded, so a rig that starts many brokers
	// on port 0 reads each one's own metrics address from its own log.
	slog.Info("broker metrics listening", "addr", started.MetricsListener.Addr().String())

	lease := time.Duration(cfg.LeaseSeconds) * cfg.TimeUnit()
	exchangePolicy := identities.Registry.Policy()
	enr := &enroll.Service{
		Store: st, Lease: lease, Carry: time.Duration(cfg.SessionCarrySeconds) * time.Second, Pod: pod,
		ServiceLogins: cfg.ServiceLogins, ServicesByAccount: cfg.ServicesByAccount, ServiceEnrollers: cfg.ServiceEnrollers,
		Subjects: identities.Registry, Policy: exchangePolicy, PodOperators: cfg.PodOperators, Projects: projectAccess,
	}
	enr.Chain = enroll.NewChainVerifier(st, cfg.PublicURL, time.Duration(cfg.ProofSkewSeconds)*time.Second)
	// A machine login the edge opened is signed for BROKER_EDGE_URL, and the launcher credential
	// its approval mints authenticates through this chain as any other does.
	enr.Chain.EdgeAudience = cfg.EdgeURL
	// The broker's one read of Dispatch, where BROKER_JUDGE_DISPATCH_URL names one: the request
	// machine and the model judge share it, its token cache and its client.
	dispatch := judgeDispatch(cfg)
	reqMachine := newRequestMachine(cfg, st, current, secretStore, enr.Replay, airlockCA, secrets.NewRetry(registry), dispatch, groupReader)
	reqMachine.Projects, reqMachine.Exchange, reqMachine.Subjects = projectAccess, exchangePolicy, identities.Registry
	// The model judge, on ctx rather than on serving: a run writes a grant, so an in-flight one
	// has to end at the first SIGTERM, before the drain, leaving its request pending for the
	// person who decides it today rather than approving it while the pod is going away.
	wireJudge(ctx, cfg, reqMachine, dispatch)
	credentialLifetime := time.Duration(cfg.LauncherCredentialSeconds) * time.Second
	oauthStore := oauthstore.New(st.Pool)
	oauthStore.Reused = enroll.RevokeReusedCredential
	// The approve capability's grants, which the proxy reads by a presented placeholder's hash
	// and mints a token of this pod's key for (requests.MintedKind).
	var approveSettings *oauth.ApproveSettings
	if approveServed {
		reqMachine.Minted = append(reqMachine.Minted, approve.kind(oauthStore))
		approveSettings = approve.settings(cfg.AirlockProxyURL, airlockCA.ReleaseRoots)
	}
	// The one table that says which principal holds a session name is written by both of the
	// things that name a session: the token exchange, at every token it mints, and an
	// enrollment, at every session it enrols (enroll.Service.Sessions). So a name a session
	// writes its Dispatch tokens under and the name its grant follows have one holder, and a
	// name another principal holds is refused either way, unless that principal is an account
	// BROKER_SESSION_ACCOUNT_PAIRS pairs with the claimant's, which takes it either way but for a
	// name the configuration fixes (below).
	enr.Sessions = oauthStore
	// On serving, not ctx, for the same reason the policy's own loads are: this runs after the
	// bind above, so a SIGTERM arriving here finds a pod the load balancer may already be sending
	// requests to, and such a pod has to drain rather than die with "context canceled" where its
	// callers see a reset connection. The signal is still read, by <-ctx.Done() below, which the
	// moment this boot finishes begins the drain it asked for. What no signal cancels still has
	// to be bounded, though, because nothing is serving the socket this pod has already bound:
	// oauthSecretReadTimeout is that bound, oauthSecretTimeout where no test time unit is set, and
	// oauthSecretTimeout's comment says what it is sized against.
	secretCtx, cancelSecret := context.WithTimeout(serving, oauthSecretReadTimeout(cfg))
	oauthSecret, err := oauthStore.Secret(secretCtx)
	cancelSecret()
	fatal(err)
	// The exchange's identity providers, which hold the issuers whose tokens it accepts as a
	// subject token and the listed identities read above. The grant is composed either way: a
	// broker told about no issuer accepts no subject token at all, which boot.Open said once at
	// boot rather than leaving an operator to read it out of a refusal. The launcher credential
	// and the sign-in are minted and recorded only for a type whose provider names one.
	exchangeConfig := oauth.ExchangeConfig{Registry: identities.Registry, MachineCredentials: enr.MachineCredentials(),
		PersonSignIns: enroll.PersonSignIns(endUnrecordedSignIns(projectAccess))}
	// The hold of refused people (internal/cipher/hold) asks Dispatch through the exchange's own
	// client, so the two share one cache of person answers and one call per person, and answers
	// from what that client keeps in person_standing (projectClient.Keep, above) for when Dispatch
	// cannot be asked. With no Dispatch to ask the broker builds no gate and holds nobody, as
	// before the hold. An IAP deployment's broker sets BROKER_HOLD_REQUIRES_DEADLINE, so the gate
	// serves a person only on an answer with a deadline (hold.Config.RequireDeadline).
	var holdGate *hold.Gate
	if projectAccess != nil {
		exchangeConfig.Projects = projectAccess
		holdGate = hold.New(hold.Config{Access: projectClient, Log: slog.Default(), Metrics: registry, RequireDeadline: cfg.HoldRequiresDeadline})
		exchangeConfig.Hold = holdGate
		slog.Info("project access check", "state", "on", "url", redact.URL(cfg.ProjectAccessURL))
	} else {
		slog.Info("project access check", "state", "off",
			"detail", "BROKER_PROJECT_ACCESS_URL is unset, so a token or a session naming no project is minted and enrolled as before, a restricted member's machine login as its person and held to no one project, a person's trade or session naming one is refused, a secret tagged with a project is refused project-unchecked, and no enrollment or secret request asks what kind of member its person is")
		slog.Info("hold of refused people", "state", "off", "reason", "BROKER_PROJECT_ACCESS_URL is not set")
	}
	logPodRegistrars(cfg, identities)
	// Every claim on a session name, the exchange's and an enrollment's alike, is BindSession's,
	// and it reads two things off the store: the pairs of BROKER_SESSION_ACCOUNT_PAIRS, either of
	// whose accounts takes a name the other holds, set here, and the names the exchange's entries
	// fix, which no pair takes, set by oauth.New below from the policy it is composed with. Both
	// are set before srv.Serve below hands the store its first request, and nothing writes them
	// after, so the handlers read them with no lock.
	paired := make([][2]string, len(cfg.SessionAccountPairs))
	for i, pair := range cfg.SessionAccountPairs {
		paired[i] = [2]string{identities.Registry.PodPrincipal(pair[0]), identities.Registry.PodPrincipal(pair[1])}
	}
	oauthStore.SetSessionPairs(paired)
	if len(cfg.SessionAccountPairs) == 0 {
		slog.Info("session account pairs", "state", "off",
			"detail", "BROKER_SESSION_ACCOUNT_PAIRS is unset, so an account is refused a session name another account holds")
	} else {
		written := make([]string, len(cfg.SessionAccountPairs))
		for i, pair := range cfg.SessionAccountPairs {
			written[i] = pair[0] + "=" + pair[1]
		}
		slog.Info("session account pairs", "state", "on", "pairs", strings.Join(written, " "))
	}
	// verification_uri is Dispatch's machine-login page, where the person types the code. With
	// no page (BROKER_MACHINE_LOGIN_URL unset) the provider composes no device grant at all:
	// the broker mounts no device authorization route and its metadata document names no device
	// code, while the token endpoint, the exchange, introspection and revocation are served as
	// ever. The line says which of the two this broker is, so an operator reads it off the boot
	// rather than out of a 404.
	provider, err := oauth.New(oauth.Config{
		Secret: oauthSecret, DeviceLifetime: machineLoginPendingTTL,
		AccessLifetime:  time.Duration(cfg.AccessTokenSeconds) * time.Second,
		RefreshLifetime: credentialLifetime, VerificationURL: cfg.MachineLoginURL,
		ProofSkew: time.Duration(cfg.ProofSkewSeconds) * time.Second,
		Exchange:  exchangeConfig,
		Airlock:   resultAirlock(cfg, fileRules, entryDigest, airlockCA),
		Approve:   approveSettings,
		// Config.Load refuses BROKER_DISPATCH_SIGNIN=on without BROKER_MACHINE_LOGIN_URL, as
		// oauth.New does, so a provider serves a Dispatch sign-in only beside its device grant.
		DispatchSignIn: cfg.DispatchSignIn,
	}, oauthStore)
	fatal(err)
	if provider.DeviceGrant() {
		slog.Info("machine login device grant", "state", "on", "verification_uri", redact.URL(cfg.MachineLoginURL))
	} else {
		slog.Info("machine login device grant", "state", "off", "detail", "BROKER_MACHINE_LOGIN_URL is unset, so no person types a code and POST /v1/oauth/device_authorization is not served")
	}
	if provider.ServesDispatchSignIn() {
		slog.Info("Dispatch sign-in", "state", "on", "detail", "BROKER_DISPATCH_SIGNIN=on: a device login may name the scope dispatch, and its metadata's scopes_supported names it")
	} else {
		slog.Info("Dispatch sign-in", "state", "off", "detail", "BROKER_DISPATCH_SIGNIN is off: every step of a Dispatch sign-in, its device request, approval, refresh and trade, is refused DISPATCH_SIGNIN_OFF")
	}
	mach := &machine.Service{
		Store: st, Enroll: enr, Policy: current,
		Audience: cfg.PublicURL, EdgeAudience: cfg.EdgeURL, Skew: time.Duration(cfg.ProofSkewSeconds) * time.Second,
		PendingTTL: machineLoginPendingTTL, CredentialLifetime: credentialLifetime,
		OAuth: provider, Replay: enr.Replay,
		ApprovalsWithoutGeneration: machine.NewApprovalsWithoutGeneration(registry),
	}
	// The approval page signs a person in with the broker's own client and returns them to
	// BROKER_PUBLIC_URL as resolved above. A broker that signs nobody in (BROKER_SIGNIN=off)
	// builds none, so api.Register mounts no route of it and every one is a 404, and the
	// request machine denies at once what the page would have put to a person.
	var page *approval.Page
	if !cfg.SignInOff {
		page, err = approval.New(approval.Config{
			SignIn: cfg.SignIn, PublicURL: cfg.PublicURL, MachineLoginURL: cfg.MachineLoginURL,
			Store: st, Machine: reqMachine, Hold: holdGate,
		})
		fatal(err)
	}

	var waker func(context.Context, string, string, string)
	if cfg.EnvoyURL != "" {
		w := wake.Envoy{URL: cfg.EnvoyURL, Account: ciphertoken.NewAccountToken("BROKER_ENVOY_ACCOUNT_TOKEN_FILE", cfg.EnvoyAccountTokenFile), HTTP: &http.Client{Timeout: 10 * time.Second}}
		waker = func(ctx context.Context, enrollmentID, requestID, state string) {
			sid, _ := reqMachine.SessionID(ctx, requestID) // requests.session_id, else the enrollment's
			if sid == "" {
				sid, _ = enr.SessionID(ctx, enrollmentID)
			}
			if sid != "" {
				w.Notify(ctx, sid, requestID, state)
			}
		}
	}
	sweeper := newBrokerSweeper(cfg, enr, reqMachine, mach, oauthStore, waker)
	go sweeper.Run(ctx)
	// The client check, beside the sweeper and on the same context: at boot and every hour
	// after, one token request asking the sign-in provider whether it still accepts the
	// broker's own client, written into the row GET /signin/status answers. It never refuses a
	// boot and never stops the process - a provider that is down stops nobody signing in later,
	// since a sign-in reads the discovery document on its own path - so it is a goroutine with
	// no error to return. It stops at the signal, as the sweeper does: a draining pod is
	// answering its last requests, not reporting on a provider. A broker that signs nobody in
	// has no client to check.
	if page != nil {
		go runClientChecks(ctx, cfg.SignIn, st)
	}

	mux := http.NewServeMux()
	// The fleet budget this process divides is its store's own (Backend.RereadBudget): under
	// Google Secret Manager a reread spends that project's shared metadata quota.
	// api.RereadRate divides it among the pods the serving clock counts below, and moves this
	// process's reread buckets whenever that count changes.
	rereadRate := api.NewRereadRate(storeBackend.RereadBudget(), slog.Default())
	// draining is set once, by the signal handler below, and read by every handler goroutine
	// GET /healthz runs on, which is why it is atomic rather than a plain bool.
	var draining atomic.Bool
	// The sending half of the reread fan-out. reread.Notifier returns the error rather than
	// logging it, because what a failed fan-out means is this program's decision, and the decision
	// is one WARN and nothing else: the reread this pod was asked for has already happened and the
	// answer it gives its caller stands, and the peers that did not hear reread this secret at
	// their own next five-minute reload (policyRefresh) anyway. Neither the caller's answer nor the
	// process is worth failing over a notification Postgres would not take.
	notify := reread.Notifier(st.Pool, senderID)
	// GET /v1/settings writes the store's own fields and the identity providers' after its fixed
	// ones, each documented on its contributor's SettingsFields struct; a field both would answer
	// is a build that cannot say which, so it refuses the boot.
	settingsFields := cfg.Secrets.Settings()
	fatal(settingsfields.Merge(settingsFields, identities.SettingsFields))
	// detached counts the rereads the API runs after answering 202, which srv.Shutdown does not
	// wait for; the stop sequence waits for them (brokerStop.WaitDetached).
	detached := &api.Detached{}
	// The verifiers of the platform tokens the NATS auth service's services present: each identity
	// provider's own, for the use the auth service makes of them (identity.UseNATS), which
	// identityboot.Open configured with that kind's NATS audience and refused a start without one
	// (boot.natsAudiences). A broker that runs no auth service holds none.
	natsTokens := natscallout.PlatformTokens{Verifiers: identities.Registry.Callers(identity.UseNATS)}
	deps := api.Deps{PublicURL: cfg.PublicURL, RereadRate: rereadRate, Detached: detached,
		APIAccounts: cfg.APIAccounts, Callers: identities.Registry.Callers(identity.UseAPI),
		PodRegistrars: cfg.PodRegistrars, PodRegistrationTokens: identities.PodRegistration,
		EdgeListeners: edgeListeners, ProjectRepositories: projectRepositories,
		Enroll: enr, Machine: reqMachine, MachineLogin: mach,
		OAuth: provider, DeviceLogin: mach.LoginDevice, TokenHooks: mach.TokenHooks(),
		Proof:  &proof.Verifier{Skew: time.Duration(cfg.ProofSkewSeconds) * time.Second, Lookup: enr.Lookup, LookupLauncher: enr.AuthenticateLauncher, Replay: enr.Replay},
		Policy: current, SecretsStore: storeBackend.Name(), SecretsPrefix: cfg.Secrets.Prefix(),
		SettingsFields:     settingsFields,
		TrustedProxyHeader: cfg.TrustedProxyHeader,
		Approval:           page,
		Hold:               holdGate,
		Draining:           draining.Load,
		NotifyReread: func(ctx context.Context, name string, moved []string) {
			// This pod reread the name itself and merged what it read (the reread route's
			// notifyPeers), so the value behind the name may be a new version: what the reread
			// moved of it is dropped from the airlock proxy's own cache before the peers are
			// told.
			for _, affected := range moved {
				dropAirlockName(affected)
			}
			if err := notify(ctx, name); err != nil {
				slog.Warn("broker: the other pods were not told to reread a secret", "secret", name, "error", err)
			}
		},
		// The NATS writer hold's routes, which admit the operator entry alone, with the auth
		// service's own verifier of its token, and store only what one of its keys signed.
		NATSHold: holdRoutes(cfg, st, holdSchema, cfg.NATS.Services, natsTokens, holdFloor),
	}
	// A pod whose proxy holds no intermediate it may sign with is not ready: it would fail every
	// bound host's handshake.
	if airlockCA != nil {
		deps.ProxyReady = airlockCA.Ready
	}
	api.Register(mux, deps)
	// The answer recorder wraps the mux itself, inside the request deadline, which writes no
	// answer, so it sees every answer a handler of this port writes, whichever writer wrote it:
	// the API's routes, the OAuth provider's library, the approval page and the mux's own 404
	// and 405 (answer.Middleware), and reads each one's route from the request it hands the mux.
	// It sees none of the answers net/http writes itself before any handler runs, such as its
	// 400 for a malformed request, 431 and 417. Its counter is built on the registry the metrics
	// port serves, and the airlock's proxy port counts its answers on it too.
	answers := answer.NewAnswers(registry)
	srv := &http.Server{
		Handler:           withRequestDeadline(answer.Middleware(mux, answers), requestDeadline),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       2 * time.Minute,
	}
	// The airlock's proxy port, for a deployment that has one: the same proxy rules every
	// release reads, the same request machine the API decides with - the proxy's two reads are
	// its AirlockConnection and AirlockValues - and the authority built at the top of main.
	var proxyServer *proxy.Server
	if started.AirlockListener != nil {
		// The pod's own DPoP key: made here, held in this process alone, and the key every token
		// this pod mints for a minted capability's grant is bound to, so such a token is of no use
		// without this pod. Its thumbprint is logged once, never the key, so every minted token's
		// binding can be read back to a pod of the broker.
		podKey, err := proof.NewKey()
		fatal(err)
		podThumbprint, err := proof.Thumbprint(&podKey.PublicKey)
		fatal(err)
		slog.Info("broker: the proxy's DPoP key", "thumbprint", podThumbprint)
		reqMachine.MintedTokens, reqMachine.MintedKey = provider, podThumbprint
		// The capabilities this pod mints and holds, beside the approve capability's above: the
		// results capability, its grants read from result_grants, served only under the results
		// entry the token endpoint records in each grant (requests.MintedKind.EntryDigest).
		reqMachine.Minted = append(reqMachine.Minted, requests.MintedKind{
			Name: oauthwire.AirlockResultsName, Word: oauthwire.AirlockResultsWord,
			Grants: oauthStore.ResultGrants(), EntryDigest: entryDigest,
		})
		proxyServer = proxy.New(proxy.Options{
			Grants:  reqMachine,
			Hold:    holdGate,
			DPoPKey: podKey,
			CA:      airlockCA,
			Idle:    time.Duration(cfg.AirlockIdleSeconds) * time.Second,
			Log:     slog.Default(),
			// broker_answers_total, which counts the proxy's answers under caller class
			// airlock beside the API port's.
			Answers: answers,
			// The broker cluster's own ranges (BROKER_AIRLOCK_CLUSTER_RANGES), which the proxy
			// refuses to dial beside every private address. config.Load has already refused a
			// start in a cluster whose ranges miss its Service range.
			ClusterRanges: cfg.AirlockClusterRanges,
			// The bound hosts whose allowed requests go to an address inside the cluster
			// (BROKER_PROXY_PRIVATE_UPSTREAM), each dialled only where ClusterRanges or another
			// rule refuses every other request; the start above has checked the dpop blocks that
			// bind them.
			PrivateUpstreams: proxyDestinations(cfg.ProxyPrivateUpstreams),
			// The local stack's settings for the proxy, every one of them refused on a
			// production start (refuseAirlockTestSettingsInProduction): where a name is, the
			// addresses it may dial anyway, the roots it trusts upstream, the two negative
			// controls, the stand-in token authority for the azure exchange, and the GitHub
			// API host for the App's JSON Web Token.
			Resolve:        airlockTestResolver(cfg.AirlockTestResolve),
			Dial:           proxyTestDial(cfg.ProxyTestDialPorts),
			UpstreamRoots:  airlockTestUpstreamRoots,
			DialAllow:      cfg.AirlockTestDialAllow,
			KeepValues:     cfg.AirlockTestKeepValues,
			NoKind:         cfg.AirlockTestNoKind,
			AzureAuthority: cfg.AirlockTestAzureAuthority,
			GitHubAPIHost:  cfg.AirlockTestGitHubAPIHost,
		})
		airlockProxy.Store(proxyServer)
	}
	// The edge's own server, for a deployment that has one, on the socket the boot bound: the
	// device login's two routes and the health check (api.RegisterEdge), on the same request
	// deadline and read and write timeouts as the API, since what it serves is the API's own
	// handlers on a server of its own, and on an idle timeout above its load balancer's 600-second
	// keepalive (newEdgeServer). Its answers are recorded by answer.EdgeMiddleware: their refusal
	// lines name port=edge and their samples port="edge", and the mux's own 404 and 405 write no
	// refusal line. Every request it answers writes its access-log line (edgeHandler).
	var edgeServer *http.Server
	if started.EdgeListener != nil {
		edgeMux := http.NewServeMux()
		api.RegisterEdge(edgeMux, deps, api.Edge{URL: cfg.EdgeURL, VerificationURL: cfg.EdgeMachineLoginURL, WorkspaceDomains: cfg.WorkspaceDomains()})
		edgeServer = newEdgeServer(edgeMux, answers, slog.Default(), srv)
	}
	// The metrics port's own server, on the socket the boot bound: the scrape of the registry
	// every metric above is built on, and the NATS auth service's liveness (metricsHandler). Its
	// timeouts are the API's, since a scraper is a caller like any other to the server.
	var callout atomic.Pointer[natscallout.Service]
	metricsServer := &http.Server{
		Handler:           metricsHandler(registry, &callout),
		ReadHeaderTimeout: srv.ReadHeaderTimeout,
		ReadTimeout:       srv.ReadTimeout,
		WriteTimeout:      srv.WriteTimeout,
		IdleTimeout:       srv.IdleTimeout,
	}
	// From here a second signal belongs to the drain below rather than to the watchdog's exit:
	// the socket is bound and srv.Serve is about to take it, so there are requests to finish and
	// a drain whose job is finishing them. Closing serveStarted before srv.Serve starts is what
	// makes the watchdog's exit line true: a decision that finds it open is one taken before
	// srv.Serve could have answered a single request.
	close(serveStarted)
	// The serving clock starts only now, beside srv.Serve: a beat says a broker is serving, and a
	// boot that fails above (the OAuth secret, the exchange's issuers, the provider) answers
	// nothing, so a fleet crash-looping there must read as no broker serving rather than have its
	// leases that run out swept. It beats on serving, not ctx: this pod still answers renewals
	// through its drain, so it is still a broker serving, and a gap in the beats there would read
	// as an outage.
	clock := newServingClock(cfg, enr, rereadRate.SetReplicas)
	go clock.Run(serving)
	go func() {
		if err := srv.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("broker: serve", "error", err)
			stopNotify()
		}
	}()
	if proxyServer != nil {
		go func() {
			if err := proxyServer.Serve(started.AirlockListener); err != nil && !errors.Is(err, http.ErrServerClosed) {
				slog.Error("broker: airlock proxy serve", "error", err)
				stopNotify()
			}
		}()
	}
	if edgeServer != nil {
		go func() {
			if err := edgeServer.Serve(started.EdgeListener); err != nil && !errors.Is(err, http.ErrServerClosed) {
				slog.Error("broker: edge serve", "error", err)
				stopNotify()
			}
		}()
	}
	go func() {
		if err := metricsServer.Serve(started.MetricsListener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("broker: metrics serve", "error", err)
			stopNotify()
		}
	}()
	// The NATS auth service starts once the broker serves, so a connection it admits can trade
	// and introspect against a broker that answers; it answers in the replicas' queue group until
	// the drain begins. BROKER_NATS_SERVICES alone starts none (config.Load), and the record says
	// which, with the edge listeners GET /v1/project-repositories answers either way, and the hub
	// account it places each client in (BROKER_NATS_ACCOUNT).
	if cfg.NATS.Enabled() {
		slog.Info("NATS auth service", "state", "on", "services", len(cfg.NATS.Services), "edge_listeners", len(edgeListeners), "account", cfg.NATS.Account)
		deps := natscallout.Deps{
			Introspect: provider.Introspect, ServiceToken: natsTokens.Verify,
			Log: slog.Default(), Metrics: natscallout.NewMetrics(registry),
		}
		// The writer hold's rule, only with its switch on (BROKER_NATS_HOLD_READ): the hold row is
		// read at every decision, on a pool of its own, and verified against the operator's keys,
		// through one view for this replica, whose floor every decision shares. With the switch off
		// Hold is nil, nothing reads the row and every decision is answered as before.
		if cfg.NATS.HoldRead {
			holdPool, err := openHoldPool(st, cfg.NATS.HoldPoolSize)
			fatal(err)
			defer holdPool.Close()
			deps.Hold = natscallout.NewHoldView(holdReader(holdPool, holdSchema), cfg.NATS.HoldSigningKeys, holdFloor, deps.Metrics)
		}
		service, err := natscallout.Start(ctx, natscallout.Settings{
			URLs: cfg.NATS.URLs, SeedFile: cfg.NATS.SeedFile, IssuerSeedFile: cfg.NATS.IssuerSeedFile,
			XKeySeedFile: cfg.NATS.XKeySeedFile, Services: cfg.NATS.Services, Account: cfg.NATS.Account,
		}, deps)
		fatal(err)
		callout.Store(service)
		go func() {
			if err := service.Ready(ctx); err == nil {
				slog.Info("broker: the NATS auth service is answering", "servers", strings.Join(cfg.NATS.URLs, ","), "services", len(cfg.NATS.Services))
			}
		}()
	} else {
		slog.Info("NATS auth service", "state", "off", "edge_listeners", len(edgeListeners),
			"detail", "BROKER_NATS_URLS is unset, so the broker answers no hub; GET /v1/project-repositories reads the edge-listener entries of BROKER_NATS_SERVICES")
	}

	<-ctx.Done()
	// The auth service leaves the queue group first, so the hub sends the next authorization to
	// a replica that is not draining.
	if service := callout.Load(); service != nil {
		service.Close()
	}
	// nil when this deployment has no airlock, which is what brokerStop reads as "there is no
	// proxy port to drain", and the same for the edge.
	var airlockShutdown, edgeShutdown func(ctx context.Context) error
	if proxyServer != nil {
		airlockShutdown = proxyServer.Shutdown
	}
	if edgeServer != nil {
		edgeShutdown = edgeServer.Shutdown
	}
	stop(context.Background(), brokerStop{
		Drain: drain, DrainNow: drainNow, Draining: draining.Store,
		Shutdown: srv.Shutdown, WaitDetached: detached.Wait, ShutdownAirlock: airlockShutdown, ShutdownEdge: edgeShutdown, ShutdownMetrics: metricsServer.Shutdown,
		EndServing: started.EndServing, CloseStore: st.Close,
		Log: slog.Default(),
	})
}

// secondSignalFindsServing takes the first two signals off again and then answers whether
// serveStarted was closed: true when the second signal belongs to the drain, false when it
// belongs to the watchdog's exit. It is the watchdog's whole decision, kept out of main so a test
// drives it with no process to kill.
//
// The order is the point. It takes both signals before it looks at serveStarted, and then looks
// once without waiting. Waiting on serveStarted and the second signal in one select instead would
// be a select over two ready channels whenever a second signal reached a broker already serving,
// and Go picks among ready cases uniformly at random: some of those stops would os.Exit(1) a
// serving broker, skipping the drain and srv.Shutdown and logging that it had served nothing.
// Read this way, serveStarted's state is the only input, and it only ever moves one way, so once
// it is closed every second signal answers drain.
//
// The first signal is the one signal.NotifyContext has already turned into ctx's cancellation;
// again is sent it too, and taking it off here is what leaves the next one to mean "now". Nothing
// else reads again, so no other reader can take either signal first.
//
// What this establishes is the state at the look and not at what the caller does next: found
// open, the exit two statements later runs while main may already have closed serveStarted and
// started srv.Serve, so what is true of that exit is that the broker had not begun serving when
// the second signal was read. The ERROR line says that and no more. Nothing orders the two, and
// nothing should: this window is between a function returning and the next two statements, where
// the defect it replaces was a choice between two ready cases measured at 39 of 100 on a signal
// pair the kernel cannot merge - orders of magnitude apart, and the exit is what the operator
// asked for twice. A lock or a second check here would be a fix to a window that does not need
// one.
//
// Either answer stops the process. Found open, srv.Serve has not started at the look, since main
// closes serveStarted first, so no request was ever accepted to drop; found closed, a server
// exists or is one statement from existing, and the drain is the right owner for it - it ends at
// once on the hand-over and runs srv.Shutdown.
func secondSignalFindsServing(again <-chan os.Signal, serveStarted <-chan struct{}) bool {
	<-again
	<-again
	select {
	case <-serveStarted:
		return true
	default:
		return false
	}
}

// requestDeadline bounds every request's own context, so no handler outlives its caller by more
// than a Dispatch call's worth of time; writeTimeout sits past it so a handler that honours its
// context always gets to write its answer. It is wire's RequestDeadline, the figure a caller can
// count on for how long a request it gave up on may still commit (wire.RequestWriteMargin).
const requestDeadline = wire.RequestDeadline

// writeTimeout is the http.Server's own WriteTimeout: the request deadline plus the fifteen
// seconds a handler that honours its context needs to write the answer it already has
// (wire.RequestWriteMargin). Go resets the write deadline once a request's headers are read, so
// what it bounds is the exchange after the headers and not the whole accepted connection, whose
// header read has its own ReadHeaderTimeout above.
const writeTimeout = requestDeadline + wire.RequestWriteMargin

// shutdownTimeout is how long the broker waits for its in-flight requests once the drain has run
// out, and it is the write timeout rather than a figure of its own because that is the longest
// exchange the server itself allows a request already past its headers: one admitted in the last
// instant of the drain still gets its whole 45-second handler deadline, and WriteTimeout bounds
// the exchange around it at 60 seconds. A connection still sending headers when the drain ends
// is not what this budget is for: Shutdown closes an idle connection at once and treats one that
// has gone five seconds without its headers as idle (net/http closeIdleConns), so the longest it
// waits for a connection that never sends a request is those five seconds. It is only safe to be
// this long because the deployment's terminationGracePeriodSeconds has to cover it — past that
// the kubelet SIGKILLs the process whatever it believes it is still allowed, and the in-flight
// requests this budget exists to finish are dropped anyway. The stop-budget line main logs at
// boot is how a deployment reads the number it has to cover.
const shutdownTimeout = writeTimeout

// wholeSeconds renders a duration as a whole number of seconds ("65s") rather than as
// time.Duration's own "1m5s", because the stop budget's reader is a deployment setting
// terminationGracePeriodSeconds, which is counted in seconds and nothing else. Every duration it
// is given is a whole number of them.
func wholeSeconds(d time.Duration) string { return strconv.Itoa(int(d/time.Second)) + "s" }

// withRequestDeadline hands next the request with deadline on its context. It writes no answer,
// so it sits outside the answer recorder, which wraps the mux itself.
func withRequestDeadline(next http.Handler, deadline time.Duration) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), deadline)
		defer cancel()
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func fatal(err error) {
	if err != nil {
		slog.Error("broker: fatal", "error", err)
		os.Exit(1)
	}
}

// openStore opens the broker's database as cfg says, signing each new connection in with the
// minter databaseSignIn answers, which for an IAM-form BROKER_DATABASE_URL loads the AWS
// configuration before the database is opened. It migrates nothing: the server migrates after
// this, and the end-sessions, versions and revoke-dispatch-signins subcommands must not. All four
// open the store here, so each subcommand reaches the same database and signs in to it the same
// way as the server.
func openStore(ctx context.Context, cfg config.Config) (*store.Store, error) {
	mint, err := databaseSignIn(ctx, cfg)
	if err != nil {
		return nil, err
	}
	var opts []store.Option
	if mint != nil {
		opts = append(opts, store.WithTokenMinter(mint))
	}
	st, err := store.Open(ctx, cfg.DatabaseURL, opts...)
	if err != nil {
		return nil, fmt.Errorf("open the database: %w", err)
	}
	return st, nil
}

// databaseSignIn is the minter of cfg's database: for an IAM-form BROKER_DATABASE_URL, the RDS IAM
// token minter over the AWS configuration it loads (awssdk.LoadConfig, whose logger is the
// broker's own); nil for any other URL, which signs in as it says, with no AWS configuration
// loaded.
func databaseSignIn(ctx context.Context, cfg config.Config) (store.TokenMinter, error) {
	if !cfg.DatabaseIAM {
		return nil, nil
	}
	awsCfg, err := awssdk.LoadConfig(ctx)
	if err != nil {
		return nil, fmt.Errorf("load the AWS configuration: %w", err)
	}
	return rdsAuthTokens(awsCfg)
}

// refusePortZeroPublicURLInProduction refuses a BROKER_PUBLIC_URL whose port is 0
// (publicURLPortZero) unless the store is a development store (the memory store) and so this is
// a local run: port 0 is never
// dialable, so it can only be dev-broker.sh's own "derive my public URL from whatever address I
// actually bind" convention (BROKER_PUBLIC_URL mirrors BROKER_LISTEN_ADDR=127.0.0.1:0). A stray
// ":0" reaching a real deployment, however its zero is written, must fail loudly at boot, never
// silently reinterpret the broker's own public identity as its internal bind address. Extracted
// from main so a test can drive it directly instead of through fatal, which calls os.Exit.
func refusePortZeroPublicURLInProduction(publicURL string, store secretstore.Backend) error {
	if !publicURLPortZero(publicURL) || store.Development() {
		return nil
	}
	return fmt.Errorf("BROKER_PUBLIC_URL %q: port 0 is never dialable in production (BROKER_SECRETS_STORE=%s is no development store); only a local run may use it as dev-broker.sh's derive-from-bind convention", redact.URL(publicURL), store.Name())
}

// refuseHTTPEdgeURLsInProduction refuses a BROKER_EDGE_URL or BROKER_EDGE_MACHINE_LOGIN_URL whose
// scheme is not https unless the store is a development store and so this is a local run, as
// refusePortZeroPublicURLInProduction does. Both are on the path of a person on the internet. Over
// plain http, anyone on the path could rewrite the edge's device authorization, its
// verification_uri and user_code among them, or serve a page of their own where
// BROKER_EDGE_MACHINE_LOGIN_URL sends the person to type the user code while signed in to Dispatch.
// A setting left empty (a broker with no edge) is refused nothing. Extracted from main so a test
// can drive it directly instead of through fatal, which calls os.Exit.
func refuseHTTPEdgeURLsInProduction(edgeURL, machineLoginURL string, store secretstore.Backend) error {
	if store.Development() {
		return nil
	}
	for _, setting := range []struct{ name, value, what string }{
		{"BROKER_EDGE_URL", edgeURL, "the edge answers callers on the internet"},
		{"BROKER_EDGE_MACHINE_LOGIN_URL", machineLoginURL, "the edge sends a person on the internet to this page to type a user code"},
	} {
		if setting.value == "" {
			continue
		}
		if u, err := url.Parse(setting.value); err == nil && strings.EqualFold(u.Scheme, "https") {
			continue
		}
		return fmt.Errorf("%s %q: %s, so it must be https in production (BROKER_SECRETS_STORE=%s is no development store); only a local run may use http", setting.name, redact.URL(setting.value), setting.what, store.Name())
	}
	return nil
}

// publicURLPortZero reports whether publicURL names port 0, its port read as a number the way
// the bind reads BROKER_LISTEN_ADDR's (net.LookupPort), so ":00" is port 0 as ":0" is. The
// production refusal above and main's derive-from-bind rewrite both read it, so the URL one of
// them takes as port 0 is the one the other does. A URL that does not parse, or names no port
// (an empty one, as in "http://host:", included), names no port 0.
func publicURLPortZero(publicURL string) bool {
	u, err := url.Parse(publicURL)
	if err != nil || u.Port() == "" {
		return false
	}
	port, err := net.LookupPort("tcp", u.Port())
	return err == nil && port == 0
}

// testTimeUnitAllowed is false in every ordinary build of the broker. Only a build with the tag
// cipher_test_time_unit sets it true (test_time_unit.go), and only tests make that build.
var testTimeUnitAllowed = false

// refuseTestTimeUnitInOrdinaryBuild refuses BROKER_TEST_SECOND and
// BROKER_PROJECT_ACCESS_TEST_FAILURE_TTL in every ordinary build, on a development store outside a
// cluster too, so no deployment and no local stack a person runs takes either of them. main runs it
// beside refuseAirlockTestSettingsInProduction, before the database opens or a socket binds.
func refuseTestTimeUnitInOrdinaryBuild(cfg config.Config, allowed bool) error {
	if allowed {
		return nil
	}
	if cfg.TestSecond != 0 {
		return errors.New("BROKER_TEST_SECOND is for tests alone and is refused by this build; take it out")
	}
	if cfg.ProjectAccessTestFailureTTL != 0 {
		return errors.New("BROKER_PROJECT_ACCESS_TEST_FAILURE_TTL is for tests alone and is refused by this build; take it out")
	}
	return nil
}

// brokerSweep is BROKER_SWEEP_SECONDS in the broker's time unit (config.Config.TimeUnit), the one
// interval the sweeper and the serving clock share.
func brokerSweep(cfg config.Config) time.Duration {
	return time.Duration(cfg.SweepSeconds) * cfg.TimeUnit()
}

// newBrokerSweeper is the broker's sweeper, every BROKER_SWEEP_SECONDS in the broker's time unit
// (config.Config.TimeUnit).
func newBrokerSweeper(cfg config.Config, enr *enroll.Service, reqMachine *requests.Machine, mach *machine.Service, oauthStore *oauthstore.Store, waker func(context.Context, string, string, string)) *requests.Sweeper {
	return &requests.Sweeper{
		Enrollments:   enr,
		Machine:       reqMachine,
		MachineLogins: mach,
		OAuth:         oauthStore,
		Interval:      brokerSweep(cfg),
		Wake:          waker,
	}
}

// newServingClock is the broker's serving clock, beating every BROKER_SWEEP_SECONDS in the broker's
// time unit (config.Config.TimeUnit) and reading a gap of leasetime.NotServingSweeps beats as no
// broker serving.
func newServingClock(cfg config.Config, enr *enroll.Service, onReplicas func(int)) *enroll.ServingClock {
	sweep := brokerSweep(cfg)
	return &enroll.ServingClock{
		Enrollments:     enr,
		Interval:        sweep,
		NotServingAfter: leasetime.NotServingSweeps * sweep,
		OnReplicas:      onReplicas,
	}
}

// refuseAirlockTestSettingsInProduction refuses every setting of the airlock's local stand-ins:
// the eleven BROKER_AIRLOCK_TEST_* ones, the result grant's one, the time unit's one, project
// access's one, the proxy chain's three and the judge's one, unless the store is a development
// store and so this is a local run, as the port-0 refusal above does and for the same reason: each
// points the broker at a stand-in, lets it dial an address no production proxy may dial, shortens
// a grant, time unit or failure cache below what production gives it, moves its clock, or turns
// off a check the proxy or the judge is made of. One reaching a real deployment must fail loudly
// at boot rather than quietly serve a broker that is not the one the operator configured. The
// refusal names the variable it found, since an operator reads which of its settings it has to
// take out. Extracted from main so a test can drive it directly instead of through fatal, which
// calls os.Exit.
func refuseAirlockTestSettingsInProduction(cfg config.Config, store secretstore.Backend) error {
	if store.Development() {
		return nil
	}
	for _, setting := range []struct {
		name string
		set  bool
	}{
		{"BROKER_AIRLOCK_TEST_GITHUB_API_BASE", cfg.AirlockTestGitHubAPIBase != ""},
		{"BROKER_AIRLOCK_TEST_GOOGLE_TOKEN_URL", cfg.AirlockTestGoogleTokenURL != ""},
		{"BROKER_AIRLOCK_TEST_ANTHROPIC_TOKEN_URL", cfg.AirlockTestAnthropicTokenURL != ""},
		{"BROKER_AIRLOCK_TEST_IAM_CREDENTIALS_URL", cfg.AirlockTestIAMCredentialsURL != ""},
		{"BROKER_AIRLOCK_TEST_DIAL_ALLOW", len(cfg.AirlockTestDialAllow) > 0},
		{"BROKER_AIRLOCK_TEST_UPSTREAM_CA_FILE", cfg.AirlockTestUpstreamCAFile != ""},
		{"BROKER_AIRLOCK_TEST_RESOLVE", len(cfg.AirlockTestResolve) > 0},
		{"BROKER_AIRLOCK_TEST_KEEP_VALUES", cfg.AirlockTestKeepValues},
		{"BROKER_AIRLOCK_TEST_NO_KIND", cfg.AirlockTestNoKind},
		{"BROKER_AIRLOCK_TEST_AZURE_AUTHORITY", cfg.AirlockTestAzureAuthority != ""},
		{"BROKER_AIRLOCK_TEST_GITHUB_API_HOST", cfg.AirlockTestGitHubAPIHost != ""},
		{"BROKER_RESULT_GRANT_TEST_SECONDS", cfg.ResultGrantTestSeconds != 0},
		{"BROKER_TEST_SECOND", cfg.TestSecond != 0},
		{"BROKER_PROJECT_ACCESS_TEST_FAILURE_TTL", cfg.ProjectAccessTestFailureTTL != 0},
		{"BROKER_PROXY_TEST_CA_URL", cfg.ProxyTestCAURL != ""},
		{"BROKER_PROXY_TEST_CLOCK_OFFSET_FILE", cfg.ProxyTestClockOffsetFile != ""},
		{"BROKER_PROXY_TEST_RENEWAL_MARGIN", cfg.ProxyTestRenewalMargin != nil},
		{"BROKER_JUDGE_TEST_SKIP_CHECKS", cfg.JudgeTestSkipChecks},
	} {
		if setting.set {
			return fmt.Errorf("%s is for the broker's local stack alone and is set on a production start (BROKER_SECRETS_STORE=%s is no development store); take it out", setting.name, store.Name())
		}
	}
	return nil
}

// resultAirlock is what the token endpoint hands a result entry's run beside its placeholder
// (oauth.AirlockSettings): the proxy's URL, the authority's roots as they are at each trade
// (proxy.Authority.ReleaseRoots, which a pod on a pool learns from its first intermediate), the
// hosts the proxy block of the profile DISPATCH_RESULTS_TOKEN binds, the local stack's
// BROKER_RESULT_GRANT_TEST_SECONDS, and the results entry each grant records (resultEntryDigest).
// nil when no profile of that name has a proxy block, so the provider grants no run a placeholder.
// Every proxy block binds at least one host (proxyrules.Validate), so Lookup answers the bound
// entry.
func resultAirlock(cfg config.Config, rules proxyrules.Rules, entryDigest string, ca *proxy.Authority) *oauth.AirlockSettings {
	entry := rules.Lookup(oauthwire.AirlockResultsName)
	if entry == nil {
		return nil
	}
	return &oauth.AirlockSettings{
		ProxyURL: cfg.AirlockProxyURL, ProxyRoots: ca.ReleaseRoots,
		ResultHosts:   slices.Clone(entry.Inline.Hosts),
		EntryDigest:   entryDigest,
		GrantLifetime: time.Duration(cfg.ResultGrantTestSeconds) * time.Second,
	}
}

// readAirlockTestUpstreamRoots is the trust store the proxy verifies a service's certificate
// against on its own calls upstream: the host's own roots with the certificates of
// BROKER_AIRLOCK_TEST_UPSTREAM_CA_FILE added, so a local stack's stand-in services verify while
// every real host still verifies as it did. An empty path answers nil, which is the host's
// roots alone. A file that cannot be read or holds no certificate refuses the boot: a run that
// quietly trusted nothing extra would fail one call at a time instead.
func readAirlockTestUpstreamRoots(path string) (*x509.CertPool, error) {
	if path == "" {
		return nil, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		// os.ReadFile's own error names the path, so this adds the variable alone.
		return nil, fmt.Errorf("BROKER_AIRLOCK_TEST_UPSTREAM_CA_FILE: %w", err)
	}
	pool, err := x509.SystemCertPool()
	if err != nil {
		return nil, fmt.Errorf("BROKER_AIRLOCK_TEST_UPSTREAM_CA_FILE: the host's own roots: %w", err)
	}
	if !pool.AppendCertsFromPEM(data) {
		return nil, fmt.Errorf("BROKER_AIRLOCK_TEST_UPSTREAM_CA_FILE %s: holds no PEM certificate", path)
	}
	return pool, nil
}

// proxyAuthority is the proxy's certificate authority as the settings name it, on rules' bound
// hosts: with BROKER_PROXY_CA_POOL, one that asks that pool for this pod's intermediate on ctx
// from now on and renews it (proxy.Authority.Intermediates), with the pod's own Google credential
// or, at the local stand-in BROKER_PROXY_TEST_CA_URL names, none; without it, the mounted pair,
// read now and refused now. Either way every release carries BROKER_PROXY_RELEASE_ROOTS_FILE's
// roots beside its own, and BROKER_PROXY_TEST_CLOCK_OFFSET_FILE moves its clock. Each refusal
// names the setting it is about.
func proxyAuthority(ctx context.Context, cfg config.Config, rules proxyrules.Rules) (*proxy.Authority, error) {
	releaseRoots, err := readProxyReleaseRoots(cfg.ProxyReleaseRootsFile)
	if err != nil {
		return nil, err
	}
	options := proxy.AuthorityOptions{ReleaseRoots: releaseRoots, Hosts: boundHosts(rules), Log: slog.Default()}
	if cfg.ProxyTestClockOffsetFile != "" {
		clock, err := proxy.NewOffsetFileClock(cfg.ProxyTestClockOffsetFile)
		if err != nil {
			return nil, fmt.Errorf("BROKER_PROXY_TEST_CLOCK_OFFSET_FILE: %w", err)
		}
		options.Clock = clock
	}
	if cfg.ProxyCAPool == "" {
		authority, err := proxy.NewAuthority(cfg.AirlockCACertFile, cfg.AirlockCAKeyFile, options)
		if err != nil {
			// Named by the two variables an operator sets, since what the refusal is about is
			// the files they name.
			return nil, fmt.Errorf("BROKER_AIRLOCK_CA_CERT_FILE and BROKER_AIRLOCK_CA_KEY_FILE: %w", err)
		}
		slog.Info("proxy certificate authority", "source", "mounted", "release_roots", len(releaseRoots))
		return authority, nil
	}
	pool := proxy.Pool{Name: cfg.ProxyCAPool, Endpoint: cfg.ProxyTestCAURL}
	if pool.Endpoint == "" {
		pool.Token = &secrets.OwnGoogleCredential{}
	}
	renewBefore := proxy.IntermediateRenewBefore
	if cfg.ProxyTestRenewalMargin != nil {
		renewBefore = *cfg.ProxyTestRenewalMargin
	}
	authority := proxy.NewPoolAuthority(options)
	slog.Info("proxy certificate authority", "source", "pool", "pool", cfg.ProxyCAPool, "renew_before", renewBefore.String(),
		"release_roots", len(releaseRoots))
	go authority.Intermediates(ctx, pool, renewBefore)
	return authority, nil
}

// readProxyReleaseRoots is BROKER_PROXY_RELEASE_ROOTS_FILE's roots, none for an empty path. A
// file that cannot be read, holds no PEM certificate, holds a block of any other kind - a key
// among them, which would otherwise ride in every release - or a certificate that is no
// certificate authority refuses the boot, naming the setting.
func readProxyReleaseRoots(path string) ([]*x509.Certificate, error) {
	if path == "" {
		return nil, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("BROKER_PROXY_RELEASE_ROOTS_FILE: %w", err)
	}
	var roots []*x509.Certificate
	for block, rest := pem.Decode(data); block != nil; block, rest = pem.Decode(rest) {
		if block.Type != "CERTIFICATE" {
			return nil, fmt.Errorf("BROKER_PROXY_RELEASE_ROOTS_FILE %s: block %d is a %s, and the file holds root certificates alone", path, len(roots)+1, block.Type)
		}
		root, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("BROKER_PROXY_RELEASE_ROOTS_FILE %s: certificate %d: %w", path, len(roots)+1, err)
		}
		if !root.IsCA {
			return nil, fmt.Errorf("BROKER_PROXY_RELEASE_ROOTS_FILE %s: certificate %d (%s) is no certificate authority", path, len(roots)+1, root.Subject)
		}
		roots = append(roots, root)
	}
	if len(roots) == 0 {
		return nil, fmt.Errorf("BROKER_PROXY_RELEASE_ROOTS_FILE %s: holds no PEM certificate", path)
	}
	return roots, nil
}

// boundHosts is every host a kind or inline dpop binding of rules binds, each once, in rules'
// order: the hosts the proxy signs a leaf for, which its certificate must be able to sign for.
func boundHosts(rules proxyrules.Rules) []string {
	var hosts []string
	add := func(names []string) {
		for _, host := range names {
			if !slices.Contains(hosts, host) {
				hosts = append(hosts, host)
			}
		}
	}
	for _, kind := range rules.Kinds {
		add(kind.Hosts)
	}
	for _, binding := range rules.Names {
		if binding.Inline != nil {
			add(binding.Inline.Hosts)
		}
	}
	return hosts
}

// airlockTestResolver is BROKER_AIRLOCK_TEST_RESOLVE as the proxy's Resolve: the address the
// setting gives a host, and the proxy's own lookup (proxy.ResolveHost) for every host it
// does not name, so a host this setting says nothing about resolves exactly as it would with
// the setting unset. It answers nil for a setting that names none, which leaves the proxy its
// own resolver.
func airlockTestResolver(hosts map[string]netip.Addr) func(context.Context, string) ([]netip.Addr, error) {
	if len(hosts) == 0 {
		return nil
	}
	return func(ctx context.Context, host string) ([]netip.Addr, error) {
		if addr, named := hosts[host]; named {
			return []netip.Addr{addr}, nil
		}
		return proxy.ResolveHost(ctx, host)
	}
}

// proxyDestinations is BROKER_PROXY_PRIVATE_UPSTREAM's entries as the proxy takes them.
func proxyDestinations(upstreams []config.PrivateUpstream) []proxy.PrivateUpstream {
	destinations := make([]proxy.PrivateUpstream, len(upstreams))
	for i, upstream := range upstreams {
		destinations[i] = proxy.PrivateUpstream{Host: upstream.Host, URL: upstream.URL}
	}
	return destinations
}

// proxyTestDial is the port half of BROKER_AIRLOCK_TEST_RESOLVE as the proxy's Dial: a dial to
// an address whose entry named a port goes to that port, whatever port the CONNECT named, so a
// stand-in service on loopback needs no privileged port 443; every other dial is a net.Dialer's,
// as with the setting unset. The proxy hands its Dial an address it resolved and checked, never a
// name, so the port follows the address the check read. It answers nil for a setting that names
// no port, which leaves the proxy its own dialer.
func proxyTestDial(ports map[netip.Addr]uint16) func(context.Context, string, string) (net.Conn, error) {
	if len(ports) == 0 {
		return nil
	}
	var dialer net.Dialer
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		if at, err := netip.ParseAddrPort(addr); err == nil {
			if port, named := ports[at.Addr()]; named {
				addr = netip.AddrPortFrom(at.Addr(), port).String()
			}
		}
		return dialer.DialContext(ctx, network, addr)
	}
}

// readProfilesFile reads one profiles file through parse: policy.ParseProfiles for a file about to
// be served, and policy.DecodeProfiles for the file in force that `profiles check` compares a
// change against. A path that cannot be read is os.ReadFile's own error, which names the path,
// and a file parse refuses is that refusal under the file's name, since the refusal names the
// profile and the field, or the parse position, and not the path.
func readProfilesFile(path string, parse func([]byte) (policy.Profiles, error)) (policy.Profiles, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return policy.Profiles{}, err
	}
	profiles, err := parse(data)
	if err != nil {
		return policy.Profiles{}, fmt.Errorf("%s: %w", path, err)
	}
	return profiles, nil
}

// readProfiles reads the profiles file, the path BROKER_PROFILES_FILE names, as the boot serves
// it: policy.ParseProfiles, which holds each profile to the file's shape in the words
// `profiles check` refuses it in too, and then Profiles.CheckRequesters, which reads each
// requester service against the deployment's registered services, a setting `profiles check`
// has no reader of. An empty path is a deployment with no profiles, and answers no profile, no
// proxy rule and a Digest of "" for every name. Anything else refuses the boot: a path that
// cannot be read, a file that is not JSON (whose refusal names the parse position), and a profile
// either reader refuses (whose refusal names the profile and the field). Each refusal names the
// setting beside what the reader said, since the policy package names a profiles file no way
// but by its contents.
func readProfiles(path string, services []string) (policy.Profiles, error) {
	if path == "" {
		return policy.Profiles{}, nil
	}
	profiles, err := readProfilesFile(path, policy.ParseProfiles)
	if err != nil {
		return policy.Profiles{}, fmt.Errorf("BROKER_PROFILES_FILE: %w", err)
	}
	if err := profiles.CheckRequesters(services); err != nil {
		return policy.Profiles{}, fmt.Errorf("BROKER_PROFILES_FILE: %s: %w", path, err)
	}
	return profiles, nil
}

// airlockListen is brokerBoot.ListenAirlock in production: the bind on
// BROKER_AIRLOCK_LISTEN_ADDR, and nil for a deployment whose profiles file declares no kind and
// holds no dpop block, proxied naming those it does (config.AirlockSubjects). Nil rather than a
// bind of the default address, because a broker with no airlock holds back no name, so a proxy
// port there would be a port that authenticates nobody and carries nothing.
func airlockListen(cfg config.Config, proxied []string) func() (net.Listener, error) {
	if len(proxied) == 0 {
		return nil
	}
	return listenTCP(cfg.AirlockListenAddr)
}

// edgeListen is brokerBoot.ListenEdge in production: the bind on BROKER_EDGE_LISTEN_ADDR, and nil
// for a deployment that names no edge, which binds nothing for one.
func edgeListen(cfg config.Config) func() (net.Listener, error) {
	if cfg.EdgeListenAddr == "" {
		return nil
	}
	return listenTCP(cfg.EdgeListenAddr)
}

// peerReread is the reread listener's Refresh (reread.Listener): the reread of name another pod
// told this one to make, current's RefreshOne. A peer served the reread, so this pod's airlock
// proxy may be holding the old value of that name: it drops each name the reread moved
// (policy.Lookup.Moved), by the rule the reread route's own drop follows. The proxy holds a
// grant's values by the name the grant was released under, which for a profile of another name
// is the profile's own, so a reread of a source drops its profiles, and a reread of a profile
// drops its source and its sibling profiles; dropping the reread name alone left the old value in
// every request of the others until their grants ended, and a stored value has no expiry. A type
// secret's held values are tokens minted from its value, which a reread that left that value's
// version alone gives no reason to mint again, and anyone may ask for a reread. A reread whose
// context ended during its value read alone (policy.ErrValueUnchecked) has merged the tags it
// read, which this pod now serves, so it is a reread that ran: it answers nil, and the next load
// reads the value again. A reread of an access word's name whose App it merged and whose own read
// of the word's name then failed (policy.ErrWordNameUnread) is a reread that ran as well: the
// App's value version may have moved, so it drops the names Moved lists, the App's names and the
// word's name, before it answers the error, which the listener logs. Any other error is a reread
// that did not run, which the listener logs: it moved no type secret's value version, so it drops
// none of a type secret's names, and it drops a stored value's as every reread of one does.
func peerReread(current *policy.Current, dropAirlockName func(string)) func(context.Context, string) error {
	return func(ctx context.Context, name string) error {
		lk, err := current.RefreshOne(ctx, name)
		for _, affected := range lk.Moved {
			dropAirlockName(affected)
		}
		if errors.Is(err, policy.ErrValueUnchecked) {
			return nil
		}
		return err
	}
}

// metricsHandler is what the metrics port serves: registry's scrape at GET /metrics in the
// Prometheus text format (the pattern takes HEAD too, as every GET pattern of a ServeMux does),
// and GET /livez, the NATS auth service's liveness, and nothing else - every other path is 404 and
// every method there but GET and HEAD is 405 - so a scraper or a probe reaches no route of the API
// through it, and no caller of the API reaches either (the API's mux registers neither).
//
// GET /livez is natscallout.Livez on the auth service this broker started, which answers the whole
// of it, the broker that runs no auth service included.
func metricsHandler(registry *metrics.Registry, callout *atomic.Pointer[natscallout.Service]) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", registry.Handler())
	mux.Handle("GET /livez", natscallout.Livez(callout.Load))
	return mux
}

// newRequestMachine builds the requests.Machine the broker decides every secret request with, from
// its configuration: the audience and skew every request object is checked against, and, for each
// service account, the registered service a pod running as it proves, for each Google
// service account, the one a machine of that fleet proves and the person its exchange entry
// names, for each service account BROKER_POD_OPERATORS maps, the person a pod enrolled under its
// login acts for, and, for each google-service-account secret, the one account the deployment
// binds it to and so the only one its release mints a token for. A grant lasts the lifetime its
// request signed, or until its session ends. A name its secret's proxy tag puts behind a kind of
// the profiles file is released as placeholders (the machine reads the airlock's rules from the
// live policy), and every such release carries the proxy's URL and the authority's roots as they
// are at that release (ReleaseRoots), since a pod on a pool learns its root from its first
// intermediate. retry is the one retry policy and
// process-wide retry budget of the three minters that call an upstream over HTTP (main's is
// secrets.NewRetry on the process's registry, which broker_mint_attempts_total is counted on), so
// a GitHub brownout that spends the budget leaves a Google mint's failure unretried too: each
// holds the one pointer, which typeMinters' copies keep. dispatch is the broker's one read of
// Dispatch (judgeDispatch), nil where BROKER_JUDGE_DISPATCH_URL is unset; where it is set it also
// names a Legion pod's issue's assignee, whose Inbox lists that pod's request for a shared secret.
// groupReader is the broker's one reader of group members (newGroupReader), which the machine's
// decisions, revokes and lists and its chain check ask who is a member of a group.
func newRequestMachine(cfg config.Config, st *store.Store, current *policy.Current, secretStore secretstore.Store, replay func(context.Context, string, time.Time) (bool, error), ca *proxy.Authority, retry *secrets.Retry, dispatch *judge.Dispatch, groupReader record.Directory) *requests.Machine {
	githubApp := secrets.GitHubApp{Base: cfg.AirlockTestGitHubAPIBase, Retry: retry}
	// The grant re-checks compare a frozen source under the two prefixes in the store's own source
	// form (secretstore.Config.SourcePrefixes), the second one a store move leaves or reaches
	// (BROKER_SECRETS_SECOND_PREFIX), and nothing else of the broker reads the second.
	sourcePrefix, secondSourcePrefix := cfg.Secrets.SourcePrefixes()
	m := &requests.Machine{
		Store: st, Policy: current, Secrets: secretStore, PendingTTL: agentSecretPendingTTL,
		SourcePrefix: sourcePrefix, SecondSourcePrefix: secondSourcePrefix,
		Audience: cfg.PublicURL, EdgeAudience: cfg.EdgeURL, Skew: time.Duration(cfg.ProofSkewSeconds) * time.Second, Replay: replay,
		ServicesByAccount: cfg.ServicesByAccount,
		ServiceEnrollers:  cfg.ServiceEnrollers,
		PodOperators:      cfg.PodOperators,
		// The three types whose minter calls an endpoint of its own carry the local stack's
		// stand-in endpoints when it named them, and the real ones otherwise: a minter left
		// zero mints against GitHub, Google and Anthropic themselves.
		Minters: typeMinters(
			githubApp,
			secrets.GoogleLogin{TokenURL: cfg.AirlockTestGoogleTokenURL, Retry: retry},
			secrets.AzureLogin{TokenFile: cfg.AzureTokenFile, SecretName: cfg.AzureLoginSecret},
			// The google-service-account minter takes the deployment's binding of each such
			// secret to the one account it may mint for (BROKER_SERVICE_ACCOUNT_SECRETS): the
			// broker holds Token Creator on every bound account, so the binding and not the
			// secret's stored value is what chooses the account, and a secret the deployment
			// binds to none mints nothing. It still impersonates with the broker pod's own
			// Workload Identity credentials, which it finds on its first mint and keeps, and
			// asks Google's own IAM endpoint. It is passed by pointer because that is where it
			// keeps those credentials.
			&secrets.GoogleServiceAccount{Accounts: cfg.ServiceAccountSecrets, Retry: retry},
			// The anthropic-federation minter takes the same binding: the broker may mint the
			// identity token of every bound account, so the binding chooses the account. Each
			// exchange presents an identity token read for it alone (no cache), which it sends
			// once, and counts that one attempt on the same Retry. The local stack names its
			// stand-ins of the exchange and of IAM's generateIdToken; empty, each is the real one.
			&secrets.AnthropicFederation{
				Accounts:      cfg.ServiceAccountSecrets,
				IdentityToken: (&ciphertoken.GoogleAccounts{Audience: secrets.AnthropicAudience, IAMCredentialsURL: cfg.AirlockTestIAMCredentialsURL}).Read,
				TokenURL:      cfg.AirlockTestAnthropicTokenURL,
				Retry:         retry,
			}),
		// A GitHub App token a release minted and hands to nobody - a release that failed after
		// the mint, or a name behind the airlock - goes back to GitHub through the same minter's
		// endpoint and retry. A github-installations token has no give-back: it is the token the
		// secret stores, which every other release of it hands over too.
		GiveBacks:       map[string]requests.GiveBack{policy.TypeGitHubApp: githubApp.GiveBack},
		AirlockProxyURL: cfg.AirlockProxyURL,
		ProxyRoots:      ca.ReleaseRoots,
		// BROKER_SIGNIN=off: nobody signs in to approve, so a name that would wait for a
		// person is denied at once.
		SignInOff: cfg.SignInOff,
		// BROKER_GITHUB_APP_FIELD=off: the github_app field an agent-secrets of a release before
		// --target sends is refused 400 GITHUB_APP_FIELD_REMOVED rather than answered. Unset, it
		// is answered for the requesters and the secrets below, and for nothing else.
		GitHubAppFieldOff: cfg.GitHubAppFieldOff,
		// BROKER_GITHUB_APP_FIELD_REQUESTERS: the registered services and people that field is
		// answered for, separated by commas or spaces. Unset, the broker answers no service at
		// all, and a person asking for their own App is answered whatever it names, so a
		// deployment's own value is what turns the answer on for its pods.
		GitHubAppFieldRequesters: cfg.GitHubAppFieldRequesters,
		// BROKER_GITHUB_APP_FIELD_SECRETS: the stored github-app secrets that field hands over
		// outside the airlock, separated by commas or spaces. Unset, the broker names none, so
		// it answers the field for no secret at all.
		GitHubAppFieldSecrets: cfg.GitHubAppFieldSecrets,
		Groups:                groupReader,
	}
	m.Chain = requests.NewChainVerifier(st, cfg.PublicURL, time.Duration(cfg.ProofSkewSeconds)*time.Second, m.Policy)
	m.Chain.Groups = groupReader
	if dispatch != nil {
		m.Assignees = dispatch
	}
	return m
}

// projectAccessHTTPClient is the HTTP client the broker reads Dispatch's project access with: Go's
// default transport, but keeping requests.MaySeeAtOnce idle connections to Dispatch rather than
// the default two, since one row, and one list, asks Dispatch that many questions at once. With
// two kept, each round of a row's questions would close all but two of the connections the round
// before it opened, and open as many again.
func projectAccessHTTPClient() *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConnsPerHost = requests.MaySeeAtOnce
	return &http.Client{Transport: transport}
}

// endUnrecordedSignIns reports whether a trade ends the sessions of a sign-in from before
// migration 0047 that recorded no account. The broker does that only where it can ask Dispatch:
// projectAccess is nil exactly when BROKER_PROJECT_ACCESS_URL is unset.
func endUnrecordedSignIns(projectAccess projectaccess.Access) bool {
	return projectAccess != nil
}

// projectAccessClients is the broker's two clients of the Dispatch at baseURL, both reading the
// broker's own projected ServiceAccount token at tokenFile, read at call time: its project access,
// over projectAccessHTTPClient, and the repository answer GET /v1/project-repositories relays. Both
// are nil when baseURL is empty, so a broker with no BROKER_PROJECT_ACCESS_URL holds none. Each
// names the broker's build in its User-Agent (buildRelease). The
// project access client is the concrete client, which main keeps answers on (Client.Keep) and
// builds the hold gate on; main puts it in an Access field only where it is not nil, since a nil
// *Client in an interface is a non-nil Access. main wires the broker with these, and the test of the
// client's connections reads its project access through this same call, so a client built here on
// another transport fails it.
func projectAccessClients(baseURL, tokenFile string, failureTTL time.Duration) (*projectaccess.Client, api.ProjectRepositoriesReader) {
	if baseURL == "" {
		return nil, nil
	}
	account := ciphertoken.NewAccountToken("BROKER_PROJECT_ACCESS_TOKEN_FILE", tokenFile)
	access := projectaccess.New(baseURL, account, projectAccessHTTPClient())
	access.Commit = buildRelease()
	access.FailureTTL = failureTTL
	repositories := projectrepos.New(baseURL, account, nil)
	repositories.Commit = buildRelease()
	return access, repositories
}

// The broker's group reader answers every question a decision site asks of group members.
var _ record.Directory = (*groups.Reader)(nil)

// newGroupReader is the broker's one reader of Google group members: it reads the Directory API
// at BROKER_DIRECTORY_URL (Google's when unset) with the token of the reader account
// BROKER_DIRECTORY_ACCOUNT names, which it mints at IAM's generateAccessToken (iamURL, Google's
// when empty, where a test names its stand-in) with own, this pod's own Google credential. With no
// reader account it reads no group, and every group admits nobody. The first policy load starts it
// on the serving context (loadFirstPolicy).
func newGroupReader(cfg config.Config, iamURL string, own oauth2.TokenSource) *groups.Reader {
	return &groups.Reader{
		BaseURL: cfg.DirectoryURL,
		Source:  groups.NewTokenSource(groups.TokenOptions{Account: cfg.DirectoryAccount, IAMCredentialsURL: iamURL, Default: own}),
		Log:     slog.Default(),
	}
}

// policyLoader is the loader of the broker's policy: the namespace secretStore holds under
// BROKER_SECRETS_PREFIX, the registered services, the service-account bindings, the profiles file,
// the store-read counter on registry, groupReader, which the loader's Current stamps on every set
// it makes live and names each full load's groups to, and whether the uppercase names are off
// (BROKER_UPPERCASE_NAMES).
func policyLoader(cfg config.Config, secretStore secretstore.Store, profiles policy.Profiles, registry *metrics.Registry, groupReader record.Directory) policy.Loader {
	// The policy serves each profile by its name, checked against its source at every publish,
	// and folds each profile's digest into its version, so an edit of a profile's entry ends that
	// name's grants. With no profiles file it serves no profile and refuses every github-app
	// secret, whose tokens a profile alone scopes.
	return policy.Loader{Store: secretStore, Prefix: cfg.Secrets.Prefix(), Services: serviceNames(cfg), ServiceAccounts: cfg.ServiceAccountSecrets, Profiles: profiles,
		StoreReads: policy.NewStoreReads(registry), Groups: groupReader, UppercaseNamesOff: cfg.UppercaseNamesOff}
}

// firstGroupReadsWait bounds how long the first policy load waits for the group reads it started
// before the pod serves: a read is a token mint and a page or two of members, well inside it, and
// a Directory that does not answer holds the boot no longer than this.
const firstGroupReadsWait = 15 * time.Second

// loadFirstPolicy is the broker's first policy load (the boot's LoadPolicy): it starts the group
// reader on serving, as the reload does, so a read a load starts and the hourly read end when the
// broker stops serving rather than at the signal, and a draining pod still admits the members it
// read; it loads the policy, which names its groups to the reader and starts their reads; and it
// waits up to wait for those reads, so the pod does not serve its first requests with no group
// read yet. A read still under way after the wait goes on, and its group admits nobody until it
// ends; a failed one is read again at the next load (groups.Reader.Want).
func loadFirstPolicy(serving context.Context, loader policy.Loader, groupReader *groups.Reader, registry *metrics.Registry, wait time.Duration) (*policy.Current, error) {
	groupReader.Start(serving)
	current, err := policy.NewCurrent(serving, loader, policyRefresh)
	if err != nil {
		return nil, err
	}
	firstReads, cancel := context.WithTimeout(serving, wait)
	groupReader.WaitReads(firstReads)
	cancel()
	policy.NewUnservableSecrets(registry, current)
	return current, nil
}

// judgeDispatch is the broker's one read of Dispatch, at BROKER_JUDGE_DISPATCH_URL under the token
// BROKER_JUDGE_DISPATCH_TOKEN_FILE holds, and nil where that URL is unset: the model judge reads a
// request's issue with it, and the request machine a Legion pod's issue's assignee. main builds it
// once and hands both the same one, so they share its token cache and its client.
func judgeDispatch(cfg config.Config) *judge.Dispatch {
	if cfg.JudgeDispatchURL == "" {
		return nil
	}
	return &judge.Dispatch{
		BaseURL: cfg.JudgeDispatchURL,
		Account: ciphertoken.NewAccountToken("BROKER_JUDGE_DISPATCH_TOKEN_FILE", cfg.JudgeDispatchTokenFile),
		HTTP:    &http.Client{Timeout: judgeDispatchTimeout},
		Commit:  buildRelease(),
	}
}

// The request machine answers every question the model judge asks of the broker. The assertion
// lives here, where the two already meet, and never in internal/cipher/requests: that package
// must not import the judge, since the judge imports it. Breaking either of the three methods
// fails this build rather than a deployment's first judged request.
var _ judge.Requests = (*requests.Machine)(nil)

// judgeDispatchTimeout bounds each of the judge's Dispatch GETs (the issue, its spec document and
// the ask the reason cites). A run's own 30-second
// budget already ends a read whose server never answers, but that budget is shared with the
// 20-second model call, so a client with no timeout of its own would let one stalled read eat
// the whole run. Ten seconds is wake.Envoy's own bound for the same kind of call, an authorized
// GET against a service inside the cluster. The request machine's assignee read holds itself to
// a shorter bound of its own (requests' assigneeBound).
const judgeDispatchTimeout = 10 * time.Second

// wireJudge gives m the broker's model judge, when this deployment configures one, and logs in
// one line which of the two brokers this is. The five settings are all-or-none (config.Load
// refuses a start that sets some of them), so the model URL alone says whether there is a judge,
// and a judge always has dispatch, the read of Dispatch main built once and gave m as well.
// The line of a broker with a judge names the identity whose token it presents to its model:
// metadata for the metadata server's identity token, or the service account
// BROKER_JUDGE_MODEL_ACCOUNT names, whose token is minted at generateIdToken. It is read off the
// reader the model holds, so the line shows what was wired rather than what was configured.
//
// ctx is main's own signal.NotifyContext, which the first SIGTERM cancels, and not boot's
// `serving`, which outlives the drain: every run hangs off it, so one in flight when the broker
// is asked to stop ends there, before the drain, and leaves its request pending for the person who
// decides it today. A run still before its verdict writes nothing at all; one whose approval the
// stop cuts writes its request.judged row on a context of its own, which lasts until the run's own
// deadline, and at least a second (judge's rowContext), so the write may go on into the drain,
// saying the approval was not applied, unless the approval's own row shows it applied. That is
// the right way round for a judge where it is not for the policy reload — a half-finished reload
// costs a pod stale tags for its drain, while a half-finished run would approve a credential as
// the pod goes away.
func wireJudge(ctx context.Context, cfg config.Config, m *requests.Machine, dispatch *judge.Dispatch) {
	if cfg.JudgeModelURL == "" {
		// config.Load refuses a judge beside BROKER_SIGNIN=off, so an off broker always lands here,
		// and its line says what such a broker does with a request a person would decide.
		detail := "none of " + strings.Join(config.JudgeSettings, ", ") + " is set, so every human-tier request waits for the person who decides it today"
		if cfg.SignInOff {
			detail = "BROKER_SIGNIN=off: no request waits for a person, since every one a person would decide is denied at once, so there is nothing for a judge to decide"
		}
		slog.Info("model judge", "state", "off", "detail", detail)
		return
	}
	account := ciphertoken.NewGoogleAccount(cfg.JudgeModelAudience)
	account.ServiceAccount = cfg.JudgeModelAccount
	runner := judge.New(ctx, judge.Options{
		Policy:     m.Policy,
		Dispatch:   *dispatch,
		Model:      judge.NewModel(cfg.JudgeModelURL, cfg.JudgeModel, cfg.JudgeModelProtocol, account),
		Requests:   m,
		SkipChecks: cfg.JudgeTestSkipChecks,
	})
	// The hook the state machine calls for each request it writes pending: the judge takes the
	// machine's own type, so this is the method and nothing else. Consider returns at once, so
	// nothing of a run is on the requester's path.
	m.Judge = runner.Consider
	identity := cmp.Or(account.ServiceAccount, "metadata")
	slog.Info("model judge", "state", "on", "model", cfg.JudgeModel, "protocol", cfg.JudgeModelProtocol,
		"dispatch", redact.URL(cfg.JudgeDispatchURL), "identity", identity, "skip_checks", cfg.JudgeTestSkipChecks)
}

// logPodRegistrars logs, once at boot, what POST /v1/oauth/exchange/pod-sessions admits: how
// many registrar and pod account pairs BROKER_POD_REGISTRARS holds, none being a route that admits
// no registration, and whether BROKER_POD_REGISTRATION_AUDIENCE gives the route a second audience.
// A registrar BROKER_SERVICE_LOGINS does not list cannot call the route, so it registers nothing.
// The boot is not refused over one, since the list may be derived from another source than the
// logins and a refusal would turn a mismatch into an outage; each such registrar gets a WARN line
// naming it instead.
func logPodRegistrars(cfg config.Config, identities identityboot.Boot) {
	slog.Info("pod-session registrars", "entries", len(cfg.PodRegistrars), "registration_audience", identities.PodRegistration != nil)
	for _, registrar := range cfg.PodRegistrars.Registrars() {
		if _, login := cfg.ServiceLogins[registrar]; !login {
			slog.Warn("pod-session registrar cannot log in", "registrar", registrar,
				"detail", "BROKER_POD_REGISTRARS names this account and BROKER_SERVICE_LOGINS does not list it, so it registers no pod")
		}
	}
}

// serviceNames is every registered service, sorted and each once: BROKER_SERVICES' and
// BROKER_VM_SERVICES'. The policy loader serves a secret whose owner tag names one of them as that
// service's, and refuses any other owner that is not a person.
func serviceNames(cfg config.Config) []string {
	names := slices.AppendSeq(slices.Collect(maps.Values(cfg.ServicesByAccount)), slices.Values(cfg.Identity.Services()))
	slices.Sort(names)
	return slices.Compact(names)
}

// issuerKeys reads issuer's published signing keys: the source a token's own key is resolved
// against, both for the verifier that answers whether a token verifies (a projected
// service-account token) and for the RFC 8693 exchange, which
// needs the key itself. It takes the same boot deadline
// discovery does: an issuer that accepts the connection and never answers refuses the boot rather
// than hanging it with no health endpoint serving. No key is fetched here; the first token read
// reads the set.
func issuerKeys(ctx context.Context, issuer string) (*oidc.Keys, error) {
	discovery, cancel := context.WithTimeout(ctx, oidc.DiscoveryTimeout)
	defer cancel()
	return oidc.NewKeys(discovery, issuer)
}

// typeMinters is the broker's minter for each type. Its arguments are the production minters in
// newRequestMachine; a test passes ones aimed at its own endpoints and projected token file, and
// its own binding of each google-service-account and anthropic-federation secret to the account
// that minter may mint for, which in production is BROKER_SERVICE_ACCOUNT_SECRETS; a minter given
// no binding at all mints no secret of that type. The google-service-account and
// anthropic-federation minters are pointers: a method value would otherwise copy the credentials
// each caches away from the minter every later mint reads. The other two are copied, and each
// Retry they hold is a pointer, so minters given one Retry still draw from its one budget. The
// github-installations minter takes no setting and calls no endpoint: it reads the tokens the
// secret stores, so it is built here.
func typeMinters(githubApp secrets.GitHubApp, googleLogin secrets.GoogleLogin, azureLogin secrets.AzureLogin, googleServiceAccount *secrets.GoogleServiceAccount, anthropicFederation *secrets.AnthropicFederation) map[string]requests.Minter {
	return map[string]requests.Minter{
		policy.TypeGitHubApp:            githubApp.Mint,
		policy.TypeGitHubInstallations:  secrets.GitHubInstallations{}.Mint,
		policy.TypeGoogleLogin:          googleLogin.Mint,
		policy.TypeAzureLogin:           azureLogin.Mint,
		policy.TypeGoogleServiceAccount: googleServiceAccount.Mint,
		policy.TypeAnthropicFederation:  anthropicFederation.Mint,
	}
}

// The sign-in client check's lines (checkSignInClient). Each says that a pass found other than
// what the line before it said, keyed on the check's state and on whether its write failed, never
// on an error's text, as enroll.ServingClock.Run logs its beats: a provider that stays away for a
// day writes one line, not one each clientCheckInterval.
const (
	// clientCheckFailedMessage is logged, at WARN, by a pass that finds a state other than ready
	// and other than the state this message last named since the client was last ready, followed
	// by state=, issuer= and error=.
	clientCheckFailedMessage = "broker: the sign-in client check"
	// clientCheckReadyMessage is logged, at INFO, by a pass that finds the client ready after a
	// clientCheckFailedMessage line, followed by issuer= and was=<the state that line named>.
	clientCheckReadyMessage = "broker: the sign-in client check finds the client ready again"
	// clientCheckUnwrittenMessage is logged, at WARN, by a pass whose write fails when the pass
	// before it wrote, followed by state= and error=.
	clientCheckUnwrittenMessage = "broker: the sign-in client check was not written"
	// clientCheckWrittenMessage is logged, at INFO, by a pass that writes after a pass that logged
	// clientCheckUnwrittenMessage, followed by state=.
	clientCheckWrittenMessage = "broker: the sign-in client check is written again"
)

// clientCheckLog is what the client check last logged, which runClientChecks holds from one pass
// to the next so that a pass logs a change and nothing while nothing changes. Its zero value is a
// check that has logged nothing, which is the same as one that last found the client ready and
// wrote it: a pass that finds that logs nothing.
type clientCheckLog struct {
	// notReady is the state clientCheckFailedMessage last named, and empty when it has named none
	// since the client was last ready.
	notReady oidc.ClientCheck
	// unwritten is whether the last pass's write failed.
	unwritten bool
}

// runClientChecks checks the sign-in client at once and every clientCheckInterval after, until
// ctx ends, holding what the passes logged.
func runClientChecks(ctx context.Context, signIn approval.SignIn, st *store.Store) {
	var logged clientCheckLog
	for {
		checkSignInClient(ctx, signIn, st, &logged)
		select {
		case <-ctx.Done():
			return
		case <-time.After(clientCheckInterval):
		}
	}
}

// checkSignInClient takes one pass of the client check and writes what it found, with the time,
// into the row GET /signin/status answers. A test drives this rather than waiting an hour for
// the loop above to take its second pass.
//
// Neither half can stop the broker. A provider that cannot be asked is the answer
// issuer_unreachable and a line in the log, not a boot that fails: people sign in through a
// path that reads the discovery document again on its own, so a check that fails says nothing
// about whether the next sign-in works. A write that fails loses this pass's answer and the
// next pass writes again.
//
// Each half logs only a change from what logged holds, which it then updates: the check
// logs clientCheckFailedMessage when it finds a state that is not ready and not the one logged
// last, and clientCheckReadyMessage when it finds ready after one that was not; the write logs
// clientCheckUnwrittenMessage when it fails after one that did not, and clientCheckWrittenMessage
// when it succeeds after one that failed.
func checkSignInClient(ctx context.Context, signIn approval.SignIn, st *store.Store, logged *clientCheckLog) {
	check, err := oidc.CheckClient(ctx, signIn.Issuer, signIn.ClientID, signIn.ClientSecret)
	if ctx.Err() != nil {
		// The process is stopping: this answer is the end of the context, not the provider's,
		// so it is neither logged nor written, and what logged holds stands.
		return
	}
	switch {
	case check == oidc.ClientCheckReady && logged.notReady != "":
		slog.Info(clientCheckReadyMessage, "issuer", redact.URL(signIn.Issuer), "was", logged.notReady)
		logged.notReady = ""
	case check != oidc.ClientCheckReady && check != logged.notReady:
		slog.Warn(clientCheckFailedMessage, "state", check, "issuer", redact.URL(signIn.Issuer), "error", redact.Error(err, signIn.Issuer))
		logged.notReady = check
	}
	err = st.RecordClientCheck(ctx, string(check), time.Now())
	switch {
	case ctx.Err() != nil:
	case err != nil && !logged.unwritten:
		slog.Warn(clientCheckUnwrittenMessage, "state", check, "error", err)
		logged.unwritten = true
	case err == nil && logged.unwritten:
		slog.Info(clientCheckWrittenMessage, "state", check)
		logged.unwritten = false
	}
}

// endSessionsCommand and versionsCommand are two of the four subcommands the broker takes in
// place of serving; the others are `revoke-dispatch-signins` (revokeDispatchSignInsCommand) and
// `profiles check` (profilesCommand, profilescheck.go).
const (
	endSessionsCommand = "end-sessions"
	versionsCommand    = "versions"
)

// runSubcommand runs the subcommand args name and answers its exit code. It is every argument
// this binary takes: an unknown name, a missing or malformed argument to a name it knows, is
// refused with 2 and a usage line, never a fall-through to serving. A removed subcommand is
// refused the same way, naming the one that replaced it. There are five names, so a switch still
// reads as one thing (cmd/dispatch/subcommands.go keeps a table for its eleven).
func runSubcommand(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	switch args[0] {
	case endSessionsCommand:
		if len(args) != 2 || strings.TrimSpace(args[1]) == "" {
			fmt.Fprintf(stderr, "broker: usage: broker %s <login>, one login and nothing else\n", endSessionsCommand)
			return 2
		}
		return endSessions(ctx, strings.TrimSpace(args[1]), stdout, stderr)
	case versionsCommand:
		if len(args) != 1 {
			fmt.Fprintf(stderr, "broker: usage: broker %s, with no argument\n", versionsCommand)
			return 2
		}
		return versions(ctx, stdout, stderr)
	case revokeDispatchSignInsCommand:
		if len(args) != 1 {
			fmt.Fprintf(stderr, "broker: usage: broker %s, with no argument\n", revokeDispatchSignInsCommand)
			return 2
		}
		return revokeDispatchSignIns(ctx, stdout, stderr)
	case profilesCommand:
		if len(args) < 2 || args[1] != profilesCheckCommand {
			fmt.Fprintln(stderr, profilesCheckUsage)
			return 2
		}
		return runProfilesCheck(args[2:], stdout, stderr)
	case removedAirlockCheckCommand:
		fmt.Fprintf(stderr, "broker: %s is removed: the airlock's rules are the kinds of the profiles file now; check that file with broker %s\n",
			removedAirlockCheckCommand, profilesCheckForm)
		return 2
	}
	fmt.Fprintf(stderr, "broker: unknown subcommand %q; the subcommands are %s <login>, %s, %s and %s, and broker with no argument serves\n",
		args[0], endSessionsCommand, versionsCommand, revokeDispatchSignInsCommand, profilesCheckForm)
	return 2
}

// logEdgeListening logs the edge's bind, BROKER_EDGE_URL and BROKER_EDGE_MACHINE_LOGIN_URL, each URL
// through redact.URL, as the machine login line prints BROKER_MACHINE_LOGIN_URL: neither loader
// refuses a user name, a password or a query, so a credential written into either is not printed.
func logEdgeListening(addr string, cfg *config.Config) {
	slog.Info("broker edge listening", "addr", addr, "url", redact.URL(cfg.EdgeURL),
		"verification_uri", redact.URL(cfg.EdgeMachineLoginURL), "workspace_domains", cfg.WorkspaceDomains())
}

// versions prints what broker_schema_migrations records of each version against the migrations
// this image embeds, and what this image's next boot would do with each row (store.CheckVersions):
// the check to take, read-only, before an image with a different set rolls out. It reads the same
// configuration the server does and signs in to the database the same way, the RDS IAM token
// minter included (openStore), binds no listener and migrates nothing. It exits 0 when every
// recorded version has a file of this image and the next boot refuses none, 1 when one has no file,
// a row would be refused or the table records nothing, and 2 when the check could not be taken.
func versions(ctx context.Context, stdout, stderr io.Writer) int {
	cfg, err := config.Load(os.Getenv)
	if err != nil {
		fmt.Fprintf(stderr, "%s: %v\n", versionsCommand, err)
		return 2
	}
	st, err := openStore(ctx, cfg)
	if err != nil {
		fmt.Fprintf(stderr, "%s: %v\n", versionsCommand, err)
		return 2
	}
	defer st.Close()
	check, err := st.CheckVersions(ctx)
	if err != nil {
		fmt.Fprintf(stderr, "%s: %v\n", versionsCommand, err)
		return 2
	}
	check.Write(stdout)
	if !check.OK() {
		return 1
	}
	return 0
}

// endSessions deletes every session login is signed in to the approval page with, wherever and
// whenever it was made, and prints how many it deleted: the operator's way to end one person's
// sign-ins everywhere at once. It runs in any one-off process of the image that has the serving
// broker's settings and a way to its database: an exec into a broker pod where the deployment
// admits one, or a one-off pod, job or container of the image, with BROKER_SIGNIN=off in place of
// the sign-in settings (docs/site/src/content/docs/broker/operate.md, "Running a subcommand").
//
// It reads the same configuration the server does and opens the database the same way, the RDS
// IAM token minter included (openStore), and it binds no listener. It does not migrate: an image
// older than this subcommand cannot be allowed to boot and migrate the database because a
// deployment asked it to end some sessions, so the schema is whatever the servers have already
// applied (cmd/dispatch's subcommands, in cmd/dispatch/subcommands.go, take the opposite view, and
// say why: each of them exists to work on a schema it brings up to date first).
func endSessions(ctx context.Context, login string, stdout, stderr io.Writer) int {
	// The form every login comparison in the module is made in (record.CanonicalLogin), and the
	// form oidc.WorkspaceLogin stores a session under: a login typed in another case ends the
	// person's sessions here as surely as the one they signed in with.
	login = record.CanonicalLogin(login)
	cfg, err := config.Load(os.Getenv)
	if err != nil {
		fmt.Fprintf(stderr, "%s: %v\n", endSessionsCommand, err)
		return 1
	}
	st, err := openStore(ctx, cfg)
	if err != nil {
		fmt.Fprintf(stderr, "%s: %v\n", endSessionsCommand, err)
		return 1
	}
	defer st.Close()
	ended, err := st.DeleteBrowserSessionsForLogin(ctx, login)
	if err != nil {
		fmt.Fprintf(stderr, "%s: %v\n", endSessionsCommand, err)
		return 1
	}
	sessions := "sessions"
	if ended == 1 {
		sessions = "session"
	}
	fmt.Fprintf(stdout, "%s: ended %d %s of %s\n", endSessionsCommand, ended, sessions, login)
	return 0
}
