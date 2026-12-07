package sandbox

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	jsonpatch "gopkg.in/evanphx/json-patch.v4"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/dynamic"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes"
	kubefake "k8s.io/client-go/kubernetes/fake"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/util/flowcontrol"

	"github.com/sjawhar/legion/daemon/internal/appauth"
	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/clock/clocktest"
	"github.com/sjawhar/legion/daemon/internal/ghconfig"
	"github.com/sjawhar/legion/daemon/internal/ghrepo"
	"github.com/sjawhar/legion/daemon/internal/leakguard"
	"github.com/sjawhar/legion/daemon/internal/ompsessions"
	"github.com/sjawhar/legion/daemon/internal/runtime"
	"github.com/sjawhar/legion/daemon/internal/runtime/fake"
	"github.com/sjawhar/legion/daemon/internal/shimwire"
	"github.com/sjawhar/legion/daemon/internal/supervise"
	"github.com/sjawhar/legion/daemon/internal/testwait"
)

const (
	testNamespace      = "legion"
	testProject        = "legion"
	testImage          = "ghcr.io/cybermonklabs/legion-worker@sha256:1d10089a0000000000000000000000000000000000000000000000000000beef"
	testTree           = "LEGION-208"
	testRigBootTimeout = 2 * time.Second
	// testSessionDSNKey is the providers Secret's key holding the session database's URL under the
	// postgres store (Options.SessionStore), which every runtime a test configures carries as a
	// postgres deployment's does.
	testSessionDSNKey = "SESSION_DSN"
)

var (
	rootToken   = claim.Token("legion-legion-legion-208-architect")
	workerToken = claim.Token("legion-legion-legion-208-tester")
	otherToken  = claim.Token("legion-legion-legion-208-reviewer")
	// childToken is a role of another issue of the same tree: its own issue pod.
	childToken = claim.Token("legion-legion-legion-209-implementer")
)

// testLeakCheck is the shared public leak check every test's deployment names, a stand-in
// repository and checker (leakguard.Setting): the runtime a test configures tells its roles the
// install and the checker, and pushes the check to a launcher that names its pin, as a
// deployment that runs one has it done.
var testLeakCheck = leakguard.Setting{Repository: ghrepo.MustParse("example-org/deployment"), ManifestSHA256: strings.Repeat("5e", 32)}

// testSlowCommandTimeout is the budget of the jj requests in testOptions (SlowCommandTimeout):
// seven minutes, which is no other duration of testOptions, so a request asked within it was asked
// within this setting and no other.
const testSlowCommandTimeout = 7 * time.Minute

// testOptions are direct runtime-test options: production's shape — a store that keeps sessions in
// a database included, which configure requires, here the postgres one with its URL key — both
// pods' reservations at the daemon's defaults (reservations), the deployment's shared leak check
// (testLeakCheck), and the named two-second test boot timeout. newRig replaces that timeout with
// the test deadline unless a timeout-verdict row asks for withTestBootTimeout.
func testOptions() Options {
	return Options{
		Namespace:    testNamespace,
		Project:      testProject,
		Store:        newFakeStore(),
		Image:        testImage,
		StorageClass: "gp2",
		IssueVolume:  resource.MustParse("20Gi"),
		Resources:    reservations(),
		SessionStore: ompsessions.Store{Kind: ompsessions.StorePostgres, DSNSecret: testSessionDSNKey},
		StreamURL:    "tcp://192.0.2.250:13371",
		DaemonURL:    "http://192.0.2.250:13370",
		EnvoyURL:     "http://192.0.2.250:9020",
		NATSURLs:     []string{"nats://192.0.2.250:4222"},
		Tools: Tools{
			GH: "/usr/local/bin/gh", Git: "/usr/bin/git", JJ: "/usr/local/bin/jj", Legion: "/opt/legion/bin/legion",
			AgentSecrets: "/opt/legion/bin/agent-secrets",
		},
		BootTimeout:           testRigBootTimeout,
		RegistrationIntervals: 3,
		BusyBackoff:           time.Millisecond,
		TerminationGrace:      200 * time.Millisecond,
		ProbeInterval:         time.Hour,
		// The rig's runtime never runs its own gh refresher tick, about 292 years: the tests that
		// exercise the refresher drive its ticks themselves (refreshTick, readCacheHealth) and count
		// what each does, and a tick of the runtime's own a run reached would add its reads and
		// writes to theirs. A test that wants the runtime's ticks sets a short interval.
		GitHubRefreshInterval: time.Duration(math.MaxInt64),
		SlowCommandTimeout:    testSlowCommandTimeout,
		Tokens:                staticTokens{},
		GitHubBundles:         appauth.BundlesOf(staticCredential),
		ControllerCredential:  staticControllerCredential,
		GitHubDirs:            func(ghrepo.Repository, []appauth.AppRole) []string { return staticDirs },
		Conns:                 fake.NewConns(),
		RepositoryCache: RepositoryCache{
			Volume: resource.MustParse("20Gi"), Refresh: 10 * time.Minute, Retain: 168 * time.Hour,
			Resources: reservations().Controller,
		},
		CacheRepositories: func() []ghrepo.Repository { return nil },
		LeakCheckSetting:  testLeakCheck,
		Contracts:         testContracts,
		Log:               slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn})),
	}
}

// staticTokens mints the same installation token for every repository.
type staticTokens struct{}

func (staticTokens) Token(_ context.Context, repo ghrepo.Repository) (string, error) {
	return "ghs_provision_" + repo.Owner(), nil
}

// staticCredentialExpiry is the lease expiry every rendered test credential carries.
var staticCredentialExpiry = time.Date(2026, 10, 8, 13, 0, 0, 0, time.UTC)

// appOf is the App a role of Legion's acts as (appauth.AppRoleFor, under a deployment that
// defines no role of its own); a role it does not define fails the test.
func appOf(t testing.TB, role claim.Role) appauth.AppRole {
	t.Helper()
	app, err := appauth.AppRoleFor(role, nil)
	if err != nil {
		t.Fatal(err)
	}
	return app
}

// legionApp is appOf for a helper with no test to fail: it panics on a role the deployment does
// not define, which only a test of a role Legion does not have reaches.
func legionApp(role claim.Role) appauth.AppRole {
	app, err := appauth.AppRoleFor(role, nil)
	if err != nil {
		panic(err)
	}
	return app
}

// staticCredentialToken is the write token staticCredential renders for role: one per App, so a
// review role's files and an implement role's differ as the two Apps' tokens do.
func staticCredentialToken(role claim.Role) string {
	return "ghs_" + string(legionApp(role)) + "_token"
}

// staticOwnerToken is the lease staticCredential renders for role on an owner other than the
// issue's: that owner's own installation lease, which a role's bundle holds at the role's own
// permissions and no narrower (appauth.GitHubCredential, INFRA-2543).
func staticOwnerToken(role claim.Role, owner string) string {
	return "ghs_" + string(legionApp(role)) + "_lease_" + owner
}

// staticCredential is the credential of the runtime's bundles in every test (appauth.BundlesOf):
// a bundle of repo's owner — sjawhar when repo is the zero Repository, which is how
// staticControllerCredential builds the controller's — holding the role's App's token for that
// owner (appauth.AppRoleFor), and acme holding acme's own, rendered as gh's files with a fixed
// expiry; repo's owner is the default.
func staticCredential(_ context.Context, role claim.Role, repo ghrepo.Repository) (ghconfig.Bundle, error) {
	app, err := appauth.AppRoleFor(role, nil)
	if err != nil {
		return ghconfig.Bundle{}, err
	}
	owner := strings.ToLower(repo.Owner())
	if owner == "" {
		owner = "sjawhar"
	}
	return ghconfig.Bundle{Default: owner, Dirs: map[string]ghconfig.Rendered{
		"acme": ghconfig.Render(staticOwnerToken(role, "acme"), string(app), staticCredentialExpiry),
		owner:  ghconfig.Render(staticCredentialToken(role), string(app), staticCredentialExpiry),
	}}, nil
}

// staticControllerCredential is the runtime's ControllerCredential in every test: the bundle
// staticCredential renders for the controller, whose default is the owner it is asked for — the
// one the pod's Secret records, which its refresh asks for — and sjawhar, the first owner, when
// it is asked for none, which is what the controller's launch asks for, as
// appauth.ControllerCredential answers one.
func staticControllerCredential(ctx context.Context, defaultOwner string) (ghconfig.Bundle, error) {
	bundle, err := staticCredential(ctx, claim.RoleController, ghrepo.Repository{})
	if err != nil || defaultOwner == "" {
		return bundle, err
	}
	bundle.Default = strings.ToLower(defaultOwner)
	return bundle, nil
}

// noOwnerControllerCredential is the ControllerCredential of a project with no GitHub owner to
// mint for (runtime.ErrNoGitHubOwner: its App installed on no account): a controller's
// launch then writes no gh files at all and its gh acts as nobody, its gh directory an empty one.
// It is the controller's own function that refuses, the launch asking for no bundle of any role
// (relaunch's gitHubBundles).
func noOwnerControllerCredential(context.Context, string) (ghconfig.Bundle, error) {
	return ghconfig.Bundle{}, fmt.Errorf("the review App for controller: %w", runtime.ErrNoGitHubOwner)
}

// staticDirs are the directories of every bundle staticCredential renders for the test specs,
// whose repository's owner is sjawhar, sorted: the set testOptions serves as GitHubDirs too, so a
// pod a rig launches projects a gh directory for each of them and has drifted from none.
var staticDirs = []string{"acme", "sjawhar"}

// addedOwner is an owner the daemon came to serve after a pod was created: no owner of
// staticDirs, and sorted between them, so a pod built before it holds no directory of that
// name and a bundle rendered now holds one.
const addedOwner = "globex"

// servedDirs are the directories a daemon servingAddedOwner serves, sorted: staticDirs with
// addedOwner among them, which is what appauth.GitHubDirs answers once both Apps' bundles read
// an installation on that owner. It is derived, so a staticDirs this package edits moves it too.
var servedDirs = slices.Sorted(slices.Values(append(slices.Clone(staticDirs), addedOwner)))

// servingAddedOwner is a restarted daemon serving one owner more: GitHubDirs answers
// servedDirs, and every bundle it renders holds addedOwner's own gh files beside the
// directories staticCredential always renders, the controller's own among them (its launch and
// its refresh both ask ControllerCredential), as the daemon's own answers move together
// (appauth.GitHubDirs, appauth.GitHubCredential and appauth.ControllerCredential read one
// record of the Apps' installations). A pod created before it projects no directory for the new
// owner and never will (movedGhDirs).
func servingAddedOwner(o *Options) {
	o.GitHubDirs = func(ghrepo.Repository, []appauth.AppRole) []string { return servedDirs }
	credential := func(ctx context.Context, role claim.Role, repo ghrepo.Repository) (ghconfig.Bundle, error) {
		bundle, err := staticCredential(ctx, role, repo)
		if err != nil {
			return bundle, err
		}
		bundle.Dirs[addedOwner] = ghconfig.Render(staticOwnerToken(role, addedOwner), string(legionApp(role)), staticCredentialExpiry)
		return bundle, nil
	}
	o.GitHubBundles = appauth.BundlesOf(credential)
	o.ControllerCredential = func(ctx context.Context, defaultOwner string) (ghconfig.Bundle, error) {
		bundle, err := credential(ctx, claim.RoleController, ghrepo.Repository{})
		if err != nil || defaultOwner == "" {
			return bundle, err
		}
		bundle.Default = strings.ToLower(defaultOwner)
		return bundle, nil
	}
}

// renamedDirs are the gh directories a daemon that holds the smoke repository's configured pair
// serves, sorted: the directory of the owner serving that repository now and the directory of
// the owner it moved away from, which every record opened before the transfer still names. Both
// owner-set states below answer it, and so does the owner predicate this branch replaces
// (ownerRuleOwners), so it is also what a pod created before this change projects a directory
// for.
var renamedDirs = slices.Sorted(slices.Values([]string{recordedSmoke.Owner(), servingSmoke.Owner()}))

// otherOfRecordedOwner is a second repository of the owner the pair moved the smoke repository
// away from: the one repository that separates state B from state A, and the whole of what the
// owner predicate read as the project owning that owner.
var otherOfRecordedOwner = ghrepo.MustParse(recordedSmoke.Owner() + "/other")

// installedOnServed is the owner accounts a role's App is installed on, as a bundle reads them at
// every build (appauth.OwnerInstallations): every owner of the repositories served, which is the
// ordinary deployment and what a test that is not about an installation's own reach wants.
type installedOnServed struct{ repos func() []ghrepo.Repository }

func (i installedOnServed) InstalledOwners(context.Context, appauth.AppRole) ([]string, error) {
	owners := make([]string, 0, 2)
	for _, repo := range i.repos() {
		if owner := strings.ToLower(repo.Owner()); !slices.Contains(owners, owner) {
			owners = append(owners, owner)
		}
	}
	slices.Sort(owners)
	return owners, nil
}

// sourceOf is tokens and installs as the one appauth.Source a credential takes, which the
// daemon's Manager is by itself: a rig names the two apart, since the lease a mint answers with
// and the owners each App is installed on are what its tests change one at a time.
func sourceOf(tokens appauth.Tokens, installs appauth.OwnerInstallations) appauth.Source {
	return struct {
		appauth.Tokens
		appauth.OwnerInstallations
	}{tokens, installs}
}

// servesOneOf is the `served` predicate of a daemon serving repos, which it hands its gh bundles,
// its directory set and its provisioning tokens (daemon's servesRepository): whether GitHub
// answered both role Apps installed on a repository, which here is whether it is one of repos,
// compared as GitHub names a repository, regardless of case (sameRepository).
func servesOneOf(repos func() []ghrepo.Repository) func(ghrepo.Repository) bool {
	return func(repo ghrepo.Repository) bool {
		return slices.ContainsFunc(repos(), func(held ghrepo.Repository) bool { return sameRepository(held, repo) })
	}
}

// servingRenamed is a daemon serving repos with the smoke pair configured, whose live records
// name repos, built as the daemon builds its own answers (daemon's sandboxRuntime): the
// directories it serves, the gh bundles it renders and the provisioning tokens it mints read one
// served predicate (servesOneOf), each asked one repository at a time, and the cache set its
// sweep reads is repos, so the four are one view of those repositories.
func servingRenamed(repos ...ghrepo.Repository) func(*Options) {
	return func(o *Options) {
		listed := func() []ghrepo.Repository { return repos }
		served := servesOneOf(listed)
		renames := ghrepo.MustRenames(smokeRename)
		// The two records the bundles write, as the daemon builds one pair per project and
		// hands them to both credentials and the directory set alike: the owners each App's
		// last bundle read installed, and what the mints found GitHub refuses.
		installed, left := appauth.NewInstalled(), appauth.NewLeftOut()
		apps := sourceOf(&namedLeases{}, installedOnServed{repos: listed})
		o.CacheRepositories = listed
		o.Tokens = servingTokens{served: served, renames: renames}
		o.GitHubBundles = appauth.GitHubBundles(apps, served, renames, installed, left, nil, nil)
		o.ControllerCredential = appauth.ControllerCredential(apps, served, renames, installed, left, nil)
		o.GitHubDirs = func(repo ghrepo.Repository, roles []appauth.AppRole) []string {
			return appauth.GitHubDirs(served, renames, installed, left, roles, repo)
		}
	}
}

// servingTokens is the provisioning token source of a daemon that holds configured renames, as
// the daemon builds it (implementTokens over the rename rule, ghrepo.Renames.Serving): every token
// is minted for the repository GitHub holds the recorded one under now, and names that owner as
// staticTokens names its own. The repository it is handed is resolved, and no address a caller
// builds from that repository is.
type servingTokens struct {
	served  func(ghrepo.Repository) bool
	renames ghrepo.Renames
}

func (s servingTokens) Token(_ context.Context, repo ghrepo.Repository) (string, error) {
	return "ghs_provision_" + s.renames.Serving(repo, s.served).Owner(), nil
}

// launchOf is r's launch of spec as a relaunch that replaces the pod builds it: prepared, with each
// role's gh bundle minted (gitHubBundles), so the pod's gh volumes and its agents' GH_CONFIG_DIR
// name the bundle's directories.
func launchOf(t *testing.T, r *Runtime, spec runtime.SpawnSpec) launch {
	t.Helper()
	l, err := r.prepare(spec)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.gitHubBundles(context.Background(), &l); err != nil {
		t.Fatal(err)
	}
	return l
}

// fakeStore is the runtime's durable state, in memory: every tree is live (its lifecycle open)
// unless closed says its cleanup confirmed, a claim of an issue runs a process only when running
// names it, in the tree it names, an issue's Sandbox belongs to a tree only when homes names it
// (to none otherwise), and a claim is stored unretired only when unretired names it. The store's
// own rule for a Sandbox's home is held by its tests (store.IssueSandboxHome); here a test sets it.
type fakeStore struct {
	mu        sync.Mutex
	closed    map[string]bool
	running   map[string]runningClaim
	homes     map[string]string
	unretired map[claim.Token]bool
	claims    []supervise.Claim
	agents    map[string]map[claim.Agent]claim.Role
	planErr   error
	planReads int
}

// runningClaim is a claim of an issue that runs a process (token:state), in tree.
type runningClaim struct{ tree, claim string }

func newFakeStore() *fakeStore {
	return &fakeStore{
		closed: map[string]bool{}, running: map[string]runningClaim{}, homes: map[string]string{},
		unretired: map[claim.Token]bool{}, agents: map[string]map[claim.Agent]claim.Role{},
	}
}

func (s *fakeStore) PlanAgents(_ context.Context, _, issue string) (map[claim.Agent]claim.Role, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.planReads++
	if s.planErr != nil {
		return nil, s.planErr
	}
	return maps.Clone(s.agents[issue]), nil
}

// planReadCount is how many reads of a plan's agents the store has answered or failed.
func (s *fakeStore) planReadCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.planReads
}

// failPlan makes every later read of a plan's agents fail with err; nil clears it.
func (s *fakeStore) failPlan(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.planErr = err
}

// plan sets the agents of issue's plan in force.
func (s *fakeStore) plan(issue string, agents map[claim.Agent]claim.Role) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.agents[issue] = agents
}

func (s *fakeStore) ClaimUnretired(_ context.Context, token claim.Token) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.unretired[token], nil
}
func (s *fakeStore) Claims(context.Context) ([]supervise.Claim, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.claims), nil
}

// admit records token's claim as stored and unretired, as the supervisor writes it before its
// launch begins (supervise.Machine.launchAfter).
func (s *fakeStore) admit(token claim.Token) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.unretired[token] = true
}

// retire records token's claim as retired.
func (s *fakeStore) retire(token claim.Token) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.unretired, token)
}

func (s *fakeStore) IssueSandboxHome(_ context.Context, _, issue string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.homes[issue], nil
}

func (s *fakeStore) TreeLive(_ context.Context, _, tree string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return !s.closed[tree], nil
}

// IssueRunsElsewhere filters as the store's query does: the issue's running claim is named only
// when its tree is not the tree asked about.
func (s *fakeStore) IssueRunsElsewhere(_ context.Context, _, issue, tree string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if c, ok := s.running[issue]; ok && c.tree != tree {
		return c.claim, nil
	}
	return "", nil
}

// close records tree's cleanup as confirmed: what the tree left behind is then an orphan.
func (s *fakeStore) close(tree string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed[tree] = true
}

// testSpec is a launch of the claim on the tree, with its prompt files under dir.
func testSpec(t *testing.T, token claim.Token, role claim.Role, issue string) runtime.SpawnSpec {
	t.Helper()
	dir := t.TempDir()
	rolePrompt := filepath.Join(dir, "role.md")
	instructions := filepath.Join(dir, "instructions.md")
	if err := os.WriteFile(rolePrompt, []byte("You are the "+string(role)+".\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(instructions, []byte("Deployment instructions.\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return runtime.SpawnSpec{
		Claim: token, Project: "legion", Tree: testTree, Issue: issue, Role: role, Generation: 1,
		BootToken: "boot-" + string(token) + "-g1",
		Env:       map[string]string{"JJ_USER": "legion-implement[bot]", "JJ_EMAIL": "1+legion-implement[bot]@users.noreply.github.com"},
		Secrets:   map[string]string{"ENVOY_TOKEN": "envoy-bearer"},
		Prompt: runtime.PromptParts{
			RolePromptPaths: []string{rolePrompt}, Addressing: "Legion addressing: your role topic is `notifications.role." + string(token) + "`.",
			DeploymentInstructionsPath: instructions,
		},
		Repository:    ghrepo.MustParse("sjawhar/legion-smoke"),
		DefaultBranch: "main",
	}
}

func rootSpec(t *testing.T) runtime.SpawnSpec {
	return testSpec(t, rootToken, claim.RoleArchitect, testTree)
}

func workerSpec(t *testing.T) runtime.SpawnSpec {
	return testSpec(t, workerToken, claim.RoleTester, testTree)
}

// claudeWorkerSpec is workerSpec on the Claude Code backend: the tester, one of the roles Claude
// Code runs (runtime.Backends).
func claudeWorkerSpec(t *testing.T) runtime.SpawnSpec {
	spec := workerSpec(t)
	spec.Backend = runtime.BackendClaude
	return spec
}

// claudeTranscriptID is the session id of the transcript the Claude specs below resume, and
// claudeTranscript the path a role's Claude Code recorded it at: its own configuration directory
// (claudeConfigDir), `projects/<cwd>/<id>.jsonl`.
const claudeTranscriptID = "9f1c2d3e-4a5b-4c6d-8e7f-0a1b2c3d4e5f"

func claudeTranscript(role claim.Role) string {
	return claudeConfigDir(claim.Agent(role)) + "/projects/--legion-workspaces-sjawhar-legion-smoke-legion-208--/" + claudeTranscriptID + ".jsonl"
}

// claudeResumeSpec is claudeWorkerSpec relaunched on the transcript a replaced pod's role
// recorded, the session a Claude claim records (packages/claude-envoy's legion-claim.ts).
func claudeResumeSpec(t *testing.T) runtime.SpawnSpec {
	spec := claudeWorkerSpec(t)
	slot, _ := spec.Claim.Slot()
	spec.Generation, spec.BootToken, spec.ResumeSessionFile = 2, "boot-g2", claudeTranscript(claim.Role(slot))
	return spec
}

func childSpec(t *testing.T) runtime.SpawnSpec {
	return testSpec(t, childToken, claim.RoleImplementer, "LEGION-209")
}

// action is one API request either fake saw, in the one order both saw them.
type action struct {
	verb, resource, subresource, name string
	patch                             string
	// object is what a create sent.
	object k8sruntime.Object
}

func (a action) String() string {
	s := a.verb + " " + a.resource
	if a.subresource != "" {
		s += "/" + a.subresource
	}
	return s + " " + a.name
}

// rig is a runtime over client-go's dynamic and typed fakes, with a stand-in for the Agent
// Sandbox v1.0.3 controller. It creates a pod in Running mode, deletes its own pod in Suspended
// mode, and reports Suspended=True for the generation it reconciled without a pod.
type rig struct {
	t             *testing.T
	ctx           context.Context
	stop          context.CancelFunc
	deadlineWaits bool
	r             *Runtime
	dyn           *dynamicfake.FakeDynamicClient
	kube          *kubefake.Clientset
	conns         *fake.Conns
	now           atomic.Pointer[time.Time]
	// store is the runtime's in-memory durable state, unless an option handed it another.
	store *fakeStore

	mu      sync.Mutex
	actions []action
	// feeds, when set, are the informers' feeds withBreakableFeeds serves.
	feeds *breakableFeeds
	uids  atomic.Int64
	// watches counts the watches the rig's fakes opened, by resource (countWatches).
	watchMu sync.Mutex
	watches map[string]int

	// hold stops the controller creating pods, set through setHold; autoStart makes a pod it
	// creates scheduled on a node, past workspace-init, and Running at once. started counts the
	// controller's passes begun and passed the last one ended: a pass reads hold once, before it
	// lists the Sandboxes (control).
	hold            atomic.Bool
	autoStart       atomic.Bool
	started, passed atomic.Int64
	// suspendDelay is how long a pod the controller deletes stays terminating first, in
	// nanoseconds. It is atomic because a test may shorten it while control() is running, to ask
	// for a pod it has been holding terminating to end now: g.suspendDelay.Store(0) in
	// TestPodDriftTellsTheRoundsOwnReplacementFromALaunchs (drift_test.go) ends the pod its
	// replacement is waiting out, as the cluster would.
	suspendDelay atomic.Int64
	// noController leaves every object as the test wrote it.
	noController bool
	// beforePodCreate runs after the controller has chosen to create a pod but before the API write.
	beforePodCreate func(*sandbox)
	// hooks, when set, sees the runtime's Sandbox gets and deletes (withSandboxHooks).
	hooks *sandboxHooks
	// podReads, when set, runs before each pod Get the runtime sends (withPodReads).
	podReads func(ctx context.Context, name string) error
	// limit, when set, is the client-side rate limiter the runtime's requests wait on
	// (withClientLimiter); secretGetsAsked counts each Secret get the runtime asked for, by name,
	// whether or not the limiter let it through.
	limit           flowcontrol.RateLimiter
	secretGetsAsked map[string]int
	// clients are the runtime's clients: the fakes themselves for its informers, and for its
	// requests the fakes behind whatever hooks and limiter the options asked for.
	clients runtimeClients
	// prober builds the runtime with newProber, the probe's configuration and the informers alone
	// (asProber); p is that Prober, whose runtime r also is.
	prober bool
	p      *Prober
	// opts are the Options the runtime was built from, for a second runtime over the same fakes.
	opts Options

	// commands are what each role's fake launcher was sent, in order; wanted are the roles whose
	// fake launcher connects again whenever their issue gets a new pod.
	commandsMu sync.Mutex
	commands   map[claim.Token][]shimwire.Frame
	wanted     map[claim.Token]bool
	// holdStart holds every start answer until the channel closes. commandsMu guards it.
	holdStart <-chan struct{}
	// legacyCredentialHello omits CredentialWait for a launcher built before the wait.
	legacyCredentialHello bool
	// leakCheckTag and leakCheckInstalled are what every fake launcher's hello says of the shared
	// public leak check: its pin, "" for none, and whether it holds that pin installed
	// (withLeakCheckHello). refuseLeakCheck, when set, is the cause every fake launcher answers
	// each launcher_leak_check slice with, silentLeakCheck has it answer none at all,
	// causelessLeakCheck has it refuse each slice with no cause, and deafLauncher has it read
	// nothing after its first state, so the daemon's first command waits in its write.
	leakCheckTag       string
	leakCheckInstalled bool
	refuseLeakCheck    string
	silentLeakCheck    bool
	causelessLeakCheck bool
	deafLauncher       bool
	// resumesBySession is what every fake launcher's hello says of looking a session up by its id
	// (shimwire.LauncherHello.ResumesBySession, withResumesBySession): unset, each is a launcher
	// built before it could.
	resumesBySession bool
	// readsWorkspace is what every fake launcher's hello says of reading the issue workspace
	// (shimwire.LauncherHello.ReadsWorkspace, withWorkspaceRead), and workspaceAnswer is what each
	// such launcher answers a workspace-work request with, its ID set to the request's.
	readsWorkspace  bool
	workspaceAnswer shimwire.WorkspaceWorkResult
	// heldStops, when set, holds every fake launcher's answer to a stop until it is closed
	// (withHeldStops), as a launcher whose child takes its grace to exit holds it.
	heldStops <-chan struct{}
	// cacheDial, when set, is the runtime's cacheDial, installed before the runtime starts
	// (withCacheDial).
	cacheDial func(ctx context.Context, network, address string) (net.Conn, error)
}

type rigOption func(*rig, *Options)

func withOptions(edit func(*Options)) rigOption { return func(_ *rig, o *Options) { edit(o) } }

// withTestBootTimeout keeps the named two-second rig bound for a test whose assertion is that a
// launch gives up at its boot timeout. Other newRig calls take withWaitsToTheDeadline by default.
func withTestBootTimeout() rigOption {
	return func(g *rig, o *Options) {
		g.deadlineWaits = false
		o.BootTimeout = testRigBootTimeout
	}
}

// withMeasuredBootTimeout is a finite timing assertion's own bound. Its rig must start even where
// the binary has less than testwait's normal clean-failure margin left.
func withMeasuredBootTimeout(bound time.Duration) rigOption {
	return func(g *rig, o *Options) {
		g.deadlineWaits = false
		o.BootTimeout = bound
	}
}

// withWaitsToTheDeadline sets the runtime's boot timeout to what is left of the test binary's
// deadline when the rig is made (testwait.Remaining), in place of testOptions' 2 s. That timeout
// bounds each wait of a launch on the wall clock — for its old pod to end, for its new pod, for its
// role launcher's hello — and the wait for the answer to a stop, so no such wait gives up before the
// binary's own deadline is near. It is for a test whose launches must not give up: each of those
// waits ends there on an event the rig brings (its controller deleting or making a pod, a fake
// launcher's hello or answer), and a loaded machine can put that event off past any fixed span. The
// 2 s failed TestAnIssuePodOfTheEarlierLayoutIsStaleForEveryRoleAndReplacedByTheNextLaunch in CI run
// 45752994928: its launch gave up while the controller had not yet deleted the earlier pod. A test
// that means a launch to give up at its boot timeout sets that timeout itself. The timeout is at
// most a day: under go test's -timeout 0, Remaining is about 36 years, and the launch's own bound
// (launchBound), about ten boot timeouts, would wrap a time.Duration.
func withWaitsToTheDeadline() rigOption {
	return func(g *rig, o *Options) { o.BootTimeout = min(testwait.Remaining(g.t), 24*time.Hour) }
}

// withoutController runs no controller stand-in: the objects stay as the test wrote them.
func withoutController() rigOption { return func(g *rig, _ *Options) { g.noController = true } }

// withCacheDial has the runtime open its cache health reads through dial, installed before the
// runtime starts. start runs the gh refresher on a goroutine of its own, and each of its ticks
// (r.gitHubRefresh: a minute in the daemon; out of reach in this rig unless a test sets it) reads
// the caches' health through r.cacheDial; start's go statement orders a dial installed before it
// ahead of every such read. A test that set the field once newRig had returned was ordered ahead
// of a tick's read only by the store locks the tick happens to take before it, which no test
// should rely on.
func withCacheDial(dial func(ctx context.Context, network, address string) (net.Conn, error)) rigOption {
	return func(g *rig, _ *Options) { g.cacheDial = dial }
}

// withHeld starts the controller stand-in with its hold on (setHold), so it makes no pod from its
// first pass: for a test that seeds a Running Sandbox it means to have no pod. A hold set after
// newRig returns comes too late for such a Sandbox, since control's first pass can run before it
// and make the pod. TestProbeImageReplacesOnlyItsOwnProjectsLeftover's foreign probe Sandbox got
// one that way, the pod reached the runtime's store (the fakes' watches ignore label selectors)
// without its Sandbox, and the probe waited 10 s for it to go instead of refusing the Sandbox.
func withHeld() rigOption { return func(g *rig, _ *Options) { g.hold.Store(true) } }

// withoutAutoStart has the controller stand-in leave each pod it makes Pending and on no node from
// its first pass (autoStart), for a rig that drives its pods' lifecycle itself, as newProbeRig's
// does. Turned off once newRig had returned, a pass in that gap could already have made a seeded
// Running Sandbox's pod scheduled and Running.
func withoutAutoStart() rigOption { return func(g *rig, _ *Options) { g.autoStart.Store(false) } }

// withLeakCheckHello has every fake launcher's hello name tag as its leak-check pin, saying the
// launcher holds it installed when installed is set, as one of a pod whose launcher already took
// the check does after a reconnect.
func withLeakCheckHello(tag string, installed bool) rigOption {
	return func(g *rig, _ *Options) { g.leakCheckTag, g.leakCheckInstalled = tag, installed }
}

// withRefusedLeakCheck has every fake launcher refuse each slice of the leak check with cause, as
// a launcher whose install of the served check failed does.
func withRefusedLeakCheck(cause string) rigOption {
	return func(g *rig, _ *Options) { g.refuseLeakCheck = cause }
}

// withSilentLeakCheck has every fake launcher take the leak check's slices and answer none, as
// one whose install is still running when the daemon's hop ends.
func withSilentLeakCheck() rigOption { return func(g *rig, _ *Options) { g.silentLeakCheck = true } }

// withDeafLauncher has every fake launcher report its first state and then read nothing, as one
// whose process stopped reading its connection does: the daemon's next write to it never ends
// until its deadline.
func withDeafLauncher() rigOption { return func(g *rig, _ *Options) { g.deafLauncher = true } }

// withCauselessLeakCheck has every fake launcher refuse each slice of the leak check with no
// cause, an answer no launcher of this release gives and the daemon refuses as malformed.
func withCauselessLeakCheck() rigOption {
	return func(g *rig, _ *Options) { g.causelessLeakCheck = true }
}

// withResumesBySession has every fake launcher's hello say it can look a session up by its id and
// resume the file it finds, as a launcher of this release says.
func withResumesBySession() rigOption { return func(g *rig, _ *Options) { g.resumesBySession = true } }

// withWorkspaceRead has every fake launcher's hello say it reads the issue workspace, and answer
// each workspace-work request with answer, as a launcher of this release answers the daemon's read
// of a pod no role process reads through (R6 of #5285).
func withWorkspaceRead(answer shimwire.WorkspaceWorkResult) rigOption {
	return func(g *rig, _ *Options) { g.readsWorkspace, g.workspaceAnswer = true, answer }
}

// withHeldStops has every fake launcher of this rig receive a stop and answer it only once release
// is closed.
func withHeldStops(release <-chan struct{}) rigOption {
	return func(g *rig, _ *Options) { g.heldStops = release }
}

// testLaunchers is a launchers of its own, outside any rig, with no receiver for a memory guard's
// reports and no volume seam behind it: the tests that build one drive the launcher protocol
// itself.
func testLaunchers() *launchers { return volumeLaunchers(nil) }

// launcherIssue is the issue key a role token's pod is of, as the role Secret's annotation
// carries it to the real resolver (launcherCredential.issue); "" for the project controller's
// token, whose pod is of no issue.
func launcherIssue(token claim.Token) string {
	prefix, _, ok := token.Cut()
	if !ok {
		return ""
	}
	return strings.ToUpper(strings.TrimPrefix(prefix, "legion-"+testProject+"-"))
}

// sandboxHooks runs beforeDelete as the runtime asks to delete a Sandbox and afterGet once a get
// of one returns, outside the fake client's lock, which the fake holds across a whole call.
type sandboxHooks struct {
	beforeDelete, afterGet func(name string)
}

// withSandboxHooks hands the runtime a dynamic client that runs h around its Sandbox calls.
func withSandboxHooks(h *sandboxHooks) rigOption { return func(g *rig, _ *Options) { g.hooks = h } }

// hookedDynamic is a dynamic client that runs hooks around its Sandbox calls. Only a runtime's
// requests go through it: its informers list and watch on the fake itself, whose
// IsWatchListSemanticsUnSupported keeps them from streaming a watch-list.
type hookedDynamic struct {
	dynamic.Interface
	hooks *sandboxHooks
}

func (d hookedDynamic) Resource(gvr schema.GroupVersionResource) dynamic.NamespaceableResourceInterface {
	if gvr != sandboxGVR {
		return d.Interface.Resource(gvr)
	}
	return hookedResource{d.Interface.Resource(gvr), d.hooks}
}

type hookedResource struct {
	dynamic.NamespaceableResourceInterface
	hooks *sandboxHooks
}

func (h hookedResource) Namespace(ns string) dynamic.ResourceInterface {
	return hookedSandboxes{h.NamespaceableResourceInterface.Namespace(ns), h.hooks}
}

type hookedSandboxes struct {
	dynamic.ResourceInterface
	hooks *sandboxHooks
}

func (h hookedSandboxes) Delete(ctx context.Context, name string, opts metav1.DeleteOptions, subresources ...string) error {
	h.hooks.beforeDelete(name)
	return h.ResourceInterface.Delete(ctx, name, opts, subresources...)
}

func (h hookedSandboxes) Get(ctx context.Context, name string, opts metav1.GetOptions, subresources ...string) (*unstructured.Unstructured, error) {
	u, err := h.ResourceInterface.Get(ctx, name, opts, subresources...)
	h.hooks.afterGet(name)
	return u, err
}

// withPodReads hands the runtime a typed client that runs read before each pod Get it sends, on
// that request's own context, and answers read's error in place of the API server's answer where
// read gives one: a read the API server is slow to answer, say. Only the runtime's requests go
// through it; its informers list and watch on the fake itself.
func withPodReads(read func(ctx context.Context, name string) error) rigOption {
	return func(g *rig, _ *Options) { g.podReads = read }
}

// hookedKube is a typed client that runs read before each pod Get (withPodReads).
type hookedKube struct {
	kubernetes.Interface
	read func(ctx context.Context, name string) error
}

func (k hookedKube) CoreV1() corev1client.CoreV1Interface {
	return hookedCore{k.Interface.CoreV1(), k.read}
}

type hookedCore struct {
	corev1client.CoreV1Interface
	read func(ctx context.Context, name string) error
}

func (c hookedCore) Pods(namespace string) corev1client.PodInterface {
	return hookedPods{c.CoreV1Interface.Pods(namespace), c.read}
}

type hookedPods struct {
	corev1client.PodInterface
	read func(ctx context.Context, name string) error
}

func (p hookedPods) Get(ctx context.Context, name string, opts metav1.GetOptions) (*corev1.Pod, error) {
	if err := p.read(ctx, name); err != nil {
		return nil, err
	}
	return p.PodInterface.Get(ctx, name, opts)
}

// withHeldSandboxEvents holds the runtime's Sandbox watch at the first event hold picks until
// release is closed, and every event behind it with it, as a watch the API server is slow to
// deliver holds them: meanwhile the API answers the write that event carries and the runtime's
// store still holds the Sandbox as it last heard of it. Only the informers' watch goes through it;
// every request reads the tracker.
func withHeldSandboxEvents(release <-chan struct{}, hold func(watch.Event) bool) rigOption {
	return func(g *rig, _ *Options) {
		g.dyn.PrependWatchReactor("sandboxes", func(a k8stesting.Action) (bool, watch.Interface, error) {
			inner, err := sandboxTrackerWatch(g, a)
			if err != nil {
				return true, nil, err
			}
			return true, holdEvents(inner, release, hold), nil
		})
	}
}

// sandboxTrackerWatch is the tracker's watch of Sandboxes for the informers' watch action a, with
// the list options a carries: the watch a reactor that reshapes the informers' feed wraps.
func sandboxTrackerWatch(g *rig, a k8stesting.Action) (watch.Interface, error) {
	var opts metav1.ListOptions
	if w, ok := a.(k8stesting.WatchActionImpl); ok {
		opts = w.ListOptions
	}
	return g.dyn.Tracker().Watch(sandboxGVR, a.GetNamespace(), opts)
}

// heldDeletion picks a Sandbox's deletion (withHeldSandboxEvents).
func heldDeletion(event watch.Event) bool { return event.Type == watch.Deleted }

// heldReleaseRecord picks the write of a release's record that a kept Sandbox's Secrets are
// deleted (withHeldSandboxEvents, secretsReleasedAnnotation).
func heldReleaseRecord(event watch.Event) bool {
	u, ok := event.Object.(*unstructured.Unstructured)
	return ok && event.Type == watch.Modified && recordsRelease(u, u.GetUID())
}

// withHeldPodEvents holds the runtime's pod watch at the first event hold picks until release is
// closed, and every event behind it with it, as withHeldSandboxEvents holds the Sandbox watch:
// meanwhile the API holds the pod that event carries and the runtime's pod store does not, as an
// informer that has not yet delivered a pod the Agent Sandbox controller made a moment ago. Only
// the informers' watch goes through it; every request reads the tracker.
func withHeldPodEvents(release <-chan struct{}, hold func(watch.Event) bool) rigOption {
	return func(g *rig, _ *Options) {
		g.kube.PrependWatchReactor("pods", func(a k8stesting.Action) (bool, watch.Interface, error) {
			var opts metav1.ListOptions
			if w, ok := a.(k8stesting.WatchActionImpl); ok {
				opts = w.ListOptions
			}
			inner, err := g.kube.Tracker().Watch(podsGVR, a.GetNamespace(), opts)
			if err != nil {
				return true, nil, err
			}
			return true, holdEvents(inner, release, hold), nil
		})
	}
}

// heldPodAdd picks the add of the pod named name, the event that would first put it in the
// runtime's pod store (withHeldPodEvents).
func heldPodAdd(name string) func(watch.Event) bool {
	return func(event watch.Event) bool {
		pod, ok := event.Object.(*corev1.Pod)
		return ok && event.Type == watch.Added && pod.Name == name
	}
}

// heldEvents is a watch whose events are inner's, in inner's order, the first event hold picks and
// every one after it held until release is closed (withHeldSandboxEvents, withHeldPodEvents).
// inner is read at once into a queue, so the tracker's bounded fake watcher never fills while the
// events wait.
type heldEvents struct {
	inner   watch.Interface
	events  chan watch.Event
	done    chan struct{}
	stopped sync.Once
}

func holdEvents(inner watch.Interface, release <-chan struct{}, hold func(watch.Event) bool) *heldEvents {
	h := &heldEvents{inner: inner, events: make(chan watch.Event), done: make(chan struct{})}
	queue := make(chan watch.Event, 1<<12)
	go func() {
		defer close(queue)
		for event := range inner.ResultChan() {
			select {
			case queue <- event:
			case <-h.done:
				return
			}
		}
	}()
	go func() {
		defer close(h.events)
		for event := range queue {
			if hold(event) {
				select {
				case <-release:
				case <-h.done:
					return
				}
			}
			select {
			case h.events <- event:
			case <-h.done:
				return
			}
		}
	}()
	return h
}

func (h *heldEvents) ResultChan() <-chan watch.Event { return h.events }

func (h *heldEvents) Stop() {
	h.stopped.Do(func() {
		close(h.done)
		h.inner.Stop()
	})
}

// newRig builds a runtime over its fakes. It clears testOptions' boot timeout, applies the caller's
// options, and only where none set a finite BootTimeout gives the runtime's waits the test binary's
// deadline (withWaitsToTheDeadline). Its context parent is testwait.Context (30 s before that
// deadline) unless withTestBootTimeout or withMeasuredBootTimeout cleared deadlineWaits, in which
// case it is context.Background with no earlier deadline, so a finite-timeout row can assert its own
// bound even under a short -timeout. A finite BootTimeout set through withOptions keeps
// testwait.Context.
func newRig(t *testing.T, objects []k8sruntime.Object, options ...rigOption) *rig {
	t.Helper()
	var dynamicObjects []*unstructured.Unstructured
	var kubeObjects []k8sruntime.Object
	for _, object := range objects {
		if u, ok := object.(*unstructured.Unstructured); ok {
			dynamicObjects = append(dynamicObjects, u)
		} else {
			kubeObjects = append(kubeObjects, object)
		}
	}
	g := &rig{
		t: t, deadlineWaits: true, conns: fake.NewConns(),
		dyn: newDynamic(t, dynamicObjects...), kube: kubefake.NewClientset(kubeObjects...),
	}
	g.autoStart.Store(true)
	start := rigNow
	g.now.Store(&start)
	g.dyn.PrependReactor("patch", "sandboxes", applySandboxPatches(generationTracker{g.dyn.Tracker()}))
	for _, client := range []*k8stesting.Fake{&g.dyn.Fake, &g.kube.Fake} {
		client.PrependReactor("*", "*", g.record)
	}
	opts := testOptions()
	// An unset rig boot timeout is the event-wait default below. An explicit test timeout must be
	// applied before testwait.Remaining, which correctly refuses a binary with no clean-failure
	// margin left.
	opts.BootTimeout = 0
	opts.Conns = g.conns
	opts.Now = func() time.Time { return *g.now.Load() }
	for _, option := range options {
		option(g, &opts)
	}
	if opts.BootTimeout == 0 {
		// A rig's event waits end at the test binary's deadline. Timeout-verdict tests set their
		// finite BootTimeout through withTestBootTimeout or an option of their own.
		withWaitsToTheDeadline()(g, &opts)
	}
	parent := context.Background()
	if g.deadlineWaits {
		parent = testwait.Context(t)
	}
	ctx, stop := context.WithCancel(parent)
	t.Cleanup(stop)
	g.ctx, g.stop = ctx, stop
	g.store, _ = opts.Store.(*fakeStore)
	g.opts = opts
	var dyn dynamic.Interface = g.dyn
	var kube kubernetes.Interface = g.kube
	if g.hooks != nil {
		dyn = hookedDynamic{dyn, g.hooks}
	}
	if g.limit != nil {
		dyn, kube = limitedDynamic{dyn, g.limit}, limitedKube{kube, g.limit, g.askedSecret}
	}
	if g.podReads != nil {
		kube = hookedKube{kube, g.podReads}
	}
	g.clients = runtimeClients{informers: kubeClients{dyn: g.dyn, kube: g.kube}, requests: kubeClients{dyn: dyn, kube: kube}}
	g.countWatches(&g.dyn.Fake, &g.kube.Fake)
	opened := g.openedWatches()
	if g.prober {
		p, err := newProber(ctx, g.clients, opts)
		if err != nil {
			t.Fatal(err)
		}
		g.p, g.r = p, p.r
	} else {
		r, err := configure(opts)
		if err != nil {
			t.Fatal(err)
		}
		if g.cacheDial != nil {
			r.cacheDial = g.cacheDial
		}
		if err := r.start(ctx, g.clients); err != nil {
			t.Fatal(err)
		}
		g.r = r
	}
	g.awaitWatches(opened)
	if !g.noController {
		go g.control()
	}
	return g
}

// informerResources are the resources every runtime's informers watch (startInformers).
var informerResources = []string{"sandboxes", "pods", "services"}

// countWatches has each of fakes count every watch it opens, under the resource the watch is of
// (openedWatches). The fake tracker opens a watch at the present and replays nothing an informer's
// list saw before it, so a change made between an informer's list and its watch never reaches the
// runtime's store: a Sandbox a test deleted there stayed in it for ever
// (TestAConfirmingReadTheReplacementsDeleteOvertakesIsUncertain, which waited 638 s). So every
// runtime started on the rig's fakes is waited for until its informers have opened their watches
// (awaitWatches). A watch reactor a test adds after newRig runs before this count, which then sees
// nothing of the watches it answers.
func (g *rig) countWatches(fakes ...*k8stesting.Fake) {
	for _, fake := range fakes {
		rest := slices.Clone(fake.WatchReactionChain)
		fake.PrependWatchReactor("*", func(a k8stesting.Action) (bool, watch.Interface, error) {
			for _, reactor := range rest {
				if !reactor.Handles(a) {
					continue
				}
				handled, w, err := reactor.React(a)
				if !handled {
					continue
				}
				if err == nil {
					g.watchMu.Lock()
					if g.watches == nil {
						g.watches = map[string]int{}
					}
					g.watches[a.GetResource().Resource]++
					g.watchMu.Unlock()
				}
				return true, w, err
			}
			return false, nil, nil
		})
	}
}

// openedWatches is how many watches the rig's fakes have opened so far, by resource.
func (g *rig) openedWatches() map[string]int {
	g.watchMu.Lock()
	defer g.watchMu.Unlock()
	return maps.Clone(g.watches)
}

// awaitWatches waits until the rig's fakes have opened a watch of each of informerResources more
// than before counted: the watches of a runtime started since.
func (g *rig) awaitWatches(before map[string]int) {
	g.t.Helper()
	testwait.Eventually(g.t, "the runtime's informers to open their watches", func() bool {
		now := g.openedWatches()
		return !slices.ContainsFunc(informerResources, func(resource string) bool { return now[resource] <= before[resource] })
	})
}

// startWatched runs start, which starts a runtime's informers on the rig's fakes, failing the test on
// its error, and waits until those informers have opened their watches (countWatches).
func (g *rig) startWatched(start func() error) {
	g.t.Helper()
	before := g.openedWatches()
	if err := start(); err != nil {
		g.t.Fatal(err)
	}
	g.awaitWatches(before)
}

// newDynamic is the dynamic fake holding objects, each under the resource an API server serves
// its kind at: the fake guesses "sandboxs" for a Sandbox it is handed at construction.
func newDynamic(t *testing.T, objects ...*unstructured.Unstructured) *dynamicfake.FakeDynamicClient {
	t.Helper()
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(k8sruntime.NewScheme(), map[schema.GroupVersionResource]string{
		sandboxGVR: "SandboxList", crdGVR: "CustomResourceDefinitionList",
	})
	for _, object := range objects {
		gvr := sandboxGVR
		if object.GetKind() == "CustomResourceDefinition" {
			gvr = crdGVR
		}
		if err := dyn.Tracker().Create(gvr, object, object.GetNamespace()); err != nil {
			t.Fatal(err)
		}
	}
	return dyn
}

// generationTracker stores what a Sandbox patch leaves as the API server does for a CRD with a
// status subresource, as the Sandbox's is: with metadata.generation bumped when the patch changed
// its spec, in the same write, hence one watch event, and left alone when it changed only metadata
// (an annotation). The fake's tracker leaves the generation alone.
type generationTracker struct{ k8stesting.ObjectTracker }

func (t generationTracker) Patch(gvr schema.GroupVersionResource, obj k8sruntime.Object, ns string, opts ...metav1.PatchOptions) error {
	if object, err := metaOf(obj); err == nil && gvr == sandboxGVR && t.specChanged(gvr, obj, ns, object.GetName()) {
		object.SetGeneration(object.GetGeneration() + 1)
	}
	return t.ObjectTracker.Patch(gvr, obj, ns, opts...)
}

// specChanged is whether obj, a patch's result, holds another spec than the stored object.
func (t generationTracker) specChanged(gvr schema.GroupVersionResource, obj k8sruntime.Object, ns, name string) bool {
	stored, err := t.ObjectTracker.Get(gvr, ns, name)
	if err != nil {
		return true
	}
	before, isBefore := stored.(*unstructured.Unstructured)
	after, isAfter := obj.(*unstructured.Unstructured)
	return !isBefore || !isAfter || !reflect.DeepEqual(before.Object["spec"], after.Object["spec"])
}

// applySandboxPatches applies a Sandbox patch to tracker as the fake does
// (k8stesting.ObjectReaction), but answers a JSON patch whose test operation fails as the API
// server does: 422 Invalid (fenceRefused), not json-patch's ErrTestFailed, which the fake returns
// as it is and which no apierrors predicate reads. Either way the patch writes nothing. Every other
// answer, error or not, is the fake's own. docs/testing.md says which reactions apply through it.
func applySandboxPatches(tracker k8stesting.ObjectTracker) k8stesting.ReactionFunc {
	apply := k8stesting.ObjectReaction(tracker)
	return func(a k8stesting.Action) (bool, k8sruntime.Object, error) {
		handled, object, err := apply(a)
		if patch, ok := a.(k8stesting.PatchAction); ok && errors.Is(err, jsonpatch.ErrTestFailed) {
			return handled, nil, fenceRefused(patch.GetName())
		}
		return handled, object, err
	}
}

// advance moves the present the runtime reads ages against (now, Options.Now), not the clock its
// waits run on (Runtime.clock), which a test that sets a clocktest.Fake there moves with step.
func (g *rig) advance(d time.Duration) {
	next := g.now.Load().Add(d)
	g.now.Store(&next)
}

// step moves fc, the clock the rig's runtime waits on (the test sets g.r.clock = fc before it
// starts the wait), recheckInterval forward, and returns once a check of the runtime's wait has
// begun at the new moment and found the wait not over, or once ended reports true because the
// wait under test is over. await arms each recheck for the moment its check began plus
// recheckInterval, so a recheck pending one recheckInterval past the new moment says a check began
// after the move, and read what the runtime's stores held before it. A check that began before the
// move arms a recheck the move has reached, which fires at once, so a check of the new moment
// follows it; and a move of recheckInterval reaches the recheck the last check armed, so every
// step is answered by one.
func (g *rig) step(fc *clocktest.Fake, ended func() bool) {
	g.t.Helper()
	fc.Advance(recheckInterval)
	awaitArmedAt(g.t, fc, "a check of the runtime's wait", fc.Now().Add(recheckInterval), ended)
}

// awaitArmedAt waits until fc has a deadline pending at at (Armed), or until ended, when not nil,
// reports true; what names what the deadline stands for in the failure at the test binary's
// deadline.
func awaitArmedAt(t testing.TB, fc *clocktest.Fake, what string, at time.Time, ended func() bool) {
	t.Helper()
	testwait.Eventually(t, what+", a deadline armed for "+at.Format(time.RFC3339Nano), func() bool {
		return (ended != nil && ended()) || slices.ContainsFunc(fc.Armed(), at.Equal)
	})
}

// record logs every request, and gives what a create makes the uid and creation time an API
// server would: the fakes set neither.
func (g *rig) record(a k8stesting.Action) (bool, k8sruntime.Object, error) {
	entry := action{verb: a.GetVerb(), resource: a.GetResource().Resource, subresource: a.GetSubresource()}
	switch typed := a.(type) {
	case k8stesting.CreateAction:
		if object, err := metaOf(typed.GetObject()); err == nil {
			entry.name = object.GetName()
			if object.GetUID() == "" {
				object.SetUID(types.UID(fmt.Sprintf("uid-%s-%d", entry.resource, g.uids.Add(1))))
			}
			if created := object.GetCreationTimestamp(); created.IsZero() {
				object.SetCreationTimestamp(metav1.NewTime(*g.now.Load()))
			}
			entry.object = typed.GetObject().DeepCopyObject()
		}
	case k8stesting.PatchAction:
		entry.name, entry.patch = typed.GetName(), string(typed.GetPatch())
	case k8stesting.UpdateAction:
		if object, err := metaOf(typed.GetObject()); err == nil {
			entry.name = object.GetName()
		}
	case k8stesting.DeleteAction:
		entry.name = typed.GetName()
	case k8stesting.GetAction:
		entry.name = typed.GetName()
	}
	if entry.verb != "list" && entry.verb != "watch" {
		g.mu.Lock()
		g.actions = append(g.actions, entry)
		g.mu.Unlock()
	}
	return false, nil, nil
}

func metaOf(object k8sruntime.Object) (metav1.Object, error) {
	if u, ok := object.(*unstructured.Unstructured); ok {
		return u, nil
	}
	accessor, ok := object.(metav1.Object)
	if !ok {
		return nil, fmt.Errorf("%T has no metadata", object)
	}
	return accessor, nil
}

// writes are the requests that changed something, in order, as "verb resource name".
func (g *rig) writes() []action {
	g.mu.Lock()
	defer g.mu.Unlock()
	var out []action
	for _, a := range g.actions {
		if a.verb != "get" {
			out = append(out, a)
		}
	}
	return out
}

// sandboxRemakes are the deletes and creates of the Sandbox name among g's writes, in order.
func sandboxRemakes(g *rig, name string) []string {
	var made []string
	for _, w := range g.writes() {
		if w.resource == "sandboxes" && w.name == name && (w.verb == "delete" || w.verb == "create") {
			made = append(made, w.verb)
		}
	}
	return made
}

// requests are every request the runtime made, reads included, in order; the informers' lists and
// watches are never among them (record).
func (g *rig) requests() []action {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.actions)
}

func (g *rig) clearActions() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.actions = nil
}

// control is the controller stand-in, reconciling every Sandbox every few milliseconds: its pod,
// and the headless Service of a Sandbox that asks for one, which it makes as the controller does
// (cacheService) when no Service of the name exists and removes once its Sandbox is gone, as the
// garbage collector would. Its own requests go through the tracker directly, so they never appear
// among the runtime's. Each pass reads hold once, before it lists the Sandboxes, and decides on
// that reading (setHold).
func (g *rig) control() {
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	terminating := map[types.UID]time.Time{}
	services := map[string]types.UID{}
	for {
		select {
		case <-g.ctx.Done():
			return
		case <-tick.C:
		}
		pass := g.started.Add(1)
		g.reconcile(g.hold.Load(), terminating, services)
		g.passed.Store(pass)
	}
}

// reconcile is one pass of the controller stand-in (control), creating no pod when hold is set.
func (g *rig) reconcile(hold bool, terminating map[types.UID]time.Time, services map[string]types.UID) {
	list, err := g.dyn.Tracker().List(sandboxGVR, sandboxGVR.GroupVersion().WithKind("Sandbox"), testNamespace)
	if err != nil {
		return
	}
	items, _ := list.(*unstructured.UnstructuredList)
	if items == nil {
		return
	}
	live := map[types.UID]bool{}
	for i := range items.Items {
		s, err := decodeSandbox(&items.Items[i])
		if err != nil || s.DeletionTimestamp != nil {
			continue
		}
		live[s.UID] = true
		if s.Spec.Service != nil && *s.Spec.Service {
			if _, err := g.kube.Tracker().Get(servicesGVR, testNamespace, s.Name); err != nil {
				if g.kube.Tracker().Add(cacheService(s.Name, s.UID)) == nil {
					services[s.Name] = s.UID
				}
			}
		}
		pod := g.pod(s.Name)
		owned := ownedBy(pod, s.UID)
		switch {
		case owned && pod.DeletionTimestamp != nil:
			// A pod the cluster is terminating goes once its grace has passed, whatever its
			// Sandbox says by then. Only the suspended branch below used to remove one, so a
			// pod still terminating when its Sandbox came back to Running was in a state this
			// controller could not leave: it neither removed that pod nor made a replacement,
			// since a replacement needs none to be there. A launch whose own wait for the pod
			// to go accepts a terminating one - which production's does, because in a cluster
			// such a pod is on its way out - then waited for a pod this controller was never
			// going to create. That is what red this package's pod-drift row about 4 times in
			// 100 under load, at every bound it was given, with the controller reading
			// `generation 3, Running, pod uid-pod-13 terminating` for ever (INFRA-985).
			if started, ok := terminating[pod.UID]; ok && time.Since(started) >= time.Duration(g.suspendDelay.Load()) {
				_ = g.kube.Tracker().Delete(podsGVR, testNamespace, pod.Name)
			}
		case s.mode() == modeSuspended && owned:
			if _, ok := terminating[pod.UID]; !ok && g.stillMode(s, modeSuspended) {
				terminating[pod.UID] = time.Now()
				g.update(pod, func(p *corev1.Pod) { now := metav1.Now(); p.DeletionTimestamp = &now })
			}
		case s.mode() == modeSuspended && pod == nil:
			g.reportSuspended(s, items.GetResourceVersion())
		case s.mode() == modeRunning && pod == nil && !hold && g.stillMode(s, modeRunning):
			if g.beforePodCreate != nil {
				g.beforePodCreate(s)
				if g.ctx.Err() != nil {
					return
				}
			}
			g.createPod(s)
		}
	}
	for name, uid := range services {
		if !live[uid] {
			_ = g.kube.Tracker().Delete(servicesGVR, testNamespace, name)
			delete(services, name)
		}
	}
}

// stillMode rereads the Sandbox before the controller changes a pod. The mode can change again
// before the pod write, as with the real controller's separate API requests.
func (g *rig) stillMode(s *sandbox, mode string) bool {
	current := g.sandbox(s.Name)
	return current != nil && current.UID == s.UID && current.DeletionTimestamp == nil && current.mode() == mode
}

// reportSuspended publishes the controller's acknowledgement after a Suspended pass found no pod.
// The fake tracker replaces whole objects, so take the fake client's lock before editing status
// to avoid overwriting a simultaneous spec patch. A reactor can hold that lock while it waits
// for a pod action; leave the status write for the next pass rather than blocking the controller.
func (g *rig) reportSuspended(s *sandbox, listVersion string) {
	if c := s.condition(conditionSuspended); c != nil && c.Status == metav1.ConditionTrue {
		return
	}
	if !g.dyn.TryLock() {
		return
	}
	defer g.dyn.Unlock()
	tracker := g.dyn.Tracker()
	object, err := tracker.Get(sandboxGVR, testNamespace, s.Name)
	if err != nil {
		return
	}
	u := object.(*unstructured.Unstructured)
	if u.GetUID() != s.UID || u.GetGeneration() != s.Generation || u.GetDeletionTimestamp() != nil {
		return
	}
	mode, _, _ := unstructured.NestedString(u.Object, "spec", "operatingMode")
	if mode != modeSuspended {
		return
	}
	var status sandboxStatus
	if fields, ok := u.Object["status"].(map[string]any); ok {
		if err := k8sruntime.DefaultUnstructuredConverter.FromUnstructured(fields, &status); err != nil {
			g.t.Errorf("read Sandbox %s status: %v", s.Name, err)
			return
		}
	}
	if !meta.SetStatusCondition(&status.Conditions, metav1.Condition{
		Type: conditionSuspended, Status: metav1.ConditionTrue, ObservedGeneration: s.Generation,
		LastTransitionTime: metav1.NewTime(*g.now.Load()), Reason: "PodTerminated",
		Message: "Pod has been terminated. Sandbox is suspended",
	}) {
		return
	}
	fields, err := k8sruntime.DefaultUnstructuredConverter.ToUnstructured(&status)
	if err != nil {
		g.t.Errorf("encode Sandbox %s status: %v", s.Name, err)
		return
	}
	u.Object["status"] = fields
	// The tracker versions lists but not objects. Give the status event a different version
	// so the informer delivers the update to waiters instead of treating it as a resync.
	u.SetResourceVersion(listVersion)
	if err := tracker.Update(sandboxGVR, u, testNamespace); err != nil && !apierrors.IsNotFound(err) {
		g.t.Errorf("report Sandbox %s suspended: %v", s.Name, err)
	}
}

// setHold has the controller stand-in create no pod while on is set, and returns once a pass of
// it that began after the change has ended, so no pass that read the setting before is still in
// flight when the test acts on the new one. A pass that listed a Sandbox Running and read hold
// only after the test had released it created a pod for a Sandbox the runtime had suspended in the
// meantime, and then ended that pod under the launch that had taken it
// (TestAKeptVolumeOutlivesItsPodsAndItsRelease, `uid-pod-17, want uid-pod-16`).
func (g *rig) setHold(on bool) {
	g.t.Helper()
	g.hold.Store(on)
	if g.noController {
		return
	}
	after := g.started.Load() + 1
	g.eventually("a pass of the controller stand-in that began after its hold changed", func() bool {
		return g.passed.Load() >= after
	})
}

var servicesGVR = corev1.SchemeGroupVersion.WithResource("services")

var podsGVR = corev1.SchemeGroupVersion.WithResource("pods")

// createPod makes the pod a Running Sandbox stands for, as the controller and the API server
// between them do: a uid of its own, and the creation instant the API server stamps. The rig's
// clock is that stamp, so a test that advances it before a pod is replaced gets a replacement
// newer than the one it replaced.
func (g *rig) createPod(s *sandbox) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: s.Name, Namespace: testNamespace, Labels: s.Spec.PodTemplate.Metadata.Labels,
			UID:               types.UID(fmt.Sprintf("uid-pod-%d", g.uids.Add(1))),
			CreationTimestamp: metav1.NewTime(*g.now.Load()),
			OwnerReferences:   []metav1.OwnerReference{{APIVersion: "agents.x-k8s.io/v1beta1", Kind: "Sandbox", Name: s.Name, UID: s.UID, Controller: new(true)}},
		},
		Spec:   s.Spec.PodTemplate.Spec,
		Status: corev1.PodStatus{Phase: corev1.PodPending},
	}
	if g.autoStart.Load() {
		pod.Spec.NodeName = "ip-192-0-2-7"
		pod.Status = runningStatusOf(pod.Spec)
	}
	// A new pod's role launchers are new processes, bound to its exact UID. The runtime waits
	// for their first state instead of treating the previous pod's connection as current.
	g.commandsMu.Lock()
	var reconnect []claim.Token
	for token := range g.wanted {
		if SandboxName(token) == s.Name {
			reconnect = append(reconnect, token)
		}
	}
	g.commandsMu.Unlock()
	_ = g.kube.Tracker().Add(pod)
	for _, token := range reconnect {
		g.connect(token)
	}
}

// runningStatus is a Running issue pod's status: workspace-init done and its one container running.
func runningStatus() corev1.PodStatus {
	return runningStatusOf(corev1.PodSpec{Containers: []corev1.Container{{Name: runtime.IssuePodContainer}}})
}

// runningStatusOf is the status of a pod of spec once Running: workspace-init done and each of its
// containers running.
func runningStatusOf(spec corev1.PodSpec) corev1.PodStatus {
	status := corev1.PodStatus{
		Phase: corev1.PodRunning,
		InitContainerStatuses: []corev1.ContainerStatus{{
			Name: initContainer, State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0, Reason: "Completed"}},
		}},
	}
	for _, c := range spec.Containers {
		status.ContainerStatuses = append(status.ContainerStatuses, corev1.ContainerStatus{
			Name: c.Name, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		})
	}
	return status
}

// reportLauncher registers a connected launcher for token reporting state, without a connection
// to drive: the observation mapping reads only the reported state.
func (g *rig) reportLauncher(token claim.Token, state shimwire.LauncherState) {
	g.t.Helper()
	pod := g.pod(SandboxName(token))
	if pod == nil {
		g.t.Fatal("cannot report launcher state without its pod")
	}
	s := g.r.launchers.accept(token, launcherIssue(token), g.keptSince(token), shimwire.LauncherHello{LauncherID: "test-" + string(token), PodUID: string(pod.UID)})
	s.mu.Lock()
	s.state = state
	close(s.ready)
	s.mu.Unlock()
}

// pod is the pod named name in the tracker, or nil.
func (g *rig) pod(name string) *corev1.Pod {
	object, err := g.kube.Tracker().Get(podsGVR, testNamespace, name)
	if err != nil {
		return nil
	}
	return object.(*corev1.Pod)
}

// update rewrites a pod in the tracker.
func (g *rig) update(pod *corev1.Pod, edit func(*corev1.Pod)) {
	next := pod.DeepCopy()
	edit(next)
	if err := g.kube.Tracker().Update(podsGVR, next, testNamespace); err != nil && !apierrors.IsNotFound(err) {
		g.t.Errorf("update pod %s: %v", pod.Name, err)
	}
}

// editPod edits the pod name in the tracker as edit says, and waits until the pod store holds the
// edit, which what names for the wait's failure: the same status, and a deletionTimestamp where the
// edit set one.
func (g *rig) editPod(name, what string, edit func(*corev1.Pod)) {
	g.t.Helper()
	want := g.pod(name).DeepCopy()
	edit(want)
	g.update(g.pod(name), edit)
	g.eventually(what, func() bool {
		p := g.r.storedPod(name)
		return p != nil && reflect.DeepEqual(p.Status, want.Status) && (p.DeletionTimestamp == nil) == (want.DeletionTimestamp == nil)
	})
}

// suspendedCopy stops g and is a second rig, made with options, that runs no controller and holds
// copies of the Sandbox name and of its pod as g's API holds them, the Sandbox set Suspended. It
// answers that rig and the copy of the Sandbox. The second rig's API stamps uids from its own
// count, so the copies carry a uid of their own, which no Sandbox that rig creates holds.
func (g *rig) suspendedCopy(name string, options ...rigOption) (*rig, *unstructured.Unstructured) {
	g.t.Helper()
	object, err := g.dyn.Tracker().Get(sandboxGVR, testNamespace, name)
	if err != nil {
		g.t.Fatal(err)
	}
	suspended := object.(*unstructured.Unstructured).DeepCopy()
	suspended.SetResourceVersion("")
	suspended.SetUID("uid-sandbox-suspended")
	if err := unstructured.SetNestedField(suspended.Object, modeSuspended, "spec", "operatingMode"); err != nil {
		g.t.Fatal(err)
	}
	pod := g.pod(name).DeepCopy()
	pod.ResourceVersion = ""
	pod.OwnerReferences[0].UID = suspended.GetUID()
	g.stop()
	return newRig(g.t, []k8sruntime.Object{suspended, pod}, append([]rigOption{withoutController()}, options...)...), suspended
}

// sandbox is the Sandbox named name in the tracker, or nil.
func (g *rig) sandbox(name string) *sandbox {
	object, err := g.dyn.Tracker().Get(sandboxGVR, testNamespace, name)
	if err != nil {
		return nil
	}
	s, err := decodeSandbox(object.(*unstructured.Unstructured))
	if err != nil {
		g.t.Fatal(err)
	}
	return s
}

// initFailed is the classification of loc's verdict that only this package reads: whether a failed
// init container of its pod is what ended the process there (observation.initFailed). No
// runtime.Observation carries it, so a test reads it from the mapping itself, over the same stores
// a Probe reads.
func (g *rig) initFailed(loc runtime.Locator) bool {
	g.t.Helper()
	v, err := g.r.view(loc.Sandbox.Name)
	if err != nil {
		g.t.Fatal(err)
	}
	return g.r.verdict(g.ctx, loc, v).initFailed
}

// secret is the Secret named name in the tracker, or nil.
func (g *rig) secret(name string) *corev1.Secret {
	object, err := g.kube.Tracker().Get(corev1.SchemeGroupVersion.WithResource("secrets"), testNamespace, name)
	if err != nil {
		return nil
	}
	return object.(*corev1.Secret)
}

// eventually fails the test unless ok holds before the test binary's deadline (testwait.Eventually):
// the rig's controller, informers and launchers run on goroutines of their own, and beside the
// package's other parallel tests a loaded machine may take them longer than any fixed span.
func (g *rig) eventually(what string, ok func() bool) {
	g.t.Helper()
	testwait.Eventually(g.t, what, ok)
}

// spawn launches spec and fails the test on an error.
func (g *rig) spawn(spec runtime.SpawnSpec) runtime.Locator {
	g.t.Helper()
	g.launcher(spec.Claim)
	loc, err := g.r.Spawn(g.ctx, spec)
	if err != nil {
		g.t.Fatalf("spawn %s: %v", spec.Claim, err)
	}
	return loc
}

// relaunchOnNewPod is the issue's next launch of spec's role, at its next generation and resumed
// on its session, as the supervisor starts a role again once its pod ended. It fails the test
// unless the launch runs in a pod other than the one prev records.
func (g *rig) relaunchOnNewPod(prev runtime.Locator, spec *runtime.SpawnSpec) runtime.Locator {
	g.t.Helper()
	next := g.resumeNext(prev, spec)
	if next.Sandbox.PodUID == prev.Sandbox.PodUID {
		g.t.Fatalf("the relaunch kept the pod %s, want a pod of its own", prev.Sandbox.PodUID)
	}
	return next
}

// resumeNext is the issue's next launch of spec's role after prev, at its next generation and
// resumed on its session, as the supervisor starts a role again; spec moves to that generation. It
// fails the test on an error.
func (g *rig) resumeNext(prev runtime.Locator, spec *runtime.SpawnSpec) runtime.Locator {
	g.t.Helper()
	*spec = nextGeneration(*spec, spec.Generation+1)
	resumed := *spec
	resumed.ResumeSessionFile = resumeSession
	next, err := g.r.Resume(g.ctx, &prev, resumed)
	if err != nil {
		g.t.Fatalf("relaunch at generation %d: %v", spec.Generation, err)
	}
	return next
}

// nextGeneration is spec at generation, with that generation's boot token, as the supervisor builds
// its next try.
func nextGeneration(spec runtime.SpawnSpec, generation uint64) runtime.SpawnSpec {
	spec.Generation, spec.BootToken = generation, fmt.Sprintf("boot-%s-g%d", spec.Claim, generation)
	return spec
}

// recreatePod has the controller stand-in make the Sandbox name's pod again outside any launch, as
// Agent Sandbox does after an eviction or a node loss: the pod with uid bound goes, and the
// controller creates one from the template the Sandbox stores, under the same name, a new uid and
// the same owner. It returns the new pod's uid once the pod store holds it.
func (g *rig) recreatePod(name, bound string) string {
	g.t.Helper()
	if err := g.kube.Tracker().Delete(podsGVR, testNamespace, name); err != nil {
		g.t.Fatal(err)
	}
	var recreated string
	g.eventually("the pod store to hold the pod the controller recreated", func() bool {
		pod := g.r.storedPod(name)
		if pod == nil || string(pod.UID) == bound {
			return false
		}
		recreated = string(pod.UID)
		return true
	})
	return recreated
}

// launcher is the test rig's role-private launcher connection. It models only the launcher
// protocol — one child generation at a time, a stop of another generation refused — and records
// every command: child shims and their agent events remain the fake Conns this rig already owns.
func (g *rig) launcher(token claim.Token) {
	g.t.Helper()
	g.commandsMu.Lock()
	if g.wanted == nil {
		g.wanted = map[claim.Token]bool{}
	}
	g.wanted[token] = true
	g.commandsMu.Unlock()
	if launcherSessionOf(g, token) != nil || g.pod(SandboxName(token)) == nil {
		return
	}
	g.connect(token)
}

// launcherSessionOf is the session the runtime holds for token's launcher, or nil.
func launcherSessionOf(g *rig, token claim.Token) *launcherSession {
	g.r.launchers.mu.Lock()
	defer g.r.launchers.mu.Unlock()
	return g.r.launchers.sessions[token]
}

// launcherFirstState is the first state a fake launcher reports: its child at generation running,
// none for 0.
func launcherFirstState(running uint64) shimwire.LauncherState {
	if running == 0 {
		return shimwire.LauncherState{}
	}
	return shimwire.LauncherState{Child: &shimwire.LauncherChild{Generation: running, PID: 42}}
}

// answerGeneration is what a fake launcher running generation *running (0 for none) answers
// command with, a Start or a Stop, running one generation at a time as the real launcher does: a
// Start while a generation runs is refused, as a Stop of another generation is, and one it accepts
// moves *running. It answers nothing to any other command. started is whether command was a Start
// the launcher accepted.
func answerGeneration(command shimwire.Frame, running *uint64) (answers []shimwire.Frame, started bool) {
	switch command := command.(type) {
	case shimwire.LauncherStart:
		if *running != 0 {
			return []shimwire.Frame{shimwire.LauncherStartResult{ID: command.ID, Error: fmt.Sprintf("generation %d is still running", *running)}}, false
		}
		*running = command.Generation
		return []shimwire.Frame{
			shimwire.LauncherStartResult{ID: command.ID, OK: true, RunningGeneration: command.Generation},
			shimwire.LauncherState{Child: &shimwire.LauncherChild{Generation: command.Generation, PID: 42}},
		}, true
	case shimwire.LauncherStop:
		if *running != 0 && *running != command.Generation {
			return []shimwire.Frame{shimwire.LauncherStopResult{ID: command.ID, Error: fmt.Sprintf("generation %d is running, not %d", *running, command.Generation)}}, false
		}
		stopped := *running
		*running = 0
		state := shimwire.LauncherState{}
		if stopped != 0 {
			state.LastExit = &shimwire.LauncherExit{Generation: stopped, Code: 143, Signal: "terminated"}
		}
		return []shimwire.Frame{shimwire.LauncherStopResult{ID: command.ID, OK: true}, state}, false
	}
	return nil, false
}

// connect is one fake launcher process's connection for token, replacing any earlier one.
func (g *rig) connect(token claim.Token) { g.connectRunning(token, 0) }

// connectRunning is a fake launcher connection for token whose launcher already runs generation
// running (0 for none), as one that survived a daemon restart reports its child at once. It returns
// once the runtime has read the launcher's first state, so the session is ready: a read of the
// pod's workspace takes only a ready launcher and waits for none (launchers.workspaceReader), and a
// launch that read before the server goroutine had read that state found no launcher connected.
// The rig calls it from the fake controller's goroutine too (createPod), so a launcher that never
// gets ready is an error of the test, not a stop of the goroutine.
func (g *rig) connectRunning(token claim.Token, running uint64) {
	server, client := net.Pipe()
	pod := g.pod(SandboxName(token))
	session := g.r.launchers.accept(token, launcherIssue(token), g.keptSince(token), shimwire.LauncherHello{
		LauncherID: "test-" + string(token), PodUID: string(pod.UID),
		LeakCheckTag: g.leakCheckTag, LeakCheckInstalled: g.leakCheckInstalled, ResumesBySession: g.resumesBySession,
		ReadsWorkspace: g.readsWorkspace,
		CredentialWait: !g.legacyCredentialHello,
	})
	g.t.Cleanup(func() { _ = client.Close() })
	go session.ServeLauncher(server, bufio.NewReader(server), shimwire.NewWriter(server))
	go func() {
		writer := shimwire.NewWriter(client)
		_ = writer.WriteFrame(launcherFirstState(running))
		if g.deafLauncher {
			<-g.ctx.Done()
			return
		}
		// checks is the slices of each leak check sequence that arrived and installed whether
		// this launcher process holds the check installed, as the real launcher's checkInstall
		// does: it installs nothing, and answers the last slice of a sequence, and every slice
		// once it holds one installed, Installed.
		checks := map[string]map[int]bool{}
		installed := g.leakCheckInstalled
		reader := bufio.NewReader(client)
		for {
			line, err := reader.ReadBytes('\n')
			if err != nil {
				return
			}
			frame, err := shimwire.Decode(line)
			if err != nil {
				return
			}
			g.commandsMu.Lock()
			if g.commands == nil {
				g.commands = map[claim.Token][]shimwire.Frame{}
			}
			g.commands[token] = append(g.commands[token], frame)
			holdStart := g.holdStart
			g.commandsMu.Unlock()
			switch command := frame.(type) {
			case shimwire.LauncherStart, shimwire.LauncherStop:
				if _, start := frame.(shimwire.LauncherStart); start && holdStart != nil {
					select {
					case <-holdStart:
					case <-g.ctx.Done():
						return
					}
				}
				if _, stop := frame.(shimwire.LauncherStop); stop && g.heldStops != nil {
					<-g.heldStops
				}
				answers, _ := answerGeneration(frame, &running)
				for _, answer := range answers {
					_ = writer.WriteFrame(answer)
				}
			case shimwire.LauncherLeakCheck:
				switch {
				case g.silentLeakCheck:
				case g.causelessLeakCheck:
					_ = writer.WriteFrame(shimwire.LauncherLeakCheckResult{ID: command.ID, Index: command.Index})
				case g.refuseLeakCheck != "":
					_ = writer.WriteFrame(shimwire.LauncherLeakCheckResult{ID: command.ID, Index: command.Index, Error: g.refuseLeakCheck})
				default:
					if checks[command.ID] == nil {
						checks[command.ID] = map[int]bool{}
					}
					checks[command.ID][command.Index] = true
					installed = installed || len(checks[command.ID]) == command.Count
					_ = writer.WriteFrame(shimwire.LauncherLeakCheckResult{ID: command.ID, Index: command.Index, OK: true, Installed: installed})
				}
			case shimwire.WorkspaceWork:
				answer := g.workspaceAnswer
				answer.ID = command.ID
				_ = writer.WriteFrame(answer)
			}
		}
	}()
	for deadline := time.Now().Add(10 * time.Second); ; {
		select {
		case <-session.ready:
			return
		case <-time.After(5 * time.Millisecond):
		}
		session.mu.Lock()
		closed := session.closed
		session.mu.Unlock()
		if closed {
			return
		}
		if time.Now().After(deadline) {
			g.t.Errorf("the fake launcher of %s sent its first state, and the runtime had not read it 10s later", token)
			return
		}
	}
}

// keptSince is what the resolver reads off the Sandbox of token's pod for a hello
// (LauncherResolver, keptVolumeSince): when that Sandbox was created, where it owns the issue's
// kept volume, and the zero time otherwise. It reads the Sandbox the tracker holds, and a Sandbox
// the tracker does not hold or cannot decode reads as the zero time, since a fake launcher may
// connect from the controller stand-in's goroutine, where the test cannot fail.
func (g *rig) keptSince(token claim.Token) time.Time {
	object, err := g.dyn.Tracker().Get(sandboxGVR, testNamespace, SandboxName(token))
	if err != nil {
		return time.Time{}
	}
	u, ok := object.(*unstructured.Unstructured)
	if !ok {
		return time.Time{}
	}
	s, err := decodeSandbox(u)
	if err != nil {
		return time.Time{}
	}
	return keptVolumeSince(s)
}

// issueLaunchers connects a fake launcher for every role of token's issue.
func (g *rig) issueLaunchers(token claim.Token) {
	g.t.Helper()
	issue, _, ok := token.Cut()
	if !ok {
		g.t.Fatalf("%s names no role", token)
	}
	for _, sibling := range claim.Roles {
		g.launcher(claim.Token(issue + "-" + string(sibling)))
	}
}

// sent is every command token's fake launcher received.
func (g *rig) sent(token claim.Token) []shimwire.Frame {
	g.commandsMu.Lock()
	defer g.commandsMu.Unlock()
	return slices.Clone(g.commands[token])
}

// workspaceReadsSent is every workspace read any fake launcher of the rig received, each
// launcher's in the order it received them, the launchers in their tokens' order: which launcher
// of a pod a read goes to is the runtime's choice (launchers.workspaceReader), and a test of what a
// read carries reads it wherever it went.
func (g *rig) workspaceReadsSent() []shimwire.WorkspaceWork {
	g.commandsMu.Lock()
	defer g.commandsMu.Unlock()
	var reads []shimwire.WorkspaceWork
	for _, token := range slices.Sorted(maps.Keys(g.commands)) {
		for _, frame := range g.commands[token] {
			if read, ok := frame.(shimwire.WorkspaceWork); ok {
				reads = append(reads, read)
			}
		}
	}
	return reads
}

// sandboxObject is a Sandbox as the API would hold it, for a test's starting state: an issue
// Sandbox as this runtime makes it, owning no claim template, since its disk is its own pod's
// generic ephemeral volume (issuePod.disk), and carrying a resourceVersion, as every object
// the API serves does. The project controller's Sandbox, which this runtime does give the `issue`
// template its working root is on, no test starts from: a test that needs one launches it
// (controllerSpec). A test of the cutover from the release before the pod-owned disk opts into
// that release's issue Sandbox by name (withSupersededDisk). A test of an issue that keeps its
// volume opts into the kept template (withKeptTemplate). A test of the tree-volume layout's root
// or controller opts into that layout's template (withTreeVolume).
func sandboxObject(t *testing.T, name, uid, mode string, labels map[string]string, conditions ...metav1.Condition) *unstructured.Unstructured {
	t.Helper()
	s := sandbox{
		TypeMeta: metav1.TypeMeta{APIVersion: "agents.x-k8s.io/v1beta1", Kind: "Sandbox"},
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: testNamespace, UID: types.UID(uid), Labels: labels, Generation: 2, ResourceVersion: "1",
			CreationTimestamp: metav1.NewTime(time.Date(2026, 9, 23, 11, 0, 0, 0, time.UTC)),
		},
		Spec:   sandboxSpec{OperatingMode: mode, PodTemplate: podTemplate{Metadata: podMetadata{Labels: labels}}},
		Status: sandboxStatus{Conditions: conditions},
	}
	u, err := encodeSandbox(s)
	if err != nil {
		t.Fatal(err)
	}
	return u
}

// withSupersededDisk is u as the release before the pod-owned disk made an issue's Sandbox: owning
// the one `issue` claim template, so the claim outlived every pod of the issue. It exists for the
// cutover alone — the boot census that names such a Sandbox rather than refusing it
// (treeVolumeLayout) and the issue's next launch that replaces it, Sandbox and claim together
// (supersededDisk, replaceSupersededSandbox) — and nothing else starts from this shape.
func withSupersededDisk(t *testing.T, u *unstructured.Unstructured) *unstructured.Unstructured {
	t.Helper()
	return withClaimTemplate(t, u, issueVolume)
}

// withClaimTemplate is u owning one volume claim template, named name and carrying u's labels.
func withClaimTemplate(t *testing.T, u *unstructured.Unstructured, name string) *unstructured.Unstructured {
	t.Helper()
	labels := map[string]any{}
	for key, value := range u.GetLabels() {
		labels[key] = value
	}
	template := map[string]any{"metadata": map[string]any{"name": name, "labels": labels}}
	if err := unstructured.SetNestedSlice(u.Object, []any{template}, "spec", "volumeClaimTemplates"); err != nil {
		t.Fatal(err)
	}
	return u
}

// keptVolumes is a runtime.kubernetes.sandbox of type kind, its canary list naming canaries, whose
// microvm block keeps an issue pod's volume (keptMicroVM): every issue pod that runs in a microVM
// mounts a claim that its Sandbox owns (keptVolume). keptVolumes(SandboxMicroVM) keeps the volume
// of every issue but a canary's, and keptVolumes(SandboxGVisor, "LEGION-209") keeps the volume of
// that canary alone.
func keptVolumes(kind SandboxType, canaries ...string) func(*Options) {
	return func(o *Options) {
		o.Sandbox = SandboxConfig{Type: kind, CanaryIssues: canaries, MicroVM: keptMicroVM()}
	}
}

// withKeptTemplate is u owning the one `issue` claim template of an issue's kept volume, as
// issuePod.disk writes it under keptVolumes: labelled with u's project and issue and, where kept is
// true, with labelVolume=volumeKept (keptTemplate), ReadWriteOnce on the microvm block's class
// (testMicroVMStorageClass) at the rig's issue volume size, each of edits then applied to that
// claim. Without the label it is an `issue` template that no launch reads as kept, as the release
// before the pod-owned disk wrote one on that class.
func withKeptTemplate(t *testing.T, u *unstructured.Unstructured, kept bool, edits ...func(*corev1.PersistentVolumeClaimSpec)) *unstructured.Unstructured {
	t.Helper()
	labels := map[string]string{labelProject: u.GetLabels()[labelProject], labelIssue: u.GetLabels()[labelIssue]}
	if kept {
		labels[labelVolume] = volumeKept
	}
	class := testMicroVMStorageClass
	spec := corev1.PersistentVolumeClaimSpec{
		AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
		StorageClassName: &class,
		Resources:        corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: testOptions().IssueVolume}},
	}
	for _, edit := range edits {
		edit(&spec)
	}
	template, err := k8sruntime.DefaultUnstructuredConverter.ToUnstructured(&volumeClaimTemplate{
		Metadata: volumeClaimMetadata{Name: issueVolume, Labels: labels}, Spec: spec,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := unstructured.SetNestedSlice(u.Object, []any{template}, "spec", "volumeClaimTemplates"); err != nil {
		t.Fatal(err)
	}
	return u
}

// podObject is a pod the Sandbox with ownerUID owns ("" for none), as the API would hold it. Its
// spec carries the one piece every pod the runtime creates has and the mapping compares, the
// providers volume projecting the session database's URL key (providers, movedSessionStore): a
// stand-in without it holds a moved address, and every observation of it would be StaleAddress.
func podObject(name, uid, ownerUID string, labels map[string]string, status corev1.PodStatus) *corev1.Pod {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace, UID: types.UID(uid), Labels: labels},
		Spec: corev1.PodSpec{Volumes: []corev1.Volume{{
			Name: providersVolume,
			VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{
				SecretName: ProvidersSecretName(testProject),
				Items:      []corev1.KeyToPath{{Key: testSessionDSNKey, Path: ompsessions.DSNFileName}},
			}},
		}}},
		Status: status,
	}
	if ownerUID != "" {
		pod.OwnerReferences = []metav1.OwnerReference{{
			APIVersion: "agents.x-k8s.io/v1beta1", Kind: "Sandbox", Name: name, UID: types.UID(ownerUID), Controller: new(true),
		}}
	}
	return pod
}

// issueDiskName is the name Kubernetes gives the claim of an issue pod's own disk: the pod's name
// and the volume's (issueVolume), the pod being the claim's Sandbox name (SandboxName).
func issueDiskName(t claim.Token) string { return SandboxName(t) + "-" + issueVolume }

// claimLabels are the labels an issue's shared Sandbox carries.
func claimLabels(_ claim.Role) map[string]string {
	return map[string]string{labelProject: testProject, labelTree: testTree, labelIssue: testTree}
}

// sandboxLocator is a recorded role process locator in its claim's pod's one container.
func sandboxLocator(token claim.Token, uid string) runtime.Locator {
	slot, ok := token.Slot()
	role := claim.Role(slot)
	if !ok {
		panic("test token has no role")
	}
	return runtime.Locator{
		Runtime:     runtime.RuntimeSandbox,
		Claim:       token,
		Incarnation: runtime.SandboxIncarnation(uid, 1),
		Sandbox:     &runtime.SandboxLocator{Namespace: testNamespace, Name: SandboxName(token), PodUID: uid, Container: podContainer(role), Generation: 1},
	}
}

// isMergePatch is whether a Sandbox patch body is a JSON merge patch, an object, rather than a JSON
// patch, an array of operations: a role's address record (recordAddresses) or the suspension that
// names a displaced pod (displacing, suspendAnnotating).
func isMergePatch(body string) bool {
	return strings.HasPrefix(strings.TrimSpace(body), "{")
}

// addressRecordPatch is whether a Sandbox patch body is a role's address record alone: a merge
// patch of metadata, which changes nothing of the pod.
func addressRecordPatch(body string) bool {
	var patch struct {
		Metadata struct {
			UID         string            `json:"uid"`
			Annotations map[string]string `json:"annotations"`
		} `json:"metadata"`
	}
	if err := json.Unmarshal([]byte(body), &patch); err != nil || len(patch.Metadata.Annotations) != 1 {
		return false
	}
	for key := range patch.Metadata.Annotations {
		return strings.HasPrefix(key, "legion.dev/addresses-")
	}
	return false
}

// modePatched reports whether a patch body sets operatingMode to mode: a JSON patch's `add` at
// /spec/operatingMode, or a merge patch's spec.operatingMode.
func modePatched(t *testing.T, body, mode string) bool {
	t.Helper()
	if isMergePatch(body) {
		var patch struct {
			Spec struct {
				OperatingMode string `json:"operatingMode"`
			} `json:"spec"`
		}
		if err := json.Unmarshal([]byte(body), &patch); err != nil {
			t.Fatalf("merge patch %q: %v", body, err)
		}
		return patch.Spec.OperatingMode == mode
	}
	var ops []map[string]any
	if err := json.Unmarshal([]byte(body), &ops); err != nil {
		t.Fatalf("patch %q: %v", body, err)
	}
	for _, op := range ops {
		if op["path"] == "/spec/operatingMode" && op["value"] == mode {
			return true
		}
	}
	return false
}

// withLaggingSandboxInformer delays every watch event the Sandbox informer receives, as a store
// that has not caught up with an API write: the pod informer, undelayed, then runs ahead of it.
func withLaggingSandboxInformer(delay time.Duration) rigOption {
	return func(g *rig, _ *Options) {
		g.dyn.PrependWatchReactor("sandboxes", func(a k8stesting.Action) (bool, watch.Interface, error) {
			upstream, err := sandboxTrackerWatch(g, a)
			if err != nil {
				return true, nil, err
			}
			events := make(chan watch.Event)
			go func() {
				defer close(events)
				for ev := range upstream.ResultChan() {
					time.Sleep(delay)
					events <- ev
				}
			}()
			return true, watch.NewProxyWatcher(events), nil
		})
	}
}

// breakableFeeds is what withBreakableFeeds keeps of the informers' feeds: the watches it served,
// for refuseFeeds to end, the refusal their next lists and watches are answered with (nil for
// none), how many it answered so, and the resources whose next watch is answered with the
// resourceVersion it resumes from expired (expire).
type breakableFeeds struct {
	mu      sync.Mutex
	watches []watch.Interface
	refusal error
	refused int
	expire  map[string]bool
}

// expired is whether resource's next watch is answered with its resourceVersion expired, and clears
// it: a server that refused a watch for a while no longer serves the resourceVersion the informer
// watches again from, as a real API server answers 410 Expired, so the informer lists again. The
// fake's tracker cannot replay what changed meanwhile, deletions included, so a watch resumed from
// it would leave objects deleted in between in the store.
func (f *breakableFeeds) expired(resource string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	expired := f.expire[resource]
	delete(f.expire, resource)
	return expired
}

// refuse is the refusal a list or watch is answered with now, counted, or nil.
func (f *breakableFeeds) refuse() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.refusal != nil {
		f.refused++
	}
	return f.refusal
}

// withBreakableFeeds serves every Sandbox and pod list and watch the informers make through
// reactors refuseFeeds controls: a watch from the tracker, kept so refuseFeeds can end it as an API
// server ends a watch, and a list from the tracker, unless a refusal stands.
func withBreakableFeeds() rigOption {
	return func(g *rig, _ *Options) {
		g.feeds = &breakableFeeds{}
		for _, served := range []struct {
			fake     *k8stesting.Fake
			tracker  k8stesting.ObjectTracker
			resource string
		}{{&g.dyn.Fake, g.dyn.Tracker(), "sandboxes"}, {&g.kube.Fake, g.kube.Tracker(), "pods"}} {
			served.fake.PrependReactor("list", served.resource, func(k8stesting.Action) (bool, k8sruntime.Object, error) {
				if err := g.feeds.refuse(); err != nil {
					return true, nil, err
				}
				return false, nil, nil
			})
			served.fake.PrependWatchReactor(served.resource, func(a k8stesting.Action) (bool, watch.Interface, error) {
				if err := g.feeds.refuse(); err != nil {
					return true, nil, err
				}
				if g.feeds.expired(served.resource) {
					w := watch.NewRaceFreeFake()
					status := apierrors.NewResourceExpired("too old resource version").Status()
					w.Error(&status)
					return true, w, nil
				}
				var opts metav1.ListOptions
				if w, ok := a.(k8stesting.WatchActionImpl); ok {
					opts = w.ListOptions
				}
				w, err := served.tracker.Watch(a.GetResource(), a.GetNamespace(), opts)
				if err != nil {
					return true, nil, err
				}
				g.feeds.mu.Lock()
				g.feeds.watches = append(g.feeds.watches, w)
				g.feeds.mu.Unlock()
				return true, w, nil
			})
		}
	}
}

// refuseFeeds answers the informers' next lists and watches with refusal, and with refusal set
// ends every watch withBreakableFeeds served, so the informers list and watch again; nil serves
// them again, the next watch of each resource after a refusal answered expired (expired). It
// returns how many lists and watches were refused so far.
func (g *rig) refuseFeeds(refusal error) int {
	g.feeds.mu.Lock()
	if refusal == nil && g.feeds.refusal != nil {
		g.feeds.expire = map[string]bool{"sandboxes": true, "pods": true}
	}
	g.feeds.refusal = refusal
	refused := g.feeds.refused
	watches := g.feeds.watches
	if refusal != nil {
		g.feeds.watches = nil
	}
	g.feeds.mu.Unlock()
	if refusal != nil {
		for _, w := range watches {
			w.Stop()
		}
	}
	return refused
}
