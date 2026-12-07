//go:build e2e

// The live-proof rig: the whole daemon, as the daemon's other live proofs boot it, among the real
// things production runs around it, and the seams the proofs on it share. RIG.md beside this file
// is how a proof uses it; this file starts it and holds the reads and the steps every proof on it
// makes, and each part it starts is in a file of its own.
//
//   - NATS: the real nats-server, with the grants production renders, as its own user for each
//     process (rig_nats_live_test.go).
//   - Envoy: the listener release production pins (testenvoy.PinnedBinary), built from that
//     commit, with production's configured session age (rigSessionAge) and its own NATS user,
//     which every pane and the daemon reach through a front (rigFront, rig_runtime_live_test.go).
//     A run that leaves it out (rigLeaveOutEnv) starts none and points the front at a socket that
//     never answers, so a proof's steps read what a missing listener does to them.
//   - The daemon: run, the function `legion start` calls, over the package's run database
//     (testDSN), its own NATS user and Envoy token, and the rig's runtime (localRuntime), each
//     worker the real `legion worker-shim` around a real Oh My Pi with this head's two plugins,
//     whose shim dials the daemon's worker stream through a relay (rigRelay). Its API port is a
//     socket the rig holds for the whole run (heldSocketListen), so a daemon the rig restarts
//     serves where every pane was told.
//   - The model: the scripted stand-in of the run's own (paneStandin) or the model gateway the run
//     names, whichever the script chose and the proof takes (rigModelFor, rig_model_test.go).
//   - Dispatch: the stand-in the other proofs use, and, where a proof asks (rigOptions.dispatch), a
//     real scratch Dispatch that publishes its events on the rig's NATS as its own user.
//   - What the daemon told a role: the notices the listener stored for the role's live holder
//     (roleNotices), read with noticeIn (rig_notices_test.go).
package daemon

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/api"
	"github.com/sjawhar/legion/daemon/internal/appauth"
	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/fixtureenv"
	"github.com/sjawhar/legion/daemon/internal/ghrepo"
	"github.com/sjawhar/legion/daemon/internal/notify"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/runtime"
	"github.com/sjawhar/legion/daemon/internal/runtime/shellprefix"
	"github.com/sjawhar/legion/daemon/internal/store"
	"github.com/sjawhar/legion/daemon/internal/stream"
	"github.com/sjawhar/legion/daemon/internal/supervise"
	"github.com/sjawhar/legion/daemon/internal/testenvoy"
	"github.com/sjawhar/legion/daemon/internal/testnats"
	"github.com/sjawhar/legion/daemon/internal/treelifecycle"
)

// The gateway a run's panes take their turns from when the run takes it (rigModelGateway): the
// base URL of an `anthropic-messages` endpoint (an issue pod's ANTHROPIC_BASE_URL when unset), the
// key as an Oh My Pi `!command` that prints it or as a file holding it, and the model id.
const (
	rigModelBaseEnv       = "LEGION_E2E_MODEL_BASE_URL"
	rigModelKeyCommandEnv = "LEGION_E2E_MODEL_KEY_COMMAND"
	rigModelKeyFileEnv    = "LEGION_E2E_MODEL_KEY_FILE"
	rigModelIDEnv         = "LEGION_E2E_MODEL"
	// rigModelDefault is the model a gateway run names none of: the one the package's other
	// gateway proof runs by default, the fleet's own (sessionsDefaultModel).
	rigModelDefault = sessionsDefaultModel
	// rigModelProvider is the provider name the run's models.yml gives the model, the stand-in's
	// or the gateway's.
	rigModelProvider = "rig-model"
	// rigSessionAge is the session bucket's age production's listener runs with: the
	// ENVOY_SESSION_MAX_AGE the deployment repository sets on it, which is also
	// session.BucketMaxAge at testenvoy.PinnedRevision. Whenever the pins move, read it again as
	// RIG.md's "The pins and how they move" says.
	rigSessionAge = 2 * time.Hour
)

// rigLeaveOutEnv names a part a run leaves out, which a negative control of a proof sets:
// rigLeaveOutListener starts no listener, and the empty value runs every part.
const (
	rigLeaveOutEnv      = "LEGION_E2E_RIG_LEAVE_OUT"
	rigLeaveOutListener = "listener"
)

// rigRunEnv is the mark of a run's processes (scripts/e2e/lib/process-tree.sh's run_marks), the
// run's scratch directory, which lib/live-rig.sh exports: the panes are told it (localRuntime's
// environment), and the listener and the nats-server carry it from this process, so the run's
// teardown names every process the run left (marked_processes).
const rigRunEnv = "LEGION_E2E_RUN"

// rigListenerClient bounds each read the rig makes of the listener itself, so a read of one that
// never answers, as the socket a run that leaves the listener out points at, ends as a read that
// got no answer.
var rigListenerClient = &http.Client{Timeout: 10 * time.Second}

// rigOptions are what a proof asks of its rig.
type rigOptions struct {
	// script is the proof's entry script under scripts/e2e, which a rig missing an input names.
	script string
	// model is the model the proof runs on (rigModelFor): rigModelStandin for a proof whose claims
	// must each do what it names, rigModelGateway for one that needs a real model's turns, and
	// rigModelEither for one that passes on either.
	model rigModel
	// dispatch starts a scratch Dispatch that publishes its events on the rig's NATS, which every
	// pane is told (DISPATCH_URL, DISPATCH_TOKEN_FILE). The daemon's own Dispatch stays the
	// stand-in unless the proof points it there before it boots (cfg.DispatchURL,
	// cfg.DispatchTokenFile).
	dispatch bool
}

// rig is one run of the rig.
type rig struct {
	liveAgentProof
	opts  rigOptions
	built *built
	relay *rigRelay
	nats  *rigNATS
	// listener is the running listener, and nil where the run left it out (rigLeaveOutEnv).
	listener *testenvoy.Listener
	// listenerURL and listenerToken are where the rig's own reads of the listener go and the bearer
	// they carry: the listener's, or, where the run left it out, the socket the front points at,
	// which never answers, and the token the rig gave the daemon.
	listenerURL, listenerToken string
	front                      *rigFront
	scratch                    *scratchDispatch
	standin                    *paneStandin
	// choice is the model the run takes (rigModelFor), and model the selector every pane's turns
	// go to.
	choice   rigModel
	model    string
	home     string
	profile  string
	evidence string
	// apiSocket is the daemon's API port, held from startRig until the test ends and handed to
	// each boot (heldSocketListen), so no other process takes the port while the daemon restarts.
	apiSocket *os.File
	// booted is when the latest boot began.
	booted time.Time
	// failedAt is the assertion the running step failed at (fails), which step prints.
	failedAt string
	// root is the top-level test, whose life the daemon's is: a daemon a step restarts must outlive
	// that step, which r.t is while it runs.
	root *testing.T
}

// startRig builds and starts everything but the daemon: the proof seeds what the daemon holds at
// its boot (seed) and then boots it (boot). It skips the test, naming the variable and the script
// that sets it, only where the run gives no Oh My Pi, no pinned listener or no grants: a driver run
// outside its script, as every live proof of this package skips. Every other input the script
// always gives fails the test, with the reason, when it cannot be used.
func startRig(t *testing.T, opts rigOptions) *rig {
	t.Helper()
	fixtureenv.Live(t)
	for _, name := range []string{liveOmpPathEnv, testenvoy.PinnedListenerEnv, rigGrantsEnv} {
		if os.Getenv(name) == "" {
			t.Skipf("%s is unset: %s, through scripts/e2e/lib/live-rig.sh, sets it, and this driver runs under that script alone", name, opts.script)
		}
	}
	omp := os.Getenv(liveOmpPathEnv)
	natsBinary := os.Getenv(rigNATSBinEnv)
	if natsBinary == "" {
		t.Fatalf("%s is unset, and scripts/e2e/lib/live-rig.sh names the nats-server it installed there beside %s", rigNATSBinEnv, rigGrantsEnv)
	}
	if _, err := exec.LookPath(natsBinary); err != nil {
		t.Fatalf("%s names %s, which is no executable: %v", rigNATSBinEnv, natsBinary, err)
	}
	leaveOut := os.Getenv(rigLeaveOutEnv)
	if leaveOut != "" && leaveOut != rigLeaveOutListener {
		t.Fatalf("%s is %q: it takes %q, which leaves the listener out, or the empty value, which runs every part", rigLeaveOutEnv, leaveOut, rigLeaveOutListener)
	}
	grants := readRigGrants(t, os.Getenv(rigGrantsEnv))
	listenerBinary := testenvoy.PinnedBinary(t)
	r := &rig{opts: opts, built: &built{}, root: t}
	r.evidence = t.TempDir()
	if daemonLog := os.Getenv(liveDaemonLogEnv); daemonLog != "" {
		r.evidence = filepath.Dir(daemonLog)
	}
	model := r.modelInputs(t)
	r.choice = model.choice

	r.nats = startRigNATS(t, natsBinary, grants, r.evidence)
	cfg := workflowConfig(t, r.nats.url)
	r.liveAgentProof = liveAgentProof{liveProof: liveProof{
		t: t, cfg: cfg, board: newLiveDispatch(t, cfg.Project), records: record.NewStore(), js: r.nats.js,
	}, omp: omp}
	r.cfg.DispatchURL = r.board.url
	r.cfg.NatsDaemonNkeySeedFile = r.nats.daemonSeedFile
	if leaveOut == rigLeaveOutListener {
		// A socket that listens and is never accepted on: the front's request to it is taken by
		// the kernel and never answered, so each call a pane or the daemon makes through the front
		// runs out its own deadline and reads as a listener it cannot reach. A refused dial would
		// instead be answered by the front itself, with a 502, which is an answer.
		held, err := testnats.ListenLoopback()
		if err != nil {
			t.Fatalf("hold a socket for the left-out listener: %v", err)
		}
		t.Cleanup(func() { _ = held.Close() })
		r.listenerURL = "http://" + held.Addr().String()
		r.listenerToken = "rig-left-out-listener-" + strings.ToLower(randomSuffix(t))
		r.cfg.EnvoyTokenFile = filepath.Join(t.TempDir(), "envoy-token")
		writeProofFile(t, r.cfg.EnvoyTokenFile, r.listenerToken)
	} else {
		r.listener = testenvoy.Start(t, listenerBinary, r.nats.url, testenvoy.Options{
			MachineID: grants.Machine, NATSSeedFile: r.nats.listenerSeedFile, SessionAge: rigSessionAge,
		})
		r.listenerURL, r.listenerToken = r.listener.BaseURL(), r.listener.Token()
		r.cfg.EnvoyTokenFile = r.listener.TokenFile(t)
	}
	r.front = newRigFront(t, r.listenerURL)
	r.cfg.EnvoyURL = r.front.url
	r.apiSocket = takeHeldSocket(t, net.JoinHostPort(r.cfg.Bind, strconv.Itoa(r.cfg.Port)))
	var err error
	if r.project, err = claim.ProjectToken(r.cfg.Project); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if r.st, err = store.Open(ctx, r.cfg.PostgresDSN); err != nil {
		t.Fatalf("open the store: %v", err)
	}
	t.Cleanup(r.st.Close)
	if _, err := r.st.Migrate(ctx); err != nil {
		t.Fatalf("migrate the store: %v", err)
	}
	root := proofCheckoutRoot(t)
	if opts.dispatch {
		// The driver runs from a temporary directory, so the checkout is named rather than found
		// from the working directory.
		r.scratch = startScratchDispatchOn(t, scratchDispatchOptions{natsURL: r.nats.dispatchURL, root: root})
	}

	work := t.TempDir()
	r.legion = buildProofLegion(t, root, work)
	r.home = filepath.Join(work, "omp-home")
	r.profile = "legion-rig-" + strings.ToLower(r.cfg.Project)
	installProofPlugins(t, root, work, r.home, r.profile, omp)
	r.writeProfile(model)
	// Every pane of the profile opens the profile's agent.db at its start, and two that make it at
	// once race on its tables ("table settings already exists"), so one of the first launches died
	// and was charged a launch failure. `omp config list` makes it, once, before any pane starts.
	initialise := exec.Command(omp, "config", "list")
	initialise.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + r.home, "OMP_PROFILE=" + r.profile, "LANG=C.UTF-8"}
	if out, err := initialise.CombinedOutput(); err != nil {
		t.Fatalf("initialise the profile %s's agent.db: %v\n%s", r.profile, err, out)
	}
	overlay := filepath.Join(work, "rig-model.yml")
	writeRoleOverlay(t, overlay, r.model)

	r.relay = newRigRelay(t)
	local := newLocalRuntime(t, r.cfg.StateDir, r.legion, omp, r.home, r.profile)
	local.daemonURL, local.envoyURL, local.natsURLs = r.cfg.DaemonURL, r.front.url, r.cfg.NatsURLs
	if r.scratch != nil {
		// Panes reach the rig's own Dispatch where the rig runs one, as a pod's roles reach the
		// deployment's (DISPATCH_URL, DISPATCH_TOKEN_FILE); the stand-in the daemon reads otherwise
		// serves the daemon's own reads alone.
		local.dispatchURL, local.dispatchTokenFile = r.scratch.base, filepath.Join(work, "dispatch-token")
		writeProofFile(t, local.dispatchTokenFile, r.scratch.token+"\n")
	}
	local.overlays = func(claim.Token) []string { return []string{overlay} }
	// Every secret of a spec is a file its pane is told, the daemon's Envoy token among them, which
	// the real listener asks for, and each claim keeps a state home of its own (the file header of
	// rig_runtime_live_test.go says why).
	local.secretFiles, local.stateHome = rigSecretFiles, rigRoleStateHome
	if run := os.Getenv(rigRunEnv); run != "" {
		local.environment = append(local.environment, rigRunEnv+"="+run)
	}
	r.rt = local
	r.relay.resolve = local.bootTokenOf
	r.daemon = newRecordingLog(r.log())

	if r.listener == nil {
		r.note("the listener is left out (%s=%s): the front and the rig's reads of the listener reach %s, a socket the rig holds and never accepts on",
			rigLeaveOutEnv, rigLeaveOutListener, r.listenerURL)
	} else {
		health := r.listenerHealth()
		r.note("the listener: %s (%s) at %s: %v, session_max_age %v, its NATS user holding core.ListenerHostPermissions(%s) of %s (%s)",
			testenvoy.PinnedRelease, testenvoy.PinnedRevision, r.listenerURL, health["status"], health["session_max_age"],
			grants.Machine, testenvoy.PinnedGrantsRelease, grants.Revision)
	}
	r.note("nats-server on %s, /connz on %s:%d, sessions admitted with no credential as members (core.SessionPermissions)",
		r.nats.url, r.nats.host, r.nats.monitorPort)
	r.note("every pane's turns go to %s (%s)", r.model, r.choice)
	return r
}

// modelInputs reads the model the run takes (rigModelFor) and, for the gateway, where it is and its
// key, and fails the test on a model the proof does not take and on a gateway run that names no
// base URL or no key.
func (r *rig) modelInputs(t *testing.T) rigModelInputs {
	t.Helper()
	choice, err := rigModelFor(r.opts.model, os.Getenv(rigModelEnv))
	if err != nil {
		t.Fatalf("the panes' model: %v; %s, through scripts/e2e/lib/live-rig.sh, names it", err, r.opts.script)
	}
	in := rigModelInputs{choice: choice}
	if choice == rigModelStandin {
		return in
	}
	in.base, in.command, in.file, in.id = os.Getenv(rigModelBaseEnv), os.Getenv(rigModelKeyCommandEnv), os.Getenv(rigModelKeyFileEnv), os.Getenv(rigModelIDEnv)
	if in.base == "" {
		in.base = os.Getenv("ANTHROPIC_BASE_URL")
	}
	if in.id == "" {
		in.id = rigModelDefault
	}
	if in.base == "" {
		t.Fatalf("the run takes the gateway and names no base URL: set %s, or ANTHROPIC_BASE_URL; %s says how", rigModelBaseEnv, r.opts.script)
	}
	if in.command == "" && in.file == "" {
		t.Fatalf("the run takes the gateway and names no key: set %s or %s; %s says how", rigModelKeyCommandEnv, rigModelKeyFileEnv, r.opts.script)
	}
	if in.command == "" {
		info, err := os.Stat(in.file)
		if err != nil {
			t.Fatalf("%s names %s, which cannot be read: %v", rigModelKeyFileEnv, in.file, err)
		}
		if !info.Mode().IsRegular() {
			t.Fatalf("%s names %s, which is no file", rigModelKeyFileEnv, in.file)
		}
	}
	return in
}

// rigModelInputs is the model a run takes and, for the gateway, the base URL it names, its key as a
// command or a file, and the model id.
type rigModelInputs struct {
	choice                  rigModel
	base, command, file, id string
}

// writeProfile writes the profile every pane runs: the one provider its turns go to and the
// settings a pane needs to run unattended. The stand-in's provider is a server of the run's own;
// the gateway's names its key as an Oh My Pi command, which Oh My Pi runs at each call, as
// scripts/e2e/lib/install-key-file-model-route.sh names its key: the key is written into no file
// of the run, and a key file the operator's volume refreshes is read afresh.
func (r *rig) writeProfile(in rigModelInputs) {
	t := r.t
	t.Helper()
	agent := filepath.Join(r.home, ".omp", "profiles", r.profile, "agent")
	if err := os.MkdirAll(agent, 0o700); err != nil {
		t.Fatalf("make the profile's agent directory %s: %v", agent, err)
	}
	var provider string
	switch in.choice {
	case rigModelStandin:
		r.standin = newPaneStandin(t, rigModelProvider)
		r.model = standinModel(rigModelProvider)
		provider = fmt.Sprintf("  %s:\n    baseUrl: %s\n    api: anthropic-messages\n    apiKey: a-literal-key-no-endpoint-checks\n"+
			"    models:\n      - id: %s\n        name: %s\n        input: [text]\n        contextWindow: 200000\n        maxTokens: 8192\n",
			rigModelProvider, r.standin.url, rigModelProvider+standinModelID, rigModelProvider)
	default:
		key := "!cat " + shellprefix.Word(in.file)
		if in.command != "" {
			key = "!" + strings.TrimPrefix(in.command, "!")
		}
		r.model = rigModelProvider + "/" + in.id
		// The gateway passes Anthropic's signatures through and signs nothing itself, so earlier
		// thinking goes as text, as an issue pod's own gateway provider sets it.
		provider = fmt.Sprintf("  %s:\n    baseUrl: %s\n    auth: apiKey\n    api: anthropic-messages\n    apiKey: %s\n"+
			"    compat:\n      replayUnsignedThinking: false\n"+
			"    models:\n      - {id: %s, name: %s, reasoning: true, input: [text], contextWindow: 1000000, maxTokens: 128000}\n",
			rigModelProvider, in.base, strconv.Quote(key), in.id, in.id)
	}
	writeProofFile(t, filepath.Join(agent, "models.yml"),
		"# Written by packages/daemon/internal/daemon/rig_live_test.go.\nproviders:\n"+provider)
	writeProofFile(t, filepath.Join(agent, "config.yml"),
		"# Written by packages/daemon/internal/daemon/rig_live_test.go.\nenabledModels:\n  - "+r.model+"\n"+
			// A fresh profile opens Oh My Pi's setup wizard, and a pane waiting on it never starts.
			"startup:\n  setupWizard: false\n")
}

// listenerHealth is the listener's /healthz, read directly, and nil where the run left the
// listener out.
func (r *rig) listenerHealth() map[string]any {
	r.t.Helper()
	if r.listener == nil {
		return nil
	}
	response, err := rigListenerClient.Get(r.listenerURL + "/healthz")
	if err != nil {
		r.t.Fatalf("read the listener's /healthz: %v", err)
	}
	defer response.Body.Close()
	var health map[string]any
	if err := json.NewDecoder(response.Body).Decode(&health); err != nil {
		r.t.Fatalf("decode the listener's /healthz: %v", err)
	}
	return health
}

// ---- what the daemon holds at its boot ----------------------------------------------------------

// rigSeed is one issue a proof seeds, with the worker of its phase mid-launch and the task that
// phase's start left pending on its claim: the state admission's repair of a slotted worker
// passes over (provider_error_retry_live_test.go's seed says why).
type rigSeed struct {
	issue string
	phase phase.Phase
	role  claim.Role
	task  string
}

// seed records issues as the daemon holds them at its boot, before it boots: each a root handed to
// Legion in its phase, holding its tree's admission slot with its lifecycle open, its worker's
// claim mid-launch, which the boot launches again, and the task that phase's start left pending on
// the claim.
func (r *rig) seed(seeds ...rigSeed) {
	t := r.t
	t.Helper()
	ctx := context.Background()
	keys := make([]string, 0, len(seeds))
	for _, s := range seeds {
		r.board.show(s.issue, "in_progress")
		keys = append(keys, s.issue)
	}
	if err := store.Transact(ctx, r.st.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		for _, s := range seeds {
			if err := r.records.PutIssue(ctx, tx, record.Issue{
				Key: s.issue, Repo: liveRepo, DefaultBranch: "main", GitHubRepo: liveRepo, Tree: s.issue,
				Project: r.cfg.Project, Title: "the rig's issue " + s.issue, Phase: s.phase, Generation: 1, Status: "in_progress",
				DispatchStatus: "in_progress", Rank: "U", LastDispatchSeq: 1, HandedOver: true,
			}); err != nil {
				return err
			}
		}
		return r.admit(ctx, tx, keys...)
	}); err != nil {
		t.Fatalf("seed the issues: %v", err)
	}
	for _, s := range seeds {
		if _, err := r.st.OpenTreeLifecycle(ctx, r.project, s.issue, treelifecycle.AuthorityWorkflow); err != nil {
			t.Fatalf("open the lifecycle of %s: %v", s.issue, err)
		}
		token := r.token(s.issue, s.role)
		if _, err := r.st.AdmitClaim(ctx, supervise.Claim{
			Token: token, Project: r.project, Tree: s.issue, Issue: s.issue, Role: s.role,
			Generation: 1, State: supervise.StateLaunching,
			BootTokenHash: supervise.HashBootToken("interrupted-" + randomSuffix(t)), ServingGeneration: 1,
		}); err != nil {
			t.Fatalf("record the unfinished launch of %s: %v", token, err)
		}
		// Unconfirmed and unread: the launch this seed interrupts never put the task in front of an
		// agent, so the relaunched pane is sent it once it reports ready.
		if err := r.st.PutDelivery(ctx, token, supervise.Delivery{
			ID: "seeded-start-" + randomSuffix(t), Task: s.task, Generation: 1, Phase: s.phase, QueuedAt: time.Now(),
		}); err != nil {
			t.Fatalf("record the task %s's start left pending: %v", token, err)
		}
		writePrompt(t, r.cfg, token)
		r.note("seeded %s (%s, %s), its claim %s mid-launch with its start's task pending", s.issue, s.phase, s.role, token)
	}
}

// token is the claim token of role on key, as the daemon spells it.
func (r *rig) token(key string, role claim.Role) claim.Token {
	r.t.Helper()
	token, err := claim.NewToken(r.project, key, role)
	if err != nil {
		r.t.Fatal(err)
	}
	return token
}

// ---- the daemon ---------------------------------------------------------------------------------

// boot starts the daemon over the rig, on the API port every pane was told. The daemon is the
// top-level test's, so one a step restarts runs on into the next step. A boot that fails, a daemon
// that exits before it serves or does not answer /healthz, fails the running test (r.t) rather than
// the top-level one (startDaemonLoggingFor), at the assertion daemon-boot, and the daemon's reads
// fail that test too: in a step, that step alone.
func (r *rig) boot() {
	r.t.Helper()
	r.booted = time.Now()
	r.failedAt = "daemon-boot"
	r.d = startDaemonLoggingFor(r.root, r.t, r.cfg, r.overrides(), slog.New(r.daemon))
	r.failedAt = ""
	r.d.t = r.t
}

// restartDaemon stops the daemon and starts it again on the same API port, whose socket the rig
// holds throughout (apiSocket); the runtime, its panes and the relay stay, as a daemon restart
// leaves a pod's processes, and each shim's redial reaches the new daemon's worker stream through
// the relay, which the boot hands the stream's new address (overrides). The new daemon's reads
// fail the running step, as the old one's did (step), and so does a new daemon that does not come
// up (boot): the step prints its FAIL line and the next step runs. It answers when the old daemon
// stopped and when the new one answered /healthz.
func (r *rig) restartDaemon() (stopped, serving time.Time) {
	r.t.Helper()
	r.d.stop()
	stopped = time.Now()
	r.boot()
	return stopped, time.Now()
}

// overrides is the daemon the rig boots: the local runtime's own wiring (daemonOverrides) over the
// rig's runtime, whose factory also records what the daemon handed it (built), points every shim's
// worker-shim command at the relay (localRuntime.stream, which agentCommand reads) and hands the
// daemon's own stream address to the relay; the API listener on the socket the rig holds; and the
// workflow's App tokens stood in for.
func (r *rig) overrides() overrides {
	o := r.rt.daemonOverrides(r.rt)
	build := o.runtime
	o.runtime = func(ctx context.Context, listener *stream.Listener, address string, apps appauth.Source,
		repository func(context.Context, string) (ghrepo.Repository, string, error), st *store.Store, cached func() []ghrepo.Repository) (runtime.Runtime, error) {
		rt, err := build(ctx, listener, address, apps, repository, st, cached)
		if err != nil {
			return nil, err
		}
		r.built.mu.Lock()
		r.built.conns, r.built.address = listener, address
		r.built.mu.Unlock()
		r.rt.stream = r.relay.address
		r.relay.setUpstream(address)
		return rt, nil
	}
	o.listen = heldSocketListen(r.apiSocket, r.cfg.Port)
	o.workflowTokens = &workflowTokenRecorder{}
	return o
}

// conn is the daemon's own connection to token's shim, as its worker stream holds it now.
func (r *rig) conn(token claim.Token) (runtime.Conn, bool) {
	r.built.mu.Lock()
	conns := r.built.conns
	r.built.mu.Unlock()
	if conns == nil {
		return nil, false
	}
	return conns.Conn(token)
}

// ---- what the listener holds --------------------------------------------------------------------

// rigSessionRow is one row of the listener's session list (GET /v1/sessions,
// listenerwire.SessionInfo at testenvoy.PinnedRevision): the session, the state its last
// registration puts it in, that registration in Unix milliseconds, and the row as the listener
// wrote it.
type rigSessionRow struct {
	SessionID string `json:"session_id"`
	State     string `json:"state"`
	LastSeen  int64  `json:"last_seen"`
	raw       json.RawMessage
}

// sessionRow is session's row of the listener's own session list, the sessions that stopped
// answering listed too (include=unresponsive), with found false where the list holds no row for
// it, and the error of a list the listener did not answer.
func (r *rig) sessionRow(session string) (rigSessionRow, bool, error) {
	req, err := http.NewRequest(http.MethodGet, r.listenerURL+"/v1/sessions?include=unresponsive", nil)
	if err != nil {
		return rigSessionRow{}, false, err
	}
	req.Header.Set("Authorization", "Bearer "+r.listenerToken)
	response, err := rigListenerClient.Do(req)
	if err != nil {
		return rigSessionRow{}, false, fmt.Errorf("read the listener's session list: %w", err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		return rigSessionRow{}, false, fmt.Errorf("read the listener's session list: %w", err)
	}
	if response.StatusCode != http.StatusOK {
		return rigSessionRow{}, false, fmt.Errorf("the listener's session list answered %s: %s", response.Status, body)
	}
	var rows []json.RawMessage
	if err := json.Unmarshal(body, &rows); err != nil {
		return rigSessionRow{}, false, fmt.Errorf("decode the listener's session list %s: %w", body, err)
	}
	for _, raw := range rows {
		var row rigSessionRow
		if err := json.Unmarshal(raw, &row); err != nil {
			return rigSessionRow{}, false, fmt.Errorf("decode a row of the listener's session list %s: %w", raw, err)
		}
		if row.SessionID == session {
			row.raw = raw
			return row, true, nil
		}
	}
	return rigSessionRow{}, false, nil
}

// lastSeen is the session's last registration as the listener's own list reads it, 0 when the
// list has no row for it.
func (r *rig) lastSeen(session string) int64 {
	r.t.Helper()
	row, _, err := r.sessionRow(session)
	if err != nil {
		r.t.Fatal(err)
	}
	return row.LastSeen
}

// roleHolder is the session the listener names as the holder of token's role, and that holder's
// state (GET /v1/roles/<token>, read as the daemon reads it: notify.HTTPPublisher.RoleHolder).
func (r *rig) roleHolder(token claim.Token) (holder, state string, err error) {
	return notify.New(r.listenerURL, r.listenerToken).RoleHolder(context.Background(), string(token))
}

// storedFor is every message the listener's stream holds for session, on either form of its agent
// subject (notifications.agent.<session>, which the pinned listener stores a role's message for
// its holder on, and notifications.agent.<project or _>.<session>, agentSubjectDelivery in its
// cmd/listener/delivery.go), oldest first.
func (r *rig) storedFor(session string) []storedMessage {
	stored := r.nats.storedOn("notifications.agent." + session)
	stored = append(stored, r.nats.storedOn("notifications.agent.*."+session)...)
	slices.SortFunc(stored, func(a, b storedMessage) int { return cmp.Compare(a.seq, b.seq) })
	return stored
}

// ---- what the daemon told -----------------------------------------------------------------------

// roleNotices is every notice of kind the listener stored for the live holder of token's role
// (noticesFor). The daemon publishes a role's notice to notifications.role.<token>
// (notify.RoleTopicPrefix), and the listener stores it on its holder's own agent subject
// (storedFor). It fails the running step where the listener names no live holder of the role, so
// no check reads an absence from a role that nobody held.
func (r *rig) roleNotices(token claim.Token, kind string) []rigNotice {
	r.t.Helper()
	holder, state, err := r.roleHolder(token)
	if err != nil || holder == "" || state != notify.StateLive {
		r.fails("role-holder", "the listener names no live holder of %s (holder %q, state %q, %v), so nothing it stored for the role can be read",
			token, holder, state, err)
	}
	return r.noticesFor(holder, kind)
}

// noticesFor is every notice of kind the listener stored for session (storedFor), oldest first,
// with the moment and the sequence the stream stored each at.
func (r *rig) noticesFor(session, kind string) []rigNotice {
	var notices []rigNotice
	for _, stored := range r.storedFor(session) {
		notice, ok := noticeIn(stored.data)
		if !ok || notice.kind != kind {
			continue
		}
		notice.at, notice.seq, notice.data = stored.at, stored.seq, stored.data
		notices = append(notices, notice)
	}
	return notices
}

// heldClaim is token as the operator's claim listing shows it now, and false while the daemon holds
// no claim of it: the controller's claim is the daemon's own, made at its keeper's first launch.
func (r *rig) heldClaim(token claim.Token) (api.OperatorClaim, bool) {
	for _, held := range r.d.claims() {
		if held.Token == token {
			return held, true
		}
	}
	return api.OperatorClaim{}, false
}

// ---- what the run left running ------------------------------------------------------------------

// markedProcesses is what the run's teardown reads, marked_processes over the run's mark: each
// process of the run still alive, by its pid, with its start time, the clock ticks /proc/<pid>/stat
// gives (process-tree.sh's proc_start, as startTicks reads it). It is run through bash from this
// driver with the driver's own environment, so it fails the step where the driver runs outside the
// script, which marks the run.
func (r *rig) markedProcesses() map[int]uint64 {
	r.t.Helper()
	run := os.Getenv(rigRunEnv)
	if run == "" {
		r.fails("run-mark", "%s is unset, so the run's processes carry no mark: scripts/e2e/lib/live-rig.sh sets it, and this driver runs under it", rigRunEnv)
	}
	library := filepath.Join(proofCheckoutRoot(r.t), "scripts", "e2e", "lib", "process-tree.sh")
	read := exec.Command("bash", "-c", `. "$1" && marked_processes "$LEGION_E2E_RUN"`, "marked-processes", library)
	var stderr strings.Builder
	read.Stderr = &stderr
	out, err := read.Output()
	if err != nil {
		r.fails("marked-processes", "marked_processes %s: %v\n%s", run, err, stderr.String())
	}
	marked := map[int]uint64{}
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 2 {
			continue
		}
		pid, pidErr := strconv.Atoi(fields[0])
		start, startErr := strconv.ParseUint(fields[1], 10, 64)
		if pidErr != nil || startErr != nil {
			r.fails("marked-processes", "marked_processes printed %q, which is no `PID START`", line)
		}
		marked[pid] = start
	}
	return marked
}

// ---- how a step runs and fails ------------------------------------------------------------------

// step runs one step as a subtest of its own, between its `== name` and `ok name (<s>s)` lines,
// with the rig's reads failing that subtest rather than the whole run: the step's test is every
// handle's a step reads through (the rig's own, the runtime's, the daemon's and the nats-server's),
// since a FailNow of the top-level test from inside a subtest ends the whole run. A step that fails
// prints `FAIL name at <assertion> (<s>s)`, naming the assertion it failed at (fails), which a
// script's negative control reads back; the next step runs.
func (r *rig) step(name string, body func()) {
	parent := r.t
	parent.Run(name, func(t *testing.T) {
		r.t, r.failedAt = t, ""
		r.rt.t, r.d.t, r.nats.t = t, t, t
		started := time.Now()
		defer func() {
			r.t = parent
			r.rt.t, r.d.t, r.nats.t = parent, parent, parent
			if t.Failed() {
				at := r.failedAt
				if at == "" {
					at = "none of its named assertions (a wait or a read of its own)"
				}
				fmt.Printf("FAIL %s at %s (%ds)\n", name, at, int(time.Since(started).Seconds()))
			}
		}()
		fmt.Printf("== %s\n", name)
		body()
		fmt.Printf("ok %s (%ds)\n", name, int(time.Since(started).Seconds()))
	})
}

// fails ends the running step at its named assertion.
func (r *rig) fails(assertion, format string, args ...any) {
	r.t.Helper()
	r.failedAt = assertion
	r.t.Fatalf(assertion+": "+format, args...)
}

// clockAt is a moment as the run's records print it.
func clockAt(at time.Time) string {
	if at.IsZero() {
		return "never"
	}
	return at.UTC().Format("15:04:05.000Z")
}
