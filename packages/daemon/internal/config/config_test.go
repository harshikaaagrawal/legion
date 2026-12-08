package config

import (
	"bytes"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/envoy/testexec"
	"github.com/sjawhar/legion/daemon/internal/capabilities"
	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/ghconfig"
	"github.com/sjawhar/legion/daemon/internal/ghrepo"
	"github.com/sjawhar/legion/daemon/internal/record"
)

// The smallest file that loads: the three Stage 1 keys and the Stage 3 workflow keys with no
// environment fallback.
const minimalFile = `project: DEMO
state_dir: /var/lib/legion
postgres_dsn: postgres://legion@127.0.0.1:5432/legion
dispatch_url: http://127.0.0.1:8080
dispatch_token_file: /var/run/legion/DISPATCH_TOKEN
projects:
  DEMO: {}
gates:
  design: root-issues
github_apps:
  implement:
    app_id: "1"
    private_key: implement-test-key
  review:
    app_id: "2"
    private_key: review-test-key
nats_urls: [nats://127.0.0.1:4222]
`

// The five `gates.design` shapes the configuration check drives `legion config check`
// against: a list, the empty list, no `gates` key at all, a word the key does not take, and a
// list naming one step twice. Each is a whole legion.yaml but for the one thing it tests, so the
// check reads the OK line or the refusal and nothing else can be what failed. Their paths are
// relative, which the loader resolves against the file: the check writes the two bearer files
// beside the file it writes, wherever it writes it.
const gatesListFile = `project: DEMO
state_dir: ./state
postgres_dsn: postgres://legion@127.0.0.1:5432/legion
dispatch_url: http://127.0.0.1:8080
dispatch_token_file: ./dispatch-token
operator_token_file: ./operator-token
projects:
  DEMO: {}
github_apps:
  implement:
    app_id: "1"
    private_key: implement-test-key
  review:
    app_id: "2"
    private_key: review-test-key
nats_urls: [nats://127.0.0.1:4222]
gates:
  design: [criteria, spec]
`

const gatesEmptyListFile = `project: DEMO
state_dir: ./state
postgres_dsn: postgres://legion@127.0.0.1:5432/legion
dispatch_url: http://127.0.0.1:8080
dispatch_token_file: ./dispatch-token
operator_token_file: ./operator-token
projects:
  DEMO: {}
github_apps:
  implement:
    app_id: "1"
    private_key: implement-test-key
  review:
    app_id: "2"
    private_key: review-test-key
nats_urls: [nats://127.0.0.1:4222]
gates:
  design: []
`

const gatesAbsentFile = `project: DEMO
state_dir: ./state
postgres_dsn: postgres://legion@127.0.0.1:5432/legion
dispatch_url: http://127.0.0.1:8080
dispatch_token_file: ./dispatch-token
operator_token_file: ./operator-token
projects:
  DEMO: {}
github_apps:
  implement:
    app_id: "1"
    private_key: implement-test-key
  review:
    app_id: "2"
    private_key: review-test-key
nats_urls: [nats://127.0.0.1:4222]
`

const gatesUnknownWordFile = `project: DEMO
state_dir: ./state
postgres_dsn: postgres://legion@127.0.0.1:5432/legion
dispatch_url: http://127.0.0.1:8080
dispatch_token_file: ./dispatch-token
operator_token_file: ./operator-token
projects:
  DEMO: {}
github_apps:
  implement:
    app_id: "1"
    private_key: implement-test-key
  review:
    app_id: "2"
    private_key: review-test-key
nats_urls: [nats://127.0.0.1:4222]
gates:
  design: sometimes
`

const gatesRepeatedStepFile = `project: DEMO
state_dir: ./state
postgres_dsn: postgres://legion@127.0.0.1:5432/legion
dispatch_url: http://127.0.0.1:8080
dispatch_token_file: ./dispatch-token
operator_token_file: ./operator-token
projects:
  DEMO: {}
github_apps:
  implement:
    app_id: "1"
    private_key: implement-test-key
  review:
    app_id: "2"
    private_key: review-test-key
nats_urls: [nats://127.0.0.1:4222]
gates:
  design: [spec, criteria, spec]
`

// The refusals of the replaced keys, of app_logins, and of gates.merge, quoted here so a change to
// any of them fails a test.
const (
	wantDispatchMcpURLMessage  = "dispatch_mcp_url was replaced by dispatch_url (the service base URL, no /mcp)"
	wantDispatchProjectMessage = "dispatch_project was replaced by projects"
	wantBoardProjectIDsMessage = "board_project_ids was replaced by projects"
	wantReposMessage           = "repos was replaced by projects"
	wantWorkerBudgetMessage    = "worker_budget was replaced by worker_cap"
	wantAppLoginsMessage       = "app_logins is not a Legion setting: human approval of a pull request is the repository's own branch protection or CODEOWNERS rule, which Legion never reads or writes"
	wantGatesMergeMessage      = "gates.merge is not a Legion setting: human approval of a pull request is the repository's own branch protection or CODEOWNERS rule, which Legion never reads or writes"
)

func writeConfigFile(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "legion.yaml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write config file: %v", err)
	}
	return path
}

// withNATSPassword is a nats_urls line holding before and then a URL at host whose user legion has
// password, a made-up value, built here so that no source line holds a URL with a password.
func withNATSPassword(password, host string, before ...string) string {
	last := "nats://legion:" + password + "@" + host
	quoted := make([]string, 0, len(before)+1)
	for _, entry := range append(before, last) {
		quoted = append(quoted, fmt.Sprintf("%q", entry))
	}
	return "nats_urls: [" + strings.Join(quoted, ", ") + "]\n"
}

func noEnv(string) string { return "" }

func envMap(pairs map[string]string) func(string) string {
	return func(name string) string { return pairs[name] }
}

// `state_dir` is resolved against the file that set it, as the shipped loader resolves it
// (loadConfigFromFile, config.ts). Taking the string as read would make the daemon's state
// directory depend on the cwd `legion start` was launched from, and a `legion stop` from elsewhere
// would look somewhere else.
func TestRelativeStateDirResolvesAgainstTheConfigsDirectory(t *testing.T) {
	path := writeConfigFile(t, strings.Replace(minimalFile, "state_dir: /var/lib/legion", "state_dir: state", 1))

	cfg, err := Load(path, noEnv)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if want := filepath.Join(filepath.Dir(path), "state"); cfg.StateDir != want {
		t.Fatalf("StateDir = %q, want %q", cfg.StateDir, want)
	}
}

func TestAbsoluteStateDirIsTakenAsItIs(t *testing.T) {
	cfg, err := Load(writeConfigFile(t, minimalFile), noEnv)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.StateDir != "/var/lib/legion" {
		t.Fatalf("StateDir = %q, want /var/lib/legion", cfg.StateDir)
	}
}

// defaultsFor is the Config minimalFile resolves to on port: every key it leaves out at its default,
// on the loopback bind and the tmux runtime, with the API on port, the worker stream on `port + 1`
// and a loopback daemon URL — except omp_invocation, which has none: the OMP fork pin's one home
// is the repository's .omp-pin.
func defaultsFor(port int) Config {
	return Config{
		Project:                                 "DEMO",
		Port:                                    port,
		Bind:                                    "127.0.0.1",
		PostgresDSN:                             "postgres://legion@127.0.0.1:5432/legion",
		StateDir:                                "/var/lib/legion",
		Runtime:                                 Runtime{Name: "tmux"},
		AdmissionCap:                            4,
		DaemonURL:                               fmt.Sprintf("http://127.0.0.1:%d", port),
		OmpInvocation:                           "",
		WorkerStreamPort:                        port + 1,
		WorkerBootTimeout:                       120 * time.Second,
		WorkerBootRegistrationDeadlineIntervals: 3,
		WorkerRPCTimeout:                        5 * time.Second,
		WorkerStopTimeout:                       10 * time.Second,
		TreeStopTimeout:                         60 * time.Second,
		SlowCommandTimeout:                      300 * time.Second,
		ProbeInterval:                           30 * time.Second,
		ControllerWakeInterval:                  time.Hour,
		LaunchFailureLimit:                      3,
		PromptFailureLimit:                      3,
		PromptRetireLimit:                       2,
		WorkerWakesPerMinute:                    8,
		WorkerWakeBurst:                         1,
		GitHubGraphQLShare:                      0.5,
		GitHubSessionRESTBudget:                 ghconfig.DefaultSessionRESTBudget,
		EnvoyURL:                                "http://127.0.0.1:9020",
		NatsURLs:                                []string{"nats://127.0.0.1:4222"},
		DispatchURL:                             "http://127.0.0.1:8080",
		DispatchTokenFile:                       "/var/run/legion/DISPATCH_TOKEN",
		Projects:                                map[string]Project{"DEMO": {ProductionCheck: claim.RoleTester}},
		Gates:                                   Gates{Design: DesignGateRootIssues.Steps()},
		GitHubApps: GitHubApps{
			Implement: GitHubApp{AppID: "1", PrivateKey: "implement-test-key", Installations: map[string]string{}},
			Review:    GitHubApp{AppID: "2", PrivateKey: "review-test-key", Installations: map[string]string{}},
		},
		Linger:               72 * time.Hour,
		ProductionCheckBound: 336 * time.Hour,
		PodUpdateGrace:       30 * time.Minute,
		StalledTreeNotice:    6 * time.Hour,
		WorkerSilence:        30 * time.Minute,
		WorkerBackground:     4 * time.Hour,
		ReviewRoundCap:       3,
		ControllerLaunch:     ControllerLaunchOperator,
		// The controller replacement bounds a file that names neither key runs on
		// (dispatch://INFRA-2045 R2 and R3).
		ControllerTurnBound:     90 * time.Minute,
		ControllerSessionMaxAge: 72 * time.Hour,
		Hooks:                   DefaultHooks(),
		// The worker stall-watch numbers this daemon's own environment sets, which noEnv sets
		// none of: the plugin's own defaults, which the backstop's floor is computed from.
		StallLimits: StallLimits{CallGrace: StallCallGrace, Step: StallStep},
	}
}

func TestLoadMinimalFileAppliesDefaults(t *testing.T) {
	cfg, err := Load(writeConfigFile(t, minimalFile), noEnv)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if want := defaultsFor(13370); !reflect.DeepEqual(cfg, want) {
		t.Errorf("Load = %+v, want %+v", cfg, want)
	}
}

// Stage 2 command paths only need the local daemon record. They keep loading until Task 3.12
// wires the workflow's App and Dispatch clients, which is the first operation that needs them.
func TestLoadAllowsStage2ConfigWithoutWorkflowKeys(t *testing.T) {
	_, err := Load(writeConfigFile(t, "project: DEMO\nstate_dir: /var/lib/legion\npostgres_dsn: postgres://legion@127.0.0.1:5432/legion\n"), noEnv)

	if err != nil {
		t.Fatalf("Load: %v", err)
	}
}

// A `project` the contract takes for no Dispatch project key is refused when the settings load,
// naming the key: eleven capitals, one past the ten the contract's PROJECT_KEY_PATTERN takes
// (claim.ProjectKeyPattern), and a key in lower case. The value is named only where it has a key's
// shape, as the lower-case key has and the capitals have not. The refusal is the loader's, so it
// comes before the boot opens or migrates its store or mints any credential: the file's
// postgres_dsn points at a port nothing serves and its implement App's key is read by a command
// that leaves a mark when it runs, and the load answers with the key's refusal and leaves no mark.
func TestLoadRefusesAProjectKeyTheContractRefusesBeforeTheStoreOrAnyCredential(t *testing.T) {
	for key, named := range map[string]string{"INFRASTRUCT": "project", "demo": `project "demo"`} {
		t.Run(key, func(t *testing.T) {
			mark := filepath.Join(t.TempDir(), "minted")
			body := strings.Replace(minimalFile, "project: DEMO\n", "project: "+key+"\n", 1)
			body = strings.Replace(body, "postgres://legion@127.0.0.1:5432/legion", "postgres://legion@127.0.0.1:1/legion?connect_timeout=1", 1)
			body = strings.Replace(body, "private_key: implement-test-key", fmt.Sprintf("private_key_command: %q", "touch "+mark+"; printf implement-test-key"), 1)
			if body == minimalFile || !strings.Contains(body, "project: "+key+"\n") || !strings.Contains(body, "127.0.0.1:1/") || !strings.Contains(body, mark) {
				t.Fatalf("the file is not the one this test means: %s", body)
			}

			_, err := Load(writeConfigFile(t, body), noEnv)

			want := named + " is no Dispatch project key: it must match ^[A-Z][A-Z0-9]{1,9}$, a capital letter and then one to nine capital letters or digits"
			if err == nil || err.Error() != want {
				t.Fatalf("Load = %v, want %q", err, want)
			}
			if _, err := os.Stat(mark); !os.IsNotExist(err) {
				t.Fatalf("the App key command ran before the key was refused (stat %s: %v)", mark, err)
			}
		})
	}
	// The same file with a key the contract takes loads, its App key command run, so the mark is
	// what tells a refusal that came first from one that came after the command.
	mark := filepath.Join(t.TempDir(), "minted")
	body := strings.Replace(minimalFile, "private_key: implement-test-key", fmt.Sprintf("private_key_command: %q", "touch "+mark+"; printf implement-test-key"), 1)
	if _, err := Load(writeConfigFile(t, body), noEnv); err != nil {
		t.Fatalf("Load of DEMO = %v, want it loaded", err)
	}
	if _, err := os.Stat(mark); err != nil {
		t.Fatalf("the App key command left no mark on a load that ran it: %v", err)
	}
}

// Every key Stage 2 models, set to a value other than its default, lands in Config as written —
// a relative path resolved against the file's directory, as the shipped loader resolves
// `instructions`, `envoy_token_file`, `nats_nkey_seed_file`, and `operator_token_file`
// (loadConfigFromFile, config.ts).
func TestLoadReadsEveryStage2Key(t *testing.T) {
	path := writeConfigFile(t, minimalFile+`port: 14000
daemon_url: http://127.0.0.1:14000/
omp_invocation: mise x github:acme/omp@1 -- omp
omp_launch_prefix: [env, OMP_PROFILE=legion, --, env, OMP_PROFILE=legion, --]
provider_keys: {GEMINI_API_KEY: GEMINI_API_KEY_TESTS, ANTHROPIC_API_KEY: ANTHROPIC_API_KEY}
instructions: rules/instructions.md
worker_stream_port: 14100
worker_boot_timeout_seconds: 90
worker_boot_registration_deadline_intervals: 4
worker_rpc_timeout_seconds: 7
worker_stop_timeout_seconds: 11
tree_stop_timeout_seconds: 61
slow_command_timeout_seconds: 301
probe_interval_seconds: 15
controller_wake_interval_seconds: 900
launch_failure_limit: 5
prompt_failure_limit: 6
prompt_retire_limit: 7
worker_wakes_per_minute: 12
worker_wake_burst: 3
github_session_rest_budget: 731
operator_token_file: tokens/OPERATOR_TOKEN
envoy_url: http://127.0.0.1:19020
nats_urls: [nats://127.0.0.1:4222, nats://127.0.0.1:4223, nats://127.0.0.1:4222]
envoy_token_file: /run/legion/ENVOY_TOKEN
nats_nkey_seed_file: secrets/legion-pane.nk
`)
	dir := filepath.Dir(path)

	cfg, err := Load(path, noEnv)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	want := defaultsFor(14000)
	want.DaemonURL = "http://127.0.0.1:14000"
	want.OmpInvocation = "mise x github:acme/omp@1 -- omp"
	want.OmpLaunchPrefix = []string{"env", "OMP_PROFILE=legion", "--", "env", "OMP_PROFILE=legion", "--"}
	// In file order: the variable OMP reads, and the secretsd key that holds it.
	want.ProviderKeys = []ProviderKey{
		{Env: "GEMINI_API_KEY", Secret: "GEMINI_API_KEY_TESTS"},
		{Env: "ANTHROPIC_API_KEY", Secret: "ANTHROPIC_API_KEY"},
	}
	want.InstructionsPath = filepath.Join(dir, "rules/instructions.md")
	want.WorkerStreamPort = 14100
	want.WorkerBootTimeout = 90 * time.Second
	want.WorkerBootRegistrationDeadlineIntervals = 4
	want.WorkerRPCTimeout = 7 * time.Second
	want.WorkerStopTimeout = 11 * time.Second
	want.TreeStopTimeout = 61 * time.Second
	want.SlowCommandTimeout = 301 * time.Second
	want.ProbeInterval = 15 * time.Second
	want.ControllerWakeInterval = 15 * time.Minute
	want.LaunchFailureLimit = 5
	want.PromptFailureLimit = 6
	want.PromptRetireLimit = 7
	want.WorkerWakesPerMinute = 12
	want.WorkerWakeBurst = 3
	want.GitHubSessionRESTBudget = 731
	want.OperatorTokenFile = filepath.Join(dir, "tokens/OPERATOR_TOKEN")
	want.EnvoyURL = "http://127.0.0.1:19020"
	// A set, as the shipped `readStringArray` makes it (config.ts): the repeat is dropped, first
	// occurrence kept. The launch prefix is argv and keeps its repeats (readArgv, config.ts).
	want.NatsURLs = []string{"nats://127.0.0.1:4222", "nats://127.0.0.1:4223"}
	want.EnvoyTokenFile = "/run/legion/ENVOY_TOKEN"
	want.NatsNkeySeedFile = filepath.Join(dir, "secrets/legion-pane.nk")
	if !reflect.DeepEqual(cfg, want) {
		t.Errorf("Load =\n%+v\nwant\n%+v", cfg, want)
	}
}

// Stage 3's keys are settled here so later workflow tasks receive one fully validated daemon
// configuration rather than parsing their own YAML fragments.
func TestLoadReadsEveryStage3Key(t *testing.T) {
	path := writeConfigFile(t, strings.ReplaceAll(minimalFile, "dispatch_url: http://127.0.0.1:8080\n"+
		"dispatch_token_file: /var/run/legion/DISPATCH_TOKEN\n"+
		"projects:\n  DEMO: {}\n"+
		"gates:\n  design: root-issues\n"+
		"github_apps:\n  implement:\n    app_id: \"1\"\n    private_key: implement-test-key\n"+
		"  review:\n    app_id: \"2\"\n    private_key: review-test-key\n", `dispatch_url: https://dispatch.example
dispatch_token_file: tokens/DISPATCH_TOKEN
projects:
  DEMO: {}
  OTHER: {}
  EMPTY: {}
gates:
  design: off
github_apps:
  implement:
    app_id: "11"
    private_key: implement-key
    installations: { sjawhar: "101" }
  review:
    app_id: "22"
    private_key: review-key
linger_hours: 96
production_check_hours: 48
review_round_cap: 5
worker_silence_minutes: 45
hooks:
  - name: back-to-implementing
    on: work_back
    moves: [reviewing-implementing]
    every: 2
    roles: [implementer, reviewer]
    prompt: Read the reviewer's thread before you write anything.
`))

	cfg, err := Load(path, noEnv)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.DispatchURL != "https://dispatch.example" {
		t.Errorf("DispatchURL = %q", cfg.DispatchURL)
	}
	if want := filepath.Join(filepath.Dir(path), "tokens/DISPATCH_TOKEN"); cfg.DispatchTokenFile != want {
		t.Errorf("DispatchTokenFile = %q, want %q", cfg.DispatchTokenFile, want)
	}
	if !reflect.DeepEqual(cfg.Projects, map[string]Project{
		"DEMO":  {ProductionCheck: claim.RoleTester},
		"OTHER": {ProductionCheck: claim.RoleTester},
		"EMPTY": {ProductionCheck: claim.RoleTester},
	}) {
		t.Errorf("Projects = %#v", cfg.Projects)
	}
	if len(cfg.Gates.Design) != 0 {
		t.Errorf("Gates.Design = %v, want no step for 'off'", cfg.Gates.Design)
	}
	if got := cfg.GitHubApps.Implement; got.AppID != "11" || got.PrivateKey != "implement-key" || got.Installations["sjawhar"] != "101" {
		t.Errorf("implement app = %#v", got)
	}
	if cfg.GitHubApps.Review.AppID != "22" || cfg.GitHubApps.Review.PrivateKey != "review-key" {
		t.Errorf("review app = %#v", cfg.GitHubApps.Review)
	}
	if cfg.Linger != 96*time.Hour || cfg.ProductionCheckBound != 48*time.Hour || cfg.ReviewRoundCap != 5 {
		t.Errorf("Linger=%s ProductionCheckBound=%s ReviewRoundCap=%d, want 96h, 48h and 5", cfg.Linger, cfg.ProductionCheckBound, cfg.ReviewRoundCap)
	}
	if cfg.WorkerSilence != 45*time.Minute {
		t.Errorf("WorkerSilence = %s, want the file's 45m", cfg.WorkerSilence)
	}
	if want := []Hook{{
		Name: "back-to-implementing", On: HookEventWorkBack, Every: 2,
		Moves:  []string{"reviewing-implementing"},
		Roles:  []claim.Role{claim.RoleImplementer, claim.RoleReviewer},
		Prompt: "Read the reviewer's thread before you write anything.",
	}}; !reflect.DeepEqual(cfg.Hooks, want) {
		t.Errorf("Hooks = %+v, want the file's one hook %+v and no default beside it", cfg.Hooks, want)
	}
}

// The broker's lines in the tests below: the setting on, and kubernetesFile's bearer file, which
// the setting replaces.
const (
	brokerOn          = "dispatch_token_broker: true\n"
	dispatchTokenLine = "dispatch_token_file: /var/run/legion/DISPATCH_TOKEN\n"
	// exchangeAudienceBlock is a runtime.kubernetes.agent_secrets block that names the exchange
	// audience every pod's roles trade for their own Dispatch tokens under the setting.
	exchangeAudienceBlock = "    agent_secrets:\n      url: https://secrets.internal.example\n" + agentSecretsTokenFile +
		"      exchange_audience: legion-broker-exchange\n"
)

// `dispatch_token_broker: true` makes the daemon's Dispatch credential its own pod identity,
// traded at the secrets broker (dispatch://INFRA-4425 R1). Beside dispatch_token_file, without
// dispatch_url, and without runtime.kubernetes.agent_secrets.exchange_audience it is each refused,
// naming the key; with dispatch_url and the audience it loads, and that dispatch_url needs no
// token file.
func TestDispatchTokenBrokerNeedsThePodIdentity(t *testing.T) {
	broker := kubernetesWith(dispatchTokenLine, brokerOn)
	noURL := strings.Replace(broker, "dispatch_url: https://dispatch.internal.example\n", "", 1)
	if noURL == broker {
		t.Fatal("the broker file names no dispatch_url to take out")
	}
	const noAudience = "dispatch_token_broker needs runtime.kubernetes.agent_secrets.exchange_audience: under the setting a launch carries no Dispatch token, and each role trades its pod's exchange identity for its own, which no pod carries while exchange_audience is unset"
	for name, tc := range map[string]struct{ body, want string }{
		"beside dispatch_token_file": {kubernetesWith(dispatchTokenLine, dispatchTokenLine+brokerOn) + exchangeAudienceBlock,
			"dispatch_token_file and dispatch_token_broker are both set: the daemon's Dispatch credential is the bearer a file holds or its own pod identity traded at the secrets broker, never both"},
		"without dispatch_url":                          {noURL + exchangeAudienceBlock, "dispatch_token_broker is set but dispatch_url is not"},
		"with a broker that names no exchange_audience": {broker + "    agent_secrets:\n      url: https://secrets.internal.example\n" + agentSecretsTokenFile, noAudience},
		"with no broker block at all":                   {broker, noAudience},
		"a setting that is no boolean":                  {kubernetesWith(dispatchTokenLine, "dispatch_token_broker: yes please\n") + exchangeAudienceBlock, "dispatch_token_broker must be true or false"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := LoadForValidation(writeConfigFile(t, tc.body), noEnv)
			if err == nil || err.Error() != tc.want {
				t.Fatalf("LoadForValidation error = %v, want %q", err, tc.want)
			}
		})
	}

	cfg, err := LoadForValidation(writeConfigFile(t, broker+exchangeAudienceBlock), noEnv)
	if err != nil {
		t.Fatalf("LoadForValidation: %v", err)
	}
	if !cfg.DispatchTokenBroker || cfg.DispatchTokenFile != "" || cfg.DispatchTokenTransitionFile != "" || cfg.DispatchURL != "https://dispatch.internal.example" {
		t.Fatalf("DispatchTokenBroker = %t, DispatchTokenFile = %q, DispatchTokenTransitionFile = %q, DispatchURL = %q; want the setting on, no token file, no transition file and the URL",
			cfg.DispatchTokenBroker, cfg.DispatchTokenFile, cfg.DispatchTokenTransitionFile, cfg.DispatchURL)
	}
}

// `dispatch_token_transition_file` names the file holding the shared Dispatch token a launch into a
// pod built before dispatch_token_broker gets (dispatch://INFRA-4425 R4), so the loader takes it
// only beside `dispatch_token_broker: true`: without the setting, or with it false, the file is
// refused naming both keys. Beside it the file loads, its path resolved against the
// configuration's directory as dispatch_token_file's is.
func TestDispatchTokenTransitionFileNeedsTheBroker(t *testing.T) {
	const transition = "dispatch_token_transition_file: tokens/DISPATCH_TOKEN\n"
	const refusal = "dispatch_token_transition_file is set but dispatch_token_broker is not true: the file holds the shared Dispatch token a pod built before dispatch_token_broker gets, so the daemon reads it only under that setting"
	for name, body := range map[string]string{
		"without dispatch_token_broker":    kubernetesWith(dispatchTokenLine, dispatchTokenLine+transition) + exchangeAudienceBlock,
		"with dispatch_token_broker false": kubernetesWith(dispatchTokenLine, dispatchTokenLine+"dispatch_token_broker: false\n"+transition) + exchangeAudienceBlock,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := LoadForValidation(writeConfigFile(t, body), noEnv)
			if err == nil || err.Error() != refusal {
				t.Fatalf("LoadForValidation error = %v, want %q", err, refusal)
			}
		})
	}

	path := writeConfigFile(t, kubernetesWith(dispatchTokenLine, brokerOn+transition)+exchangeAudienceBlock)
	cfg, err := LoadForValidation(path, noEnv)
	if err != nil {
		t.Fatalf("LoadForValidation: %v", err)
	}
	if want := filepath.Join(filepath.Dir(path), "tokens", "DISPATCH_TOKEN"); !cfg.DispatchTokenBroker || cfg.DispatchTokenTransitionFile != want {
		t.Fatalf("DispatchTokenBroker = %t, DispatchTokenTransitionFile = %q; want the setting on and %q", cfg.DispatchTokenBroker, cfg.DispatchTokenTransitionFile, want)
	}
}

// `gates.design` takes the steps a deployment gates, in the order it names them, and the two
// words it took before the list as the lists they mean. A key that names nothing, written as
// `design:` or as the empty string, is the unset key the loader read before the list, the single
// step spec. A value it does not take, and a list naming one step twice, are refused by a
// message naming what the key takes. The `decisions` step an earlier release gated is refused by
// a message of its own, which says the step is gone, that decisions are nodes of the spec, and to
// gate `spec`, and still names the steps the key takes.
func TestLoadReadsTheDesignGateSteps(t *testing.T) {
	for _, tc := range []struct {
		name    string
		body    string
		want    []record.DesignStep
		refusal string
	}{
		{name: "a list", body: gatesListFile, want: []record.DesignStep{record.DesignStepCriteria, record.DesignStepSpec}},
		{name: "the empty list", body: gatesEmptyListFile, want: []record.DesignStep{}},
		{name: "no gates key", body: gatesAbsentFile, want: []record.DesignStep{record.DesignStepSpec}},
		{name: "the word root-issues", body: minimalFile, want: []record.DesignStep{record.DesignStepSpec}},
		{name: "the word off", body: strings.Replace(minimalFile, "design: root-issues", "design: off", 1), want: []record.DesignStep{}},
		{name: "a key that names nothing", body: strings.Replace(minimalFile, "design: root-issues", "design:", 1), want: []record.DesignStep{record.DesignStepSpec}},
		{name: "the empty word", body: strings.Replace(minimalFile, "design: root-issues", `design: ""`, 1), want: []record.DesignStep{record.DesignStepSpec}},
		{
			name:    "a word the key does not take",
			body:    gatesUnknownWordFile,
			refusal: "gates.design must be a list of 'criteria' or 'spec', or 'root-issues' for the single step 'spec', or 'off' for no step",
		},
		{name: "a step named twice", body: gatesRepeatedStepFile, refusal: "gates.design names 'spec' twice"},
		{name: "a step the key does not take", body: strings.Replace(minimalFile, "design: root-issues", "design: [spec, later]", 1),
			refusal: "gates.design[1] must be 'criteria' or 'spec'"},
		{name: "the decisions step, which is gone", body: strings.Replace(minimalFile, "design: root-issues", "design: [decisions]", 1),
			refusal: "gates.design[0] names the 'decisions' step, which is gone: decisions are nodes of the spec, " +
				"so gate 'spec' to have a person approve them; gates.design[0] must be 'criteria' or 'spec'"},
		{name: "a value that is neither a string nor a list", body: strings.Replace(minimalFile, "design: root-issues", "design: {step: spec}", 1),
			refusal: "gates.design must be a list of 'criteria' or 'spec', or 'root-issues' for the single step 'spec', or 'off' for no step"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := Load(writeConfigFile(t, tc.body), noEnv)
			if tc.refusal != "" {
				if err == nil || err.Error() != tc.refusal {
					t.Fatalf("Load = %v, want the refusal %q", err, tc.refusal)
				}
				return
			}
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			if !reflect.DeepEqual(cfg.Gates.Steps(), tc.want) {
				t.Fatalf("Gates.Steps() = %v, want %v", cfg.Gates.Steps(), tc.want)
			}
		})
	}
}

// A Config nobody gave a Gates field gates the spec. The zero value is what every rig that
// builds a Config literal holds, and a gate that waves a root's spec through because a field
// was left out is a gate nobody notices is gone; the value a deployment writes for `off` is a
// list that is empty rather than absent, so the two are told apart by the field being nil.
// This asserts the zero value itself, so a field added to Gates later breaks a test here rather
// than the gate of a deployment.
func TestTheZeroValueOfGatesGatesTheSpec(t *testing.T) {
	var cfg Config
	if want := []record.DesignStep{record.DesignStepSpec}; !reflect.DeepEqual(cfg.Gates.Steps(), want) {
		t.Fatalf("the zero Config's Gates.Steps() = %v, want %v: an unset field is the gate the daemon held before a deployment could name a list",
			cfg.Gates.Steps(), want)
	}
	off := Config{Gates: Gates{Design: DesignGateOff.Steps()}}
	if steps := off.Gates.Steps(); len(steps) != 0 || steps == nil {
		t.Fatalf("Gates.Steps() under 'off' = %#v, want the non-nil empty list: 'off' gates no step and is not the unset field", steps)
	}
}

// A project's slack_channels are the Slack channel ids whose @-mentions reach its controller, kept
// in the order the file writes them, on a deployment whose daemon launches that controller
// enrolled with the secrets broker (slackChannelsFile).
func TestLoadReadsProjectSlackChannels(t *testing.T) {
	cfg, err := LoadForValidation(writeConfigFile(t, slackChannelsFile("[C00000000, G00000001]", true, true)), noEnv)
	if err != nil {
		t.Fatalf("Load project slack channels: %v", err)
	}
	if got, want := cfg.Projects["LEGSMOKE"].SlackChannels, []string{"C00000000", "G00000001"}; !reflect.DeepEqual(got, want) {
		t.Errorf("SlackChannels = %q, want %q", got, want)
	}
}

// slackChannelsFile is kubernetesFile with the project's slack_channels set to channels, under
// `controller: daemon` when daemon is true and with an agent_secrets block when enrolled is.
func slackChannelsFile(channels string, daemon, enrolled bool) string {
	body := kubernetesWith("  LEGSMOKE: {}\n",
		"  LEGSMOKE: { slack_channels: "+channels+" }\n")
	if daemon {
		body = "controller: daemon\n" + body
	}
	if enrolled {
		body += "    agent_secrets:\n      url: https://secrets.internal.example\n" + agentSecretsTokenFile
	}
	return body
}

// The controller the daemon launches answers a project's Slack mentions once it is enrolled with
// the secrets broker: its enrollment gives it a broker identity, and the broker grants the Slack
// bot token (LEGION_SLACK_BOT_TOKEN, a shared agent secret) to a session with one. So a project
// names Slack channels only where both hold, and anywhere else the loader refuses them, naming
// why, rather than start a controller that hears mentions it can never answer. An empty list
// names no channel.
func TestSlackChannelsNeedTheDaemonsControllerEnrolledWithTheBroker(t *testing.T) {
	const why = "needs controller: daemon and runtime.kubernetes.agent_secrets: Slack replies need the daemon-launched controller enrolled with the secrets broker, which grants it the Slack bot token (LEGION_SLACK_BOT_TOKEN)"
	for _, tc := range []struct {
		name, body, want string
	}{
		{"under tmux", strings.Replace(minimalFile, "DEMO: {}", "DEMO: { slack_channels: [C00000000] }", 1), "projects.DEMO.slack_channels " + why},
		{"the operator's controller", slackChannelsFile("[C00000000]", false, true), "projects.LEGSMOKE.slack_channels " + why},
		{"no broker", slackChannelsFile("[C00000000]", true, false), "projects.LEGSMOKE.slack_channels " + why},
		{"neither", slackChannelsFile("[C00000000]", false, false), "projects.LEGSMOKE.slack_channels " + why},
		{"an empty list", slackChannelsFile("[]", false, false), ""},
		{"both", slackChannelsFile("[C00000000]", true, true), ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := LoadForValidation(writeConfigFile(t, tc.body), noEnv)
			switch {
			case tc.want == "" && err != nil:
				t.Fatalf("LoadForValidation: %v, want it to load", err)
			case tc.want != "" && (err == nil || err.Error() != tc.want):
				t.Fatalf("LoadForValidation = %v, want %q", err, tc.want)
			}
		})
	}
}

// A channel belongs to one project: the loader refuses a channel named twice, in one project or in
// two, and an id that is not a Slack channel's, which would make a subject no mention is published
// under. Such an id is named as written only where it has a key's shape, and by its number
// otherwise. A channel named twice is named as written only where it holds no token's run in any
// case, and by the two entries otherwise: a channel id is capitals and digits, and an id such as
// C00000000 holds a run of hex digits.
func TestLoadRefusesProjectSlackChannels(t *testing.T) {
	for _, tc := range []struct{ name, projects, want string }{
		{
			name:     "not a list",
			projects: "projects:\n  DEMO: { slack_channels: C00000000 }\n",
			want:     "projects.DEMO.slack_channels must be an array of non-empty strings",
		},
		{
			name:     "not a channel id",
			projects: "projects:\n  DEMO: { slack_channels: [general] }\n",
			want:     `projects.DEMO.slack_channels entry "general" is not a Slack channel id (C or G, then capital letters and digits, such as C0123ABCD)`,
		},
		{
			name:     "a direct message",
			projects: "projects:\n  DEMO: { slack_channels: [C00000000, D00000000] }\n",
			want:     `projects.DEMO.slack_channels entry 2 is not a Slack channel id (C or G, then capital letters and digits, such as C0123ABCD)`,
		},
		{
			name:     "a subject wildcard",
			projects: "projects:\n  DEMO: { slack_channels: ['C*'] }\n",
			want:     `projects.DEMO.slack_channels entry 1 is not a Slack channel id (C or G, then capital letters and digits, such as C0123ABCD)`,
		},
		{
			name:     "twice in one project",
			projects: "projects:\n  DEMO: { slack_channels: [C0ABCXYZ, C0ABCXYZ] }\n",
			want:     `projects.DEMO.slack_channels names "C0ABCXYZ" twice`,
		},
		{
			name: "in two projects",
			projects: "projects:\n  DEMO: { slack_channels: [C0ABCXYZ] }\n" +
				"  OTHER: { slack_channels: [C00000001, C0ABCXYZ] }\n",
			want: `projects.OTHER.slack_channels names "C0ABCXYZ", which projects.DEMO.slack_channels already names: a channel's mentions reach one project's controller`,
		},
		{
			name:     "twice in one project, holding a token's run",
			projects: "projects:\n  DEMO: { slack_channels: [C00000001, C00000000, C00000000] }\n",
			want:     `projects.DEMO.slack_channels entry 3 names the channel entry 2 names: a channel is named once`,
		},
		{
			name: "in two projects, holding a token's run",
			projects: "projects:\n  DEMO: { slack_channels: [C00000000] }\n" +
				"  OTHER: { slack_channels: [C00000001, C00000000] }\n",
			want: `projects.OTHER.slack_channels entry 2 names the channel projects.DEMO.slack_channels entry 1 names: a channel's mentions reach one project's controller`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := strings.Replace(minimalFile, "projects:\n  DEMO: {}\n", tc.projects, 1)
			if body == minimalFile {
				t.Fatal("the fixture's projects block was not replaced")
			}
			_, err := Load(writeConfigFile(t, body), noEnv)
			if err == nil || err.Error() != tc.want {
				t.Fatalf("Load error = %v, want %q", err, tc.want)
			}
		})
	}
}

// `deploys` is still a known key of a project and nothing is read from it: a file that sets it
// loads, and every project that names it raises one warning, in file order, naming the key,
// saying the daemon no longer wakes a production check from a deploy run and asking for the
// key's removal. INFRA's own deployment file still writes it, and a reader that refused it
// would make this release that deployment's outage, on a schedule this repository does not
// control (docs/solutions/envoy/a-setting-another-repositorys-deployment-sets-is-removed-in-two-releases-pr2674.md).
func TestLoadWarnsOncePerProjectThatStillSetsDeploys(t *testing.T) {
	body := strings.Replace(minimalFile, "projects:\n  DEMO: {}\n", "projects:\n"+
		"  DEMO:\n    deploys:\n"+
		"      - {repo: acme/infra, workflow: .github/workflows/envoy.yaml, step: Apply}\n"+
		"  OTHER:\n    deploys: []\n"+
		"  QUIET: {}\n", 1)
	cfg, err := Load(writeConfigFile(t, body), noEnv)
	if err != nil {
		t.Fatalf("Load a file that still sets deploys: %v", err)
	}
	want := []string{
		"projects.DEMO.deploys is set and ignored: the daemon no longer wakes a production check from a deploy run, so the workflows this key names configure nothing; remove it from the deployment's legion.yaml",
		"projects.OTHER.deploys is set and ignored: the daemon no longer wakes a production check from a deploy run, so the workflows this key names configure nothing; remove it from the deployment's legion.yaml",
	}
	if !reflect.DeepEqual(cfg.Warnings, want) {
		t.Errorf("Warnings = %#v, want one line for each of the two projects that set the key: %#v", cfg.Warnings, want)
	}
	if cfg, err := Load(writeConfigFile(t, minimalFile), noEnv); err != nil || cfg.Warnings != nil {
		t.Errorf("Load the file that sets no deploys = %#v, %v; want no warning", cfg.Warnings, err)
	}
}

// Nothing is read from `deploys`, so no value of it is refused any more: what the deleted reader
// took for a list of entries, and what it refused as a workflow no run could name, each load and
// warn alike.
func TestLoadReadsNothingFromProjectDeploys(t *testing.T) {
	for _, tc := range []struct{ name, deploys string }{
		{"one mapping where the reader wanted a list", "{repo: sjawhar/legion, workflow: .github/workflows/envoy.yaml, step: Apply}"},
		{"an entry with no step and a workflow no run names", "[{repo: sjawhar/legion, workflow: envoy.yaml}]"},
		{"an entry that is no mapping", "[sjawhar/legion]"},
		{"the key with nothing under it", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := strings.Replace(minimalFile, "projects:\n  DEMO: {}\n", "projects:\n  DEMO:\n    deploys: "+tc.deploys+"\n", 1)
			cfg, err := Load(writeConfigFile(t, body), noEnv)
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			if len(cfg.Warnings) != 1 {
				t.Errorf("Warnings = %#v, want the one line DEMO's key raises", cfg.Warnings)
			}
		})
	}
}

// A project's commit_issue_trailer_repos are the repositories whose commits a pane stamps with
// the issue key, each a parsed repository, kept in the file's order. A project that names none,
// or names an empty list, has none. The key only selects among the project's repositories, so
// two projects may each name one side of a configured rename, which is two projects' own
// selections and not one list naming one repository twice.
func TestLoadReadsProjectCommitIssueTrailerRepos(t *testing.T) {
	body := strings.Replace(minimalFile, "projects:\n  DEMO: {}\n", "projects:\n"+
		"  DEMO:\n    commit_issue_trailer_repos: [acme/widgets, acme/infra]\n"+
		"  ONE: { commit_issue_trailer_repos: [acme/gadgets] }\n"+
		"  OTHER: {}\n"+
		"  EMPTY: { commit_issue_trailer_repos: [] }\n", 1)
	cfg, err := Load(writeConfigFile(t, body), noEnv)
	if err != nil {
		t.Fatalf("Load project commit_issue_trailer_repos: %v", err)
	}
	want := []ghrepo.Repository{ghrepo.MustParse("acme/widgets"), ghrepo.MustParse("acme/infra")}
	if got := cfg.Projects["DEMO"].CommitIssueTrailerRepos; !reflect.DeepEqual(got, want) {
		t.Errorf("DEMO commit_issue_trailer_repos = %#v, want %#v", got, want)
	}
	if got := cfg.Projects["ONE"].CommitIssueTrailerRepos; !reflect.DeepEqual(got, []ghrepo.Repository{ghrepo.MustParse("acme/gadgets")}) {
		t.Errorf("ONE commit_issue_trailer_repos = %#v, want acme/gadgets alone", got)
	}
	for _, key := range []string{"OTHER", "EMPTY"} {
		if got := cfg.Projects[key].CommitIssueTrailerRepos; got != nil {
			t.Errorf("%s commit_issue_trailer_repos = %#v, want nil", key, got)
		}
	}

	pair := strings.Replace(minimalFile, "projects:\n  DEMO: {}\n",
		"projects:\n  DEMO: { commit_issue_trailer_repos: [acme/widgets] }\n"+
			"  OTHER: { commit_issue_trailer_repos: [acme/gadgets] }\n", 1) +
		"repository_renames: [{from: acme/widgets, to: acme/gadgets}]\n"
	if _, err := Load(writeConfigFile(t, pair), noEnv); err != nil {
		t.Errorf("Load the pair's two names, one in each project: %v", err)
	}
}

// The loader refuses a commit_issue_trailer_repos entry it could stamp no commit for, or that
// names one repository the list already names: a value that is no owner and name, one repository
// twice, a repeat differing only in case — GitHub compares a name without case — and a repeat a
// configured repository_renames pair makes one repository, which readCommitIssueTrailerRepos
// cannot see because a project is read before the renames settle (checkCommitIssueTrailerRenames).
// A repository that holds a token's run in any case, as a real name can (`Python3Utilities`), is
// named by its entry's place alone.
func TestLoadRefusesProjectCommitIssueTrailerRepos(t *testing.T) {
	for _, tc := range []struct{ name, repos, renames, want string }{
		{
			name:  "a value that is no owner and name",
			repos: "[widgets]",
			want:  `projects.DEMO.commit_issue_trailer_repos[0] must be "owner/name" (got "widgets")`,
		},
		{
			name:  "one repository twice",
			repos: "[acme/widgets, acme/widgets]",
			want:  "projects.DEMO.commit_issue_trailer_repos names acme/widgets twice",
		},
		{
			name:  "one repository twice in two cases",
			repos: "[acme/widgets, Acme/Widgets]",
			want:  "projects.DEMO.commit_issue_trailer_repos names Acme/Widgets twice",
		},
		{
			name:  "one repository twice, holding a token's run in any case",
			repos: "[acme/Python3Utilities, acme/python3utilities]",
			want:  "projects.DEMO.commit_issue_trailer_repos[1] names the repository projects.DEMO.commit_issue_trailer_repos[0] names: one repository is named once, compared without case",
		},
		{
			name:    "the two names of a configured rename",
			repos:   "[acme/widgets, Acme/Gadgets]",
			renames: "repository_renames: [{from: acme/widgets, to: acme/gadgets}]\n",
			want: "projects.DEMO.commit_issue_trailer_repos[0] (acme/widgets) and projects.DEMO.commit_issue_trailer_repos[1] (Acme/Gadgets) name one repository: " +
				"repository_renames makes acme/widgets and Acme/Gadgets one repository, so the list names it twice; name it once",
		},
		{
			name:    "the two names of a configured rename, one holding a token's run in any case",
			repos:   "[acme/Python3Utilities, acme/gadgets]",
			renames: "repository_renames: [{from: acme/Python3Utilities, to: acme/gadgets}]\n",
			want: "projects.DEMO.commit_issue_trailer_repos[0] and projects.DEMO.commit_issue_trailer_repos[1] (acme/gadgets) name one repository: " +
				"repository_renames makes projects.DEMO.commit_issue_trailer_repos[0] and acme/gadgets one repository, so the list names it twice; name it once",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := strings.Replace(minimalFile, "projects:\n  DEMO: {}\n", "projects:\n  DEMO:\n    commit_issue_trailer_repos: "+tc.repos+"\n", 1)
			if body == minimalFile {
				t.Fatal("the fixture's projects block was not replaced")
			}
			_, err := Load(writeConfigFile(t, body+tc.renames), noEnv)
			if err == nil || err.Error() != tc.want {
				t.Fatalf("Load error = %v, want %q", err, tc.want)
			}
		})
	}
}

// watchedWorkflowsFile is minimalFile with DEMO's watched_workflows set to entries, each a YAML
// value written as one item of a block list: an entry's events are comma-separated, and a flow
// list would read the comma as the end of the entry.
func watchedWorkflowsFile(t *testing.T, entries ...string) string {
	t.Helper()
	var list strings.Builder
	for _, entry := range entries {
		list.WriteString("      - " + entry + "\n")
	}
	body := strings.Replace(minimalFile, "projects:\n  DEMO: {}\n", "projects:\n  DEMO:\n    watched_workflows:\n"+list.String(), 1)
	if body == minimalFile {
		t.Fatal("the fixture's projects block was not replaced")
	}
	return body
}

// A project's watched_workflows are the workflows whose completed runs on their repository's
// default branch reach its controller, each read into its repository, its file and the trigger
// events it names, in the file's order, of the entries and of each entry's events alike; an entry
// that names no event watches schedule runs alone. The owner and the repository keep the file's
// spelling, which the documentation asks to be GitHub's: Envoy's topics are case-sensitive. A
// project that names none, or names an empty list, has none.
func TestLoadReadsProjectWatchedWorkflows(t *testing.T) {
	body := strings.Replace(minimalFile, "projects:\n  DEMO: {}\n", "projects:\n"+
		"  DEMO:\n    watched_workflows:\n"+
		"      - acme/widgets/x.yaml@schedule,push\n"+
		"      - acme/widgets/y.yml\n"+
		"      - Acme/Gadgets/nightly-e2e.yaml@workflow_dispatch,schedule\n"+
		"  OTHER: {}\n"+
		"  EMPTY: { watched_workflows: [] }\n", 1)
	cfg, err := Load(writeConfigFile(t, body), noEnv)
	if err != nil {
		t.Fatalf("Load project watched_workflows: %v", err)
	}
	want := []WatchedWorkflow{
		{Repository: ghrepo.MustParse("acme/widgets"), File: "x.yaml", Events: []string{"schedule", "push"}},
		{Repository: ghrepo.MustParse("acme/widgets"), File: "y.yml", Events: []string{"schedule"}},
		{Repository: ghrepo.MustParse("Acme/Gadgets"), File: "nightly-e2e.yaml", Events: []string{"workflow_dispatch", "schedule"}},
	}
	if got := cfg.Projects["DEMO"].WatchedWorkflows; !reflect.DeepEqual(got, want) {
		t.Errorf("DEMO watched_workflows = %#v, want %#v", got, want)
	}
	for _, key := range []string{"OTHER", "EMPTY"} {
		if got := cfg.Projects[key].WatchedWorkflows; got != nil {
			t.Errorf("%s watched_workflows = %#v, want nil", key, got)
		}
	}
}

// The loader refuses a watched_workflows entry no topic could be named for, or that names one
// workflow the list already names, and every refusal names the key and the entry's place in the
// list, and the entry where it has an entry's shape: a repository GitHub serves no repository
// under; a file that is no file name of .github/workflows; an entry of another shape, a string or
// not; an "@" with no event or an empty one; a name that is not one of GitHub's trigger events,
// compared with case, as a workflow's `on:` writes it; one event twice; and one workflow in two
// entries, the owner and the repository compared without case, as GitHub compares them, and the
// file with case, as a repository's files are named. Two files that differ in case alone are two
// workflows, and both load. An entry of no entry's shape is named by its place, with its
// repository where that has a repository's shape and an event where that has a key's shape; a
// value that is no string is named by its kind.
func TestLoadRefusesProjectWatchedWorkflows(t *testing.T) {
	const form = `"<owner>/<repo>/<file>", optionally followed by "@" and the trigger events that count, comma-separated`
	const fileRule = `the workflow file is not a file name of .github/workflows: letters, digits, ".", "_" and "-", ending in ".yml" or ".yaml"`
	const emptyEvent = `"@" must be followed by trigger events, comma-separated, none of them empty; an entry with no "@" watches schedule runs alone`
	const triggerEvents = `one of GitHub's trigger events, which a workflow's "on:" names in lower case (https://docs.github.com/en/actions/reference/workflows-and-actions/events-that-trigger-workflows)`
	const notAnEvent = `is not ` + triggerEvents
	const repositoryRule = `the repository must be "owner/name": an owner of at most 39 ASCII letters, digits, "-" and "_", beginning with a letter or digit, ` +
		`and a name of at most 100 ASCII letters, digits, "-", "_" and ".", other than "." and "..", not ending in ".git"`
	long := strings.Repeat("a", 40)
	for _, tc := range []struct {
		name    string
		entries []string
		want    string
	}{
		{"an owner past 39 characters", []string{long + "/widgets/x.yaml"},
			`projects.DEMO.watched_workflows[0]: ` + repositoryRule},
		{"an owner with a dot", []string{"acme/widgets/x.yaml", "ac.me/widgets/x.yaml"},
			`projects.DEMO.watched_workflows[1]: ` + repositoryRule},
		{"a repository with a slash", []string{"acme/wid/gets/x.yaml"},
			`projects.DEMO.watched_workflows[0] is not ` + form},
		{"a repository ending in .git", []string{"acme/widgets.git/x.yaml"},
			`projects.DEMO.watched_workflows[0] "acme/widgets.git/x.yaml": the repository "acme/widgets.git" ends in ".git", which GitHub strips from a repository's name: name it "acme/widgets"`},
		{"a repository ending in .git, in an entry of no entry's shape", []string{"acme/widgets.git/x.yaml@Push"},
			`projects.DEMO.watched_workflows[0]: the repository "acme/widgets.git" ends in ".git", which GitHub strips from a repository's name: name it "acme/widgets"`},
		{"a file with a space", []string{"acme/widgets/x y.yaml"},
			`projects.DEMO.watched_workflows[0]: ` + fileRule},
		{"a file with a dollar sign", []string{"acme/widgets/x$.yaml"},
			`projects.DEMO.watched_workflows[0]: ` + fileRule},
		{"a JSON file", []string{"acme/widgets/x.json"},
			`projects.DEMO.watched_workflows[0]: ` + fileRule},
		{"a file that does not end in its .yaml", []string{"acme/widgets/x.yaml.txt"},
			`projects.DEMO.watched_workflows[0]: ` + fileRule},
		{"a file with a slash", []string{"acme/widgets/.github/workflows/x.yaml"},
			`projects.DEMO.watched_workflows[0] is not ` + form},
		{"a repository and no file", []string{"acme/widgets"},
			`projects.DEMO.watched_workflows[0] is not ` + form},
		{"a file under a directory", []string{"acme/widgets/sub/x.yaml"},
			`projects.DEMO.watched_workflows[0] is not ` + form},
		{"an empty string", []string{`""`},
			`projects.DEMO.watched_workflows[0] is not ` + form},
		{"a number", []string{"acme/widgets/x.yaml", "42"},
			`projects.DEMO.watched_workflows[1] is a number, not a string: an entry is ` + form},
		{"a mapping", []string{"{repo: acme/widgets, file: x.yaml}"},
			`projects.DEMO.watched_workflows[0] is a mapping, not a string: an entry is ` + form},
		{"an @ with no event", []string{"acme/widgets/x.yaml@"},
			`projects.DEMO.watched_workflows[0] "acme/widgets/x.yaml@": ` + emptyEvent},
		{"an empty event after a comma", []string{"acme/widgets/x.yaml@schedule,"},
			`projects.DEMO.watched_workflows[0] "acme/widgets/x.yaml@schedule,": ` + emptyEvent},
		{"no such event", []string{"acme/widgets/x.yaml@nosuchevent"},
			`projects.DEMO.watched_workflows[0] "acme/widgets/x.yaml@nosuchevent": "nosuchevent" ` + notAnEvent},
		{"dynamic, an event a run can name that no workflow triggers on", []string{"acme/widgets/x.yaml@schedule,dynamic"},
			`projects.DEMO.watched_workflows[0] "acme/widgets/x.yaml@schedule,dynamic": "dynamic" ` + notAnEvent},
		{"an event in another case", []string{"acme/widgets/x.yaml@Schedule"},
			`projects.DEMO.watched_workflows[0] event 1 has no key's shape (` + keyShapeWords + `): it must be ` + triggerEvents},
		{"an event of a key's shape beside one of none", []string{"acme/widgets/x.yaml@pussh,Push"},
			`projects.DEMO.watched_workflows[0]: "pussh" ` + notAnEvent},
		{"one event twice", []string{"acme/widgets/x.yaml@push,push"},
			`projects.DEMO.watched_workflows[0] "acme/widgets/x.yaml@push,push" names the event "push" twice`},
		{"one workflow twice, the owner and the repository in another case", []string{"acme/widgets/x.yaml", "Acme/Widgets/x.yaml@push"},
			`projects.DEMO.watched_workflows[0] "acme/widgets/x.yaml" and projects.DEMO.watched_workflows[1] "Acme/Widgets/x.yaml@push" name one workflow: ` +
				`GitHub compares an owner and a repository without case, and a file with it; name the workflow once, with every event it watches`},
		{"two files that differ in case alone", []string{"acme/widgets/x.yaml", "acme/widgets/X.yaml"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := Load(writeConfigFile(t, watchedWorkflowsFile(t, tc.entries...)), noEnv)
			if tc.want == "" {
				if err != nil {
					t.Fatalf("Load: %v, want both workflows taken", err)
				}
				if got := cfg.Projects["DEMO"].WatchedWorkflows; len(got) != len(tc.entries) {
					t.Fatalf("DEMO watched_workflows = %#v, want one workflow for each of %q", got, tc.entries)
				}
				return
			}
			if err == nil || err.Error() != tc.want {
				t.Fatalf("Load error = %v, want %q", err, tc.want)
			}
		})
	}
}

// A watched_workflows that is no list is refused, naming the key and the value it read where that
// has an entry's shape, and the value's kind otherwise.
func TestLoadRefusesProjectWatchedWorkflowsThatAreNoList(t *testing.T) {
	const each = `, not a list of entries, each "<owner>/<repo>/<file>", optionally followed by "@" and the trigger events that count, comma-separated`
	for value, want := range map[string]string{
		"acme/widgets/x.yaml": `projects.DEMO.watched_workflows is "acme/widgets/x.yaml"` + each,
		"acme/widgets":        `projects.DEMO.watched_workflows is a string` + each,
		"{x: y}":              `projects.DEMO.watched_workflows is a mapping` + each,
	} {
		body := strings.Replace(minimalFile, "projects:\n  DEMO: {}\n", "projects:\n  DEMO:\n    watched_workflows: "+value+"\n", 1)
		if _, err := Load(writeConfigFile(t, body), noEnv); err == nil || err.Error() != want {
			t.Errorf("Load of watched_workflows: %s, error = %v, want %q", value, err, want)
		}
	}
}

// An entry takes every event GitHub triggers a workflow on, each as the workflow's `on:` writes
// it: the events of
// https://docs.github.com/en/actions/reference/workflows-and-actions/events-that-trigger-workflows,
// as read on 2026-11-27. Some never start a run on the repository's own default branch (the pull
// request events, merge_group, workflow_call, and release and create for a tag); the loader takes
// them, and such an entry hears nothing, as running-legion.md says.
func TestWatchedWorkflowsAcceptEveryGitHubTriggerEvent(t *testing.T) {
	for _, event := range []string{
		"branch_protection_rule", "check_run", "check_suite", "create", "delete", "deployment",
		"deployment_status", "discussion", "discussion_comment", "fork", "gollum", "image_version",
		"issue_comment", "issues", "label", "merge_group", "milestone", "page_build", "public",
		"pull_request", "pull_request_review", "pull_request_review_comment", "pull_request_target",
		"push", "registry_package", "release", "repository_dispatch", "schedule", "status", "watch",
		"workflow_call", "workflow_dispatch", "workflow_run",
	} {
		t.Run(event, func(t *testing.T) {
			cfg, err := Load(writeConfigFile(t, watchedWorkflowsFile(t, "acme/widgets/x.yaml@"+event)), noEnv)
			if err != nil {
				t.Fatalf("Load acme/widgets/x.yaml@%s: %v", event, err)
			}
			want := []WatchedWorkflow{{Repository: ghrepo.MustParse("acme/widgets"), File: "x.yaml", Events: []string{event}}}
			if got := cfg.Projects["DEMO"].WatchedWorkflows; !reflect.DeepEqual(got, want) {
				t.Errorf("DEMO watched_workflows = %#v, want %#v", got, want)
			}
		})
	}
}

// Unlike slack_channels (TestSlackChannelsNeedTheDaemonsControllerEnrolledWithTheBroker), a
// project's watched_workflows needs no `controller` setting, no runtime and no secrets broker: the
// list loads for the operator's controller under the kubernetes runtime with no broker, and under
// the tmux runtime for either controller.
func TestWatchedWorkflowsNeedNoControllerSetting(t *testing.T) {
	const list = "    watched_workflows:\n      - acme/widgets/x.yaml@schedule,push\n"
	tmux := strings.Replace(minimalFile, "  DEMO: {}\n", "  DEMO:\n"+list, 1)
	for _, tc := range []struct{ name, body, project string }{
		{"controller: operator under the kubernetes runtime, with no secrets broker",
			"controller: operator\n" + kubernetesWith("  LEGSMOKE: {}\n", "  LEGSMOKE:\n"+list), "LEGSMOKE"},
		{"the tmux runtime, with no controller key", tmux, "DEMO"},
		{"controller: daemon under the tmux runtime", "controller: daemon\n" + tmux, "DEMO"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := LoadForValidation(writeConfigFile(t, tc.body), noEnv)
			if err != nil {
				t.Fatalf("LoadForValidation: %v, want it to load", err)
			}
			want := []WatchedWorkflow{{Repository: ghrepo.MustParse("acme/widgets"), File: "x.yaml", Events: []string{"schedule", "push"}}}
			if got := cfg.Projects[tc.project].WatchedWorkflows; !reflect.DeepEqual(got, want) {
				t.Errorf("%s watched_workflows = %#v, want %#v", tc.project, got, want)
			}
		})
	}
}

func TestLoadReadsPrivateKeyCommand(t *testing.T) {
	body := strings.Replace(minimalFile, "private_key: implement-test-key", "private_key_command: printf command-key", 1)

	cfg, err := Load(writeConfigFile(t, body), noEnv)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.GitHubApps.Implement.PrivateKey != "command-key" {
		t.Errorf("command key = %q, want command-key", cfg.GitHubApps.Implement.PrivateKey)
	}
}

func TestLoadAcceptsPrivateKeyCommandWithUnpaddedBase64Output(t *testing.T) {
	privateKey := "-----BEGIN PRIVATE KEY-----\nfixture\n-----END PRIVATE KEY-----"
	encoded := strings.TrimRight(base64.StdEncoding.EncodeToString([]byte(privateKey)), "=")
	script := fmt.Sprintf(`import base64,sys; k=%q; sys.stdout.write(base64.b64decode(k + "=" * (-len(k) %% 4)).decode())`, encoded)
	command := fmt.Sprintf("python3 -c %q", script)
	body := strings.Replace(minimalFile, "private_key: implement-test-key", fmt.Sprintf("private_key_command: %q", command), 1)

	cfg, err := Load(writeConfigFile(t, body), noEnv)

	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.GitHubApps.Implement.PrivateKey != privateKey {
		t.Errorf("command key = %q, want unpadded fixture", cfg.GitHubApps.Implement.PrivateKey)
	}
}

func TestLoadRefusesFailedPrivateKeyCommandEvenWhenItPrintsPEM(t *testing.T) {
	command := "printf '%s\\n' '-----BEGIN PRIVATE KEY-----' fixture '-----END PRIVATE KEY-----'; exit 1"
	body := strings.Replace(minimalFile, "private_key: implement-test-key", fmt.Sprintf("private_key_command: %q", command), 1)

	_, err := Load(writeConfigFile(t, body), noEnv)

	if want := "github_apps.implement.private_key_command failed (exit 1)"; err == nil || err.Error() != want {
		t.Errorf("Load error = %v, want %q", err, want)
	}
}

// A private_key_command a signal ended has no status, so its refusal names the signal: read as a
// status, it was `failed (exit -1)`.
func TestLoadRefusesAPrivateKeyCommandASignalEndedNamingTheSignal(t *testing.T) {
	body := strings.Replace(minimalFile, "private_key: implement-test-key", `private_key_command: "echo dying >&2; kill -KILL $$"`, 1)

	_, err := Load(writeConfigFile(t, body), noEnv)

	if want := "github_apps.implement.private_key_command failed (signal: killed): dying"; err == nil || err.Error() != want {
		t.Errorf("Load error = %v, want %q", err, want)
	}
}

// A private_key_command's stderr is quoted by keyCommandShown (stage3.go): a word of the command
// of 10 characters or more (here a made-up secretsd key name, which can be the key itself pasted
// in its place) stands as `[a word of the command]`, and a stderr that still holds part of one, or
// a PEM block's first line, is not quoted at all; then every token's run left in the text,
// wherever it stands and in any case, stands as `[a token's run]`. The live lines it writes to the
// daemon's stderr keep the same rule a line at a time.
func TestAPrivateKeyCommandsStderrQuotesNoWordOfItOrAPrivateKey(t *testing.T) {
	const name = "madeUp_App_Key_Name_0123456789"
	for _, tc := range []struct{ name, command, want string }{
		{"the name echoed whole", "echo \"no secret named " + name + "\" >&2; exit 3 # " + name,
			"github_apps.implement.private_key_command failed (exit 3): no secret named [a word of the command]"},
		{"the name echoed folded", "echo \"no secret named $(echo " + name + " | tr a-z A-Z)\" >&2; exit 3 # " + name,
			"github_apps.implement.private_key_command failed (exit 3): its stderr (46 bytes) holds part of the command or a private key, so it is not printed"},
		{"a private key on stderr", "printf '%s\\n' '-----BEGIN'' PRIVATE KEY-----' madeUpKeyBody0123456789 '-----END PRIVATE KEY-----' >&2; exit 1",
			"github_apps.implement.private_key_command failed (exit 1): its stderr (77 bytes) holds part of the command or a private key, so it is not printed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := strings.Replace(minimalFile, "private_key: implement-test-key", fmt.Sprintf("private_key_command: %q", tc.command), 1)
			_, err := Load(writeConfigFile(t, body), noEnv)
			if err == nil || err.Error() != tc.want {
				t.Fatalf("Load error = %v, want %q", err, tc.want)
			}
			for _, secret := range []string{strings.ToLower(name), "madeUpKeyBody0123456789"} {
				if strings.Contains(strings.ToLower(err.Error()), strings.ToLower(secret[:10])) {
					t.Fatalf("the refusal %q holds %q", err, secret[:10])
				}
			}
		})
	}
	var live bytes.Buffer
	lines := &keyCommandLines{out: &live, field: "github_apps.implement.private_key_command", words: keyCommandWords("agent-secrets " + name + " --value")}
	_, _ = lines.Write([]byte("waiting for approval of " + name + " (request r-1)\n-----BEGIN" + " PRIVATE KEY-----\nmadeUpBody0123456789xyz\n-----END PRIVATE KEY-----\ngranted, unended"))
	lines.flush()
	withheld := func(n int) string {
		return fmt.Sprintf("github_apps.implement.private_key_command: a line of its stderr (%d bytes) holds part of the command or a private key, so it is not printed\n", n)
	}
	if want := "waiting for approval of [a word of the command] (request r-1)\n" + withheld(27) + withheld(23) + withheld(25) +
		"granted, unended\n"; live.String() != want {
		t.Fatalf("the live lines = %q, want %q", live.String(), want)
	}
	// A key pasted in the command's place is the command's first word: the shell's refusal quotes
	// it (`sh: 1: <key>: not found`), and the refusal and the live line show it as a word of the
	// command. The key is a made-up base64 blob.
	const pasted = "TWFkZVVwUGFzdGVkQXBwS2V5MDEyMzQ1Njc4OQ"
	body := strings.Replace(minimalFile, "private_key: implement-test-key", "private_key_command: "+pasted, 1)
	_, err := Load(writeConfigFile(t, body), noEnv)
	if err == nil || !strings.Contains(err.Error(), "[a word of the command]: not found") || strings.Contains(err.Error(), pasted[:10]) {
		t.Fatalf("Load error = %v, want the shell's refusal with the pasted key as a word of the command", err)
	}
	live.Reset()
	pastedLines := &keyCommandLines{out: &live, field: "github_apps.implement.private_key_command", words: keyCommandWords(pasted)}
	_, _ = pastedLines.Write([]byte("sh: 1: " + pasted + ": not found\n"))
	if want := "sh: 1: [a word of the command]: not found\n"; live.String() != want {
		t.Fatalf("the live line = %q, want %q", live.String(), want)
	}
	// A token's run is found in the text, never in the command's words: one the command wrote
	// inside a longer word (`app/<run>`, `--name=<run>`) and the program printed alone, one in mixed
	// case that the command never wrote whole, a run of 16 letters that holds no digit, which only
	// the rule's run of 16 finds, and a key of fewer than 10 characters pasted in the command's
	// place, which holds no run of 10 for the rule above to find, are each in neither the refusal
	// nor the live line, in any case. A URL the program prints keeps its password out of both too,
	// whether its user holds a run, is a word of the command, or neither: the URL rule
	// reads the text first, before the scrub writes `[a token's run]` or Withheld writes `[a word
	// of the command]`, either of whose spaces would end the URL ahead of the password, and the live
	// line, which no later rule reads, takes it as the refusal does. The command builds each URL
	// from short pieces, so no word of the command holds it whole.
	hex, alphanumeric, password := "dead"+"beef", "Kq7Zm2"+"Xw9R", "hunter"+"-two"
	// The run of 16 letters is joined at run time, as the command prints it, so no line holds it.
	letters := "Qwerty" + "Asdfgh" + "Zxcv"
	// The URL's scheme is written in two pieces, so no line here holds a URL with its userinfo whole.
	scheme := "https:" + "//"
	for _, tc := range []struct{ name, command, stderr, want, run, password string }{
		{name: "a run inside app/<run>, printed alone", command: `x=app/` + strings.ToUpper(hex) + `; echo "error: key ${x#app/} not found" >&2; exit 3`,
			stderr: "error: key " + strings.ToUpper(hex) + " not found", want: "error: key [a token's run] not found", run: hex},
		{name: "a run inside --name=<run>, printed alone", command: `x=--name=` + hex + `; echo "no secret ${x#--name=}" >&2; exit 3`,
			stderr: "no secret " + hex, want: "no secret [a token's run]", run: hex},
		{name: "a run in mixed case the command never wrote whole", command: `echo "token $(printf %s Kq7Zm2 Xw9R) refused" >&2; exit 3`,
			stderr: "token " + alphanumeric + " refused", want: "token [a token's run] refused", run: alphanumeric},
		{name: "a run of 16 letters with no digit the command never wrote whole", command: `echo "token $(printf %s Qwerty Asdfgh Zxcv) refused" >&2; exit 3`,
			stderr: "token " + letters + " refused", want: "token [a token's run] refused", run: letters},
		{name: "a short key pasted in the command's place", command: hex,
			stderr: "sh: 1: " + hex + ": not found", want: "sh: 1: [a token's run]: not found", run: hex},
		{name: "a URL whose user holds a run, its password after it", command: `printf 'fetch ` + scheme + `%s%s:%s%s@vault.%s%s/v1 refused\n' dead beef hunt er-two exam ple.com >&2; exit 3`,
			stderr: "fetch " + scheme + hex + ":" + password + "@vault.example.com/v1 refused", want: "fetch " + scheme + "[a URL with credentials]/v1 refused", run: hex, password: password},
		{name: "a URL with a password and no run, on the live line too", command: `printf 'fetch ` + scheme + `%s:%s%s@vault.%s%s/v1 refused\n' reader hunt er-two exam ple.com >&2; exit 3`,
			stderr: "fetch " + scheme + "reader:" + password + "@vault.example.com/v1 refused", want: "fetch " + scheme + "[a URL with credentials]/v1 refused", password: password},
		{name: "a URL whose user is a word of the command, its password after it", command: `printf 'fetch ` + scheme + `%s:%s%s@vault.%s%s/v1 refused\n' ` + name + ` hunt er-two exam ple.com >&2; exit 3`,
			stderr: "fetch " + scheme + name + ":" + password + "@vault.example.com/v1 refused", want: "fetch " + scheme + "[a URL with credentials]/v1 refused", run: name[:10], password: password},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := strings.Replace(minimalFile, "private_key: implement-test-key", fmt.Sprintf("private_key_command: %q", tc.command), 1)
			_, err := Load(writeConfigFile(t, body), noEnv)
			if err == nil {
				t.Fatalf("Load took a command that failed, want it refused")
			}
			if !strings.HasSuffix(err.Error(), "): "+tc.want) {
				t.Errorf("Load error = %v, want the refusal to end %q", err, "): "+tc.want)
			}
			var live bytes.Buffer
			lines := &keyCommandLines{out: &live, field: "github_apps.implement.private_key_command", words: keyCommandWords(tc.command)}
			_, _ = lines.Write([]byte(tc.stderr + "\n"))
			if live.String() != tc.want+"\n" {
				t.Errorf("the live line = %q, want %q", live.String(), tc.want+"\n")
			}
			for _, text := range []string{err.Error(), live.String()} {
				if tc.run != "" && strings.Contains(strings.ToLower(text), strings.ToLower(tc.run)) {
					t.Errorf("%q holds the token's run %q", text, tc.run)
				}
				if tc.password != "" && strings.Contains(text, tc.password) {
					t.Errorf("%q holds the URL's password %q", text, tc.password)
				}
			}
		})
	}
}

func TestLoadRefusesEveryStage3Key(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
		want string
	}{
		{
			name: "dispatch_url is not a URL",
			body: minimalFile + "dispatch_url: dispatch\n",
			want: "dispatch_url must be a valid URL",
		},
		{
			name: "dispatch_url has a scheme that is not http or https",
			body: strings.Replace(minimalFile, "dispatch_url: http://127.0.0.1:8080\n", "dispatch_url: htp://127.0.0.1:8080\n", 1),
			want: `dispatch_url must be http or https, not "htp"`,
		},
		{
			name: "dispatch_url is the /mcp endpoint",
			body: strings.Replace(minimalFile, "dispatch_url: http://127.0.0.1:8080\n", "dispatch_url: http://127.0.0.1:8080/mcp/\n", 1),
			want: "dispatch_url must be the dispatch service base URL, not the /mcp endpoint",
		},
		// Boot needs each of these for a workflow, so the loader refuses the file, in the words of
		// its own refusal: `legion config check` never passes a file `legion start` refuses.
		{
			name: "dispatch_url without dispatch_token_file",
			body: strings.Replace(minimalFile, "dispatch_token_file: /var/run/legion/DISPATCH_TOKEN\n", "", 1),
			want: "dispatch_token_file is required when dispatch_url is configured",
		},
		{
			name: "dispatch_url without nats_urls",
			body: strings.Replace(minimalFile, "nats_urls: [nats://127.0.0.1:4222]\n", "", 1),
			want: "nats_urls is required when dispatch_url is configured: the workflow's intake reads Envoy's notification stream",
		},
		{
			name: "projects without the daemon's own project",
			body: strings.Replace(minimalFile, "project: DEMO\n", "project: OTHER\n", 1),
			want: "projects must configure OTHER, the daemon's own project",
		},
		{
			name: "dispatch_token_file is blank",
			body: minimalFile + "dispatch_token_file: \"\"\n",
			want: "dispatch_token_file must not be empty",
		},
		{
			name: "projects is not a mapping",
			body: minimalFile + "projects: [DEMO]\n",
			want: "projects must be a mapping",
		},
		{
			name: "projects is empty",
			body: minimalFile + "projects: {}\n",
			want: "projects must declare at least one project",
		},
		{
			name: "projects key is invalid",
			body: minimalFile + "projects: {demo: {}}\n",
			want: `projects key "demo" must match ^[A-Z][A-Z0-9]{1,9}$`,
		},
		{
			// The contract's project key is at most ten characters (claim.ProjectKeyPattern). Eleven
			// capitals have no key's shape (keyShape), so the refusal names the key by its line and
			// never by its text (unknownKeyAt), and still names the pattern.
			name: "projects key is eleven characters",
			body: minimalFile + "projects: {INFRASTRUCT: {}}\n",
			want: "unknown key at line 18 under projects, whose name has no key's shape (" + keyShapeWords + "): a project's key must match ^[A-Z][A-Z0-9]{1,9}$",
		},
		{
			// The daemon takes each issue's repository from Dispatch, so a file that still names a
			// repository is refused, naming where the repository comes from.
			name: "a project names its repository",
			body: strings.Replace(minimalFile, "DEMO: {}", "DEMO: { repo: acme/widgets }", 1),
			want: `Unknown key "projects.DEMO.repo": the daemon takes each issue's repository from Dispatch, which resolves it from the issue, its ancestors or the project`,
		},
		{
			name: "review_workflows is no longer a key",
			body: strings.Replace(minimalFile, "DEMO: {}", "DEMO: { review_workflows: [.github/workflows/review.yml] }", 1),
			want: `Unknown key "projects.DEMO.review_workflows"`,
		},
		{
			name: "review_workflows is no longer a key, even empty",
			body: strings.Replace(minimalFile, "DEMO: {}", "DEMO: { review_workflows: [] }", 1),
			want: `Unknown key "projects.DEMO.review_workflows"`,
		},
		{
			name: "gates is not a mapping",
			body: minimalFile + "gates: root-issues\n",
			want: "gates must be a mapping",
		},
		{
			name: "gates design is invalid",
			body: minimalFile + "gates: {design: later}\n",
			want: "gates.design must be a list of 'criteria' or 'spec', or 'root-issues' for the single step 'spec', or 'off' for no step",
		},
		{
			name: "gates has an unknown setting",
			body: minimalFile + "gates: {unknown: true}\n",
			want: "unknown key gates.unknown",
		},
		{
			name: "github_apps is not a mapping",
			body: minimalFile + "github_apps: [implement]\n",
			want: "github_apps must be a mapping",
		},
		{
			name: "github_apps is required for workflow configuration",
			body: "project: DEMO\nstate_dir: /var/lib/legion\npostgres_dsn: postgres://legion@127.0.0.1:5432/legion\nprojects: {DEMO: {}}\n",
			want: "github_apps is required",
		},
		{
			name: "github_apps review is absent",
			body: minimalFile + "github_apps: {implement: {app_id: \"1\", private_key: key}}\n",
			want: "github_apps.review is required",
		},
		{
			name: "github app misses an identifier",
			body: minimalFile + "github_apps: {implement: {private_key: key}, review: {app_id: \"2\", private_key: key}}\n",
			want: "github_apps.implement is missing required fields: app_id",
		},
		{
			name: "github app has no private key source",
			body: minimalFile + "github_apps: {implement: {app_id: \"1\"}, review: {app_id: \"2\", private_key: key}}\n",
			want: "github_apps.implement requires exactly one of private_key, private_key_command, private_key_secret, or token_command",
		},
		{
			name: "github app has two private key sources",
			body: minimalFile + "github_apps: {implement: {app_id: \"1\", private_key: key, private_key_command: \"printf key\"}, review: {app_id: \"2\", private_key: key}}\n",
			want: "github_apps.implement requires exactly one of private_key, private_key_command, private_key_secret, or token_command",
		},
		{
			name: "github app secret is not a single key name",
			body: minimalFile + "github_apps: {implement: {app_id: \"1\", private_key_secret: \"secrets get KEY\"}, review: {app_id: \"2\", private_key: key}}\n",
			want: "github_apps.implement.private_key_secret must be a single secretsd key name (no whitespace)",
		},
		{
			// The test deployment's setting says one App runs both roles, so a file that names two
			// is refused by the loader, before the boot reads either App's login.
			name: "github_apps one_app_for_both_roles names two Apps",
			body: minimalFile + "github_apps: {implement: {app_id: \"1\", private_key: key}, review: {app_id: \"2\", private_key: key}, one_app_for_both_roles: true}\n",
			want: "github_apps.one_app_for_both_roles is true, but github_apps.review names App 2 and github_apps.implement App 1: the setting runs one App in both roles",
		},
		{
			name: "github_apps one_app_for_both_roles is not a boolean",
			body: minimalFile + "github_apps: {implement: {app_id: \"1\", private_key: key}, review: {app_id: \"1\", private_key: key}, one_app_for_both_roles: \"true\"}\n",
			want: "github_apps.one_app_for_both_roles must be true or false",
		},
		{
			name: "linger_hours exceeds the timer bound",
			body: minimalFile + "linger_hours: 597\n",
			want: "linger_hours must be at most 596",
		},
		{
			name: "review_round_cap is not positive",
			body: minimalFile + "review_round_cap: 0\n",
			want: "review_round_cap must be a positive integer",
		},
		{
			name: "review_round_cap is not an integer",
			body: minimalFile + "review_round_cap: three\n",
			want: "review_round_cap must be an integer",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Load(writeConfigFile(t, tc.body), noEnv)
			if err == nil {
				t.Fatalf("Load succeeded, want %q", tc.want)
			}
			if err.Error() != tc.want {
				t.Errorf("Load error = %q, want %q", err, tc.want)
			}
		})
	}
}

// `github_apps.one_app_for_both_roles` is a test deployment's setting, read through Load so the
// resolved Apps carry it (ResolveGitHubApps): true where both roles name one App, its id compared
// trimmed as the loader reads an id, and off where the file leaves it out or sets it false, the two
// Apps then read as they always were.
func TestGitHubAppsOneAppForBothRolesIsReadWhereBothRolesNameOneApp(t *testing.T) {
	reviewApp := "  review:\n    app_id: \"2\"\n"
	if !strings.Contains(minimalFile, reviewApp) {
		t.Fatalf("minimalFile names no review App %q to replace", reviewApp)
	}
	setting := func(body, value string) string {
		return strings.Replace(body, "github_apps:\n", "github_apps:\n  one_app_for_both_roles: "+value+"\n", 1)
	}
	oneApp := func(id string) string {
		return strings.Replace(minimalFile, reviewApp, "  review:\n    app_id: \""+id+"\"\n", 1)
	}
	for name, tc := range map[string]struct {
		body string
		want bool
	}{
		"true, both roles naming App 1":                  {setting(oneApp("1"), "true"), true},
		"true, the review App's id written with a space": {setting(oneApp(" 1 "), "true"), true},
		"absent, two Apps":                               {minimalFile, false},
		"false, two Apps":                                {setting(minimalFile, "false"), false},
	} {
		t.Run(name, func(t *testing.T) {
			cfg, err := Load(writeConfigFile(t, tc.body), noEnv)
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			if cfg.GitHubApps.OneAppForBothRoles != tc.want {
				t.Errorf("OneAppForBothRoles = %t, want %t", cfg.GitHubApps.OneAppForBothRoles, tc.want)
			}
		})
	}
}

func TestLoadResolvesPrivateKeySecretWithDaemonEnvironment(t *testing.T) {
	dir := t.TempDir()
	calls := filepath.Join(dir, "calls")
	status := `{"key":"TEST_APP_KEY","tier":"human"}`
	privateKey := "-----BEGIN PRIVATE KEY-----\nfixture\n-----END PRIVATE KEY-----"
	script := fmt.Sprintf(`#!/bin/sh
printf '%%s %%s %%s %%s\n' "$1" "$2" "$3" "${SECRETSD_SESSION_TOKEN_FILE:-unset}" >> %q
case "$3" in
  --no-request) printf '%%s' %q ;;
  --value) printf '%%s' %q ;;
esac
`, calls, status, strings.TrimRight(base64.StdEncoding.EncodeToString([]byte(privateKey)), "="))
	secretsPath := filepath.Join(dir, "secrets")
	if err := testexec.WriteFile(secretsPath, []byte(script), 0o755); err != nil {
		t.Fatalf("write fake secrets: %v", err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("SECRETSD_SESSION_TOKEN_FILE", "/agent/session/token")
	body := strings.Replace(minimalFile, "private_key: implement-test-key", "private_key_secret: TEST_APP_KEY", 1)

	cfg, err := Load(writeConfigFile(t, body), noEnv)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.GitHubApps.Implement.PrivateKey != privateKey {
		t.Errorf("secret private key = %q, want decoded fixture", cfg.GitHubApps.Implement.PrivateKey)
	}
	got, err := os.ReadFile(calls)
	if err != nil {
		t.Fatalf("read calls: %v", err)
	}
	if want := "get TEST_APP_KEY --no-request unset\nget TEST_APP_KEY --value unset\n"; string(got) != want {
		t.Errorf("secrets calls = %q, want %q", got, want)
	}
}

func TestResolveGitHubAppsRefusesAgentTierPrivateKey(t *testing.T) {
	dir := t.TempDir()
	script := "#!/bin/sh\nprintf '%s' '{\"key\":\"AGENT_APP_KEY\",\"tier\":\"agent\"}'\n"
	if err := testexec.WriteFile(filepath.Join(dir, "secrets"), []byte(script), 0o755); err != nil {
		t.Fatalf("write fake secrets: %v", err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	apps := GitHubApps{
		Implement: GitHubApp{AppID: "1", PrivateKeySecret: "AGENT_APP_KEY"},
		Review:    GitHubApp{AppID: "2", PrivateKey: "review-key"},
	}

	_, err := ResolveGitHubApps(apps)

	if want := "github_apps.implement.private_key_secret: the App private key it names is readable by agent-tier callers; move it to a daemon-only store"; err == nil || err.Error() != want {
		t.Errorf("ResolveGitHubApps error = %v, want %q", err, want)
	}
}

// An App key pasted where private_key_secret's name goes is named in no refusal of the secrets
// path: the setting is named, and the key stands as keyNameShown, as provider_keys' does. Made up
// of letters, digits and underscores it passes as a name. Rows: no secrets command on PATH, a
// secrets command that fails echoing what it was asked for, and one whose status is not one.
func TestAPrivateKeySecretRefusalNamesNoKey(t *testing.T) {
	const pasted = "madeUp_appKey_pasted_0123456789Zz"
	for name, tc := range map[string]struct{ script, want string }{
		"no secrets command": {"",
			"github_apps.implement.private_key_secret: the secrets command is not on PATH, so the secretsd key it names cannot be read"},
		"a failing secrets command that echoes the name": {"#!/bin/sh\necho \"no secret named $2\" >&2\nexit 3\n",
			"github_apps.implement.private_key_secret: secrets get [the key name] --no-request failed (exit 3): no secret named [the key name]"},
		"a status that is not one": {"#!/bin/sh\necho \"$2\"\n",
			`github_apps.implement.private_key_secret: secrets get [the key name] --no-request printed an unparsable status (expected {"key","tier"})`},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			if tc.script != "" {
				if err := testexec.WriteFile(filepath.Join(dir, "secrets"), []byte(tc.script), 0o755); err != nil {
					t.Fatalf("write fake secrets: %v", err)
				}
			}
			t.Setenv("PATH", dir+string(os.PathListSeparator)+"/usr/bin:/bin")
			_, err := ResolveGitHubApps(GitHubApps{
				Implement: GitHubApp{AppID: "1", PrivateKeySecret: pasted},
				Review:    GitHubApp{AppID: "2", PrivateKey: "review-key"},
			})
			if err == nil || err.Error() != tc.want {
				t.Fatalf("ResolveGitHubApps error = %v, want %q", err, tc.want)
			}
			for i := 0; i+10 <= len(pasted); i++ {
				if strings.Contains(err.Error(), pasted[i:i+10]) {
					t.Fatalf("the refusal %q holds %q of the pasted key", err, pasted[i:i+10])
				}
			}
		})
	}
}

// `worker_stream_port` defaults to one past `port` (resolveDaemonConfig, config.ts), which is why
// it has to move with a file that moves `port`.
func TestWorkerStreamPortDefaultsToOnePastPort(t *testing.T) {
	cfg, err := Load(writeConfigFile(t, minimalFile+"port: 20000\n"), noEnv)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.WorkerStreamPort != 20001 {
		t.Errorf("WorkerStreamPort = %d, want 20001", cfg.WorkerStreamPort)
	}
	if cfg.DaemonURL != "http://127.0.0.1:20000" {
		t.Errorf("DaemonURL = %q, want the loopback URL on the file's port", cfg.DaemonURL)
	}
}

func TestEndpointURLKeepsAPath(t *testing.T) {
	for _, tc := range []struct {
		key, value string
	}{
		{"envoy_url", "https://envoy.example/tenant"},
		{"nats_urls", "nats://nats.example:4222/tenant"},
	} {
		t.Run(tc.key, func(t *testing.T) {
			got, err := endpointURL(tc.value, tc.key)
			if err != nil {
				t.Fatalf("endpointURL: %v", err)
			}
			if got.Path != "/tenant" {
				t.Errorf("path = %q, want /tenant", got.Path)
			}
		})
	}
}

// The nats_urls lists the unquoted-item, mixing and address rules leave alone load: a quoted item,
// tagged or not, and a block list carrying a user name (neither is split at a comma), an all-ws and
// an all-nats list, the quoted password a withNATSPassword row writes, and a bracketed IPv6 address
// with a port beside a host that names none.
func TestNatsURLsThatLoad(t *testing.T) {
	for _, tc := range []struct {
		name, line string
		want       []string
	}{
		{"a quoted item with a user name", `nats_urls: ["nats://127.0.0.1:4222", "nats://madeUpNatsUser@127.0.0.1:4223"]` + "\n",
			[]string{"nats://127.0.0.1:4222", "nats://madeUpNatsUser@127.0.0.1:4223"}},
		{"a block list with a user name", "nats_urls:\n  - nats://127.0.0.1:4222\n  - nats://madeUpNatsUser@127.0.0.1:4223\n",
			[]string{"nats://127.0.0.1:4222", "nats://madeUpNatsUser@127.0.0.1:4223"}},
		{"an all-ws list", "nats_urls: [ws://127.0.0.1:8080, wss://127.0.0.1:8443]\n", []string{"ws://127.0.0.1:8080", "wss://127.0.0.1:8443"}},
		{"an all-nats list", "nats_urls: [nats://127.0.0.1:4222, tls://127.0.0.1:4223]\n", []string{"nats://127.0.0.1:4222", "tls://127.0.0.1:4223"}},
		{"a quoted password", withNATSPassword("madeUpNatsPassword", "127.0.0.1:4222"), []string{"nats://legion:madeUpNatsPassword" + "@127.0.0.1:4222"}},
		{"a tagged quoted item with a user name", `nats_urls: ["nats://127.0.0.1:4222", !!str "nats://madeUpNatsUser@127.0.0.1:4223"]` + "\n",
			[]string{"nats://127.0.0.1:4222", "nats://madeUpNatsUser@127.0.0.1:4223"}},
		{"a bracketed IPv6 address and a host with no port", `nats_urls: ["nats://[::1]:4222", "nats://127.0.0.1"]` + "\n",
			[]string{"nats://[::1]:4222", "nats://127.0.0.1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := Load(writeConfigFile(t, strings.Replace(minimalFile, "nats_urls: [nats://127.0.0.1:4222]\n", tc.line, 1)), noEnv)
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			if !slices.Equal(cfg.NatsURLs, tc.want) {
				t.Fatalf("NatsURLs = %q, want %q", cfg.NatsURLs, tc.want)
			}
		})
	}
}

// A file whose YAML does not parse is refused naming the line yaml.v3 names, and none of yaml.v3's
// message, which can quote the file's text: in an unquoted flow item, a credential holding a comma
// and then a `*` reads as an alias, and yaml.v3 quotes the letters, digits, `_` and `-` after the
// `*` as the name of an anchor it does not know. Every loader that parses YAML refuses so: the boot
// load, `legion config check`'s, the controller's and a pod file's. A message that names a line
// keeps that line alone.
func TestAFileWhoseYAMLDoesNotParsePrintsNoneOfIt(t *testing.T) {
	const password = "madeUpNatsHead,*madeUpAliasRun0123456789,madeUpNatsTail"
	aliased := "nats_urls: [nats://legion:" + password + "@127.0.0.1:4222]\n"
	loaders := map[string]func(path string) error{
		"Load":              func(path string) error { _, err := Load(path, noEnv); return err },
		"LoadForValidation": func(path string) error { _, err := LoadForValidation(path, noEnv); return err },
		"LoadController":    func(path string) error { _, err := LoadController(path, ""); return err },
		"ReadPodFile":       func(path string) error { _, err := ReadPodFile(path); return err },
	}
	for name, load := range loaders {
		t.Run(name, func(t *testing.T) {
			err := load(writeConfigFile(t, aliased))
			if err == nil {
				t.Fatalf("%s loaded a file whose YAML does not parse", name)
			}
			for i := 0; i+10 <= len(password); i++ {
				if run := password[i : i+10]; strings.Contains(err.Error(), run) {
					t.Errorf("%s's refusal holds %q, a run of the made-up password: %v", name, run, err)
					break
				}
			}
			if !strings.Contains(err.Error(), "the YAML does not parse") {
				t.Errorf("%s = %v, want a refusal saying the YAML does not parse", name, err)
			}
		})
	}
	_, err := Load(writeConfigFile(t, "nats_urls: [nats://127.0.0.1:4222\n"), noEnv)
	if err == nil || !regexp.MustCompile(`: the YAML does not parse at line [0-9]+$`).MatchString(err.Error()) {
		t.Fatalf("Load of an unclosed list = %v, want the line yaml.v3 names and nothing else of its message", err)
	}
}

func TestLoadRefuses(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
		env  func(string) string
		want string
	}{
		{
			name: "postgres_dsn absent from the file and the environment",
			body: "project: DEMO\nstate_dir: /var/lib/legion\n",
			want: "postgres_dsn is required (or set LEGION_POSTGRES_DSN)",
		},
		{
			name: "postgres_dsn present but blank",
			body: "project: DEMO\nstate_dir: /var/lib/legion\npostgres_dsn: \"  \"\n",
			want: "postgres_dsn is required (or set LEGION_POSTGRES_DSN)",
		},
		{
			name: "project absent",
			body: "state_dir: /var/lib/legion\npostgres_dsn: postgres://legion@127.0.0.1:5432/legion\n",
			want: "project is required",
		},
		{
			name: "state_dir absent",
			body: "project: DEMO\npostgres_dsn: postgres://legion@127.0.0.1:5432/legion\n",
			want: "state_dir is required",
		},
		{
			name: "admission_cap zero",
			body: minimalFile + "admission_cap: 0\n",
			want: "admission_cap must be a positive integer",
		},
		{
			name: "admission_cap negative",
			body: minimalFile + "admission_cap: -1\n",
			want: "admission_cap must be a positive integer",
		},
		{
			name: "github_session_rest_budget zero",
			body: minimalFile + "github_session_rest_budget: 0\n",
			want: "github_session_rest_budget must be a positive integer",
		},
		{
			name: "github_session_rest_budget negative",
			body: minimalFile + "github_session_rest_budget: -1\n",
			want: "github_session_rest_budget must be a positive integer",
		},
		{
			name: "github_session_rest_budget fractional",
			body: minimalFile + "github_session_rest_budget: 1.5\n",
			want: "github_session_rest_budget must be an integer",
		},
		{
			name: "github_session_rest_budget not a number",
			body: minimalFile + "github_session_rest_budget: many\n",
			want: "github_session_rest_budget must be an integer",
		},
		{
			name: "github_session_rest_budget quoted",
			body: minimalFile + "github_session_rest_budget: \"731\"\n",
			want: "github_session_rest_budget must be an integer",
		},
		{
			name: "omp_invocation not a string",
			body: minimalFile + "omp_invocation: [mise]\n",
			want: "omp_invocation must be a string",
		},
		{
			name: "omp_invocation blank",
			body: minimalFile + "omp_invocation: \"  \"\n",
			want: "omp_invocation must not be empty",
		},
		{
			name: "omp_launch_prefix a string rather than argv",
			body: minimalFile + "omp_launch_prefix: env OMP_PROFILE=legion\n",
			want: "omp_launch_prefix must be an array of non-empty strings",
		},
		{
			name: "omp_launch_prefix with an empty argument",
			body: minimalFile + "omp_launch_prefix: [env, \"\"]\n",
			want: "omp_launch_prefix must be an array of non-empty strings",
		},
		{
			name: "instructions blank",
			body: minimalFile + "instructions: \"\"\n",
			want: "instructions must not be empty",
		},
		{
			name: "daemon_url not a URL",
			body: minimalFile + "daemon_url: 127.0.0.1:13370\n",
			want: "daemon_url must be a valid URL",
		},
		{
			name: "daemon_url with a query string",
			body: minimalFile + "daemon_url: http://127.0.0.1:13370/?x=1\n",
			want: "daemon_url must not include a query string or fragment",
		},
		// Every refusal of a nats_urls entry names it by its position alone, never by any of its
		// text: a query can hold a token, and a credential holding a "/", "?", "#", space or comma
		// ends url.Parse's authority early or is no userinfo it reads, so its password's head reads
		// as the port, a token written as the user parses with its head as the host, and nothing
		// that removes a URL's userinfo finds the credential to cut.
		{
			name: "nats_urls entry with a query string",
			body: strings.Replace(minimalFile, "nats_urls: [nats://127.0.0.1:4222]\n",
				`nats_urls: ["nats://127.0.0.1:4222?token=madeUpNatsQueryToken"]`+"\n", 1),
			want: `nats_urls entry 1 must not include a query string or fragment; use URL userinfo or a secret for credentials`,
		},
		{
			name: "nats_urls entry with a fragment",
			body: strings.Replace(minimalFile, "nats_urls: [nats://127.0.0.1:4222]\n",
				`nats_urls: ["nats://127.0.0.1:4222#fragment"]`+"\n", 1),
			want: `nats_urls entry 1 must not include a query string or fragment; use URL userinfo or a secret for credentials`,
		},
		{
			name: "nats_urls entry whose password holds a /, second in the list",
			body: strings.Replace(minimalFile, "nats_urls: [nats://127.0.0.1:4222]\n",
				withNATSPassword("madeUpNatsPassword/abc", "127.0.0.1:4222", "nats://127.0.0.1:4222"), 1),
			want: `nats_urls entry 2 must be a valid URL`,
		},
		{
			name: "nats_urls entry whose password holds a ?",
			body: strings.Replace(minimalFile, "nats_urls: [nats://127.0.0.1:4222]\n",
				withNATSPassword("madeUpNatsPassword?abc", "127.0.0.1:4222"), 1),
			want: `nats_urls entry 1 must be a valid URL`,
		},
		{
			name: "nats_urls entry whose password holds a #",
			body: strings.Replace(minimalFile, "nats_urls: [nats://127.0.0.1:4222]\n",
				withNATSPassword("madeUpNatsPassword#abc", "127.0.0.1:4222"), 1),
			want: `nats_urls entry 1 must be a valid URL`,
		},
		{
			name: "nats_urls entry whose password holds a space",
			body: strings.Replace(minimalFile, "nats_urls: [nats://127.0.0.1:4222]\n",
				withNATSPassword("madeUpNatsPassword abc", "127.0.0.1:4222"), 1),
			want: `nats_urls entry 1 must be a valid URL`,
		},
		{
			name: "nats_urls entry whose password holds a comma",
			body: strings.Replace(minimalFile, "nats_urls: [nats://127.0.0.1:4222]\n",
				withNATSPassword("madeUpNatsPassword,abc", "127.0.0.1:4222"), 1),
			want: `nats_urls entry 1 cannot be read: it holds a comma, which the NATS client reads as a list of servers: list each server as its own nats_urls entry, and write a comma in a credential percent-encoded (%2C)`,
		},
		{
			// Two servers in one entry: before, the entry loaded and the NATS client split it, and it
			// is refused with the comma's reason, which says how to list them.
			name: "nats_urls entry that lists two servers",
			body: strings.Replace(minimalFile, "nats_urls: [nats://127.0.0.1:4222]\n",
				`nats_urls: ["nats://127.0.0.1:4222,nats://127.0.0.1:4223"]`+"\n", 1),
			want: `nats_urls entry 1 cannot be read: it holds a comma, which the NATS client reads as a list of servers: list each server as its own nats_urls entry, and write a comma in a credential percent-encoded (%2C)`,
		},
		{
			// Two servers with a space after the comma, which endpointURL alone refuses as no valid
			// URL: the comma is tested first, so the reason still says how to list them.
			name: "nats_urls entry that lists two servers with a space after the comma",
			body: strings.Replace(minimalFile, "nats_urls: [nats://127.0.0.1:4222]\n",
				`nats_urls: ["nats://127.0.0.1:4222, nats://127.0.0.1:4223"]`+"\n", 1),
			want: `nats_urls entry 1 cannot be read: it holds a comma, which the NATS client reads as a list of servers: list each server as its own nats_urls entry, and write a comma in a credential percent-encoded (%2C)`,
		},
		{
			// An unquoted flow list splits a credential at its comma into two entries before any
			// entry holds a comma, the made-up token's head the first entry's host. The second,
			// unquoted and carrying a user name, is refused by position, whatever its scheme.
			name: "nats_urls unquoted list that splits a credential at its comma",
			body: strings.Replace(minimalFile, "nats_urls: [nats://127.0.0.1:4222]\n",
				"nats_urls: [nats://madeUpNatsTokenHead,nats://madeUpNatsTokenTail@127.0.0.1:4222]\n", 1),
			want: `nats_urls entry 2 carries a user name or password in an unquoted [...] list item; quote it, or write the list as a block list`,
		},
		{
			name: "nats_urls unquoted list that splits a credential at its comma, a foreign scheme after it",
			body: strings.Replace(minimalFile, "nats_urls: [nats://127.0.0.1:4222]\n",
				"nats_urls: [nats://madeUpNatsTokenHead,x://madeUpNatsTokenTail@127.0.0.1:4222]\n", 1),
			want: `nats_urls entry 2 carries a user name or password in an unquoted [...] list item; quote it, or write the list as a block list`,
		},
		{
			// Quoted, the same two entries pass the unquoted-item rule; the list's tail rule still
			// refuses the second for its scheme.
			name: "nats_urls quoted list whose later entry carries a user name and a foreign scheme",
			body: strings.Replace(minimalFile, "nats_urls: [nats://127.0.0.1:4222]\n",
				`nats_urls: ["nats://madeUpNatsTokenHead", "x://madeUpNatsTokenTail@127.0.0.1:4222"]`+"\n", 1),
			want: `nats_urls entry 2 cannot be read: it carries a user name or password and names none of the schemes nats, tls, ws and wss, as the part after a comma in a credential does once the list is split on its commas; in a nats or tls list such a URL connected before, but a credential split there has its head dialled and printed as a host: name the URL's scheme, and write a comma in a credential percent-encoded (%2C)`,
		},
		{
			// The NATS client refuses a list that mixes websocket and other servers at boot; the
			// loader refuses it first, by position.
			name: "nats_urls list that mixes nats and ws",
			body: strings.Replace(minimalFile, "nats_urls: [nats://127.0.0.1:4222]\n",
				`nats_urls: ["nats://127.0.0.1:4222", "ws://127.0.0.1:8080"]`+"\n", 1),
			want: `nats_urls entry 2 cannot be read: the list mixes websocket (ws, wss) and other (nats, tls) schemes, which the NATS client refuses; list servers of one kind`,
		},
		{
			// A websocket entry whose path stops parsing once decoded, as the NATS client's handshake
			// decodes it: it loaded before and the daemon's connect then refused it; the loader now
			// refuses it with natsurl's reason.
			name: "nats_urls websocket entry whose path stops parsing once decoded",
			body: strings.Replace(minimalFile, "nats_urls: [nats://127.0.0.1:4222]\n",
				`nats_urls: ["ws://127.0.0.1:4222/%25zz"]`+"\n", 1),
			want: `nats_urls entry 1 cannot be read: its path does not parse once decoded, as the NATS client's websocket handshake decodes it; write a "%" in its path as %2525`,
		},
		{
			name: "nats_urls entry naming a token that holds a / as its user",
			body: strings.Replace(minimalFile, "nats_urls: [nats://127.0.0.1:4222]\n",
				`nats_urls: ["nats://madeUpNatsToken/abc@127.0.0.1:4222"]`+"\n", 1),
			want: `nats_urls entry 1 cannot be read: an "@" stands after its host, as it does where a credential in its userinfo holds a "/", "?" or "#"; write such a credential percent-encoded`,
		},
		{
			// A plain item written with an explicit tag is split at its commas as an untagged one is,
			// so it is refused as unquoted (yaml.v3 gives it TaggedStyle, no quoting bit).
			name: "nats_urls tagged plain item that carries a user name",
			body: strings.Replace(minimalFile, "nats_urls: [nats://127.0.0.1:4222]\n",
				"nats_urls: [nats://127.0.0.1:4222, !!str nats://madeUpNatsUser@127.0.0.1:4223]\n", 1),
			want: `nats_urls entry 2 carries a user name or password in an unquoted [...] list item; quote it, or write the list as a block list`,
		},
		// An entry whose host and port the NATS client cannot dial loaded, and boot failed on it with
		// the dial's error; it is refused by position, without a lookup or a dial.
		{
			name: "nats_urls entry with a port past 65535",
			body: strings.Replace(minimalFile, "nats_urls: [nats://127.0.0.1:4222]\n",
				`nats_urls: ["nats://127.0.0.1:65536"]`+"\n", 1),
			want: `nats_urls entry 1 cannot be read: its host and port are no address the NATS client can dial; write an IPv6 host in brackets ([::1]:4222), and a port from 1 to 65535 or none`,
		},
		{
			name: "nats_urls entry with three colons in its authority",
			body: strings.Replace(minimalFile, "nats_urls: [nats://127.0.0.1:4222]\n",
				`nats_urls: ["nats://127.0.0.1:4222", "nats://127.0.0.1:4222:4333"]`+"\n", 1),
			want: `nats_urls entry 2 cannot be read: its host and port are no address the NATS client can dial; write an IPv6 host in brackets ([::1]:4222), and a port from 1 to 65535 or none`,
		},
		{
			name: "nats_urls entry naming an IPv6 address and a port without brackets",
			body: strings.Replace(minimalFile, "nats_urls: [nats://127.0.0.1:4222]\n",
				`nats_urls: ["nats://::1:4222"]`+"\n", 1),
			want: `nats_urls entry 1 cannot be read: its host and port are no address the NATS client can dial; write an IPv6 host in brackets ([::1]:4222), and a port from 1 to 65535 or none`,
		},
		// An entry that is empty or no string is refused by its position, with none of its text.
		{
			name: "nats_urls empty entry",
			body: strings.Replace(minimalFile, "nats_urls: [nats://127.0.0.1:4222]\n",
				`nats_urls: ["nats://127.0.0.1:4222", ""]`+"\n", 1),
			want: `nats_urls entry 2 must be a non-empty string`,
		},
		{
			name: "nats_urls entry that is no string",
			body: strings.Replace(minimalFile, "nats_urls: [nats://127.0.0.1:4222]\n",
				"nats_urls: [nats://127.0.0.1:4222, 4222]\n", 1),
			want: `nats_urls entry 2 must be a non-empty string`,
		},
		{
			name: "envoy_url with a query string",
			body: minimalFile + "envoy_url: https://envoy.example?access_token=token\n",
			want: "envoy_url must not include a query string or fragment; use URL userinfo or a secret for credentials",
		},
		{
			name: "envoy_url with a fragment",
			body: minimalFile + "envoy_url: https://envoy.example#fragment\n",
			want: "envoy_url must not include a query string or fragment; use URL userinfo or a secret for credentials",
		},
		// A made-up token holding a "/", written as the user: url.Parse ends the authority at the
		// "/", so the token's head reads as the host and the "@" stands in the path. Each key refuses
		// it, naming the key and quoting none of it.
		{
			name: "envoy_url naming a token that holds a / as its user",
			body: minimalFile + "envoy_url: https://madeUpEnvoyToken/rest@envoy.example\n",
			want: `envoy_url cannot be read: an "@" stands after its host, as it does where a credential in its userinfo holds a "/", "?" or "#"; write such a credential percent-encoded`,
		},
		{
			name: "daemon_url naming a token that holds a / as its user",
			body: minimalFile + "daemon_url: http://madeUpDaemonToken/rest@127.0.0.1:13370\n",
			want: `daemon_url cannot be read: an "@" stands after its host, as it does where a credential in its userinfo holds a "/", "?" or "#"; write such a credential percent-encoded`,
		},
		{
			name: "dispatch_url naming a token that holds a / as its user",
			body: strings.Replace(minimalFile, "dispatch_url: http://127.0.0.1:8080\n", "dispatch_url: http://madeUpDispatchToken/rest@127.0.0.1:8080\n", 1),
			want: `dispatch_url cannot be read: an "@" stands after its host, as it does where a credential in its userinfo holds a "/", "?" or "#"; write such a credential percent-encoded`,
		},
		{
			name: "worker_stream_port zero",
			body: minimalFile + "worker_stream_port: 0\n",
			want: "worker_stream_port must be a positive integer",
		},
		{
			name: "worker_stream_port past the TCP range",
			body: minimalFile + "worker_stream_port: 65536\n",
			want: "worker_stream_port must be at most 65535",
		},
		{
			name: "worker_stream_port equal to port",
			body: minimalFile + "worker_stream_port: 13370\n",
			want: "worker_stream_port must differ from port (both 13370)",
		},
		{
			name: "worker_stream_port defaulting past the TCP range",
			body: minimalFile + "port: 65535\n",
			want: "worker_stream_port defaults to port + 1 (65536), which is not a valid TCP port; set worker_stream_port",
		},
		{
			name: "worker_boot_timeout_seconds zero",
			body: minimalFile + "worker_boot_timeout_seconds: 0\n",
			want: "worker_boot_timeout_seconds must be a positive integer",
		},
		{
			name: "worker_boot_timeout_seconds past the timer bound",
			body: minimalFile + "worker_boot_timeout_seconds: 2147484\n",
			want: "worker_boot_timeout_seconds must be at most 2147483",
		},
		{
			name: "worker_boot_timeout_seconds not an integer",
			body: minimalFile + "worker_boot_timeout_seconds: 1.5\n",
			want: "worker_boot_timeout_seconds must be an integer",
		},
		{
			name: "worker_boot_registration_deadline_intervals negative",
			body: minimalFile + "worker_boot_registration_deadline_intervals: -3\n",
			want: "worker_boot_registration_deadline_intervals must be a positive integer",
		},
		{
			name: "the registration deadline past the timer bound",
			body: minimalFile + "worker_boot_timeout_seconds: 2147483\nworker_boot_registration_deadline_intervals: 2\n",
			want: "worker_boot_timeout_seconds * worker_boot_registration_deadline_intervals must be at most 2147483",
		},
		{
			// A count carries no bound of its own, so the product is judged by division: this
			// many intervals times the default 120-second timeout is a negative number of
			// seconds, which a multiplied check would have found at most the bound.
			name: "the registration deadline's intervals wrap the product",
			body: minimalFile + "worker_boot_registration_deadline_intervals: 9223372036854775807\n",
			want: "worker_boot_timeout_seconds * worker_boot_registration_deadline_intervals must be at most 2147483",
		},
		{
			name: "worker_rpc_timeout_seconds zero",
			body: minimalFile + "worker_rpc_timeout_seconds: 0\n",
			want: "worker_rpc_timeout_seconds must be a positive integer",
		},
		{
			name: "worker_stop_timeout_seconds past the timer bound",
			body: minimalFile + "worker_stop_timeout_seconds: 9999999\n",
			want: "worker_stop_timeout_seconds must be at most 2147483",
		},
		{
			name: "tree_stop_timeout_seconds zero",
			body: minimalFile + "tree_stop_timeout_seconds: 0\n",
			want: "tree_stop_timeout_seconds must be a positive integer",
		},
		{
			name: "slow_command_timeout_seconds zero",
			body: minimalFile + "slow_command_timeout_seconds: 0\n",
			want: "slow_command_timeout_seconds must be a positive integer",
		},
		{
			name: "probe_interval_seconds zero",
			body: minimalFile + "probe_interval_seconds: 0\n",
			want: "probe_interval_seconds must be a positive integer",
		},
		{
			name: "probe_interval_seconds past the timer bound",
			body: minimalFile + "probe_interval_seconds: 2147484\n",
			want: "probe_interval_seconds must be at most 2147483",
		},
		{
			name: "controller_wake_interval_seconds zero",
			body: minimalFile + "controller_wake_interval_seconds: 0\n",
			want: "controller_wake_interval_seconds must be a positive integer",
		},
		{
			name: "controller_wake_interval_seconds past the timer bound",
			body: minimalFile + "controller_wake_interval_seconds: 2147484\n",
			want: "controller_wake_interval_seconds must be at most 2147483",
		},
		{
			name: "launch_failure_limit zero",
			body: minimalFile + "launch_failure_limit: 0\n",
			want: "launch_failure_limit must be a positive integer",
		},
		{
			name: "prompt_failure_limit not an integer",
			body: minimalFile + "prompt_failure_limit: three\n",
			want: "prompt_failure_limit must be an integer",
		},
		{
			name: "prompt_retire_limit negative",
			body: minimalFile + "prompt_retire_limit: -2\n",
			want: "prompt_retire_limit must be a positive integer",
		},
		{
			name: "operator_token_file blank",
			body: minimalFile + "operator_token_file: \" \"\n",
			want: "operator_token_file must not be empty",
		},
		{
			name: "envoy_url not a URL",
			body: minimalFile + "envoy_url: envoy-listener\n",
			want: "envoy_url must be a valid URL",
		},
		{
			name: "nats_urls a scalar",
			body: minimalFile + "nats_urls: nats://127.0.0.1:4222\n",
			want: "nats_urls must be an array of non-empty strings",
		},
		{
			name: "nats_urls holding something that is not a URL",
			body: minimalFile + "nats_urls: [nats://127.0.0.1:4222, nats-host]\n",
			want: `nats_urls entry 2 must be a valid URL`,
		},
		{
			name: "envoy_token_file blank",
			body: minimalFile + "envoy_token_file: \"\"\n",
			want: "envoy_token_file must not be empty",
		},
		{
			name: "nats_nkey_seed_file blank",
			body: minimalFile + "nats_nkey_seed_file: \"\"\n",
			want: "nats_nkey_seed_file must not be empty",
		},
		{
			// `secrets` in a pane reads its config and sops's age identity from the pane's own XDG
			// home, which is the daemon's isolated one: it cannot decrypt there, and handing it the
			// age identity would hand every pane every agent-tier secret on the box.
			name: "omp_launch_prefix running secrets",
			body: minimalFile + "omp_launch_prefix: [secrets, ANTHROPIC_API_KEY, --]\n",
			want: `omp_launch_prefix runs "secrets", which cannot decrypt inside a Go pane (its XDG home is isolated); name the keys in provider_keys instead`,
		},
		{
			name: "omp_launch_prefix running secrets by its path",
			body: minimalFile + "omp_launch_prefix: [/home/legion/.local/bin/secrets, ANTHROPIC_API_KEY, --]\n",
			want: `omp_launch_prefix runs "secrets", which cannot decrypt inside a Go pane (its XDG home is isolated); name the keys in provider_keys instead`,
		},
		{
			// A deployment names each secret per environment (GEMINI_API_KEY_TESTS) while OMP reads
			// the provider's own variable (GEMINI_API_KEY), so the one shape says both.
			name: "provider_keys as a list",
			body: minimalFile + "provider_keys: [GEMINI_API_KEY_TESTS]\n",
			want: "provider_keys must be a mapping of the variable OMP reads to the key that holds it (a secretsd key, or file:/abs/path under runtime tmux; under runtime kubernetes, a key of the providers Secret), e.g. {GEMINI_API_KEY: GEMINI_API_KEY_TESTS}",
		},
		{
			name: "provider_keys a scalar",
			body: minimalFile + "provider_keys: GEMINI_API_KEY_TESTS\n",
			want: "provider_keys must be a mapping of the variable OMP reads to the key that holds it (a secretsd key, or file:/abs/path under runtime tmux; under runtime kubernetes, a key of the providers Secret), e.g. {GEMINI_API_KEY: GEMINI_API_KEY_TESTS}",
		},
		// A refusal of a provider key's variable or value names its entry by position, or by the
		// variable it is for, never its text: what is refused can be the provider's key itself,
		// pasted where a name goes, and `legion stop` prints this error as it is.
		{
			name: "provider_keys with a variable that is not a variable name",
			body: minimalFile + "provider_keys: {GEMINI_API_KEY: GEMINI_API_KEY_TESTS, 1PASSWORD: ONEPASSWORD_TESTS}\n",
			want: `provider_keys entry 2: its key (the variable OMP reads) must be an upper-case environment variable name (upper-case letters, digits, and underscores, not starting with a digit)`,
		},
		{
			name: "provider_keys with a provider's key pasted where the variable goes",
			body: minimalFile + "provider_keys: {\"madeUp-provider-key-0123456789abcdef\": GEMINI_API_KEY_TESTS}\n",
			want: `provider_keys entry 1: its key (the variable OMP reads) must be an upper-case environment variable name (upper-case letters, digits, and underscores, not starting with a digit)`,
		},
		{
			// A key made only of letters, digits and underscores, which a shell takes as a variable
			// name: it would become the entry's name in every line about it, so it is refused for its
			// lowercase letters.
			name: "provider_keys with a name-shaped provider's key pasted where the variable goes",
			body: minimalFile + "provider_keys: {GEMINI_API_KEY: GEMINI_API_KEY_TESTS, MadeUpProviderKey0123456789abcdefXYZ: OPENAI_API_KEY_TESTS}\n",
			want: `provider_keys entry 2: its key (the variable OMP reads) must be an upper-case environment variable name (upper-case letters, digits, and underscores, not starting with a digit)`,
		},
		{
			name: "provider_keys with a command where the secretsd key goes",
			body: minimalFile + "provider_keys: {GEMINI_API_KEY: \"secrets get GEMINI_API_KEY_TESTS\"}\n",
			want: `provider_keys value for GEMINI_API_KEY (the key that holds it) must be an environment variable name (letters, digits, and underscores, not starting with a digit), or file: and an absolute path`,
		},
		{
			name: "provider_keys with a provider's key pasted where the secretsd key goes",
			body: minimalFile + "provider_keys: {GEMINI_API_KEY: \"madeUp-provider-key-0123456789abcdef\"}\n",
			want: `provider_keys value for GEMINI_API_KEY (the key that holds it) must be an environment variable name (letters, digits, and underscores, not starting with a digit), or file: and an absolute path`,
		},
		{
			name: "provider_keys naming a file by a relative path",
			body: minimalFile + "provider_keys: {GEMINI_API_KEY: \"file:keys/gemini\"}\n",
			want: `provider_keys value for GEMINI_API_KEY names a file by a path that is not absolute; write file:/abs/path`,
		},
		{
			// A made-up nkey seed pasted after `file:` where the path goes: the refusal is the
			// whole text, so it holds none of it.
			name: "provider_keys with a seed pasted where the file's path goes",
			body: minimalFile + "provider_keys: {GEMINI_API_KEY: \"file:SUAMADEUPPASTEDSEEDSHAPE0123456789ABCDEFGHIJKLMNOPQRSTUV\"}\n",
			want: `provider_keys value for GEMINI_API_KEY names a file by a path that is not absolute; write file:/abs/path`,
		},
		{
			name: "provider_keys with a secretsd key that is not a string",
			body: minimalFile + "provider_keys: {GEMINI_API_KEY: [GEMINI_API_KEY_TESTS]}\n",
			want: `provider_keys value for GEMINI_API_KEY (the key that holds it) must be a string`,
		},
		{
			name: "provider_keys naming one variable twice",
			body: minimalFile + "provider_keys: {GEMINI_API_KEY: GEMINI_API_KEY_TESTS, GEMINI_API_KEY: GEMINI_API_KEY_PROD}\n",
			want: "provider_keys names GEMINI_API_KEY twice",
		},
		{
			name: "admission_cap not an integer",
			body: minimalFile + "admission_cap: four\n",
			want: "admission_cap must be an integer",
		},
		{
			name: "LEGION_ADMISSION_CAP not a positive integer",
			body: minimalFile,
			env:  envMap(map[string]string{"LEGION_ADMISSION_CAP": "zero"}),
			want: "LEGION_ADMISSION_CAP must be a positive integer",
		},
		{
			name: "port outside the TCP range",
			body: minimalFile + "port: 70000\n",
			want: "port must be a valid TCP port (1-65535)",
		},
		{
			name: "tossed worker_cap",
			body: minimalFile + "worker_cap: 3\n",
			want: "unknown key worker_cap: the running-worker cap no longer exists (LEGION-208 Requirement 8)",
		},
		{
			name: "tossed resync_interval_seconds",
			body: minimalFile + "resync_interval_seconds: 600\n",
			want: "unknown key resync_interval_seconds: the mirror of Dispatch and GitHub as truth, and resync's drift healing, no longer exist (LEGION-208 Design, \"Ported, and tossed\")",
		},
		{
			name: "migration-only dispatch_mcp_url",
			body: minimalFile + "dispatch_mcp_url: https://dispatch.example/mcp\n",
			want: wantDispatchMcpURLMessage,
		},
		{
			name: "migration-only dispatch_project",
			body: minimalFile + "dispatch_project: DEMO\n",
			want: wantDispatchProjectMessage,
		},
		{
			name: "migration-only board_project_ids",
			body: minimalFile + "board_project_ids: [1]\n",
			want: wantBoardProjectIDsMessage,
		},
		{
			name: "migration-only repos",
			body: minimalFile + "repos: {DEMO: acme/widgets}\n",
			want: wantReposMessage,
		},
		{
			name: "migration-only app_logins",
			body: minimalFile + "app_logins: [legion-implementer]\n",
			want: wantAppLoginsMessage,
		},
		{
			name: "migration-only worker_budget",
			body: minimalFile + "worker_budget: 6\n",
			want: wantWorkerBudgetMessage,
		},
		{
			name: "gates.merge",
			body: minimalFile + "gates:\n  design: root-issues\n  merge: code-owners\n",
			want: wantGatesMergeMessage,
		},
		{
			name: "unknown member of gates",
			body: minimalFile + "gates: {frobnicate: 1}\n",
			want: "unknown key gates.frobnicate",
		},
		{
			name: "gates is not a mapping",
			body: minimalFile + "gates: root-issues\n",
			want: "gates must be a mapping",
		},
		{
			name: "a typo",
			body: minimalFile + "prot: 1\n",
			want: "unknown key prot",
		},
		{
			name: "an unknown runtime name",
			body: minimalFile + "runtime: docker\n",
			want: "runtime must be 'tmux' or 'kubernetes'",
		},
		{
			name: "a runtime mapping with two keys",
			body: minimalFile + "runtime: {kubernetes: {namespace: legion}, tmux: {}}\n",
			want: "runtime accepts tmux, kubernetes, or a mapping with the single key kubernetes or tmux",
		},
		{
			name: "a runtime mapping with another single key",
			body: minimalFile + "runtime: {podman: {}}\n",
			want: "runtime accepts tmux, kubernetes, or a mapping with the single key kubernetes or tmux",
		},
		{
			name: "a runtime.tmux block that is not a mapping",
			body: minimalFile + "runtime: {tmux: [pane_env]}\n",
			want: "runtime.tmux must be a mapping",
		},
		{
			name: "an unknown member of runtime.tmux",
			body: minimalFile + "runtime: {tmux: {session_store: pvc}}\n",
			want: "unknown key runtime.tmux.session_store",
		},
		{
			name: "runtime.tmux.pane_env a list",
			body: minimalFile + "runtime: {tmux: {pane_env: [ELAN_HOME]}}\n",
			want: "runtime.tmux.pane_env must be a mapping of variable name to value",
		},
		{
			name: "runtime.tmux.pane_env naming something that is not a variable",
			body: minimalFile + "runtime: {tmux: {pane_env: {1ELAN: /opt/elan}}}\n",
			want: `runtime.tmux.pane_env entry 1: its key must be an environment variable name (letters, digits, and underscores, not starting with a digit)`,
		},
		{
			// A credential pasted where a variable name goes, a made-up one: the refusal names the
			// entry by its position and quotes none of it.
			name: "runtime.tmux.pane_env with a credential pasted as a variable",
			body: minimalFile + "runtime: {tmux: {pane_env: {ELAN_HOME: /opt/elan, \"madeUp-pane-credential-0123456789\": x}}}\n",
			want: `runtime.tmux.pane_env entry 2: its key must be an environment variable name (letters, digits, and underscores, not starting with a digit)`,
		},
		{
			// The runtime composes every pane's PATH: the daemon's own behind its launcher directory.
			name: "runtime.tmux.pane_env naming PATH",
			body: minimalFile + "runtime: {tmux: {pane_env: {PATH: /usr/bin}}}\n",
			want: "runtime.tmux.pane_env names PATH, which the runtime composes for every pane (the daemon's own PATH behind its launcher directory)",
		},
		{
			// A value on tmux's command line is visible to every process on the host; a secret
			// reaches a pane as a file.
			name: "runtime.tmux.pane_env naming a credential",
			body: minimalFile + "runtime: {tmux: {pane_env: {LEDGER_TOKEN: hunter2}}}\n",
			want: "runtime.tmux.pane_env entry 1 names a credential-shaped variable: a secret reaches a pane as a file (provider_keys), never as a value on tmux's command line",
		},
		{
			name: "runtime.tmux.pane_env naming one variable twice",
			body: minimalFile + "runtime: {tmux: {pane_env: {ELAN_HOME: /opt/elan, ELAN_HOME: /srv/elan}}}\n",
			want: "runtime.tmux.pane_env entry 2 names a variable an earlier entry names",
		},
		{
			name: "runtime.tmux.pane_env with a value that is not a string",
			body: minimalFile + "runtime: {tmux: {pane_env: {ELAN_HOME: [/opt/elan]}}}\n",
			want: "runtime.tmux.pane_env entry 1: its value must be a string",
		},
		{
			name: "runtime.tmux.pane_env with a null value",
			body: minimalFile + "runtime: {tmux: {pane_env: {ELAN_HOME: null}}}\n",
			want: "runtime.tmux.pane_env entry 1: its value must be a string",
		},
		{
			// A credential made only of letters, digits and underscores passes the name rule; with
			// a null value the refusal names the entry by position and quotes none of it.
			name: "runtime.tmux.pane_env with a token-shaped name and a null value",
			body: minimalFile + "runtime: {tmux: {pane_env: {ELAN_HOME: /opt/elan, madeUp_pane_credential_0123456789: null}}}\n",
			want: "runtime.tmux.pane_env entry 2: its value must be a string",
		},
		{
			// PI_CONFIG_FILES separates its overlays with `:`, so it could not name this path.
			name: "runtime.tmux.pi_config_files naming a path holding the separator",
			body: minimalFile + "runtime: {tmux: {pi_config_files: [/etc/legion/a.yml, /etc/legion:operator/overlay.yml]}}\n",
			want: "runtime.tmux.pi_config_files entry 2 holds `:`, which separates the overlays PI_CONFIG_FILES names",
		},
		{
			name: "hooks that is not a list",
			body: minimalFile + "hooks: 5\n",
			want: "hooks must be an array",
		},
		{
			name: "a hook that is not a mapping",
			body: minimalFile + "hooks: [5]\n",
			want: "hooks[0] must be a mapping",
		},
		{
			name: "a hook with an unknown member",
			body: aHook("{name: stuck, on: work_back, every: 1, roles: [tester], prompts: Words.}"),
			want: "unknown key hooks[0].prompts",
		},
		{
			name: "a hook with no name",
			body: aHook("{on: work_back, every: 1, roles: [tester], prompt: Words.}"),
			want: "hooks[0].name is required: the hook's own name, which every prompt it publishes carries",
		},
		{
			name: "a hook whose name is empty",
			body: aHook(`{name: "", on: work_back, every: 1, roles: [tester], prompt: Words.}`),
			want: "hooks[0].name must not be empty",
		},
		{
			name: "two hooks of one name",
			body: aHook("{name: stuck, on: work_back, every: 1, roles: [tester], prompt: Words.}, " +
				"{name: stuck, on: work_back, every: 2, roles: [reviewer], prompt: More words.}"),
			want: `hooks[1].name is "stuck", which hooks[0] already carries: a hook is named once, and its name is what every prompt it publishes carries`,
		},
		{
			// A name of the role grammar has a name's shape too (nameShape), so it is named.
			name: "two hooks of one name of the role grammar",
			body: aHook("{name: work-back, on: work_back, every: 1, roles: [tester], prompt: Words.}, " +
				"{name: work-back, on: work_back, every: 2, roles: [reviewer], prompt: More words.}"),
			want: `hooks[1].name is "work-back", which hooks[0] already carries: a hook is named once, and its name is what every prompt it publishes carries`,
		},
		{
			name: "two hooks of one name of no name's shape",
			body: aHook("{name: Work Back, on: work_back, every: 1, roles: [tester], prompt: Words.}, " +
				"{name: Work Back, on: work_back, every: 2, roles: [reviewer], prompt: More words.}"),
			want: `hooks[1].name is the name hooks[0] already carries: a hook is named once, and its name is what every prompt it publishes carries`,
		},
		{
			name: "a hook that stands on no event",
			body: aHook("{name: stuck, every: 1, roles: [tester], prompt: Words.}"),
			want: "hooks[0].on is required: the event the hook stands on",
		},
		{
			name: "a hook whose event is empty",
			body: aHook(`{name: stuck, on: "", every: 1, roles: [tester], prompt: Words.}`),
			want: "hooks[0].on must not be empty",
		},
		{
			name: "a hook on an event the daemon does not have",
			body: aHook("{name: stuck, on: revuew_rounds, every: 1, roles: [tester], prompt: Words.}"),
			want: `hooks[0].on is "revuew_rounds", which is no event the daemon has (work_back)`,
		},
		{
			name: "a hook with no every",
			body: aHook("{name: stuck, on: work_back, roles: [tester], prompt: Words.}"),
			want: "hooks[0].every is required: the hook fires on every nth move back it selects",
		},
		{
			name: "a hook that fires every nothing",
			body: aHook("{name: stuck, on: work_back, every: 0, roles: [tester], prompt: Words.}"),
			want: "hooks[0].every must be a positive whole number: the hook fires on every nth move back it selects",
		},
		{
			name: "a hook that fires every negative number",
			body: aHook("{name: stuck, on: work_back, every: -1, roles: [tester], prompt: Words.}"),
			want: "hooks[0].every must be a positive whole number: the hook fires on every nth move back it selects",
		},
		{
			name: "a hook whose every is no whole number",
			body: aHook("{name: stuck, on: work_back, every: 2.5, roles: [tester], prompt: Words.}"),
			want: "hooks[0].every must be a positive whole number: the hook fires on every nth move back it selects",
		},
		{
			name: "a hook whose every is a string",
			body: aHook(`{name: stuck, on: work_back, every: "5", roles: [tester], prompt: Words.}`),
			want: "hooks[0].every must be a positive whole number: the hook fires on every nth move back it selects",
		},
		{
			name: "a hook with no roles",
			body: aHook("{name: stuck, on: work_back, every: 1, prompt: Words.}"),
			want: "hooks[0].roles is required: the hook puts its words in front of the roles it names",
		},
		{
			name: "a hook whose roles are the empty list",
			body: aHook("{name: stuck, on: work_back, every: 1, roles: [], prompt: Words.}"),
			want: "hooks[0].roles names no role: the hook puts its words in front of the roles it names",
		},
		{
			name: "a hook naming a role that is not a Legion role",
			body: aHook("{name: stuck, on: work_back, every: 1, roles: [reviewr], prompt: Words.}"),
			want: `hooks[0].roles names "reviewr", which is not a Legion role (architect, planner, implementer, tester, reviewer, merger)`,
		},
		{
			name: "a hook naming the architect",
			body: aHook("{name: stuck, on: work_back, every: 1, roles: [architect], prompt: Words.}"),
			want: "hooks[0].roles names the architect, which no hook writes to: the daemon's own wake to an architect is a notice",
		},
		{
			name: "a hook whose moves are a word other than any",
			body: aHook("{name: stuck, on: work_back, every: 1, moves: every, roles: [tester], prompt: Words.}"),
			want: "hooks[0].moves must be an array of the moves back it selects, or the word any",
		},
		{
			name: "a hook whose moves are a mapping",
			body: aHook("{name: stuck, on: work_back, every: 1, moves: {reviewing: implementing}, roles: [tester], prompt: Words.}"),
			want: "hooks[0].moves must be an array of the moves back it selects, or the word any",
		},
		{
			name: "a hook whose moves are the empty list",
			body: aHook("{name: stuck, on: work_back, every: 1, moves: [], roles: [tester], prompt: Words.}"),
			want: "hooks[0].moves names no move back: write any, or leave the key out, to select every move back",
		},
		{
			name: "a hook naming a move the daemon does not count",
			body: aHook("{name: stuck, on: work_back, every: 1, moves: [reviewing-implementing, testing-testing], roles: [tester], prompt: Words.}"),
			want: `hooks[0].moves entry 2 is no move the daemon counts: a move is written "<from>-<to>", two different workflow phases`,
		},
		{
			name: "a hook with both prompt and prompt_file",
			body: aHook("{name: stuck, on: work_back, every: 1, roles: [tester], prompt: Words., prompt_file: hooks/stuck.md}"),
			want: "hooks[0] names prompt and prompt_file: the hook's words are written in the key, or read from a file, never both",
		},
		{
			name: "a hook with neither prompt nor prompt_file",
			body: aHook("{name: stuck, on: work_back, every: 1, roles: [tester]}"),
			want: "hooks[0] names neither prompt nor prompt_file: a hook carries the words it puts in front of its roles",
		},
		{
			name: "a hook whose prompt is empty",
			body: aHook(`{name: stuck, on: work_back, every: 1, roles: [tester], prompt: "  "}`),
			want: "hooks[0].prompt must not be empty",
		},
		{
			name: "a hook whose prompt_file is empty",
			body: aHook(`{name: stuck, on: work_back, every: 1, roles: [tester], prompt_file: ""}`),
			want: "hooks[0].prompt_file must not be empty",
		},
		{
			name: "a root that is not a mapping",
			body: "- project: demo\n",
			want: "config file root must be a mapping",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := tc.env
			if env == nil {
				env = noEnv
			}
			_, err := Load(writeConfigFile(t, tc.body), env)
			if err == nil {
				t.Fatalf("Load succeeded, want error %q", tc.want)
			}
			if err.Error() != tc.want {
				t.Errorf("Load error = %q, want %q", err.Error(), tc.want)
			}
		})
	}
}

// A hook may not name the architect among its roles, beside a role it may name. The refusal is a
// hookRoleRefusal: the key that names the role, the first hook's `roles`, and the role it names,
// the architect, read as values rather than as the words of its sentence.
func TestLoadRefusesAHookNamingTheArchitect(t *testing.T) {
	t.Parallel()
	_, err := Load(writeConfigFile(t, aHook("{name: stuck, on: work_back, every: 1, roles: [tester, architect], prompt: Words.}")), noEnv)
	var refused *hookRoleRefusal
	if !errors.As(err, &refused) {
		t.Fatalf("Load error = %v, want a hookRoleRefusal", err)
	}
	if refused.field != "hooks[0].roles" || refused.role != claim.RoleArchitect {
		t.Errorf("Load refused field %q and role %q, want hooks[0].roles and %s", refused.field, refused.role, claim.RoleArchitect)
	}
}

func TestLoadReadsPostgresDSNFromTheEnvironment(t *testing.T) {
	env := envMap(map[string]string{"LEGION_POSTGRES_DSN": "postgres://legion@db:5432/legion"})

	fromEnv, err := Load(writeConfigFile(t, strings.Replace(minimalFile, "postgres_dsn: postgres://legion@127.0.0.1:5432/legion\n", "", 1)), env)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if fromEnv.PostgresDSN != "postgres://legion@db:5432/legion" {
		t.Errorf("PostgresDSN = %q, want the environment's value", fromEnv.PostgresDSN)
	}

	fileWins, err := Load(writeConfigFile(t, minimalFile), env)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if fileWins.PostgresDSN != "postgres://legion@127.0.0.1:5432/legion" {
		t.Errorf("PostgresDSN = %q, want the file's value", fileWins.PostgresDSN)
	}
}

// A postgres_dsn whose made-up password leaves part of itself after pgx's user part (a password
// holding an unencoded "@", one holding an "@" and then a "/", or a "/" after digits) is refused by
// the key it came from, the file's or LEGION_POSTGRES_DSN, and no part of the password is printed.
func TestLoadRefusesAPostgresDSNWhosePasswordSpills(t *testing.T) {
	const fileDSN = "postgres_dsn: postgres://legion@127.0.0.1:5432/legion\n"
	for name, tc := range map[string]struct{ dsn, spilled string }{
		"a password holding an @":             {"postgres://legion:madeuphead0123" + "@madeuptail0123@db.invalid:5432/legion", "madeuptail"},
		"a password holding an @ and then /":  {"postgres://legion:madeuphead0123" + "@madeuptail0123/zqtwo@db.invalid:5432/legion", "madeuptail"},
		"a password holding a / after digits": {"postgres://legion:48213579/madeuptail0123" + "@db.invalid:5432/legion", "48213579"},
	} {
		for key, load := range map[string]func() error{
			"postgres_dsn": func() error {
				_, err := Load(writeConfigFile(t, strings.Replace(minimalFile, fileDSN, "postgres_dsn: '"+tc.dsn+"'\n", 1)), noEnv)
				return err
			},
			"LEGION_POSTGRES_DSN": func() error {
				_, err := Load(writeConfigFile(t, strings.Replace(minimalFile, fileDSN, "", 1)), envMap(map[string]string{"LEGION_POSTGRES_DSN": tc.dsn}))
				return err
			},
		} {
			t.Run(name+"/"+key, func(t *testing.T) {
				err := load()
				if err == nil || !strings.HasPrefix(err.Error(), key+` cannot be read: it holds an "@" after its user name and password`) {
					t.Fatalf("Load = %v, want a refusal naming %s", err, key)
				}
				for _, part := range []string{tc.spilled, "madeuphead", "madeuptail"} {
					if strings.Contains(err.Error(), part) {
						t.Errorf("Load = %v, which holds %q", err, part)
					}
				}
			})
		}
	}
}

func TestLoadReadsAdmissionCapFromTheEnvironment(t *testing.T) {
	env := envMap(map[string]string{"LEGION_ADMISSION_CAP": "2"})

	fromEnv, err := Load(writeConfigFile(t, minimalFile), env)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if fromEnv.AdmissionCap != 2 {
		t.Errorf("AdmissionCap = %d, want 2 from the environment", fromEnv.AdmissionCap)
	}

	fileWins, err := Load(writeConfigFile(t, minimalFile+"admission_cap: 7\n"), env)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if fileWins.AdmissionCap != 7 {
		t.Errorf("AdmissionCap = %d, want 7 from the file", fileWins.AdmissionCap)
	}
}

// A rate of 0 turns the pacing off, so it is the one wake pacing value the loader takes at zero:
// the burst is how many wakes may leave at once, and a burst of none would release nothing.
func TestLoadAcceptsAWakeRateOfZero(t *testing.T) {
	cfg, err := Load(writeConfigFile(t, minimalFile+"worker_wakes_per_minute: 0\n"), noEnv)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.WorkerWakesPerMinute != 0 {
		t.Errorf("WorkerWakesPerMinute = %d, want 0: the file turns the pacing off", cfg.WorkerWakesPerMinute)
	}
}

// Every refused wake pacing value names its own key, which is what an operator reading
// `legion config check` needs: which of the two the daemon would not take. The assertion
// is on the key's name rather than the sentence, so rewording a refusal is no test change.
func TestLoadRefusesAWakePacingValueNamingItsKey(t *testing.T) {
	for _, tc := range []struct{ name, line, key string }{
		{"a rate below zero", "worker_wakes_per_minute: -1", "worker_wakes_per_minute"},
		{"a rate that is not a whole number", "worker_wakes_per_minute: 2.5", "worker_wakes_per_minute"},
		{"a burst of zero", "worker_wake_burst: 0", "worker_wake_burst"},
		{"a burst below zero", "worker_wake_burst: -1", "worker_wake_burst"},
		{"a burst that is not a whole number", "worker_wake_burst: 2.5", "worker_wake_burst"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Load(writeConfigFile(t, minimalFile+tc.line+"\n"), noEnv)
			if err == nil {
				t.Fatalf("Load succeeded, want a refusal naming %s", tc.key)
			}
			if !strings.Contains(err.Error(), tc.key) {
				t.Errorf("Load error = %q, want it to name %s", err.Error(), tc.key)
			}
		})
	}
}

func TestLoadReadsRuntimeAsItsDiscriminator(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
		want string
	}{
		{name: "absent", body: minimalFile, want: "tmux"},
		{name: "the tmux scalar", body: minimalFile + "runtime: tmux\n", want: "tmux"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := Load(writeConfigFile(t, tc.body), noEnv)
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			if cfg.Runtime.Name != tc.want || cfg.Runtime.Kubernetes != nil {
				t.Errorf("Runtime = %+v, want %q and no kubernetes block", cfg.Runtime, tc.want)
			}
		})
	}
}

// Every top-level key of the earlier schema (38 keys, nats_daemon_nkey_seed_file among them since
// #1494) plus the new postgres_dsn, the wake pacing's two keys, the daemon's Dispatch broker's
// two and nats_daemon_service_token_file, and the class it is in. No shipped key may fall through
// to the typo refusal, and none is accepted without being modelled, but for a warned key, which is
// accepted, read for nothing, and answered with a warning rather than a refusal.
func TestLoadClassifiesEveryShippedKey(t *testing.T) {
	const (
		modelled  = "modelled"
		tossed    = "tossed"
		migration = "migration-only"
		// warned is a key the loader accepts and ignores, keeping its warning (config.warnedKeys).
		warned = "warned"
		// kubernetesOnly is a modelled key the tmux file this test loads refuses by name.
		kubernetesOnly = "kubernetes-only"
	)
	for _, tc := range []struct {
		key   string
		line  string
		class string
		want  string
		// wantPrefix, where set, replaces want: the refusal must start with it, and the reason that
		// follows is the message's own wording.
		wantPrefix string
	}{
		{key: "project", class: modelled},
		{key: "state_dir", class: modelled},
		{key: "postgres_dsn", class: modelled},
		{key: "port", line: "port: 13370", class: modelled},
		{key: "bind", line: "bind: 127.0.0.1", class: modelled},
		{key: "advertise_host", line: "advertise_host: legion-daemon.legion.svc", class: kubernetesOnly, want: "advertise_host is not used when runtime is tmux: every pane dials the daemon's own unix socket; remove advertise_host"},
		{key: "runtime", line: "runtime: tmux", class: modelled},
		{key: "admission_cap", line: "admission_cap: 4", class: modelled},

		{key: "daemon_url", line: "daemon_url: http://127.0.0.1:13370", class: modelled},
		{key: "instructions", line: "instructions: /etc/legion/instructions.md", class: modelled},
		{key: "plan_guidance", line: "plan_guidance: /etc/legion/plan-guidance.md", class: modelled},
		{key: "omp_invocation", line: "omp_invocation: mise x github:acme/omp@1 -- omp", class: modelled},
		{key: "omp_launch_prefix", line: "omp_launch_prefix: [env, OMP_PROFILE=legion]", class: modelled},
		{key: "worker_stream_port", line: "worker_stream_port: 13371", class: modelled},
		{key: "worker_boot_timeout_seconds", line: "worker_boot_timeout_seconds: 120", class: modelled},
		{key: "worker_boot_registration_deadline_intervals", line: "worker_boot_registration_deadline_intervals: 3", class: modelled},
		{key: "worker_rpc_timeout_seconds", line: "worker_rpc_timeout_seconds: 5", class: modelled},
		{key: "worker_stop_timeout_seconds", line: "worker_stop_timeout_seconds: 10", class: modelled},
		{key: "tree_stop_timeout_seconds", line: "tree_stop_timeout_seconds: 60", class: modelled},
		{key: "slow_command_timeout_seconds", line: "slow_command_timeout_seconds: 300", class: modelled},
		{key: "envoy_url", line: "envoy_url: http://127.0.0.1:9020", class: modelled},
		{key: "envoy_token_file", line: "envoy_token_file: /var/run/legion/ENVOY_TOKEN", class: modelled},
		{key: "nats_nkey_seed_file", line: "nats_nkey_seed_file: /var/run/legion/NATS_NKEY_SEED", class: modelled},
		{key: "nats_daemon_nkey_seed_file", line: "nats_daemon_nkey_seed_file: /var/run/legion/NATS_DAEMON_NKEY_SEED", class: modelled},
		{key: "nats_daemon_service_token_file", line: "nats_daemon_service_token_file: /var/run/secrets/legion/nats-token", class: modelled},
		{key: "nats_urls", line: "nats_urls: [nats://127.0.0.1:4222]", class: modelled},
		{key: "operator_token_file", line: "operator_token_file: /var/run/legion/OPERATOR_TOKEN", class: modelled},
		{key: "worker_wakes_per_minute", line: "worker_wakes_per_minute: 8", class: modelled},
		{key: "worker_wake_burst", line: "worker_wake_burst: 1", class: modelled},
		{key: "controller_turn_bound_minutes", line: "controller_turn_bound_minutes: 90", class: modelled},
		{key: "controller_session_max_age_hours", line: "controller_session_max_age_hours: 72", class: modelled},

		{key: "dispatch_url", line: "dispatch_url: https://dispatch.example", class: modelled},
		{key: "dispatch_token_file", line: "dispatch_token_file: /var/run/legion/DISPATCH_TOKEN", class: modelled},
		{key: "dispatch_token_broker", line: "dispatch_token_broker: true", class: kubernetesOnly, want: "dispatch_token_broker is not used when runtime is tmux: a tmux daemon has no pod identity to trade at the secrets broker; remove dispatch_token_broker"},
		{key: "dispatch_token_transition_file", line: "dispatch_token_transition_file: /var/run/legion/DISPATCH_TOKEN_TRANSITION", class: kubernetesOnly, want: "dispatch_token_transition_file is not used when runtime is tmux: it holds the shared Dispatch token a pod built before dispatch_token_broker gets, and a tmux daemon starts no pod; remove dispatch_token_transition_file"},
		{key: "projects", line: "projects: {DEMO: {}}", class: modelled},
		{key: "gates", line: "gates: {design: off}", class: modelled},
		{key: "github_apps", line: "github_apps: {implement: {app_id: \"1\", private_key: key}, review: {app_id: \"2\", private_key: key}}", class: modelled},
		{key: "linger_hours", line: "linger_hours: 72", class: modelled},
		{key: "production_check_hours", line: "production_check_hours: 336", class: modelled},
		{key: "pod_update_grace_minutes", line: "pod_update_grace_minutes: 30", class: modelled},
		{key: "review_round_cap", line: "review_round_cap: 3", class: modelled},
		{key: "worker_silence_minutes", line: "worker_silence_minutes: 45", class: modelled},
		{key: "worker_background_hours", line: "worker_background_hours: 6", class: modelled},
		{
			key: "max_fix_attempts", line: "max_fix_attempts: 3", class: warned,
			want: "setting max_fix_attempts changes nothing: nothing counts fix attempts any more, no CI verdict sends work back on its own (what a settlement names is told to the roles that work the issue), and the architect decides when to stop; remove max_fix_attempts from legion.yaml. review_round_cap is the one cap left on an issue's review rounds, and it moves nothing: after that many counted review rounds (recordRound in internal/workflow/review.go counts them, less the conflict rounds) the daemon posts a message on the issue, sends the architect a pr-blocked notice and prompts each agent of the task's implementation, testing and review steps to agree on one list of the open findings, once for each value the cap holds, and the work goes on (dispatch://INFRA-956 R4)",
		},
		{
			key: "pod_update_retask_hours", line: "pod_update_retask_hours: 1", class: warned,
			want: "setting pod_update_retask_hours changes nothing: no update round asks a worker again, since the round publishes its ask once to each role's topic rather than queueing it as a task, and the round ends at its bound whatever the roles answer; remove pod_update_retask_hours from legion.yaml, where pod_update_grace_minutes is the round's one bound (dispatch://INFRA-2981 R7)",
		},
		{
			key: "pod_update_notice_hours", line: "pod_update_notice_hours: 4", class: warned,
			want: "setting pod_update_notice_hours changes nothing: the controller is told of an update round that outlives its bound once that bound has passed, on no clock of its own; remove pod_update_notice_hours from legion.yaml, where pod_update_grace_minutes, measured from the round's opening, is that bound (dispatch://INFRA-2981 R6)",
		},
		{key: "capabilities", line: `capabilities: {decided: {secrets: "dispatch://LEGION-205 enrolls pods later"}}`, class: modelled},
		{key: "hooks", line: "hooks: [{name: stuck, on: work_back, every: 5, roles: [implementer], prompt: Say what is in your way.}]", class: modelled},

		{
			key: "worker_cap", line: "worker_cap: 10", class: tossed,
			want: "unknown key worker_cap: the running-worker cap no longer exists (LEGION-208 Requirement 8)",
		},
		{
			key: "worker_idle_retire_seconds", line: "worker_idle_retire_seconds: 600", class: tossed,
			want: "unknown key worker_idle_retire_seconds: an idle window retires no worker: it releases the worker's issue pod, and the key for it is runtime.kubernetes.idle_release (idle_minutes, backstop_minutes), which suspends every claim of the released pod with the source released and brings them back on the next wake (INFRA-945)",
		},
		{
			key: "resync_interval_seconds", line: "resync_interval_seconds: 600", class: tossed,
			want: "unknown key resync_interval_seconds: the mirror of Dispatch and GitHub as truth, and resync's drift healing, no longer exist (LEGION-208 Design, \"Ported, and tossed\")",
		},
		{
			key: "max_recursion_depth", line: "max_recursion_depth: 8", class: tossed,
			want: "unknown key max_recursion_depth: no agent starts a worker or an architect: the daemon starts every phase worker and every child's architect, one per issue, and the admission cap bounds how many issues run, so there is no spawn recursion to bound",
		},

		{key: "dispatch_mcp_url", line: "dispatch_mcp_url: https://dispatch.example/mcp", class: migration, want: wantDispatchMcpURLMessage},
		{key: "dispatch_project", line: "dispatch_project: DEMO", class: migration, want: wantDispatchProjectMessage},
		{key: "board_project_ids", line: "board_project_ids: [1]", class: migration, want: wantBoardProjectIDsMessage},
		{key: "repos", line: "repos: {DEMO: acme/widgets}", class: migration, want: wantReposMessage},
		{key: "app_logins", line: "app_logins: [legion-implementer]", class: migration, want: wantAppLoginsMessage},
		{key: "worker_budget", line: "worker_budget: 6", class: migration, want: wantWorkerBudgetMessage},
	} {
		t.Run(tc.key, func(t *testing.T) {
			body := minimalFile
			if tc.line != "" {
				body += tc.line + "\n"
			}

			cfg, err := Load(writeConfigFile(t, body), noEnv)

			switch tc.class {
			case modelled:
				if err != nil {
					t.Fatalf("Load: %v", err)
				}
				if len(cfg.Warnings) != 0 {
					t.Errorf("Load warned %+v, want no warning for a modelled key", cfg.Warnings)
				}
			case warned:
				if err != nil {
					t.Fatalf("Load: %v, want the key accepted with a warning", err)
				}
				if len(cfg.Warnings) != 1 || !strings.Contains(cfg.Warnings[0], tc.key) {
					t.Fatalf("Load warned %+v, want the one warning for %s", cfg.Warnings, tc.key)
				}
				if line := cfg.Warnings[0]; line != tc.want {
					t.Errorf("the warning reads %q, want %q", line, tc.want)
				}
			default:
				if err == nil {
					t.Fatalf("Load succeeded, want error %q", tc.want+tc.wantPrefix)
				}
				if tc.wantPrefix != "" {
					if !strings.HasPrefix(err.Error(), tc.wantPrefix) {
						t.Errorf("Load error = %q, want a refusal starting %q", err.Error(), tc.wantPrefix)
					}
				} else if err.Error() != tc.want {
					t.Errorf("Load error = %q, want %q", err.Error(), tc.want)
				}
			}
		})
	}
}

// A file carrying max_fix_attempts loads, and every other key of it loads with it: the warned key
// is read for nothing, so nothing it says and nothing beside it changes. A value of any shape
// passes, since no value is read. The keys that genuinely no longer exist stay refusals
// (TestLoadClassifiesEveryShippedKey's tossed class), which is what keeps the two kinds apart.
func TestAWarnedKeyLoadsWithEveryOtherValueIntact(t *testing.T) {
	for _, line := range []string{"max_fix_attempts: 3", "max_fix_attempts: nonsense", "max_fix_attempts: null"} {
		t.Run(line, func(t *testing.T) {
			body := minimalFile + "review_round_cap: 7\nadmission_cap: 9\n" + line + "\n"

			cfg, err := Load(writeConfigFile(t, body), noEnv)
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			if cfg.ReviewRoundCap != 7 || cfg.AdmissionCap != 9 || cfg.Project != "DEMO" {
				t.Errorf("review_round_cap = %d, admission_cap = %d, project = %q; want 7, 9 and DEMO",
					cfg.ReviewRoundCap, cfg.AdmissionCap, cfg.Project)
			}
			if len(cfg.Warnings) != 1 || !strings.Contains(cfg.Warnings[0], "max_fix_attempts") {
				t.Fatalf("Load warned %+v, want the one max_fix_attempts warning", cfg.Warnings)
			}
			for _, want := range []string{"max_fix_attempts", "nothing counts fix attempts", "no CI verdict sends work back on its own",
				"the architect decides when to stop", "review_round_cap"} {
				if !strings.Contains(cfg.Warnings[0], want) {
					t.Errorf("the warning %q does not say %q", cfg.Warnings[0], want)
				}
			}
		})
	}
}

// advertise_host is the host of every pod's `--connect tcp://<host>:<port>`, which the shim reads as
// a URL (shim.ParseAddress, internal/shim/config.go) and refuses with anything beyond a host and a
// port, and the daemon adds the port itself (shimAddress, internal/daemon/daemon.go). So the loader
// refuses, by its exact message, every value that is not an IP address or a DNS name: under
// runtime: kubernetes, the one runtime that reads advertise_host, so no other refusal can stand in
// for this one, rather than `legion config check` passing a file no pod boots on. The refusal
// quotes no value: a URL with a made-up user name and password pasted there is a row.
func TestAdvertiseHostMustBeABareHost(t *testing.T) {
	const refused = "advertise_host must be an IP address or a DNS name, with no scheme, port, path or brackets: the daemon adds worker_stream_port itself"
	for _, tc := range []struct{ name, yaml, want string }{
		{"a scheme", "http://legion-daemon.legion.svc", refused},
		{"a port", "legion-daemon.legion.svc:13371", refused},
		{"brackets", `"[::1]"`, refused},
		{"an underscore", "legion_daemon.legion.svc", refused},
		{"a path", "legion-daemon.legion.svc/x", refused},
		{"a trailing slash", "legion-daemon.legion.svc/", refused},
		{"a user", "legion@legion-daemon.legion.svc", refused},
		{"a query", `"legion-daemon.legion.svc?x"`, refused},
		{"a fragment", `"legion-daemon.legion.svc#x"`, refused},
		{"a space", `"legion daemon"`, refused},
		{"a space inside a DNS name", `"legion daemon.legion.svc"`, refused},
		{"a zoned IPv6 address", `"fe80::1%eth0"`, refused},
		{"a URL with a made-up user name and password", `"http://madeUpHostUser0123:` + `madeUpHostPassword0123@legion-daemon.legion.svc"`, refused},
		{"a dotted capital I", "nas.\u0130nternal.example", `advertise_host must be an IP address or an ASCII DNS name; it holds a character that is not ASCII`},
		{"a Kelvin sign", "\u212Aube.example", `advertise_host must be an IP address or an ASCII DNS name; it holds a character that is not ASCII`},
		// A non-ASCII host behind a made-up user name and password: refused before the shape check,
		// and named by the key alone.
		{"a non-ASCII URL with userinfo", `"https://madeUpAsciiUser0123:` + `madeUpAsciiPassword0123@dash.ex` + "\u00e4" + `mple"`,
			`advertise_host must be an IP address or an ASCII DNS name; it holds a character that is not ASCII`},
		{"blank", `""`, "advertise_host must not be empty"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := LoadForValidation(writeConfigFile(t, kubernetesFile+"advertise_host: "+tc.yaml+"\n"), noEnv)
			if err == nil || err.Error() != tc.want {
				t.Fatalf("LoadForValidation error = %v, want %q", err, tc.want)
			}
		})
	}
}

// A bare host name and a bare IP address, IPv6 included, both pass under runtime: kubernetes, the
// one runtime that reads advertise_host.
func TestAdvertiseHostAcceptsABareHostOrIPAddress(t *testing.T) {
	for _, tc := range []struct{ name, value string }{
		{"a DNS name", "legion-daemon.legion.svc"},
		{"a mixed-case DNS name", "Legion-Daemon.Legion.SVC"},
		{"an IPv4 address", "192.0.2.10"},
		{"a bare IPv6 address", "2001:db8::1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := LoadForValidation(writeConfigFile(t, kubernetesFile+"advertise_host: "+tc.value+"\n"), noEnv)
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			if cfg.AdvertiseHost != tc.value {
				t.Errorf("AdvertiseHost = %q, want %q", cfg.AdvertiseHost, tc.value)
			}
		})
	}
}

func TestLoadNamesAFileItCannotRead(t *testing.T) {
	path := filepath.Join(t.TempDir(), "absent.yaml")

	_, err := Load(path, noEnv)

	if err == nil {
		t.Fatal("Load succeeded on an absent file")
	}
	if !strings.Contains(err.Error(), path) {
		t.Errorf("Load error = %q, want it to name %s", err.Error(), path)
	}
}

// `capabilities.decided` records the operator's decision on a deployment capability, by name, with
// the reason the daemon's report then shows in the gap's place (capabilities.Deployment). A name
// the daemon does not measure from its deployment is refused naming the ones it does, and a blank
// reason is refused: it would record nothing. Nothing is refused for being decided while present —
// the report calls such a decision moot.
func TestLoadReadsCapabilityDecisions(t *testing.T) {
	t.Run("every decidable name, with its reason", func(t *testing.T) {
		cfg, err := Load(writeConfigFile(t, minimalFile+`capabilities:
  decided:
    secrets: "dispatch://LEGION-205 enrolls pods later"
    model-fallback: one model route, nothing to fall back to
    resource-limits: "one tree per node; the pool's floor sizes it"
    pool-capacity: "the pool is sized for the trees; the probe waits for room"
`), noEnv)
		if err != nil {
			t.Fatalf("Load: %v", err)
		}
		want := map[capabilities.Name]string{
			capabilities.Secrets:        "dispatch://LEGION-205 enrolls pods later",
			capabilities.ModelFallback:  "one model route, nothing to fall back to",
			capabilities.ResourceLimits: "one tree per node; the pool's floor sizes it",
			capabilities.PoolCapacity:   "the pool is sized for the trees; the probe waits for room",
		}
		if !reflect.DeepEqual(cfg.Capabilities.Decided, want) {
			t.Errorf("Capabilities.Decided = %#v, want %#v", cfg.Capabilities.Decided, want)
		}
	})
	t.Run("no block, and an empty one", func(t *testing.T) {
		for _, body := range []string{minimalFile, minimalFile + "capabilities:\n", minimalFile + "capabilities: {}\n", minimalFile + "capabilities: {decided: {}}\n"} {
			cfg, err := Load(writeConfigFile(t, body), noEnv)
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			if len(cfg.Capabilities.Decided) != 0 {
				t.Errorf("Capabilities.Decided = %#v, want none", cfg.Capabilities.Decided)
			}
		}
	})
	for _, tc := range []struct{ name, line, want string }{
		{"a name that is no deployment capability", `capabilities: {decided: {nonsense: "because"}}`, "unknown key capabilities.decided.nonsense: a decision may name secrets, model-fallback, resource-limits, pool-capacity or repository-cache-room"},
		{"an image row, which no decision covers", `capabilities: {decided: {browser: "no Chromium"}}`, "unknown key capabilities.decided.browser: a decision may name secrets, model-fallback, resource-limits, pool-capacity or repository-cache-room"},
		{"a blank reason", `capabilities: {decided: {secrets: "  "}}`, "capabilities.decided.secrets must not be empty"},
		{"a null reason", `capabilities: {decided: {secrets: }}`, "capabilities.decided.secrets must not be empty"},
		{"a reason that is not a string", `capabilities: {decided: {secrets: [a, b]}}`, "capabilities.decided.secrets must be a string"},
		{"a name twice", "capabilities:\n  decided:\n    secrets: a\n    secrets: b", "capabilities.decided names secrets twice"},
		{"decided not a mapping", `capabilities: {decided: secrets}`, "capabilities.decided must be a mapping of capability to reason"},
		{"a member beside decided", `capabilities: {present: {secrets: yes}}`, "unknown key capabilities.present"},
		{"the block not a mapping", `capabilities: [secrets]`, "capabilities must be a mapping"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Load(writeConfigFile(t, minimalFile+tc.line+"\n"), noEnv)
			if err == nil || err.Error() != tc.want {
				t.Fatalf("Load error = %v, want %q", err, tc.want)
			}
		})
	}
}

// An unknown key whose name has no key's shape (keyShape: the configuration's grammar, with no run
// of 8 hex digits, no run of 10 letters and digits that holds a digit and no run of 16 letters and
// digits) is named by its line alone, wherever it stands, so a credential pasted where a key goes
// prints nowhere: at the root, under a described mapping, under a project, under
// capabilities.decided, in a controller configuration, as a project's key, and as an entry of the
// lists keyed by a role, a pod or an
// experiment. The keys are made-up tokens in four shapes: one holding "-", longer than the 32
// characters an experiment's name takes, one holding upper-case letters, a lower-case hex token of
// 40 digits, and a lower-case base36 token of 34 characters with no run of hex digits; the last
// two fit the grammar. A key of the grammar is still named as written, and so is a short token of
// the grammar's letters (`abc_0123456`), the stated residual.
func TestAnUnknownKeyOfNoKeyShapeIsNamedByItsLine(t *testing.T) {
	load := func(path string) error { _, err := Load(path, noEnv); return err }
	validate := func(path string) error { _, err := LoadForValidation(path, noEnv); return err }
	controller := func(path string) error { _, err := LoadController(path, ""); return err }
	for _, token := range []string{"madeup-dash-token-0123456789-abcdefgh", "ghp_MadeUpToken0123456789abcdef", "deadbeefcafe0123456789abcdef0123456789ab", "kq7zm2xw9rt4pvn8ys3lgj5hk6mn7pq8rs"} {
		for name, tc := range map[string]struct {
			load        func(path string) error
			body, under string
		}{
			"the root":                     {load, minimalFile + token + ": 1\n", ", whose name"},
			"a described mapping":          {validate, kubernetesFile + "    " + token + ": 1\n", " under runtime.kubernetes, whose name"},
			"a project":                    {load, strings.Replace(minimalFile, "DEMO: {}", "DEMO: { "+token+": 1 }", 1), " under projects.DEMO, whose name"},
			"capabilities.decided":         {load, minimalFile + "capabilities: {decided: {" + token + ": because}}\n", " under capabilities.decided, whose name"},
			"the controller configuration": {controller, requiredControllerKeys + token + ": 1\n", ", whose name"},
			"worker_backends":              {load, minimalFile + "worker_backends: {" + token + ": claude}\n", " under worker_backends, whose name"},
			"role_config_files":            {load, minimalFile + "role_config_files: {" + token + ": [/etc/a.yml]}\n", " under role_config_files, whose name"},
			"worker_stall_backstop_hours":  {load, minimalFile + "worker_stall_backstop_hours: {" + token + ": 6}\n", " under worker_stall_backstop_hours, whose name"},
			"runtime.kubernetes.resources": {validate, kubernetesFile + "    resources: {" + token + ": {cpu: 1}}\n", " under runtime.kubernetes.resources, whose name"},
			"an experiment":                {load, strings.Replace(minimalFile, "DEMO: {}", "DEMO: { experiments: {"+token+": {variants: [{name: only}]}} }", 1), " under projects.DEMO.experiments, whose name"},
			"a project's key":              {load, strings.Replace(minimalFile, "DEMO: {}", token+": {}", 1), " under projects, whose name"},
		} {
			t.Run(name+"/"+token[:3], func(t *testing.T) {
				err := tc.load(writeConfigFile(t, tc.body))
				if err == nil || !regexp.MustCompile(`unknown key at line \d+`+regexp.QuoteMeta(tc.under)).MatchString(err.Error()) {
					t.Fatalf("the refusal is %v, want the key named by its line%s", err, tc.under)
				}
				for i := 0; i+10 <= len(token); i++ {
					if strings.Contains(err.Error(), token[i:i+10]) {
						t.Fatalf("the refusal %q holds %q of the key", err, token[i:i+10])
					}
				}
			})
		}
	}
	if _, err := Load(writeConfigFile(t, minimalFile+"dispach_url: x\n"), noEnv); err == nil || err.Error() != "unknown key dispach_url" {
		t.Fatalf("a typo of a key = %v, want it named as written", err)
	}
}

// A legion.yaml, a controller.yaml and a pod file that yaml.v3 cannot decode are refused in fixed
// words (yamlerr.Reason), never in yaml.v3's: a value written after a "*", here a made-up
// password, is an anchor yaml.v3's own error names.
func TestAFileYAMLCannotDecodeIsRefusedQuotingNothingOfIt(t *testing.T) {
	const credential = "madeUpYamlPassword0123"
	for name, tc := range map[string]struct {
		load func(path string) error
		want func(path string) string
	}{
		"legion.yaml": {func(path string) error { _, err := Load(path, noEnv); return err },
			func(path string) string { return "parse " + path + ": the YAML does not parse" }},
		"controller.yaml": {func(path string) error { _, err := LoadController(path, ""); return err },
			func(string) string { return "Invalid controller configuration: the YAML does not parse" }},
		"a pod file": {func(path string) error { _, err := ReadPodFile(path); return err },
			func(path string) string { return "parse " + path + ": the YAML does not parse" }},
	} {
		t.Run(name, func(t *testing.T) {
			path := writeConfigFile(t, "postgres_dsn: *"+credential+"\n")
			err := tc.load(path)
			if err == nil || err.Error() != tc.want(path) {
				t.Fatalf("the refusal is %v, want %q", err, tc.want(path))
			}
			for i := 0; i+7 <= len(credential); i++ {
				if strings.Contains(err.Error(), credential[i:i+7]) {
					t.Fatalf("the refusal %q holds %q of the value", err, credential[i:i+7])
				}
			}
		})
	}
}
