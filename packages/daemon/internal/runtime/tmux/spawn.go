package tmux

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/ghconfig"
	"github.com/sjawhar/legion/daemon/internal/ghrepo"
	"github.com/sjawhar/legion/daemon/internal/leakguard"
	"github.com/sjawhar/legion/daemon/internal/runtime"
	"github.com/sjawhar/legion/daemon/internal/runtime/shellprefix"
	"github.com/sjawhar/legion/daemon/internal/runtime/workerbin"
	"github.com/sjawhar/legion/daemon/internal/workspace"
)

// maxWindowNameLength bounds a window name well inside tmux's own limit
// (MAX_TMUX_WINDOW_NAME_LENGTH, runtime-tmux.ts).
const maxWindowNameLength = 160

// treeName is the window an issue's panes share: the key lowercased, or when too long, a prefix
// and a hash of the whole (treeName, runtime-tmux.ts).
func treeName(issue string) string {
	full := strings.ToLower(issue)
	if len(full) <= maxWindowNameLength {
		return full
	}
	sum := sha256.Sum256([]byte(full))
	suffix := hex.EncodeToString(sum[:])[:16]
	return full[:maxWindowNameLength-len(suffix)-1] + "-" + suffix
}

// controllerWindow is the window the daemon's own controller (`controller: daemon`) runs in, and
// the working directory under the state directory it starts in: it works on no issue, so it shares
// no issue's window, and no issue key, which always holds a `-`, is ever this name.
const controllerWindow = "controller"

// windowKey is what spec's pane shares a window by: its issue, or the controller's own window.
func windowKey(spec runtime.SpawnSpec) string {
	if spec.Role == claim.RoleController {
		return controllerWindow
	}
	return spec.Issue
}

// runtimeOwned are the variables every pane gets from the runtime itself, the whole of each
// value: with the composed names (composed), whose value the operator begins and the runtime
// finishes, it is exactly what panePairs sets for a tree pane
// (TestRuntimeOwnedIsWhatEveryPaneIsToldByTheRuntime), which the shared validator refuses in a
// spec's Env and as a secret's pointer. A controller pane is told controllerOwned in place of the
// tree, the issue, the issue key it stamps and the workspace.
var runtimeOwned = map[string]bool{
	"LEGION_TREE": true, "LEGION_ISSUE": true, "LEGION_ISSUE_TRAILER": true, "LEGION_ROLE": true,
	"LEGION_GENERATION": true, "LEGION_PROJECT": true, "LEGION_DAEMON_URL": true,
	"LEGION_STATE_DIR": true, "LEGION_WORKSPACE": true, "ENVOY_NATS_URL": true, "ENVOY_URL": true,
	"GIT_TERMINAL_PROMPT": true, "XDG_CONFIG_HOME": true, "XDG_CACHE_HOME": true, "XDG_DATA_HOME": true,
	"XDG_STATE_HOME": true, "LEGION_BOOT_TOKEN_FILE": true, "DISPATCH_URL": true, "DISPATCH_TOKEN_FILE": true,
	"GH_CONFIG_DIR": true, "GH_TOKEN": true, "GITHUB_TOKEN": true, "GH_HOST": true,
	"LEGION_GH_OWNERS_DIR": true, "LEGION_GH_PATH": true,
	ghconfig.SessionRESTBudgetVariable: true,
	"PI_SHELL_PREFIX":                  true, "PI_CONFIG_FILES": true,
	// The deployment's manifest digest (Options.LeakCheckManifestSHA256), told where the deployment names a shared
	// leak check: the daemon's setting alone, so no operator's pane variable and no spec moves it.
	leakguard.CheckerVar: true,
}

// controllerOwned are the variables a controller pane is told in place of a tree pane's
// LEGION_TREE, LEGION_ISSUE, LEGION_ISSUE_TRAILER and LEGION_WORKSPACE: the controller marker the
// plugin classifies the session by, and LEGION_SLACK_CHANNELS, which the plugin requires of the
// controller the daemon launches — always empty here, since only a controller enrolled with the
// secrets broker (runtime.kubernetes.agent_secrets) may have Slack channels
// (config.checkSlackChannels).
var controllerOwned = map[string]bool{"LEGION_CONTROLLER": true, "LEGION_SLACK_CHANNELS": true}

// composed are the pane variables neither side sets alone: the operator's own pane variables
// (Options.PaneEnv, `runtime.tmux.pane_env`) may set one, the runtime writes this launch's share
// into the value the operator wrote (panePairs), and a launch spec may not set one (ownedNames).
// That is why checkPaneEnv reads runtimeOwned and controllerOwned alone and lets a composed name
// through: it is the operator's to set, since composing is what the runtime does with it.
//
// A pane is told one pair of such a name and never two: a second pair of one name in a process's
// environment leaves the value the child reads to the C library's lookup, which answers with the
// first, so the composed value could go unread — and for the spend attributes the runtime's own
// pairs are written last on purpose (runtime.SpendAttributesVariable).
var composed = map[string]bool{runtime.SpendAttributesVariable: true}

// launcherOwned are the variables a pod's launcher sets itself on every role it starts, and no
// pane is told by anything of Legion's: leakguard.BytecodeCheckerVar, the bytecode pair of the
// shared leak check a pod's install built (internal/launcher's bytecodeCheckerEnv). A pane has no
// such install, and its guard holds the check it finds to that pair wherever the name is set, so
// no launch spec (ownedNames), operator's pane variable (checkPaneEnv) or provider key
// (readProviderKeyNames) may set it. It stays out of runtimeOwned, which is exactly what panePairs
// sets.
var launcherOwned = map[string]bool{leakguard.BytecodeCheckerVar: true}

// ownedNames is every variable a launch spec may not set: the ones the runtime sets on some pane
// itself, the composed ones, whose value is the operator's to begin and the runtime's to finish,
// and the ones only a pod's launcher sets (launcherOwned), since the shared refusal reads one set
// (runtime.ValidateSpawnSpec).
var ownedNames = func() map[string]bool {
	owned := map[string]bool{}
	for _, set := range []map[string]bool{runtimeOwned, controllerOwned, composed, launcherOwned} {
		for name := range set {
			owned[name] = true
		}
	}
	return owned
}()

// validateSpawnSpec refuses a spec the runtime cannot honour exactly, before anything touches the
// disk or tmux: the shared refusal (runtime.ValidateSpawnSpec) — nothing may reach a pane as a -e
// value that is a secret, or that overrides a variable the runtime sets — then tmux's own. A claim
// token names the pane's secret files, so it is one file name.
//
// providerKeys are the names the shim will export into OMP's environment from the provider-env
// directory. The shim skips a NAME whose NAME_FILE pointer the pane carries and refuses to start
// over a NAME the pane already carries (internal/shim/config.go:59-98), so a spec that collides
// with one is refused here rather than launch a pane without its key. operatorEnv is the
// operator's pane variables (Options.PaneEnv): a spec variable or secret pointer of the same name
// would have one of the two silently win, so it is refused too.
func validateSpawnSpec(spec runtime.SpawnSpec, providerKeys []string, operatorEnv map[string]string) error {
	if err := runtime.ValidateSpawnSpec(spec, ownedNames); err != nil {
		return err
	}
	// The token names the pane's secret files, and it is one file name: the shared validation
	// above holds it to the token of an agent of the spec's issue (claim.AgentToken), or the
	// project's controller token, neither of which has a separator in it.
	token := string(spec.Claim)
	refuse := func(format string, args ...any) error {
		return fmt.Errorf("spawn %s: "+format, append([]any{token}, args...)...)
	}

	for _, key := range providerKeys {
		_, inEnv := spec.Env[key]
		_, isSecret := spec.Secrets[key]
		_, pointerInEnv := spec.Env[key+"_FILE"]
		switch {
		case inEnv:
			return refuse("provider key %s is also set in Env", key)
		case isSecret || pointerInEnv:
			return refuse("provider key %s would not reach OMP: the pane carries %s_FILE", key, key)
		}
	}
	for _, name := range sortedKeys(spec.Env) {
		if _, set := operatorEnv[name]; set {
			return refuse("Env sets %s, which runtime.tmux.pane_env sets on every pane", name)
		}
	}
	for _, name := range sortedKeys(spec.Secrets) {
		if _, set := operatorEnv[name+"_FILE"]; set {
			return refuse("secret %s's pointer %s_FILE is set on every pane by runtime.tmux.pane_env", name, name)
		}
	}
	return nil
}

// workspaceDir is where spec's agent works, under the daemon's state directory: the issue's jj
// workspace the daemon provisioned (WorkspaceDir), or, for the reviewer, the reviewer's own clone
// of the issue the daemon made at `<state_dir>/reviews/<owner>/<repo>/<issue>`
// (workspace.ReviewLocation), which no other role's pane works in (workspace/reviewgit.go), each
// of which must exist; for a configuration with no repository, `<state_dir>/workspaces/<issue>`,
// made here; and for the controller, which works no checkout, `<state_dir>/controller`, made here.
func (r *Runtime) workspaceDir(spec runtime.SpawnSpec) (string, error) {
	if spec.Role == claim.RoleController {
		dir := filepath.Join(r.stateDir, controllerWindow)
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return "", fmt.Errorf("the workspace: %w", err)
		}
		return dir, nil
	}
	dir, err := WorkspaceDir(r.stateDir, spec.Repository, spec.Issue)
	if err != nil {
		return "", err
	}
	if spec.Repository.IsZero() {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return "", fmt.Errorf("the workspace: %w", err)
		}
		return dir, nil
	}
	missing := "the issue's workspace was never provisioned"
	if spec.Role == claim.RoleReviewer {
		if dir, err = workspace.ReviewLocation(r.stateDir, spec.Repository, spec.Issue); err != nil {
			return "", err
		}
		missing = "the reviewer's own clone of the issue was never provisioned"
	}
	info, err := os.Stat(dir)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return "", fmt.Errorf("workspace %s does not exist: %s", dir, missing)
	case err != nil:
		return "", fmt.Errorf("the workspace: %w", err)
	case !info.IsDir():
		return "", fmt.Errorf("workspace %s is not a directory", dir)
	}
	return dir, nil
}

// WorkspaceDir is the directory a pane of issue's role starts in under the state directory
// stateDir (workspaceDir, whose `cd` is the pane's first command): the issue's jj workspace of
// repository at `<state_dir>/workspaces/<owner>/<repo>/<issue>` (workspace.Location), and
// `<state_dir>/workspaces/<issue>` for a configuration with no repository. It reads and makes
// nothing. The workflow engine names it in every task it composes (workflow.Config.WorkspaceDir,
// which the daemon reads from here).
func WorkspaceDir(stateDir string, repository ghrepo.Repository, issue string) (string, error) {
	if repository.IsZero() {
		return filepath.Join(stateDir, "workspaces", issue), nil
	}
	working, err := workspace.Location(stateDir, repository, issue)
	if err != nil {
		return "", err
	}
	return working.Dir, nil
}

func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

// secretFiles are the files a spec's secrets are written to, under `<state_dir>/secrets`: the
// boot token as `<claim>`, each other secret as `<claim>-<lowercased name>`, so one claim token
// names every file its pane holds (TmuxRuntime.paneEnvPairs, runtime-tmux.ts; extraSecretName,
// secrets.ts). The boot token's pointer is LEGION_BOOT_TOKEN_FILE and comes first; the rest follow
// sorted by name.
func secretFiles(stateDir string, spec runtime.SpawnSpec) []runtime.SecretFile {
	dir := runtime.SecretsDir(stateDir)
	files := []runtime.SecretFile{{Variable: "LEGION_BOOT_TOKEN", Path: filepath.Join(dir, string(spec.Claim)), Value: spec.BootToken}}
	for _, name := range sortedKeys(spec.Secrets) {
		files = append(files, runtime.SecretFile{
			Variable: name,
			Path:     filepath.Join(dir, string(spec.Claim)+"-"+strings.ToLower(name)),
			Value:    spec.Secrets[name],
		})
	}
	return files
}

// PaneInputs are the runtime's own values a pane's -e pairs carry.
type PaneInputs struct {
	StateDir, Workspace, DaemonURL, EnvoyURL, DispatchURL, DispatchTokenFile string
	NATSURLs                                                                 []string
	// GHOwnersDir is the claim's gh bundle root (runtime.GHConfigDir), the pane's
	// LEGION_GH_OWNERS_DIR, GHDefault the bundle's default owner, whose directory is the pane's
	// GH_CONFIG_DIR, and GH the real gh the pane's `legion gh` runs, its LEGION_GH_PATH; an empty
	// GHDefault is the controller of a project with no GitHub owner, whose GH_CONFIG_DIR is the
	// empty root itself, so its gh acts as nobody; an empty GHOwnersDir is none, and the pane is
	// then told no gh credential variable at all. Every pane still receives the session REST
	// budget, even when the runtime's GitHubBundles source is nil.
	GHOwnersDir, GHDefault, GH string
	// GitHubSessionRESTBudget is Options.GitHubSessionRESTBudget; zero uses the built-in default.
	GitHubSessionRESTBudget int
	// OperatorEnv is the operator's pane variables (runtime.tmux.pane_env), PiConfigFiles the
	// operator's Oh My Pi overlays every pane names (runtime.tmux.pi_config_files),
	// RoleConfigFiles the ones this pane's role alone names (role_config_files), and Variants the
	// arms of the project's declared experiments this pane's unit was drawn into
	// (runtime.SpawnSpec.Variants), whose own overlays the pane names last, in the order the
	// project's file declares the experiments; nil for none.
	OperatorEnv     map[string]string
	PiConfigFiles   []string
	RoleConfigFiles []string
	Variants        []runtime.Variant
	// LeakCheck is the shared public leak check the daemon resolved on its own machine
	// (resolveLeakCheck), the pane's PUBLIC_LEAK_CHECK; "" where the machine carries none, and
	// the pane is then told no such variable. LeakCheckManifestSHA256 is the deployment's checker
	// (Options.LeakCheckManifestSHA256), the pane's leakguard.CheckerVar, "" where the deployment names
	// no shared leak check. Told a checker and no check, the pane's `legion gh` refuses every
	// public write with the setup error naming the check; told neither, it refuses none for the
	// check's absence.
	LeakCheck, LeakCheckManifestSHA256 string
}

// panePairs are a pane's -e pairs, in one order: the variables every Legion pane is told (the
// identity — a tree pane's tree and issue, and, where the project names its repository, the issue
// key it stamps into its commits (LEGION_ISSUE_TRAILER, left out of a pane that stamps none), or
// the controller's marker LEGION_CONTROLLER=1 — the daemon, state and, for a tree pane, workspace
// variables; for the controller, its empty LEGION_SLACK_CHANNELS; the Envoy and Dispatch
// variables; for a pane with a GHOwnersDir, GH_CONFIG_DIR, its default owner's directory of gh
// files, with GH_TOKEN, GITHUB_TOKEN and GH_HOST set to the empty string, which gh ignores, so no
// token in the daemon's environment outranks the file — a non-empty GH_TOKEN would — then
// LEGION_GH_OWNERS_DIR, the bundle's root, and
// LEGION_GH_PATH, the real gh the `legion gh` wrapper first on the pane's PATH runs;
// PI_SHELL_PREFIX, which keeps this daemon's launcher directory first in the agent's bash tool
// (its legion, its gh and, where workerbin.Install writes each, its git and its jj);
// PI_CONFIG_FILES, the operator's overlays, then the role's own, then the
// overlays of each arm this pane's unit was drawn into, in the order the project's file declares
// the experiments, and nothing of Legion's own, which names no
// settings overlay at all — empty where none of the three names one), the
// four XDG base directories under `<state_dir>/home`, PUBLIC_LEAK_CHECK where the daemon
// resolved a shared public leak check on its own machine (LeakCheck) and nothing where it
// resolved none, the deployment's manifest digest where it names one (LeakCheckManifestSHA256), the operator's
// pane variables sorted, less the composed one (composed), then
// OTEL_RESOURCE_ATTRIBUTES itself, the operator's own spend attributes with this launch's issue
// and role written after them (runtime.SpendResourceAttributes), so a pane's attributes name the
// issue it serves, then the
// spec's own variables sorted, then a `<NAME>_FILE` pointer per secret file. PATH is never among
// them — tmux would replace it (LEGION-91) — and neither is any secret's value. No other tool path
// is told: a pane's jj and its git are the launcher directory's jj and git wrappers where
// workerbin.Install writes each, and the first jj and the first git on that PATH otherwise.
//
// A composed name is told once, which is why the operator's loop leaves it out: a second pair of
// one name leaves the value the pane's process reads to the C library's lookup, which answers
// with the first, and the composition's whole point is that the daemon's attributes are written
// after the operator's, where the detector's last-wins assignment gives them the key.
//
// PUBLIC_LEAK_CHECK is no runtime-owned name (runtimeOwned), which is why it sits where it does:
// an operator's pane variable and a spec's own Env are told after it and so outrank it, since an
// operator may point a pane at another copy of the check, and a name the runtime owned could be
// set by neither.
func panePairs(spec runtime.SpawnSpec, in PaneInputs, files []runtime.SecretFile) []string {
	var pairs []string
	add := func(name, value string) { pairs = append(pairs, "-e", name+"="+value) }
	controller := spec.Role == claim.RoleController
	if controller {
		add("LEGION_CONTROLLER", "1")
	} else {
		add("LEGION_TREE", spec.Tree)
		add("LEGION_ISSUE", spec.Issue)
		if spec.IssueTrailer != "" {
			add("LEGION_ISSUE_TRAILER", spec.IssueTrailer)
		}
	}
	add("LEGION_ROLE", string(spec.Role))
	add("LEGION_GENERATION", strconv.FormatUint(spec.Generation, 10))
	add("LEGION_PROJECT", spec.Project)
	add("LEGION_DAEMON_URL", in.DaemonURL)
	add("LEGION_STATE_DIR", in.StateDir)
	if controller {
		add("LEGION_SLACK_CHANNELS", "")
	} else {
		add("LEGION_WORKSPACE", in.Workspace)
	}
	if len(in.NATSURLs) > 0 {
		add("ENVOY_NATS_URL", strings.Join(in.NATSURLs, ","))
	}
	add("ENVOY_URL", in.EnvoyURL)
	if in.DispatchURL != "" {
		add("DISPATCH_URL", in.DispatchURL)
		add("DISPATCH_TOKEN_FILE", in.DispatchTokenFile)
	}
	if in.GHOwnersDir != "" {
		add("GH_CONFIG_DIR", ghconfig.Dir(in.GHOwnersDir, in.GHDefault))
		add("GH_TOKEN", "")
		add("GITHUB_TOKEN", "")
		add("GH_HOST", "")
		add("LEGION_GH_OWNERS_DIR", in.GHOwnersDir)
		add("LEGION_GH_PATH", in.GH)
	}
	add(ghconfig.SessionRESTBudgetVariable, strconv.Itoa(cmp.Or(in.GitHubSessionRESTBudget, ghconfig.DefaultSessionRESTBudget)))
	add("PI_SHELL_PREFIX", shellprefix.For(workerbin.LauncherDir(in.StateDir)))
	add("PI_CONFIG_FILES", strings.Join(slices.Concat(in.PiConfigFiles, in.RoleConfigFiles, runtime.VariantOverlays(in.Variants)), ":"))
	add("GIT_TERMINAL_PROMPT", "0")
	for _, dir := range xdgDirectories(in.StateDir) {
		add(dir[0], dir[1])
	}
	if in.LeakCheck != "" {
		add(leakguard.CheckVar, in.LeakCheck)
	}
	if in.LeakCheckManifestSHA256 != "" {
		add(leakguard.CheckerVar, in.LeakCheckManifestSHA256)
	}
	for _, name := range sortedKeys(in.OperatorEnv) {
		if !composed[name] {
			add(name, in.OperatorEnv[name])
		}
	}
	// The pair is added whatever the composition answers, where the composer's two other callers
	// skip an empty one (sandbox.composeEntry, daemon.gateEnvironment): every pane carries a role
	// (runtime.ValidateSpawnSpec refuses a spec without one, and no backend runs the empty role),
	// so the composition always holds legion.role at least and is never empty. The difference is
	// deliberate, and a reader need not prove it here.
	add(runtime.SpendAttributesVariable, runtime.SpendResourceAttributes(in.OperatorEnv[runtime.SpendAttributesVariable], spec))
	for _, name := range sortedKeys(spec.Env) {
		if name != "PATH" {
			add(name, spec.Env[name])
		}
	}
	for _, file := range files {
		add(file.Variable+"_FILE", file.Path)
	}
	return pairs
}

// makePaneHome makes the four XDG base directories every pane is told, under the daemon's home.
func makePaneHome(stateDir string) error {
	for _, dir := range xdgDirectories(stateDir) {
		if err := os.MkdirAll(dir[1], 0o700); err != nil {
			return err
		}
	}
	return nil
}

// PaneVariables is a launch's environment without the launch, for a process this runtime does not
// start that must be told exactly what a pane is: the rigs under packages/pi-legion/scripts, which
// run Oh My Pi under it. It makes the pane's home as a launch does (makePaneHome), then returns the
// variables panePairs tells a pane for spec, NAME=value in their order, files being the secret
// files they point at.
func PaneVariables(spec runtime.SpawnSpec, in PaneInputs, files []runtime.SecretFile) ([]string, error) {
	if err := makePaneHome(in.StateDir); err != nil {
		return nil, err
	}
	pairs := panePairs(spec, in, files)
	variables := make([]string, 0, len(pairs)/2)
	for i := 1; i < len(pairs); i += 2 {
		variables = append(variables, pairs[i])
	}
	return variables, nil
}

// paneReport is what a `-P -F` report names: the new window (new-window only), the pane, its pid.
type paneReport struct {
	window, pane string
	pid          int
}

var (
	windowID = regexp.MustCompile(`^@\d+$`)
	paneID   = regexp.MustCompile(`^%\d+$`)
)

// readPaneReport reads new-window's `"#{window_id} #{pane_id} #{pane_pid}"` or split-window's
// `"#{pane_id} #{pane_pid}"`. A command that did not succeed, and a malformed report, are a launch
// failure naming the command and tmux's stderr, never the report itself (parsePaneReport, tmux.ts).
func readPaneReport(command string, res result, expectWindow bool) (paneReport, error) {
	if res.exitCode != 0 {
		return paneReport{}, fmt.Errorf("tmux %s%s", command, failed(res))
	}
	tokens := strings.Fields(res.stdout)
	var report paneReport
	if expectWindow {
		if len(tokens) == 0 || !windowID.MatchString(tokens[0]) {
			return paneReport{}, fmt.Errorf("tmux %s did not report a window id%s", command, failure(res))
		}
		report.window, tokens = tokens[0], tokens[1:]
	}
	if len(tokens) == 0 || !paneID.MatchString(tokens[0]) {
		return paneReport{}, fmt.Errorf("tmux %s did not report a pane id%s", command, failure(res))
	}
	report.pane = tokens[0]
	if len(tokens) > 1 {
		report.pid, _ = strconv.Atoi(tokens[1])
	}
	if report.pid <= 0 {
		return paneReport{}, fmt.Errorf("tmux %s did not report a pane pid%s", command, failure(res))
	}
	return report, nil
}

// Spawn starts a fresh agent for spec's claim: under the launch lock, a refusal while the claim's
// process still runs, then the pane's secrets and its composed system prompt written as files and a
// pane in the issue's window, or a new window for it, running `legion worker-shim` around OMP. The
// returned locator carries the incarnation read at launch.
// A spec that names a session to continue, by its file (ResumeSessionFile) or by its id
// (ResumeSession), or that asks the agent's own command to resolve one (ResumeByAgent), is
// refused before anything is touched: continuing a recorded agent is Resume's, so there is one
// path to `--resume`, and a fresh agent continues nothing.
func (r *Runtime) Spawn(ctx context.Context, spec runtime.SpawnSpec) (runtime.Locator, error) {
	switch {
	case spec.ResumeSessionFile != "":
		return runtime.Locator{}, fmt.Errorf("spawn %s: a ResumeSessionFile is Resume's to set", spec.Claim)
	case spec.ResumeSession != "":
		return runtime.Locator{}, fmt.Errorf("spawn %s: a ResumeSession is Resume's to set", spec.Claim)
	case spec.ResumeByAgent:
		return runtime.Locator{}, fmt.Errorf("spawn %s: ResumeByAgent asks the agent to resolve a session, and a fresh agent continues none", spec.Claim)
	}
	return r.launch(ctx, spec)
}

// Resume starts the agent prev's claim recorded, again, from the session spec names by exactly one
// of its file (ResumeSessionFile) and its id (ResumeSession, for a claim that records no file of
// it) — after waiting, up to the stop grace, for prev's incarnation to be gone: one claim, one
// process. A spec naming neither has nothing to continue, and one naming both names two sessions.
// A spec asking the agent's own command to resolve the id (ResumeByAgent) is refused, whatever it
// names: this runtime looks a session up by its id itself, on the daemon's host (launch), so it
// never answers runtime.ErrSessionLookupUnavailable and no pane's agent resolves an id. Each of
// these refusals comes before anything is touched. A nil prev means no previous incarnation is
// known (a claim suspended across a daemon restart) and there is nothing to wait for; under
// runtime.tmux.take_over, so does a prev of the runtime this one takes over (foreign), whose
// process this runtime cannot see, and without the key such a prev is refused, naming the key
// (paneOf). The session is resumed where it is: at its recorded path, or, by its name, in another
// working directory's folder of the recorded path's sessions directory or of the pane's own
// (sessionFileOf), where a session carried over from a pod lands; a session named by its id alone
// is resumed from its newest file in any working directory's folder of the pane's sessions
// directory (sessionFileByID). One found nowhere starts nothing and wraps
// runtime.ErrSessionFileMissing, which the claim's machine answers by forgetting the session and
// spawning a fresh agent, charged nothing and reported. That holds whether or not take_over is
// set: the folders searched are the same, and a session no folder holds is gone whichever runtime
// last wrote it — under the key most such sessions are the taken-over runtime's, which neither the
// recorded path nor the previous incarnation tells from this host's own.
func (r *Runtime) Resume(ctx context.Context, prev *runtime.Locator, spec runtime.SpawnSpec) (runtime.Locator, error) {
	switch {
	case spec.ResumeByAgent:
		return runtime.Locator{}, fmt.Errorf("resume %s: ResumeByAgent asks the agent's own command to resolve a session id, and the tmux runtime looks a session up by its id itself", spec.Claim)
	case spec.ResumeSessionFile == "" && spec.ResumeSession == "":
		return runtime.Locator{}, fmt.Errorf("resume %s: no session file or session id to resume from", spec.Claim)
	case spec.ResumeSessionFile != "" && spec.ResumeSession != "":
		return runtime.Locator{}, fmt.Errorf("resume %s: the spec names both session file %s and session id %s; a resume continues one session",
			spec.Claim, spec.ResumeSessionFile, spec.ResumeSession)
	}
	if err := (runtime.Known{Claim: spec.Claim, Locator: prev}).Validate(); err != nil {
		return runtime.Locator{}, fmt.Errorf("resume: %w", err)
	}
	takenOver := prev != nil && r.foreign(*prev)
	if prev != nil && !takenOver {
		if err := r.awaitGone(ctx, *prev); err != nil {
			return runtime.Locator{}, err
		}
	}
	return r.launch(ctx, spec)
}

// awaitGone waits, up to the stop grace, until loc's incarnation is no longer its pane's process,
// then stops watching it.
func (r *Runtime) awaitGone(ctx context.Context, loc runtime.Locator) error {
	pane, inc, err := r.paneOf(loc)
	if err != nil {
		return fmt.Errorf("resume %s: %w", loc.Claim, err)
	}
	v, err := r.verifyPane(ctx, pane, inc)
	if err != nil {
		return fmt.Errorf("resume %s: %w", loc.Claim, err)
	}
	if v.verified() || v.reason == reasonListingFailed {
		if v, err = r.awaitNotRunning(ctx, pane, inc, r.stopGrace); err != nil {
			return fmt.Errorf("resume %s: %w", loc.Claim, err)
		}
	}
	switch v.reason {
	case reasonVerified:
		return fmt.Errorf("resume %s: its previous incarnation %s is still running in pane %s", loc.Claim, loc.Incarnation, pane)
	case reasonListingFailed:
		return fmt.Errorf("resume %s: cannot confirm its previous incarnation is gone: %s", loc.Claim, describeVerdict(pane, inc, v))
	}
	r.untrack(loc)
	return nil
}

// launch is Spawn's and Resume's shared half: every check that needs no tmux, the composed system
// prompt among them (runtime.ComposePrompt), then, under the launch lock, the refusal of a claim
// whose process still runs, the secret files, the prompt's file, the claim's gh bundle and the
// pane. The prompt is composed before anything is written, so a prompt file that cannot be read
// leaves no file behind. The refusal of a live claim comes before the
// writes, so a refused launch rewrites none of the files the live process reads. The prompt's
// file is written before the pane opens (runtime.WriteSystemPrompt says why).
//
// A resume finds the file it continues before the pane's home and files are written: the recorded
// file where the spec names one (ResumeSessionFile, sessionFileOf), and where it names the session
// by its id alone (ResumeSession), the newest file of that id one folder below the pane's sessions
// directory (Launcher.SessionsDir, sessionFileByID), searched on the daemon's own host; it never
// searches by an empty recorded path. The file found by the id becomes the spec's
// ResumeSessionFile in place of the id, and the launch goes on as the resume of a recorded file.
// A session found in no folder it searched is runtime.ErrSessionFileMissing, naming what it
// searched for and where, and opens no pane, whatever the claim recorded and whether or not the
// operator's takeover is on (takingOverSession): the search is the same search either way, and a
// session nothing holds is the same fact however the daemon is configured. The caller starts a
// fresh agent in its place, charged nothing and reported (supervise's start), which is also what a
// taken-over runtime's session gets, since nothing tells it from this host's own (sessionfile.go).
// A search that fails — a recorded path it cannot check, a pane sessions directory it cannot
// resolve, or a searched sessions directory itself it cannot read — opens no pane either, and its
// error wraps no runtime.ErrSessionFileMissing: what it could not read may hold the session, so
// the caller keeps the session, charges the launch failure and tries again. A folder of a
// sessions directory it cannot read, or a matching file in one it cannot check, is no failure:
// the search runs as the user Oh My Pi runs as, so what that user cannot read holds no session Oh
// My Pi could resume, and the search skips it as holding none (newestOneFolderDown). Whenever it
// skipped any, whatever it found, the launch names each one it skipped, with why, in one warning.
func (r *Runtime) launch(ctx context.Context, spec runtime.SpawnSpec) (runtime.Locator, error) {
	if err := validateSpawnSpec(spec, r.providerKeys, r.operatorEnv); err != nil {
		return runtime.Locator{}, err
	}
	prompt, err := runtime.ComposePrompt(spec.Prompt)
	if err != nil {
		return runtime.Locator{}, fmt.Errorf("spawn %s: %w", spec.Claim, err)
	}
	backend := runtime.Of(spec.Backend)
	launcher, ok := r.launchers[backend]
	if !ok {
		return runtime.Locator{}, fmt.Errorf("spawn %s: its role runs on %s, and the daemon resolved no %s launch (worker_backends)",
			spec.Claim, backend, runtime.Backends[backend].Name)
	}
	workDir, err := r.workspaceDir(spec)
	if err != nil {
		return runtime.Locator{}, fmt.Errorf("spawn %s: %w", spec.Claim, err)
	}
	harness := runtime.Backends[backend].Name
	paneSessions := func() (string, error) {
		env := maps.Clone(r.paneEnv)
		maps.Copy(env, r.operatorEnv)
		dir, err := launcher.SessionsDir(spec, Host{StateDir: r.stateDir, Legion: r.legion}, env, workDir)
		if err != nil {
			return "", fmt.Errorf("the pane's %s sessions directory: %w", harness, err)
		}
		return dir, nil
	}
	warnSkipped := func(skipped []string) {
		if len(skipped) != 0 {
			r.log.Warn("tmux runtime: the session search skipped what it could not read",
				"claim", spec.Claim, "backend", backend, "skipped", skipped)
		}
	}
	switch {
	case spec.ResumeSessionFile != "":
		found, searched, skipped, err := sessionFileOf(spec.ResumeSessionFile, paneSessions)
		warnSkipped(skipped)
		switch {
		case err != nil:
			return runtime.Locator{}, fmt.Errorf("spawn %s: %w", spec.Claim, err)
		case found == "":
			return runtime.Locator{}, fmt.Errorf("resume %s: %w: no %s session at %s, and no other folder of %s holds that session",
				spec.Claim, runtime.ErrSessionFileMissing, harness, spec.ResumeSessionFile, searchedIn(searched))
		case found != spec.ResumeSessionFile:
			r.log.Warn("tmux runtime: the recorded session is in another folder; resuming it there",
				"claim", spec.Claim, "backend", backend, "recorded", spec.ResumeSessionFile, "session", found)
			spec.ResumeSessionFile = found
		}
		r.log.Info("tmux runtime: resuming a recorded "+harness+" session", "claim", spec.Claim, "backend", backend, "session", spec.ResumeSessionFile)
	case spec.ResumeSession != "":
		sessions, err := paneSessions()
		if err != nil {
			return runtime.Locator{}, fmt.Errorf("spawn %s: %w", spec.Claim, err)
		}
		found, skipped, err := sessionFileByID(sessions, spec.ResumeSession)
		warnSkipped(skipped)
		switch {
		case err != nil:
			return runtime.Locator{}, fmt.Errorf("spawn %s: %w", spec.Claim, err)
		case found == "":
			return runtime.Locator{}, fmt.Errorf("resume %s: %w: no folder of the pane's %s sessions directory %s holds a file of session %s",
				spec.Claim, runtime.ErrSessionFileMissing, harness, sessions, spec.ResumeSession)
		}
		r.log.Info("tmux runtime: resuming a "+harness+" session the claim recorded no file of, from the file found by its id",
			"claim", spec.Claim, "backend", backend, "session", spec.ResumeSession, "sessionFile", found)
		// From here the spec has the one shape runtime.SpawnSpec gives a resume of a file: the file,
		// and no id.
		spec.ResumeSessionFile, spec.ResumeSession = found, ""
	}
	if err := makePaneHome(r.stateDir); err != nil {
		return runtime.Locator{}, fmt.Errorf("spawn %s: %w", spec.Claim, err)
	}
	// The credential is minted before the launch lock, since a mint is a network call every other
	// launch would wait out; only the writes into the claim's directories wait for the refusal.
	credential, err := r.mintGitHubCredential(ctx, spec)
	if err != nil {
		return runtime.Locator{}, err
	}
	r.launchMu.Lock()
	defer r.launchMu.Unlock()
	if err := r.refuseLiveIncarnation(ctx, spec.Claim); err != nil {
		return runtime.Locator{}, err
	}
	files := secretFiles(r.stateDir, spec)
	if err := runtime.WriteSecretFiles(r.stateDir, files); err != nil {
		return runtime.Locator{}, fmt.Errorf("spawn %s: %w", spec.Claim, err)
	}
	promptFile, err := runtime.WriteSystemPrompt(r.stateDir, string(spec.Claim), prompt)
	if err != nil {
		return runtime.Locator{}, fmt.Errorf("spawn %s: %w", spec.Claim, err)
	}
	ghDefault, err := r.writeGitHubCredential(spec, credential)
	if err != nil {
		return runtime.Locator{}, err
	}
	path := r.paneEnv["PATH"]
	if spec.Env["PATH"] != "" {
		path = spec.Env["PATH"]
	}
	path = workerbin.Path(path, r.stateDir)
	inner, backendPairs, err := launcher.Launch(spec, Host{StateDir: r.stateDir, Legion: r.legion}, promptFile)
	if err != nil {
		return runtime.Locator{}, err
	}
	command := shimShellCommand(r.socket, path, workDir, r.legion, r.streamAddress, files[0].Path, r.providerEnvDir, inner)
	// The check is resolved here, once per launch, in the daemon's own environment, because a
	// pane can resolve none of the three places itself (resolveLeakCheck). A machine that carries
	// none is no launch failure. A broken setup on this machine — a check named and not there, a
	// file of the check's name on PATH that is no executable, a pointer file that cannot be read
	// or names nothing — is told to the pane all the same, as the path it names
	// (leakguard.BrokenAt), so the pane's `legion gh` refuses every public write for it, as the
	// daemon's own guard would, whatever the deployment runs. Where
	// no place names a check at all, the pane is told no PUBLIC_LEAK_CHECK: under a deployment
	// that names a shared leak check (Options.LeakCheckManifestSHA256) its public writes are refused,
	// naming the missing check, and under one that names none they run the guard's rules alone,
	// and nothing is said of it here: boot has said once that no check is configured. Every
	// broken setup is said at the launch.
	leakCheck, err := resolveLeakCheck(r.ownEnviron)
	if err != nil {
		if broken, ok := leakguard.BrokenAt(err); ok {
			leakCheck = broken
		}
		if r.leakCheckManifestSHA256 != "" || !leakguard.NoneNamed(err) {
			r.log.Warn("tmux runtime: the shared public leak check could not be resolved on this machine, so this pane's writes to a public GitHub repository will be refused; install it with the check's own installer (docs/deployment.md, \"What a pane's gh, git and jj are\")",
				"claim", spec.Claim, "why", err)
		}
	}
	pairs := panePairs(spec, PaneInputs{
		StateDir: r.stateDir, Workspace: workDir, DaemonURL: r.daemonURL, EnvoyURL: r.envoyURL, NATSURLs: r.natsURLs,
		DispatchURL: r.dispatchURL, DispatchTokenFile: r.dispatchToken, GHOwnersDir: credential.root, GHDefault: ghDefault, GH: r.gh,
		OperatorEnv: r.operatorEnv, PiConfigFiles: r.piConfigFiles, RoleConfigFiles: r.roleConfigFiles[spec.Role],
		Variants: spec.Variants, LeakCheck: leakCheck, LeakCheckManifestSHA256: r.leakCheckManifestSHA256,
		GitHubSessionRESTBudget: r.gitHubSessionRESTBudget,
	}, files)
	return r.openPane(ctx, spec, ghDefault, paneCommand(append(pairs, backendPairs...), command))
}

// launchGitHubCredential is the GitHub credential a launch mints for its claim before the launch
// lock (mintGitHubCredential) and writes into the claim's gh directory once the lock is held and
// the refusal has passed (writeGitHubCredential).
type launchGitHubCredential struct {
	// root is the claim's gh directory, "" when the runtime mints no credential
	// (Options.GitHubBundles nil: a daemon with no GitHub Apps).
	root   string
	bundle ghconfig.Bundle
	// noOwner is set for a controller whose project has no GitHub owner to mint for
	// (runtime.ErrNoGitHubOwner): its gh acts as nobody, and bundle goes unwritten.
	noOwner bool
}

// mintGitHubCredential mints spec's role its GitHub credential for the repository spec names,
// through a memo of its own from the daemon's source (Options.GitHubBundles), the one the
// refresher's walks take theirs from. The controller's is asked for by owner instead
// (Options.ControllerCredential), the one function a controller's bundle is made from here, by
// this launch and by the refresh of the pane it opens (refreshGitHubCredentials): it works no
// repository, and the launch asks for no owner, which takes the first owner the project serves,
// sorted, and is the default the tracked pane then records. A tree pane whose claim the daemon
// records no repository for names none either, and gets the bundle appauth.GitHubCredential
// builds for a call that names no repository.
//
// It writes nothing: a mint is a network call, made before the launch lock, and the claim's
// directories are written only after the refusal (writeGitHubCredential).
func (r *Runtime) mintGitHubCredential(ctx context.Context, spec runtime.SpawnSpec) (launchGitHubCredential, error) {
	if r.newGitHubBundles == nil {
		return launchGitHubCredential{}, nil
	}
	var bundle ghconfig.Bundle
	var err error
	if spec.Role == claim.RoleController {
		bundle, err = r.controllerCredential(ctx, "")
	} else {
		bundle, err = r.newGitHubBundles().Bundle(ctx, spec.Role, spec.Repository)
	}
	noOwner := spec.Role == claim.RoleController && errors.Is(err, runtime.ErrNoGitHubOwner)
	if err != nil && !noOwner {
		return launchGitHubCredential{}, fmt.Errorf("spawn %s: write the github credential: %w", spec.Claim, err)
	}
	return launchGitHubCredential{root: runtime.GHConfigDir(r.stateDir, spec.Claim), bundle: bundle, noOwner: noOwner}, nil
}

// writeGitHubCredential writes credential, which mintGitHubCredential minted for spec, into the
// claim's gh directory, its caller holding the launch lock past the refusal, and answers the
// bundle's default owner, the directory GH_CONFIG_DIR names: "" when the runtime mints no
// credential or the controller's gh acts as nobody.
func (r *Runtime) writeGitHubCredential(spec runtime.SpawnSpec, credential launchGitHubCredential) (string, error) {
	switch {
	case credential.root == "":
		return "", nil
	case credential.noOwner:
		// A project with no GitHub owner to mint for still runs its controller, with gh acting
		// as nobody, as `legion controller start` and the sandbox runtime do there: its gh
		// directory, which GH_CONFIG_DIR still names so no gh configuration elsewhere is read in
		// its place, is left an empty 0700 directory (ghconfig.EmptyBundle), so no token an
		// earlier launch wrote outlives this one.
		if err := ghconfig.EmptyBundle(credential.root); err != nil {
			return "", fmt.Errorf("spawn %s: empty the github credential: %w", spec.Claim, err)
		}
		r.log.Info("tmux runtime: no GitHub owner to act for; the controller's gh acts as nobody", "claim", spec.Claim)
		return "", nil
	}
	bundle := credential.bundle
	if _, err := ghconfig.WriteBundle(credential.root, bundle); err != nil {
		return "", fmt.Errorf("spawn %s: write the github credential: %w", spec.Claim, err)
	}
	written := bundle.Dirs[bundle.Default]
	r.log.Info("tmux runtime: github credential written", "claim", spec.Claim, "role", spec.Role, "app", written.App,
		"expiresAt", written.ExpiresAt, "dirs", bundle.DirNames())
	return bundle.Default, nil
}

// openPane puts the pane on the server, its caller holding the launch lock: into the window of a
// pane of the same issue — or, for the controller, of the controller's own window — that still
// verifies as its recorded process, else into a new window named for it (windowKey). The pane is
// recorded — its incarnation read, the process watched with the repository its launch built the
// gh bundle for, whose directory (ghconfig.RouteDir) is the bundle's default (the zero Repository
// for none), and ghDefault, the bundle's default owner, whose directory is the pane's
// GH_CONFIG_DIR ("" for a pane holding no gh files) — before the lock is released, so the next
// spawn on the issue can share its window and no orphan sweep mistakes it for one.
func (r *Runtime) openPane(ctx context.Context, spec runtime.SpawnSpec, ghDefault string, pane []string) (runtime.Locator, error) {
	key := windowKey(spec)
	window, err := r.issueWindow(ctx, key)
	if err != nil {
		return runtime.Locator{}, fmt.Errorf("spawn %s: %w", spec.Claim, err)
	}
	var report paneReport
	if window != "" {
		report, err = r.splitWindow(ctx, window, pane)
	} else {
		report, err = r.openWindow(ctx, treeName(key), pane)
	}
	if err != nil {
		return runtime.Locator{}, fmt.Errorf("spawn %s: %w", spec.Claim, err)
	}
	if err := r.awaitPaneCommand(ctx, report); err != nil {
		return runtime.Locator{}, errors.Join(fmt.Errorf("spawn %s: %w", spec.Claim, err), r.killUnrecorded(ctx, report))
	}
	ticks, alive, err := r.startTicks(report.pid)
	if err != nil {
		return runtime.Locator{}, errors.Join(fmt.Errorf("spawn %s: %w", spec.Claim, err), r.killUnrecorded(ctx, report))
	}
	if !alive {
		// The pane closes itself with its process; there is nothing left to record or reap.
		return runtime.Locator{}, fmt.Errorf("spawn %s: pane %s exited before its process identity could be recorded (/proc/%d/stat unreadable)",
			spec.Claim, report.pane, report.pid)
	}
	loc := runtime.Locator{
		Runtime:     runtime.RuntimeTmux,
		Claim:       spec.Claim,
		Incarnation: incarnation{pid: report.pid, ticks: ticks}.String(),
		Tmux:        &runtime.TmuxLocator{Window: report.window, Pane: report.pane},
	}
	r.track(loc, key, spec.Repository, ghDefault, spec.Role)
	return loc, nil
}

// awaitPaneCommand waits, bounded by the command timeout, until the pane's process runs the pane's
// command. tmux reports a new pane's pid at fork, and until that child execs its command it is a
// copy of the server, which a probe reads as not running its harness; supervision takes that for a death
// and relaunches the claim over its still-starting process (LEGION-274). A process that exits
// meanwhile is left to the caller's identity read, which reports it; one still the server's copy
// when the bound runs out is an error, and the caller kills its pane (killUnrecorded), so no
// process the daemon never recorded runs on.
// The bound runs on the runtime's clock (Options.Clock), so a test that moves that clock past
// the command timeout ends this wait too. The pause between two reads is the machine's 10 ms, so
// a fake clock that stands still keeps the launch reading the pane until the pane execs.
func (r *Runtime) awaitPaneCommand(ctx context.Context, report paneReport) error {
	deadline := r.clock.Now().Add(r.commandTimeout)
	for {
		fork, err := r.serverFork(report.pid)
		if err != nil || !fork {
			return err
		}
		if r.clock.Now().After(deadline) {
			return fmt.Errorf("pane %s pid %d did not start its command within %s", report.pane, report.pid, r.commandTimeout)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// killUnrecorded kills report's pane after an error left its process unrecorded: no locator is
// returned for it, so nothing else would end it (runtime.Runtime's Spawn and Resume). A pane
// already gone is gone; any other failure is returned (killLaunched), so the launch error says the
// process may still run.
func (r *Runtime) killUnrecorded(ctx context.Context, report paneReport) error {
	if err := r.killLaunched(ctx, killPaneArgv(r.socket, report.pane), paneGoneStderr); err != nil {
		return fmt.Errorf("kill pane %s, whose process pid %d was never recorded: %w", report.pane, report.pid, err)
	}
	return nil
}

// refuseLiveIncarnation refuses a launch for a claim whose watched process still runs: one claim,
// one process. A watched process that no longer verifies is dropped; one that cannot be verified
// blocks the launch, since it may be running.
func (r *Runtime) refuseLiveIncarnation(ctx context.Context, token claim.Token) error {
	for _, entry := range r.trackedProcesses() {
		if entry.locator.Claim != token {
			continue
		}
		pane, inc, err := r.paneOf(entry.locator)
		if err != nil {
			return err
		}
		v, err := r.verifyPane(ctx, pane, inc)
		if err != nil {
			return fmt.Errorf("spawn %s: %w", token, err)
		}
		switch v.reason {
		case reasonVerified:
			return fmt.Errorf("spawn %s: the claim's process %s is still running in pane %s; stop or resume it", token, entry.locator.Incarnation, pane)
		case reasonListingFailed:
			return fmt.Errorf("spawn %s: cannot tell whether the claim's process %s still runs: %s", token, entry.locator.Incarnation, describeVerdict(pane, inc, v))
		}
		r.untrack(entry.locator)
	}
	return nil
}

// issueWindow is the window a new pane for issue splits into: the window of the first watched pane
// on the issue that still verifies as its recorded process (TmuxRuntime.probedWindowId,
// runtime-tmux.ts). A live window alone proves nothing — after a server is recreated the same @N
// names another issue's window — and a pane that cannot be verified is simply not shared; a fresh
// window costs nothing but a window. "" is a new window.
func (r *Runtime) issueWindow(ctx context.Context, issue string) (string, error) {
	for _, entry := range r.trackedProcesses() {
		if entry.issue != issue {
			continue
		}
		pane, inc, err := r.paneOf(entry.locator)
		if err != nil {
			return "", err
		}
		v, err := r.verifyPane(ctx, pane, inc)
		if err != nil {
			return "", err
		}
		if v.verified() {
			return entry.locator.Tmux.Window, nil
		}
	}
	return "", nil
}

// ensureSession makes the private session exist, returning true only when this call created it —
// its caller then owns killing the bootstrap window once its own window is open (ensureSession,
// tmux.ts). The bootstrap pane is deliberately unmarked: reconciliation reaps marked daemon
// windows, not the private server's own placeholder or a human pane. The launch lock serializes
// callers.
//
// Unlike the shipped ensureSession, the session is not marked with the owner option. tmux reads
// `#{@legion_owner}` for a window or pane by falling back from the window's options to its
// session's, so a marked session made every window in it read as the daemon's — a window a human
// opened by hand included, which reconciliation then reaped. Only the windows the daemon opens
// carry the marker.
func (r *Runtime) ensureSession(ctx context.Context) (bool, error) {
	res, err := r.run(ctx, hasSessionArgv(r.socket, r.socket))
	if err != nil {
		return false, err
	}
	if res.exitCode == 0 {
		return false, nil
	}
	res, err = r.run(ctx, newSessionArgv(r.socket, r.socket))
	if err != nil {
		return false, err
	}
	if res.exitCode != 0 {
		return false, fmt.Errorf("tmux new-session%s", failed(res))
	}
	return true, nil
}

// openWindow opens a window named name running pane, in the private session, which it makes
// exist first. If the window fails and the session turns out to have vanished in between — its
// last pane exiting as this one opened — the session is recreated and the window tried once more;
// any other failure is the launch's (TmuxRuntime.openWindow, runtime-tmux.ts).
func (r *Runtime) openWindow(ctx context.Context, name string, pane []string) (paneReport, error) {
	created, err := r.ensureSession(ctx)
	if err != nil {
		return paneReport{}, err
	}
	report, first := r.openWindowIn(ctx, name, pane, created)
	if first == nil {
		return report, nil
	}
	// Once the launch's context has ended, no retry can run, and the first failure is what says a
	// window the launch opened may still run (killOpened).
	if ctx.Err() != nil || created && !noServerStderr.MatchString(first.Error()) {
		return paneReport{}, first
	}
	recreated, err := r.ensureSession(ctx)
	if err != nil {
		return paneReport{}, errors.Join(first, err)
	}
	if !recreated {
		return paneReport{}, first
	}
	report, err = r.openWindowIn(ctx, name, pane, true)
	if err != nil {
		return paneReport{}, fmt.Errorf("%w on the second attempt, after the session vanished and was recreated (first attempt: %v)", err, first)
	}
	r.log.Warn("tmux runtime: the session vanished as a window opened; recreated it and opened the window on a second attempt",
		"window", name, "first", first.Error())
	return report, nil
}

// openWindowIn is one new-window: its answer is read, then the creator of the session kills its
// bootstrap window, then a failed new-window is the launch's failure. The pane marks its own
// window before it starts the shim, so a crash that loses the report still leaves a reapable owner
// marker; after the report this method repeats the marker and treats a failure as a launch failure
// (markOwner and openWindow, tmux.ts). Every failure after new-window opened its window, the
// bootstrap cleanup's or the marker's, by an exit or by a signal ending the client, kills that
// window (killOpened).
func (r *Runtime) openWindowIn(ctx context.Context, name string, pane []string, createdSession bool) (paneReport, error) {
	res, err := r.run(ctx, newWindowArgv(r.socket, r.socket, name, pane))
	if err != nil {
		return paneReport{}, err
	}
	report, unopened := readPaneReport("new-window", res, true)
	if createdSession {
		cleanup, err := r.run(ctx, killBootstrapWindowArgv(r.socket, r.socket))
		if err == nil && cleanup.exitCode != 0 {
			err = fmt.Errorf("tmux bootstrap window cleanup%s", failed(cleanup))
		}
		if err != nil {
			if unopened == nil {
				return paneReport{}, r.killOpened(ctx, report.window, err)
			}
			return paneReport{}, err
		}
	}
	if unopened != nil {
		return paneReport{}, unopened
	}
	marker, err := r.run(ctx, markWindowOwnerArgv(r.socket, report.window, r.socket))
	if err == nil && marker.exitCode != 0 {
		err = fmt.Errorf("tmux window ownership marker%s", failed(marker))
	}
	if err != nil {
		return paneReport{}, r.killOpened(ctx, report.window, err)
	}
	return report, nil
}

// killOpened kills window, which new-window opened for a launch that then failed with err, and
// answers err, joined with the kill's failure where it did not succeed (killLaunched), so the
// launch error says the window's agent may still run, until ReconcileOrphans reaps it by its owner
// marker.
func (r *Runtime) killOpened(ctx context.Context, window string, err error) error {
	if killErr := r.killLaunched(ctx, killWindowArgv(r.socket, window), windowGoneStderr); killErr != nil {
		return errors.Join(err, fmt.Errorf("kill window %s, which the failed launch opened: %w", window, killErr))
	}
	return err
}

// killLaunched runs argv, the kill-pane or kill-window of what a failed launch left unrecorded
// (killUnrecorded, killOpened). It runs even once ctx has ended, since the caller's deadline may be
// what failed the launch, bounded by runTmux's own timeout. A kill whose stderr matches gone found
// its target already gone, and succeeded. A kill that could not run answers its own error, and one
// that exited non-zero, timed out or that a signal ended answers `tmux<exited>`.
func (r *Runtime) killLaunched(ctx context.Context, argv []string, gone *regexp.Regexp) error {
	res, err := r.run(context.WithoutCancel(ctx), argv)
	switch {
	case err != nil:
		return err
	case res.exitCode == 0 || gone.MatchString(res.stderr):
		return nil
	}
	return fmt.Errorf("tmux%s", exited(res))
}

// splitWindow splits pane into window and tiles the layout (splitWindow, tmux.ts). The pane is open
// once split-window reports it, so a select-layout that does not succeed, by its exit, by a signal
// ending its client or by a client that could not run, is logged and the pane returned: the launch
// then records the pane, or kills it (killUnrecorded) when a later step fails.
func (r *Runtime) splitWindow(ctx context.Context, window string, pane []string) (paneReport, error) {
	res, err := r.run(ctx, splitWindowArgv(r.socket, window, pane))
	if err != nil {
		return paneReport{}, err
	}
	report, err := readPaneReport("split-window", res, false)
	if err != nil {
		return paneReport{}, err
	}
	report.window = window
	if res, err := r.run(ctx, selectLayoutArgv(r.socket, window)); err != nil {
		r.log.Warn("tmux runtime: select-layout failed after a split", "window", window, "detail", err.Error())
	} else if res.exitCode != 0 {
		r.log.Warn("tmux runtime: select-layout failed after a split", "window", window, "detail", strings.TrimSpace(failed(res)))
	}
	return report, nil
}
