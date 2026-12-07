// Package workspace provisions the one Jujutsu working copy for a Legion issue.
package workspace

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/sjawhar/legion/daemon/internal/ghrepo"
	"github.com/sjawhar/legion/daemon/internal/procgroup"
	"github.com/sjawhar/legion/daemon/internal/runtime"
)

// CommandTimeout is the slow-command budget both runtimes' provisioning gives every command it
// runs — a fetch, a jj operation, or a git configuration edit — each bounded independently. The
// exceptions are the fetch's checks of what the repository cache streamed and its transfers from
// GitHub, under FetchTimeout (the repository cache's own first fill under CacheFetchTimeout
// instead), the stream from the repository cache, under the low-speed bound and no clock at all
// (CacheStreamLowSpeedBytes), the shared clone's own clone, under CloneTimeout, the issue's
// checkout, under CheckoutTimeout (all below), and the cache's repack (repocache.repackTimeout, through CacheGitWithin).
const CommandTimeout = 5 * time.Minute

// FetchTimeout bounds each clocked size-following transfer stage. For an issue-pod fill,
// StreamCache verifies its cache tar within one FetchTimeout and the subsequent GitHub delta gets
// another. The repository cache's refresh uses one; its first fill uses CacheFetchTimeout. The
// cache tar itself is held by its low-speed rule, not a clock.
const FetchTimeout = 30 * time.Minute

// CacheStreamLowSpeedBytes and CacheStreamLowSpeedTime bound the repository-cache tar stream into
// an issue clone. The stream ends once a whole CacheStreamLowSpeedTime has passed in which fewer
// than CacheStreamLowSpeedBytes arrived, and one that keeps receiving more runs for as long as the
// repository needs (countingReader.watchStall). The rule is git's own for transfers it makes,
// http.lowSpeedLimit over http.lowSpeedTime, here 1 MiB in 5 minutes: about 3.5 KiB/s, far under
// the share of a cache's sending rate a pod gets even when every stream the cache allows at once
// is running (repocache.maxStreams), so only a transfer that has stopped falls below it.
const (
	CacheStreamLowSpeedBytes = 1 << 20
	CacheStreamLowSpeedTime  = 5 * time.Minute
)

// CloneTimeout is the one bound ensureRepoClone gives the shared clone's size-following steps
// (cloneSteps): on the tmux runtime its whole `jj git clone` from GitHub; in a Kubernetes issue pod
// its `git init`, and then afresh, once the fill's transfers are done, the Jujutsu setup after
// them: `jj git init --colocate`, the sparse clear and abandon, and default bookmark tracking.
// FetchBudget separately bounds the cache wait and data transfers between those steps.
const CloneTimeout = 30 * time.Minute

// CheckoutTimeout is the bound of a command that writes a whole working copy — every file of the
// repository's tree into a workspace that holds none — which is the issue's checkout (`jj sparse
// reset`, Provision) and a task's (ProvisionTask), so the next such command takes this constant
// rather than one of its own. One write of the largest repository a project then worked in,
// example-org/oss-verify-proofs-internal, 282,134 files and 11.56 GiB, took 548.8 s and 554.9 s
// in an issue pod: this is 6.5 times that measured run, and three times it at the worst rate
// measured over a 60-second window of it (10.0 MiB/s, which writes the 11.56 GiB in 19.7
// minutes).
const CheckoutTimeout = time.Hour

// Command is one process the provisioner runs, each bounded independently of every other: most
// hold the runner's own slow-command budget (RunChecked), each of the fetch's transfers and checks
// holds what remains of its request's bound instead (Fetch, FetchRequest.Bound), a command run with
// CacheGitWithin holds the timeout it is given, each size-following step of the shared
// clone's clone holds what remains of CloneTimeout (ensureRepoClone), and the issue's checkout
// holds CheckoutTimeout (Provision, Request.CheckoutBound) — never a budget shared
// across the whole provisioning sequence. Stdin is the whole of what the process reads on its
// standard input (CacheGitStdin); "" leaves it the null device's empty input.
type Command struct {
	Argv    []string
	Env     []string
	Dir     string
	Stdin   string
	Timeout time.Duration
	// Clone is the shared clone whose workspace Dir is, for a jj command run in a workspace's own
	// directory (RunCheckedIn, which also names Dir with -R): the runner refuses one whose `.jj`
	// is missing or not a real directory, or whose `.jj/repo` names any other repository
	// (disarmLegacyConfig). "" for a command that opens the shared clone itself (-R, onClone) or
	// no repository.
	Clone string
}

// exitedHook, when set, is handed each command execRunner.Run ran and its process's state once it
// ended, for a test of this package that must tell how a command ended: Result's ExitCode is -1
// for every signaled process, so it cannot tell a SIGTERM from a SIGKILL. Nothing outside the
// package's tests sets it.
var exitedHook atomic.Pointer[func(Command, *os.ProcessState)]

// Result is the process result. A non-zero ExitCode, or TimedOut, is a process failure; a
// non-nil Run error means the process could not be started or observed, or a signal other than
// its timeout's ended it, which leaves it no exit code of its own.
type Result struct {
	Stdout   string
	Stderr   string
	ExitCode int
	TimedOut bool
}

// Runner is injected so provisioning's exact argv, environment, directory, and timeout are
// testable without a network. Its Timeout is the daemon's slow-command budget.
type Runner interface {
	Timeout() time.Duration
	Run(context.Context, Command) (Result, error)
}

// Request contains the credential and identity of the repository to provision. Repo is the
// configured GitHub owner/repository name, for example "sjawhar/legion-smoke". DefaultBranch is
// the repository's default branch as GitHub names it, a branch name used verbatim
// (release/v7.1): the base an issue with no branch starts at, and the branch an issue pod's clone
// fetches beside the issue's own.
type Request struct {
	StateDir         string
	Repo             ghrepo.Repository
	Issue            string
	DefaultBranch    string
	CredentialHelper string
	// Source is how FromGitHub or ForIssuePod reaches the repository.
	Source Source
	// Log takes the one line provisioning logs: the commits it set aside when it started a merged
	// issue's workspace at the default branch (createWorkspace).
	Log func(line string)
	// StoreLock, when set, is held around every command provisioning runs on the repository's
	// shared clone — its clone, fetch, bookmark reads and writes, the workspace's registration,
	// git worktree bookkeeping and configuration — and let go before the checkout writes the
	// issue's own working copy (`jj sparse reset` in the workspace the registration made with no
	// files): of the steps whose time follows the repository's size, the one that writes nothing of
	// the clone's. A daemon that provisions several issues of one repository at once hands each the
	// clone's one lock, so their checkouts run side by side and nothing else of the clone ever does.
	// Nil holds nothing: a pod provisions its one issue alone.
	StoreLock sync.Locker
	// CheckoutSlot, when set, waits for one of the places a daemon bounds its checkouts by and
	// returns the release of the place it took, or ctx's error once ctx ends first. Provision waits
	// for a place only after it has let StoreLock go, and holds it around the checkout alone, the
	// step the bound exists for: a provision waiting on its repository's store lock holds no place,
	// so no other repository's checkout waits behind it. The order is StoreLock, let go, then a
	// place, and nothing that holds a place waits on a store lock. Nil bounds nothing: a pod checks
	// out its one issue alone.
	CheckoutSlot func(ctx context.Context) (release func(), err error)
	// CheckoutBound is the time the checkout gets, in place of CheckoutTimeout when set: the bound
	// of the one provisioning command that writes the issue's whole working copy (`jj sparse
	// reset`), whose time follows the repository's size. Production leaves it unset and takes
	// CheckoutTimeout; a test sets a short one to prove the checkout is bounded by this and not by
	// the runner's slow-command budget.
	CheckoutBound time.Duration
	// Steps, when set, is the step clock of the provision (Steps): Provision begins its own steps
	// on it, and hands it to the issue pod's fill, which begins the fill's. workspace-init's
	// provision sets it, and logs its lines through its own log; the tmux runtime leaves it nil,
	// which logs nothing, so a pane's provision gains no line.
	Steps *Steps
}

// checkoutPlace waits for one of request's checkout places (CheckoutSlot) and returns its release;
// a request with no CheckoutSlot takes none.
func (r Request) checkoutPlace(ctx context.Context) (func(), error) {
	if r.CheckoutSlot == nil {
		return func() {}, nil
	}
	return r.CheckoutSlot(ctx)
}

// checkoutBound is the time the checkout gets: CheckoutBound, or CheckoutTimeout.
func (r Request) checkoutBound() time.Duration {
	if r.CheckoutBound > 0 {
		return r.CheckoutBound
	}
	return CheckoutTimeout
}

// storeLock is a Request's StoreLock, or nothing when it names none, and whether this provision
// holds it.
type storeLock struct {
	locker sync.Locker
	held   bool
}

func (l *storeLock) lock() {
	if l.locker != nil && !l.held {
		l.locker.Lock()
		l.held = true
	}
}

func (l *storeLock) unlock() {
	if l.locker != nil && l.held {
		l.locker.Unlock()
		l.held = false
	}
}

// Workspace is the durable location and branch bookmark for one issue. Dir has the shape
// <state>/workspaces/<owner>/<repo>/<lowercase issue>; Clone, the clone the workspace is a jj
// workspace of, <state>/repos/github.com/<owner>/<repo> — under tmux the one every issue workspace
// of the repository shares, under Kubernetes the issue pod's own on its own volume. Repo is the
// repository, and DefaultBranch its default branch, which Provision sets from its request (Location
// leaves it empty: no path depends on it). TaskCopy reports whether this Workspace is a task's own
// working copy beside its issue's (taskLocation, ProvisionTask), which has no default branch to
// start at and whose bookmark refusals offer only ways out that keep the task's branch.
type Workspace struct {
	Dir           string
	Bookmark      string
	Clone         string
	Repo          ghrepo.Repository
	DefaultBranch string
	TaskCopy      bool
}

// No runtime keeps the provisioning token from a tree agent with a boundary. In a Kubernetes issue
// pod, workspace-init holds the token and runs git in the clone the issue's agents write on the
// issue's volume; on the tmux runtime the credentialed clone and fetch run in the shared clone, and
// panes share the daemon's uid and can read the daemon's files anyway. On both, what the runner
// adds below is defence: no hook runs, no git starts its automatic maintenance (pinnedGitConfig),
// git reaches a remote over https alone (transportEnvironment), and each legacy configuration file
// jj would migrate is removed before jj runs (disarmLegacyConfig). The clone's other git
// configuration applies to its fetch, and nothing here claims that nothing else it names can run.

// pinnedGitConfig is git configuration every process provisioning starts reads last, after the
// shared clone's and after the command's own: no hook runs, wherever the clone's hooks directory
// or its core.hooksPath points, and no git starts git's automatic maintenance, whatever the
// clone's own gc.auto, gc.autoPackLimit or maintenance.auto say. Every git fetch, the one jj
// starts included, otherwise starts `git maintenance run --auto --detach`, whose `git gc --auto`
// outlives the fetch and takes the clone's ref locks, HEAD's among them, while jj is still
// exporting the refs that fetch moved: jj gives up on such a lock and fails the provision
// (#5349). git 2.51 made that maintenance let go of the locks, and the image's git
// is older. So no process provisioning starts holds a lock of the clone once it has returned. git
// would read GIT_CONFIG_PARAMETERS (its `-c`) after the pins, so no process provisioning starts
// inherits it.
var pinnedGitConfig = slices.Concat([][2]string{{"core.hooksPath", "/dev/null"}}, noAutoMaintenance)

// noAutoMaintenance is the git configuration under which a git starts none of git's automatic
// maintenance, no `git maintenance run --auto` and no `git gc --auto`, whatever the repository's own
// gc.auto, gc.autoPackLimit or maintenance.auto say, when git reads it after every file. Every
// process provisioning starts reads it among the pins (pinnedGitConfig), a reviewer's git reads it
// in its own clone (ReviewGitConfig), and an issue pod's clone holds it in its own configuration
// (configureIssueCloneMaintenance).
var noAutoMaintenance = [][2]string{{"gc.auto", "0"}, {"maintenance.auto", "false"}}

// transportEnvironment is set on every process provisioning starts before the command's own
// environment: git reaches a remote over https alone, so a url.<base>.insteadOf the tree wrote
// cannot turn a clone or fetch into an ext:: command, an ssh command, or a local path.
var transportEnvironment = []string{"GIT_ALLOW_PROTOCOL=https"}

type execRunner struct {
	// start starts each command (procgroup.Starter, never nil), which every caller names: the
	// daemon's and `legion workspace-init`'s is procgroup.NoReaper, and a shim's is its own guard's
	// (internal/shim's adoptionDir), which holds the child out of the reaper of the shim's orphans.
	// This package names none itself, so the start that reaps nothing never flows into a shim's
	// program (internal/startwalk, which is not told one caller of a function from another).
	start   procgroup.Starter
	timeout time.Duration
	// tools maps each command's name to the executable boot resolved for it.
	tools map[string]string
	// environ is the environment each child's is built from (Run), or nil for this process's own
	// (os.Environ, read at each command).
	environ []string
	// enter, when set, is given each child's process attributes once its process group is set
	// (procgroup.Configure), so the child starts in the namespaces it names (NewRunnerEntering).
	enter func(*syscall.SysProcAttr)
}

// NewRunner returns the production process runner, which starts each command with start
// (execRunner.start). The supplied timeout is applied to every command separately, rather than
// bounding the whole provisioning sequence. Each child's environment is built from this process's
// own.
func NewRunner(start procgroup.Starter, timeout time.Duration, tools map[string]string) Runner {
	return execRunner{start: start, timeout: timeout, tools: tools}
}

// NewRunnerIn is NewRunner whose children's environments are built from environ instead of this
// process's: the environment `legion workspace-init` was handed, which a test of the command run
// inside its test process hands it without changing that process's own.
func NewRunnerIn(start procgroup.Starter, environ []string, timeout time.Duration, tools map[string]string) Runner {
	return execRunner{start: start, timeout: timeout, tools: tools, environ: slices.Clone(environ)}
}

// NewRunnerEntering is NewRunner whose every child starts in the namespaces enter writes into its
// process attributes: a reviewer's role-init provisions the reviewer's own clone with each git and
// jj in the role's own unprivileged user namespace, as the role's shim runs (internal/launcher's
// enterRoleUserNamespace), so no command that clone's configuration names runs with role-init's
// power over the mounts that cover what no role may read.
func NewRunnerEntering(start procgroup.Starter, timeout time.Duration, tools map[string]string, enter func(*syscall.SysProcAttr)) Runner {
	return execRunner{start: start, timeout: timeout, tools: tools, enter: enter}
}

func (r execRunner) Timeout() time.Duration {
	return r.timeout
}

func (r execRunner) Run(ctx context.Context, command Command) (Result, error) {
	if command.Timeout <= 0 {
		return Result{}, fmt.Errorf("workspace command has no timeout: %s", strings.Join(command.Argv, " "))
	}
	// A child with an empty Dir inherits the working directory of the process that starts it, and
	// a relative Dir resolves against that same directory: either way exec would chdir somewhere
	// the caller never chose, and a git or jj that searches upward from there opens a repository
	// the caller never named. It is one rule, so it is one refusal: every call site in this
	// package names an absolute directory it owns and knows is there.
	if !filepath.IsAbs(command.Dir) {
		return Result{}, fmt.Errorf("workspace command names no absolute working directory of its own (%q): %s", command.Dir, strings.Join(command.Argv, " "))
	}
	bounded, cancel := context.WithTimeout(ctx, command.Timeout)
	defer cancel()

	executable, ok := r.tools[command.Argv[0]]
	if !ok {
		return Result{}, fmt.Errorf("workspace command %s is not a tool the daemon resolved at boot", command.Argv[0])
	}
	args := command.Argv[1:]
	if command.Argv[0] == "jj" {
		root := jjWorkspaceRoot(command)
		if root == "" {
			// A jj command that names no -R is one of provisioning's two that create a repository,
			// and jj would read an enclosing one's configuration as well as creating its own, and
			// write that one when it still holds a legacy .jj/repo/config.toml to migrate.
			if err := refuseEnclosingWorkspace(command.Dir); err != nil {
				return Result{}, err
			}
		}
		guarded, err := guardWorkspace(root, command.Clone, true)
		if err != nil {
			return Result{}, err
		}
		if err := disarmLegacyConfig(guarded.jjDir, guarded.repo); err != nil {
			return Result{}, err
		}
		// jj starts the git its configuration names, and a tree agent can still set that where
		// disarmLegacyConfig does not reach: on the tmux runtime a pane shares the config home jj
		// keeps a repository's configuration in. A --config flag outranks every configuration
		// file, so jj starts the git boot resolved.
		git, ok := r.tools["git"]
		if !ok {
			return Result{}, errors.New("workspace command jj needs the git the daemon resolved at boot")
		}
		args = append([]string{"--config=git.executable-path=" + TOMLString(git)}, args...)
	}
	child := exec.CommandContext(bounded, executable, args...)
	child.Dir = command.Dir
	// Provisioning's children take their git configuration from the caller's intent, never from
	// the process that happens to start them: the GIT_CONFIG_* block the environment carries goes
	// before transportEnvironment and the command's own entries are merged in, so pinGitConfig
	// counts the command's own pairs alone (withoutGitConfigPairs). A Legion pod hands every
	// process such a block, a role's GitHub credential helper among them, which no clone or fetch
	// provisioning starts may read. The environment those entries are taken from is the one the
	// runner was made with (NewRunnerIn), or this process's own.
	environ := r.environ
	if environ == nil {
		environ = os.Environ()
	}
	base := withoutGitConfigPairs(runtime.WithoutNATSSeeds(environ))
	env, err := pinGitConfig(without(merge(merge(base, transportEnvironment), command.Env), "GIT_CONFIG_PARAMETERS"))
	if err != nil {
		return Result{}, err
	}
	child.Env = env
	if command.Stdin != "" {
		child.Stdin = strings.NewReader(command.Stdin)
	}
	// A command that reaches a remote over https can have git spawn git-remote-https, a helper
	// holding the same stdout/stderr pipes: exec.CommandContext alone only kills the direct child
	// when bounded expires, and that helper, now reparented, can keep the pipe open forever,
	// leaving Wait (and so Run) never returning. procgroup.Configure's Setpgid plus Cancel stops
	// the whole process group instead, helper and all: SIGTERM to the group, a grace in which a
	// git that handles it removes the lock files it holds, then SIGKILL to whatever of the group
	// outlived the grace. After that, Wait normally returns an ordinary *exec.ExitError for the
	// signaled process.
	killed := procgroup.Configure(child)
	if r.enter != nil {
		r.enter(child.SysProcAttr)
	}
	var stdout, stderr bytes.Buffer
	child.Stdout = &stdout
	child.Stderr = &stderr
	err = procgroup.Run(child, r.start)
	if hook := exitedHook.Load(); hook != nil && child.ProcessState != nil {
		(*hook)(command, child.ProcessState)
	}
	result := Result{Stdout: stdout.String(), Stderr: stderr.String()}
	// TimedOut is read before the run's own error is propagated, not after: exec reports a command
	// whose Cancel succeeded and which then exited cleanly as the context's error (watchCtx), and
	// procgroup.Err passes context.DeadlineExceeded through, so a git that handles its SIGTERM,
	// removes its lock and exits 0 inside the grace would otherwise be reported as a command that
	// could not be run rather than as the timeout it is.
	result.TimedOut = killed() && errors.Is(bounded.Err(), context.DeadlineExceeded)
	if runErr := procgroup.Err(err); runErr != nil && !result.TimedOut {
		return result, runErr
	}
	result.ExitCode = child.ProcessState.ExitCode()
	return result, nil
}

// guardedWorkspace is what a jj command has opened after guardWorkspace held each untrusted path
// to the Location layout. disarmLegacyConfig only removes the legacy files jj would migrate.
type guardedWorkspace struct {
	jjDir string
	repo  string
}

// guardWorkspace holds every refusal a jj command can reach, in order: the workspace and clone
// layout components; the .jj a workspace command opens; the shared clone's .jj and .jj/repo; and
// the workspace's .jj/repo pointer. Callers that will write a workspace path but not yet open jj
// (Provision and Remove) pass requireJJ false: the same layout guard refuses a
// symlinked target before it creates, renames or removes anything outside the layout.
//
// jj 0.38 and later keep a repository's and a workspace's own configuration in the config home,
// under the id an id file inside `.jj` names. While that id is missing, jj migrates the legacy file
// beside it into the config home and reads it (lib/src/secure_config.rs, maybe_load_config and
// maybe_migrate_legacy_config; automatic until jj 0.49). Those are a workspace's
// `.jj/workspace-config.toml` beside `.jj/workspace-config-id`, and its repository's
// `config.toml` beside `config-id`. Removing the legacy file leaves jj to open an empty
// configuration of its own, never one a tree agent wrote. The worker image's jj is 0.46; the tmux
// daemon refuses a host jj older than 0.38 (internal/daemon's resolveTools).
//
// A workspace with no `.jj` is refused when requireJJ and clone are set: it was provisioned with
// one, and without it a jj command lacking -R walks up to an ancestor holding a `.jj`
// (cli_util.rs, find_workspace_dir). RunCheckedIn names its workspace with -R, under which jj
// never walks up; the refusal names the missing `.jj` before jj runs at all. A missing `.jj` with
// no clone (a command that opens the clone itself with -R, or `jj git clone`, which opens none) is
// left for jj.
//
// This holds against a tree-written path present before the command begins. A write in the instant
// between this guard and jj's own read is outside it: a hostile role already has every sibling
// workspace on the volume to delete directly.
func guardWorkspace(root, clone string, requireJJ bool) (guardedWorkspace, error) {
	if root == "" {
		return guardedWorkspace{}, nil
	}
	for _, dir := range []string{root, clone} {
		if err := refuseSymlinkedLayout(root, dir); err != nil {
			return guardedWorkspace{}, err
		}
	}
	if !requireJJ {
		return guardedWorkspace{}, nil
	}
	jjDir := filepath.Join(root, ".jj")
	info, err := os.Lstat(jjDir)
	if errors.Is(err, fs.ErrNotExist) && clone == "" {
		return guardedWorkspace{}, nil
	}
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return guardedWorkspace{}, fmt.Errorf("refusing to run jj in %s: it has no .jj of its own, which a workspace of the shared clone %s always has", root, clone)
	case err != nil || !info.IsDir():
		return guardedWorkspace{}, fmt.Errorf("refusing to run jj in %s: its .jj is not a real directory (%v)", root, describeEntry(info, err))
	}
	repo, err := sharedRepository(jjDir, clone)
	if err != nil {
		return guardedWorkspace{}, err
	}
	return guardedWorkspace{jjDir: jjDir, repo: repo}, nil
}

// disarmLegacyConfig removes each legacy configuration file jj would migrate. guardWorkspace has
// already held jjDir and repo to a real workspace and the shared clone, respectively. An empty
// jjDir is a command that opens no workspace yet (jj git clone): it is an invariant that disarming
// only operates on a path the guard actually resolved, never a relative path that falls through to
// the daemon's current working directory.
func disarmLegacyConfig(jjDir, repo string) error {
	if jjDir == "" {
		return nil
	}
	legacy := map[string][2]string{
		jjDir: {"workspace-config-id", "workspace-config.toml"},
		repo:  {"config-id", "config.toml"},
	}
	for dir, names := range legacy {
		if _, err := os.Stat(filepath.Join(dir, names[0])); !errors.Is(err, fs.ErrNotExist) {
			continue
		}
		file := filepath.Join(dir, names[1])
		if err := os.Remove(file); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("remove %s, which jj would migrate into the configuration it reads: %w", file, err)
		}
	}
	return nil
}

// GuardJJ holds the workspace at dir to the layout before a jj command that a process other than
// the daemon's own runner starts there, with the guards that runner runs before each of its own
// (execRunner.Run): the layout's components and the workspace's .jj, its .jj/repo naming the shared
// clone that Location puts beside it (guardWorkspace), and no legacy configuration file that jj
// would migrate into the configuration it reads (disarmLegacyConfig, which removes each). The clone
// is derived from dir's place in the layout and from nothing inside dir, by the derivation
// WorkspaceOf makes (layoutWorkspace). The Kubernetes issue pod's launcher calls it before its
// workspace read (R6 of #5285). An error is a workspace in which no jj command is
// to run.
func GuardJJ(dir string) error {
	located, err := layoutWorkspace(dir)
	if err != nil {
		return fmt.Errorf("refusing to run jj in %s: %w", dir, err)
	}
	guarded, err := guardWorkspace(located.Dir, located.Clone, true)
	if err != nil {
		return err
	}
	return disarmLegacyConfig(guarded.jjDir, guarded.repo)
}

// refuseSymlinkedLayout refuses an operation at root when dir, or any of the directories above it
// up to the state directory (layoutDepth of them in all), is a symlink, naming it. Provisioning
// creates every one as a real directory; a symlink there would make jj open, and workspace
// creation, removal or the legacy-file disarm write into, a copy outside the workspace layout
// below the state directory. The state directory itself is not checked: an operator may reach it
// through a symlink. A component that does not exist is no symlink, so it is passed over.
func refuseSymlinkedLayout(root, dir string) error {
	for range layoutDepth {
		if dir == "" || dir == filepath.Dir(dir) {
			return nil
		}
		info, err := os.Lstat(dir)
		switch {
		case err == nil && info.Mode()&fs.ModeSymlink != 0:
			return fmt.Errorf("refusing workspace operation in %s: %s is a symlink, and no directory of the workspace layout below the state directory is one", root, dir)
		case err != nil && !errors.Is(err, fs.ErrNotExist):
			return fmt.Errorf("refusing workspace operation in %s: %w", root, err)
		}
		dir = filepath.Dir(dir)
	}
	return nil
}

// refuseEnclosingWorkspace refuses a jj command that creates a repository of its own — `jj git
// clone` and `jj git init --colocate`, the only two provisioning runs that name no -R — when dir,
// or any directory above it, holds a `.jj`.
//
// jj has no ceiling option: it searches upward from the directory it runs in for the closest
// `.jj` and opens that repository, which is how a test in a Legion issue pod came to write the
// pod's shared clone at /legion/repos/github.com/cybermonklabs/legion. The walk counts only a `.jj`
// that is a directory, because that is all jj counts: a regular file named `.jj` is not jj's
// workspace pointer — that is the file `.jj/repo` inside a `.jj` directory — and jj 0.45.1 run
// below a directory holding a regular file named `.jj` answers `Error: There is no jj repo in
// "."`. The entry is read with os.Stat, which follows symlinks as jj does, so a `.jj` symlink
// pointing at a directory counts; a component that does not exist holds no `.jj`, so it is
// passed over, as refuseSymlinkedLayout does. The walk costs a handful of os.Stat calls once per
// clone, which is why nothing here is cached.
//
// The walk starts at the directory read physically, not at the path the caller named: a child
// chdir'd into a path that holds a symlink asks the kernel where it stands, and the kernel
// answers with the resolved path, so jj walks up from the link's target. A lexical walk with
// filepath.Dir would pass over every `.jj` above that target and let the command open that
// repository and read its configuration, writing a config-id there when it still holds a legacy
// `.jj/repo/config.toml` to migrate — which is exactly the state directory an operator reaches
// through a symlink, the one refuseSymlinkedLayout deliberately allows, standing on a checkout.
// The refusal names both paths when they differ, so an operator reading a symlinked state
// directory sees the path it configured and the path jj stands in as one fact.
func refuseEnclosingWorkspace(dir string) error {
	resolved, err := resolvedPath(dir)
	if err != nil {
		return fmt.Errorf("refusing to run jj in %s: resolve it as the child would stand in it: %w", dir, err)
	}
	named := dir
	if resolved != dir {
		named = dir + ", which resolves to " + resolved
	}
	for above := resolved; ; {
		enclosing := filepath.Join(above, ".jj")
		switch info, err := os.Stat(enclosing); {
		case err == nil && info.IsDir():
			return fmt.Errorf("refusing to run jj in %s: %s is a Jujutsu repository, and this jj command creates a repository of its own and reads that one's configuration as well, and when it still holds a legacy .jj/repo/config.toml, migrates it, moving the file into the config home and writing a config-id beside where it was, so the run writes that repository too; the directory the daemon provisions under must sit inside no Jujutsu repository — under `runtime: tmux` it is legion.yaml's state_dir, which a relative value resolves against the configuration file's own directory, so a legion.yaml kept inside a checkout puts the shared clone under that checkout's .jj", named, enclosing)
		case err != nil && !errors.Is(err, fs.ErrNotExist):
			return fmt.Errorf("refusing to run jj in %s: read %s: %w", dir, enclosing, err)
		}
		parent := filepath.Dir(above)
		if parent == above {
			return nil
		}
		above = parent
	}
}

// sharedRepository is the repository directory jj opens for the workspace whose `.jj` is jjDir,
// held to the shared clone's own `.jj/repo`: clone's when the command names one (a workspace of
// it), else the root's own (the command opens the clone itself). The clone's `.jj` and its
// `.jj/repo` must each be a real directory, not a symlink or a file. A workspace names its
// repository in its `.jj/repo` file, which a tree agent can rewrite. The path that file names is
// built as jj builds it (workspaceRepository, never cleaned) and stat'ed by the kernel, which
// resolves it physically as jj's canonicalize does; it must be the same directory as the clone's
// own (os.SameFile), or the command is refused, naming both, before jj opens a repository Legion
// did not provision and before anything there is removed. The refusal names the path the file
// holds quoted (%q), as data: a role writes it, and the refusal reaches the issue's architect and
// the controller as a read's error (the Legion reviewer's point 14 on R6 of
// #5285), so a path of several lines reaches them as one quoted string.
func sharedRepository(jjDir, clone string) (string, error) {
	own := filepath.Join(jjDir, "repo")
	if clone != "" {
		cloneJJ := filepath.Join(clone, ".jj")
		if info, err := os.Lstat(cloneJJ); err != nil || !info.IsDir() {
			return "", fmt.Errorf("refusing to run jj in %s: %s is not the shared clone's own .jj directory (%v)", filepath.Dir(jjDir), cloneJJ, describeEntry(info, err))
		}
		own = filepath.Join(cloneJJ, "repo")
	}
	ownInfo, err := os.Lstat(own)
	if err != nil || !ownInfo.IsDir() {
		return "", fmt.Errorf("refusing to run jj in %s: %s is not the shared clone's own repository directory (%v)", filepath.Dir(jjDir), own, describeEntry(ownInfo, err))
	}
	if clone == "" {
		return own, nil
	}
	expected, err := filepath.EvalSymlinks(own)
	if err != nil {
		return "", fmt.Errorf("refusing to run jj in %s: resolve the shared clone's %s: %w", filepath.Dir(jjDir), own, err)
	}
	target, err := workspaceRepository(jjDir)
	if err != nil {
		return "", fmt.Errorf("refusing to run jj in %s: read its .jj/repo: %w", filepath.Dir(jjDir), err)
	}
	if opened, err := os.Stat(target); err != nil || !os.SameFile(opened, ownInfo) {
		named := target
		if resolved, err := filepath.EvalSymlinks(target); err == nil {
			named = resolved
		}
		return "", fmt.Errorf("refusing to run jj in %s: its .jj/repo names %q, not the shared clone's %s", filepath.Dir(jjDir), named, expected)
	}
	return expected, nil
}

// workspaceRepository is the path jj opens as the repository of the workspace whose `.jj` is
// jjDir, built as jj's DefaultWorkspaceLoader builds it (lib/src/workspace.rs, verified against
// jj 0.46.0-sami): `.jj/repo` itself unless it is a regular file, else the path that file holds,
// appended to `.jj` unless it is absolute. It is never cleaned: jj canonicalizes it physically,
// each symlink resolved before a `..` after it, and filepath.Join would cancel `link/..` before
// anything resolved `link`, naming a different directory than the one jj opens.
//
// The pointer file is read through readGitdir, the bounded read of a pointer file a role can
// write, with no link followed and no wait: a tree agent can write it, and this read runs under
// whatever the runner's caller holds — the tmux daemon's outbox provisions with the repository's
// store lock held, which every later provision of the repository waits on. A `.jj/repo` that is
// neither a directory nor a regular file (a FIFO, a socket, a device), even one swapped in after
// the stat that tells a directory from a file, is refused rather than waited on, one larger than
// any path jj writes (4096 bytes) is refused rather than read whole into memory, and a symlink to
// a regular file, which jj never writes there, is refused rather than followed.
func workspaceRepository(jjDir string) (string, error) {
	repo := filepath.Join(jjDir, "repo")
	info, err := os.Stat(repo)
	if err != nil {
		return "", err
	}
	if info.IsDir() {
		return repo, nil
	}
	pointer, err := readGitdir(repo)
	if err != nil {
		return "", err
	}
	if filepath.IsAbs(pointer) {
		return pointer, nil
	}
	return jjDir + string(filepath.Separator) + pointer, nil
}

// describeEntry says what a path that should be a directory is instead.
func describeEntry(info fs.FileInfo, err error) string {
	switch {
	case err != nil:
		return err.Error()
	case info.Mode()&fs.ModeSymlink != 0:
		return "a symlink"
	default:
		return "not a directory"
	}
}

// jjWorkspaceRoot is the workspace a jj command acts on: the value of its last -R (or
// --repository) flag, and nothing else. Command.Dir is purely the working directory the child
// runs in, so a command that names no -R names no workspace here. Provisioning names a directory
// for its two rootless commands too — `jj git clone` and `jj git init --colocate`, neither of
// which takes a -R — and reading that directory as a workspace root would send them through
// guardWorkspace into refuseSymlinkedLayout, which walks layoutDepth ancestors and would there
// Lstat the state directory itself, the one directory deliberately left unchecked because an
// operator may reach it through a symlink.
func jjWorkspaceRoot(command Command) string {
	root := ""
	for i, arg := range command.Argv {
		switch {
		case (arg == "-R" || arg == "--repository") && i+1 < len(command.Argv):
			root = command.Argv[i+1]
		case strings.HasPrefix(arg, "--repository="):
			root = strings.TrimPrefix(arg, "--repository=")
		}
	}
	return root
}

// merge is base with each override entry replacing the entry of the same name, or appended.
func merge(base, overrides []string) []string {
	environment := append([]string(nil), base...)
	positions := make(map[string]int, len(environment))
	for index, entry := range environment {
		positions[environmentKey(entry)] = index
	}
	for _, entry := range overrides {
		key := environmentKey(entry)
		if index, found := positions[key]; found {
			environment[index] = entry
			continue
		}
		positions[key] = len(environment)
		environment = append(environment, entry)
	}
	return environment
}

// without is environment with no entry named key.
func without(environment []string, key string) []string {
	return slices.DeleteFunc(environment, func(entry string) bool { return environmentKey(entry) == key })
}

// withoutGitConfigPairs is environment with no GIT_CONFIG_COUNT and none of the
// GIT_CONFIG_KEY_<n>/GIT_CONFIG_VALUE_<n> pairs it counts. The whole block goes, rather than the
// count alone, because either half left behind misleads pinGitConfig: an inherited count with no
// matching keys has git read pairs that are not there and numbers the pins past them, and
// inherited keys with no count are the pairs the pins are then numbered over. A command that
// needs a pair names it in Command.Env, which is merged in after this.
func withoutGitConfigPairs(environment []string) []string {
	return slices.DeleteFunc(environment, func(entry string) bool {
		key := environmentKey(entry)
		return key == "GIT_CONFIG_COUNT" || strings.HasPrefix(key, "GIT_CONFIG_KEY_") || strings.HasPrefix(key, "GIT_CONFIG_VALUE_")
	})
}

// pinGitConfig appends pinnedGitConfig after the GIT_CONFIG_COUNT/GIT_CONFIG_KEY_n/
// GIT_CONFIG_VALUE_n pairs environment already carries, so git reads the pins after every other
// entry. They travel in the environment rather than as -c flags because jj, not this code, starts
// the git that clones and fetches.
func pinGitConfig(environment []string) ([]string, error) {
	count := 0
	for _, entry := range environment {
		if value, ok := strings.CutPrefix(entry, "GIT_CONFIG_COUNT="); ok {
			parsed, err := strconv.Atoi(value)
			if err != nil || parsed < 0 {
				return nil, fmt.Errorf("GIT_CONFIG_COUNT is %q, not a count of configuration pairs", value)
			}
			count = parsed
		}
	}
	pins := []string{"GIT_CONFIG_COUNT=" + strconv.Itoa(count+len(pinnedGitConfig))}
	for offset, pair := range pinnedGitConfig {
		index := strconv.Itoa(count + offset)
		pins = append(pins, "GIT_CONFIG_KEY_"+index+"="+pair[0], "GIT_CONFIG_VALUE_"+index+"="+pair[1])
	}
	return merge(environment, pins), nil
}

func environmentKey(entry string) string {
	key, _, _ := strings.Cut(entry, "=")
	return key
}

// TOMLString is value as one TOML basic string, the form jj reads a --config value in: jj
// refuses a bare value such as legion-implementer[bot]. A `"` and a `\` are escaped, and each
// control character, which a TOML basic string may not hold bare, is written as \uXXXX. Every
// other byte is value's own.
func TOMLString(value string) string {
	var quoted strings.Builder
	quoted.Grow(len(value) + 2)
	quoted.WriteByte('"')
	for i := range len(value) {
		switch b := value[i]; {
		case b == '"' || b == '\\':
			quoted.WriteByte('\\')
			quoted.WriteByte(b)
		case b < 0x20 || b == 0x7f:
			fmt.Fprintf(&quoted, `\u%04X`, b)
		default:
			quoted.WriteByte(b)
		}
	}
	quoted.WriteByte('"')
	return quoted.String()
}

// jjString is name as a jj string literal, the form every jj argument here takes a bookmark name
// in: jj parses a bookmark argument, a `--branch` and a bookmark list's name pattern (`exact:`
// selects how a pattern matches, not that its text is literal) and a revset symbol as expressions,
// so a bare `release#stable` fails to parse and a bare `release|stable` matches `release` or
// `stable`. Quoted, every name git accepts is the one name it is. jj's string literal escapes `\`
// and `"` as a TOML basic string does. It reads no \uXXXX, which TOMLString writes for a control
// character, but no name here holds one: git refuses a control character in a ref name
// (git check-ref-format).
func jjString(name string) string { return TOMLString(name) }

// runCommand runs argv with the runner's own slow-command budget: run is nil-checked before
// run.Timeout() is ever read, so a nil Runner always returns the error below rather than a panic.
func runCommand(ctx context.Context, run Runner, argv []string, env []string, dir string) (Result, error) {
	if run == nil {
		return Result{}, errors.New("workspace runner is required")
	}
	return runCommandTimeout(ctx, run, argv, env, dir, run.Timeout())
}

// runCommandTimeout is runCommand, but for timeout instead of the runner's own slow-command
// budget: runCommand itself calls it with run.Timeout(); Fetch calls it with what remains of its
// request's bound (FetchRequest.Bound, FetchTimeout by default) for each of its transfers and
// checks; CacheGitWithin with the timeout its caller gives it (the repository cache's repack); and
// ensureRepoClone with CloneTimeout.
func runCommandTimeout(ctx context.Context, run Runner, argv []string, env []string, dir string, timeout time.Duration) (Result, error) {
	if run == nil {
		return Result{}, errors.New("workspace runner is required")
	}
	if timeout <= 0 {
		return Result{}, errors.New("workspace runner timeout must be positive")
	}
	return run.Run(ctx, Command{Argv: argv, Env: env, Dir: dir, Timeout: timeout})
}

// RunChecked runs argv with the runner's budget, env over the process environment, in dir: a
// process that could not start, exited non-zero, or outlived the budget is an error naming the
// command.
func RunChecked(ctx context.Context, run Runner, argv []string, env []string, dir string) (Result, error) {
	result, err := runCommand(ctx, run, argv, env, dir)
	return checkedResult(argv, result, err)
}

// RunCheckedIn is RunChecked for a jj command run in ws's own workspace, under the runner's own
// slow-command budget: run is nil-checked before run.Timeout() is ever read, so a nil Runner
// always returns the error below rather than a panic.
func RunCheckedIn(ctx context.Context, run Runner, ws Workspace, argv []string) (Result, error) {
	if run == nil {
		return Result{}, errors.New("workspace runner is required")
	}
	return runCheckedInWithin(ctx, run, ws, run.Timeout(), argv)
}

// runCheckedInWithin is RunCheckedIn, but for timeout instead of the runner's own slow-command
// budget: RunCheckedIn itself calls it with run.Timeout(), and Provision calls it with the
// checkout's own bound (Request.CheckoutBound, CheckoutTimeout by default). It names the workspace
// with -R and runs the command in ws.Dir itself, which is what makes that -R safe
// (runCheckedOnClone states the invariant), and names ws's shared clone so the runner can hold
// the workspace's `.jj` and `.jj/repo` to it (Command.Clone, guardWorkspace). Both Location paths
// must be non-empty: otherwise -R "" is exactly the rootless command an empty guard cannot bind
// to a workspace.
func runCheckedInWithin(ctx context.Context, run Runner, ws Workspace, timeout time.Duration, argv []string) (Result, error) {
	if run == nil {
		return Result{}, errors.New("workspace runner is required")
	}
	if ws.Dir == "" {
		return Result{}, errors.New("workspace directory is required")
	}
	if ws.Clone == "" {
		return Result{}, errors.New("workspace clone directory is required")
	}
	argv = append(slices.Clip(argv), "-R", ws.Dir)
	result, err := run.Run(ctx, Command{Argv: argv, Dir: ws.Dir, Clone: ws.Clone, Timeout: timeout})
	return checkedResult(argv, result, err)
}

// checkedResult is the checked runners' shared answer: a process that could not start, that a
// signal ended, that exited non-zero, or that outlived its budget is an error naming the command
// (answered, commandFailure). A clean exit whose I/O draining outlived WaitDelay
// (exec.ErrWaitDelay) is not this: execRunner.Run already reads that as the process's own true
// ExitCode, so it passes through the same as any other answer.
func checkedResult(argv []string, result Result, err error) (Result, error) {
	if err := answered(argv, result, err); err != nil {
		return Result{}, err
	}
	if result.ExitCode != 0 {
		return Result{}, commandFailure(argv, result)
	}
	return result, nil
}

// answered is nil when a run's status is an answer to read, and otherwise the error naming the
// command: a run that could not start or that a signal ended (runFailure), and one its budget
// ended (commandFailure). A read whose non-zero exit can mean something calls this first, since
// the exit such a run leaves is no answer: 0 for a run that erred, and for one its budget ended,
// whatever its kill left (-1 when the signal ended it, or the code of a git that handled its
// SIGTERM and exited inside the grace). Then it reads its answer.
func answered(argv []string, result Result, err error) error {
	if err != nil {
		return runFailure(argv, result, err)
	}
	if result.TimedOut {
		return commandFailure(argv, result)
	}
	return nil
}

// runFailure is a run that answered no status of its own, as an error naming the command: `run
// <argv>: <err>`, and beneath it the stderr the command wrote when a signal ended it
// (procgroup.Said). The runner leaves that stderr out of its own error, so a caller whose command
// can echo a credential scrubs result.Stderr before it reaches here, as Fetch's transfers
// (transferWithRetries), the shared clone's steps (cloneSteps.runIn) and its fetch
// (ensureFetchConfiguration) do.
func runFailure(argv []string, result Result, err error) error {
	return fmt.Errorf("run %s: %w", strings.Join(argv, " "), procgroup.Said(err, result.Stderr))
}

func commandFailure(argv []string, result Result) error {
	command := strings.Join(argv, " ")
	if result.TimedOut {
		return fmt.Errorf("command timed out: %s\n%s", command, strings.TrimSpace(result.Stderr))
	}
	return fmt.Errorf("command failed (exit %d): %s\n%s", result.ExitCode, command, strings.TrimSpace(result.Stderr))
}

// onClone is a jj command against the shared clone: never a snapshot of its working copy, which
// would run the working-copy filter, fsmonitor and signing programs a tree agent can configure,
// and never colored, so every read parses. `jj workspace add` is the one command on the clone jj
// refuses --ignore-working-copy on (createWorkspace). cloneDir must be non-empty, so it never
// builds -R "" — jjWorkspaceRoot treats that exactly as no -R.
func onClone(cloneDir string, args ...string) ([]string, error) {
	if cloneDir == "" {
		return nil, errors.New("workspace clone directory is required")
	}
	return append(append([]string{"jj"}, args...), "--ignore-working-copy", "--color=never", "-R", cloneDir), nil
}

// runCheckedOnClone is RunChecked for an onClone command, including its empty-clone refusal. One
// cloneDir reaches both the command's -R and Command.Dir, which is how every -R this package
// builds is kept safe: a jj command that names -R is safe because it runs in that same directory,
// not because the flag fences jj in. jj 0.45.1 loads the repository its working directory sits in
// before it applies -R — `jj -R <b> log` run inside a repository a that still held a legacy
// `.jj/repo/config.toml` migrated it, writing a/.jj/repo/config-id — so a -R whose Dir is some
// other directory still opens whatever repository that directory sits in. A child of
// provisioning's takes its working directory from the caller's intent, never from the process
// that starts it, and the clone is there whenever a command is built against it.
func runCheckedOnClone(ctx context.Context, run Runner, cloneDir string, args ...string) (Result, error) {
	argv, err := onClone(cloneDir, args...)
	if err != nil {
		return Result{}, err
	}
	return RunChecked(ctx, run, argv, nil, cloneDir)
}

// ensureFetchConfiguration writes the clone's jj settings, the step jj-configuration, and fetches
// from GitHub: for an issue pod's kept clone its delta (fetchIssuePod), imported into jj
// (jj-import) with the default branches tracked (jj-track); for a clone the issue pod's fill just
// made, nothing more (issuePodClone fetched it); and for the tmux runtime's clone, the default
// branch and the issue's.
func ensureFetchConfiguration(ctx context.Context, run Runner, cloneDir string, source remote) error {
	source.steps.Begin("jj-configuration")
	setting, err := runCheckedOnClone(ctx, run, cloneDir, "config", "get", "git.abandon-unreachable-commits")
	if err != nil {
		return err
	}
	if strings.TrimSpace(setting.Stdout) != "false" {
		if _, err := runCheckedOnClone(ctx, run, cloneDir, "config", "set", "--repo", "git.abandon-unreachable-commits", "false"); err != nil {
			return err
		}
	}
	if source.issue != nil {
		if _, err := runCheckedOnClone(ctx, run, cloneDir, "config", "set", "--repo", "remotes.origin.fetch-tags", "~*"); err != nil {
			return err
		}
		if source.issue.fetched {
			return nil
		}
		bytes, refs, defaults, err := fetchIssuePod(ctx, run, cloneDir, source, false)
		if err != nil {
			return err
		}
		source.steps.Begin("jj-import")
		if _, err := runCheckedOnClone(ctx, run, cloneDir, "git", "import"); err != nil {
			return err
		}
		source.steps.Begin("jj-track")
		for _, branch := range defaults {
			if _, err := runCheckedOnClone(ctx, run, cloneDir, "bookmark", "track", originRow(branch)); err != nil {
				return err
			}
		}
		source.issue.log(fmt.Sprintf("the clone holds %s already: %s bytes from GitHub for the delta (%s)",
			source.issue.repository, groupedBytes(bytes), refCount(refs)))
		return nil
	}
	// The fetch takes no snapshot of the clone's working copy: a snapshot runs the working-copy
	// filter, fsmonitor, and signing programs jj's configuration names, which a tree agent can set,
	// and on the tmux runtime this fetch holds the one-shot credential. A failed fetch returns its
	// own error.
	fetch := []string{"git", "fetch"}
	for _, branch := range source.branches {
		fetch = append(fetch, "--branch", exactName(branch))
	}
	argv, err := onClone(cloneDir, fetch...)
	if err != nil {
		return err
	}
	result, runErr := runCommand(ctx, run, argv, source.env, cloneDir)
	result.Stderr = source.scrub(result.Stderr)
	_, err = checkedResult(argv, result, runErr)
	return err
}

// GitHubCredentialHelper is the `credential.helper` every shared clone gets: `legion
// git-credential`, which answers git from the hosts.yml of the owner the repository's path names
// (the owner's directory of LEGION_GH_OWNERS_DIR; ghconfig.HostsFile), since every shared clone
// also sets credential.useHttpPath so git passes that path. For a repository of an owner with no
// such directory it reads the repository from GitHub with GH_CONFIG_DIR's token, and answers a
// fork with the token of its parent's owner, or else of its source's owner, where the bundle
// holds that directory (cmd/legion's forkUpstreamDir). The `legion` in it
// is resolved on PATH when git runs it, so the one it reaches is the process's own (a pane's
// launcher directory, the image's /opt/legion/bin), and the value names no path of this machine's
// that the clone would carry to another.
const GitHubCredentialHelper = "!legion git-credential"

var gitHubCredentialPairs = [][2]string{
	{"credential.https://github.com.helper", ""},
	{"credential.https://github.com.helper", GitHubCredentialHelper},
	{"credential.https://github.com.useHttpPath", "true"},
}

// GitHubCredentialPairs returns a copy of the settings that select the GitHub credential helper
// and make Git pass it the repository path. The sandbox puts the pairs in the role environment.
// The leak guard passes them on the command line when it reads a push's destination.
func GitHubCredentialPairs() [][2]string { return slices.Clone(gitHubCredentialPairs) }

// ConfigureRepositoryCredential brings the shared clone's helper to GitHubCredentialHelper and its
// credential.useHttpPath to true (configureRepositoryCredential) and reports whether it wrote
// anything: the daemon runs it at every boot over a clone an earlier daemon provisioned, whose
// helper may still name that daemon's (`legion credential`, or `gh auth git-credential`, which
// answers every repository from one owner's files), so a pane's git answers from the owner's gh
// files as a clone provisioned now does. A clone whose two helper keys already end in
// GitHubCredentialHelper and whose useHttpPath is true is left as it is, so the ordinary boot runs
// one read per key rather than six writes, and logs no rewrite.
func ConfigureRepositoryCredential(ctx context.Context, run Runner, cloneDir string) (bool, error) {
	gitDir := cloneDir + "/.git"
	current := true
	for _, check := range []struct{ key, want string }{
		{"credential.helper", GitHubCredentialHelper},
		{"credential.https://github.com.helper", GitHubCredentialHelper},
		{"credential.useHttpPath", "true"},
	} {
		// `git config --get-all` exits 1 for a key the clone never set, which is as stale as an old
		// helper, once the read answered (answered). Each read runs in the clone itself, the
		// directory --git-dir names the repository of: the daemon runs this over a clone it has
		// just provisioned or found, so it is there.
		argv := []string{"git", "--git-dir=" + gitDir, "config", "--get-all", check.key}
		result, err := runCommand(ctx, run, argv, nil, cloneDir)
		if err := answered(argv, result, err); err != nil {
			return false, fmt.Errorf("read the shared clone's %s: %w", check.key, err)
		}
		values := strings.Split(strings.TrimRight(result.Stdout, "\n"), "\n")
		if result.ExitCode != 0 || values[len(values)-1] != check.want {
			current = false
		}
	}
	if current {
		return false, nil
	}
	return true, configureRepositoryCredential(ctx, run, cloneDir, GitHubCredentialHelper)
}

// configureRepositoryCredential keeps the clone's persisted helper for worker panes after the
// one-shot clone/fetch environment has been removed: the clone's own credential.helper, and the
// one for github.com, each reset and then set to credentialHelper, with credential.interactive
// off so a helper that answers nothing fails rather than prompts, and credential.useHttpPath on so
// git tells the helper which repository it asks for, whose owner picks the token. This ports the
// helper writes in workspace.ts's provisionIssueWorkspace.
func configureRepositoryCredential(ctx context.Context, run Runner, cloneDir, credentialHelper string) error {
	gitDir := cloneDir + "/.git"
	for _, argv := range [][]string{
		{"git", "--git-dir=" + gitDir, "config", "--replace-all", "credential.helper", ""},
		{"git", "--git-dir=" + gitDir, "config", "--add", "credential.helper", credentialHelper},
		{"git", "--git-dir=" + gitDir, "config", "--replace-all", "credential.https://github.com.helper", ""},
		{"git", "--git-dir=" + gitDir, "config", "--add", "credential.https://github.com.helper", credentialHelper},
		{"git", "--git-dir=" + gitDir, "config", "credential.interactive", "false"},
		{"git", "--git-dir=" + gitDir, "config", "credential.useHttpPath", "true"},
	} {
		if _, err := RunChecked(ctx, run, argv, nil, cloneDir); err != nil {
			return err
		}
	}
	return nil
}

// configureCloneReads sets core.warnAmbiguousRefs to false in the shared clone's own
// configuration, which every workspace of the clone reads too (a git worktree reads its clone's
// config). With the warning on, git looks up each revision argument as a ref name, to warn when a
// ref of the same name exists. A leak check's `git rev-list` with about 4,970 `^<sha>` arguments
// spent 13 s of a measured 78 s on those lookups. The setting turns only the warning off: git
// resolves every revision the same way. The repository cache does not take it: Fetch checks the
// cache configuration key by key (cacheConfigKeys), so an extra key makes the cache foreign and
// triggers its replacement.
func configureCloneReads(ctx context.Context, run Runner, cloneDir string) error {
	argv := []string{"git", "--git-dir=" + cloneDir + "/.git", "config", "core.warnAmbiguousRefs", "false"}
	_, err := RunChecked(ctx, run, argv, nil, cloneDir)
	return err
}

// configureIssueCloneMaintenance persists the two settings that prevent a role's ordinary git or
// Jujutsu command from starting automatic maintenance in its issue pod. The tmux shared clone is
// intentionally unchanged.
func configureIssueCloneMaintenance(ctx context.Context, run Runner, cloneDir string) error {
	return replaceCloneConfig(ctx, run, cloneDir, noAutoMaintenance, nil)
}

// replaceCloneConfig sets each of pairs in cloneDir's own configuration, in order, with env and
// --replace-all, so one line of each key stays whatever the file held.
func replaceCloneConfig(ctx context.Context, run Runner, cloneDir string, pairs [][2]string, env []string) error {
	for _, pair := range pairs {
		argv := []string{"git", "--git-dir=" + cloneDir + "/.git", "config", "--replace-all", pair[0], pair[1]}
		if _, err := RunChecked(ctx, run, argv, env, cloneDir); err != nil {
			return err
		}
	}
	return nil
}

// packWindowConfig is the git configuration that bounds how much of a repository's packs one git
// process holds in memory: pack data mapped 32 MiB at a time (core.packedGitWindowSize) and 256 MiB
// at most at once (core.packedGitLimit), 64 MiB for the delta search window of pack-objects
// (pack.windowMemory) and 64 MiB of cached delta bases (core.deltaBaseCacheLimit). git 2.47's
// defaults on a 64-bit machine map 1 GiB windows up to 32 TiB, and gVisor, which runs every issue
// pod and repository cache, counts the whole of each window a process has touched as the pod's
// memory. On one pack of 5.94 GB or 12.3 GB, `git log`, `git status`, a push and a fetch in an issue
// pod reached 5.2 GiB to 8.8 GB with the defaults, and two pods were killed at their 8 GiB limit
// (2026-11-16 and 2026-11-18); with these four, that push peaked at 760 MB. In a gVisor Job of
// 2026-11-19, `git log --first-parent -- <file>` on firefox's one 5.86 GB pack peaked at
// 6,778,128 KiB with the defaults and at 1,283,352 KiB with these. The first two settings do not
// bound the pack-objects a push runs, which is why the last two are here. A pack's .idx is mapped
// whole whatever these say.
//
// Every git of an issue pod and of a repository cache gets them, the cache's repack apart, from five
// places, each for gits the others miss: the role environment's GIT_CONFIG pairs (sandbox's
// gitConfigPairs, through PackWindowConfig), for every role's git and the git jj runs for a push or
// a fetch; the worker image's /etc/gitconfig (packages/daemon/docker/worker.Dockerfile), for
// provisioning's git, whose runner removes the role's pairs (execRunner.Run); the shared clone's
// own configuration (configurePackWindows), for the shared public leak check's git; the
// isolatedGit command prefix, which reads no system file (isolatedGitConfig); and the GIT_CONFIG
// pairs of the reviewer's own clone's provisioning (reviewProvisionEnv), whose git reads no system
// file either, and whose fetch from origin takes isolatedGit (fetchFromOrigin).
// The Dockerfile cannot read this list, so it writes the four values out twice: its `git config
// --system` writes, and the smoke list its build holds /etc/gitconfig to. What holds both copies to
// this list in CI is TestTheWorkerImageWritesPackWindowConfig (sharedclone_test.go), which reads
// them out of the Dockerfile and requires each, in order, to equal this list. The pack-memory
// measurement Job (scripts/e2e/pack-memory-job.sh) measures the built image itself: its
// `c-pack-window-config system <key>` rows hold the image's `git config --system` to the probe's
// copy of the four values, and its `c-git-rows role scope <key>` rows hold the pairs rolegitconfig
// prints from this list to that same copy. A value changed here is changed in the Dockerfile, which
// that test requires, and in that probe too.
var packWindowConfig = [][2]string{
	{"core.packedGitWindowSize", "32m"},
	{"core.packedGitLimit", "256m"},
	{"pack.windowMemory", "64m"},
	{"core.deltaBaseCacheLimit", "64m"},
}

// PackWindowConfig is packWindowConfig, for the role environment's pairs (sandbox's
// gitConfigPairs), which carry it after their own.
func PackWindowConfig() [][2]string { return slices.Clone(packWindowConfig) }

// configurePackWindows sets packWindowConfig in the shared clone's own configuration, which
// every workspace of the clone reads too, for the one git of a pod that reads nothing else: the
// shared public leak check's, which every push runs with every GIT_CONFIG variable removed and
// GIT_CONFIG_NOSYSTEM set, so neither the role environment's pairs nor the image's /etc/gitconfig
// reach it. Every other git of a pod's clone reads this file beside one of those two, which hold the
// same values. Every provision writes it, so every shared clone takes them, a host clone of the tmux
// runtime too (the daemon's Provision with FromGitHub), where they only bound git's pack windows; a
// clone made before the setting existed, or one whose file a role changed, takes it at its next
// provision. --replace-all leaves one line of each key whatever the file held, a key a role set
// twice included. The repository cache does not take them, for the reason configureCloneReads gives.
func configurePackWindows(ctx context.Context, run Runner, cloneDir string) error {
	return replaceCloneConfig(ctx, run, cloneDir, packWindowConfig, nil)
}

// configureCloneDefaultRepository marks origin as gh's default repository in the shared clone's
// own configuration, `remote.origin.gh-resolved base`, the line `gh repo set-default` writes for
// it, which every workspace of the clone reads too (each jj workspace of the clone is a git
// worktree, and a git worktree reads its clone's config). gh 2.98.0 resolves the repository a
// command of the groups that read the marker acts on (cli/cli pkg/cmd/root/root.go,
// SmartBaseRepoFunc) to the first remote marked `base` (context/context.go,
// ResolvedRemotes.BaseRepo), and, where none is and gh cannot prompt, to the first of its sorted
// remotes, in which an `upstream` comes before origin. So with the marker, a worker who adds an
// `upstream` remote leaves gh on origin, the issue's repository, and `legion gh` counts origin
// alone there too (internal/ghroute's markedOrigin).
//
// A clone whose own configuration holds any gh-resolved line gets nothing written: a marker a
// person set stays as they set it, and so does one that moved with a renamed remote (`gh repo
// fork --remote` renames origin to upstream, and git renames the remote's keys with it, so gh
// stays on the repository the fork was made from). The read names the clone's own file alone
// (--local), so a line of the global or system configuration cannot stop the write. Its exit is
// the answer once the read answered (answered): exit 0, a gh-resolved line the clone holds, writes
// nothing; exit 1, which git gives, printing nothing, where no key matches, writes the marker; and
// any other answer fails the provision. The repository cache does not take the line, for the reason
// configureCloneReads gives.
func configureCloneDefaultRepository(ctx context.Context, run Runner, cloneDir string) error {
	gitDir := cloneDir + "/.git"
	read := []string{"git", "--git-dir=" + gitDir, "config", "--local", "--get-regexp", `^remote\..*\.gh-resolved$`}
	markers, err := runCommand(ctx, run, read, nil, cloneDir)
	if err := answered(read, markers, err); err != nil {
		return err
	}
	switch markers.ExitCode {
	case 0:
		return nil
	case 1:
	default:
		return commandFailure(read, markers)
	}
	_, err = RunChecked(ctx, run, []string{"git", "--git-dir=" + gitDir, "config", "--local", "remote.origin.gh-resolved", "base"}, nil, cloneDir)
	return err
}

// removeRepositoryIdentity ports workspace.ts's removeRepoScopedIdentity. A per-repository
// identity would be shared by every issue workspace, while pane identity is deliberately provided
// through the pane's env.
func removeRepositoryIdentity(ctx context.Context, run Runner, cloneDir string) error {
	for _, key := range []string{"user.name", "user.email"} {
		probe := []string{"config", "list", "--repo", "--include-overridden", key}
		present, err := runCheckedOnClone(ctx, run, cloneDir, probe...)
		if err != nil {
			return err
		}
		if strings.TrimSpace(present.Stdout) == "" {
			continue
		}
		unset, err := onClone(cloneDir, "config", "unset", "--repo", key)
		if err != nil {
			return err
		}
		removed, err := runCommand(ctx, run, unset, nil, cloneDir)
		if err != nil {
			return runFailure(unset, removed, err)
		}
		if removed.ExitCode == 0 {
			continue
		}
		rechecked, err := runCheckedOnClone(ctx, run, cloneDir, probe...)
		if err == nil && strings.TrimSpace(rechecked.Stdout) == "" {
			continue
		}
		return commandFailure(unset, removed)
	}
	return nil
}
