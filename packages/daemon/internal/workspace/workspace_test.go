package workspace

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/sjawhar/envoy/testparallel"

	"github.com/sjawhar/legion/daemon/internal/clock"
	"github.com/sjawhar/legion/daemon/internal/execfile"
	"github.com/sjawhar/legion/daemon/internal/fixtureenv"
	"github.com/sjawhar/legion/daemon/internal/fixturegit"
	"github.com/sjawhar/legion/daemon/internal/ghrepo"
	"github.com/sjawhar/legion/daemon/internal/procgroup"
)

const testTimeout = 30 * time.Second

// workspaceTestParallelism bounds concurrent tests independently of the host's CPU count.
// Every default-build test calls t.Parallel first or states why not on its first line
// (TestEveryTestCallsParallelOrSaysWhyNot, testparallel.Require).
// They mostly wait for git and jj children; eight lets those waits overlap on a four-CPU runner.
// m.Run parses flags afterwards, so an explicit -parallel still wins.
const workspaceTestParallelism = 8

// TestMain takes out of the process every variable that could lead git or jj to a workspace,
// remote or credential not the test's own (fixtureenv.MustGuard), and gives the process a home of the
// package's own (fixtureenv.Home), so every real jj and
// git these tests run — provisioning's, which reads the process's environment (recordingRunner), and
// the fixtures', which run under fixtureenv.Isolated of that same home (setupEnvironment) — reads none
// of the operator's configuration: in particular fsmonitor.backend = "watchman" on this devbox, which
// would have every test-created repository register a root with the operator's long-running
// watchman. watchman drops a root once its directory is deleted, so without this, the roots that
// pile up are the ones from a run this devbox's load killed before t.TempDir's cleanup ran. Every
// test reads this one home: jj keeps each repository's and each workspace's configuration in its
// config home under an id of that repository's or workspace's own, so tests that run at once read
// none of each other's, and no test sets a home on the process but one that runs alone.
func TestMain(m *testing.M) {
	if err := flag.Set("test.parallel", strconv.Itoa(workspaceTestParallelism)); err != nil {
		fmt.Fprintf(os.Stderr, "TestMain: set this package's default -parallel: %v\n", err)
		os.Exit(1)
	}
	fixtureenv.MustGuard()
	os.Exit(runUnderAHomeOfThePackagesOwn(m))
}

func TestEveryTestCallsParallelOrSaysWhyNot(t *testing.T) {
	t.Parallel()
	testparallel.Require(t, ".")
}

// runUnderAHomeOfThePackagesOwn does the setup the comment above describes, makes the directory the
// seeded remotes' templates go in (seedTemplates), and removes both afterwards. The removal is
// deferred, so it also runs when the setup below panics. A run killed by a signal still keeps them,
// which nothing here can help.
func runUnderAHomeOfThePackagesOwn(m *testing.M) int {
	home, err := os.MkdirTemp("", "legion-test-home")
	if err != nil {
		fmt.Fprintln(os.Stderr, "TestMain:", err)
		return 1
	}
	defer os.RemoveAll(home)
	templates, err := os.MkdirTemp("", "legion-test-remotes")
	if err != nil {
		fmt.Fprintln(os.Stderr, "TestMain:", err)
		return 1
	}
	defer os.RemoveAll(templates)
	seedTemplates.root = templates
	for _, entry := range fixtureenv.Home(home) {
		key, value, _ := strings.Cut(entry, "=")
		if err := os.Setenv(key, value); err != nil {
			fmt.Fprintln(os.Stderr, "TestMain:", err)
			return 1
		}
	}
	return m.Run()
}

// setupEnvironment is the environment of a fixture command: fixtureenv.Isolated under the home
// the test's provisioning reads too (TestMain's), so a fixture and a provision read the same jj
// repository configuration, and no fixture reads the workspace, configuration, provisioning token
// or credential of the process that runs the tests.
func setupEnvironment() []string {
	return fixtureenv.Isolated(os.Getenv("HOME"))
}

// recordingRunner runs every command through the production runner, NewRunnerIn, with the real jj
// and git, but replaces the GitHub clone URL with the local bare remote, a git transfer's as a
// file:// URL, so git talks to it over its transport as it does to GitHub rather than copying a
// local repository's files. That keeps provisioning's argv and credential environment observable,
// and what the runner adds to every process in force, while the fixture never reaches a network.
type recordingRunner struct {
	t       *testing.T
	remote  string
	timeout time.Duration
	// tools are the git and jj the production runner starts: testTools', or a test's own.
	tools map[string]string
	// othersBound, when set, is the bound every command but the checkout (isCheckout) runs under
	// in place of the one provisioning gave it, which Calls still records: a case about the
	// checkout's bound gives the rest what remains of the test binary's deadline, so a loaded
	// machine slowing one of them past timeout fails nothing, while Timeout still reports timeout
	// as the budget provisioning hands out.
	othersBound time.Duration

	mu           sync.Mutex
	commands     []Command
	killClone    bool
	failReadTree bool
	// beforeLsRemote, when set, runs before each `git ls-remote`: GitHub changing between a fetch
	// and its read of GitHub's HEAD.
	beforeLsRemote func()
}

func (r *recordingRunner) Timeout() time.Duration { return r.timeout }

func (r *recordingRunner) Run(ctx context.Context, command Command) (Result, error) {
	r.mu.Lock()
	r.commands = append(r.commands, Command{
		Argv:    append([]string(nil), command.Argv...),
		Env:     append([]string(nil), command.Env...),
		Dir:     command.Dir,
		Timeout: command.Timeout,
	})
	r.mu.Unlock()

	if r.killClone && isClone(command.Argv) {
		destination := command.Argv[4]
		if err := os.MkdirAll(filepath.Join(destination, ".jj"), 0o755); err != nil {
			return Result{}, fmt.Errorf("create partial clone: %w", err)
		}
		return Result{ExitCode: 137, Stderr: "clone interrupted"}, nil
	}
	if r.failReadTree && command.Argv[0] == "git" && slices.Contains(command.Argv, "read-tree") {
		return Result{ExitCode: 1, Stderr: "forced read-tree failure for test"}, nil
	}
	if r.beforeLsRemote != nil && command.Argv[0] == "git" && slices.Contains(command.Argv, "ls-remote") {
		r.beforeLsRemote()
	}

	actual := command
	actual.Argv = append([]string(nil), command.Argv...)
	if r.othersBound > 0 && !isCheckout(actual.Argv) {
		actual.Timeout = r.othersBound
	}
	// A Jujutsu clone reaches the fixture remote directly through the runner's rewritten argument.
	if isClone(actual.Argv) {
		actual.Argv[3] = r.remote
	}
	// A fetch into the repository cache's bare clone or an issue pod's clone, and its read of
	// GitHub's HEAD, name GitHub in their argv, too.
	if len(actual.Argv) > 2 && actual.Argv[0] == "git" && (slices.Contains(actual.Argv, "fetch") || slices.Contains(actual.Argv, "ls-remote")) {
		for i, arg := range actual.Argv {
			if arg == "https://github.com/acme/widgets" {
				actual.Argv[i] = "file://" + r.remote
			}
		}
	}
	// The production runner's environment is this process's as it stands at this command, as
	// NewRunner's would be, so what a test sets with t.Setenv reaches provisioning, with the test's
	// jj identity added (testIdentity), which no test sets on the process: tests that run at once
	// change no variable they share.
	return NewRunnerIn(procgroup.NoReaper, merge(os.Environ(), testIdentity), r.timeout, r.tools).Run(ctx, actual)
}

// testIdentity is the jj identity provisioning's commands run under: fixtureenv.Isolated's, which
// every fixture's command runs under too.
var testIdentity = []string{"JJ_USER=Legion test", "JJ_EMAIL=legion-test@example.invalid"}

func (r *recordingRunner) Calls() []Command {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Command(nil), r.commands...)
}

func isClone(argv []string) bool {
	return len(argv) == 5 && argv[0] == "jj" && argv[1] == "git" && argv[2] == "clone"
}

// testTools are the git and jj the tests' runner starts, resolved from PATH as boot resolves them.
// Each is a wrapper that adds git's file transport to whatever allow-list the runner set: the
// local bare remote stands in for github.com, which the runner reaches over https alone.
func testTools(t *testing.T) map[string]string {
	t.Helper()
	tools := map[string]string{}
	dir := t.TempDir()
	for _, tool := range []string{"git", "jj"} {
		path, err := exec.LookPath(tool)
		if err != nil {
			t.Fatalf("provisioning's tests drive a real %s: %v", tool, err)
		}
		tools[tool] = fileTransportWrapper(t, dir, tool, path)
	}
	return tools
}

// fileTransportWrapper writes dir/name, testTools' wrapper of the executable path, and returns it.
// It writes it with execfile, as every script a parallel test runs is written: a test beside it
// that starts a child while the file is open for writing would make its exec fail as "text file
// busy".
func fileTransportWrapper(t *testing.T, dir, name, path string) string {
	t.Helper()
	wrapper := filepath.Join(dir, name)
	script := "#!/bin/sh\n[ -z \"${GIT_ALLOW_PROTOCOL+set}\" ] || export GIT_ALLOW_PROTOCOL=\"$GIT_ALLOW_PROTOCOL:file\"\nexec '" + path + "' \"$@\"\n"
	if err := execfile.Write(wrapper, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	return wrapper
}

func localBareRemote(t *testing.T) string {
	t.Helper()
	return seedRemote(t, t.TempDir(), "main")
}

// seedRemote is a bare repository at <root>/remote.git, standing in for GitHub, whose default
// branch (its HEAD) is defaultBranch, holding one commit; it returns the repository's path. It is a
// copy of the one template the process holds for defaultBranch (seedTemplate), so every remote
// seeded on one branch holds the same commit: a test that needs two repositories to differ pushes
// to one of them.
func seedRemote(t *testing.T, root, defaultBranch string) string {
	t.Helper()
	remote := filepath.Join(root, "remote.git")
	runSetup(t, root, "cp", "-a", seedTemplate(t, defaultBranch), remote)
	return remote
}

// seedTemplates holds, by default branch, the seeded remote seedRemote copies, each built by the
// first test that asks for it under root, the directory TestMain makes for them and removes.
var seedTemplates struct {
	sync.Mutex
	root    string
	remotes map[string]string
}

// seedTemplate is the template of a remote seeded on defaultBranch, built on its first use: a bare
// repository whose HEAD names defaultBranch, holding the one commit a colocated jj repository
// pushed to it with that bookmark. Nothing writes it once built.
func seedTemplate(t *testing.T, defaultBranch string) string {
	t.Helper()
	seedTemplates.Lock()
	defer seedTemplates.Unlock()
	if remote, ok := seedTemplates.remotes[defaultBranch]; ok {
		return remote
	}
	if seedTemplates.root == "" {
		t.Fatal("TestMain made no directory for the seeded remotes' templates")
	}
	root, err := os.MkdirTemp(seedTemplates.root, "seed")
	if err != nil {
		t.Fatal(err)
	}
	remote := filepath.Join(root, "remote.git")
	runSetup(t, root, fixturegit.InitBare(remote, defaultBranch)...)

	seed := filepath.Join(root, "seed")
	runSetup(t, root, fixturegit.JJInit(seed, true)...)
	runSetup(t, root, "jj", "bookmark", "set", jjString(defaultBranch), "-R", seed)
	runSetup(t, root, "jj", "git", "remote", "add", "origin", remote, "-R", seed)
	runSetup(t, root, "jj", "git", "push", "--remote", "origin", "--bookmark", "exact:"+jjString(defaultBranch), "--allow-empty-description", "-R", seed)
	if seedTemplates.remotes == nil {
		seedTemplates.remotes = map[string]string{}
	}
	seedTemplates.remotes[defaultBranch] = remote
	return remote
}

// runSetup runs a fixture command under setupEnvironment, so it reads neither a
// GIT_CONFIG_PARAMETERS a test planted for provisioning's processes alone nor the git
// configuration of the process that runs the tests.
func runSetup(t *testing.T, dir string, argv ...string) string {
	t.Helper()
	return runSetupWith(t, dir, nil, argv...)
}

// runSetupWith is runSetup with env added to the command's environment.
func runSetupWith(t *testing.T, dir string, env []string, argv ...string) string {
	t.Helper()
	return fixturegit.Runner{TB: t, Env: setupEnvironment()}.
		With(env...).
		Raw(dir, argv...)
}

// fromOrigin runs a fixture command that reaches origin, https://github.com/acme/widgets in a
// provisioned clone, at run's local bare remote instead.
func fromOrigin(t *testing.T, run *recordingRunner, dir string, argv ...string) string {
	t.Helper()
	return runSetupWith(t, dir, []string{"GIT_CONFIG_COUNT=1", "GIT_CONFIG_KEY_0=url." + run.remote + ".insteadOf", "GIT_CONFIG_VALUE_0=https://github.com/acme/widgets"}, argv...)
}

// newLocalRunner is a runner against a fresh local bare remote whose default branch is main. jj
// reads no configuration of the user's who runs the tests: the home it and its fixtures read is
// the package's own (TestMain's), as empty as a pod's init container's but for each repository's
// own configuration, which its config home keeps under that repository's id. It sets nothing on
// the process, so a test that uses it can run in parallel.
func newLocalRunner(t *testing.T) *recordingRunner {
	t.Helper()
	return newLocalRunnerOnBranch(t, "main")
}

// newLocalRunnerOnBranch is newLocalRunner against a remote whose default branch is defaultBranch.
func newLocalRunnerOnBranch(t *testing.T, defaultBranch string) *recordingRunner {
	t.Helper()
	return &recordingRunner{t: t, remote: seedRemote(t, t.TempDir(), defaultBranch), timeout: testTimeout, tools: testTools(t)}
}

// provisionRequest is a host provisioning's request, the tmux runtime's: the one-shot credential
// goes under the state directory, and the repository's default branch is main. That directory's
// path holds a space, as state_dir and --root may, so every refusal's way out a test runs through
// sh proves it names the shared clone as one word.
func provisionRequest(t *testing.T) Request {
	t.Helper()
	state := filepath.Join(t.TempDir(), "legion state")
	return Request{
		StateDir:         state,
		Repo:             ghrepo.MustParse("acme/widgets"),
		Issue:            "WIDGETS-42",
		DefaultBranch:    "main",
		CredentialHelper: GitHubCredentialHelper,
		Source:           FromGitHub(staticToken("test-installation-token"), state),
		Log:              func(line string) { t.Logf("provisioning logged: %s", line) },
	}
}

// A repository whose default branch is not main, and holds a slash, provisions at that branch:
// the workspace's parent is its head and nothing names main.
func TestProvisionStartsAtADefaultBranchWithASlash(t *testing.T) {
	t.Parallel()
	run := newLocalRunnerOnBranch(t, "release/v7.1")
	req := provisionRequest(t)
	req.DefaultBranch = "release/v7.1"
	working, err := Provision(context.Background(), run, req)
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}
	if working.DefaultBranch != "release/v7.1" {
		t.Errorf("the workspace's default branch is %q, want release/v7.1", working.DefaultBranch)
	}
	if parent, head := commitOf(t, working.Dir, "@-"), commitOf(t, working.Clone, "release/v7.1@origin"); parent != head {
		t.Errorf("the workspace's @- is %s, want release/v7.1's %s", parent, head)
	}
	if bookmark, at := commitOf(t, working.Clone, working.Bookmark), commitOf(t, working.Dir, "@"); bookmark != at {
		t.Errorf("the issue's bookmark is on %s, want the fresh working copy %s", bookmark, at)
	}
	for _, call := range run.Calls() {
		for _, arg := range call.Argv {
			if arg == "main" || strings.Contains(arg, jjString("main")) || strings.HasPrefix(arg, "main@") || strings.HasSuffix(arg, ":main") {
				t.Errorf("a command named main: %q", call.Argv)
			}
		}
	}
}

// A default branch whose name jj's own parser would read as syntax (`#`, `%`, `|`, `"`) names that
// one branch and no other: on the host's path, provisioning starts at its head, never at the decoy
// branch the bare name would select or fail on, both for the first workspace and for one recreated
// after its directory and branch were lost, once the default branch has moved on GitHub: the direct
// GitHub fetch brings the branch by its exact name.
func TestProvisionStartsAtADefaultBranchWhoseNameJJWouldParse(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ branch, decoy string }{
		{"release#stable", "release"},
		{"release%2Fstable", "release/stable"},
		{"release|stable", "release"},
		{`say"hi`, "say"},
	} {
		t.Run(tc.branch, func(t *testing.T) {
			t.Parallel()
			run := newLocalRunnerOnBranch(t, tc.branch)
			decoy := pushRemoteBranch(t, run.remote, tc.decoy, "decoy.txt")
			provision := func(what string) Workspace {
				t.Helper()
				req := provisionRequest(t)
				req.StateDir = filepath.Join(filepath.Dir(run.remote), "legion state")
				req.Source = FromGitHub(staticToken("test-installation-token"), req.StateDir)
				req.DefaultBranch = tc.branch
				working, err := Provision(context.Background(), run, req)
				if err != nil {
					t.Fatalf("%s: Provision at %q: %v", what, tc.branch, err)
				}
				head := strings.TrimSpace(runSetup(t, filepath.Dir(run.remote), "git", "--git-dir="+run.remote, "rev-parse", "refs/heads/"+tc.branch))
				if parent := commitOf(t, working.Dir, "@-"); parent != head {
					t.Fatalf("%s: the workspace's @- is %s, want %q's head %s (the decoy %q is %s)", what, parent, tc.branch, head, tc.decoy, decoy)
				}
				return working
			}

			first := provision("first provisioning")
			runSetup(t, first.Clone, "jj", "bookmark", "delete", "exact:"+jjString(first.Bookmark), "--ignore-working-copy", "-R", first.Clone)
			runSetup(t, first.Clone, "jj", "workspace", "forget", filepath.Base(first.Dir), "--ignore-working-copy", "-R", first.Clone)
			if err := os.RemoveAll(first.Dir); err != nil {
				t.Fatal(err)
			}
			pushRemoteBranch(t, run.remote, tc.branch, "moved.txt")
			provision("provisioning after the workspace was lost")
		})
	}
}

// A request with no default branch is refused before anything runs.
func TestProvisionRequiresADefaultBranch(t *testing.T) {
	t.Parallel()
	run := newLocalRunner(t)
	req := provisionRequest(t)
	req.DefaultBranch = ""
	if _, err := Provision(context.Background(), run, req); err == nil || err.Error() != "workspace default branch is required" || len(run.Calls()) != 0 {
		t.Fatalf("Provision = %v after %d commands, want the refusal and none", err, len(run.Calls()))
	}
}

// Where the one-shot credential goes is every caller's decision. A request with no source, or a
// GitHub source with no credential directory, is refused before provisioning runs anything or
// touches the state directory.
func TestProvisionRefusesARequestWithNoOneWayToTheRepository(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		edit func(*Request)
		want string
	}{
		{"a token and no credential directory", func(r *Request) { r.Source = FromGitHub(staticToken("test-installation-token"), "") }, "workspace credential directory is required"},
		{"no token", func(r *Request) { r.Source = FromGitHub(nil, r.StateDir) }, "workspace provisioning token is required"},
		{"no repository source", func(r *Request) { r.Source = nil }, "workspace request names no repository source"},
		{"no log", func(r *Request) { r.Log = nil }, "workspace request names no log"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			run := newLocalRunner(t)
			req := provisionRequest(t)
			tc.edit(&req)
			if _, err := Provision(context.Background(), run, req); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Provision = %v, want a refusal naming %q", err, tc.want)
			}
			if calls := run.Calls(); len(calls) != 0 {
				t.Errorf("Provision ran %#v before refusing", calls)
			}
			if _, err := os.Stat(req.StateDir); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("Provision touched the state directory before refusing: %v", err)
			}
		})
	}
}

// jj git clone names neither a workspace root nor a clone yet. Its empty guarded root must leave
// the process working directory alone: specifically, no legacy disarm may turn config.toml into a
// relative path and remove the caller's file while the clone still succeeds.
func TestEnsureRepoCloneDoesNotDisarmTheCallersWorkingDirectory(t *testing.T) {
	// Not parallel: changes the process working directory with t.Chdir.
	run := newLocalRunner(t)
	cwd := t.TempDir()
	t.Chdir(cwd)
	config := filepath.Join(cwd, "config.toml")
	if err := os.WriteFile(config, []byte("[user]\nname = \"caller\"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	clone := filepath.Join(t.TempDir(), "clone")

	if err := ensureRepoClone(context.Background(), run, clock.Real(), clone, run.remote, remote{}); err != nil {
		t.Fatalf("ensureRepoClone: %v", err)
	}
	if _, err := os.Stat(config); err != nil {
		t.Errorf("jj git clone removed %s from its caller's working directory: %v", config, err)
	}
	if _, err := os.Stat(filepath.Join(clone, ".jj")); err != nil {
		t.Errorf("ensureRepoClone did not complete %s: %v", clone, err)
	}
}

// The two command constructors reject an empty Location component rather than building -R "":
// jjWorkspaceRoot treats -R "" as no -R, the rootless path that once made the legacy disarm remove
// config.toml from the daemon current working directory.
func TestCloneAndWorkspaceCommandBuildersRefuseAnEmptyDirectory(t *testing.T) {
	t.Parallel()
	if _, err := onClone("", "log", "-r", "@"); err == nil || !strings.Contains(err.Error(), "clone directory is required") {
		t.Errorf("onClone with an empty clone = %v, want a refusal", err)
	}
	run := newLocalRunner(t)
	if _, err := RunCheckedIn(context.Background(), run, Workspace{}, []string{"jj", "log", "-r", "@"}); err == nil || !strings.Contains(err.Error(), "workspace directory is required") {
		t.Errorf("RunCheckedIn with an empty workspace = %v, want a refusal", err)
	}
	if _, err := RunCheckedIn(context.Background(), run, Workspace{Dir: t.TempDir()}, []string{"jj", "log", "-r", "@"}); err == nil || !strings.Contains(err.Error(), "clone directory is required") {
		t.Errorf("RunCheckedIn with an empty clone = %v, want a refusal", err)
	}
	if calls := run.Calls(); len(calls) != 0 {
		t.Errorf("empty Location checks ran %#v", calls)
	}
}

// A symlinked workspace layout directory is refused before Provision creates the workspace,
// registers it in the clone or writes its .git and .jj outside the state layout.
func TestProvisionRefusesASymlinkedWorkspaceLayoutBeforeCreatingAnything(t *testing.T) {
	t.Parallel()
	run := newLocalRunner(t)
	request := provisionRequest(t)
	request.Issue = "WIDGETS-43"
	workspace, err := Location(request.StateDir, request.Repo, request.Issue)
	if err != nil {
		t.Fatal(err)
	}
	parent := filepath.Dir(workspace.Dir)
	if err := os.MkdirAll(filepath.Dir(parent), 0o755); err != nil {
		t.Fatal(err)
	}
	outside := t.TempDir()
	if err := os.Symlink(outside, parent); err != nil {
		t.Fatal(err)
	}

	_, err = Provision(context.Background(), run, request)
	if err == nil || !strings.Contains(err.Error(), parent+" is a symlink") {
		t.Fatalf("Provision through a symlinked workspace layout = %v, want a refusal naming %s", err, parent)
	}
	if calls := run.Calls(); len(calls) != 0 {
		t.Errorf("Provision ran %#v before refusing the symlinked layout", calls)
	}
	if _, err := os.Stat(filepath.Join(outside, filepath.Base(workspace.Dir))); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("Provision created %s outside the layout: %v", workspace.Dir, err)
	}
}

func commandEnv(command Command, key string) string {
	prefix := key + "="
	for _, entry := range command.Env {
		if strings.HasPrefix(entry, prefix) {
			return strings.TrimPrefix(entry, prefix)
		}
	}
	return ""
}

func commandWith(argv []string, prefix ...string) bool {
	if len(prefix) > 0 && prefix[0] == "git" && len(argv) > 0 && argv[0] == "git" {
		for len(argv) > 2 && argv[1] == "-c" {
			argv = slices.Concat(argv[:1], argv[3:])
		}
	}
	if len(argv) < len(prefix) {
		return false
	}
	for index, value := range prefix {
		if argv[index] != value {
			return false
		}
	}
	return true
}

func findCall(t *testing.T, calls []Command, prefix ...string) Command {
	t.Helper()
	for _, call := range calls {
		if commandWith(call.Argv, prefix...) {
			return call
		}
	}
	t.Fatalf("no command begins %q in %#v", prefix, calls)
	return Command{}
}

// assertCredentialedEnvironment fails unless command was handed the provisioning token as a file
// pointer, never as a value in its environment, under the slow-command budget.
func assertCredentialedEnvironment(t *testing.T, command Command) {
	t.Helper()
	assertCredentialedEnvironmentBounded(t, command, testTimeout)
}

// assertCredentialedEnvironmentBounded is assertCredentialedEnvironment, but for a command bounded
// by timeout instead of the runner's slow-command budget (the fetch's clone, bounded by
// FetchTimeout, and the shared clone's clone, bounded by CloneTimeout).
func assertCredentialedEnvironmentBounded(t *testing.T, command Command, timeout time.Duration) {
	t.Helper()
	if commandEnv(command, "LEGION_PROVISIONING_TOKEN_FILE") == "" {
		t.Errorf("%q has no token file pointer", command.Argv)
	}
	for _, entry := range command.Env {
		if strings.Contains(entry, "test-installation-token") {
			t.Errorf("%q carries the token value in its environment: %s", command.Argv, entry)
		}
	}
	if command.Timeout != timeout {
		t.Errorf("command timeout = %s, want %s", command.Timeout, timeout)
	}
}

// requireCheckedOut fails unless the issue's workspace holds the default branch's whole tree, what
// a checkout leaves: its sparse patterns are the whole tree (.), and the files it lists are the
// files the shared clone lists at main@origin.
func requireCheckedOut(t *testing.T, working Workspace) {
	t.Helper()
	if listed := strings.TrimSpace(runSetup(t, working.Dir, "jj", "sparse", "list", "-R", working.Dir)); listed != "." {
		t.Errorf("the workspace's sparse patterns are %q, want the whole tree (.)", listed)
	}
	files := strings.Fields(runSetup(t, working.Dir, "jj", "file", "list", "-R", working.Dir))
	want := strings.Fields(runSetup(t, working.Clone, "jj", "file", "list", "-r", "main@origin", "--ignore-working-copy", "-R", working.Clone))
	if !slices.Equal(files, want) || len(want) == 0 {
		t.Errorf("the workspace holds %q, want the default branch's files %q", files, want)
	}
}

// tokenProbe runs every command through runner, first recording whether a one-shot token file
// exists under dir while the command runs.
type tokenProbe struct {
	Runner
	dir string
	mu  sync.Mutex
	ran []string
}

func (p *tokenProbe) Run(ctx context.Context, command Command) (Result, error) {
	tokens, err := filepath.Glob(filepath.Join(p.dir, "provisioning-credential-*", "token"))
	if err != nil {
		return Result{}, err
	}
	p.mu.Lock()
	p.ran = append(p.ran, fmt.Sprintf("%s token=%t", strings.Join(command.Argv, " "), len(tokens) > 0))
	p.mu.Unlock()
	return p.Runner.Run(ctx, command)
}

// The one-shot token file exists only while the clone and the fetch need it: an existing
// workspace's `jj workspace update-stale`, which runs first, runs before it is written.
func TestProvisionWritesTheTokenFileAfterUpdatingAStaleWorkspace(t *testing.T) {
	t.Parallel()
	run := newLocalRunner(t)
	req := provisionRequest(t)
	if _, err := Provision(context.Background(), run, req); err != nil {
		t.Fatalf("first provision: %v", err)
	}
	probe := &tokenProbe{Runner: run, dir: req.StateDir}
	if _, err := Provision(context.Background(), probe, req); err != nil {
		t.Fatalf("second provision: %v", err)
	}
	var updated, fetched bool
	for _, ran := range probe.ran {
		switch {
		case strings.HasPrefix(ran, "jj workspace update-stale "):
			updated = true
			if !strings.HasSuffix(ran, "token=false") {
				t.Errorf("%s: the token file already existed", ran)
			}
		case strings.HasPrefix(ran, "jj git fetch "):
			fetched = true
			if !strings.HasSuffix(ran, "token=true") {
				t.Errorf("%s: the fetch ran without its token file", ran)
			}
		}
	}
	if !updated || !fetched {
		t.Fatalf("the second provision ran no update-stale or no fetch: %q", probe.ran)
	}
}

func TestProvisionClonesThroughTemporarySiblingWithCredentialReset(t *testing.T) {
	t.Parallel()
	run := newLocalRunner(t)
	req := provisionRequest(t)

	workspace, err := Provision(context.Background(), run, req)
	if err != nil {
		t.Fatalf("provision: %v", err)
	}

	clone := findCall(t, run.Calls(), "jj", "git", "clone")
	if got, want := clone.Argv[3], "https://github.com/acme/widgets"; got != want {
		t.Errorf("clone remote = %q, want %q", got, want)
	}
	if clone.Argv[4] == filepath.Join(req.StateDir, "repos", "github.com", "acme", "widgets") {
		t.Errorf("clone landed at final path %q instead of a temporary sibling", clone.Argv[4])
	}
	if !strings.HasPrefix(clone.Argv[4], filepath.Join(req.StateDir, "repos", "github.com", "acme", "widgets")+".clone-") {
		t.Errorf("clone target = %q, want temporary sibling", clone.Argv[4])
	}
	assertCredentialedEnvironmentBounded(t, clone, clone.Timeout)
	if clone.Timeout > CloneTimeout || clone.Timeout < CloneTimeout-time.Minute {
		t.Errorf("the clone was given %s, want what remained of one %s CloneTimeout from its start", clone.Timeout, CloneTimeout)
	}
	fetch := findCall(t, run.Calls(), "jj", "git", "fetch")
	assertCredentialedEnvironment(t, fetch)

	if want := filepath.Join(req.StateDir, "repos", "github.com", "acme", "widgets"); workspace.Dir == want {
		t.Errorf("workspace Dir = clone directory %q", workspace.Dir)
	}
	if _, err := os.Stat(filepath.Join(req.StateDir, "repos", "github.com", "acme", "widgets", ".jj")); err != nil {
		t.Fatalf("shared clone was not renamed into place: %v", err)
	}
	if _, err := os.Stat(workspace.Dir); err != nil {
		t.Fatalf("workspace was not created: %v", err)
	}
	if workspace.Bookmark != "legion/WIDGETS-42" {
		t.Errorf("bookmark = %q", workspace.Bookmark)
	}
	if tokenFile := commandEnv(clone, "LEGION_PROVISIONING_TOKEN_FILE"); tokenFile != "" {
		if _, err := os.Stat(tokenFile); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("provisioning token file remains after clone: %v", err)
		}
	}
	if resolved := strings.TrimSpace(runSetup(t, workspace.Dir, "jj", "log", "-r", workspace.Bookmark, "--no-graph", "-T", "commit_id")); resolved == "" {
		t.Error("missing bookmark was not created on the fresh workspace")
	}
}

// staticToken is a FetchRequest.Token that always answers token.
func staticToken(token string) func() (string, error) {
	return func() (string, error) { return token, nil }
}

func TestProvisionKilledCloneLeavesNoFinalDirectory(t *testing.T) {
	t.Parallel()
	run := newLocalRunner(t)
	run.killClone = true
	req := provisionRequest(t)

	if _, err := Provision(context.Background(), run, req); err == nil {
		t.Fatal("Provision succeeded after its clone was killed")
	}

	final := filepath.Join(req.StateDir, "repos", "github.com", "acme", "widgets")
	if _, err := os.Stat(final); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("interrupted clone left final directory: %v", err)
	}
	parent := filepath.Dir(final)
	entries, err := os.ReadDir(parent)
	if err != nil {
		t.Fatalf("read clone parent: %v", err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), "widgets.clone-") {
			t.Errorf("interrupted clone left temporary sibling %q", entry.Name())
		}
	}
}

func TestProvisionForgetsRegisteredMissingWorkspace(t *testing.T) {
	t.Parallel()
	run := newLocalRunner(t)
	req := provisionRequest(t)
	workspace, err := Provision(context.Background(), run, req)
	if err != nil {
		t.Fatalf("initial provision: %v", err)
	}
	if err := os.RemoveAll(workspace.Dir); err != nil {
		t.Fatalf("remove workspace directory: %v", err)
	}

	before := len(run.Calls())
	if _, err := Provision(context.Background(), run, req); err != nil {
		t.Fatalf("re-provision registered missing workspace: %v", err)
	}
	findCall(t, run.Calls()[before:], "jj", "workspace", "forget")
	if _, err := os.Stat(workspace.Dir); err != nil {
		t.Fatalf("missing workspace was not re-added: %v", err)
	}
}

func TestProvisionKeepsWorkspaceWhenFetchDeletesMergedBookmark(t *testing.T) {
	t.Parallel()
	run := newLocalRunner(t)
	req := provisionRequest(t)
	workspace, err := Provision(context.Background(), run, req)
	if err != nil {
		t.Fatalf("initial provision: %v", err)
	}
	clone := filepath.Join(req.StateDir, "repos", "github.com", "acme", "widgets")
	if err := os.WriteFile(filepath.Join(workspace.Dir, "feature.txt"), []byte("merged work\n"), 0o644); err != nil {
		t.Fatalf("write worker change: %v", err)
	}
	runSetup(t, workspace.Dir, "jj", "status")
	commit := strings.TrimSpace(runSetup(t, workspace.Dir, "jj", "log", "-r", workspace.Bookmark, "--no-graph", "-T", "commit_id"))
	runSetup(t, clone, "jj", "git", "push", "--remote", "origin", "--bookmark", workspace.Bookmark, "--allow-empty-description")
	runSetup(t, req.StateDir, "git", "--git-dir="+run.remote, "branch", "-D", workspace.Bookmark)

	if _, err := Provision(context.Background(), run, req); err != nil {
		t.Fatalf("provision after remote branch deletion: %v", err)
	}
	reads, writes := 0, 0
	for _, call := range run.Calls() {
		if commandWith(call.Argv, "jj", "config", "get") && len(call.Argv) > 3 && call.Argv[3] == "git.abandon-unreachable-commits" {
			reads++
		}
		if commandWith(call.Argv, "jj", "config", "set") && len(call.Argv) > 4 && call.Argv[4] == "git.abandon-unreachable-commits" {
			writes++
		}
	}
	if reads != 2 || writes != 1 {
		t.Errorf("abandon-unreachable setting operations = %d reads, %d writes; want 2 reads and 1 write", reads, writes)
	}
	if _, err := os.Stat(filepath.Join(workspace.Dir, "feature.txt")); err != nil {
		t.Fatalf("fetch deleting bookmark lost working-copy content: %v", err)
	}
	if listed := strings.TrimSpace(runSetup(t, clone, "jj", "log", "-r", "bookmarks(exact:"+workspace.Bookmark+")", "--no-graph", "-T", "commit_id")); listed != "" {
		t.Errorf("bookmark remains after merged branch deletion: %s", listed)
	}
	ancestors := runSetup(t, workspace.Dir, "jj", "log", "-r", "ancestors(@)", "--no-graph", "-T", "commit_id")
	if !strings.Contains(ancestors, commit) {
		t.Errorf("working copy no longer descends from merged commit %s: %s", commit, ancestors)
	}
}

func TestRemoveForgetsTheWorkspace(t *testing.T) {
	t.Parallel()
	run := newLocalRunner(t)
	workspace, err := Provision(context.Background(), run, provisionRequest(t))
	if err != nil {
		t.Fatalf("provision: %v", err)
	}
	if err := Remove(context.Background(), run, workspace, nil); err != nil {
		t.Fatalf("remove: %v", err)
	}
	if _, err := os.Stat(workspace.Dir); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("workspace remains after Remove: %v", err)
	}
}

// Remove abandons the closing workspace's own commits by their ids, not by a ref named with one:
// jj reads a bare word as a tag or a bookmark before it reads it as a commit id. Here the closing
// workspace's working copy is a commit C no bookmark holds, another workspace of the shared clone
// stands on a commit W under its own bookmark, and a bookmark or a tag named with C's id is on W.
// Remove abandons C, and the other workspace's bookmark and working copy stay on W.
func TestRemoveAbandonsItsOwnCommitsNotARefNamedWithOne(t *testing.T) {
	t.Parallel()
	for _, ref := range []string{"bookmark", "tag"} {
		t.Run(ref, func(t *testing.T) {
			t.Parallel()
			run := newLocalRunner(t)
			otherRequest := provisionRequest(t)
			otherRequest.Issue = "WIDGETS-41"
			other, err := Provision(context.Background(), run, otherRequest)
			if err != nil {
				t.Fatalf("provision the other workspace: %v", err)
			}
			request := otherRequest
			request.Issue = "WIDGETS-42"
			closing, err := Provision(context.Background(), run, request)
			if err != nil {
				t.Fatalf("provision: %v", err)
			}
			runSetup(t, other.Dir, "jj", "commit", "-m", "the other workspace's work")
			runSetup(t, other.Dir, "jj", "bookmark", "set", other.Bookmark, "-r", "@-")
			kept := commitOf(t, other.Dir, "@-")
			runSetup(t, closing.Dir, "jj", "new", "-m", "the closing workspace's own work")
			own := commitOf(t, closing.Dir, "@")
			runSetup(t, closing.Clone, "jj", ref, "set", own, "-r", kept, "-R", closing.Clone)
			if got := commitOf(t, closing.Clone, own); got != kept {
				t.Fatalf("a bare %s reads as %q, want the %s's commit %s", own, got, ref, kept)
			}

			if err := Remove(context.Background(), run, closing, nil); err != nil {
				t.Fatalf("remove: %v", err)
			}
			if at := commitOf(t, other.Clone, `bookmarks(exact:"`+other.Bookmark+`")`); at != kept {
				t.Errorf("the other workspace's bookmark %s is at %q, want its commit %s", other.Bookmark, at, kept)
			}
			if parent := commitOf(t, other.Dir, "@-"); parent != kept {
				t.Errorf("the other workspace's @- is %s, want its commit %s", parent, kept)
			}
			if hidden := strings.TrimSpace(runSetup(t, other.Clone, "jj", "log", "-r", "commit_id("+own+")", "--no-graph", "-T", "hidden", "--ignore-working-copy")); hidden != "true" {
				t.Errorf("the closing workspace's own commit %s reads hidden %q, want true: Remove abandons it", own, hidden)
			}
		})
	}
}

// Every workspace of the shared clone has its own git worktree entry, and provisioning or removing
// one workspace touches no other's, even one whose directory this process cannot see, as an
// isolated session on the same host that mounts only its own checkout cannot. A bare `git worktree
// prune` takes such an entry for stale and deletes it, and git then fails in that workspace while jj
// keeps working. Each workspace provisioning adds is locked, so a bare prune anyone else runs skips
// it too.
func TestProvisioningAndRemovalTouchOnlyTheirOwnGitWorktree(t *testing.T) {
	t.Parallel()
	run := newLocalRunner(t)
	otherRequest := provisionRequest(t)
	otherRequest.Issue = "WIDGETS-41"
	other, err := Provision(context.Background(), run, otherRequest)
	if err != nil {
		t.Fatalf("provision the other workspace: %v", err)
	}
	if locked := gitWorktreeLocks(t, other.Clone); !locked[other.Dir] {
		t.Errorf("provisioning left the new workspace's git worktree unlocked: %v", locked)
	}
	// An entry another process added carries no lock; this one is out of this process's view.
	unlockGitWorktree(t, other.Clone, other.Dir)
	elsewhere := filepath.Join(t.TempDir(), "elsewhere")
	if err := os.Rename(other.Dir, elsewhere); err != nil {
		t.Fatal(err)
	}

	request := otherRequest
	request.Issue = "WIDGETS-42"
	workspace, err := Provision(context.Background(), run, request)
	if err != nil {
		t.Fatalf("provision: %v", err)
	}
	// Registered but gone, the shape a crash inside Remove leaves: forgotten and added again.
	if err := os.RemoveAll(workspace.Dir); err != nil {
		t.Fatal(err)
	}
	before := len(run.Calls())
	if _, err := Provision(context.Background(), run, request); err != nil {
		t.Fatalf("re-provision the registered missing workspace: %v", err)
	}
	findCall(t, run.Calls()[before:], "jj", "workspace", "forget")
	if locked := gitWorktreeLocks(t, workspace.Clone); !locked[workspace.Dir] {
		t.Errorf("the re-added workspace's git worktree is unlocked: %v", locked)
	}
	if got := strings.TrimSpace(runSetup(t, workspace.Dir, "git", "rev-parse", "--show-toplevel")); got != workspace.Dir {
		t.Errorf("git in the re-added workspace answers %q, want %q", got, workspace.Dir)
	}
	if err := Remove(context.Background(), run, workspace, nil); err != nil {
		t.Fatalf("remove: %v", err)
	}
	if locked, registered := gitWorktreeLocks(t, workspace.Clone)[workspace.Dir]; registered {
		t.Errorf("Remove left the removed workspace's git worktree registered (locked: %v)", locked)
	}

	if err := os.Rename(elsewhere, other.Dir); err != nil {
		t.Fatal(err)
	}
	if got := strings.TrimSpace(runSetup(t, other.Dir, "git", "rev-parse", "--show-toplevel")); got != other.Dir {
		t.Errorf("git in the other workspace answers %q, want %q", got, other.Dir)
	}
}

// A workspace provisioned before provisioning locked anything has an unlocked git worktree entry;
// the next provisioning of it, which adds nothing, locks it.
func TestProvisionLocksAnExistingUnlockedWorkspace(t *testing.T) {
	t.Parallel()
	run := newLocalRunner(t)
	request := provisionRequest(t)
	workspace, err := Provision(context.Background(), run, request)
	if err != nil {
		t.Fatalf("provision: %v", err)
	}
	unlockGitWorktree(t, workspace.Clone, workspace.Dir)
	before := len(run.Calls())
	if _, err := Provision(context.Background(), run, request); err != nil {
		t.Fatalf("provision the existing workspace: %v", err)
	}
	if slices.ContainsFunc(run.Calls()[before:], func(call Command) bool { return commandWith(call.Argv, "jj", "workspace", "add") }) {
		t.Fatalf("provisioning an existing workspace added it again")
	}
	if locked := gitWorktreeLocks(t, workspace.Clone); !locked[workspace.Dir] {
		t.Errorf("provisioning left the existing workspace's git worktree unlocked: %v", locked)
	}
}

// Provisioning that creates a workspace records when it did (Created), where jj never snapshots
// it: `jj status` in the new workspace lists no change. Provisioning the workspace again keeps the
// record as it was, and a workspace removed and created again records its new creation, which the
// role launcher compares with a resumed session's last write.
func TestProvisionRecordsWhenItCreatedTheWorkspace(t *testing.T) {
	t.Parallel()
	run := newLocalRunner(t)
	request := provisionRequest(t)
	started := time.Now()
	workspace, err := Provision(context.Background(), run, request)
	if err != nil {
		t.Fatalf("provision: %v", err)
	}
	created, ok, err := Created(workspace.Dir)
	if err != nil || !ok || created.Before(started.Truncate(time.Millisecond)) || created.After(time.Now()) {
		t.Fatalf("Created = %v, %t, %v; want a record between %v and now", created, ok, err, started)
	}
	if status := runSetup(t, workspace.Dir, "jj", "status"); !strings.Contains(status, "The working copy has no changes") {
		t.Errorf("jj status in the new workspace = %q, want no change: the record is not the working copy's", status)
	}

	if _, err := Provision(context.Background(), run, request); err != nil {
		t.Fatalf("provision the existing workspace: %v", err)
	}
	if again, _, err := Created(workspace.Dir); err != nil || !again.Equal(created) {
		t.Errorf("Created after provisioning the existing workspace = %v, %v; want %v unchanged", again, err, created)
	}

	if err := Remove(context.Background(), run, workspace, nil); err != nil {
		t.Fatalf("remove: %v", err)
	}
	if _, ok, err := Created(workspace.Dir); ok || err != nil {
		t.Fatalf("Created of the removed workspace = %t, %v; want no record", ok, err)
	}
	if _, err := Provision(context.Background(), run, request); err != nil {
		t.Fatalf("provision the removed workspace again: %v", err)
	}
	if recreated, ok, err := Created(workspace.Dir); err != nil || !ok || !recreated.After(created) {
		t.Errorf("Created of the workspace created again = %v, %t, %v; want a record after %v", recreated, ok, err, created)
	}
}

// The creation record is on a volume every agent of the tree can write, so Created reads only a
// regular file holding one RFC 3339 instant and refuses anything else by name: a symlink, which it
// does not follow, a FIFO, which it does not block on, and text that is no instant.
func TestCreatedRefusesARecordThatIsNotOneInstant(t *testing.T) {
	t.Parallel()
	for name, plant := range map[string]func(t *testing.T, path string){
		"a symlink": func(t *testing.T, path string) {
			target := filepath.Join(t.TempDir(), "elsewhere")
			if err := os.WriteFile(target, []byte("2026-10-09T00:00:00Z\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(target, path); err != nil {
				t.Fatal(err)
			}
		},
		"a FIFO": func(t *testing.T, path string) {
			if err := syscall.Mkfifo(path, 0o644); err != nil {
				t.Fatal(err)
			}
		},
		"text": func(t *testing.T, path string) {
			if err := os.WriteFile(path, []byte("yesterday\n"), 0o644); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.Mkdir(filepath.Join(dir, ".jj"), 0o755); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(dir, ".jj", createdFile)
			plant(t, path)
			if _, ok, err := Created(dir); ok || err == nil || !strings.Contains(err.Error(), path) {
				t.Errorf("Created = %t, %v; want a refusal naming %s", ok, err, path)
			}
		})
	}
}

// Provision writes ".codegraph/" to the shared clone's ".git/info/exclude" exactly once, and
// every workspace of that clone — this one, and any other issue's — has a `codegraph init`
// inside it leave no trace for `jj status`: CodeGraph's own generated `.codegraph/.gitignore`
// (`*` then `!.gitignore`) would otherwise get tracked, since git worktrees share one
// `info/exclude` through their common git directory.
func TestProvisionExcludesTheCodegraphDirectoryFromEveryWorkspaceOfTheClone(t *testing.T) {
	// Not parallel: gives the process an empty HOME with t.Setenv.
	run := newLocalRunner(t)
	// No global git or jj configuration anywhere a real `jj status` below could read one: the
	// bug this guards against only shows on a host with no global ignore for `.codegraph/`.
	t.Setenv("HOME", t.TempDir())
	request := provisionRequest(t)
	workspace, err := Provision(context.Background(), run, request)
	if err != nil {
		t.Fatalf("provision: %v", err)
	}
	excludePath := filepath.Join(workspace.Clone, ".git", "info", "exclude")
	body, err := os.ReadFile(excludePath)
	if err != nil {
		t.Fatalf("read %s: %v", excludePath, err)
	}
	if !slices.Contains(strings.Split(string(body), "\n"), ".codegraph/") {
		t.Fatalf("%s = %q, want a \".codegraph/\" line", excludePath, body)
	}

	// A second provisioning of a different issue on the same clone writes the line again only
	// if it is missing; with it already present, the file does not grow.
	second := request
	second.Issue = "WIDGETS-91"
	if _, err := Provision(context.Background(), run, second); err != nil {
		t.Fatalf("provision a second issue on the same clone: %v", err)
	}
	after, err := os.ReadFile(excludePath)
	if err != nil {
		t.Fatalf("read %s after the second provisioning: %v", excludePath, err)
	}
	if string(after) != string(body) {
		t.Fatalf("%s changed on a second provisioning: %q -> %q", excludePath, body, after)
	}

	// A codegraph init's own tracked file (`.codegraph/.gitignore`, which CodeGraph's `*` then
	// `!.gitignore` leaves visible to git) must not reach `jj status` from this workspace, nor
	// from the other issue's, since both share the clone's one `info/exclude`. runSetup's bare
	// `jj status`, unlike onClone's, snapshots the working copy for real.
	for _, dir := range []string{workspace.Dir, filepath.Join(filepath.Dir(workspace.Dir), "widgets-91")} {
		if err := os.Mkdir(filepath.Join(dir, ".codegraph"), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, ".codegraph", ".gitignore"), []byte("*\n!.gitignore\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		status := runSetup(t, dir, "jj", "status")
		if strings.Contains(status, "codegraph") {
			t.Fatalf("jj status in %s = %q, want no .codegraph path tracked", dir, status)
		}
	}
}

// git writes a relative worktree pointer between real paths, so provisioning finds its own entry
// through a state directory reached by a symlink: it locks it, re-adds the workspace after its
// directory went, and removal deletes it. The state directory is the one place in the tree
// volume's path a symlink is allowed (refuseSymlinkedLayout); git names the workspace by its
// physical path through the resolved state directory.
func TestGitWorktreeEntriesThroughASymlinkedClone(t *testing.T) {
	t.Parallel()
	run := newLocalRunner(t)
	request := provisionRequest(t)
	if err := os.MkdirAll(filepath.Dir(request.StateDir), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(t.TempDir(), request.StateDir); err != nil {
		t.Fatal(err)
	}
	workspace, err := Provision(context.Background(), run, request)
	if err != nil {
		t.Fatalf("provision: %v", err)
	}
	physical, err := filepath.EvalSymlinks(workspace.Dir)
	if err != nil {
		t.Fatal(err)
	}
	if physical == workspace.Dir {
		t.Fatalf("test setup: %s is not reached through the symlinked state directory", workspace.Dir)
	}
	if locked := gitWorktreeLocks(t, workspace.Clone); !locked[physical] {
		t.Errorf("provisioning left the workspace's git worktree unlocked: %v", locked)
	}
	if err := os.RemoveAll(workspace.Dir); err != nil {
		t.Fatal(err)
	}
	if _, err := Provision(context.Background(), run, request); err != nil {
		t.Fatalf("re-provision the registered missing workspace: %v", err)
	}
	if got := strings.TrimSpace(runSetup(t, workspace.Dir, "git", "rev-parse", "--show-toplevel")); got != physical {
		t.Errorf("git in the re-added workspace answers %q, want %q", got, physical)
	}
	if err := Remove(context.Background(), run, workspace, nil); err != nil {
		t.Fatalf("remove: %v", err)
	}
	if locks := gitWorktreeLocks(t, workspace.Clone); len(locks) != 0 {
		t.Errorf("Remove left git worktrees registered: %v", locks)
	}
}

// gitWorktreeEntries must resolve the clone's worktree admin directory before resolving a
// relative gitdir: git >= 2.48 writes that gitdir between real paths. Here the clone is reached
// through a symlink while the workspace is outside that symlink, so without the admin
// EvalSymlinks a lexical join misses its own entry. This calls gitWorktreeEntries directly,
// outside the jj runner, because refuseSymlinkedLayout deliberately refuses that clone before a
// production jj command reaches git.
func TestGitWorktreeEntriesResolveACloneSymlinkOutsideTheWorkspace(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	realClone := filepath.Join(root, "real", "clone")
	runSetup(t, root, fixturegit.InitWorkTree(realClone, "main")...)
	if err := os.WriteFile(filepath.Join(realClone, "README"), []byte("seed\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runSetup(t, realClone, "git", "add", "README")
	runSetup(t, realClone, "git", "commit", "-m", "seed")

	logicalClone := filepath.Join(root, "logical", "clone")
	if err := os.MkdirAll(filepath.Dir(logicalClone), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(realClone, logicalClone); err != nil {
		t.Fatal(err)
	}
	workspace := filepath.Join(root, "workspace", "widgets-42")
	if err := os.MkdirAll(filepath.Dir(workspace), 0o755); err != nil {
		t.Fatal(err)
	}
	runSetup(t, logicalClone, "git", "worktree", "add", "--detach", workspace, "HEAD")

	admin := filepath.Join(realClone, ".git", "worktrees")
	entries, err := os.ReadDir(admin)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("git registered %d worktrees at %s, want 1", len(entries), admin)
	}
	entry := filepath.Join(admin, entries[0].Name())
	// Git >= 2.48 writes this relative path itself. The devbox's git 2.43 writes an absolute
	// path, so write the newer format over the real worktree entry to test the parser against the
	// worker-image behavior without asking the test host to upgrade git.
	relative, err := filepath.Rel(entry, filepath.Join(workspace, ".git"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(entry, "gitdir"), []byte(relative+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	got, unread, err := gitWorktreeEntries(logicalClone, workspace)
	if err != nil || unread != nil {
		t.Fatalf("gitWorktreeEntries(%s, %s): %v (unread: %v)", logicalClone, workspace, err, unread)
	}
	if !slices.Equal(got, []string{entry}) {
		t.Errorf("gitWorktreeEntries(%s, %s) = %q, want %q", logicalClone, workspace, got, []string{entry})
	}
}

// A bare prune that could not see the workspace deleted its entry: git fails there while jj works.
// The next provisioning restores the entry at the working copy's parent, with an index to match and
// the working copy untouched, and locks it.
func TestProvisionRestoresALostGitWorktree(t *testing.T) {
	t.Parallel()
	run := newLocalRunner(t)
	request := provisionRequest(t)
	var logged []string
	request.Log = func(line string) { logged = append(logged, line) }
	workspace, err := Provision(context.Background(), run, request)
	if err != nil {
		t.Fatalf("provision: %v", err)
	}
	if err := os.WriteFile(filepath.Join(workspace.Dir, "tracked.txt"), []byte("committed\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runSetup(t, workspace.Dir, "jj", "commit", "-m", "tracked")
	parent := strings.TrimSpace(runSetup(t, workspace.Dir, "jj", "log", "-r", "@-", "--no-graph", "-T", "commit_id"))
	if err := os.WriteFile(filepath.Join(workspace.Dir, "notes.txt"), []byte("in progress\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(gitWorktreeAdmin(t, workspace.Dir)); err != nil {
		t.Fatal(err)
	}

	if _, err := Provision(context.Background(), run, request); err != nil {
		t.Fatalf("provision the workspace whose git worktree entry is gone: %v", err)
	}
	if got := strings.TrimSpace(runSetup(t, workspace.Dir, "git", "rev-parse", "HEAD")); got != parent {
		t.Errorf("git HEAD in the restored workspace = %s, want the working copy's parent %s", got, parent)
	}
	if got := strings.TrimSpace(runSetup(t, workspace.Dir, "git", "status", "--porcelain")); got != "?? notes.txt" {
		t.Errorf("git status in the restored workspace = %q, want only the uncommitted notes.txt", got)
	}
	if notes, err := os.ReadFile(filepath.Join(workspace.Dir, "notes.txt")); err != nil || string(notes) != "in progress\n" {
		t.Errorf("the working copy's notes.txt = %q, %v; want it untouched", notes, err)
	}
	if locked := gitWorktreeLocks(t, workspace.Clone); !locked[workspace.Dir] {
		t.Errorf("the restored git worktree is unlocked: %v", locked)
	}
	if !slices.ContainsFunc(logged, func(line string) bool { return strings.Contains(line, "restored it at "+parent) }) {
		t.Errorf("provisioning logged no restoration: %q", logged)
	}
}

// A failed git read-tree while restoring a lost git worktree entry leaves nothing at the target: the
// next provisioning still finds the entry gone and restores it, instead of skipping the restore
// because a half-written entry already exists.
func TestProvisionCleansUpAFailedRestore(t *testing.T) {
	t.Parallel()
	run := newLocalRunner(t)
	request := provisionRequest(t)
	workspace, err := Provision(context.Background(), run, request)
	if err != nil {
		t.Fatalf("provision: %v", err)
	}
	admin := gitWorktreeAdmin(t, workspace.Dir)
	if err := os.RemoveAll(admin); err != nil {
		t.Fatal(err)
	}

	run.failReadTree = true
	if _, err := Provision(context.Background(), run, request); err == nil {
		t.Fatal("provision with a forced read-tree failure = <nil>, want it refused")
	}
	if _, statErr := os.Stat(admin); !errors.Is(statErr, os.ErrNotExist) {
		t.Errorf("the failed restore left %s behind: %v", admin, statErr)
	}
	run.failReadTree = false

	if _, err := Provision(context.Background(), run, request); err != nil {
		t.Fatalf("provision after the failed restore: %v", err)
	}
	if got := strings.TrimSpace(runSetup(t, workspace.Dir, "git", "rev-parse", "--show-toplevel")); got != workspace.Dir {
		t.Errorf("git in the restored workspace answers %q, want %q", got, workspace.Dir)
	}
}

// A pointer naming a directory outside the shared clone's git worktrees is nothing provisioning
// creates or may write into: it is refused by name.
func TestProvisionRefusesAGitPointerOutsideTheClone(t *testing.T) {
	t.Parallel()
	run := newLocalRunner(t)
	request := provisionRequest(t)
	workspace, err := Provision(context.Background(), run, request)
	if err != nil {
		t.Fatalf("provision: %v", err)
	}
	elsewhere := filepath.Join(t.TempDir(), "worktrees", "widgets-42")
	if err := os.WriteFile(filepath.Join(workspace.Dir, ".git"), []byte("gitdir: "+elsewhere+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	_, err = Provision(context.Background(), run, request)
	if err == nil || !strings.Contains(err.Error(), "outside the shared clone's") {
		t.Fatalf("provision with a pointer outside the clone = %v, want it refused", err)
	}
	if _, statErr := os.Stat(elsewhere); !errors.Is(statErr, os.ErrNotExist) {
		t.Errorf("provisioning created %s: %v", elsewhere, statErr)
	}
}

// A tree agent that can write the shared clone's .git can replace .git/worktrees with a symlink to
// any directory: resolving only .git, never worktrees itself, keeps that symlink from extending
// where a restored entry may land.
func TestProvisionRefusesAWorktreesSymlinkEscape(t *testing.T) {
	t.Parallel()
	run := newLocalRunner(t)
	request := provisionRequest(t)
	workspace, err := Provision(context.Background(), run, request)
	if err != nil {
		t.Fatalf("provision: %v", err)
	}
	admin := gitWorktreeAdmin(t, workspace.Dir)
	worktreesDir := filepath.Dir(admin)
	if err := os.RemoveAll(worktreesDir); err != nil {
		t.Fatal(err)
	}
	elsewhere := filepath.Join(t.TempDir(), "elsewhere")
	if err := os.Mkdir(elsewhere, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(elsewhere, worktreesDir); err != nil {
		t.Fatal(err)
	}
	evil := filepath.Join(worktreesDir, "evil")
	if err := os.WriteFile(filepath.Join(workspace.Dir, ".git"), []byte("gitdir: "+evil+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	_, err = Provision(context.Background(), run, request)
	if err == nil || !strings.Contains(err.Error(), "outside the shared clone's") {
		t.Fatalf("provision through a symlinked worktrees directory = %v, want it refused", err)
	}
	entries, err := os.ReadDir(elsewhere)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Errorf("provisioning wrote into the symlinked-away directory: %v", entries)
	}
}

// A kill between the writes into the temporary entry and its rename (a SIGKILL, an OOM, a pod
// eviction, a daemon restart) never runs the Go defer that would clean it up, and MkdirTemp's
// randomized name means a later attempt cannot find it by name either: it plays no part in the
// present check, which looks at the entry itself, so the next provisioning still finds that gone
// and restores cleanly through a temporary directory of its own. Its own successful restore then
// sweeps the stale sibling away, since nothing else can still be using it once that restore's own
// rename has succeeded.
func TestProvisionRestoresCleanlyAfterAKillBetweenTheWrites(t *testing.T) {
	t.Parallel()
	run := newLocalRunner(t)
	request := provisionRequest(t)
	workspace, err := Provision(context.Background(), run, request)
	if err != nil {
		t.Fatalf("provision: %v", err)
	}
	admin := gitWorktreeAdmin(t, workspace.Dir)
	if err := os.RemoveAll(admin); err != nil {
		t.Fatal(err)
	}
	// A process killed after MkdirTemp but before every write, or before the rename, leaves exactly
	// this: a temporary sibling with partial or stale content, and no entry at admin itself.
	stale := filepath.Join(filepath.Dir(admin), "."+filepath.Base(admin)+".restore-stale")
	if err := os.MkdirAll(stale, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stale, "HEAD"), []byte("stale\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	if _, err := Provision(context.Background(), run, request); err != nil {
		t.Fatalf("provision after a kill between the writes: %v", err)
	}
	if got := strings.TrimSpace(runSetup(t, workspace.Dir, "git", "rev-parse", "--show-toplevel")); got != workspace.Dir {
		t.Errorf("git in the restored workspace answers %q, want %q", got, workspace.Dir)
	}
	if _, statErr := os.Stat(stale); !errors.Is(statErr, os.ErrNotExist) {
		t.Errorf("the stale temporary entry %s survived a successful restore: %v", stale, statErr)
	}
}

// A workspace whose working copy has no real parent commit yet -- its @- is the root commit, which
// has no git tree -- restores with jj's own unborn ref and an empty index instead of failing at
// `git read-tree HEAD` ("failed to unpack tree object HEAD").
func TestProvisionRestoresAWorkspaceWithNoRealParentCommit(t *testing.T) {
	t.Parallel()
	clone := t.TempDir()
	runSetup(t, clone, fixturegit.JJInit(".", true)...)
	other := filepath.Join(t.TempDir(), "other")
	runSetup(t, clone, "jj", "workspace", "add", other, "-R", clone)
	admin := gitWorktreeAdmin(t, other)
	if err := os.RemoveAll(admin); err != nil {
		t.Fatal(err)
	}

	run := NewRunner(procgroup.NoReaper, testTimeout, testTools(t))
	var logged []string
	err := restoreGitWorktree(context.Background(), run, Workspace{Dir: other, Clone: clone}, func(line string) {
		logged = append(logged, line)
	})
	if err != nil {
		t.Fatalf("restore a workspace with no real parent commit: %v", err)
	}
	if got := strings.TrimSpace(runSetup(t, other, "git", "rev-parse", "--show-toplevel")); got != other {
		t.Errorf("git in the restored workspace answers %q, want %q", got, other)
	}
	headContent, err := os.ReadFile(filepath.Join(admin, "HEAD"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(string(headContent)) != rootHeadRef {
		t.Errorf("HEAD = %q, want %q", headContent, rootHeadRef)
	}
	if got := strings.TrimSpace(runSetup(t, other, "git", "status", "--porcelain")); got != "" {
		t.Errorf("git status in the restored workspace = %q, want empty", got)
	}
	if !slices.ContainsFunc(logged, func(line string) bool { return strings.Contains(line, "fresh, with no real commit yet") }) {
		t.Errorf("provisioning logged no restoration: %q", logged)
	}
}

// A second workspace whose own directory base name is what this workspace's temporary restore
// entry would be named survives untouched: the temporary entry's name never collides with a real
// worktree's own admin id.
func TestProvisionRestoreDoesNotCollideWithAWorkspaceNamedLikeItsTemporaryEntry(t *testing.T) {
	t.Parallel()
	run := newLocalRunner(t)
	request := provisionRequest(t)
	workspace, err := Provision(context.Background(), run, request)
	if err != nil {
		t.Fatalf("provision: %v", err)
	}
	if err := os.RemoveAll(gitWorktreeAdmin(t, workspace.Dir)); err != nil {
		t.Fatal(err)
	}

	colliding := request
	colliding.Issue = "WIDGETS-42.TMP"
	other, err := Provision(context.Background(), run, colliding)
	if err != nil {
		t.Fatalf("provision the colliding workspace: %v", err)
	}

	if _, err := Provision(context.Background(), run, request); err != nil {
		t.Fatalf("provision the workspace whose git worktree entry is gone: %v", err)
	}
	if got := strings.TrimSpace(runSetup(t, other.Dir, "git", "rev-parse", "--show-toplevel")); got != other.Dir {
		t.Errorf("git in the colliding workspace answers %q, want %q", got, other.Dir)
	}
}

// A crash between Remove's forget and its entry deletion leaves a workspace neither registered nor
// present, with its locked entry still in the clone; the next Remove deletes it.
func TestRemoveDeletesTheEntryACrashAfterTheForgetLeft(t *testing.T) {
	t.Parallel()
	run := newLocalRunner(t)
	workspace, err := Provision(context.Background(), run, provisionRequest(t))
	if err != nil {
		t.Fatalf("provision: %v", err)
	}
	if err := os.RemoveAll(workspace.Dir); err != nil {
		t.Fatal(err)
	}
	runSetup(t, workspace.Clone, "jj", "workspace", "forget", filepath.Base(workspace.Dir), "--ignore-working-copy", "-R", workspace.Clone)
	if _, registered := gitWorktreeLocks(t, workspace.Clone)[workspace.Dir]; !registered {
		t.Fatal("the forget already removed the git worktree entry; the crash shape is not reproduced")
	}
	if err := Remove(context.Background(), run, workspace, nil); err != nil {
		t.Fatalf("remove: %v", err)
	}
	if locks := gitWorktreeLocks(t, workspace.Clone); len(locks) != 0 {
		t.Errorf("Remove left git worktrees registered: %v", locks)
	}
}

// unlockGitWorktree deletes the lock of the git worktree the workspace at dir names in its .git
// file, leaving the entry as a process that locks nothing leaves it, and fails the test unless git
// then reports the worktree unlocked.
func unlockGitWorktree(t *testing.T, clone, dir string) {
	t.Helper()
	if err := os.Remove(filepath.Join(gitWorktreeAdmin(t, dir), "locked")); err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	locks := gitWorktreeLocks(t, clone)
	if locked, registered := locks[dir]; !registered || locked {
		t.Fatalf("git does not report %s registered and unlocked after unlocking it: %v", dir, locks)
	}
}

// gitWorktreeAdmin is the admin directory the workspace at dir names in its .git file. The pointer
// is relative to dir when git writes relative worktree paths (jj asks for them; git 2.48 and later
// honour it).
func gitWorktreeAdmin(t *testing.T, dir string) string {
	t.Helper()
	pointer, err := os.ReadFile(filepath.Join(dir, ".git"))
	if err != nil {
		t.Fatal(err)
	}
	admin, ok := strings.CutPrefix(strings.TrimSpace(string(pointer)), "gitdir: ")
	if !ok {
		t.Fatalf("%s/.git names no git worktree: %q", dir, pointer)
	}
	if !filepath.IsAbs(admin) {
		admin = filepath.Join(dir, admin)
	}
	return admin
}

// gitWorktreeLocks is every linked worktree git registers in clone, by path, and whether it is
// locked: git's own account (`git worktree list --porcelain`), one block per worktree after the
// clone's own, which git always lists first.
func gitWorktreeLocks(t *testing.T, clone string) map[string]bool {
	t.Helper()
	listed := runSetup(t, clone, "git", "--git-dir="+filepath.Join(clone, ".git"), "worktree", "list", "--porcelain")
	locks := map[string]bool{}
	for _, block := range strings.Split(strings.TrimSpace(listed), "\n\n")[1:] {
		lines := strings.Split(block, "\n")
		path, ok := strings.CutPrefix(lines[0], "worktree ")
		if !ok {
			t.Fatalf("git worktree list printed a block with no worktree line: %q", block)
		}
		locks[path] = slices.ContainsFunc(lines[1:], func(line string) bool {
			return line == "locked" || strings.HasPrefix(line, "locked ")
		})
	}
	return locks
}

func TestLocationMatchesProvisionedWorkspacePath(t *testing.T) {
	t.Parallel()
	working, err := Location("/state", ghrepo.MustParse("acme/widgets"), "WIDGETS-42")
	if err != nil {
		t.Fatalf("Location: %v", err)
	}
	if working.Dir != "/state/workspaces/acme/widgets/widgets-42" || working.Bookmark != "legion/WIDGETS-42" ||
		working.Clone != "/state/repos/github.com/acme/widgets" {
		t.Fatalf("Location = %#v, want workspace path, bookmark, and shared clone", working)
	}
}

// A `.` or `..` segment would put the shared clone somewhere else under the state directory, and
// provisioning removes an incomplete clone there: `--repo ../..` once removed the tree volume's
// root. A Repository cannot hold one: Parse refuses every such input, and only Parse makes a
// non-zero Repository (ghrepo's TestParse and TestRepositoryExportsNoField). The one value a caller
// can build, the zero Repository, is refused by Provision and Fetch before either runs a command or
// touches the state directory.
func TestAZeroRepositoryNeverReachesTheVolume(t *testing.T) {
	t.Parallel()
	state := t.TempDir()
	if err := os.WriteFile(filepath.Join(state, "volume-root.txt"), []byte("the tree volume's root\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	run := newLocalRunner(t)
	request := provisionRequest(t)
	request.StateDir, request.Repo = state, ghrepo.Repository{}
	if _, err := Provision(context.Background(), run, request); err == nil || err.Error() != "workspace repository is required" {
		t.Errorf("Provision with the zero Repository = %v, want it refused", err)
	}
	fetch := fetchRequest(t)
	fetch.Root, fetch.Repo = state, ghrepo.Repository{}
	if err := Fetch(context.Background(), run, fetch); err == nil || err.Error() != "workspace repository is required" {
		t.Errorf("Fetch with the zero Repository = %v, want it refused", err)
	}
	if calls := run.Calls(); len(calls) != 0 {
		t.Errorf("the refusals ran %q", calls)
	}
	entries, err := os.ReadDir(state)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != "volume-root.txt" {
		t.Errorf("the state directory holds %v after the refusals, want only its sentinel", entries)
	}
}

// A `.` or `..` issue would name the repository's workspaces directory, or its owner's, as the
// issue's workspace, and Remove deletes the workspace directory whole: Location refuses one, naming
// it, and Remove removes nothing but a workspace Location names.
func TestAnIssueWithADotSegmentIsRefused(t *testing.T) {
	t.Parallel()
	state := t.TempDir()
	for _, issue := range []string{".", ".."} {
		want := `workspace issue "` + issue + `" is a "` + issue + `" segment`
		if _, err := Location(state, ghrepo.MustParse("acme/widgets"), issue); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("Location(%q) = %v, want an error naming %q", issue, err, want)
		}
	}
	sentinel := filepath.Join(state, "workspaces", "acme", "other", "widgets-7", "work.txt")
	if err := os.MkdirAll(filepath.Dir(sentinel), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(sentinel, []byte("another repository's workspace\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	run := newLocalRunner(t)
	clone := filepath.Join(state, "repos", "github.com", "acme", "widgets")
	for _, dir := range []string{
		filepath.Join(state, "workspaces", "acme", "widgets") + "/..",
		filepath.Join(state, "workspaces", "acme", "widgets") + "/.",
		filepath.Join(state, "workspaces", "acme"),
		filepath.Join(state, "workspaces", "acme", "other", "widgets-7"),
	} {
		err := Remove(context.Background(), run, Workspace{Dir: dir, Bookmark: "legion/WIDGETS-42", Clone: clone}, nil)
		if err == nil || !strings.Contains(err.Error(), "is not a workspace Location names") {
			t.Errorf("Remove(%s) = %v, want it refused as no workspace Location names", dir, err)
		}
	}
	if _, err := os.Stat(sentinel); err != nil {
		t.Fatalf("Remove deleted another repository's workspace: %v", err)
	}
	if calls := run.Calls(); len(calls) != 0 {
		t.Errorf("Remove ran %#v before refusing", calls)
	}
}
