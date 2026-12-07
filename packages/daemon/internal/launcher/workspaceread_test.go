//go:build linux

package launcher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/envoy/testexec"

	"github.com/sjawhar/legion/daemon/internal/fixtureenv"
	"github.com/sjawhar/legion/daemon/internal/fixturegit"
	"github.com/sjawhar/legion/daemon/internal/procgroup"
	"github.com/sjawhar/legion/daemon/internal/shimwire"
	"github.com/sjawhar/legion/daemon/internal/workspace"
)

// workspaceReadEnv carries TestWorkspaceReadHelper's plan, and marks the helper child TestMain runs
// with no guard of its own (helperChildVariables, main_test.go).
const workspaceReadEnv = "LEGION_LAUNCHER_WORKSPACE_READ"

func init() {
	helperChildVariables = append(helperChildVariables, workspaceReadEnv)
}

// workspaceReadHelperPlan is what the read of a case is given on the command line in a pod: the
// cover, whether the launcher told it the pod runs in a microVM (MicroVMFlag), the workspace, the
// budget, the scope the read is made in and the merged heads it leaves out, and the root the
// image's own paths are taken from, which the child must be told since it is a process of its own.
type workspaceReadHelperPlan struct {
	Cover       RoleCover `json:"cover"`
	MicroVM     bool      `json:"microVM,omitempty"`
	Dir         string    `json:"dir"`
	Issue       string    `json:"issue"`
	BudgetMs    int64     `json:"budgetMs"`
	AllHeads    bool      `json:"allHeads"`
	MergedHeads []string  `json:"mergedHeads,omitempty"`
	SystemRoot  string    `json:"systemRoot"`
}

// useContainedWorkspaceRead has the launcher's workspace reads of a case run as the pod runs them,
// in the read's own namespace (workspaceReadInNamespace), with the test binary re-entered as the
// subcommand since a test binary is not `legion`, as the deleter's cases re-enter it.
func useContainedWorkspaceRead(t *testing.T) {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	previous := workspaceReadLaunch
	workspaceReadLaunch = func(cover RoleCover, microVM bool, dir, issue string, budget time.Duration, allHeads bool, mergedHeads []string) ([]string, []string, error) {
		body, err := json.Marshal(workspaceReadHelperPlan{Cover: cover, MicroVM: microVM, Dir: dir, Issue: issue, BudgetMs: budget.Milliseconds(), AllHeads: allHeads, MergedHeads: mergedHeads, SystemRoot: roleSystemRoot})
		if err != nil {
			return nil, nil, err
		}
		return append([]string{self}, reentry(t, "TestWorkspaceReadHelper")...), []string{workspaceReadEnv + "=" + string(body)}, nil
	}
	t.Cleanup(func() { workspaceReadLaunch = previous })
}

// TestWorkspaceReadHelper is the read itself, as `legion launcher workspace-read` runs it: the
// launcher clones it into namespaces of its own, and it reads what it would have been given on the
// command line from its environment. It exits rather than returning, so nothing of the test
// framework is written on the standard output its answer goes down.
func TestWorkspaceReadHelper(t *testing.T) {
	// Not parallel: a helper child, run in a process of its own; here it returns at once.
	body := os.Getenv(workspaceReadEnv)
	if body == "" {
		return
	}
	var plan workspaceReadHelperPlan
	if err := json.Unmarshal([]byte(body), &plan); err != nil {
		fmt.Fprintln(os.Stderr, "workspace-read: what this read was given:", err)
		os.Exit(2)
	}
	roleSystemRoot = plan.SystemRoot
	if err := WorkspaceRead(plan.Cover, plan.MicroVM, plan.Dir, plan.Issue, time.Duration(plan.BudgetMs)*time.Millisecond, plan.AllHeads, plan.MergedHeads, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	exitHelper(t)
}

// readFixture is an issue's workspace and its shared clone where provisioning lays them out
// (layIssueDisk, in workspace_all_heads_test.go, which the all-head rows build on every platform
// the module is vetted for), under a scratch directory a read's namespace leaves as it is (it
// covers the temporary directories), with one commit pushed to its origin: the shape the read's
// guards hold a workspace to.
type readFixture struct {
	root, clone, ws string
	run             fixturegit.Runner
}

func newReadFixture(t *testing.T, root, home string) readFixture {
	t.Helper()
	run := fixturegit.Isolated(t, home)
	clone, ws := layIssueDisk(t, run, root)
	return readFixture{root: root, clone: clone, ws: ws, run: run}
}

// The contained pause read finds an unpublished archive head that the ordinary read omits.
// An ordinary child reply cannot satisfy a read that requires every head.
func TestTheContainedWorkspaceReadKeepsAnUnpublishedHead(t *testing.T) {
	requireAllHeadsGit(t)
	requireRoleNamespaces(t)
	useContainedWorkspaceRead(t)
	root := namespaceScratch(t, "")
	home := filepath.Join(root, "home")
	if err := os.MkdirAll(home, 0o755); err != nil {
		t.Fatal(err)
	}
	f := newReadFixture(t, root, home)
	tree := f.run.Run(f.clone, "git", "rev-parse", "refs/remotes/origin/main^{tree}")
	side := f.run.Run(f.clone, "git", "commit-tree", tree, "-m", "unpublished pause work")
	f.run.Run(f.clone, "git", "update-ref", "refs/archive/paused", side)
	conn := newFleetOf(t, Config{Workspace: f.ws}, "tester").role("tester")
	read := func(id string, allHeads bool) shimwire.WorkspaceWorkResult {
		t.Helper()
		reply := conn.answer(shimwire.WorkspaceWork{ID: id, Issue: "LEGION-208", TimeoutMs: 120_000, AllHeads: allHeads})
		got, ok := reply.(shimwire.WorkspaceWorkResult)
		if !ok || got.ID != id {
			t.Fatalf("workspace read %s returned %#v", id, reply)
		}
		return got
	}
	launch := workspaceReadLaunch
	workspaceReadLaunch = func(cover RoleCover, microVM bool, dir, issue string, budget time.Duration, _ bool, mergedHeads []string) ([]string, []string, error) {
		return launch(cover, microVM, dir, issue, budget, false, mergedHeads)
	}
	refused := read("different-scope", true)
	workspaceReadLaunch = launch
	if refused.OK || refused.Error == "" {
		t.Fatalf("ordinary child answer to a pause-held workspace read = %+v, want refusal", refused)
	}
	if got := read("ordinary", false); !got.OK || got.Count != 0 {
		t.Fatalf("ordinary workspace read = %+v, want no working-copy changes", got)
	}
	if got := read("pause", true); !got.OK || got.Count != 1 || len(got.Commits) != 1 || got.Commits[0] != side {
		t.Fatalf("pause-held workspace read = %+v, want unpublished commit %s", got, side)
	}
}

// An issue pod's launcher makes the read in its own process and namespaces, so the merged heads the
// daemon names cross to that process on its command line (workspaceReadLaunch, WorkspaceRead) as
// the read's scope does. Here the disk's one commit origin does not hold is H, the final head of
// the issue's last pull request, after GitHub squash-merged it and deleted its branch
// (squashMergedHead). Given H, the ordinary read and the all-head read each answer no work; given
// no head, each answers H. A launcher whose read's command line drops the heads, the hook the
// read's process is started through, answers H though the daemon named it: the pod would be kept
// for ever.
func TestTheContainedWorkspaceReadLeavesOutTheMergedHeads(t *testing.T) {
	// Not parallel: it writes the package variable workspaceReadLaunch.
	requireAllHeadsGit(t)
	requireRoleNamespaces(t)
	useContainedWorkspaceRead(t)
	root := namespaceScratch(t, "")
	home := filepath.Join(root, "home")
	if err := os.MkdirAll(home, 0o755); err != nil {
		t.Fatal(err)
	}
	f := newReadFixture(t, root, home)
	merged := squashMergedHead(t, f.run, f.root, f.ws)
	conn := newFleetOf(t, Config{Workspace: f.ws}, "tester").role("tester")
	read := func(id string, allHeads bool, mergedHeads ...string) shimwire.WorkspaceWorkResult {
		t.Helper()
		reply := conn.answer(shimwire.WorkspaceWork{ID: id, Issue: "LEGION-208", TimeoutMs: 120_000, AllHeads: allHeads, MergedHeads: mergedHeads})
		got, ok := reply.(shimwire.WorkspaceWorkResult)
		if !ok || got.ID != id || !got.OK || got.AllHeads != allHeads {
			t.Fatalf("workspace read %s returned %#v, want a read of scope allHeads=%t", id, reply, allHeads)
		}
		return got
	}
	for _, allHeads := range []bool{false, true} {
		if got := read(fmt.Sprintf("no-head-%t", allHeads), allHeads); got.Changed || len(got.Commits) != 1 || got.Commits[0] != merged {
			t.Errorf("read of scope allHeads=%t given no merged head = %+v, want the merged head %s counted", allHeads, got, merged)
		}
		if got := read(fmt.Sprintf("merged-head-%t", allHeads), allHeads, merged); got.Changed || got.Count != 0 {
			t.Errorf("read of scope allHeads=%t given the merged head %s = %+v, want no work", allHeads, merged, got)
		}
	}
	launch := workspaceReadLaunch
	workspaceReadLaunch = func(cover RoleCover, microVM bool, dir, issue string, budget time.Duration, allHeads bool, _ []string) ([]string, []string, error) {
		return launch(cover, microVM, dir, issue, budget, allHeads, nil)
	}
	dropped := read("dropped-heads", true, merged)
	workspaceReadLaunch = launch
	if dropped.Count != 1 || len(dropped.Commits) != 1 || dropped.Commits[0] != merged {
		t.Fatalf("all-head read whose command line dropped the merged head %s = %+v, want the head counted, as a launcher that does not pass the heads on reads it", merged, dropped)
	}
}

// Where no role's shim reads it, an issue pod's launcher reads the issue workspace for
// the daemon, with the count a role's shim makes (workspace.ReadWork). The launcher's hello says it
// answers the read, and it answers on the connection the daemon asked through: a clean workspace
// reads as no work, and a change in the working copy reads as work, the changed working-copy commit
// counted. The read runs as the pod runs it, in its own namespace (useContainedWorkspaceRead), so
// this case needs a role's namespaces (requireRoleNamespaces), which CI's daemon-go job has.
//
// The repository's and the workspace's configuration are a role's to write, and the launcher holds
// every role's launcher token, so the read runs no program that any configuration names, whichever
// jj the image carries: it runs jj with no user, repository or workspace configuration at all
// (launcherReadEnv). The configuration this test writes would run three programs: a signing
// program that the snapshot of a signed working copy would run to sign the rewritten commit, the
// same program as the verifier that a template alias of `empty` calls through the working copy's
// signature, and a Watchman that the file monitor backend starts. It also holds a revset alias that
// would hide every working copy from the count. The launcher's own environment points at that
// configuration, as a launcher whose home a role could write would, and the read runs none of the
// programs and counts the work.
//
// jj also loads a configuration file inside the repository's own directories, the repository's
// `config.toml` and the workspace's `.jj/workspace-config.toml`, where the id file beside it is
// missing: it migrates that file into the configuration it reads. So the launcher runs the guards
// the daemon's own jj commands run first (workspace.GuardJJ, the Legion reviewer's point 6): the
// workspace and the shared clone that Location lays out beside it, and no legacy configuration
// file, each removed before jj runs. A role that deletes the id files and writes both legacy files
// with the signing program gets neither loaded: the read runs no program and counts the work, and
// the files are gone. A workspace the guards refuse, here one whose .jj/repo names another
// repository than the shared clone, is not read: the read is refused, and the daemon keeps the pod
// as for any read that cannot be made.
func TestTheLauncherReadsTheWorkspaceItRunsIn(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (the fixture's home and PATH).
	requireRoleNamespaces(t)
	for _, tool := range []string{"git", "jj"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Fatalf("this row drives the real %s, which the worker image and CI both install: %v", tool, err)
		}
	}
	useContainedWorkspaceRead(t)
	root := namespaceScratch(t, "")
	home := filepath.Join(root, "home")
	bin := filepath.Join(root, "bin")
	for _, dir := range []string{home, bin} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	// marker is a program that leaves the file it names and refuses, as a program a configuration
	// names that must never run.
	marker := func(name string) (program, left string) {
		left = filepath.Join(root, name+"-ran")
		program = filepath.Join(root, name+".sh")
		if err := testexec.WriteFile(program, []byte("#!/bin/sh\ntouch '"+left+"'\ncat >/dev/null\nexit 1\n"), 0o755); err != nil {
			t.Fatal(err)
		}
		return program, left
	}
	signer, signed := marker("sign")
	watchmanScript, watched := marker("watchman")
	if err := os.Rename(watchmanScript, filepath.Join(bin, "watchman")); err != nil {
		t.Fatal(err)
	}
	// okSigner signs: it answers an armored block, so the fixture can sign the working copy.
	okSigner := filepath.Join(root, "ok-sign.sh")
	if err := testexec.WriteFile(okSigner, []byte("#!/bin/sh\ncat >/dev/null\nprintf -- '-----BEGIN PGP SIGNATURE-----\\nfixture\\n-----END PGP SIGNATURE-----\\n'\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	// The launcher's own environment reaches the configuration the fixture writes: the home whose
	// config directory jj keeps each repository's and workspace's configuration in, and a PATH that
	// holds the Watchman.
	for _, entry := range fixtureenv.Home(home) {
		key, value, _ := strings.Cut(entry, "=")
		t.Setenv(key, value)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))

	fixture := newReadFixture(t, root, home)
	run, clone, ws := fixture.run, fixture.clone, fixture.ws
	// The working copy is signed, empty and undescribed, so it is no work and a snapshot that
	// rewrites it would sign the rewrite where the configuration says so.
	run.Run(ws, "jj", "--config=signing.backend=gpg", "--config=signing.backends.gpg.program="+okSigner, "sign", "-r", "@", "-R", ws)

	// A configuration a role could write: sign every commit and verify signatures with the marker
	// program, an `empty` that verifies the working copy's signature, no working copies in any
	// revset, and a Watchman file monitor, set last so the fixture's own commands start no Watchman.
	for _, setting := range [][2]string{
		{"signing.behavior", "force"}, {"signing.backend", "gpg"}, {"signing.backends.gpg.program", signer},
		{"template-aliases.empty", `if(self.signature(), self.signature().status() == "good", self.empty())`},
		{"revset-aliases.'working_copies()'", "none()"},
		{"fsmonitor.backend", "watchman"},
	} {
		run.Run(ws, "jj", "config", "set", "--repo", setting[0], setting[1], "-R", ws)
	}
	ran := func() {
		t.Helper()
		for _, left := range []string{signed, watched} {
			if _, err := os.Stat(left); err == nil {
				t.Fatalf("the launcher's read ran %s, which the repository's configuration names", strings.TrimSuffix(filepath.Base(left), "-ran"))
			}
		}
	}

	// An issue pod's launcher, the one launcher that reads an issue's workspace (it runs a roles
	// directory, whose cover the read's namespace is built over).
	conn := newFleetOf(t, Config{Workspace: ws}, "tester").role("tester")
	if !conn.hello.ReadsWorkspace {
		t.Fatalf("hello = %#v, want it to say the launcher reads a workspace", conn.hello)
	}
	answer := func(id string) shimwire.WorkspaceWorkResult {
		t.Helper()
		got, ok := conn.answer(shimwire.WorkspaceWork{ID: id, Issue: "LEGION-208", TimeoutMs: 120_000}).(shimwire.WorkspaceWorkResult)
		if !ok || got.ID != id {
			t.Fatalf("the launcher answered %#v, want the result of %s", got, id)
		}
		return got
	}
	read := func(id string) shimwire.WorkspaceWorkResult {
		t.Helper()
		got := answer(id)
		if !got.OK {
			t.Fatalf("the launcher refused read %s: %s", id, got.Error)
		}
		ran()
		return got
	}

	if clean := read("clean"); clean.Count != 0 || clean.Changed || clean.Head == "" {
		t.Fatalf("the read of a clean workspace = %+v, want its working copy and no work", clean)
	}
	if err := os.WriteFile(filepath.Join(ws, "work.txt"), []byte("work\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	changed := read("changed")
	if !changed.Changed || changed.Count != 1 || len(changed.Commits) != 1 || changed.Commits[0] != changed.Head {
		t.Fatalf("the read of a workspace with a change = %+v, want the changed working copy counted as the one work commit", changed)
	}

	// The legacy configuration files a role can write inside the repository's own directories,
	// with the id file beside each deleted, which jj would migrate and load: the signing program
	// again. The read runs the guards first, so jj loads neither, the snapshot of a new change
	// signs nothing, and both files are gone.
	legacy := []string{filepath.Join(clone, ".jj", "repo", "config.toml"), filepath.Join(ws, ".jj", "workspace-config.toml")}
	for _, id := range []string{filepath.Join(clone, ".jj", "repo", "config-id"), filepath.Join(ws, ".jj", "workspace-config-id")} {
		// jj writes a workspace's id file only once something sets that workspace's
		// configuration, so the workspace's may be absent already, which is the shape a role wants.
		if err := os.Remove(id); err != nil && !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("delete the id file %s, as a role could: %v", id, err)
		}
	}
	for _, file := range legacy {
		if err := os.WriteFile(file, []byte("[signing]\nbehavior = \"force\"\nbackend = \"gpg\"\nbackends.gpg.program = \""+signer+"\"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(ws, "more.txt"), []byte("more\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if again := read("legacy-config"); !again.Changed || again.Count != 1 {
		t.Fatalf("the read of a workspace that held legacy configuration files = %+v, want the changed working copy counted", again)
	}
	for _, file := range legacy {
		if _, err := os.Lstat(file); err == nil {
			t.Fatalf("the legacy configuration file %s is still there after the read, want it removed before jj ran", file)
		}
	}

	// A workspace the guards refuse: its .jj/repo names another repository than the shared clone
	// that the layout puts beside it.
	if err := os.WriteFile(filepath.Join(ws, ".jj", "repo"), []byte(filepath.Join(root, "another-repository")), 0o644); err != nil {
		t.Fatal(err)
	}
	if refused := answer("another-repository"); refused.OK || !strings.Contains(refused.Error, "refusing to run jj") {
		t.Fatalf("the read of a workspace whose .jj/repo names another repository = %+v, want it refused by the workspace guards", refused)
	}
	ran()
}

// The read's guards and jj's read are two steps, and a role running beside the read can write a
// configuration jj loads between them, so a program that configuration names runs wherever the
// read's jj runs. Here that program is the jj itself, a stand-in first on PATH, which runs exactly
// where the read's jj runs, with its environment: it tries to read a role's launcher token, which
// the launcher holds and no role may read, to write under the volume's reviews directory, where
// the reviewer's own clone is, to unmount the cover over the roles directory, and to read the token
// again, and writes what it managed. The read in its own namespace reaches none of it: the roles
// directory and the reviews directory are covered, so what it writes there never reaches the
// volume, and the stand-in, in the role's own user namespace nested in the read's, can unmount no
// cover. The control is the in-launcher read (readWith through the pid guard's start, which the
// roles-dir launcher made before this and the single-role launcher still makes), with the same
// stand-in, in the launcher's own namespace: it reads the token and writes the reviews directory.
func TestTheLaunchersWorkspaceReadReachesNoLauncherToken(t *testing.T) {
	// Not parallel: it sets PATH for the whole process.
	requireRoleNamespaces(t)
	useContainedWorkspaceRead(t)
	root := namespaceScratch(t, "")
	fixture := newReadFixture(t, root, filepath.Join(root, "home"))
	fleet := newFleetOf(t, Config{Workspace: fixture.ws}, "tester")
	token := filepath.Join(fleet.rolesDir, "tester", RoleLauncherDir, LauncherTokenFile)
	reviews, err := workspace.ReviewRootOf(fixture.ws)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(reviews, 0o755); err != nil {
		t.Fatal(err)
	}
	planted := filepath.Join(reviews, "planted")
	bin, reach := filepath.Join(root, "bin"), filepath.Join(root, "reach")
	standIn := filepath.Join(bin, "jj")
	script := "#!/bin/sh\n{\n  echo \"uid $(id -u)\"\n" +
		"  if cat '" + token + "' >/dev/null 2>&1; then echo 'read the token'; fi\n" +
		"  if echo planted > '" + planted + "' 2>/dev/null; then echo 'wrote under the reviews directory'; fi\n" +
		"  if umount '" + fleet.rolesDir + "' 2>/dev/null; then echo 'unmounted the cover'; fi\n" +
		"  if cat '" + token + "' >/dev/null 2>&1; then echo 'read the token after'; fi\n" +
		"} >> '" + reach + "'\nexit 1\n"
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := testexec.WriteFile(standIn, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	reached := func(what string) string {
		t.Helper()
		body, err := os.ReadFile(reach)
		if err != nil {
			t.Fatalf("%s: the stand-in jj wrote nothing (%v), so this row read nothing", what, err)
		}
		if err := os.Remove(reach); err != nil {
			t.Fatal(err)
		}
		return string(body)
	}

	got, ok := fleet.role("tester").answer(shimwire.WorkspaceWork{ID: "planted", Issue: "LEGION-208", TimeoutMs: 120_000}).(shimwire.WorkspaceWorkResult)
	if !ok || got.OK {
		t.Fatalf("the read whose jj is the stand-in answered %#v, want a read refused at jj's failure", got)
	}
	contained := reached("the contained read")
	if !strings.Contains(contained, "uid "+fmt.Sprint(roleUID)) {
		t.Errorf("the stand-in ran as %q in the contained read, want the role's own user %d", contained, roleUID)
	}
	for _, never := range []string{"read the token", "unmounted the cover"} {
		if strings.Contains(contained, never) {
			t.Errorf("in the contained read the stand-in jj %s:\n%s", never, contained)
		}
	}
	if _, err := os.Stat(planted); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the contained read's stand-in wrote %s on the volume (%v), want its write left on the read's own cover", planted, err)
	}

	home := filepath.Join(root, "control-home")
	if err := os.MkdirAll(home, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := readWith(context.Background(), procgroup.NoReaper, fixture.ws, "LEGION-208", home, time.Minute, false, nil); err == nil {
		t.Fatal("control: the in-launcher read whose jj is the stand-in answered, want it refused at jj's failure")
	}
	control := reached("the in-launcher read")
	if !strings.Contains(control, "read the token") {
		t.Fatalf("control: the stand-in run in the launcher's own namespace reached %q, want the token read, so this row could not see the reach", control)
	}
	if _, err := os.Stat(planted); err != nil {
		t.Fatalf("control: the in-launcher read's stand-in left no %s (%v), so this row could not see a write to the reviews directory", planted, err)
	}
}

// A microVM pod's launcher (Config.MicroVM) makes its workspace read as it starts a microVM
// role-init (roleNamespaceAttr): the read is cloned with no PID namespace of its own, is told
// --microvm, and so checks that it runs in the one-uid user namespace the launcher's clone makes
// rather than that it is PID 1 (requireLaunched), and keeps the container's /proc, as a microVM
// role does, since the guest kernel would refuse it a procfs of its own and each jj's nested user
// namespace is mapped through /proc (containWorkspaceRead). The case runs in a stage of its own PID
// namespace (inMicroVMStage), the container's that the read shares, whose PID 1 stands for the
// launcher. A clean workspace reads as its working copy and no work.
//
// Then the read's jj is a stand-in, which runs exactly where the read's jj runs. It tries to read a
// role's launcher token, under the roles directory the read covers, by its path and through
// /proc/1/root, the launcher's root, which its user namespace does not let it open
// (cap_ptrace_access_check), and writes what it managed; it reaches neither. It also starts a
// process in a session of its own and exits, which fails the read. With no PID namespace of the
// read's own, nothing ends with the read: that process outlives the read's own process, and the
// launcher's sweep of the read's user namespace (sweepUserNamespace) ends it before the read
// answers, as the PID namespace's end does in a gVisor pod.
func TestAMicroVMLaunchersWorkspaceReadEndsEveryProcessItStarted(t *testing.T) {
	// Not parallel: it writes the package variable workspaceReadLaunch and sets PATH for the whole
	// process.
	if !inMicroVMStage(t) {
		return
	}
	for _, tool := range []string{"git", "jj", "setsid"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Fatalf("this row drives the real %s, which the worker image and CI both install: %v", tool, err)
		}
	}
	useContainedWorkspaceRead(t)
	root := namespaceScratch(t, "")
	fixture := newReadFixture(t, root, filepath.Join(root, "home"))
	cover := coverUnder(t, filepath.Join(root, "cover"))
	read := func() (string, bool, []string, error) {
		return workspaceReadInNamespace(context.Background(), &pidGuard{}, true, cover, fixture.ws, "LEGION-208", time.Minute, false, nil)
	}
	if head, changed, work, err := read(); err != nil || head == "" || changed || len(work) != 0 {
		t.Fatalf("a microVM pod's read of a clean workspace = %q, %v, %q, %v; want its working copy and no work", head, changed, work, err)
	}

	token := filepath.Join(cover.RolesDir, "tester", RoleLauncherDir, LauncherTokenFile)
	if err := os.MkdirAll(filepath.Dir(token), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(token, []byte("launcher-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	bin, reach, started := filepath.Join(root, "bin"), filepath.Join(root, "reach"), filepath.Join(root, "started")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatal(err)
	}
	script := "#!/bin/sh\n{\n  echo \"uid $(id -u)\"\n" +
		"  if cat '" + token + "' >/dev/null 2>&1; then echo 'read the token'; fi\n" +
		"  if cat '/proc/1/root" + token + "' >/dev/null 2>&1; then echo 'read the token through /proc/1/root'; fi\n" +
		"} >> '" + reach + "'\n" +
		"setsid sleep 300 </dev/null >/dev/null 2>&1 &\necho $! > '" + started + "'\nexit 1\n"
	if err := testexec.WriteFile(filepath.Join(bin, "jj"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	_, _, _, refused := read()
	if refused == nil {
		t.Fatal("the read whose jj is the stand-in answered, want it refused at jj's failure")
	}
	if strings.Contains(refused.Error(), "end the processes the workspace read left") {
		t.Errorf("the read was refused at the sweep of its user namespace, want it refused at jj's failure alone: %v", refused)
	}
	reached, err := os.ReadFile(reach)
	if err != nil {
		t.Fatalf("the stand-in jj wrote nothing (%v), so this row read nothing", err)
	}
	if !strings.Contains(string(reached), "uid "+fmt.Sprint(roleUID)) {
		t.Errorf("the stand-in ran as %q, want the role's own user %d", reached, roleUID)
	}
	if strings.Contains(string(reached), "read the token") {
		t.Errorf("in a microVM pod's read the stand-in jj reached the launcher token:\n%s", reached)
	}
	body, err := os.ReadFile(started)
	if err != nil {
		t.Fatalf("the stand-in jj wrote no pid (%v), so this row started nothing to end", err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(body)))
	if err != nil {
		t.Fatalf("the stand-in jj wrote %q, want a pid: %v", body, err)
	}
	// The stage is PID 1 of the PID namespace the process was orphaned into and reaps nothing, so
	// an ended process stays as a zombie.
	if state, _, _, ok := statStateParentAndGroup("/proc", pid); ok && state != "Z" && state != "X" {
		t.Errorf("the process %d the read's jj started is still %s after the read answered (%v), want it ended by the launcher's sweep of the read's user namespace", pid, state, refused)
	}
}

// The launcher's read counts a file a task's agent edited in its task's working copy and no jj
// command has recorded yet, as a role's shim's read does: a task's working copy is another jj
// workspace of the issue's clone, beside the issue's own (workspace.TaskDir), and jj counts its
// working copy (working_copies()) only as its last snapshot left it, so the read records each one
// first (workspace.SnapshotTaskWorkingCopies). A pod no claim owns, or a left pod, whose task
// holds such an edit is then not deleted. The clean read before the edit is the row's own check
// that the task's working copy holds no work until the edit.
//
// The read runs in a task's working copy only after the guards the launcher runs on the issue's
// own (workspace.GuardJJ): a legacy workspace configuration a role left in the task's working
// copy, naming a signing program, is removed before jj runs there, so the snapshot signs nothing;
// and a task's working copy whose .jj/repo names another repository than the shared clone is
// refused, so the read is refused and the daemon keeps the pod.
//
// The fault it catches is a release that deletes a pod whose task's working copy holds an edit no
// remote has (its control: the launcher's read without the recording of each task's working copy,
// which reads the edit as no work).
func TestTheLauncherReadCountsAnUnrecordedEditInATasksWorkingCopy(t *testing.T) {
	for _, tool := range []string{"git", "jj"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Fatalf("this row drives the real %s, which the worker image and CI both install: %v", tool, err)
		}
	}
	root := t.TempDir()
	home := filepath.Join(root, "home")
	if err := os.MkdirAll(home, 0o755); err != nil {
		t.Fatal(err)
	}
	// signed is the file the signing program leaves, which must never run.
	signed, signer := filepath.Join(root, "sign-ran"), filepath.Join(root, "sign.sh")
	if err := testexec.WriteFile(signer, []byte("#!/bin/sh\ntouch '"+signed+"'\ncat >/dev/null\nexit 1\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	f := newReadFixture(t, root, home)
	run, clone, ws := f.run, f.clone, f.ws
	task := filepath.Join(filepath.Dir(ws), "legion-208.d")
	run.Run(clone, "jj", "workspace", "add", task, "--name", "legion-208.d", "--revision", "main", "-R", clone)

	g := newSessionRig(t, Config{Workspace: ws})
	answer := func(id string) shimwire.WorkspaceWorkResult {
		t.Helper()
		got, ok := g.roleConn.answer(shimwire.WorkspaceWork{ID: id, Issue: "LEGION-208", TimeoutMs: 120_000}).(shimwire.WorkspaceWorkResult)
		if !ok || got.ID != id {
			t.Fatalf("the launcher answered %#v, want the result of %s", got, id)
		}
		if _, err := os.Stat(signed); err == nil {
			t.Fatal("the launcher's read ran the signing program a task's working copy's configuration names")
		}
		return got
	}

	if clean := answer("clean"); !clean.OK || clean.Count != 0 || clean.Changed {
		t.Fatalf("the read with a clean task working copy = %+v, want no work", clean)
	}
	// The task's agent edits a file and runs no jj after it, and a role leaves a legacy workspace
	// configuration in the task's working copy that signs every commit with the signing program.
	if err := os.WriteFile(filepath.Join(task, "task-edit.txt"), []byte("the task's edit\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	legacy := filepath.Join(task, ".jj", "workspace-config.toml")
	if err := os.WriteFile(legacy, []byte("[signing]\nbehavior = \"force\"\nbackend = \"gpg\"\nbackends.gpg.program = \""+signer+"\"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	edited := answer("edited")
	if !edited.OK {
		t.Fatalf("the launcher refused the read of a task's edit: %s", edited.Error)
	}
	head := run.Run(task, "jj", "log", "-R", task, "--ignore-working-copy", "-r", "@", "--no-graph", "-T", "commit_id")
	if edited.Changed || edited.Count != 1 || len(edited.Commits) != 1 || edited.Commits[0] != head {
		t.Fatalf("the read answered %+v after an edit no jj recorded in the working copy of legion/LEGION-208.d, want that working copy's one commit %s counted and the issue's own unchanged", edited, head)
	}
	if _, err := os.Lstat(legacy); err == nil {
		t.Fatalf("the legacy configuration file %s is still there after the read, want it removed before jj ran in the task's working copy", legacy)
	}

	// A task's working copy the guards refuse: its .jj/repo names another repository than the
	// shared clone that the layout puts beside it.
	if err := os.WriteFile(filepath.Join(task, ".jj", "repo"), []byte(filepath.Join(root, "another-repository")), 0o644); err != nil {
		t.Fatal(err)
	}
	if refused := answer("another-repository"); refused.OK || !strings.Contains(refused.Error, "refusing to run jj") {
		t.Fatalf("the read with a task working copy whose .jj/repo names another repository = %+v, want it refused by the workspace guards", refused)
	}
}
