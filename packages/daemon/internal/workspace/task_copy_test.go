package workspace

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/legion/daemon/internal/execfile"
	"github.com/sjawhar/legion/daemon/internal/fixtureenv"
	"github.com/sjawhar/legion/daemon/internal/fixturegit"
	"github.com/sjawhar/legion/daemon/internal/ghrepo"
	"github.com/sjawhar/legion/daemon/internal/procgroup"
	"github.com/sjawhar/legion/daemon/internal/testwait"
	"golang.org/x/sys/unix"
)

// The working copy of a task of an issue's plan is a jj workspace of the clone the issue's own
// working copy is a workspace of, beside it, on the task's branch as origin has it: a first give
// of a slug and a later give of one alike.
func TestATasksWorkingCopyIsAWorkspaceOfTheIssuesClone(t *testing.T) {
	t.Parallel()
	run := newLocalRunner(t)
	req := provisionRequest(t)
	issue, err := Provision(context.Background(), run, req)
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}
	for _, task := range []struct{ branch, dir, file string }{
		{branch: "legion/WIDGETS-42.d", dir: "widgets-42.d", file: "d.txt"},
		{branch: "legion/WIDGETS-42.b.2", dir: "widgets-42.b.2", file: "b.txt"},
	} {
		head := pushRemoteBranch(t, run.remote, task.branch, task.file)
		working, err := ProvisionTask(context.Background(), context.Background(), run, issue.Dir, task.branch, req.Log)
		if err != nil {
			t.Fatalf("ProvisionTask(%s): %v", task.branch, err)
		}
		if want := filepath.Join(filepath.Dir(issue.Dir), task.dir); working.Dir != want {
			t.Errorf("the working copy of %s is at %s, want %s beside the issue's", task.branch, working.Dir, want)
		}
		if working.Clone != issue.Clone || working.Bookmark != task.branch {
			t.Errorf("the working copy of %s is a workspace of %s on %s, want of the issue's clone %s on its branch", task.branch, working.Clone, working.Bookmark, issue.Clone)
		}
		if parent := commitOf(t, working.Dir, "@-"); parent != head {
			t.Errorf("the working copy of %s starts at %s, want origin's head of the branch %s", task.branch, parent, head)
		}
		if _, err := os.Stat(filepath.Join(working.Dir, task.file)); err != nil {
			t.Errorf("the working copy of %s holds no checkout of its branch: %v", task.branch, err)
		}
	}
	listed := runSetup(t, issue.Clone, "jj", "workspace", "list", "--ignore-working-copy", "--color=never", "-R", issue.Clone)
	var names []string
	for _, line := range OutputLines(listed) {
		name, _, _ := strings.Cut(line, ":")
		names = append(names, name)
	}
	for _, want := range []string{"widgets-42", "widgets-42.d", "widgets-42.b.2"} {
		if !slices.Contains(names, want) {
			t.Errorf("the clone's workspaces are %q, want %s among them", names, want)
		}
	}
	if parent, main := commitOf(t, issue.Dir, "@-"), commitOf(t, issue.Clone, "main@origin"); parent != main {
		t.Errorf("the issue's own working copy moved to %s, want it on main's %s", parent, main)
	}
}

// ProvisionTask matches Provision's checkout-marker contract: once `jj sparse reset` succeeds it
// removes `.jj/legion-checkout`, a retry after a stopped checkout that left the marker resets the
// unfinished workspace and re-provisions it cleanly (recording its creation and leaving no partial
// files behind), and a leftover marker on a whole working copy is removed without checking out
// again.
func TestProvisionTaskRemovesItsCheckoutMarkerAndRecoversAnUnfinishedCheckout(t *testing.T) {
	t.Parallel()
	const branch = "legion/WIDGETS-42.d"

	t.Run("removes the marker once its checkout finishes", func(t *testing.T) {
		t.Parallel()
		ctx := context.Background()
		run := newLocalRunner(t)
		req := provisionRequest(t)
		issue, err := Provision(ctx, run, req)
		if err != nil {
			t.Fatalf("Provision: %v", err)
		}
		pushRemoteBranch(t, run.remote, branch, "d.txt")

		working, err := ProvisionTask(ctx, ctx, run, issue.Dir, branch, req.Log)
		if err != nil {
			t.Fatalf("ProvisionTask: %v", err)
		}
		if whole, err := CheckedOut(ctx, run, working); err != nil || !whole {
			t.Fatalf("CheckedOut after ProvisionTask = %t, %v; want true", whole, err)
		}
		if marked, err := HasCheckoutMarker(working.Dir); err != nil || marked {
			t.Errorf("HasCheckoutMarker after ProvisionTask = %t, %v; want false", marked, err)
		}
		if _, ok, err := Created(working.Dir); err != nil || !ok {
			t.Errorf("Created after ProvisionTask = %t, %v; want recorded", ok, err)
		}

		before := len(run.Calls())
		if _, err := ProvisionTask(ctx, ctx, run, issue.Dir, branch, req.Log); err != nil {
			t.Fatalf("second ProvisionTask: %v", err)
		}
		for _, call := range run.Calls()[before:] {
			if commandWith(call.Argv, "jj", "sparse", "reset") {
				t.Errorf("second ProvisionTask ran `jj sparse reset` again on an already checked-out working copy")
			}
		}
	})

	t.Run("resets and finishes an unfinished checkout left marked on retry", func(t *testing.T) {
		t.Parallel()
		ctx := context.Background()
		run := newLocalRunner(t)
		req := provisionRequest(t)
		issue, err := Provision(ctx, run, req)
		if err != nil {
			t.Fatalf("Provision: %v", err)
		}
		pushRemoteBranch(t, run.remote, branch, "d.txt")
		tree := map[string]string{
			"alpha.txt": "alpha content\n",
			"half.txt":  "first half\nsecond half\n",
		}
		pushTreeFiles(t, run.remote, branch, tree)

		partial := t.TempDir()
		if err := os.WriteFile(filepath.Join(partial, "half.txt"), []byte("first half\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		record := filepath.Join(t.TempDir(), "marker.txt")
		realTools := run.tools
		run.tools = cutShortCheckoutTools(t, record, partial)

		_, err = ProvisionTask(ctx, ctx, run, issue.Dir, branch, req.Log)
		run.tools = realTools
		if err == nil {
			t.Fatal("first ProvisionTask succeeded despite cut-short checkout stand-in")
		}
		if got := readCheckoutRecord(t, record); got != "present" {
			t.Fatalf("the cut-short checkout recorded .jj/%s as %q, want present", checkoutMarkerFile, got)
		}
		taskDir, err := TaskDir(issue.Dir, branch)
		if err != nil {
			t.Fatal(err)
		}
		// Remove the creation record too, standing in for a crash between writeCheckoutMarker and
		// RecordCreated: only a full reset and re-creation writes it back.
		if err := os.Remove(filepath.Join(taskDir, ".jj", createdFile)); err != nil {
			t.Fatalf("remove %s to stand in for a crash before RecordCreated: %v", createdFile, err)
		}

		working, err := ProvisionTask(ctx, ctx, run, issue.Dir, branch, req.Log)
		if err != nil {
			t.Fatalf("second ProvisionTask: %v", err)
		}
		if whole, err := CheckedOut(ctx, run, working); err != nil || !whole {
			t.Fatalf("CheckedOut after retry ProvisionTask = %t, %v; want true", whole, err)
		}
		if marked, err := HasCheckoutMarker(working.Dir); err != nil || marked {
			t.Errorf("HasCheckoutMarker after retry ProvisionTask = %t, %v; want false", marked, err)
		}
		if _, ok, err := Created(working.Dir); err != nil || !ok {
			t.Errorf("Created after retry ProvisionTask = %t, %v; want recorded by reset+createWorkspace", ok, err)
		}
		for rel, want := range tree {
			got, err := os.ReadFile(filepath.Join(working.Dir, rel))
			if err != nil || string(got) != want {
				t.Errorf("%s after retry ProvisionTask = %q (%v), want %q", rel, got, err, want)
			}
		}
		if diff := strings.TrimSpace(runSetup(t, working.Dir, "jj", "diff", "--summary", "-R", working.Dir)); diff != "" {
			t.Errorf("jj diff --summary after retry ProvisionTask = %q, want empty", diff)
		}
		if _, err := os.Lstat(removingPath(working.Dir)); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("stale aside directory %s = %v, want ErrNotExist", removingPath(working.Dir), err)
		}
	})

	t.Run("removes a leftover marker on an already checked-out working copy", func(t *testing.T) {
		t.Parallel()
		ctx := context.Background()
		run := newLocalRunner(t)
		req := provisionRequest(t)
		issue, err := Provision(ctx, run, req)
		if err != nil {
			t.Fatalf("Provision: %v", err)
		}
		pushRemoteBranch(t, run.remote, branch, "d.txt")
		working, err := ProvisionTask(ctx, ctx, run, issue.Dir, branch, req.Log)
		if err != nil {
			t.Fatalf("ProvisionTask: %v", err)
		}
		if err := writeCheckoutMarker(working.Dir); err != nil {
			t.Fatalf("plant leftover marker: %v", err)
		}
		before := len(run.Calls())
		if _, err := ProvisionTask(ctx, ctx, run, issue.Dir, branch, req.Log); err != nil {
			t.Fatalf("second ProvisionTask over leftover marker: %v", err)
		}
		if marked, err := HasCheckoutMarker(working.Dir); err != nil || marked {
			t.Errorf("HasCheckoutMarker after second ProvisionTask = %t, %v; want false", marked, err)
		}
		for _, call := range run.Calls()[before:] {
			if commandWith(call.Argv, "jj", "sparse", "reset") {
				t.Errorf("second ProvisionTask ran `jj sparse reset` on an already checked-out working copy")
			}
		}
	})
}

// A task's branch that origin does not have makes no working copy: the branch is on GitHub from
// the task's start, so its absence is refused by name, and no workspace starts at the default
// branch in its place.
func TestATasksBranchThatOriginLacksMakesNoWorkingCopy(t *testing.T) {
	t.Parallel()
	run := newLocalRunner(t)
	req := provisionRequest(t)
	issue, err := Provision(context.Background(), run, req)
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}
	_, err = ProvisionTask(context.Background(), context.Background(), run, issue.Dir, "legion/WIDGETS-42.e", req.Log)
	if err == nil || !strings.Contains(err.Error(), "legion/WIDGETS-42.e") {
		t.Fatalf("ProvisionTask of a branch origin lacks = %v, want a refusal naming the branch", err)
	}
	if _, statErr := os.Stat(filepath.Join(filepath.Dir(issue.Dir), "widgets-42.e")); !errors.Is(statErr, fs.ErrNotExist) {
		t.Errorf("the refused working copy's directory = %v, want none", statErr)
	}
}

// The wait for the clone's lock ends with its caller's context: a provision of a task's working
// copy while another holder keeps the clone's lock (CloneLock) is refused once its context ends,
// naming the lock it waited for and the context's reason, and makes nothing; the holder keeps the
// lock. The answer is waited for with no span of its own (testwait.Receive), so a wait that never
// reads its context fails the row by name at the test binary's deadline.
func TestTheWaitForTheClonesLockEndsWithItsContext(t *testing.T) {
	t.Parallel()
	run := newLocalRunner(t)
	req := provisionRequest(t)
	issue, err := Provision(context.Background(), run, req)
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}
	const branch = "legion/WIDGETS-42.d"
	pushRemoteBranch(t, run.remote, branch, "d.txt")
	holder := CloneLock(issue.Clone)
	holder.Lock()
	t.Cleanup(holder.Unlock)

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	answer := make(chan error, 1)
	go func() {
		_, err := ProvisionTask(ctx, context.Background(), run, issue.Dir, branch, req.Log)
		answer <- err
	}()
	err = testwait.Receive(t, "ProvisionTask's answer once its context ended", answer)
	lock := filepath.Join(issue.Clone, ".git")
	if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "wait for the lock of the shared clone, a flock of "+lock) {
		t.Fatalf("ProvisionTask while another holder keeps the clone's lock = %v, want the wait for the lock of %s refused with its context's deadline", err, lock)
	}
	if _, statErr := os.Stat(filepath.Join(filepath.Dir(issue.Dir), "widgets-42.d")); !errors.Is(statErr, fs.ErrNotExist) {
		t.Errorf("the refused working copy's directory = %v, want none", statErr)
	}
	if other := CloneLock(issue.Clone); other.TryLock() {
		other.Unlock()
		t.Errorf("the clone's lock was free after the refused wait, while its holder keeps it")
	}
}

// lostTask is an issue whose task's working copy was made on its branch, which origin has at head,
// and then lost, as a volume that went loses it: forgotten, its directory gone, the shared clone
// and its bookmark of the branch kept.
type lostTask struct {
	run         *recordingRunner
	req         Request
	issue, head string
	task        Workspace
}

func taskThenLost(t *testing.T, branch string) lostTask {
	t.Helper()
	run := newLocalRunner(t)
	req := provisionRequest(t)
	issue, err := Provision(context.Background(), run, req)
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}
	head := pushRemoteBranch(t, run.remote, branch, "task.txt")
	task, err := ProvisionTask(context.Background(), context.Background(), run, issue.Dir, branch, req.Log)
	if err != nil {
		t.Fatalf("ProvisionTask(%s): %v", branch, err)
	}
	runSetup(t, task.Clone, "jj", "workspace", "forget", filepath.Base(task.Dir), "-R", task.Clone)
	if err := os.RemoveAll(task.Dir); err != nil {
		t.Fatal(err)
	}
	return lostTask{run: run, req: req, issue: issue.Dir, head: head, task: task}
}

// moveTaskBookmark moves the bookmark of l's task in the shared clone onto a new commit on top of
// it, described as description ("" for none), as a move never pushed does, and returns the commit.
func (l lostTask) moveTaskBookmark(t *testing.T, description string) string {
	t.Helper()
	runSetup(t, l.task.Clone, "jj", "new", "--no-edit", jjString(l.task.Bookmark), "-m", description, "--ignore-working-copy")
	runSetup(t, l.task.Clone, "jj", "bookmark", "set", l.task.Bookmark, "-r", jjString(l.task.Bookmark)+"+", "--ignore-working-copy")
	return commitOf(t, l.task.Clone, jjString(l.task.Bookmark))
}

// A task's working copy names no default branch, and GitHub holds its branch and the task's
// commits from the task's start (ProvisionTask). So each refusal of a task's bookmark that names
// ways out names only those that keep that branch, never a start from a default branch nor a
// deletion of the branch on GitHub, which would delete the task's commits and leave a branch
// neither the clone nor origin has: a deletion in the shared clone never pushed is restored or
// cancelled, and a conflict keeps an added commit, also where an issue's working copy would set an
// undescribed move aside and start at its default branch. Each refusal names those ways out by
// their commands and none that drops the branch, and the provision registers nothing.
func TestATasksBookmarkIsRefusedWithTheWaysOutThatKeepItsBranch(t *testing.T) {
	t.Parallel()
	const branch = "legion/WIDGETS-42.d"
	for _, tc := range []struct {
		name string
		// leave puts the bookmark of branch, tracked at l.head in the shared clone, in the row's
		// state.
		leave func(t *testing.T, l lostTask)
		// keeps begins each way out the refusal must print.
		keeps []string
	}{
		{"deleted in the shared clone and never pushed", func(t *testing.T, l lostTask) {
			runSetup(t, l.task.Clone, "jj", "bookmark", "delete", branch, "--ignore-working-copy")
		}, []string{"jj bookmark set", "jj bookmark forget"}},
		{"moved in the shared clone while origin moved", func(t *testing.T, l lostTask) {
			l.moveTaskBookmark(t, "never pushed")
			pushRemoteBranch(t, l.run.remote, branch, "moved.txt")
		}, []string{"jj bookmark set"}},
		{"moved onto an undescribed commit, then deleted on GitHub", func(t *testing.T, l lostTask) {
			l.moveTaskBookmark(t, "")
			runSetup(t, l.req.StateDir, "git", "--git-dir="+l.run.remote, "update-ref", "-d", "refs/heads/"+branch)
		}, []string{"jj bookmark set"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			l := taskThenLost(t, branch)
			tc.leave(t, l)
			before := len(l.run.Calls())
			_, err := ProvisionTask(context.Background(), context.Background(), l.run, l.issue, branch, l.req.Log)
			if err == nil || !strings.HasPrefix(err.Error(), "Bookmark "+branch+" ") {
				t.Fatalf("ProvisionTask of the task's bookmark %s = %v, want a refusal of bookmark %s", tc.name, err, branch)
			}
			refusal := err.Error()
			for _, prefix := range tc.keeps {
				codeSpan(t, refusal, prefix)
			}
			for _, drops := range []string{"`jj bookmark delete", "`" + githubDelete, "Start from"} {
				if strings.Contains(refusal, drops) {
					t.Errorf("the refusal names %q, a way out that drops the task's branch:\n%s", drops, refusal)
				}
			}
			nothingProvisioned(t, l.run, before, l.task, "the refusal", "jj", "bookmark", "track")
		})
	}
}

// The way out of a task's conflicted bookmark that keeps its one added commit keeps that commit,
// not a ref named with its id: jj reads a bare word as a tag or a bookmark before it reads it as a
// commit id. Here the task's bookmark was moved onto an undescribed commit and then deleted on
// GitHub, and a bookmark or a tag named with the added commit's id stands on a commit on top of
// it, where jj would move the branch without a word. The refusal's `jj bookmark set`, run through
// sh as printed, sets the task's branch on the added commit.
func TestATasksKeepWayOutKeepsTheAddedCommitNotARefNamedWithIt(t *testing.T) {
	t.Parallel()
	const branch = "legion/WIDGETS-42.d"
	for _, ref := range []string{"bookmark", "tag"} {
		t.Run(ref, func(t *testing.T) {
			t.Parallel()
			l := taskThenLost(t, branch)
			added := l.moveTaskBookmark(t, "")
			runSetup(t, l.req.StateDir, "git", "--git-dir="+l.run.remote, "update-ref", "-d", "refs/heads/"+branch)
			runSetup(t, l.task.Clone, "jj", "new", "--no-edit", added, "-m", "on top of the added commit", "--ignore-working-copy")
			above := commitOf(t, l.task.Clone, "children("+added+")")
			runSetup(t, l.task.Clone, "jj", ref, "set", added, "-r", above, "--ignore-working-copy", "-R", l.task.Clone)
			if got := commitOf(t, l.task.Clone, added); got != above {
				t.Fatalf("a bare %s reads as %q, want the %s's commit %s", added, got, ref, above)
			}

			_, err := ProvisionTask(context.Background(), context.Background(), l.run, l.issue, branch, l.req.Log)
			if err == nil {
				t.Fatalf("ProvisionTask of the task's conflicted bookmark provisioned, want a refusal")
			}
			command := codeSpan(t, err.Error(), "jj bookmark set")
			runSetup(t, l.task.Clone, "sh", "-c", command)
			if at := commitOf(t, l.task.Clone, `bookmarks(exact:"`+branch+`")`); at != added {
				t.Errorf("after `%s` the task's branch is at %q, want its added commit %s, not the %s's commit %s", command, at, added, ref, above)
			}
		})
	}
}

// The directory of a task's working copy is the issue's own for the issue's branch, and the
// directory beside it named for the branch otherwise; a branch of no task of that issue has none.
func TestTaskDirIsBesideTheIssuesWorkspace(t *testing.T) {
	t.Parallel()
	issue, err := Location(filepath.Join(t.TempDir(), "state"), ghrepo.MustParse("acme/widgets"), "WIDGETS-42")
	if err != nil {
		t.Fatal(err)
	}
	beside := filepath.Dir(issue.Dir)
	for branch, want := range map[string]string{
		"":                       issue.Dir,
		"legion/WIDGETS-42":      issue.Dir,
		"legion/WIDGETS-42.d":    filepath.Join(beside, "widgets-42.d"),
		"legion/WIDGETS-42.b.2":  filepath.Join(beside, "widgets-42.b.2"),
		"legion/WIDGETS-42.t-0a": filepath.Join(beside, "widgets-42.t-0a"),
	} {
		got, err := TaskDir(issue.Dir, branch)
		if err != nil || got != want {
			t.Errorf("TaskDir(%q) = %q, %v; want %q", branch, got, err, want)
		}
	}
	for _, branch := range []string{
		"main",
		"legion/WIDGETS-43.d",
		"legion/WIDGETS-42.d/../x",
		"legion/WIDGETS-42.D",
		"legion/WIDGETS-42.removing",
	} {
		if got, err := TaskDir(issue.Dir, branch); err == nil {
			t.Errorf("TaskDir(%q) = %q, want a refusal", branch, got)
		}
	}
	if got, err := TaskDir(filepath.Join(t.TempDir(), "elsewhere"), "legion/WIDGETS-42.d"); err == nil {
		t.Errorf("TaskDir of a directory that is no issue's working copy = %q, want a refusal", got)
	}
	for branch, want := range map[string]string{"legion/WIDGETS-42": "WIDGETS-42", "legion/WIDGETS-42.d": "WIDGETS-42.d", "legion/WIDGETS-42.b.2": "WIDGETS-42.b.2"} {
		if got, err := workspaceName(branch); err != nil || got != want {
			t.Errorf("workspaceName(%q) = %q, %v; want %q", branch, got, err, want)
		}
	}
	for _, branch := range []string{"", "main", "legion/WIDGETS-42.d/../x"} {
		if got, err := workspaceName(branch); err == nil {
			t.Errorf("workspaceName(%q) = %q, want a refusal", branch, got)
		}
	}
}

// The variables TestHelperProvision reads: its role, the name it logs under, and what it works on,
// and whether its checkout holds the working copy's lock until the release. Each begins
// LEGION_TEST_, which the package's TestMain leaves to a child (fixtureenv.Guard).
const (
	helperRoleEnv         = "LEGION_TEST_TASK_COPY_ROLE"
	helperWhoEnv          = "LEGION_TEST_TASK_COPY_WHO"
	helperHomeEnv         = "LEGION_TEST_TASK_COPY_HOME"
	helperLogEnv          = "LEGION_TEST_TASK_COPY_LOG"
	helperReleaseEnv      = "LEGION_TEST_TASK_COPY_RELEASE"
	helperIssueEnv        = "LEGION_TEST_TASK_COPY_ISSUE"
	helperBranchEnv       = "LEGION_TEST_TASK_COPY_BRANCH"
	helperHoldCheckoutEnv = "LEGION_TEST_TASK_COPY_HOLD_CHECKOUT"
)

// helperRun is what the processes of one row share: the log each of them, each git and jj wrapper
// of theirs and the test write their lines to, the file whose presence lets a holder go, and the
// issue's working copy they work beside.
type helperRun struct{ log, release, issue string }

// newHelperRun is a helperRun in a scratch directory of t's own, for the issue whose working copy is
// issue. A failure on the way still writes the release, so no holder outlives the row.
func newHelperRun(t *testing.T, issue string) helperRun {
	t.Helper()
	scratch := t.TempDir()
	h := helperRun{log: filepath.Join(scratch, "log"), release: filepath.Join(scratch, "release"), issue: issue}
	t.Cleanup(func() { _ = os.WriteFile(h.release, nil, 0o600) })
	return h
}

// start starts TestHelperProvision as a child process in role, logging as who, on branch, with env
// added to its environment.
func (h helperRun) start(t *testing.T, role, who, branch string, env ...string) *exec.Cmd {
	t.Helper()
	command := exec.Command(os.Args[0], "-test.run=^TestHelperProvision$", "-test.count=1")
	command.Env = append(os.Environ(), helperRoleEnv+"="+role, helperWhoEnv+"="+who, helperHomeEnv+"="+os.Getenv("HOME"), helperLogEnv+"="+h.log,
		helperReleaseEnv+"="+h.release, helperIssueEnv+"="+h.issue, helperBranchEnv+"="+branch)
	command.Env = append(command.Env, env...)
	command.Stdout, command.Stderr = os.Stdout, os.Stderr
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	return command
}

// lines is what the row's log holds so far, a line for each line written.
func (h helperRun) lines(t *testing.T) []string {
	t.Helper()
	written, err := os.ReadFile(h.log)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
	return OutputLines(string(written))
}

// letGo writes the release, on which every holder of the row lets its lock go.
func (h helperRun) letGo(t *testing.T) {
	t.Helper()
	if err := os.WriteFile(h.release, nil, 0o600); err != nil {
		t.Fatal(err)
	}
}

// Two processes that add a working copy to one clone take turns: a process that holds the clone's
// lock (CloneLock), as a pane's shim or the daemon does for the length of what it adds, keeps a
// second process's ProvisionTask of the same clone from running git or jj until it lets go. The
// line ProvisionTask logs before it waits shows only that the second found the lock held: its wait
// (CloneLocker.LockContext) tries the lock again at each tick and so never waits in the kernel. So
// the second runs git and jj through wrappers that log each run, and the row reads the turns from
// that log. A second that runs git or jj while the first holds the lock fails the row; the first
// holds it for 2 s after the second logs its wait, so a second that skips the lock but runs nothing
// for 2 s is not caught, and a second that waits is never failed. Once both have ended, the row
// holds the lines they logged to the order of the turns, the second's first run of git or jj to a
// place after the first let go, and the second's working copy to being there.
func TestTwoProvisionsOfOneCloneTakeTurns(t *testing.T) {
	t.Parallel()
	run := newLocalRunner(t)
	req := provisionRequest(t)
	issue, err := Provision(context.Background(), run, req)
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}
	pushRemoteBranch(t, run.remote, "legion/WIDGETS-42.d", "d.txt")
	h := newHelperRun(t, issue.Dir)
	first := h.start(t, "hold", "first", "legion/WIDGETS-42.d")
	waitForLog(t, h.log, "the first holding the lock", func(lines []string) bool { return slices.Contains(lines, "first holds") })
	second := h.start(t, "provision", "second", "legion/WIDGETS-42.d")
	// Either the second is seen waiting for the lock, or it went on without one: the line it writes
	// once it has ended, its working copy there or not, ends the wait too, and the order below
	// fails.
	waitForLog(t, h.log, "the second waiting for the lock or ended", func(lines []string) bool {
		return slices.Contains(lines, "second waits") || ended(lines, "second")
	})
	// The line the second logs is written before its wait, so it shows the second found the lock
	// held, not that it waits. The second runs git and jj through wrappers that log each run, and it
	// runs neither before it holds the lock: a run of either while the first still holds the lock is
	// a second that went on without waiting. It is watched for a while before the first lets go.
	for until := time.Now().Add(2 * time.Second); time.Now().Before(until); time.Sleep(20 * time.Millisecond) {
		if lines := h.lines(t); slices.ContainsFunc(lines, isToolRun) {
			t.Errorf("the second ran git or jj while the first held the clone's lock: %q", lines)
			break
		}
	}
	h.letGo(t)
	if err := first.Wait(); err != nil {
		t.Errorf("the process that held the lock: %v", err)
	}
	if err := second.Wait(); err != nil {
		t.Errorf("the process that provisioned: %v", err)
	}
	lines := h.lines(t)
	if got, want := slices.DeleteFunc(slices.Clone(lines), isToolRun), []string{"first holds", "second asks", "second waits", "first lets go", "second added"}; !slices.Equal(got, want) {
		t.Errorf("the two processes logged %q, want %q: the second added its working copy while the first held the clone's lock", got, want)
	}
	if ran, let := slices.IndexFunc(lines, isToolRun), slices.Index(lines, "first lets go"); ran < 0 || ran < let {
		t.Errorf("the second's first run of git or jj is line %d of %q, want one after the first let go (line %d)", ran, lines, let)
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(issue.Dir), "widgets-42.d")); err != nil {
		t.Errorf("the second's working copy: %v", err)
	}
}

// While a first provision of a task's working copy runs its checkout, a second provision of the
// same working copy waits on the working copy's own lock (lockTaskCopy), running no git and no jj,
// and a provision of another task's working copy of the same clone runs to its end. The first's
// checkout holds jj's lock of the working copy as a long checkout does: its jj wrapper, at `jj
// sparse reset`, takes that lock as jj 0.46 takes it (TestHelperProvision's "hold-working-copy"),
// keeps it until the test's release, and only then runs jj. The row proves that premise: while the
// first holds, the test's `jj status` in the working copy, which takes that lock to snapshot it,
// has not ended within its bound (requireJJWaits). Each provision runs git and jj through wrappers
// that log each run, and the row reads the turns from that log, as
// TestTwoProvisionsOfOneCloneTakeTurns reads them.
//
// A second that runs git or jj before the first lets go fails the row, both one that runs
// update-stale before it takes the working copy's lock and one that takes that lock while the
// first's checkout runs: the second is watched for 2 s before the other provision starts, and the
// order of the whole log is read once all three have ended. A second that waits for the working
// copy's lock with the clone's lock held fails it too, since the other provision then waits for the
// clone's lock and has not ended a minute after it began; so does a second whose update-stale waits
// for jj's lock of the working copy, holding jj's git import and export lock of the clone, which
// the other provision's workspace add then waits for.
func TestASecondProvisionOfATasksWorkingCopyWaitsOutTheFirstsCheckoutAndHoldsUpNoOther(t *testing.T) {
	t.Parallel()
	run := newLocalRunner(t)
	req := provisionRequest(t)
	issue, err := Provision(context.Background(), run, req)
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}
	const branch, otherBranch = "legion/WIDGETS-42.d", "legion/WIDGETS-42.e"
	pushRemoteBranch(t, run.remote, branch, "d.txt")
	pushRemoteBranch(t, run.remote, otherBranch, "e.txt")
	dir, err := TaskDir(issue.Dir, branch)
	if err != nil {
		t.Fatal(err)
	}
	h := newHelperRun(t, issue.Dir)
	first := h.start(t, "provision", "first", branch, helperHoldCheckoutEnv+"=1")
	waitForLog(t, h.log, "the first's checkout holding the working copy's lock, or the first ended", func(lines []string) bool {
		return slices.Contains(lines, "first holds") || ended(lines, "first")
	})
	requireJJWaits(t, h, dir)
	second := h.start(t, "provision", "second", branch)
	waitForLog(t, h.log, "the second waiting for the working copy's lock, running git or jj, or ended", func(lines []string) bool {
		return slices.Contains(lines, "second waits for the working copy") || slices.ContainsFunc(lines, runBy("second")) || ended(lines, "second")
	})
	for until := time.Now().Add(2 * time.Second); time.Now().Before(until); time.Sleep(20 * time.Millisecond) {
		if lines := h.lines(t); slices.ContainsFunc(lines, runBy("second")) {
			t.Errorf("the second ran git or jj while the first's checkout held the working copy's lock: %q", lines)
			break
		}
	}
	other := h.start(t, "provision", "other", otherBranch)
	if !testwait.Holds(time.Minute, testwait.Poll, func() bool { return ended(h.lines(t), "other") }) {
		t.Errorf("the provision of %s had not ended a minute after it began, while the first's checkout held the working copy of %s: %q", otherBranch, branch, h.lines(t))
	}
	h.letGo(t)
	for _, process := range []struct {
		name    string
		command *exec.Cmd
	}{{"first", first}, {"second", second}, {"other", other}} {
		if err := process.command.Wait(); err != nil {
			t.Errorf("the %s provision: %v", process.name, err)
		}
	}
	lines := h.lines(t)
	// The first writes its end once it has let go of the working copy's lock, so that line can come
	// after the second's first run; it is held only to come after the first let go.
	got := slices.DeleteFunc(slices.Clone(lines), func(line string) bool { return isToolRun(line) || line == "first added" })
	want := []string{"first asks", "first holds", jjStatusWaits, "second asks", "second waits for the working copy", "other asks", "other added", "first lets go", "second added"}
	if !slices.Equal(got, want) {
		t.Errorf("the three provisions and the test logged %q, want %q: the other ends while the first's checkout holds, and the second after it", got, want)
	}
	if added, let := slices.Index(lines, "first added"), slices.Index(lines, "first lets go"); added < let {
		t.Errorf("the first's end is line %d of %q, want one after it let go (line %d)", added, lines, let)
	}
	if ran, let := slices.IndexFunc(lines, runBy("second")), slices.Index(lines, "first lets go"); ran < 0 || ran < let {
		t.Errorf("the second's first run of git or jj is line %d of %q, want one after the first let go (line %d)", ran, lines, let)
	}
	for _, file := range []string{filepath.Join(dir, "d.txt"), filepath.Join(filepath.Dir(dir), "widgets-42.e", "e.txt")} {
		if _, err := os.Stat(file); err != nil {
			t.Errorf("a provisioned working copy holds no checkout of its branch: %v", err)
		}
	}
}

// A provision whose update-stale waits for jj's lock of the working copy holds no clone's lock while
// it waits. A jj command of the task's own role can hold that lock, and a provision runs
// update-stale under the working copy's own lock (lockTaskCopy) alone, before it takes the clone's
// (CloneLock). The first process holds jj's lock of the working copy, as jj 0.46 takes it
// (TestHelperProvision's "hold-working-copy"), standing in for that command, and the row proves
// that premise: while the first holds, the test's `jj status` in the working copy has not ended
// within its bound (requireJJWaits). A second process's ProvisionTask of the working copy, which is
// there and checked out, then runs `jj workspace update-stale`, which waits. The second's jj
// wrapper logs each run before jj starts, so once that line is in the log the test asks for the
// clone's lock, and must get it within 5 s, while the first still holds; the first then lets go,
// and the second ends after it, with the working copy whole.
//
// A provision that runs update-stale under the clone's lock fails the row: the test's wait for the
// lock ends at its 5 s, since the first lets go only after it. So does one that runs no
// update-stale, since the second's end, or testwait's bound, then ends the wait for it.
func TestAProvisionHoldsNoClonesLockWhileItsUpdateStaleWaitsForTheWorkingCopy(t *testing.T) {
	t.Parallel()
	run := newLocalRunner(t)
	req := provisionRequest(t)
	issue, err := Provision(context.Background(), run, req)
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}
	const branch = "legion/WIDGETS-42.d"
	pushRemoteBranch(t, run.remote, branch, "d.txt")
	task, err := ProvisionTask(context.Background(), context.Background(), run, issue.Dir, branch, req.Log)
	if err != nil {
		t.Fatalf("ProvisionTask(%s): %v", branch, err)
	}
	h := newHelperRun(t, issue.Dir)
	first := h.start(t, "hold-working-copy", "first", branch)
	waitForLog(t, h.log, "the first holding the working copy's lock", func(lines []string) bool { return slices.Contains(lines, "first holds") })
	requireJJWaits(t, h, task.Dir)
	second := h.start(t, "provision", "second", branch)
	// Either the second runs update-stale, or it ended without: the line it writes once it has
	// ended ends the wait too, and the order below fails.
	waitForLog(t, h.log, "the second running jj workspace update-stale or ended", func(lines []string) bool {
		return slices.ContainsFunc(lines, isUpdateStale) || ended(lines, "second")
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	clone := CloneLock(task.Clone)
	if err := clone.LockContext(ctx); err != nil {
		t.Errorf("the clone's lock while the second's update-stale waits for the working copy's lock: %v, want it free", err)
	} else {
		appendLine(t, h.log, "the test holds the clone's lock")
		clone.Unlock()
	}
	h.letGo(t)
	if err := first.Wait(); err != nil {
		t.Errorf("the process that held the working copy's lock: %v", err)
	}
	if err := second.Wait(); err != nil {
		t.Errorf("the process that provisioned: %v", err)
	}
	lines := h.lines(t)
	if got, want := slices.DeleteFunc(slices.Clone(lines), isToolRun), []string{"first holds", jjStatusWaits, "second asks", "the test holds the clone's lock", "first lets go", "second added"}; !slices.Equal(got, want) {
		t.Errorf("the two processes and the test logged %q, want %q: the test takes the clone's lock while the first holds the working copy's, and the second ends after the first lets go", got, want)
	}
	if stale, held := slices.IndexFunc(lines, isUpdateStale), slices.Index(lines, "the test holds the clone's lock"); stale < 0 || held < stale {
		t.Errorf("the second's update-stale is line %d of %q, want one before the test held the clone's lock (line %d)", stale, lines, held)
	}
	if _, err := os.Stat(filepath.Join(task.Dir, "d.txt")); err != nil {
		t.Errorf("the working copy after the second's provision holds no checkout of its branch: %v", err)
	}
	if whole, err := CheckedOut(context.Background(), run, task); err != nil || !whole {
		t.Errorf("CheckedOut of the working copy after the second's provision = %t, %v, want true", whole, err)
	}
}

// The wait for the lock of a task's working copy ends with its caller's context: a provision of the
// working copy while another holder keeps that lock (lockTaskCopy) is refused once its context
// ends, naming the working copy, the lock's file and the context's reason; it runs no git and no
// jj, which the runner records, and makes nothing. It holds no other lock after: the clone's lock is
// free, and a provision of another task's working copy of the clone then runs to its end, while the
// holder keeps the lock of the first. The answer is waited for with no span of its own
// (testwait.Receive), so a wait that never reads its context fails the row by name at the test
// binary's deadline.
func TestTheWaitForATasksWorkingCopysLockEndsWithItsContext(t *testing.T) {
	t.Parallel()
	run := newLocalRunner(t)
	req := provisionRequest(t)
	issue, err := Provision(context.Background(), run, req)
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}
	const branch, otherBranch = "legion/WIDGETS-42.d", "legion/WIDGETS-42.e"
	pushRemoteBranch(t, run.remote, branch, "d.txt")
	pushRemoteBranch(t, run.remote, otherBranch, "e.txt")
	dir, err := TaskDir(issue.Dir, branch)
	if err != nil {
		t.Fatal(err)
	}
	letGo, err := lockTaskCopy(context.Background(), dir, req.Log)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(letGo)
	before := len(run.Calls())

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	answer := make(chan error, 1)
	go func() {
		_, err := ProvisionTask(ctx, context.Background(), run, issue.Dir, branch, req.Log)
		answer <- err
	}()
	err = testwait.Receive(t, "ProvisionTask's answer once its context ended", answer)
	lock := dir + taskCopyLockSuffix
	if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "wait for the lock of the working copy "+dir+", a flock of "+lock) {
		t.Fatalf("ProvisionTask while another holder keeps the lock of its working copy = %v, want the wait for the lock of %s refused with its context's deadline", err, lock)
	}
	if ran := run.Calls()[before:]; len(ran) > 0 {
		t.Errorf("the refused provision ran %d commands, the first %q, want none", len(ran), ran[0].Argv)
	}
	if _, statErr := os.Stat(dir); !errors.Is(statErr, fs.ErrNotExist) {
		t.Errorf("the refused working copy's directory = %v, want none", statErr)
	}
	if clone := CloneLock(issue.Clone); clone.TryLock() {
		clone.Unlock()
	} else {
		t.Fatalf("the clone's lock was held after the refused wait, want it free")
	}
	spent, spend := context.WithCancel(context.Background())
	spend()
	if again, err := lockTaskCopy(spent, dir, req.Log); err == nil {
		again()
		t.Errorf("the lock of the working copy %s was free after the refused wait, while its holder keeps it", dir)
	}
	if _, err := ProvisionTask(testwait.Context(t), context.Background(), run, issue.Dir, otherBranch, req.Log); err != nil {
		t.Errorf("ProvisionTask(%s) after the refused wait: %v", otherBranch, err)
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(dir), "widgets-42.e", "e.txt")); err != nil {
		t.Errorf("the working copy of %s holds no checkout of its branch: %v", otherBranch, err)
	}
}

// A stale working copy of a task whose git worktree entry a prune deleted stays on the commit that
// holds the task's change. The change is in the working copy's own commit, which another workspace
// of the clone rebased onto main, and the entry went, as a bare `git worktree prune` from a process
// that could not see the working copy deletes it. The next provision brings the working copy up to
// date (update-stale) before it restores the entry (restoreGitWorktree), as Provision does, and the
// restore writes git's HEAD where jj last left it for that working copy, the task's branch, which
// jj's view records, so the next jj command run there, with the pinned jj, reads no checkout made in
// git: @ is then still the rebased commit, the task's change in it, on main. A restore that writes
// HEAD at main, @'s first parent after the rebase, has that next command read a checkout made in
// git, which leaves @ a new commit over main, the task's change in it, and the rebased commit beside
// it: the row fails. The row of the issue's own working copy is
// TestAStaleIssuesWorkingCopyWhoseGitWorktreeEntryWasPrunedStaysOnItsRewrittenCommit.
func TestAStaleTasksWorkingCopyWhoseGitWorktreeEntryWasPrunedStaysOnItsRewrittenCommit(t *testing.T) {
	t.Parallel()
	run := newLocalRunner(t)
	req := provisionRequest(t)
	issue, err := Provision(context.Background(), run, req)
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}
	const branch = "legion/WIDGETS-42.d"
	pushRemoteBranch(t, run.remote, branch, "d.txt")
	task, err := ProvisionTask(context.Background(), context.Background(), run, issue.Dir, branch, req.Log)
	if err != nil {
		t.Fatalf("ProvisionTask(%s): %v", branch, err)
	}
	pruned := rewriteAndPrune(t, task.Dir, issue.Dir)
	if _, err := ProvisionTask(context.Background(), context.Background(), run, issue.Dir, branch, req.Log); err != nil {
		t.Fatalf("ProvisionTask of the stale working copy whose git worktree entry went: %v", err)
	}
	pruned.requireOnItsRewrittenCommit(t)
}

// The issue's own working copy, in the case of the task's row above: its change, made on the
// task's branch, rebased onto main from another workspace of the clone, its git worktree entry
// pruned, it stays on the rebased commit through the next Provision and one more jj command run
// there with the pinned jj. A restore that writes HEAD at @'s first parent after the rebase fails
// it the same way.
func TestAStaleIssuesWorkingCopyWhoseGitWorktreeEntryWasPrunedStaysOnItsRewrittenCommit(t *testing.T) {
	t.Parallel()
	run := newLocalRunner(t)
	req := provisionRequest(t)
	issue, err := Provision(context.Background(), run, req)
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}
	const branch = "legion/WIDGETS-42.d"
	head := pushRemoteBranch(t, run.remote, branch, "d.txt")
	other, err := ProvisionTask(context.Background(), context.Background(), run, issue.Dir, branch, req.Log)
	if err != nil {
		t.Fatalf("ProvisionTask(%s): %v", branch, err)
	}
	runSetup(t, issue.Dir, "jj", "new", head)
	pruned := rewriteAndPrune(t, issue.Dir, other.Dir)
	if _, err := Provision(context.Background(), run, req); err != nil {
		t.Fatalf("Provision of the stale working copy whose git worktree entry went: %v", err)
	}
	pruned.requireOnItsRewrittenCommit(t)
}

// prunedWorkingCopy is a working copy whose own commit another workspace rebased onto main and
// whose git worktree entry then went (rewriteAndPrune): the rebased commit, main's, and git's HEAD
// there before the prune, where jj left it and which jj's view records.
type prunedWorkingCopy struct {
	dir, rewritten, base, head string
}

// rewriteAndPrune writes a change in dir's working copy, describes it, rebases it onto main from
// the workspace at from, and deletes dir's git worktree entry, as a bare `git worktree prune` from
// a process that could not see dir deletes it.
func rewriteAndPrune(t *testing.T, dir, from string) prunedWorkingCopy {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, "change.txt"), []byte("the working copy's change\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runSetup(t, dir, "jj", "describe", "-m", "the working copy's change")
	change := strings.TrimSpace(runSetup(t, dir, "jj", "log", "-r", "@", "--no-graph", "-T", "change_id", "--ignore-working-copy"))
	runSetup(t, from, "jj", "rebase", "-r", change, "-d", "main@origin")
	pruned := prunedWorkingCopy{dir: dir, rewritten: commitOf(t, from, change), base: commitOf(t, from, "main@origin"),
		head: strings.TrimSpace(runSetup(t, dir, "git", "rev-parse", "HEAD"))}
	if pruned.head == pruned.base {
		t.Fatalf("git HEAD in %s is main@origin %s before the prune, want the parent the rebase moved the change off: the row's own premise", dir, pruned.base)
	}
	if err := os.RemoveAll(gitWorktreeAdmin(t, dir)); err != nil {
		t.Fatal(err)
	}
	return pruned
}

// requireOnItsRewrittenCommit runs one more jj command in the provisioned working copy, with the
// pinned jj, and fails unless @ is still the rebased commit, the change alone in it, on main, and
// git's HEAD is where jj left it before the prune: jj moves it to main at the first command that
// moves @'s parent.
func (p prunedWorkingCopy) requireOnItsRewrittenCommit(t *testing.T) {
	t.Helper()
	runSetup(t, p.dir, fixturegit.PinnedJJ(t), "status")
	if at := commitOf(t, p.dir, "@"); at != p.rewritten {
		t.Errorf("the working copy's @ is %s after one more jj command, want the rebased commit of its change %s", at, p.rewritten)
	}
	if parent := commitOf(t, p.dir, "@-"); parent != p.base {
		t.Errorf("the working copy's @- is %s, want main@origin %s, where its change was rebased", parent, p.base)
	}
	if diff := strings.TrimSpace(runSetup(t, p.dir, "jj", "diff", "-r", "@", "--summary", "--ignore-working-copy")); diff != "A change.txt" {
		t.Errorf("the working copy's @ changes %q, want its change alone, A change.txt", diff)
	}
	if git := strings.TrimSpace(runSetup(t, p.dir, "git", "rev-parse", "HEAD")); git != p.head {
		t.Errorf("git HEAD in the restored working copy = %s, want %s, where jj left it and its view records it", git, p.head)
	}
}

// TestHelperProvision is the child process of the rows above that start processes: "hold" takes the
// clone's lock, and "hold-working-copy" the lock jj takes of the task's working copy, and each keeps
// it until the release file is there; "provision" adds the task's working copy, or brings the one
// there up to date, with ProvisionTask, through a git and a jj that log each run with its
// arguments, each line under the name helperWhoEnv gives. With helperHoldCheckoutEnv set, its jj
// first runs this binary as "hold-working-copy" at `jj sparse reset`, so the checkout holds the
// working copy's lock until the release, as a long checkout holds it. Run any other way, it does
// nothing.
func TestHelperProvision(t *testing.T) {
	// Not parallel: as a child of a test of two processes it sets that child's home and jj identity with t.Setenv.
	role := os.Getenv(helperRoleEnv)
	if role == "" {
		t.Skip("the child process of the rows of task_copy_test.go that start processes")
	}
	for _, entry := range fixtureenv.Home(os.Getenv(helperHomeEnv)) {
		key, value, _ := strings.Cut(entry, "=")
		t.Setenv(key, value)
	}
	t.Setenv("JJ_USER", "Legion test")
	t.Setenv("JJ_EMAIL", "legion-test@example.invalid")
	log := os.Getenv(helperLogEnv)
	issue, branch := os.Getenv(helperIssueEnv), os.Getenv(helperBranchEnv)
	clone, err := locationOf(issue)
	if err != nil {
		t.Fatal(err)
	}
	switch role {
	case "hold":
		lock := CloneLock(clone.Clone)
		lock.Lock()
		holdUntilReleased(t, log, lock.Unlock)
	case "hold-working-copy":
		// jj 0.46 takes a working copy's lock as an exclusive flock of this file, which it creates
		// and removes when it lets go: in a scratch repository, `jj workspace update-stale`, `jj
		// sparse reset` and `jj status` each waited on a flock of it held from outside jj, and a jj
		// command run with --ignore-working-copy did not.
		dir, err := TaskDir(issue, branch)
		if err != nil {
			t.Fatal(err)
		}
		file, err := os.OpenFile(filepath.Join(dir, ".jj", "working_copy", "working_copy.lock"), os.O_RDWR|os.O_CREATE, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		if err := unix.Flock(int(file.Fd()), unix.LOCK_EX); err != nil {
			t.Fatal(err)
		}
		holdUntilReleased(t, log, func() { _ = file.Close() })
	case "provision":
		who := os.Getenv(helperWhoEnv)
		appendLine(t, log, who+" asks")
		logged := func(line string) {
			t.Log(line)
			switch {
			case strings.Contains(line, "waits for the lock of its working copy"):
				appendLine(t, log, who+" waits for the working copy")
			case strings.HasSuffix(line, "waits for its lock"):
				appendLine(t, log, who+" waits")
			}
		}
		tools := testTools(t)
		for name, path := range tools {
			wrapper := filepath.Join(t.TempDir(), name)
			script := "#!/bin/sh\nprintf '" + who + " runs %s %s\\n' '" + name + "' \"$*\" >> '" + log + "'\n"
			if name == "jj" && os.Getenv(helperHoldCheckoutEnv) != "" {
				script += "case \" $* \" in *' sparse reset '*) " + helperRoleEnv + "=hold-working-copy '" + os.Args[0] + "' -test.run='^TestHelperProvision$' -test.count=1 >&2 || exit 1 ;; esac\n"
			}
			script += "exec '" + path + "' \"$@\"\n"
			if err := execfile.Write(wrapper, []byte(script), 0o700); err != nil {
				t.Fatal(err)
			}
			tools[name] = wrapper
		}
		if _, err := ProvisionTask(context.Background(), context.Background(), NewRunner(procgroup.NoReaper, testTimeout, tools), issue, branch, logged); err != nil {
			appendLine(t, log, who+" failed: "+err.Error())
			t.Fatalf("ProvisionTask: %v", err)
		}
		appendLine(t, log, who+" added")
	default:
		t.Fatalf("no helper role %q", role)
	}
}

// holdUntilReleased logs that the first holds its lock, keeps it until the release file is there,
// then logs that it lets go and lets the lock go with letGo.
func holdUntilReleased(t *testing.T, log string, letGo func()) {
	t.Helper()
	appendLine(t, log, "first holds")
	deadline := time.Now().Add(5 * time.Minute)
	for {
		if _, err := os.Stat(os.Getenv(helperReleaseEnv)); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("no release came")
		}
		time.Sleep(10 * time.Millisecond)
	}
	appendLine(t, log, "first lets go")
	letGo()
}

// isToolRun says whether line is one a provision's git or jj wrapper logged at a run of it: the
// provision's name, then "runs ", the tool's name and its arguments.
func isToolRun(line string) bool {
	who, _, ran := strings.Cut(line, " runs ")
	return ran && !strings.Contains(who, " ")
}

// runBy is isToolRun of the provision named who alone.
func runBy(who string) func(line string) bool {
	return func(line string) bool { return strings.HasPrefix(line, who+" runs ") }
}

// isUpdateStale says whether line is the second's jj wrapper's log of a run of `jj workspace
// update-stale`.
func isUpdateStale(line string) bool {
	return strings.HasPrefix(line, "second runs jj ") && strings.Contains(line, " workspace update-stale ")
}

// ended says whether lines hold the end the provision named who logged, its working copy added or
// its failure.
func ended(lines []string, who string) bool {
	return slices.ContainsFunc(lines, func(line string) bool {
		return line == who+" added" || strings.HasPrefix(line, who+" failed")
	})
}

// jjStatusBound is how long requireJJWaits gives `jj status` in a working copy whose lock a process
// holds: such a status of the rows' small working copy, with no lock held, ends in well under a
// second, and one that waits for the lock never ends.
const jjStatusBound = 3 * time.Second

// jjStatusWaits is the line requireJJWaits logs once its `jj status` was still running at its bound.
const jjStatusWaits = "jj status waits for the working copy's lock"

// requireJJWaits runs `jj status` in dir, a working copy whose lock, as jj takes it, a process of the
// row holds, and fails the row unless the status is still running jjStatusBound after it began: jj
// takes that lock to snapshot the working copy, so a status that ends shows that the lock held is
// not the lock jj takes, and the row's premise does not hold. The status is then killed, which lets
// go of jj's git import and export lock, which it holds while it waits. It logs jjStatusWaits, or
// that the status ended.
func requireJJWaits(t *testing.T, h helperRun, dir string) {
	t.Helper()
	jj, err := exec.LookPath("jj")
	if err != nil {
		t.Fatalf("the row drives a real jj: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), jjStatusBound)
	defer cancel()
	status := exec.CommandContext(ctx, jj, "status", "--color=never")
	status.Dir, status.Env, status.WaitDelay = dir, setupEnvironment(), time.Second
	output, err := status.CombinedOutput()
	if ctx.Err() == nil {
		appendLine(t, h.log, "jj status ended")
		t.Errorf("jj status in %s ended (%v) while a process held the working copy's lock, want it waiting for that lock: the lock held is not the one jj takes. It printed:\n%s", dir, err, output)
		return
	}
	appendLine(t, h.log, jjStatusWaits)
}

// appendLine appends line to the log a row and its processes share; each write is one append, so
// the file holds the lines in the order they were written.
func appendLine(t *testing.T, log, line string) {
	t.Helper()
	file, err := os.OpenFile(log, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if _, err := file.WriteString(line + "\n"); err != nil {
		t.Fatal(err)
	}
}

// waitForLog waits until done answers true of the lines log holds, as long as testwait's bound
// lets a wait last; what names what it waits for, and a failure shows the lines last read.
func waitForLog(t *testing.T, log, what string, done func(lines []string) bool) {
	t.Helper()
	testwait.Until(t, what, func() ([]string, bool) {
		written, err := os.ReadFile(log)
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			t.Fatal(err)
		}
		lines := OutputLines(string(written))
		return lines, done(lines)
	})
}
