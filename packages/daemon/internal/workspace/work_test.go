package workspace

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/legion/daemon/internal/procgroup"
)

// The idle release takes an issue's pod only when the read of its work (ReadWork, which a role's
// shim and the pod's launcher make in the issue's own working copy) finds none. A task's working
// copy is another jj workspace of the same clone, beside the issue's (ProvisionTask), and what its
// agent writes there is on no remote until the agent pushes it. WorkRevset counts the working copy
// of every workspace of the clone (working_copies()), so the read made in the issue's own working
// copy lists an edit jj recorded in the task's working copy, and the release keeps the pod for it.
//
// The fault it catches is a read of the issue's own working copy alone (its control: @ in place of
// working_copies() in WorkRevset), which answers that the pod holds no work and lets the release
// delete it with the task's edit on its disk.
func TestAnUnpushedEditInATasksWorkingCopyHoldsTheIdleRelease(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	run := newLocalRunner(t)
	req := provisionRequest(t)
	issue, err := Provision(ctx, run, req)
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}
	const branch = "legion/WIDGETS-42.d"
	pushRemoteBranch(t, run.remote, branch, "d.txt")
	task, err := ProvisionTask(ctx, ctx, run, issue.Dir, branch, req.Log)
	if err != nil {
		t.Fatalf("ProvisionTask(%s): %v", branch, err)
	}
	// read is the release's read, made in the issue's own working copy.
	read := func() (changed bool, work []string) {
		t.Helper()
		_, changed, work, err := ReadWork(func(args ...string) (string, error) {
			return RunCommand(ctx, procgroup.NoReaper, testTimeout, time.Now(), setupEnvironment(), issue.Dir, nil, args)
		}, "jj", issue.Dir, nil)
		if err != nil {
			t.Fatalf("ReadWork in the issue's working copy: %v", err)
		}
		return changed, work
	}
	if changed, work := read(); changed || len(work) != 0 {
		t.Fatalf("the read before the task's edit says changed %v and lists %v, want no work: the task's working copy starts at its branch as origin has it", changed, work)
	}

	// The task's agent edits a file of its working copy, and the next jj command it runs there
	// records the edit in that working copy's commit.
	if err := os.WriteFile(filepath.Join(task.Dir, "edit.txt"), []byte("the task's unpushed edit\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runSetup(t, task.Dir, "jj", "status", "--color=never", "-R", task.Dir)
	edited := commitOf(t, task.Dir, "@")

	changed, work := read()
	if changed {
		t.Errorf("the read says the issue's own working copy changed, want it as provisioning left it: the edit is the task's")
	}
	if !slices.Contains(work, edited) {
		t.Errorf("the read lists %v, want the task's edited working copy %s among its work: the release would delete the pod with it", work, edited)
	}
}

// SnapshotTaskWorkingCopies takes each task's working-copy lock without waiting before running the
// snapshotting jj log in that directory. When another holder keeps the lock (for example, an
// in-flight ProvisionTask checkout), the read fails without running jj in that working copy, so
// the caller answers no read and keeps the pod. Once the holder lets go, the snapshot succeeds and
// releases the lock again.
func TestSnapshotTaskWorkingCopiesFailsWithoutWaitingWhenTaskCopyLockIsHeld(t *testing.T) {
	// Not parallel: asserts the flock is free right after SnapshotTaskWorkingCopies releases it; a parallel test that forks a child while the lock file is open gives that child a copy of the open file until it execs, so the flock can outlive the snapshot's close.
	ctx := context.Background()
	run := newLocalRunner(t)
	req := provisionRequest(t)
	issue, err := Provision(ctx, run, req)
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}
	const branch = "legion/WIDGETS-42.d"
	pushRemoteBranch(t, run.remote, branch, "d.txt")
	task, err := ProvisionTask(ctx, ctx, run, issue.Dir, branch, req.Log)
	if err != nil {
		t.Fatalf("ProvisionTask(%s): %v", branch, err)
	}

	unlock, err := lockTaskCopy(ctx, task.Dir, func(string) {})
	if err != nil {
		t.Fatalf("lockTaskCopy: %v", err)
	}
	var taskLogCalls int
	runIn := func(dir string, args ...string) (string, error) {
		if dir == task.Dir {
			taskLogCalls++
		}
		return RunCommand(ctx, procgroup.NoReaper, testTimeout, time.Now(), setupEnvironment(), dir, nil, args)
	}
	err = SnapshotTaskWorkingCopies(runIn, "jj", issue.Dir, req.Issue, nil)
	unlock()
	lockPath := task.Dir + taskCopyLockSuffix
	if err == nil || !strings.Contains(err.Error(), lockPath) {
		t.Fatalf("SnapshotTaskWorkingCopies with held lock = %v, want an error naming %s", err, lockPath)
	}
	if taskLogCalls != 0 {
		t.Fatalf("SnapshotTaskWorkingCopies ran %d jj commands in %s while its lock was held, want 0", taskLogCalls, task.Dir)
	}

	if err := SnapshotTaskWorkingCopies(runIn, "jj", issue.Dir, req.Issue, nil); err != nil {
		t.Fatalf("SnapshotTaskWorkingCopies after unlock: %v", err)
	}
	if taskLogCalls != 1 {
		t.Fatalf("SnapshotTaskWorkingCopies ran %d jj commands in %s after unlock, want 1", taskLogCalls, task.Dir)
	}
	release, err := tryLockTaskCopy(task.Dir)
	if err != nil {
		t.Fatalf("task-copy lock remained held after SnapshotTaskWorkingCopies returned: %v", err)
	}
	release()
}
