package launcher

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/sjawhar/legion/daemon/internal/procgroup"
	"github.com/sjawhar/legion/daemon/internal/redact"
	"github.com/sjawhar/legion/daemon/internal/workspace"
)

// The sweep's pack of the loose refs under refs/jj of the issue clone. jj writes one
// keep ref under refs/jj/keep for each commit it makes and moves none of them, each a loose file
// of its own, and on the pod's 9p volume every full listing of refs reads each such file: over
// 4,625 of them one `git for-each-ref` took 0.31 to 0.60 s, and every role's git and jj list them.
// One sorted packed-refs reads in one go. The pack is `git pack-refs --include refs/jj/*`
// (workspace.PackRefsCommand), run inside the sweep's own pass (gitLockSweep.sweep): one clock,
// one derivation of the clone, one layout guard, and no other pass while it runs.
//
// git writes the new packed-refs as packed-refs.new while it holds packed-refs.lock, renames it
// over packed-refs, and deletes a loose ref only once packed-refs holds it, so a pack stopped at
// any point leaves every ref readable at its commit. What a stopped pack can leave is the lock of
// a loose ref it was pruning and, where a signal git runs no handler for ended it (SIGKILL, or a
// crash such as SIGABRT: diedUnhandled), its packed-refs.lock and its packed-refs.new, each of
// which fails later writes of the roles' git and jj; the sweep's 15-minute rule would leave them
// that long, so the pass the pack ran in removes them itself (cleanUpAfter).
//
// git runs in namespaces of its own, whose view of the container covers every directory some
// role's namespace covers — every path a role's namespace replaces and the volume's reviews
// directory, through the containment the workspace read uses — as the child of an init of its own
// in a nested unprivileged user namespace where those covers are locked, with the init reporting
// how git ended (packrefs.go): a path a role planted in the clone reaches no file the role could
// not read itself and writes no reviewer's clone, so the end of what git printed, which the pack's
// line quotes, holds nothing of one. In a microVM pod the init has no PID namespace of its own, as
// a microVM role-init has none, so the launcher holds the init's user namespace from its start and,
// once the init has ended, kills every process left in it or in one nested under it
// (sweepUserNamespace), git among them, before it reads which files the pack left.

// gitPackThreshold is the loose count under refs/jj at which a clock pass packs. It is in the
// range Gitaly, GitLab's git service, packs at for a packed-refs of 100 kB to 1 MB, about 1,000 to
// 10,000 refs (ShouldRepackReferences: max(16, log(packed size / 100) / log(1.15)) loose refs, 49
// to 66 there). 64 loose refs list in about 8 ms on the pod's volume, and a pack of 64 beside
// 4,625 packed ones took 0.061 s, well inside the 1 s git and jj wait for packed-refs.lock.
const gitPackThreshold = 64

// gitPackBound is how long a pack that is no part of the launcher's own first pass may run: a
// clock pass's, and the one learn's pass runs inside a role start. A pack that hangs on the 9p
// volume would otherwise hold packed-refs.lock, and the sweep's mu, for as long as it hangs. It is
// the first pass's own bound, 30 s: the slowest measured pack, 4,625 loose refs in 9.0 s, packs
// about 15,000 in it, and the clock keeps the count near gitPackThreshold.
const gitPackBound = gitLockFirstPassBound

// gitPackMargin is how much older than the pack's start a file the pack left may look: file times
// come from a coarse clock, which can date a file written just after the start a tick before it.
const gitPackMargin = 2 * time.Second

// gitPackEndBound is how long the cleanup after a pack the container's end stopped may take, so
// the launcher's stop waits at most that long for it. A file it cannot decide in that time stays
// for the next container's first pass, which removes every lock and packed-refs.new no process
// holds, at any age.
const gitPackEndBound = 5 * time.Second

// gitPackSaid is how much of what a failed pack printed its line carries: the last 4 KiB, where
// git's fatal line is.
const gitPackSaid = 4 << 10

// gitPassKind is which of the sweep's passes runs: the rule its locks are decided by, the count
// it packs at, and the bound its pack runs under.
type gitPassKind int

const (
	// clockPass is a pass of the sweep's clock: each lock by its three conditions, and a pack at
	// gitPackThreshold loose refs, or at one after a pack that did not succeed, under a bound of
	// its own (gitPackBound).
	clockPass gitPassKind = iota
	// firstRulePass is a pass under the first pass's rule that is not the launcher's own first
	// pass: learn's, inside the first role start that names the workspace, and a test's. It packs
	// at one loose ref, under a bound of its own (gitPackBound).
	firstRulePass
	// bootPass is the launcher's own first pass (serve), before it serves any role: the first
	// pass's rule, a pack at one loose ref, and one bound over its locks and its pack (firstBound).
	bootPass
)

// bounded is ctx bounded at d, the bound of a pass or of a pack: context.WithTimeout, or a test's
// own end of it where expire is set.
func (s *gitLockSweep) bounded(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	if s.expire != nil {
		return s.expire(ctx, d)
	}
	return context.WithTimeout(ctx, d)
}

// pack packs the loose refs under refs/jj of the clone where this pass asks for it, at the end of
// a pass whose walk answered (sweep), with mu held: a pass under the first pass's rule at one loose
// ref or more, "whatever their count", and a clock pass at gitPackThreshold, or at one after a
// pack that did not succeed (packFailed). The command's guard (workspace.PackRefsCommand) runs
// first, so the pack reads nothing under the git directory, its count of the loose refs included,
// before the guard has answered: the count's walk follows no link below refs/jj, but its path
// reaches refs/jj through a symlinked .git/refs, and whether a clock pass then wrote a line would
// tell whether the link's target held gitPackThreshold entries. The sweep's walk for stale locks,
// which runs earlier in the pass, follows no link. A refused guard is a pack that did not start,
// with its line, as every other refusal is, and the next pass reads the clone again, guard first.
// A pass past the guard with nothing loose starts no git and writes nothing. ctx is the
// container's context; bounded is the pass's, which the launcher's own first pass packs under
// (gitLockFirstPassBound), while every other pack gets a bound of its own, gitPackBound, from ctx.
// A pack whose bound has ended before it could start does not start, and is a pack that did not
// succeed.
//
// The command is that first call's, and workspace.KeepPackDirectories, right before the start,
// runs the same guard again (guardPackClone), so the layout guard holds the clone at that start;
// the program is the sweep's git. git runs as the child of the pack's init, `legion launcher
// pack-refs` (packLaunch, PackRefs), which the sweep starts in a user, mount, PID and IPC
// namespace of its own (applyRoleNamespace) built over the sweep's cover and the volume's reviews
// directory (workspace.ReviewRootOf), with git's argv, its environment and the clone, through the
// sweep's start, the launcher's pid guard (newGitLockSweep), in a process group of its own whose
// stop at its bound's end is SIGTERM to the group, then SIGKILL after procgroup.StopGrace where
// the group is still there (procgroup.Configure): git's handler removes its own lock files on the
// SIGTERM, one of the five signals it is set for, and none runs on the SIGKILL (diedUnhandled).
// The init passes on every one of the five it is sent to git, and the SIGKILL that ends it ends
// git with its namespace. In a microVM pod (microVM) the init is cloned with no PID namespace and
// told --microvm, so that SIGKILL does not reach git, in a process group of its own, and nothing
// ends with the init: the sweep's start holds the init's user namespace right after it
// (holdRoleNamespace), ending an init whose namespace it cannot hold with what that init started
// (endUnheldRoleInit), and once the init has ended the sweep kills every process left in that
// namespace or one nested under it (sweepUserNamespace) before it reads git's end and the files
// the pack left.
// How git ended is the init's report of git's own wait status (packEnd), not the init's end: the
// init exits 0 after it reports, whichever way git ended.
//
// Each end writes a line, quoted as the sweep quotes its lines, since the clone's path is the
// layout's and git's output names files a role wrote: a pack that lowered the count says by how
// much and how long it took; one that exited 0 and left the count as it was (refs git does not
// pack: a broken ref, a file that is no ref) says so once while that lasts (packSame); and every
// pack that did not succeed says how, each time — it did not start (its init refused before git
// started, with the end of what the init said), it exited non-zero (with the end of what it
// printed), its bound or the container's end stopped it, or a signal the launcher did not send
// ended it (the kernel's out-of-memory kill, of git or of its init, or a crash such as SIGABRT),
// and in a microVM pod the launcher ended it at its start for want of a hold on its init's user
// namespace, or could not end every process left there, which is a line of its own beside the
// end's. Each of those sets packFailed, so the next pass packs whatever the count, and a signal's
// end, the launcher's at a start whose namespace it could not hold among them, is followed by the
// removal of the files that pack left (cleanUpAfter), which is told whether git runs no handler
// for that signal (diedUnhandled); an exit of 0 after which no process was left clears it.
func (s *gitLockSweep) pack(ctx, bounded context.Context, kind gitPassKind) {
	failed := func(format string, args ...any) {
		s.packFailed, s.packSame = true, false
		s.log("launcher: the pack of the refs under refs/jj of the clone %q "+format, append([]any{s.ws.Clone}, args...)...)
	}
	// The guard before the count, which would read the target of a symlinked .git/refs.
	args, env, dir, err := workspace.PackRefsCommand(s.ws)
	if err != nil {
		failed("did not start: %q", err.Error())
		return
	}
	gitDir := filepath.Join(s.ws.Clone, ".git")
	jjRefs := filepath.Join(gitDir, "refs", "jj")
	before := looseRefsUnder(jjRefs)
	switch {
	case before == 0:
		return
	case kind == clockPass && before < gitPackThreshold && !s.packFailed:
		return
	}
	bound, packCtx := s.firstBound, bounded
	if kind != bootPass {
		var cancel context.CancelFunc
		bound = gitPackBound
		packCtx, cancel = s.bounded(ctx, bound)
		defer cancel()
	}
	if packCtx.Err() != nil {
		why := fmt.Sprintf("its bound of %s ended before it", bound)
		switch {
		case ctx.Err() != nil:
			why = "the container's end came before it"
		case kind == bootPass:
			why = fmt.Sprintf("the first pass's bound of %s ended before it", bound)
		}
		failed("did not start: %q", why)
		return
	}
	// The file that keeps refs/jj/keep from emptying when the pack prunes its last keep ref, so
	// the prune cannot remove that directory between a jj's making of it and its lock there
	// (workspace.KeepPackDirectories). Its write runs the guard again, right before the start.
	err = workspace.KeepPackDirectories(s.ws)
	var reviews string
	if err == nil {
		reviews, err = workspace.ReviewRootOf(s.ws.Dir)
	}
	var argv, extra []string
	if err == nil {
		argv, extra, err = s.launch(PackRefsConfig{
			RoleCover: s.cover, ReviewsDir: reviews, Clone: dir, StatusFD: packStatusFD,
			Argv: append([]string{s.git}, args...), MicroVM: s.microVM,
		})
	}
	var status, write *os.File
	if err == nil {
		status, write, err = os.Pipe()
	}
	if err != nil {
		failed("did not start: %q", err.Error())
		return
	}
	defer status.Close()
	cmd := exec.CommandContext(packCtx, argv[0], argv[1:]...)
	cmd.Env = mergeEnv(os.Environ(), slices.Concat(env, extra))
	var said bytes.Buffer
	cmd.Stdout, cmd.Stderr = &said, &said
	cmd.ExtraFiles = []*os.File{write}
	// The process group is the init's, so Configure's stop reaches the init, which passes the stop's
	// SIGTERM on to git, running in a group of its own inside the namespace so that it gets it once
	// (PackRefs).
	killed := procgroup.Configure(cmd)
	if err := applyRoleNamespace(cmd.SysProcAttr, s.microVM); err != nil {
		_ = write.Close()
		failed("did not start: %q", err.Error())
		return
	}
	// What the cleanup after a stop reads ownership from (leftByPack): the moment of the start and
	// packed-refs as it stood right before it.
	started, packedBefore := s.now(), lstatOrNil(filepath.Join(gitDir, "packed-refs"))
	// A microVM pod's init has no PID namespace whose end ends git, so its user namespace is held
	// right after the start and before the wait, for the sweep once the init has ended. An init
	// whose namespace cannot be held is ended with what it started, as a microVM role-init whose
	// namespace cannot be held is, and the wait reaps it.
	start := s.start
	var user *os.File
	var unheld error
	if s.microVM {
		start = func(cmd *exec.Cmd) (func(), error) {
			done, err := s.start(cmd)
			if err != nil {
				return nil, err
			}
			if user, unheld = holdRoleNamespace(cmd.Process.Pid); unheld != nil {
				unheld = fmt.Errorf("the launcher could not hold the user namespace of the pack's init, which it ends the pack's processes by: %w", unheld)
				if ended := endUnheldRoleInit(cmd.Process.Pid); ended != nil {
					unheld = fmt.Errorf("%w; end the init and the processes it started: %w", unheld, ended)
				}
			}
			return done, nil
		}
	}
	err = procgroup.Run(cmd, start)
	var unswept error
	if user != nil {
		// The stop's SIGKILL reaches the init's group alone, so git, in a group of its own, and
		// whatever it started can outlive the init: every process left in the init's user
		// namespace, or in one nested under it, is killed before git's end and the files the pack
		// left are read.
		sweep := sweepUserNamespace
		if s.sweepNamespace != nil {
			sweep = s.sweepNamespace
		}
		unswept = sweep(user)
		_ = user.Close()
	}
	// The init, the only holder of the write end beside this copy (git never inherits it,
	// PackRefs), has ended, so the read ends at what the init wrote once this copy is closed.
	_ = write.Close()
	reported, _ := io.ReadAll(status)
	took := s.now().Sub(started).Round(time.Millisecond)
	end := packEnd(cmd.ProcessState, reported)
	if unswept != nil {
		// The end's own line follows, and after a signal's end so does its cleanup. git, or a
		// process it started, can then still run, and the cleanup reads the files the pack left as
		// after any signal's end, by git's reported end, by packed-refs and by each file's age
		// (leftByPack), with the /proc read keeping each file a live process holds open: a
		// packed-refs.lock that a git still running holds with no descriptor can go.
		failed("left processes in its init's user namespace that the launcher could not end: %q", unswept.Error())
	}
	switch {
	case end == nil && cmd.ProcessState == nil:
		failed("did not start: %q", err.Error())
	case unheld != nil:
		failed("was ended at its start: %q", unheld.Error())
		if end != nil {
			s.cleanUpAfter(ctx, kind, false, diedUnhandled(*end), started, packedBefore)
		}
	case end == nil:
		tail, _ := redact.Tail(strings.TrimSpace(said.String()), gitPackSaid)
		failed("did not start: %q", tail)
	case killed() && ctx.Err() != nil:
		failed("was stopped at the container's end (SIGTERM, then SIGKILL after %s), which ended it with %q", procgroup.StopGrace, endWords(*end))
		s.cleanUpAfter(ctx, kind, true, diedUnhandled(*end), started, packedBefore)
	case killed():
		failed("was stopped at its bound of %s (SIGTERM, then SIGKILL after %s), which ended it with %q", bound, procgroup.StopGrace, endWords(*end))
		s.cleanUpAfter(ctx, kind, false, diedUnhandled(*end), started, packedBefore)
	case end.Signaled():
		failed("was ended by a signal the launcher did not send: %q", endWords(*end))
		s.cleanUpAfter(ctx, kind, false, diedUnhandled(*end), started, packedBefore)
	case end.ExitStatus() != 0:
		tail, _ := redact.Tail(strings.TrimSpace(said.String()), gitPackSaid)
		failed("exited %d: %q", end.ExitStatus(), tail)
	case unswept != nil:
		// An exit of 0 after which processes were left: its line is the sweep's, above, and
		// packFailed stays set, so the next pass packs whatever the count.
	default:
		s.packFailed = false
		after := looseRefsUnder(jjRefs)
		if after < before {
			s.packSame = false
			s.log("launcher: packed the refs under refs/jj of the clone %q: %d loose before, %d after, in %s", s.ws.Clone, before, after, took)
			return
		}
		if !s.packSame {
			s.packSame = true
			s.log("launcher: the pack of the refs under refs/jj of the clone %q exited 0 and left the count as it was: %d loose before, %d after, in %s; git packs no broken ref and no file that is no ref, and this is said once until a pack ends otherwise",
				s.ws.Clone, before, after, took)
		}
	}
}

// cleanUpAfter removes the files a pack a signal ended left that no process holds, with the
// sweep's own reads and lines and no age guard (decide with a guard of none): under the first
// pass's rule at once, since no role runs, and at a clock pass after the second read (recheck)
// finds the same file and no holder, since roles run. It decides those of the files
// workspace.PackLeftoversOf answers behind the layout guard that the pack left, by how it ended
// and by their age (leftByPack); unhandled says a signal git runs no handler for ended it
// (diedUnhandled), so no handler of git's removed its packed-refs.lock and packed-refs.new. It
// runs under the container's context, ctx, and not the pack's bound, which has ended and which
// decide would stop on at once. A pack the container's end stopped (ended) is cleaned up by the
// clock pass's rule, since roles can still be running while the container stops, under a context
// of its own bounded at gitPackEndBound, so the launcher's stop waits at most that long. A guard
// that refuses the clone, or a /proc that cannot be read, removes nothing and writes the sweep's
// refusal line; packFailed stays set, so the next pass packs and decides again, and every file
// left stays for decide's 15-minute rule.
func (s *gitLockSweep) cleanUpAfter(ctx context.Context, kind gitPassKind, ended, unhandled bool, started time.Time, packedBefore fs.FileInfo) {
	if s.beforeLeftovers != nil {
		s.beforeLeftovers()
	}
	paths, err := workspace.PackLeftoversOf(s.ws)
	if err != nil {
		s.refuse(fmt.Sprintf("the clone of %s: %v", s.ws.Dir, err))
		return
	}
	first := kind != clockPass && !ended
	left := leftByPack(paths, filepath.Join(s.ws.Clone, ".git"), started, packedBefore, first || unhandled)
	if len(left) == 0 {
		return
	}
	if ended {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.WithoutCancel(ctx), gitPackEndBound)
		defer cancel()
	}
	if reason, _ := s.decide(ctx, first, 0, left); reason != "" {
		s.refuse(reason)
	}
}

// leftByPack is each of paths, the files workspace.PackLeftoversOf answered, that a pack started
// at started left. gitDir is the clone's git directory, which holds the two of paths that are
// packed-refs.lock and packed-refs.new and, below it, the locks under refs/jj; packedBefore is
// packed-refs as it stood right before that start (nil where there was none); and packedRefs says
// whether the two in gitDir can be the pack's at all.
//
// git holds packed-refs.lock with no open descriptor (git 2.47.3 refs/packed-backend.c,
// packed_refs_lock: it closes the lockfile at once, since it writes the new content to
// packed-refs.new), so the sweep's /proc read cannot tell a role's live packed-refs.lock from the
// pack's, and ownership is read from how the pack ended, from packed-refs and from each file's
// age. git's signal handler removes every lock file it holds, packed-refs.lock and packed-refs.new
// among them, on SIGHUP, SIGINT, SIGQUIT, SIGPIPE and SIGTERM alone, and git then dies by that
// signal (diedUnhandled); a role's git that waits for the pack's lock (core.packedRefsTimeout,
// 1 s) can take it in the gap between that death and this read. So at a clock pass, and in the
// cleanup after the container's end, packedRefs holds only where a signal outside those five
// ended the pack: after one of the five, the stop's SIGTERM among them, each of the two that is
// there is a role's, and stays for decide's 15-minute rule. Under the first pass's rule no role
// runs, and packedRefs holds whatever the end.
//
// After a signal git runs no handler for (the stop's SIGKILL, procgroup.StopGrace after its
// SIGTERM; the kernel's out-of-memory kill; a crash such as SIGABRT, SIGSEGV or SIGBUS),
// packed-refs.lock and packed-refs.new are the pack's when they are no older than its start less
// gitPackMargin, and packed-refs is as the start found it or newer than the file. While the pack
// holds packed-refs.lock no other git can take it or replace packed-refs, so an unchanged
// packed-refs is a pack that never let its lock go; a packed-refs newer than the lock is the
// pack's own commit, a pack stopped between its commit and its unlock (files_pack_refs: commit,
// then unlock, then prune). A packed-refs.lock newer than a changed packed-refs is a role's, taken
// after the pack let its lock go, and stays for decide's 15-minute rule. After any signal, each
// lock under refs/jj no older than the start less the margin is the pack's prune lock or the lock
// of one jj ref write, which jj holds for the length of that write and which the /proc read and a
// clock pass's second read keep: a pack a SIGTERM stopped 1.5 s in was measured to leave one.
//
// Six rare cases defeat this. git can create packed-refs.lock in the instant the SIGTERM comes,
// before its handler knows the file: the pack's own lock then stays 15 minutes. A role can rewrite
// packed-refs after the read of packedBefore and before the pack takes its lock, and a signal
// outside the five then end the pack: the pack's own lock then stays 15 minutes. A signal outside
// the five that the launcher did not send can end the pack in its 1 s wait for a role's lock,
// which the role then holds past the second read: the role's lock can then go. A SIGKILL can end
// the pack's init before it started git, which reads as git's death by SIGKILL (packEnd): a role's
// lock taken after the start can then go. A stop's SIGTERM can also land after the init's Go
// runtime installs its handlers and before PackRefs calls signal.Notify (or before main registers
// for SIGTERM), ending the init on its own with no report although git never started, which
// packEnd reads as git's death by SIGKILL so a role's lock taken after the start can go. And a
// stop's SIGKILL can land after git died by the forwarded SIGTERM and before the init wrote its
// report (PackRefs): git's handler has already removed its own files, yet the unreported end reads
// as git's death by SIGKILL so a role's lock taken in that gap can go. The /proc read stays in
// each case, so a lock a process holds open stays.
func leftByPack(paths []string, gitDir string, started time.Time, packedBefore fs.FileInfo, packedRefs bool) []string {
	since := started.Add(-gitPackMargin)
	packed := lstatOrNil(filepath.Join(gitDir, "packed-refs"))
	var left []string
	for _, path := range paths {
		info, err := os.Lstat(path)
		switch {
		case err != nil || info.IsDir() || info.ModTime().Before(since):
		case filepath.Dir(path) != gitDir:
			left = append(left, path)
		case packedRefs && (samePackedRefs(packedBefore, packed) || packed != nil && packed.ModTime().After(info.ModTime())):
			left = append(left, path)
		}
	}
	return left
}

// diedUnhandled says a signal git runs no handler for ended the git status is the wait status of:
// any signal but SIGHUP, SIGINT, SIGQUIT, SIGPIPE and SIGTERM, the five git's lock-file cleanup is
// set for (git 2.47.3 tempfile.c: remove_tempfiles_on_signal, through sigchain_push_common). After
// any other signal git's packed-refs.lock and packed-refs.new can still be there (leftByPack):
// SIGKILL runs no handler, the stop's after procgroup.StopGrace or the kernel's out-of-memory kill,
// and a crash such as SIGABRT (BUG() calls abort()), SIGSEGV or SIGBUS runs none either. An exit is
// no such end.
func diedUnhandled(status syscall.WaitStatus) bool {
	if !status.Signaled() {
		return false
	}
	switch status.Signal() {
	case syscall.SIGHUP, syscall.SIGINT, syscall.SIGQUIT, syscall.SIGPIPE, syscall.SIGTERM:
		return false
	}
	return true
}

// packEnd is how the pack's git ended, read from its init (PackRefs): state is the init's own end,
// and reported what the init wrote on its status pipe. The report is read rather than the init's
// end, since the init exits 0 after it reports whichever way git ended, and a death by one of the
// five signals git's handler is set for is what the cleanup tells apart from every other end
// (diedUnhandled).
//
// Where the init reported git's wait status, that status (parseStatus, which reads role-init's
// report of its shim the same way). Where it reported none and exited PackRefsSetupFailedExit, or
// has no end at all because it never started, git never started: nil. Every other end of an init
// that reported nothing — the stop's SIGKILL after procgroup.StopGrace (including one that lands
// after git died by the forwarded SIGTERM and before the init wrote its report), a stop's SIGTERM
// that ends the init's Go runtime before PackRefs calls signal.Notify with no report although git
// never started, the kernel's out-of-memory kill, or any other end of its own — is read as a death
// of git by SIGKILL, which is how the kernel ends every process of a PID namespace whose init has
// ended. In a microVM pod no namespace's end ends git, and a git that an init which reported
// nothing left running is killed by SIGKILL all the same: by the launcher's sweep of the init's
// user namespace once the init has ended (sweepUserNamespace, in pack), or with an init whose
// namespace the launcher could not hold (endUnheldRoleInit), so the read holds there too. An init
// ended so before it started git, or after git died by SIGTERM and before its report was written,
// leaves the cleanup the SIGKILL's rule all the same, under which a packed-refs.lock a role took
// after the pack's start, beside a packed-refs as the start found it, reads as the pack's
// (leftByPack).
func packEnd(state *os.ProcessState, reported []byte) *syscall.WaitStatus {
	if status := parseStatus(reported); status != nil {
		return status
	}
	if state == nil || state.ExitCode() == PackRefsSetupFailedExit {
		return nil
	}
	killed := syscall.WaitStatus(syscall.SIGKILL)
	return &killed
}

// endWords is how git's end reads in the pack's line, in the words procgroup.Ending gives the end
// of a command the launcher waited for itself: `exit 3`, or the signal's words as os.ProcessState
// gives them (`signal: killed`, and ` (core dumped)` after them where the kernel wrote a core).
func endWords(status syscall.WaitStatus) string {
	if status.Exited() {
		return fmt.Sprintf("exit %d", status.ExitStatus())
	}
	words := "signal: " + status.Signal().String()
	if status.CoreDump() {
		words += " (core dumped)"
	}
	return words
}

// samePackedRefs says packed-refs now is packed-refs as it was: the same file by device and inode,
// size and mtime, or absent both times.
func samePackedRefs(was, now fs.FileInfo) bool {
	if was == nil || now == nil {
		return was == nil && now == nil
	}
	return os.SameFile(was, now) && was.Size() == now.Size() && was.ModTime().Equal(now.ModTime())
}

// lstatOrNil is path's FileInfo, or nil where it cannot be read.
func lstatOrNil(path string) fs.FileInfo {
	info, err := os.Lstat(path)
	if err != nil {
		return nil
	}
	return info
}

// looseRefsUnder is the count of loose refs under dir: each regular file whose name neither begins
// with a dot, as workspace.PackKeepFile does, which git reads no ref of, nor ends in .lock, read
// with filepath.WalkDir, which follows no symlink. A missing dir holds none, and a directory the
// walk cannot read counts none: the count decides only whether a pass packs, and git's own read of
// the refs is what packs them.
func looseRefsUnder(dir string) int {
	count := 0
	_ = filepath.WalkDir(dir, func(_ string, entry fs.DirEntry, err error) error {
		if err == nil && entry.Type().IsRegular() && !strings.HasPrefix(entry.Name(), ".") && !strings.HasSuffix(entry.Name(), ".lock") {
			count++
		}
		return nil
	})
	return count
}
