package launcher

import (
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"syscall"
)

// The git of the sweep's pack (gitpack.go), in namespaces of its own. The launcher is the roles
// container's PID 1, which sees every role's private, state and agent-secrets directories, the
// pod's shared config home, the container's own temporary directories and the volume's reviews
// directory (where the reviewer's own clone sits, which every role but the reviewer covers), while
// every role can write the clone git reads. A symlink a role puts where git reads a file
// (objects/info/alternates among them) has git read the file the link names, and git prints part
// of what it reads in its errors, which the pack's line carries into the container's log, which
// every role reads. So git runs where a path a role planted in the clone reaches no file the role
// could not read itself, whatever git reads and whichever release of git the image carries: in a
// user, mount, PID and IPC namespace of its own, or in a microVM pod a user, mount and IPC
// namespace (applyRoleNamespace), covered through the one function the launcher's workspace read
// uses (containEveryRoleCover: containDeletions over the launcher's one cover of its roles,
// roleCoverFor, plus coverReviews over the volume's reviews directory), with git itself started in
// the role's own unprivileged user namespace nested in it (enterRoleUserNamespace), where those
// covers are locked so git holds no capability over them. Every directory some role's namespace
// covers is an empty filesystem there, /proc is a procfs of the namespace's own, or in a microVM
// pod the container's, as a microVM role keeps it, and the rest of /legion, where the clone is, is
// as the container mounted it. The layout guard before the start (workspace.PackRefsCommand) is a
// bound of its own: it refuses what leads a write or a removal outside the git directory, a HEAD,
// config or objects/info/alternates that is no regular file, and an objects or objects/info that is
// a symlink or no directory; git's other waits end at the pack's time bound.
//
// The namespace's init is this binary, `legion launcher pack-refs` (PackRefs), and git is its
// child, never the init itself. The kernel delivers a signal an ancestor namespace sends to a PID
// namespace's init only where the init handles it, SIGKILL excepted, and drops one the init sends
// itself with no handler set. git's handler removes its lock files on SIGTERM and then sends
// SIGTERM to itself with that handler gone, so a git that was the init would live on after the
// stop's SIGTERM, to its SIGKILL a grace later. The cleanup after a stop reads ownership from how
// git ended (diedUnhandled): after a death by SIGTERM git's handler removed its own
// packed-refs.lock and packed-refs.new, so a file there is a role's, and after a SIGKILL the pack's
// own can still be there. Read from a git that was the init, the first would be the second, and
// the cleanup would take a role's packed-refs.lock for the pack's. So the init handles each of the
// signals git's handler is set for and passes each on to git, waits for git, and reports git's own
// wait status on a pipe of the launcher's (packStatusFD), as role-init reports its shim's
// (reportStatus); the launcher reads git's end from that report and not from the init's own
// (packEnd). A microVM pod's init is no PID namespace's init and runs git and reports the same
// way; since nothing ends with it there, the launcher holds its user namespace from its start and,
// once it has ended, kills every process left in that namespace or one nested under it
// (sweepUserNamespace, in gitLockSweep.pack).

// PackRefsSubcommand is `legion launcher`'s fourth hidden subcommand: the init of the namespaces
// the git lock sweep's pack runs git in (PackRefs), which the launcher runs itself, as it runs
// role-init, the trimmer's deleter and its workspace read.
const PackRefsSubcommand = "pack-refs"

// PackRefsSetupFailedExit is the status `legion launcher pack-refs` exits with for one thing alone:
// it failed before git started. It is role-init's status for the same failure, sysexits' EX_OSERR
// (RoleInitSetupFailedExit). The launcher reads it as a pack that did not start; any other end of
// the init that reports no wait status of git's is one whose git, if it had started, the kernel
// ended by SIGKILL with the namespace, or in a microVM pod the launcher's sweep of the init's user
// namespace did (packEnd).
const PackRefsSetupFailedExit = RoleInitSetupFailedExit

// packStatusFD is the descriptor the pack's init reports git's wait status on: the launcher's one
// extra file, so the first descriptor after the standard three.
const packStatusFD = 3

// PackRefsConfig is `legion launcher pack-refs`'s resolved flags: the cover its namespace is built
// over, the volume's reviews directory covered beside it, the clone git runs in, the descriptor it
// reports git's wait status on, git's argv, the program and the arguments
// workspace.PackRefsCommand answers, and whether the pod runs in a GKE Sandbox microVM. Stdout and
// Stderr are the streams git writes to, the ones this process was given: the launcher's buffer of
// what the pack printed.
type PackRefsConfig struct {
	RoleCover
	ReviewsDir string    `json:"reviewsDir"`
	Clone      string    `json:"clone"`
	StatusFD   int       `json:"statusFd"`
	Argv       []string  `json:"argv"`
	Stdout     io.Writer `json:"-"`
	Stderr     io.Writer `json:"-"`
	// MicroVM is the launcher's own Config.MicroVM (--microvm on pack-refs' command line,
	// MicroVMFlag): the init runs in a user, mount and IPC namespace of its own with no PID
	// namespace of its own (applyRoleNamespace), checks that it runs in the one-uid user namespace
	// the launcher's clone makes rather than that it is PID 1 (requireLaunched), and keeps the
	// container's /proc (containEveryRoleCover). Unset, the init is a gVisor pod's.
	MicroVM bool `json:"microVM"`
}

func (c PackRefsConfig) validate() error {
	if err := c.RoleCover.validate("pack-refs"); err != nil {
		return err
	}
	switch {
	case !filepath.IsAbs(c.ReviewsDir):
		return fmt.Errorf("pack-refs: the reviews directory %q is no absolute path", c.ReviewsDir)
	case !filepath.IsAbs(c.Clone):
		return fmt.Errorf("pack-refs: the clone %q is no absolute path", c.Clone)
	case c.StatusFD < packStatusFD:
		return fmt.Errorf("pack-refs: status descriptor %d is not one the launcher passes", c.StatusFD)
	case len(c.Argv) == 0:
		return errors.New("pack-refs: no git argv")
	}
	return nil
}

// packLaunch is the command line and the extra environment that run one pack's init: this binary's
// own hidden subcommand, with the cover on the command line from the one table role-init's, the
// deleter's and the workspace read's are written from (RoleCover.flags), MicroVMFlag where
// cfg.MicroVM says the pod runs in a GKE Sandbox microVM, then the reviews directory, the clone,
// the status descriptor and, after --, git's argv. The sweep takes it where it is built
// (newGitLockSweep). A test replaces it with its re-entrant helper, since a test binary is not
// `legion`.
var packLaunch = func(cfg PackRefsConfig) (argv, env []string, err error) {
	self, err := os.Executable()
	if err != nil {
		return nil, nil, fmt.Errorf("find this binary: %w", err)
	}
	argv = append([]string{self, "launcher", PackRefsSubcommand}, cfg.flags()...)
	if cfg.MicroVM {
		argv = append(argv, "--"+MicroVMFlag)
	}
	argv = append(argv, "--reviews-dir", cfg.ReviewsDir, "--clone", cfg.Clone, "--status-fd", strconv.Itoa(cfg.StatusFD), "--")
	return append(argv, cfg.Argv...), nil, nil
}

// PackRefsArgv is the command line packLaunch runs one pack's init with for cfg, which the test of
// `legion launcher pack-refs` runs through that command (cmd/legion): a flag written here that the
// command does not register would end every pack with its usage, and no case of this package can
// see that, since a test binary is not `legion` and its cases re-enter their own helper instead.
func PackRefsArgv(cfg PackRefsConfig) ([]string, error) {
	argv, _, err := packLaunch(cfg)
	return argv, err
}

// packForwarded are the signals the pack's init handles and passes on to git: the five git's
// lock-file cleanup is set for (diedUnhandled), the stop's SIGTERM among them. A Go program that
// is notified of none of them is ended by SIGHUP, SIGINT, SIGQUIT and SIGTERM alike, and the init's
// end is git's by SIGKILL.
var packForwarded = []os.Signal{syscall.SIGHUP, syscall.SIGINT, syscall.SIGQUIT, syscall.SIGPIPE, syscall.SIGTERM}

// PackRefs is `legion launcher pack-refs`'s body: the init of the namespaces one pack runs git in.
// It refuses to run anywhere but where the launcher starts it (requireLaunched, told it runs in a
// microVM pod by cfg.MicroVM): the init of a PID namespace of its own, or in a microVM pod a
// process of the one-uid user namespace the launcher's clone makes. Run by hand, git would read
// the clone with nothing covered. It covers every directory some role's namespace covers through
// the containment the workspace read uses (containEveryRoleCover), stands in the clone, starts git
// as its child in a nested unprivileged user namespace (enterRoleUserNamespace) so git holds no
// capability over the covers, with the environment this process was started with, cfg's streams
// and no input, passes each signal of packForwarded it is sent on to git, and once git has ended
// reports git's own wait status on cfg's status descriptor.
//
// Every error it returns is a failure before git started, which the command exits
// PackRefsSetupFailedExit for. Once git has started it returns nil; a report it could not write it
// says on cfg.Stderr, and the launcher, reading none, takes git's end for a death by SIGKILL
// (packEnd).
func PackRefs(cfg PackRefsConfig) error {
	if err := cfg.validate(); err != nil {
		return err
	}
	if err := requireLaunched("pack-refs", cfg.MicroVM); err != nil {
		return err
	}
	// Handled before the namespace is set up, so a stop that comes meanwhile is held here and
	// passed on to git as soon as git has started, rather than ending this process, whose end would
	// end git by SIGKILL. A stop before `legion`'s main registers for SIGTERM (or before this call
	// in a process whose main does not) is either dropped by the kernel before the Go runtime
	// installs its handlers, or ends the init through the runtime's default handler without a
	// report although git never started (packEnd); a stop between main's registration and this
	// call cancels main's context, which this body does not read, so git starts without it and the
	// stop's SIGKILL a grace later ends git. In a microVM pod, where this process is no PID
	// namespace's init, a stop before the runtime installs its handlers is not dropped but ends this
	// process, with no report either, and a git the stop's SIGKILL leaves running is ended by the
	// launcher's sweep of this process's user namespace (gitLockSweep.pack).
	caught := make(chan os.Signal, len(packForwarded))
	signal.Notify(caught, packForwarded...)
	defer signal.Stop(caught)
	// git never inherits the launcher's status pipe: this process alone reports git's end.
	syscall.CloseOnExec(cfg.StatusFD)
	if err := containEveryRoleCover(cfg.RoleCover, cfg.ReviewsDir, cfg.MicroVM); err != nil {
		return fmt.Errorf("pack-refs: %w", err)
	}
	// By its path, once the covers are there: the clone is on the volume, which no cover hides.
	if err := os.Chdir(cfg.Clone); err != nil {
		return fmt.Errorf("pack-refs: stand in the clone: %w", err)
	}
	git := exec.Command(cfg.Argv[0], cfg.Argv[1:]...)
	git.Stdout, git.Stderr = cfg.Stdout, cfg.Stderr
	// A process group of git's own, so the stop the launcher sends to this init's group reaches
	// git once, as this process passes it on, and not a second time beside it: a program that gets
	// its SIGTERM twice can run its cleanup twice, the second time over a lock a role's git took
	// after the first (a shell's TERM trap did, in 3 of 12 runs of the stand-in that plays git's
	// handler). The stop's SIGKILL ends this process, and the kernel ends git with the namespace;
	// in a microVM pod, where this process has no PID namespace of its own and git is in a group
	// that SIGKILL does not reach, the launcher's sweep of this process's user namespace ends git.
	// git also starts in the role's own unprivileged user namespace nested in this init's
	// (enterRoleUserNamespace), where the covers this init mounted are locked so git holds no
	// capability over them and can neither unmount nor remount one.
	git.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	enterRoleUserNamespace(0)(git.SysProcAttr)
	if err := git.Start(); err != nil {
		return fmt.Errorf("pack-refs: start %s: %w", cfg.Argv[0], err)
	}
	waited := make(chan struct{})
	go func() {
		// Its error is an exit or a signal of git's, which the report carries, or a wait that
		// read no state, which the report's absence says.
		_ = git.Wait()
		close(waited)
	}()
	for running := true; running; {
		select {
		case sig := <-caught:
			// git can be gone and not yet waited for, which the signal answers and nothing reads.
			_ = git.Process.Signal(sig)
		case <-waited:
			running = false
		}
	}
	if git.ProcessState == nil {
		cfg.say("pack-refs: the wait for %s read no end of it, so none is reported", cfg.Argv[0])
		return nil
	}
	reportPackStatus(cfg, git.ProcessState)
	return nil
}

// reportPackStatus writes git's wait status to the launcher's pipe through writeWaitStatus, the
// one writer role-init's reportStatus calls too.
func reportPackStatus(cfg PackRefsConfig, state *os.ProcessState) {
	status, ok := state.Sys().(syscall.WaitStatus)
	if !ok {
		cfg.say("pack-refs: %s ended with no wait status to report (%T)", cfg.Argv[0], state.Sys())
		return
	}
	writeWaitStatus(cfg.StatusFD, "pack status", status, func(format string, args ...any) {
		cfg.say("pack-refs: "+format, args...)
	})
}

// writeWaitStatus writes status to the launcher's status pipe at fd in the format parseStatus
// reads back — the 32 bits a syscall.WaitStatus is, as decimal — closes the descriptor and reports
// any failure through logf. Both namespace inits (reportStatus and reportPackStatus) write through
// it so both speak the one format parseStatus reads.
func writeWaitStatus(fd int, name string, status syscall.WaitStatus, logf func(format string, args ...any)) {
	file := os.NewFile(uintptr(fd), name)
	if file == nil {
		logf("no status pipe at descriptor %d", fd)
		return
	}
	if _, err := fmt.Fprintf(file, "%d", uint32(status)); err != nil {
		logf("report %s: %v", name, err)
	}
	_ = file.Close()
}

// say writes one line of the init's own on cfg.Stderr, where git writes too, so the pack's line
// quotes it with the end of what git printed. A config with no Stderr says nothing.
func (c PackRefsConfig) say(format string, args ...any) {
	if c.Stderr != nil {
		fmt.Fprintf(c.Stderr, format+"\n", args...)
	}
}
