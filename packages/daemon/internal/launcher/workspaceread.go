package launcher

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/sjawhar/legion/daemon/internal/procgroup"
	"github.com/sjawhar/legion/daemon/internal/redact"
	"github.com/sjawhar/legion/daemon/internal/shimwire"
	"github.com/sjawhar/legion/daemon/internal/workspace"
)

// The launcher's workspace read: the daemon releases a pod no claim owns, or closes
// a left pod with no live claim, only after a read of the issue workspace found nothing that
// origin does not hold, and it reads the issue workspace through the pod's launcher wherever no
// role's shim reads it: where no role process runs, and through the reviewer, whose shim reads
// only its own clone (internal/runtime/sandbox's WorkspaceWork). The launcher runs there for the
// pod's whole life, and its working directory is the issue's workspace (internal/runtime/sandbox's
// rolesDirLauncher, WorkingDir). It makes the read a shim makes, the working copy of each task of
// the issue recorded first (workspace.SnapshotTaskWorkingCopies) and then workspace.ReadWork, so
// the two count the same work, or, where the request asks for AllHeads, the read of a disk a
// project's pause holds unused (workspace.ReadAllWork, which says what that read counts), after the
// same record of each task's working copy, which no shim makes. It answers on the connection of
// the role the daemon asked through. Its hello says it answers (shimwire.LauncherHello's
// ReadsWorkspace), since a launcher before it closes its connection on the frame; an older
// launcher answers the ordinary read alone, so a reply to AllHeads must affirm it
// (shimwire.WorkspaceWorkResult.AllHeads, readWorkspace).

// The read snapshots each working copy it reads, the issue's and each task's, which writes a
// commit, and every jj command reads the user's, the repository's and the workspace's
// configuration, which a role can write: a signing program for that write, a file monitor, a
// template or revset alias that calls a signature's verifier or changes what the read counts. The
// launcher holds every role's launcher token, which no role may read. So the read is contained
// twice over.
//
// First, it runs no program that any configuration names, and counts what the read's own revset
// says, whichever jj the image carries: jj runs with an environment of the read's own
// (launcherReadEnv), whose home is an empty filesystem made for the one read. jj reads the user's
// configuration from JJ_CONFIG, an empty file there, and keeps each repository's and each
// workspace's configuration under that home's config directory, keyed by the ids the repository
// and the workspace record, so it finds none of either. jj loads a configuration file inside the
// repository's own directories too (`config.toml` of the repository, `.jj/workspace-config.toml` of
// the workspace) where the id file beside it is missing, migrating it into the configuration it
// reads. So before jj runs in a working copy, the read runs the guards the daemon's own jj
// commands run (workspace.GuardJJ): the working copy and the shared clone that the layout puts
// beside it, and each such legacy file removed. It runs them on the issue's workspace before any
// command, and on each task's working copy before the command that records it. A working copy the
// guards refuse, or whose legacy file cannot be removed, is not read, and the daemon keeps its pod
// as it keeps one whose read cannot be made. The snapshot still runs, so a change in a working copy
// is counted (R5).
//
// Second, the guards and jj's read are two steps, and a role whose process runs beside the read —
// the reviewer, whose read this is, or a sibling — can write a legacy file again between them, which
// jj then loads. So an issue pod's launcher, which runs a roles directory, makes the read in a
// namespace of its own, never in the launcher's (workspaceReadInNamespace): the launcher's own
// child, started as `legion launcher workspace-read` (WorkspaceReadSubcommand) in its own user,
// mount, PID and IPC namespaces, or in a microVM pod its own user, mount and IPC namespaces
// (roleNamespaceAttr, as a role generation and the trimmer's deleter are), which covers every path
// a role's namespace covers with an empty filesystem of its own before it reads anything — the
// roles directory, where every role's launcher token is, among them — and the volume's reviews
// directory beside the workspace, which every role but the reviewer covers apart, mounts a procfs
// of its own PID namespace in a gVisor pod and keeps the container's /proc in a microVM pod, as a
// microVM role does (containWorkspaceRead), and runs each jj in the role's own unprivileged user
// namespace nested in it (enterRoleUserNamespace), where those covers are locked. A program a
// configuration names that jj runs all the same sees none of what no role may read, writes no
// reviewer's clone, and can neither unmount nor remount a cover. The rest of /legion stays as the
// container mounted it, since the workspace is there. A launcher in its single-role form runs its
// one role in its own namespace, where that role already reaches all the launcher holds, so it
// reads in its own process (workspaceWork).

// WorkspaceReadSubcommand is `legion launcher`'s third hidden subcommand: the launcher's
// workspace read in a namespace of its own (WorkspaceRead), which the launcher runs itself, as it
// runs role-init and the trimmer's deleter.
const WorkspaceReadSubcommand = "workspace-read"

// workspaceReadSetup is how long the launcher gives its read's own process beyond the read's
// budget: the namespaces' setup and the answer's write, which take milliseconds. The read's own jj
// commands hold the budget itself (workspace.RunCommand, in WorkspaceRead), so a budget that runs
// out there is answered as a timeout rather than as a process the launcher killed.
const workspaceReadSetup = 15 * time.Second

// workspaceReadAnswerBytes is the most of its read's answer the launcher reads, and of what the
// read writes on its standard error (answerBuffer): a head, a flag and the ids of the commits that
// count as work, which jj prints one per line, so a few kilobytes for any workspace a role could
// fill. A longer answer is a read gone wrong, and refused.
const workspaceReadAnswerBytes = 1 << 20

// The read of a pause-held disk runs git too (workspace.ReadAllWork), over the Git directory of the
// shared clone the guards hold to the layout, never a .git a role wrote in the workspace. Git reads
// no system and no user configuration (launcherReadEnv), but it reads the clone's own .git/config,
// every file that configuration includes and the rest of the clone's .git, which a role can write.
// The read runs plumbing alone, with the options of workspace's gitReadOptions and under a graft
// file that does not exist (launcherReadEnv). So no program that the clone's configuration names
// runs as the launcher, and no replace ref, graft, shallow entry or commit-graph file changes
// which parents Git walks. The read trusts the rest of what the clone holds, which a role can
// also write: its objects, its refs under refs/remotes/origin and jj's own view of the commits
// (workspace.ReadAllWork says what each could hide). A read that fails keeps the pod, as a read
// that cannot be made does.

// launcherReadEnv is the whole environment of the read's jj and git: the launcher's PATH; a home of
// the read's own, home, for every place jj reads a configuration or a state from; no system and
// no user Git configuration (GIT_CONFIG_NOSYSTEM, GIT_CONFIG_GLOBAL=/dev/null), so Git reads the
// clone's repository configuration alone; and a graft file in that home that does not exist
// (GIT_GRAFT_FILE), so the entries of the clone's .git/info/grafts, which Git would read as each
// commit's parents and which no option of Git's turns off, change no commit's parents in the read
// (TestTheAllHeadReadCountsACommitTheClonesGitFilesHide). A file that exists, even an empty one
// such as /dev/null, has git 2.47.3 print its graft deprecation hint on every walk, which would
// open the reason every failed read gives. No other variable of the launcher's reaches jj or git.
func launcherReadEnv(home string) []string {
	return []string{
		"PATH=" + os.Getenv("PATH"),
		"HOME=" + home,
		"XDG_CONFIG_HOME=" + filepath.Join(home, ".config"),
		"XDG_STATE_HOME=" + filepath.Join(home, ".local", "state"),
		"XDG_CACHE_HOME=" + filepath.Join(home, ".cache"),
		"JJ_CONFIG=" + filepath.Join(home, readUserConfig),
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_CONFIG_GLOBAL=/dev/null",
		"GIT_GRAFT_FILE=" + filepath.Join(home, readNoGrafts),
	}
}

// readUserConfig is the empty file in the read's home that JJ_CONFIG names.
const readUserConfig = "jj-config.toml"

// readNoGrafts is the name, in the read's home, of the graft file GIT_GRAFT_FILE names, which no
// one writes, so Git reads no graft at all.
const readNoGrafts = "no-grafts"

// launcherReadConfig is the one setting the read names on the command line, the daemon's own and
// not any configuration's: the pod's clones keep the commits a fetch leaves unreachable
// (git.abandon-unreachable-commits false, workspace's ensureFetchConfiguration), and the read's
// first command imports git refs, which with jj's default would abandon those commits.
var launcherReadConfig = []string{"--config=git.abandon-unreachable-commits=false"}

// readWorkspace answers one shimwire.WorkspaceWork on this role's connection, writer, as a role's
// shim answers the same read (shimwire.AnswerWorkspaceWork: a refusal's reason cut to one line,
// its end, which names a stale git lock, kept). It runs on a goroutine of its own (serve), so the
// role's start and stop commands do not wait behind jj; the writer has a mutex of its own, so its
// answer and the command loop's never interleave. A request with no id names nothing to answer,
// and is logged and dropped.
func (m *manager) readWorkspace(ctx context.Context, writer *shimwire.Writer, request shimwire.WorkspaceWork) {
	result, refused := shimwire.AnswerWorkspaceWork(request, func() (string, bool, []string, error) {
		return m.workspaceWork(ctx, request)
	})
	if refused != nil {
		m.logf("launcher: refusing a workspace-work frame: %v", refused)
		return
	}
	result.AllHeads = request.AllHeads && result.OK
	if err := writer.WriteFrame(result); err != nil {
		m.logf("launcher: answer the workspace read %s: %v", request.ID, err)
	}
}

// workspaceWork runs the read in the issue workspace, within the request's budget and the
// container's context: Config.Workspace where a test names one, and otherwise the launcher's own
// working directory, which the pod sets to the issue's workspace. An issue pod's launcher, which
// runs a roles directory and starts each role in namespaces of its own, makes it in the read's own
// namespace (workspaceReadInNamespace), over the cover a role's namespace is built over, so no
// program jj or git runs sees what no role may; what the request asks for, the all-head read of a
// disk a pause holds unused and the merged heads the read leaves out included, crosses to that
// process on its command line (workspaceReadLaunch, WorkspaceRead), and an answer that does not
// affirm the scope that was asked for is no read. A launcher in its single-role form runs its one
// role in its own namespace, where that role already reaches whatever the launcher does, so a
// namespace for the read would hide nothing from it: that launcher reads in its own process, each
// command started through its pid guard, so PID 1's reaper leaves its exit to the command's own
// wait (pidGuard.starter), in a home made for the one read and removed after it.
func (m *manager) workspaceWork(ctx context.Context, request shimwire.WorkspaceWork) (head string, changed bool, work []string, err error) {
	dir := m.cfg.Workspace
	if dir == "" {
		if dir, err = os.Getwd(); err != nil {
			return "", false, nil, fmt.Errorf("launcher: the launcher's working directory, which is the issue's workspace, cannot be read: %w", err)
		}
	}
	budget := time.Duration(request.TimeoutMs) * time.Millisecond
	if m.cfg.RolesDir != "" {
		return workspaceReadInNamespace(ctx, m.guard, m.cfg.MicroVM, roleCoverFor(m.cfg.RolesDir), dir, request.Issue, budget, request.AllHeads, request.MergedHeads)
	}
	home, err := os.MkdirTemp("", "legion-workspace-read-")
	if err != nil {
		return "", false, nil, fmt.Errorf("launcher: make the read's own home: %w", err)
	}
	defer func() { _ = os.RemoveAll(home) }()
	return readWith(ctx, m.guard.starter(), dir, request.Issue, home, budget, request.AllHeads, request.MergedHeads)
}

// workspaceReadLaunch is the command line and the extra environment that run one read in its own
// namespace: this binary's own hidden subcommand, with the cover on the command line from the one
// table role-init's and the deleter's are written from (RoleCover.flags), MicroVMFlag where
// microVM says the pod runs in a GKE Sandbox microVM, --all-heads where the read is the all-head
// read of a disk a pause holds unused, one --merged-head for each of mergedHeads, the final heads
// of the issue's merged pull requests that the read leaves out, the issue whose tasks' working
// copies the read records, the workspace and the budget. A test replaces it with its re-entrant
// helper, since a test binary is not `legion`.
var workspaceReadLaunch = func(cover RoleCover, microVM bool, dir, issue string, budget time.Duration, allHeads bool, mergedHeads []string) (argv, env []string, err error) {
	self, err := os.Executable()
	if err != nil {
		return nil, nil, fmt.Errorf("find this binary: %w", err)
	}
	argv = append([]string{self, "launcher", WorkspaceReadSubcommand}, cover.flags()...)
	if microVM {
		argv = append(argv, "--"+MicroVMFlag)
	}
	if allHeads {
		argv = append(argv, "--all-heads")
	}
	for _, head := range mergedHeads {
		argv = append(argv, "--"+MergedHeadFlag, head)
	}
	return append(argv, "--issue", issue, "--workspace", dir, "--budget-ms", strconv.FormatInt(budget.Milliseconds(), 10)), nil, nil
}

// MergedHeadFlag is the flag of `legion launcher workspace-read` that names one merged head the
// read leaves out, given once for each (workspaceReadLaunch); the command registers it under this
// name (cmd/legion).
const MergedHeadFlag = "merged-head"

// WorkspaceReadArgv is the command line workspaceReadLaunch runs one read with, which the test of
// `legion launcher workspace-read` runs through that command (cmd/legion): a flag written here that
// the command does not register would end every read with its usage.
func WorkspaceReadArgv(cover RoleCover, microVM bool, dir, issue string, budget time.Duration, allHeads bool, mergedHeads []string) ([]string, error) {
	argv, _, err := workspaceReadLaunch(cover, microVM, dir, issue, budget, allHeads, mergedHeads)
	return argv, err
}

// workspaceReadAnswer is what the read's own process writes on its standard output, one JSON
// object: what the read found, with the scope it was made in (AllHeads, which the caller holds to
// what it asked for), or why it was not made.
type workspaceReadAnswer struct {
	Head     string   `json:"head"`
	Changed  bool     `json:"changed"`
	Work     []string `json:"work"`
	AllHeads bool     `json:"allHeads,omitempty"`
	Error    string   `json:"error,omitempty"`
}

// workspaceReadInNamespace makes the read of dir, with the working copies of issue's tasks, in its
// own process and namespaces (WorkspaceRead), the launcher's own child started through guard, so
// PID 1's reaper leaves its exit to this wait, and answers what that process found. microVM is the
// launcher's own Config.MicroVM, which decides the read's namespaces as it decides a role-init's.
// allHeads is the scope the daemon asked for, which the read's own process is told on its command
// line and affirms in its answer: an answer that does not affirm it is no read, so a binary that
// makes the ordinary read in place of the all-head read of a disk a pause holds unused keeps the
// pod rather than passing for that read (the daemon's unusedDiskRefusal). mergedHeads, the final
// heads of the issue's merged pull requests that the read leaves out, cross on the same command
// line (workspaceReadLaunch). The process is bounded by the budget and the setup's own margin
// (workspaceReadSetup). In a gVisor pod its end ends every process of its PID namespace, so a jj or
// a program jj started goes with it. A microVM pod's read has no PID namespace of its own, so the
// launcher holds its user namespace from the start, as it holds a microVM role-init's, and once the
// read has ended kills every process left in that namespace or one nested under it
// (sweepUserNamespace) before it answers: a read whose namespace cannot be held is ended with what
// it started and refused, and one whose processes cannot all be ended is refused, which keeps the
// pod as any read that cannot be made does.
func workspaceReadInNamespace(ctx context.Context, guard *pidGuard, microVM bool, cover RoleCover, dir, issue string, budget time.Duration, allHeads bool, mergedHeads []string) (string, bool, []string, error) {
	attr, err := roleNamespaceAttr(microVM)
	if err != nil {
		return "", false, nil, fmt.Errorf("launcher: the workspace read's own namespace: %w", err)
	}
	argv, extra, err := workspaceReadLaunch(cover, microVM, dir, issue, budget, allHeads, mergedHeads)
	if err != nil {
		return "", false, nil, fmt.Errorf("launcher: the workspace read's own process: %w", err)
	}
	bounded, cancel := context.WithTimeout(ctx, budget+workspaceReadSetup)
	defer cancel()
	cmd := exec.CommandContext(bounded, argv[0], argv[1:]...)
	cmd.Env = mergeEnv(os.Environ(), extra)
	cmd.SysProcAttr = attr
	cmd.WaitDelay = workspaceReadSetup
	stdout, stderr := newAnswerBuffer(workspaceReadAnswerBytes), newAnswerBuffer(workspaceReadAnswerBytes)
	cmd.Stdout, cmd.Stderr = stdout, stderr
	if _, err := guard.start(cmd); err != nil {
		return "", false, nil, fmt.Errorf("launcher: start the workspace read in a namespace of its own: %w", err)
	}
	var user *os.File
	if microVM {
		if user, err = holdRoleNamespace(cmd.Process.Pid); err != nil {
			refusal := fmt.Errorf("launcher: hold the workspace read's user namespace, which the launcher ends the read's processes by: %w", err)
			// The read is ended as a microVM role-init whose namespace cannot be held is.
			if ended := endUnheldRoleInit(cmd.Process.Pid); ended != nil {
				refusal = fmt.Errorf("%w; end the read and the processes it started: %w", refusal, ended)
			}
			_ = cmd.Wait()
			guard.done(cmd.Process.Pid)
			return "", false, nil, refusal
		}
		defer func() { _ = user.Close() }()
	}
	waited := cmd.Wait()
	guard.done(cmd.Process.Pid)
	if user != nil {
		if err := sweepUserNamespace(user); err != nil {
			return "", false, nil, fmt.Errorf("launcher: end the processes the workspace read left: %w", err)
		}
	}
	said := strings.TrimSpace(redact.Read(stderr.buf.String(), true))
	if waited != nil {
		return "", false, nil, fmt.Errorf("launcher: the workspace read's own process ended: %w: %s", waited, said)
	}
	if stdout.over() {
		return "", false, nil, fmt.Errorf("launcher: the workspace read answered %d bytes, more than the %d an answer holds", stdout.written, workspaceReadAnswerBytes)
	}
	var answer workspaceReadAnswer
	if err := json.Unmarshal(stdout.buf.Bytes(), &answer); err != nil {
		return "", false, nil, fmt.Errorf("launcher: the workspace read's answer cannot be read: %w: %s", err, said)
	}
	if answer.Error != "" {
		return "", false, nil, errors.New(answer.Error)
	}
	if answer.AllHeads != allHeads {
		return "", false, nil, fmt.Errorf("launcher: the workspace read answered the read of scope allHeads=%t, not the allHeads=%t this read asked for", answer.AllHeads, allHeads)
	}
	return answer.Head, answer.Changed, answer.Work, nil
}

// answerBuffer keeps what the read's process writes on one of its streams up to limit bytes and
// one byte more, and counts every byte it was given (written), so a process that writes more than
// an answer holds costs the launcher, the pod's PID 1, no more than that and is refused by its
// whole size (over). A write past the limit is taken whole and dropped, so the writer sees no error.
type answerBuffer struct {
	buf     bytes.Buffer
	limit   int
	written int
}

func newAnswerBuffer(limit int) *answerBuffer { return &answerBuffer{limit: limit} }

func (b *answerBuffer) Write(p []byte) (int, error) {
	b.written += len(p)
	if room := b.limit + 1 - b.buf.Len(); room > 0 {
		b.buf.Write(p[:min(len(p), room)])
	}
	return len(p), nil
}

// over is whether the process wrote more than limit bytes.
func (b *answerBuffer) over() bool { return b.written > b.limit }

// WorkspaceRead is `legion launcher workspace-read`'s body: the read's namespace, then the read of
// dir, with the working copies of issue's tasks, within budget, in the scope allHeads names and
// less mergedHeads, the final heads of the issue's merged pull requests, and their ancestors
// (readWith), whose answer it writes to out as one workspaceReadAnswer, the scope it read in among
// it, which the launcher holds to the scope it asked for (workspaceReadInNamespace). It refuses a
// merged head that is not a commit id (workspace.CheckMergedHeads), as it refuses a workspace that
// is no absolute path, before it reads anything. It refuses to run anywhere but where the launcher
// starts it (requireLaunched, told it runs in a microVM pod by microVM): the init of a PID
// namespace of its own, or in a microVM pod a process of the one-uid user namespace the launcher's
// clone makes. Run by hand it would read the workspace with nothing covered. A read that could not
// be made is an answer, the refusal in its Error; a returned error is a process that made no read.
func WorkspaceRead(cover RoleCover, microVM bool, dir, issue string, budget time.Duration, allHeads bool, mergedHeads []string, out io.Writer) error {
	if err := cover.validate("workspace-read"); err != nil {
		return err
	}
	switch {
	case !filepath.IsAbs(dir):
		return fmt.Errorf("workspace-read: the workspace %q is no absolute path", dir)
	case budget <= 0:
		return fmt.Errorf("workspace-read: the budget %s is no budget", budget)
	}
	if err := workspace.CheckMergedHeads(mergedHeads); err != nil {
		return fmt.Errorf("workspace-read: %w", err)
	}
	if err := requireLaunched("workspace-read", microVM); err != nil {
		return err
	}
	home, err := containWorkspaceRead(cover, dir, microVM)
	if err != nil {
		return fmt.Errorf("workspace-read: %w", err)
	}
	answer := workspaceReadAnswer{AllHeads: allHeads}
	answer.Head, answer.Changed, answer.Work, err = readWith(context.Background(), nestedReadStarter, dir, issue, home, budget, allHeads, mergedHeads)
	if err != nil {
		answer = workspaceReadAnswer{Error: err.Error()}
	}
	return json.NewEncoder(out).Encode(answer)
}

// readWith is the read itself: the workspace guards, then the record of the working copy of each
// task of issue (workspace.SnapshotTaskWorkingCopies) and the read of the workspace with the
// image's jj, each command started by start, with an environment of the read's own whose home is
// home, within budget. Where allHeads, it is the read of every head of a disk a project's pause
// holds unused (workspace.ReadAllWork, which runs the image's git too and says what it counts),
// and otherwise the read a role's shim makes (workspace.ReadWork); either leaves out mergedHeads,
// the final heads of the issue's merged pull requests, and their ancestors. The read's own
// namespace starts each command in the role's own unprivileged user namespace (nestedReadStarter,
// in WorkspaceRead); a single-role launcher through its pid guard.
func readWith(ctx context.Context, start procgroup.Starter, dir, issue, home string, budget time.Duration, allHeads bool, mergedHeads []string) (string, bool, []string, error) {
	jj, err := exec.LookPath("jj")
	if err != nil {
		return "", false, nil, fmt.Errorf("launcher: jj is not on PATH (%s); no jj to read the workspace with", os.Getenv("PATH"))
	}
	if err := guardRead(dir); err != nil {
		return "", false, nil, err
	}
	if err := os.WriteFile(filepath.Join(home, readUserConfig), nil, 0o600); err != nil {
		return "", false, nil, fmt.Errorf("launcher: write the read's empty jj configuration: %w", err)
	}
	bounded, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	started, env := time.Now(), launcherReadEnv(home)
	runIn := func(at string, args ...string) (string, error) {
		return workspace.RunCommand(bounded, start, budget, started, env, at, nil, args)
	}
	if err := workspace.SnapshotTaskWorkingCopies(runIn, jj, dir, issue, guardRead, launcherReadConfig...); err != nil {
		return "", false, nil, err
	}
	run := func(args ...string) (string, error) { return runIn(dir, args...) }
	if allHeads {
		return workspace.ReadAllWork(run, jj, dir, mergedHeads, launcherReadConfig...)
	}
	return workspace.ReadWork(run, jj, dir, mergedHeads, launcherReadConfig...)
}

// guardRead runs the workspace guards (workspace.GuardJJ) on a working copy the read runs jj in,
// the issue's or a task's, and answers their refusal as the read's.
func guardRead(dir string) error {
	if err := workspace.GuardJJ(dir); err != nil {
		return fmt.Errorf("launcher: the workspace guards refuse the read: %w", err)
	}
	return nil
}
