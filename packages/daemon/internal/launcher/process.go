package launcher

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/sjawhar/legion/daemon/internal/procgroup"
)

// A gVisor pod's role-init is PID 1 in its role's private PID namespace. kill(-1) there includes
// setsid/daemonized descendants but cannot reach another role. A microVM pod's role-init has no
// PID namespace of its own and signals its descendants one by one instead (signalDescendants).
// Standalone host invocations keep their existing process-group scope; they must never signal the
// host's whole process population.
func signalGeneration(pid int, sig syscall.Signal) error {
	target := -pid
	if os.Getpid() == 1 {
		target = -1
	}
	if err := syscall.Kill(target, sig); err != nil && !errors.Is(err, syscall.ESRCH) {
		return fmt.Errorf("signal role processes: %w", err)
	}
	return nil
}

// procPIDs is every process the /proc mounted at root names, in the order os.ReadDir answers
// them: /proc names a process by its decimal pid, so a numeric entry is a process and nothing
// else there is one. The error is os.ReadDir's own, for each caller to word as its own failure,
// and each keeps whatever further filtering it does of the pids.
func procPIDs(root string) ([]int, error) {
	entries, err := os.ReadDir(root)
	if err != nil {
		return nil, err
	}
	pids := make([]int, 0, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		if name == "" || name[0] < '0' || name[0] > '9' {
			continue
		}
		pid, err := strconv.Atoi(name)
		if err != nil {
			continue
		}
		pids = append(pids, pid)
	}
	return pids, nil
}

// namespaceProcesses is one listing of the /proc of PID 1's namespace, split by the guard's
// children, so what a pass spares and what it signals or reaps come from the same read: a process
// a held child forks after it is in neither, rather than in the second and not the first.
type namespaceProcesses struct {
	pids []int
	// spared is the guard's children and every process of theirs: a descendant by its parent
	// chain (a held child's own children, as the install's --help run starts python), or a member
	// of a process group a held child leads (procgroup.Configure gives each of the launcher's
	// guarded commands one).
	spared map[int]bool
	// others is every process of the listing but PID 1 and the spared whose stat was read; one
	// whose stat could not be read, gone in between, is in neither.
	others []int
}

// listNamespace is one listing of the /proc mounted at root, split by held (namespaceProcesses).
// With nothing held it reads no process's stat: spared is empty and others is every pid but 1.
func listNamespace(root string, held []int) (namespaceProcesses, error) {
	pids, err := procPIDs(root)
	if err != nil {
		return namespaceProcesses{}, err
	}
	listed := namespaceProcesses{pids: pids, spared: make(map[int]bool, len(held))}
	for _, pid := range held {
		listed.spared[pid] = true
	}
	if len(held) == 0 {
		for _, pid := range pids {
			if pid > 1 {
				listed.others = append(listed.others, pid)
			}
		}
		return listed, nil
	}
	parent := make(map[int]int, len(pids))
	for _, pid := range pids {
		_, ppid, pgid, ok := statStateParentAndGroup(root, pid)
		if !ok {
			continue
		}
		parent[pid] = ppid
		if listed.spared[pgid] {
			listed.spared[pid] = true
		}
	}
	for _, pid := range pids {
		for ancestor, steps := parent[pid], 0; ancestor > 1 && steps < len(pids); ancestor, steps = parent[ancestor], steps+1 {
			if listed.spared[ancestor] {
				listed.spared[pid] = true
				break
			}
		}
	}
	for _, pid := range pids {
		if _, read := parent[pid]; read && pid > 1 && !listed.spared[pid] {
			listed.others = append(listed.others, pid)
		}
	}
	return listed, nil
}

// statStateParentAndGroup is pid's state, parent and process group, as /proc/<pid>/stat holds them
// after the command name, which may itself hold spaces and parentheses, so the fields are read from
// after its last `)`: state, ppid, pgrp.
func statStateParentAndGroup(root string, pid int) (state string, ppid, pgid int, ok bool) {
	stat, err := os.ReadFile(root + "/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		return "", 0, 0, false
	}
	end := strings.LastIndexByte(string(stat), ')')
	if end < 0 {
		return "", 0, 0, false
	}
	fields := strings.Fields(string(stat[end+1:]))
	if len(fields) < 3 {
		return "", 0, 0, false
	}
	ppid, errParent := strconv.Atoi(fields[1])
	pgid, errGroup := strconv.Atoi(fields[2])
	return fields[0], ppid, pgid, errParent == nil && errGroup == nil
}

// exitedState reports whether a /proc stat's state is a task that has exited: a zombie (Z), or
// one being reaped (X).
func exitedState(state string) bool { return state == "Z" || state == "X" }

// liveTask is a task of the process at pid, in the /proc mounted at root, that has not exited, 0
// when none has not: pid itself where its own stat's state, leader, says it runs, and else the
// first other thread of its thread group whose /proc/<pid>/task/<tid>/stat says it runs. A
// process lives while any of its threads does, and Linux shows its thread-group leader as a
// zombie from the leader's own exit until its last thread's, so a leader's state alone would read
// a process whose other threads still run as gone: a drain would end early, and a kill and a
// sweep would pass it over.
func liveTask(root string, pid int, leader string) int {
	if !exitedState(leader) {
		return pid
	}
	tasks := root + "/" + strconv.Itoa(pid) + "/task"
	entries, err := os.ReadDir(tasks)
	if err != nil {
		return 0
	}
	for _, entry := range entries {
		tid, err := strconv.Atoi(entry.Name())
		if err != nil || tid == pid {
			continue
		}
		if state, _, _, ok := statStateParentAndGroup(tasks, tid); ok && !exitedState(state) {
			return tid
		}
	}
	return 0
}

// pidGuard holds the pids of the launcher's own children that are no generation's, so a reap of
// PID 1's leaves each exit to the wait that started it (pidGuard.reapOrphans: the orphan reaper's
// passes, which skip them as they skip a manager's generation; pidGuard.reap: the controller pod's
// drain). A pid is recorded as its process starts, under the lock every reap holds for its whole
// pass, so no pass can read /proc between a child's start and its record. Every child the
// launcher's process starts and waits for itself, but a generation, starts here: the test
// database's script (runTestPG), the leak-check install's run of the check (checkInstall), each
// cache trimmer sweep's deleter (startContainedRemover), the curl of a TLS handshake timeout's
// record (tlstimeout.Recorder.Start), the metadata endpoint's and the session proxy's, the
// workspace read (workspaceReadInNamespace) and each pack's init (gitLockSweep.pack, through
// procgroup.Run).
// TestEveryChildTheLaunchersProcessWaitsForStartsWhereNoReapTakesIt reads every start that process
// reaches.
type pidGuard struct {
	mu   sync.Mutex
	pids map[int]bool
}

// start runs cmd and answers its pid, recorded as the launcher's own.
func (g *pidGuard) start(cmd *exec.Cmd) (int, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := cmd.Start(); err != nil {
		return 0, err
	}
	pid := cmd.Process.Pid
	if g.pids == nil {
		g.pids = map[int]bool{}
	}
	g.pids[pid] = true
	return pid, nil
}

// done forgets pid once its own wait has read its exit.
func (g *pidGuard) done(pid int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.pids, pid)
}

// starter is start and done as a procgroup.Starter, for the launcher's own children that run
// through a package that takes one: the leak-check install's run of the check
// (leakguard.InstallServed), the curl of a TLS handshake timeout's record
// (tlstimeout.Recorder.Start: newMetadataServer, sessionproxy.Config.StartCurl), a single-role
// launcher's workspace read (readWith) and each pack's init (gitLockSweep.pack, through
// procgroup.Run). Its start takes the guard's lock alone, as start does.
func (g *pidGuard) starter() procgroup.Starter {
	return func(cmd *exec.Cmd) (func(), error) {
		pid, err := g.start(cmd)
		if err != nil {
			return nil, err
		}
		return func() { g.done(pid) }, nil
	}
}

// held are the pids the reaper must skip. The caller holds the guard's lock for the whole pass.
func (g *pidGuard) held() []int {
	pids := make([]int, 0, len(g.pids))
	for pid := range g.pids {
		pids = append(pids, pid)
	}
	return pids
}

// reap is the controller pod's drain's pass (cleanExitedGeneration): reapNamespace's, leaving the
// guard's children to their own waits, under the guard's lock for the whole pass, and answering
// whether any other process of the namespace is left that is none of the guard's children's
// (listNamespace): their descendants and group members are not counted, so the drain waits for no
// process of a held child's, though an exited one PID 1 adopted is reaped, since no other wait
// reads it.
func (g *pidGuard) reap() (bool, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	held := g.held()
	listed, err := listNamespace("/proc", held)
	if err != nil {
		return false, fmt.Errorf("list role namespace processes: %w", err)
	}
	return reapListed(listed.pids, held, listed.spared)
}

// reapOrphans is the orphan reaper's pass (reapOrphans): it reaps what reap reaps, every exited
// process of the namespace but the guard's children and skip's, under the guard's lock for the
// whole pass, and needs no answer of what is left, so it reads no process's stat to classify it.
func (g *pidGuard) reapOrphans(skip ...int) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	_, err := reapNamespace(append(g.held(), skip...)...)
	return err
}

// signalNamespace sends sig to every process of PID 1's namespace but PID 1 and the guard's
// children with theirs (listNamespace), which the controller pod's drain leaves to finish and to
// their own waits. While the guard holds nothing it is kill(-1), which reaches every process at
// once, a setsid or daemonized one included; while it holds a child the signal goes process by
// process to the others of one listing (signalEach), under the guard's lock, so no guarded child
// starts between the read of /proc and the signals, and a process a held child forks after the
// read is not signalled.
func (g *pidGuard) signalNamespace(sig syscall.Signal) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	held := g.held()
	if len(held) == 0 {
		return signalGeneration(0, sig)
	}
	listed, err := listNamespace("/proc", held)
	if err != nil {
		return fmt.Errorf("list role namespace processes: %w", err)
	}
	return signalEach(listed.others, sig, syscall.Kill)
}

// signalEach sends sig to each of pids with kill, as kill(-1) would: a process that is gone
// (ESRCH) or that this process may not signal (EPERM) is passed over, since kill(-1) also signals
// every process it may and leaves the rest, and any other error ends the signals with it.
func signalEach(pids []int, sig syscall.Signal, kill func(int, syscall.Signal) error) error {
	for _, pid := range pids {
		if err := kill(pid, sig); err != nil && !errors.Is(err, syscall.ESRCH) && !errors.Is(err, syscall.EPERM) {
			return fmt.Errorf("signal role process %d: %w", pid, err)
		}
	}
	return nil
}

// reapNamespace leaves each process of skip, a direct child exec.Cmd.Wait reads, to that wait.
// Every other adopted child belongs to PID 1; Wait4 with WNOHANG reaps exited orphans without
// delaying a resident worker's next turn, and never takes the exit status a generation's own wait
// reports. It answers whether any process of the namespace is left but PID 1 and skip's.
func reapNamespace(skip ...int) (bool, error) {
	pids, err := procPIDs("/proc")
	if err != nil {
		return false, fmt.Errorf("list role namespace processes: %w", err)
	}
	return reapListed(pids, skip, nil)
}

// reapListed is reapNamespace over pids, one listing of /proc, that answers whether a process is
// left that is neither in skip nor in uncounted, which it reaps all the same.
func reapListed(pids, skip []int, uncounted map[int]bool) (bool, error) {
	remaining := false
	for _, pid := range pids {
		if pid <= 1 || slices.Contains(skip, pid) {
			continue
		}
		// No __WCLONE or __WALL: a child that sends no SIGCHLD when it exits, such as the clone
		// Go's os package makes to probe for pidfd support (CLONE_VFORK|CLONE_PIDFD, no exit
		// signal, waited with WCLONE), is never one this reaps.
		reaped, err := syscall.Wait4(pid, nil, syscall.WNOHANG, nil)
		if err != nil && !errors.Is(err, syscall.ECHILD) && !errors.Is(err, syscall.ESRCH) && !errors.Is(err, syscall.EINTR) {
			return false, fmt.Errorf("reap role process %d: %w", pid, err)
		}
		remaining = remaining || (reaped != pid && !uncounted[pid])
	}
	return remaining, nil
}

// reapOrphans is PID 1's reaper: on every SIGCHLD it reaps each exited process of the container's
// PID namespace but the generations its managers run, whose exits their own waits read, and the
// launcher's own children (the test database's script, the put-back's jj and git, the leak-check
// install's run of the check and each sweep's deleter, pidGuard), whose exits their own waits read
// too. Every manager's lock and then the guard's are held across the pass (pidGuard.reapOrphans),
// and a manager records its generation's pid under its lock as it starts it, as the guard records
// its child's, so the reaper never waits on a process it has not seen yet. In the controller's pod
// a pass that fails leaves the role's namespace unobservable, so the launcher fails its container
// loudly. In an issue pod's container the container's /proc still lists every role's processes,
// since a gVisor role's PID namespace is nested in it and a microVM role has none of its own, but
// none is the launcher's child except each role's role-init and the launcher's own held children,
// which the pass skips: the rest are their role-init's to reap, and Wait4 on them answers ECHILD,
// until a microVM role-init ends before its role's processes do, which then come to PID 1 and are
// reaped here once the launcher's sweep has killed them (sweepUserNamespace). So a failed pass
// costs no role anything, and it is logged and the next pass tries again.
func reapOrphans(ctx context.Context, signals <-chan os.Signal, managers []*manager, guard *pidGuard) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-signals:
			var skip []int
			for _, m := range managers {
				m.mu.Lock()
				if m.child != nil {
					skip = append(skip, m.child.pid)
				}
			}
			err := guard.reapOrphans(skip...)
			for _, m := range managers {
				m.mu.Unlock()
			}
			switch {
			case err == nil:
			case !managers[0].namespaced:
				panic(err)
			default:
				managers[0].log.linef("launcher: %v", err)
			}
		}
	}
}

// namespaceReapPoll is how often a wait for a role's processes to go asks again: the span between
// two passes of cleanExitedGeneration, of runRoleShim's drain, of killDescendants and of
// sweepUserNamespace. Ten milliseconds, because what each wait is there for is a git or a jj that
// leaves on its SIGTERM in milliseconds. A pass is a read of /proc and what it reads of each
// process, short enough that a teardown is not held past what its processes need, and cheap
// enough to run for the whole of a deadline nothing answers inside.
const namespaceReapPoll = 10 * time.Millisecond

// Cleanup finishes before the exit is reported, credentials are removed or a new generation is
// admitted. A namespace whose processes cannot be observed is not safe to reuse: fail the launcher
// loudly so Kubernetes replaces this container rather than reporting a false completed stop. Only
// the single-role form runs it; an issue pod's roles end with their own namespace's init. It
// leaves the launcher's own children, with their descendants and process groups, alone: its
// SIGTERM and SIGKILL do not reach them (pidGuard.signalNamespace), its reap passes leave their
// exits to their own waits, and it waits for none of them (pidGuard.reap). None can run then
// today, since in the controller's pod the leak-check install runs before the first start; the
// drain leaves them alone all the same, so a step that one day runs then keeps its child.
func (m *manager) cleanExitedGeneration() {
	if os.Getpid() != 1 {
		return
	}
	if err := m.guard.signalNamespace(syscall.SIGTERM); err != nil {
		panic(err)
	}
	deadline := time.Now().Add(m.cfg.StopGrace)
	for {
		remaining, err := m.guard.reap()
		if err != nil {
			panic(err)
		}
		if !remaining {
			return
		}
		// Past the grace every pass kills what is left again: a signal sent process by process
		// (signalNamespace, while the guard holds a child) misses a process forked after the read
		// of /proc it went by, which the next pass finds.
		if !time.Now().Before(deadline) {
			if err := m.guard.signalNamespace(syscall.SIGKILL); err != nil {
				panic(err)
			}
		}
		time.Sleep(namespaceReapPoll)
	}
}

// signalChild reaches one generation. In the controller's pod the generation is a process group
// of the container's own namespace, so the signal goes to the group. In an issue pod the
// generation is role-init, the first process of the role's own namespaces: the signal goes to it
// alone, through its own process handle, and it forwards a stop to every process of the role. A
// gVisor pod's role-init, killed, takes the whole PID namespace with it; a microVM pod's has none,
// and the launcher's kill of a microVM role is its sweep instead (endGeneration). A generation its
// wait has already reaped is done: the handle reaches nothing then, where its pid could name
// another role's role-init by now.
func (m *manager) signalChild(active *child, sig syscall.Signal) error {
	if !m.namespaced {
		return signalGeneration(active.pid, sig)
	}
	if err := active.process.Signal(sig); err != nil && !errors.Is(err, os.ErrProcessDone) && !errors.Is(err, syscall.ESRCH) {
		return fmt.Errorf("signal role %s: %w", m.role, err)
	}
	return nil
}

// endGeneration stops active's child: SIGTERM, then a kill once grace is over. The first stop's
// end of grace is recorded (child.stopBy), which bounds a Claude Code keeper's last save (wait).
// The kill is first the sweep of the role's user namespace, role-init included (child.sweep),
// which is what kills a microVM pod's role, whose role-init has no PID namespace to take the
// role's processes with it, and does nothing where the launcher holds no namespace to sweep; then
// SIGKILL to the generation (signalChild). A sweep that fails still has the generation killed and
// waited for, and its failure is the answer.
func (m *manager) endGeneration(active *child, grace time.Duration) error {
	m.mu.Lock()
	if active.stopBy.IsZero() {
		active.stopBy = time.Now().Add(grace)
	}
	m.mu.Unlock()
	if err := m.signalChild(active, syscall.SIGTERM); err != nil {
		return err
	}
	select {
	case <-active.done:
		return nil
	case <-time.After(grace):
	}
	var swept error
	if err := active.sweep(); err != nil {
		swept = fmt.Errorf("end role %s: %w", m.role, err)
	}
	if err := m.signalChild(active, syscall.SIGKILL); err != nil {
		return errors.Join(swept, err)
	}
	<-active.done
	return swept
}
