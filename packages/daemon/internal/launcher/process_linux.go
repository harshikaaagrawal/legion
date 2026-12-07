//go:build linux

package launcher

import (
	"cmp"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"slices"
	"strconv"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// descendant is one process of a microVM role-init's subtree as one listing of /proc read it: its
// pid, its parent's, how many steps its parent chain takes to reach role-init (1 for a child of
// role-init's), and whether it is live (liveTask).
type descendant struct {
	pid, parent, depth int
	live               bool
}

// roleDescendants is every process of the container's /proc whose parent chain reaches self, a
// microVM role-init: the role's processes while role-init lives, since as their child subreaper it
// is handed every orphan of theirs and none can leave its subtree (roleInit). It is one listing,
// each process's stat read once (statStateParentAndGroup), and a process whose stat cannot be
// read, gone between the listing and the read, is in no answer. The answer is in the order
// descendantsIn gives it, every process after its ancestors.
func roleDescendants(self int) ([]descendant, error) {
	pids, err := procPIDs("/proc")
	if err != nil {
		return nil, fmt.Errorf("list the role's processes: %w", err)
	}
	read := make(map[int]descendant, len(pids))
	for _, pid := range pids {
		if state, ppid, _, ok := statStateParentAndGroup("/proc", pid); ok {
			read[pid] = descendant{pid: pid, parent: ppid, live: liveTask("/proc", pid, state) != 0}
		}
	}
	return descendantsIn(read, self), nil
}

// descendantsIn is every process of read, one listing by pid, whose parent chain reaches self,
// each with its depth below self, ordered by depth and then by pid, so every process comes after
// all of its ancestors. A chain is followed for at most as many steps as the listing holds
// processes, so no reading of a parent in between can make it loop.
//
// The order is what a stop sent process by process needs (signalDescendants): each process's
// SIGTERM is pending before any of its children's is sent, so a process that starts a child again
// when one ends — a shell's loop that traps SIGTERM — has its own signal in hand before it can see
// that child end, and starts no child the stop never reaches. kill(-1), a gVisor role's stop,
// holds every fork back until it has signalled every process. A process the role starts after the
// listing for any other reason is not signalled, and the kill at role-init's end ends it
// (killDescendants).
func descendantsIn(read map[int]descendant, self int) []descendant {
	var found []descendant
	for _, process := range read {
		at, depth := process.parent, 1
		for ; at > 1 && at != self && depth <= len(read); depth++ {
			at = read[at].parent
		}
		if at == self && process.pid != self {
			process.depth = depth
			found = append(found, process)
		}
	}
	slices.SortFunc(found, func(a, b descendant) int {
		return cmp.Or(cmp.Compare(a.depth, b.depth), cmp.Compare(a.pid, b.pid))
	})
	return found
}

// descends reads pid's parent chain afresh, a stat at a time, and reports whether it reaches
// ancestor within steps: the check signalDescendant makes once it holds a pidfd on pid.
func descends(pid, ancestor, steps int) bool {
	for at := pid; steps > 0; steps-- {
		_, ppid, _, ok := statStateParentAndGroup("/proc", at)
		switch {
		case !ok:
			return false
		case ppid == ancestor:
			return true
		case ppid <= 1:
			return false
		}
		at = ppid
	}
	return false
}

// signalDescendant sends sig to pid, a descendant of self's in an earlier listing of steps
// processes (signalThroughPidfd), once a fresh reading of its parent chain still reaches self.
func signalDescendant(self, pid, steps int, sig syscall.Signal) error {
	return signalThroughPidfd(pid, sig, "signal", func() (bool, error) { return descends(pid, self, steps), nil })
}

// signalThroughPidfd sends sig to pid through a pidfd opened on it, and only once still, a fresh
// reading made after the open, says pid is still the process the caller listed: a descendant of
// role-init's (signalDescendant), or a process of the role's user namespace (sweepUserNamespace).
// The pidfd names the process that held the number at the open and no other, so what the reading
// finds is that process, or a process that has taken the number since that one exited, which the
// signal through the pidfd then cannot reach: a number the kernel handed to a process outside the
// role since the listing is never signalled. The signal reaches the whole thread group, a leader
// that has exited ahead of its other threads included. A process gone before the open, or before
// the signal, is passed over; a reading that fails is answered, and so is a refused signal, which
// verb names.
func signalThroughPidfd(pid int, sig syscall.Signal, verb string, still func() (bool, error)) error {
	fd, err := unix.PidfdOpen(pid, 0)
	if errors.Is(err, unix.ESRCH) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("open role process %d: %w", pid, err)
	}
	defer unix.Close(fd)
	if listed, err := still(); err != nil || !listed {
		return err
	}
	if err := unix.PidfdSendSignal(fd, sig, nil, 0); err != nil && !errors.Is(err, unix.ESRCH) {
		return fmt.Errorf("%s role process %d: %w", verb, pid, err)
	}
	return nil
}

// signalDescendants sends sig to every live descendant of self's, a microVM role-init, once, each
// through its own pidfd (signalDescendant), every process after its ancestors (descendantsIn).
// Every process is tried: the first failure is answered once the rest have had their signal.
func signalDescendants(self int, sig syscall.Signal) error {
	listed, err := roleDescendants(self)
	if err != nil {
		return err
	}
	var first error
	for _, process := range listed {
		if !process.live {
			continue
		}
		if err := signalDescendant(self, process.pid, len(listed)+1, sig); err != nil && first == nil {
			first = err
		}
	}
	return first
}

// reapDescendants is a microVM role-init's reap pass: it reaps each exited child of self's and
// answers whether a live descendant is left, from one listing (roleDescendants). Each child is
// reaped by its own pid, so no clone that sends no SIGCHLD is ever reaped (reapListed).
func reapDescendants(self int) (bool, error) {
	listed, err := roleDescendants(self)
	if err != nil {
		return false, err
	}
	remaining := false
	for _, process := range listed {
		if process.parent == self && !process.live {
			if _, err := syscall.Wait4(process.pid, nil, syscall.WNOHANG, nil); err != nil && !errors.Is(err, syscall.ECHILD) && !errors.Is(err, syscall.EINTR) {
				return false, fmt.Errorf("reap role process %d: %w", process.pid, err)
			}
		}
		remaining = remaining || process.live
	}
	return remaining, nil
}

// killDescendants is a microVM role-init's end: SIGKILL to every live descendant through its
// pidfd, a reap, and again every namespaceReapPoll until role-init has no descendant at all, a
// zombie included, so nothing of the role outlives role-init's own exit, which the launcher reads
// as the generation's end. A process that leaves the subtree cannot: an orphan comes to role-init,
// its subreaper, and is killed and reaped here. A listing it cannot read, or a kill it cannot
// send, ends it, logged once, and the launcher's sweep after role-init's exit ends what is left
// (manager.wait).
func killDescendants(cfg RoleInitConfig, self int) {
	for {
		listed, err := roleDescendants(self)
		if err != nil {
			roleLogf(cfg, "role-init: %v", err)
			return
		}
		if len(listed) == 0 {
			return
		}
		for _, process := range listed {
			if !process.live {
				continue
			}
			if err := signalDescendant(self, process.pid, len(listed)+1, syscall.SIGKILL); err != nil {
				roleLogf(cfg, "role-init: %v", err)
				return
			}
		}
		if _, err := reapDescendants(self); err != nil {
			roleLogf(cfg, "role-init: %v", err)
			return
		}
		time.Sleep(namespaceReapPoll)
	}
}

// endUnheldRoleInit is the launcher's end of a microVM role-init whose user namespace it could not
// hold, so no sweep could find its role's processes once role-init is gone (manager.start). It
// stops role-init first, so role-init starts nothing more, and, while role-init still stands as
// their child subreaper, sends SIGKILL to every live descendant of its through a pidfd
// (signalDescendant), again every namespaceReapPoll until a listing finds none live: a killed
// process forks nothing, and one forked before its parent's kill comes to role-init and is listed
// next. Then it kills role-init, whose exit the caller reaps; the zombies it leaves come to the
// launcher's orphan reaper. Role-init is killed whatever the listing answered, and a listing or a
// kill that fails is answered.
func endUnheldRoleInit(roleInit int) error {
	var ended error
	if err := syscall.Kill(roleInit, syscall.SIGSTOP); err != nil {
		ended = fmt.Errorf("stop role-init %d: %w", roleInit, err)
	}
	for ended == nil {
		listed, err := roleDescendants(roleInit)
		if err != nil {
			ended = err
			break
		}
		live := false
		for _, process := range listed {
			if !process.live {
				continue
			}
			live = true
			if err := signalDescendant(roleInit, process.pid, len(listed)+1, syscall.SIGKILL); err != nil {
				ended = err
				break
			}
		}
		if !live {
			break
		}
		time.Sleep(namespaceReapPoll)
	}
	if err := syscall.Kill(roleInit, syscall.SIGKILL); err != nil {
		return errors.Join(ended, fmt.Errorf("kill role-init %d: %w", roleInit, err))
	}
	return ended
}

// namespaceParent opens the parent of the user namespace file holds (NS_GET_PARENT, _IO(0xb7, 0x2)
// in include/uapi/linux/nsfs.h). The kernel refuses it, with EPERM, for a parent outside the
// caller's own user namespace and those under it.
func namespaceParent(file *os.File) (*os.File, error) {
	fd, err := unix.IoctlRetInt(int(file.Fd()), unix.NS_GET_PARENT)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), "parent user namespace"), nil
}

// sameStat says whether two namespace stats are of one namespace: the same inode of the same
// namespace filesystem.
func sameStat(a, b unix.Stat_t) bool { return a.Dev == b.Dev && a.Ino == b.Ino }

// walkUserNamespaces calls each with the stat of the user namespace file holds and then of each
// parent of it NS_GET_PARENT opens for this process (namespaceParent), from the namespace itself
// up, until each answers true, the kernel refuses a parent with EPERM, which it does above this
// process's own user namespace, or it has read 33, more than the 32 levels of user namespaces the
// kernel allows; it answers whether each answered true. Any other failure is an error, which what
// names the namespace in: a namespace it cannot read, and a parent the kernel refuses otherwise, as
// gVisor does with ENOTTY. file stays open, and every parent the walk opens is closed.
func walkUserNamespaces(file *os.File, what string, each func(unix.Stat_t) bool) (bool, error) {
	current := file
	defer func() {
		if current != file {
			_ = current.Close()
		}
	}()
	for range 33 {
		var stat unix.Stat_t
		if err := unix.Fstat(int(current.Fd()), &stat); err != nil {
			return false, fmt.Errorf("read %s: %w", what, err)
		}
		if each(stat) {
			return true, nil
		}
		parent, err := namespaceParent(current)
		if errors.Is(err, unix.EPERM) {
			return false, nil
		}
		if err != nil {
			return false, fmt.Errorf("read the parent of %s: %w", what, err)
		}
		if current != file {
			_ = current.Close()
		}
		current = parent
	}
	return false, nil
}

// inUserNamespace reports whether the live process at pid runs in the user namespace role, a
// stat of its namespace file, or in one nested under it: the namespace its user namespace link
// opens, or one of the parents above it (walkUserNamespaces), up to the first the kernel refuses
// with EPERM, which is above this process's own. The link is the process's own, or, where its
// thread-group leader has exited ahead of its other threads, a live thread's
// (/proc/<pid>/task/<tid>/ns/user, liveTask): a process lives while any of its threads does. A
// process that is gone, one with no live thread, and one whose namespace the kernel will not show
// this process (EACCES, EPERM) are in none. Any other refusal is an error: a process whose
// namespace cannot be read, for want of a descriptor say, may be the role's, and a kernel that
// answers NS_GET_PARENT with ENOTTY, as gVisor does, cannot say which processes are in a nested
// namespace; a sweep that took either for no is one that leaves them running.
func inUserNamespace(pid int, role unix.Stat_t) (bool, error) {
	state, _, _, ok := statStateParentAndGroup("/proc", pid)
	if !ok {
		return false, nil
	}
	task := liveTask("/proc", pid, state)
	if task == 0 {
		return false, nil
	}
	link := "/proc/" + strconv.Itoa(pid) + "/ns/user"
	if task != pid {
		link = "/proc/" + strconv.Itoa(pid) + "/task/" + strconv.Itoa(task) + "/ns/user"
	}
	file, err := os.Open(link)
	switch {
	case errors.Is(err, fs.ErrNotExist), errors.Is(err, syscall.ESRCH), errors.Is(err, fs.ErrPermission):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("open the user namespace of process %d: %w", pid, err)
	}
	defer func() { _ = file.Close() }()
	return walkUserNamespaces(file, "the user namespace of process "+strconv.Itoa(pid), func(each unix.Stat_t) bool { return sameStat(each, role) })
}

// sweepUserNamespace is the launcher's end of a microVM pod's role: SIGKILL to every process whose
// user namespace is user's, the namespace the launcher cloned role-init into, or one nested under
// it, role-init included, and again every namespaceReapPoll until a listing of /proc finds none
// left live. No process of the role can leave that subtree: a process can leave its process
// group, its session, its mount and its IPC namespace, and can only make user namespaces under its
// own. The launcher owns user, so it may read the namespace of every process in it, and every
// process outside it is in another role's, the launcher's own or one above, which the walk stops
// at (inUserNamespace). Each is signalled through a pidfd opened on it, and only once a reading of
// its namespace made after the open still places it in user's subtree (signalThroughPidfd), so a
// number the kernel has handed to a process outside the role is never signalled. user is held
// open for the whole sweep, so no namespace made since takes its number. The processes it kills
// that reparented to the launcher, PID 1 of the container, are reaped by its orphan reaper
// (reapOrphans), and the zombies they leave meanwhile are no process of the role's. A pass that
// could not place a process kills every process it did place and then answers the first such
// failure, since no later pass could say the role is gone.
func sweepUserNamespace(user *os.File) error {
	var role unix.Stat_t
	if err := unix.Fstat(int(user.Fd()), &role); err != nil {
		return fmt.Errorf("read the role's user namespace: %w", err)
	}
	self := os.Getpid()
	for {
		pids, err := procPIDs("/proc")
		if err != nil {
			return fmt.Errorf("list the role's processes: %w", err)
		}
		found := false
		var unplaced error
		for _, pid := range pids {
			if pid == self {
				continue
			}
			in, err := inUserNamespace(pid, role)
			if err != nil {
				unplaced = cmp.Or(unplaced, err)
				continue
			}
			if !in {
				continue
			}
			found = true
			if err := signalThroughPidfd(pid, syscall.SIGKILL, "kill", func() (bool, error) { return inUserNamespace(pid, role) }); err != nil {
				return err
			}
		}
		if unplaced != nil {
			return unplaced
		}
		if !found {
			return nil
		}
		time.Sleep(namespaceReapPoll)
	}
}
