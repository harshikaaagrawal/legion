package launcher

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"

	"github.com/sjawhar/legion/daemon/internal/claudelaunch"
	"github.com/sjawhar/legion/daemon/internal/lookpath"
	"github.com/sjawhar/legion/daemon/internal/memoryguard"
	"github.com/sjawhar/legion/daemon/internal/sessionproxy"
	"github.com/sjawhar/legion/daemon/internal/shimwire"
)

// ptraceScopeFile is Yama's ptrace_scope, which says which processes may attach to another with
// ptrace. A test points it at a file of its own.
var ptraceScopeFile = "/proc/sys/kernel/yama/ptrace_scope"

// peerProc is the /proc that a generation's session peer check reads the process table from
// (sessionPeer). A test points it at a fake /proc.
var peerProc = "/proc"

// launcherExecutable is the launcher's own executable, which a role's shim runs (roleShim), as
// /proc/self/exe names it. A test that runs its role's shim from a copy of its binary, outside
// the /tmp that role-init covers, answers that copy instead.
var launcherExecutable = func() (string, error) { return os.Readlink("/proc/self/exe") }

// requireTraceScope refuses a gVisor pod's generation that would use the session writer token
// unless Yama's ptrace_scope (ptraceScopeFile) reads an integer of 1 or more. The session peer
// check admits the agent's own process and no descendant of it. That holds only while no
// descendant can act as the agent: take its admitted connection (pidfd_getfd), read or write its
// memory (/proc/<pid>/mem, process_vm_writev) or trace it. Each of these needs ptrace attach
// access, and a scope of 1 or more refuses that access to a descendant. A scope of 0, a file that
// cannot be read and text that is not an integer each leave that open, so each refuses the start.
// The error names the file and what it read. A microVM guest has no Yama, and there the check
// refuses an agent that is still dumpable in its place (sessionPeer.requireNotDumpable).
func requireTraceScope() error {
	raw, err := os.ReadFile(ptraceScopeFile)
	if err != nil {
		return fmt.Errorf("the session writer token needs %s to read 1 or more, and it cannot be read: %v", ptraceScopeFile, err)
	}
	text := strings.TrimSpace(string(raw))
	if scope, err := strconv.Atoi(text); err != nil || scope < 1 {
		return fmt.Errorf("the session writer token needs %s to read 1 or more, and it reads %q:"+
			" a process of the role could then trace the agent and use its connection to the session database", ptraceScopeFile, text)
	}
	return nil
}

// PiLegionRoot is the packed pi-legion the worker image carries, this launcher's own release,
// whose package.json names its extension, skills and the daemon API contract it speaks: the root
// every pod loads Legion's extension from (internal/runtime/sandbox's legionPlugin).
const PiLegionRoot = "/opt/legion/pi-legion"

// AgentPreloadModule is pi-legion's preload module, which makes a microVM role's agent not
// dumpable (packages/pi-legion/preload/not-dumpable.ts), at the path the worker image carries it
// under PiLegionRoot.
const AgentPreloadModule = PiLegionRoot + "/preload/not-dumpable.ts"

// agentPreloadEnv is what a generation of this launcher is told of the agent's preload. Where the
// generation runs under role-init in a microVM pod (preloads), shimwire.AgentPreloadVariable names
// AgentPreloadModule, over whatever the start command carried, and the role's shim hands the module
// to the agent's exec alone (shimwire.PreloadedAgentEnv), so the agent is not dumpable before its
// first connection to the session socket: a microVM guest has no Yama, and the session peer check
// refuses an agent that is still dumpable in its place (sessionPeer.requireNotDumpable). Anywhere
// else, a gVisor pod and the controller's single-role form, the variable is taken out of the
// environment, so a value the daemon's start command or the launcher's own environment carried
// preloads nothing. shimwire.NotDumpableParentVariable is the shim's to set, and is taken out in
// both.
func agentPreloadEnv(env []string, preloads bool) []string {
	env = shimwire.WithoutEnv(env, shimwire.AgentPreloadVariable, shimwire.NotDumpableParentVariable)
	if !preloads {
		return env
	}
	return append(env, shimwire.AgentPreloadVariable+"="+AgentPreloadModule)
}

// sessionPeer is the Admit of one generation's session proxy when the session database names a
// writer audience (sessionproxy.Config.Admit): it decides which process may use the socket.
// It admits the launcher's own process, because the resume lookups (resumable, and sessionByID for
// a start that names its session by its id alone) and a Claude Code keeper (claudeKeeper) connect
// from it. A Claude Code generation has no agent that connects, so for it the check admits nothing
// else. For an Oh My Pi generation it admits the agent alone.
//
// The check finds the agent in the process table, never from the process that connects: the
// generation's role-init (the manager's active child), its shim (roleShim), and the oldest direct
// child of the shim that runs the agent's executable. A command the agent runs is a descendant of
// the agent and never a direct child of the shim, because a shim under role-init never makes
// itself a subreaper, so an orphan goes to role-init: only the controller pod's single-role shim
// is told to (reapingShim), and that form runs no session peer check. An orphan that runs `legion
// worker-shim` is younger than the real shim, and roleShim takes the oldest. The shim's other
// children (the secrets renewer, the working copy's adoption, the CodeGraph warm-up) run other
// executables, and Oh My Pi's own helpers are the agent's children. While a start wrapper
// (`/bin/sh -c … legion-start`) runs, the shim's child runs another executable, so nothing is the
// agent until the wrapper's exec.
//
// The first connection whose check finds the agent pins it, by its pid and its start time, under
// the check's own lock. Every later connection must come from that pid, and the pid must still
// have that start time, so a process that takes the pid after the agent ends is refused. In a
// microVM pod the agent must also not be dumpable, at each of its connections
// (requireNotDumpable). A table that cannot be read, a missing role-init, shim or agent, and a
// peer that is not the pin each refuse the connection, with an error that says why: the proxy logs
// it as the refusal's reason. The check never admits on an error.
type sessionPeer struct {
	m          *manager
	generation uint64
	// launcher is this process's pid.
	launcher int
	// claude is whether the generation is a Claude Code one.
	claude bool
	// proc is the /proc the table is read from (peerProc). shim is the launcher's own executable,
	// which a role's shim runs, and agent is the executable that the configured agent entry
	// runs after its exec.
	proc, shim, agent string

	// mu holds the pin: found is whether a check found the agent, and pid and start are its pid
	// and start time.
	mu    sync.Mutex
	found bool
	pid   int
	start uint64
}

// newSessionPeer is the session peer check of command's generation, whose environment is env. A
// Claude Code start is one whose environment names claudelaunch.SessionVariable, as newClaudeKeeper
// reads it: it needs no agent executable. Any other start must name the agent's executable as an
// absolute path (shimwire.LauncherStart.AgentExecutable), which is resolved once, here, and the
// launcher's own executable must be readable: without either no process could be the agent, so the
// start is refused rather than every connection of the generation.
func newSessionPeer(m *manager, command shimwire.LauncherStart, env []string) (*sessionPeer, error) {
	p := &sessionPeer{m: m, generation: command.Generation, launcher: os.Getpid(), proc: peerProc}
	agent, err := resolveAgentExecutable(command, env)
	if err != nil {
		return nil, err
	}
	if agent == "" {
		p.claude = true
		return p, nil
	}
	shim, err := launcherExecutable()
	if err != nil {
		return nil, fmt.Errorf("read the launcher's own executable, which a role's shim runs: %v", err)
	}
	p.shim, p.agent = shim, agent
	return p, nil
}

// resolveAgentExecutable returns the executable the start's Oh My Pi process runs after exec.
// A Claude Code start, identified by claudelaunch.SessionVariable, returns "", nil.
// An Oh My Pi start must name an absolute path in shimwire.LauncherStart.AgentExecutable.
func resolveAgentExecutable(command shimwire.LauncherStart, env []string) (string, error) {
	if shimwire.EnvValue(env, claudelaunch.SessionVariable) != "" {
		return "", nil
	}
	switch {
	case command.AgentExecutable == "":
		return "", errors.New("an Oh My Pi start with the session writer token must name the agent's executable (agentExecutable), and this start names none")
	case !filepath.IsAbs(command.AgentExecutable):
		return "", fmt.Errorf("the agent's executable %q is not an absolute path", command.AgentExecutable)
	}
	agent, err := lookpath.ResolveSessionAgent(command.AgentExecutable)
	if err != nil {
		return "", fmt.Errorf("resolve the agent's executable: %v", err)
	}
	return agent, nil
}

// admit is the check itself (sessionproxy.Config.Admit).
func (p *sessionPeer) admit(peer sessionproxy.Peer) error {
	if peer.PID == p.launcher {
		return nil
	}
	if p.claude {
		return fmt.Errorf("generation %d is a Claude Code one, whose session only the launcher writes", p.generation)
	}
	p.m.mu.Lock()
	active := p.m.child
	p.m.mu.Unlock()
	switch {
	case active == nil:
		return fmt.Errorf("generation %d runs no process", p.generation)
	case active.generation != p.generation:
		return fmt.Errorf("the role runs generation %d, not generation %d", active.generation, p.generation)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.found {
		agent, err := p.findAgent(active.pid)
		if err != nil {
			return err
		}
		p.found, p.pid, p.start = true, agent.PID, agent.StartTime
	}
	if peer.PID != p.pid {
		return fmt.Errorf("pid %d is not the agent of generation %d, which is pid %d", peer.PID, p.generation, p.pid)
	}
	start, err := memoryguard.ReadStartTime(p.proc, p.pid)
	if err != nil {
		return fmt.Errorf("read the start time of the agent of generation %d, pid %d: %v", p.generation, p.pid, err)
	}
	if start != p.start {
		return fmt.Errorf("pid %d is another process now: it started at %d, and the agent of generation %d started at %d",
			p.pid, start, p.generation, p.start)
	}
	if p.m.cfg.MicroVM {
		return p.requireNotDumpable()
	}
	return nil
}

// requireNotDumpable refuses the pinned agent of a microVM pod's generation while it is still
// dumpable. A microVM guest has no Yama (requireTraceScope), so a process of the role, which runs
// as the agent's uid in the agent's user namespace, could act as the agent through ptrace access to
// it: take its admitted connection (pidfd_getfd), read or write its memory or trace it. A process
// that is not dumpable refuses that access to every caller without CAP_SYS_PTRACE in its user
// namespace, which the role's processes lack (roleUID) and the launcher, which owns that
// namespace, holds, so the launcher still reads every file findAgent reads of it. pi-legion's
// preload makes the agent not dumpable (agentPreloadEnv). Such a process has its per-process
// files, status among them, owned by root, while its /proc/<pid> directory keeps the process's
// owner (task_dump_owner, fs/proc/base.c), so the agent is not dumpable where the owners of the
// two differ. Both are read at each connection: an exec makes a process dumpable again and keeps
// its pid and its start time. The error names both paths and what each is owned by.
func (p *sessionPeer) requireNotDumpable() error {
	dir := filepath.Join(p.proc, strconv.Itoa(p.pid))
	status := filepath.Join(dir, "status")
	dirOwner, err := ownerOf(dir)
	if err != nil {
		return fmt.Errorf("read the owner of the agent of generation %d, pid %d: %v", p.generation, p.pid, err)
	}
	statusOwner, err := ownerOf(status)
	if err != nil {
		return fmt.Errorf("read the owner of the agent of generation %d, pid %d: %v", p.generation, p.pid, err)
	}
	if statusOwner == dirOwner {
		return fmt.Errorf("the agent of generation %d, pid %d, is still dumpable: %s is owned by uid %d and %s by uid %d,"+
			" where a process that is not dumpable has its status owned by root: a process of the role could then act as the agent"+
			" and use its connection to the session database", p.generation, p.pid, status, statusOwner, dir, dirOwner)
	}
	return nil
}

// ownerOf is the uid that owns path, a link followed. On every Unix build os.Stat answers a
// *syscall.Stat_t; anything else is refused, naming what it answered, rather than read as uid 0.
func ownerOf(path string) (uint32, error) {
	info, err := os.Stat(path)
	if err != nil {
		return 0, err
	}
	if stat, ok := info.Sys().(*syscall.Stat_t); ok {
		return stat.Uid, nil
	}
	return 0, fmt.Errorf("stat %s answered %T, not the *syscall.Stat_t of a Unix build", path, info.Sys())
}

// findAgent is the generation's agent in the process table: the oldest direct child of the shim
// of roleInit that runs the agent's executable.
func (p *sessionPeer) findAgent(roleInit int) (*memoryguard.Process, error) {
	t, err := memoryguard.Scan(p.proc)
	if err != nil {
		return nil, fmt.Errorf("read the process table: %v", err)
	}
	init, ok := t.Get(roleInit)
	if !ok {
		return nil, fmt.Errorf("the role-init of generation %d, pid %d, is not in the process table", p.generation, roleInit)
	}
	shim := roleShim(t, init, p.shim)
	if shim == nil {
		return nil, fmt.Errorf("the role-init of generation %d, pid %d, has no shim", p.generation, roleInit)
	}
	if agent := roleAgent(t, shim, p.agent); agent != nil {
		return agent, nil
	}
	return nil, fmt.Errorf("the shim of generation %d, pid %d, has no direct child that runs %s", p.generation, shim.PID, p.agent)
}
