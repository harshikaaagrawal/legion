package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/sjawhar/legion/daemon/internal/claudebridge"
	"github.com/sjawhar/legion/daemon/internal/execfile"
	"github.com/sjawhar/legion/daemon/internal/redact"
	"github.com/sjawhar/legion/daemon/internal/shimwire"
	"github.com/sjawhar/legion/daemon/internal/testtmp"
	"github.com/sjawhar/legion/daemon/internal/testwait"
)

// The command's refusals come before anything starts, each naming what is missing, as a usage error.
func TestClaudeBridgeRefusesWhatItCannotRun(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process; it runs `legion claude-bridge` in this process, which points the process's standard logger at the test's own stderr (podLogs).
	t.Setenv("CLAUDE_CONFIG_DIR", t.TempDir())
	t.Setenv("LEGION_ROLE", "implementer")
	t.Setenv("LEGION_ISSUE", "ACME-7")
	for _, tc := range []struct {
		args []string
		want string
	}{
		{nil, "no claude command to run after --"},
		{[]string{"--", "claude", "-p"}, "exactly one --session-id or --resume"},
	} {
		var stdout, stderr bytes.Buffer
		code := run(context.Background(), append([]string{"legion", "claude-bridge"}, tc.args...), &stdout, &stderr)
		if code != 2 || !strings.Contains(stderr.String(), tc.want) || !strings.Contains(stderr.String(), claudeBridgeUsage) {
			t.Errorf("claude-bridge %q = %d %q, want 2 naming %q and the usage", tc.args, code, stderr.String(), tc.want)
		}
	}
}

// A claude that cannot be started is the bridge's failure, exit 1, naming it.
func TestClaudeBridgeNamesAClaudeItCannotStart(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process; it runs `legion claude-bridge` in this process, which points the process's standard logger at the test's own stderr (podLogs).
	t.Setenv("CLAUDE_CONFIG_DIR", t.TempDir())
	// The bridge opens its inbox under the process TMPDIR, so a test that runs it in-process
	// places that directory itself, with room for the inbox's socket.
	t.Setenv("TMPDIR", testtmp.Dir(t, claudebridge.InboxLongestPath))
	var stdout, stderr bytes.Buffer
	code := run(context.Background(), []string{"legion", "claude-bridge", "--", "/nonexistent/claude", "--resume", "s"}, &stdout, &stderr)
	if code != 1 || !strings.Contains(stderr.String(), "start /nonexistent/claude") {
		t.Errorf("claude-bridge with no claude = %d %q", code, stderr.String())
	}
}

// A tmux pane's processes get SIGHUP when the pane or its server goes (kill-pane, kill-server):
// the bridge ends then as it ends on SIGTERM, stopping Claude Code and removing its inbox's
// directory, so nothing it made stays in TMPDIR.
func TestClaudeBridgeRemovesItsInboxWhenHungUp(t *testing.T) {
	t.Parallel()
	stdout, err := os.Create(filepath.Join(t.TempDir(), "stdout"))
	if err != nil {
		t.Fatal(err)
	}
	defer stdout.Close()
	p := startClaudeBridge(t, "touch \"$CLAUDE_STANDIN_READY\"\nexec sleep 86400\n", stdout)
	state, left := p.hangUp()
	// Claude Code's status is the bridge's: the stand-in ended by the bridge's SIGTERM.
	if code := state.ExitCode(); code != 128+int(syscall.SIGTERM) {
		t.Errorf("the bridge given SIGHUP ended %v, want exit %d, Claude Code's status once SIGTERM ended it:\n%s",
			state, 128+int(syscall.SIGTERM), p.logged())
	}
	if len(left) > 0 {
		t.Errorf("the bridge given SIGHUP left %q in TMPDIR", left)
	}
}

// The shim dies with its pane, so the bridge's stdout has no reader through its shutdown, while
// Claude Code's last lines are still read and answered: a frame the bridge writes then fails, is
// logged, and ends nothing, rather than SIGPIPE ending the bridge before it removes its inbox.
func TestClaudeBridgeOutlivesTheShimItsPaneTookWithIt(t *testing.T) {
	t.Parallel()
	// The stand-in answers the bridge's SIGTERM with a tool call, which the bridge shows on the pane
	// with a frame to the shim.
	toolCall := filepath.Join(t.TempDir(), "tool-call.json")
	if err := os.WriteFile(toolCall, []byte(`{"type":"assistant","message":{"content":[{"type":"tool_use","id":"t1","name":"Bash","input":{}}]}}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	p := startClaudeBridge(t, "trap 'kill $!; cat "+toolCall+"; exit 0' TERM\n"+
		"sleep 86400 >/dev/null &\ntouch \"$CLAUDE_STANDIN_READY\"\nwait\n", goneShim(t))
	state, left := p.hangUp()
	if code := state.ExitCode(); code != 0 || !strings.Contains(p.logged(), "could not write to the shim") {
		t.Errorf("the bridge given SIGHUP with no shim ended %v, want exit 0, Claude Code's status, after logging the frame it could not write:\n%s", state, p.logged())
	}
	if len(left) > 0 {
		t.Errorf("the bridge given SIGHUP with no shim left %q in TMPDIR", left)
	}
}

// Claude Code ends a turn and exits while the shim reads slowly: the bridge waits for the shim to
// read every frame, the turn's agent_end among them, whole, and exits as Claude Code did.
func TestClaudeBridgeExitsOnceTheShimHasReadEveryFrame(t *testing.T) {
	t.Parallel()
	turn := filepath.Join(t.TempDir(), "turn")
	content := strings.Repeat("x", 256<<10)
	if err := os.WriteFile(turn, []byte(`{"type":"assistant","message":{"content":[{"type":"text","text":"WAITING on CI"},`+
		`{"type":"tool_use","id":"t1","name":"Write","input":{"content":"`+content+`"}}]}}`+"\n"+
		`{"type":"result","subtype":"success","is_error":false}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	shim, stdout, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer shim.Close()
	// The stand-in takes the turn's prompt, answers it, and exits 0.
	p := startClaudeBridge(t, "touch \"$CLAUDE_STANDIN_READY\"\nread -r prompt\ncat "+turn+"\n", stdout)
	// The bridge holds its own copy: the shim's end reads to its end once the bridge exits.
	_ = stdout.Close()
	p.send(shimwire.Prompt{ID: "p1", DeliveryID: "d-p1", Message: "go"})
	// A shim that reads, slowly: 4 KiB every 25 ms, so the 256 KiB frame takes it over 1.5 s.
	var read bytes.Buffer
	chunk := make([]byte, 4<<10)
	for {
		n, err := shim.Read(chunk)
		read.Write(chunk[:n])
		if err != nil {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	state, left := p.exit("Claude Code's exit")
	if code := state.ExitCode(); code != 0 {
		t.Errorf("the bridge ended %v, want exit 0, Claude Code's:\n%s", state, p.logged())
	}
	var types []string
	for i, line := range strings.Split(strings.TrimSuffix(read.String(), "\n"), "\n") {
		var frame struct {
			Type string `json:"type"`
			Args struct {
				Content string `json:"content"`
			} `json:"args"`
		}
		if err := json.Unmarshal([]byte(line), &frame); err != nil {
			t.Fatalf("frame %d (%d bytes) is not whole: %v\n%s", i, len(line), err, p.logged())
		}
		if frame.Type == "tool_execution_start" && frame.Args.Content != content {
			t.Errorf("the tool call's frame carries %d bytes of content, want %d", len(frame.Args.Content), len(content))
		}
		types = append(types, frame.Type)
	}
	if want := []string{"response", "agent_start", "tool_execution_start", "agent_end", "prompt_result"}; !slices.Equal(types, want) {
		t.Errorf("the shim read frames %q, want %q:\n%s", types, want, p.logged())
	}
	if len(left) > 0 {
		t.Errorf("the bridge left %q in TMPDIR", left)
	}
}

// goneShim is a pipe whose reader is already closed: the bridge's stdout once its pane's shim died.
func goneShim(t *testing.T) *os.File {
	t.Helper()
	shim, stdout, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	_ = shim.Close()
	t.Cleanup(func() { _ = stdout.Close() })
	return stdout
}

// The bridge's own lines pass the URL rule. A turn's outcome that cannot be reported is logged
// through redact.RequestError, for the report's route under the daemon's URL as the pane names it
// (LEGION_DAEMON_URL), user name and query included: the line holds redact.RequestError's text for
// that route and the dial's error, and neither the user name nor the query reaches the pane.
func TestClaudeBridgeLogsNoURLCredentials(t *testing.T) {
	t.Parallel()
	stdout, err := os.Create(filepath.Join(t.TempDir(), "stdout"))
	if err != nil {
		t.Fatal(err)
	}
	defer stdout.Close()
	// A port nothing listens on, so the report's post fails at its dial.
	const daemon = "127.0.0.1:1"
	daemonURL := "http://legion-reader@" + daemon + "/daemon?token=planted-query-token-3"
	bootToken := filepath.Join(t.TempDir(), "boot-token")
	if err := os.WriteFile(bootToken, []byte("boot-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	// The stand-in starts a turn of its own and ends it, which the bridge reports, and waits.
	p := startClaudeBridge(t, "touch \"$CLAUDE_STANDIN_READY\"\n"+
		`printf '%s\n' '{"type":"system","subtype":"init"}' '{"type":"result","subtype":"success","is_error":false}'`+"\n"+
		"exec sleep 86400\n", stdout,
		"LEGION_DAEMON_URL="+daemonURL,
		"LEGION_BOOT_TOKEN_FILE="+bootToken, "LEGION_GENERATION=4")
	p.await("the failed report logged", func() bool {
		return strings.Contains(p.logged(), "could not report the outcome of turn 1")
	})
	p.hangUp()
	logged := p.logged()
	// The rule's own text for the failure, read from the rule and never written out here, for the
	// route the bridge posts to (internal/claudebridge's turnReports.url): the route, then the
	// dial's error, which begins with the address it dialed.
	route := daemonURL + "/legion/v1/claims/turn-outcome"
	if want := redact.RequestError("the daemon", route, errors.New("dial tcp "+daemon+": ")).Error(); !strings.Contains(logged, want) {
		t.Errorf("the bridge logged:\n%s\nwant the report's failure naming %s", logged, want)
	}
	for _, credential := range []string{"legion-reader", "planted-query-token-3"} {
		if strings.Contains(logged, credential) {
			t.Errorf("the bridge logged:\n%s\nwhich holds %q", logged, credential)
		}
	}
}

// claudeBridgeProcess is `legion claude-bridge` run as a process of its own (this package's test
// binary as the real `legion`) on a stand-in Claude Code: a shell script that ignores its arguments
// and touches $CLAUDE_STANDIN_READY once it is ready for the bridge's signals.
type claudeBridgeProcess struct {
	t      *testing.T
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	exited chan struct{}
	tmp    string
	stderr string
}

// startClaudeBridge starts the bridge on the stand-in script with stdout as its stdout and env
// added to its environment, and returns once its inbox is open and Claude Code is ready.
func startClaudeBridge(t *testing.T, script string, stdout *os.File, env ...string) *claudeBridgeProcess {
	t.Helper()
	dir := t.TempDir()
	// The bridge runs under a TMPDIR of the test's own, with room for its inbox's socket.
	p := &claudeBridgeProcess{t: t, tmp: testtmp.Dir(t, claudebridge.InboxLongestPath),
		stderr: filepath.Join(dir, "stderr"), exited: make(chan struct{})}
	claude := filepath.Join(dir, "claude")
	// Every stand-in is resumed. Reply before the script takes a prompt, writes its own
	// turn, or deliberately stops reading to exercise a blocked bridge write.
	const initialize = `IFS= read -r initialize || exit 3
case "$initialize" in
  *'"subtype":"initialize"'*'"request_id":"'*)
    request_id=${initialize#*\"request_id\":\"}
    request_id=${request_id%%\"*}
    printf '{"type":"control_response","response":{"subtype":"success","request_id":"%s","response":{}}}\n' "$request_id"
    ;;
  *) exit 3 ;;
esac
`
	if err := execfile.Write(claude, []byte("#!/bin/sh\n"+initialize+script), 0o755); err != nil {
		t.Fatal(err)
	}
	stderr, err := os.Create(p.stderr)
	if err != nil {
		t.Fatal(err)
	}
	defer stderr.Close()
	ready := filepath.Join(dir, "ready")
	p.cmd = exec.Command(legionCopy(t), "claude-bridge", "--", claude, "--resume", "s")
	p.cmd.Env = append(os.Environ(), testMainEnv+"=1", "TMPDIR="+p.tmp, "CLAUDE_CONFIG_DIR="+t.TempDir(),
		"LEGION_ROLE=implementer", "LEGION_ISSUE=ACME-7", "CLAUDE_STANDIN_READY="+ready)
	p.cmd.Env = append(p.cmd.Env, env...)
	p.cmd.Stdout, p.cmd.Stderr = stdout, stderr
	// Its own process group, so the cleanup kills Claude Code with it whatever the bridge did.
	p.cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if p.stdin, err = p.cmd.StdinPipe(); err != nil {
		t.Fatal(err)
	}
	if err := p.cmd.Start(); err != nil {
		t.Fatalf("start claude-bridge: %v", err)
	}
	go func() {
		_ = p.cmd.Wait()
		close(p.exited)
	}()
	t.Cleanup(func() {
		_ = syscall.Kill(-p.cmd.Process.Pid, syscall.SIGKILL)
		<-p.exited
		_ = p.stdin.Close()
	})
	p.await("its inbox open and Claude Code ready", func() bool {
		sockets, _ := filepath.Glob(filepath.Join(p.tmp, "legion-claude-*", "inbox.sock"))
		_, err := os.Stat(ready)
		return err == nil && len(sockets) > 0
	})
	return p
}

func (p *claudeBridgeProcess) logged() string {
	raw, _ := os.ReadFile(p.stderr)
	return string(raw)
}

// await waits until ok holds, failing the test if the bridge exits first. Its one bound is the
// test binary's deadline less 30 s, so a step a loaded machine makes slow passes and an ok that
// never holds still fails, naming what it waited for, before go test's -timeout panics.
func (p *claudeBridgeProcess) await(what string, ok func() bool) {
	p.t.Helper()
	deadline := time.After(testwait.Bounded(p.t, 1<<60, 30*time.Second))
	for !ok() {
		select {
		case <-p.exited:
			p.t.Fatalf("the bridge exited (%v) before %s:\n%s", p.cmd.ProcessState, what, p.logged())
		case <-deadline:
			p.t.Fatalf("not %s by 30s before the test binary's deadline:\n%s", what, p.logged())
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// send writes f to the bridge's stdin, as the shim forwards a daemon frame.
func (p *claudeBridgeProcess) send(f shimwire.Frame) {
	p.t.Helper()
	line, err := json.Marshal(f)
	if err != nil {
		p.t.Fatal(err)
	}
	if _, err := p.stdin.Write(append(line, '\n')); err != nil {
		p.t.Fatal(err)
	}
}

// hangUp gives the bridge SIGHUP and waits for it to exit (exit).
func (p *claudeBridgeProcess) hangUp() (*os.ProcessState, []string) {
	p.t.Helper()
	if err := p.cmd.Process.Signal(syscall.SIGHUP); err != nil {
		p.t.Fatal(err)
	}
	return p.exit("SIGHUP")
}

// exit waits for the bridge to exit after what ended it, with the test binary's deadline less 30 s
// as its one bound; it answers how the bridge exited and what it left of its inbox in TMPDIR.
func (p *claudeBridgeProcess) exit(after string) (*os.ProcessState, []string) {
	p.t.Helper()
	select {
	case <-p.exited:
	case <-time.After(testwait.Bounded(p.t, 1<<60, 30*time.Second)):
		p.t.Fatalf("the bridge did not exit after %s by 30s before the test binary's deadline:\n%s", after, p.logged())
	}
	left, _ := filepath.Glob(filepath.Join(p.tmp, "legion-claude-*"))
	return p.cmd.ProcessState, left
}
