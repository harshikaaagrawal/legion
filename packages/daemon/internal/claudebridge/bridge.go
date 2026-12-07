package claudebridge

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/sjawhar/legion/daemon/internal/redact"
	"github.com/sjawhar/legion/daemon/internal/shimwire"
)

const (
	// Grace is how long Claude Code has to exit after the bridge's SIGTERM before it is killed.
	Grace = 3 * time.Second
	// drainTimeout bounds reading Claude Code's stdout once it has exited. What Claude Code wrote
	// is in the pipe by then, and once it has exited the loop takes its lines without waiting on the
	// shim, so a pipe's worth is read in well under a millisecond: only a process it started and
	// left holding the pipe keeps it open past this, and that output is not Claude Code's.
	drainTimeout = 500 * time.Millisecond
	// flushTimeout bounds, once the bridge is told to stop or its input has ended, how long it
	// still waits for the shim to read the frames queued for it. A shim that reads takes them as
	// fast as it forwards them: at most framesHighWater frames and the few its requests added,
	// most a few hundred bytes, none over shimwire.MaxFrameBytes. One that has not by then is one
	// the stop is not waiting on.
	//
	// Told to stop, the bridge exits within Grace + drainTimeout + inboxFlushTimeout + flushTimeout,
	// 4.1 s, which leaves 0.9 s of the 5 s the shim gives it before killing it (shim.DefaultGrace)
	// for the process to exit on a loaded machine; its inbox is gone 0.5 s before that.
	flushTimeout = 500 * time.Millisecond
	// busyWords is the words of the bridge's refusal of a prompt that arrives during a turn. They
	// are the words the release before this one wrote, kept so a daemon rolled back to that release
	// still reads the refusal as a turn of the agent's own: it reads a busy agent from the words'
	// opening, which is Oh My Pi's own. This release's daemon reads only the code the refusal
	// carries beside them, shimwire.CodeSessionBusy, from which its stream mints the agent's answer
	// that it is in a turn of its own, so the task goes back unread, uncharged, and is sent again
	// when the turn ends. They are unexported, so no other package can name them to match a
	// refusal against; supervise's outcome source test holds what the compiler cannot: that
	// supervise, the stream and the runtime do not write them out, and that the bridge uses them
	// only to write this refusal.
	busyWords = "Agent is already processing a turn; the Claude Code bridge takes a prompt only between turns"
)

var (
	// errClaudeExited answers each Envoy delivery Claude Code had not taken when it exited.
	errClaudeExited = errors.New("Claude Code has exited")
	// errNotTaken answers a delivery sent as a step whose result came with no re-emission of it:
	// Claude Code dropped the message, which it re-emits before the result of the step taking it.
	errNotTaken = errors.New("Claude Code ended the step without taking the delivery")
)

// event is one input to the bridge's loop from the shim or the inbox.
type event struct {
	daemon   []byte    // a frame from the shim
	delivery *delivery // an Envoy delivery from the inbox
	stop     *stopRequest
	watch    *turnWatch
	unwatch  *turnWatch
}

// delivery is one Envoy delivery waiting to be a user turn. answer, buffered, is answered once:
// with nil once Claude Code has taken it (re-emitted it, --replay-user-messages), else with why it
// never will. blocks is the delivery as Claude Code's own content blocks where it carries more
// than its text — a person's own message and the pictures it embeds — and nil where content is
// the whole of it; the bridge reads none of it (writeUser).
type delivery struct {
	id      string
	message string // Dispatch message id; empty for agent and phase deliveries
	content string
	blocks  []json.RawMessage
	answer  chan<- InboxAnswer
}

// bridge is Run's state. Everything but the readers, the outputs' writers and end runs on Run's
// one goroutine, and none of those touches this state, so none of it is locked.
type bridge struct {
	cfg Config
	log *log.Logger
	// toShim and toClaude are the bridge's two outputs (output.go). frames encodes each frame for
	// the shim into encoded, which toShim then queues.
	toShim, toClaude *output
	frames           *shimwire.Writer
	encoded          lineCopy

	// Startup holds prompts and queues deliveries until the fresh session's `/rename` result
	// or the resumed session's initialize answer (or timeout). Neither is a turn.
	seeding bool
	held    [][]byte

	// turn names the running turn; stepping means a user line Claude Code has yet to give a
	// result for. In a turn the bridge itself started it
	// is always stepping: each result either sends the next message or ends the turn. In a turn
	// Claude Code started by itself — a background task's result waking it, which the bridge reads
	// from the `system` `init` line that begins every turn (systemInit) — it is in a turn with no
	// step of its own open, and that turn's one result ends it.
	turn            string // nonempty from agent_start through agent_end
	stepping        bool
	stepInitialized bool
	initializeBound <-chan time.Time
	claudeExited    bool
	pendingStop     *turnStop
	interrupts      uint64
	watches         map[*turnWatch]struct{}
	// refusal is what the provider said about a step of the turn running that it refused, and ""
	// for a turn no step of which has failed: the turn's own outcome, reported when the turn ends.
	// It begins each turn empty, so a turn is refused when a step of it failed, however many steps
	// the turn took.
	refusal string
	// reports is this backend's producer of turn outcomes, nil for a pane that names no daemon
	// (turnoutcome.go).
	reports *turnReports
	// promptRun is the request id of the daemon's prompt whose turn is running, and "" in a turn
	// no prompt of the daemon's started — an Envoy delivery's, or one Claude Code started by
	// itself when a background task finished. The bridge reports it as Oh My Pi reports its own
	// (shimwire.PromptResult), right behind that turn's agent_end: with background work on it is
	// the only thing that tells the daemon which of the turns it saw was its task's.
	promptRun string
	// command is the command_uuid of the slash command Claude Code is running for a mod of the
	// plugin's ($.command.run), and "" when it runs none. A command writes a block of its own on
	// the same stream — a `system` `init` of its own and a `result` of its own, between the
	// `command_lifecycle` rows that open and close it — and neither is a turn's: between them
	// systemInit starts no turn and result ends no step and no turn (commandLifecycle).
	command string
	// commandInit and commandResult are that block's own `init` and its own `result`, still
	// owed: the `started` row owes one of each, since the recorded block holds exactly one of
	// each between its two rows (testdata/command-block.jsonl), and the first such line after it
	// spends it. The `completed` row spends both. This is the whole of what a block whose
	// `completed` never came costs the bridge: one init and one result, not every one after
	// them.
	commandInit, commandResult bool
	// queue is the Envoy deliveries waiting for the next step or turn; taking is those sent to
	// Claude Code that it has yet to re-emit, each answered when it does.
	queue, taking []delivery
	// lastResponse is the message id of the newest assistant line of the main conversation. A line
	// with the same id is a later block of that response, which ends no response (assistant).
	lastResponse string
	// setModelNamed is the launch's set model having been named to the shim (systemInit).
	setModelNamed bool
	// heldBack is the shim having once fallen framesHighWater frames behind, which is logged once.
	heldBack bool
}

// Run starts Claude Code and bridges until it exits, returning its exit status: its code, or 128
// plus the signal that ended it. ctx is the bridge's own termination, which ends Claude Code with
// SIGTERM and then, after Grace, SIGKILL. The error is the bridge's own failure to start.
//
// The loop never waits on a pipe's reader (output.go), and ending Claude Code is end's, so neither
// waits on the other. A shim that stops reading holds back Claude Code's output and nothing else
// (framesHighWater): the loop still takes the shim's input, Envoy's deliveries, Claude Code's exit
// and its own end. Once Claude Code has exited and its stdout is read, every Envoy delivery it has
// not taken is answered with an error, the inbox is removed, and Run returns once the shim has read
// every frame queued for it.
//
// Told to stop (ctx), the bridge returns within Grace + drainTimeout + inboxFlushTimeout +
// flushTimeout, 4.1 s, its inbox removed by Grace + drainTimeout + inboxFlushTimeout; after its
// input ends, within twice Grace + drainTimeout + inboxFlushTimeout + flushTimeout, 7.1 s; and a
// stop or the input's end that comes while it waits for the shim ends the wait within flushTimeout.
// end's timers need nothing of the loop, Claude Code is reaped by Grace after its SIGTERM, the loop
// takes that exit at once, drainTimeout bounds what is left of Claude Code's stdout,
// inboxFlushTimeout the answers the inbox's clients are owed, and flushTimeout what is left of the
// shim's frames. The bounds count on what no reader of the bridge's governs: Claude Code dying of
// SIGKILL, exec's Wait copying nothing (Claude Code's stderr is a file, as a pane's is), and the log
// taking the loop's writes.
func Run(ctx context.Context, cfg Config) (int, error) {
	logOut := cfg.Log
	if logOut == nil {
		logOut = io.Discard
	}
	// The bridge's own lines pass the URL rule: a turn report's failure quotes the daemon's URL,
	// its user name among it. Claude Code's stderr is logOut itself, below, so a file stays the
	// file Claude Code writes to and exec's Wait copies nothing.
	b := &bridge{cfg: cfg, log: log.New(redact.Writer(logOut), "[claude-bridge] ", 0)}
	b.frames = shimwire.NewWriter(&b.encoded)
	b.reports = startTurnReports(cfg, b.log)
	// stop ends the outputs' writers and every reader's send, once Run returns. It does not
	// interrupt a readLines blocked in ReadBytes, and Run does not wait for those readers.
	stop := make(chan struct{})
	defer close(stop)
	b.toShim = newOutput("the shim", cfg.Stdout, stop, b.log)
	events := make(chan event)
	// inboxStop releases sends blocked on the loop and closes every inbox connection.
	inboxStop := make(chan struct{})
	inbox, err := listenInbox(events, inboxStop, cfg.clock(), b.log)
	if err != nil {
		return 1, err
	}
	closeInbox := sync.OnceFunc(func() {
		close(inboxStop)
		inbox.close()
	})
	defer closeInbox()

	cmd := exec.Command(cfg.Argv[0], cfg.Argv[1:]...)
	cmd.Env = append(slices.Clone(cfg.Env), InboxVariable+"="+inbox.path, InboxStopVariable+"="+inbox.path)
	cmd.Stderr = logOut
	setParentDeathSignal(cmd)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return 1, fmt.Errorf("start %s: %w", cfg.Argv[0], err)
	}
	// Claude Code's stdout is a pipe of the bridge's own rather than exec's, so its exit and the
	// end of its output are two facts waited on separately: exec's Wait closes its own pipe.
	stdout, childStdout, err := os.Pipe()
	if err != nil {
		return 1, fmt.Errorf("start %s: %w", cfg.Argv[0], err)
	}
	cmd.Stdout = childStdout
	if err := cmd.Start(); err != nil {
		_ = stdout.Close()
		_ = childStdout.Close()
		return 1, fmt.Errorf("start %s: %w", cfg.Argv[0], err)
	}
	_ = childStdout.Close()
	b.log.Printf("started %s (pid %d) for session %s", cfg.Argv[0], cmd.Process.Pid, cfg.SessionID)
	// A write blocked on a Claude Code that reads nothing ends with Claude Code: exec's Wait closes
	// the pipe once Claude Code is reaped.
	b.toClaude = newOutput("Claude Code", stdin, stop, b.log)
	// stalled is closed once Claude Code has stopped reading, and end ends Claude Code on it.
	stalled := make(chan struct{})
	b.toClaude.limit, b.toClaude.full = claudeQueueLength, func() { close(stalled) }

	// Claude Code's lines come on a channel of their own, so the loop can stop taking them alone.
	claudeLines, pipeEnded := make(chan []byte), make(chan struct{})
	go readLines(stdout, func(line []byte) bool { return send(claudeLines, stop, line) }, func() {
		_ = stdout.Close()
		close(pipeEnded)
	})
	inputEnded, claudeExited := make(chan struct{}), make(chan struct{})
	go readLines(cfg.Stdin, func(line []byte) bool { return send(events, stop, event{daemon: line}) },
		func() { close(inputEnded) })
	var status int // Claude Code's exit status, set before claudeExited is closed
	go func() {
		_ = cmd.Wait()
		status = exitStatus(cmd.ProcessState)
		close(claudeExited)
	}()
	go b.end(ctx, cmd.Process, inputEnded, claudeExited, stalled)

	if cfg.Seed {
		b.seeding = true
		b.writeUser("/rename "+cfg.Title, nil)
	} else {
		b.initializeBound = cfg.clock().After(initializeTimeout)
		b.writeControl(initializeID, "initialize")
	}

	// Claude Code is done once it has exited and its stdout has been read to its end, or
	// drainTimeout after the exit when something it started still holds the pipe: every line it
	// wrote before exiting is acted on first. Stopping is the bridge told to stop or its input
	// ended, which bounds the wait for the shim that follows.
	var (
		claudeDone, stopping, ignoring bool
		claudeExit                     = (<-chan struct{})(claudeExited)
		drained                        = (<-chan struct{})(pipeEnded)
		inputGone                      = (<-chan struct{})(inputEnded)
		done                           = ctx.Done()
		drainBound, flushBound         <-chan time.Time
	)
	for {
		if !claudeDone && b.claudeExited && drained == nil {
			b.log.Printf("Claude Code exited with status %d", status)
			claudeDone = true
		}
		if claudeDone {
			answerAll(b.taking, errClaudeExited)
			answerAll(b.queue, errClaudeExited)
			b.taking, b.queue = nil, nil
			b.answerStop("", nil, errClaudeExited)
			b.initializeBound = nil
			closeInbox()
			if b.toShim.waiting() == 0 {
				return status, nil
			}
			if stopping && flushBound == nil {
				flushBound = cfg.clock().After(flushTimeout)
			}
		}
		claudeIn := (<-chan []byte)(claudeLines)
		switch {
		case claudeDone:
			claudeIn = nil
		case !b.claudeExited && b.toShim.waiting() >= framesHighWater:
			claudeIn = nil
			if !b.heldBack {
				b.heldBack = true
				b.log.Printf("the shim has %d frames unread; Claude Code's output waits until it reads them, now and whenever it falls that far behind",
					framesHighWater)
			}
		}
		b.expireStopIfReady()
		if p := b.pendingStop; p != nil && p.deferred && claudeIn != nil && !b.claudeExited {
			// Give Claude output already at the reader precedence over an interrupt delayed
			// behind the shim. A result may already have ended the step.
			select {
			case line := <-claudeIn:
				b.expireStopIfReady()
				b.fromClaude(line)
				continue
			default:
				b.sendFirstInterrupt()
			}
		}
		initialize := b.initializeBound
		if b.claudeExited {
			initialize = nil
		}
		select {
		case line := <-claudeIn:
			b.expireStopIfReady()
			b.fromClaude(line)
		case <-b.stopBound():
			b.answerStop("not_taken", nil, nil)
		case <-initialize:
			b.initializeBound = nil
			b.log.Printf("no response to initialize within %v; releasing held input", initializeTimeout)
			b.releaseStartup()
		case <-b.toShim.wrote:
			b.toShim.written()
		case <-b.toClaude.wrote:
			b.toClaude.written()
		case ev := <-events:
			switch {
			case claudeDone:
				// Nothing answers the daemon once Claude Code is done: its frames are read so that
				// the end of the shim's input still reaches the loop.
				if ev.delivery != nil {
					ev.delivery.respond(errClaudeExited)
				}
				if ev.stop != nil {
					ev.stop.answer <- InboxAnswer{ID: ev.stop.id, Error: errClaudeExited.Error()}
				}
				if !ignoring {
					ignoring = true
					b.log.Printf("ignoring the shim's frames: Claude Code has exited")
				}
			case ev.daemon != nil:
				b.fromDaemon(ev.daemon)
			case ev.delivery != nil:
				b.deliver(*ev.delivery)
			case ev.stop != nil:
				b.requestStop(*ev.stop, claudeIn == nil)
			case ev.watch != nil:
				b.addWatch(ev.watch)
			case ev.unwatch != nil:
				b.removeWatch(ev.unwatch)
			}
		case <-done:
			done, stopping = nil, true
		case <-inputGone:
			// The shim is gone: nothing can reach the daemon. Claude Code ends with its input,
			// closed once what is queued for it is written, and end ends it if it has not within
			// Grace.
			inputGone, stopping = nil, true
			b.toClaude.close(func() { _ = stdin.Close() })
		case <-claudeExit:
			claudeExit, b.claudeExited = nil, true
			if drained != nil {
				drainBound = cfg.clock().After(drainTimeout)
			}
		case <-drained:
			drained, drainBound = nil, nil
		case <-drainBound:
			drainBound, claudeDone = nil, true
			b.log.Printf("Claude Code exited with status %d, and something it started still holds its stdout", status)
		case <-flushBound:
			b.log.Printf("the shim has not read the %d frames still queued for it %v after the bridge was told to stop; leaving them",
				b.toShim.waiting(), flushTimeout)
			return status, nil
		}
	}
}

// end ends Claude Code with SIGTERM and then, after Grace, SIGKILL, once the bridge is told to stop
// (ctx), once Claude Code has stopped reading (stalled), or Grace after the bridge's input ended
// without Claude Code ending with it; it returns once Claude Code has exited, or once it has been
// killed. It runs apart from the loop, so its timers need nothing of it (Run states the bounds).
func (b *bridge) end(ctx context.Context, claude *os.Process, inputEnded, exited, stalled <-chan struct{}) {
	var inputBound, killAt <-chan time.Time
	terminate := func(why string) {
		if killAt != nil {
			return
		}
		b.log.Printf("%s: sending SIGTERM to Claude Code", why)
		_ = claude.Signal(syscall.SIGTERM)
		killAt = b.cfg.clock().After(Grace)
	}
	done := ctx.Done()
	for {
		select {
		case <-exited:
			return
		case <-done:
			done = nil
			terminate("signalled to stop")
		case <-stalled:
			stalled = nil
			terminate("Claude Code stopped reading its input")
		case <-inputEnded:
			inputEnded = nil
			inputBound = b.cfg.clock().After(Grace)
		case <-inputBound:
			inputBound = nil
			terminate(fmt.Sprintf("Claude Code is still running %v after its input ended", Grace))
		case <-killAt:
			b.log.Printf("Claude Code is still running %v after SIGTERM; killing it", Grace)
			_ = claude.Kill()
			return
		}
	}
}

// send hands v to the loop on ch unless stop is closed first.
func send[T any](ch chan<- T, stop <-chan struct{}, v T) bool {
	select {
	case ch <- v:
		return true
	case <-stop:
		return false
	}
}

// readLines calls line with each newline-terminated line of r, a copy the callee owns, until r ends
// or line reports the reader should stop; then end. Claude Code's lines carry whole tool results,
// so no length is imposed.
func readLines(r io.Reader, line func([]byte) bool, end func()) {
	defer end()
	reader := bufio.NewReaderSize(r, 64<<10)
	for {
		raw, err := reader.ReadBytes('\n')
		if trimmed := bytes.TrimSpace(raw); len(trimmed) > 0 && !line(bytes.Clone(trimmed)) {
			return
		}
		if err != nil {
			return
		}
	}
}

func exitStatus(state *os.ProcessState) int {
	if status, ok := state.Sys().(syscall.WaitStatus); ok && status.Signaled() {
		return 128 + int(status.Signal())
	}
	return state.ExitCode()
}

// fromDaemon answers one frame the shim forwarded: the three RPC commands the daemon sends a
// worker, and a refusal for any other request that names an id.
func (b *bridge) fromDaemon(line []byte) {
	frame, err := shimwire.Decode(line)
	if err != nil {
		b.log.Printf("ignoring a frame from the shim that is not one: %v", err)
		return
	}
	switch f := frame.(type) {
	case shimwire.NegotiateProtocol:
		b.respond(shimwire.Response{ID: f.ID, Command: shimwire.TypeNegotiateProtocol, Success: true})
	case shimwire.GetState:
		data, _ := json.Marshal(map[string]bool{"isStreaming": b.turn != ""})
		b.respond(shimwire.Response{ID: f.ID, Command: shimwire.TypeGetState, Success: true, Data: data})
	case shimwire.Prompt:
		if b.holdingStartup() {
			b.held = append(b.held, line)
			return
		}
		b.prompt(f)
	default:
		var request struct {
			ID string `json:"id"`
		}
		_ = json.Unmarshal(line, &request)
		if request.ID == "" {
			b.log.Printf("ignoring a %s frame", frame.FrameType())
			return
		}
		b.respond(shimwire.Response{ID: request.ID, Command: frame.FrameType(), Success: false,
			Error: "the Claude Code bridge does not support " + frame.FrameType()})
	}
}

// prompt is the daemon's task. Between turns it starts one; during a turn, the bridge's own or one
// Claude Code started by itself, it is acknowledged and then refused busy, with the code Oh My Pi
// gives that refusal, so the daemon sends it again once the turn ends.
func (b *bridge) prompt(p shimwire.Prompt) {
	b.respond(shimwire.Response{ID: p.ID, Command: shimwire.TypePrompt, Success: true})
	if b.turn != "" {
		b.respond(shimwire.Response{ID: p.ID, Command: shimwire.TypePrompt, Success: false, Error: busyWords,
			Code: shimwire.CodeSessionBusy})
		return
	}
	b.startRun(p.Message, nil, p.ID)
}

// deliver queues an Envoy delivery: between turns it starts one at once; during a turn of the
// bridge's own it is the next step's message, and during one Claude Code started by itself it is
// the turn the bridge starts when that one ends. It is answered once Claude Code has taken it
// (echoed).
func (b *bridge) deliver(d delivery) {
	b.queue = append(b.queue, d)
	if b.turn != "" || b.holdingStartup() {
		b.log.Printf("Envoy delivery %s waits for the next step", d.id)
		return
	}
	b.log.Printf("Envoy delivery %s starts a turn", d.id)
	b.sendQueued()
}

// sendQueued sends the oldest queued delivery as the next user message, a step of the turn running
// or else the first of a turn, and waits for Claude Code to take it.
func (b *bridge) sendQueued() {
	d := b.queue[0]
	b.queue[0] = delivery{}
	b.queue = b.queue[1:]
	b.taking = append(b.taking, d)
	if b.turn != "" {
		b.step(d.content, d.blocks)
		return
	}
	b.startRun(d.content, d.blocks, "")
}

// beginRun marks a turn running and tells the daemon it began. prompt is the request id of the
// daemon's prompt that started it, and "" for a turn nothing of the daemon's did — an Envoy
// delivery's, or one Claude Code started by itself — which is why it is written rather than
// assumed to be clear already. The turn begins with no refusal against it: what the provider said
// about an earlier turn is not this turn's outcome.
func (b *bridge) beginRun(prompt string) {
	var id [16]byte
	_, _ = rand.Read(id[:]) // crypto/rand.Read always fills its buffer
	b.turn, b.promptRun, b.refusal = hex.EncodeToString(id[:]), prompt, ""
	b.emit(shimwire.AgentStart{})
	b.publishTurn()
}

// startRun tells the daemon a turn of the bridge's own starts and sends its first message. prompt
// is the request id of the daemon's prompt that started it, and "" for a turn nothing of the
// daemon's did.
func (b *bridge) startRun(message string, blocks []json.RawMessage, prompt string) {
	b.beginRun(prompt)
	b.step(message, blocks)
}

// step sends one user message of the turn running.
func (b *bridge) step(message string, blocks []json.RawMessage) {
	b.stepping, b.stepInitialized = true, false
	b.writeUser(message, blocks)
}

// fromClaude acts on one stream-json line of Claude Code's.
func (b *bridge) fromClaude(line []byte) {
	var head struct {
		Type     string          `json:"type"`
		Subtype  string          `json:"subtype"`
		Message  json.RawMessage `json:"message"`
		IsReplay bool            `json:"isReplay"`
		// ParentToolUseID names the tool call an assistant line of a subagent serves; a line of
		// the main conversation carries null ("Follow subagent messages" of Claude Code's headless
		// docs). A subagent can run on a model of its own, so its lines name no model of the worker.
		ParentToolUseID string   `json:"parent_tool_use_id"`
		RequestID       string   `json:"request_id"`
		IsError         bool     `json:"is_error"`
		Errors          []string `json:"errors"`
		CommandUUID     string   `json:"command_uuid"`
		State           string   `json:"state"`
		// TerminalReason is what a result says ended the turn: the prompt_result carries an
		// error only for the one value a provider failure takes, `api_error` (result). It is a
		// member of the result line itself, measured on the pinned Claude Code
		// (testdata/api-error-529.jsonl:5, testdata/refusal-turn.jsonl:5).
		TerminalReason string `json:"terminal_reason"`
		// APIErrorStatus is the HTTP status of the provider request a result failed on, read raw
		// because it is `null` on a result that did not fail
		// (testdata/background-turn.jsonl:12) and because a value of an unexpected shape must
		// cost the status alone: a result line the decode refused whole would be a turn whose
		// end the daemon never learns.
		APIErrorStatus json.RawMessage `json:"api_error_status"`
		// Model is what an init line names: the model the launch runs on (systemInit).
		Model    string `json:"model"`
		Response struct {
			RequestID string `json:"request_id"`
			Subtype   string `json:"subtype"`
		} `json:"response"`
	}
	if err := json.Unmarshal(line, &head); err != nil {
		b.log.Printf("ignoring a line from Claude Code that is not JSON (%d bytes)", len(line))
		return
	}
	switch head.Type {
	case "assistant":
		b.assistant(head.Message, head.ParentToolUseID != "")
	case "user":
		// A user message Claude Code took from stdin comes back marked isReplay; the others are
		// its own, which the bridge does not read: tool results.
		if head.IsReplay {
			b.echoed(head.Message)
		}
	case "system":
		if head.Subtype == "init" {
			b.systemInit(head.Model)
		}
	case "command_lifecycle":
		b.commandLifecycle(head.CommandUUID, head.State)
	case "control_request":
		b.log.Printf("refusing Claude Code's control request %s: the bridge serves none", head.RequestID)
		b.writeClaude(map[string]any{"type": "control_response", "response": map[string]string{
			"subtype": "error", "request_id": head.RequestID, "error": "the Legion Claude Code bridge serves no control request"}})
	case "control_response":
		b.controlResponse(head.Response.RequestID, head.Response.Subtype)
	case "result":
		b.result(resultLine{
			subtype:        head.Subtype,
			isError:        head.IsError,
			errors:         head.Errors,
			httpStatus:     httpStatusOf(head.APIErrorStatus),
			terminalReason: head.TerminalReason,
		})
	}
}

// resultLine is what the bridge reads of one `result` line: what ended the step or the turn, and
// how. subtype, errors and httpStatus are what Claude Code returned, which the prompt_result
// says; isError and terminalReason are whether that end was a provider failure, which is the
// only end the prompt_result carries an error for (result).
type resultLine struct {
	subtype        string
	isError        bool
	errors         []string
	httpStatus     int
	terminalReason string
}

// terminalAPIError and subtypeMaxTurns are the two members providerFailed reads, as the pinned
// Claude Code (2.1.310) writes them. Measured, not guessed: every result the provider failed
// carries `terminal_reason` "api_error" — a 529's, a 429's, and a content filter's refusal,
// which is the one of the three that names no `api_error_status` (testdata/api-error-529.jsonl:5,
// testdata/api-error-429.jsonl:5, testdata/refusal-turn.jsonl:5).
const (
	terminalAPIError = "api_error"
	// subtypeMaxTurns is Claude Code's own end of a turn it ran out of turns in, which is no
	// provider failure: the provider took every request of that turn. No `result` line of the
	// measurement carries this subtype
	// (dispatch://INFRA-956/artifact/claude-code-2-1-310-refusal-measurement-tgz), so what
	// `terminal_reason` it comes with is unmeasured, and it is excluded by name rather than by
	// trusting a field nothing has measured.
	subtypeMaxTurns = "error_max_turns"
)

// providerFailed is whether the provider failed the turn res ended, which is the one end the
// prompt_result carries an error for (dispatch://INFRA-956/comment/4fa88c00-3313-4008-8eea-d7f95a04e24d).
// A turn that ended any other way — Claude Code's own turn limit, a tool that failed — is a turn
// the daemon retires the task on, as a turn that ended well is. It is also what the turn's own
// outcome report carries (turnoutcome.go): counting a turn the agent worked to Claude Code's own
// cap, or one a tool failed in, would walk a working claim to the launch failure limit and
// abandon the session it is working in (dispatch://INFRA-714).
func providerFailed(res resultLine) bool {
	return res.isError && res.terminalReason == terminalAPIError && res.subtype != subtypeMaxTurns
}

// httpStatusOf is the HTTP status a result's api_error_status holds, and zero for one that holds
// no number: the member is absent or `null` on every result of the background recordings
// (testdata/background-turn.jsonl:12) and a number on one that failed on the provider
// (testdata/api-error-529.jsonl:5), and a shape this does not expect costs the status alone.
func httpStatusOf(raw json.RawMessage) int {
	var status int
	if err := json.Unmarshal(raw, &status); err != nil {
		return 0
	}
	return status
}

// commandLifecycle opens and closes the slash command Claude Code is running for a mod of the
// plugin's ($.command.run): its `started` row opens the block the command writes on this same
// stream and owes that block's own `init` and `result`, and the `completed` row of that same
// command_uuid closes it and spends whichever of the two is still owed. Nothing else of either
// row is read: a row whose state is neither, and a `completed` of any other command_uuid, leaves
// the open block as it stands. A `started` row while a block is open replaces it, owing the new
// block's lines. Nothing else closes a block: the bridge's own user message does not
// (writeUser), since the command runs on and writes its result whether or not Claude Code has
// read that message first, and a block whose `completed` is lost costs the one init and the one
// result its `started` owes and no line after them.
func (b *bridge) commandLifecycle(command, state string) {
	switch {
	case state == "started":
		b.command, b.commandInit, b.commandResult = command, true, true
	case command == b.command && command != "":
		b.command, b.commandInit, b.commandResult = "", false, false
	}
}

// systemInit acts on the `init` line Claude Code writes at the start of every turn and at no other
// time: of a turn the daemon's prompt, an Envoy delivery or the seed started, and of one Claude
// Code started by itself when a background task it had left running finished. Between turns it is
// that second kind, a turn no step of the bridge's is open in, and the daemon is told of it as it
// is told of any other, so the background result is read inside a turn rather than after one the
// daemon thinks has ended. During a turn or the seeding it is the turn already begun: the bridge
// set that state when it wrote the user message, before this line came back. The init a command's
// `started` owes is that command's, which starts no turn: no prompt and no delivery asked for it,
// and a turn reported for it would be one the daemon never sees end. Once that one init is spent,
// the next is a turn's again, so a `started` whose `completed` was lost leaves every turn after
// it reported.
//
// model is the model the line names, which is the model the launch runs on. The first init that
// names one, other than `<synthetic>`, tells the shim the launch's set model, once. A command's
// init counts too, since it names the launch's model.
func (b *bridge) systemInit(model string) {
	if !b.setModelNamed && model != "" && model != shimwire.SyntheticModel {
		b.setModelNamed = true
		b.emit(shimwire.LegionSetModel{Provider: "anthropic", ID: model})
	}
	if b.commandInit {
		b.commandInit = false
		b.log.Printf("ignoring the init of the command Claude Code is running")
		return
	}
	if b.stepping {
		b.stepInitialized = true
		if p := b.pendingStop; p != nil && p.retry {
			p.retry = false
			b.interrupt()
		}
	}
	if b.turn != "" || b.holdingStartup() {
		return
	}
	b.log.Printf("Claude Code started a turn of its own")
	b.beginRun("")
}

// contentBlock is one block of a stream-json message's content.
type contentBlock struct {
	Type  string          `json:"type"`
	Text  string          `json:"text"`
	Name  string          `json:"name"`
	Input json.RawMessage `json:"input"`
}

func blocksOf(message json.RawMessage) []contentBlock {
	var m struct {
		Content []contentBlock `json:"content"`
	}
	_ = json.Unmarshal(message, &m)
	return m.Content
}

// assistant shows each tool call of the message on the pane through the shim, and names the model
// that wrote the message as Oh My Pi's message_end does (message.provider and message.model), which
// is what the daemon records as the model that served a step. A message no model wrote names none:
// Claude Code marks its own answer to a provider's refusal `<synthetic>`
// (testdata/api-error-429.jsonl:4). A subagent's message names none either: the subagent runs
// beside the worker's conversation, possibly on another model, and the step's model is the
// worker's. Nothing else of the message is read: the phase machine runs in the pane's `legion` MCP
// server, driven by Claude Code's own hooks, and the bridge is transport.
//
// Claude Code writes one assistant line for each content block of a response, and each line has
// the response's id. testdata/background-turn.jsonl holds three responses in seven lines. So the
// shim is told of each response once, at its first line. A line with no id is a response of its
// own.
func (b *bridge) assistant(message json.RawMessage, subagent bool) {
	// One decode for both: an error leaves what did decode, as blocksOf's does, so the model a
	// message names is read even where its content is not a list of blocks.
	var m struct {
		Content []contentBlock `json:"content"`
		Model   string         `json:"model"`
		ID      string         `json:"id"`
	}
	_ = json.Unmarshal(message, &m)
	for _, block := range m.Content {
		if block.Type != "tool_use" {
			continue
		}
		args := block.Input
		if len(args) == 0 {
			args = json.RawMessage("{}")
		}
		b.emitRaw(map[string]any{"type": "tool_execution_start", "toolName": block.Name, "args": args})
	}
	if subagent {
		return
	}
	again := m.ID != "" && m.ID == b.lastResponse
	b.lastResponse = m.ID
	if !again && m.Model != "" && m.Model != shimwire.SyntheticModel {
		b.emitRaw(map[string]any{"type": "message_end", "message": map[string]any{
			"role": "assistant", "provider": "anthropic", "model": m.Model}})
	}
}

// echoed answers the delivery Claude Code has just taken: the oldest one sent, not yet answered,
// whose text is the re-emitted user message's. The bridge's own user messages (the daemon's prompt,
// the seed) are no delivery sent, so their echoes answer none.
func (b *bridge) echoed(message json.RawMessage) {
	var texts []string
	for _, block := range blocksOf(message) {
		if block.Type == "text" {
			texts = append(texts, block.Text)
		}
	}
	text := strings.Join(texts, "\n")
	for i, d := range b.taking {
		if d.content == text {
			d.respond(nil)
			b.taking = slices.Delete(b.taking, i, i+1)
			return
		}
	}
}

// answerAll answers each of deliveries with err.
func answerAll(deliveries []delivery, err error) {
	for _, d := range deliveries {
		d.respond(err)
	}
}

// result ends a step, or the turn Claude Code started by itself. The seed's ends the seeding; a
// step of a turn's is followed by the next Envoy delivery, else the turn's end; a self-started
// turn's ends that turn, no step of the bridge's being open in it, and the next Envoy delivery
// then starts a turn of the bridge's own. A delivery the step sent that Claude Code ended it
// without taking never will be. The result a command's `started` owes is that command's
// (commandLifecycle), and ends neither the step nor the turn: the command answered no user
// message of the bridge's, and the turn it was run in, if any, runs on. A user message the
// bridge writes while that command still runs is answered by a result of Claude Code's own, so
// two results are owed, and this reads the first as the command's and the second as the step's:
// whichever order they come in, one result is left to end the step. The seed's own result is
// read before that: the seed goes out before Claude Code can run a command of anyone's, and
// nothing but it releases the prompts the seeding holds.
//
// The turn's outcome is the outcome of its newest step (refusal), reported when the turn ends
// with the bridge's own sequence (turnoutcome.go): a step the provider failed is the turn
// refused, and a step that ran clears what an earlier failed one left, since the provider
// answered after all.
//
// Which turn a delivery belongs to is decided by the queue as this result reads it, and by
// nothing else. In a turn the bridge stepped, a delivery already queued is sent as the next step
// of this turn, so a refusal before it is not that turn's outcome; in a self-started turn, or for a
// delivery that arrives after this result, the delivery starts a turn of its
// own, and the refused turn is reported as it ended. A delivery in flight — written to the inbox
// and not yet taken from the loop's channel — is therefore the second case, deliberately: the
// bridge reports the turn it actually ended rather than waiting to see whether something more is
// on its way, since such a wait would hold every refused turn open for as long as the inbox might
// still speak, and the daemon's count of refusals is of turns that ended.
//
// The turn's end also carries a prompt_result when a prompt of the daemon's started it, and that
// frame says whether the provider failed the turn (providerFailed). A result that ends a step
// and not the turn says nothing — the turn runs on — so a turn of several steps is answered by
// the result that ended it. A command's result ends neither, so it carries no prompt_result.
func (b *bridge) result(res resultLine) {
	if b.seeding {
		b.seeding = false
		if res.isError {
			b.log.Printf("the session's seed failed (%s: %s); the claim registers no transcript until one is written", res.subtype, strings.Join(res.errors, "; "))
		} else {
			b.log.Printf("seeded session %s as %q", b.cfg.SessionID, b.cfg.Title)
		}
		b.releaseStartup()
		return
	}
	if b.commandResult {
		b.commandResult = false
		b.log.Printf("ignoring the %s result of the command Claude Code is running", res.subtype)
		return
	}
	if b.turn == "" {
		b.log.Printf("ignoring a %s result outside any turn", res.subtype)
		return
	}
	stepped := b.stepping
	b.stepping, b.stepInitialized = false, false
	b.refusal = ""
	pending := b.pendingStop != nil
	aborted := pending && res.interrupted()
	stopOutcome := "nothing"
	var withdrawn []string
	// A result that ends the step before the interrupt takes it stops the turn only where the
	// turn would have gone on: in a turn the bridge stepped, the queued delivery would have been
	// the next step, and the turn ends here instead. A turn Claude Code started by itself ends
	// here with or without the stop, and its queue starts the next turn, so the stop is nothing
	// and the queue stays as it is.
	if pending && (aborted || stepped && len(b.queue) > 0) {
		stopOutcome = "stopped"
		withdrawn = b.withdrawForStop(aborted)
	}
	answerAll(b.taking, errNotTaken)
	b.taking = nil
	failure := ""
	if aborted {
		b.emitRaw(map[string]any{"type": "message_end", "message": map[string]any{
			"role": "assistant", "stopReason": "aborted"}})
	} else if res.isError {
		// Oh My Pi reports a failed step as the assistant message that ends it, stopReason "error";
		// the daemon reads neither, so the log line is what puts the failure on the pane and the
		// turn's own report is what the daemon counts.
		failure = "Claude Code: " + res.subtype + " " + strings.Join(res.errors, "; ")
		if providerFailed(res) {
			b.refusal = failure
			b.log.Printf("the turn failed: %s", failure)
		} else {
			b.log.Printf("the turn failed, for a reason that is not the provider failing it, so it counts toward no run of refusals: %s", failure)
		}
		b.emitRaw(map[string]any{"type": "message_end", "message": map[string]any{
			"role": "assistant", "stopReason": "error", "errorMessage": failure}})
	}
	if !pending && stepped && len(b.queue) > 0 {
		b.sendQueued()
		return
	}
	refusal := b.refusal
	b.refusal = ""
	b.emit(shimwire.AgentEnd{})
	// The turn is the daemon's prompt's while promptRun names it, which the prompt_result below
	// says to the daemon; a turn with none ran no prompt of the daemon's, and its report alone is
	// what the daemon judges it by (turnReports).
	b.reports.turnEnded(refusal, res.httpStatus, b.promptRun != "")
	if prompt := b.promptRun; prompt != "" {
		// The turn that ran the daemon's prompt is over, and this is what says it was that
		// prompt's: an agent_end names no prompt, and a turn Claude Code started by itself when a
		// background task finished ends with one just like it.
		//
		// A turn the provider failed says so here as Oh My Pi does, in the frame's error object:
		// a prompt_result without one is a turn that ended, which the daemon retires the task
		// on. Only a provider failure carries one (providerFailed), because the daemon keeps the
		// task and sends it again for every error in this frame: a turn Claude Code's own limit
		// ended, or one a tool failed in, is work the agent did and no provider's fault, and the
		// daemon counts neither as a provider-error turn. The message is Claude Code's own
		// words, the same the message_end above carries, and the status is the one Claude Code
		// named in api_error_status, zero when it named none — a content filter's refusal names
		// none (testdata/refusal-turn.jsonl:5). Retryable stays false: the daemon decides from
		// the status alone (supervise's classifyProviderError).
		b.promptRun = ""
		result := shimwire.PromptResult{ID: prompt, AgentInvoked: true}
		if providerFailed(res) {
			result.Error = &shimwire.PromptError{Message: failure, HTTPStatus: res.httpStatus}
		}
		b.emit(result)
	}
	b.answerStop(stopOutcome, withdrawn, nil)
	b.turn = ""
	b.publishTurn()
	if len(b.queue) > 0 {
		b.sendQueued()
	}
}

// writeUser sends text to Claude Code as one user message: blocks as its content where a delivery
// carried them — Claude Code's own content blocks, written as they came and read by no one here —
// and the one text block of text where it did not. Where blocks are given, text is still the
// message's text and is what the echo is matched against (echoed), since the blocks carry it.
//
// A user message of the bridge's own closes no command's block: the command runs on, and writes
// its own result whether or not Claude Code has read this message first. Closing it here would
// leave that result ending this message's step — the delivery the step carried answered
// errNotTaken and sent to the agent a second time, a prompt answered with its prompt_result
// before its turn had run — and a person's `/compact` runs for 6 to 29 s (measured in this
// issue), long enough for a delivery or the daemon's prompt to arrive inside the block. A block
// is closed by its own `completed` row (commandLifecycle).
func (b *bridge) writeUser(text string, blocks []json.RawMessage) {
	content := any([]map[string]string{{"type": "text", "text": text}})
	if len(blocks) > 0 {
		content = blocks
	}
	b.writeClaude(map[string]any{"type": "user", "message": map[string]any{"role": "user", "content": content}})
}

// writeClaude queues v for Claude Code as one stream-json line.
func (b *bridge) writeClaude(v any) {
	line, err := json.Marshal(v)
	if err != nil {
		b.log.Printf("could not write to Claude Code: %v", err)
		return
	}
	b.toClaude.put(append(line, '\n'), "")
}

func (b *bridge) respond(r shimwire.Response) { b.emit(r) }

// emit queues f for the shim, encoded and checked as shimwire's Writer writes a frame.
func (b *bridge) emit(f shimwire.Frame) {
	if err := b.frames.WriteFrame(f); err != nil {
		b.log.Printf("could not write a %s frame to the shim: %v", f.FrameType(), err)
		return
	}
	b.toShim.put(b.encoded.take(), f.FrameType())
}

// emitRaw queues v for the shim as one frame line; a line over the frame limit is a pane summary
// the shim goes without.
func (b *bridge) emitRaw(v map[string]any) {
	line, err := json.Marshal(v)
	if err == nil {
		err = b.frames.WriteLine(line)
	}
	switch {
	case err == nil:
		b.toShim.put(b.encoded.take(), "")
	case !errors.Is(err, shimwire.ErrLineTooLong):
		b.log.Printf("could not write to the shim: %v", err)
	}
}

// lineCopy is where frames writes each line it encodes: a copy of the line, which take hands over
// for the shim's queue to own.
type lineCopy struct{ line []byte }

func (c *lineCopy) Write(p []byte) (int, error) {
	c.line = bytes.Clone(p)
	return len(p), nil
}

func (c *lineCopy) take() []byte {
	line := c.line
	c.line = nil
	return line
}
