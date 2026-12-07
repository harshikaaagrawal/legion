package claudebridge

import (
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	initializeTimeout = 30 * time.Second
	turnStopTimeout   = 3 * time.Second
	initializeID      = "legion-initialize"
	interruptPrefix   = "legion-interrupt-"
)

type stopRequest struct {
	id, turn string
	answer   chan<- InboxAnswer
}

// turnStop belongs to the current step of the named turn. No step can start until the
// result resolves the stop (or its bound expires), so the queue prefix and the current,
// still unechoed taking deliveries are all the deliveries the press can withdraw.
type turnStop struct {
	requests        []stopRequest
	queued          int
	deferred, retry bool
	bound           <-chan time.Time
	started         time.Time
}

func (b *bridge) holdingStartup() bool { return b.seeding || b.initializeBound != nil }

func (b *bridge) releaseStartup() {
	if b.claudeExited {
		return
	}
	held := b.held
	b.held = nil
	for _, line := range held {
		b.fromDaemon(line)
	}
	if b.turn == "" && len(b.queue) > 0 {
		b.sendQueued()
	}
}

func (b *bridge) writeControl(id, subtype string) {
	b.writeClaude(map[string]any{"type": "control_request", "request_id": id,
		"request": map[string]string{"subtype": subtype}})
}

func (b *bridge) controlResponse(id, subtype string) {
	switch {
	case id == initializeID && b.initializeBound != nil && !b.claudeExited && (subtype == "success" || subtype == "error"):
		b.log.Printf("initialize control response: %s", subtype)
		b.initializeBound = nil
		b.releaseStartup()
	case strings.HasPrefix(id, interruptPrefix):
		// A success also comes for an idle or dropped interrupt. Only the step's result can
		// tell us how it ended; keeping the request id here also identifies late acknowledgments.
		b.log.Printf("interrupt control response %s: %s", id, subtype)
	}
}

func (b *bridge) requestStop(req stopRequest, deferred bool) {
	b.expireStopIfReady()
	switch {
	case b.claudeExited:
		req.answer <- InboxAnswer{ID: req.id, Error: errClaudeExited.Error()}
		b.log.Printf("stop %s of turn %s: %s", req.id, req.turn, errClaudeExited)
	case b.turn == "" || req.turn != b.turn:
		req.answer <- InboxAnswer{ID: req.id, OK: true, Outcome: "nothing"}
		b.log.Printf("stop %s of turn %s: nothing in 0 ms, withdrew []", req.id, req.turn)
	case b.pendingStop != nil:
		b.pendingStop.requests = append(b.pendingStop.requests, req)
		b.log.Printf("stop %s joins stop %s", req.id, b.pendingStop.requests[0].id)
	default:
		b.pendingStop = &turnStop{
			requests: []stopRequest{req}, queued: len(b.queue), deferred: deferred,
			bound: b.cfg.clock().After(turnStopTimeout), started: time.Now(),
		}
		if deferred {
			b.log.Printf("stop %s waits for Claude Code's output", req.id)
		} else {
			b.sendFirstInterrupt()
		}
	}
}

func (b *bridge) sendFirstInterrupt() {
	b.expireStopIfReady()
	p := b.pendingStop
	if p == nil {
		return
	}
	p.deferred = false
	p.retry = b.stepping && (!b.stepInitialized || b.commandInit || b.commandResult)
	b.interrupt()
}

func (b *bridge) interrupt() {
	if b.claudeExited || b.toClaude.closed {
		return
	}
	b.interrupts++
	b.writeControl(interruptPrefix+strconv.FormatUint(b.interrupts, 10), "interrupt")
}

func (b *bridge) stopBound() <-chan time.Time {
	if b.pendingStop != nil && !b.claudeExited {
		return b.pendingStop.bound
	}
	return nil
}

func (b *bridge) expireStopIfReady() {
	select {
	case <-b.stopBound():
		b.answerStop("not_taken", nil, nil)
	default:
	}
}

func (b *bridge) answerStop(outcome string, withdrawn []string, err error) {
	p := b.pendingStop
	if p == nil {
		return
	}
	b.pendingStop = nil
	answer := InboxAnswer{OK: err == nil, Outcome: outcome}
	label := outcome
	if err != nil {
		answer.Error = err.Error()
		label = answer.Error
	}
	if outcome == "stopped" {
		if withdrawn == nil {
			withdrawn = []string{}
		}
		answer.Withdrawn = &withdrawn
	}
	elapsed := time.Since(p.started).Milliseconds()
	for _, req := range p.requests {
		answer.ID = req.id
		b.log.Printf("stop %s of turn %s: %s in %d ms, withdrew %v", req.id, req.turn, label, elapsed, withdrawn)
		req.answer <- answer
	}
}

func (res resultLine) interrupted() bool {
	switch res.terminalReason {
	case "aborted_streaming", "aborted_tools", "stop_hook_prevented":
		return true
	}
	return false
}

// withdrawForStop removes only captured person deliveries, leaving everything else in
// order. A step of the bridge's that ended by itself, with no captured person delivery
// queued, withdraws nothing: the next delivery starts its own turn.
func (b *bridge) withdrawForStop(aborted bool) []string {
	captured := b.queue[:b.pendingStop.queued]
	person := func(d delivery) bool { return d.message != "" }
	if len(b.taking) == 0 && len(captured) == 0 {
		return nil
	}
	if !aborted && !slices.ContainsFunc(captured, person) {
		return nil
	}
	var ids []string
	var reason string
	withdraw := func(d delivery) bool {
		if d.message == "" {
			return false
		}
		if reason == "" {
			reason = "withdrawn by a stop of turn " + b.turn
		}
		d.answer <- InboxAnswer{ID: d.id, Error: reason, Code: "withdrawn"}
		ids = append(ids, d.message)
		return true
	}
	b.taking = slices.DeleteFunc(b.taking, withdraw)
	n := len(slices.DeleteFunc(captured, withdraw))
	b.queue = slices.Delete(b.queue, n, len(captured))
	return ids
}

func (b *bridge) addWatch(w *turnWatch) {
	if b.watches == nil {
		b.watches = make(map[*turnWatch]struct{})
	}
	b.watches[w] = struct{}{}
	w.updates <- b.turn
	b.log.Print("turn watch subscribed")
}

func (b *bridge) removeWatch(w *turnWatch) {
	if _, exists := b.watches[w]; exists {
		delete(b.watches, w)
		b.log.Printf("turn watch %s closed", w.id)
	}
}

func (b *bridge) publishTurn() {
	for w := range b.watches {
		select {
		case w.updates <- b.turn:
		default:
			b.log.Print("closing a turn watch that stopped reading")
			delete(b.watches, w)
			close(w.dropped)
		}
	}
}
