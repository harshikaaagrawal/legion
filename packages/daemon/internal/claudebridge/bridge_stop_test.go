package claudebridge

import (
	"errors"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/shimwire"
)

const (
	toolStop          = "stoppable interrupt-tool.jsonl"
	earlyStop         = "stoppable interrupt-again-at-init.jsonl"
	beforePromptCheck = "stoppable interrupt-before-prompt-check.jsonl"
)

type stopWireAnswer struct {
	ID        string   `json:"id"`
	OK        bool     `json:"ok"`
	Error     string   `json:"error"`
	Code      string   `json:"code"`
	Outcome   string   `json:"outcome"`
	Withdrawn []string `json:"withdrawn"`
}

func (c *inboxClient) stopAnswer(id, outcome string, withdrawn ...string) {
	c.t.Helper()
	var got stopWireAnswer
	c.readLine(&got)
	if got.ID != id || !got.OK || got.Error != "" || got.Code != "" || got.Outcome != outcome ||
		!slices.Equal(got.Withdrawn, withdrawn) || (got.Withdrawn != nil) != (outcome == "stopped") {
		c.t.Fatalf("stop answer %+v, want %s ok %s, withdrawn %q (present only on stopped)", got, id, outcome, withdrawn)
	}
}

func (c *inboxClient) person(id, message, content string) {
	c.t.Helper()
	c.writeLine(map[string]string{"id": id, "message": message, "content": content})
}

func (c *inboxClient) deliveryAnswer(id, errText, code string) {
	c.t.Helper()
	var got stopWireAnswer
	c.readLine(&got)
	if got.ID != id || got.OK != (errText == "") || got.Error != errText || got.Code != code || got.Outcome != "" || got.Withdrawn != nil {
		c.t.Fatalf("delivery answer %+v, want id %q, error %q, code %q", got, id, errText, code)
	}
}

func (r *rig) requestStop(id, turn string) *inboxClient {
	r.t.Helper()
	c := r.dialInbox()
	c.writeLine(map[string]string{"id": id, "kind": "stop", "turn": turn})
	return c
}

func (r *rig) watch(id string) *inboxClient {
	r.t.Helper()
	c := r.dialInbox()
	c.writeLine(map[string]string{"id": id, "kind": "turns"})
	return c
}

var namedTurn = regexp.MustCompile(`^[0-9a-f]{32}$`)

func (c *inboxClient) turnState(id string, running bool) string {
	c.t.Helper()
	var got struct {
		ID      string `json:"id"`
		Turn    string `json:"turn"`
		Running *bool  `json:"running"`
	}
	c.readLine(&got)
	if got.ID != id || got.Running == nil || *got.Running != running ||
		(running && !namedTurn.MatchString(got.Turn)) || (!running && got.Turn != "") {
		c.t.Fatalf("turn state %+v, want %s running=%t and a turn id only while running", got, id, running)
	}
	return got.Turn
}

func (r *rig) idleWatch() *inboxClient {
	r.t.Helper()
	w := r.watch("watch")
	w.turnState("watch", false)
	return w
}

func (r *rig) interruptCount() int {
	return strings.Count(r.recorded(), `"subtype":"interrupt"`)
}

func (r *rig) expectInterrupts(n int) {
	r.t.Helper()
	if got := r.interruptCount(); got != n {
		r.t.Fatalf("Claude Code read %d interrupts, want %d:\n%s", got, n, r.recorded())
	}
}

func (r *rig) waitInterrupts(n int) {
	r.t.Helper()
	r.waitFor(fmt.Sprintf("Claude Code to read %d interrupts", n), func() bool { return r.interruptCount() >= n })
	r.expectInterrupts(n)
}

func (r *rig) sawInput(text string) {
	r.t.Helper()
	r.waitFor("Claude Code to read "+text, func() bool { return strings.Contains(r.recorded(), text) })
}

func (r *rig) endPrompt(id string, aborted bool) map[string]any {
	r.t.Helper()
	if aborted {
		frame := r.expect("message_end", nil)
		message, _ := frame["message"].(map[string]any)
		if message["stopReason"] != "aborted" || message["errorMessage"] != nil {
			r.t.Fatalf("stopped message_end = %v", frame)
		}
	}
	r.expect("agent_end", nil)
	return r.expect("prompt_result", map[string]any{"id": id, "agentInvoked": true})
}

func (r *rig) beginStopPrompt(body string) string {
	r.t.Helper()
	w := r.idleWatch()
	return r.startWatchedPrompt(w, body)
}

func (r *rig) startWatchedPrompt(w *inboxClient, body string) string {
	r.t.Helper()
	r.prompt("prompt", body)
	turn := w.turnState("watch", true)
	r.expect("agent_start", nil)
	switch body {
	case toolStop, "stoppable interrupt-at-init.jsonl", "stoppable interrupt-race-success.jsonl",
		"stoppable interrupt-in-stop-hook.jsonl", "stop-provider":
		// The model frame proves that the bridge has processed the step's init.
		if got := r.nextRaw()["type"]; got != "legion_set_model" {
			r.t.Fatalf("want the step's init before stop, got %s", got)
		}
	}
	return turn
}

// The feature sign is this socket's path; the old delivery shape still works.
func TestTheBridgeTellsClaudeCodeItReadsAStopLine(t *testing.T) {
	for _, inherited := range []string{"", "/different/inbox.sock"} {
		t.Run("inherited="+inherited, func(t *testing.T) {
			r := newRigWithEnv(t, []string{"LEGION_CLAUDE_INBOX_STOP=" + inherited}, "--resume", sessionID)
			r.sawInput(`"subtype":"initialize"`)
			path := inboxPathOf(t, r)
			if !strings.Contains(r.recorded(), "\ninbox-stop "+path+"\n") {
				t.Fatalf("Claude Code did not get the inbox path as the stop sign:\n%s", r.recorded())
			}
		})
	}
}

func TestALineWithNoKindIsADeliveryWhateverElseItCarries(t *testing.T) {
	r := newRig(t, "--resume", sessionID)
	c := r.dialInbox()
	c.writeLine(map[string]string{"id": "delivery", "content": "say legacy shape", "message": "dispatch-id", "unknown": "ignored"})
	r.expect("agent_start", nil)
	c.deliveryAnswer("delivery", "", "")
	r.expect("agent_end", nil)
	if got := strings.Count(r.recorded(), `"type":"user"`); got != 1 || !strings.Contains(r.recorded(), `"text":"say legacy shape"`) {
		t.Fatalf("want one user line for the delivery:\n%s", r.recorded())
	}
}

// One subtest for each state of the bridge a stop line can find. The direct calls below also
// appear as named tests for the result, clock, connection and initialization behavior so each
// can be run on its own.
func TestAStopLineInEachBridgeState(t *testing.T) {
	t.Run("Claude Code has exited", TestAStopWhenClaudeCodeHasExitedIsAnError)
	t.Run("seed or initialize holds the first line", TestAResumedSessionHoldsItsFirstLineUntilClaudeCodeAnswersInitialize)
	for _, command := range []bool{false, true} {
		t.Run(fmt.Sprintf("idle command=%t", command), func(t *testing.T) {
			var env []string
			if command {
				env = append(env, "FAKE_CLAUDE_OPEN_COMMAND=idle")
			}
			r := newRigWithEnv(t, env, "--resume", sessionID)
			if command {
				r.sawInput(`"request_id":"command-open"`)
			}
			r.idleWatch()
			r.requestStop("stop", "old").stopAnswer("stop", "nothing")
			if r.state("idle") {
				t.Fatal("the stop or the command started a turn")
			}
			if command {
				r.release("command-idle")
			}
			r.prompt("next", "say still idle until this prompt")
			r.expect("agent_start", nil)
			r.endPrompt("next", false)
			r.expectInterrupts(0)
		})
	}
	t.Run("another turn runs", func(t *testing.T) {
		r := newRig(t, "--resume", sessionID)
		w := r.idleWatch()
		r.prompt("first", "say first")
		r.expect("agent_start", nil)
		old := w.turnState("watch", true)
		r.endPrompt("first", false)
		w.turnState("watch", false)
		r.prompt("second", "wait finish")
		r.expect("agent_start", nil)
		w.turnState("watch", true)
		r.requestStop("old-stop", old).stopAnswer("old-stop", "nothing")
		if !r.state("still-running") {
			t.Fatal("the stale stop ended the current turn")
		}
		r.release("finish")
		r.endPrompt("second", false)
		r.expectInterrupts(0)
	})
	t.Run("same turn stop pending", TestASecondStopOfATurnGetsTheFirstsAnswer)
	t.Run("step before init", func(t *testing.T) { testEarlyStop(t, false) })
	t.Run("step after init", func(t *testing.T) { testAbortedResult(t, toolStop, 1) })
	t.Run("self-started", func(t *testing.T) {
		r := newRigWithEnv(t, []string{"FAKE_CLAUDE_SELF_STARTED=interrupt-self-started.jsonl"}, "--resume", sessionID)
		w := r.idleWatch()
		r.release("self-start")
		turn := w.turnState("watch", true)
		r.expect("agent_start", nil)
		c := r.requestStop("background-stop", turn)
		r.waitInterrupts(1)
		r.release("stop-result")
		c.stopAnswer("background-stop", "stopped")
		r.expect("message_end", nil)
		r.expect("agent_end", nil)
		w.turnState("watch", false)
		r.expectInterrupts(1)
	})
	t.Run("step written behind a command", func(t *testing.T) { testEarlyStop(t, true) })
	t.Run("shim holds Claude output", func(t *testing.T) {
		clock := &stopClock{}
		r := startRig(t, []string{"FAKE_CLAUDE_STOP_BURST=1"}, clock, "--resume", sessionID)
		turn := r.beginStopPrompt(toolStop)
		r.logged("Claude Code's output waits")
		c := r.requestStop("held-stop", turn)
		r.logged("held-stop waits for Claude Code's output")
		r.expectInterrupts(0)
		for range 3*framesHighWater + 1 { // the burst plus the tool call of interrupt-tool.jsonl
			if got := r.nextWithSummaries()["type"]; got != "tool_execution_start" {
				t.Fatalf("while draining backpressure, got %s", got)
			}
		}
		r.waitInterrupts(1)
		r.release("stop-result")
		c.stopAnswer("held-stop", "stopped")
		r.endPrompt("prompt", true)
	})
	t.Run("result already written while the shim is behind", func(t *testing.T) {
		r := newRigOn(t, &stopClock{}, "--resume", sessionID)
		turn := r.beginStopPrompt("stop-backpressure")
		r.logged("Claude Code's output waits")
		c := r.requestStop("held-stop", turn)
		r.logged("held-stop waits for Claude Code's output")
		r.release("stop-result")
		r.sawInput("out natural result")
		r.endPrompt("prompt", false) // also drains the tool summaries
		c.stopAnswer("held-stop", "nothing")
		r.prompt("next", "say next")
		r.expect("agent_start", nil)
		r.endPrompt("next", false)
		r.expectInterrupts(0)
	})
}

func testEarlyStop(t *testing.T, command bool) {
	t.Helper()
	var env []string
	if command {
		env = append(env, "FAKE_CLAUDE_OPEN_COMMAND=1")
	}
	r := startRig(t, env, &stopClock{}, "--resume", sessionID)
	if command {
		r.sawInput(`"request_id":"command-open"`)
	} else {
		// The dropped interrupt was measured on a turn after the first.
		r.prompt("warmup", "say first")
		r.expect("agent_start", nil)
		r.endPrompt("warmup", false)
	}
	turn := r.beginStopPrompt(earlyStop)
	c := r.requestStop("early", turn)
	if command {
		r.sawInput(`"request_id":"command-result"`)
		r.logged("ignoring the success result of the command Claude Code is running")
	}
	r.waitInterrupts(2)
	r.release("stop-result")
	c.stopAnswer("early", "stopped")
	r.endPrompt("prompt", true)
	r.prompt("next", "say next")
	r.expect("agent_start", nil)
	r.endPrompt("next", false)
	r.expectInterrupts(2)
}

// Only the step's init spends the retry, and no next init inherits it.
func TestAStopBeforeTheStepsInitIsWrittenAgainAtThatInit(t *testing.T) {
	t.Run("a dropped interrupt is written again at the step's init", func(t *testing.T) { testEarlyStop(t, false) })
	t.Run("command init is not the step's", func(t *testing.T) { testEarlyStop(t, true) })
	t.Run("a result disarms the retry", func(t *testing.T) {
		r := newRigOn(t, &stopClock{}, "--resume", sessionID)
		turn := r.beginStopPrompt("stop-no-init")
		c := r.requestStop("stop", turn)
		r.waitInterrupts(1)
		r.release("stop-result")
		c.stopAnswer("stop", "nothing")
		r.endPrompt("prompt", false)
		r.prompt("next", "say next")
		r.expect("agent_start", nil)
		r.endPrompt("next", false)
		r.expectInterrupts(1)
	})
	t.Run("a timeout disarms the retry", func(t *testing.T) {
		clock := &stopClock{}
		r := newRigOn(t, clock, "--resume", sessionID)
		turn := r.beginStopPrompt("stoppable interrupt-dropped-before-init.jsonl")
		c := r.requestStop("stop", turn)
		r.waitInterrupts(1)
		clock.raise(3 * time.Second)
		c.stopAnswer("stop", "not_taken")
		r.release("stop-init")
		r.release("stop-result")
		r.endPrompt("prompt", false)
		r.prompt("next", "say next")
		r.expect("agent_start", nil)
		r.endPrompt("next", false)
		r.expectInterrupts(1)
	})
}

func testAbortedResult(t *testing.T, body string, interrupts int) {
	t.Helper()
	r := newRigOn(t, &stopClock{}, "--resume", sessionID)
	turn := r.beginStopPrompt(body)
	c := r.requestStop("proof", turn)
	r.waitInterrupts(interrupts)
	r.logged("interrupt control response")
	c.noAnswer()
	r.release("stop-result")
	c.stopAnswer("proof", "stopped")
	r.endPrompt("prompt", true)
	r.logged("stop proof of turn " + turn + ": stopped in ")
	r.expectInterrupts(interrupts)
}

// The nested control response is never the result, regardless of result subtype.
func TestAStopIsAnsweredStoppedOnlyAtTheAbortedResult(t *testing.T) {
	for _, tc := range []struct {
		file       string
		interrupts int
	}{
		{"interrupt-tool.jsonl", 1}, {"interrupt-at-init.jsonl", 1},
		{"interrupt-race-success.jsonl", 1}, {"interrupt-in-stop-hook.jsonl", 1},
		{"interrupt-before-prompt-check.jsonl", 2},
	} {
		t.Run(tc.file, func(t *testing.T) { testAbortedResult(t, "stoppable "+tc.file, tc.interrupts) })
	}
}

// The same process takes the next prompt and delivery in the same session.
func TestAStoppedTurnEndsOnceWithNoProviderFailure(t *testing.T) {
	r := newReportingRig(t, "--resume", sessionID)
	turn := r.beginStopPrompt(toolStop)
	c := r.requestStop("stop", turn)
	r.waitInterrupts(1)
	r.prompt("next", "say retry")
	r.expect("response", map[string]any{"id": "next", "success": false, "code": shimwire.CodeSessionBusy})
	r.release("stop-result")
	c.stopAnswer("stop", "stopped")
	if frame := r.endPrompt("prompt", true); frame["error"] != nil {
		t.Fatalf("stopped prompt result: %v", frame)
	}
	if got := r.reported(); got.Outcome != claim.TurnClean || got.Unprompted || got.Sequence != 1 || got.Message != "" || got.HTTPStatus != 0 {
		t.Fatalf("stop report = %+v", got)
	}
	if strings.Contains(r.log.String(), "the turn failed") || strings.Contains(r.recorded(), "say retry") {
		t.Fatalf("stop was logged as failure or a busy prompt reached Claude Code")
	}
	r.prompt("next", "say retry")
	r.expect("agent_start", nil)
	r.endPrompt("next", false)
	if got := r.reported(); got.Sequence != 2 || got.Outcome != claim.TurnClean {
		t.Fatalf("retry report = %+v", got)
	}
	inbox := r.dialInbox()
	inbox.deliver("next-delivery", "say next delivery")
	r.expect("agent_start", nil)
	inbox.deliveryAnswer("next-delivery", "", "")
	r.expect("agent_end", nil)
	if got := r.reported(); got.Sequence != 3 || !got.Unprompted || got.Outcome != claim.TurnClean {
		t.Fatalf("delivery report = %+v", got)
	}
	if raw := r.recorded(); strings.Count(raw, "\npid ") != 1 || !strings.Contains(raw, "--resume "+sessionID) {
		t.Fatalf("stop changed the process or session:\n%s", raw)
	}
}

// Only unechoed person deliveries captured for the stop are withdrawn, in delivery order.
func TestAStopWithdrawsThePersonsDeliveriesItHeld(t *testing.T) {
	for _, person := range []bool{true, false} {
		t.Run(fmt.Sprintf("taking is a person=%t", person), func(t *testing.T) {
			r := newRigOn(t, &stopClock{}, "--resume", sessionID)
			w, inbox := r.idleWatch(), r.dialInbox()
			if person {
				inbox.person("taking", "dispatch-taking", beforePromptCheck)
			} else {
				inbox.deliver("taking", beforePromptCheck)
			}
			turn := w.turnState("watch", true)
			r.expect("agent_start", nil)
			inbox.person("queued", "dispatch-queued", "say must not run")
			r.logged("Envoy delivery queued waits")
			c := r.requestStop("stop", turn)
			r.waitInterrupts(2)
			r.release("stop-result")
			withdrawn := "withdrawn by a stop of turn " + turn
			if person {
				inbox.deliveryAnswer("taking", withdrawn, "withdrawn")
				c.stopAnswer("stop", "stopped", "dispatch-taking", "dispatch-queued")
			} else {
				inbox.deliveryAnswer("taking", "Claude Code ended the step without taking the delivery", "")
				c.stopAnswer("stop", "stopped", "dispatch-queued")
			}
			inbox.deliveryAnswer("queued", withdrawn, "withdrawn")
			r.expect("message_end", nil)
			r.expect("agent_end", nil)
			w.turnState("watch", false)
			if r.state("withdrawn") || strings.Contains(r.recorded(), "say must not run") {
				t.Fatal("withdrawn delivery ran")
			}
		})
	}
}

// A stop leaves non-person deliveries and post-press deliveries in order.
func TestAStopLeavesAnAgentsDeliveryToStartTheNextTurn(t *testing.T) {
	r := newRigOn(t, &stopClock{}, "--resume", sessionID)
	w := r.idleWatch()
	turn := r.startWatchedPrompt(w, toolStop)
	inbox := r.dialInbox()
	inbox.deliver("agent", "say agent message")
	inbox.deliver("phase", "say phase notice")
	r.logged("Envoy delivery phase waits")
	c := r.requestStop("stop", turn)
	r.waitInterrupts(1)
	r.release("stop-result")
	c.stopAnswer("stop", "stopped")
	r.endPrompt("prompt", true)
	w.turnState("watch", false)
	if w.turnState("watch", true) == turn {
		t.Fatal("the agent's delivery reused the stopped turn")
	}
	inbox.deliveryAnswer("agent", "", "")
	inbox.deliveryAnswer("phase", "", "")
	r.expect("agent_start", nil)
	r.expect("agent_end", nil)
}

func TestADeliveryAfterTheStopLineIsNotTheStops(t *testing.T) {
	r := newRigOn(t, &stopClock{}, "--resume", sessionID)
	turn := r.beginStopPrompt(toolStop)
	inbox := r.dialInbox()
	inbox.person("before", "dispatch-before", "say before stop")
	r.logged("Envoy delivery before waits")
	c := r.requestStop("stop", turn)
	r.waitInterrupts(1)
	inbox.person("after", "dispatch-after", "say after stop")
	r.logged("Envoy delivery after waits")
	r.release("stop-result")
	c.stopAnswer("stop", "stopped", "dispatch-before")
	inbox.deliveryAnswer("before", "withdrawn by a stop of turn "+turn, "withdrawn")
	inbox.deliveryAnswer("after", "", "")
	r.endPrompt("prompt", true)
	r.expect("agent_start", nil)
	r.expect("agent_end", nil)
	if strings.Contains(r.recorded(), "say before stop") {
		t.Fatal("Claude Code read a withdrawn delivery")
	}
}

// A normal result can stop the bridge's next step, not the model step that ended. A turn Claude
// Code started by itself has no next step of the bridge's, so its stop is nothing and its queue
// starts the next turn.
func TestAStepThatEndsBeforeTheInterruptTakes(t *testing.T) {
	for _, queue := range []string{"none", "person", "agent"} {
		t.Run(queue, func(t *testing.T) {
			r := newRigOn(t, &stopClock{}, "--resume", sessionID)
			w := r.idleWatch()
			turn := r.startWatchedPrompt(w, "stop-no-init")
			inbox := r.dialInbox()
			switch queue {
			case "person":
				inbox.person("queued", "dispatch-id", "say person")
			case "agent":
				inbox.deliver("queued", "say agent")
			}
			if queue != "none" {
				r.logged("Envoy delivery queued waits")
			}
			c := r.requestStop("stop", turn)
			r.waitInterrupts(1)
			r.release("stop-result")
			switch queue {
			case "none":
				c.stopAnswer("stop", "nothing")
			case "person":
				c.stopAnswer("stop", "stopped", "dispatch-id")
				inbox.deliveryAnswer("queued", "withdrawn by a stop of turn "+turn, "withdrawn")
			case "agent":
				c.stopAnswer("stop", "stopped")
			}
			r.endPrompt("prompt", false)
			w.turnState("watch", false)
			if queue == "agent" {
				if w.turnState("watch", true) == turn {
					t.Fatal("agent delivery continued the stopped turn")
				}
				inbox.deliveryAnswer("queued", "", "")
				r.expect("agent_start", nil)
				r.expect("agent_end", nil)
			}
			r.expectInterrupts(1)
		})
	}
	t.Run("provider failure keeps its outcome", func(t *testing.T) {
		r := newReportingRig(t, "--resume", sessionID)
		turn := r.beginStopPrompt("stop-provider")
		inbox := r.dialInbox()
		inbox.person("queued", "dispatch-id", "say must not run")
		r.logged("Envoy delivery queued waits")
		c := r.requestStop("stop", turn)
		r.waitInterrupts(1)
		r.release("stop-result")
		c.stopAnswer("stop", "stopped", "dispatch-id")
		inbox.deliveryAnswer("queued", "withdrawn by a stop of turn "+turn, "withdrawn")
		frame := r.expect("message_end", nil)
		if message, _ := frame["message"].(map[string]any); message["stopReason"] != "error" {
			t.Fatalf("provider failure message_end = %v", frame)
		}
		result := r.endPrompt("prompt", false)
		failure, _ := result["error"].(map[string]any)
		if got := r.reported(); got.Outcome != claim.TurnRefused || got.HTTPStatus != 529 || got.Message == "" || failure["httpStatus"] != float64(529) {
			t.Fatalf("provider failure report %+v, prompt result %v", got, result)
		}
	})
	t.Run("a self-started turn keeps its queue", func(t *testing.T) {
		r := startRig(t, []string{"FAKE_CLAUDE_SELF_STARTED=ends-by-itself"}, &stopClock{}, "--resume", sessionID)
		w := r.idleWatch()
		r.release("self-start")
		turn := w.turnState("watch", true)
		r.expect("agent_start", nil)
		inbox := r.dialInbox()
		inbox.person("queued", "dispatch-id", "say person")
		r.logged("Envoy delivery queued waits")
		c := r.requestStop("stop", turn)
		r.waitInterrupts(1)
		r.release("stop-result")
		c.stopAnswer("stop", "nothing")
		r.expect("agent_end", nil)
		w.turnState("watch", false)
		if w.turnState("watch", true) == turn {
			t.Fatal("the queued delivery continued the self-started turn")
		}
		inbox.deliveryAnswer("queued", "", "")
		r.expect("agent_start", nil)
		r.expect("agent_end", nil)
		r.expectInterrupts(1)
	})
}

// The timer starts when the loop takes the line, not when it writes control.
func TestAStopThatNoResultAnswersInThreeSecondsDidNotTake(t *testing.T) {
	for _, backpressure := range []bool{false, true} {
		t.Run(fmt.Sprintf("backpressure=%t", backpressure), func(t *testing.T) {
			clock := &stopClock{}
			r := newRigOn(t, clock, "--resume", sessionID)
			body := "stop-no-init"
			if backpressure {
				body = "stop-backpressure"
			}
			turn := r.beginStopPrompt(body)
			if backpressure {
				r.logged("Claude Code's output waits")
			}
			inbox := r.dialInbox()
			inbox.person("keep", "dispatch-keep", "say after timeout")
			r.logged("Envoy delivery keep waits")
			c := r.requestStop("time-out", turn)
			if backpressure {
				r.logged("time-out waits for Claude Code's output")
			} else {
				r.waitInterrupts(1)
			}
			clock.raise(3*time.Second - time.Nanosecond)
			c.noAnswer()
			clock.raise(3 * time.Second)
			c.stopAnswer("time-out", "not_taken")
			r.release("stop-result")
			if backpressure {
				for range 3 * framesHighWater {
					if got := r.nextWithSummaries()["type"]; got != "tool_execution_start" {
						t.Fatalf("while draining backpressure, got %s", got)
					}
				}
			}
			inbox.deliveryAnswer("keep", "", "")
			r.endPrompt("prompt", false) // kept delivery is a step of the original turn
			if backpressure {
				r.expectInterrupts(0)
			} else {
				r.expectInterrupts(1)
			}
		})
	}
}

// Both callers get the same outcome and different request ids.
func TestASecondStopOfATurnGetsTheFirstsAnswer(t *testing.T) {
	r := newRigOn(t, &stopClock{}, "--resume", sessionID)
	turn := r.beginStopPrompt(toolStop)
	c := r.requestStop("first", turn)
	r.waitInterrupts(1)
	second := r.requestStop("second", turn)
	r.logged("stop second joins stop first")
	r.release("stop-result")
	c.stopAnswer("first", "stopped")
	second.stopAnswer("second", "stopped")
	r.endPrompt("prompt", true)
	r.expectInterrupts(1)
}

// An earlier delivery awaiting its echo does not share the stop connection's queue.
func TestAStopLineIsAnsweredOnItsOwnConnection(t *testing.T) {
	r := newRigOn(t, &stopClock{}, "--resume", sessionID)
	turn := r.beginStopPrompt(toolStop)
	d := r.dialInbox()
	d.deliver("agent", "held delivery-may-echo")
	r.logged("Envoy delivery agent waits")
	c := r.requestStop("stop", turn)
	r.waitInterrupts(1)
	r.release("stop-result")
	c.stopAnswer("stop", "stopped")
	r.endPrompt("prompt", true)
	r.expect("agent_start", nil)
	r.release("delivery-may-echo")
	d.deliveryAnswer("agent", "", "")
	r.expect("agent_end", nil)
}

// Two watches see the same edges, a late watch gets the current state, and turns have new ids.
func TestTheTurnsWatchNamesATurnBeforeClaudeCodesInit(t *testing.T) {
	for _, delivery := range []bool{true, false} {
		t.Run(fmt.Sprintf("delivery=%t", delivery), func(t *testing.T) {
			r := newRigWithEnv(t, []string{"FAKE_CLAUDE_INITIALIZE=before-user"}, "--resume", sessionID)
			a, b := r.idleWatch(), r.watch("second")
			b.turnState("second", false)
			inbox := r.dialInbox()
			if delivery {
				inbox.deliver("delivery", "say watched")
			} else {
				r.prompt("prompt", "say watched")
			}
			turn := a.turnState("watch", true)
			late := r.watch("late")
			if second, current := b.turnState("second", true), late.turnState("late", true); second != turn || current != turn {
				t.Fatalf("watches named %s, %s, %s", turn, second, current)
			}
			if strings.Contains(r.recorded(), "say watched") {
				t.Fatal("the test child read the user line before its gate opened")
			}
			r.expect("agent_start", nil)
			r.release("first-user")
			if delivery {
				inbox.deliveryAnswer("delivery", "", "")
				r.expect("agent_end", nil)
			} else {
				r.endPrompt("prompt", false)
			}
			a.turnState("watch", false)
			b.turnState("second", false)
			late.turnState("late", false)
			r.prompt("next", "say next")
			if got := a.turnState("watch", true); got == turn || b.turnState("second", true) != got {
				t.Fatalf("watches did not agree on a new id: %s after %s", got, turn)
			}
			r.expect("agent_start", nil)
			r.endPrompt("next", false)
		})
	}
	t.Run("self-started", func(t *testing.T) {
		r := newRigWithEnv(t, []string{"FAKE_CLAUDE_SELF_STARTED=interrupt-self-started.jsonl"}, "--resume", sessionID)
		a, b := r.idleWatch(), r.watch("second")
		b.turnState("second", false)
		r.release("self-start")
		turn := a.turnState("watch", true)
		if got := b.turnState("second", true); got != turn {
			t.Fatalf("self-started turn %s, second watch got %s", turn, got)
		}
		r.expect("agent_start", nil)
		c := r.requestStop("self", turn)
		r.waitInterrupts(1)
		r.release("stop-result")
		c.stopAnswer("self", "stopped")
		r.expect("message_end", nil)
		r.expect("agent_end", nil)
		a.turnState("watch", false)
		b.turnState("second", false)
	})
	t.Run("a closed watch releases its connection", func(t *testing.T) {
		r := newRig(t, "--resume", sessionID)
		w := r.idleWatch()
		_ = w.conn.Close()
		r.logged("turn watch watch closed")
		r.prompt("next", "say next")
		r.expect("agent_start", nil)
		r.endPrompt("next", false)
	})
	t.Run("an unread watch cannot hold shutdown", func(t *testing.T) {
		clock := &stopClock{}
		r := newRigOn(t, clock, "--resume", sessionID)
		// Fill the socket with one large watch id and verify that the blocked reader does not
		// prevent a turn's edges, or keep its connection open during shutdown.
		w := r.watch(strings.Repeat("w", 1<<20))
		r.logged("turn watch subscribed")
		r.prompt("next", "say next")
		r.expect("agent_start", nil)
		r.endPrompt("next", false)
		clock.raise(Grace + drainTimeout + inboxFlushTimeout + flushTimeout)
		r.stopped()
		if err := w.conn.SetReadDeadline(time.Now().Add(deadlineWait(t))); err != nil {
			t.Fatal(err)
		}
		select {
		case code := <-r.done:
			r.done <- code
		case <-time.After(deadlineWait(t)):
			t.Fatal("the unread watch held shutdown")
		}
		if _, err := io.Copy(io.Discard, w.conn); !errors.Is(err, io.EOF) && err != nil {
			t.Fatalf("watch connection did not close: %v", err)
		}
	})
	t.Run("a lagging watch is disconnected during the session", func(t *testing.T) {
		r := newRig(t, "--resume", sessionID)
		w := r.watch(strings.Repeat("w", 1<<20))
		r.logged("turn watch subscribed")
		for range inboxPending/2 + 2 {
			r.prompt("next", "say next")
			r.expect("agent_start", nil)
			r.endPrompt("next", false)
		}
		r.logged("closing a turn watch that stopped reading")
		if err := w.conn.SetReadDeadline(time.Now().Add(deadlineWait(t))); err != nil {
			t.Fatal(err)
		}
		if _, err := io.Copy(io.Discard, w.conn); err != nil {
			t.Fatalf("lagging watch did not close: %v", err)
		}
	})
}

func TestAnInboxLineOfAnUnknownKindIsRefused(t *testing.T) {
	r := newRig(t, "--resume", sessionID)
	c := r.dialInbox()
	c.writeLine(map[string]string{"id": "other", "kind": "other", "content": "say not a delivery"})
	c.deliveryAnswer("other", "the bridge reads no inbox line of kind other", "")
	if r.state("unchanged") {
		t.Fatal("unknown kind started a turn")
	}
}

// A stop or turns line that lacks what its kind needs is refused naming that line and what it
// lacks, and the bridge writes no interrupt for it, though the turn it names runs.
func TestAStopOrTurnsLineIsRefusedNamingWhatItLacks(t *testing.T) {
	r := newRig(t, "--resume", sessionID)
	turn := r.beginStopPrompt("wait finish")
	c := r.dialInbox()
	for _, tc := range []struct {
		line    map[string]string
		refusal string
	}{
		{map[string]string{"kind": "stop", "turn": turn}, "an inbox stop line has no id"},
		{map[string]string{"id": "no-turn", "kind": "stop"}, "an inbox stop line has no turn"},
		{map[string]string{"kind": "turns"}, "an inbox turns line has no id"},
	} {
		c.writeLine(tc.line)
		c.deliveryAnswer(tc.line["id"], tc.refusal, "")
	}
	if !r.state("still-running") {
		t.Fatal("a refused line ended the turn")
	}
	r.release("finish")
	r.endPrompt("prompt", false)
	// Claude Code reads its input in order, so an interrupt written for a refused line is read
	// before the next prompt.
	r.prompt("next", "say next")
	r.expect("agent_start", nil)
	r.endPrompt("next", false)
	r.expectInterrupts(0)
}

func TestTheBridgeStillRefusesClaudeCodesControlRequests(t *testing.T) {
	r := startRig(t, []string{"FAKE_CLAUDE_CONTROL_ON_STOP=1"}, &stopClock{}, "--resume", sessionID)
	turn := r.beginStopPrompt(toolStop)
	c := r.requestStop("stop", turn)
	r.sawInput(`"request_id":"tool-check"`)
	r.release("stop-result")
	c.stopAnswer("stop", "stopped")
	r.endPrompt("prompt", true)
	r.send(shimwire.Raw{Type: "abort", JSON: []byte(`{"type":"abort","id":"shim-abort"}`)})
	r.expect("response", map[string]any{"id": "shim-abort", "command": "abort", "success": false})
	r.expectInterrupts(1)
}

func TestAStopWhenClaudeCodeHasExitedIsAnError(t *testing.T) {
	r := newRigOn(t, &stopClock{}, "--resume", sessionID)
	turn := r.beginStopPrompt(toolStop)
	c := r.requestStop("exited", turn)
	r.waitInterrupts(1)
	// SIGTERM ends the stand-in before it writes a result (the result gate remains closed).
	r.stopped()
	c.deliveryAnswer("exited", "Claude Code has exited", "")
	r.expectInterrupts(1)
}

func TestAResumedSessionHoldsItsFirstLineUntilClaudeCodeAnswersInitialize(t *testing.T) {
	for _, mode := range []string{"hold", "error", "timeout", "fresh"} {
		t.Run(mode, func(t *testing.T) {
			clock := &stopClock{}
			env, flag := []string{"FAKE_CLAUDE_INITIALIZE=" + mode}, "--resume"
			if mode == "fresh" {
				env, flag = []string{"FAKE_CLAUDE_HOLD_SEED=1"}, "--session-id"
			}
			r := startRig(t, env, clock, flag, sessionID)
			inbox, w := r.dialInbox(), r.idleWatch()
			first := `"subtype":"initialize"`
			if mode == "fresh" {
				first = `"text":"/rename`
			}
			r.sawInput(first)
			var inputs []string
			for _, line := range strings.Split(r.recorded(), "\n") {
				if body, ok := strings.CutPrefix(line, "in "); ok {
					inputs = append(inputs, body)
				}
			}
			if len(inputs) != 1 || !strings.Contains(inputs[0], first) {
				t.Fatalf("first Claude input = %q, want %s only", inputs, first)
			}
			r.send(shimwire.Prompt{ID: "held", DeliveryID: "held-prompt", Message: "held held-prompt"})
			inbox.person("queued", "dispatch-queued", "say after hold")
			r.logged("Envoy delivery queued waits")
			r.requestStop("during-hold", "none").stopAnswer("during-hold", "nothing")
			if r.state("startup") || strings.Contains(r.recorded(), "held held-prompt") || strings.Contains(r.recorded(), "say after hold") {
				t.Fatal("a turn ran during startup")
			}
			switch mode {
			case "fresh":
				r.release("seed")
			case "timeout":
				clock.raise(30*time.Second - time.Nanosecond)
				if r.state("before-timeout") {
					t.Fatal("initialize hold ended early")
				}
				clock.raise(30 * time.Second)
				r.logged("no response to initialize within 30s")
			default:
				r.release("initialize")
			}
			w.turnState("watch", true)
			r.expect("response", map[string]any{"id": "held", "success": true})
			r.expect("agent_start", nil)
			r.sawInput("held held-prompt")
			if strings.Contains(r.recorded(), "say after hold") {
				t.Fatal("the delivery overtook the held prompt")
			}
			r.release("held-prompt")
			inbox.deliveryAnswer("queued", "", "")
			r.endPrompt("held", false)
			w.turnState("watch", false)
			r.expectInterrupts(0)
			if mode == "fresh" && strings.Contains(r.recorded(), `"subtype":"initialize"`) {
				t.Fatal("a fresh session sent initialize")
			}
		})
	}
	t.Run("first delivery stopped before the prompt check", func(t *testing.T) {
		r := startRig(t, []string{"FAKE_CLAUDE_INITIALIZE=hold"}, &stopClock{}, "--resume", sessionID)
		w, inbox := r.idleWatch(), r.dialInbox()
		inbox.person("first", "dispatch-first", "stoppable resume-initialize.jsonl")
		r.logged("Envoy delivery first waits")
		r.release("initialize")
		turn := w.turnState("watch", true)
		c := r.requestStop("first-stop", turn)
		r.waitInterrupts(2)
		r.release("stop-result")
		c.stopAnswer("first-stop", "stopped", "dispatch-first")
		inbox.deliveryAnswer("first", "withdrawn by a stop of turn "+turn, "withdrawn")
	})
}
