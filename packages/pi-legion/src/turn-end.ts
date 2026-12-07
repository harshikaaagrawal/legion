import type { AgentEndEvent, AgentEndMessage } from "@legion/pi-shared/pi-types";

/**
 * Whether Oh My Pi goes on with the turn an `agent_end` ended, itself, so the turn has not
 * settled: the host has already scheduled a retry, the next model of its fallback chain or a
 * hook's continuation (`willContinue`). An end that waits only on a background job's result
 * (`awaitingAsyncWork`) has settled: the job's result starts the next run, or, when the wait ends
 * with no wake, the host runs the turn's deferred `session_stop` pass and can publish the same
 * run's `agent_end` again (`AgentSession.#settleStoppedAgentEnd` and
 * `#maybeFinishDeferredAgentEnd`). `createRunEnds` identifies that republication. A steered
 * run's non-terminal end sets neither flag (`AgentEndEvent`), so it reads as settled here.
 *
 * Both readers of a settled turn ask this one question, so they never disagree about what a turn
 * is: the model fallback, which would record a refusal Oh My Pi goes on from
 * (`./model-fallback`), and the turn-outcome report, which would count each refused step of a
 * fallback walk as one more refused turn (`./turn-outcome`).
 */
export function turnGoesOn(event: AgentEndEvent): boolean {
  return event.willContinue === true && event.awaitingAsyncWork !== true;
}

/** What one `agent_end` is to a reader: the host's second publication of the end before it, a
 * run's own end, or the own end of a run that appended no reply (`createRunEnds`). */
export type RunEnd = "republished" | "own" | "no-reply";

/**
 * Tells the host's republished `agent_end` from a run's own end, for one pane. The host saves
 * ends it goes on from, including waits on background jobs and taken `session_stop` continuations
 * (`AgentSession.#settleContinuingAgentEnd` and `#emitSessionStopEvent`). Each publication
 * keeps the same message objects in a new array (`#settleAgentEnd`). A new `agent_start`
 * clears the saved end (`agent-session.ts:6992-6998`).
 *
 * A stop pass precedes the `willContinue` end if the host takes its continuation. The hidden
 * prompt carries a new `session-stop-continuation` message (`AgentSession.#emitSessionStopEvent`
 * and `#promptQueuedHiddenNextTurnMessages`). If the prompt starts no run,
 * `#maybeFinishDeferredAgentEnd` republishes the saved end as terminal without another pass.
 * With no intervening pass or start, the same last message identifies that republication.
 * A retry's start can precede the end it retries. A start clears any earlier pass, so such an
 * end does not count as a hook continuation on the strength of that pass.
 *
 * A run that appends no reply can end with an earlier reply still in the published context
 * (`AgentSession.#settleAgentEnd`). The cost cap or a deadline can stop the run before it sends
 * a request (`AgentSession.#refuseOverCostCap`, `agent-loop.ts:1665-1670, 2099-2145`).
 * On the `no-assistant-message` route, the host emits `session_stop` with no
 * `last_assistant_message` before `agent_end` (`agent-session.ts:7416-7461, 8943-8958`).
 * The pass distinguishes such an end (`stopPassed`), even if the retry's start arrived first.
 *
 * The host publishes an end it defers on a background job before that run's pass
 * (`AgentSession.#settleStoppedAgentEnd`). When a settled end has no pass and is not a
 * hook continuation's terminal republication, an earlier end can identify its last reply.
 * Only `agent_end` makes a reply count as seen. `message_end` carries a detached copy
 * (`extensionEventFromSessionEvent` in `lifecycle-mirror.ts`). `#settleAgentEnd` publishes
 * the context's own message objects. A retry can remove a failed reply from the active
 * context (`turn-recovery.ts:4526-4535`, `agent.ts:2126-2131`), so its end can carry an
 * older reply than the preceding end. An end the host continues without a background job
 * has its own reply, even if the retry's start arrived first.
 *
 * Without a pass, a settled end reads a reply as its own when no earlier end that the plugin
 * recorded for its claim carried it. That can be the last reply of a restored transcript, a reply
 * from a run whose end never came, or a reply an end carried before the claim registered.
 *
 * The deferred pass of a run with no reply comes before the same end published again
 * (`AgentSession.#maybeFinishDeferredAgentEnd`). That end still counts as a republication.
 *
 * It counts no starts against ends, because the two need not pair: a manual compaction of a
 * running run takes the session off the agent's events before it aborts that run, so that run's
 * end never comes (`session/session-maintenance.ts:1585-1588`).
 */
export function createRunEnds() {
  /** The last message of the newest end, while the host went on from that end and no run started
   * after it: an end it does not go on from, and a run's start, clear it. */
  let continuingLast: AgentEndMessage | undefined;
  /** Whether the saved end waited on a job or took a hook continuation
   * (`AgentSession.#settleStoppedAgentEnd` and `#emitSessionStopEvent`). */
  let continuingKind: "job" | "hook" | undefined;
  /** This set holds the assistant messages carried by earlier ends that the plugin recorded for
   * its claim. */
  const knownReplies = new WeakSet<object>();
  /** A `session_stop` pass came since the last end, and whether it carried no reply of its run's
   * own. */
  let passSeen = false;
  let passHadNoReply = false;

  return {
    /** `agent_start` drops the saved end, as the host does (`agent-session.ts:6992-6998`).
     * A job's result can start a run after an async-wait end. If the cost cap stops the run
     * before its model call, the pass has no reply and the end can carry the same last message.
     * Without the clear, that end reads as a republication. A start also clears any pass that
     * no end followed. A wake during a deferred pass can prevent the host from publishing its
     * end (`AgentSession.#maybeFinishDeferredAgentEnd`). The pass does not belong to the new run. */
    started(): void {
      continuingLast = undefined;
      continuingKind = undefined;
      passSeen = false;
      passHadNoReply = false;
    },
    /** `session_stop`: whether the run whose end comes next appended a reply of its own. */
    stopPassed(lastAssistantMessage: unknown): void {
      passSeen = true;
      passHadNoReply = lastAssistantMessage === undefined;
    },
    /** `agent_end`: what this end is, read before its messages count as seen. */
    ended(event: AgentEndEvent): RunEnd {
      const last = event.messages?.at(-1);
      const reply = event.messages?.findLast((message) => message.role === "assistant");
      const repeats = last !== undefined && last === continuingLast;
      const droppedHook = continuingKind === "hook" && !passSeen && event.willContinue !== true;
      const noReply = passSeen
        ? passHadNoReply
        : !turnGoesOn(event) && reply !== undefined && knownReplies.has(reply);
      const republished = repeats && (!noReply || continuingKind === "job" || droppedHook);
      continuingKind = undefined;
      if (event.willContinue === true) {
        if (event.awaitingAsyncWork === true) continuingKind = "job";
        else if (passSeen && !passHadNoReply) continuingKind = "hook";
      }
      passSeen = false;
      passHadNoReply = false;
      for (const message of event.messages ?? []) {
        if (message.role === "assistant") knownReplies.add(message);
      }
      continuingLast = event.willContinue === true ? last : undefined;
      return republished ? "republished" : noReply ? "no-reply" : "own";
    },
  };
}
