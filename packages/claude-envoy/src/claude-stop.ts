import { randomUUID } from "node:crypto"
import { messageFor } from "@legion/envoy-client/errors"
import type { ModWithdrawal } from "../hooks/mod-protocol"
import { type BridgeStopOutcome, type BridgeTurn, stopTurn, watchTurns } from "./legion-inbox"
import type { ModStopSession } from "./mod-session"
import type { TmuxPaneInput } from "./session-title"

const TMUX_STOP_MS = 3_000
/** The bound of a tmux stop's whole answer, inside the live view route's 5 s: what is left of it
 *  after `TMUX_STOP_MS` is the time the mod has to say it committed the withdrawal anyway. */
const TMUX_ANSWER_MS = 4_000
const NOT_TAKEN = "Claude Code did not end the turn after the interrupt; the turn runs on."
export const NO_CLAUDE_STOP_PATH =
  "this Claude Code session has no verified tmux pane and is not behind the Legion bridge"

export type ClaudeStopOutcome =
  | { readonly outcome: "stopped"; readonly withdrawn: readonly string[] }
  | { readonly outcome: "nothing" }
  | { readonly outcome: "cannot_stop"; readonly reason: string }

export type ClaudeStopCapability =
  | { readonly stoppable: true; readonly path: "bridge" | "tmux" }
  | { readonly stoppable: false; readonly reason: string }

/** One press's snapshot of person messages still waiting in the channel queue. */
export interface StopQueueMark {
  /** Captured ids, in delivery order, after their admission decisions are known. */
  ids?(): Promise<readonly string[]>
  /** Releases the marks. `stopped` is undefined where the turn did not stop; where it did, it
   *  holds the ids the stop's own answer named, and the captured messages are withdrawn too. */
  finish(stopped: readonly string[] | undefined): readonly string[]
}

export interface ClaudeStop {
  readonly capability: ClaudeStopCapability
  stopTurn(turn: string): Promise<ClaudeStopOutcome>
  /** Reports turn and capability changes. Undefined means the watch has no current state.
   * Returns a disposer. */
  readonly watchTurns?: (report: (turn: BridgeTurn | undefined) => void) => () => void
}

export interface ClaudeStopHost {
  readonly inboxSocket: string | undefined
  readonly stopSocket: string | undefined
  readonly tmux?: { readonly pane: TmuxPaneInput; readonly mod: ModStopSession }
  /** The bridge's result, delivered once per stop, not once per joined caller. */
  readonly bridgeSettled?: (outcome: BridgeStopOutcome["outcome"]) => void
}

export function bridgeSupportsStop(host: ClaudeStopHost): boolean {
  return host.inboxSocket !== undefined && host.inboxSocket === host.stopSocket
}

interface ClaudeStopOptions extends ClaudeStopHost {
  readonly sessionId: () => string
  readonly markWaiting: () => StopQueueMark
  readonly log: (line: string) => void
  readonly signal?: AbortSignal | undefined
}

/** The channel server's turn stop, separate from the server's own shutdown. */
export function createClaudeStop(host: ClaudeStopOptions): ClaudeStop {
  const { inboxSocket, signal } = host
  if (inboxSocket === undefined && host.tmux !== undefined) return tmuxStop(host, host.tmux)
  const log = (
    session: string,
    turn: string,
    outcome: ClaudeStopOutcome["outcome"] | "not_taken",
    withdrawn: readonly string[],
    began: number,
  ): void => {
    const ms = Math.round(performance.now() - began)
    host.log(
      `envoy-channel: stop ${JSON.stringify({ session, path: "bridge", turn, outcome, withdrawn, ms })}\n`,
    )
  }

  if (inboxSocket === undefined || !bridgeSupportsStop(host)) {
    const reason =
      inboxSocket === undefined
        ? NO_CLAUDE_STOP_PATH
        : "this Legion bridge does not advertise Stop for its inbox socket"
    return {
      capability: { stoppable: false, reason },
      stopTurn() {
        return Promise.resolve({ outcome: "cannot_stop", reason })
      },
    }
  }

  const inFlight = new Map<string, Promise<ClaudeStopOutcome>>()
  const run = async (turn: string): Promise<ClaudeStopOutcome> => {
    const began = performance.now()
    const session = host.sessionId()
    const marked = host.markWaiting()
    let result: BridgeStopOutcome
    try {
      result = await stopTurn(inboxSocket, turn, signal)
    } catch (error) {
      marked.finish(undefined)
      log(session, turn, "cannot_stop", [], began)
      return { outcome: "cannot_stop", reason: messageFor(error) }
    }
    const waiting = marked.finish(result.outcome === "stopped" ? result.withdrawn : undefined)
    host.bridgeSettled?.(result.outcome)
    if (result.outcome === "stopped") {
      const ids = new Set(result.withdrawn)
      for (const id of waiting) ids.add(id)
      const withdrawn = [...ids]
      log(session, turn, result.outcome, withdrawn, began)
      return { outcome: "stopped", withdrawn }
    }
    log(session, turn, result.outcome, [], began)
    if (result.outcome === "nothing") return { outcome: "nothing" }
    return {
      outcome: "cannot_stop",
      reason: NOT_TAKEN,
    }
  }

  return {
    capability: { stoppable: true, path: "bridge" },
    stopTurn(turn) {
      const pending = inFlight.get(turn)
      if (pending !== undefined) return pending
      const started = run(turn).finally(() => {
        inFlight.delete(turn)
      })
      inFlight.set(turn, started)
      return started
    },
    watchTurns: (report) => watchTurns(inboxSocket, report, signal),
  }
}

/** A committed withdrawal's answer: the error that kept its note out, or the ids it withdrew. */
function withdrawalOutcome(stop: ModWithdrawal): ClaudeStopOutcome {
  return stop.error === undefined
    ? { outcome: "stopped", withdrawn: stop.withdrawn }
    : { outcome: "cannot_stop", reason: stop.error }
}

function tmuxStop(host: ClaudeStopOptions, tmux: NonNullable<ClaudeStopHost["tmux"]>): ClaudeStop {
  const { mod, pane } = tmux
  const inFlight = new Map<string, Promise<ClaudeStopOutcome>>()
  const watchers = new Set<(turn: BridgeTurn | undefined) => void>()
  let current: BridgeTurn | undefined
  let turnRevision = 0
  let interactive = false
  const unverified = "this session's tmux pane has not been verified"
  let paneReason: string | undefined = unverified
  let paneCheck = 0
  const update = (turn: BridgeTurn | undefined): void => {
    current = turn
    for (const report of watchers) report(current)
  }
  const verifyPane = (): void => {
    const check = ++paneCheck
    const checked = (reason?: string): void => {
      if (check !== paneCheck) return
      paneReason = reason
      update(current)
    }
    void pane.verify().then(
      () => checked(),
      (error: unknown) => checked(messageFor(error)),
    )
  }
  const dispose = mod.watchStopEvents((event) => {
    turnRevision += 1
    switch (event.kind) {
      case "state":
        interactive = event.state?.interactive === true
        paneCheck += 1
        paneReason = unverified
        update(
          event.state === undefined
            ? undefined
            : event.state.turnId === undefined
              ? { running: false }
              : { running: true, turn: event.state.turnId },
        )
        if (interactive) verifyPane()
        break
      case "hello":
        interactive = event.interactive
        update(current)
        if (interactive) verifyPane()
        break
      case "turn-start":
        update({ running: true, turn: event.turnId })
        if (interactive) verifyPane()
        break
      case "turn-complete":
        if (current?.running === true && current.turn === event.turnId) update({ running: false })
    }
  })
  host.signal?.addEventListener("abort", dispose, { once: true })

  const run = async (turn: string): Promise<ClaudeStopOutcome> => {
    const start = performance.now()
    const session = host.sessionId()
    const revision = turnRevision
    const marked = host.markWaiting()
    const token = randomUUID()
    const began = Date.now()
    const deadline = began + TMUX_STOP_MS
    const answerBy = began + TMUX_ANSWER_MS
    const clock = new AbortController()
    const signal =
      host.signal === undefined ? clock.signal : AbortSignal.any([clock.signal, host.signal])
    const expired = Promise.withResolvers<ClaudeStopOutcome>()
    const timer = setTimeout(() => {
      clock.abort()
      expired.resolve({ outcome: "cannot_stop", reason: NOT_TAKEN })
    }, TMUX_STOP_MS)
    const remaining = (): number => Math.max(1, deadline - Date.now())
    const completion = Promise.withResolvers<ClaudeStopOutcome>()
    let armRequested = false
    let keyAttempted = false
    let ended = false
    const unwatch = mod.watchStopEvents((event) => {
      if (event.kind !== "turn-complete" || event.turnId !== turn) return
      ended = true
      if (!keyAttempted || event.stopReason !== "aborted" || event.stop?.token !== token) {
        completion.resolve({ outcome: "nothing" })
      } else {
        completion.resolve(withdrawalOutcome(event.stop))
      }
    })
    const stillCurrent = (): boolean =>
      !ended &&
      !signal.aborted &&
      Date.now() < deadline &&
      revision === turnRevision &&
      session === host.sessionId()
    const send = async (): Promise<ClaudeStopOutcome> => {
      if (!mod.connected()) throw new Error("this session has no reachable Claude Code mod")
      const state = await mod.stopState(remaining())
      if (!state.interactive) throw new Error("the Claude Code session is not interactive")
      if (state.turnId !== turn || ended) return { outcome: "nothing" }
      const waiting = (await marked.ids?.()) ?? []
      const sent = await pane.key(
        "Escape",
        {
          ready: async () => {
            if (!stillCurrent()) return false
            armRequested = true
            const armed = await mod.armStop({ turnId: turn, token, deadline, waiting }, remaining())
            return armed && stillCurrent()
          },
          current: stillCurrent,
          beforeWrite: () => {
            keyAttempted = true
          },
        },
        signal,
      )
      return sent ? await completion.promise : { outcome: "nothing" }
    }
    let outcome: ClaudeStopOutcome
    try {
      outcome = await Promise.race([send(), expired.promise])
    } catch (error) {
      outcome = ended
        ? await completion.promise
        : { outcome: "cannot_stop", reason: messageFor(error) }
    } finally {
      clock.abort()
      clearTimeout(timer)
      unwatch()
    }
    // The mod commits a withdrawal at a turn's end before the deadline, and sends the event only
    // once the note is appended, which can be after this server stopped waiting. So an armed
    // withdrawal is cancelled before the answer, and a commit the mod already made is answered
    // as its `turn-complete` would have been. A cancel the mod has not answered within the
    // answer's bound leaves the outcome as it stands.
    if (outcome.outcome !== "stopped" && armRequested) {
      const committed = await mod.cancelStop(token, Math.max(1, answerBy - Date.now()))
      if (committed !== undefined) outcome = withdrawalOutcome(committed)
    }
    const waiting = marked.finish(outcome.outcome === "stopped" ? outcome.withdrawn : undefined)
    if (outcome.outcome === "stopped") {
      outcome = { outcome: "stopped", withdrawn: [...new Set([...outcome.withdrawn, ...waiting])] }
    }
    const result =
      outcome.outcome === "cannot_stop" && outcome.reason === NOT_TAKEN
        ? "not_taken"
        : outcome.outcome
    const withdrawn = outcome.outcome === "stopped" ? outcome.withdrawn : []
    const ms = Math.round(performance.now() - start)
    host.log(
      `envoy-channel: stop ${JSON.stringify({ session, path: "tmux", turn, outcome: result, withdrawn, ms })}\n`,
    )
    return outcome
  }
  return {
    get capability(): ClaudeStopCapability {
      if (!mod.connected()) {
        return { stoppable: false, reason: "this session has no reachable Claude Code mod" }
      }
      if (!interactive) {
        return { stoppable: false, reason: "the mod has not reported an interactive session" }
      }
      return paneReason === undefined
        ? { stoppable: true, path: "tmux" }
        : { stoppable: false, reason: paneReason }
    },
    watchTurns(report) {
      watchers.add(report)
      report(current)
      return () => {
        watchers.delete(report)
      }
    },
    stopTurn(turn) {
      const existing = inFlight.get(turn)
      if (existing !== undefined) return existing
      const started = run(turn).finally(() => inFlight.delete(turn))
      inFlight.set(turn, started)
      return started
    },
  }
}
