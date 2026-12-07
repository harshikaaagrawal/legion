import { randomUUID } from "node:crypto"
import { createConnection, type Socket } from "node:net"
import type { DeliveryCapability } from "@legion/contracts"
import type { ChannelNotification, ChannelNotificationOutcome } from "./envoy-channel-server"

/**
 * The variable `legion claude-bridge` exports to Claude Code, and so to this server, naming its
 * inbox socket (`packages/daemon/internal/claudebridge/inbox.go`): in a Legion pane each Envoy
 * delivery goes there and the bridge sends it to Claude Code as a user turn, which is what makes
 * a person's own message a turn of the pane's own conversation.
 */
export const INBOX_VARIABLE = "LEGION_CLAUDE_INBOX"

/** A bridge reads stop and turns lines only when this variable names its own inbox socket. */
export const INBOX_STOP_VARIABLE = "LEGION_CLAUDE_INBOX_STOP"

/**
 * The delivery modes a session whose deliveries go to the bridge's inbox advertises. The bridge
 * (`deliver` in `packages/daemon/internal/claudebridge/bridge.go`) starts a turn with a delivery
 * when Claude Code is idle and otherwise sends it as the next user message of the turn running,
 * once Claude Code ends its current reply: a Send. An Aside gets the same handling, which keeps
 * its promise: the message joins the main conversation without interrupting the work in hand.
 * The inbox line carries no mode, since the bridge treats both alike. `btw` stays off: the bridge
 * runs no side turn.
 */
export const INBOX_CAPABILITIES = [
  "aside",
  "steer",
] as const satisfies readonly DeliveryCapability[]

/** The bridge bounds its interrupt to 3 s; allow another 0.5 s for the socket answer. */
const STOP_ANSWER_MS = 3_500
const WATCH_FIRST_ANSWER_MS = 3_500
const WATCH_RECONNECT_MS = 250
// The longest answer is a stop with 100 Dispatch message ids. Limit an unterminated or
// otherwise invalid line too, so a broken peer cannot hold memory while withholding its LF.
const MAX_ANSWER_CHARS = 64 * 1024

export type BridgeStopOutcome =
  | { readonly outcome: "stopped"; readonly withdrawn: readonly string[] }
  | { readonly outcome: "nothing" | "not_taken" }

export type BridgeTurn =
  | { readonly running: false }
  | { readonly running: true; readonly turn: string }

function isId(value: unknown): value is string {
  return typeof value === "string" && value.trim() !== ""
}

function answerFor(line: string, id: string): Record<string, unknown> {
  const parsed: unknown = JSON.parse(line)
  if (parsed === null || typeof parsed !== "object" || !("id" in parsed) || parsed.id !== id) {
    throw new Error(`the Legion inbox did not answer with id ${id}`)
  }
  return parsed as Record<string, unknown>
}

/** Each socket owns its line buffer. Closing it ends those reads before a reconnect starts. */
function connectInbox(
  socketPath: string,
  line: (text: string) => void,
  failed: (error: Error) => void,
): Socket {
  const socket = createConnection(socketPath)
  let buffered = ""
  let ended = false
  const fail = (error: Error): void => {
    if (ended) return
    ended = true
    socket.destroy()
    failed(error)
  }
  socket.setEncoding("utf8")
  socket.on("data", (chunk: string) => {
    if (socket.destroyed) return
    buffered += chunk
    try {
      for (let end = buffered.indexOf("\n"); end >= 0; end = buffered.indexOf("\n")) {
        if (end > MAX_ANSWER_CHARS) throw new Error("the Legion inbox answer is too long")
        const text = buffered.slice(0, end)
        buffered = buffered.slice(end + 1)
        line(text)
        if (socket.destroyed) return
      }
      if (buffered.length > MAX_ANSWER_CHARS) throw new Error("the Legion inbox answer is too long")
    } catch (error) {
      fail(error instanceof Error ? error : new Error(String(error)))
    }
  })
  socket.on("error", (error) => fail(new Error(`the Legion inbox ${socketPath}: ${error.message}`)))
  socket.on("close", () =>
    fail(new Error(`the Legion inbox ${socketPath} closed before it answered`)),
  )
  return socket
}

/**
 * Delivery answers come in input order on a persistent socket, which is reopened on next use
 * after a failure. An answer of `withdrawn` is final like `taken`, and carries the bridge's
 * reason; neither the relay ledger nor the inbox list should record that Claude Code saw the
 * message. Missing and refused answers still reject so the relay can send them again.
 */
export function createInboxNotifier(socketPath: string): {
  notification(notification: ChannelNotification): Promise<ChannelNotificationOutcome>
} {
  interface Connection {
    readonly socket: Socket
    readonly waiting: {
      readonly id: string
      readonly settle: PromiseWithResolvers<ChannelNotificationOutcome>
    }[]
  }
  let current: Connection | undefined
  const connected = (): Connection => {
    if (current !== undefined && !current.socket.destroyed) return current
    const waiting: Connection["waiting"] = []
    const socket = connectInbox(
      socketPath,
      (line) => {
        const pending = waiting[0]
        if (pending === undefined) throw new Error("the Legion inbox sent an unsolicited answer")
        const answer = answerFor(line, pending.id)
        waiting.shift()
        if (answer["ok"] === true) pending.settle.resolve("taken")
        else if (answer["ok"] === false && answer["code"] === "withdrawn") {
          const reason = answer["error"]
          pending.settle.resolve({
            outcome: "withdrawn",
            reason:
              typeof reason === "string" && reason.trim() !== ""
                ? reason
                : "the bridge gave no reason",
          })
        } else {
          const reason = typeof answer["error"] === "string" ? answer["error"] : `answered ${line}`
          pending.settle.reject(
            new Error(`the Legion inbox refused delivery ${pending.id}: ${reason}`),
          )
        }
      },
      (error) => {
        if (current?.socket === socket) current = undefined
        for (const pending of waiting.splice(0)) pending.settle.reject(error)
      },
    )
    current = { socket, waiting }
    return current
  }

  return {
    notification(notification) {
      const id = notification.eventId ?? randomUUID()
      const settle = Promise.withResolvers<ChannelNotificationOutcome>()
      const connection = connected()
      connection.waiting.push({ id, settle })
      // The text stays on every line. Older bridges ignore the optional blocks and message id.
      connection.socket.write(
        `${JSON.stringify({
          id,
          content: notification.content,
          blocks: notification.blocks,
          message: notification.messageId,
        })}\n`,
      )
      return settle.promise
    },
  }
}

/** Never share a stop's socket with an earlier delivery that is still waiting to be taken. */
export function stopTurn(
  socketPath: string,
  turn: string,
  signal?: AbortSignal,
): Promise<BridgeStopOutcome> {
  if (!isId(turn)) return Promise.reject(new Error("a Legion inbox stop needs a turn id"))
  if (signal?.aborted === true) {
    return Promise.reject(new Error("the channel server is shutting down"))
  }
  const id = randomUUID()
  const result = Promise.withResolvers<BridgeStopOutcome>()
  const socket = connectInbox(
    socketPath,
    (line) => {
      const answer = answerFor(line, id)
      if (answer["ok"] !== true) {
        const reason = typeof answer["error"] === "string" ? answer["error"] : line
        throw new Error(`the Legion inbox refused the stop: ${reason}`)
      }
      const outcome = answer["outcome"]
      const withdrawn: unknown = answer["withdrawn"]
      if (outcome === "stopped" && Array.isArray(withdrawn) && withdrawn.every(isId)) {
        result.resolve({ outcome, withdrawn })
      } else if ((outcome === "nothing" || outcome === "not_taken") && withdrawn === undefined) {
        result.resolve({ outcome })
      } else {
        throw new Error("the Legion inbox answered the stop with an invalid outcome")
      }
    },
    result.reject,
  )
  const timer = setTimeout(() => result.resolve({ outcome: "not_taken" }), STOP_ANSWER_MS)
  const abort = (): void => result.reject(new Error("the channel server is shutting down"))
  signal?.addEventListener("abort", abort)
  socket.write(`${JSON.stringify({ id, kind: "stop", turn })}\n`)
  return result.promise.finally(() => {
    clearTimeout(timer)
    signal?.removeEventListener("abort", abort)
    socket.destroy()
  })
}

/**
 * Watch on its own socket. Only the initial snapshot is timed: no later update is due while
 * a turn's state is unchanged. A lost socket clears its last state and retries at a fixed pace.
 * The returned disposer closes the socket and cancels both the retry and initial-answer timers.
 */
export function watchTurns(
  socketPath: string,
  report: (turn: BridgeTurn | undefined) => void,
  signal?: AbortSignal,
): () => void {
  let socket: Socket | undefined
  let firstAnswer: ReturnType<typeof setTimeout> | undefined
  let reconnect: ReturnType<typeof setTimeout> | undefined
  let hasState = false
  const open = (): void => {
    const id = randomUUID()
    const lost = (): void => {
      if (socket !== opened) return
      socket = undefined
      clearTimeout(firstAnswer)
      opened.destroy()
      reconnect = setTimeout(open, WATCH_RECONNECT_MS)
      if (hasState) {
        hasState = false
        report(undefined)
      }
    }
    const opened = connectInbox(
      socketPath,
      (line) => {
        const answer = answerFor(line, id)
        const running = answer["running"]
        const turn = answer["turn"]
        if (running === true && isId(turn)) {
          clearTimeout(firstAnswer)
          hasState = true
          report({ running, turn })
        } else if (running === false && turn === undefined) {
          clearTimeout(firstAnswer)
          hasState = true
          report({ running })
        } else {
          throw new Error("the Legion inbox answered the watch with an invalid turn state")
        }
      },
      lost,
    )
    socket = opened
    firstAnswer = setTimeout(lost, WATCH_FIRST_ANSWER_MS)
    opened.write(`${JSON.stringify({ id, kind: "turns" })}\n`)
  }
  const close = (): void => {
    signal?.removeEventListener("abort", close)
    clearTimeout(reconnect)
    clearTimeout(firstAnswer)
    const opened = socket
    socket = undefined
    opened?.destroy()
  }
  if (signal?.aborted !== true) {
    signal?.addEventListener("abort", close)
    open()
  }
  return close
}
