import { expect, jest, test } from "bun:test"
import { once } from "node:events"
import { createServer, type Socket } from "node:net"
import { join } from "node:path"
import { legacyAgentSubject } from "@legion/contracts"
import type { DispatchClient } from "@legion/envoy-client/dispatch-http"
import { restoreEnvironment } from "@legion/test-fixtures/environment"
import { temporaryDirectories } from "@legion/test-fixtures/temporary-directories"
import type {
  ModCallArguments,
  ModCallName,
  ModCallResults,
  ModWithdrawal,
} from "../hooks/mod-protocol"
import { createClaudeStop, type StopQueueMark } from "../src/claude-stop"
import { createChannelDelivery } from "../src/envoy-channel-server"
import { createInboxNotifier } from "../src/legion-inbox"
import { type ModStopEvent, type ModStopSession, modSession } from "../src/mod-session"
import { SessionIdentity } from "../src/session-identity"
import type { TmuxPaneInput } from "../src/session-title"
import { createUserTurnRouter, type UserTurnRouterOptions } from "../src/user-turn-router"
import { userTurnState } from "../src/user-turn-state"
import { openDelivery, settled, waitFor } from "./channel-session-harness"

restoreEnvironment(["TMUX", "TMUX_PANE"])
const scratch = temporaryDirectories("claude-stop")
const SESSION = "ses_claude"
const SUBJECT = legacyAgentSubject(SESSION)
const TURN = "bridge-turn"

interface Request {
  readonly id: string
  readonly kind?: string
  readonly turn?: string
  readonly content?: string
  readonly message?: string
}

async function bridge(beforeAccept?: (id: string) => Promise<void> | Promise<string | undefined>) {
  const socketPath = join(scratch(), "inbox.sock")
  type InboxRequest = { line: Request; answer: (answer: object) => void }
  const requests: InboxRequest[] = []
  const nextRequest = new Map<number, (request: InboxRequest) => void>()
  const sockets = new Set<Socket>()
  const server = createServer((socket) => {
    sockets.add(socket)
    socket.once("close", () => sockets.delete(socket))
    socket.setEncoding("utf8")
    let buffer = ""
    socket.on("data", (chunk: string) => {
      buffer += chunk
      for (let end = buffer.indexOf("\n"); end >= 0; end = buffer.indexOf("\n")) {
        const line = JSON.parse(buffer.slice(0, end)) as Request
        buffer = buffer.slice(end + 1)
        const request: InboxRequest = {
          line,
          answer: (answer) => socket.write(`${JSON.stringify({ id: line.id, ...answer })}\n`),
        }
        const index = requests.push(request) - 1
        nextRequest.get(index)?.(request)
        nextRequest.delete(index)
      }
    })
  })
  server.listen(socketPath)
  await once(server, "listening")
  const stop = (inboxSocket: string | undefined, stopSocket: string | undefined) =>
    createClaudeStop({
      inboxSocket,
      stopSocket,
      sessionId: () => SESSION,
      log: (line) => logs.push(line),
      markWaiting: delivery.markWaitingPersonMessages,
    })
  const logs: string[] = []
  const accepted: string[] = []
  const replies: { id: string; error?: string }[] = []
  const notifier = createInboxNotifier(socketPath)
  const reply: UserTurnRouterOptions["reply"] = async (delivery, result) => {
    replies.push({ id: delivery.id, ...result })
  }
  const state = userTurnState(join(scratch(), "turns.json"), {
    handled: [],
    commands: [],
    rows: [],
  })
  const router = createUserTurnRouter({
    state,
    sessionId: () => SESSION,
    session: modSession({
      link: {
        connected: () => false,
        request: async () => {
          throw new Error("a bridge turn must not use the mod")
        },
      },
      warn: () => undefined,
    }),
    dispatch: async () =>
      ({
        acceptMessageDelivery: async (id: string) => {
          accepted.push(id)
          const body = await beforeAccept?.(id)
          return { message_id: id, body: body ?? `Dispatch stored ${id}`, delivery: "steer" }
        },
      }) as unknown as DispatchClient,
    reply,
    inbox: notifier.notification,
    warn: (line) => logs.push(line),
    effortPicked: () => undefined,
    refreshSettings: () => undefined,
  })
  const delivery = createChannelDelivery({
    identity: new SessionIdentity(SESSION, process.cwd()),
    notifier,
    routing: () => ({ router, state }),
    bridgeQueue: true,
    reply,
    stderr: (line) => logs.push(line),
  })
  return {
    accepted,
    delivery,
    logs,
    notifier,
    replies,
    requests,
    socketPath,
    state,
    stop,
    async next(index: number) {
      const request = requests[index]
      if (request !== undefined) return request
      const arrival = Promise.withResolvers<InboxRequest>()
      nextRequest.set(index, arrival.resolve)
      return arrival.promise
    },
    close() {
      for (const socket of sockets) socket.destroy()
      server.close()
    },
  }
}

function messageId(sequence: number): string {
  return `33000000-0000-4000-8000-${String(sequence).padStart(12, "0")}`
}

function send(
  sequence: number,
  { kind = "user", issue = null }: { kind?: "user" | "session"; issue?: string | null } = {},
) {
  const id = messageId(sequence)
  const body = `envelope text ${sequence}`
  const actor = { id: kind === "user" ? "alice" : "ses_peer", kind }
  return {
    subject: SUBJECT,
    raw: JSON.stringify({
      event_id: `event-${sequence}`,
      source: "dispatch",
      source_event_id: `source-${sequence}`,
      topic: SUBJECT,
      dedupe_key: `delivery-${sequence}`,
      issued_at: 1_760_000_000_000,
      payload_summary: body,
      payload: JSON.stringify({
        event: {
          actor,
          issue_key: issue,
          payload: {
            author: actor,
            body,
            created_at: "2026-09-30T00:00:00Z",
            deliveries: [],
            id,
            in_reply_to: null,
            issue_key: issue,
            target: `session:${SESSION}`,
          },
          type: "message.created",
        },
        delivery: { attempt: 1, mode: "steer" },
      }),
    }),
  }
}

test("each kind of session answers whether it can be stopped, and why", async () => {
  const rig = await bridge()
  try {
    for (const [name, socket, capability, expected] of [
      ["a current bridge", rig.socketPath, rig.socketPath, true],
      ["a base bridge", rig.socketPath, undefined, false],
      ["a bridge that inherited its parent's path", rig.socketPath, "/other/inbox.sock", false],
      ["no bridge", undefined, rig.socketPath, false],
    ] as const) {
      const state = rig.stop(socket, capability).capability
      expect(state.stoppable, name).toBe(expected)
      if (state.stoppable) expect(state.path, name).toBe("bridge")
      else expect(state.reason, name).not.toBe("")
    }
    process.env["TMUX"] = "/tmux.sock,1234,0"
    process.env["TMUX_PANE"] = "%7"
    expect(rig.stop(rig.socketPath, rig.socketPath).capability).toEqual({
      stoppable: true,
      path: "bridge",
    })
    expect(rig.requests).toEqual([])
  } finally {
    rig.close()
  }
})

test("no stop line is written where the variable is not set or names another socket", async () => {
  const rig = await bridge()
  try {
    for (const value of [undefined, `${rig.socketPath}/..`, ` ${rig.socketPath}`]) {
      const stop = rig.stop(rig.socketPath, value)
      expect(stop.watchTurns).toBeUndefined()
      expect(await stop.stopTurn(TURN)).toMatchObject({
        outcome: "cannot_stop",
        reason: expect.stringContaining("bridge"),
      })
    }
    await settled()
    expect(rig.requests).toEqual([])
  } finally {
    rig.close()
  }
})

test("a stop behind the bridge is written as a stop line and answered by its outcome", async () => {
  const rig = await bridge()
  try {
    const stop = rig.stop(rig.socketPath, rig.socketPath)
    const pending = stop.stopTurn(TURN)
    const request = await rig.next(0)
    expect(request.line).toEqual({ kind: "stop", id: expect.any(String), turn: TURN })
    request.answer({ ok: true, outcome: "nothing" })
    expect(await pending).toEqual({ outcome: "nothing" })
  } finally {
    rig.close()
  }
})

test("a bridge refusal or malformed stop outcome does not disable Stop", async () => {
  const rig = await bridge()
  try {
    const stop = rig.stop(rig.socketPath, rig.socketPath)
    const refused = stop.stopTurn(TURN)
    const refusal = await rig.next(0)
    refusal.answer({ ok: false, error: "malformed" })
    expect(await refused).toEqual({
      outcome: "cannot_stop",
      reason: "the Legion inbox refused the stop: malformed",
    })
    const invalid = stop.stopTurn(TURN)
    const malformed = await rig.next(1)
    malformed.answer({ ok: true, outcome: "stopped", withdrawn: [null] })
    expect(await invalid).toEqual({
      outcome: "cannot_stop",
      reason: "the Legion inbox answered the stop with an invalid outcome",
    })
    expect(stop.capability).toEqual({ stoppable: true, path: "bridge" })
  } finally {
    rig.close()
  }
})

test("a second stop of a turn gets the first's answer", async () => {
  const rig = await bridge()
  try {
    const stop = rig.stop(rig.socketPath, rig.socketPath)
    const first = stop.stopTurn(TURN)
    const request = await rig.next(0)
    const second = stop.stopTurn(TURN)
    expect(second).toBe(first)
    request.answer({ ok: true, outcome: "stopped", withdrawn: [] })
    expect(await Promise.all([first, second])).toEqual([
      { outcome: "stopped", withdrawn: [] },
      { outcome: "stopped", withdrawn: [] },
    ])
    expect(rig.requests.map(({ line }) => line.turn)).toEqual([TURN])
  } finally {
    rig.close()
  }
})

test("Stop withdraws a person message still waiting for Dispatch acceptance", async () => {
  const acceptance = Promise.withResolvers<void>()
  const release = Promise.withResolvers<void>()
  const rig = await bridge(async () => {
    acceptance.resolve()
    await release.promise
  })
  try {
    const sent = rig.delivery.enqueue(send(1), openDelivery)
    await acceptance.promise
    const stopped = rig.stop(rig.socketPath, rig.socketPath).stopTurn(TURN)
    const stop = await rig.next(0)
    stop.answer({ ok: true, outcome: "stopped", withdrawn: [] })
    expect(await stopped).toEqual({ outcome: "stopped", withdrawn: [messageId(1)] })
    expect(await sent).toBe("withdrawn")
    release.resolve()
    const notice = rig.delivery.notice("non-person message")
    const next = await rig.next(1)
    expect(next.line.content).toBe("non-person message")
    next.answer({ ok: true })
    await notice
  } finally {
    release.resolve()
    rig.close()
  }
})

test("Stop holds an accepted slash command until its atomic host handoff, then withdraws it", async () => {
  const rig = await bridge(async (id) => (id === messageId(2) ? "/compact" : undefined))
  try {
    const first = rig.delivery.enqueue(send(1), openDelivery)
    const active = await rig.next(0)
    const command = rig.delivery.enqueue(send(2), openDelivery)
    const key = `${messageId(2)}#1`
    await waitFor(async () => rig.state.command(key) === "queued", "the accepted queued command")
    const stopped = rig.stop(rig.socketPath, rig.socketPath).stopTurn(TURN)
    const stop = await rig.next(1)
    active.answer({ ok: true })
    expect(await first).toBe(true)
    await settled()
    expect(rig.replies).toEqual([])
    expect(rig.state.command(key)).toBe("queued")
    stop.answer({ ok: true, outcome: "stopped", withdrawn: [] })
    expect(await stopped).toEqual({ outcome: "stopped", withdrawn: [messageId(2)] })
    expect(await command).toBe("withdrawn")
    await rig.state.idle()
    expect(rig.state.command(key)).toBe("queued")
    expect(rig.requests).toHaveLength(2)
    expect(rig.replies).toEqual([])
  } finally {
    rig.close()
  }
})

test("the person's messages waiting in claude-envoy's own queue when the stop came are held, then withdrawn with it", async () => {
  const rig = await bridge()
  try {
    const first = rig.delivery.enqueue(send(1), openDelivery)
    const active = await rig.next(0)
    const waiting = [2, 3, 4].map((sequence) => rig.delivery.enqueue(send(sequence), openDelivery))
    const issue = rig.delivery.enqueue(send(5, { issue: "CORE-1" }), openDelivery)
    const agent = rig.delivery.enqueue(send(6, { kind: "session" }), openDelivery)
    const notice = rig.delivery.notice("non-human phase notice")
    await waitFor(
      async () => rig.accepted.length === 4,
      "all waiting Sends accepted before host writes",
    )
    const interrupted = rig.stop(rig.socketPath, rig.socketPath).stopTurn(TURN)
    const stop = await rig.next(1)

    active.answer({ ok: false, code: "withdrawn" })
    await settled()
    expect(rig.requests).toHaveLength(2)
    expect(rig.accepted).toEqual([1, 2, 3, 4].map(messageId))
    stop.answer({ ok: true, outcome: "stopped", withdrawn: [messageId(1), messageId(2)] })
    expect(await interrupted).toEqual({
      outcome: "stopped",
      withdrawn: [1, 2, 3, 4].map(messageId),
    })
    expect(await Promise.all(waiting)).toEqual(["withdrawn", "withdrawn", "withdrawn"])
    expect(await first).toBe("withdrawn")
    expect(rig.replies).toEqual([])

    for (const [index, id] of [
      [2, "event-5"],
      [3, "event-6"],
    ] as const) {
      const request = await rig.next(index)
      expect(request.line.id).toBe(id)
      expect(request.line.message).toBeUndefined()
      request.answer({ ok: true })
    }
    const phase = await rig.next(4)
    expect(phase.line.content).toBe("non-human phase notice")
    expect(phase.line.message).toBeUndefined()
    phase.answer({ ok: true })
    expect(await Promise.all([issue, agent, notice])).toEqual([true, true, undefined])
    expect(rig.accepted).toEqual([1, 2, 3, 4].map(messageId))
    expect(rig.delivery.inbox().map((entry) => entry.event_id)).toEqual(["event-6", "event-5"])
  } finally {
    rig.close()
  }
})

test("they go on in order when there was nothing to stop, or the stop did not take", async () => {
  for (const answer of [
    { ok: true, outcome: "nothing" },
    { ok: true, outcome: "not_taken" },
    { ok: false, error: "Claude Code has exited" },
  ]) {
    const rig = await bridge()
    try {
      const first = rig.delivery.enqueue(send(1), openDelivery)
      const active = await rig.next(0)
      const waiting = [2, 3, 4].map((sequence) =>
        rig.delivery.enqueue(send(sequence), openDelivery),
      )
      const interrupted = rig.stop(rig.socketPath, rig.socketPath).stopTurn(TURN)
      const stop = await rig.next(1)
      active.answer({ ok: true })
      expect(await first).toBe(true)
      await settled()
      expect(rig.requests).toHaveLength(2)
      stop.answer(answer)
      expect((await interrupted).outcome).toBe(
        answer.outcome === "nothing" ? "nothing" : "cannot_stop",
      )
      for (const sequence of [2, 3, 4]) {
        const request = await rig.next(sequence)
        expect(request.line.message).toBe(messageId(sequence))
        request.answer({ ok: true })
      }
      expect(await Promise.all(waiting)).toEqual([true, true, true])
    } finally {
      rig.close()
    }
  }
})

test("a message that arrives after the stop is not withdrawn", async () => {
  const rig = await bridge()
  try {
    const first = rig.delivery.enqueue(send(1), openDelivery)
    const active = await rig.next(0)
    const before = rig.delivery.enqueue(send(2), openDelivery)
    const interrupted = rig.stop(rig.socketPath, rig.socketPath).stopTurn(TURN)
    const stop = await rig.next(1)
    const after = rig.delivery.enqueue(send(3), openDelivery)
    stop.answer({ ok: true, outcome: "stopped", withdrawn: [messageId(1)] })
    expect(await interrupted).toEqual({
      outcome: "stopped",
      withdrawn: [messageId(1), messageId(2)],
    })
    expect(await before).toBe("withdrawn")
    active.answer({ ok: false, code: "withdrawn" })
    expect(await first).toBe("withdrawn")
    const next = await rig.next(2)
    expect(next.line).toMatchObject({
      content: `Dispatch stored ${messageId(3)}`,
      message: messageId(3),
    })
    next.answer({ ok: true })
    expect(await after).toBe(true)
  } finally {
    rig.close()
  }
})

test("a stop the bridge answers not_taken, or does not answer by 3.5 s, is answered cannot_stop with its reason, keeps the turn stoppable, and is logged", async () => {
  const rig = await bridge()
  jest.useFakeTimers()
  try {
    const stop = rig.stop(rig.socketPath, rig.socketPath)
    for (const [index, answers] of [true, false].entries()) {
      const pending = stop.stopTurn(TURN)
      const request = await rig.next(index)
      if (answers) request.answer({ ok: true, outcome: "not_taken" })
      else {
        jest.advanceTimersByTime(3_499)
        await Promise.resolve()
        expect(rig.logs).toHaveLength(1)
        jest.advanceTimersByTime(1)
      }
      expect(await pending).toMatchObject({
        outcome: "cannot_stop",
        reason: expect.stringContaining("the turn runs on"),
      })
      expect(stop.capability.stoppable).toBe(true)
      expect(rig.logs[index]).toContain('"outcome":"not_taken"')
    }
    // A timeout closed the stop socket and did not cache its answer; a later press can work.
    const retried = stop.stopTurn(TURN)
    const request = await rig.next(2)
    request.answer({ ok: true, outcome: "nothing" })
    expect(await retried).toEqual({ outcome: "nothing" })
  } finally {
    jest.useRealTimers()
    rig.close()
  }
})

test("a delivery the bridge withdraws after this server gave up on its stop at 3.5 s is answered on Dispatch with the bridge's reason", async () => {
  const rig = await bridge()
  jest.useFakeTimers()
  try {
    const first = rig.delivery.enqueue(send(1), openDelivery)
    const active = await rig.next(0)
    const pending = rig.stop(rig.socketPath, rig.socketPath).stopTurn(TURN)
    await rig.next(1)
    jest.advanceTimersByTime(3_500)
    expect(await pending).toMatchObject({
      outcome: "cannot_stop",
      reason: expect.stringContaining("the turn runs on"),
    })
    // The bridge took the stop line late and its turn ended interrupted near its own bound, so
    // its `stopped` answer reached no one, and it withdraws the delivery all the same.
    const reason = `withdrawn by a stop of turn ${TURN}`
    active.answer({ ok: false, code: "withdrawn", error: reason })
    expect(await first).toBe("refused")
    expect(rig.replies).toEqual([{ id: messageId(1), error: expect.stringContaining(reason) }])
    expect(rig.delivery.inbox()).toEqual([])
  } finally {
    jest.useRealTimers()
    rig.close()
  }
})

test("a delivery a stop line of another client withdrew is answered on Dispatch with the bridge's reason", async () => {
  const rig = await bridge()
  try {
    const first = rig.delivery.enqueue(send(1), openDelivery)
    const active = await rig.next(0)
    const reason = `withdrawn by a stop of turn ${TURN}`
    active.answer({ ok: false, code: "withdrawn", error: reason })
    expect(await first).toBe("refused")
    expect(rig.replies).toEqual([{ id: messageId(1), error: expect.stringContaining(reason) }])
  } finally {
    rig.close()
  }
})

test("a withdrawal that arrives before this server's stop answers waits for that answer, which names it", async () => {
  const rig = await bridge()
  try {
    const first = rig.delivery.enqueue(send(1), openDelivery)
    const active = await rig.next(0)
    const pending = rig.stop(rig.socketPath, rig.socketPath).stopTurn(TURN)
    const stop = await rig.next(1)
    active.answer({ ok: false, code: "withdrawn", error: `withdrawn by a stop of turn ${TURN}` })
    // A line behind the withdrawal on the same connection: once it is answered, the withdrawal
    // has arrived too.
    const behind = rig.notifier.notification({ content: "behind the withdrawal" })
    const line = await rig.next(2)
    line.answer({ ok: true })
    expect(await behind).toBe("taken")
    let settledEarly = false
    void first.then(() => {
      settledEarly = true
    })
    await settled()
    expect(settledEarly).toBe(false)
    stop.answer({ ok: true, outcome: "stopped", withdrawn: [messageId(1)] })
    expect(await pending).toEqual({ outcome: "stopped", withdrawn: [messageId(1)] })
    expect(await first).toBe("withdrawn")
    expect(rig.replies).toEqual([])
  } finally {
    rig.close()
  }
})

test("each stop is logged with its session, path, turn, outcome, withdrawn ids and time", async () => {
  const rig = await bridge()
  try {
    const pending = rig.stop(rig.socketPath, rig.socketPath).stopTurn(TURN)
    const request = await rig.next(0)
    request.answer({ ok: true, outcome: "stopped", withdrawn: [messageId(9)] })
    await pending
    expect(rig.logs).toHaveLength(1)
    const line = rig.logs[0] ?? ""
    expect(line.startsWith("envoy-channel: stop ")).toBe(true)
    expect(JSON.parse(line.slice("envoy-channel: stop ".length))).toEqual({
      session: SESSION,
      path: "bridge",
      turn: TURN,
      outcome: "stopped",
      withdrawn: [messageId(9)],
      ms: expect.any(Number),
    })
  } finally {
    rig.close()
  }
})

test("the bridge refuses the 101st queued person message before acceptance, names all 100 on Stop, and accepts the next Send", async () => {
  const rig = await bridge()
  try {
    const taken = rig.delivery.enqueue(send(201), openDelivery)
    const accepted = await rig.next(0)
    accepted.answer({ ok: true })
    expect(await taken).toBe(true)
    const refusal = rig.delivery.enqueue(send(202), openDelivery)
    const rejected = await rig.next(1)
    rejected.answer({ ok: false, error: "Claude Code did not take the delivery" })
    await expect(refusal).rejects.toThrow("Claude Code did not take")

    const first = rig.delivery.enqueue(send(1), openDelivery)
    const active = await rig.next(2)
    const waiting = Array.from({ length: 99 }, (_, index) =>
      rig.delivery.enqueue(send(index + 2), openDelivery),
    )
    expect(await rig.delivery.enqueue(send(101), openDelivery)).toBe("refused")
    expect(rig.replies).toEqual([
      {
        id: messageId(101),
        error: expect.stringMatching(/100 queued messages.*send again.*space/i),
      },
    ])
    expect(rig.requests).toHaveLength(3)
    await waitFor(
      async () => rig.accepted.length === 102,
      "all admitted messages accepted without host writes",
    )
    expect(rig.accepted).toEqual(
      [201, 202, ...Array.from({ length: 100 }, (_, i) => i + 1)].map(messageId),
    )

    const pending = rig.stop(rig.socketPath, rig.socketPath).stopTurn(TURN)
    const stop = await rig.next(3)
    active.answer({ ok: false, code: "withdrawn" })
    stop.answer({ ok: true, outcome: "stopped", withdrawn: [messageId(1)] })
    expect(await pending).toEqual({
      outcome: "stopped",
      withdrawn: Array.from({ length: 100 }, (_, index) => messageId(index + 1)),
    })
    expect(await Promise.all([first, ...waiting])).not.toContain(true)
    expect(rig.delivery.inbox().map((entry) => entry.event_id)).toEqual(["event-201"])

    const after = rig.delivery.enqueue(send(102), openDelivery)
    const next = await rig.next(4)
    expect(next.line.message).toBe(messageId(102))
    next.answer({ ok: true })
    expect(await after).toBe(true)
    expect(rig.accepted).toEqual(
      [201, 202, ...Array.from({ length: 100 }, (_, i) => i + 1), 102].map(messageId),
    )
  } finally {
    rig.close()
  }
})

test("a closed relay's reservations neither refuse nor enter the next relay's Stop snapshot", async () => {
  const rig = await bridge()
  let open = true
  const oldRelay = { ...openDelivery, isOpen: () => open }
  try {
    const first = rig.delivery.enqueue(send(1), oldRelay)
    const active = await rig.next(0)
    const waiting = Array.from({ length: 99 }, (_, index) =>
      rig.delivery.enqueue(send(index + 2), oldRelay),
    )
    const returned = Promise.allSettled(waiting)
    await waitFor(async () => rig.accepted.length === 100, "the old relay's full queue")
    open = false
    const next = rig.delivery.enqueue(send(101), openDelivery)
    await waitFor(async () => rig.accepted.length === 101, "the next relay's early acceptance")
    const stopped = rig.stop(rig.socketPath, rig.socketPath).stopTurn(TURN)
    const stop = await rig.next(1)
    stop.answer({ ok: true, outcome: "stopped", withdrawn: [] })
    expect(await stopped).toEqual({ outcome: "stopped", withdrawn: [messageId(101)] })
    expect(await next).toBe("withdrawn")
    active.answer({ ok: true })
    expect(await first).toBe(true)
    expect((await returned).every(({ status }) => status === "rejected")).toBe(true)
    expect(rig.replies).toEqual([])
    expect(rig.requests).toHaveLength(2)
  } finally {
    rig.close()
  }
})

function terminalStop(
  input: {
    readonly mark?: () => StopQueueMark
    readonly key?: TmuxPaneInput["key"]
    readonly interactive?: boolean
    readonly connected?: boolean
    readonly verify?: TmuxPaneInput["verify"]
    readonly sessionId?: () => string
    readonly signal?: AbortSignal
    /** What the mod answers a cancel with: the withdrawal it already committed, if any. */
    readonly cancel?: (token: string) => Promise<ModWithdrawal | undefined>
  } = {},
) {
  const watchers = new Set<(event: ModStopEvent) => void>()
  const armed = Promise.withResolvers<ModCallArguments["session.withdraw"]>()
  const arms: ModCallArguments["session.withdraw"][] = []
  const keyed = Promise.withResolvers<void>()
  const keys: string[] = []
  const cancellations: string[] = []
  const cancelBounds: number[] = []
  const logs: string[] = []
  let state = { interactive: input.interactive ?? true, idle: false, turnId: TURN, unread: [] }
  const mod: ModStopSession = {
    connected: () => input.connected ?? true,
    stopState: async () => state,
    armStop: async (args) => {
      arms.push(args)
      if (args.turnId !== state.turnId) return false
      armed.resolve(args)
      return true
    },
    cancelStop: async (token, timeoutMs) => {
      cancellations.push(token)
      cancelBounds.push(timeoutMs)
      return await input.cancel?.(token)
    },
    watchStopEvents: (report) => {
      watchers.add(report)
      report({ kind: "state", state })
      return () => {
        watchers.delete(report)
      }
    },
  }
  const pane: TmuxPaneInput = {
    verify: input.verify ?? (async () => undefined),
    key:
      input.key ??
      (async (key, { ready, current, beforeWrite }) => {
        if (!(await ready()) || !current()) return false
        beforeWrite()
        keys.push(key)
        keyed.resolve()
        return true
      }),
  }
  const stop = createClaudeStop({
    inboxSocket: undefined,
    stopSocket: undefined,
    markWaiting: input.mark ?? (() => ({ finish: () => [] })),
    sessionId: input.sessionId ?? (() => SESSION),
    log: (line) => logs.push(line),
    tmux: { mod, pane },
    ...(input.signal === undefined ? {} : { signal: input.signal }),
  })
  return {
    stop,
    keys,
    cancellations,
    cancelBounds,
    logs,
    armed: armed.promise,
    keyed: keyed.promise,
    arms,
    reportState(snapshot: Extract<ModStopEvent, { kind: "state" }>["state"]) {
      for (const report of watchers) report({ kind: "state", state: snapshot })
    },
    move(nextTurn: string) {
      state = { ...state, turnId: nextTurn }
      for (const report of watchers) report({ kind: "turn-start", turnId: nextTurn })
    },
    complete(event: Omit<Extract<ModStopEvent, { kind: "turn-complete" }>, "kind" | "turnId">) {
      for (const report of watchers) report({ kind: "turn-complete", turnId: TURN, ...event })
    },
  }
}

test("tmux Stop requires an interactive reachable mod and a verified pane, and watches the turn after server restart", async () => {
  const terminal = terminalStop()
  const turns: unknown[] = []
  const dispose = terminal.stop.watchTurns?.((turn) => turns.push(turn))
  await settled()
  expect(terminal.stop.capability).toEqual({ stoppable: true, path: "tmux" })
  expect(turns).toContainEqual({ running: true, turn: TURN })
  dispose?.()
  for (const unusable of [
    terminalStop({ connected: false }),
    terminalStop({ interactive: false }),
    terminalStop({
      verify: async () => {
        throw new Error("not this process's pane")
      },
    }),
  ]) {
    await settled()
    expect(unusable.stop.capability).toMatchObject({ stoppable: false, reason: expect.any(String) })
  }
})

test("tmux turn watchers see link loss and a fresh pane verification before Stop is available again", async () => {
  const first = Promise.withResolvers<void>()
  const second = Promise.withResolvers<void>()
  const checks = [first.promise, second.promise]
  const terminal = terminalStop({
    verify: () => checks.shift() ?? Promise.reject(new Error("unexpected pane verification")),
  })
  const reports: unknown[] = []
  const dispose = terminal.stop.watchTurns?.((turn) => {
    reports.push({ turn, capability: terminal.stop.capability })
  })
  try {
    terminal.reportState(undefined)
    expect(reports.at(-1)).toMatchObject({ turn: undefined, capability: { stoppable: false } })
    terminal.reportState({
      interactive: true,
      idle: false,
      turnId: "current-main-loop",
      unread: [],
    })
    first.resolve()
    await settled()
    expect(reports.at(-1)).toMatchObject({
      turn: { running: true, turn: "current-main-loop" },
      capability: { stoppable: false },
    })
    second.resolve()
    await settled()
    expect(reports.at(-1)).toEqual({
      turn: { running: true, turn: "current-main-loop" },
      capability: { stoppable: true, path: "tmux" },
    })
  } finally {
    dispose?.()
  }
})

test("a stale turn gets no Esc, including a turn that ends during pane verification", async () => {
  const terminal = terminalStop()
  expect(await terminal.stop.stopTurn("another-turn")).toEqual({ outcome: "nothing" })
  expect(terminal.keys).toEqual([])
  const checked = Promise.withResolvers<void>()
  const resume = Promise.withResolvers<void>()
  const raced = terminalStop({
    key: async (_, { ready, current }) => {
      checked.resolve()
      await resume.promise
      if (await ready()) throw new Error("stale Esc must not reach tmux")
      expect(current()).toBe(false)
      return false
    },
  })
  const stop = raced.stop.stopTurn(TURN)
  await checked.promise
  raced.complete({ stopReason: "answer" })
  raced.move("another-turn")
  resume.resolve()
  expect(await stop).toEqual({ outcome: "nothing" })
})

test("a tmux stop joins another press, sends one Esc, and waits for the exact aborted completion", async () => {
  const terminal = terminalStop()
  const stop = terminal.stop.stopTurn(TURN)
  expect(terminal.stop.stopTurn(TURN)).toBe(stop)
  await terminal.keyed
  const { token } = await terminal.armed
  let answered = false
  void stop.then(() => {
    answered = true
  })
  await settled()
  expect(terminal.keys).toEqual(["Escape"])
  expect(answered).toBe(false)
  terminal.complete({ stopReason: "aborted", stop: { token, withdrawn: [messageId(10)] } })
  expect(await stop).toEqual({ outcome: "stopped", withdrawn: [messageId(10)] })
  expect(terminal.logs[0]).toContain('"path":"tmux"')
})

test("a tmux stop whose turn ends naturally or whose key fails restores its marks", async () => {
  const finishes: boolean[] = []
  const mark = () => ({
    finish: (stopped: readonly string[] | undefined) => {
      finishes.push(stopped !== undefined)
      return []
    },
  })
  const terminal = terminalStop({ mark })
  const stop = terminal.stop.stopTurn(TURN)
  await terminal.keyed
  terminal.complete({ stopReason: "answer" })
  expect(await stop).toEqual({ outcome: "nothing" })
  const failed = terminalStop({
    mark,
    key: async (_, { ready, current, beforeWrite }) => {
      expect(await ready()).toBe(true)
      expect(current()).toBe(true)
      beforeWrite()
      throw new Error("the pane went into copy mode")
    },
  })
  expect(await failed.stop.stopTurn(TURN)).toEqual({
    outcome: "cannot_stop",
    reason: "the pane went into copy mode",
  })
  expect(failed.cancellations).toEqual([(await failed.armed).token])
  expect(finishes).toEqual([false, false])
})

test("a tmux stop without a completion answers cannot_stop within three seconds and does not send another Esc", async () => {
  jest.useFakeTimers()
  try {
    const terminal = terminalStop()
    const stop = terminal.stop.stopTurn(TURN)
    await terminal.keyed
    jest.advanceTimersByTime(3_000)
    expect(await stop).toMatchObject({
      outcome: "cannot_stop",
      reason: expect.stringContaining("runs on"),
    })
    expect(terminal.keys).toEqual(["Escape"])
    expect(terminal.logs[0]).toContain('"outcome":"not_taken"')
    expect(terminal.cancellations).toEqual([(await terminal.armed).token])
    expect(terminal.cancelBounds).toEqual([1_000])
  } finally {
    jest.useRealTimers()
  }
})

test("a withdrawal the mod committed before the deadline, whose note lands after the timer, answers the stop stopped", async () => {
  jest.useFakeTimers()
  try {
    const cancelled = Promise.withResolvers<void>()
    const committing = Promise.withResolvers<ModWithdrawal | undefined>()
    const finishes: (readonly string[] | undefined)[] = []
    const terminal = terminalStop({
      cancel: () => {
        cancelled.resolve()
        return committing.promise
      },
      mark: () => ({
        finish: (stopped) => {
          finishes.push(stopped)
          return stopped === undefined ? [] : [messageId(12)]
        },
      }),
    })
    const stop = terminal.stop.stopTurn(TURN)
    await terminal.keyed
    const { token } = await terminal.armed
    jest.advanceTimersByTime(3_000)
    // The turn ended aborted just before the deadline; the mod's note is still being appended.
    await cancelled.promise
    expect(terminal.cancelBounds).toEqual([1_000])
    expect(finishes).toEqual([])
    committing.resolve({ token, withdrawn: [messageId(11)] })
    expect(await stop).toEqual({ outcome: "stopped", withdrawn: [messageId(11), messageId(12)] })
    expect(finishes).toEqual([[messageId(11)]])
    expect(terminal.keys).toEqual(["Escape"])
    expect(terminal.logs).toHaveLength(1)
    expect(terminal.logs[0]).toContain('"outcome":"stopped"')
  } finally {
    jest.useRealTimers()
  }
})

test("a withdrawal whose note the mod could not append withdraws nothing and answers cannot_stop with the mod's reason", async () => {
  const reason = "Claude Code did not append the withdrawal note"
  const finishes: (readonly string[] | undefined)[] = []
  const mark = () => ({
    finish: (stopped: readonly string[] | undefined) => {
      finishes.push(stopped)
      return []
    },
  })
  // At the turn's end: the mod committed the stop's token, but with the error that kept the note out.
  const ended = terminalStop({ mark })
  const stop = ended.stop.stopTurn(TURN)
  await ended.keyed
  const { token } = await ended.armed
  ended.complete({ stopReason: "aborted", stop: { token, withdrawn: [], error: reason } })
  expect(await stop).toEqual({ outcome: "cannot_stop", reason })
  // On a cancel after the timer: the mod answers with the same failed withdrawal.
  jest.useFakeTimers()
  try {
    const cancelled = Promise.withResolvers<void>()
    const late = terminalStop({
      mark,
      cancel: async (cancelToken) => {
        cancelled.resolve()
        return { token: cancelToken, withdrawn: [], error: reason }
      },
    })
    const lateStop = late.stop.stopTurn(TURN)
    await late.keyed
    jest.advanceTimersByTime(3_000)
    await cancelled.promise
    expect(await lateStop).toEqual({ outcome: "cannot_stop", reason })
  } finally {
    jest.useRealTimers()
  }
  // Neither stop withdrew a person's message: each gives its marks back.
  expect(finishes).toEqual([undefined, undefined])
})

test("tmux counts the mod's unread rows after server reconnect, refuses 101 before accept, and holds the next Send until the note", async () => {
  const rows = Array.from({ length: 99 }, (_, index) => messageId(index + 1))
  const accepted: string[] = []
  const refused: string[] = []
  const session = modSession({
    link: {
      connected: () => true,
      request: async <N extends ModCallName>(call: N, args: ModCallArguments[N]) => {
        if (call !== "session.message") throw new Error(`unexpected call: ${call}`)
        const { message } = args as ModCallArguments["session.message"]
        if (message.kind !== "person") throw new Error("expected a person")
        rows.push(message.messageId)
        return { as: "row", uuid: `row-${message.messageId}` } as ModCallResults[N]
      },
    },
    warn: () => undefined,
  })
  const reply: UserTurnRouterOptions["reply"] = async (message, result) => {
    expect(result.error).toMatch(/100 queued messages/)
    refused.push(message.id)
  }
  const state = userTurnState(join(scratch(), "turns.json"), {
    handled: [],
    commands: [],
    rows: [],
  })
  const router = createUserTurnRouter({
    state,
    sessionId: () => SESSION,
    session,
    dispatch: async () =>
      ({
        acceptMessageDelivery: async (id: string) => {
          accepted.push(id)
          return { message_id: id, body: `Dispatch stored ${id}`, delivery: "steer" }
        },
      }) as unknown as DispatchClient,
    reply,
    warn: () => undefined,
    effortPicked: () => undefined,
    refreshSettings: () => undefined,
  })
  const delivery = createChannelDelivery({
    identity: new SessionIdentity(SESSION, process.cwd()),
    notifier: {
      notification: async () => {
        throw new Error("not a card")
      },
    },
    routing: () => ({ router, state }),
    unreadPersonMessages: async () => [...rows],
    reply,
    stderr: () => undefined,
  })
  expect(await delivery.enqueue(send(100), openDelivery)).toBe(true)
  expect(await delivery.enqueue(send(101), openDelivery)).toBe("refused")
  expect(accepted).toEqual([messageId(100)])
  expect(refused).toEqual([messageId(101)])
  const terminal = terminalStop({ mark: delivery.markWaitingPersonMessages })
  const stop = terminal.stop.stopTurn(TURN)
  await terminal.keyed
  const { token } = await terminal.armed
  const after = delivery.enqueue(send(102), openDelivery)
  await settled()
  expect(accepted).toHaveLength(1)
  const withdrawn = rows.splice(0)
  terminal.complete({ stopReason: "aborted", stop: { token, withdrawn } })
  expect(await stop).toEqual({ outcome: "stopped", withdrawn })
  expect(withdrawn).toHaveLength(100)
  expect(await after).toBe(true)
  expect(accepted).toEqual([100, 102].map(messageId))
})

test.each(["turn", "state", "session", "abort", "deadline", "aborted-completion"] as const)(
  "a %s change after withdrawal readiness sends no Esc and cancels the reservation",
  async (change) => {
    const checking = Promise.withResolvers<void>()
    const resume = Promise.withResolvers<void>()
    const abort = new AbortController()
    const finishes: boolean[] = []
    let session = SESSION
    let writes = 0
    if (change === "deadline") jest.useFakeTimers()
    try {
      const terminal = terminalStop({
        sessionId: () => session,
        signal: abort.signal,
        mark: () => ({
          finish: (stopped) => {
            finishes.push(stopped !== undefined)
            return []
          },
        }),
        key: async (_, { ready, current, beforeWrite }) => {
          expect(await ready()).toBe(true)
          checking.resolve()
          await resume.promise
          if (!current()) return false
          beforeWrite()
          writes += 1
          throw new Error("stale Esc reached submission")
        },
      })
      const stopped = terminal.stop.stopTurn(TURN)
      await checking.promise
      if (change === "turn") terminal.move("next-turn")
      if (change === "state") terminal.reportState(undefined)
      if (change === "session") session = "another-session"
      if (change === "abort") abort.abort()
      if (change === "deadline") jest.advanceTimersByTime(3_000)
      if (change === "aborted-completion") {
        terminal.complete({
          stopReason: "aborted",
          stop: { token: (await terminal.armed).token, withdrawn: [messageId(10)] },
        })
      }
      resume.resolve()
      expect(await stopped).toMatchObject({
        outcome: change === "deadline" ? "cannot_stop" : "nothing",
      })
      expect(terminal.arms).toHaveLength(1)
      expect(terminal.cancellations).toEqual([(await terminal.armed).token])
      expect(writes).toBe(0)
      expect(finishes).toEqual([false])
    } finally {
      resume.resolve()
      if (change === "deadline") jest.useRealTimers()
    }
  },
)
