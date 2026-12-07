import { expect, test } from "bun:test"
import {
  AGENT_STREAM_LIMITS,
  AGENT_STREAM_PROTOCOL,
  type AgentStreamFrame,
  type AgentStreamReplay,
  agentStreamControlSubject,
  agentStreamFramesSubject,
  isAgentStreamTurnFrame,
  parseAgentStreamInterruptAnswer,
} from "@legion/contracts"
import type { ModCallArguments, ModCallName, ModCallResults, ModEvent } from "../hooks/mod-protocol"
import {
  type AgentStreamOptions,
  type AgentStreamRunner,
  startAgentStream,
} from "../src/agent-stream-runner"
import { sessionAdmission } from "../src/channel-connection"
import type { ClaudeStop, ClaudeStopOutcome } from "../src/claude-stop"
import type { BridgeTurn } from "../src/legion-inbox"
import type { ModLink } from "../src/mod-link"
import { FakeNats, waitFor } from "./channel-session-harness"

const SESSION = "0c3b6f6e-0000-4000-8000-000000000001"
const CLEARED = "0c3b6f6e-0000-4000-8000-000000000002"
const TURN = "bridge-turn"
const WITHDRAWN = "33000000-0000-4000-8000-000000000001"

const MODEL_ROW = {
  isLocked: false,
  key: "model",
  kind: "choice",
  label: "Model",
  options: ["default", "sonnet", "opus"],
  provider: { plugin: "engine", tier: "core" },
  value: "Default (recommended)",
} as const

/** Let the pump's iterator, the link's reader and the mod's answers run. Nothing under test
 *  waits on a timer here — every hand-off is a promise — so draining the microtask queue is the
 *  whole wait, and the suite never pays the clock for it. */
async function settle(): Promise<void> {
  for (let pass = 0; pass < 50; pass += 1) await Promise.resolve()
}

interface LinkHarness {
  readonly link: ModLink
  readonly push: (...events: readonly ModEvent[]) => void
  readonly moveSession: (sessionId: string) => void
  readonly calls: ModCallName[]
  readonly close: () => void
  readonly setConnected: (next: boolean) => void
}

function fakeLink(): LinkHarness {
  const queued: ModEvent[] = []
  const listeners: ((sessionId: string) => void)[] = []
  const connectedListeners: (() => void)[] = []
  const calls: ModCallName[] = []
  let waiter: PromiseWithResolvers<void> | undefined
  let ended = false
  let connected = true
  let sessionId: string | undefined = SESSION

  const events = (async function* (): AsyncGenerator<ModEvent> {
    for (;;) {
      const event = queued.shift()
      if (event !== undefined) {
        yield event
        continue
      }
      if (ended) return
      waiter = Promise.withResolvers<void>()
      await waiter.promise
    }
  })()

  const answers: { [N in ModCallName]?: ModCallResults[N] } = {
    "command.list": [
      { description: "Compact the conversation", name: "compact", source: "builtin" },
      { description: "What Envoy knows", name: "claude-envoy:envoy", source: "plugin" },
    ],
    "config.list": [MODEL_ROW],
    "session.model": "claude-sonnet-5",
  }

  const link: ModLink = {
    close: async () => {
      ended = true
      waiter?.resolve()
    },
    connected: () => connected && !ended,
    events,
    onSessionId: (listener) => void listeners.push(listener),
    onConnected: (listener) => void connectedListeners.push(listener),
    request: <N extends ModCallName>(
      call: N,
      _args: ModCallArguments[N],
    ): Promise<ModCallResults[N]> => {
      calls.push(call)
      const answer = answers[call]
      if (answer === undefined) return Promise.reject(new Error(`no answer for ${call}`))
      return Promise.resolve(answer)
    },
    sessionId: () => sessionId,
    socketPath: "/scratch/claude-envoy-test.sock",
  }

  return {
    calls,
    close: () => {
      ended = true
      waiter?.resolve()
    },
    link,
    moveSession: (next) => {
      sessionId = next
      for (const listener of listeners) listener(next)
      queued.push({ kind: "session-id", sessionId: next })
      waiter?.resolve()
    },
    push: (...events_) => {
      queued.push(...events_)
      waiter?.resolve()
    },
    setConnected: (next) => {
      const reconnected = next && !connected
      connected = next
      if (reconnected) for (const listener of connectedListeners) listener()
    },
  }
}

interface Running {
  readonly nats: FakeNats
  readonly mod: LinkHarness
  readonly runner: AgentStreamRunner
  readonly warnings: string[]
  /** Every event the stream handed on, which is what the session behind it reads. */
  readonly observed: ModEvent[]
  readonly control: (session: string, body: unknown, reply?: string) => Promise<void>
  readonly answered: (reply: string) => AgentStreamReplay | undefined
  readonly frames: (session: string) => AgentStreamFrame[]
}

function running(
  admitted?: (session: string) => Promise<void>,
  sessionId = SESSION,
  stopOptions?: Pick<AgentStreamOptions, "isPane" | "liveView" | "turnStop">,
): Running {
  const nats = new FakeNats()
  const mod = fakeLink()
  const warnings: string[] = []
  const observed: ModEvent[] = []
  const runner = startAgentStream({
    connection: nats,
    followsSessionId: true,
    link: mod.link,
    observe: (event) => void observed.push(event),
    sessionId,
    warn: (text) => void warnings.push(text),
    ...(admitted === undefined ? {} : { admitted }),
    ...stopOptions,
  })
  return {
    answered: (reply) => {
      const sent = nats.published.filter((message) => message.subject === reply).at(-1)
      return sent === undefined
        ? undefined
        : (JSON.parse(new TextDecoder().decode(sent.data)) as AgentStreamReplay)
    },
    control: async (session, body, reply) => {
      nats.emit(agentStreamControlSubject(session), JSON.stringify(body), reply)
      await settle()
    },
    frames: (session) =>
      nats.published
        .filter((message) => message.subject === agentStreamFramesSubject(session))
        .map((message) => JSON.parse(new TextDecoder().decode(message.data)) as AgentStreamFrame),
    mod,
    nats,
    observed,
    runner,
    warnings,
  }
}

const replayRequest = { type: "replay", v: AGENT_STREAM_PROTOCOL } as const
const watchRequest = { type: "watch", v: AGENT_STREAM_PROTOCOL } as const
const interruptRequest = (turnId = TURN) =>
  ({ type: "interrupt", turnId, v: AGENT_STREAM_PROTOCOL }) as const

function wireAnswer(nats: FakeNats, reply: string) {
  return parseAgentStreamInterruptAnswer(JSON.parse(nats.repliesOn(reply).at(-1) ?? "null"))
}

function stopController(
  stop: (turn: string) => Promise<ClaudeStopOutcome>,
  path: "bridge" | "tmux" = "bridge",
) {
  let report: ((turn: BridgeTurn | undefined) => void) | undefined
  const calls: string[] = []
  const controller: ClaudeStop = {
    capability: { stoppable: true, path },
    stopTurn(turn) {
      calls.push(turn)
      return stop(turn)
    },
    watchTurns(watcher) {
      report = watcher
      return () => {
        report = undefined
      }
    },
  }
  return { calls, controller, report: (turn: BridgeTurn | undefined) => report?.(turn) }
}

function prompt(uuid: string, text: string): ModEvent {
  return {
    door: "prompt",
    kind: "append",
    message: { content: [{ text, type: "text" }], role: "user", type: "user" },
    origin: { kind: "unclassified" },
    uuid,
  }
}

test("the session takes its control subject as it starts", () => {
  const live = running()
  expect([...live.nats.subscriptions.keys()]).toEqual([agentStreamControlSubject(SESSION)])
  live.runner.stop()
})

test("a replay before any viewer attached answers an empty history", async () => {
  const live = running()
  live.mod.push(prompt("row-1", "what is 391?"))
  await settle()

  await live.control(SESSION, replayRequest, "_INBOX.first")
  expect(live.answered("_INBOX.first")).toEqual({
    frames: [],
    session_id: SESSION,
    v: AGENT_STREAM_PROTOCOL,
  })
  live.runner.stop()
})

test("a watch arms the session, and the replay after it holds the conversation", async () => {
  const live = running()
  live.mod.push(prompt("row-1", "what is 391?"))
  await settle()

  await live.control(SESSION, watchRequest)
  await live.control(SESSION, replayRequest, "_INBOX.second")

  const replay = live.answered("_INBOX.second")
  expect(replay?.session_id).toBe(SESSION)
  const conversation = (replay?.frames ?? []).flatMap((frame) =>
    frame.kind === "message" ? [frame.message] : [],
  )
  expect(conversation).toHaveLength(1)
  expect(conversation[0]?.parts).toEqual([{ text: "what is 391?", type: "text" }])
  live.runner.stop()
})

test("an armed session publishes the model it runs and the commands it takes", async () => {
  const live = running()
  live.mod.push({ claudeVersion: "2.1.310", interactive: true, kind: "hello", sessionId: SESSION })
  await settle()
  await live.control(SESSION, watchRequest)

  const published = live.frames(SESSION)
  const settings = published.findLast((frame) => frame.kind === "settings")
  expect(settings?.kind === "settings" && settings.reported ? settings.model : undefined).toBe(
    "anthropic/claude-sonnet-5",
  )
  expect(settings?.kind === "settings" && settings.reported ? settings.models : undefined).toEqual([
    "anthropic/default",
    "anthropic/sonnet",
    "anthropic/opus",
  ])
  const commands = published.findLast((frame) => frame.kind === "commands")
  expect(commands?.kind === "commands" ? commands.commands : undefined).toEqual([
    { description: "Compact the conversation", name: "compact", source: "builtin" },
    { description: "What Envoy knows", name: "claude-envoy:envoy", source: "extension" },
  ])
  expect(live.warnings).toEqual([])
  live.runner.stop()
})

test("a control message that is neither a replay nor a watch is ignored", async () => {
  const live = running()
  await live.control(SESSION, { type: "poke", v: AGENT_STREAM_PROTOCOL }, "_INBOX.poke")
  await live.control(SESSION, null, "_INBOX.null")
  live.nats.emit(agentStreamControlSubject(SESSION), "not json at all", "_INBOX.broken")
  await settle()

  expect(live.answered("_INBOX.poke")).toBeUndefined()
  expect(live.answered("_INBOX.null")).toBeUndefined()
  expect(live.answered("_INBOX.broken")).toBeUndefined()
  await live.control(SESSION, replayRequest, "_INBOX.after")
  expect(live.answered("_INBOX.after")?.session_id).toBe(SESSION)
  live.runner.stop()
})

test("an unsupported Claude session explains why it cannot stop and still answers the next replay", async () => {
  const live = running()
  try {
    live.mod.push(prompt("row-1", "keep this conversation"))
    live.mod.push({ kind: "turn-start", turnId: "running-turn" })
    await settle()
    await live.control(SESSION, watchRequest)
    await live.control(
      SESSION,
      { type: "interrupt", turnId: "running-turn", v: AGENT_STREAM_PROTOCOL },
      "_INBOX.interrupt",
    )
    await live.control(SESSION, replayRequest, "_INBOX.after-interrupt")

    const answer = wireAnswer(live.nats, "_INBOX.interrupt")
    expect(answer).toMatchObject({
      outcome: "cannot_stop",
      reason: expect.stringContaining("pane"),
    })
    const replay = live.answered("_INBOX.after-interrupt")
    expect(replay?.session_id).toBe(SESSION)
    expect(replay?.frames.find(isAgentStreamTurnFrame)).toMatchObject({
      running: true,
      turnId: "running-turn",
      stoppable: false,
      reason: answer?.reason,
    })
    expect(replay?.frames).toContainEqual(
      expect.objectContaining({
        kind: "message",
        message: expect.objectContaining({
          parts: [{ text: "keep this conversation", type: "text" }],
        }),
      }),
    )
  } finally {
    live.runner.stop()
  }
})

test("a bridge without Stop support reports its refusal and never uses the mod's turn id", async () => {
  const reason = "this Legion bridge does not advertise Stop for its inbox socket"
  const live = running(undefined, SESSION, {
    isPane: true,
    turnStop: {
      capability: { stoppable: false, reason },
      stopTurn: async () => {
        throw new Error("an unsupported bridge must not receive a Stop")
      },
    },
  })
  try {
    live.mod.push({ kind: "turn-start", turnId: "mod-turn" })
    await live.control(SESSION, watchRequest)
    await live.control(SESSION, interruptRequest("mod-turn"), "_INBOX.unsupported-bridge")
    expect(live.frames(SESSION).filter(isAgentStreamTurnFrame)).toMatchObject([
      { running: false, stoppable: false, reason },
    ])
    expect(wireAnswer(live.nats, "_INBOX.unsupported-bridge")).toEqual({
      v: AGENT_STREAM_PROTOCOL,
      outcome: "cannot_stop",
      reason,
    })
  } finally {
    live.runner.stop()
  }
})

test("a press answered without a stop writes its stop line, naming no stop path or the one in use", async () => {
  const pathless = running()
  const stop = stopController(async () => {
    throw new Error("a stale turn must not reach the bridge")
  })
  const bridged = running(undefined, SESSION, { isPane: true, turnStop: stop.controller })
  const stopLine = (warnings: readonly string[]) => {
    const lines = warnings.filter((line) => line.startsWith("stop "))
    expect(lines).toHaveLength(1)
    return JSON.parse(lines[0]?.slice("stop ".length) ?? "null")
  }
  try {
    pathless.mod.push({ kind: "turn-start", turnId: "running-turn" })
    await settle()
    await pathless.control(SESSION, interruptRequest("running-turn"), "_INBOX.no-path")
    expect(wireAnswer(pathless.nats, "_INBOX.no-path")?.outcome).toBe("cannot_stop")
    expect(stopLine(pathless.warnings)).toEqual({
      session: SESSION,
      path: "none",
      turn: "running-turn",
      outcome: "cannot_stop",
      withdrawn: [],
      ms: expect.any(Number),
    })

    stop.report({ running: true, turn: TURN })
    await bridged.control(SESSION, interruptRequest("an-earlier-turn"), "_INBOX.stale")
    expect(wireAnswer(bridged.nats, "_INBOX.stale")?.outcome).toBe("nothing_to_stop")
    expect(stop.calls).toEqual([])
    expect(stopLine(bridged.warnings)).toEqual({
      session: SESSION,
      path: "bridge",
      turn: "an-earlier-turn",
      outcome: "nothing",
      withdrawn: [],
      ms: expect.any(Number),
    })
  } finally {
    pathless.runner.stop()
    bridged.runner.stop()
  }
})

test("a valid interrupt answers with Dispatch message ids without arming a viewer", async () => {
  const stop = stopController(async () => ({ outcome: "stopped", withdrawn: [WITHDRAWN] }))
  const live = running(undefined, SESSION, { isPane: true, turnStop: stop.controller })
  try {
    stop.report({ running: true, turn: TURN })
    live.mod.push({ kind: "turn-start", turnId: "not-the-bridge-turn" })
    await live.control(SESSION, interruptRequest(), "_INBOX.stop")
    expect(stop.calls).toEqual([TURN])
    expect(wireAnswer(live.nats, "_INBOX.stop")).toEqual({
      v: AGENT_STREAM_PROTOCOL,
      outcome: "stopped",
      withdrawn: [WITHDRAWN],
    })
    expect(live.frames(SESSION)).toEqual([])
    await live.control(SESSION, replayRequest, "_INBOX.first")
    expect(live.answered("_INBOX.first")?.frames).toEqual([])
  } finally {
    live.runner.stop()
  }
})

test("interrupts without a reply or with invalid versions or turn ids neither act nor arm a viewer", async () => {
  const stop = stopController(async () => ({ outcome: "nothing" }))
  const live = running(undefined, SESSION, { isPane: true, turnStop: stop.controller })
  try {
    stop.report({ running: true, turn: TURN })
    await live.control(SESSION, interruptRequest())
    await live.control(SESSION, interruptRequest(), "")
    await live.control(SESSION, { ...interruptRequest(), v: 2 }, "_INBOX.invalid")
    await live.control(SESSION, interruptRequest(""), "_INBOX.invalid")
    const longId = "\u{1f989}".repeat(AGENT_STREAM_LIMITS.turnIdChars + 1)
    await live.control(SESSION, interruptRequest(longId), "_INBOX.invalid")
    expect(stop.calls).toEqual([])
    expect(live.nats.published).toEqual([])
    await live.control(SESSION, replayRequest, "_INBOX.unarmed")
    expect(live.answered("_INBOX.unarmed")?.frames).toEqual([])
  } finally {
    live.runner.stop()
  }
})

test("a pending Stop does not hold watch or replay and answers on the replacement connection", async () => {
  const pending = Promise.withResolvers<ClaudeStopOutcome>()
  const stop = stopController(() => pending.promise)
  const live = running(undefined, SESSION, { isPane: true, turnStop: stop.controller })
  try {
    stop.report({ running: true, turn: TURN })
    await live.control(SESSION, interruptRequest(), "_INBOX.stop")
    expect(stop.calls).toEqual([TURN])
    expect(live.nats.repliesOn("_INBOX.stop")).toEqual([])
    await live.control(SESSION, watchRequest)
    expect(live.frames(SESSION).find(isAgentStreamTurnFrame)).toMatchObject({ turnId: TURN })
    await live.control(SESSION, replayRequest, "_INBOX.replay")
    expect(live.answered("_INBOX.replay")?.frames.find(isAgentStreamTurnFrame)).toMatchObject({
      turnId: TURN,
    })
    await live.nats.closeForGood()
    const swapped = new FakeNats()
    live.runner.useConnection(swapped)
    pending.resolve({ outcome: "nothing" })
    await settle()
    expect(live.nats.repliesOn("_INBOX.stop")).toEqual([])
    expect(wireAnswer(swapped, "_INBOX.stop")).toEqual({
      v: AGENT_STREAM_PROTOCOL,
      outcome: "nothing_to_stop",
    })
  } finally {
    live.runner.stop()
  }
})

test("queued controls from a replaced connection or a cleared session cannot stop or arm a viewer", async () => {
  const stop = stopController(async () => ({ outcome: "nothing" }))
  const live = running(undefined, SESSION, { isPane: true, turnStop: stop.controller })
  const swapped = new FakeNats()
  try {
    stop.report({ running: true, turn: TURN })
    const queued = live.control(SESSION, interruptRequest(), "_INBOX.old-connection")
    live.runner.useConnection(swapped)
    await queued
    expect(stop.calls).toEqual([])
    expect(swapped.repliesOn("_INBOX.old-connection")).toEqual([])
    const old = agentStreamControlSubject(SESSION)
    const cleared = agentStreamControlSubject(CLEARED)
    swapped.emit(old, JSON.stringify(watchRequest))
    swapped.emit(old, JSON.stringify(interruptRequest()), "_INBOX.old-session")
    live.mod.moveSession(CLEARED)
    await settle()
    expect(swapped.repliesOn("_INBOX.old-session")).toEqual([])
    swapped.emit(cleared, JSON.stringify(replayRequest), "_INBOX.unarmed")
    await settle()
    expect(swapped.repliesOn("_INBOX.unarmed").map((answer) => JSON.parse(answer))).toEqual([
      { frames: [], session_id: CLEARED, v: AGENT_STREAM_PROTOCOL },
    ])
    stop.report({ running: true, turn: TURN })
    swapped.emit(cleared, JSON.stringify(replayRequest), "_INBOX.reset")
    await settle()
    const replay = JSON.parse(swapped.repliesOn("_INBOX.reset")[0] ?? "null") as AgentStreamReplay
    expect(replay.frames.find(isAgentStreamTurnFrame)).toMatchObject({ running: false })
    stop.report({ running: true, turn: "next-turn" })
    swapped.emit(cleared, JSON.stringify(interruptRequest()), "_INBOX.late")
    await settle()
    expect(wireAnswer(swapped, "_INBOX.late")?.outcome).toBe("nothing_to_stop")
    expect(stop.calls).toEqual([])
  } finally {
    live.runner.stop()
  }
})

test("a Stop settling after clear cannot answer under either the old or new session", async () => {
  const pending = Promise.withResolvers<ClaudeStopOutcome>()
  const stop = stopController(() => pending.promise)
  const live = running(undefined, SESSION, { isPane: true, turnStop: stop.controller })
  try {
    stop.report({ running: true, turn: TURN })
    await live.control(SESSION, interruptRequest(), "_INBOX.before-clear")
    live.mod.moveSession(CLEARED)
    stop.report({ running: true, turn: "new-session-turn" })
    pending.resolve({ outcome: "stopped", withdrawn: [WITHDRAWN] })
    await settle()
    expect(live.nats.repliesOn("_INBOX.before-clear")).toEqual([])
    await live.control(CLEARED, interruptRequest(), "_INBOX.stale-turn")
    expect(wireAnswer(live.nats, "_INBOX.stale-turn")?.outcome).toBe("nothing_to_stop")
    expect(stop.calls).toEqual([TURN])
  } finally {
    live.runner.stop()
  }
})

test("a cleared terminal stream ignores queued turn events even if tmux verification repeats them", async () => {
  const stop = stopController(async () => ({ outcome: "nothing" }), "tmux")
  const live = running(undefined, SESSION, { turnStop: stop.controller })
  try {
    live.mod.push({ kind: "turn-start", turnId: "old-mod-turn" })
    live.mod.moveSession(CLEARED)
    await settle()
    stop.report({ running: true, turn: "old-mod-turn" })
    await live.control(CLEARED, watchRequest)
    expect(live.frames(CLEARED).filter(isAgentStreamTurnFrame)).toMatchObject([{ running: false }])
    live.mod.push({ kind: "turn-start", turnId: "new-mod-turn" })
    await settle()
    expect(live.frames(CLEARED).filter(isAgentStreamTurnFrame)).toMatchObject([{ running: false }])
    stop.report({ running: true, turn: "verified-main-loop-turn" })
    expect(live.frames(CLEARED).filter(isAgentStreamTurnFrame).at(-1)).toMatchObject({
      running: true,
      turnId: "verified-main-loop-turn",
      stoppable: true,
    })
  } finally {
    live.runner.stop()
  }
})

test("turn frames report bridge watch loss and reconnect, and lead the replay tail", async () => {
  const stop = stopController(async () => ({ outcome: "nothing" }))
  const live = running(undefined, SESSION, { isPane: true, turnStop: stop.controller })
  try {
    await live.control(SESSION, watchRequest)
    stop.report({ running: false })
    live.mod.push(prompt("row-1", "start the turn"))
    stop.report({ running: true, turn: TURN })
    await settle()
    await live.control(SESSION, replayRequest, "_INBOX.running")
    const replay = live.answered("_INBOX.running")?.frames
    expect(replay?.map((frame) => frame.kind)).toEqual(["message", "turn", "settings", "commands"])
    expect(replay?.find(isAgentStreamTurnFrame)).toMatchObject({
      running: true,
      stoppable: true,
      turnId: TURN,
    })
    stop.report(undefined)
    stop.report({ running: true, turn: TURN })
    stop.report({ running: false })
    const frames = live.frames(SESSION).filter(isAgentStreamTurnFrame)
    expect(frames).toMatchObject([
      { running: false, stoppable: false, reason: expect.stringContaining("bridge") },
      { running: false, stoppable: true },
      { running: true, stoppable: true, turnId: TURN },
      { running: false, stoppable: false, reason: expect.stringContaining("bridge") },
      { running: true, stoppable: true, turnId: TURN },
      { running: false, stoppable: true },
    ])
    expect(frames.map((frame) => frame.seq)).toEqual(
      [...new Set(frames.map((frame) => frame.seq))].sort((a, b) => a - b),
    )
  } finally {
    live.runner.stop()
  }
})

test("the tmux stream clears a lost mod's turn and waits for verified state on reconnect", async () => {
  const stop = stopController(async () => ({ outcome: "nothing" }), "tmux")
  const live = running(undefined, SESSION, { turnStop: stop.controller })
  try {
    stop.report({ running: true, turn: "main-loop-id" })
    await live.control(SESSION, watchRequest)
    expect(live.frames(SESSION).find(isAgentStreamTurnFrame)).toMatchObject({
      stoppable: true,
      turnId: "main-loop-id",
    })
    live.mod.setConnected(false)
    await live.control(SESSION, watchRequest)
    expect(live.frames(SESSION).filter(isAgentStreamTurnFrame).at(-1)).toMatchObject({
      running: false,
      stoppable: false,
    })
    live.mod.setConnected(true)
    await live.control(SESSION, interruptRequest("main-loop-id"), "_INBOX.unverified")
    expect(wireAnswer(live.nats, "_INBOX.unverified")?.outcome).toBe("cannot_stop")
    expect(stop.calls).toEqual([])
    stop.report({ running: true, turn: "main-loop-id" })
    await live.control(SESSION, interruptRequest("main-loop-id"), "_INBOX.verified")
    expect(wireAnswer(live.nats, "_INBOX.verified")?.outcome).toBe("nothing_to_stop")
    expect(stop.calls).toEqual(["main-loop-id"])
  } finally {
    live.runner.stop()
  }
})

test("wire refusals keep a known turn stoppable and cap reasons by code point", async () => {
  const prefix = `${"\u{1f989}".repeat(AGENT_STREAM_LIMITS.stopReasonChars - 1)}\u{10437}`
  const turnId = "\u{1f98b}".repeat(AGENT_STREAM_LIMITS.turnIdChars)
  const withdrawn = Array.from(
    { length: AGENT_STREAM_LIMITS.withdrawnMessages },
    (_, i) => `33000000-0000-4000-8000-${String(i).padStart(12, "0")}`,
  )
  const outcomes: ClaudeStopOutcome[] = [
    { outcome: "cannot_stop", reason: `${prefix}extra` },
    { outcome: "cannot_stop", reason: "" },
    { outcome: "stopped", withdrawn },
    { outcome: "stopped", withdrawn: [...withdrawn, "33000000-0000-4000-8000-000000000999"] },
  ]
  const stop = stopController(async () => {
    const outcome = outcomes.shift()
    if (outcome === undefined) throw new Error("the bridge returned an invalid answer")
    return outcome
  })
  const live = running(undefined, SESSION, { isPane: true, turnStop: stop.controller })
  try {
    stop.report({ running: true, turn: turnId })
    await live.control(SESSION, watchRequest)
    await live.control(SESSION, interruptRequest(turnId), "_INBOX.long")
    expect(wireAnswer(live.nats, "_INBOX.long")).toMatchObject({
      outcome: "cannot_stop",
      reason: prefix,
    })
    await live.control(SESSION, interruptRequest(turnId), "_INBOX.empty")
    expect(wireAnswer(live.nats, "_INBOX.empty")).toMatchObject({
      outcome: "cannot_stop",
      reason: expect.stringMatching(/\S/),
    })
    await live.control(SESSION, interruptRequest(turnId), "_INBOX.full")
    expect(wireAnswer(live.nats, "_INBOX.full")).toEqual({
      outcome: "stopped",
      withdrawn,
      v: AGENT_STREAM_PROTOCOL,
    })
    await live.control(SESSION, interruptRequest(turnId), "_INBOX.overflow")
    expect(wireAnswer(live.nats, "_INBOX.overflow")).toMatchObject({
      outcome: "cannot_stop",
      reason: expect.stringMatching(/\S/),
    })
    await live.control(SESSION, interruptRequest(turnId), "_INBOX.invalid-answer")
    expect(wireAnswer(live.nats, "_INBOX.invalid-answer")).toMatchObject({
      outcome: "cannot_stop",
      reason: "the bridge returned an invalid answer",
    })
    expect(live.frames(SESSION).filter(isAgentStreamTurnFrame).at(-1)).toMatchObject({
      stoppable: true,
      turnId,
    })
  } finally {
    live.runner.stop()
  }
})

test("relay mode takes no control subject and opens no turn watch", async () => {
  const stop = stopController(async () => ({ outcome: "nothing" }))
  const live = running(undefined, SESSION, {
    isPane: true,
    liveView: false,
    turnStop: {
      ...stop.controller,
      watchTurns: () => {
        throw new Error("relay mode cannot open a live view")
      },
    },
  })
  try {
    await settle()
    expect(live.nats.subscriptions.size).toBe(0)
    expect(live.nats.published).toEqual([])
    expect(stop.calls).toEqual([])
  } finally {
    live.runner.stop()
  }
})

test("a clear moves the control subject, and the new id replays nothing from before it", async () => {
  const live = running()
  await live.control(SESSION, watchRequest)
  live.mod.push(prompt("row-1", "before the clear"))
  await settle()

  live.mod.moveSession(CLEARED)
  await settle()

  expect(live.nats.unsubscribed).toContain(agentStreamControlSubject(SESSION))
  expect([...live.nats.subscriptions.keys()]).toEqual([agentStreamControlSubject(CLEARED)])

  await live.control(CLEARED, watchRequest)
  await live.control(CLEARED, replayRequest, "_INBOX.cleared")
  const replay = live.answered("_INBOX.cleared")
  expect(replay?.session_id).toBe(CLEARED)
  expect(
    (replay?.frames ?? []).filter(
      (frame) => frame.kind === "message" || frame.kind === "tool-result",
    ),
  ).toEqual([])

  live.mod.push(prompt("row-2", "after the clear"))
  await settle()
  const conversation = live
    .frames(CLEARED)
    .flatMap((frame) => (frame.kind === "message" ? [frame.message] : []))
  expect(conversation.map((message) => message.parts)).toEqual([
    [{ text: "after the clear", type: "text" }],
  ])
  live.runner.stop()
})

// The link reports a `/clear` once, to the listeners it has then, and the live view starts only
// once the session has: a `/clear` the mod reported before then reaches the view from the server's
// own adoption of it (`ChannelSessionOptions.adopted`), and from no replay of the link's id, which
// can be older than the id the view started on.
test("an adoption of a /clear moves a live view still on the id it left, and the new id replays nothing from before it", async () => {
  const live = running()
  await live.control(SESSION, watchRequest)
  live.mod.push(prompt("row-1", "before the clear"))
  await settle()

  live.runner.sessionAdopted(SESSION, CLEARED)
  await settle()
  expect(live.nats.unsubscribed).toContain(agentStreamControlSubject(SESSION))
  expect([...live.nats.subscriptions.keys()]).toEqual([agentStreamControlSubject(CLEARED)])

  await live.control(CLEARED, watchRequest)
  await live.control(CLEARED, replayRequest, "_INBOX.adopted")
  const replay = live.answered("_INBOX.adopted")
  expect(replay?.session_id).toBe(CLEARED)
  expect(
    (replay?.frames ?? []).filter(
      (frame) => frame.kind === "message" || frame.kind === "tool-result",
    ),
  ).toEqual([])
  live.runner.stop()
})

test("an adoption moves no live view the mod already moved on, and adopting the id it is on changes nothing", async () => {
  const live = running()
  live.mod.moveSession(CLEARED)
  live.mod.moveSession("ses_cleared_again")
  await settle()
  live.runner.sessionAdopted(SESSION, CLEARED)
  await settle()
  expect([...live.nats.subscriptions.keys()]).toEqual([
    agentStreamControlSubject("ses_cleared_again"),
  ])
  const subscribes = live.nats.subscribes
  live.runner.sessionAdopted(CLEARED, "ses_cleared_again")
  await settle()
  expect(live.nats.subscribes).toBe(subscribes)
  live.runner.stop()
})

test("a live view started on the id the server adopted stays on it, whatever id the link last reported", async () => {
  const live = running(undefined, CLEARED)
  await settle()
  expect(live.mod.link.sessionId()).toBe(SESSION)
  expect([...live.nats.subscriptions.keys()]).toEqual([agentStreamControlSubject(CLEARED)])
  live.runner.stop()
})

// Under a broker token the connection is admitted as one session at a time, and the server refuses
// and closes a subscribe to a subject the session it is admitted as may not take. These run the
// channel server's own `sessionAdmission`, which `admit`s each id when its move lands.
// The live view starts once the mod's link binds, which can be after a `/clear` whose move has not
// landed: the session's id is then one the connection is not admitted as yet, and its first
// control subject waits for the admission as every later one does.
test("a live view started for an id the connection is not admitted as yet takes its control subject once it is", async () => {
  const admission = sessionAdmission("ses_before_the_clear")
  const live = running(admission.admitted)
  await settle()
  expect([...live.nats.subscriptions.keys()]).toEqual([])
  expect(live.nats.calls.filter((call) => call.startsWith("nats.subscribe"))).toEqual([])
  admission.admit(SESSION)
  await settle()
  expect([...live.nats.subscriptions.keys()]).toEqual([agentStreamControlSubject(SESSION)])
  live.runner.stop()
})

test("a clear takes the new id's control subject only once the connection is admitted as it", async () => {
  const admission = sessionAdmission(SESSION)
  const live = running(admission.admitted)
  await settle()
  expect([...live.nats.subscriptions.keys()]).toEqual([agentStreamControlSubject(SESSION)])

  live.mod.moveSession(CLEARED)
  await settle()
  expect(live.nats.unsubscribed).toContain(agentStreamControlSubject(SESSION))
  expect([...live.nats.subscriptions.keys()]).toEqual([])

  admission.admit(CLEARED)
  await settle()
  expect([...live.nats.subscriptions.keys()]).toEqual([agentStreamControlSubject(CLEARED)])
  await live.control(CLEARED, watchRequest)
  await live.control(CLEARED, replayRequest, "_INBOX.admitted")
  expect(live.answered("_INBOX.admitted")?.session_id).toBe(CLEARED)
  live.runner.stop()
})

test("a second clear before the first id is admitted takes only the latest id's subject", async () => {
  // The live view hears of both `/clear`s at once; the server adopts the second only after the
  // first one's move has landed, so the first id is admitted after the live view asked about the
  // second (the deep review of dfa2ea1f59, M1).
  const admission = sessionAdmission(SESSION)
  const live = running(admission.admitted)
  live.mod.moveSession(CLEARED)
  await settle()
  live.mod.moveSession("ses_cleared_again")
  await settle()
  admission.admit(CLEARED)
  await settle()
  expect([...live.nats.subscriptions.keys()]).toEqual([])
  admission.admit("ses_cleared_again")
  await settle()
  expect([...live.nats.subscriptions.keys()]).toEqual([
    agentStreamControlSubject("ses_cleared_again"),
  ])
  live.runner.stop()
})

test("an admission that lands for an id the session has left takes nothing", async () => {
  const waits = new Map<string, PromiseWithResolvers<void>>()
  const live = running((session) => {
    const wait = Promise.withResolvers<void>()
    waits.set(session, wait)
    return wait.promise
  })
  live.mod.moveSession(CLEARED)
  await settle()
  live.mod.moveSession("ses_cleared_again")
  await settle()
  waits.get(CLEARED)?.resolve()
  await settle()
  expect([...live.nats.subscriptions.keys()]).toEqual([])
  waits.get("ses_cleared_again")?.resolve()
  await settle()
  expect([...live.nats.subscriptions.keys()]).toEqual([
    agentStreamControlSubject("ses_cleared_again"),
  ])
  live.runner.stop()
})

// A connection that closes for good while a `/clear`'s move is still to land is replaced by one
// that presents the token of the id the move was for, or of the id before it, so the connection
// the server swaps in may still not take the new id's subjects: the server refuses a subscribe it
// may not take and closes the subscription, and a live view that took it at once was refused and
// took it again every second until the move landed.
test("on a connection swapped in while a clear's move is pending, the new id's control subject waits for the admission", async () => {
  const admission = sessionAdmission(SESSION)
  const live = running(admission.admitted)
  live.mod.moveSession(CLEARED)
  await settle()
  await live.nats.closeForGood()
  const swapped = new FakeNats()
  live.runner.useConnection(swapped)
  await settle()
  expect([...swapped.subscriptions.keys()]).toEqual([])

  admission.admit(CLEARED)
  await settle()
  expect([...swapped.subscriptions.keys()]).toEqual([agentStreamControlSubject(CLEARED)])
  expect(swapped.calls.filter((call) => call.startsWith("nats.subscribe"))).toHaveLength(1)
  expect([...live.nats.subscriptions.keys()]).toEqual([])
  live.runner.stop()
})

test("on a connection swapped in for an admitted id, the control subject is taken at once", async () => {
  const admission = sessionAdmission(SESSION)
  const live = running(admission.admitted)
  await live.nats.closeForGood()
  const swapped = new FakeNats()
  live.runner.useConnection(swapped)
  await settle()
  expect([...swapped.subscriptions.keys()]).toEqual([agentStreamControlSubject(SESSION)])
  live.runner.stop()
})

test("a stopped runner answers nothing more", async () => {
  const live = running()
  await live.control(SESSION, watchRequest)
  live.runner.stop()
  expect(live.nats.unsubscribed).toContain(agentStreamControlSubject(SESSION))
  expect(live.nats.subscriptions.size).toBe(0)
})

// The mod reports every row it appends itself, because Claude Code does not re-enter a mod's
// own `session.append` hook for one (`../hooks/mod.ts`). A host that did fire that hook as well
// would send the row twice: drawn twice it is one message the viewer reads as two, and read
// twice by the session behind this stream it is one command row claimed twice
// (`../src/mod-session`). The guard sits where every event passes, so both readers are behind
// it.
test("a row that arrives twice is read once", async () => {
  const live = running()
  await live.control(SESSION, watchRequest)
  live.mod.push(prompt("row-1", "what is 391?"), prompt("row-1", "what is 391?"))
  await settle()

  await live.control(SESSION, replayRequest, "_INBOX.twice")
  const conversation = (live.answered("_INBOX.twice")?.frames ?? []).filter(
    (frame) => frame.kind === "message",
  )
  expect(conversation).toHaveLength(1)
  expect(live.observed.filter((event) => event.kind === "append")).toHaveLength(1)

  live.mod.push(prompt("row-2", "and 392?"))
  await settle()
  expect(live.observed.filter((event) => event.kind === "append")).toHaveLength(2)
  live.runner.stop()
})

test("a control subscription that ends on a live connection is taken again a second later, and not after a clear or a stop", async () => {
  const live = running()
  const subject = agentStreamControlSubject(SESSION)
  const cleared = agentStreamControlSubject(CLEARED)
  const takes = (taken: string): number =>
    live.nats.calls.filter((call) => call === `nats.subscribe ${taken}`).length
  const refusal = Object.assign(new Error("Permissions Violation for Subscription"), {
    name: "NatsError",
    code: "PERMISSIONS_VIOLATION",
  })
  await settle()
  expect(takes(subject)).toBe(1)

  const endedAt = performance.now()
  live.nats.failSubscription(subject, refusal)
  await waitFor(async () => takes(subject) === 2, "the control subject taken again")
  expect(performance.now() - endedAt).toBeGreaterThanOrEqual(900)
  expect(live.nats.liveSubscriptions(subject)).toBe(1)

  live.nats.failSubscription(subject, refusal)
  await Bun.sleep(100)
  live.mod.moveSession(CLEARED)
  await settle()
  expect(takes(cleared)).toBe(1)
  await Bun.sleep(1_500)
  expect(takes(subject)).toBe(2)
  expect(takes(cleared)).toBe(1)

  live.nats.failSubscription(cleared, refusal)
  await Bun.sleep(100)
  live.runner.stop()
  await Bun.sleep(1_500)
  expect(takes(cleared)).toBe(1)
  expect(live.nats.liveSubscriptions(cleared)).toBe(0)
}, 15_000)
