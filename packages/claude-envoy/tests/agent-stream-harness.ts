import {
  AGENT_STREAM_PROTOCOL,
  type AgentStreamFrame,
  type AgentStreamHistoryPage,
  type AgentStreamReplay,
  agentStreamControlSubject,
  agentStreamFramesSubject,
} from "@legion/contracts"
import type { ModCallArguments, ModCallName, ModCallResults, ModEvent } from "../hooks/mod-protocol"
import {
  type AgentStreamOptions,
  type AgentStreamRunner,
  startAgentStream,
} from "../src/agent-stream-runner"
import type { ModLink } from "../src/mod-link"
import { FakeNats } from "./channel-session-harness"

export const SESSION = "0c3b6f6e-0000-4000-8000-000000000001"
export const CLEARED = "0c3b6f6e-0000-4000-8000-000000000002"

export const MODEL_ROW = {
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
export async function settle(): Promise<void> {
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

export interface Running {
  readonly nats: FakeNats
  readonly mod: LinkHarness
  readonly runner: AgentStreamRunner
  readonly warnings: string[]
  /** Every event the stream handed on, which is what the session behind it reads. */
  readonly observed: ModEvent[]
  /** Publish one control message and answer it on `reply`, then let the pump run. */
  readonly control: (session: string, body: unknown, reply?: string) => Promise<void>
  /** The answer on `reply`, or undefined when nothing was sent. */
  readonly answered: (reply: string) => AgentStreamReplay | AgentStreamHistoryPage | undefined
  readonly frames: (session: string) => AgentStreamFrame[]
}

export function running(
  admitted?: (session: string) => Promise<void>,
  sessionId = SESSION,
  options?: Partial<
    Pick<
      AgentStreamOptions,
      "followsSessionId" | "isPane" | "liveView" | "now" | "tagFor" | "transcript" | "turnStop"
    >
  >,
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
    ...options,
  })
  return {
    answered: (reply) => {
      const sent = nats.published.filter((message) => message.subject === reply).at(-1)
      return sent === undefined
        ? undefined
        : (JSON.parse(new TextDecoder().decode(sent.data)) as
            | AgentStreamReplay
            | AgentStreamHistoryPage)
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

export const replayRequest = { type: "replay", v: AGENT_STREAM_PROTOCOL } as const
export const watchRequest = { type: "watch", v: AGENT_STREAM_PROTOCOL } as const

export function historyRequest(before: string) {
  return { before, type: "history", v: AGENT_STREAM_PROTOCOL } as const
}

export function conversationFrames(frames: readonly AgentStreamFrame[]) {
  return frames.filter(
    (frame): frame is Extract<AgentStreamFrame, { kind: "message" }> => frame.kind === "message",
  )
}

export function prompt(uuid: string, text: string): ModEvent {
  return {
    door: "prompt",
    kind: "append",
    message: { content: [{ text, type: "text" }], role: "user", type: "user" },
    origin: { kind: "unclassified" },
    uuid,
  }
}
