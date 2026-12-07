/**
 * The mod's own hooks (`../hooks/mod.ts`), driven the way Claude Code drives them: `register`
 * hands its hooks over, `session.start` gives the link a `$` of this file's own, and the server on
 * the far side of the socket is the real one (`../src/mod-link.ts`), so a `set-effort` is in force
 * here exactly as the live view puts it in force.
 *
 * The module holds one link per load, as a mod loaded into a session does, so the whole file
 * shares one session: it is started once and every test drives steps through it.
 */
import { afterAll, beforeAll, expect, jest, test } from "bun:test"
import { AsyncLocalStorage } from "node:async_hooks"
import { randomUUID } from "node:crypto"
import { mkdtemp, rm } from "node:fs/promises"
import { request as httpRequest } from "node:http"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { renderInbound } from "@legion/envoy-client/delivery"
import type { DispatchClient } from "@legion/envoy-client/dispatch-http"
import { fixtureSecret } from "@legion/test-fixtures/fixture-secret"
import { temporaryDirectory } from "@legion/test-fixtures/temporary-directories"
import { until as waitUntil } from "@legion/test-fixtures/wait"
import type {
  CommandRunInput,
  CommandRunResult,
  EngineInterface,
  HookStream,
  HttpInit,
  HttpResponse,
  On,
  PromptBox,
  PromptSubmitInput,
  PromptSubmitResult,
  SessionAppendHook,
  SessionStartInput,
  SessionStartResult,
  TurnCompleteInput,
  TurnCompleteResult,
  TurnStartInput,
  TurnStartResult,
  TurnStepChunk,
  TurnStepInput,
  TurnStepResult,
} from "claude-code"
import { register } from "../hooks/mod"
import {
  HOST_STOPPED,
  MOD_INSTANCE_HEADER,
  MOD_MIN_CLAUDE_VERSION,
  MOD_PLUGIN_NAME,
  MOD_ROUTE_EVENTS,
  MOD_ROUTE_REQUESTS,
  MOD_ROUTE_RESULTS,
  type ModCallResults,
  type ModEvent,
  type ModEventsBody,
  type ModRequestsBody,
  type ModResultsBody,
  RECOVERY_MARKER_PREFIX,
  unreadRowPrompt,
} from "../hooks/mod-protocol"
import { type ModLink, startModLink } from "../src/mod-link"
import { modSession } from "../src/mod-session"
import {
  commandPrintedNothing,
  commandStillRunning,
  createUserTurnRouter,
  type UserTurnRouterOptions,
} from "../src/user-turn-router"
import { readUserTurnState, userTurnState } from "../src/user-turn-state"

const commandStateRoot = temporaryDirectory("claude-mod-commands-")

/** Keep the socket's temporary home short enough for the native 100-byte path limit. */
const SOCKET_ROOT = tmpdir()

/** The hook `on("session.start", ...)` takes, as `On` declares it. */
type SessionStartHook = (
  $: EngineInterface,
  e: SessionStartInput,
  next: (e: SessionStartInput) => Promise<SessionStartResult>,
) => Promise<SessionStartResult>

type TurnStartHook = (
  $: EngineInterface,
  e: TurnStartInput,
  next: (e: TurnStartInput) => Promise<TurnStartResult>,
) => Promise<TurnStartResult>

type TurnCompleteHook = (
  $: EngineInterface,
  e: TurnCompleteInput,
  next: (e: TurnCompleteInput) => Promise<TurnCompleteResult>,
) => Promise<TurnCompleteResult>

type StepHook = (
  $: EngineInterface,
  e: TurnStepInput,
  next: (e: TurnStepInput) => HookStream<TurnStepChunk, TurnStepResult>,
) => AsyncGenerator<TurnStepChunk, TurnStepResult | undefined>

interface Session {
  readonly server: ModLink
  readonly engine: EngineInterface
  readonly step: StepHook
  readonly turnStart: TurnStartHook
  readonly turnComplete: TurnCompleteHook
  /** The `session.append` hook every door's registration shares. */
  readonly appended: SessionAppendHook
  readonly promptSubmit: (
    $: EngineInterface,
    e: PromptSubmitInput,
    next: (e: PromptSubmitInput) => Promise<PromptSubmitResult>,
  ) => Promise<PromptSubmitResult>
  readonly commandRun: (
    $: EngineInterface,
    e: CommandRunInput,
    next: (e: CommandRunInput) => Promise<CommandRunResult>,
  ) => Promise<CommandRunResult>
}

/** Short on purpose: the socket is `<base>/claude-envoy/ce-<hash>.sock` and that whole path has
 *  100 bytes to fit in (`MOD_SOCKET_PATH_MAX_BYTES`). */
const SESSION_ID = "mod-step"

/** A model Claude Code names an effort for: measured on 2.1.310, a request of it before any pick
 *  carried `output_config.effort: medium`. */
const MODEL_WITH_EFFORT = "claude-opus-5-5"

/** A model Claude Code names no effort for: measured on 2.1.310, its requests carried
 *  `thinking=None` while a pick of `low` was in force. */
const MODEL_WITHOUT_EFFORT = "claude-haiku-4-5"

/** The id Claude Code gives the nth row this file's engine appends. */
const appendedRow = (at: number): string => `appended-row-${at}`

/** The Dispatch message a person's own words are, where a test hands one over. */
const MESSAGE = "33333333-3333-4333-8333-333333333333"
/** Every row this file's engine appended, oldest first, and every prompt it took. The mod's own
 *  writes are read off these, as the live session's are read off its transcript. */
const appends: { readonly uuid: string; readonly text: string }[] = []
const submits: { readonly text: string; readonly asUser: boolean }[] = []
let dropNextPrompt: string | undefined
let holdNextPrompt: PromiseWithResolvers<void> | undefined
let draft: PromptBox = { text: "", cursor: 0 }
let stoppedCommand = false
let holdNextAppend: PromiseWithResolvers<void> | undefined
/** This plugin's `$.store`, which is a JSON file on the live binary and a map here: values
 *  round-trip as `JSON.parse(JSON.stringify(value))` and `keys()` is insertion order, both
 *  measured on 2.1.310 (`/legion/scratch/tmp/infra-1026-store`). */
const store = new Map<string, string>()

let session: Session | undefined
let scratch: string | undefined
/** True once the tests are over: the mod's waits end at once from then on, so its poll loop spends
 *  its reconnect backoff instantly on the socket this file has unlinked instead of sleeping 31 s
 *  into the next test file. */
let over = false

/** One request over the socket, as the host's own `$.http.fetch({ socketPath })` makes it. */
function fetchOverSocket(
  url: string,
  init: HttpInit = {},
  signal?: AbortSignal,
): Promise<HttpResponse> {
  const { promise, resolve, reject } = Promise.withResolvers<HttpResponse>()
  const target = new URL(url)
  const sent = httpRequest(
    {
      socketPath: init.socketPath,
      path: target.pathname,
      method: init.method ?? "GET",
      headers: { host: target.host, ...(init.headers ?? {}) },
      signal,
    },
    (response) => {
      let text = ""
      response.setEncoding("utf8")
      response.on("data", (chunk: string) => {
        text += chunk
      })
      response.on("end", () => {
        const status = response.statusCode ?? 0
        const headers: Record<string, string> = {}
        for (const [name, value] of Object.entries(response.headers)) {
          if (typeof value === "string") headers[name] = value
        }
        resolve({ status, ok: status >= 200 && status < 300, headers, text })
      })
    },
  )
  sent.on("error", reject)
  sent.end(init.body)
  return promise
}

const requested: { readonly method: string; readonly instance: string | undefined }[] = []

/** Native HTTP cancellation follows the calling hook's async context, not the closure that
 *  saved its host call. A session.start worker has no turn signal, even when a turn wakes it. */
const nativeCancellation = new AsyncLocalStorage<AbortSignal>()

interface TransportBoundary {
  readonly eventUuid: string
  readonly poll: PromiseWithResolvers<void>
  readonly releasePoll: PromiseWithResolvers<void>
  readonly event: PromiseWithResolvers<void>
  readonly releaseEvent: PromiseWithResolvers<void>
  readonly eventSettled: PromiseWithResolvers<boolean>
  readonly eventFailure: AbortSignal | undefined
  readonly requestIds: string[]
  readonly resultIds: string[]
  pollHeld: boolean
  pollReleased: boolean
  pollsWhileHeld: number
  eventHeld: boolean
}

let transportBoundary: TransportBoundary | undefined
/** Records the id of one named call, and can hold that call's result before the real ModLink
 *  receives it. */
let heldCallResult:
  | {
      readonly call: "composer.finish" | "composer.run" | "command.run" | "session.withdraw-cancel"
      id?: string
      readonly reached: PromiseWithResolvers<void>
      readonly release: PromiseWithResolvers<void>
    }
  | undefined

/** Keep the real socket response intact while the mod cannot consume its poll yet.
 *  The event gate lets cancellation happen before that socket call completes. */
async function fetchFromContext(url: string, init?: HttpInit): Promise<HttpResponse> {
  let boundary = transportBoundary
  const route = new URL(url).pathname
  let signal = nativeCancellation.getStore()
  let heldEvent = false
  const heldResult = heldCallResult
  if (route === MOD_ROUTE_RESULTS && heldResult !== undefined) {
    const body = JSON.parse(init?.body ?? "{}") as ModResultsBody
    if (body.results.some(({ id }) => id === heldResult.id)) {
      heldResult.reached.resolve()
      await heldResult.release.promise
    }
  }
  if (boundary !== undefined) {
    if (route === MOD_ROUTE_REQUESTS && boundary.pollHeld && !boundary.pollReleased) {
      boundary.pollsWhileHeld += 1
    }
    if (route === MOD_ROUTE_RESULTS) {
      const body = JSON.parse(init?.body ?? "{}") as ModResultsBody
      boundary.resultIds.push(...body.results.map((result) => result.id))
    }
    if (route === MOD_ROUTE_EVENTS && !boundary.eventHeld) {
      const body = JSON.parse(init?.body ?? "{}") as ModEventsBody
      const eventUuid = boundary.eventUuid
      if (body.events.some((event) => event.kind === "append" && event.uuid === eventUuid)) {
        boundary.eventHeld = true
        heldEvent = true
        signal = boundary.eventFailure ?? signal
        boundary.event.resolve()
        await boundary.releaseEvent.promise
      }
    }
  }
  let succeeded = false
  try {
    const response = await fetchOverSocket(url, init, signal)
    // The poll may already be on the socket when the test arms the boundary.
    if (route === MOD_ROUTE_REQUESTS) boundary = transportBoundary
    const heldResult = heldCallResult
    if (route === MOD_ROUTE_REQUESTS && heldResult !== undefined) {
      const body = JSON.parse(response.text) as ModRequestsBody
      const request = body.requests.find(
        (request) =>
          request.call === heldResult.call &&
          (request.call !== "composer.finish" || request.args.sent),
      )
      if (request !== undefined) heldResult.id = request.id
    }
    if (boundary !== undefined && route === MOD_ROUTE_REQUESTS) {
      const body = JSON.parse(response.text) as ModRequestsBody
      boundary.requestIds.push(...body.requests.map((request) => request.id))
      if (!boundary.pollHeld && body.requests.length > 0) {
        boundary.pollHeld = true
        boundary.poll.resolve()
        await boundary.releasePoll.promise
      }
    }
    succeeded = response.ok
    return response
  } finally {
    if (heldEvent) boundary?.eventSettled.resolve(succeeded)
  }
}

function engineOn(directory: string): EngineInterface {
  const unused = (call: string): Promise<never> =>
    Promise.reject(new Error(`$.${call} is no call of this test`))
  return {
    session: {
      id: async () => SESSION_ID,
      version: async () => ({ version: MOD_MIN_CLAUDE_VERSION }),
      model: async () => MODEL_WITH_EFFORT,
      // What Claude Code answers a plugin's own append with, measured in the issue's spike on
      // 2.1.310: the row as stored, which the engine marks `isMeta` and gives the user role,
      // and its id (`/legion/scratch/tmp/infra-1026-spike/logs/mod3-q1q3q5.jsonl:36`). No
      // `session.append` hook runs for it: Claude Code does not re-enter a mod's own, which is
      // why the mod reports the row itself.
      append: async (args) => {
        const heldAppend = holdNextAppend
        holdNextAppend = undefined
        if (heldAppend !== undefined) await heldAppend.promise
        const uuid = appendedRow(appends.length + 1)
        appends.push({ text: rowText(args.message.content), uuid })
        return { message: { ...args.message, isMeta: true, role: "user" } as const, uuid }
      },
    },
    prompt: {
      read: async () => draft,
      fill: async (box) => {
        draft = box
        return { ...box, isFilled: true }
      },
      submit: async (args) => {
        const held = holdNextPrompt
        holdNextPrompt = undefined
        if (held !== undefined) await held.promise
        const drop = dropNextPrompt
        dropNextPrompt = undefined
        if (drop !== undefined) return { drop }
        if (args.text.startsWith("/"))
          throw new Error("a text beginning with / would run a command (host check)")
        submits.push({ asUser: args.asUser === true, text: args.text })
        // Claude Code writes the prompt's row, and runs this mod's `session.append` hook for
        // it, before the call resolves: the row landed 15 ms to 26 ms ahead of the answer in
        // all six submits recorded on 2.1.310
        // (`/legion/scratch/tmp/infra-1026-spike/logs/mod3-q1q3q5.jsonl:236-239`,
        // `logs/mod3-q2-310.jsonl:51-52,86-87`, `logs/mod2.jsonl:144-145`).
        await promptRowWritten(args.text, args.asUser === true)
        return { text: args.text }
      },
    },
    command: {
      list: () => unused("command.list"),
      run: () =>
        stoppedCommand
          ? Promise.reject(
              new Error(`HooksError: ${MOD_PLUGIN_NAME}: $.command.run: ${HOST_STOPPED}`),
            )
          : unused("command.run"),
    },
    config: { list: () => unused("config.list"), set: () => unused("config.set") },
    model: { fork: () => unused("model.fork") },
    http: {
      fetch: (url, init) => {
        requested.push({
          method: init?.method ?? "GET",
          instance: init?.headers?.[MOD_INSTANCE_HEADER],
        })
        return fetchFromContext(url, init)
      },
    },
    env: { get: async (name) => (name === "XDG_RUNTIME_DIR" ? directory : undefined) },
    clock: {
      sleep: async (ms) => {
        if (!over) await Bun.sleep(ms)
      },
    },
    // This plugin's own store, which 2.1.310 keeps as a JSON file: a value round-trips as
    // `JSON.parse(JSON.stringify(value))` and `keys()` answers in insertion order (the issue's
    // store spike, `/legion/scratch/tmp/infra-1026-store/README.md`).
    store: {
      get: async (key) => {
        const held = store.get(key)
        return held === undefined ? undefined : JSON.parse(held)
      },
      set: async (key, value) => {
        store.set(key, JSON.stringify(value))
      },
      delete: async (key) => {
        store.delete(key)
      },
      keys: async () => [...store.keys()],
    },
  }
}

function rowText(content: readonly { readonly type: string; readonly [key: string]: unknown }[]) {
  return content.map((block) => (typeof block["text"] === "string" ? block["text"] : "")).join("\n")
}

let promptRows = 0

/** The row Claude Code writes for a prompt a plugin submitted, run through this mod's own
 *  `session.append` hook as the engine runs it: by the `prompt` door, under the plugin's
 *  origin, with Claude Code's own framing in front of a submit that named no `asUser`
 *  (measured on 2.1.310, `logs/mod3-q7-int.jsonl:52-53`). */
async function promptRowWritten(text: string, asUser: boolean): Promise<string> {
  promptRows += 1
  const uuid = `prompt-row-${promptRows}`
  const written = asUser ? text : `The claude-envoy plugin sent a message:\n${text}`
  const { appended, engine } = started()
  await appended(
    engine,
    {
      door: "prompt",
      message: { content: [{ text: written, type: "text" }], role: "user", type: "user" },
      origin: { kind: "plugin", name: "claude-envoy" },
      uuid,
    },
    async (e) => ({ message: e.message, uuid: e.uuid }),
  )
  return uuid
}

function started(): Session {
  if (session === undefined) throw new Error("the session did not start")
  return session
}

function beneath(
  seen: TurnStepInput[],
): (e: TurnStepInput) => HookStream<TurnStepChunk, TurnStepResult> {
  return (e: TurnStepInput): HookStream<TurnStepChunk, TurnStepResult> => {
    seen.push(e)
    const result: TurnStepResult = { turnId: e.turnId, index: e.index, stopReason: "end_turn" }
    const stream = (async function* (): AsyncGenerator<TurnStepChunk, TurnStepResult> {
      yield { kind: "text", index: 0, text: "ready" }
      return result
    })()
    return Object.assign(stream, { result: Promise.resolve(result) })
  }
}

/** Run one step through the hook as Claude Code runs it - the stream read to its end - and answer
 *  with the request that reached the engine beneath. */
async function runStep(input: TurnStepInput): Promise<TurnStepInput> {
  const seen: TurnStepInput[] = []
  const { engine, step } = started()
  const chunks: TurnStepChunk[] = []
  for await (const chunk of step(engine, input, beneath(seen))) chunks.push(chunk)
  expect(chunks).toHaveLength(1)
  const requested = seen[0]
  if (requested === undefined) throw new Error("the hook made no request")
  return requested
}

async function finishedStep(): Promise<Extract<ModEvent, { kind: "step" }>> {
  const { server } = started()
  for (;;) {
    const next = await server.events.next()
    if (next.done === true) throw new Error("the link ended before the step was whole")
    if (next.value.kind === "step" && next.value.done) return next.value
  }
}

async function rowReported(uuid: string): Promise<Extract<ModEvent, { kind: "append" }>> {
  const { server } = started()
  for (;;) {
    const next = await server.events.next()
    if (next.done === true) throw new Error("the link ended before the row arrived")
    if (next.value.kind === "append" && next.value.uuid === uuid) return next.value
  }
}

/** Every event the server read up to and including the one `holds` names, oldest first: what
 *  the live view would have been handed over that stretch of the session. The mod posts its
 *  events in one queue, oldest first, so an event the mod sent before that one is in here. */
async function eventsThrough(holds: (event: ModEvent) => boolean): Promise<ModEvent[]> {
  const { server } = started()
  const seen: ModEvent[] = []
  for (;;) {
    const next = await server.events.next()
    if (next.done === true) throw new Error("the link ended before the event arrived")
    seen.push(next.value)
    if (holds(next.value)) return seen
  }
}

/** Poll until `holds`, which is how this file waits on work the mod does off a hook: the
 *  prompt at unread rows goes out after `turn.complete` has returned. */
async function until(what: string, holds: () => boolean): Promise<void> {
  for (let attempt = 0; attempt < 400; attempt += 1) {
    if (holds()) return
    await Bun.sleep(5)
  }
  throw new Error(`timed out waiting for ${what}`)
}

/** `prompt` with the mark it carries put aside, so a prompt the mod submitted and the prompt
 *  it should be compare equal: the mark is minted fresh for every prompt and checked absent
 *  from the messages it quotes (`unreadRowPrompt`), so this leaves every other character of
 *  the two to be compared exactly. A text naming no mark is no prompt of this plugin's. */
function promptLike(prompt: string | undefined): string {
  const text = prompt ?? ""
  const fence = /the mark \[([0-9a-z]+)\]/.exec(text)?.[1]
  if (fence === undefined) throw new Error("the prompt names no mark")
  return text.replaceAll(fence, "<mark>")
}

function message(
  text: string,
  eventId?: string,
  kind: "card" | "person" = "card",
): Promise<ModCallResults["session.message"]> {
  const { server } = started()
  return server.request("session.message", {
    content: [{ text, type: "text" }],
    message: kind === "card" ? { kind, text } : { kind, messageId: MESSAGE, text },
    ...(eventId === undefined ? {} : { eventId }),
  })
}

/** A turn, started and ended with the steps `requests` names, as Claude Code drives the hooks. */
async function turn(turnId: string, requests: number, inside?: () => Promise<void>): Promise<void> {
  const { engine, turnStart, turnComplete } = started()
  await turnStart(engine, { text: "go", turnId }, async (e) => ({ turnId: e.turnId }))
  for (let index = 0; index < requests; index += 1) {
    await runStep({ turnId, index, model: MODEL_WITH_EFFORT, messageCount: 2 })
  }
  await inside?.()
  await turnComplete(
    engine,
    { answer: "done", durationMs: 1, isAborted: false, reason: "answer", turnId },
    async (e) => ({ text: e.answer }),
  )
}

beforeAll(async () => {
  const directory = await mkdtemp(join(SOCKET_ROOT, "mod-"))
  scratch = directory
  const server = await startModLink({
    sessionId: SESSION_ID,
    env: { XDG_RUNTIME_DIR: directory },
  })
  const hooks = new Map<string, unknown>()
  const collect: On = (pattern: string, ...rest: unknown[]) => {
    hooks.set(pattern, rest[rest.length - 1])
    return { catch: () => undefined }
  }
  register(collect)
  const engine = engineOn(directory)
  // Captured before `session.start` runs: the engine's own `$.prompt.submit` runs the
  // `session.append` hook for the prompt's row, as Claude Code does.
  session = {
    appended: hooks.get("session.append") as SessionAppendHook,
    engine,
    promptSubmit: hooks.get("prompt.submit") as Session["promptSubmit"],
    commandRun: hooks.get("command.run") as Session["commandRun"],
    server,
    step: hooks.get("turn.step") as StepHook,
    turnComplete: hooks.get("turn.complete") as TurnCompleteHook,
    turnStart: hooks.get("turn.start") as TurnStartHook,
  }
  const start = hooks.get("session.start") as SessionStartHook
  await start(engine, { cwd: directory, isInteractive: true }, async (e) => ({ cwd: e.cwd }))
  // The mod probes the socket off the hook, so the link is up a moment after `session.start`
  // returns; the server says when, rather than this file guessing a delay.
  while (!server.connected()) await Bun.sleep(5)
})

afterAll(async () => {
  over = true
  await session?.server.close()
  session = undefined
  if (scratch !== undefined) await rm(scratch, { recursive: true, force: true })
})

// One server serves one mod: it keeps the first instance that names itself in a post and refuses
// every other, so two Claude Code processes booted on one session id do not share a live view or
// a person's Send (INFRA-1026 review).
test("every post the mod makes names the one instance this process's mod is", () => {
  const posts = requested.filter(({ method }) => method === "POST")
  expect(posts.length).toBeGreaterThan(0)
  const instances = new Set(posts.map(({ instance }) => instance))
  expect(instances.size).toBe(1)
  expect([...instances][0]).toMatch(/^[0-9a-z]+-[0-9a-z]+$/)
  // The liveness probe claims nothing: it is how a mod finds a server, not how it holds one.
  const probes = requested.filter(({ method }) => method === "GET")
  expect(probes.length).toBeGreaterThan(0)
  expect(probes.every(({ instance }) => instance === undefined)).toBe(true)
})

// Measured live on 2.1.310: after a pick of `low` the requests of `claude-haiku-4-5` carried
// `thinking=None`, the model taking no effort whatever the mod set, while the mod went on
// reporting `low` on every step and the live view's header read `low` for a session thinking at no
// level at all. The step reports the request that ran, so the pick is left off a request Claude
// Code names no effort for, and off its step (INFRA-1026).
test("a step of a model with no effort of its own runs and reports none, pick or no pick", async () => {
  const { server } = started()
  expect(await server.request("set-effort", { effort: "low" })).toEqual({ effort: "low" })

  const requested = await runStep({
    turnId: "turn-1",
    index: 0,
    model: MODEL_WITHOUT_EFFORT,
    messageCount: 2,
  })

  // The step is read off the link before anything is asserted: a test that left its own
  // snapshots unread would hand them to the next one, whose failure would then name this step.
  const sent = await finishedStep()
  expect(requested.effort).toBeUndefined()
  expect(sent.model).toBe(MODEL_WITHOUT_EFFORT)
  expect(sent.effort).toBeUndefined()
})

test("a step of a model with an effort of its own runs and reports the picked one", async () => {
  const { server } = started()
  expect(await server.request("set-effort", { effort: "low" })).toEqual({ effort: "low" })

  const requested = await runStep({
    turnId: "turn-2",
    index: 0,
    model: MODEL_WITH_EFFORT,
    effort: "max",
    messageCount: 4,
  })

  const sent = await finishedStep()
  expect(requested.effort).toBe("low")
  expect(sent.model).toBe(MODEL_WITH_EFFORT)
  expect(sent.effort).toBe("low")
})

// Claude Code does not re-enter a mod's own `session.append` hook for a row that mod appended:
// measured in the issue's spike, where two `$.session.append` calls resolved with their rows
// and neither uuid ever reached a hook
// (`/legion/scratch/tmp/infra-1026-spike/logs/mod3-q1q3q5.jsonl:36,64`). So the row would reach
// the live view's mapper nowhere at all, and a card delivered during a turn was drawn nowhere
// (INFRA-1026, handoff v6). The mod reports it itself, out of what the call answered, stamped
// with what it wrote the row for.
test("a message handed to a running turn is a row, reported as the row this plugin wrote", async () => {
  const card = "Dispatch message from alice: the migration is approved."
  const { engine, turnStart, turnComplete } = started()
  await turnStart(engine, { text: "go", turnId: "turn-row" }, async (e) => ({ turnId: e.turnId }))
  await runStep({ turnId: "turn-row", index: 0, model: MODEL_WITH_EFFORT, messageCount: 2 })

  const written = await message(card)
  expect(written).toEqual({ as: "row", uuid: appendedRow(1) })

  const row = await rowReported(appendedRow(1))
  // The door and the origin the engine gives a plugin's own append, and the stamp the server
  // claims the row by: `message` says this row is the one message became, which is the one
  // `isMeta` row the live view draws (`../src/mod-session.ts`, `appendedRow`). Another
  // installed mod's append reaches this hook under that mod's own name and carries no stamp.
  expect(row.door).toBe("note")
  expect(row.origin).toEqual({ kind: "plugin", name: "claude-envoy" })
  expect(row.wrote).toBe("message")
  expect(row.message).toEqual({
    content: [{ text: card, type: "text" }],
    isMeta: true,
    role: "user",
    type: "user",
  })

  // A request went out before the row and none after it, so the turn's end points the model at
  // it with the one prompt that quotes it in full, and the row that prompt writes is stamped
  // `pointer`: the live view draws nothing of it, since it quotes a row already drawn.
  await turnComplete(
    engine,
    { answer: "done", durationMs: 1, isAborted: false, reason: "answer", turnId: "turn-row" },
    async (e) => ({ text: e.answer }),
  )
  await until("the prompt at the unread row", () => submits.length === 1)
  expect(submits[0]?.asUser).toBe(false)
  expect(promptLike(submits[0]?.text)).toBe(
    promptLike(unreadRowPrompt([{ kind: "card", text: card }])),
  )
  expect((await rowReported("prompt-row-1")).wrote).toBe("pointer")
  // The prompt started its turn, which reads it: the mod stops holding rows for it.
  await turn("turn-after-pointer", 1)
})

// The server is at-least-once: a frame it leaves unanswered is sent again, and the copy reaches
// the mod as the same Envoy event id. The write is idempotent by that id, so the engine sees one
// message however many copies arrive (INFRA-1026 review, round eleven). Two copies at once are
// the case the store cannot answer on its own: two `get`s of an unset key both answered
// undefined, 0 ms and 2 s apart, in one session and across two
// (`/legion/scratch/tmp/infra-1026-store/README.md`), so the mod chains them per id.
test("the same event id handed over twice is written once, at once or later", async () => {
  const card = "an architect's answer, sent twice"
  const before = appends.length
  await turn("turn-once", 1, async () => {
    const [first, second] = await Promise.all([
      message(card, "evt-once"),
      message(card, "evt-once"),
    ])
    expect(second).toEqual(first)
    expect(await message(card, "evt-once")).toEqual(first)
    expect(appends.length).toBe(before + 1)
  })
  // One row, so one message went unread, and the turn's end points at it once.
  await until("the prompt at the unread row", () => submits.length === 2)
  await turn("turn-after-once", 1)
})

// Repro `R-B` (INFRA-1026 review, round eleven): the server read "which request has gone out"
// off a `step-request` event and "the row exists" off the append's answer, and the two cross on
// the wire, so a row stored after the turn's last request looked read by it and was never
// quoted. In the mod the two are one order: the request is counted at the top of the
// `turn.step` hook and the row is watched when the append resolves, so the row is unread.
test("a row stored after the turn's last request is quoted, though its step answered first", async () => {
  const card = "the migration guard is ready for review"
  const sent = submits.length
  await turn("turn-unread", 2, async () => {
    expect((await message(card)).as).toBe("row")
  })
  await until("the prompt at the unread row", () => submits.length === sent + 1)
  expect(promptLike(submits[sent]?.text)).toBe(
    promptLike(unreadRowPrompt([{ kind: "card", text: card }])),
  )
  await turn("turn-after-unread", 1)
})

// Repro `R-C` (INFRA-1026 review, round three):
// a row stored behind a submit that the session then drops waited for a turn that never starts,
// so nothing ever pointed the model at it. The mod gives the prompt it handed over
// `TURN_START_MS` to start its turn, and points at the rows behind a prompt that started none.
test("a row stored behind a prompt the session dropped is pointed at", async () => {
  const sent = submits.length
  const held = Promise.withResolvers<void>()
  holdNextPrompt = held
  const prompting = message("the first card, which the session will refuse")
  await until("the submit to be in flight", () => holdNextPrompt === undefined)
  const behind = "the second card, stored behind the first"
  expect((await message(behind)).as).toBe("row")

  dropNextPrompt = "a UserPromptSubmit hook blocked it"
  held.resolve()
  expect(await prompting).toEqual({ as: "prompt", deny: "a UserPromptSubmit hook blocked it" })

  await until("the prompt at the row the dropped prompt left", () => submits.length === sent + 1)
  expect(promptLike(submits[sent]?.text)).toBe(
    promptLike(unreadRowPrompt([{ kind: "card", text: behind }])),
  )
  await turn("turn-after-dropped", 1)
})

// The same row one tick later (INFRA-1026 review, round five): the prompt it was stored behind
// is dropped while its own store is still in flight. The drop's `stopPrompting` finds nothing,
// because the row is not watched yet, so the end of that store is the last moment anything can
// catch it. Read off the turn as it stood before the store — `undefined`, since it was a prompt
// and not a turn that was running — that moment said there was nothing to catch, and the row sat
// in the watch with its Envoy frame already answered, waiting for a turn nobody would start.
test("a row stored behind a prompt dropped while that row was being stored is pointed at", async () => {
  const sent = submits.length
  const held = Promise.withResolvers<void>()
  holdNextPrompt = held
  const prompting = message("the first card, which the session will refuse", "evt-strand-1")
  await until("the submit to be in flight", () => holdNextPrompt === undefined)

  const heldRow = Promise.withResolvers<void>()
  holdNextAppend = heldRow
  const behind = "the second card, stored while the first was being dropped"
  const storing = message(behind, "evt-strand-2")
  await until("the store of that row to be in flight", () => holdNextAppend === undefined)

  dropNextPrompt = "a UserPromptSubmit hook blocked it"
  held.resolve()
  expect(await prompting).toEqual({ as: "prompt", deny: "a UserPromptSubmit hook blocked it" })
  heldRow.resolve()
  expect((await storing).as).toBe("row")

  await until("the prompt at the row the dropped prompt left", () => submits.length === sent + 1)
  expect(promptLike(submits[sent]?.text)).toBe(
    promptLike(unreadRowPrompt([{ kind: "card", text: behind }])),
  )
  await turn("turn-after-strand", 1)
})

// An idle session takes the message as the prompt of a new turn and nothing else: an appended
// row starts nothing, so a card only appended would wait for the person to type, and a card
// appended *and* quoted reached the model twice (INFRA-1026, handoff v6). The row Claude Code
// writes for that prompt is the prompt's own: the mod stamps it for the live view and answers
// the write with no row at all (`../hooks/mod-protocol.ts`, `ModCallResults["session.message"]`).
test("an idle session takes the message as its prompt, answered as a prompt and no row", async () => {
  const sent = submits.length
  const stored = appends.length
  const card = "a teammate's message, to an idle session"

  expect(await message(card)).toEqual({ as: "prompt" })
  expect(appends.length).toBe(stored)
  // The prompt's own row is claimed and stamped all the same: that stamp is what the live view
  // reads such a row by (`ModEvent`'s `wrote`).
  expect((await rowReported(`prompt-row-${promptRows}`)).wrote).toBe("message")
  // Without `asUser`: nobody at this session typed a card. A person's own words go with it.
  expect(submits[sent]).toEqual({ asUser: false, text: card })
  await turn("turn-after-card", 1)

  expect((await message("ship it", undefined, "person")).as).toBe("prompt")
  expect(submits[sent + 1]).toEqual({ asUser: true, text: "ship it" })
  await turn("turn-after-person", 1)
})

// A subagent runs a loop of its own, and Claude Code says so with one key: measured live on
// 2.1.310 (`/legion/scratch/tmp/infra-1026-turn`), a subagent's `turn.start`, `turn.step`,
// `turn.complete` and `session.append` carry `agentId` — `a` and 16 hex digits — while the main
// loop's carry no such key at all, in the same run and the same log, and a foreground
// subagent's whole turn opens and closes inside the main turn, between two of its steps.
// Counted as the main turn's, that turn's `turn.complete` cleared the turn a message joins, so
// the next message went in as a prompt that waits for the whole running turn, and the
// subagent's steps and rows reached the live view as the main conversation's, which the spec
// puts out of scope ("their work shows as the parent's tool call").
test("a subagent's turn inside the main turn is none of the main turn's", async () => {
  const { appended, engine, turnStart, turnComplete } = started()
  const sent = submits.length
  const agentId = "a97c898d2a50d5679"
  const card = "the reviewer answered while a subagent was running"
  await turnStart(engine, { text: "go", turnId: "turn-main" }, async (e) => ({ turnId: e.turnId }))
  await runStep({ turnId: "turn-main", index: 0, model: MODEL_WITH_EFFORT, messageCount: 2 })

  await turnStart(engine, { agentId, text: "search the tree", turnId: "turn-sub" }, async (e) => ({
    turnId: e.turnId,
  }))
  await runStep({
    agentId,
    turnId: "turn-sub",
    index: 0,
    model: MODEL_WITH_EFFORT,
    messageCount: 2,
  })
  await appended(
    engine,
    {
      agentId,
      door: "response",
      message: {
        content: [{ text: "the subagent's own answer", type: "text" }],
        role: "assistant",
        type: "assistant",
      },
      origin: { kind: "model", model: MODEL_WITH_EFFORT },
      uuid: "row-subagent",
    },
    async (e) => ({ message: e.message, uuid: e.uuid }),
  )
  await turnComplete(
    engine,
    {
      agentId,
      answer: "found it",
      durationMs: 1,
      isAborted: false,
      reason: "answer",
      turnId: "turn-sub",
    },
    async (e) => ({ text: e.answer }),
  )

  // The main turn is still the turn: the message is a row of it, read at its next request,
  // rather than a prompt waiting behind everything the main turn has left to do.
  expect((await message(card)).as).toBe("row")

  await turnComplete(
    engine,
    { answer: "done", durationMs: 1, isAborted: false, reason: "answer", turnId: "turn-main" },
    async (e) => ({ text: e.answer }),
  )
  await until("the prompt at the unread row", () => submits.length === sent + 1)
  expect(promptLike(submits[sent]?.text)).toBe(
    promptLike(unreadRowPrompt([{ kind: "card", text: card }])),
  )

  const stream = await eventsThrough(
    (event) => event.kind === "turn-complete" && event.turnId === "turn-main",
  )
  expect(
    stream.filter(
      (event) =>
        ("turnId" in event && event.turnId === "turn-sub") ||
        (event.kind === "append" && event.uuid === "row-subagent"),
    ),
  ).toEqual([])
  await turn("turn-after-subagent", 1)
})

// Measured in the same run: a background subagent's `turn.step` arrives while the main turn is
// running, with `agentId`, and its turn can still be open after the main turn completed. Its
// request is none of this session's, so it raises no count here — counted, a row stored after
// the main turn's last request looked read by it and was never quoted, which is repro `R-B`
// again. The mod never saw this turn start: when the plugin itself spawns a subagent, that
// loop's `turn.start` and `turn.step` never reach the spawning plugin, so the rule is the key
// the event carries and not a turn this mod watched begin.
test("a background subagent's step is none of the main turn's requests", async () => {
  const { engine, turnStart, turnComplete } = started()
  const sent = submits.length
  const card = "an issue event, stored after the main turn's last request"
  await turnStart(engine, { text: "go", turnId: "turn-bg" }, async (e) => ({ turnId: e.turnId }))
  await runStep({ turnId: "turn-bg", index: 0, model: MODEL_WITH_EFFORT, messageCount: 2 })

  expect((await message(card)).as).toBe("row")
  await runStep({
    agentId: "a0f31c7b5d2e4a908",
    turnId: "turn-bg-sub",
    index: 4,
    model: MODEL_WITH_EFFORT,
    messageCount: 9,
  })

  await turnComplete(
    engine,
    { answer: "done", durationMs: 1, isAborted: false, reason: "answer", turnId: "turn-bg" },
    async (e) => ({ text: e.answer }),
  )
  await until("the prompt at the unread row", () => submits.length === sent + 1)
  expect(promptLike(submits[sent]?.text)).toBe(
    promptLike(unreadRowPrompt([{ kind: "card", text: card }])),
  )
  await turn("turn-after-background", 1)
})

// The pick is the session's, so it rides on every request of the session, a subagent's loop
// included (requirement R8, `docs/site/src/content/docs/dispatch/agents.md`). Measured on
// 2.1.310, a subagent's `turn.step` carries the session's own effort, so a hook that passed one
// straight through left the main loop at the picked level while every Task subagent ran at the
// level Claude Code had saved, under a header reading the pick (INFRA-1026 review, round five).
// What a subagent's step is still none of is this session's bookkeeping: the count the unread
// rule reads, and the live view.
test("a subagent's step takes the session's pick and is still none of this session's requests", async () => {
  const { engine, server, turnStart, turnComplete } = started()
  expect(await server.request("set-effort", { effort: "low" })).toEqual({ effort: "low" })
  const sent = submits.length
  const card = "a card stored after the main turn's last request"
  await turnStart(engine, { text: "go", turnId: "turn-pick" }, async (e) => ({ turnId: e.turnId }))
  await runStep({
    turnId: "turn-pick",
    index: 0,
    model: MODEL_WITH_EFFORT,
    effort: "max",
    messageCount: 2,
  })
  expect((await message(card)).as).toBe("row")

  // The subagent's own step, with the effort Claude Code saved for this session on it: the
  // request that goes out carries the pick instead, as the main loop's does.
  const requested = await runStep({
    agentId: "a0f31c7b5d2e4a908",
    turnId: "turn-pick-sub",
    index: 0,
    model: MODEL_WITH_EFFORT,
    effort: "medium",
    messageCount: 9,
  })
  expect(requested.effort).toBe("low")

  await turnComplete(
    engine,
    { answer: "done", durationMs: 1, isAborted: false, reason: "answer", turnId: "turn-pick" },
    async (e) => ({ text: e.answer }),
  )
  await until("the prompt at the unread row", () => submits.length === sent + 1)
  expect(promptLike(submits[sent]?.text)).toBe(
    promptLike(unreadRowPrompt([{ kind: "card", text: card }])),
  )

  // And the live view was told nothing of that step: the spec puts a subagent's work inside the
  // parent's tool call.
  const stream = await eventsThrough(
    (event) => event.kind === "turn-complete" && event.turnId === "turn-pick",
  )
  expect(stream.filter((event) => "turnId" in event && event.turnId === "turn-pick-sub")).toEqual(
    [],
  )
  await turn("turn-after-pick", 1)
})

// A person's message whose answer was late is sent again by Envoy and arrives as a card, the
// accept having spent its Dispatch attempt (`../src/user-turn-router.ts`). The two carry the
// one Envoy event id, so they are one write and the resend is answered with the row the
// person's own words became.
test("a person's message and the card its resend becomes are one write", async () => {
  const words = "ship it, and tell me when it is out"
  const stored = appends.length
  const sent = submits.length
  await turn("turn-resend", 1, async () => {
    const written = await message(words, "evt-person", "person")
    expect(written.as).toBe("row")
    expect(await message(words, "evt-person")).toEqual(written)
    expect(appends.length).toBe(stored + 1)
  })
  await until("the prompt at the unread row", () => submits.length === sent + 1)
  expect(promptLike(submits[sent]?.text)).toBe(
    promptLike(unreadRowPrompt([{ kind: "person", messageId: MESSAGE, text: words }])),
  )
  await turn("turn-after-resend", 1)
})

// A prompt the engine took is the write itself, and it names no row of this mod's: the answer
// carries no uuid, and no `deny`, because the session has the prompt. The Envoy event is
// recorded under it all the same, which is what keeps the resend of that event from writing
// the message a second time — unrecorded, it was written twice, and for a person's own
// message Dispatch told them their session had dropped a prompt it took (INFRA-1026 review).
test("a prompt the session took is recorded, so the resend of its event writes nothing", async () => {
  const words = "the staging box is yours for the afternoon"
  const sent = submits.length
  const stored = appends.length

  // No uuid, because there is no row to name — and no `deny`, because the session has it.
  expect(await message(words, "evt-taken", "person")).toEqual({ as: "prompt" })
  expect(submits[sent]).toEqual({ asUser: true, text: words })

  expect(await message(words, "evt-taken")).toEqual({ as: "prompt" })
  expect(submits.length).toBe(sent + 1)
  expect(appends.length).toBe(stored)
  await turn("turn-after-taken", 1)
})

// A submit resolves when the engine takes the prompt, and one that waits behind a turn already
// running took 8.5 s, 11.2 s and 12.4 s on 2.1.310
// (`/legion/scratch/tmp/infra-1026-spike/logs/mod2.jsonl:136-147`) while the row still landed
// 15 ms to 26 ms before that answer. So the watch for the row is bounded from the answer and
// not from the call: bounded from the call, a prompt the engine held longer than
// `PROMPT_ROW_MS` had its row arrive unclaimed, the pointer prompt's row went unstamped, and
// the live view drew every message that prompt quotes a second time (INFRA-1026 review, round
// six).
test("a pointer prompt the engine holds past the row window still has its row stamped pointer", async () => {
  const card = "the deploy window moved to Thursday"
  const sent = submits.length
  const { engine, turnStart, turnComplete } = started()
  await turnStart(engine, { text: "go", turnId: "turn-slow" }, async (e) => ({ turnId: e.turnId }))
  await runStep({ turnId: "turn-slow", index: 0, model: MODEL_WITH_EFFORT, messageCount: 2 })
  expect((await message(card)).as).toBe("row")

  // The turn's end points the model at that unread row, and the engine holds the prompt it
  // submits for 2.5 s — past `PROMPT_ROW_MS` (2 s) — before taking it and writing its row.
  // The wait is real because the window is: the mod spends it on the host's own clock
  // (`$.clock.sleep`, which this file answers with `Bun.sleep`), and there is no handle on
  // that wait to advance, so crossing the window means crossing it in real time.
  const held = Promise.withResolvers<void>()
  holdNextPrompt = held
  await turnComplete(
    engine,
    { answer: "done", durationMs: 1, isAborted: false, reason: "answer", turnId: "turn-slow" },
    async (e) => ({ text: e.answer }),
  )
  await until("the pointer submit to be in flight", () => holdNextPrompt === undefined)
  await Bun.sleep(2_500)
  held.resolve()
  await until("the pointer submitted", () => submits.length === sent + 1)

  expect((await rowReported(`prompt-row-${promptRows}`)).wrote).toBe("pointer")
  await turn("turn-after-slow-pointer", 1)
}, 20_000)

test("session.state answers the interactive flag, current main-loop turn and unreleased row ids", async () => {
  const { server } = started()
  expect(await server.request("session.state", undefined)).toEqual({
    interactive: true,
    idle: true,
    unread: [],
  })
  await turn("state-turn", 0, async () => {
    expect(await server.request("session.state", undefined)).toMatchObject({
      interactive: true,
      idle: false,
      turnId: "state-turn",
      unread: [],
    })
    expect((await message("not yet read", undefined, "person")).as).toBe("row")
    expect((await server.request("session.state", undefined)).unread).toEqual([MESSAGE])
    await runStep({ turnId: "state-turn", index: 0, model: MODEL_WITH_EFFORT, messageCount: 2 })
    expect((await server.request("session.state", undefined)).unread).toEqual([])
  })
})

async function armWithdrawal(turnId: string, token = turnId, waiting: readonly string[] = []) {
  return await started().server.request("session.withdraw", {
    turnId,
    token,
    waiting,
    deadline: Date.now() + 3_000,
  })
}

test("an aborted turn appends one note within turn.complete and retains the unread card until the person's next request", async () => {
  const { engine, server, turnStart, turnComplete } = started()
  const old = "withdraw-the-person"
  await turnStart(engine, { text: "go", turnId: old }, async (e) => ({ turnId: e.turnId }))
  expect((await message("read before Esc", undefined, "person")).as).toBe("row")
  await runStep({ turnId: old, index: 0, model: MODEL_WITH_EFFORT, messageCount: 2 })
  const unread = "This row was stored after the request."
  expect((await message(unread, undefined, "person")).as).toBe("row")
  expect((await message("unread agent card")).as).toBe("row")
  const stored = appends.length
  const sent = submits.length
  expect(await armWithdrawal("another-turn")).toEqual({ armed: false })
  expect(await armWithdrawal(old)).toEqual({ armed: true })
  dropNextPrompt = HOST_STOPPED
  await turnComplete(
    engine,
    { answer: "", durationMs: 1, isAborted: true, reason: "aborted", turnId: old },
    async (e) => {
      expect(appends.length).toBe(stored + 1)
      return { text: e.answer }
    },
  )
  expect(appends[stored]?.text).toMatch(/The person withdrew 1 message.*This row was stored/)
  expect(appends[stored]?.text).not.toContain("read before Esc")
  expect(appends[stored]?.text).not.toContain("unread agent card")
  expect(
    (await eventsThrough((e) => e.kind === "turn-complete" && e.turnId === old)).at(-1),
  ).toMatchObject({ stop: { token: old, withdrawn: [MESSAGE] } })
  await until("the host's stopped refusal of the pointer", () => dropNextPrompt === undefined)
  expect(submits.length).toBe(sent)
  expect((await server.request("session.state", undefined)).unread).toEqual([])
  // End an intervening person turn without a model request: the original card must still
  // be watched, so its one pointer is sent now, without quoting the withdrawn person row.
  await turn("person-resumed", 0)
  await until("the original card was pointed at", () => submits.length === sent + 1)
  expect(submits[sent]?.text).toContain("unread agent card")
  expect(submits[sent]?.text).not.toContain(unread)
  await turn("person-reads-card", 1)
})

test.each(["turn-context cancellation", "an event socket failure"] as const)(
  "events cross a held requests poll after %s without abandoning its requests",
  async (cause) => {
    const { engine, server, turnStart, turnComplete } = started()
    const turnId = `held-poll-${cause}`
    const cancellation = new AbortController()
    const failure = new AbortController()
    const boundary: TransportBoundary = {
      eventUuid: `${turnId}-inflight`,
      poll: Promise.withResolvers<void>(),
      releasePoll: Promise.withResolvers<void>(),
      event: Promise.withResolvers<void>(),
      releaseEvent: Promise.withResolvers<void>(),
      eventSettled: Promise.withResolvers<boolean>(),
      eventFailure: cause === "an event socket failure" ? failure.signal : undefined,
      requestIds: [],
      resultIds: [],
      pollHeld: false,
      pollReleased: false,
      pollsWhileHeld: 0,
      eventHeld: false,
    }
    const appendResponse = async (uuid: string): Promise<void> => {
      await started().appended(
        engine,
        {
          door: "response",
          uuid,
          origin: { kind: "model", model: MODEL_WITH_EFFORT },
          message: {
            type: "assistant",
            role: "assistant",
            content: [{ type: "text", text: "partial answer" }],
          },
        },
        async (e) => ({ message: e.message, uuid: e.uuid }),
      )
    }
    try {
      await nativeCancellation.run(cancellation.signal, async () => {
        await turnStart(engine, { text: "go", turnId }, async (e) => ({ turnId: e.turnId }))
        expect((await message("unread across cancellation", undefined, "person")).as).toBe("row")
        expect(await armWithdrawal(turnId)).toEqual({ armed: true })
        transportBoundary = boundary
        // This is a real server request inside the held response, not an empty fake poll.
        const pendingState = server.request("session.state", undefined)
        await boundary.poll.promise
        await appendResponse(boundary.eventUuid)
        await boundary.event.promise
        cancellation.abort(new Error("user-cancel"))
        if (boundary.eventFailure !== undefined) failure.abort(new Error("event socket closed"))
        boundary.releaseEvent.resolve()
        expect(await boundary.eventSettled.promise).toBe(cause === "turn-context cancellation")
        // Another native row precedes completion, but only turn.complete may confirm the end.
        const uuid = `${turnId}-after-cancel`
        await appendResponse(uuid)
        const stored = appends.length
        await turnComplete(
          engine,
          { answer: "", durationMs: 1, isAborted: true, reason: "aborted", turnId },
          async (e) => ({ text: e.answer }),
        )
        // Completion must arrive before this test releases the poll. No clock decides it.
        const events = await eventsThrough((e) => e.kind === "turn-complete" && e.turnId === turnId)
        expect(events.at(-1)).toMatchObject({
          stopReason: "aborted",
          turnId,
          stop: { token: turnId, withdrawn: [MESSAGE] },
        })
        expect(
          events.findIndex((e) => e.kind === "append" && e.uuid === uuid),
        ).toBeGreaterThanOrEqual(0)
        expect(boundary.pollsWhileHeld).toBe(0)
        expect(boundary.resultIds).toEqual([])
        expect(appends).toHaveLength(stored + 1)
        expect(appends[stored]?.text).toContain("unread across cancellation")
        boundary.pollReleased = true
        boundary.releasePoll.resolve()
        expect((await pendingState).turnId).toBeUndefined()
      })
      // The held request still completes once. A later mutating request also writes once.
      const next = `${turnId}-next`
      await turnStart(engine, { text: "next", turnId: next }, async (e) => ({ turnId: e.turnId }))
      const stored = appends.length
      expect((await message("one later write")).as).toBe("row")
      expect(appends).toHaveLength(stored + 1)
      await runStep({ turnId: next, index: 0, model: MODEL_WITH_EFFORT, messageCount: 2 })
      await server.request("session.state", undefined)
      expect(boundary.resultIds.toSorted()).toEqual(boundary.requestIds.toSorted())
      expect(new Set(boundary.resultIds).size).toBe(boundary.resultIds.length)
      await turnComplete(
        engine,
        { answer: "done", durationMs: 1, isAborted: false, reason: "answer", turnId: next },
        async (e) => ({ text: e.answer }),
      )
    } finally {
      boundary.pollReleased = true
      boundary.releasePoll.resolve()
      boundary.releaseEvent.resolve()
      transportBoundary = undefined
    }
  },
)

test("a natural or cancelled stop leaves the person's row in the watch until a request reads it", async () => {
  const { server } = started()
  for (const cancelled of [false, true]) {
    const turnId = `restore-unread-${String(cancelled)}`
    const sent = submits.length
    const stored = appends.length
    await turn(turnId, 0, async () => {
      expect((await message(`restore ${turnId}`, undefined, "person")).as).toBe("row")
      expect(await armWithdrawal(turnId)).toEqual({ armed: true })
      if (cancelled)
        expect(await server.request("session.withdraw-cancel", { token: turnId })).toEqual({
          cancelled: true,
        })
    })
    await until("the normal unread pointer", () => submits.length === sent + 1)
    expect(submits[sent]?.text).toContain(`restore ${turnId}`)
    expect(appends.length).toBe(stored + 1)
    expect((await server.request("session.state", undefined)).unread).toEqual([MESSAGE])
    await turn(`${turnId}-read`, 1)
    expect((await server.request("session.state", undefined)).unread).toEqual([])
  }
})

test("a cancel that arrives while an aborted turn's note is being appended answers the withdrawal once the note lands", async () => {
  const { engine, server, turnStart, turnComplete } = started()
  const turnId = "withdraw-then-cancel"
  await turnStart(engine, { text: "go", turnId }, async (e) => ({ turnId: e.turnId }))
  expect((await message("withdraw this one", undefined, "person")).as).toBe("row")
  expect(await armWithdrawal(turnId)).toEqual({ armed: true })
  const stored = appends.length
  const note = Promise.withResolvers<void>()
  holdNextAppend = note
  const taken: NonNullable<typeof heldCallResult> = {
    call: "session.withdraw-cancel",
    reached: Promise.withResolvers<void>(),
    release: Promise.withResolvers<void>(),
  }
  taken.release.resolve()
  try {
    const completed = turnComplete(
      engine,
      { answer: "", durationMs: 1, isAborted: true, reason: "aborted", turnId },
      async (e) => ({ text: e.answer }),
    )
    await waitUntil("the withdrawal note's append", () => holdNextAppend === undefined)
    heldCallResult = taken
    const cancel = server.request("session.withdraw-cancel", { token: turnId })
    await waitUntil("the mod's take of the cancel", () => taken.id !== undefined)
    note.resolve()
    const stop = { token: turnId, withdrawn: [MESSAGE] }
    expect(await cancel).toEqual({ cancelled: false, stop })
    await completed
    expect(appends).toHaveLength(stored + 1)
    expect(appends[stored]?.text).toContain("withdraw this one")
    expect(
      (await eventsThrough((e) => e.kind === "turn-complete" && e.turnId === turnId)).at(-1),
    ).toMatchObject({ stop })
    expect((await server.request("session.state", undefined)).unread).toEqual([])
  } finally {
    note.resolve()
    heldCallResult = undefined
  }
})

const literalBodies = [
  "@local-context.txt\nReply without tools.",
  "! printf SHELL-CANARY",
  "# Literal text",
  "Line one.\n\nLine three.",
]

test.each(literalBodies)(
  "guarded composer preserves the same literal text as asUser: %j",
  async (text) => {
    const { engine, promptSubmit, server, appended } = started()
    const token = fixtureSecret("literal")
    const marker = `${RECOVERY_MARKER_PREFIX}${randomUUID()}`
    const saved = { text: "Unsent draft", cursor: 5 }
    draft = saved
    dropNextPrompt = HOST_STOPPED
    expect(await message(text, undefined, "person")).toMatchObject({ deny: HOST_STOPPED })
    expect(
      await server.request("composer.prepare", {
        token,
        deadline: Date.now() + 3_000,
        recovery: { kind: "prompt", marker, text, messageId: MESSAGE },
      }),
    ).toEqual({})
    expect(draft.text).toBe(marker)
    const sent = await server.request("composer.ready", { token })
    expect(sent).toEqual({ ready: true })
    const pending = server.request("composer.finish", { token, sent: true })
    let resolved = false
    void pending.then(() => {
      resolved = true
    })
    draft = { text: "", cursor: 0 }
    const received: string[] = []
    const input = { text: marker, origin: { kind: "composer" } }
    expect(
      await promptSubmit(engine, input, async (e) => {
        received.push(e.text)
        return { text: e.text }
      }),
    ).toEqual({ text })
    expect(received).toEqual([text])
    expect(resolved).toBe(false)
    const changedRow = `${token}-changed-by-another-hook`
    await appended(
      engine,
      {
        door: "prompt",
        origin: { kind: "composer" },
        uuid: changedRow,
        message: { type: "user", content: [{ type: "text", text }] },
      },
      async (e) => ({
        message: { ...e.message, content: [{ type: "text", text: "not the exact body" }] },
        uuid: e.uuid,
      }),
    )
    expect((await rowReported(changedRow)).dispatchMessageId).toBeUndefined()
    expect(resolved).toBe(false)
    const uuid = `${token}-row`
    await appended(
      engine,
      {
        door: "prompt",
        origin: { kind: "composer" },
        uuid,
        message: { type: "user", content: [{ type: "text", text }] },
      },
      async (e) => ({ message: e.message, uuid: e.uuid }),
    )
    expect(await pending).toEqual({ kind: "prompt", uuid })
    expect(await rowReported(uuid)).toMatchObject({ dispatchMessageId: MESSAGE, wrote: "message" })
    expect(draft).toEqual(saved)
    expect(
      await promptSubmit(engine, input, async () => {
        throw new Error("an old marker must not submit twice")
      }),
    ).toMatchObject({ drop: expect.any(String) })
    expect(await message(text, undefined, "person")).toEqual({ as: "prompt" })
    expect(submits.at(-1)).toEqual({ asUser: true, text })
    await turn(`${token}-taken`, 1)
  },
)

test("a missing marker fails closed, preserves newer input, and never attributes a matching stray row", async () => {
  const { engine, promptSubmit, server } = started()
  const token = "mismatch"
  draft = { text: "Unsent draft", cursor: 5 }
  const marker = `${RECOVERY_MARKER_PREFIX}${randomUUID()}`
  expect(
    await server.request("composer.prepare", {
      token,
      deadline: Date.now() + 3_000,
      recovery: { kind: "prompt", marker, text: "exact body", messageId: MESSAGE },
    }),
  ).toEqual({})
  expect(await server.request("composer.ready", { token })).toEqual({ ready: true })
  draft = { text: "A newer draft", cursor: 2 }
  const answer = await promptSubmit(
    engine,
    { text: draft.text, origin: { kind: "composer" } },
    async () => {
      throw new Error("a changed composer prompt must not submit")
    },
  )
  expect(answer).toEqual({ drop: "the prompt changed before the guarded Dispatch Send" })
  expect(await server.request("composer.finish", { token, sent: true })).toEqual({
    kind: "refused",
    reason: "the prompt changed before the guarded Dispatch Send",
  })
  expect(draft).toEqual({ text: "A newer draft", cursor: 2 })
})

test("a typed prompt that only contains the recovery prefix is submitted, and a whole marker no guarded Send owns is dropped", async () => {
  const { engine, promptSubmit } = started()
  for (const text of [
    `What does ${RECOVERY_MARKER_PREFIX}${randomUUID()} in this log line mean?`,
    `${RECOVERY_MARKER_PREFIX}${randomUUID()} was pasted with more after it`,
    `${RECOVERY_MARKER_PREFIX}not-a-uuid`,
  ]) {
    const received: string[] = []
    expect(
      await promptSubmit(engine, { text, origin: { kind: "composer" } }, async (e) => {
        received.push(e.text)
        return { text: e.text }
      }),
    ).toEqual({ text })
    expect(received).toEqual([text])
  }
  expect(
    await promptSubmit(
      engine,
      { text: `${RECOVERY_MARKER_PREFIX}${randomUUID()}`, origin: { kind: "composer" } },
      async () => {
        throw new Error("a marker no guarded Send owns must not submit")
      },
    ),
  ).toEqual({ drop: "no guarded Dispatch Send owns this marker" })
})

test("after Esc the exact command runs once without a model prompt and restores the draft before execution", async () => {
  const { engine, server } = started()
  await expect(message("/context", undefined, "person")).rejects.toThrow("host check")
  stoppedCommand = true
  try {
    expect(await server.request("command.run", { command: "context" })).toEqual({ stopped: true })
  } finally {
    stoppedCommand = false
  }
  const token = randomUUID()
  const saved = { text: "Unsent draft", cursor: 5 }
  const originalRun = engine.command.run
  const output = { context: ["## Context Usage"] }
  const commands: unknown[] = []
  const sent = submits.length
  const stored = appends.length
  draft = saved
  engine.command.run = async (args) => {
    expect(draft).toEqual(saved)
    expect((await server.request("session.state", undefined)).idle).toBe(true)
    commands.push(args)
    return output
  }
  try {
    expect(
      await server.request("composer.prepare", {
        token,
        deadline: Date.now() + 3_000,
        recovery: {
          kind: "command",
          command: "context",
          args: "original arguments",
          text: "/context original arguments",
        },
      }),
    ).toEqual({})
    expect(draft.text).toBe(`${RECOVERY_MARKER_PREFIX}${token}`)
    expect(await server.request("composer.ready", { token })).toEqual({ ready: true })
    const marker = draft.text
    draft = { text: "", cursor: 0 }
    expect(
      await started().promptSubmit(
        engine,
        { text: marker, origin: { kind: "composer" } },
        async () => {
          throw new Error("the command marker must not enter a model turn")
        },
      ),
    ).toEqual({ drop: "Dispatch is submitting your command." })
    const pending = server.request("composer.finish", { token, sent: true })
    expect(
      await started().promptSubmit(
        engine,
        { text: marker, origin: { kind: "composer" } },
        async () => {
          throw new Error("a marker must not submit twice")
        },
      ),
    ).toMatchObject({ drop: expect.any(String) })
    expect(await pending).toEqual({ kind: "command" })
    expect(commands).toEqual([])
    expect(await server.request("composer.run", { token })).toEqual(output)
    await expect(server.request("composer.run", { token })).rejects.toThrow("expired")
    expect(commands).toEqual([{ command: "context", args: "original arguments" }])
    expect(draft).toEqual(saved)
    expect(submits).toHaveLength(sent)
    expect(appends).toHaveLength(stored)
  } finally {
    engine.command.run = originalRun
  }
})

/** Drive the real router, session, socket and mod together; only the native engine is a fixture. */
async function commandDelivery(
  submit: (marker: string) => Promise<void>,
  options: {
    readonly commandWaitingMs?: number
    readonly leaveMarker?: boolean
    readonly commandEchoMs?: number
  } = {},
) {
  const { server } = started()
  const calls: { call: string; args: unknown }[] = []
  const posts: Parameters<UserTurnRouterOptions["reply"]>[1][] = []
  const markers: string[] = []
  const session = modSession({
    link: {
      connected: () => server.connected(),
      request: (call, args, options) => {
        calls.push({ call, args })
        return server.request(call, args, options)
      },
    },
    warn: () => undefined,
    commandEchoMs: options.commandEchoMs ?? 10,
    pane: {
      verify: async () => undefined,
      key: async (_, { ready, current, beforeWrite }) => {
        if (!(await ready()) || !current()) return false
        beforeWrite()
        const marker = draft.text
        markers.push(marker)
        if (options.leaveMarker !== true) draft = { text: "", cursor: 0 }
        await submit(marker)
        return true
      },
    },
  })
  const file = join(commandStateRoot, `${fixtureSecret("router")}.json`)
  const router = createUserTurnRouter({
    session,
    state: userTurnState(file, await readUserTurnState(file)),
    sessionId: () => SESSION_ID,
    dispatch: async () =>
      ({
        acceptMessageDelivery: async () => ({
          message_id: MESSAGE,
          body: "/cost",
          delivery: "steer",
        }),
      }) as unknown as DispatchClient,
    reply: async (_, result) => {
      posts.push(result)
    },
    effortPicked: () => undefined,
    refreshSettings: () => undefined,
    warn: () => undefined,
    ...(options.commandWaitingMs === undefined
      ? {}
      : { commandWaitingMs: options.commandWaitingMs }),
  })
  const topic = `notifications.agent.${SESSION_ID}`
  const rendered = renderInbound(
    JSON.stringify({
      event_id: fixtureSecret("cmdevent"),
      source: "dispatch",
      source_event_id: "command-source",
      topic,
      dedupe_key: `agent.${SESSION_ID}.${MESSAGE}:steer`,
      issued_at: Date.now(),
      payload_summary: "/cost",
      payload: JSON.stringify({
        event: {
          actor: { id: "alice", kind: "user" },
          issue_key: null,
          type: "message.created",
          payload: {
            author: { id: "alice", kind: "user" },
            body: "/cost",
            created_at: "2026-12-05T00:00:00Z",
            deliveries: [],
            id: MESSAGE,
            in_reply_to: null,
            issue_key: null,
            target: `session:${SESSION_ID}`,
          },
        },
        delivery: { attempt: 1, mode: "steer" },
      }),
      trace_id: "command-trace",
    }),
    SESSION_ID,
    topic,
  )
  const prepared = await router.prepare(
    rendered,
    () => undefined,
    () => undefined,
  )
  expect(prepared?.acceptedKind).toBe("command")
  await prepared?.handoff()
  return { calls, markers, posts, session }
}

test("/cost has the same no-output router reply before and after Stop while the native hook receives usage", async () => {
  const { engine, commandRun } = started()
  const originalRun = engine.command.run
  const hooks: CommandRunInput[] = []
  const replies: (string | undefined)[] = []
  const markers: string[] = []
  const sent = submits.length
  const stored = appends.length
  engine.command.run = async (args) => {
    if (stoppedCommand) return await originalRun(args)
    expect(args.command).toBe("cost")
    return await commandRun(
      engine,
      // Native 2.1.310 resolves /cost to usage before command.run, even when it prints nothing.
      { command: "usage", args: args.args ?? "", origin: { kind: "plugin" } },
      async (e) => {
        hooks.push(e)
        return {}
      },
    )
  }
  try {
    for (const stopped of [false, true, true]) {
      stoppedCommand = stopped
      const delivery = await commandDelivery(async (marker) => {
        stoppedCommand = false
        expect(
          await started().promptSubmit(
            engine,
            { text: marker, origin: { kind: "composer" } },
            async () => {
              throw new Error("a command marker must not reach the model")
            },
          ),
        ).toEqual({ drop: "Dispatch is submitting your command." })
      })
      await until("the alias command's router reply", () => delivery.posts.length === 1)
      expect(delivery.posts[0]?.error).toBeUndefined()
      replies.push(delivery.posts[0]?.body)
      markers.push(...delivery.markers)
    }
    expect(replies).toEqual(Array(3).fill(commandPrintedNothing("/cost")))
    expect(hooks.map(({ command, args }) => ({ command, args }))).toEqual(
      Array(3).fill({ command: "usage", args: "" }),
    )
    expect(markers).toHaveLength(2)
    expect(new Set(markers).size).toBe(2)
    expect(markers.every((marker) => marker.startsWith(RECOVERY_MARKER_PREFIX))).toBe(true)
    expect(submits).toHaveLength(sent)
    expect(appends).toHaveLength(stored)
  } finally {
    stoppedCommand = false
    engine.command.run = originalRun
  }
})

test.each(["changed marker", "replacement slash command", "changed arguments"] as const)(
  "command recovery reports a delivery error for %s without executing a command",
  async (change) => {
    const { engine, promptSubmit, commandRun } = started()
    const originalRun = engine.command.run
    let executed = 0
    engine.command.run = async (args) => {
      if (stoppedCommand) return await originalRun(args)
      executed += 1
      return {}
    }
    stoppedCommand = true
    try {
      const delivery = await commandDelivery(async (marker) => {
        const text = change === "changed arguments" ? `${marker} extra` : `${marker}-changed`
        if (change === "replacement slash command") {
          await commandRun(
            engine,
            { command: "usage", args: "", origin: { kind: "composer" } },
            async () => {
              throw new Error("a replacement slash command must not run")
            },
          )
        } else {
          draft = { text, cursor: 3 }
          await promptSubmit(engine, { text, origin: { kind: "composer" } }, async () => {
            throw new Error("changed input must not reach the model")
          })
        }
      })
      await until("the changed command's delivery error", () => delivery.posts.length === 1)
      const reason =
        change === "replacement slash command"
          ? "the command changed before the guarded Dispatch Send"
          : "the prompt changed before the guarded Dispatch Send"
      expect(delivery.posts[0]?.body).toBe(`/cost was not run: ${reason}`)
      expect(delivery.posts[0]?.error).toBeUndefined()
      expect(executed).toBe(0)
    } finally {
      stoppedCommand = false
      engine.command.run = originalRun
    }
  },
)

test("a command admitted before the proof deadline keeps the ordinary waiting reply and completes once after that deadline", async () => {
  const { engine } = started()
  const originalRun = engine.command.run
  const entered = Promise.withResolvers<void>()
  const output = Promise.withResolvers<CommandRunResult>()
  let executed = 0
  engine.command.run = async (args) => {
    if (stoppedCommand) return await originalRun(args)
    executed += 1
    entered.resolve()
    return await output.promise
  }
  stoppedCommand = true
  let clock: { mockRestore(): void } | undefined
  try {
    const delivery = await commandDelivery(
      async (marker) => {
        stoppedCommand = false
        await started().promptSubmit(
          engine,
          { text: marker, origin: { kind: "composer" } },
          async () => {
            throw new Error("a command marker must not reach the model")
          },
        )
      },
      { commandWaitingMs: 1 },
    )
    await entered.promise
    const prepared = delivery.calls.find(({ call }) => call === "composer.prepare")
    expect(prepared?.args).toMatchObject({ deadline: expect.any(Number) })
    const args = prepared?.args
    if (typeof args !== "object" || args === null || !("deadline" in args)) {
      throw new Error("the command recovery was not prepared")
    }
    const deadline = Number(args.deadline)
    clock = jest.spyOn(Date, "now").mockReturnValue(deadline + 1)
    await until("the held command's waiting reply", () => delivery.posts.length === 1)
    expect(delivery.posts[0]?.body).toBe(commandStillRunning("/cost"))
    expect(delivery.posts[0]?.error).toBeUndefined()
    output.resolve({})
    await until("the held command's final reply", () => delivery.posts.length === 2)
    expect(delivery.posts[1]).toMatchObject({
      body: commandPrintedNothing("/cost"),
      followUp: true,
    })
    expect(executed).toBe(1)
  } finally {
    clock?.mockRestore()
    output.resolve({})
    stoppedCommand = false
    engine.command.run = originalRun
  }
})

test.each(["unprocessed marker", "lost admission reply"] as const)(
  "an unanswered command admission fails delivery and revokes its marker: %s",
  async (failure) => {
    const { engine, promptSubmit, server } = started()
    const originalRun = engine.command.run
    const saved = { text: "Keep this unsent draft", cursor: 7 }
    const held = {
      call: "composer.finish" as const,
      reached: Promise.withResolvers<void>(),
      release: Promise.withResolvers<void>(),
    }
    let executed = 0
    engine.command.run = async (args) => {
      if (stoppedCommand) return await originalRun(args)
      executed += 1
      return {}
    }
    draft = saved
    stoppedCommand = true
    if (failure === "lost admission reply") heldCallResult = held
    try {
      const delivery = await commandDelivery(
        async (marker) => {
          if (failure === "unprocessed marker") return
          await promptSubmit(engine, { text: marker, origin: { kind: "composer" } }, async () => {
            throw new Error("a command marker must not reach the model")
          })
        },
        { leaveMarker: failure === "unprocessed marker" },
      )
      if (failure === "lost admission reply") await held.reached.promise
      await waitUntil(
        "the unanswered admission's failed delivery",
        () => delivery.posts.length === 1,
      )
      expect(delivery.posts[0]?.body?.startsWith("/cost was not run: ")).toBe(true)
      expect(delivery.posts[0]?.followUp).not.toBe(true)
      expect(delivery.calls.some(({ call }) => call === "composer.run")).toBe(false)
      expect(executed).toBe(0)
      await waitUntil("the expired composer restoring the draft", () => draft === saved)
      expect((await server.request("session.state", undefined)).idle).toBe(true)
      const prepared = delivery.calls.find(({ call }) => call === "composer.prepare")?.args
      if (typeof prepared !== "object" || prepared === null || !("token" in prepared)) {
        throw new Error("the unanswered admission has no token")
      }
      await expect(
        server.request("composer.run", { token: String(prepared.token) }),
      ).rejects.toThrow("expired")
      expect(
        await promptSubmit(
          engine,
          { text: delivery.markers[0] ?? "", origin: { kind: "composer" } },
          async () => {
            throw new Error("an expired marker must not submit")
          },
        ),
      ).toMatchObject({ drop: expect.any(String) })
      held.release.resolve()
      delivery.session.observe({ kind: "command-complete", token: String(prepared.token) })
      delivery.session.observe({
        kind: "append",
        door: "command",
        uuid: "terminal-after-unanswered-admission",
        origin: { kind: "engine" },
        message: {
          type: "user",
          content: [{ type: "text", text: "<command-name>/config</command-name>" }],
        },
      })
      expect(delivery.session.runsCommandRow("terminal-after-unanswered-admission")).toBe(false)
      expect(executed).toBe(0)
    } finally {
      held.release.resolve()
      heldCallResult = undefined
      stoppedCommand = false
      engine.command.run = originalRun
    }
  },
)

test.each(["ordinary", "recovered"] as const)(
  "the mod's completion event claims %s stdout before its held result reaches the router",
  async (kind) => {
    const { engine, promptSubmit, appended } = started()
    const originalRun = engine.command.run
    const nativeOutput = Promise.withResolvers<CommandRunResult>()
    const entered = Promise.withResolvers<void>()
    const held = {
      call: kind === "recovered" ? ("composer.run" as const) : ("command.run" as const),
      reached: Promise.withResolvers<void>(),
      release: Promise.withResolvers<void>(),
    }
    heldCallResult = held
    engine.command.run = async (args) => {
      if (stoppedCommand) return await originalRun(args)
      expect("token" in args).toBe(false)
      entered.resolve()
      return await nativeOutput.promise
    }
    stoppedCommand = kind === "recovered"
    try {
      const delivery = await commandDelivery(
        async (marker) => {
          stoppedCommand = false
          await promptSubmit(engine, { text: marker, origin: { kind: "composer" } }, async () => {
            throw new Error("a command marker must not reach the model")
          })
        },
        { commandEchoMs: 1_000 },
      )
      await entered.promise
      const prepared = delivery.calls.find(
        ({ call }) => call === (kind === "recovered" ? "composer.prepare" : "command.run"),
      )?.args
      if (typeof prepared !== "object" || prepared === null || !("token" in prepared)) {
        throw new Error("the command has no token")
      }
      nativeOutput.resolve({})
      await held.reached.promise
      const completed = await eventsThrough(
        (event) => event.kind === "command-complete" && event.token === prepared.token,
      )
      for (const event of completed) delivery.session.observe(event)
      for (const [uuid, text] of [
        ["native-late-echo", "<command-name>/usage</command-name>"],
        ["native-late-stdout", "<local-command-stdout>real late stdout</local-command-stdout>"],
      ] as const) {
        await appended(
          engine,
          {
            door: "command",
            origin: { kind: "engine" },
            uuid,
            message: { type: "user", content: [{ type: "text", text }] },
          },
          async (e) => ({ message: e.message, uuid: e.uuid }),
        )
      }
      const rows = await eventsThrough(
        (event) => event.kind === "append" && event.uuid === "native-late-stdout",
      )
      for (const event of rows) delivery.session.observe(event)
      expect(delivery.session.runsCommandRow("native-late-echo")).toBe(true)
      expect(delivery.posts).toEqual([])
      held.release.resolve()
      await waitUntil("the real event-owned stdout reply", () => delivery.posts.length === 1)
      expect(delivery.posts[0]?.body).toBe("real late stdout")
    } finally {
      nativeOutput.resolve({})
      held.release.resolve()
      heldCallResult = undefined
      stoppedCommand = false
      engine.command.run = originalRun
    }
  },
)

test.each(["newer input", "refused restoration"] as const)(
  "command admission releases the composer without execution after %s",
  async (failure) => {
    const { engine, promptSubmit, server } = started()
    const originalRun = engine.command.run
    const originalFill = engine.prompt.fill
    const saved = { text: "Original unsent draft", cursor: 4 }
    const newer = { text: "Newer terminal input", cursor: 6 }
    let executed = false
    draft = saved
    stoppedCommand = true
    engine.command.run = async (args) => {
      if (stoppedCommand) return await originalRun(args)
      executed = true
      return {}
    }
    engine.prompt.fill = async (box) => {
      if (failure === "refused restoration" && box === saved) {
        return { ...draft, isFilled: false }
      }
      return await originalFill(box)
    }
    try {
      const delivery = await commandDelivery(async (marker) => {
        stoppedCommand = false
        await promptSubmit(engine, { text: marker, origin: { kind: "composer" } }, async () => {
          throw new Error("a command marker must not reach the model")
        })
        if (failure === "newer input") draft = newer
      })
      await waitUntil("the refused admission's delivery error", () => delivery.posts.length === 1)
      expect(delivery.posts[0]?.body?.startsWith("/cost was not run: ")).toBe(true)
      expect(delivery.calls.some(({ call }) => call === "composer.run")).toBe(false)
      expect(executed).toBe(false)
      expect((await server.request("session.state", undefined)).idle).toBe(true)
      if (failure === "newer input") expect(draft).toEqual(newer)
      else expect(draft.text.includes(RECOVERY_MARKER_PREFIX)).toBe(false)
    } finally {
      stoppedCommand = false
      engine.command.run = originalRun
      engine.prompt.fill = originalFill
    }
  },
)
