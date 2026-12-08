/**
 * What a person's message from Dispatch's Agents page becomes in a Claude Code session
 * (INFRA-1026): the session's own user turn, a command, a pick or a side turn, and the card every
 * refusal keeps.
 */
import { expect, jest, setDefaultTimeout, test } from "bun:test"
import { randomUUID } from "node:crypto"
import { readFileSync } from "node:fs"
import { mkdtemp, rm } from "node:fs/promises"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { IDEMPOTENCY_KEY_COMMITTED } from "@legion/contracts"
import {
  type DeliveryReplyArgs,
  type DispatchDelivery,
  type RenderInboundResult,
  renderInbound,
} from "@legion/envoy-client/delivery"
import {
  type DispatchClient,
  DispatchGatewayError,
  DispatchServiceError,
  DispatchWriteLandedError,
  DispatchWriteUnsettledError,
} from "@legion/envoy-client/dispatch-http"
import { typedInputReply } from "@legion/pi-shared/dispatch-user-turn"
import { HANG_GUARD_MS } from "@legion/test-fixtures/hang-guard"
import { temporaryDirectory } from "@legion/test-fixtures/temporary-directories"
import {
  HOST_STOPPED,
  MOD_ROUTE_REQUESTS,
  MOD_ROUTE_RESULTS,
  MOD_URL_BASE,
  type ModCallArguments,
  type ModCallName,
  type ModCallResults,
  type ModConfigRow,
  type ModEffort,
  type ModEvent,
  type ModRequestsBody,
  RECOVERY_MARKER_PREFIX,
} from "../hooks/mod-protocol"
import type { ChannelNotifier } from "../src/envoy-channel-server"
import { startModLink } from "../src/mod-link"
import { type ModSession, modSession } from "../src/mod-session"
import type { TmuxPaneInput } from "../src/session-title"
import {
  commandPrintedNothing,
  commandStillRunning,
  createUserTurnRouter,
  modelNotSet,
  modelPicked,
  thinkingPicked,
  type UserTurnRouter,
  type UserTurnRouterOptions,
} from "../src/user-turn-router"
import {
  readUserTurnState,
  type UserTurnState,
  userTurnState,
  userTurnStateFile,
} from "../src/user-turn-state"
import { settled, waitFor } from "./channel-session-harness"

// The rows wait on files, processes or local servers, which a loaded machine slows. Their bound
// is a hang guard, not a verdict, for every row of this file that states none of its own.
setDefaultTimeout(HANG_GUARD_MS)

const SESSION = "ses_claude"
const DIRECT = `notifications.agent.${SESSION}`
const admissionHome = temporaryDirectory("admission-")
const MESSAGE = "33333333-3333-4333-8333-333333333333"
const REPLY_URL = `https://dispatch.test/api/v1/messages/${MESSAGE}/reply`
/** A reply to MESSAGE Dispatch made and gave no copy of its answer for: what every reply of a
 *  harness built with `repliesLand` throws, and whose message the line about it carries. */
const REPLY_LANDED = new DispatchWriteLandedError(IDEMPOTENCY_KEY_COMMITTED, 409, "POST", REPLY_URL)
/** The one picture a harness built with `servesPicture` serves: an upload on this session's
 *  conversation, whose version 1 holds `PNG`. */
const PICTURE = `dispatch://agent/${SESSION}/artifact/blue-png@v1`
/** Bytes that start as a PNG's do: a picture read takes a picture's type from its first bytes. */
const PNG = new Uint8Array([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 1, 2])

function personSends(
  body: string,
  overrides: {
    readonly mode?: "aside" | "steer" | "btw"
    readonly attempt?: number
    readonly eventId?: string
  } = {},
): string {
  return JSON.stringify({
    event_id: overrides.eventId ?? "evt-send",
    source: "dispatch",
    source_event_id: "src-send",
    topic: DIRECT,
    dedupe_key: `agent.${SESSION}.${MESSAGE}:${overrides.mode ?? "steer"}`,
    issued_at: 1_760_000_000_000,
    payload_summary: body,
    payload: JSON.stringify({
      event: {
        actor: { id: "alice", kind: "user" },
        issue_key: null,
        payload: {
          author: { id: "alice", kind: "user" },
          body,
          created_at: "2026-09-30T00:00:00Z",
          deliveries: [],
          id: MESSAGE,
          in_reply_to: null,
          issue_key: null,
          target: `session:${SESSION}`,
        },
        type: "message.created",
      },
      delivery: { attempt: overrides.attempt ?? 1, mode: overrides.mode ?? "steer" },
    }),
    trace_id: "trace-send",
  })
}

type Answer<N extends ModCallName> = (
  args: ModCallArguments[N],
) => ModCallResults[N] | Promise<ModCallResults[N]>

interface FakeModLink {
  connected(): boolean
  request<N extends ModCallName>(
    call: N,
    args: ModCallArguments[N],
    options?: { readonly timeoutMs?: number },
  ): Promise<ModCallResults[N]>
}

interface FakeMod {
  readonly calls: readonly { readonly call: ModCallName; readonly args: unknown }[]
  readonly link: FakeModLink
  madeOf<N extends ModCallName>(call: N): ModCallArguments[N][]
}

function fakeMod(answers: { [N in ModCallName]?: Answer<N> } = {}): FakeMod {
  const calls: { call: ModCallName; args: unknown }[] = []
  return {
    calls,
    link: {
      connected: () => true,
      request<N extends ModCallName>(
        call: N,
        args: ModCallArguments[N],
      ): Promise<ModCallResults[N]> {
        calls.push({ call, args })
        const answer = answers[call]
        if (answer === undefined) return Promise.reject(new Error(`no answer for ${call}`))
        return Promise.resolve(answer(args))
      },
    },
    madeOf: <N extends ModCallName>(call: N): ModCallArguments[N][] =>
      calls.filter((made) => made.call === call).map((made) => made.args as ModCallArguments[N]),
  }
}

interface Harness {
  readonly router: Pick<UserTurnRouter, "prepare"> & {
    route(rendered: RenderInboundResult): Promise<boolean | "withdrawn" | "refused">
  }
  /** The Claude Code session under the router: the card path writes through it too, as this
   *  server's notifier does (`createChannelDelivery`, `../src/envoy-channel-server.ts`). */
  readonly session: ModSession
  readonly state: UserTurnState
  readonly stateFile: string
  readonly directory: string
  readonly replies: ({ readonly delivery: DispatchDelivery } & DeliveryReplyArgs)[]
  readonly replySessions: (string | undefined)[]
  /** Every pick handed to the live view, every reply posted and every settings refresh, in the
   *  order they happened. */
  readonly order: string[]
  readonly accepts: { readonly id: string; readonly attempt: number }[]
  readonly observe: (event: ModEvent) => void
  /** What the router wrote as a failure that must not stop the session, in order. */
  readonly warnings: string[]
}

/** A router on a scratch state file, with the mod and Dispatch both faked. */
async function harness(input: {
  readonly link: FakeModLink
  readonly sessionId?: () => string
  readonly pane?: TmuxPaneInput
  /** What the accept route answers; a throw is the route refusing. */
  readonly accept?: (id: string, attempt: number) => unknown
  readonly inbox?: UserTurnRouterOptions["inbox"]
  readonly commandWaitingMs?: number
  /** How long a run whose echo row has been claimed waits for the output row behind it; short,
   *  so a test that drives that wait does not sit through the real bound. */
  readonly commandOutputMs?: number
  /** How long after its own answer a run may still claim an echo row; short, for the same
   *  reason. */
  readonly commandEchoMs?: number
  readonly directory?: string
  /** Every reply is one Dispatch made and gave no copy of its answer for: it is recorded, then
   *  thrown as `409 KEY_COMMITTED` (`REPLY_LANDED`). */
  readonly repliesLand?: boolean
  /** Every reply ends in this error, Dispatch's refusal or a post that may have landed: it is
   *  recorded, then this is thrown. */
  readonly repliesFail?: Error
  readonly replied?: () => void
  /** Dispatch serves the picture at `PICTURE`, as its client reads one: the upload, then the
   *  bytes of its version (`readPictures`, `@legion/envoy-client/dispatch-picture-tools`). */
  readonly servesPicture?: boolean
}): Promise<Harness> {
  const directory = input.directory ?? (await mkdtemp(join(tmpdir(), "claude-envoy-turns-")))
  const stateFile = userTurnStateFile(directory, SESSION)
  const state = userTurnState(stateFile, await readUserTurnState(stateFile))
  const replies: Harness["replies"] = []
  const replySessions: Harness["replySessions"] = []
  const order: string[] = []
  const accepts: { id: string; attempt: number }[] = []
  const warnings: string[] = []
  const session = modSession({
    link: input.link,
    ...(input.pane === undefined ? {} : { pane: input.pane }),
    warn: () => undefined,
    ...(input.commandEchoMs === undefined ? {} : { commandEchoMs: input.commandEchoMs }),
    ...(input.commandOutputMs === undefined ? {} : { commandOutputMs: input.commandOutputMs }),
  })
  const router = createUserTurnRouter({
    dispatch: async () =>
      ({
        acceptMessageDelivery: async (id: string, attempt: number) => {
          accepts.push({ id, attempt })
          if (input.accept === undefined) return { message_id: id, body: "", delivery: "steer" }
          return input.accept(id, attempt)
        },
        ...(input.servesPicture === true
          ? {
              getAgentArtifact: async () => ({
                id: "pic-1",
                name: "blue.png",
                kind: "image",
                versions: [{ number: 1, mime: "image/png", size: PNG.length }],
              }),
              fileVersion: async () => ({ mime: "image/png", bytes: PNG }),
            }
          : {}),
      }) as unknown as DispatchClient,
    effortPicked: (effort) => order.push(`picked:${effort}`),
    refreshSettings: () => order.push("refresh"),
    reply: async (delivery, result, acceptingSessionId) => {
      order.push(`reply:${result.body ?? result.error ?? ""}`)
      replies.push({ delivery, ...result })
      replySessions.push(acceptingSessionId)
      input.replied?.()
      if (input.repliesLand === true) {
        throw REPLY_LANDED
      }
      if (input.repliesFail !== undefined) {
        throw input.repliesFail
      }
    },
    session,
    sessionId: input.sessionId ?? (() => SESSION),
    state,
    warn: (text) => {
      warnings.push(text)
    },
    ...(input.commandWaitingMs === undefined ? {} : { commandWaitingMs: input.commandWaitingMs }),
    ...(input.inbox === undefined ? {} : { inbox: input.inbox }),
  })
  return {
    accepts,
    directory,
    // As the live view taps the link (`startAgentStream`, `../src/agent-stream-runner`): the
    // Claude Code session sees each event first, then the router.
    observe: (event) => {
      session.observe(event)
      router.observe(event)
    },
    order,
    replies,
    replySessions,
    router: {
      prepare: router.prepare,
      async route(rendered) {
        const write = await router.prepare(
          rendered,
          () => undefined,
          () => undefined,
        )
        if (write === undefined) return false
        const outcome = await write.handoff()
        if (typeof outcome === "object") return "withdrawn"
        return outcome === "withdrawn" || outcome === "refused" ? outcome : true
      },
    },
    session,
    state,
    stateFile,
    warnings,
  }
}

function accepted(body: string) {
  return { message_id: MESSAGE, body, delivery: "steer" }
}

function frame(raw: string) {
  return renderInbound(raw, SESSION, DIRECT)
}

function commandRow(text: string, uuid: string): ModEvent {
  return {
    door: "command",
    kind: "append",
    message: { content: [{ text, type: "text" }], role: "user", type: "user" },
    origin: { kind: "engine" },
    uuid,
  }
}

/** The echo row Claude Code writes of a slash command it ran, as 2.1.310 records it: one text
 *  block naming the command, the message it carries and its arguments, each tag on its own line
 *  and every one after the first indented
 *  (`/legion/scratch/tmp/infra-1026-spike/logs/mod3-q2-310.jsonl:98-102`). */
function commandEcho(name: string, args: string): ModEvent {
  const text = [
    `<command-name>/${name}</command-name>`,
    `            <command-message>${name}</command-message>`,
    `            <command-args>${args}</command-args>`,
  ].join("\n")
  return commandRow(text, `row-echo-${name}`)
}

/** The output row Claude Code writes for a command it ran: one text block wrapped in
 *  `<local-command-stdout>`, which is where most commands put everything they printed. */
function commandOutput(text: string): ModEvent {
  return commandRow(`<local-command-stdout>${text}</local-command-stdout>`, "row-stdout")
}

// Host text is captured on Pi 18.18.6 and Claude Code 2.1.310. `outcome` is Dispatch's
// legacy word match. Host-specific fields state where a live adapter has different evidence.
const commandReplies = JSON.parse(
  readFileSync(
    new URL("../../contracts/fixtures/command-reply-outcomes.json", import.meta.url),
    "utf8",
  ),
) as readonly {
  name: string
  source: "pi" | "claude" | "plugin"
  line: string
  reply: string
  outcome: "ran" | "refused" | "not_sent" | "not_known"
  pi?: string
  mod?: unknown
  claude?: "command" | "model" | "effort" | "silent" | "prompt"
  claudeEffortOutcome?: "ran" | "refused"
}[]

for (const row of commandReplies) {
  if ([row.pi, row.mod, row.claude].filter((producer) => producer !== undefined).length !== 1) {
    throw new Error(`Shared command reply "${row.name}" must name exactly one producer`)
  }
  if (row.claude !== undefined) {
    test(`answers shared Claude command reply fixture: ${row.name}`, async () => {
      const mod = fakeMod({
        "command.run": () => ({ text: row.claude === "silent" ? "" : row.reply }),
        "config.set": (args) => ({ value: args.value }),
        "set-effort": (args) => ({ effort: args.effort }),
        "session.message": () => ({ as: "prompt" }),
      })
      const session = await harness({ link: mod.link, accept: () => accepted(row.line) })
      try {
        expect(await session.router.route(frame(personSends(row.line)))).toBe(true)
        if (row.claude === "prompt") {
          expect(mod.madeOf("session.message")).toHaveLength(1)
          expect(mod.madeOf("command.run")).toEqual([])
          expect(session.replies).toEqual([])
          return
        }
        if (row.claude === "silent") {
          await waitFor(async () => mod.madeOf("command.run").length === 1, "the silent command")
          session.observe(commandEcho("new", ""))
          session.observe(commandOutput(""))
        }
        await waitFor(async () => session.replies.length === 1, "the captured command's reply")
        expect(session.replies[0]).toMatchObject({
          body: row.reply,
          command_outcome: row.outcome,
          followUp: false,
        })
        expect(session.replySessions).toEqual([SESSION])
        if (row.claude === "model") {
          expect(mod.madeOf("config.set")).toEqual([
            { key: "model", value: row.line.slice("/model ".length) },
          ])
          expect(mod.madeOf("command.run")).toEqual([])
        } else if (row.claude === "effort") {
          const effort = row.line.slice("/effort ".length) as ModEffort
          expect(mod.madeOf("set-effort")).toEqual([{ effort }])
          expect(mod.madeOf("command.run")).toEqual([])
        } else {
          const [command = "", ...args] = row.line.slice(1).split(" ")
          expect(mod.madeOf("command.run")).toEqual([
            {
              command,
              ...(args.length === 0 ? {} : { args: args.join(" ") }),
              token: expect.any(String),
            },
          ])
        }
      } finally {
        await rm(session.directory, { recursive: true, force: true })
      }
    })
  }

  // Claude's effort matcher sees every captured reply, not only Claude's own refusal.
  // Other captured words are ordinary output on this path and still report ran.
  if (row.source === "plugin" || row.reply === "") continue
  test(`matches captured effort reply corpus: ${row.name}`, async () => {
    const mod = fakeMod({ "command.run": () => ({ text: row.reply }) })
    const session = await harness({ link: mod.link, accept: () => accepted("/effort bogus") })
    try {
      await session.router.route(frame(personSends("/effort bogus")))
      await waitFor(async () => session.replies.length === 1, "the effort reply's outcome")
      expect(session.replies[0]).toMatchObject({
        body: row.reply,
        command_outcome: row.claudeEffortOutcome ?? "ran",
      })
    } finally {
      await rm(session.directory, { recursive: true, force: true })
    }
  })
}

for (const line of ["/cost", "/effort:bogus"]) {
  test(`does not apply Claude effort refusal words to ${line}`, async () => {
    const output = "Invalid argument: bogus. Valid options are: low, medium, high, xhigh, max, auto"
    const mod = fakeMod({ "command.run": () => ({ text: output }) })
    const session = await harness({ link: mod.link, accept: () => accepted(line) })
    try {
      await session.router.route(frame(personSends(line)))
      await waitFor(async () => session.replies.length === 1, "the other command's reply")
      expect(session.replies[0]).toMatchObject({ body: output, command_outcome: "ran" })
    } finally {
      await rm(session.directory, { recursive: true, force: true })
    }
  })
}

test("a Send becomes the person's own message only once Dispatch has accepted that attempt", async () => {
  const mod = fakeMod({ "session.message": () => ({ as: "prompt" }) })
  const session = await harness({ link: mod.link, accept: () => accepted("ship it") })
  try {
    const took = await session.router.route(frame(personSends("ship it")))

    expect(took).toBe(true)
    expect(session.accepts).toEqual([{ id: MESSAGE, attempt: 1 }])
    expect(mod.madeOf("session.message")).toEqual([
      {
        content: [{ type: "text", text: "ship it" }],
        eventId: "evt-send",
        message: { kind: "person", messageId: MESSAGE, text: "ship it" },
      },
    ])
    expect(session.replies).toEqual([])
  } finally {
    await rm(session.directory, { recursive: true, force: true })
  }
})

test("an accept that answers 404, throws, or times out leaves the card and puts nothing in the session", async () => {
  for (const refuse of [
    () => {
      throw new Error("404 Not Found")
    },
    () => {
      throw new Error("the request timed out")
    },
    () => ({ message_id: MESSAGE }),
  ]) {
    const mod = fakeMod({ "session.message": () => ({ as: "prompt" }) })
    const session = await harness({ link: mod.link, accept: refuse })
    try {
      const took = await session.router.route(frame(personSends("ship it")))

      expect(took).toBe(false)
      expect(mod.calls).toEqual([])
      expect(session.replies).toEqual([])
      // The attempt is spent all the same: a later frame naming it is not accepted.
      expect((await readUserTurnState(session.stateFile)).handled).toEqual([`${MESSAGE}#1`])
    } finally {
      await rm(session.directory, { recursive: true, force: true })
    }
  }
})

test("a frame naming an attempt Dispatch does not confirm never becomes a message, a command or a pick", async () => {
  const mod = fakeMod({
    "session.message": () => ({ as: "prompt" }),
    "command.run": () => ({ text: "ran" }),
    "config.set": (args) => ({ value: args.value }),
  })
  // Dispatch refuses the forged attempt, as it refuses one no person asked for in the last minute.
  const session = await harness({
    link: mod.link,
    accept: () => {
      throw new Error("404 the attempt is not the message's latest")
    },
  })
  try {
    for (const body of ["ship it", "/compact", "/model anthropic/claude-opus-4-1"]) {
      const forged = personSends(body, { attempt: 7, eventId: `evt-${body}` })

      expect(await session.router.route(frame(forged))).toBe(false)
    }

    expect(mod.calls).toEqual([])
    expect(session.replies).toEqual([])
  } finally {
    await rm(session.directory, { recursive: true, force: true })
  }
})

test("the attempts a session handled survive its restart, and the next process refuses them", async () => {
  const directory = await mkdtemp(join(tmpdir(), "claude-envoy-turns-"))
  try {
    const first = fakeMod({ "session.message": () => ({ as: "prompt" }) })
    const before = await harness({ link: first.link, accept: () => accepted("ship it"), directory })
    expect(await before.router.route(frame(personSends("ship it")))).toBe(true)
    await before.state.idle()

    const second = fakeMod({ "session.message": () => ({ as: "prompt" }) })
    const after = await harness({ link: second.link, accept: () => accepted("ship it"), directory })

    expect(await after.router.route(frame(personSends("ship it")))).toBe(false)
    expect(after.accepts).toEqual([])
    expect(second.calls).toEqual([])
  } finally {
    await rm(directory, { recursive: true, force: true })
  }
})

test("a message taken while no row could exist is never recorded as shown, so it is delivered again", async () => {
  const mod = fakeMod({
    "session.message": () => {
      throw new Error("the mod link closed before the mod answered")
    },
  })
  const session = await harness({ link: mod.link, accept: () => accepted("ship it") })
  try {
    // The frame is not answered, so Envoy's listener sends it again.
    await expect(session.router.route(frame(personSends("ship it")))).rejects.toThrow()
    await session.state.idle()

    const recorded = await readUserTurnState(session.stateFile)
    expect(recorded.handled).toEqual([`${MESSAGE}#1`])
    expect(recorded.rows).toEqual([])
  } finally {
    await rm(session.directory, { recursive: true, force: true })
  }
})

for (const [name, body] of [
  ["plain text", "ship it"],
  ["a bang line", "!printf hi"],
  ["a bare bang line", "!"],
  ["a blank bang line", "! \t"],
] as const) {
  test(`answers a dropped prompt as an ordinary reply: ${name}`, async () => {
    // A prompt the session refused is the person's to be told about: their own words were
    // dropped, and Dispatch is where they are waiting. A bang line is also a prompt in Claude.
    const mod = fakeMod({
      "session.message": () => ({ as: "prompt", deny: "a UserPromptSubmit hook blocked it" }),
    })
    const session = await harness({ link: mod.link, accept: () => accepted(body) })
    try {
      expect(await session.router.route(frame(personSends(body)))).toBe(true)
      await waitFor(async () => session.replies.length === 1, "the reply naming the failure")
      await session.state.idle()

      expect(session.replies[0]?.body).toBe(
        "This message was not run: the session dropped the prompt: a UserPromptSubmit hook blocked it",
      )
      expect(session.replies[0]).not.toHaveProperty("command_outcome")
      expect(session.replySessions).toEqual([undefined])
      expect(mod.madeOf("session.message")).toHaveLength(1)
      expect(mod.madeOf("command.run")).toEqual([])
      expect((await readUserTurnState(session.stateFile)).rows).toEqual([])
    } finally {
      await rm(session.directory, { recursive: true, force: true })
    }
  })
}

test("the body goes to the mod as the person's own message, and its row is recorded", async () => {
  const mod = fakeMod({ "session.message": () => ({ as: "row", uuid: "row-1" }) })
  const session = await harness({ link: mod.link, accept: () => accepted("look at this") })
  try {
    expect(await session.router.route(frame(personSends("look at this")))).toBe(true)

    // One call, carrying the person's own words, the Dispatch message they are and the Envoy
    // event the frame is: what that becomes in the session — a row of the turn running, or the
    // prompt of a new turn — and what points the model at a row no request read are the mod's
    // (`../hooks/mod.ts`).
    expect(mod.madeOf("session.message")).toEqual([
      {
        content: [{ type: "text", text: "look at this" }],
        eventId: "evt-send",
        message: { kind: "person", messageId: MESSAGE, text: "look at this" },
      },
    ])
    // The row the mod answered with is recorded as that Dispatch message, which is what tags it
    // on the live view.
    expect(session.state.messageOf("row-1")).toBe(MESSAGE)
  } finally {
    await rm(session.directory, { recursive: true, force: true })
  }
})

// The reviewer's "one time" (INFRA-1026 review, round twelve): the mod's answer is late, so the
// frame is left unanswered and Envoy sends it again — and the resend is a *card*, because the
// accept refuses an attempt this session has already handled. Both writes carry the frame's own
// Envoy event id, so the mod writes the person's words once and answers the card with the row
// that write left. Without the id on the person's write the model reads their words twice, once
// as their own prompt and once as a card.
test("a person's message whose answer was late is one write with the card its resend becomes", async () => {
  const written: ModCallArguments["session.message"][] = []
  const rows = new Map<string, ModCallResults["session.message"]>()
  let late = true
  const link: FakeModLink = {
    connected: () => true,
    request<N extends ModCallName>(call: N, args: ModCallArguments[N]): Promise<ModCallResults[N]> {
      if (call !== "session.message") {
        return Promise.reject(new Error(`the message path made an unexpected mod call: ${call}`))
      }
      const message = args as ModCallArguments["session.message"]
      const recorded = message.eventId === undefined ? undefined : rows.get(message.eventId)
      if (recorded !== undefined) return Promise.resolve(recorded) as Promise<ModCallResults[N]>
      written.push(message)
      const row = { as: "row", uuid: `row-${written.length}` } as const
      if (message.eventId !== undefined) rows.set(message.eventId, row)
      if (!late) return Promise.resolve(row) as Promise<ModCallResults[N]>
      // The write landed, its answer did not: the caller's own bound ends the wait, as the
      // link's does (`../src/mod-link.ts`, `request`).
      late = false
      return Promise.reject(new Error("the mod did not answer session.message within 30000 ms"))
    },
  }
  const session = await harness({ link, accept: () => accepted("ship it") })
  try {
    const sent = frame(personSends("ship it", { eventId: "evt-late" }))

    await expect(session.router.route(sent)).rejects.toThrow("did not answer")
    // Envoy sends the frame again. The attempt is spent, so the accept refuses it and this
    // server writes the frame as the card it now is, under the one event id
    // (`createChannelDelivery`, `../src/envoy-channel-server.ts`).
    expect(await session.router.route(sent)).toBe(false)
    const eventId = sent.envelope?.event_id
    await session.session.show({
      content: [{ text: sent.content, type: "text" }],
      text: sent.content,
      ...(eventId === undefined ? {} : { eventId }),
    })

    // One write, which the card read back: `show` resolved, so the frame is answered and
    // Envoy stops sending it.
    expect(written).toHaveLength(1)
    expect(written[0]?.eventId).toBe("evt-late")
    expect(written[0]?.message).toEqual({ kind: "person", messageId: MESSAGE, text: "ship it" })
  } finally {
    await rm(session.directory, { recursive: true, force: true })
  }
})

// A message the mod took as the prompt of a new turn answers with the prompt alone and no row
// of its own: the row Claude Code writes for a prompt is the prompt's, the router recognises
// the message by its text instead, and nothing is recorded here (`../src/mod-session`,
// `deliver`).
test("a body the mod took as a prompt is recorded as no row of its own", async () => {
  const mod = fakeMod({ "session.message": () => ({ as: "prompt" }) })
  const session = await harness({ link: mod.link, accept: () => accepted("ship it") })
  try {
    expect(await session.router.route(frame(personSends("ship it")))).toBe(true)
    await session.state.idle()

    expect((await readUserTurnState(session.stateFile)).rows).toEqual([])
  } finally {
    await rm(session.directory, { recursive: true, force: true })
  }
})

test("a slash message runs and posts the mod's output as Send", async () => {
  const body = "/compact keep the plan"
  const output = "Done: 42 entries."
  const mod = fakeMod({ "command.run": () => ({ text: output }) })
  const session = await harness({ link: mod.link, accept: () => accepted(body) })
  try {
    expect(await session.router.route(frame(personSends(body)))).toBe(true)
    await waitFor(async () => session.replies.length === 1, "the command's reply")

    expect(mod.madeOf("command.run")).toEqual([
      { command: "compact", args: "keep the plan", token: expect.any(String) },
    ])
    expect(session.replies[0]?.body).toBe(output)
    expect(session.replies[0]?.command_outcome).toBe("ran")
  } finally {
    await rm(session.directory, { recursive: true, force: true })
  }
})

for (const [body, suffix] of [
  ["/", "a bare slash"],
  ["/ reply with one word", "words after the slash"],
  ["/ ", "a space-only slash suffix"],
  ["/ \t\r\n\u00a0\ufeff", "a whitespace-only slash suffix"],
] as const) {
  test(`a nameless slash Send reports Claude Code's refusal with ${suffix}`, async () => {
    let live = SESSION
    const refusal =
      "the mod could not command.run: claude-envoy: $.command.run takes { command, args? } (the command's name without the slash)"
    const mod = fakeMod({
      "command.run": () => {
        live = "ses_after_refusal"
        throw new Error(refusal)
      },
    })
    const session = await harness({
      link: mod.link,
      accept: () => accepted(body),
      sessionId: () => live,
    })
    try {
      const write = await session.router.prepare(
        frame(personSends("/compact")),
        () => undefined,
        () => undefined,
      )
      expect(write?.acceptedKind).toBe("command")
      expect(mod.calls).toEqual([])
      expect(session.replies).toEqual([])
      await write?.handoff()
      await waitFor(async () => session.replies.length === 1, "the nameless command's refusal")
      expect(mod.calls).toEqual([
        {
          call: "command.run",
          args: { command: "", args: body.trim(), token: expect.any(String) },
        },
      ])
      expect(session.replies[0]).toMatchObject({
        body: `This message was not run: ${refusal}`,
        command_outcome: "refused",
        followUp: false,
      })
      expect(session.replySessions).toEqual([SESSION])
    } finally {
      await rm(session.directory, { recursive: true, force: true })
    }
  })
}

test("a prepared slash Send runs only at handoff and replies for the session that accepted it", async () => {
  let live = SESSION
  const mod = fakeMod({
    "command.run": () => {
      live = "ses_after_clear"
      return { text: "The session was cleared." }
    },
  })
  const session = await harness({
    link: mod.link,
    accept: () => accepted("/clear"),
    sessionId: () => live,
  })
  try {
    const write = await session.router.prepare(
      frame(personSends("/clear")),
      () => undefined,
      () => undefined,
    )
    expect(write?.acceptedKind).toBe("command")
    expect(mod.madeOf("command.run")).toEqual([])
    expect(session.replies).toEqual([])

    await write?.handoff()
    await waitFor(async () => session.replies.length === 1, "the command's reply after handoff")
    expect(mod.madeOf("command.run")).toEqual([{ command: "clear", token: expect.any(String) }])
    expect(live).toBe("ses_after_clear")
    expect(session.replySessions).toEqual([SESSION])
    expect(session.replies[0]).toMatchObject({
      body: "The session was cleared.",
      command_outcome: "ran",
      followUp: false,
    })
  } finally {
    await rm(session.directory, { recursive: true, force: true })
  }
})

// Measured on 2.1.310 in a terminal session: `$.command.run("context")` resolves
// `{context: ["## Context Usage\n\n**Model:** …"]}` with no `text` field at all
// (`/legion/scratch/tmp/infra-1026-spike/logs/mod3-q7-int.jsonl:70-73`). Answering `text ?? ""`
// left the person who sent `/context` from the live view with no reply at all (INFRA-1026).
test("a command whose result puts its output in `context` reaches the person as the reply", async () => {
  const table = "## Context Usage\n\n**Model:** claude-haiku-4-5  \n**Tokens:** 32k / 200k (16%)"
  const mod = fakeMod({ "command.run": () => ({ context: [table] }) })
  const session = await harness({ link: mod.link, accept: () => accepted("/context") })
  try {
    expect(await session.router.route(frame(personSends("/context")))).toBe(true)
    await waitFor(async () => session.replies.length === 1, "the command's reply")

    expect(mod.madeOf("command.run")).toEqual([{ command: "context", token: expect.any(String) }])
    expect(session.replies.map((posted) => posted.body)).toEqual([table])
  } finally {
    await rm(session.directory, { recursive: true, force: true })
  }
})

// Most commands resolve with nothing and put everything they printed in the row they wrote:
// `/effort low` on 2.1.310 resolved `{}` and wrote its `<local-command-stdout>` row 158 ms
// later (`/legion/scratch/tmp/infra-1026-spike/logs/mod3-q2-310.jsonl:98-102`). The row and the
// result reach this process on two separate posts, so the row is waited for a bounded moment
// rather than answered empty at once.
test("a command whose result carries no output is answered from the row Claude Code wrote", async () => {
  const mod = fakeMod({ "command.run": () => ({}) })
  const session = await harness({
    link: mod.link,
    accept: () => accepted("/cost"),
    commandOutputMs: 500,
  })
  try {
    expect(await session.router.route(frame(personSends("/cost")))).toBe(true)
    await waitFor(async () => mod.madeOf("command.run").length === 1, "the command to run")

    session.observe(commandEcho("cost", ""))
    session.observe(commandOutput("Total cost:            $0.0993"))
    await waitFor(async () => session.replies.length === 1, "the command's reply")

    expect(session.replies.map((posted) => posted.body)).toEqual(["Total cost:            $0.0993"])
  } finally {
    await rm(session.directory, { recursive: true, force: true })
  }
})

// `typedInputReply` answers undefined for an empty output, which posted nothing: a person who
// sent a command that printed nothing was left with silence (INFRA-1026).
test("a command that printed nothing is answered saying so rather than with silence", async () => {
  const mod = fakeMod({ "command.run": () => ({}) })
  const session = await harness({
    link: mod.link,
    accept: () => accepted("/clear"),
    commandOutputMs: 500,
  })
  try {
    expect(await session.router.route(frame(personSends("/clear")))).toBe(true)
    await waitFor(async () => mod.madeOf("command.run").length === 1, "the command to run")

    session.observe(commandEcho("clear", ""))
    session.observe(commandOutput(""))
    await waitFor(async () => session.replies.length === 1, "the command's reply")

    expect(session.replies.map((posted) => posted.body)).toEqual([commandPrintedNothing("/clear")])
    expect(session.replies[0]?.command_outcome).toBe("ran")
  } finally {
    await rm(session.directory, { recursive: true, force: true })
  }
})

// A command does not run under the name the person sent it with: measured live on 2.1.310, a
// `/cost` from Dispatch was run and echoed by Claude Code as `/usage`, and a
// `/model anthropic/haiku` as `/model haiku` (INFRA-1026). So what ties the rows to the run is
// that they arrived just after its call answered, never the command the rows name.
test("a command Claude Code runs under another name is still answered from that run's output", async () => {
  const mod = fakeMod({ "command.run": () => ({}) })
  const session = await harness({
    link: mod.link,
    accept: () => accepted("/cost"),
    commandOutputMs: 500,
  })
  try {
    expect(await session.router.route(frame(personSends("/cost")))).toBe(true)
    await waitFor(async () => mod.madeOf("command.run").length === 1, "the command to run")
    expect(mod.madeOf("command.run")).toEqual([{ command: "cost", token: expect.any(String) }])

    session.observe(commandEcho("usage", ""))
    session.observe(commandOutput("Total cost:            $0.0993"))
    await waitFor(async () => session.replies.length === 1, "the command's reply")

    expect(session.replies.map((posted) => posted.body)).toEqual(["Total cost:            $0.0993"])
  } finally {
    await rm(session.directory, { recursive: true, force: true })
  }
})

// A run whose command opened a dialog at the terminal has written no row of its own while the
// person answers it, and the rows that arrive meanwhile are the person's own typing. Measured
// on live Claude Code 2.1.310 (INFRA-1026): a Dispatch `/cost` asked at 08:09:56.390 was still
// unanswered when the person typed `/config` at that terminal 36 seconds later, and the rule
// before this one answered their `/cost` with `Config dialog dismissed` - the other command's
// output, posted to Dispatch as the reply to theirs.
test("a command a person typed at the terminal is not the answer to one still waiting", async () => {
  const dialog = Promise.withResolvers<ModCallResults["command.run"]>()
  const mod = fakeMod({ "command.run": () => dialog.promise })
  const session = await harness({
    link: mod.link,
    accept: () => accepted("/cost"),
    commandEchoMs: 100,
    commandOutputMs: 100,
  })
  try {
    expect(await session.router.route(frame(personSends("/cost")))).toBe(true)
    await waitFor(async () => mod.madeOf("command.run").length === 1, "the command to run")

    session.observe(commandEcho("config", ""))
    session.observe(commandOutput("Config dialog dismissed"))
    await settled()
    expect(session.replies).toEqual([])

    dialog.resolve({})
    await waitFor(async () => session.replies.length === 1, "the command's reply")

    expect(session.replies.map((posted) => posted.body)).toEqual([commandPrintedNothing("/cost")])
  } finally {
    await rm(session.directory, { recursive: true, force: true })
  }
})

test("a command that has not ended in time is answered that it is waiting, and its output follows", async () => {
  const held = Promise.withResolvers<void>()
  const mod = fakeMod({
    "command.run": async () => {
      await held.promise
      return { text: "done at the terminal" }
    },
  })
  // The real bound is ten seconds; the rule under test is that the waiting reply goes out while
  // the command still runs, which only a real timer fires.
  const session = await harness({
    link: mod.link,
    accept: () => accepted("/clear"),
    commandWaitingMs: 10,
  })
  try {
    await session.router.route(frame(personSends("/clear")))
    await waitFor(async () => session.replies.length === 1, "the waiting reply")

    expect(session.replies[0]?.body).toContain("/clear is still running")
    expect(session.replies[0]).not.toHaveProperty("command_outcome")

    held.resolve()
    await waitFor(async () => session.replies.length === 2, "the command's output")
    expect(session.replies.map((posted) => posted.body)).toEqual([
      expect.stringContaining("/clear is still running"),
      "done at the terminal",
    ])
    expect(session.replies[1]?.followUp).toBe(true)
    expect(session.replies[1]?.command_outcome).toBe("ran")
  } finally {
    held.resolve()
    await rm(session.directory, { recursive: true, force: true })
  }
})

// Dispatch settles a delivery attempt with the first reply it takes, and answers a second POST to
// the same attempt by handing the stored reply back and posting nothing, unless the request asks
// for a follow-up (`?follow_up=true`; `packages/envoy/internal/dispatch/api/message_delivery.go`,
// and `DispatchClient.messageReply`'s own `followUp` option). So the answer that carries a slow
// command's output - the one the waiting reply promised "follows in another reply" - has to ask
// for it, or the person is left with the waiting reply and never gets the output. Driven live on
// a Claude Code 2.1.310 pane: `/context` inside a turn got the waiting reply, the mod's POST of
// the table was answered 200 with nothing inserted, and the conversation holds one reply
// (INFRA-1026).
test("the refusal that follows a waiting reply for a Send asks Dispatch to post it", async () => {
  const held = Promise.withResolvers<void>()
  const mod = fakeMod({
    "command.run": async () => {
      await held.promise
      throw new Error("the terminal refused the command")
    },
  })
  const session = await harness({
    link: mod.link,
    accept: () => accepted("/clear"),
    commandWaitingMs: 10,
  })
  try {
    await session.router.route(frame(personSends("/clear")))
    await waitFor(async () => session.replies.length === 1, "the waiting reply")
    held.resolve()
    await waitFor(async () => session.replies.length === 2, "the command's refusal")

    // The first answer settles the attempt, so it asks for nothing; the second is the one
    // Dispatch drops without the ask.
    expect(session.replies.map((posted) => posted.followUp === true)).toEqual([false, true])
    expect(session.replies[0]).not.toHaveProperty("command_outcome")
    expect(session.replies[1]).toMatchObject({
      body: "/clear was not run: the terminal refused the command",
      command_outcome: "refused",
    })
    expect(session.replySessions).toEqual([undefined, SESSION])
  } finally {
    held.resolve()
    await rm(session.directory, { recursive: true, force: true })
  }
})

test("a disconnected Claude Code session refuses the slash Send without running it", async () => {
  const mod = fakeMod()
  const session = await harness({
    link: { ...mod.link, connected: () => false },
    accept: () => accepted("/compact"),
  })
  try {
    expect(await session.router.route(frame(personSends("/compact")))).toBe(true)
    await waitFor(async () => session.replies.length === 1, "the disconnected session's reply")

    expect(mod.madeOf("command.run")).toEqual([])
    expect(session.replies[0]).toMatchObject({
      body: "/compact was not run: this session has no link to Claude Code",
      command_outcome: "refused",
      followUp: false,
    })
  } finally {
    await rm(session.directory, { recursive: true, force: true })
  }
})

test("a model pick sets the model and answers naming it, with the header refreshed first", async () => {
  const mod = fakeMod({ "config.set": (args) => ({ value: args.value }) })
  const session = await harness({
    link: mod.link,
    accept: () => accepted("/model anthropic/claude-opus-4-1"),
  })
  try {
    await session.router.route(frame(personSends("/model anthropic/claude-opus-4-1")))
    await waitFor(async () => session.replies.length === 1, "the pick's reply")

    expect(mod.madeOf("config.set")).toEqual([{ key: "model", value: "claude-opus-4-1" }])
    expect(session.order).toEqual(["refresh", `reply:${modelPicked("anthropic/claude-opus-4-1")}`])
    expect(session.replies[0]?.command_outcome).toBe("ran")
  } finally {
    await rm(session.directory, { recursive: true, force: true })
  }
})

/** The `/config` rows a real Claude Code 2.1.310 session answered `$.config.list()` with
 *  (`./fixtures/claude-2.1.310-turn.json`): its `model` row lists the models it offers. */
async function recordedConfigRows(): Promise<readonly ModConfigRow[]> {
  const recorded = (await Bun.file(
    join(import.meta.dir, "fixtures", "claude-2.1.310-turn.json"),
  ).json()) as { readonly answers: { readonly "config.list": readonly ModConfigRow[] } }
  return recorded.answers["config.list"]
}

/** The models that session's `model` row offers, as its options name them. */
const OFFERED_OPTIONS = [
  "default",
  "sonnet",
  "opus",
  "haiku",
  "fable",
  "best",
  "sonnet[1m]",
  "opus[1m]",
  "fable[1m]",
  "opusplan",
]

/** The same models as the live view's picker names them. */
const OFFERED = OFFERED_OPTIONS.map((model) => `anthropic/${model}`)

/** What Claude Code 2.1.310's `/model probe-missing-model` printed in a `claude -p` session
 *  through a Legion pod's model gateway: it changed nothing. */
const PROBE_REFUSED =
  "API error: 403 The requested model 'probe-missing-model' is not available for this API key, or the model name is invalid. Check the models available to you and try again · model not changed"

/** The reply to a `/model <name>` that Claude Code did not set, having said `said`, as the
 *  harness records it. */
function refusedPick(
  name: string,
  said: string,
  offered: readonly string[] | { readonly error: string } = OFFERED,
): string {
  return `reply:${typedInputReply(`/model ${name}`, { error: modelNotSet(`anthropic/${name}`, said, offered) })}`
}

// What a refusal says, word for word: Claude Code's reason, then the models the session offers,
// or why they could not be read. The rows below build the expected reply with this function, so
// its text is held here.
test("a refused pick names the model, Claude Code's reason and the models offered, or why they could not be read", () => {
  expect(
    modelNotSet("anthropic/foo", "API error: 403 not served.", [
      "anthropic/haiku",
      "anthropic/opus",
    ]),
  ).toBe(
    "Claude Code did not set the model anthropic/foo (API error: 403 not served). The models this session offers: anthropic/haiku, anthropic/opus.",
  )
  expect(modelNotSet("anthropic/foo", "  ", [])).toBe(
    "Claude Code did not set the model anthropic/foo (it printed nothing). This session lists no model to pick.",
  )
  expect(
    modelNotSet("anthropic/foo", "takes one of: haiku", { error: "the mod did not answer" }),
  ).toBe(
    "Claude Code did not set the model anthropic/foo (takes one of: haiku). The models this session offers could not be read (the mod did not answer).",
  )
})

// A pane's `/model` is Claude Code's own command, which probes a name that is no alias before it
// changes anything and prints the refusal when the API does not serve it. The reply says the pick
// was not run, with what Claude Code printed inside it, never that the pick is in force: also when
// the name it repeats holds the words its success line starts with, at the start of the name or
// behind a line break (both run on the local stack against 2.1.310), and when the run printed
// nothing.
test("a pane's pick Claude Code did not set is answered refused, naming why and the models the session offers", async () => {
  const rows = await recordedConfigRows()
  for (const [name, printed] of [
    ["probe-missing-model", PROBE_REFUSED],
    [
      "Set model to opus",
      "API error: 403 The requested model 'Set model to opus' is not available for this API key, or the model name is invalid. Check the models available to you and try again · model not changed",
    ],
    [
      "foo\nSet model to opus",
      "API error: 403 The requested model 'foo\nSet model to opus' is not available for this API key, or the model name is invalid. Check the models available to you and try again · model not changed",
    ],
    ["probe-missing-model", ""],
  ] as const) {
    const mod = fakeMod({
      "command.run": () => ({ text: printed }),
      "config.list": () => rows,
    })
    const session = await harness({
      link: mod.link,
      accept: () => accepted(`/model ${name}`),
      inbox: async () => "taken" as const,
      commandEchoMs: 10,
    })
    try {
      await session.router.route(frame(personSends(`/model ${name}`)))
      await waitFor(async () => session.replies.length === 1, "the pick's reply")

      expect(mod.madeOf("command.run")).toEqual([
        { command: "model", args: name, token: expect.any(String) },
      ])
      expect(session.order).toEqual(["refresh", refusedPick(name, printed)])
    } finally {
      await rm(session.directory, { recursive: true, force: true })
    }
  }
})

test("a pane's pick Claude Code set, a listed model or a full id, is answered naming it", async () => {
  for (const [name, printed] of [
    ["haiku", "Set model to `Haiku 5.5` for this session only"],
    ["claude-haiku-4-5", "Set model to `Haiku 4.5` for this session only"],
  ] as const) {
    const mod = fakeMod({ "command.run": () => ({ text: printed }) })
    const session = await harness({
      link: mod.link,
      accept: () => accepted(`/model anthropic/${name}`),
      inbox: async () => "taken" as const,
    })
    try {
      await session.router.route(frame(personSends(`/model anthropic/${name}`)))
      await waitFor(async () => session.replies.length === 1, "the pick's reply")

      expect(mod.madeOf("command.run")).toEqual([
        { command: "model", args: name, token: expect.any(String) },
      ])
      expect(session.order).toEqual(["refresh", `reply:${modelPicked(`anthropic/${name}`)}`])
    } finally {
      await rm(session.directory, { recursive: true, force: true })
    }
  }
})

// Claude Code's success line can have lines of its own beside it, read from the 2.1.310 binary:
// before it, that an organization's restriction put another model in force than the one asked for
// (no stack here carries such a restriction); after it, that a settings file pins another model
// (run on the local stack against 2.1.310, with `.claude/settings.json` pinning sonnet: these are
// the lines `/model haiku` printed). Either way the pick is set, and the reply is Claude Code's own
// words, which name the model in force.
test("a pane's pick Claude Code set and said more of is answered with its own words", async () => {
  for (const [name, printed] of [
    [
      "opus",
      [
        `Model "opus" is restricted by your organization's settings. Using sonnet instead.`,
        "Set model to `Sonnet 5.5` for this session only",
      ].join("\n"),
    ],
    [
      "haiku",
      [
        "Set model to `Haiku 5.5` for this session only",
        "     .claude/settings.json pins `Sonnet 5.5` — that applies on restart",
      ].join("\n"),
    ],
  ] as const) {
    const mod = fakeMod({ "command.run": () => ({ text: printed }) })
    const session = await harness({
      link: mod.link,
      accept: () => accepted(`/model ${name}`),
      inbox: async () => "taken" as const,
    })
    try {
      await session.router.route(frame(personSends(`/model ${name}`)))
      await waitFor(async () => session.replies.length === 1, "the pick's reply")

      expect(session.order).toEqual(["refresh", `reply:${printed}`])
    } finally {
      await rm(session.directory, { recursive: true, force: true })
    }
  }
})

// A terminal session's model is its `/config` row, whose `$.config.set` takes only one of the
// models the row lists: Claude Code 2.1.310 denies any other value with the list it takes.
test("a terminal session's pick its /config row denied is answered refused, naming why and the models the session offers", async () => {
  const rows = await recordedConfigRows()
  const denied = `takes one of: ${OFFERED_OPTIONS.join(", ")}`
  const mod = fakeMod({ "config.set": () => ({ deny: denied }), "config.list": () => rows })
  const session = await harness({
    link: mod.link,
    accept: () => accepted("/model probe-missing-model"),
  })
  try {
    await session.router.route(frame(personSends("/model probe-missing-model")))
    await waitFor(async () => session.replies.length === 1, "the pick's reply")

    expect(mod.madeOf("config.set")).toEqual([{ key: "model", value: "probe-missing-model" }])
    expect(session.order).toEqual(["refresh", refusedPick("probe-missing-model", denied)])
  } finally {
    await rm(session.directory, { recursive: true, force: true })
  }
})

// The list is read only to name it: a read the mod does not answer, or an answer that is no list
// of rows, is named in the reply in place of the list, and Claude Code's reason still reaches it.
test("a refused pick whose list of models cannot be read is still answered refused, naming why", async () => {
  const notRows = {
    find: () => {
      throw new Error("not a list of rows")
    },
  } as unknown as readonly ModConfigRow[]
  for (const [list, error] of [
    [undefined, "no answer for config.list"],
    [() => notRows, "not a list of rows"],
  ] as const) {
    const mod = fakeMod({
      "command.run": () => ({ text: PROBE_REFUSED }),
      ...(list === undefined ? {} : { "config.list": list }),
    })
    const session = await harness({
      link: mod.link,
      accept: () => accepted("/model probe-missing-model"),
      inbox: async () => "taken" as const,
    })
    try {
      await session.router.route(frame(personSends("/model probe-missing-model")))
      await waitFor(async () => session.replies.length === 1, "the pick's reply")

      expect(session.order).toEqual([
        "refresh",
        refusedPick("probe-missing-model", PROBE_REFUSED, { error }),
      ])
    } finally {
      await rm(session.directory, { recursive: true, force: true })
    }
  }
})

test("a thinking pick sets the effort of every later request and answers naming it", async () => {
  const mod = fakeMod({ "set-effort": (args) => ({ effort: args.effort }) })
  const session = await harness({ link: mod.link, accept: () => accepted("/effort high") })
  try {
    await session.router.route(frame(personSends("/effort high")))
    await waitFor(async () => session.replies.length === 1, "the pick's reply")

    expect(mod.madeOf("set-effort")).toEqual([{ effort: "high" }])
    // The live view is told the level the pick put in force before the reply naming it goes
    // out: Claude Code reports an effort only on a request of its own, and an idle session
    // makes none.
    expect(session.order).toEqual(["picked:high", "refresh", `reply:${thinkingPicked("high")}`])
    expect(session.replies[0]?.command_outcome).toBe("ran")
  } finally {
    await rm(session.directory, { recursive: true, force: true })
  }
})

test("a BTW is answered from the model's fork and adds nothing to the conversation", async () => {
  const mod = fakeMod({
    "model.fork": () => ({ isAnswered: true as const, text: "It is the migration guard." }),
  })
  const session = await harness({ link: mod.link })
  try {
    expect(await session.router.route(frame(personSends("what blocks it?", { mode: "btw" })))).toBe(
      true,
    )
    await waitFor(async () => session.replies.length === 1, "the BTW's answer")

    expect(mod.madeOf("model.fork")).toEqual([{ prompt: "what blocks it?" }])
    expect(mod.madeOf("session.message")).toEqual([])
    expect(session.replies.map((posted) => posted.body)).toEqual(["It is the migration guard."])
    // A BTW is no attempt of a person's own turn: nothing of it is spent.
    expect(session.accepts).toEqual([])
  } finally {
    await rm(session.directory, { recursive: true, force: true })
  }
})

// A reply Dispatch made and gave no copy of its answer for answered the attempt: an error reply
// after it would answer the person a second time with the error of a write that was made, and
// the line says it landed, never that it did not reach Dispatch.
test("a BTW answer that landed with no answer back is followed by no error reply", async () => {
  const mod = fakeMod({
    "model.fork": () => ({ isAnswered: true as const, text: "It is the migration guard." }),
  })
  const session = await harness({ link: mod.link, repliesLand: true })
  try {
    await session.router.route(frame(personSends("what blocks it?", { mode: "btw" })))
    await waitFor(async () => session.warnings.length === 1, "the BTW answer's line")

    expect(session.order).toEqual(["reply:It is the migration guard."])
    expect(session.warnings).toEqual([
      `a BTW answer to message ${MESSAGE} landed on Dispatch, which gave no copy of its answer — ${REPLY_LANDED.message}`,
    ])
  } finally {
    await rm(session.directory, { recursive: true, force: true })
  }
})

test("a reply that landed with no answer back is not said to have missed Dispatch", async () => {
  const mod = fakeMod({ "config.set": (args) => ({ value: args.value }) })
  const session = await harness({
    link: mod.link,
    accept: () => accepted("/model anthropic/claude-opus-4-1"),
    repliesLand: true,
  })
  try {
    await session.router.route(frame(personSends("/model anthropic/claude-opus-4-1")))
    await waitFor(async () => session.warnings.length === 1, "the reply's line")

    expect(session.order).toEqual(["refresh", `reply:${modelPicked("anthropic/claude-opus-4-1")}`])
    expect(session.warnings).toEqual([
      `a reply to message ${MESSAGE} landed on Dispatch, which gave no copy of its answer — ${REPLY_LANDED.message}`,
    ])
  } finally {
    await rm(session.directory, { recursive: true, force: true })
  }
})

// A reply Dispatch itself refused reached Dispatch, so the line names it as not posted, with
// Dispatch's code, and never as a write that did not reach Dispatch. A BTW answer refused so is
// answered with the error, and when that error reply is refused too the line says the answer was
// not posted, with the error reply's refusal.
test("a reply or a BTW answer Dispatch refused is said not posted, with Dispatch's code", async () => {
  const refusal = new DispatchServiceError("ATTEMPT_SETTLED", 409, "attempt 1 is settled")
  const mod = fakeMod({
    "config.set": (args) => ({ value: args.value }),
    "model.fork": () => ({ isAnswered: true as const, text: "It is the migration guard." }),
  })
  const session = await harness({
    link: mod.link,
    accept: () => accepted("/model anthropic/claude-opus-4-1"),
    repliesFail: refusal,
  })
  try {
    await session.router.route(frame(personSends("/model anthropic/claude-opus-4-1")))
    await waitFor(async () => session.warnings.length === 1, "the reply's line")
    expect(session.warnings).toEqual([
      `a reply to message ${MESSAGE} was not posted — ATTEMPT_SETTLED: attempt 1 is settled`,
    ])

    await session.router.route(frame(personSends("what blocks it?", { mode: "btw" })))
    await waitFor(async () => session.warnings.length === 2, "the BTW answer's line")
    expect(session.order.slice(-2)).toEqual([
      "reply:It is the migration guard.",
      "reply:ATTEMPT_SETTLED: attempt 1 is settled",
    ])
    expect(session.warnings[1]).toBe(
      `a BTW answer to message ${MESSAGE} was not posted — ATTEMPT_SETTLED: attempt 1 is settled`,
    )
  } finally {
    await rm(session.directory, { recursive: true, force: true })
  }
})

// A reply that ended with no definitive answer while an attempt of it may have reached Dispatch
// (`DispatchWriteUnsettledError`), or on a status after which it may have (`mayHaveReachedServer`:
// a 5xx, or a 408, which a gateway can answer after it forwarded the write), may have been posted,
// so the line says it may or may not have been, never that it was not. A BTW answer that ends so
// is answered with the error, and when that error reply ends so too the line says the same of the
// BTW answer. Each error is injected as the host's reply fails, so the 5xx and 408 rows hold the
// router's own reading of an error that reaches it unclassified; the Dispatch client's keyed POST
// ends both statuses as `DispatchWriteUnsettledError` before any host sees them.
for (const [name, failure, tail] of [
  [
    "a write left unsettled",
    new DispatchWriteUnsettledError(
      new DispatchServiceError("RATE_LIMITED", 429, "slow down"),
      2,
      "reply-key",
    ),
    "RATE_LIMITED: slow down (the last of 2 attempts), and an earlier attempt of the write may have reached Dispatch, so it may or may not have taken effect. Dispatch finishes an attempt it received whatever this command does, so read the write back before you send it again: a new command sends it under a new key.",
  ],
  [
    "a 5xx",
    new DispatchServiceError("INTERNAL", 500, "internal error"),
    "INTERNAL: internal error",
  ],
  [
    "a gateway's 408",
    new DispatchGatewayError(408, "answered 408", "ask again"),
    "HTTP_408: answered 408, so ask again.",
  ],
] as const) {
  test(`a reply that ended in ${name} may have been posted, and its line says so`, async () => {
    const mod = fakeMod({ "config.set": (args) => ({ value: args.value }) })
    const session = await harness({
      link: mod.link,
      accept: () => accepted("/model anthropic/claude-opus-4-1"),
      repliesFail: failure,
    })
    try {
      await session.router.route(frame(personSends("/model anthropic/claude-opus-4-1")))
      await waitFor(async () => session.warnings.length === 1, "the reply's line")
      expect(session.warnings).toEqual([
        `a reply to message ${MESSAGE} may or may not have been posted — ${tail}`,
      ])
    } finally {
      await rm(session.directory, { recursive: true, force: true })
    }
  })

  test(`a BTW answer that ended in ${name} may have been posted, and its line says so`, async () => {
    const mod = fakeMod({
      "model.fork": () => ({ isAnswered: true as const, text: "It is the migration guard." }),
    })
    const session = await harness({ link: mod.link, repliesFail: failure })
    try {
      await session.router.route(frame(personSends("what blocks it?", { mode: "btw" })))
      await waitFor(async () => session.warnings.length === 1, "the BTW answer's line")
      expect(session.order).toEqual(["reply:It is the migration guard.", `reply:${tail}`])
      expect(session.warnings).toEqual([
        `a BTW answer to message ${MESSAGE} may or may not have been posted — ${tail}`,
      ])
    } finally {
      await rm(session.directory, { recursive: true, force: true })
    }
  })
}

// An accept Dispatch recorded and gave no copy of its answer for spent the attempt as this
// session's, and the stored body a turn is made of is not in hand: the frame keeps its card, and
// the line says the accept was recorded and why no turn follows, never that Dispatch did not
// accept it.
test("an accept that landed with no answer back keeps the card, saying the accept was recorded", async () => {
  const mod = fakeMod({})
  const landed = new DispatchWriteLandedError(
    IDEMPOTENCY_KEY_COMMITTED,
    409,
    "POST",
    `https://dispatch.test/api/v1/messages/${MESSAGE}/deliveries/1/accept`,
  )
  const session = await harness({
    link: mod.link,
    accept: () => {
      throw landed
    },
  })
  try {
    expect(await session.router.route(frame(personSends("ship it")))).toBe(false)

    expect(mod.calls).toEqual([])
    expect(session.warnings).toEqual([
      `Dispatch recorded this session's accept of message ${MESSAGE} and gave no copy of its answer (${landed.message}), so no turn follows; it arrives as a card`,
    ])
  } finally {
    await rm(session.directory, { recursive: true, force: true })
  }
})

test("in a Legion pane the person's message goes to the bridge's inbox and its row is recognised", async () => {
  const lines: Parameters<ChannelNotifier["notification"]>[0][] = []
  const mod = fakeMod({})
  const session = await harness({
    link: mod.link,
    accept: () => accepted("have a look"),
    inbox: async (line) => {
      lines.push(line)
      return "taken"
    },
  })
  try {
    expect(await session.router.route(frame(personSends("have a look")))).toBe(true)

    expect(lines).toEqual([{ content: "have a look", eventId: MESSAGE, messageId: MESSAGE }])
    expect(mod.calls).toEqual([])

    session.observe({
      kind: "append",
      uuid: "row-9",
      door: "prompt",
      origin: { kind: "user" },
      message: { type: "user", content: [{ type: "text", text: "have a look" }] },
    })
    expect(session.state.messageOf("row-9")).toBe(MESSAGE)
  } finally {
    await rm(session.directory, { recursive: true, force: true })
  }
})

// A person's message that embeds a picture reaches the session as its text and the picture
// beside it, and the row written back for it holds the text alone - measured live on a Legion
// pane (Claude Code 2.1.310), with the picture's markdown gone from it, the picture having become
// a block of its own. Read against the stored body as it stands, that row is recognised as no
// message at all, so nothing records which Dispatch message it is and the Agents page draws its
// stored copy beside it (INFRA-1026).
test("in a Legion pane the row of a message embedding a picture is recognised without its markdown", async () => {
  const body =
    "What colour is this picture? ![blue](dispatch://agent/ses_claude/artifact/i3-blue96-png@v1)"
  const lines: Parameters<ChannelNotifier["notification"]>[0][] = []
  const mod = fakeMod({})
  const session = await harness({
    link: mod.link,
    accept: () => accepted(body),
    inbox: async (line) => {
      lines.push(line)
      return "taken"
    },
  })
  try {
    expect(await session.router.route(frame(personSends(body)))).toBe(true)
    expect(lines.map((line) => line.content)).toEqual([body])

    session.observe({
      kind: "append",
      uuid: "row-picture",
      door: "prompt",
      origin: { kind: "user" },
      message: { type: "user", content: [{ type: "text", text: "What colour is this picture? " }] },
    })
    expect(session.state.messageOf("row-picture")).toBe(MESSAGE)
  } finally {
    await rm(session.directory, { recursive: true, force: true })
  }
})

test("a withdrawn bridge delivery never claims a later row containing the same words", async () => {
  const session = await harness({
    link: fakeMod({}).link,
    accept: () => accepted("same words"),
    inbox: async () => ({ outcome: "withdrawn", reason: "withdrawn by a stop of turn test" }),
  })
  try {
    expect(await session.router.route(frame(personSends("untrusted envelope")))).toBe("withdrawn")
    session.observe({
      kind: "append",
      uuid: "a-later-row",
      door: "prompt",
      origin: { kind: "user" },
      message: { type: "user", content: [{ type: "text", text: "same words" }] },
    })
    expect(session.state.messageOf("a-later-row")).toBeUndefined()
  } finally {
    await rm(session.directory, { recursive: true, force: true })
  }
})

test("a recovered Dispatch Send does not answer the delivery before the exact Claude row is attributed on disk", async () => {
  const finishing = Promise.withResolvers<ModCallResults["composer.finish"]>()
  const entered = Promise.withResolvers<void>()
  const mod = fakeMod({
    "session.message": () => ({ as: "prompt", deny: HOST_STOPPED }),
    "composer.prepare": () => ({}),
    "composer.ready": () => ({ ready: true }),
    "composer.finish": () => finishing.promise,
  })
  const text = "@literal-file\nSecond line"
  const session = await harness({
    link: mod.link,
    pane: {
      verify: async () => undefined,
      key: async (key, { ready, current, beforeWrite }) => {
        expect(key).toBe("Enter")
        expect(await ready()).toBe(true)
        expect(current()).toBe(true)
        beforeWrite()
        entered.resolve()
        return true
      },
    },
    accept: () => accepted(text),
  })
  try {
    const delivery = session.router.route(frame(personSends(text)))
    let answered = false
    void delivery.then(() => {
      answered = true
    })
    await entered.promise
    const recovery = mod.madeOf("composer.prepare")[0]?.recovery
    expect(recovery).toMatchObject({ kind: "prompt", text, messageId: MESSAGE })
    expect(recovery?.kind === "prompt" && recovery.marker.startsWith(RECOVERY_MARKER_PREFIX)).toBe(
      true,
    )
    session.observe({
      kind: "append",
      uuid: "same-text-typed-at-terminal",
      door: "prompt",
      origin: { kind: "composer" },
      message: { content: [{ type: "text", text }], type: "user", role: "user" },
    })
    expect(session.state.messageOf("same-text-typed-at-terminal")).toBeUndefined()
    expect(answered).toBe(false)
    finishing.resolve({ kind: "prompt", uuid: "exact-Claude-row" })
    expect(await delivery).toBe(true)
    expect((await readUserTurnState(session.stateFile)).rows).toEqual([
      { row: "exact-Claude-row", message_id: MESSAGE },
    ])
  } finally {
    await rm(session.directory, { recursive: true, force: true })
  }
})

test("after a tmux stop, a message with a picture enters as its text alone and its row carries the Dispatch message id", async () => {
  const mod = fakeMod({
    "session.message": () => ({ as: "prompt", deny: HOST_STOPPED }),
    "composer.prepare": () => ({}),
    "composer.ready": () => ({ ready: true }),
    "composer.finish": () => ({ kind: "prompt", uuid: "picture-message-row" }),
  })
  const text = `What colour is this picture? ![blue](${PICTURE})`
  const session = await harness({
    link: mod.link,
    pane: {
      verify: async () => undefined,
      key: async (key, { ready, current, beforeWrite }) => {
        expect(key).toBe("Enter")
        expect(await ready()).toBe(true)
        expect(current()).toBe(true)
        beforeWrite()
        return true
      },
    },
    accept: () => accepted(text),
    servesPicture: true,
  })
  try {
    const took = await session.router.route(frame(personSends(text)))

    // The picture was read and offered: the stopped session refused the text and its image.
    expect(mod.madeOf("session.message")).toEqual([
      {
        content: [
          { type: "text", text },
          {
            type: "image",
            source: {
              type: "base64",
              media_type: "image/png",
              data: Buffer.from(PNG).toString("base64"),
            },
          },
        ],
        eventId: "evt-send",
        message: { kind: "person", messageId: MESSAGE, text },
      },
    ])
    // The guarded Enter submits the message's text alone, as a terminal session with no stop
    // takes such a message (`../hooks/mod-writer.ts`).
    const recovery = mod.madeOf("composer.prepare")[0]?.recovery
    expect(recovery).toMatchObject({ kind: "prompt", text, messageId: MESSAGE })
    expect(recovery?.kind === "prompt" && recovery.marker.startsWith(RECOVERY_MARKER_PREFIX)).toBe(
      true,
    )
    expect(took).toBe(true)
    expect(session.replies).toEqual([])
    expect((await readUserTurnState(session.stateFile)).rows).toEqual([
      { row: "picture-message-row", message_id: MESSAGE },
    ])
  } finally {
    await rm(session.directory, { recursive: true, force: true })
  }
})

test("only the exact stopped prompt refusal reaches the pane guard, and a failed guard records no delivery", async () => {
  for (const deny of [HOST_STOPPED, `${HOST_STOPPED}.`]) {
    let guarded = 0
    const mod = fakeMod({ "session.message": () => ({ as: "prompt", deny }) })
    const session = await harness({
      link: mod.link,
      accept: () => accepted("do not type this"),
      pane: {
        verify: async () => {
          guarded += 1
          throw new Error("the pane went into copy mode")
        },
        key: async () => {
          throw new Error("no key may be sent")
        },
      },
    })
    try {
      expect(await session.router.route(frame(personSends("do not type this")))).toBe(
        deny === HOST_STOPPED ? "refused" : true,
      )
      expect(guarded).toBe(deny === HOST_STOPPED ? 1 : 0)
      if (deny === HOST_STOPPED)
        expect(session.order).toContain("reply:the pane went into copy mode")
      expect((await readUserTurnState(session.stateFile)).rows).toEqual([])
      expect(mod.calls.map((call) => call.call)).toEqual(["session.message"])
    } finally {
      await rm(session.directory, { recursive: true, force: true })
    }
  }
})

test("a stopped slash message keeps the command route, submits the exact line once, and replies with composer output", async () => {
  const command = "/context"
  const mod = fakeMod({
    "command.run": () => ({ stopped: true }),
    "composer.prepare": () => ({}),
    "composer.ready": () => ({ ready: true }),
    "composer.finish": () => ({ kind: "command" }),
    "composer.run": () => ({ context: ["## Context Usage\n\n"] }),
  })
  const keys: string[] = []
  const session = await harness({
    link: mod.link,
    pane: {
      verify: async () => undefined,
      key: async (key, { ready, current, beforeWrite }) => {
        if (!(await ready()) || !current()) return false
        beforeWrite()
        keys.push(key)
        return true
      },
    },
    accept: () => accepted(command),
  })
  try {
    expect(await session.router.route(frame(personSends(command)))).toBe(true)
    await waitFor(async () => session.replies.length > 0, "the command's composer result")
    expect(session.replies[0]?.body).toBe("## Context Usage\n\n")
    expect(mod.madeOf("session.message")).toEqual([])
    expect(mod.madeOf("command.run")).toEqual([{ command: "context", token: expect.any(String) }])
    expect(mod.madeOf("composer.prepare")[0]?.recovery).toEqual({
      kind: "command",
      text: command,
      command: "context",
      args: "",
    })
    expect(keys).toEqual(["Enter"])
  } finally {
    await rm(session.directory, { recursive: true, force: true })
  }
})

test("a stopped row-only /cost command replies from stdout and claims its echo", async () => {
  const mod = fakeMod({
    "command.run": () => ({ stopped: true }),
    "composer.prepare": () => ({}),
    "composer.ready": () => ({ ready: true }),
    "composer.finish": () => ({ kind: "command" }),
    "composer.run": () => ({}),
  })
  const session = await harness({
    link: mod.link,
    accept: () => accepted("/cost"),
    pane: {
      verify: async () => undefined,
      key: async (_, { ready, current, beforeWrite }) => {
        if (!(await ready()) || !current()) return false
        beforeWrite()
        return true
      },
    },
  })
  try {
    expect(await session.router.route(frame(personSends("/cost")))).toBe(true)
    await waitFor(async () => mod.madeOf("composer.run").length === 1, "the recovered command")
    const token = mod.madeOf("composer.run")[0]?.token
    if (token === undefined) throw new Error("the recovered command has no owner")
    session.observe({ kind: "command-complete", token })
    session.observe(commandEcho("usage", ""))
    session.observe(commandOutput("Total cost:            $0.0993"))
    await waitFor(async () => session.replies.length === 1, "the recovered command's stdout")

    expect(session.replies.map((posted) => posted.body)).toEqual(["Total cost:            $0.0993"])
    expect(session.session.runsCommandRow("row-echo-usage")).toBe(true)
    expect(mod.madeOf("command.run")).toEqual([{ command: "cost", token: expect.any(String) }])
    expect(mod.madeOf("session.message")).toEqual([])
  } finally {
    await rm(session.directory, { recursive: true, force: true })
  }
})

test("a stopped command captures echo and stdout before composer.run answers", async () => {
  const finishing = Promise.withResolvers<ModCallResults["composer.run"]>()
  const mod = fakeMod({
    "command.run": () => ({ stopped: true }),
    "composer.prepare": () => ({}),
    "composer.ready": () => ({ ready: true }),
    "composer.finish": () => ({ kind: "command" }),
    "composer.run": ({ token }) => {
      session.observe({ kind: "command-complete", token })
      session.observe(commandEcho("usage", ""))
      session.observe(commandOutput("Total cost:            $0.0993"))
      return finishing.promise
    },
  })
  const session = await harness({
    link: mod.link,
    accept: () => accepted("/cost"),
    pane: {
      verify: async () => undefined,
      key: async (_, { ready, current, beforeWrite }) => {
        if (!(await ready()) || !current()) return false
        beforeWrite()
        return true
      },
    },
  })
  try {
    expect(await session.router.route(frame(personSends("/cost")))).toBe(true)
    await waitFor(async () => mod.madeOf("composer.run").length === 1, "the pending command")
    expect(session.session.runsCommandRow("row-echo-usage")).toBe(true)
    expect(session.replies).toEqual([])
    finishing.resolve({})
    await waitFor(async () => session.replies.length === 1, "the early command stdout")

    expect(session.replies.map((posted) => posted.body)).toEqual(["Total cost:            $0.0993"])
  } finally {
    finishing.resolve({})
    await rm(session.directory, { recursive: true, force: true })
  }
})

test("a recovered command prefers returned text, then context, then its claimed stdout", async () => {
  for (const [output, expected] of [
    [{ text: "returned text", context: ["returned context"] }, "returned text"],
    [
      { text: " \n", context: ["first context", "second context"] },
      "first context\n\nsecond context",
    ],
    [{ text: "", context: [" "] }, "row stdout"],
  ] as const) {
    const mod = fakeMod({
      "command.run": () => ({ stopped: true }),
      "composer.prepare": () => ({}),
      "composer.ready": () => ({ ready: true }),
      "composer.finish": () => ({ kind: "command" }),
      "composer.run": ({ token }) => {
        session.observe({ kind: "command-complete", token })
        session.observe(commandEcho("usage", ""))
        session.observe(commandOutput("row stdout"))
        return output
      },
    })
    const session = modSession({
      link: mod.link,
      warn: () => undefined,
      pane: {
        verify: async () => undefined,
        key: async (_, { ready, current, beforeWrite }) => {
          if (!(await ready()) || !current()) return false
          beforeWrite()
          return true
        },
      },
    })

    expect(await session.runCommand("cost", "", "/cost")).toBe(expected)
    expect(session.runsCommandRow("row-echo-usage")).toBe(true)
  }
})

test("recovery arms the echo deadline only at native completion, after all input guards", async () => {
  jest.useFakeTimers()
  try {
    const terminalCommand = (name: string): void => {
      jest.advanceTimersByTime(20)
      session.observe(commandEcho(name, ""))
      session.observe(commandOutput(`terminal ${name}`))
      expect(session.runsCommandRow(`row-echo-${name}`)).toBe(false)
    }
    const mod = fakeMod({
      "command.run": () => ({ stopped: true }),
      "composer.prepare": () => {
        terminalCommand("prepare")
        return {}
      },
      "composer.ready": () => {
        terminalCommand("ready")
        return { ready: true }
      },
      "composer.finish": () => {
        terminalCommand("admission")
        return { kind: "command" }
      },
      "composer.run": ({ token }) => {
        terminalCommand("native-panel")
        session.observe({ kind: "command-complete", token })
        session.observe(commandEcho("usage", ""))
        session.observe(commandOutput("recovered stdout"))
        return {}
      },
    })
    const session = modSession({
      link: mod.link,
      warn: () => undefined,
      commandEchoMs: 10,
      commandOutputMs: 10,
      pane: {
        verify: async () => terminalCommand("verify"),
        key: async (_, { ready, current, beforeWrite }) => {
          terminalCommand("inspect")
          if (!(await ready()) || !current()) return false
          terminalCommand("foreground")
          beforeWrite()
          return true
        },
      },
    })

    expect(await session.runCommand("cost", "", "/cost")).toBe("recovered stdout")
    expect(session.runsCommandRow("row-echo-usage")).toBe(true)
  } finally {
    jest.useRealTimers()
  }
})

test("a failed guarded Enter cancels its collector before composer cleanup answers", async () => {
  for (const echoed of [false, true]) {
    const cleaning = Promise.withResolvers<void>()
    const cleaned = Promise.withResolvers<ModCallResults["composer.finish"]>()
    const mod = fakeMod({
      "command.run": () => ({ stopped: true }),
      "composer.prepare": () => ({}),
      "composer.ready": () => ({ ready: true }),
      "composer.finish": ({ sent }) => {
        expect(sent).toBe(false)
        cleaning.resolve()
        return cleaned.promise
      },
    })
    const session = modSession({
      link: mod.link,
      warn: () => undefined,
      pane: {
        verify: async () => undefined,
        key: async (_, { ready, current, beforeWrite }) => {
          expect(await ready()).toBe(true)
          expect(current()).toBe(true)
          beforeWrite()
          if (echoed) {
            session.observe(commandEcho("usage", ""))
            await Promise.resolve()
          }
          throw new Error("the pane's foreground changed")
        },
      },
    })
    const printed = session.runCommand("cost", "", "/cost")
    const rejected = printed.catch((error: unknown) => error)
    try {
      await cleaning.promise
      session.observe(commandEcho("config", ""))
      session.observe(commandOutput("Config dialog dismissed"))
      expect(session.runsCommandRow("row-echo-config")).toBe(false)
    } finally {
      cleaned.resolve({ kind: "refused", reason: "the guard failed" })
      expect(await rejected).toEqual(new Error("the pane's foreground changed"))
    }
  }
})

test("a recovered command that fails at finish cannot claim a later terminal command", async () => {
  for (const failure of ["refused", "wrong-kind", "throw", "unsent", "run"] as const) {
    const mod = fakeMod({
      "command.run": () => ({ stopped: true }),
      "composer.prepare": () => ({}),
      "composer.ready": () => ({ ready: true }),
      "composer.finish": () => {
        if (failure === "throw") throw new Error("finish disconnected")
        if (failure === "run") return { kind: "command" }
        return failure === "wrong-kind"
          ? { kind: "prompt", uuid: "not-a-command" }
          : { kind: "refused", reason: "finish refused" }
      },
      "composer.run": () => {
        throw new Error("the native command failed")
      },
    })
    const session = modSession({
      link: mod.link,
      warn: () => undefined,
      pane: {
        verify: async () => undefined,
        key: async (_, { ready, current, beforeWrite }) => {
          if (!(await ready()) || !current() || failure === "unsent") return false
          beforeWrite()
          return true
        },
      },
    })

    await expect(session.runCommand("cost", "", "/cost")).rejects.toThrow()
    session.observe(commandEcho("config", ""))
    session.observe(commandOutput("Config dialog dismissed"))
    expect(session.runsCommandRow("row-echo-config")).toBe(false)
  }
})

test.each(["turn", "deadline"] as const)(
  "composer recovery refuses a changed %s after readiness without claiming a terminal row",
  async (change) => {
    const checking = Promise.withResolvers<void>()
    const resume = Promise.withResolvers<void>()
    let writes = 0
    if (change === "deadline") jest.useFakeTimers()
    try {
      const mod = fakeMod({
        "command.run": () => ({ stopped: true }),
        "composer.prepare": () => ({}),
        "composer.ready": () => ({ ready: true }),
        "composer.finish": ({ sent }) => {
          expect(sent).toBe(false)
          return { kind: "refused", reason: "cancelled" }
        },
      })
      const session = modSession({
        link: mod.link,
        warn: () => undefined,
        pane: {
          verify: async () => undefined,
          key: async (_, { ready, current, beforeWrite }) => {
            expect(await ready()).toBe(true)
            checking.resolve()
            await resume.promise
            if (!current()) return false
            beforeWrite()
            writes += 1
            return true
          },
        },
      })
      const printed = session.runCommand("cost", "", "/cost")
      const rejected = printed.catch((error: unknown) => error)
      await checking.promise
      session.observe(commandEcho("config", ""))
      session.observe(commandOutput("terminal dialog"))
      expect(session.runsCommandRow("row-echo-config")).toBe(false)
      if (change === "turn") session.observe({ kind: "turn-start", turnId: "another-turn" })
      else jest.advanceTimersByTime(3_000)
      resume.resolve()
      expect(await rejected).toBeInstanceOf(Error)
      expect(writes).toBe(0)
      expect(mod.madeOf("composer.ready")).toHaveLength(1)
      expect(mod.madeOf("composer.finish")).toHaveLength(1)
      session.observe(commandEcho("help", ""))
      expect(session.runsCommandRow("row-echo-help")).toBe(false)
    } finally {
      resume.resolve()
      if (change === "deadline") jest.useRealTimers()
    }
  },
)

test.each([
  ["recovered", "rows-first"],
  ["recovered", "result-first"],
  ["ordinary", "rows-first"],
  ["ordinary", "result-first"],
] as const)(
  "a %s command keeps late native rows with %s without claiming an open panel",
  async (kind, order) => {
    const finishing = Promise.withResolvers<ModCallResults["composer.run"]>()
    const resultRead = Promise.withResolvers<void>()
    const mod = fakeMod({
      "command.run": () => (kind === "recovered" ? { stopped: true } : finishing.promise),
      "composer.prepare": () => ({}),
      "composer.ready": () => ({ ready: true }),
      "composer.finish": () => ({ kind: "command" }),
      "composer.run": () => finishing.promise,
    })
    const session = await harness({
      link: mod.link,
      accept: () => accepted("/cost"),
      commandEchoMs: 10,
      pane: {
        verify: async () => undefined,
        key: async (_, { ready, current, beforeWrite }) => {
          if (!(await ready()) || !current()) return false
          beforeWrite()
          return true
        },
      },
    })
    try {
      expect(await session.router.route(frame(personSends("/cost")))).toBe(true)
      const call = kind === "recovered" ? "composer.run" : "command.run"
      await waitFor(async () => mod.madeOf(call).length === 1, "the pending native command")
      const token = mod.madeOf(call)[0]?.token
      if (token === undefined) throw new Error("the recovered command has no owner")
      jest.useFakeTimers()
      jest.advanceTimersByTime(3_001)
      session.observe({ kind: "command-complete", token: randomUUID() })
      session.observe(commandEcho("config", ""))
      session.observe(commandOutput("another command"))
      expect(session.session.runsCommandRow("row-echo-config")).toBe(false)
      expect(session.replies).toEqual([])
      if (order === "result-first") {
        finishing.resolve({
          get text() {
            resultRead.resolve()
            return ""
          },
        })
        await resultRead.promise
      }
      session.observe({ kind: "command-complete", token })
      session.observe(commandEcho("usage", ""))
      session.observe(commandOutput("the command's eventual output"))
      expect(session.session.runsCommandRow("row-echo-usage")).toBe(true)
      expect(session.replies).toEqual([])
      finishing.resolve({})
      jest.useRealTimers()
      await waitFor(async () => session.replies.length === 1, "the eventual native output")
      expect(session.replies.map(({ body }) => body)).toEqual(["the command's eventual output"])
      // A repeated completion cannot reopen a finished claim or steal the next terminal row.
      session.observe({ kind: "command-complete", token })
      session.observe(commandEcho("help", ""))
      expect(session.session.runsCommandRow("row-echo-help")).toBe(false)
    } finally {
      jest.useRealTimers()
      finishing.resolve({})
      await rm(session.directory, { recursive: true, force: true })
    }
  },
)

test("an unanswered admission delivers the normal command failure at three seconds, not a running reply", async () => {
  const server = await startModLink({
    sessionId: "unanswered-admission",
    env: { XDG_RUNTIME_DIR: admissionHome },
  })
  const requested = Promise.withResolvers<void>()
  const replied = Promise.withResolvers<void>()
  let ran = false
  const mod = fakeMod({
    "command.run": () => ({ stopped: true }),
    "composer.prepare": () => ({}),
    "composer.ready": () => ({ ready: true }),
    "composer.finish": () => ({ kind: "refused", reason: "cancelled" }),
    "composer.run": () => {
      ran = true
      return {}
    },
  })
  const session = await harness({
    link: {
      connected: () => true,
      request: (call, args, options) => {
        if (call === "composer.finish" && (args as ModCallArguments["composer.finish"]).sent) {
          const pending = server.request(call, args, options)
          requested.resolve()
          return pending
        }
        return mod.link.request(call, args, options)
      },
    },
    accept: () => accepted("/cost"),
    replied: replied.resolve,
    pane: {
      verify: async () => undefined,
      key: async (_, { ready, current, beforeWrite }) => {
        if (!(await ready()) || !current()) return false
        beforeWrite()
        return true
      },
    },
  })
  jest.useFakeTimers()
  try {
    expect(await session.router.route(frame(personSends("/cost")))).toBe(true)
    await requested.promise
    jest.advanceTimersByTime(2_999)
    expect(session.replies).toEqual([])
    jest.advanceTimersByTime(1)
    await replied.promise
    expect(session.replies).toHaveLength(1)
    expect(session.replies[0]?.body?.startsWith("/cost was not run: ")).toBe(true)
    expect(session.replies[0]?.followUp).not.toBe(true)
    expect(ran).toBe(false)
    session.observe(commandEcho("config", ""))
    expect(session.session.runsCommandRow("row-echo-config")).toBe(false)
  } finally {
    jest.useRealTimers()
    await server.close()
    await rm(session.directory, { recursive: true, force: true })
  }
})

test("an admitted command keeps the ten-second waiting reply and the ordinary 24-hour completion budget", async () => {
  const server = await startModLink({
    sessionId: "held-command-completion",
    env: { XDG_RUNTIME_DIR: admissionHome },
  })
  const requested = Promise.withResolvers<string>()
  const waitingReply = Promise.withResolvers<void>()
  const finalReply = Promise.withResolvers<void>()
  let replies = 0
  const mod = fakeMod({
    "command.run": () => ({ stopped: true }),
    "composer.prepare": () => ({}),
    "composer.ready": () => ({ ready: true }),
    "composer.finish": () => ({ kind: "command" }),
  })
  const session = await harness({
    link: {
      connected: () => true,
      request: (call, args, options) => {
        if (call !== "composer.run") return mod.link.request(call, args, options)
        const pending = server.request(call, args, options)
        requested.resolve((args as ModCallArguments["composer.run"]).token)
        return pending
      },
    },
    accept: () => accepted("/cost"),
    replied: () => {
      replies += 1
      if (replies === 1) waitingReply.resolve()
      else finalReply.resolve()
    },
    pane: {
      verify: async () => undefined,
      key: async (_, { ready, current, beforeWrite }) => {
        if (!(await ready()) || !current()) return false
        beforeWrite()
        return true
      },
    },
  })
  jest.useFakeTimers()
  try {
    expect(await session.router.route(frame(personSends("/cost")))).toBe(true)
    const token = await requested.promise
    jest.advanceTimersByTime(3_001)
    session.observe(commandEcho("config", ""))
    session.observe(commandOutput("terminal dialog"))
    expect(session.session.runsCommandRow("row-echo-config")).toBe(false)
    expect(session.replies).toEqual([])
    jest.advanceTimersByTime(6_999)
    await waitingReply.promise
    expect(session.replies.map(({ body }) => body)).toEqual([commandStillRunning("/cost")])
    // The actual ModLink request remains pending until one tick before its ordinary bound.
    // This fails a shortened completion RPC even if its timeout option looks plausible.
    jest.advanceTimersByTime(24 * 60 * 60 * 1_000 - 10_000 - 1)
    expect(session.replies).toHaveLength(1)
    const polled = await fetch(`${MOD_URL_BASE}${MOD_ROUTE_REQUESTS}`, {
      method: "POST",
      unix: server.socketPath,
      headers: { "content-type": "application/json" },
      body: "{}",
    })
    const body = (await polled.json()) as ModRequestsBody
    const request = body.requests.find((request) => request.call === "composer.run")
    if (request === undefined) throw new Error("the admitted completion request expired early")
    session.observe({ kind: "command-complete", token })
    session.observe(commandEcho("usage", ""))
    session.observe(commandOutput("completed native stdout"))
    const result = await fetch(`${MOD_URL_BASE}${MOD_ROUTE_RESULTS}`, {
      method: "POST",
      unix: server.socketPath,
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ results: [{ id: request.id, ok: true, value: {} }] }),
    })
    expect(result.ok).toBe(true)
    await finalReply.promise
    expect(session.replies.map(({ body }) => body)).toEqual([
      commandStillRunning("/cost"),
      "completed native stdout",
    ])
    expect(session.replies[1]?.followUp).toBe(true)
    expect(session.session.runsCommandRow("row-echo-usage")).toBe(true)
  } finally {
    jest.useRealTimers()
    await server.close()
    await rm(session.directory, { recursive: true, force: true })
  }
})
