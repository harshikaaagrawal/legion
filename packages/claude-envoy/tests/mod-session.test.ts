/**
 * What this server does with a card in a Claude Code session (`ModSession.show`, INFRA-1026):
 * an Envoy delivery that is not the person's own message — an ask answer, a teammate's or an
 * architect's message, an issue event — is handed to the mod as one message, and the row the mod
 * answers with is the proof the session has it.
 *
 * Where that message goes, and what points the model at a row no request read, is the mod's own
 * and is driven there (`./mod.test.ts`): the mod is the one process where the turn's events and
 * this plugin's writes arrive in one order. A person's own message is driven through the router
 * that accepts it (`./user-turn-router.test.ts`).
 */
import { expect, test } from "bun:test"
import { randomUUID } from "node:crypto"
import type { ModCallArguments, ModCallName, ModCallResults } from "../hooks/mod-protocol"
import { modSession } from "../src/mod-session"
import { settled } from "./channel-session-harness"

const CARD = "Dispatch message from alice: the migration is approved."
const BLOCKS = [{ text: CARD, type: "text" }]
const MESSAGE = "33333333-3333-4333-8333-333333333333"
const EVENT = "evt-42"

type Answer = (
  args: ModCallArguments["session.message"],
) => ModCallResults["session.message"] | Promise<ModCallResults["session.message"]>

/** A mod that answers nothing, as the real link leaves one: the caller's own bound is what ends
 *  the wait, and the wording is the link's (`../src/mod-link.ts`, `request`). */
function unanswered<T>(call: ModCallName, timeoutMs: number | undefined): Promise<T> {
  const bound = timeoutMs ?? 0
  const settle = Promise.withResolvers<T>()
  const timer = setTimeout(
    () => settle.reject(new Error(`the mod did not answer ${call} within ${bound} ms`)),
    bound,
  )
  timer.unref()
  return settle.promise
}

/** A session on a mod that answers what the test says and remembers what it was asked. Its bound
 *  for the mod's answer is a tenth of a second, short enough that the test which drives a mod
 *  that answers nothing past it costs the suite that much and no more. */
function driven(answer?: Answer, showMs = 100) {
  const written: ModCallArguments["session.message"][] = []
  const session = modSession({
    link: {
      connected: () => true,
      request<N extends ModCallName>(
        call: N,
        args: ModCallArguments[N],
        options?: { readonly timeoutMs?: number },
      ): Promise<ModCallResults[N]> {
        if (call !== "session.message") {
          return Promise.reject(new Error(`the card path made an unexpected mod call: ${call}`))
        }
        const message = args as ModCallArguments["session.message"]
        written.push(message)
        if (answer !== undefined) {
          return Promise.resolve(answer(message)) as Promise<ModCallResults[N]>
        }
        return unanswered(call, options?.timeoutMs)
      },
    },
    showMs,
    warn: () => undefined,
  })
  return { session, written }
}

// The card is one message to the mod, carrying its Envoy event id: that id is what the mod's
// write is idempotent by, so the copy Envoy sends after an unanswered frame is written once
// (`../hooks/mod-writer.ts`, `writeOnce`). What the card becomes in the session is the mod's to
// decide.
test("a card is handed to the mod as one message, under its own Envoy event id", async () => {
  const mod = driven(() => ({ as: "prompt" }))

  await mod.session.show({ content: BLOCKS, eventId: EVENT, text: CARD })

  expect(mod.written).toEqual([
    { content: BLOCKS, eventId: EVENT, message: { kind: "card", text: CARD } },
  ])
})

// Repro `R-A` (INFRA-1026 review, round eleven): a request handed to a poll is a write into a
// socket buffer, which a SIGSTOPped Claude Code never reads, so the hand-out proved nothing
// about the session and a card it counted as entered was lost at the next SIGKILL. The row the
// mod answers with is the proof, and a mod that answers nothing leaves the frame unanswered —
// Envoy sends the card again, and the mod writes the one message once.
test("a card the mod never answers rejects, so its frame goes unanswered", async () => {
  const stopped = driven()

  await expect(
    stopped.session.show({ content: BLOCKS, eventId: EVENT, text: CARD }),
  ).rejects.toThrow("the mod did not answer session.message within 100 ms")
  expect(stopped.written).toHaveLength(1)
})

test("a card the session refused rejects with what it said", async () => {
  const refusing = driven(() => ({ as: "prompt", deny: "the conversation is compacting" }))

  await expect(
    refusing.session.show({ content: BLOCKS, eventId: EVENT, text: CARD }),
  ).rejects.toThrow("the session refused the card: the conversation is compacting")
})

// A notice this server writes for itself is no Envoy frame: it carries no event id, and the mod
// writes it as it comes.
test("a card with no Envoy event of its own is handed over without one", async () => {
  const mod = driven(() => ({ as: "row", uuid: "row-1" }))

  await mod.session.show({ content: BLOCKS, text: CARD })

  expect(mod.written[0]?.eventId).toBeUndefined()
})

// Which rows of the conversation are this session's own is a question the live view asks by
// uuid (`../src/agent-stream-claude`): it draws nothing of the row the prompt at unread rows
// wrote, since that prompt quotes rows it has already drawn, and it draws the one `isMeta` row
// a message became. Both are answered from the stamp the mod puts on the row's own event, never
// from what the row says: read off the wording, a card carrying that prompt's words was drawn
// for nobody, and read off the origin, another mod's appended context was drawn as the person's
// (INFRA-1026 review, round ten).
test("the rows the mod stamped are claimed by their uuids", () => {
  const mod = driven(() => ({ as: "row", uuid: "row-card" }))

  mod.session.observe({
    door: "note",
    kind: "append",
    message: { content: BLOCKS, role: "user", type: "user" },
    origin: { kind: "plugin", name: "claude-envoy" },
    uuid: "row-card",
    wrote: "message",
  })
  mod.session.observe({
    door: "prompt",
    kind: "append",
    message: { content: [{ text: "quoting row-card", type: "text" }], role: "user", type: "user" },
    origin: { kind: "plugin", name: "claude-envoy" },
    uuid: "row-pointer",
    wrote: "pointer",
  })
  mod.session.observe({
    door: "note",
    kind: "append",
    message: {
      content: [{ text: "another mod's context", type: "text" }],
      role: "user",
      type: "user",
    },
    origin: { kind: "plugin", name: "spike-mod2" },
    uuid: "row-elsewhere",
  })

  expect(mod.session.appendedRow("row-card")).toBe(true)
  expect(mod.session.appendedRow("row-elsewhere")).toBe(false)
  expect(mod.session.appendedRow("row-pointer")).toBe(false)
  expect(mod.session.runsUnreadPrompt("row-pointer")).toBe(true)
  expect(mod.session.runsUnreadPrompt("row-card")).toBe(false)
})

// A person's message takes the same one call, under the same Envoy event id: when this answer
// is late the frame goes unanswered and Envoy sends it again as a card, which must be the one
// write (`../hooks/mod-writer.ts`, `writeOnce`). What differs is the answer: the row of an
// append is that Dispatch message's row, which the router records, while the row of a prompt is
// the prompt's own and the router recognises it by its text.
test("a person's message answers with the row an append wrote, and with none for a prompt", async () => {
  const stored = driven(() => ({ as: "row", uuid: "row-person" }))
  const delivered = { content: BLOCKS, eventId: EVENT, messageId: MESSAGE, text: "ship it" }

  expect(await stored.session.deliver(delivered)).toBe("row-person")
  expect(stored.written).toEqual([
    {
      content: BLOCKS,
      eventId: EVENT,
      message: { kind: "person", messageId: MESSAGE, text: "ship it" },
    },
  ])

  const prompted = driven(() => ({ as: "prompt" }))
  expect(await prompted.session.deliver(delivered)).toBeUndefined()
})

// A prompt the session dropped is the person's to be told about: their own words were refused,
// and Dispatch is where they are waiting. A row it refused is this server's failure to write,
// and the frame is left for Envoy to send again.
test("a person's prompt the session dropped is reported, and a refused row throws", async () => {
  const dropped = driven(() => ({ as: "prompt", deny: "a UserPromptSubmit hook blocked it" }))
  const failures: unknown[] = []
  const delivered = { content: BLOCKS, messageId: MESSAGE, text: "ship it" }

  expect(
    await dropped.session.deliver({ ...delivered, failed: (error) => failures.push(error) }),
  ).toBeUndefined()
  await settled()
  expect(String(failures[0])).toContain("a UserPromptSubmit hook blocked it")

  const refused = driven(() => ({ as: "row", deny: "the conversation is compacting" }))
  await expect(
    refused.session.deliver({ ...delivered, failed: (error) => failures.push(error) }),
  ).rejects.toThrow("the conversation is compacting")
})

// A Stop's cancel of its armed withdrawal is answered with the withdrawal the mod already
// committed under the same token, which the Stop answers as stopped (`../src/claude-stop.ts`).
// An answer that names none, an older mod's `{ cancelled }` alone included, reads as nothing
// committed, in silence: it is an answer. A cancel with no answer in time (its link refused, the
// mod's call failed or its bound passed) reads as nothing committed too, and is warned: a turn that
// ends aborted just before the Stop's own timer has the mod commit the withdrawal and append its
// note, and that answer can come past the bound, so the Stop answers `cannot_stop` while the mod
// has withdrawn the rows.
test("a cancel reads only a withdrawal the mod committed under its own token", async () => {
  const token = randomUUID()
  const committed = { token, withdrawn: [MESSAGE] }
  const answers: ModCallResults["session.withdraw-cancel"][] = [
    { cancelled: false, stop: committed },
    { cancelled: true },
    { cancelled: false },
    { cancelled: false, stop: { token: randomUUID(), withdrawn: [] } },
  ]
  const bounds: (number | undefined)[] = []
  const warned: string[] = []
  const session = modSession({
    link: {
      connected: () => true,
      request<N extends ModCallName>(
        call: N,
        args: ModCallArguments[N],
        options?: { readonly timeoutMs?: number },
      ): Promise<ModCallResults[N]> {
        if (call !== "session.withdraw-cancel") {
          return Promise.reject(new Error(`the cancel made an unexpected mod call: ${call}`))
        }
        expect(args as ModCallArguments["session.withdraw-cancel"]).toEqual({ token })
        bounds.push(options?.timeoutMs)
        const answer = answers.shift()
        return answer === undefined
          ? Promise.reject(new Error("the mod did not answer session.withdraw-cancel"))
          : (Promise.resolve(answer) as Promise<ModCallResults[N]>)
      },
    },
    warn: (text) => warned.push(text),
  })
  expect(await session.cancelStop(token, 900)).toEqual(committed)
  for (let left = 3; left > 0; left -= 1) {
    expect(await session.cancelStop(token, 900)).toBeUndefined()
  }
  expect(warned).toEqual([])
  expect(await session.cancelStop(token, 900)).toBeUndefined()
  expect(warned).toHaveLength(1)
  expect(warned[0]).toContain(token)
  expect(warned[0]).toContain("the mod did not answer session.withdraw-cancel")
  expect(bounds).toEqual([900, 900, 900, 900, 900])
})

test("a cancel the mod does not answer within its bound is warned, naming its token", async () => {
  const token = randomUUID()
  const warned: string[] = []
  const session = modSession({
    link: {
      connected: () => true,
      request<N extends ModCallName>(
        call: N,
        args: ModCallArguments[N],
        options?: { readonly timeoutMs?: number },
      ): Promise<ModCallResults[N]> {
        if (call !== "session.withdraw-cancel") {
          return Promise.reject(new Error(`the cancel made an unexpected mod call: ${call}`))
        }
        expect(args as ModCallArguments["session.withdraw-cancel"]).toEqual({ token })
        return unanswered(call, options?.timeoutMs)
      },
    },
    warn: (text) => warned.push(text),
  })
  expect(await session.cancelStop(token, 50)).toBeUndefined()
  expect(warned).toHaveLength(1)
  expect(warned[0]).toContain(token)
  expect(warned[0]).toContain("the mod did not answer session.withdraw-cancel within 50 ms")
})
