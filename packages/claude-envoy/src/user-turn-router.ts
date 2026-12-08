// Where a person's message from Dispatch's Agents page goes (INFRA-1026).
//
// Every inbound frame used to become one rendered card naming its sender. A frame that is a
// person's own direct message to this session becomes the session's own user turn instead, and a
// `/` message runs as the command it is, a pick sets what it names, and a BTW is answered off to
// the side. Everything else still arrives as the card, which is the delivery.
//
// The accept step is the security of all of it, and it is one step both Envoy plugins take:
// `acceptUserTurn` in `@legion/pi-shared/accept-user-turn`, which the Oh My Pi plugin
// (`acceptedUserTurn`, `packages/pi-envoy/extensions/envoy.ts`) calls too, so a fix to the rule
// lands in both. The order of its steps - and why the attempt is recorded before Dispatch is
// asked, a 404 included - is stated there. What this host puts into it: its own record of
// handled attempts (`./user-turn-state`, a file that outlives the process), the session's
// Dispatch bounded by `ACCEPT_TIMEOUT_MS`, the session id a `/clear` moves, and these warnings.
// The listener takes an envelope's source from whoever publishes it and every session on the
// bus holds that token, so a frame saying a person wrote it proves nothing: what makes a turn
// is Dispatch recording that this session accepted that very attempt, and what it injects is
// the body Dispatch answers with, never the frame's own text.
import { comparableLines } from "@legion/contracts"
import { mayHaveReachedServer } from "@legion/contracts/http-status"
import type {
  DeliveryReplyArgs,
  DispatchDelivery,
  RenderInboundResult,
} from "@legion/envoy-client/delivery"
import {
  type DispatchClient,
  DispatchServiceError,
  DispatchWriteLandedError,
  DispatchWriteUnsettledError,
} from "@legion/envoy-client/dispatch-http"
import { pictureAddresses } from "@legion/envoy-client/dispatch-pictures"
import { messageFor } from "@legion/envoy-client/errors"
import {
  type AcceptedUserTurnDelivery,
  acceptUserTurn,
  isUserTurnCandidate,
  type UserTurnAcceptFrame,
} from "@legion/pi-shared/accept-user-turn"
import { withDeliveredPictures } from "@legion/pi-shared/delivery-pictures"
import {
  type AcceptedUserTurn,
  handledAttemptKey,
  typedInputReply,
} from "@legion/pi-shared/dispatch-user-turn"
import type { ContentBlock } from "@legion/pi-shared/pi-types"
import type { ModContentBlock, ModEffort, ModEvent } from "../hooks/mod-protocol"
import { CLAUDE_EFFORT_LEVELS, CLAUDE_PROVIDER, listedModels } from "./agent-stream-claude"
import { AGENT_STREAM_CALL_TIMEOUT_MS } from "./agent-stream-runner"
import { rememberBounded } from "./bounded-set"
import type { ChannelNotification, ChannelNotificationOutcome } from "./envoy-channel-server"
import { ModRequestNotSentError, ModRequestUnansweredError } from "./mod-link"
import { ComposerSendRefused, type ModSession } from "./mod-session"
import type { UserTurnState } from "./user-turn-state"

/**
 * How long a person's direct message waits on Dispatch's acceptance before it arrives as a card
 * instead, as the Oh My Pi plugin bounds the same call: the frames reach this session one at a
 * time, so a hung Dispatch must not hold every message behind this one.
 */
const ACCEPT_TIMEOUT_MS = 10_000

const PICTURES_TIMEOUT_MS = 20_000

/**
 * How long a command runs before the person is told it is still running. Deliberately below the
 * 30 seconds the Agents page waits for a pick's answer (`SWITCH_ANSWER_DEADLINE_MS` in
 * `packages/dispatch/web/src/features/agent-view/use-session-switch.ts`), so a person learns why
 * the answer is late before the page stops waiting for it.
 */
const COMMAND_WAITING_MS = 10_000

/** The most messages whose row of the conversation has not arrived yet. A person's messages are
 *  delivered one at a time and the row follows within a moment; this is the bound that keeps a
 *  message whose row never came from being matched against a much later one. */
const AWAITED_ROWS_MAX = 16

/** The most answered deliveries this session remembers, so a second answer to one asks Dispatch
 *  to post it. A delivery is answered twice at most, within one command's run, and messages are
 *  delivered one at a time; this is the bound that keeps the record from growing for the
 *  session's life. */
const ANSWERED_DELIVERIES_MAX = 64

export function commandStillRunning(command: string): string {
  return `${command} is still running: it waits for the turn this session is in, or for an answer at the session's own terminal. Its output follows in another reply.`
}

/**
 * What a person is told when the command they sent printed nothing at all, so a Send is never
 * met with silence.
 *
 * `typedInputReply` answers undefined for an empty output, and that helper is the Oh My Pi
 * plugin's too (`packages/pi-shared/src/dispatch-user-turn.ts`), so the line is written here
 * rather than there.
 */
export function commandPrintedNothing(command: string): string {
  return `${command} ran in this session and printed nothing.`
}

export function modelPicked(model: string): string {
  return `The session's model is now ${model}.`
}

/**
 * What a person is told of a pick of `model` Claude Code did not set: what it said of the pick,
 * and the models this session offers, or why that list could not be read.
 */
export function modelNotSet(
  model: string,
  said: string,
  offered: readonly string[] | { readonly error: string },
): string {
  const why = said.trim().replace(/[.!?\u2026]+$/u, "")
  const models =
    "error" in offered
      ? `The models this session offers could not be read (${offered.error}).`
      : offered.length === 0
        ? "This session lists no model to pick."
        : `The models this session offers: ${offered.join(", ")}.`
  return `Claude Code did not set the model ${model} (${why === "" ? "it printed nothing" : why}). ${models}`
}

/**
 * How Claude Code's own `/model <name>` starts the line that says it put a model in force.
 * Measured on 2.1.310 in a `claude -p` session through a Legion pod's model gateway:
 * `/model haiku` printed "Set model to `Haiku 5.5` for this session only", and
 * `/model claude-haiku-4-5` "Set model to `Haiku 4.5` for this session only". The command takes an
 * alias at once and probes any other name with a one-token request to the model API before it
 * changes anything, so a name the API does not serve is answered with the refusal alone, the model
 * left as it was: `/model probe-missing-model` printed "API error: 403 The requested model
 * 'probe-missing-model' is not available for this API key, or the model name is invalid. Check the
 * models available to you and try again · model not changed". A refusal repeats the name it was
 * given, and a name can hold these words and line breaks, so the line counts only where Claude
 * Code itself writes it: first, or second behind its own notice that it put another model in force
 * (`CLAUDE_MODEL_SUBSTITUTED`). What follows it is Claude Code's too: a line naming a settings file
 * that pins another model, or the organization default that applies on restart, and a
 * `PreModelSwitch` hook's messages (2.1.310 builds the answer as that notice, this line and
 * those, read from its binary). The words are the constant both 2.1.310 and 2.1.311 build the line
 * from.
 */
const CLAUDE_MODEL_SET = "Set model to "

/** A name as Claude Code 2.1.310's notice prints one (`hb` in its binary): only these characters,
 *  cut at 128 with an ellipsis, or "(unrecognized model name)" where none is left. */
const NOTICE_NAME = String.raw`(?:[A-Za-z0-9._:/@[\]-]+…?|\(unrecognized model name\))`

/** The line Claude Code 2.1.310's `/model` writes first when an organization's restriction made it
 *  put another model in force than the one asked for (`bv` in its binary). It holds no line break,
 *  and no refusal of that command starts with these words: each opens with Claude Code's own. */
const CLAUDE_MODEL_SUBSTITUTED = new RegExp(
  String.raw`^Model "${NOTICE_NAME}" is restricted by your organization's settings\. Using ${NOTICE_NAME} instead\.$`,
)

export function thinkingPicked(effort: ModEffort): string {
  return `The session's thinking level is now ${effort}.`
}

/** What stderr says of an accept of message `messageId` Dispatch recorded and gave no copy of its
 *  answer for (`DispatchWriteLandedError`): the attempt is spent as this session's, and the
 *  stored body a turn is made of is not in hand. Every host of this package says it in these
 *  words (`./codex/codex-user-turns`). */
export function acceptLanded(messageId: string, error: DispatchWriteLandedError): string {
  return `Dispatch recorded this session's accept of message ${messageId} and gave no copy of its answer (${error.message}), so no turn follows; it arrives as a card`
}

/** Whether a post that ended in `error` may or may not have been posted: it ended with no
 *  definitive answer while an attempt of it may have reached Dispatch
 *  (`DispatchWriteUnsettledError`: an earlier attempt got a 5xx or a 408 or failed in transport,
 *  or the last was cut off for silence or by the deadline), or on a status after which the request
 *  may have reached Dispatch (`mayHaveReachedServer`: a 5xx or a 408, a gateway's included), which
 *  can follow a write Dispatch committed. The Dispatch client's keyed POST, which every host's
 *  reply goes through, already ends a 5xx or a 408 as `DispatchWriteUnsettledError`
 *  (`answerEvent`'s `may-have-run`), so the second test holds for such an error that reaches here
 *  unclassified. Dispatch's other 4xx, and an error raised before anything was sent, say it was
 *  not posted. */
function mayHaveBeenPosted(error: unknown): boolean {
  return (
    error instanceof DispatchWriteUnsettledError ||
    (error instanceof DispatchServiceError && mayHaveReachedServer(error.status))
  )
}

export function replyWarning(messageId: string, error: unknown): string {
  if (error instanceof DispatchWriteLandedError) {
    return `a reply to message ${messageId} landed on Dispatch, which gave no copy of its answer — ${error.message}`
  }
  if (mayHaveBeenPosted(error)) {
    return `a reply to message ${messageId} may or may not have been posted — ${messageFor(error)}`
  }
  return `a reply to message ${messageId} was not posted — ${messageFor(error)}`
}

/** What stderr says of a BTW answer to message `messageId` whose post ended in `error`. One
 *  Dispatch made and gave no copy of its answer for (`DispatchWriteLandedError`) answered the
 *  attempt, so no error reply follows it; one that may have landed (`mayHaveBeenPosted`: a
 *  `DispatchWriteUnsettledError`, a 5xx or a 408) may or may not have been posted, and the line
 *  says so; any other was not posted, whether Dispatch refused it or it never reached Dispatch, and
 *  the error's message says which. */
export function btwAnswerWarning(messageId: string, error: unknown): string {
  if (error instanceof DispatchWriteLandedError) {
    return `a BTW answer to message ${messageId} landed on Dispatch, which gave no copy of its answer — ${error.message}`
  }
  if (mayHaveBeenPosted(error)) {
    return `a BTW answer to message ${messageId} may or may not have been posted — ${messageFor(error)}`
  }
  return `a BTW answer to message ${messageId} was not posted — ${messageFor(error)}`
}

/** Answers a BTW on Dispatch with what `ask` makes of its body, and returns without waiting for
 *  it, so the frame is answered at once. A question `ask` could not answer, and an answer whose
 *  post Dispatch refused or that never reached it, is answered with the error that stopped it,
 *  and that error reply is all that is said of it. A reply Dispatch made and gave no copy of its
 *  answer for (`DispatchWriteLandedError`) answered the attempt, so no error reply follows it.
 *  Stderr gets a line (`btwAnswerWarning`) only where the last post made for the BTW ended in an
 *  error: that landed reply, or an error reply that failed too. Every host of this package
 *  answers a BTW through it (`./codex/codex-user-turns`). */
export function answerBtw(
  delivery: DispatchDelivery,
  ask: (question: string) => Promise<string>,
  reply: (
    delivery: DispatchDelivery,
    result: { readonly body?: string; readonly error?: string },
  ) => Promise<void>,
  warn: (text: string) => void,
): void {
  void (async () => {
    try {
      await reply(delivery, { body: await ask(delivery.body) })
    } catch (error) {
      if (error instanceof DispatchWriteLandedError) throw error
      await reply(delivery, { error: messageFor(error) })
    }
  })().catch((error: unknown) => {
    warn(btwAnswerWarning(delivery.id, error))
  })
}

/** A message whose row of the conversation has not arrived yet: the person's own words, which
 *  is what the row will say, and the Dispatch message that row is. A `/` message has no such
 *  row - the only row it writes is the one Claude Code echoes the command it ran in, which the
 *  live view draws nothing of (`./agent-stream-claude`, `runsCommandRow`). */
interface AwaitedRow {
  readonly body: string
  readonly messageId: string
}

export interface UserTurnRouterOptions {
  /** This session as Dispatch knows it: the actor the accept names, and the author of its
   *  replies. Read at each use, since a `/clear` moves it. */
  readonly sessionId: () => string
  readonly state: UserTurnState
  readonly session: ModSession
  /** The session's Dispatch for one request, with `ms` to answer; undefined when Dispatch is not
   *  configured, and a rejection when its configuration cannot be read. */
  readonly dispatch: (ms: number) => Promise<DispatchClient | undefined>
  /** Answers a delivery on Dispatch: the reply the person reads, or the error that stopped it.
   *  `followUp` is the ask that Dispatch post this answer although the attempt is already
   *  answered, which every answer to a delivery after the first carries (`post`). When reporting
   *  a command outcome, `acceptingSessionId` names the original session of the Send or Aside. */
  readonly reply: (
    delivery: DispatchDelivery,
    result: DeliveryReplyArgs,
    acceptingSessionId?: string,
  ) => Promise<void>
  /**
   * Where a person's own message goes in a Legion pane: the bridge's inbox, which makes it a user
   * turn (`./legion-inbox`). Undefined in a terminal session, where it goes to the mod.
   */
  readonly inbox?: (input: ChannelNotification) => Promise<ChannelNotificationOutcome>
  /** Refreshes the live view's settings frame, so the header already shows a pick's new value
   *  when the reply naming it arrives. */
  readonly refreshSettings: () => void
  /** Tells the live view the effort a thinking pick put in force. Claude Code reports an effort
   *  only on a request's own `turn.step`, so a refresh alone leaves the header on the level the
   *  session ran at before the pick until its next turn. */
  readonly effortPicked: (effort: ModEffort) => void
  /** Where a failure that must not stop the session is written. */
  readonly warn: (text: string) => void
  readonly commandWaitingMs?: number
}

type PersonWriteOutcome = ChannelNotificationOutcome | "withdrawn" | "refused"

/** Wait for a Stop to settle before handing off an already accepted person message. */
type GuardPersonWrite = (write: () => Promise<PersonWriteOutcome>) => Promise<PersonWriteOutcome>

export type PreparedUserTurn =
  | { readonly acceptedKind: "command"; readonly handoff: () => void }
  | {
      readonly acceptedKind?: "plain"
      readonly handoff: () => void | Promise<void> | Promise<PersonWriteOutcome>
    }

export interface UserTurnRouter {
  /**
   * Prepares the frame without handing anything to the host. Undefined keeps its card.
   * `handoff` runs in delivery order and throws if the host cannot take the frame.
   * A withdrawn or refused handoff settles the frame without recording a delivery.
   * `acceptedKind` identifies a Dispatch-confirmed Send or Aside as plain text or a slash command.
   * The channel uses it to record commands and decide what to reply when the relay closes.
   * Check the recipient before accepting. For commands the channel guards the handoff itself;
   * for other frames, call `startHandoff` after any reads and just before starting host work.
   * `guardWrite` waits for Stop after picture reads and before the host write.
   */
  prepare(
    rendered: RenderInboundResult,
    checkRecipient: () => void,
    startHandoff: () => void,
    frame?: UserTurnAcceptFrame,
    guardWrite?: GuardPersonWrite,
  ): Promise<PreparedUserTurn | undefined>
  /** Identifies possible turns for admission only; Dispatch still decides whether to accept. */
  withdrawalCandidate?(rendered: RenderInboundResult): DispatchDelivery | undefined
  /** Takes one of the mod's events, to recognise the row each delivered message turned out to
   *  be, which tags that row on the live view's frames. */
  observe(event: ModEvent): void
}

/** The text a row's content holds, so a row can be recognised by the message it carries: its text
 *  blocks alone, since a picture crosses as an image block that carries no text of its own. */
function rowText(content: readonly ModContentBlock[]): string {
  const pieces: string[] = []
  for (const block of content) {
    const text = block["text"]
    if (block.type === "text" && typeof text === "string") pieces.push(text)
  }
  return pieces.join("\n")
}

/** A delivery's content as Claude Code's own blocks: the text, and one image block per picture,
 *  as the Messages API shapes them (`@legion/pi-shared/delivery-pictures` answers an Oh My Pi
 *  host's blocks, whose images carry their bytes and type under other names). */
export function claudeContentBlocks(content: string | readonly ContentBlock[]): ModContentBlock[] {
  if (typeof content === "string") return [{ type: "text", text: content }]
  return content.map((block) =>
    block.type === "text"
      ? { type: "text", text: block.text }
      : {
          type: "image",
          source: { type: "base64", media_type: block.mimeType, data: block.data },
        },
  )
}

/** The effort a `/effort` pick names: one of the levels the view offers, or a number for a model
 *  that takes one; undefined for anything else, which runs as the command it is. */
function pickedEffort(value: string): ModEffort | undefined {
  const named = CLAUDE_EFFORT_LEVELS.find((level) => level === value)
  if (named !== undefined) return named
  const number = Number(value)
  return value !== "" && Number.isFinite(number) ? number : undefined
}

export function createUserTurnRouter(options: UserTurnRouterOptions): UserTurnRouter {
  const { reply, session, state, warn } = options
  const inPane = options.inbox !== undefined
  const waitingMs = options.commandWaitingMs ?? COMMAND_WAITING_MS
  /** The pictures this session has been shown, so one is sent once (`withDeliveredPictures`). */
  const shownPictures = new Set<string>()
  const awaited: AwaitedRow[] = []
  /** The deliveries this session has already answered, oldest first: every answer after the
   *  first has to ask Dispatch to post it (`post`). */
  const answered = new Set<string>()

  /** Expects the row a message is about to become, so the row is recorded as that message as soon
   *  as the session reports it - which it may do before the call that delivered it answers. */
  const expectRow = (body: string, messageId: string): AwaitedRow => {
    const row = { body, messageId }
    awaited.push(row)
    while (awaited.length > AWAITED_ROWS_MAX) awaited.shift()
    return row
  }

  const forgetRow = (row: AwaitedRow): void => {
    const index = awaited.indexOf(row)
    if (index >= 0) awaited.splice(index, 1)
  }

  const record = (row: string, messageId: string): void => {
    state.delivered(row, messageId).catch((error: unknown) => {
      warn(
        `could not record which Dispatch message a row of this session is — ${messageFor(error)}`,
      )
    })
  }

  const accepted = (
    rendered: RenderInboundResult,
    actorId: string,
    checkRecipient: () => void,
    frame: UserTurnAcceptFrame | undefined,
  ): Promise<AcceptedUserTurnDelivery | undefined> =>
    acceptUserTurn({
      actorId,
      checkRecipient,
      dispatch: () => options.dispatch(ACCEPT_TIMEOUT_MS),
      frame,
      handle: state.handle,
      handled: state.handled,
      rendered,
      warn: (refusal) => {
        const { delivery } = refusal
        if (refusal.reason === "handled") {
          warn(
            `a frame names the Dispatch attempt ${delivery.attempt} of message ${delivery.id}, which this session has already delivered; it arrives as a card`,
          )
          return
        }
        if (refusal.reason === "no-body") {
          warn(
            `Dispatch accepted message ${delivery.id} without the stored body to inject; it arrives as a card`,
          )
          return
        }
        if (refusal.reason === "landed") {
          warn(acceptLanded(delivery.id, refusal.error))
          return
        }
        warn(
          `Dispatch did not accept message ${delivery.id} as this session's turn (${messageFor(refusal.error)}); it arrives as a card`,
        )
      },
    })

  /** The person's message, as the session's own: a row of the turn running, or the prompt of a
   *  new one. Throws when the session could not take it, so the frame is sent again - which is
   *  why `eventId`, the frame's own Envoy event id, goes with it: the mod writes one event id
   *  once, so the copy Envoy sends next, which arrives as a card because this attempt is spent,
   *  is answered with the row this write left and the person's words reach the model one time
   *  (`./mod-session`, `../hooks/mod-writer.ts`, `writeOnce`). */
  const inject = async (
    delivery: DispatchDelivery,
    turn: AcceptedUserTurn,
    eventId: string | undefined,
    startHandoff: () => void,
    guardWrite: GuardPersonWrite | undefined,
  ): Promise<PersonWriteOutcome> => {
    const pictures = await withDeliveredPictures(
      turn.body,
      pictureAddresses(turn.body),
      () => options.dispatch(PICTURES_TIMEOUT_MS),
      false,
      shownPictures,
    )
    const write = async (): Promise<PersonWriteOutcome> => {
      startHandoff()
      const blocks = claudeContentBlocks(pictures.content)
      // Set the match before handing the message over: its transcript event may arrive before
      // the delivery answers. A Stop can still withdraw it before this callback runs.
      const expected = expectRow(turn.body, turn.messageId)
      if (!inPane) {
        let row: string | undefined
        try {
          row = await session.deliver({
            content: blocks,
            ...(eventId === undefined ? {} : { eventId }),
            messageId: turn.messageId,
            text: turn.body,
            recordRecovered: async (uuid) => {
              forgetRow(expected)
              await state.delivered(uuid, turn.messageId)
            },
            failed: (error) => {
              forgetRow(expected)
              void answer(delivery, typedInputReply(turn.body, { error: messageFor(error) }))
            },
          })
        } catch (error) {
          forgetRow(expected)
          if (!(error instanceof ComposerSendRefused)) throw error
          try {
            await post(delivery, { error: error.message })
          } catch (replyError) {
            if (!(replyError instanceof DispatchWriteLandedError)) throw replyError
            warn(replyWarning(delivery.id, replyError))
          }
          return "refused"
        }
        if (row !== undefined) record(row, turn.messageId)
      } else {
        const outcome = await options.inbox({
          content: turn.body,
          eventId: turn.messageId,
          messageId: turn.messageId,
          ...(blocks.length > 1 ? { blocks } : {}),
        })
        if (outcome !== "taken") {
          forgetRow(expected)
          return outcome
        }
      }
      for (const address of pictures.shown) shownPictures.add(address)
      return "taken"
    }
    return guardWrite === undefined ? write() : guardWrite(write)
  }

  /**
   * Posts one answer to a delivery, and asks Dispatch to post it when this session has answered
   * that delivery before. Dispatch settles a delivery attempt with the first reply it takes and
   * answers a later POST to the same attempt by handing the stored reply back, posting nothing
   * unless the request asks for a follow-up (`replyAfterAnswer`,
   * `packages/envoy/internal/dispatch/api/message_delivery.go`) - so without the ask the output
   * a waiting reply promised never reaches the person. The ask is decided before the post is
   * awaited, so a waiting reply and the output racing it cannot both be the first.
   */
  const post = async (
    delivery: DispatchDelivery,
    result: DeliveryReplyArgs,
    acceptingSessionId?: string,
  ): Promise<void> => {
    const key = handledAttemptKey(delivery.id, delivery.attempt)
    const followUp = answered.has(key)
    if (!followUp) {
      // A reply Dispatch refused leaves the attempt unsettled, and a follow-up on an unsettled
      // attempt is inserted as the first reply anyway, so the record is kept either way.
      rememberBounded(answered, key, ANSWERED_DELIVERIES_MAX)
    }
    await reply(delivery, { ...result, followUp }, acceptingSessionId)
  }

  /** Posts one reply to a delivery, naming on stderr how it ended (`replyWarning`): posted, where
   *  Dispatch made it and gave no copy of its answer (`DispatchWriteLandedError`), and the error's
   *  message says what was made; may or may not have been posted, where `mayHaveBeenPosted` says
   *  an attempt may have reached Dispatch; and not posted otherwise, which Dispatch refused or
   *  never received. */
  const answer = async (
    delivery: DispatchDelivery,
    body: string | undefined,
    acceptingSessionId?: string,
    outcome?: DeliveryReplyArgs["command_outcome"],
  ): Promise<void> => {
    if (body === undefined) return
    await post(
      delivery,
      { body, ...(outcome === undefined ? {} : { command_outcome: outcome }) },
      acceptingSessionId,
    ).catch((error: unknown) => {
      warn(replyWarning(delivery.id, error))
    })
  }

  /**
   * A person's pick of a model, which is their own `/model` message. Nothing of the run is
   * expected back as a row: Claude Code echoes the command it ran - `/model haiku` for the
   * `/model anthropic/haiku` the person sent, measured live on 2.1.310 (INFRA-1026) - and the
   * live view draws no row of a run of this session's at all, so their own line reaches the
   * page as the message Dispatch stored and nothing beside it.
   *
   * Which names a session can use is Claude Code's to say, and it says so before any turn.
   */
  const pickModel = async (value: string): Promise<string> => {
    const model = value.startsWith(`${CLAUDE_PROVIDER}/`)
      ? value.slice(CLAUDE_PROVIDER.length + 1)
      : value
    // A pane's Claude Code runs in print mode, where the model is the command's to change and
    // what the command printed says whether it did (`CLAUDE_MODEL_SET`); a terminal session's is
    // a `/config` row, which takes only one of the models the row lists and denies every other
    // value with its reason (`$.config.set`, measured on 2.1.310).
    let refused: string
    if (inPane) {
      const printed = (await session.runCommand("model", model)).trim()
      const lines = printed.split("\n")
      const successAt = CLAUDE_MODEL_SUBSTITUTED.test(lines[0] ?? "") ? 1 : 0
      if (lines[successAt]?.startsWith(CLAUDE_MODEL_SET) === true) {
        // Any line beside the success line is Claude Code's own (`CLAUDE_MODEL_SET`): the model
        // it put in force instead, a settings pin, a hook's messages. Its words are then the reply.
        return lines.length === 1 ? modelPicked(`${CLAUDE_PROVIDER}/${model}`) : printed
      }
      refused = printed
    } else {
      const set = await session.setModel(model)
      if (set.deny === undefined) return modelPicked(`${CLAUDE_PROVIDER}/${String(set.value)}`)
      refused = set.deny
    }
    // The models the live view's picker lists, bounded as the live view bounds the same read.
    const offered = await session
      .listConfig(AGENT_STREAM_CALL_TIMEOUT_MS)
      .then(listedModels)
      .catch((error: unknown) => ({ error: messageFor(error) }))
    throw new Error(modelNotSet(`${CLAUDE_PROVIDER}/${model}`, refused, offered))
  }

  /**
   * A `/` message: a pick of the model or the thinking level, or the command itself. Its output
   * is the reply; a command still running after `waitingMs` is answered twice, the waiting reply
   * first.
   */
  const runTyped = async (
    delivery: DispatchDelivery,
    body: string,
    acceptingSessionId: string,
  ): Promise<void> => {
    const typed = /^\/(\S+)/.exec(body)
    const name = typed?.[1] ?? ""
    const value = body.slice(typed?.[0].length ?? 0).trim()
    const effort = name === "effort" ? pickedEffort(value) : undefined
    if (!session.connected()) {
      await answer(
        delivery,
        typedInputReply(body, { error: "this session has no link to Claude Code" }),
        acceptingSessionId,
        "refused",
      )
      return
    }
    let running = true
    const waiting = setTimeout(() => {
      if (!running) return
      void answer(
        delivery,
        typedInputReply(body, {
          handled: "command",
          output: commandStillRunning(`/${name}`),
        }),
      )
    }, waitingMs)
    waiting.unref()
    let said: string | undefined
    let outcome: DeliveryReplyArgs["command_outcome"] = "ran"
    try {
      if (name === "model" && value !== "") said = await pickModel(value)
      else if (effort !== undefined) {
        const inForce = (await session.setEffort(effort)) ?? effort
        // The mod puts this effort on every later request from here on, so the header can say
        // so now rather than at the session's next turn.
        options.effortPicked(inForce)
        said = thinkingPicked(inForce)
      } else {
        // The person sees this command once, as the message Dispatch stored: the row Claude
        // Code echoes the run in is drawn nowhere (`pickModel`), so no row is expected for it.
        const output = await session.runCommand(name, value, body)
        if (
          name === "effort" &&
          /^Invalid argument: [^\r\n]+\. Valid options are: [^\r\n]+$/.test(output)
        ) {
          outcome = "refused"
        }
        // A command that printed nothing is answered all the same: `typedInputReply` has
        // nothing to say for an empty output, and silence is what the person was left with.
        const printed = typedInputReply(body, { handled: "command", output })
        said = printed ?? commandPrintedNothing(`/${name}`)
      }
    } catch (error) {
      said = typedInputReply(body, { error: messageFor(error) })
      // A missing acknowledgment proves neither execution nor refusal.
      outcome =
        error instanceof ModRequestNotSentError
          ? "not_sent"
          : error instanceof ModRequestUnansweredError
            ? undefined
            : "refused"
    } finally {
      running = false
      clearTimeout(waiting)
    }
    // A pick has run by now: the header shows its new value before the reply that names it
    // reaches the page.
    options.refreshSettings()
    await answer(delivery, said, acceptingSessionId, outcome)
  }

  /** A BTW: one question of the model with the conversation as its context, answered on Dispatch.
   *  It adds nothing to the conversation, and the frame is answered without waiting for it. Its
   *  answer never asks for a follow-up: a BTW is answered one time, and the rule that a frame
   *  this session is handed twice posts no second answer is what Dispatch leans on for it
   *  (`replyAfterAnswer`, `packages/envoy/internal/dispatch/api/message_delivery.go`), since
   *  nothing here guards a redelivered BTW and the fork would answer it afresh. A session with
   *  no link to Claude Code cannot ask the model, which is the error its BTW is answered with
   *  (`answerBtw`). */
  const runBtw = (delivery: DispatchDelivery): void => {
    answerBtw(
      delivery,
      async (question) => {
        if (!session.connected()) throw new Error("this session has no link to Claude Code")
        return session.fork(question)
      },
      reply,
      warn,
    )
  }

  return {
    withdrawalCandidate(rendered) {
      if (!isUserTurnCandidate(rendered)) return undefined
      const { delivery } = rendered
      return state.handled(handledAttemptKey(delivery.id, delivery.attempt)) ? undefined : delivery
    },
    async prepare(rendered, checkRecipient, startHandoff, frame, guardWrite) {
      const btw = rendered.delivery
      if (btw?.mode === "btw") {
        return {
          handoff: () => {
            startHandoff()
            runBtw(btw)
          },
        }
      }
      const acceptingSessionId = options.sessionId()
      const accept = await accepted(rendered, acceptingSessionId, checkRecipient, frame)
      if (accept === undefined) return undefined
      const { delivery, turn } = accept
      if (turn.body.startsWith("/")) {
        // The command starts in order but does not hold the queue until its reply.
        return {
          acceptedKind: "command",
          handoff: () => {
            void runTyped(delivery, turn.body, acceptingSessionId).catch((error: unknown) => {
              warn(`a command from Dispatch failed — ${messageFor(error)}`)
            })
          },
        }
      }
      return {
        acceptedKind: "plain",
        handoff: () =>
          inject(delivery, turn, rendered.envelope?.event_id, startHandoff, guardWrite),
      }
    },
    observe(event) {
      // The Claude Code session was handed this event before the router was (`startAgentStream`,
      // `./envoy-channel-server`): its turn tracking must not depend on a router existing.
      if (event.kind !== "append") return
      if (event.dispatchMessageId !== undefined) {
        record(event.uuid, event.dispatchMessageId)
        return
      }
      // A composer row belongs to Dispatch only when the mod matched the armed marker.
      if (awaited.length === 0 || (!inPane && event.origin.kind === "composer")) return
      const { message } = event
      if (message.type !== "user" && message.role !== "user") return
      // Every row is read as the text it carries. A command a person sent writes no row that
      // is theirs - Claude Code echoes the command it ran, in a row the live view draws
      // nothing of (`./agent-stream-claude`, `runsCommandRow`) - so nothing here waits for one
      // and nothing tags one.
      //
      // A row and a body are compared by the shared line rule (`comparableLines`,
      // `@legion/contracts`), each side joined back into one string to match on. A message
      // carrying a picture reaches the session as its text and one image block per picture
      // (`claudeContentBlocks`), and the row it becomes holds the text alone - either as the
      // person wrote it, markdown and all (measured on 2.1.310:
      // `/legion/scratch/tmp/i3-k5-pane/config/projects/-legion-scratch-tmp-i3-k5-pane-cwd/f376a3a9-6e75-461b-806b-22dea4e83ddf.jsonl:121`),
      // or with the markdown gone, as the live view measured it, since the picture is a block
      // of its own and no longer a word of the text. Taking the markdown off both sides
      // recognises the row either way, so the message is tagged with its Dispatch id and the
      // page shows it once. Both sides here are this session's own, which is why both are read
      // by the rule alone: the page reads a stored body by this same rule and so must not
      // drift from it, but it reads the streamed row - a frame any client of the bus can
      // publish - by a check of its own first (`turnSaysBody` and `rowLines`,
      // `packages/dispatch/web/src/features/agent-view/conversation.ts`).
      const said = comparableLines(rowText(message.content)).join("\n")
      const index = awaited.findIndex((row) => comparableLines(row.body).join("\n") === said)
      const row = awaited[index]
      if (row === undefined) return
      awaited.splice(index, 1)
      record(event.uuid, row.messageId)
    },
  }
}
