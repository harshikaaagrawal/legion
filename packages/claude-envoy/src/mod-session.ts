// The Claude Code session as the router drives it (INFRA-1026): what the mod says is happening in
// it, and the calls that put something into it.
//
// Where a message goes — a row of the turn running, or the prompt of a new turn — and whether a
// turn that ended without reading a row is pointed at it are the mod's to decide, not this
// file's: the mod is the one process where the turn's events and this plugin's writes arrive in
// one order. Three review rounds found a race in deciding them here, each from the same cause —
// two posts whose order is not the order the session saw (INFRA-1026 review, rounds nine to
// eleven). So this file hands the mod one message and reads back the row it became
// (`session.message`, `../hooks/mod-protocol.ts`), and what is left here is what the row's own
// id answers:
//
//   - native `$.command.run` writes its rows after the API returns (19 ms and 90 ms later,
//     measured on 2.1.310), but those events can beat the independent RPC result. Nothing in
//     a row tells it from a command typed at the session's own terminal: both
//     carry `origin.kind` `engine`, and the command a row names need not be the one asked for,
//     since Claude Code runs `/cost` as `/usage` and `/model anthropic/haiku` as
//     `/model haiku`. A token-bound completion event precedes each opted-in run's rows in the
//     event stream, independently of its RPC result. A run claims the first echo within
//     `COMMAND_ECHO_MS` of completion and the output directly behind it. Every other command
//     row is a person's.
//   - the live view draws a row by what it is, and asks here by the row's own id
//     (`appendedRow`, `runsUnreadPrompt`). Both are answered from the stamp the mod puts on the
//     row's own event (`ModEvent`'s `wrote`), which is in place before the view reads that
//     event, since the server hands every event here first (`./envoy-channel-server`).
//
// Nothing in this file opens a socket or reads the link's stream: the live view reads the mod's
// events and hands each one here (`observe`).
import { randomUUID } from "node:crypto"
import { messageFor } from "@legion/envoy-client/errors"
import {
  type ComposerRecovery,
  type ComposerRecoveryResult,
  HOST_STOPPED,
  type ModCallArguments,
  type ModCallResults,
  type ModConfigRow,
  type ModContentBlock,
  type ModEffort,
  type ModEvent,
  type ModSessionState,
  type ModUnreadMessage,
  type ModWithdrawal,
  RECOVERY_MARKER_PREFIX,
} from "../hooks/mod-protocol"
import { rememberBounded } from "./bounded-set"
import { claudeCommandOutput, claudeEchoedCommandLine } from "./claude-rows"
import type { ModLink } from "./mod-link"
import type { TmuxPaneInput } from "./session-title"

const COMPOSER_TIMEOUT_MS = 3_000

export class ComposerSendRefused extends Error {}

export type ModStopEvent =
  | { readonly kind: "state"; readonly state: ModSessionState | undefined }
  | Extract<ModEvent, { kind: "hello" | "turn-start" | "turn-complete" }>

export interface ModStopSession {
  connected(): boolean
  stopState(timeoutMs?: number): Promise<ModSessionState>
  armStop(args: ModCallArguments["session.withdraw"], timeoutMs: number): Promise<boolean>
  /** Drops the withdrawal armed under `token`, within `timeoutMs`. Where a turn's end already
   *  committed it, answers that withdrawal once its note is appended; undefined where nothing was
   *  committed, where the answer does not say (a mod built before it could), or past the bound. */
  cancelStop(token: string, timeoutMs: number): Promise<ModWithdrawal | undefined>
  watchStopEvents(report: (event: ModStopEvent) => void): () => void
}

/**
 * How long a card's write may take before its caller gives up on it (`show`).
 *
 * The mod answers as soon as the session has the message: a `$.session.append` into the turn
 * running resolved in 9 ms on 2.1.310, and an idle `$.prompt.submit` in 81 ms to 166 ms, each
 * with the row already written (`/legion/scratch/tmp/infra-1026-spike/logs`). What can take
 * longer is a person typing in the moment the mod found the session idle: the prompt then waits
 * for their turn to end — 8.5 s, 11.2 s and 12.4 s in the submits recorded — and the mod's own
 * store costs a little more under load (a `get` of 114 ms and a `set` of 175 ms were seen,
 * `/legion/scratch/tmp/infra-1026-store`). Thirty seconds covers all of that; past it the frame
 * is left unanswered, Envoy sends it again, and the mod's record of the event id is what keeps
 * the one message from being written twice (`../hooks/mod-writer.ts`, `writeOnce`).
 */
const SHOW_TIMEOUT_MS = 30_000

/**
 * How long a `$.command.run` may take. A command waits for the turn running and for a dialog at
 * the terminal, neither of which has a bound of its own; a day is past any of that and inside
 * the 32-bit range a timer takes. What a person sees meanwhile is the router's waiting reply,
 * posted ten seconds in.
 */
const COMMAND_TIMEOUT_MS = 24 * 60 * 60 * 1_000

/** How long a `$.model.fork` may take: one model call with the conversation as its context, which
 *  the link's own 30 seconds would cut short. */
const FORK_TIMEOUT_MS = 10 * 60 * 1_000

/**
 * How long a run whose echo row has been claimed waits for the output row Claude Code wrote
 * behind it. The row reaches this process as a `session.append` event on a post of its own, so
 * it and the call's result can cross: measured on 2.1.310, the row followed the result by 29 ms
 * for `/context` (`/legion/scratch/tmp/infra-1026-spike/logs/mod3-q7-int.jsonl:70-73`) and by
 * 158 ms for `/effort low` (`logs/mod3-q2-310.jsonl:98-102`). Two seconds is more than ten times
 * either, and it is all a command that wrote no row costs the person before they are told it
 * printed nothing.
 */
const COMMAND_OUTPUT_MS = 2_000

/**
 * How long after its own answer a `$.command.run` may still claim the echo row Claude Code
 * wrote for it.
 *
 * Measured on live Claude Code 2.1.310 (INFRA-1026): a `/model haiku` this session ran answered
 * at 08:14:06.839 and its echo row landed at 08:14:06.858, 19 ms later; an earlier recording of
 * the same shape put that echo 90 ms after the answer. One second is more than ten times the
 * longest seen.
 *
 * It is bounded at all because a run that claims every later row takes rows that are not its
 * own: a Dispatch `/cost` whose dialog waited for the person was asked at 08:09:56.390 and had
 * written no row of its own when the person typed `/config` at their own terminal 36 seconds
 * later, and the rule before this one gave that run the person's echo and output rows - the
 * person's command vanished from the live view, and their `/cost` reply read
 * `Config dialog dismissed`.
 */
const COMMAND_ECHO_MS = 1_000

/** The most claimed rows of one kind this session remembers (`rememberBounded`). The live view
 *  asks about a row in the same tick this session claimed it (`runsCommandRow`,
 *  `runsUnreadPrompt`, `appendedRow`), so a handful would answer every ask; this is the bound
 *  that keeps a record from growing for the session's life. */
const CLAIMED_ROWS_MAX = 64

/** The session's model, as a `/config` row names it. */
const MODEL_CONFIG_KEY = "model"

export interface ModSession extends ModStopSession {
  /** Refresh the mod's authoritative state when the channel server (re)connects. */
  refreshStopState(): void
  /** Take one of the mod's events. The live view hands over every event it reads, in order. */
  observe(event: ModEvent): void
  /**
   * Whether the row `row` names is the echo row a `$.command.run` of this session's claimed,
   * which is the row the live view must not draw as a person's message: Claude Code echoes the
   * command it ran rather than the one that was asked for - `/cost` ran as `/usage`, and
   * `/model anthropic/haiku` as `/model haiku`, measured live on 2.1.310 (INFRA-1026) - so the
   * echo drawn is a second message the person never wrote, beside Dispatch's stored copy of the
   * one they did send.
   *
   * One echo row per run, claimed inside `COMMAND_ECHO_MS` of the native command's completion:
   * `origin` separates nothing, since both reach `{"kind":"engine"}` (measured on live
   * Claude Code 2.1.310). Every other command row is a person's own.
   */
  runsCommandRow(row: string): boolean
  /**
   * Whether the row `row` names is the row Claude Code wrote for the prompt this session
   * pointed the model at unread messages with (`unreadRowPrompt`), which the live view must not
   * draw: that prompt quotes rows the view has already drawn, so drawn it shows a viewer each
   * of those messages twice.
   *
   * Answered from the stamp the mod put on the row's own event (`ModEvent`'s `wrote`), as
   * `appendedRow` is. Read instead off the prompt's wording, a card carrying those words — a
   * review of this code, or a message quoting one — was a card the view never drew (INFRA-1026
   * review, round ten). Every other prompt row is a person's own prompt or a card an idle
   * session took, and the view draws it.
   */
  runsUnreadPrompt(row: string): boolean
  /**
   * Whether the row `row` names is the row one message this session was handed became: a card
   * or a person's message appended into the turn running. Claude Code marks such a row
   * `isMeta`, which the live view draws nothing of otherwise, so this is the one `isMeta` row
   * it must draw (`./agent-stream-claude`).
   *
   * Answered from the stamp the mod put on the row's own event (`ModEvent`'s `wrote`), which
   * the mod sends for the rows it appended itself: Claude Code does not re-enter a mod's own
   * `session.append` hook for them (`../hooks/mod.ts`). The stamp is what separates such a row
   * from another installed plugin's append, which reaches that hook under a `plugin` origin of
   * its own — `{"kind":"plugin","name":"<the other plugin>"}`, measured in the issue's spike
   * (`/legion/scratch/tmp/infra-1026-spike/logs`, where `spike-mod2` and `spike-mod3p` name
   * themselves) — so a rule keeping every `plugin` origin drew another mod's model-facing
   * context as the person's words (INFRA-1026 review, round ten).
   */
  appendedRow(row: string): boolean
  /**
   * Hand the session one card: an Envoy delivery that is not the person's own message — an ask
   * answer, a teammate's or an architect's message, an issue event, a notice of Envoy's own.
   *
   * The mod decides what the card becomes: the prompt of a new turn while nothing is running,
   * submitted without `asUser` as the card's own text and stored nowhere else — an append
   * starts nothing, so a card only appended would sit there until the person typed (INFRA-1026
   * review), and a card appended *and* quoted by a prompt reached the model twice (INFRA-1026,
   * handoff v6: both of the Agents page's rows 8 and 10 of session 225642d4 carried the one
   * card) — or a row of the turn running, which the model reads at that turn's next request and
   * which one prompt of the mod's quotes in full when the turn ends without a request having
   * read it (`unreadRowPrompt`).
   *
   * It resolves when the mod answers with the write the card became - a row appended, or a
   * prompt the engine took - and on nothing else: that answer is the proof the session has the
   * card. A session that cannot take it — stopped, wedged,
   * gone — answers nothing, so this rejects when `showMs` is up, the frame goes unanswered, and
   * Envoy sends the card again (check k7's SIGSTOP, message, SIGKILL and `claude --resume <id>`
   * clause). That resend is written once: the mod records the row each `eventId` became and
   * answers a copy of that event from the record, writing nothing (`../hooks/mod-writer.ts`,
   * `writeOnce`). A card with no `eventId` — a notice this server writes for itself — is
   * written as it comes.
   */
  show(card: {
    readonly text: string
    readonly content: readonly ModContentBlock[]
    readonly eventId?: string
  }): Promise<void>
  /**
   * Hand the session a person's own message, as their own words (`asUser`). The mod decides
   * what it becomes, as it does for a card: a row of the turn running, or the prompt of a new
   * turn.
   *
   * As a row it resolves with the row's id, which the caller records as that Dispatch message.
   * As a prompt it resolves with undefined: the row is the prompt's, and the caller recognises
   * it by its text. A prompt the session dropped reaches the caller through `failed`, since the
   * person is owed a reply on Dispatch for a message their session refused; anything else that
   * went wrong rejects, leaving the frame for Envoy to send again.
   *
   * It carries the frame's Envoy event id exactly as a card does, and for the same reason: when
   * the mod's answer is late this rejects, the frame goes unanswered and Envoy sends it again,
   * and the resend arrives as a *card* — the Dispatch attempt is spent, so the accept refuses
   * it (`./user-turn-router`, `acceptUserTurn`). Without the id the two writes are two records
   * and the model reads the person's words twice, once as their own prompt and once as a card;
   * with it the resend finds the row this write left and nothing is written again
   * (`../hooks/mod-writer.ts`, `writeOnce`).
   */
  deliver(input: {
    readonly text: string
    /** The Dispatch message the text is, which the prompt at an unread row names. */
    readonly messageId: string
    readonly content: readonly ModContentBlock[]
    /** The Envoy event this message is, which the mod's write is idempotent by; absent only for
     *  a message that reached this session as no frame of Envoy's. */
    readonly eventId?: string
    readonly failed?: (error: unknown) => void
    /** For composer recovery, persist attribution before returning the delivery's answer. */
    readonly recordRecovered?: (uuid: string) => Promise<void>
  }): Promise<string | undefined>
  runCommand(command: string, args: string, dispatchLine?: string): Promise<string>
  fork(prompt: string): Promise<string>
  /** Asks Claude Code to put `model` in force through its `/config` row `model`, and answers
   *  what it did: the value it put in force, or why it refused the value (`deny`). */
  setModel(model: string): Promise<ModCallResults["config.set"]>
  /** The session's `/config` rows (`$.config.list()`), whose `model` row lists the models a
   *  pick may name, or a rejection once `timeoutMs` passes with no answer. */
  listConfig(timeoutMs: number): Promise<readonly ModConfigRow[]>
  setEffort(effort: ModEffort | null): Promise<ModEffort | null>
}

export interface ModSessionOptions {
  readonly link: Pick<ModLink, "request" | "connected">
  readonly pane?: TmuxPaneInput
  readonly warn: (text: string) => void
  readonly commandOutputMs?: number
  readonly commandEchoMs?: number
  /** How long a card's write waits for the mod's answer; `SHOW_TIMEOUT_MS` by default, named by
   *  the tests that drive it. */
  readonly showMs?: number
}

/** One command and its bounded row collector. A run waits without claiming rows until its
 *  token's completion event or RPC result arrives. Native panels keep the command's ordinary
 *  lifetime without owning unrelated terminal rows. */
interface CommandRun {
  token: string
  rows?: Promise<string>
  /** Whether this run may claim its one echo within the completion's bounded window. */
  claiming: boolean
  /** The echo row this run claimed, which is the row the live view draws nothing of. */
  echo?: string
  claimed?: () => void
  output?: string
  arrived?: () => void
  cancel?: () => void
}

/**
 * What a `$.command.run` result says the command printed, or undefined where it says nothing
 * and the output row is the only place the output is.
 *
 * Measured on 2.1.310 in a terminal session: `/context` resolves `{context: ["## Context Usage…
 * "]}` with no `text` field at all
 * (`/legion/scratch/tmp/infra-1026-spike/logs/mod3-q7-int.jsonl:70-73`), and `/effort low`
 * resolves `{}` (`logs/mod3-q2-310.jsonl:98-102`). A `context` entry is Claude Code's own
 * markdown of the table, where the output row holds the terminal's drawing of it, escape codes
 * and all, so it is read before the row and after the text.
 */
function resultOutput(result: ModCallResults["command.run"]): string | undefined {
  if (result.text !== undefined && result.text.trim() !== "") return result.text
  const context = result.context?.join("\n\n")
  return context !== undefined && context.trim() !== "" ? context : undefined
}

/**
 * The session behind `options.link`. Every call rejects when the mod does not answer; the caller
 * decides what a frame does then, and nothing here writes to the session on its own.
 */
export function modSession(options: ModSessionOptions): ModSession {
  const { link, warn } = options
  let turnRevision = 0
  let lastStopEvent: ModStopEvent | undefined
  const stopListeners = new Set<(event: ModStopEvent) => void>()
  const reportStopEvent = (event: ModStopEvent): void => {
    lastStopEvent = event
    turnRevision += 1
    for (const report of stopListeners) report(event)
  }
  const stopState = async (timeoutMs = 1_000): Promise<ModSessionState> => {
    const result = await link.request("session.state", undefined, { timeoutMs })
    if (typeof result?.interactive !== "boolean" || !Array.isArray(result.unread)) {
      throw new Error("the Claude Code mod did not report its current state")
    }
    return result
  }
  const recover = async (
    recovery: ComposerRecovery,
    beforeCommand?: (token: string) => void,
  ): Promise<ComposerRecoveryResult> => {
    const pane = options.pane
    if (pane === undefined) throw new Error("this session has no verified tmux pane")
    const revision = turnRevision
    await pane.verify()
    const token = randomUUID()
    const deadline = Date.now() + COMPOSER_TIMEOUT_MS
    const signal = AbortSignal.timeout(COMPOSER_TIMEOUT_MS)
    const remaining = (): number => Math.max(1, deadline - Date.now())
    const stillCurrent = (): boolean =>
      revision === turnRevision && !signal.aborted && Date.now() < deadline
    let sent = false
    let completed = false
    try {
      const prepared = await link.request(
        "composer.prepare",
        { token, deadline, recovery },
        { timeoutMs: remaining() },
      )
      if (prepared.deny !== undefined) throw new Error(prepared.deny)
      sent = await pane.key(
        "Enter",
        {
          ready: async () => {
            const result = await link.request(
              "composer.ready",
              { token },
              { timeoutMs: remaining() },
            )
            return result.ready && stillCurrent()
          },
          current: stillCurrent,
          beforeWrite: () => undefined,
        },
        signal,
      )
      if (!sent) throw new Error("the composer changed before the guarded Enter")
      const result = await link.request(
        "composer.finish",
        { token, sent },
        { timeoutMs: remaining() + (recovery.kind === "prompt" ? 300 : 0) },
      )
      if (result.kind !== "command") {
        completed = true
        return result
      }
      if (recovery.kind !== "command" || !stillCurrent()) {
        throw new Error("the guarded command admission expired")
      }
      beforeCommand?.(token)
      // Only an acknowledged admission gets the ordinary command lifetime.
      const output = await link.request(
        "composer.run",
        { token },
        { timeoutMs: COMMAND_TIMEOUT_MS },
      )
      completed = true
      return { kind: "command", output }
    } finally {
      if (!completed) {
        const cleanup = link
          .request("composer.finish", { token, sent: false }, { timeoutMs: 300 })
          .catch(() => undefined)
        // A failed admission must reach Dispatch at its short bound, not after another RPC.
        // The mod also revokes the slot and restores the draft at the original deadline.
        if (recovery.kind === "prompt") await cleanup
      }
    }
  }
  const commandRuns: CommandRun[] = []
  const claimedEchoes = new Set<string>()
  const claimedUnreadPrompts = new Set<string>()
  const claimedAppends = new Set<string>()
  let behindEcho: CommandRun | undefined
  const outputMs = options.commandOutputMs ?? COMMAND_OUTPUT_MS
  const echoMs = options.commandEchoMs ?? COMMAND_ECHO_MS
  const showMs = options.showMs ?? SHOW_TIMEOUT_MS

  const runsCommandRow = (row: string): boolean => claimedEchoes.has(row)
  const runsUnreadPrompt = (row: string): boolean => claimedUnreadPrompts.has(row)
  const appendedRow = (row: string): boolean => claimedAppends.has(row)

  /** Claim one echo within the native completion's short window, then its adjacent stdout.
   *  Both a terminal command and a plugin command carry the engine origin, and the native
   *  parser may canonicalize names and arguments, so neither origin nor text identifies a run. */
  const commandRow = (uuid: string, content: readonly ModContentBlock[]): void => {
    if (claudeEchoedCommandLine(content) !== undefined) {
      const claiming = commandRuns.find((waiting) => waiting.claiming)
      behindEcho = claiming
      if (claiming === undefined) return
      claiming.claiming = false
      claiming.echo = uuid
      rememberBounded(claimedEchoes, uuid, CLAIMED_ROWS_MAX)
      claiming.claimed?.()
      return
    }
    const run = behindEcho
    behindEcho = undefined
    const output = claudeCommandOutput(content)
    if (output === undefined || run === undefined) return
    run.output = output
    run.arrived?.()
  }

  const endRun = (run: CommandRun): void => {
    run.claiming = false
    run.cancel?.()
    delete run.cancel
    delete run.claimed
    delete run.arrived
    if (behindEcho === run) behindEcho = undefined
    const at = commandRuns.indexOf(run)
    if (at !== -1) commandRuns.splice(at, 1)
  }

  const commandRowsOf = async (run: CommandRun): Promise<string> => {
    let cancelled = false
    let release: (() => void) | undefined
    run.cancel = () => {
      cancelled = true
      release?.()
    }
    try {
      const echoed = Promise.withResolvers<void>()
      const echoTimer = setTimeout(echoed.resolve, echoMs)
      echoTimer.unref()
      run.claimed = () => {
        clearTimeout(echoTimer)
        echoed.resolve()
      }
      release = run.claimed
      run.claiming = true
      await echoed.promise
      run.claiming = false
      if (cancelled || run.echo === undefined) return ""
      if (run.output === undefined) {
        const waited = Promise.withResolvers<void>()
        const timer = setTimeout(waited.resolve, outputMs)
        timer.unref()
        run.arrived = () => {
          clearTimeout(timer)
          waited.resolve()
        }
        release = run.arrived
        await waited.promise
      }
      return run.output ?? ""
    } finally {
      endRun(run)
    }
  }

  const written = async (
    message: ModUnreadMessage,
    content: readonly ModContentBlock[],
    eventId: string | undefined,
  ): Promise<ModCallResults["session.message"]> =>
    await link.request(
      "session.message",
      { content, message, ...(eventId === undefined ? {} : { eventId }) },
      { timeoutMs: showMs },
    )

  return {
    connected: () => link.connected(),
    stopState,
    async armStop(args, timeoutMs) {
      const result = await link.request("session.withdraw", args, { timeoutMs })
      return result.armed
    },
    async cancelStop(token, timeoutMs) {
      try {
        const { stop } = await link.request("session.withdraw-cancel", { token }, { timeoutMs })
        return stop?.token === token ? stop : undefined
      } catch (error) {
        warn(
          `a Stop's cancel of token ${token} got no answer from the mod, which may have withdrawn its messages — ${messageFor(error)}`,
        )
        return undefined
      }
    },
    watchStopEvents(report) {
      stopListeners.add(report)
      if (lastStopEvent !== undefined) report(lastStopEvent)
      return () => {
        stopListeners.delete(report)
      }
    },
    refreshStopState() {
      const revision = turnRevision
      void stopState().then(
        (state) => {
          if (revision === turnRevision) reportStopEvent({ kind: "state", state })
        },
        () => {
          if (revision === turnRevision) reportStopEvent({ kind: "state", state: undefined })
        },
      )
    },
    observe(event) {
      if (event.kind === "hello" || event.kind === "turn-start" || event.kind === "turn-complete") {
        reportStopEvent(event)
      }
      if (event.kind === "command-complete") {
        const run = commandRuns.find((waiting) => waiting.token === event.token)
        if (run !== undefined) run.rows ??= commandRowsOf(run)
      }
      if (event.kind !== "append") return
      if (event.door === "command") commandRow(event.uuid, event.message.content)
      // What the mod stamped the row it wrote: the row one message became, which is the one
      // `isMeta` row the live view draws, or the row of the prompt pointing the model at
      // messages a turn never read, which that view draws nothing of. Claimed here, where the
      // event arrives, and nowhere else: the server hands every event to this session before
      // the view records it (`./envoy-channel-server`), so the claim is in place for the row
      // being recorded, while a claim made from the answer of the call that wrote the row
      // lands after the view has already read it (INFRA-1026 k2, measured live on 2.1.310 — a
      // card delivered into a running turn reached the model and was drawn nowhere).
      if (event.wrote === "message") rememberBounded(claimedAppends, event.uuid, CLAIMED_ROWS_MAX)
      if (event.wrote === "pointer") {
        rememberBounded(claimedUnreadPrompts, event.uuid, CLAIMED_ROWS_MAX)
      }
    },
    async show({ text, content, eventId }) {
      const answer = await written({ kind: "card", text }, content, eventId)
      if (answer.deny !== undefined) throw new Error(`the session refused the card: ${answer.deny}`)
    },
    async deliver({ text, messageId, content, eventId, failed, recordRecovered }) {
      let answer: ModCallResults["session.message"]
      try {
        answer = await written({ kind: "person", messageId, text }, content, eventId)
      } catch (error) {
        // The mod answered nothing: the frame stays unanswered and Envoy sends it again, which
        // the Dispatch attempt this message was accepted under turns into a card
        // (`./user-turn-router`, `acceptUserTurn`) — written once, because that card carries
        // the event id this write carried.
        warn(`a message from Dispatch did not enter this session — ${messageFor(error)}`)
        throw error
      }
      if (answer.deny !== undefined) {
        let reason = answer.deny
        if (
          answer.as === "prompt" &&
          reason === HOST_STOPPED &&
          recordRecovered !== undefined &&
          !text.startsWith("/")
        ) {
          try {
            const result = await recover({
              kind: "prompt",
              marker: `${RECOVERY_MARKER_PREFIX}${randomUUID()}`,
              text,
              messageId,
              ...(eventId === undefined ? {} : { eventId }),
            })
            if (result.kind === "prompt") {
              await recordRecovered(result.uuid)
              return undefined
            }
            reason = result.kind === "refused" ? result.reason : "the guarded prompt wrote no row"
          } catch (error) {
            reason = messageFor(error)
          }
          throw new ComposerSendRefused(reason)
        }
        const refusal = new Error(`the session dropped the prompt: ${reason}`)
        // A prompt the session dropped is the person's to be told about: their own words were
        // refused, and Dispatch is where they are waiting. A row it refused is this server's
        // failure to write, and the frame is left for Envoy to send again.
        if (answer.as !== "prompt" || failed === undefined) throw refusal
        warn(`a message from Dispatch did not enter this session — ${messageFor(refusal)}`)
        failed(refusal)
        return undefined
      }
      // The row of a prompt is the prompt's own, which the caller recognises by its text; the
      // row of an append is this message's, and the caller records it as that Dispatch message.
      return answer.as === "row" ? answer.uuid : undefined
    },
    appendedRow,
    runsCommandRow,
    runsUnreadPrompt,
    async runCommand(command, args, dispatchLine) {
      const run: CommandRun = { claiming: false, token: randomUUID() }
      commandRuns.push(run)
      try {
        let result = await link.request(
          "command.run",
          { command, ...(args === "" ? {} : { args }), token: run.token },
          { timeoutMs: COMMAND_TIMEOUT_MS },
        )
        if (result.stopped === true) {
          if (dispatchLine === undefined || options.pane === undefined)
            throw new Error(HOST_STOPPED)
          const recovered = await recover(
            { kind: "command", text: dispatchLine, command, args },
            (token) => {
              run.token = token
            },
          )
          if (recovered.kind === "refused") throw new Error(recovered.reason)
          if (recovered.kind !== "command") {
            throw new Error("Claude Code did not run the guarded command")
          }
          result = recovered.output
        }
        run.rows ??= commandRowsOf(run)
        // Prefer the result's text, then its context, then the stdout behind the claimed echo.
        return resultOutput(result) ?? (await run.rows)
      } catch (error) {
        // A failed guard or finish must not claim the person's next terminal command.
        endRun(run)
        throw error
      }
    },
    async fork(prompt) {
      const result = await link.request("model.fork", { prompt }, { timeoutMs: FORK_TIMEOUT_MS })
      if (!result.isAnswered) throw new Error(result.reason)
      return result.text
    },
    async setModel(model) {
      return await link.request("config.set", { key: MODEL_CONFIG_KEY, value: model })
    },
    async listConfig(timeoutMs) {
      return await link.request("config.list", undefined, { timeoutMs })
    },
    async setEffort(effort) {
      const result = await link.request("set-effort", { effort })
      return result.effort
    },
  }
}
