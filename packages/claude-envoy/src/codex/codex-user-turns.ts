import type { DispatchClient } from "@legion/envoy-client/dispatch-http"
import { messageFor } from "@legion/envoy-client/errors"
import { acceptUserTurn } from "@legion/pi-shared/accept-user-turn"
import { typedInputReply } from "@legion/pi-shared/dispatch-user-turn"
import {
  acceptLanded,
  answerBtw,
  replyWarning,
  type UserTurnRouter,
  type UserTurnRouterOptions,
} from "../user-turn-router"
import type { UserTurnState } from "../user-turn-state"
import type { CodexInboxItem } from "./codex-inbox"

/**
 * What a frame from Dispatch's Agents page becomes in a Codex session, the Codex
 * counterpart of `../user-turn-router`.
 *
 * - A BTW is answered in a throwaway copy of the session's conversation (`askSideQuestion`,
 *   `./codex-cli`) and the answer posted back as its reply; the session's own conversation is
 *   left as it was.
 * - A person's Send or Aside is accepted through the step both other hosts take
 *   (`acceptUserTurn`, `@legion/pi-shared/accept-user-turn`), and the body Dispatch stored is put
 *   into the session as the person's own words (`deliver`, `./codex-delivery`).
 * - A `/` message is answered that it was not run: Codex runs no command it did not read from its
 *   own terminal.
 *
 * Everything else keeps the card it renders as. A write Dispatch made and gave no copy of its
 * answer for (`DispatchWriteLandedError`: an accept, a reply, a BTW answer) is said as made, in
 * the words `../user-turn-router` says it in (`acceptLanded`, `replyWarning`, `btwAnswerWarning`
 * through `answerBtw`).
 */
export interface CodexUserTurnOptions {
  readonly sessionId: () => string
  readonly state: UserTurnState
  /** The session's Dispatch for one request, with `ms` to answer; undefined when Dispatch is not
   *  configured, and a rejection when its configuration cannot be read. */
  readonly dispatch: (ms: number) => Promise<DispatchClient | undefined>
  readonly reply: UserTurnRouterOptions["reply"]
  readonly deliver: (item: CodexInboxItem) => Promise<void>
  /** Answers a side question in a throwaway copy of the session's conversation. */
  readonly ask: (question: string) => Promise<string>
  /** Tells the live view the user message a person's message is about to become. */
  readonly expect: (text: string, dispatchMessageId: string) => void
  readonly warn: (text: string) => void
}

const ACCEPT_TIMEOUT_MS = 10_000

export const CODEX_COMMAND_REFUSAL =
  "a Codex session runs only the commands typed at its own terminal; nothing was sent"

export function createCodexUserTurnRouter(options: CodexUserTurnOptions): UserTurnRouter {
  const { state, warn } = options

  return {
    async prepare(rendered, checkRecipient, startHandoff, frame) {
      const btw = rendered.delivery
      if (btw?.mode === "btw") {
        return {
          handoff: () => {
            startHandoff()
            answerBtw(btw, options.ask, options.reply, warn)
          },
        }
      }
      const acceptingSessionId = options.sessionId()
      const accepted = await acceptUserTurn({
        actorId: acceptingSessionId,
        checkRecipient,
        dispatch: () => options.dispatch(ACCEPT_TIMEOUT_MS),
        frame,
        handle: state.handle,
        handled: state.handled,
        rendered,
        warn: (refusal) => {
          if (refusal.reason === "landed") {
            warn(acceptLanded(refusal.delivery.id, refusal.error))
            return
          }
          warn(
            `Dispatch message ${refusal.delivery.id} arrives as a card (${refusal.reason === "failed" ? messageFor(refusal.error) : refusal.reason})`,
          )
        },
      })
      if (accepted === undefined) return undefined
      const { delivery, turn } = accepted
      if (turn.body.startsWith("/")) {
        return {
          acceptedKind: "command",
          handoff: () => {
            const said = typedInputReply(turn.body, { error: CODEX_COMMAND_REFUSAL })
            if (said !== undefined) {
              void options
                .reply(delivery, { body: said, command_outcome: "refused" }, acceptingSessionId)
                .catch((error: unknown) => {
                  warn(replyWarning(delivery.id, error))
                })
            }
          },
        }
      }
      return {
        acceptedKind: "plain",
        handoff: () => {
          startHandoff()
          options.expect(turn.body, turn.messageId)
          return options.deliver({
            content: turn.body,
            dispatchMessageId: turn.messageId,
            ...(rendered.envelope?.event_id === undefined
              ? {}
              : { eventId: rendered.envelope.event_id }),
          })
        },
      }
    },
    observe() {
      // Codex reports no mod events: the live view tags a person's row from the transcript.
    },
  }
}
