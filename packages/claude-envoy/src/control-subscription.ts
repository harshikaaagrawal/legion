import {
  type AgentStreamControlMessage,
  type AgentStreamHistoryRequest,
  type AgentStreamInterrupt,
  type AgentStreamInterruptAnswer,
  agentStreamControlSubject,
  parseAgentStreamHistoryRequest,
  parseAgentStreamInterrupt,
} from "@legion/contracts"
import { messageFor } from "@legion/envoy-client/errors"
import type { ChannelConnection, ChannelTopicSubscription } from "./channel-topics"

const encoder = new TextEncoder()
const decoder = new TextDecoder()

/** How long the view waits before taking its control subject again after the subscription's
 *  iterator ended, which is what a dropped connection looks like from here. */
const RESUBSCRIBE_MS = 1_000

export interface ControlSubscriptionOptions {
  /** The session's NATS connection as the view starts: the server swaps in a new one when it
   *  closes for good (`useConnection`). */
  readonly connection: ChannelConnection
  /** The session id the view names now, which the control subject names: it moves at a `/clear`
   *  or a `/new` (`moved`). */
  readonly session: () => string
  /**
   * Settles once the session's NATS connection is admitted as `session`, where the connection is
   * admitted as one session at a time: under its broker token a new id is the connection's only
   * once the move lands (`followSession`), and a subscribe before then is refused and closed by
   * the server. Where this is absent the connection may take every id's subjects, and the subject
   * is taken at once.
   */
  readonly admitted?: (session: string) => Promise<void>
  /**
   * Whether a viewer can take this session: false where the session's inbound is the listener's
   * relay socket (`ENVOY_INBOUND=listener`), which carries no agent stream
   * (`@legion/envoy-client/listener-relay`), so the control subject is never taken, no viewer arms
   * the view's publisher, and no frame goes out. True by default.
   */
  readonly liveView?: boolean
  readonly warn: (text: string) => void
  readonly answer: (
    request: AgentStreamControlMessage,
    replying: boolean,
    forSession: string,
  ) => string | undefined | Promise<string | undefined>
  readonly history?: (
    request: AgentStreamHistoryRequest,
    forSession: string,
  ) => Promise<string | undefined>
  /** Handles a validated interrupt with a reply subject without arming a viewer. */
  readonly interrupt?: (request: AgentStreamInterrupt) => Promise<AgentStreamInterruptAnswer>
}

export interface ControlSubscription {
  readonly stopped: boolean
  /** Publishes on the connection held now, unless the view stopped. A closed connection throws on
   *  a publish, and a throw here would end the view's reader for good, so its frames are dropped
   *  until the server swaps in a new connection; the ring keeps them for a replay. */
  publish(subject: string, payload: string): void
  start(): void
  moved(): void
  /** The session's NATS connection closed for good and the server opened `connection` in its
   *  place (`channelReopener`): frames go out on it from now on, and the control subject is taken
   *  on it again once the connection is admitted as the session. */
  useConnection(connection: ChannelConnection): void
  stop(): void
}

export function controlSubscription(options: ControlSubscriptionOptions): ControlSubscription {
  /** The session's connection now; the server swaps in a new one when it closes for good. */
  let connection = options.connection
  let subscription: ChannelTopicSubscription | undefined
  let stopped = false
  let sessionEpoch = 0

  const publish = (subject: string, payload: string): void => {
    if (!stopped && !connection.isClosed()) connection.publish(subject, encoder.encode(payload))
  }
  const warnControl = (error: unknown): void => {
    options.warn(`a live view control message failed — ${messageFor(error)}`)
  }

  const pump = async (
    taken: ChannelTopicSubscription,
    forSession: string,
    on: ChannelConnection,
  ): Promise<void> => {
    const current = (): boolean =>
      !stopped && subscription === taken && connection === on && options.session() === forSession
    const send = (reply: string, answer: string | undefined): void => {
      if (answer !== undefined && current() && !on.isClosed()) {
        on.publish(reply, encoder.encode(answer))
      }
    }
    try {
      for await (const message of taken) {
        if (!current() || on.isClosed()) break
        // Malformed JSON or a failed publish must not end the iterator.
        try {
          const parsed: unknown = JSON.parse(decoder.decode(message.data))
          if (typeof parsed !== "object" || parsed === null) continue
          const request = parsed as AgentStreamControlMessage | AgentStreamInterrupt
          const reply = message.reply
          if (request.type === "interrupt") {
            if (options.interrupt === undefined || reply === undefined || reply === "") continue
            const interrupt = parseAgentStreamInterrupt(parsed)
            if (interrupt === null) continue
            const epoch = sessionEpoch
            // Keep reading watch/replay while Stop settles; reply on the connection held then.
            void options
              .interrupt(interrupt)
              .then((answer) => {
                if (sessionEpoch === epoch) publish(reply, JSON.stringify(answer))
              })
              .catch(warnControl)
            continue
          }
          if (options.history !== undefined && reply !== undefined && reply !== "") {
            const history = parseAgentStreamHistoryRequest(parsed)
            if (history !== null) {
              void options
                .history(history, forSession)
                .then((answer) => send(reply, answer))
                .catch(warnControl)
              continue
            }
          }
          if (request.type !== "replay" && request.type !== "watch") continue
          const answer = options.answer(request, reply !== undefined, forSession)
          if (reply === undefined || answer === undefined) continue
          if (typeof answer === "string") send(reply, answer)
          else void answer.then((value) => send(reply, value)).catch(warnControl)
        } catch (error) {
          warnControl(error)
        }
      }
    } catch {
      // A dead iterator is a dropped connection, taken again below.
    }
    if (stopped || subscription !== taken || options.session() !== forSession) return
    subscription = undefined
    const retry = setTimeout(() => {
      if (stopped || options.session() !== forSession || subscription !== undefined) return
      subscribeWhenAdmitted(forSession)
    }, RESUBSCRIBE_MS)
    retry.unref()
  }

  /** Takes the control subject on the connection held now. A closed one throws on a subscribe, so
   *  the subject waits for the connection the server swaps in (`useConnection`). */
  function subscribe(): void {
    if (stopped || options.liveView === false || connection.isClosed()) return
    subscription?.unsubscribe()
    const forSession = options.session()
    const taken = connection.subscribe(agentStreamControlSubject(forSession))
    subscription = taken
    void pump(taken, forSession, connection)
  }

  /** Takes `forSession`'s control subject once the connection may take it (`admitted`), unless the
   *  view moved on or took it meanwhile: a move whose credential move has not landed leaves the
   *  connection unable to take the new id's subjects, on the connection it began on and on any the
   *  server swaps in before the move lands. */
  function subscribeWhenAdmitted(forSession: string): void {
    const admitted = options.admitted?.(forSession)
    if (admitted === undefined) {
      subscribe()
      return
    }
    void admitted.then(() => {
      if (!stopped && options.session() === forSession && subscription === undefined) subscribe()
    })
  }

  return {
    get stopped(): boolean {
      return stopped
    },
    publish,
    start(): void {
      // The first subject goes through the gate too: a view starts after its session does, which
      // can be after a `/clear` or a `/new` whose move has not landed.
      subscribeWhenAdmitted(options.session())
    },
    moved(): void {
      sessionEpoch += 1
      subscription?.unsubscribe()
      subscription = undefined
      subscribeWhenAdmitted(options.session())
    },
    useConnection(next: ChannelConnection): void {
      connection = next
      if (stopped) return
      // The subscription on the closed connection is dead; the new one is taken through the gate.
      subscription?.unsubscribe()
      subscription = undefined
      subscribeWhenAdmitted(options.session())
    },
    stop(): void {
      if (stopped) return
      stopped = true
      subscription?.unsubscribe()
      subscription = undefined
    },
  }
}
