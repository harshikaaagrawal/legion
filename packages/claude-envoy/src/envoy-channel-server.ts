import { type Stats, unwatchFile, watchFile } from "node:fs"
import { rm } from "node:fs/promises"
import { homedir } from "node:os"
import { join } from "node:path"
import { setImmediate as nextTurn } from "node:timers/promises"
import {
  DELIVERY_CAPABILITIES,
  type DeliveryCapability,
  legacyAgentSubject,
  ROLE_TOPIC_PREFIX,
  zodSchemaApi,
} from "@legion/contracts"
import { forgetBrokerSession } from "@legion/envoy-client/broker-credential"
import {
  type ConsumerDelivery,
  type ConsumerDeliverySnapshot,
  type ConsumerFrame,
  type ConsumerGapNotice,
  createConsumerDelivery,
  gapNoticeText,
} from "@legion/envoy-client/consumer-delivery"
import {
  createDeliveryDedupe,
  type DeliveryClaim,
  type DeliveryReplyArgs,
  type DispatchDelivery,
  inboundTimestamp,
  postDeliveryReply,
  type RenderInboundResult,
  renderInbound,
} from "@legion/envoy-client/delivery"
import {
  closeReplayedRemoval,
  createDeliveryLedger,
  type DeliveryLedger,
  envoyNoticeText,
  failureNoticeFields,
  releasedOnResume,
} from "@legion/envoy-client/delivery-ledger"
import { activeDispatchSettings } from "@legion/envoy-client/dispatch-config"
import { DispatchClient, DispatchWriteLandedError } from "@legion/envoy-client/dispatch-http"
import { sessionDirectory as dispatchSessionDirectory } from "@legion/envoy-client/dispatch-session-directory"
import { writeSessionTitle } from "@legion/envoy-client/dispatch-session-state"
import {
  heartbeatRetryDelayMs,
  REGISTRATION_SETTLE_MS,
  SHUTDOWN_SETTLE_MS,
} from "@legion/envoy-client/envoy-settings"
import { LoggableError, messageFor, natsFailureReason } from "@legion/envoy-client/errors"
import {
  inboundRestoredNoticeText,
  inboundUnavailable,
  inboundUnavailableNoticeText,
} from "@legion/envoy-client/inbound-outage"
import type { RelayOutage } from "@legion/envoy-client/listener-relay"
import { machineID } from "@legion/envoy-client/machine"
import type { RelayTaskValue } from "@legion/envoy-client/relay-frame"
import { refusedTopicsNoticeText, registerWithRelay } from "@legion/envoy-client/relay-registration"
import {
  type SessionConfigFile,
  sessionConfigFile,
  sessionDispatchSettings,
  sessionSettings,
} from "@legion/envoy-client/session-settings"
import { postSlackReply } from "@legion/envoy-client/slack-post"
import {
  registrationTopics,
  rememberedTopics,
  replayFollowedSubjects,
  warningsForNamedTopics,
} from "@legion/envoy-client/stream-topics"
import {
  EnvoyToolOperation,
  envoyToolSpecs,
  keyTakenDetails,
  keyTakenText,
  publishConfirmationText,
  publishResultDetails,
  sendConfirmationText,
  sessionsOnMachine,
  type ToolArgumentsByOperation,
  type ToolSpec,
  toMessageMetadata,
} from "@legion/envoy-client/tool-contract"
import {
  createEnvoyClient,
  EnvoyApiError,
  type EnvoyClient,
  expandSubscriptionTopics,
  holderStateOf,
  isBusUnanswered,
  mayActOnRoleRecord,
  mergeInterestSources,
  newClientInstanceID,
  roleHeldBy,
  type SubscribeResult,
} from "@legion/envoy-client/transport"
import { isUserTurnCandidate } from "@legion/pi-shared/accept-user-turn"
import {
  handledAttemptKey,
  MOVED_ACCEPTED_SEND_REPLY,
  MOVED_BTW_REFUSAL,
  MOVED_COMMAND_REFUSAL,
} from "@legion/pi-shared/dispatch-user-turn"
import { findPushedBranchHead, paneHandoffReport } from "@legion/pi-shared/handoff-record"
import { RoleClaimStoppingError } from "@legion/pi-shared/role-claim-stopping"
import { Server } from "@modelcontextprotocol/sdk/server/index.js"
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js"
import { CallToolRequestSchema, ListToolsRequestSchema } from "@modelcontextprotocol/sdk/types.js"
import { connect } from "nats"
import { z } from "zod"
import {
  type ModContentBlock,
  type ModEvent,
  WITHDRAWABLE_MESSAGE_LIMIT,
} from "../hooks/mod-protocol"
import { name as packageName, version as packageVersion } from "../package.json" with {
  type: "json",
}
import { type AgentStreamRunner, startAgentStream } from "./agent-stream-runner"
import { rememberBounded } from "./bounded-set"
import {
  admittingMoves,
  channelReopener,
  closeUnstartedConnection,
  dialChannelInbound,
  type ReopenConnection,
  type ReopenedConnection,
  START_STOPPING,
  sessionAdmission,
} from "./channel-connection"
import {
  type ChannelConnection,
  type ChannelTopicSubscription,
  type ChannelTopics,
  createChannelTopics,
  deliveryIdentity,
} from "./channel-topics"
import { claudeProjectDirectory, claudeSessionId, configuredValue } from "./claude-session"
import {
  bridgeSupportsStop,
  type ClaudeStop,
  type ClaudeStopHost,
  createClaudeStop,
  type StopQueueMark,
} from "./claude-stop"
import { inboundOffChannelSession, serveEnvoyOff } from "./envoy-off"
import { INBOUND_RESTORED_LINES, INBOUND_UNAVAILABLE_LINES } from "./inbound-outage-lines"
import { channelConnectionName, installedPluginVersion } from "./installed-build"
import {
  endPane,
  type LegionClaim,
  legionPane,
  logLegion,
  paneDaemonClient,
  startLegionClaim,
  stopPane,
} from "./legion-claim"
import {
  createInboxNotifier,
  INBOX_CAPABILITIES,
  INBOX_STOP_VARIABLE,
  INBOX_VARIABLE,
} from "./legion-inbox"
import {
  createPhaseHookEndpoint,
  PHASE_HOOK_TOOL_NAME,
  paneReminderLog,
  phaseHookToolDefinition,
  phaseStallFile,
} from "./legion-phase-hook"
import {
  answerLegionTool,
  LEGION_TOOL_NAME,
  type LegionToolRuntime,
  legionToolDefinition,
} from "./legion-tool"
import { type ModLink, startModLink } from "./mod-link"
import { type ModSession, modSession } from "./mod-session"
import {
  type ReplayStateFile,
  type ReplayStateWriter,
  readReplayState,
  replayStateFile,
  replayStateWriter,
} from "./replay-state"
import { logRoleClaimWarnings } from "./role-claim-warnings"
import {
  pruneStaleSessionHandoffs,
  pruneStaleSessionRoles,
  readPersistedRole,
  readSessionHandoff,
  roleStateFile,
  SessionIdentity,
  sessionHandoffFile,
  UnparseableRoleRecordError,
  writePersistedRole,
} from "./session-identity"
import {
  pruneStaleSessionTitles,
  readChosenTitleSync,
  sessionTitleFile,
  touchStateFile,
} from "./session-state"
import { type SessionTitle, sessionTitle, tmuxPaneInput } from "./session-title"
import { gatedStderr } from "./stop-gates"
import {
  createUserTurnRouter,
  type PreparedUserTurn,
  replyWarning,
  type UserTurnRouter,
  type UserTurnRouterOptions,
} from "./user-turn-router"
import {
  pruneStaleSessionTurns,
  readUserTurnState,
  type UserTurnState,
  userTurnState,
  userTurnStateFile,
} from "./user-turn-state"

const CHANNEL_INSTRUCTIONS =
  "Envoy delivers trusted, internal session and Dispatch events into this conversation. Use the Envoy tools for Envoy actions, and reach Dispatch through the `dispatch` command in Bash (`dispatch --help` lists its commands; the `dispatch` skill teaches them). Dispatch asks stay on Dispatch."
const CHANNEL_INBOX_LIMIT = 50
const encoder = new TextEncoder()
const HANDOFF_POLL_MS = 250
const HANDOFF_FLUSH_TIMEOUT_MS = 10_000

/** `promise`, or a rejection naming `what` once `ms` pass. Its text is this server's own, so a
 *  NATS failure line prints it whole (`LoggableError`). */
async function withTimeout<T>(promise: Promise<T>, ms: number, what: string): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined
  const expired = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new LoggableError(`${what} timed out after ${ms} ms`)), ms)
  })
  try {
    return await Promise.race([promise, expired])
  } finally {
    clearTimeout(timer)
  }
}

/**
 * A rejection handler for a listener read whose subject legitimately may not
 * exist yet: `undefined` on the listener's 404 — no such role, no such entry —
 * and a rethrow for everything else, so a transport failure is never read as an
 * absence. These are reads: only the publish route keeps a message it cannot
 * deliver and answers 202 (INFRA-839), and `GET /v1/roles/<role>` still refuses
 * an unheld role, so a 404 here is the absence it always was.
 */
function undefinedOnNotFound(error: unknown): undefined {
  if (error instanceof EnvoyApiError && error.details.status === 404) return undefined
  throw error
}

/** The MCP `serverInfo`; the version is the package's, so it is spelled once. */
export const MCP_SERVER_INFO = { name: "envoy", version: packageVersion } as const

/** What a Dispatch request of this server names it as: the program and the package's release.
 *  The hooks and the `dispatch` command name themselves apart. */
export const CLAUDE_ENVOY_USER_AGENT = `claude-envoy/${packageVersion}`

/**
 * What a session takes, which Dispatch checks every targeted delivery against.
 *
 * A terminal session reaches the model only through its mod (`./mod-session`): until one
 * connects no message reaches the model at all, so it advertises nothing and Dispatch refuses a
 * message to it rather than reporting it delivered; with one it takes an Aside, a Send and the
 * side turn a BTW is. A Legion pane's messages go through the bridge's inbox, which needs no mod
 * (`INBOX_CAPABILITIES`), and it gains the BTW when the mod connects.
 */
export function sessionCapabilities(session: {
  readonly pane: boolean
  readonly mod: boolean
}): readonly DeliveryCapability[] {
  if (!session.pane) return session.mod ? DELIVERY_CAPABILITIES : []
  return session.mod ? [...INBOX_CAPABILITIES, "btw"] : INBOX_CAPABILITIES
}

/**
 * One line this server writes into the session: a rendered Envoy delivery, a replayed one, or a
 * notice of Envoy's own. Claude Code took these as `<channel>` messages until INFRA-1026 removed
 * that channel; what writes them now is the session's own conversation, through the mod
 * (`./mod-session`) or, in a Legion pane, the bridge's inbox (`./legion-inbox`).
 */
export interface ChannelNotification {
  readonly content: string
  /** The envelope this line is, where it is one: the id the Legion bridge answers it by. */
  readonly eventId?: string
  /** The Dispatch id of a person's accepted user turn, never the id of a card or notice. */
  readonly messageId?: string
  /** `content` as Claude Code's own blocks, where a line carries more than its text (a person's
   *  pictures); the text alone is still `content`, for a reader that does not know the field. */
  readonly blocks?: readonly ModContentBlock[]
}

/** The Legion bridge's answer that a Stop withdrew the line before Claude Code took it, with the
 *  reason the bridge gave. Final, like `taken`: neither the relay ledger nor the inbox list
 *  records that Claude Code saw the message. */
export interface ChannelWithdrawal {
  readonly outcome: "withdrawn"
  readonly reason: string
}

export type ChannelNotificationOutcome = "taken" | ChannelWithdrawal

export interface ChannelNotifier {
  /** Notifiers that cannot withdraw a delivery may resolve without an outcome. */
  notification(
    notification: ChannelNotification,
  ): Promise<ChannelNotificationOutcome> | Promise<void>
}

export type RoleRegainReason = "reclaimed" | "reregistered"
export type RoleRegainHook = (role: string, reason: RoleRegainReason) => Promise<void>

export interface ChannelInboxEntry {
  readonly event_id: string
  readonly at: string
  readonly from: string
  readonly summary: string
}

type RelaySettlement = "done" | "nak"
type ReplyOnClose = () => Promise<RelaySettlement>
type ChannelDeliveryResult =
  | ChannelDeliveryOutcome
  | { readonly settlement: Promise<RelaySettlement> }
type PreparedChannelHandoff =
  | { readonly handoff: PreparedUserTurn["handoff"] }
  | { readonly settle: ReplyOnClose }

interface UserTurnRouting {
  readonly router: UserTurnRouter
  readonly state: UserTurnState
}

interface ChannelDeliveryLifetime {
  readonly isOpen: () => boolean
  readonly started: () => void
  /** Work to settle if the relay closes before `started`. It does not wait for a host write. */
  readonly replyOnClose: (reply: ReplyOnClose) => void
}

type ChannelReply = (
  target: DispatchDelivery,
  result: Parameters<UserTurnRouterOptions["reply"]>[1],
  recipient: string,
) => Promise<void>

export interface ChannelDelivery {
  /**
   * Queue one rendered envelope onto the notifier, behind every frame queued before it. Resolves
   * whether it went to Claude Code, once the notifier resolved its write: `false` for a frame
   * skipped, dropped, suppressed, or answered on Dispatch with an error instead (once that reply
   * is posted), and `true` without a write for an event whose card the session already has.
   * A returned slash command gives the relay a separate promise for its Dispatch settlement.
   * `late` is a relay frame delivered before or stored before the current epoch
   * (`ConsumerFrame.late`): a late BTW is suppressed.
   * A relay supplies its lifetime and tracks when each frame starts handoff.
   */
  enqueue(
    input: ChannelDeliveryFrame,
    lifetime: ChannelDeliveryLifetime,
  ): Promise<ChannelDeliveryResult>
  /** Latest inbound metadata, most recent first; no envelope body is retained. */
  inbox(): readonly ChannelInboxEntry[]
}

interface ChannelDeliveryFrame {
  readonly subject: string
  readonly raw: string
  readonly late?: boolean
  readonly frame?: ConsumerFrame
}

type ChannelDeliveryOutcome = boolean | "withdrawn" | "refused"

/**
 * The delivery path of a running session, which also shows Envoy's own notices on the same
 * notifier as a live frame: the mod's write into the conversation, or the Legion bridge's inbox.
 */
export interface ChannelDeliveryPath extends ChannelDelivery {
  markWaitingPersonMessages(): StopQueueMark
  /**
   * Shows a notice of Envoy's own; a rejection says it was not shown. `addressed` names the
   * session the notice is for: the notice waits its turn behind every frame queued before it,
   * and a `/clear` can move this process to another id while it waits, so the id is compared
   * when the notice's turn comes, and a notice for an id this process no longer serves is
   * refused rather than shown to the conversation it moved to.
   */
  notice(content: string, addressed?: string): Promise<void>
}

/** What `ChannelSession.follow` answers. */
export interface FollowResult {
  /** The concrete subjects this call followed that the session did not follow before. */
  readonly added: readonly string[]
  /**
   * The listener's warnings for the registration this call sent, in its own words, less the
   * uncaptured-topic warning of each topic the caller did not name (`warningsForNamedTopics`).
   */
  readonly warnings: readonly string[]
  /**
   * Why the registration this call sent failed, when it did. The topics are followed and recorded
   * all the same, and the heartbeat registers them again.
   */
  readonly registrationError?: string
}

/** What `ChannelSession.unfollow` answers. */
export interface UnfollowResult {
  /** The concrete subjects this call stopped following. */
  readonly removed: readonly string[]
  /**
   * Why the listener's unsubscribe failed, when it did. The topics are unfollowed and recorded all
   * the same, and the heartbeat's interest reconciliation takes them out of the entry.
   */
  readonly registrationError?: string
}

export interface ChannelSession {
  readonly delivery: ChannelDelivery
  /** Claude Code turn control; omitted by other hosts of the channel session. */
  readonly turnStop?: ClaudeStop
  /** Every subject this session follows, direct route included. */
  topics(): readonly string[]
  /**
   * Follow Envoy topics and refresh the registry interest. Answers the topics that were new, the
   * listener's warnings for that registration (`FollowResult.warnings`), and why it failed when it
   * did (`FollowResult.registrationError`).
   */
  follow(topics: readonly string[]): Promise<FollowResult>
  /**
   * Stop following the named user-selected topics, or every one when `topics` is undefined, while
   * retaining the direct session route. An empty list names no topic, so it stops following
   * nothing, as pi-envoy's `envoy_unsubscribe` does. Answers the topics it dropped, and why the
   * listener's unsubscribe failed when it did.
   */
  unfollow(topics: readonly string[] | undefined): Promise<UnfollowResult>
  /** Persist the role held by an explicit envoy_role_set call, or by the Legion claim. */
  rememberRole(role: string): Promise<void>
  /**
   * Whether this session's stop has begun: from the server's stop on (`startSignal`), or from
   * `shutdown()`. A role claim made from then on would land after the session's DELETE, with no
   * heartbeat to renew it, so the role tool refuses it.
   */
  stopping(): boolean
  /**
   * Sets the one hook the heartbeat runs after it re-establishes this session as its held role's
   * live holder: `"reclaimed"` when the listener had stopped naming this session and a soft claim
   * took the role back, `"reregistered"` on the first healthy tick after a failed registration,
   * when the listener may have answered "no holder" meanwhile. The Legion claim sends its daemon
   * ready again from it. The hook runs detached from the heartbeat; a rejection is logged.
   */
  onRoleRegained(hook: RoleRegainHook): void
  /**
   * The session's advertised delivery modes have changed (`ChannelSessionOptions.capabilities` is
   * read again): register, so Dispatch learns what the session takes now. A terminal session
   * advertises nothing until its mod connects, which is the change this exists for.
   */
  capabilitiesChanged(): void
  /**
   * Takes one of the mod's events, in the order the link yielded them, for the router of a
   * person's messages (`./user-turn-router`). The live view owns the link's one event stream and
   * hands each event over.
   */
  observe(event: ModEvent): void
  /** The Dispatch message a delivered row of the conversation is, or undefined for a row of the
   *  session's own: what tags that row on the live view's frames. */
  messageOf(row: string): string | undefined
  /** Close the relay and release local resources. Keep the listener route only when a shared
   *  owner is handing off a thread that is still loaded. */
  shutdown(retainRegistration?: () => Promise<boolean>): Promise<void>
}

export interface ChannelSessionOptions {
  readonly identity: SessionIdentity
  readonly connection: ChannelConnection
  readonly notifier: ChannelNotifier
  readonly claudeStop?: ClaudeStopHost
  /**
   * The delivery modes the session advertises to the listener, which Dispatch checks every
   * targeted delivery against. Read at each registration rather than once, because what the
   * session can take changes while it runs: a terminal session takes nothing until its mod
   * connects, and a Legion pane gains `btw` when it does. The owner says so with
   * `ChannelSession.capabilitiesChanged`.
   */
  readonly capabilities: () => readonly DeliveryCapability[]
  /**
   * The router a person's messages go through (`./user-turn-router`), built for the record of
   * the session id now bound: at startup, and again whenever a `/clear` moves the session to
   * another id, since that record is kept per session id (`./user-turn-state`). It is handed the
   * session's answer to a delivery on Dispatch (`reply`), which posts under `userAgent`.
   * Omitted, every frame arrives as the card it renders as.
   */
  readonly router?: (state: UserTurnState, reply: UserTurnRouterOptions["reply"]) => UserTurnRouter
  readonly client: Pick<
    EnvoyClient,
    "subscribe" | "unsubscribe" | "unregisterSession" | "setRole" | "getRole" | "getInterest"
  >
  readonly heartbeatMs: number
  /**
   * The session's envoy.json (`sessionConfigFile`): a rejected Dispatch frame is answered with the
   * Dispatch URL and token read from it at that moment.
   */
  readonly configFile: SessionConfigFile
  readonly handoffFlushTimeoutMs?: number
  /**
   * Moves the NATS connection to the broker token of the id now bound and returns once the
   * connection is back, admitted with it (`followNatsCredential`), where the connection presents
   * the session's broker token; absent otherwise. A handoff runs it before the new id's relay
   * subject is subscribed: the auth service grants a session's token that session's subjects
   * alone. A failed move leaves the relay closed and the next registration retries it.
   */
  readonly followSession?: () => Promise<void>
  readonly reportOutagesTo?: (outage: RelayOutage) => void
  /**
   * Told each `/clear` this session adopts from the handoff file, as it moves from `previous` to
   * `next` (`adoptHandoff`), before the new id registers: what else the server keeps under the
   * session's id moves with it. The live view does (`AgentStreamRunner.sessionAdopted`), since the
   * mod's own report of a `/clear` can come before the view listens for one.
   */
  readonly adopted?: (previous: string, next: string) => void
  /**
   * Opens a new NATS connection once the one the session holds closed for good while it runs:
   * nats.js gives up on a repeated authorization refusal under an nkey seed or no credential, and
   * a `close()` ends one too. The server dials as its start did (`dialChannelNats`) until a dial
   * opens one or the server stops; `failed` is handed each dial's error meanwhile, which the
   * session's refused registration names. Rejects once the server stops, and with a dial that
   * failed for good, which the session dials again at its next heartbeat. Omitted, a connection
   * closed for good stays closed, and the session is told it receives nothing.
   */
  readonly reopen?: ReopenConnection
  /** Aborted as the process's stop begins: it ends a start still waiting for its connection to
   *  come back (`flushThroughRedials`), and from then on the session reads as stopping, so the
   *  rest of a start the stop overtook registers, claims, writes and tells nothing (R24 of
   *  dispatch://INFRA-3589). */
  readonly startSignal?: AbortSignal
  /**
   * The program that answers a Dispatch delivery on Dispatch, as its `User-Agent`
   * (`postDispatchReply`): a rejected frame's answer, and every reply the router posts (`router`).
   * The Codex server's session names its own (`CODEX_ENVOY_USER_AGENT`); omitted, the session is
   * this server's and names `claude-envoy/<version>`.
   */
  readonly userAgent?: string
  readonly registrationSettleMs?: number
  /**
   * Schedules the one extra registration a failed heartbeat makes, at the delay it is handed
   * (the shared draw, `heartbeatRetryDelayMs`), and answers how to drop it; `setTimeout` on this
   * process's clock unless a test passes its own, so a test reads the delay the session drew and
   * runs the call without waiting it out.
   */
  readonly scheduleRetry?: (run: () => void, delayMs: number) => () => void
  /**
   * `${CLAUDE_PLUGIN_DATA}`: role state per session id, the per-process handoff files, and the
   * delivery state per session id.
   */
  readonly stateDirectory: string
  /**
   * The channel-server process this session runs in, as a random 128-bit hex id minted once per
   * process (`runEnvoyChannelServer`). Every registration and every deregistration carries it,
   * so the listener can tell this process's registry entry from one another process made under
   * the same session id: a soft role claim against a live predecessor is granted only to the
   * instance that registered it, and a deregistration removes an entry only while it is this
   * instance's.
   */
  readonly clientInstanceID: string
  /**
   * The `claude` process this server belongs to. When set, the server polls that
   * process's handoff file and rebinds to the id it names; unset under the QA override.
   */
  readonly handoffPid?: number
  /**
   * The title each registration sends for the current id (`sessionTitle`); omitted, the title is
   * empty and Dispatch names the session by its id.
   */
  readonly title?: SessionTitle
  /**
   * Writes the title where the `dispatch` command reads it to stamp the session's Dispatch writes
   * (`writeSessionTitle` into the session's Dispatch state directory), as pi-envoy does for an Oh
   * My Pi session; omitted, nothing is written.
   */
  readonly stampTitle?: (sessionId: string, title: string) => void
  readonly pluginVersion: string
  /**
   * The package every registration names: `@sjawhar/claude-envoy` under Claude Code, and
   * `@sjawhar/codex-envoy` under Codex, the package each host's sessions update.
   */
  readonly pluginName: string
  /**
   * Where the claim's task values go (`ChannelTaskValues`). No caller of this release sets it: the
   * Legion pane's claim is to take them. Left out, a task frame reaching the session is dropped.
   */
  readonly taskValues?: ChannelTaskValues
}

/**
 * What the session's relay tells the taker of a claim's task value, if one is set: each value a
 * task frame relays (`relayed`, the relay's `onTaskValue`), and the relay beginning a new epoch
 * (`epoch`, the first registration answer of each), after which a frame the listener relayed while
 * the session was not subscribed is lost, so the taker is to read its claim's value again.
 */
export interface ChannelTaskValues {
  readonly relayed: (value: RelayTaskValue) => void
  readonly epoch: () => void
}

// The shared tool contract builds schemas from each host's Zod API. Claude's server builds one
// schema per spec with its own Zod, and both the JSON Schema it serves (channelToolDefinitions)
// and the validation of a call (parseArguments) come from that one schema, so every value the
// schema lists is a value the call takes. The specs are frozen module constants, so each schema
// is built once per spec.
const argumentSchemas = new WeakMap<ToolSpec, z.ZodObject<z.ZodRawShape>>()
function argumentsSchema(spec: ToolSpec): z.ZodObject<z.ZodRawShape> {
  let schema = argumentSchemas.get(spec)
  if (schema === undefined) {
    schema = z.object(spec.arguments(zodSchemaApi(z)) as z.ZodRawShape)
    argumentSchemas.set(spec, schema)
  }
  return schema
}

function parseArguments<Operation extends EnvoyToolOperation>(
  spec: ToolSpec & { readonly operation: Operation },
  input: unknown,
): ToolArgumentsByOperation[Operation] {
  return argumentsSchema(spec).parse(input) as ToolArgumentsByOperation[Operation]
}

export function mcpResult(value: unknown): {
  readonly content: readonly { readonly type: "text"; readonly text: string }[]
} {
  return { content: [{ type: "text", text: JSON.stringify(value) }] }
}

function warnOnStderr(line: string): void {
  process.stderr.write(`envoy-channel: ${line}\n`)
}

function projectDirectory(): string {
  return claudeProjectDirectory(
    { CLAUDE_PROJECT_DIR: process.env["CLAUDE_PROJECT_DIR"] },
    process.cwd(),
  )
}

export function channelToolDefinitions() {
  return envoyToolSpecs.map((spec) => ({
    name: spec.name,
    description: spec.description,
    inputSchema: z.toJSONSchema(argumentsSchema(spec)),
  }))
}

class UnsupportedEnvoyToolError extends Error {
  readonly name = "UnsupportedEnvoyToolError"

  constructor(readonly toolName: string) {
    super(`Unsupported Envoy tool: ${toolName}`)
  }
}

/**
 * Answer a targeted Dispatch delivery, on the sender's behalf: the reply this session has for it,
 * or the error that stopped it, so the sender sees the attempt fail instead of waiting on a reply
 * that never comes. `followUp` asks Dispatch to post an answer to an attempt its first reply
 * already settled, which every answer after the first needs (`postDeliveryReply`). If the host
 * has moved, only the original session could report a command outcome. The ordinary reply can
 * still go out as the live session. `userAgent` names the program that answers.
 */
export async function postDispatchReply(
  identity: Pick<SessionIdentity, "id" | "directory">,
  configFile: SessionConfigFile,
  delivery: DispatchDelivery,
  result: DeliveryReplyArgs,
  userAgent: string,
  acceptingSessionId?: string,
): Promise<void> {
  const config = (
    await sessionDispatchSettings(configFile, process.env, {
      cwd: identity.directory,
      session: () => identity.id,
    })
  ).dispatch
  if (!config.enabled) throw new Error(config.error ?? config.notice)
  const replySessionId = identity.id
  if (result.command_outcome !== undefined && replySessionId !== acceptingSessionId) {
    const { command_outcome: _, ...ordinaryReply } = result
    await postDeliveryReply(config, replySessionId, delivery, ordinaryReply, userAgent)
    return
  }
  await postDeliveryReply(config, replySessionId, delivery, result, userAgent)
}

/** How the delivery queue's stderr line for a frame whose delivery failed begins; the failure's
 *  message follows it (`createChannelDelivery`). */
export const DELIVERY_FAILED_LINE = "envoy-channel: a delivery failed — "

class ClosedRelayError extends Error {
  constructor() {
    super("the delivery's relay is closed")
  }
}

/**
 * The Dispatch client a person's message, command, pick or BTW is accepted and read through
 * (`UserTurnRouterOptions.dispatch`), bounded to `ms` and naming this server in its `User-Agent`
 * (`CLAUDE_ENVOY_USER_AGENT`), or undefined while nothing configures Dispatch. It trades under
 * this session's id, as `postDispatchReply` does: no pod sets `AGENT_SECRETS_SESSION`, so a trade
 * that named no session would write under none.
 */
export async function userTurnDispatchClient(
  identity: SessionIdentity,
  configFile: SessionConfigFile,
  ms: number,
): Promise<DispatchClient | undefined> {
  const active = activeDispatchSettings(
    (
      await sessionDispatchSettings(configFile, process.env, {
        cwd: identity.directory,
        // A credential can be read after /clear, including on a retry of the same request.
        session: identity.id,
      })
    ).dispatch,
  )
  return active === null
    ? undefined
    : new DispatchClient(active.url, active.credential, fetch, {
        deadlineMs: ms,
        userAgent: CLAUDE_ENVOY_USER_AGENT,
      })
}

interface WaitingPersonDelivery {
  readonly recipient: string
  readonly messageId: string
  readonly lifetime: ChannelDeliveryLifetime
  readonly result: PromiseWithResolvers<ChannelDeliveryResult>
  admission?: Promise<"refused" | undefined>
  admitted: boolean
  marks?: Set<Promise<void>>
  withdrawn: boolean
}

/**
 * Render inbound Envoy envelopes through the shared renderer and hand each one to the session,
 * one at a time, in the order they were queued.
 *
 * A frame a person's own message, command, pick or BTW (`router`, `./user-turn-router`) is taken
 * by the router and nothing is written as a card; everything else is written to the notifier as
 * the rendered card it is, which names its sender. A frame's promise resolves once the session
 * has it: in a Legion pane, once the bridge answered that Claude Code took the message into a
 * step; in a terminal session, once the mod stored the row.
 *
 * Dispatch accepts one frame at a time in arrival order, without waiting for earlier host writes.
 * A separate queue keeps the writes in arrival order. A frame whose write the session never
 * confirmed is left unanswered, so Envoy sends it again and the mod writes it once.
 */
export function createChannelDelivery(input: {
  readonly identity: SessionIdentity
  readonly notifier: ChannelNotifier
  /** Answers a rejected or returned frame on Dispatch as its original recipient. */
  readonly reply: ChannelReply
  /** What a person's own message, command, pick or BTW becomes; omitted, every frame is a card. */
  readonly routing?: () => UserTurnRouting | undefined
  /** Count potential person turns before asking Dispatch, only for a stop-capable bridge. */
  readonly bridgeQueue?: boolean
  /** The unread person's rows owned by the mod, including those written by a prior server. */
  readonly unreadPersonMessages?: () => Promise<readonly string[]>
  /** Writes one stderr line of the queue's own: the session's tell gate (`gatedStderr`), so
   *  a notice queued before the stop that fails after it says nothing. */
  readonly stderr: (line: string) => void
  /** Whether the session's stop has begun, read when a notice's turn in the queue comes: a
   *  notice queued before the stop is shown to nobody once the stop has begun. Omitted, the
   *  session never reads as stopping. */
  readonly stopping?: () => boolean
}): ChannelDeliveryPath {
  const inbox: ChannelInboxEntry[] = []
  let tail = Promise.resolve()
  let preparing = Promise.resolve()
  const waiting = new Set<WaitingPersonDelivery>()
  const reservations = new Set<WaitingPersonDelivery>()
  const stopHolds = new Set<Promise<void>>()
  /** Each Stop of this server's that has not answered yet. The bridge answers a stop and the
   *  deliveries it withdrew on separate connections, so a delivery's withdrawal can arrive
   *  before the stop's own answer, and waits for these (`bridgeWithdrew`). */
  const stopsInFlight = new Set<Promise<void>>()
  /** The messages a `stopped` answer this server returned named, each until the bridge's
   *  withdrawal of it arrives: Dispatch marks those Not run from that answer. */
  const namedByStops = new Set<string>()
  let readingUnread:
    | { readonly recipient: string; readonly promise: Promise<readonly string[]> }
    | undefined
  const releaseSlot = (entry: WaitingPersonDelivery): void => {
    reservations.delete(entry)
  }

  const whileQueued = async <T>(
    entry: WaitingPersonDelivery,
    work: () => Promise<T>,
  ): Promise<T | "withdrawn"> => {
    while (!entry.withdrawn && ((entry.marks?.size ?? 0) > 0 || stopHolds.size > 0)) {
      await Promise.race([...(entry.marks ?? []), ...stopHolds])
    }
    return entry.withdrawn ? "withdrawn" : work()
  }

  const queued = <T>(work: () => Promise<T>): Promise<T> => {
    const run = tail.then(work)
    tail = run.then(
      () => undefined,
      (error: unknown) => {
        if (error instanceof ClosedRelayError) return
        input.stderr(`${DELIVERY_FAILED_LINE}${messageFor(error)}\n`)
      },
    )
    return run
  }

  /** Lists a rendered frame in the inbox, naming one Envoy event once: the server is
   *  at-least-once, so the copy Envoy sends after an unanswered frame is written to the session
   *  again — where the mod's record keeps it from reaching the engine twice (`./mod-session`) —
   *  and a person reading the inbox is owed the message, not the attempts.
   *
   *  A frame with no `event_id` names no event, so it is always listed: two such frames are two
   *  messages. A record that keyed them all by the word the entry shows instead — `unknown` —
   *  listed the first and dropped every later one, while the session was written all of them
   *  (INFRA-1026 review). The inbox is its own record now: a frame is skipped only where its
   *  real id is already in it, which takes the insertions and the bound that record took. */
  const list = (rendered: RenderInboundResult): void => {
    const envelope = rendered.envelope
    if (envelope === undefined) return
    const eventId = envelope.event_id
    if (eventId !== undefined && inbox.some((entry) => entry.event_id === eventId)) return
    // A payload the card could not lay out is shown as the text its sender sent: said here, for
    // the message the inbox lists the first time, so a copy Envoy sends again says nothing new.
    if (rendered.payloadShownAsText !== undefined) {
      input.stderr(
        `envoy-channel: message ${eventId ?? "unknown"}'s payload is shown as its text; the card could not lay it out (${rendered.payloadShownAsText})\n`,
      )
    }
    inbox.unshift({
      event_id: eventId ?? "unknown",
      at: inboundTimestamp(envelope.issued_at),
      from: envelope.source_session ?? envelope.source,
      summary: envelope.payload_summary ?? "unknown",
    })
    if (inbox.length > CHANNEL_INBOX_LIMIT) inbox.pop()
  }

  /** The notification a rendered frame is, as `content`: the line, and the envelope's id where
   *  it has one, which is what the Legion bridge answers the line by. */
  const notification = (rendered: RenderInboundResult, content: string): ChannelNotification => ({
    content,
    ...(rendered.envelope?.event_id === undefined ? {} : { eventId: rendered.envelope.event_id }),
  })

  // A late BTW is never answered: the question was asked while this session was not taking
  // messages, and Dispatch has long since recorded the attempt. Only a live one runs
  // (`./user-turn-router`).
  const passOverLateBtw = (rendered: RenderInboundResult): boolean => {
    if (rendered.delivery?.mode !== "btw") return false
    input.stderr(
      `envoy-channel: passing over late BTW ${rendered.envelope?.event_id ?? "unknown"}: it was asked while this session was not taking messages\n`,
    )
    return true
  }

  /** Answers `delivery` on Dispatch with `reason` as its error, in place of handing it to the
   *  session. `refusal` names the answer in the lines that say it did not land as sent. */
  const refuse = async (
    delivery: DispatchDelivery,
    recipient: string,
    refusal: string,
    reason: string,
  ): Promise<"refused"> => {
    try {
      await input.reply(delivery, { error: reason }, recipient)
    } catch (error) {
      if (!(error instanceof DispatchWriteLandedError)) {
        throw new Error(
          `Could not report the ${refusal} for ${delivery.id}: ${messageFor(error)}`,
          { cause: error },
        )
      }
      input.stderr(
        `envoy-channel: the ${refusal} landed on Dispatch, which gave no copy of its answer — ${error.message}\n`,
      )
    }
    return "refused"
  }

  const refuseFull = (delivery: DispatchDelivery, recipient: string): Promise<"refused"> =>
    refuse(
      delivery,
      recipient,
      "queue-full refusal",
      `This session already holds ${WITHDRAWABLE_MESSAGE_LIMIT} queued messages. Send again after the queue has space.`,
    )

  /**
   * Settles a person's message the Legion bridge answered withdrawn. Dispatch marks a message Not
   * run only from a `stopped` answer this server returned to the live view, so a message such an
   * answer named is settled in silence. Any other withdrawal, from a stop line another client of
   * the inbox socket wrote or from a stop whose answer came after this server stopped waiting for
   * it, is answered on Dispatch with the bridge's reason, as the queue bound is. A stop of this
   * server's still waiting for its answer is waited out first; each is bounded (`stopTurn`).
   */
  const bridgeWithdrew = async (
    delivery: DispatchDelivery,
    recipient: string,
    reason: string,
  ): Promise<"withdrawn" | "refused"> => {
    if (stopsInFlight.size > 0) await Promise.all(stopsInFlight)
    if (namedByStops.delete(delivery.id)) return "withdrawn"
    return await refuse(
      delivery,
      recipient,
      "bridge's withdrawal",
      `Claude Code did not run this message: the Legion bridge withdrew it (${reason}). Send it again to run it.`,
    )
  }

  const admitTerminal = async (
    entry: WaitingPersonDelivery,
    delivery: DispatchDelivery,
    unread: () => Promise<readonly string[]>,
  ): Promise<"refused" | undefined> => {
    if (stopHolds.size > 0) await Promise.all(stopHolds)
    if (!entry.lifetime.isOpen()) return undefined
    // A row can cross the mod's snapshot and its write acknowledgement. Count its id once.
    const held = new Set<string>()
    for (const other of reservations) {
      if (
        other.recipient === entry.recipient &&
        other.lifetime.isOpen() &&
        other.admitted &&
        !waiting.has(other)
      ) {
        held.add(other.messageId)
      }
    }
    if (readingUnread?.recipient !== entry.recipient) {
      const promise = unread().finally(() => {
        if (readingUnread?.promise === promise) readingUnread = undefined
      })
      readingUnread = { recipient: entry.recipient, promise }
    }
    for (const id of await readingUnread.promise) held.add(id)
    if (!entry.lifetime.isOpen()) return undefined
    for (const other of reservations) {
      if (other.recipient === entry.recipient && other.lifetime.isOpen() && other.admitted) {
        held.add(other.messageId)
      }
    }
    if (held.size >= WITHDRAWABLE_MESSAGE_LIMIT && !held.has(entry.messageId)) {
      waiting.delete(entry)
      releaseSlot(entry)
      entry.lifetime.started()
      return await refuseFull(delivery, entry.recipient)
    }
    entry.admitted = true
    return undefined
  }

  /** A second POST for this attempt returns the stored reply. It never asks for a follow-up. */
  const movedReply = async (
    target: DispatchDelivery,
    result: DeliveryReplyArgs,
    recipient: string,
  ): Promise<boolean> => {
    try {
      await input.reply(target, result, recipient)
      return true
    } catch (error) {
      input.stderr(`envoy-channel: ${replyWarning(target.id, error)}\n`)
      return error instanceof DispatchWriteLandedError
    }
  }

  const settleReturnedCommand = async (
    state: UserTurnState,
    key: string,
    target: DispatchDelivery,
    recipient: string,
  ): Promise<RelaySettlement> => {
    try {
      const posted = await state.settleCommand(key, () =>
        movedReply(
          target,
          {
            body: MOVED_COMMAND_REFUSAL,
            command_outcome: "not_sent",
          },
          recipient,
        ),
      )
      return posted ? "done" : "nak"
    } catch (error) {
      input.stderr(
        `envoy-channel: could not record the refusal of slash command ${target.id} — ${messageFor(error)}\n`,
      )
      return "nak"
    }
  }

  return {
    enqueue({ subject, raw, late, frame }, lifetime) {
      const recipient = input.identity.id
      const rendered = renderInbound(raw, recipient, subject)
      if (rendered.skip) return tail.then(() => false)
      if (rendered.rejectedDelivery !== undefined) {
        const rejected = rendered.rejectedDelivery
        input.stderr(
          `envoy-channel: rejecting malformed Dispatch targeted delivery ${rejected.id}\n`,
        )
        lifetime.started()
        return input
          .reply(rejected, { error: "Invalid Dispatch targeted delivery frame" }, recipient)
          .then(
            () => false,
            (error: unknown) => {
              input.stderr(
                error instanceof DispatchWriteLandedError
                  ? `envoy-channel: the report of the rejected delivery landed on Dispatch, which gave no copy of its answer — ${error.message}\n`
                  : `envoy-channel: could not report the rejected delivery to Dispatch — ${messageFor(error)}\n`,
              )
              return false
            },
          )
      }
      if (rendered.malformedDelivery === true) {
        input.stderr(
          "envoy-channel: dropping malformed Dispatch targeted delivery without a reply address\n",
        )
        return tail.then(() => false)
      }
      if (late === true && passOverLateBtw(rendered)) return tail.then(() => false)
      const checkSession = (): void => {
        if (recipient !== input.identity.id) {
          throw new Error(
            `the delivery names session ${recipient}, and this process serves ${input.identity.id}`,
          )
        }
      }
      const checkRecipient = (): void => {
        if (!lifetime.isOpen()) throw new ClosedRelayError()
        checkSession()
      }
      const routing = rendered.delivery === undefined ? undefined : input.routing?.()
      const candidate =
        input.bridgeQueue === true || input.unreadPersonMessages !== undefined
          ? routing?.router.withdrawalCandidate?.(rendered)
          : undefined
      let entry: WaitingPersonDelivery | undefined
      if (candidate !== undefined) {
        let reserved = 0
        for (const other of reservations) {
          if (other.recipient === recipient && other.lifetime.isOpen()) reserved += 1
        }
        if (reserved >= WITHDRAWABLE_MESSAGE_LIMIT) {
          lifetime.started()
          return refuseFull(candidate, recipient)
        }
        entry = {
          recipient,
          messageId: candidate.id,
          lifetime,
          result: Promise.withResolvers<ChannelDeliveryResult>(),
          admitted: input.unreadPersonMessages === undefined,
          withdrawn: false,
        }
        waiting.add(entry)
        reservations.add(entry)
        if (input.unreadPersonMessages !== undefined) {
          entry.admission = admitTerminal(entry, candidate, input.unreadPersonMessages)
          void entry.admission.catch(() => undefined)
        }
      }
      const startHandoff = (): void => {
        checkRecipient()
        if (entry !== undefined) waiting.delete(entry)
        lifetime.started()
      }
      const guardWrite = <T>(write: () => Promise<T>): Promise<T | "withdrawn"> =>
        entry === undefined ? write() : whileQueued(entry, write)
      const btw =
        routing !== undefined && rendered.delivery?.mode === "btw" ? rendered.delivery : undefined
      if (btw !== undefined) {
        lifetime.replyOnClose(async () =>
          (await movedReply(btw, { error: MOVED_BTW_REFUSAL }, recipient)) ? "done" : "nak",
        )
      }
      const prepared: Promise<PreparedChannelHandoff | undefined> | undefined =
        routing === undefined
          ? undefined
          : preparing.then<PreparedChannelHandoff | undefined>(async () => {
              checkRecipient()
              if (entry?.admission !== undefined) {
                const outcome = await entry.admission
                if (outcome !== undefined) return undefined
              }
              if (entry?.withdrawn) return undefined
              if (!isUserTurnCandidate(rendered)) {
                return routing.router.prepare(rendered, checkRecipient, startHandoff, frame)
              }
              const target = rendered.delivery
              const { state } = routing
              const key = handledAttemptKey(target.id, target.attempt)
              // A different event can name a live queued command. At its ordered host slot,
              // that command will have started; on closure, both frames share the refusal.
              if (state.command(key) !== undefined) {
                if (entry !== undefined) {
                  waiting.delete(entry)
                  releaseSlot(entry)
                }
                let settlement: Promise<RelaySettlement> | undefined
                const settle = (): Promise<RelaySettlement> =>
                  (settlement ??= settleReturnedCommand(state, key, target, recipient))
                lifetime.replyOnClose(settle)
                return { settle }
              }
              const turn = routing.router.prepare(
                rendered,
                checkRecipient,
                startHandoff,
                frame,
                guardWrite,
              )
              const recorded = turn.then(async (write) => {
                if (write === undefined && entry !== undefined) {
                  waiting.delete(entry)
                  releaseSlot(entry)
                }
                if (write?.acceptedKind !== "command") return write
                await state.queueCommand(key)
                return {
                  handoff: async () => {
                    await state.startCommand(
                      key,
                      checkRecipient,
                      () => {
                        startHandoff()
                        write.handoff()
                      },
                      async (start) => {
                        await guardWrite(async () => start())
                      },
                    )
                    return entry?.withdrawn ? ("withdrawn" as const) : undefined
                  },
                }
              })
              lifetime.replyOnClose(async () => {
                if (entry?.withdrawn) return "done"
                const write = await turn
                if (entry?.withdrawn) return "done"
                if (write?.acceptedKind === "command") {
                  return settleReturnedCommand(state, key, target, recipient)
                }
                if (write?.acceptedKind === "plain") {
                  await movedReply(target, { body: MOVED_ACCEPTED_SEND_REPLY }, recipient)
                }
                return "nak"
              })
              return recorded
            })
      if (prepared !== undefined) {
        preparing = prepared.then(
          () => undefined,
          () => undefined,
        )
      }
      const run = queued<ChannelDeliveryResult>(async () => {
        const write = prepared === undefined ? undefined : await prepared
        if (entry?.admission !== undefined) {
          const outcome = await entry.admission
          if (outcome !== undefined) return outcome
        }
        if (entry?.withdrawn) return "withdrawn"
        if (write !== undefined && "settle" in write) return { settlement: write.settle() }
        checkRecipient()
        // A failed write leaves the frame for replay under the same Envoy event id, which the
        // mod uses to write it only once (`../hooks/mod-writer.ts`, `writeOnce`).
        const outcome =
          write === undefined
            ? await guardWrite(async () => {
                startHandoff()
                return input.notifier.notification(notification(rendered, rendered.content))
              })
            : await write.handoff()
        if (typeof outcome === "object") {
          // The bridge withdraws only a person's message, which a card never carries.
          if (write === undefined || rendered.delivery === undefined) {
            throw new Error(
              `the Legion inbox withdrew ${rendered.envelope?.event_id ?? "a line"}, which carries no person's message: ${outcome.reason}`,
            )
          }
          return await bridgeWithdrew(rendered.delivery, recipient, outcome.reason)
        }
        if (outcome === "withdrawn" || outcome === "refused") return outcome
        checkSession()
        list(rendered)
        return true
      })
      if (entry === undefined) return run
      const reservedEntry = entry
      void run.then(
        (outcome) => {
          waiting.delete(reservedEntry)
          releaseSlot(reservedEntry)
          reservedEntry.result.resolve(outcome)
        },
        (error: unknown) => {
          waiting.delete(reservedEntry)
          releaseSlot(reservedEntry)
          reservedEntry.result.reject(error)
        },
      )
      return reservedEntry.result.promise
    },
    markWaitingPersonMessages() {
      const captured: WaitingPersonDelivery[] = []
      const hold = Promise.withResolvers<void>()
      for (const entry of waiting) {
        if (entry.recipient !== input.identity.id || !entry.lifetime.isOpen()) continue
        entry.marks ??= new Set()
        entry.marks.add(hold.promise)
        captured.push(entry)
      }
      if (input.unreadPersonMessages !== undefined) stopHolds.add(hold.promise)
      stopsInFlight.add(hold.promise)
      return {
        async ids() {
          await Promise.allSettled(captured.map((entry) => entry.admission))
          return captured
            .filter((entry) => entry.admitted && !entry.withdrawn && entry.lifetime.isOpen())
            .map((entry) => entry.messageId)
        },
        finish(stopped) {
          const withdrawn: string[] = []
          for (const entry of captured) {
            if (
              !entry.marks?.delete(hold.promise) ||
              stopped === undefined ||
              !entry.admitted ||
              entry.withdrawn ||
              !waiting.has(entry) ||
              !entry.lifetime.isOpen()
            ) {
              continue
            }
            entry.withdrawn = true
            waiting.delete(entry)
            releaseSlot(entry)
            entry.lifetime.started()
            entry.result.resolve("withdrawn")
            withdrawn.push(entry.messageId)
          }
          // A stop names at most the person's messages this session holds at the bridge, which
          // the queue bound keeps within `WITHDRAWABLE_MESSAGE_LIMIT`.
          for (const id of stopped ?? []) {
            rememberBounded(namedByStops, id, WITHDRAWABLE_MESSAGE_LIMIT)
          }
          stopHolds.delete(hold.promise)
          stopsInFlight.delete(hold.promise)
          hold.resolve()
          return withdrawn
        },
      }
    },
    notice(content, addressed) {
      return queued(async () => {
        if (input.stopping?.() === true) return
        if (addressed !== undefined && addressed !== input.identity.id) {
          throw new Error(
            `the notice names session ${addressed}, and this process serves ${input.identity.id}`,
          )
        }
        await input.notifier.notification({ content })
      })
    },
    inbox() {
      return [...inbox]
    },
  }
}

const REDIAL_FLUSH_RETRY_MS = 250

const START_CLOSED = "the NATS connection closed before its subscriptions reached the server"

interface LostConnection {
  readonly closeError: unknown
  dialError: unknown
}

function lostConnectionReason(lost: LostConnection): string {
  const why = lost.closeError ?? lost.dialError
  return why === undefined ? "it closed and named no error" : natsFailureReason(why)
}

interface ClosedBeforeFlush {
  readonly error: unknown
}

/** Why a start without a way to replace its connection ended: it closed for good before the
 *  session's subscriptions reached the server. Named as a log may print it (`natsFailureReason`),
 *  with no cause, which an error printed whole would print with it. */
function closedStart(closed: ClosedBeforeFlush): Error {
  return closed.error === undefined
    ? new Error(START_CLOSED)
    : new Error(`${START_CLOSED}: ${natsFailureReason(closed.error)}`)
}

const CLOSE_ERROR_WAIT_MS = 1_000

/**
 * The error a connection closed for good closed with (nats.js's `closed()`), if any: nats.js marks
 * the connection closed a moment before it settles `closed()`, so the read is bounded, and a
 * connection that settles nothing in that time is taken to have closed naming no error.
 */
async function closeErrorOf(connection: ChannelConnection): Promise<unknown> {
  const waited = Promise.withResolvers<undefined>()
  const timer = setTimeout(() => waited.resolve(undefined), CLOSE_ERROR_WAIT_MS)
  try {
    return await Promise.race([
      connection.closed().then(
        (error) => error,
        (error: unknown) => error,
      ),
      waited.promise,
    ])
  } finally {
    clearTimeout(timer)
  }
}

/**
 * Flushes `connection`, asking again while the connection redials: nats.js rejects every pending
 * flush with DISCONNECT each time it redials (`protocol.js`'s `prepare`), and a hub that is
 * restarting, or whose auth service is away, as a channel server starts is a hub it reconnects to,
 * not one that fails the session's start. Resolves undefined once a flush reached the server. The
 * start ends the moment `signal` aborts (the process is stopping), with `START_STOPPING`. A
 * connection that closes for good meanwhile is answered with `ClosedBeforeFlush`, for the start to
 * replace — before an attempt, while a flush is pending, and during the wait to ask again — since
 * nats.js's close leaves a pending flush unsettled, so only watching the connection sees it.
 */
async function flushThroughRedials(
  connection: ChannelConnection,
  signal: AbortSignal | undefined,
): Promise<ClosedBeforeFlush | undefined> {
  const ended = Promise.withResolvers<"stopping" | "closed">()
  const check = (): void => {
    if (signal?.aborted === true) ended.resolve("stopping")
    else if (connection.isClosed()) ended.resolve("closed")
  }
  const watch = setInterval(check, REDIAL_FLUSH_RETRY_MS)
  signal?.addEventListener("abort", check)
  try {
    for (;;) {
      check()
      const attempt = connection.flush().then(
        () => ({ flushed: true as const }),
        (error: unknown) => ({ flushed: false as const, error }),
      )
      const outcome = await Promise.race([attempt, ended.promise])
      if (outcome === "stopping") throw new Error(START_STOPPING)
      if (outcome === "closed") return { error: undefined }
      if (outcome.flushed) {
        if (signal?.aborted === true) throw new Error(START_STOPPING)
        return undefined
      }
      check()
      if (signal?.aborted === true) throw new Error(START_STOPPING)
      if (connection.isClosed()) return { error: outcome.error }
      const waited = await Promise.race([
        Bun.sleep(REDIAL_FLUSH_RETRY_MS).then(() => "asked again" as const),
        ended.promise,
      ])
      if (waited === "stopping") throw new Error(START_STOPPING)
      if (waited === "closed") return { error: outcome.error }
    }
  } finally {
    clearInterval(watch)
    signal?.removeEventListener("abort", check)
  }
}

/**
 * Begin the session's relay subscription before advertising the route to Envoy. The channel
 * server holds the listener's relay subject for the session's own durable consumer, which is
 * every message it receives, so no Monitor or helper process is needed between NATS and Claude
 * Code.
 */
export async function startChannelSession(options: ChannelSessionOptions): Promise<ChannelSession> {
  const { identity } = options
  let directSubject = legacyAgentSubject(identity.id)
  /** The NATS connection the session holds now, and the credential move that goes with it: the
   *  start's, until it closes for good and `options.reopen` opens another (`connectionClosed`). */
  let connection = options.connection
  let followSession = options.followSession
  /**
   * Why the session holds no live connection, while it holds none: the error its connection
   * closed with, and the last dial of a new one that failed. Its registrations go out with no
   * relay meanwhile, naming why (`relayMissing`).
   */
  let connectionLost: LostConnection | undefined
  let reopening = false
  const lostConnections = new WeakSet<ChannelConnection>()
  const watchedConnections = new WeakSet<ChannelConnection>()
  /**
   * What this session does with a person's direct messages, for the id now bound: the record is
   * kept per session id (`./user-turn-state`), so a `/clear` builds another one. Undefined until
   * the record is loaded, and for a session the owner gave no router.
   */
  let routing: UserTurnRouting | undefined
  /** The program these replies name, and how the router answers a frame it handed off. */
  const userAgent = options.userAgent ?? CLAUDE_ENVOY_USER_AGENT
  const reply: UserTurnRouterOptions["reply"] = (target, result, acceptingSessionId) =>
    postDispatchReply(identity, options.configFile, target, result, userAgent, acceptingSessionId)
  const userTopics = new Set<string>()
  let heldRole: string | undefined
  // Whether this session's stop has begun (R24 of dispatch://INFRA-3589): from the server's
  // `stop()` on, whose abort of `startSignal` comes first and can land while the start still
  // runs, and from `shutdown()` on. Every gate and every control-flow read below takes it.
  let shuttingDown = options.startSignal?.aborted === true
  options.startSignal?.addEventListener(
    "abort",
    () => {
      shuttingDown = true
    },
    { once: true },
  )
  let shutdownStarted = false
  // The stop gates (`./stop-gates`): once the stop has begun, the tell gate drops every notice
  // card (`notice`) and stderr line (`sessionStderr`) of this session's own, and the write gate
  // refuses every role record and ledger entry. Each reads `shuttingDown`. The stop's own lines
  // are written to stderr with no gate (`shutdown`).
  // The relay checks the stop before starting acceptance or handing each frame to the host.
  const sessionStderr = gatedStderr(() => shuttingDown)
  const terminalMod =
    options.claudeStop?.inboxSocket === undefined ? options.claudeStop?.tmux?.mod : undefined
  const delivery = createChannelDelivery({
    identity,
    notifier: options.notifier,
    reply: (target, result, recipient) =>
      postDispatchReply(
        { id: recipient, directory: identity.directory },
        options.configFile,
        target,
        result,
        userAgent,
        recipient,
      ),
    routing: () => routing,
    bridgeQueue: options.claudeStop !== undefined && bridgeSupportsStop(options.claudeStop),
    ...(terminalMod === undefined
      ? {}
      : { unreadPersonMessages: async () => (await terminalMod.stopState()).unread }),
    stderr: sessionStderr,
    stopping: () => shuttingDown,
  })
  const turnStopLifetime = options.claudeStop === undefined ? undefined : new AbortController()
  const turnStop =
    options.claudeStop === undefined
      ? undefined
      : createClaudeStop({
          ...options.claudeStop,
          sessionId: () => identity.id,
          markWaiting: delivery.markWaitingPersonMessages,
          log: sessionStderr,
          signal: turnStopLifetime?.signal,
        })
  /** A notice card of Envoy's own (`ChannelDeliveryPath.notice`), through the tell gate: one the
   *  gate drops resolves at once, shown to nobody. A notice queued before the stop waits its turn
   *  behind the frames queued before it, and the queue reads the stop again when that turn comes
   *  (`createChannelDelivery`'s `stopping`). */
  const showNotice = (content: string, addressed?: string): Promise<void> =>
    shuttingDown ? Promise.resolve() : delivery.notice(content, addressed)
  const handoffFile =
    options.handoffPid === undefined
      ? undefined
      : sessionHandoffFile(options.stateDirectory, options.handoffPid)

  /**
   * Every registry write runs through this chain, one at a time. The listener
   * merges each registration's topics into the entry and never removes one, so a
   * registration sent after a topic's removal or after an id's deregistration
   * writes it back for good. Queued writes run in order, and a registration reads
   * the id and topics when it runs rather than when it was requested.
   */
  let registryWrites: Promise<unknown> = Promise.resolve()
  const serialized = <T>(write: () => Promise<T>): Promise<T> => {
    const result = registryWrites.then(() => write())
    registryWrites = result.catch(() => undefined)
    return result
  }

  /**
   * The registration this process has on the wire, if any, settled either way. A
   * `DELETE /v1/sessions/<id>` that overtakes one is undone when it lands: the listener writes the
   * record again, and a session nothing heartbeats stays registered — live for the live window,
   * then unresponsive for the gone horizon — so peers keep sending to a server that has stopped
   * (dispatch://INFRA-392). Every deregistration waits it out first.
   */
  let registrationInFlight: Promise<void> | undefined

  /** How long a deregistration waits for that registration, and for the writes the chain still
   *  holds. A listener call can take a timeout and a retry to fail, so the default is the whole
   *  of one attempt; past it the DELETE goes out anyway, since one never sent always leaves the
   *  record behind where one that races a slow registration only may. */
  const settleMs = options.registrationSettleMs ?? REGISTRATION_SETTLE_MS

  /** The shutdown path's whole registry settling budget (`SHUTDOWN_SETTLE_MS`). Closed relay
   *  replies get the same time, in parallel. A test that shortens `settleMs` shortens both. */
  const shutdownSettleMs = Math.min(settleMs, SHUTDOWN_SETTLE_MS)

  const settledOrGivenUp = async (settling: Promise<unknown>, ms = settleMs): Promise<void> => {
    const { promise, resolve } = Promise.withResolvers<void>()
    const timer = setTimeout(resolve, ms)
    try {
      await Promise.race([settling.catch(() => undefined), promise])
    } finally {
      clearTimeout(timer)
    }
  }

  /** Deregisters a session this server has stopped heartbeating: its own at shutdown, and the
   *  pre-`/clear` id a handoff leaves behind, once that session's registration has settled or
   *  `settleFor` has passed. The DELETE carries this process's client instance id, so the
   *  listener removes only a record this instance's registration wrote. */
  const deregister = async (sessionID: string, settleFor = settleMs): Promise<void> => {
    if (registrationInFlight !== undefined) await settledOrGivenUp(registrationInFlight, settleFor)
    await options.client.unregisterSession({
      sessionID,
      clientInstanceID: options.clientInstanceID,
    })
  }

  // The relay path's claims: a frame being delivered is not handed on a second time, and a claim
  // outlives the frame, so a redelivery that arrives before the ledger records it is a repeat.
  const dedupe = createDeliveryDedupe()
  /**
   * The session id whose delivery record the ledger holds. The ledger does nothing until it is
   * the current id, so the work of one id never lands in another's file across a `/clear`.
   */
  let ledgerBound: string | undefined

  /**
   * Tells the session a gap notice of consumer delivery: a notice card, because it is about the
   * messages the session was shown, which the session itself must know of.
   */
  const tellGapNotice = (notice: ConsumerGapNotice): void => {
    showNotice(gapNoticeText(notice)).catch((error: unknown) => {
      sessionStderr(
        `envoy-channel: ${notice.message} (the session could not be told — ${messageFor(error)})\n`,
      )
    })
  }

  let stateWriter: ReplayStateWriter | undefined

  let handoffDeliveryPending = false

  const ledger: DeliveryLedger = createDeliveryLedger({
    host: {
      sessionID: () => (shuttingDown || ledgerBound !== identity.id ? undefined : identity.id),
      // What the ledger persists, so a restart follows it again (`replayFollowedSubjects`).
      followedSubjects: () => replayFollowedSubjects(directSubject, userTopics),
      // The notice goes to the session the ledger addresses it to. This process serves one
      // session at a time, so `delivery.notice` compares the addressed id with the one it
      // serves when the notice's queued turn comes, which is after any `/clear` that landed
      // while it waited: a notice naming another session is refused, which the ledger reports
      // as a notice that could not be shown, and nothing is carded to a conversation the
      // message was never sent to.
      showFailureNotice: (addressed, notice) =>
        showNotice(envoyNoticeText(failureNoticeFields(notice)), addressed),
      failureNoticeFailed: (notice, error) => {
        sessionStderr(
          `envoy-channel: message ${notice.eventId} from ${notice.sender} was not shown, nor was the notice naming it — ${messageFor(error)}\n`,
        )
      },
      log: (message, error) => {
        sessionStderr(
          `envoy-channel: ${message}${error === undefined ? "" : ` — ${messageFor(error)}`}\n`,
        )
      },
      write: (change) => stateWriter?.ledger(change.snapshot()),
    },
  })

  const restoreDelivery = async (): Promise<readonly string[]> => {
    const sessionId = identity.id
    const file = replayStateFile(options.stateDirectory, sessionId)
    const snapshot = await readReplayState(file).catch((error: unknown): ReplayStateFile => {
      sessionStderr(
        `envoy-channel: could not read the delivery state (${messageFor(error)}); this session's record starts over\n`,
      )
      return { ledger: [] }
    })
    ledger.restore(snapshot)
    stateWriter = replayStateWriter(file, snapshot)
    openRelay(sessionId, stateWriter, snapshot.consumer)
    ledgerBound = sessionId
    return rememberedTopics(snapshot.state?.topics)
  }

  /**
   * Builds the router of a person's messages for the id now bound, on the record that id's file
   * holds: at startup, and again after a `/clear`, since no attempt of the id left behind may be
   * spent under the new one. A record that cannot be read leaves the session with none, and
   * every frame then arrives as the card it renders as: taking a person's message as their own
   * turn needs the record of which attempts this session has already spent, and without it an
   * attempt could be accepted twice.
   */
  const restoreTurns = async (): Promise<void> => {
    routing = undefined
    if (options.router === undefined) return
    const closing = closingRelays.get(identity.id)?.turns
    if (closing !== undefined) {
      // A fast return can reopen this id before its original accept or refusal finishes.
      // Share its record until then, rather than restoring an older snapshot of the file.
      routing = { router: options.router(closing, reply), state: closing }
      return
    }
    const file = userTurnStateFile(options.stateDirectory, identity.id)
    const restored = await readUserTurnState(file).catch((error: unknown) => {
      sessionStderr(
        `envoy-channel: could not read this session's record of the messages it took (${messageFor(error)}); its messages arrive as cards\n`,
      )
      return undefined
    })
    if (restored === undefined) return
    const state = userTurnState(file, restored)
    routing = { router: options.router(state, reply), state }
  }

  interface RelayHandoff {
    readonly frame: ConsumerFrame
    readonly claim: DeliveryClaim
    handed: boolean
    replyOnClose: ReplyOnClose | undefined
    closing?: Promise<void>
  }

  /**
   * Consumer delivery (`@legion/envoy-client/consumer-delivery`), the one path a message reaches
   * this session by. The current id's relay subject is subscribed before any registration under
   * that id, and every registration asks the listener for consumer delivery (the relay's epoch
   * and resume point). The listener relays the session's durable consumer on that subject: its
   * agent subject and every followed topic the stream stores, each frame handed to the channel's
   * write queue in stream order and answered `done` once written (`deliverRelayed`). A
   * registration the listener can give no consumer is refused, and the session receives nothing
   * until a later heartbeat's registration is accepted.
   */
  interface Relay {
    readonly sessionID: string
    readonly delivery: ConsumerDelivery
    readonly handoffs: Set<RelayHandoff>
    readonly state: ReplayStateWriter
    subscription: ChannelTopicSubscription | undefined
    stopped: { readonly error: unknown } | undefined
  }
  let relay: Relay | undefined
  const closingRelays = new Map<
    string,
    { readonly closed: Promise<void>; readonly turns: UserTurnState | undefined }
  >()
  const relayOpen = (owner: Relay): boolean =>
    !shuttingDown && relay === owner && owner.sessionID === identity.id

  /**
   * A `subscription.removed` the relay delivered: the topics it names leave this session, the
   * way `envoy_unsubscribe` leaves it, and the listener's registry too, but only those the
   * session followed before the stream stored the frame (`closeReplayedRemoval`), so a removal
   * the stream kept while the session was away never closes a topic followed again since.
   */
  const closeRemovedSubscriptions = async (frame: ConsumerFrame): Promise<void> => {
    await closeReplayedRemoval(frame, {
      sessionID: identity.id,
      relay: relay?.sessionID === identity.id ? relay.delivery : undefined,
      close: (topic) => userTopics.delete(topic),
      unregister: unfollowRemovedTopics,
      followedChanged: (closed) => ledger.followedChanged(closed),
    })
  }

  /** Returns a frame, or settles a command or BTW once Dispatch has its refusal. */
  const finishClosedHandoff = (handoff: RelayHandoff): Promise<void> | undefined => {
    if (!handoff.handed) handoff.claim.release()
    if (handoff.replyOnClose === undefined) {
      handoff.frame.nak()
      return undefined
    }
    handoff.closing ??= handoff.replyOnClose().then((answer) => handoff.frame[answer]())
    return handoff.closing
  }

  /**
   * Hands one relay frame to the channel and answers it once Claude Code has it:
   * `done` once the host confirmed the write (`createChannelDelivery`) and the ledger recorded
   * the frame, or once it is skipped, suppressed (a late BTW), rejected (once the reply is
   * posted) or already shown. A write that fails throws, which the relay answers `nak`, so the
   * listener sends the frame again (from its third delivery on, `done` with a failure notice).
   * Releasing a frame lets the next one prepare without settling this one. Both channel queues
   * stay within the relay's existing window of unacknowledged frames.
   */
  const deliverRelayed = async (owner: Relay, frame: ConsumerFrame): Promise<void> => {
    // The session moved to another id (a `/clear`) or is shutting down: whoever takes it next
    // gets the frame again.
    if (!relayOpen(owner)) {
      frame.nak()
      return
    }
    await closeRemovedSubscriptions(frame)
    if (!relayOpen(owner)) {
      frame.nak()
      return
    }
    const identityOf = deliveryIdentity(frame.data)
    const claim = dedupe.claim(identityOf)
    // A copy of a frame shown or being shown (another subject, a core frame of an unstored topic).
    if (claim === undefined) {
      frame.done()
      return
    }
    const handoff: RelayHandoff = { frame, claim, handed: false, replyOnClose: undefined }
    owner.handoffs.add(handoff)
    let outcome: ChannelDeliveryOutcome | RelaySettlement
    try {
      const queued = delivery.enqueue(
        { subject: frame.subject, raw: frame.data, late: frame.late, frame },
        {
          isOpen: () => relayOpen(owner),
          started: () => {
            handoff.handed = true
            handoff.replyOnClose = undefined
          },
          replyOnClose: (reply) => {
            handoff.replyOnClose = reply
          },
        },
      )
      frame.release()
      const result = await queued
      outcome = typeof result === "object" ? await result.settlement : result
    } catch (error) {
      if (error instanceof ClosedRelayError) {
        await finishClosedHandoff(handoff)
        return
      }
      claim.release()
      throw error
    } finally {
      owner.handoffs.delete(handoff)
    }
    if (outcome === "withdrawn" || outcome === "refused") {
      // A lost `done` can bring the frame back, but it never becomes a card or ledger entry.
      claim.settle()
      frame.done()
      owner.delivery.persist()
      return
    }
    if (outcome !== true) {
      claim.release()
      if (typeof outcome === "string") frame[outcome]()
      else if (!handoff.handed && !relayOpen(owner)) frame.nak()
      else frame.done()
      return
    }
    // Recorded before the claim settles and before `done`, so no redelivery shows it again.
    if (identityOf !== undefined) await ledger.recordDeliveredFor(owner.sessionID, identityOf)
    claim.settle()
    frame.done()
    owner.delivery.persist()
  }

  const openRelay = (
    sessionID: string,
    state: ReplayStateWriter,
    restored: ConsumerDeliverySnapshot | undefined,
  ): void => {
    closeRelay()
    const consumer: ConsumerDelivery = createConsumerDelivery({
      sessionID,
      ledger,
      host: {
        deliver: (frame) => deliverRelayed(owner, frame),
        gap: tellGapNotice,
        log: (message, error) => {
          sessionStderr(
            `envoy-channel: ${message}${error === undefined ? "" : ` — ${messageFor(error)}`}\n`,
          )
        },
        // A claim's task value, which the listener relays to the session holding the claim's
        // role: handed to the session's task values, if any were given (`taskValues`). A relay
        // this session has closed, or one draining in while the session shuts down, hands over
        // nothing.
        onTaskValue: (value) => {
          if (shuttingDown || relay !== owner) return
          options.taskValues?.relayed(value)
        },
      },
      // The connection held as the answer goes out: one that replaced a connection closed for
      // good answers what the closed one could not.
      publish: (reply, body) => connection.publish(reply, encoder.encode(body)),
      persist: (snapshot) => {
        if (relay !== owner) return false
        state.consumer(snapshot).catch((error: unknown) => {
          sessionStderr(
            `envoy-channel: could not persist the consumer delivery state — ${messageFor(error)}\n`,
          )
        })
        return true
      },
    })
    if (restored !== undefined) consumer.restore(restored)
    const owner: Relay = {
      sessionID,
      delivery: consumer,
      handoffs: new Set(),
      state,
      subscription: undefined,
      stopped: undefined,
    }
    relay = owner
    subscribeRelay(owner)
  }

  /**
   * Subscribes `owner`'s subject on the connection held now, each message to the relay. On a
   * connection closed for good, which nats.js refuses a subscribe on, it subscribes nothing: the
   * subject is taken on the connection that replaces it (`reopenFor`), as it is for a connection
   * lost after the subscribe. Throws where the connection cannot take a subscription otherwise (it
   * is draining).
   */
  const subscribeRelay = (owner: Relay): void => {
    if (connection.isClosed()) {
      owner.subscription = undefined
      return
    }
    const subscription = connection.subscribe(owner.delivery.subject)
    owner.subscription = subscription
    owner.stopped = undefined
    void pumpRelay(owner, subscription)
  }

  /**
   * Each relay message goes to the relay, which answers `received` at once and queues it. A
   * subscription nats.js ends with an error of its own (a refusal from the server) leaves the
   * session with no relay subject while its connection stays up: nothing else takes it again, and a
   * registration that asked for it would be answered with a consumer relayed to nobody. So the
   * error is kept (`Relay.stopped`), the session registers at once with no relay, which tells it
   * once that it receives nothing and names why, and the next heartbeat takes the subject again
   * (`resubscribeRelay`). A subscription that ends with no error is one this process unsubscribed
   * or whose connection closed, which `closeRelay` and `connectionClosed` see to.
   */
  const pumpRelay = async (owner: Relay, subscription: ChannelTopicSubscription): Promise<void> => {
    try {
      for await (const message of subscription) {
        owner.delivery.receive(message)
      }
    } catch (error) {
      sessionStderr(
        `envoy-channel: the relay subscription of ${owner.sessionID} stopped — ${natsFailureReason(error)}\n`,
      )
      if (owner.subscription !== subscription) return
      owner.subscription = undefined
      owner.stopped = { error }
      if (shuttingDown || relay !== owner) return
      serialized(register).catch(() => {
        registrationFailed = true
      })
    }
  }

  /**
   * Takes the relay subject again after its subscription ended with an error of its own, while the
   * connection is up: before each heartbeat's registration. The subscription counts as taken only
   * once the server has answered a flush behind it, since nats-server refuses a subscription as it
   * reads it, before that answer: a refusal ends the subscription before the flush returns, and
   * then the registration still goes out with no relay. A flush that is rejected (the connection
   * redials, and sends the subscription again after it) or that times out says nothing of whether
   * the server will take it, so the subscription is given up, the error it ended with is kept, and
   * the next heartbeat tries again: until a flush confirms it, no registration asks the listener to
   * relay to it and the session is not told it receives again. Once it is confirmed a new epoch
   * begins, so the listener restarts the relay at its ack floor.
   */
  const resubscribeRelay = async (): Promise<void> => {
    const owner = relay
    const previous = owner?.stopped
    if (owner === undefined || previous === undefined || owner.sessionID !== identity.id) return
    if (connectionLost !== undefined || connection.isClosed()) return
    try {
      subscribeRelay(owner)
    } catch (error) {
      owner.stopped = { error }
      return
    }
    const taken = owner.subscription
    const confirmed = await withTimeout(
      connection.flush(),
      options.handoffFlushTimeoutMs ?? HANDOFF_FLUSH_TIMEOUT_MS,
      "flushing NATS",
    ).then(
      () => true,
      () => false,
    )
    // nats.js ends a refused subscription as it reads the server's refusal, before the flush's
    // answer; the pump sees the end a turn of the event loop later.
    await nextTurn()
    if (relay !== owner || owner.subscription !== taken) return
    if (!confirmed) {
      taken?.unsubscribe()
      owner.subscription = undefined
      owner.stopped = previous
      return
    }
    owner.delivery.beginEpoch()
  }

  /**
   * Stop the old subscription at once. Return its frames except those that must first answer on
   * Dispatch. Their replies can finish while the new relay runs, without waiting for host writes.
   */
  function closeRelay(): void {
    const owner = relay
    if (owner === undefined) return
    relay = undefined
    owner.subscription?.unsubscribe()
    owner.subscription = undefined
    const settling: Promise<void>[] = []
    for (const handoff of owner.handoffs) {
      const pending = finishClosedHandoff(handoff)
      if (pending !== undefined) settling.push(pending)
    }
    if (settling.length === 0) {
      owner.delivery.close()
      return
    }
    const previous = closingRelays.get(owner.sessionID)
    const closed = Promise.allSettled(settling).then(() => {
      owner.delivery.close()
      return previous?.closed
    })
    closingRelays.set(owner.sessionID, { closed, turns: routing?.state })
    void closed.then(() => {
      if (closingRelays.get(owner.sessionID)?.closed !== closed) return
      closingRelays.delete(owner.sessionID)
      if (identity.id !== owner.sessionID) forgetBrokerSession(owner.sessionID)
    })
  }

  /**
   * nats.js reconnected: its subscriptions are the same objects, but the listener must restart the
   * relay at its ack floor, so a new epoch is registered at once.
   */
  const renewRelayEpoch = (): void => {
    if (shuttingDown || relay === undefined) return
    relay.delivery.beginEpoch()
    serialized(register).catch((error: unknown) => {
      // A registration that fails once the stop has begun is retried by no heartbeat.
      if (shuttingDown) return
      sessionStderr(
        `envoy-channel: could not register again after a reconnect (${messageFor(error)}); the next heartbeat retries\n`,
      )
    })
  }

  /**
   * What a registration's answer says of consumer delivery, for the id it registered and the
   * relay it asked for. An answer for an id this process has left, or for a relay since closed,
   * changes nothing.
   *
   * The first answer of each epoch of the relay (its first subscription, a NATS reconnect) tells
   * the session's task values that the relay began again: a task frame the listener relayed while
   * the session was not subscribed is lost, so their taker, if one is set, is to read its claim's
   * value again. It goes once the listener has answered, which is when it relays to this session's
   * subject again.
   */
  const takeDeliveryAnswer = (sessionID: string, asked: Relay, result: SubscribeResult): void => {
    if (sessionID !== identity.id || relay !== asked) return
    if (asked.delivery.answered(result.delivery)) options.taskValues?.epoch()
  }

  // Nothing is subscribed per topic: this holds the followed set a registration carries, and
  // the one NATS subscription this process makes is the relay's (`openRelay`).
  const followedTopics: ChannelTopics = createChannelTopics(() => connection)

  function unfollowRemovedTopics(topics: readonly string[]): void {
    // Dispatch has already removed them from the entry, but a registration in
    // flight at that moment adds them back; removing them again behind it undoes
    // that. A failure here is not retried by name: the heartbeat's own interest
    // reconciliation (below) brings the entry back in line with what this session
    // actually follows, whatever caused the drift, and its registration sets the
    // consumer's filter to the topics the entry holds. The listener's message bus
    // can fail to answer after the entry was written, when only the update of the
    // consumer's filter met a NATS reconnect, so that outage is not reported as a
    // removal that did not happen.
    dropFromTopicsAndRegistry(topics).catch((error: unknown) => {
      sessionStderr(
        isBusUnanswered(error)
          ? `envoy-channel: the listener's message bus did not answer a request to drop a removed subscription from the registry — ${messageFor(error)}; the registry may already be without it, and the next heartbeat reconciles the registry and sets the consumer's filter to the topics it holds\n`
          : `envoy-channel: could not drop a removed subscription from the registry — ${messageFor(error)}; the next heartbeat reconciles it\n`,
      )
    })
  }

  /**
   * Drops `topics` from the followed set and `unregistered`, all of them unless the caller names
   * fewer, from the registry entry — the two steps every removal here takes once a caller has
   * already taken them out of `userTopics`. The followed set is cut first, synchronously, so no
   * registration queued behind the registry write advertises a dropped topic again, and the relay
   * stops taking them at once. Both callers here — `unfollowRemovedTopics`, a removal's
   * best-effort drop, and the public `unfollow` below — take these same two steps in this order;
   * only whether they wait for them differs, and which topics `unfollow` sends: no role's topic.
   * No registry write is made when nothing is left to send. A registry write that lands forgets
   * their unfollow records (`ledger.released`).
   */
  function dropFromTopicsAndRegistry(
    topics: readonly string[],
    unregistered: readonly string[] = topics,
  ): Promise<void> {
    followedTopics.unfollow(topics)
    // The relay takes the topics the session follows now, before a registration carries them:
    // the same set the registration will carry (`registrationTopics`).
    if (relay?.sessionID === identity.id) {
      relay.delivery.setFollowed(
        registrationTopics(
          directSubject,
          followedTopics.topics(),
          heldRole === undefined ? [] : [heldRole],
        ),
      )
    }
    if (unregistered.length === 0) return Promise.resolve()
    return serialized(() => releaseAtListener(unregistered))
  }

  /**
   * Releases `topics` at the listener, then forgets the person's unfollow records of them
   * (`ledger.released`). The release names this process, so the listener frees the role claim of
   * this process alone where one of these topics is a role's: a second process that resumed this
   * session id keeps the role it holds.
   */
  async function releaseAtListener(topics: readonly string[]): Promise<void> {
    await options.client.unsubscribe({
      sessionID: identity.id,
      topics,
      clientInstanceID: options.clientInstanceID,
    })
    await ledger.released(topics)
  }

  /**
   * Said once per outage: the listener refused this session's registration or may not have
   * recorded it, or the session holds no relay subject. The session still runs, and the heartbeat
   * registers again every tick until one is accepted. The outage's kind (`InboundOutageKind`,
   * which says what each kind means for what reaches the session) picks the stderr line
   * (`INBOUND_UNAVAILABLE_LINES`), and `inboundUnavailableNoticeText` words the notice card for
   * every host. An accepted registration after a told outage tells the session once, by the same
   * path, worded for the kind of the last outage it was told (`INBOUND_RESTORED_LINES`). A session
   * whose shutdown has begun is told neither (`stopping`): the shutdown closed the relay on
   * purpose, and the record is deleted next.
   */
  const inboundOutage = inboundUnavailable(
    (outage) => {
      const { line, told } = INBOUND_UNAVAILABLE_LINES[outage.kind]
      sessionStderr(line(outage.why))
      showNotice(inboundUnavailableNoticeText(outage)).catch((noticeError: unknown) => {
        sessionStderr(
          `envoy-channel: the session could not be told ${told} — ${messageFor(noticeError)}\n`,
        )
      })
    },
    {
      restored: ({ kind }) => {
        const { line, told } = INBOUND_RESTORED_LINES[kind]
        sessionStderr(line)
        showNotice(inboundRestoredNoticeText(kind)).catch((noticeError: unknown) => {
          sessionStderr(
            `envoy-channel: the session could not be told ${told} — ${messageFor(noticeError)}\n`,
          )
        })
      },
      stopping: () => shuttingDown,
    },
  )
  // A relay socket's refused trade is this session's outage too, told once with its
  // registrations', which only a registration the listener accepted ends.
  options.reportOutagesTo?.(inboundOutage)

  let stampedTitle: { readonly sessionID: string; readonly title: string } | undefined
  /** Whether a failure to stamp the title has been reported since the last success. */
  let stampFailureReported = false

  /**
   * Advertise the current id and topics; runs only inside `serialized`. The title is also stamped
   * for the `dispatch` command (`options.stampTitle`) whenever it or the id changes. The rest is
   * the sequence every host shares, `registerWithRelay`: the topics this session's registration
   * carries (`registrationTopics`), taken by the relay as followed first, the relay's delivery
   * request, the outage told once, and the answer's consumer taken (`takeDeliveryAnswer`). It
   * answers the listener's answer, whose `warnings` `follow` hands to the tool, or nothing once
   * shutdown has begun, since nothing is registered then.
   *
   * A stopping session registers nothing (R24 of dispatch://INFRA-3589). Its shutdown closes the
   * relay on purpose and deletes the record next, so a registration the chain still holds when the
   * stop begins has nothing to ask for. It returns at once: made, it would find no relay subject
   * and be refused, which would only report an outage that the stop made on purpose. A
   * registration already on the wire when the stop begins is not sent again (`stopping`): a
   * project refusal answered after that drops no topic, and the session is not told of it.
   */
  const register = async (): Promise<SubscribeResult | undefined> => {
    // Nothing registers once shutdown has begun: a registration queued before it would find the
    // relay closed, be refused and tell the leaving session an outage, and one the chain still
    // holds past the shutdown's bounded wait would land after the DELETE and write the record back.
    if (shuttingDown) return
    // With no live connection the handoff's relay waits for the connection that replaces it: its
    // credential cannot move, and its subject cannot be subscribed (`connectionClosed`).
    if (handoffDeliveryPending && connectionLost === undefined) {
      await followSession?.()
      if (shuttingDown) return
      // A refused subscription is closed by nats.js, not restored by its next reconnect, so no
      // new relay opens until the connection has been admitted as this session.
      await restoreDelivery()
      handoffDeliveryPending = false
      // Confirm the new relay before asking the listener to deliver to it. A stalled flush is
      // bounded; the listener retries a frame that reached no subscriber.
      await withTimeout(
        connection.flush(),
        options.handoffFlushTimeoutMs ?? HANDOFF_FLUSH_TIMEOUT_MS,
        "flushing NATS",
      ).catch((error: unknown) => {
        sessionStderr(
          `envoy-channel: could not confirm the relay subscription of ${identity.id} — ${natsFailureReason(error)}\n`,
        )
      })
      if (shuttingDown) return
    }
    const title = options.title?.(identity.id) ?? ""
    if (
      options.stampTitle !== undefined &&
      title !== "" &&
      (stampedTitle?.sessionID !== identity.id || stampedTitle.title !== title)
    ) {
      try {
        options.stampTitle(identity.id, title)
        stampedTitle = { sessionID: identity.id, title }
        stampFailureReported = false
      } catch (error) {
        // Said once per failure run: every heartbeat retries it.
        if (!stampFailureReported) {
          stampFailureReported = true
          sessionStderr(
            `envoy-channel: could not write the session title for the dispatch command (${messageFor(error)}); retrying every heartbeat, and the command names this session by its id\n`,
          )
        }
      }
    }
    const sessionID = identity.id
    const lost = connectionLost
    const stopped = relay?.stopped
    // The subscription's own error, in the words Oh My Pi names it in (`Relay.missing`).
    const relayMissing =
      lost !== undefined
        ? lostConnectionReason(lost)
        : stopped === undefined
          ? undefined
          : natsFailureReason(stopped.error)
    const asking = relayMissing === undefined && relay?.sessionID === sessionID ? relay : undefined
    return registerWithRelay({
      relay: asking?.delivery,
      ...(relayMissing === undefined ? {} : { relayMissing }),
      ownAgentSubject: directSubject,
      followed: () => followedTopics.topics(),
      roles: heldRole === undefined ? [] : [heldRole],
      outage: inboundOutage,
      send: (topics, deliveryRequest) => {
        const registering = options.client.subscribe({
          sessionID,
          directory: identity.directory,
          topics,
          port: 0,
          title,
          capabilities: options.capabilities(),
          driving: false,
          selfSubscribed: true,
          clientInstanceID: options.clientInstanceID,
          plugin: { name: options.pluginName, version: options.pluginVersion },
          delivery: deliveryRequest,
        })
        // Held as a promise that settles either way, so a deregistration waits for the call to
        // leave the wire without taking on its rejection.
        const settled = registering.then(
          () => undefined,
          () => undefined,
        )
        registrationInFlight = settled
        void settled.then(() => {
          if (registrationInFlight === settled) registrationInFlight = undefined
        })
        return registering
      },
      // A registration the listener refused, for any of the reasons `ErrorWireSchema.reason`
      // lists, leaves the session with no consumer at all: the session is told once, at once, and
      // the heartbeat asks again. A registration the bus-outage 503 answered (`isBusUnanswered`)
      // is not recorded for certain, but its consumer may still deliver. That failure is held
      // for the bound first (`INBOUND_FIRST_OPEN_BOUND_MS`): the session is told once only when
      // such a failure comes at or after the bound's end, and an accepted registration inside
      // the bound ends the hold with nothing said.
      answered: (result) => {
        if (asking !== undefined) takeDeliveryAnswer(sessionID, asking, result)
      },
      // An edge listener refused these topics for the projects of the session's token: they stop
      // being followed, here and in the ledger, so no later registration carries them and a
      // restart does not follow them again, and the session is told which, once, where it is told
      // an outage, whichever path registered. A session this process has since left keeps its own.
      drop: (topics, reason) => {
        if (identity.id !== sessionID) return
        for (const topic of topics) userTopics.delete(topic)
        followedTopics.unfollow(topics)
        ledger.followedChanged().catch((error: unknown) => {
          sessionStderr(
            `envoy-channel: the topics the listener refused stay in the delivery state until it is written next — ${messageFor(error)}\n`,
          )
        })
        showNotice(refusedTopicsNoticeText(topics, reason)).catch((noticeError: unknown) => {
          sessionStderr(
            `envoy-channel: the session could not be told which topics the listener refused — ${messageFor(noticeError)}\n`,
          )
        })
      },
      log: (line) => sessionStderr(`envoy-channel: ${line}\n`),
      stopping: () => shuttingDown,
    })
  }

  /**
   * Writes `file` as this session's role record, naming this process as its writer, so a second
   * `claude` reading the same state directory — one that resumed this session id — tells its own
   * record from this one's. The destination is the caller's, because `restoreRole` resolves it
   * before it removes the predecessor's file while the record's `session_id` is read after.
   *
   * Every role record write goes through the write gate (R24 of dispatch://INFRA-3589): this, the
   * removal of a record (`removeRoleRecord`) and the touch of one (`refreshRoleRecord`) read it
   * as they start, so once the stop has begun no record is written, removed or touched, also
   * where the stop began during a removal just before.
   */
  const writeRoleRecord = async (file: string, role: string): Promise<void> => {
    if (shuttingDown) return
    await writePersistedRole(file, {
      session_id: identity.id,
      role,
      client_instance_id: options.clientInstanceID,
    })
  }

  const removeRoleRecord = async (file: string): Promise<void> => {
    if (shuttingDown) return
    await rm(file, { force: true })
  }

  let roleTransferFrom: string | undefined

  /**
   * Take back the role persisted for `previousSessionID` (this id on `--resume`,
   * the pre-`/clear` id on a handoff) with a soft claim naming that predecessor. The listener
   * grants such a claim only when that predecessor has no live registry entry, when its entry
   * carries this process's own client instance id, or when either side carries none; a
   * predecessor still live under another client instance keeps the role.
   *
   * Answers `"pending"` when the role is still to be taken back from that id and only time
   * decides it, `"settled"` when nothing more is to be asked of that record. The caller keeps
   * the retry: a restore writes none of its own. Once the shutdown has begun, it sends no claim
   * and changes no record, and answers `"pending"`, so the transfer stays as it was (R24 of
   * dispatch://INFRA-3589).
   *
   * A record another process wrote is pressed only while this process holds no role
   * (`mayActOnRoleRecord`, the one rule both clients read). One state directory is read by two
   * processes whenever a second `claude` resumes a live session's id, and a record is keyed by
   * session id alone, so the record found here can be the other process's claim rather than a
   * predecessor of this one's (dispatch://INFRA-783). With no role of its own this process has
   * nothing to lose by asking, and the listener decides between the two; holding one, it leaves
   * that record where its writer can still use it. A record written before the writer was named
   * is nobody's in particular and is pressed as it always was.
   *
   * A refusal naming this session's own id is the standing claim of the process this one
   * replaced — the `claude` that `--resume` continues, or the channel server this one restarted
   * — which renewed that claim at its last heartbeat and so still stands inside the listener's
   * live window. The listener grants it the moment nobody has answered for it inside that
   * window, so that refusal is the `"pending"` answer and every heartbeat asks again until it
   * is granted: one claim at boot and no more would cost this process its role for the life of
   * the process, on every `--resume` and every restart inside the window. The record stays
   * where it is, because the pending claim is read back out of it.
   *
   * Which is why a refusal naming the predecessor itself keeps the record too: it belongs to
   * that live holder, another process sharing this state directory, and deleting it would cost
   * that process its only way back to the role. A refusal naming any other session says the
   * predecessor demonstrably no longer holds it, so its record goes — the one path that removes
   * a role record by hand.
   */
  const restoreRole = async (previousSessionID: string): Promise<"settled" | "pending"> => {
    const previousFile = roleStateFile(options.stateDirectory, previousSessionID)
    const persisted = await readPersistedRole(previousFile)
    if (shuttingDown) return "pending"
    if (persisted === undefined) return "settled"
    if (
      !mayActOnRoleRecord(
        persisted.client_instance_id,
        options.clientInstanceID,
        heldRole !== undefined,
      )
    ) {
      return "settled"
    }
    const sessionID = identity.id
    const claim = await options.client.setRole({
      sessionID,
      role: persisted.role,
      soft: true,
      previousSessionID: persisted.session_id,
      clientInstanceID: options.clientInstanceID,
    })
    if (shuttingDown) return "pending"
    if (!claim.claimed) {
      if (claim.holder === identity.id) return "pending"
      if (claim.holder !== persisted.session_id) await removeRoleRecord(previousFile)
      return "settled"
    }
    logRoleClaimWarnings(warnOnStderr, persisted.role, sessionID, claim.warnings)
    heldRole = persisted.role
    const currentFile = roleStateFile(options.stateDirectory, identity.id)
    if (previousFile !== currentFile) await removeRoleRecord(previousFile)
    await writeRoleRecord(currentFile, persisted.role)
    return "settled"
  }

  let regained: RoleRegainHook | undefined
  /** Runs `regained` off the heartbeat's chain: it is a daemon round trip this side cannot bound,
   * and every registry write queued behind the tick would wait on it. */
  const fireRegained = (role: string, reason: RoleRegainReason): void => {
    const hook = regained
    if (hook === undefined) return
    void Promise.resolve()
      .then(() => hook(role, reason))
      .catch((error: unknown) => {
        sessionStderr(
          `envoy-channel: role ${role} regain hook failed (${reason}) — ${messageFor(error)}\n`,
        )
      })
  }

  let roleRefreshFailureReported = false
  /**
   * Marks the role record of a holder the heartbeat has just confirmed, so its mtime is the last
   * time this session was seen holding the role, which is what `pruneStaleSessionRoles`'s age
   * rule takes it for: nothing else touches the record of a session that keeps its role, and
   * without this the sweep expires a live holder's only way back to it.
   *
   * A timestamp touch and not a rewrite: the record's content has not changed, and an atomic
   * rewrite would leave a temporary file beside it in `roles/` every two minutes. Best-effort,
   * because a state directory that cannot be written must not cost the session its heartbeat;
   * the record it could not touch is still there to restore from until the sweep's age.
   */
  const refreshRoleRecord = async (): Promise<void> => {
    if (shuttingDown) return
    const roleFile = roleStateFile(options.stateDirectory, identity.id)
    try {
      await touchStateFile(roleFile)
      roleRefreshFailureReported = false
    } catch (error) {
      if (!roleRefreshFailureReported) {
        roleRefreshFailureReported = true
        sessionStderr(
          `envoy-channel: could not refresh the role record ${roleFile} (${messageFor(error)}); retrying every heartbeat\n`,
        )
      }
    }
  }

  /**
   * Re-establishes this session as the live holder of the role it holds, on every heartbeat.
   * `afterOutage`: the last tick's registration failed, so a holder the listener still names may
   * have been answered "no holder" meanwhile.
   *
   * The lookup confirms the role only when it names this session *and* this process
   * (`roleHeldBy`, the one rule both clients read): a claim standing under this very session id
   * that another process made is not this one's to renew, and reading it as confirmation is how
   * a lane kept heartbeating while a continuation's claim held the role and then lapsed
   * (dispatch://INFRA-783). Anything else is claimed again, soft.
   *
   * A refusal naming a different session ends the role here: that session holds it, and this
   * one's record is the only thing that would claim otherwise, so it goes. A refusal naming this
   * session is the standing claim of another process under this id, which the listener grants
   * the moment that process stops renewing it; the role and its record stay, and the next
   * heartbeat asks again. The record's mtime is refreshed as it is on a confirmed holder, so the
   * age sweep never expires a record this process is still pressing a claim for.
   *
   * A shutdown that begins during the read or the claim ends the re-assertion there (R24 of
   * dispatch://INFRA-3589): no claim goes out after it, no record changes, and no regain hook
   * runs, since the DELETE follows and no heartbeat renews what this would do.
   */
  const reassertRole = async (afterOutage: boolean): Promise<void> => {
    if (heldRole === undefined) return
    const role = heldRole
    const holding = await options.client.getRole(role).catch(undefinedOnNotFound)
    if (shuttingDown) return
    if (roleHeldBy(holding, identity.id, options.clientInstanceID)) {
      await refreshRoleRecord()
      if (afterOutage && !shuttingDown) fireRegained(role, "reregistered")
      return
    }
    const sessionID = identity.id
    const result = await options.client.setRole({
      sessionID,
      role,
      soft: true,
      clientInstanceID: options.clientInstanceID,
    })
    if (shuttingDown) return
    if (!result.claimed) {
      if (result.holder !== identity.id) {
        heldRole = undefined
        await removeRoleRecord(roleStateFile(options.stateDirectory, identity.id))
        return
      }
      await refreshRoleRecord()
      return
    }
    logRoleClaimWarnings(warnOnStderr, role, sessionID, result.warnings)
    fireRegained(role, "reclaimed")
  }

  /** Whether a failure to take back the queued role has been reported since the last success. */
  let roleTransferFailureReported = false
  /**
   * Best-effort, unlike `syncRegisteredInterests` behind it on the heartbeat. A failed transfer
   * keeps its own retry, `roleTransferFrom`, which this clears only once `restoreRole` answers
   * that the record is settled; a throw would add nothing to that and would end the tick
   * before the interests reconciliation, on every tick for as long as the failure lasts — a
   * resumed session would never adopt its subscriptions and a registry-side unsubscribe that
   * failed would never be cleared. The session works without its role meanwhile; it does not
   * work without its interests, whose read has no queue of its own and needs the failed tick,
   * its report and its retry.
   */
  const transferRole = async (): Promise<void> => {
    const from = roleTransferFrom
    if (from === undefined) return
    try {
      roleTransferFrom = (await restoreRole(from)) === "pending" ? from : undefined
      roleTransferFailureReported = false
    } catch (error) {
      if (!roleTransferFailureReported) {
        roleTransferFailureReported = true
        sessionStderr(
          `envoy-channel: could not take back the role held by ${from} (${messageFor(error)}); retrying every heartbeat\n`,
        )
      }
    }
  }

  /**
   * Claude Code mints a new session id on `/clear` while this process keeps the
   * one it was spawned with; the SessionStart hook writes the current id for our
   * shared parent process, and we move every binding to it. The new direct
   * subject is consumed before anything is advertised under the new id, and the
   * old one leaves the topic list before the first registration under it. Runs
   * only inside `serialized`.
   *
   * A `/clear` waits while the connection is closed for good and not yet replaced and set up
   * (`connectionLost`, which the replacement's own step in the chain clears, `reopenFor`): until
   * then the new id's relay can be neither moved to its credential nor subscribed, so the new id's
   * registration would be refused after the identity had already moved, and the handoff would end
   * there, half done and never reported. A heartbeat queued in the chain can run after the
   * replacement has connected and before that set-up. The check follows the read of the handoff
   * file: the connection can close for good, and its replacement connect, while that read is
   * awaited, and only a check after it sees the loss. The next heartbeat after the set-up adopts
   * the `/clear`.
   *
   * The deregistration of the old id carries this process's client instance id, so the listener
   * removes that entry only while it is still this instance's: a later process that resumed the
   * old session id and registered it keeps its registration, and this handoff takes nothing
   * from it.
   */
  const adoptHandoff = async (): Promise<void> => {
    if (handoffFile === undefined) return
    const next = await readSessionHandoff(handoffFile)
    if (next === undefined || next === identity.id) return
    if (connectionLost !== undefined) return
    const previous = identity.id
    const previousSubject = directSubject
    const nextSubject = legacyAgentSubject(next)
    followedTopics.follow(nextSubject)
    try {
      // Bounded: this runs inside the registry chain, and a flush on a stalled NATS
      // connection never settles, which would hold every later write and shutdown.
      await withTimeout(
        connection.flush(),
        options.handoffFlushTimeoutMs ?? HANDOFF_FLUSH_TIMEOUT_MS,
        "flushing NATS",
      )
      // A stop that began during the flush ends the handoff here (R24 of dispatch://INFRA-3589):
      // the identity stays the old id, which the stop's own DELETE removes, and nothing is
      // deleted, registered or said for the new one.
      if (shuttingDown) {
        followedTopics.unfollow([nextSubject])
        return
      }
      // The old id's own registration first: one still on the wire writes the record back after
      // this DELETE, and the id Claude Code has left stays registered with nothing heartbeating
      // it.
      await deregister(previous)
    } catch (error) {
      // The session stays on the old id until a later tick retries, so the new
      // subject leaves the topic list; otherwise the next registration would
      // advertise it under the old id.
      followedTopics.unfollow([nextSubject])
      throw error
    }
    // A stop that began while the old id's DELETE waited is read here too. That DELETE removed
    // the record of the id the identity still names, which is what the stop's own DELETE does,
    // and the handoff moves nothing more.
    if (shuttingDown) {
      followedTopics.unfollow([nextSubject])
      return
    }
    identity.set(next)
    options.adopted?.(previous, next)
    directSubject = nextSubject
    closeRelay()
    // Keep the old token until the last moved reply posted under it.
    if (!closingRelays.has(previous)) forgetBrokerSession(previous)
    handoffDeliveryPending = true
    followedTopics.unfollow([previousSubject])
    // The new id takes a record of its own: an attempt the old id handled is the old id's, and
    // the rows of a conversation a `/clear` ended name nothing in the new one.
    await restoreTurns()
    roleTransferFrom ??= previous
    await register()
    await transferRole()
    sessionStderr(`envoy: session id changed ${previous} -> ${next}; re-registered\n`)
  }

  /** Set by the first read `syncRegisteredInterests` completes, never cleared. */
  let interestsRead = false

  /**
   * Brings the registry entry and the topic set this session registers into line
   * with each other. The first successful read adopts every topic the entry lists
   * but a person's unfollow whose release failed, which it releases instead
   * (`releasedOnResume`, read against the ledger's state: the file's at start, with
   * every unfollow of this process since). Every later read subtracts every topic
   * the entry lists that `followedTopics.topics()` no longer names.
   *
   * Subtracting is safe only while `followedTopics.topics()` is authoritative for
   * this session, so both windows where it is not are checked after the read,
   * together, because both open while the read is in flight. `interestsRead` is
   * false until a read has succeeded, when the set holds only the direct subject
   * while the entry legitimately holds more. `shuttingDown` is set as teardown
   * begins, and `close()` empties the topic list in that same synchronous step,
   * so a shutdown landing mid-read would leave an emptied list looking like total
   * drift. Neither is read before the await: the early return at the top only
   * saves a round trip, and guards nothing.
   *
   * The drift filter names the direct subject even though `followed` covers it in
   * every state this can subtract in — it is followed before the first
   * registration, and `adoptHandoff` follows the new subject before assigning it.
   * That redundancy is deliberate, because it is not what the reasoning costs if
   * it is ever wrong again: an empty topic set makes the listener delete the whole
   * entry (`removeInterestTopics` calls `deleteInterest`), where a followed topic
   * slipping through loses one topic.
   *
   * A 404 completes the read: it is the genuinely-new-session case, and the
   * topic set is already complete. Any other failure leaves `interestsRead` false
   * and the next heartbeat adopts again, so a permanent outage means the entry is
   * never reconciled. That is the correct direction, because nothing undoes a
   * wrong subtraction: `unregisterSession` deletes only the sessions row, so a
   * stripped entry stands until `Registry.Reap` and is what a `--resume` inside
   * that window reads back. The listener refuses the same inference from the other
   * side of the wire — `mergeForUpsert` (packages/envoy/internal/store/kv.go)
   * merges and never removes because a transient read once truncated a live
   * subscription out of durable state.
   *
   * Reading live state each heartbeat, rather than replaying a topic list a
   * failure was recorded against, is what keeps a topic re-followed since a failed
   * removal from being stripped again, and keeps one topic's registry outage from
   * blocking any other: there is no per-topic queue, only this session's own entry.
   *
   * Runs inside `serialized` from the heartbeat, so it never races a concurrent
   * registration; the startup call runs before the first one is queued.
   * Quiet only at startup, where the caller swallows a failed read; from the
   * heartbeat an outage is what the heartbeat's own report exists to surface.
   */
  const syncRegisteredInterests = async (): Promise<void> => {
    if (shuttingDown) return
    const registry = await options.client.getInterest(identity.id).catch(undefinedOnNotFound)
    if (shuttingDown) return
    if (!interestsRead) {
      const entry = registry?.topics ?? []
      const released = releasedOnResume(entry, ledger.state(), userTopics)
      for (const topic of entry) {
        if (
          topic === directSubject ||
          topic.startsWith(ROLE_TOPIC_PREFIX) ||
          released.includes(topic)
        ) {
          continue
        }
        userTopics.add(topic)
        followedTopics.follow(topic)
      }
      interestsRead = true
      if (released.length === 0) return
      // Not followed here whether or not this release lands: a failed one leaves the record, and
      // the topic not followed, so the next heartbeat's subtraction below releases it.
      try {
        await releaseAtListener(released)
      } catch (error) {
        process.stderr.write(
          `envoy-channel: could not release the topics this session unfollowed (${messageFor(error)}); the next heartbeat releases them\n`,
        )
      }
      return
    }
    if (registry === undefined) return
    const followed = new Set(followedTopics.topics())
    const drifted = registry.topics.filter(
      (topic) =>
        topic !== directSubject && !topic.startsWith(ROLE_TOPIC_PREFIX) && !followed.has(topic),
    )
    if (drifted.length === 0) return
    await releaseAtListener(drifted)
  }

  // One tick at a time, and at most one pending behind it. `serialized` already
  // orders the registry writes across ticks; what these two flags buy is
  // coalescing — a tick requested while one runs (a handoff file written
  // mid-tick) runs once, straight after.
  let heartbeatInFlight = false
  let heartbeatRequested = false
  let outageReported = false
  // Set only by a failed registration, never by a failed role check after it: the listener answers
  // "no holder" for a session whose registry entry lapsed, and only that warrants a
  // `"reregistered"` regain. Cleared once a whole tick has succeeded.
  let registrationFailed = false
  let retryArmed = false
  let dropRetry: (() => void) | undefined
  const scheduleRetry: NonNullable<ChannelSessionOptions["scheduleRetry"]> =
    options.scheduleRetry ??
    ((run, delayMs) => {
      const timer = setTimeout(run, delayMs)
      return () => {
        clearTimeout(timer)
      }
    })
  const clearRetry = (): void => {
    retryArmed = false
    dropRetry?.()
    dropRetry = undefined
  }
  const heartbeat = async (fromRetry = false): Promise<void> => {
    if (shuttingDown) return
    reopenConnection()
    if (heartbeatInFlight) return
    heartbeatInFlight = true
    try {
      await serialized(async () => {
        // A tick the chain held until the stop began does nothing: the DELETE follows it, so it
        // has no registration to refresh and no role to assert or take back for a session that is
        // going.
        if (shuttingDown) return
        await adoptHandoff()
        // A relay subscription that ended with an error of its own is taken again first, so this
        // registration asks for it.
        await resubscribeRelay()
        try {
          await register()
        } catch (error) {
          registrationFailed = true
          throw error
        }
        // A body the chain held while shutdown began writes no role: `register` returned without
        // registering, and a role write the chain still holds past the shutdown's bounded wait
        // would land after the DELETE. A shutdown that begins later, while a role step waits on
        // the listener, is read after each wait (`reassertRole`, `restoreRole`) and between the
        // steps, so no role write follows it.
        if (shuttingDown) return
        await reassertRole(registrationFailed)
        if (shuttingDown) return
        await transferRole()
        await syncRegisteredInterests()
      })
      registrationFailed = false
      outageReported = false
      // Back to the plain interval, and a pending extra call goes with it: the registration it
      // would refresh is fresh now, and a listener that is still slow is owed nothing.
      clearRetry()
    } catch (error) {
      // A tick that fails once the stop has begun is no outage: no heartbeat follows it, and the
      // DELETE does, so the line would promise a retry that never comes.
      if (shuttingDown) return
      // The extra call this failure buys, armed only from an interval tick: a retry that fails
      // is followed by the next tick, not by a second retry, so a listener that keeps refusing
      // sees one extra call per interval and no more. A handoff that unregistered the old id and
      // then failed to register the new one leaves the session unreachable under both until that
      // call, which is why it does not wait the whole interval out; the delay is drawn per
      // session, so a listener that failed many of them is not met by all of them at once.
      const retryIn = fromRetry ? undefined : armRetry()
      if (outageReported) return
      outageReported = true
      const retrying =
        retryIn === undefined
          ? "retrying at the next heartbeat"
          : `retrying once in ${Math.round(retryIn / 1000)} s, then every heartbeat`
      sessionStderr(
        `envoy-channel: registry heartbeat failed (${messageFor(error)}); ${retrying}\n`,
      )
    } finally {
      heartbeatInFlight = false
      if (heartbeatRequested) {
        heartbeatRequested = false
        void heartbeat()
      }
    }
  }
  /** Schedules the extra call a failed heartbeat buys and answers how far out it is, or nothing
   *  when one is already owed. The delay is the shared draw (`heartbeatRetryDelayMs`), the one
   *  pi-envoy's pane plugin retries on too, so the sessions a slow listener failed together come
   *  back spread rather than in one burst. */
  const armRetry = (): number | undefined => {
    if (retryArmed || shuttingDown) return undefined
    retryArmed = true
    const delayMs = heartbeatRetryDelayMs()
    dropRetry = scheduleRetry(() => {
      if (!retryArmed) return
      retryArmed = false
      dropRetry = undefined
      void heartbeat(true)
    }, delayMs)
    return delayMs
  }
  const requestHeartbeat = (): void => {
    if (heartbeatInFlight) heartbeatRequested = true
    else void heartbeat()
  }

  // The session's delivery record comes first, so a redelivery of a frame it was shown before is
  // dropped against it. The topics it followed come back with it: a session the listener reaped
  // (ten minutes after it stopped) still follows them, and its consumer still holds them. Its
  // relay comes with it too, restored and subscribed before the first registration asks for it;
  // on a connection already closed for good it is subscribed on the one that replaces it
  // (`subscribeRelay`), as the flush below finds.
  const remembered = await restoreDelivery()
  // What this session has already done with the messages Dispatch sent it, before any frame can
  // arrive: an attempt a process before this one spent must not be spent again.
  await restoreTurns()
  // The NATS subscription precedes registration so the listener never routes
  // a direct delivery to an advertised but deaf channel process.
  followedTopics.follow(directSubject)
  for (const topic of remembered) {
    userTopics.add(topic)
    followedTopics.follow(topic)
  }
  // Best-effort: a listener outage must not fail startup. It leaves
  // `interestsRead` false, so the heartbeat retries the adopt and never
  // subtracts against a set this read could not populate.
  await syncRegisteredInterests().catch((error: unknown) => {
    sessionStderr(
      `envoy-channel: could not read the registered interests (${messageFor(error)}); the next heartbeat retries\n`,
    )
  })
  // The subscriptions reach the server before the first registration routes anything to them,
  // through any redial the connection is making as the session starts.
  const closedBeforeFlush = await flushThroughRedials(connection, options.startSignal)
  if (closedBeforeFlush !== undefined) {
    if (options.reopen === undefined) throw closedStart(closedBeforeFlush)
    // Neither Claude Code nor Codex starts a channel server again, so failing the start here would
    // leave the session without Envoy for its life: the start goes on, and the connection is
    // replaced as one lost while the session runs is (`connectionClosed`). The first registration
    // below is refused naming why, which tells the session once that it receives nothing, and the
    // new connection's tells it that it receives again. A stop asked for meanwhile still ends the
    // start as a stop: a close the server makes itself dials nothing.
    const closeError = await closeErrorOf(connection)
    if (options.startSignal?.aborted === true) throw new Error(START_STOPPING)
    connectionClosed(connection, closeError ?? closedBeforeFlush.error)
  }
  await serialized(async () => {
    // Best-effort, as the interests read above is: a listener that refuses this registration
    // because it can give the session no consumer (`inboundOutage` tells the session
    // once, naming the listener's reason), or one that is down, must not take the whole channel
    // with it — the tools, the role and the `dispatch` command work without it. Every heartbeat
    // asks again, and `registrationFailed` makes the first accepted one a regain of the role.
    await register().catch((error: unknown) => {
      registrationFailed = true
      sessionStderr(
        `envoy-channel: the first registration failed (${messageFor(error)}); the next heartbeat retries\n`,
      )
    })
    // Best-effort, as the interests read above is, and for a sharper reason: registration has
    // already happened, so a throw here takes down a channel the registry is advertising and
    // leaves the Agents page a row that never beats again.
    //
    // A failure is queued as a transfer from this session's own id, so the heartbeat's
    // `transferRole` runs `restoreRole` again on every tick until it resolves. That covers every
    // failure but one: a listener answer that is not JSON or misses the schema, an unreadable
    // role file, any transient error. The one is a role file whose bytes cannot be parsed, which
    // only `readPersistedRole` can tell apart: no later read of the same bytes succeeds, so it is
    // not queued, and it costs this session its role and nothing more. A claim the listener
    // refused naming this very session is queued the same way, on the `"pending"` the restore
    // answers: the process this one resumed renewed that claim at its last heartbeat, and the
    // role comes back from the standing claim itself rather than from the reaper, which never
    // frees it while this process keeps that session alive. The listener grants it to a process
    // that keeps asking once that renewal is older than the live window
    // (`roleOwnSessionVerdict`), so the role is back one live window after that renewal, plus
    // up to the one heartbeat tick it takes this process to ask again.
    try {
      roleTransferFrom = (await restoreRole(identity.id)) === "pending" ? identity.id : undefined
    } catch (error) {
      if (error instanceof UnparseableRoleRecordError) {
        sessionStderr(`envoy-channel: ${messageFor(error)}; the session starts without a role\n`)
      } else {
        roleTransferFrom = identity.id
        // This is the first failure of the run `transferRole` reports, so it says nothing more
        // until the retry has succeeded once.
        roleTransferFailureReported = true
        sessionStderr(
          `envoy-channel: could not restore the role (${messageFor(error)}); the next heartbeat retries\n`,
        )
      }
    }
  })
  // Housekeeping of the plugin's own state directories, each best-effort for the reason the
  // interests read above is: the heartbeat timer below is not armed yet, so a sweep that threw
  // here would take the session's whole channel down over a dead pid's handoff, a cosmetic title
  // or a role the session can restore anyway. Everything else this state adds degrades the same
  // way — the reader swallows a failed read, the hook always exits 0 — and a directory this run
  // could not sweep is swept by the next session that starts. A start the stop overtook sweeps
  // nothing: the role sweep removes role records, which the write gate refuses once the stop
  // has begun, and the next session sweeps the rest.
  for (const prune of [
    () => pruneStaleSessionHandoffs(options.stateDirectory),
    () => pruneStaleSessionTitles(options.stateDirectory),
    () => pruneStaleSessionTurns(options.stateDirectory),
    () => pruneStaleSessionRoles(options.stateDirectory, identity.id),
  ]) {
    if (shuttingDown) break
    await prune().catch((error: unknown) => {
      sessionStderr(`envoy-channel: could not prune stale session state (${messageFor(error)})\n`)
    })
  }
  const heartbeatTimer = setInterval(() => {
    void heartbeat()
  }, options.heartbeatMs)
  // A `/clear` is adopted when the SessionStart hook writes the handoff file, not
  // at the next heartbeat minutes later. The hook replaces the file by rename,
  // which a directory watch reports only as its temporary file, so the file is
  // polled by path; the first tick picks up a file written before polling began.
  //
  // `watchFile` also calls the listener, with every stat field zeroed, when the file
  // is missing as polling begins and when it is removed. A missing file names no id
  // to adopt, and the request below already covers startup: a tick there would be a
  // second one for the same moment, and in an outage one more attempt than the one
  // extra call a failed tick buys.
  const handoffFileChanged = (current: Stats): void => {
    if (current.ino !== 0) requestHeartbeat()
  }
  if (handoffFile !== undefined) {
    watchFile(handoffFile, { interval: HANDOFF_POLL_MS }, handoffFileChanged)
    requestHeartbeat()
  }
  /**
   * The session's connection closed for good, and not by its shutdown: nats.js gave up on it (a
   * repeated authorization refusal under an nkey seed or no credential), or something closed it,
   * while the session ran or before its start's subscriptions reached the server. Until a new
   * connection is live the session holds no relay subject, so its registration is refused naming
   * why (`relayMissing`), and the session is told once that it receives nothing; a new connection
   * is dialed at once (`reopenConnection`). A function declaration: the start calls it before the
   * session's watch of its connection begins.
   */
  function connectionClosed(closed: ChannelConnection, closeError: unknown): void {
    if (shuttingDown || closed !== connection || lostConnections.has(closed)) return
    lostConnections.add(closed)
    connectionLost = { closeError, dialError: undefined }
    if (relay !== undefined) relay.subscription = undefined
    sessionStderr(
      `envoy-channel: the NATS connection closed for good (${lostConnectionReason(connectionLost)}); ${options.reopen === undefined ? "nothing dials a new one" : "dialing a new one"}\n`,
    )
    // Refused now rather than at the next heartbeat, since the session receives nothing from this
    // moment: the refusal is told by the outage (`inboundOutage`), once.
    serialized(register).catch(() => {
      registrationFailed = true
    })
    reopenConnection()
  }

  /**
   * Dials a new connection in place of the one lost, unless one is being dialed or set up: at the
   * loss, and at every heartbeat while the session holds none, so a dial that failed for good (an
   * authorization refusal under an nkey seed or no credential, which no redial cures) is dialed
   * again a heartbeat later. A connection lost again while its replacement was set up is dialed
   * for at once. A function declaration: the first heartbeat can run before the start returns.
   */
  function reopenConnection(): void {
    const lost = connectionLost
    const reopen = options.reopen
    if (lost === undefined || reopen === undefined || reopening || shuttingDown) return
    reopening = true
    void reopenFor(lost, reopen).finally(() => {
      reopening = false
      if (connectionLost !== undefined && connectionLost !== lost) reopenConnection()
    })
  }

  async function reopenFor(lost: LostConnection, reopen: ReopenConnection): Promise<void> {
    let reopened: ReopenedConnection
    try {
      reopened = await reopen((dialError) => {
        lost.dialError = dialError
      })
    } catch (error) {
      if (shuttingDown) return
      lost.dialError = error
      sessionStderr(
        `envoy-channel: gave up opening a new NATS connection (${natsFailureReason(error)}); dialing again at the next heartbeat\n`,
      )
      return
    }
    const live = reopened.connection
    if (shuttingDown) {
      void live.close().catch(() => undefined)
      return
    }
    connection = live
    followSession = reopened.followSession
    reopened.reportOutagesTo?.(inboundOutage)
    // A handoff that waits for its relay opens it on this connection as it registers.
    if (relay !== undefined && !handoffDeliveryPending) subscribeRelay(relay)
    watchConnection(live)
    await serialized(async () => {
      // The subscription reaches the server before the registration routes anything to it. A
      // stalled flush is bounded; the listener retries a frame that reached no subscriber.
      await withTimeout(
        live.flush(),
        options.handoffFlushTimeoutMs ?? HANDOFF_FLUSH_TIMEOUT_MS,
        "flushing NATS",
      ).catch((error: unknown) => {
        sessionStderr(
          `envoy-channel: could not confirm the relay subscription on the new NATS connection — ${natsFailureReason(error)}\n`,
        )
      })
      // Closed for good again meanwhile: that close is the one the session is told of now.
      if (shuttingDown || live !== connection || live.isClosed()) return
      connectionLost = undefined
      relay?.delivery.beginEpoch()
      await register()
    }).catch((error: unknown) => {
      registrationFailed = true
      sessionStderr(
        `envoy-channel: could not register on the new NATS connection (${messageFor(error)}); the next heartbeat retries\n`,
      )
    })
  }

  /**
   * Follows `watched`, the connection the session holds. nats.js resubscribes by itself after a
   * reconnect; what was published while it was away is in the stream, and the relay restarts at
   * its ack floor on the new epoch's registration. nats.js 2.29.3 never ends a connection's status
   * readers, even after it closes, so this reader stays parked on a closed connection; the close
   * is read from `closed()`, and a close for good is `connectionClosed`'s.
   */
  function watchConnection(watched: ChannelConnection): void {
    // A reopen during the start watches its connection before the start's own watch begins.
    if (watchedConnections.has(watched)) return
    watchedConnections.add(watched)
    void (async () => {
      try {
        for await (const status of watched.status()) {
          if (status.type !== "reconnect") continue
          renewRelayEpoch()
        }
      } catch (error) {
        sessionStderr(
          `envoy-channel: the NATS connection's status reader failed — ${natsFailureReason(error)}\n`,
        )
      }
    })()
    void watched.closed().then(
      (closeError) => connectionClosed(watched, closeError),
      (closeError: unknown) => connectionClosed(watched, closeError),
    )
  }
  watchConnection(connection)

  return {
    delivery,
    ...(turnStop === undefined ? {} : { turnStop }),
    topics: () => followedTopics.topics(),
    async follow(topics) {
      // Every topic named here is followed, and the registration carries each one but a private
      // stream subject that is not this session's (`registrationTopics`), a topic no stream
      // subject this build was compiled with captures included: the listener judges capture on
      // the deployed stream's subjects. Its warnings are handed back for the tool to show, less
      // the uncaptured-topic warning of a topic the caller did not name in this call: the base an
      // `X.>` adds, or another topic the session follows. The listener still logs each of them.
      // The call registers even when it adds no topic, so a caller that names a followed topic
      // again is shown its warning again, as pi-envoy's `envoy_subscribe` shows it. A registration
      // that fails is answered, as it is there, rather than thrown: the topics stay followed and
      // are recorded, so a restart follows them again, and the heartbeat registers them.
      if (shuttingDown) return { added: [], warnings: [] }
      const fresh: string[] = []
      for (const topic of expandSubscriptionTopics(topics)) {
        if (topic === directSubject || userTopics.has(topic)) continue
        userTopics.add(topic)
        followedTopics.follow(topic)
        fresh.push(topic)
      }
      let warnings: readonly string[] = []
      let registrationError: string | undefined
      try {
        // With no live connection there is nothing to flush, and the registration below is refused
        // naming why (`connectionClosed`), which is answered as any failed registration is.
        if (!connection.isClosed()) await connection.flush()
        const answer = await serialized(register)
        if (answer !== undefined) warnings = warningsForNamedTopics(answer, topics)
      } catch (error) {
        registrationError = messageFor(error)
      }
      if (fresh.length > 0) {
        // Recorded at once, so a restart follows the topic again; the relay takes frames stored
        // from this follow on, never the stream's older ones (`setFollowed`).
        await ledger.followedChanged()
      }
      return registrationError === undefined
        ? { added: fresh, warnings }
        : { added: fresh, warnings, registrationError }
    },
    async unfollow(topics) {
      // A stopping session drops no topic, as it follows none (R24 of dispatch://INFRA-3589): the
      // stop deletes the session's record next, so nothing is taken out of it, here or in the
      // ledger.
      if (shuttingDown) return { removed: [] }
      const requested = topics === undefined ? [...userTopics] : expandSubscriptionTopics(topics)
      const removed = requested.filter((topic) => userTopics.delete(topic))
      if (removed.length === 0) return { removed }
      // A role's topic leaves the followed set and the record but is never sent to the listener,
      // whose release of it frees this process's role claim: the role claim holds that topic, not
      // this follow, as pi-envoy's `envoy_unsubscribe` has it. A release that fails is answered
      // rather than thrown, as it is there: the topics stay unfollowed, and the heartbeat's
      // interest reconciliation takes them out of the entry.
      const unregistered = removed.filter((topic) => !topic.startsWith(ROLE_TOPIC_PREFIX))
      const unsubscribing = dropFromTopicsAndRegistry(removed, unregistered).then(
        () => undefined,
        messageFor,
      )
      // Recorded at once, with the person's unfollow of each topic the listener is sent: neither a
      // restart nor the first read of the interests follows one again whose release failed
      // (`releasedOnResume` in `@legion/envoy-client/delivery-ledger`).
      await ledger.followedChanged(unregistered)
      const registrationError = await unsubscribing
      return registrationError === undefined ? { removed } : { removed, registrationError }
    },
    onRoleRegained(hook) {
      regained = hook
    },
    capabilitiesChanged() {
      if (shuttingDown) return
      serialized(register).catch((error: unknown) => {
        // A registration that fails once the stop has begun is retried by no heartbeat.
        if (shuttingDown) return
        sessionStderr(
          `envoy-channel: could not advertise this session's delivery modes (${messageFor(error)}); the next heartbeat retries\n`,
        )
      })
    },
    observe(event) {
      routing?.router.observe(event)
    },
    messageOf(row) {
      return routing?.state.messageOf(row)
    },
    async rememberRole(role) {
      await serialized(async () => {
        // A stopping session keeps no role (the write gate): a claim the listener granted after
        // the stop began is not held here and leaves no record, as `envoy_role_set` keeps none.
        if (shuttingDown) return
        heldRole = role
        await writeRoleRecord(roleStateFile(options.stateDirectory, identity.id), role)
      })
    },
    stopping() {
      return shuttingDown
    },
    async shutdown(retainRegistration) {
      if (shutdownStarted) return
      shutdownStarted = true
      shuttingDown = true
      turnStopLifetime?.abort()
      clearInterval(heartbeatTimer)
      // The extra call a failed tick scheduled goes too: nothing may register behind the DELETE,
      // and a timer still pending would hold this process open for the whole of its delay.
      clearRetry()
      if (handoffFile !== undefined) unwatchFile(handoffFile, handoffFileChanged)
      // Return unanswered frames, except those that must first answer on Dispatch.
      closeRelay()
      // The heartbeat is stopped, `follow` refuses while shutting down, `register` does nothing
      // once it is, and a registration on the wire sends nothing again (`registerWithRelay`'s
      // `stopping`), so no registration starts from here: one the chain still holds does
      // nothing when its turn comes. A removal of topics the chain still holds is refused by the
      // client's stop gate, so it sends nothing either. The chain is still waited out, so a
      // registration already on the wire, which would write the record back if it landed after
      // the DELETE, lands before it. Both waits are bounded,
      // and on this path bounded together by `shutdownSettleMs`: a write this listener has
      // stalled on must not keep the deregistration off the wire entirely, since a record left
      // behind outlives this process by the whole gone horizon, and the process is not given the
      // two full waits before it is killed.
      const settleBy = Date.now() + shutdownSettleMs
      const deregistered = settledOrGivenUp(registryWrites, shutdownSettleMs)
        .then(async () => {
          const retain = await retainRegistration?.().catch((error: unknown) => {
            process.stderr.write(
              `envoy-channel: could not check the session handoff — ${messageFor(error)}\n`,
            )
            return false
          })
          if (!retain) await deregister(identity.id, Math.max(0, settleBy - Date.now()))
        })
        .then(
          () => undefined,
          (error: unknown) => ({ error }),
        )
      // Give accepts and replies a chance to settle in parallel with the DELETE. Keep NATS
      // open for their frame answers until the shared bound. Do not wait for host writes.
      await settledOrGivenUp(
        Promise.all(Array.from(closingRelays.values(), ({ closed }) => closed)),
        Math.max(0, settleBy - Date.now()),
      )
      await followedTopics.close()
      const failure = await deregistered
      if (failure !== undefined) {
        // The stop's own line: written with no tell gate, after the drain and close lines.
        process.stderr.write(
          `envoy-channel: session deregistration failed — ${messageFor(failure.error)}\n`,
        )
      }
      // What was written meanwhile (a resume point, a ledger record, a message taken) lands
      // before the process goes.
      await stateWriter?.idle()
      await routing?.state.idle()
      // The handoff directory stays: Claude Code restarts this server inside the
      // same `claude` process (plugin reload, changed config), and the hook does
      // not rewrite the file until the next SessionStart. Startup pruning removes
      // the directory once its Claude process is gone.
    },
  }
}

export interface ChannelToolRuntime {
  readonly identity: SessionIdentity
  readonly client: EnvoyClient
  readonly session: ChannelSession
  readonly clientInstanceID: string
}
export async function executeEnvoyTool(
  runtime: ChannelToolRuntime,
  name: string,
  input: unknown,
): Promise<unknown> {
  const { identity } = runtime
  const spec = envoyToolSpecs.find((candidate) => candidate.name === name)
  if (spec === undefined) throw new UnsupportedEnvoyToolError(name)
  switch (spec.operation) {
    case EnvoyToolOperation.send: {
      const args = parseArguments(spec, input)
      const result = await runtime.client.send({
        source: "agent",
        sourceSessionID: identity.id,
        targetSessionID: args.session_id,
        message: args.message,
        ...(args.idempotency_key === undefined ? {} : { idempotencyKey: args.idempotency_key }),
        ...toMessageMetadata(args),
      })
      if (result.keyTaken !== undefined) {
        return { message: keyTakenText(result, "envoy_send"), ...keyTakenDetails(result) }
      }
      return {
        message: sendConfirmationText(result),
        event_id: result.envelope.event_id,
        recipient: result.recipient,
        recipient_state: result.recipientState,
        confirmed: result.confirmed,
        state: result.state,
        ...(result.lastSeen === undefined ? {} : { last_seen: result.lastSeen }),
      }
    }
    case EnvoyToolOperation.publish: {
      const args = parseArguments(spec, input)
      const result = await runtime.client.publish({
        source: "agent",
        sourceSessionID: identity.id,
        topic: args.topic,
        message: args.message,
        ...toMessageMetadata(args),
      })
      // The answer the model reads, its line first: the counts of a stored topic's answer, a role
      // holder, or a kept answer, which is a success of its own, all in the words the Oh My Pi
      // plugin uses (`publishConfirmationText`). This server always names its own session as the
      // source, so the listener sends that session a message for a kept copy no session took,
      // unless it drops the copy more than an hour late, and the line says so.
      if (result.keyTaken !== undefined) {
        return { message: keyTakenText(result, "envoy_publish"), ...keyTakenDetails(result) }
      }
      return {
        message: publishConfirmationText(result, { senderNamed: true }),
        event_id: result.envelope.event_id,
        topic: result.envelope.topic,
        ...publishResultDetails(result),
      }
    }
    case EnvoyToolOperation.subscribe: {
      const args = parseArguments(spec, input)
      const { added, warnings, registrationError } = await runtime.session.follow(args.topics)
      // A registration that failed is a success that names its error, as pi-envoy's
      // `envoy_subscribe` answers it: the topics are followed and recorded, and the heartbeat
      // registers them. No interest is read, since the listener's entry may not hold them.
      if (registrationError !== undefined) return { added, registrationError }
      const interest = await runtime.client.getInterest(identity.id)
      // The listener's warnings, as pi-envoy's `envoy_subscribe` shows them: each topic it left
      // out of the row, and each topic the caller named that no stream subject captures yet.
      return warnings.length === 0 ? interest : { ...interest, warnings }
    }
    case EnvoyToolOperation.unsubscribe: {
      const args = parseArguments(spec, input)
      const { removed, registrationError } = await runtime.session.unfollow(args.topics)
      // pi-envoy's answer, except that `kept` is always sent: pi-envoy leaves an empty `kept` out.
      // `kept` names each subject another plugin opened while this session holds its role, which
      // the tool keeps followed. Nothing in this server opens a subject while it holds a role, so
      // `kept` is always empty here.
      return {
        removed,
        kept: [],
        ...(registrationError === undefined ? {} : { registrationError }),
      }
    }
    case EnvoyToolOperation.listInterests: {
      parseArguments(spec, input)
      const registry = await runtime.client.getInterest(identity.id)
      const interests = mergeInterestSources(registry.topics, runtime.session.topics())
      return {
        ...registry,
        topics: [...interests.keys()],
        interests: [...interests].map(([topic, source]) => ({ topic, source })),
      }
    }
    case EnvoyToolOperation.whoami:
      parseArguments(spec, input)
      return { session_id: identity.id, machine_id: machineID(), dir: identity.directory }
    case EnvoyToolOperation.listSessions: {
      const args = parseArguments(spec, input)
      // The stalled sessions are asked for by name: a peer that missed its heartbeats is still
      // running, and a list that leaves it out is read as the peer having died.
      const sessions = await runtime.client.listSessions({
        ...(args.dir === undefined ? {} : { directory: args.dir }),
        ...(args.title === undefined ? {} : { title: args.title }),
        include: "unresponsive",
      })
      return sessionsOnMachine(sessions, args.machine)
    }
    case EnvoyToolOperation.setRole: {
      const args = parseArguments(spec, input)
      // A stopping session claims no role (R24 of dispatch://INFRA-3589), and keeps nothing of a
      // claim that was in flight when its shutdown began: no record, so no later process takes
      // it back from one.
      refuseClaimWhileStopping(runtime.session, args.role)
      // The claim names this process, as every claim this server makes does: the listener
      // records it as the role's holder, so a second process on this session id cannot be
      // mistaken for the one holding the role.
      const sessionID = identity.id
      const result = await runtime.client.setRole({
        sessionID,
        role: args.role,
        clientInstanceID: runtime.clientInstanceID,
      })
      refuseClaimWhileStopping(runtime.session, args.role)
      if (!result.claimed) throw new Error(`role ${args.role} is held by ${result.holder}`)
      // The listener's warnings about the claim go to the log and, beside the interest row, to the
      // agent, which must know of a handover of the replaced session the claim did not make.
      logRoleClaimWarnings(warnOnStderr, args.role, sessionID, result.warnings)
      await runtime.session.rememberRole(args.role)
      return result.warnings.length === 0
        ? result.interest
        : { ...result.interest, warnings: result.warnings }
    }
    case EnvoyToolOperation.getRole: {
      const args = parseArguments(spec, input)
      const role = await runtime.client.getRole(args.role)
      // A listener that names only one of the two states still shows the model one answer: what
      // state the holder is in, and when it was last seen.
      return { ...role, holder_state: holderStateOf(role) }
    }
    case EnvoyToolOperation.inbox:
      parseArguments(spec, input)
      return runtime.session.delivery.inbox()
    case EnvoyToolOperation.slackPost: {
      const args = parseArguments(spec, input)
      const posted = await postSlackReply({
        channel: args.channel,
        threadTs: args.thread_ts,
        text: args.text,
      })
      return { channel: posted.channel, thread_ts: posted.threadTs, ts: posted.ts }
    }
  }
}

/** Refuses a role claim once `session`'s shutdown has begun, with the error the Oh My Pi plugin's
 *  `envoy_role_set` throws for the same refusal. */
function refuseClaimWhileStopping(session: ChannelSession, role: string): void {
  if (session.stopping()) throw new RoleClaimStoppingError(role)
}

function pluginStateDirectory(): string {
  const pluginData = configuredValue(process.env["CLAUDE_PLUGIN_DATA"])
  if (pluginData === undefined) {
    throw new Error(
      "CLAUDE_PLUGIN_DATA is required to preserve an Envoy role across channel server restarts",
    )
  }
  return pluginData
}

/** Start the stdio MCP server Claude Code invokes for this plugin, on the session's envoy.json. With
 * Envoy off it serves no tool (`serveEnvoyOff`, `./envoy-off`). With Envoy on and inbound messages
 * off (`inbound.off`: no NATS server, or its seed refused), it serves the tools, which call the
 * listener, on an inbound-off session (`inboundOffChannelSession`, `./envoy-off`); the start notice
 * has said why on stderr.
 *
 * In a Legion pane (a boot token on its environment, `legionPane`) it also serves the `legion` tool
 * and boots the pane's claim (`./legion-claim`); a Legion pane whose Envoy is off, or takes no
 * inbound messages, is stopped, since its task could never reach it. When `legion claude-bridge`
 * names its inbox (`LEGION_CLAUDE_INBOX`), deliveries go there as user turns instead of channel
 * notifications (`./legion-inbox`). */
export async function runEnvoyChannelServer(): Promise<void> {
  const directory = projectDirectory()
  const pane = await legionPane(process.env)
  // Whether this server's stop has begun (`stop`, R24 of dispatch://INFRA-3589). The client's stop
  // gate reads it at every call, and the server's own stderr lines and Legion log lines go
  // through a tell gate over it (`serverStderr`, `logLegionLine`). The session reads its own from
  // the same moment (`startSignal`).
  let stopping = false
  const serverStderr = gatedStderr(() => stopping)
  const logLegionLine = (line: string): void => {
    if (!stopping) logLegion(line)
  }
  const paneServer = { stopping: () => stopping, log: logLegionLine }
  // The session's envoy.json, by Claude Code's rule (`$CLAUDE_CONFIG_DIR/envoy.json` when that is
  // set), worked out once as the server starts; Dispatch's URL and token are re-read from it on each
  // use, so a file that moved its server takes effect without a restart.
  const configFile = sessionConfigFile("claude", process.env)
  // The session this server drives, read at every broker trade: Claude Code mints a new id on
  // /clear and `identity` is set to it, so a token this session presents names this session.
  const currentSessionId = (): string => identity.id
  const { dispatch, envoy, notice } = await sessionSettings(configFile, process.env, {
    cwd: directory,
    session: currentSessionId,
  })
  // Claude Code logs the server's stderr: why a section is off, once.
  if (notice !== null) serverStderr(`envoy-channel: ${notice}\n`)
  const overrideSessionId = process.env["ENVOY_SESSION_ID"]
  // The title every registration sends, and the one the `dispatch` command stamps on this
  // session's Dispatch writes. Registration stamps it; with Envoy or its inbound messages off,
  // nothing registers, so those paths stamp it once themselves.
  // `CLAUDE_PLUGIN_DATA` is read here, rather than through `pluginStateDirectory` below, because
  // that throws when it is unset and runs only after the Envoy-off return: a session with Envoy
  // off and no plugin data must still serve.
  const pluginData = configuredValue(process.env["CLAUDE_PLUGIN_DATA"])
  const title = await sessionTitle(
    {
      ENVOY_SESSION_TITLE: process.env["ENVOY_SESSION_TITLE"],
      TMUX: process.env["TMUX"],
      TMUX_PANE: process.env["TMUX_PANE"],
    },
    directory,
    {
      chosen: (sessionId) =>
        pluginData === undefined
          ? undefined
          : readChosenTitleSync(sessionTitleFile(pluginData, sessionId)),
    },
  )
  const stampTitle = (sessionId: string, value: string): void => {
    writeSessionTitle(dispatchSessionDirectory(process.env, sessionId), value)
  }

  // Only the `dispatch` command reads the stamp, so nothing is written while the session starts with
  // Dispatch off. Nothing is written under the QA override ENVOY_SESSION_ID either, although that
  // command acts as the override's id when it is set (`runDispatchCli` in envoy-client): a QA
  // session's Dispatch writes carry no session title unless its shell sets DISPATCH_SESSION_TITLE.
  const stamping = dispatch.enabled && configuredValue(overrideSessionId) === undefined
  const stampOnce = (resolveId: () => string): void => {
    if (!stamping) return
    try {
      const sessionId = resolveId()
      const own = title(sessionId)
      if (own !== "") stampTitle(sessionId, own)
    } catch (error) {
      serverStderr(
        `envoy-channel: could not write the session title for the dispatch command — ${messageFor(error)}; the dispatch command's writes carry no session title\n`,
      )
    }
  }
  if (!envoy.enabled) {
    // The `dispatch` command still runs with Envoy off, so it still gets the session's title.
    stampOnce(() =>
      claudeSessionId({
        ENVOY_SESSION_ID: overrideSessionId,
        CLAUDE_CODE_SESSION_ID: process.env["CLAUDE_CODE_SESSION_ID"],
      }),
    )
    const refusal = `Envoy is off for this session: ${envoy.error ?? envoy.notice}`
    if (pane !== undefined) {
      stopPane(`a Legion pane needs Envoy for its task; ${refusal}`, paneServer)
    }
    await serveEnvoyOff(MCP_SERVER_INFO, refusal)
    return
  }
  const identity = new SessionIdentity(
    claudeSessionId({
      ENVOY_SESSION_ID: overrideSessionId,
      CLAUDE_CODE_SESSION_ID: process.env["CLAUDE_CODE_SESSION_ID"],
    }),
    directory,
  )
  const stateDirectory = pluginStateDirectory()
  // In a Legion pane a person's message goes to the bridge's inbox, which makes it a user turn;
  // in a terminal session everything this server writes goes through the mod.
  const inboxSocket = configuredValue(process.env[INBOX_VARIABLE])
  const stopSocket = process.env[INBOX_STOP_VARIABLE]
  // The plugin's own bundle, which Claude Code runs from its plugin cache when installed.
  const bundlePath = process.argv[1] ?? ""
  // One delivery connection carries Envoy deliveries, reminders and notices; Stop and its turn
  // watch use separate connections so a delivery waiting behind a turn cannot hold them up.
  const inbox = inboxSocket === undefined ? undefined : createInboxNotifier(inboxSocket)

  const server = new Server(MCP_SERVER_INFO, {
    capabilities: { tools: {} },
    instructions: CHANNEL_INSTRUCTIONS,
  })
  const client = createEnvoyClient({
    baseUrl: envoy.url,
    fetch: globalThis.fetch,
    credential: envoy.credential,
    // The stop gate: once `stop` has begun, no call of the session's registration or role
    // state is sent, the DELETE of the stop apart.
    stopping: () => stopping,
  })
  // INFRA-404: this process, as the listener knows it. Minted once here and sent on every
  // registration and every deregistration, so the listener can tell the entry this process made
  // from one another process made under the same session id: a soft role claim against a live
  // predecessor goes only to the instance that registered it, and a deregistration removes only
  // this instance's entry. One per process, not per session id: this server drives one session
  // at a time, and a restart is a new instance with a new id.
  const clientInstanceID = newClientInstanceID()
  let runtime: ChannelToolRuntime | undefined
  // What the start waits on, for a tool call it answers before the session is up: a start under
  // NATS_AUTH=broker waits for the session's token for as long as the server lives.
  let starting = "it reads its settings"
  let claim: LegionClaim | undefined
  const daemon = pane === undefined ? undefined : paneDaemonClient(pane.daemonUrl)
  // INFRA-220: the phase reminder's Claude Code host (`./legion-phase-hook`), which Claude Code's
  // own hooks drive through the `legion_phase_hook` tool. It is started here, beside the claim it
  // gates on, and restores this session's record as it starts, before any hook can be answered.
  const phaseLog = paneReminderLog(logLegionLine)
  // The claim's boot, for the endpoint's resume reminder and its recreated-workspace notice: both
  // need the claim, and the claim starts further down, once the channel session exists.
  const claimBooted = Promise.withResolvers<void>()
  // The other way round: the hook endpoint is built here, before the claim, and the boot's
  // first-turn signal fills this slot. The endpoint calls it at every `UserPromptSubmit`, this
  // process's only sight of a turn starting; the call reports that turn and claims nothing, and
  // the boot's own claim step, which runs after `claims/ready`, is what takes the Envoy name —
  // inside a running turn rather than ahead of the daemon's task (INFRA-1573).
  //
  // A slot, rather than a promise that remembers every prompt this process ever saw, because on
  // this host the first prompt is always the bridge's seeding `/rename`
  // (`packages/daemon/internal/claudebridge`), which runs before the claim exists — it is what
  // writes the transcript the boot waits for, so no registration can precede it. A signal kept
  // from before the boot filled this slot would take the name the moment `claims/ready` answers,
  // ahead of the daemon's task, which is the ordering this defers.
  //
  // The boot fills the slot as soon as `claims/register` has answered, before the ready that
  // follows, so a prompt that arrives while that ready is still being retried — the daemon took
  // the first one and its answer was lost, and its task reaches Claude Code meanwhile — is this
  // session's first turn and the name is taken as soon as ready answers, rather than at the
  // bound. A pane given no task at all is the bound's to cover, and a later prompt costs
  // nothing — the step itself claims once however often it runs.
  let reportFirstTurn: (() => void) | undefined
  const phaseHook =
    pane === undefined || daemon === undefined
      ? undefined
      : createPhaseHookEndpoint({
          stateFile: phaseStallFile(pane.configDir, identity.id),
          claim: () => claim?.capability(),
          booted: claimBooted.promise,
          firstTurnStarted: () => reportFirstTurn?.(),
          readOwed: (input, signal) => daemon.owed(input, { signal }),
          reportActivity: (input, signal) => daemon.activity(input, { signal }),
          inbox:
            inbox === undefined
              ? undefined
              : async (text) => {
                  await inbox.notification({ content: text })
                },
          publish: client.publish,
          env: process.env,
          log: phaseLog,
        })
  const toolDefinitions = [
    ...channelToolDefinitions(),
    ...(daemon === undefined ? [] : [legionToolDefinition(), phaseHookToolDefinition()]),
  ]
  server.setRequestHandler(ListToolsRequestSchema, async () => ({ tools: toolDefinitions }))
  server.setRequestHandler(CallToolRequestSchema, async (request, extra) => {
    if (phaseHook !== undefined && request.params.name === PHASE_HOOK_TOOL_NAME) {
      return mcpResult(await phaseHook.handle(request.params.arguments))
    }
    if (daemon !== undefined && request.params.name === LEGION_TOOL_NAME) {
      const legionRuntime: LegionToolRuntime = {
        daemon,
        claim: () => claim?.capability(),
        // The pane's own environment and PATH's jj, and the Dispatch this session's envoy.json
        // names, which the pane's `dispatch handoff-write` wrote the record to.
        handoffReport: paneHandoffReport(
          configFile,
          process.env,
          directory,
          identity.id,
          CLAUDE_ENVOY_USER_AGENT,
        ),
        branchHead: () => findPushedBranchHead({ env: process.env }),
      }
      // The request's signal aborts on the client's notifications/cancelled, which ends a wait
      // for a restarting daemon.
      // A `ready_for_update` that answered blocks no `Stop` of its turn (`answerLegionTool`), as
      // the Oh My Pi host's `onUpdateAnswered` does (`createLegionTool` in
      // `packages/pi-legion/src/tools.ts`).
      const answer = await answerLegionTool(
        legionRuntime,
        request.params.arguments ?? {},
        { updateAnswered: () => phaseHook?.updateAnswered() },
        extra.signal,
      )
      return mcpResult(answer)
    }
    if (runtime === undefined)
      throw new Error(`Envoy channel server is still starting: ${starting}`)
    try {
      return mcpResult(
        await executeEnvoyTool(runtime, request.params.name, request.params.arguments),
      )
    } catch (error) {
      // A tool that ran and failed answers a tool result with `isError`, which the model reads as
      // the tool's answer: the listener's own sentence, a refusal for this session's sending rate
      // among them. A tool this server does not have stays the JSON-RPC error it always was, since
      // MCP lists an unknown tool among the protocol's errors, not a tool's.
      if (error instanceof UnsupportedEnvoyToolError) throw error
      return { content: [{ type: "text", text: messageFor(error) }], isError: true }
    }
  })
  // INFRA-1026: the link to this session's Claude Code mod, bound below once the MCP transport is
  // up. It is this process's own socket, closed with the server. `linked` resolves with it for
  // the live view, which also needs the NATS connection this function opens further down.
  let modLink: ModLink | undefined
  const linked = Promise.withResolvers<ModLink>()
  // The Agents page's live view of this session, once both the link and the connection are up.
  let agentStream: AgentStreamRunner | undefined
  // The session itself, as this server drives it (`./mod-session`). The link binds after this
  // server starts and can fail to bind at all, so every call goes through the holder above: a
  // session with no mod answers none of them, which is what "no mod" means here.
  const paneInput =
    inboxSocket === undefined
      ? tmuxPaneInput({ TMUX: process.env["TMUX"], TMUX_PANE: process.env["TMUX_PANE"] })
      : undefined
  const claude: ModSession = modSession({
    ...(paneInput === undefined ? {} : { pane: paneInput }),
    link: {
      request: (call, args, requestOptions) => {
        const link = modLink
        if (link === undefined) {
          return Promise.reject(new Error("this session has no link to Claude Code"))
        }
        return link.request(call, args, requestOptions)
      },
      connected: () => modLink?.connected() === true,
    },
    warn: (text) => serverStderr(`envoy-channel: ${text}\n`),
  })
  // Every line this server writes into the session: the bridge's inbox in a Legion pane, and the
  // mod's own write in a terminal session, which is a row of the turn running and the prompt of
  // a new turn while the session is idle (`ModSession.show`), since an appended row an idle
  // session never reads would wait for the person to type.
  const notifier: ChannelNotifier = inbox ?? {
    notification: async ({ content, blocks, eventId }) => {
      await claude.show({
        content: blocks ?? [{ type: "text", text: content }],
        text: content,
        // The Envoy event this line is, where it is one: what the mod's write is idempotent by,
        // so the copy Envoy sends after an unanswered frame is written once (`./mod-session`).
        ...(eventId === undefined ? {} : { eventId }),
      })
    },
  }
  const capabilities = (): readonly DeliveryCapability[] =>
    sessionCapabilities({ pane: inboxSocket !== undefined, mod: modLink?.connected() === true })
  const booting = new AbortController()

  const stopped = Promise.withResolvers<void>()
  let session: ChannelSession | undefined
  // Stops the keeper of the connection's broker token, where it presents one. Declared before
  // `stop`, which may run on a signal before the connection is dialled.
  let stopNatsKeeper = (): void => {}
  const stop = (): void => {
    if (stopping) return
    stopping = true
    booting.abort()
    // The token keeper stops before the session drains its connection: a renewal it ran on a
    // draining connection would be refused and warned about as a failure, at an ordinary stop.
    stopNatsKeeper()
    // A reminder waiting on a 15-minute WAITING wait holds no shutting-down server open.
    phaseHook?.stop()
    void modLink?.close().catch(() => undefined)
    agentStream?.stop()
    if (session === undefined) {
      stopped.resolve()
      return
    }
    void session.shutdown().finally(stopped.resolve)
  }
  process.stdin.once("end", stop)
  process.once("SIGTERM", stop)
  process.once("SIGINT", stop)
  // The server shares `claude`'s process group, so a closing terminal or
  // `tmux kill-session` hangs us up directly; deregister instead of dying.
  process.once("SIGHUP", stop)
  await server.connect(new StdioServerTransport())
  // The mod (`../hooks/mod.ts`) probes this socket from its own `session.start` and gives up
  // after about half a minute, so it is bound as early as the transport allows. Started, not
  // awaited: the transport is already reading stdin, and an await here would let the client's
  // first tool call arrive before the session below exists. A session whose link cannot bind
  // runs exactly as it does today, the mod finding nothing and staying silent.
  // Kept, so a start that fails still waits for the bind and closes what it bound (the `finally`
  // below): a link bound after the failure would otherwise hold its socket for a dead session.
  const linking = startModLink({
    // The id Claude Code gave this process, which is what the mod reads as `$.session.id()`;
    // the ENVOY_SESSION_ID override names an Envoy identity, never a Claude Code session.
    sessionId: claudeSessionId({ CLAUDE_CODE_SESSION_ID: process.env["CLAUDE_CODE_SESSION_ID"] }),
    env: process.env,
    warn: (text) => serverStderr(`envoy-channel: ${text}\n`),
  }).then(
    (link) => {
      modLink = link
      if (stopping) void link.close().catch(() => undefined)
      else linked.resolve(link)
    },
    (error: unknown) => {
      serverStderr(
        `envoy-channel: no link to this session's Claude Code mod — ${messageFor(error)}; the session runs on without one\n`,
      )
    },
  )

  /**
   * The router of a person's messages, built again for each session id the session binds
   * (`ChannelSessionOptions.router`). Everything it needs that does not move with the id - the
   * Claude Code session, Dispatch, where a pane's message goes - is this process's; the answer
   * it posts to a delivery is the session's (`reply`), under the session's User-Agent.
   */
  const router = (state: UserTurnState, reply: UserTurnRouterOptions["reply"]): UserTurnRouter => {
    const options: UserTurnRouterOptions = {
      dispatch: (ms) => userTurnDispatchClient(identity, configFile, ms),
      effortPicked: (effort) => agentStream?.pickedEffort(effort),
      refreshSettings: () => agentStream?.refresh(),
      reply,
      session: claude,
      sessionId: () => identity.id,
      state,
      warn: (text) => serverStderr(`envoy-channel: ${text}\n`),
      // A pane's person message is a line of the bridge's inbox, which makes it a user turn.
      ...(inbox === undefined ? {} : { inbox: inbox.notification }),
    }
    return createUserTurnRouter(options)
  }

  let connection: ChannelConnection | undefined
  try {
    const { inbound } = envoy
    if ("off" in inbound) {
      if (pane !== undefined) {
        stopPane(
          `a Legion pane's task reaches it over NATS, and inbound messages are off: ${inbound.off}`,
          paneServer,
        )
      }
      // No registration happens here, so the title is stamped directly.
      stampOnce(() => identity.id)
      session = inboundOffChannelSession({
        identity,
        stateDirectory,
        why: inbound.off,
        stopping: () => stopping,
      })
    } else {
      starting =
        "relaySetting" in inbound
          ? "it opens the listener's relay socket for this session, and its stderr says why an open failed"
          : inbound.natsCredential.kind === "broker"
            ? "it waits for this session's broker token, and its stderr says what each trade came to"
            : "it connects to NATS"
      const natsName = channelConnectionName(
        `claude-envoy-channel-${identity.id}`,
        bundlePath,
        packageName,
      )
      const dialled = await dialChannelInbound(
        inbound,
        envoy.url,
        currentSessionId,
        natsName,
        (text, dialError) => {
          // A redial's warning names what the start waits on; the token keeper warns through the
          // same channel once the connection is up, and names nothing the start waits on.
          if (dialError !== undefined) starting = text
          serverStderr(`envoy-channel: ${text}\n`)
        },
        connect,
        booting.signal,
        // The relay socket opens no socket again once the server's stop has begun, the start's
        // wait included: the session reads the same stop from `startSignal`.
        () => stopping,
      ).catch((error: unknown) => {
        // A stop asked for while the token or the dial was awaited, as in the start below.
        if (stopping) return undefined
        throw error
      })
      if (dialled === undefined) return
      connection = dialled.connection
      stopNatsKeeper = dialled.stop
      starting = "it registers this session with Envoy"
      // Which id the connection is admitted as, where its broker token admits one session at a
      // time: the dial's, then each `/clear`'s once its move lands. The live view takes a new id's
      // control subject only then (`AgentStreamOptions.admitted`).
      const admission =
        dialled.followSession === undefined ? undefined : sessionAdmission(identity.id)
      const admitting = admittingMoves(admission, identity)
      const followSession = admitting(dialled.followSession)
      const reopen = channelReopener({
        inbound,
        listenerUrl: envoy.url,
        session: currentSessionId,
        name: natsName,
        signal: booting.signal,
        stopping: () => stopping,
        warn: (text) => serverStderr(`envoy-channel: ${text}\n`),
        swapKeeper: (stop) => {
          stopNatsKeeper()
          stopNatsKeeper = stop
        },
        admitting,
        useConnection: (next) => {
          connection = next
          agentStream?.useConnection(next)
        },
      })
      const started = await startChannelSession({
        identity,
        connection,
        notifier,
        claudeStop: {
          inboxSocket,
          stopSocket,
          ...(paneInput === undefined ? {} : { tmux: { pane: paneInput, mod: claude } }),
          ...(phaseHook === undefined ? {} : { bridgeSettled: phaseHook.bridgeStopSettled }),
        },
        capabilities,
        router,
        client,
        heartbeatMs: envoy.heartbeatMs,
        configFile,
        stateDirectory,
        clientInstanceID,
        title,
        pluginVersion: installedPluginVersion(bundlePath) ?? "source",
        pluginName: packageName,
        ...(stamping ? { stampTitle } : {}),
        // The QA override names a fixed identity; only a Claude-minted id follows `/clear`.
        ...(configuredValue(overrideSessionId) === undefined ? { handoffPid: process.ppid } : {}),
        ...(followSession === undefined ? {} : { followSession }),
        ...(dialled.reportOutagesTo === undefined
          ? {}
          : { reportOutagesTo: dialled.reportOutagesTo }),
        // The live view follows a `/clear` the mod reported before it began listening.
        adopted: (previous, next) => agentStream?.sessionAdopted(previous, next),
        reopen,
        startSignal: booting.signal,
      }).catch((error: unknown) => {
        // A stop asked for while the session was still starting (its connection waiting on the
        // hub) ends the start, and is no failure: the process ends as an asked-for stop does.
        if (stopping) return undefined
        throw error
      })
      if (started === undefined) return
      session = started
      // INFRA-1026: the Agents page's live view, once this session's mod has a link to bind to.
      // It needs the bus as well as the link, so it starts here rather than beside the bind; a
      // session whose link never binds never starts one, and runs as it did before. The bus is
      // the connection held as the link binds: a reopen may have replaced the start's.
      const live = session
      void linked.promise.then((link) => {
        if (stopping || connection === undefined) return
        const followsSessionId = configuredValue(overrideSessionId) === undefined
        const nativeSessionId = followsSessionId
          ? identity.id
          : (link.sessionId() ?? configuredValue(process.env["CLAUDE_CODE_SESSION_ID"]))
        agentStream = startAgentStream({
          connection,
          liveView: dialled.liveView,
          // Through the server's tell gate: a read the link's close at the stop ends says nothing.
          warn: (text) => serverStderr(`envoy-channel: ${text}\n`),
          // Only a Claude-minted id follows `/clear`; the override names a fixed identity.
          followsSessionId,
          ...(admission === undefined ? {} : { admitted: (id: string) => admission.admitted(id) }),
          // A pane is the session whose person messages go to the bridge's inbox, which is the
          // same signal the router reads (`inPane`): a pane holds a daemon claim only where a
          // daemon started it, and the row the bridge seeds is there either way.
          isPane: inbox !== undefined,
          link,
          sessionId: identity.id,
          ...(nativeSessionId === undefined
            ? {}
            : {
                transcript: {
                  configDir:
                    configuredValue(process.env["CLAUDE_CONFIG_DIR"]) ?? join(homedir(), ".claude"),
                  sessionId: nativeSessionId,
                },
              }),
          ...(live.turnStop === undefined ? {} : { turnStop: live.turnStop }),
          // The link's events have one consumer, and two things behind it need them: the
          // session's own turn tracking, which must not ride on a router this id may have none
          // of (`restoreTurns`), and the router itself, in that order.
          observe: (event) => {
            claude.observe(event)
            live.observe(event)
          },
          // The rows this session claims as its own, each asked by the row's own id and each
          // drawn by what it is (`./agent-stream-claude`). The `observe` above runs
          // first, so the session has already claimed a row when this stream records it.
          //
          //   - the echo row a command this session ran for a person claimed: the view draws
          //     nothing of it, since Claude Code echoes the command it ran rather than the one
          //     they sent (`claude.runsCommandRow`);
          //   - the row of a prompt at the messages a turn never read, which quotes rows the
          //     view has already drawn (`claude.runsUnreadPrompt`);
          //   - a row this session appended, which is the one `isMeta` row the view draws: a
          //     card handed to a running turn is such a row and nothing else
          //     (`claude.appendedRow`).
          appendedRow: (row) => claude.appendedRow(row),
          runsCommandRow: (row) => claude.runsCommandRow(row),
          runsUnreadPrompt: (row) => claude.runsUnreadPrompt(row),
          tagFor: (row) => live.messageOf(row),
        })
        // The session takes messages once the mod is there, and says so: a terminal session
        // advertises nothing until then, and a pane gains the side turn a BTW is. A hello is
        // not enough to hear it by: the mod sends one per Claude Code process, so a server
        // Claude Code starts again inside that process gets none, and a hello that landed
        // before this listener existed is gone. So the link's own word that a mod is talking to
        // it says so too - now, if one already is (INFRA-1026 review).
        link.onSessionId(() => live.capabilitiesChanged())
        link.onConnected(() => {
          live.capabilitiesChanged()
          if (paneInput !== undefined) claude.refreshStopState()
        })
        if (link.connected()) {
          live.capabilitiesChanged()
          if (paneInput !== undefined) claude.refreshStopState()
        }
      })
    }
    runtime = { identity, client, session, clientInstanceID }
    if (pane !== undefined && daemon !== undefined && !stopping) {
      claim = startLegionClaim({
        pane,
        sessionID: identity.id,
        daemon,
        client,
        clientInstanceID,
        session,
        signal: booting.signal,
        log: logLegionLine,
        stop: endPane,
        // The signal goes in the slot the phase hook's `UserPromptSubmit` calls. The boot fills
        // it when `claims/register` has answered, which is after the bridge's seed: that prompt
        // found the slot empty and reported nothing.
        onFirstTurn: (started) => {
          reportFirstTurn = started
        },
      })
      // What `claimSession.bootstrap` returning is to the Oh My Pi host: the point the phase
      // endpoint may read the claim, arm its resume reminder and tell the worker its workspace
      // was recreated.
      void claim.booted.then(claimBooted.resolve)
    }
    if (stopping) await session.shutdown()
    await stopped.promise
  } finally {
    // A start that failed ends here as an asked-for stop does: every part it started stops, a
    // session it registered deregisters, and a mod link still binding is closed once bound
    // (`stopping` makes the bind close it), so no socket outlives the session. A stop already
    // under way makes `stop` a no-op.
    stop()
    await stopped.promise
    await linking
    await modLink?.close().catch(() => undefined)
    if (session === undefined && connection !== undefined) {
      await closeUnstartedConnection(connection)
    }
    // Release stdin so the process can exit once the session is deregistered,
    // even when the parent has not closed its end yet.
    await server.close().catch(() => undefined)
  }
}
