import { randomUUID } from "node:crypto";
import { jsonLineRecord } from "@legion/envoy-client/json-line-record";
import { type EnvoyPluginInterface, LOCAL_ENVOY_NOTICE } from "@legion/pi-shared/interface";
import type {
  AutoCompactionEndEvent,
  AutoRetryEndEvent,
  PiApi,
  SessionContext,
} from "@legion/pi-shared/pi-types";

/**
 * How an Envoy card is delivered, and the wake for a card the host folds into the context with no
 * turn.
 *
 * Every card goes as an aside with `triggerTurn`, busy host or idle, outside the startup phase
 * (below). The host takes every queued aside at its next step boundary (`IrcBridge.drainPending`),
 * and an idle host starts a turn for a `triggerTurn` aside, in plan mode and after an earlier
 * interrupt too, unless the person interrupts after the send (Oh My Pi v18.12.2-sami.20261027 and
 * later, `agent-session.ts` `#dispatchCustomMessage`'s `turnRequested`); one that turned busy in
 * the meantime queues it behind that run as an aside (v18.13.2-sami.20261027 and later). A steer
 * would join the host's one steering queue, the one a person's typed message waits in, which the
 * agent loop releases one message per step boundary: cards that arrive faster than the session
 * takes steps then wait without end, and every card ahead of a person's message holds it back a
 * step. A steer handed to a host seen idle is no exception: the host reads `isIdle` here, at the
 * hand-off, and checks `isStreaming` only after its own awaits, so of several cards handed
 * together to an idle host the first starts the run and the rest join the steering queue.
 *
 * The host folds an aside left over when a run settles (one taken after the run's last step,
 * during its post-run maintenance or auto-compaction) into the context with no turn when the
 * person interrupted since the aside was sent, emitting the record's `message_end` and persisting
 * it (`agent-session.ts` `#resumeStrandedIrcAsides`), and a card folded that way would sit unread.
 * So a card's `message_end` arms one check on the host's managed timer, and the check sends one
 * wake when the host is idle, no run started since the card's, no interrupt is in effect, and no
 * assistant message follows the card in the branch. The branch's order decides rather than the
 * events', because the host dispatches the extension `agent_end` without awaiting it
 * (`agent-session.ts` 8781-8783). A fold's `message_end` can reach this module before or after it.
 * A card a run read has the model's reply after it, and one not yet in the
 * branch has nothing after it, since the host persists every `message_end` in one first-in,
 * first-out chain (`#queueMessageEndPersistence`).
 *
 * The wake goes as `nextTurn` with `triggerTurn`: on an idle host that starts a turn with no latch
 * or plan-mode check, and on a host that turned busy since the check it waits in the hidden
 * next-turn queue, never in the steering queue ahead of a person's Send. It carries
 * `LOCAL_ENVOY_NOTICE`, so it is no card itself and Legion's phase-stall check does not count it
 * as a second inbound event.
 *
 * An interrupt keeps the cards it finds folded until the person's next turn. Extensions see one
 * only as the interrupted run's last assistant message (aborted, `USER_INTERRUPT_LABEL`), an
 * aborted post-run auto-compaction, or a retry cancelled in its backoff; each holds the wake back
 * until the next run starts. Any other abort sets no latch, and the host wakes for the asides it
 * strands itself, so it holds nothing back here.
 *
 * An interrupt while the host sets up a prompt leaves no sign at all. From the prompt's start
 * (`agent-session.ts` `#promptWithMessage`, 13888 at the pinned tag) to its
 * run's `agent_start` the host runs the usage preflight and the `before_agent_start` handlers,
 * pi-envoy's own read of the open asks (up to `OPEN_ASKS_TIMEOUT_MS`) among them. An abort there
 * cancels the setup with no loop running, so no aborted assistant message comes, and abort's
 * `finally` drains the queued cards after setting the interrupt state (17676-17696, 17795-17802).
 * A card sent while the host is busy but this module tracks no run is not a candidate for a fold
 * wake. If the prompt or a continuation starts a run, its loop can read the queued aside at
 * a work or stop boundary after a model response (`agent-loop.ts` 2657-2663, 2686-2693).
 * The host can also drop a run with no
 * `agent_end` for extensions: a switch to a new or resumed session (`agent-session.ts` `newSession`,
 * 17831-17833; `switchSession`, 19907-19908) and a manual or extension compaction
 * (`session-maintenance.ts` 1586-1587) disconnect from the agent before they abort it. So a run also
 * ends for this module once the host is seen idle: by a card or a check, or at a
 * `session_switch`, `session_compact` or typed input that finds the host idle.
 * The `input` event comes before the prompt in these three cases: an RPC prompt, a terminal Enter
 * and `sendUserInput` (`rpc-mode.ts` 2093-2094, `input-controller.ts` 1089,
 * `send-user-input-handler.ts` 139, at the pinned tag). The abort before a switch or a manual
 * compaction waits for the agent and resets the host's in-flight count (`agent-session.ts`
 * 17738-17764), so the host can be idle at its event. Automatic compaction can run between a
 * run's steps (`session-maintenance.ts` 3162-3176, called from `agent-session.ts` 3953), in a
 * prompt's setup (13888, 14155-14157), or in post-run maintenance (6451-6458, 7814-7819,
 * 14250-14255). At these boundaries, compaction is part of the existing prompt.
 *
 * On the normal end path the host completes post-run maintenance and runs the `session_stop`
 * pass before it publishes the extension `agent_end` (`agent-session.ts` 7416-7451, 7812-7865,
 * 8825-8826, 8759-8783). A card handed over while this module still tracks the run as active can
 * get a fold wake. The first end for an async wait comes before its deferred stop pass
 * (8810-8826, 8889-8914). If a taken stop continuation starts no run, the host can publish a
 * terminal end from a post-prompt task without a second pass (8868-8885). Each `agent_end` ends
 * the run this module tracks (`#runActive`) and arms another check if startup cards remain. If
 * that check finds the host busy, it keeps only startup cards for a later check.
 *
 * An interrupt during an await in maintenance can fold a card without an aborted reply. The
 * auto-compaction and retry notifications can still signal the interrupt. An interrupt can go
 * unseen during the `session_stop` hooks, the todo reminder, or the earlier goal and empty-stop
 * passes (`agent-session.ts` 8943-8954, 7858-7859, 7435, 7632 at the pinned tag). The host latches
 * the interrupt while the prompt is still busy. It folds a card that the run's last step missed
 * if the interrupt came after the send (`agent-session.ts` 17676-17685, 2628-2630, 2686-2707 at
 * the pinned tag). If this module did not see the interrupt, that card remains eligible for a
 * wake when the check finds the host idle.
 * A setup card the host folds with no turn and no interrupt, in plan mode, gets no wake.
 *
 * The startup phase. Oh My Pi starts the sends an extension makes from `session_start` and
 * startup discovery only once that discovery is done (`runtime-init.ts` `initializeExtensions`
 * runs both inside `runner.sends.withHeld`, 559-567 at the pinned tag), then, unless its caller
 * passes `drainSends: false`, awaits every send it tracks, those started while it waits included
 * (`runner.sends.drain()`, 572 at the pinned tag; `send-queue.ts` `drain`), before it returns. An
 * idle card sent with `triggerTurn` is a send that lasts as long as the run it starts. On 18.12.2,
 * the pin this phase was written against (#2278), RPC mode drained and read no input until
 * `initializeExtensions` had returned, so a card that reached pi-envoy in that window, as it opens
 * its agent subject in `session_start`, ran a whole turn inside the drain, and the host answered
 * no RPC command (`get_state`, `prompt`) until it ended. 18.16.0 passed `drainSends: false`, and
 * held every RPC frame but an extension dialog's answer and `set_ask_dialog` until its startup
 * was over. The pinned build (18.18.6-sami.20261206-172929, `rpc-mode.ts` `runRpcMode`) passes
 * `drainSends: false` too and reads input while its startup runs: it answers `get_state` and every
 * other command that starts no turn at once, and holds one that starts a turn or changes the
 * session (`waitsForStartup`, `STARTUP_HELD_TYPES`: `prompt`, `steer`, `follow_up`,
 * `abort_and_prompt`, the session changes, `compact`, `handoff`, the live types, and every `goal`
 * op but `get`) until `initializeExtensions` has returned, after `session_start` and startup
 * discovery, and its goal controller has reconciled (`startupSettled`). The host gives extensions
 * no event once the drain is over. Without the start-turn mark (below) the phase needs `ctx.mode`
 * "rpc", the mode that on 18.12.2 read nothing until the drain returned. ACP initialises
 * extensions with "rpc" too (`acp-agent.ts` 3481 at the pinned tag), so the phase holds there as
 * well. ACP's bridge can defer an agent-initiated turn to hidden next-turn context
 * (`agent-session.ts` 15817-15822 for a `nextTurn` wake, 15891-15894 for an idle aside).
 * Print and JSON mode prompt right after their own awaits that follow it (`print-mode.ts`, MCP
 * readiness and tool refresh, 439-445; `session.prompt`, 506-513), and that prompt can throw
 * `AgentBusyError` (`agent-session.ts` 12707-12715, 12820-12826) if a wake claims the turn first.
 * A terminal subscribes to the agent before its startup hooks run, and runs
 * its whole init, the hooks, its mode, its plan-mode default and the draft included, inside
 * `sends.withHeld` (`interactive-mode.ts` 2475, 2865-2868 and 2927 at the pinned tag): every
 * extension send of its startup, an idle card's own `triggerTurn` included, starts only once init
 * has subscribed and settled the mode, and the terminal tracks and drains no send
 * (`extension-ui-controller.ts` 1760 at the pinned tag), so that turn holds none of its startup
 * back. In those modes, and on a context with no `mode`, an idle card is therefore an aside with
 * `triggerTurn` from the start unless the start-turn mark holds.
 *
 * So with mode "rpc", or in any mode while the start-turn mark holds, a card that finds the host
 * idle while the phase holds goes as a `followUp` with no `triggerTurn`. If the host is still idle
 * after the send's image normalization, it appends the card, persists it and emits `message_end`
 * without starting a turn (`agent-session.ts` 15769-15770, 15953-15978 at the pinned tag). A held
 * send does not start until the hold settles (`send-queue.ts` 40-67 at the pinned tag), so its
 * `message_end` follows the hold. That event arms a check on the host's timer, a macrotask
 * (`managed-timers.ts` 35-47 at the pinned tag). Once the tracked sends settle, the drain and the
 * rest of `initializeExtensions` return in microtasks (`send-queue.ts` 69-83, `runtime-init.ts`
 * 572 at the pinned tag). A send that reaches turn setup makes the host busy before the setup's
 * first await (`agent-session.ts` 15374-15403 at the pinned tag). So an idle check normally finds
 * the drain already over, if the caller enabled it, and the wake starts outside the drain. An
 * idle host can still have another extension's startup send pending before turn setup, while it
 * loads pictures or waits for deferred extensions (`agent-session.ts` 15769-15770, 5942-5946 at
 * the pinned tag). RPC skips the drain, so the check does not wait for its goal reconciliation.
 * The first check that finds no unseen startup card still within its wait, an idle host and no
 * hold from the start-turn mark ends the phase.
 *
 * A startup card is unseen from its send to its `message_end`. While one is younger than
 * `STARTUP_CARD_CAP_MS`, the check waits for it. An older unseen card no longer holds the
 * check back, whether its send failed or the event has not arrived. A seen startup card is in the
 * context: a running turn reads it, so a busy check keeps it and the run's `agent_end` checks
 * again, and an idle check wakes for it whatever the run. It also wakes for one whatever the
 * interrupt latch, as an idle card's own turn starts after an interrupt too, unless the card
 * is owed (below): an interrupt then stopped the start turn that card waited for.
 *
 * The start turn. A session whose first turn is a start sent after Oh My Pi's startup, the Legion
 * controller's start message, is named in the plugin interface's start-turn mark
 * (`EnvoyPluginInterface.startupTurn`, which `@sjawhar/pi-legion` sets and clears): `session`,
 * and `sentAt` once the start was sent, undefined while it is due and unsent. The operator's
 * controller is marked unsent at its `session_start`, and `/legion-controller-start`, which Oh My
 * Pi runs after its startup, sends the start and marks it sent; the daemon's controller in RPC
 * mode is marked sent right before it reports ready, which is when the daemon writes the start
 * prompt, read only once the drain has returned. That start must be the session's first turn,
 * however slowly the pod starts, and every startup card still gets a turn after it. Without the
 * mark, a terminal's idle card starts a turn that runs ahead of the start command, and an RPC
 * card's wake fires once the host is idle after the drain, which can be before the daemon's prompt
 * arrives. So while the mark names this session (the instance's own and the host's live one),
 * with its start unsent however long ago, or sent less than `STARTUP_TURN_CAP_MS` ago, the phase
 * holds whatever `ctx.mode` is: an idle card in any mode goes as a startup card. No clock ends an
 * unsent mark's hold: only the mark going does, and the Legion entry clears it on a fact. The
 * session's first `agent_start` clears it (the start turn's, or an operator's turn typed before
 * the start command ran), and so does the session's shutdown. So does each fact that says the
 * start is not coming: the start claim refused before the send (`/legion-controller-start`'s or
 * `/legion-claim-controller`'s), the start's send failing, and the session changing before the
 * send. A sent mark goes on those facts too, and holds nothing once `STARTUP_TURN_CAP_MS` has
 * passed since its send (that cap's own doc says why it stays). A daemon-launched controller has
 * no unsent mark: its Legion entry marks nothing at `session_start` and marks the start sent only
 * right before it reports ready, so a claim of its that never answers leaves no mark at all. An
 * operator's controller whose claim never answers, or whose start command never runs, holds its
 * startup cards until the operator's own first turn: the person at that terminal is the one who
 * can act on either. An idle check while the mark holds keeps the phase and the seen startup
 * cards, sends no wake and reads the mark again `STARTUP_TURN_POLL_MS` later, or at a sent mark's
 * cap if that comes sooner. A busy check is as before. The run whose
 * `agent_start` cleared the mark checks again at its `agent_end`: that check ends the phase and
 * sends one wake. A startup card seen while the mark held, at its `message_end` or at a check, is
 * owed that wake unless a turn after the start turn read it, since the start turn's replies after
 * it ran the start procedure rather than reading it (`unreadCards`); every other card is counted
 * as before. An owed card gets no wake while an interrupt is in effect, which at that check is one
 * that stopped the start turn (its aborted reply, an aborted auto-compaction or a cancelled
 * retry): a wake would start the turn the person stopped, so the card stays folded for the
 * person's next turn, as a fold card does, and the check that ends the phase drops it. A mark
 * naming another session (a `task` subagent's, or a session switched away from) changes nothing,
 * and nor does a mark whose start was sent `STARTUP_TURN_CAP_MS` ago or more.
 *
 * The task turn. A Legion worker's task is a value it is to take from the daemon once its host is
 * idle, and the turn the take's text starts must come before any card's, the lane the listener
 * kept for the role and handed over at the role's claim included. The plugin interface's
 * task-turn mark (`EnvoyPluginInterface.taskTurnPending`) names the session while the task's turn
 * is pending. No plugin of this release sets it: the Legion entry's take of that value is to set
 * it, and to clear it once that turn starts or with no turn, when the take is refused or dropped.
 * While the mark names this session, whatever the startup phase and `ctx.mode`, a card that finds
 * the host idle goes as the startup phase's cards go, a follow-up with no `triggerTurn`, and is
 * owed its wake as a startup card seen while the start-turn mark holds is: a check that finds the
 * host idle sends no wake and reads the mark again every `TASK_TURN_POLL_MS`, since no event tells
 * this module that the mark was cleared with no turn. The task's turn's `agent_end` checks again,
 * which wakes for every held card the task's turn did not read; after a mark cleared with no turn,
 * the next poll wakes for them. The mark has no cap: a take sent again while the daemon is
 * unreachable would hold the cards back for as long as it is, since a card's turn started
 * meanwhile would be the turn the task's take, once answered, is refused for.
 */

/** How long a card sent in the startup phase may go without its `message_end` before the wake's
 *  check stops waiting for it: one older than this is a send the host failed. */
export const STARTUP_CARD_CAP_MS = 30_000;

/** How long a sent start-turn mark holds the startup wake back, from its start's send
 *  (`startupTurn.sentAt`): a mark sent this long ago or more holds nothing, a start the host or
 *  the daemon failed. Only a sent mark has a cap; an unsent one holds until a fact clears it.
 *
 *  The cap stays for the daemon's own controller. Its Legion entry marks the start sent right
 *  before it reports ready (`packages/pi-legion/src/controller-session.ts`, before `client.ready`),
 *  and the daemon hands the controller its start at that ready, but a delivery that fails there
 *  is only logged (`packages/daemon/internal/daemon/controller.go`, `ready`): nothing retries it,
 *  and nothing tells this process. With no cap, that mark would hold the controller's startup
 *  cards, its wakes, until some other run started. The mark does not say which path set it, so the
 *  operator's sent mark, whose failed send the Legion entry clears itself, is capped too. Piece C
 *  of INFRA-3149 removes this cap, in the same commit as the daemon's retry of a failed start
 *  delivery and its relaunch of the controller claim after those retries. */
export const STARTUP_TURN_CAP_MS = 30_000;

/** How long after an idle check the start-turn mark held the check reads the mark again, or
 *  sooner, at a sent mark's `STARTUP_TURN_CAP_MS`. This is a re-read, never a cap of its own: an
 *  unsent mark's hold ends only once the mark is gone, and a sent one's then or at its cap. It
 *  polls because no event tells this module that the Legion entry cleared the mark on a fact with
 *  no run of this session behind it (a start claim refused before the send, a failed send, a
 *  session change before the send). The facts that start a run need no poll, since that run's
 *  `agent_end` checks again. An event for the clearing would be a hook on the plugin interface,
 *  which every reader of it would have to take at a new interface version. */
export const STARTUP_TURN_POLL_MS = 1_000;

/** How often a check reads the task-turn mark again while it holds: no event tells this module
 *  that the mark was cleared with no turn, as the take is to clear it when it is refused or
 *  dropped, or when the read after `claims/ready` answers with no task owed. */
export const TASK_TURN_POLL_MS = 1_000;

/** The `errorMessage` of the assistant message an interrupt ends a run with: the host's
 *  `USER_INTERRUPT_LABEL` (`@oh-my-pi/pi-tui`), which RPC `abort`, Esc and `ctx.abort` all pass. */
const USER_INTERRUPT_LABEL = "Interrupted by user";

/** The `finalError` of a retry saga an abort cancelled in its backoff or credential wait. */
const RETRY_CANCELLED = "Retry cancelled";

/** What every card carries in its `details`, which the host keeps on the record and its persisted
 *  entry: an id no other card in the process shares, and what the card's `message_end` arms, decided
 *  when it is sent: `startup` for a card sent in the startup phase or while a task's turn is
 *  pending, `fold` for one the wake covers if the host folds it, and nothing for one it never
 *  covers. The session's own notices carry
 *  `LOCAL_ENVOY_NOTICE` instead. This is what a record written before the hand-over state below
 *  was added carries too, so it is all the entry parser reads. A type rather than an interface, so
 *  it is the host's `Record<string, unknown>` `details`. */
type EnvoyCardEntryMarker = {
  readonly envoyCard: string;
  readonly wake?: "startup" | "fold";
};

/** The host state at the hand-over, which the card's `details` carry onto the record and the entry
 *  the host persists, so a later reading of the stored transcripts can say which state held a
 *  waiting card:
 *  - `startup`: the host was idle in the startup phase, so the card goes as a follow-up that
 *    starts no turn and waits for the wake;
 *  - `task-pending`: the host was idle while a task's turn was pending, so the card goes as a
 *    follow-up that starts no turn and waits for the wake after that turn;
 *  - `run-active`: a run was going as this module sees it, so the run reads the card;
 *  - `prompt-setup`: the host was busy with no run, setting a prompt up or settling after one, so
 *    the card is never woken;
 *  - `idle`: the host was idle with the startup phase over, so the card starts its own turn;
 *  - `inert`: an inert card (a replayed BTW, or a failure notice naming one), which the extension
 *    hands a settled host as a steer rather than through this module;
 *  - `unknown`: the host's context reports no idle state, so no state of it can be read. */
export type CardHandOver =
  | "startup"
  | "task-pending"
  | "run-active"
  | "prompt-setup"
  | "idle"
  | "inert"
  | "unknown";

/** What a card this module hands over carries in its `details`: the marker above, and the host
 *  state at the hand-over, which every card handed over since that state was added has. */
export type EnvoyCardMarker = EnvoyCardEntryMarker & { readonly handOver: CardHandOver };

/** The card marker a host message's or a branch entry's `details` carries; undefined for none. A
 *  record written before the hand-over state was added carries no `handOver`, so this reads none:
 *  `unreadCards` and `messageEnd`, its only readers, need no more than the fields every record
 *  has. */
function envoyCardMarker(details: unknown): EnvoyCardEntryMarker | undefined {
  if (typeof details !== "object" || details === null || !("envoyCard" in details)) {
    return undefined;
  }
  const { envoyCard } = details;
  if (typeof envoyCard !== "string") return undefined;
  const wake = "wake" in details ? details.wake : undefined;
  return wake === "startup" || wake === "fold" ? { envoyCard, wake } : { envoyCard };
}

/** What of the host's context the wake reads: the session pi-envoy delivers into. */
export interface CardWakeContext {
  readonly isIdle?: SessionContext["isIdle"];
  readonly mode?: SessionContext["mode"];
  readonly setTimeout: SessionContext["setTimeout"];
  readonly sessionManager: {
    readonly getBranch?: SessionContext["sessionManager"]["getBranch"];
  };
}

/** How one card goes to the host: `pi.sendMessage`'s options, and the marker for its `details`. */
export interface CardDelivery {
  readonly deliverAs: "aside" | "followUp";
  readonly triggerTurn: boolean;
  readonly details: EnvoyCardMarker;
}

export interface CardWakeDeps {
  /** The host's `pi.sendMessage`, which the wake goes through. */
  readonly sendMessage: PiApi["sendMessage"];
  readonly now: () => number;
  /** The start-turn mark (`EnvoyPluginInterface.startupTurn`) as it stands now; undefined where
   *  there is none, or no interface at this build's version was published. */
  readonly startupTurn: () => EnvoyPluginInterface["startupTurn"];
  /** The task-turn mark (`EnvoyPluginInterface.taskTurnPending`) as it stands now; undefined where
   *  there is none, or no interface at this build's version was published. */
  readonly taskTurnPending: () => EnvoyPluginInterface["taskTurnPending"];
  /** Whether `session` is the session the cards go into: this instance's own, and the host's
   *  live one. */
  readonly isOwnSession: (session: string) => boolean;
  /** The tests' record of the startup phase's hold and wake (`cardWakeRecord`); unset in
   *  production. */
  readonly record?: ((step: CardWakeStep) => void) | undefined;
}

/** One step of the startup phase, for `CardWakeDeps.record`, in this process's `Date.now()`: a
 *  check the start-turn or the task-turn mark held, with the delay it reads the marks again after
 *  (a poll, or a sent start-turn mark's time to its cap if that is sooner) and the moment the
 *  hold's decision read (`at`); a check an unseen startup card held back, with the delay to that
 *  card's cap, the moment the decision read and the card's send (`sentAt`); and the wake a check
 *  sent, with how many cards it named. Every number is the one the decision itself used. */
export type CardWakeStep =
  | { readonly heldFor: number; readonly at: number }
  | { readonly unseenFor: number; readonly at: number; readonly sentAt: number }
  | { readonly woke: number };

/** Tests only: the file `cardWakeRecord` appends each `CardWakeStep` to, one JSON line each, so a
 *  test across the process boundary reads the hold the module chose and the wake it sent rather
 *  than timing the card's turn. Unset, as every deployment runs, nothing is written. */
export const CARD_WAKE_RECORD_FILE = "ENVOY_CARD_WAKE_RECORD_FILE";

/** The `record` the file `env` names takes, or undefined where it names none. */
export function cardWakeRecord(
  env: Record<string, string | undefined>
): ((step: CardWakeStep) => void) | undefined {
  return jsonLineRecord<CardWakeStep>(env, CARD_WAKE_RECORD_FILE);
}

/** A card whose `message_end` was seen and that waits for the check: the run it came in, and
 *  whether it was sent in the startup phase or while a task's turn was pending. */
interface SeenCard {
  readonly id: string;
  readonly run: number;
  readonly startup: boolean;
}

/** Whether `message`, an assistant message, ends a model turn: the model stopped there rather than
 *  calling a tool, whose result the same turn goes on with. An errored one may be retried within
 *  the run (`auto_retry`), so it ends nothing. */
function endsModelTurn(message: object): boolean {
  if (!("stopReason" in message) || typeof message.stopReason !== "string") return false;
  return message.stopReason !== "toolUse" && message.stopReason !== "error";
}

const NO_CARDS: ReadonlySet<string> = new Set();

/**
 * How many of `cards` (card ids) are unread in `branch`, the session's active branch; one the
 * branch does not hold yet is unread. A card with the model's reply anywhere after it was read. A
 * card in `owed` (a startup card seen while the start-turn mark held) is ahead of the start turn,
 * whose replies ran the start procedure rather than reading it: it was read only by a reply after
 * the start turn ended, which is the first assistant message after the card that ends a model turn
 * (`endsModelTurn`). That later reply is a run of its own, or the start turn's run going on for an
 * aside, a steer or a follow-up the host took at the model's stop (`agent-loop.ts` 2686-2693 at
 * the pinned tag). Only the branch's order decides, as for every other card, so the order the host
 * emits its events in changes nothing. Walked from the end, stopping once every card is placed.
 */
export function unreadCards(
  branch: readonly unknown[],
  cards: ReadonlySet<string>,
  owed: ReadonlySet<string> = NO_CARDS
): number {
  const unplaced = new Set(cards);
  let unread = 0;
  // Whether an assistant message is after the entry the walk is at.
  let replied = false;
  // Whether an assistant message is after an assistant message, after that entry, that ends a turn.
  let repliedAfterTurn = false;
  for (let index = branch.length - 1; index >= 0 && unplaced.size > 0; index -= 1) {
    const entry = branch[index];
    if (typeof entry !== "object" || entry === null || !("type" in entry)) continue;
    if (entry.type === "message" && "message" in entry) {
      const { message } = entry;
      if (typeof message === "object" && message !== null && "role" in message) {
        if (message.role !== "assistant") continue;
        repliedAfterTurn ||= replied && endsModelTurn(message);
        replied = true;
      }
    } else if (entry.type === "custom_message" && "details" in entry) {
      const marker = envoyCardMarker(entry.details);
      if (marker === undefined || !unplaced.delete(marker.envoyCard)) continue;
      if (!(owed.has(marker.envoyCard) ? repliedAfterTurn : replied)) unread += 1;
    }
  }
  return unread + unplaced.size;
}

export class CardWake {
  readonly #deps: CardWakeDeps;
  /** Bumped at every `agent_start`: a card seen in an earlier run than the current one was that
   *  later run's to read. */
  #run = 0;
  /** Whether an interrupt the extension saw holds the wake back until the next run starts. */
  #interrupted = false;
  /** Whether a run is active as this extension sees it: from its `agent_start` to its `agent_end`,
   *  or to the host being seen idle (a card, a check, `noteIfIdle`), which ends one the host
   *  dropped unseen too. A host busy with none is setting a prompt up, or settling after one. */
  #runActive = false;
  #startupPhase = true;
  /** Startup cards sent and not yet seen, with when each was sent. */
  readonly #unseenStartup = new Map<string, number>();
  #seen: SeenCard[] = [];
  /** Startup cards seen while the start-turn mark or the task-turn mark held, which only a reply
   *  after that turn reads: the start turn's replies after them ran the start procedure, and the
   *  task turn's ran the task (`unreadCards`). */
  readonly #owed = new Set<string>();
  /** When the armed check runs, if one is armed: a sooner one replaces it, a later one waits. */
  #checkDue: number | undefined;
  // A check that a sooner one replaced, or a cancel dropped, is skipped by its generation when it
  // fires. The host's `setTimeout` returns a handle its `clearTimer` takes, but clearing it would
  // mean keeping the handle and the context that armed it, which `cancel` is not handed, for
  // nothing: a stale check that fires into a no-op costs nothing.
  #checkGeneration = 0;

  constructor(deps: CardWakeDeps) {
    this.#deps = deps;
  }

  /**
   * How to send a card that is a targeted Aside or not, given the context of the session it goes
   * into. A startup card is recorded unseen here, before the host has it: a send that throws
   * leaves an entry, which `STARTUP_CARD_CAP_MS` clears.
   */
  deliveryFor(targetedAside: boolean, context: CardWakeContext | undefined): CardDelivery {
    const idle = context?.isIdle?.();
    // An idle host has no run, whatever end of it no extension was told of.
    if (idle === true) this.#runActive = false;
    // While a task's turn is pending, an idle card waits for it in any phase, so the turn the
    // take's text starts is not a card's; in the startup phase, an idle card waits for the start
    // turn. A held card goes as a follow-up with no turn, owed a wake.
    const taskHeld = idle === true && this.#taskTurnHolds();
    const held =
      taskHeld ||
      (this.#startupPhase &&
        idle === true &&
        (context?.mode === "rpc" || this.#startTurnHold() !== undefined));
    const handOver = this.#handOverOf(idle, taskHeld, held);
    // A card sent while the host sets a prompt up is never woken. Under main every targeted Aside
    // went as an aside, which the host folds with no turn under the latch or in plan mode, so a
    // wake for one would start a turn main never started. A startup targeted Aside does get one:
    // in the startup phase every idle card goes as a follow-up with no turn, where main's idle
    // aside started a turn outside the latch and plan mode, and a fresh process has no latch. Plan
    // mode at startup is the one case where that wake starts a turn main did not.
    const setup = handOver === "prompt-setup";
    const wake = held ? "startup" : setup || targetedAside ? undefined : "fold";
    const details: EnvoyCardMarker = {
      envoyCard: randomUUID(),
      handOver,
      ...(wake !== undefined && { wake }),
    };
    if (held) {
      this.#unseenStartup.set(details.envoyCard, this.#deps.now());
      return { deliverAs: "followUp", triggerTurn: false, details };
    }
    return { deliverAs: "aside", triggerTurn: true, details };
  }

  /**
   * The host state at a hand-over, read in the order the delivery itself is decided, so the
   * record says what this module acted on: a context with no idle state says nothing, a held card
   * is the task turn's or the startup phase's whatever else holds, and `deliveryFor`'s clear of
   * the run means an idle host has no active run, so `idle` wins over `run-active`. What is left
   * is a busy host with no run, which is setting a prompt up or settling after one, the `setup`
   * the wake reads.
   */
  #handOverOf(idle: boolean | undefined, taskHeld: boolean, held: boolean): CardHandOver {
    if (typeof idle !== "boolean") return "unknown";
    if (taskHeld) return "task-pending";
    if (held) return "startup";
    if (idle) return "idle";
    return this.#runActive ? "run-active" : "prompt-setup";
  }

  /** A host `message_end`: an interrupt holds the wake back, and a card the host appended arms
   *  the check that wakes for it. */
  messageEnd(message: unknown, context: CardWakeContext): void {
    if (typeof message !== "object" || message === null || !("role" in message)) return;
    if (message.role === "assistant") {
      if (
        "stopReason" in message &&
        message.stopReason === "aborted" &&
        "errorMessage" in message &&
        message.errorMessage === USER_INTERRUPT_LABEL
      ) {
        this.#interrupted = true;
      }
      return;
    }
    if (
      message.role !== "custom" ||
      !("customType" in message) ||
      message.customType !== "envoy-message" ||
      !("details" in message)
    ) {
      return;
    }
    const marker = envoyCardMarker(message.details);
    if (marker?.wake === undefined) return;
    if (marker.wake === "startup") {
      this.#unseenStartup.delete(marker.envoyCard);
      if (this.#hold() !== undefined) this.#owed.add(marker.envoyCard);
    }
    this.#seen.push({ id: marker.envoyCard, run: this.#run, startup: marker.wake === "startup" });
    this.#arm(context);
  }

  /** A run started: the cards seen from here on are its own, and an interrupt is over. */
  agentStart(): void {
    this.#run += 1;
    this.#interrupted = false;
    this.#runActive = true;
  }

  /** A run ended: a startup card a busy check kept, or one not yet seen, is checked again. */
  agentEnd(context: CardWakeContext): void {
    this.#runActive = false;
    if (this.#unseenStartup.size > 0 || this.#seen.some((card) => card.startup)) {
      this.#arm(context);
    }
  }

  /** The host may be idle: at a `session_switch` (a switch to a new or resumed session aborted any
   *  run unseen, `agent-session.ts` 17831-17833, 19907-19908), a `session_compact` (so did a
   *  manual or extension compaction, `session-maintenance.ts` 1586-1587), or a typed input.
   *  If it is, no run is active. A busy host there runs a live run (a fork, an automatic
   *  compaction), sets a prompt up or settles, which changes nothing. */
  noteIfIdle(context: Pick<CardWakeContext, "isIdle">): void {
    if (context.isIdle?.() === true) this.#runActive = false;
  }

  autoCompactionEnd(event: AutoCompactionEndEvent): void {
    if (event.aborted) this.#interrupted = true;
  }

  autoRetryEnd(event: AutoRetryEndEvent): void {
    if (!event.success && event.finalError === RETRY_CANCELLED) this.#interrupted = true;
  }

  /** The session the cards went into is gone (a switch, a branch or tree move, shutdown): drop the
   *  armed check and every card it was armed for. */
  cancel(): void {
    this.#checkGeneration += 1;
    this.#checkDue = undefined;
    this.#seen = [];
    this.#unseenStartup.clear();
    this.#owed.clear();
  }

  /**
   * How long from `now` the start-turn mark holds the startup wake back before the check reads it
   * again: undefined when it does not hold (no mark, a mark naming another session, or one whose
   * start was sent `STARTUP_TURN_CAP_MS` ago or more), `STARTUP_TURN_POLL_MS` for a mark whose
   * start is unsent however long ago, which only the mark going ends, and for a sent one the poll
   * or its time to the cap, whichever is sooner.
   */
  #startTurnHold(now = this.#deps.now()): number | undefined {
    const mark = this.#deps.startupTurn();
    if (mark === undefined || !this.#deps.isOwnSession(mark.session)) return undefined;
    if (mark.sentAt === undefined) return STARTUP_TURN_POLL_MS;
    const left = mark.sentAt + STARTUP_TURN_CAP_MS - now;
    return left > 0 ? Math.min(left, STARTUP_TURN_POLL_MS) : undefined;
  }

  /** Whether the task-turn mark holds: it names the session the cards go into. */
  #taskTurnHolds(): boolean {
    const mark = this.#deps.taskTurnPending();
    return mark !== undefined && this.#deps.isOwnSession(mark.session);
  }

  /**
   * How long from `now` the next check reads the marks again while either holds the wake back:
   * the start-turn mark's own time (`#startTurnHold`), and `TASK_TURN_POLL_MS` while the task-turn
   * mark holds, whichever is sooner; undefined when neither holds.
   */
  #hold(now = this.#deps.now()): number | undefined {
    const start = this.#startTurnHold(now);
    if (!this.#taskTurnHolds()) return start;
    return start === undefined ? TASK_TURN_POLL_MS : Math.min(start, TASK_TURN_POLL_MS);
  }

  #arm(context: CardWakeContext, delayMs = 0): void {
    const due = this.#deps.now() + delayMs;
    if (this.#checkDue !== undefined && this.#checkDue <= due) return;
    this.#checkGeneration += 1;
    this.#checkDue = due;
    const generation = this.#checkGeneration;
    context.setTimeout(() => {
      if (generation !== this.#checkGeneration) return;
      this.#checkDue = undefined;
      this.#check(context);
    }, delayMs);
  }

  #check(context: CardWakeContext): void {
    // The soonest an unseen startup card stops holding the check back, if one still does.
    let wait: { readonly ms: number; readonly sentAt: number } | undefined;
    const now = this.#deps.now();
    for (const [id, sentAt] of this.#unseenStartup) {
      const left = sentAt + STARTUP_CARD_CAP_MS - now;
      if (left <= 0) this.#unseenStartup.delete(id);
      else if (wait === undefined || left < wait.ms) wait = { ms: left, sentAt };
    }
    if (wait !== undefined) {
      this.#deps.record?.({ unseenFor: wait.ms, at: now, sentAt: wait.sentAt });
      this.#arm(context, wait.ms);
      return;
    }
    if (context.isIdle?.() !== true) {
      // A host busy at the check runs a turn, which reads the cards, or settles an interrupt no
      // extension saw (an Esc while it set a prompt up), whose folded cards wait for the next
      // turn. A startup card stays for the run's `agent_end` to check again.
      this.#seen = this.#seen.filter((card) => card.startup);
      return;
    }
    // An idle host has no run, whatever end of it no extension was told of.
    this.#runActive = false;
    // The start turn or the task's turn is still to come: the seen startup cards wait for it,
    // owed their wake after it, and the phase goes on. No event tells this module of a mark the
    // Legion entry cleared on a fact that starts no run, so the check reads the marks again a poll
    // later, or at a sent start-turn mark's cap.
    const held = this.#hold(now);
    if (held !== undefined) {
      for (const card of this.#seen) {
        if (card.startup) this.#owed.add(card.id);
      }
      if (this.#seen.length > 0) {
        this.#deps.record?.({ heldFor: held, at: now });
        this.#arm(context, held);
      }
      return;
    }
    // A card fed to a run that has since started is that run's to read, and one an interrupt
    // found stays folded; a startup card is neither's, except that an owed one stays folded under
    // an interrupt too, which stopped the start turn it waited for. The branch decides which are
    // unread, an owed card's start-turn replies not counting as its reading.
    const pending = new Set(
      this.#seen
        .filter((card) =>
          card.startup
            ? !(this.#interrupted && this.#owed.has(card.id))
            : !this.#interrupted && card.run === this.#run
        )
        .map((card) => card.id)
    );
    const unread =
      pending.size === 0
        ? 0
        : unreadCards(context.sessionManager.getBranch?.() ?? [], pending, this.#owed);
    this.#seen = [];
    this.#owed.clear();
    this.#startupPhase = false;
    if (unread === 0) return;
    this.#deps.record?.({ woke: unread });
    // Worded for a session that has had no turn yet too: a startup card's wake may be its first.
    this.#deps.sendMessage(
      {
        customType: "envoy-message",
        content:
          unread === 1
            ? "1 Envoy message above arrived with no turn to read it: read it and act on it."
            : `${unread} Envoy messages above arrived with no turn to read them: read them and act on them.`,
        display: false,
        details: LOCAL_ENVOY_NOTICE,
      },
      { deliverAs: "nextTurn", triggerTurn: true }
    );
  }
}
