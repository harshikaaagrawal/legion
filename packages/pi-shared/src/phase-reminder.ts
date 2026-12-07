import { randomUUID } from "node:crypto";
import { roleToken, roleTopic } from "@legion/contracts";
import type { LegionOwed } from "@legion/contracts/legion-api";
import { messageFor } from "@legion/envoy-client/errors";
import {
  EnvoyApiError,
  type KeyTakenResult,
  type PublishInput,
  type PublishResult,
} from "@legion/envoy-client/transport";
import { createFailureLogGate, type OwedInput, withBound } from "./daemon-client";
import type { ClaimCapability } from "./legion-phase-ops";
import {
  LAST_MESSAGE_LIMIT,
  type PhaseStallEntry,
  type PhaseStallInput,
  type PhaseStallState,
  recordedPhaseStall,
  reminderText,
  stepPhaseStall,
  type TurnEnd,
} from "./phase-stall";
import type { PiApi } from "./pi-types";
import type { SessionActivityPhase } from "./session-activity";
import type { StallLimits } from "./stall-limits";

/**
 * The endless phase reminder (INFRA-220): it owns the phase-stall machine (`src/phase-stall.ts`)
 * for one session, decides how each reminder reaches the worker, and tells the architect when a
 * run of reminders changes nothing. It imports nothing of Oh My Pi — every collaborator is a
 * field, so a unit test drives it without a host, and `extensions/legion.ts` is the only place
 * that knows what `pi` and the daemon client are.
 *
 * Whether a reminder goes out at all is the daemon's answer (`POST /legion/v1/claims/owed`),
 * asked as each one is due: the reminder keeps no model of the issue's phase, so a process the
 * daemon restarts or a pod it replaces asks again and reads the same answer. A check that cannot
 * read that answer reminds no one (`UNREAD_CHECK`), and a timer whose check decides not to remind
 * clears the session's reminder wake (`armReminder`).
 *
 * The first reminder of a run is the `session_stop` continuation, which the host turns into one
 * more turn of the same session, and it is the only one of that run: every one after it is a
 * timer, so the run settles and the daemon sees the turn end, can deliver a queued task and can
 * land a held suspension. A turn the provider refused earns no continuation, since the worker
 * never read the last reminder and the next turn would be refused the same way; it earns one
 * timer instead, so a single transient refusal cannot leave the worker idle. The host's timer
 * cannot be cancelled (`SessionContext.setTimeout` returns void and there is no clearTimeout), so
 * a monotonic generation, bumped by everything that makes an armed timer stale, is the whole
 * defence against two timers sending two reminders.
 */

/**
 * Publishes one Envoy message (`EnvoyClient.publish`), typed as the part of the listener's answer
 * this reminder reads: `kept` and `keptUntil`. The notice sends no `keep` field, so a listener
 * keeps it for an architect role no live session holds and answers 202 kept, which tells no
 * architect (`tellArchitect`). `keptUntil` says whether the next attempt may send the same key
 * again: a listener that names it answers a repeat with the copy it still holds, or keeps a new
 * copy once that copy has been forwarded or its hour has ended. A listener of an earlier release
 * names none, and answers a repeat inside its stream's 72-hour duplicate window as the first copy,
 * which it may already have dropped. A key another sender's message already holds is answered as
 * taken ({@link KeyTakenResult}): nothing was delivered, and the next attempt mints a new key.
 */
export type EnvoyPublish = (
  input: PublishInput
) => Promise<Pick<PublishResult, "kept" | "keptUntil"> | KeyTakenResult>;

export interface PhaseReminderLog {
  readonly debug: (message: string, context?: Record<string, unknown>) => void;
  readonly warn: (message: string, context?: Record<string, unknown>) => void;
}

export interface PhaseReminderDeps {
  /** Puts one reminder in front of the worker and starts a turn on it (`pi.sendMessage` with the
   * `legion-phase-reminder` custom type, steered, triggering a turn). A host whose delivery can
   * fail — the Claude Code host writes the reminder over the bridge's inbox — returns a promise
   * that rejects when the reminder did not reach the worker: no turn starts on it, so no settle
   * will arm the next one, and the runner uncounts it and arms the next itself. Oh My Pi's sender
   * (`ompReminderSender`) returns nothing: its `pi.sendMessage` resolves only once the turn it
   * starts ends, and the runner awaits what this returns before it tells the architect. */
  readonly sendReminder: (reminder: string) => void | Promise<void>;
  /** The host's managed one-shot timer (`SessionContext.setTimeout`): it cannot be cancelled, so
   * every callback guards itself on the generation it was armed at. */
  readonly armTimer: (callback: () => void | Promise<void>, delayMs: number) => void;
  /** Persists the record where this host's relaunch reads it again — the Oh My Pi transcript
   * entry, the Claude Code state file — on every change of it. */
  readonly saveEntry: (entry: PhaseStallEntry) => void;
  /** This session's own claim, or undefined before it has registered one. */
  readonly claim: () => ClaimCapability | undefined;
  /** What this session's claim owes now (`LegionDaemonClient.owed`): the one answer that decides
   * whether a due reminder goes out, the name of the work the reminder and the architect notice
   * give, and the architect that owns the claim, which the architect notice goes to. `signal` is
   * aborted once `OWED_READ_BOUND_MS` passes without an answer, and the request is to abort with
   * it, so a daemon that hangs is left no open request. An answer that does not arrive is
   * `UNREAD_CHECK`'s to decide, and no host decides it again. */
  readonly readOwed: (input: OwedInput, signal: AbortSignal) => Promise<LegionOwed>;
  /** Reports the session's activity to the daemon as the host's own rules let it
   * (`src/session-activity.ts`). The runner calls it when a timer's check decided not to remind:
   * that check has cleared the reminder wake, so `phaseWake` answers `nextReminderAt: null`, and no
   * turn starts whose settle would carry the change to the daemon. Oh My Pi wires it to its
   * `reportActivity` (`packages/pi-legion/extensions/legion.ts`), which sends the change at once
   * unless a report between turns is still open: then it sends nothing, and the first 5 s reading
   * after that report ends sends the change, unless a turn's end has reported it first. Claude
   * Code wires it to its `sendActivity`, which otherwise reports only at `Stop`; it sends the report
   * at once, with what its launch last read of its own background work (`readingOf`,
   * `packages/claude-envoy/src/legion-phase-hook.ts`). */
  readonly wakeChanged: () => void;
  /** The Envoy listener the architect notice goes to, or undefined when Envoy is off for this
   * session. Built lazily and once by the caller. */
  readonly publisher: () => Promise<EnvoyPublish | undefined>;
  /** `LEGION_PROJECT`: the project token every role topic carries. */
  readonly project: string | undefined;
  readonly limits: StallLimits;
  readonly log: PhaseReminderLog;
  /** The bound on the owed read; `OWED_READ_BOUND_MS` when it is left out. Only a test, whose
   * daemon hangs on purpose, passes one. */
  readonly owedBoundMs?: number;
  /** The clock the runner reads, for the wake it reports and for the hour of its log of failed
   * reads; `Date.now` when it is left out. Only a test, which moves the hour on, passes one. */
  readonly now?: () => number;
}

export interface PhaseReminder {
  /** `session_start`: the record this host persisted, or undefined when it holds none yet. */
  readonly restore: (entry: PhaseStallEntry | undefined) => void;
  /** `session_start`, once the claim bootstrap has returned: the resume reminder, armed at every
   * phase worker's boot, for a worker that owes work nothing else will wake it for. The daemon's
   * answer when it is due decides whether it goes out. */
  readonly armResumeReminder: () => void;
  /** `message_start`: a turn is running, and every armed timer is now stale. */
  readonly turnStarted: () => void;
  /** An input the session's hooks classified; `settle`, `refused` and `reminded` are this
   * module's own — the first two arrive through `settle` and `settleClosed`. */
  readonly apply: (
    input: Exclude<PhaseStallInput, { kind: "settle" | "refused" | "reminded" }>
  ) => void;
  /** `session_stop`: the turn's end as the session's hooks classified it (`turnEndOf`), and the
   * continuation text to return to the host, or undefined. A host that cannot turn this settle
   * into one more turn of the same session gets undefined whatever it asked: a refused turn earns
   * no continuation — its reminder comes from the timer this arms instead — and Claude Code's
   * `StopFailure`, the one settle it ignores the answer of, is exactly a refused turn. A settle
   * whose `backgroundWork` is set is a turn ending with the session's own background job still
   * running, which buys the same quiet wait a WAITING line does. */
  readonly settle: (turn: TurnEnd) => Promise<string | undefined>;
  /** Terminal `agent_end`: retry a `session_stop` continuation that started no turn. The host
   * takes no continuation on a route that refuses one (`AgentSession.#emitSessionStopEvent`).
   * It publishes the run's end with no `willContinue`. If it takes the continuation but
   * starts no hidden turn, `#maybeFinishDeferredAgentEnd` publishes the saved end. Prompt
   * setup can decline at the usage preflight or cost cap (`#promptWithMessage`). Returns true
   * if the continuation was still current and this armed its
   * replacement timer. */
  readonly continuationDropped: () => boolean;
  /** The `agent_end` of a turn that no `session_stop` pass reported (`endClosedTurn` in
   * `packages/pi-legion/extensions/legion.ts`, whose map of which end reports which turn, beside
   * `reportingStopPasses`, says at which ends): `settle`'s every outcome but one, and whether
   * that one, the run's first reminder, was due. No pass can hand that reminder to the host as
   * the run's continuation, so it is not given: it is not counted, since the count moves only on
   * a reminder put in front of the worker (`stepPhaseStall`); the run is not marked as continued,
   * so the next run's first settle still continues that run; and nothing is armed for it, so the
   * activity report that follows says no reminder is due, and the daemon's silence repair is what
   * wakes the worker. */
  readonly settleClosed: (turn: TurnEnd) => Promise<boolean>;
  /** `session_switch`, `session_branch`, `session_tree`. */
  readonly sessionChanged: () => void;
  /** The phase half of the session's activity report (`src/session-activity.ts`): when the
   * reminder this session armed last is due. This is the one statement of that moment — the
   * delay each arming picks comes from the limits here, so nothing outside recomputes it.
   * `nextReminderAt` is null when no armed timer is still live: none was armed, something has
   * happened since that made it stale, which is the same generation guard the armed callback
   * applies to itself, or its timer fired and its check decided not to remind (`armReminder`). */
  readonly phaseWake: () => SessionActivityPhase;
}

/**
 * How long a due reminder waits for the daemon's answer of what this claim owes
 * (`POST /legion/v1/claims/owed`) before it reads that answer as unread (`UNREAD_CHECK`).
 * `createLegionDaemonClient` puts no deadline on its fetch, and `session_stop` is a hook the host
 * awaits, so the check bounds the read itself and aborts it at the bound. It is a constant, with
 * no setting and no switch: a value nobody measures is worse than a line somebody edits, so the
 * measurement it was sized against is written here.
 *
 * Measured on 2026-11-12. The INFRA daemon answered a cheap route (`GET /healthz`) in 4.4 ms to
 * 6.7 ms, with one first connection at 1.0 s, while its `GET /legion/v1/state` answered in 9.2 s
 * to 9.6 s (4,121,439 bytes), which is why the check reads no whole state. The owed route reads
 * the asking claim, its issue's record and its tree root's, and that issue's own phase, pull
 * request and check rows (`claimOwed` in `packages/daemon/internal/api/owed.go`, `handoffPosition`
 * in `handoff.go`), each by key, so its time does not grow with the deployment: through the real
 * handler over the test PostgreSQL, with 2,300 issues and 300 live claims seeded, 600 requests
 * answered at a median of 1.9 ms to 2.0 ms and a maximum of 9.7 ms to 25.8 ms over two runs. The
 * route has since also come to read, for the architect that owns the claim, the issues of the
 * claim's tree and their architect claims (`owningArchitect` in `owed.go`), which grow with the
 * tree and not with the deployment; that read was not part of the measurement.
 *
 * The worst answer those numbers predict is about 1.03 s: a first connection of 1.0 s, INFRA's
 * network of about 5 ms, and the route's own 26 ms. 3 s is about three times that, which leaves
 * room for a daemon whose database is busy with many turns ending at once, while a daemon that is
 * really down costs a worker's turn end 3 s, not 5 s, and stays well inside the 30 s Claude Code
 * gives the `Stop` hook that awaits it (`packages/claude-envoy/scripts/build.ts`).
 */
export const OWED_READ_BOUND_MS = 3_000;

/**
 * The listener's "no live session holds that role, and nothing was kept": a 404 whose body names
 * `unclaimed` or `holder_lapsed` (`packages/envoy/cmd/listener/api.go`). Nobody was told, so
 * `reported` stays false and the next delivered reminder publishes the same notice again, under
 * the same idempotency key, until a session holding the role takes it.
 *
 * The notice sends no `keep` field, so a listener keeps it for a role no live session holds and
 * answers 202 kept rather than this (`tellArchitect`). This 404 comes when the listener's keep
 * failed, and from a listener of an earlier release for a holder that is not live, which such a
 * listener keeps nothing for.
 *
 * It stays a debug line rather than a warning because an architect that is away is not this
 * worker's doing, and the retry is already in hand.
 */
function roleUnheld(error: unknown): boolean {
  if (!(error instanceof EnvoyApiError) || error.details.status !== 404) return false;
  let body: unknown;
  try {
    body = JSON.parse(error.details.responseBody);
  } catch {
    return false;
  }
  if (typeof body !== "object" || body === null || !("reason" in body)) return false;
  return body.reason === "unclaimed" || body.reason === "holder_lapsed";
}

/** What `claim` owes, asked through `readOwed` with the claim's own credential and bounded by
 * `ms` (`withBound` in `src/daemon-client.ts`, which also bounds the turn-end activity report).
 * The phase reminder's owed check and the stall watch's notice
 * (`pi-legion/src/stall-evidence.ts`) both ask it this way, so the two ask the same question.
 * Each catches its own failure and logs its own line, because a read that fails means something
 * different to each: the reminder reminds no one, and the notice goes to the tree's architect. */
export function readOwedWithin(
  readOwed: PhaseReminderDeps["readOwed"],
  claim: ClaimCapability,
  ms: number
): Promise<LegionOwed> {
  return withBound(
    (signal) =>
      readOwed(
        { claimToken: claim.claimToken, sessionId: claim.sessionID, secret: claim.secret },
        signal
      ),
    ms
  );
}

/** What the owed check decided, for the reminder and the architect notice that may follow it: the
 * same reminder never asks the daemon twice. `work` is the daemon's name for what is owed, which
 * only an answer that the claim owes work carries. */
type OwedCheck = { readonly reminds: false } | { readonly reminds: true; readonly work: string };

/**
 * The owed check's decision when the daemon's answer of what this claim owes could not be read:
 * the session holds no claim yet, or the read failed — the daemon unreachable, a refusal, an
 * answer the contract does not describe, or no answer inside `OWED_READ_BOUND_MS`. This is the
 * one place that choice is made. Both hosts build their reminder here (`createPhaseReminder`: Oh
 * My Pi in `packages/pi-legion/extensions/legion.ts`, Claude Code in
 * `packages/claude-envoy/src/legion-phase-hook.ts`), and neither decides it again.
 *
 * It reminds no one. A reminder sent on a read that failed goes to a role that may owe nothing:
 * on INFRA the whole-state read the reminder made before this route ran past its bound at every
 * turn end, so every finished role was reminded at every turn end (dispatch://INFRA-2746, the
 * spec's Problem). A stalled worker is still nudged, by the daemon and not by this read: the
 * silence sweep (`tellSilentPhaseWorkers`, `packages/daemon/internal/daemon/silence.go`,
 * dispatch://INFRA-3163) sends a silent phase worker its task again from the daemon's own record.
 * The decision, and the gaps it accepts, are dispatch://INFRA-2746/artifact/decisions-md. The
 * check logs the cause once per claim per hour (`FAILURE_LOG_INTERVAL_MS` in
 * `src/daemon-client.ts`), and a timer whose check ends here clears its wake, as an answer that
 * the claim owes nothing does (`armReminder`). So a failed read counts no reminder toward the
 * architect notice either.
 */
const UNREAD_CHECK: OwedCheck = { reminds: false };

/**
 * `PhaseReminderDeps.sendReminder` on Oh My Pi: one `legion-phase-reminder` custom message,
 * steered, starting a turn, and nothing returned. Oh My Pi's `pi.sendMessage` resolves only once
 * the turn it starts ends, and reports a failed send itself
 * (`extensibility/extensions/types.ts:2271-2290` and `extensions/loader.ts:408-415` of Oh My Pi
 * at `v18.18.6-sami.20261206-172929`). The runner awaits what the sender returns before it tells
 * the architect, so a sender that handed that promise on would hold the notice at the threshold
 * until the reminder's own turn had reset the count.
 */
export function ompReminderSender(pi: Pick<PiApi, "sendMessage">): (reminder: string) => void {
  return (reminder) => {
    void pi.sendMessage(
      { customType: "legion-phase-reminder", content: reminder, display: true },
      { deliverAs: "steer", triggerTurn: true }
    );
  };
}

export function createPhaseReminder(deps: PhaseReminderDeps): PhaseReminder {
  const boundMs = deps.owedBoundMs ?? OWED_READ_BOUND_MS;
  const now = deps.now ?? Date.now;
  let stall: PhaseStallState = { state: "active", count: 0 };
  let reported = false;
  let reportKey: string | undefined;
  /** Bumped by everything that makes an armed timer stale. */
  let generation = 0;
  let turnRunning = false;
  /** Whether this run already gave the host a continuation. The count cannot say so: the worker
   * is being told to call a tool in the continuation's own turn, so a `tool-call` or an `inbound`
   * puts the count back to 0 mid-run. At most one continuation per run: the run then settles,
   * the daemon sees the turn end, and the next reminder comes from the timer with its delay. */
  let continued = false;
  /** The state on each side of counting the continuation, in case the host starts no turn on it. */
  let pendingContinuation:
    | {
        readonly generation: number;
        readonly lastText: string;
        readonly uncounted: PhaseStallState;
        readonly counted: PhaseStallState;
      }
    | undefined;
  /** The head of what the worker said as its last turn settled: the architect notice quotes it,
   * and it rides the record, so a notice the resume reminder of a relaunched worker earns still
   * names what the worker said before the relaunch. */
  let lastMessage = "";
  /** The entry last saved or restored, so only a change of the recorded value is saved. */
  let recorded = "";
  /** The wake the last `armReminder` set: the moment its timer is due, and the generation it was
   * armed at, so a stale one is reported as no wake at all. The host's timer cannot be cancelled,
   * so this is dropped by the same guard the callback is. */
  let armed: { readonly at: number; readonly generation: number } | undefined;
  /** The architect claim the newest owed answer that named one says owns this claim
   * (`LegionOwed.architect`), which the architect notice goes to; undefined until an answer has
   * named one, when the notice goes to the tree's architect. */
  let owner: string | undefined;
  /** Whether the owed check may log a failed read now, by the claim token it was about; `""` keys
   * a check that found no claim. One line per claim per hour: a worker ends many turns in an
   * hour, and each turn end can read (`createFailureLogGate`, `src/daemon-client.ts`). */
  const mayLogUnread = createFailureLogGate(now);

  const entryOf = (): PhaseStallEntry => ({
    // The machine's own wait that the record does not hold (`recordedPhaseStall`): a session
    // restores a record only after a relaunch, which is the round that wait belonged to ending.
    state: recordedPhaseStall(stall.state),
    count: stall.count,
    reported,
    ...(reportKey === undefined ? {} : { reportKey }),
    ...(lastMessage === "" ? {} : { lastMessage }),
  });

  const writeEntry = (): void => {
    const entry = entryOf();
    const written = JSON.stringify(entry);
    if (written === recorded) return;
    recorded = written;
    deps.saveEntry(entry);
  };
  recorded = JSON.stringify(entryOf());

  const advance = (input: PhaseStallInput): boolean => {
    const step = stepPhaseStall(stall, input);
    stall = step.state;
    // A count back at zero is a worker that has done something: the next run of reminders reports
    // afresh, under a key of its own.
    if (stall.count === 0) {
      reported = false;
      reportKey = undefined;
    }
    writeEntry();
    return step.remind === true;
  };

  /** One warn line for a failed read of `claim`'s answer, naming `cause`, unless such a line was
   * written for the same claim less than `FAILURE_LOG_INTERVAL_MS` ago. */
  const logUnread = (claim: ClaimCapability | undefined, cause: string): void => {
    if (!mayLogUnread(claim?.claimToken ?? "")) return;
    deps.log.warn(
      "legion: the daemon did not say what this claim owes; no reminder is sent",
      claim === undefined ? { cause } : { claimToken: claim.claimToken, issue: claim.issue, cause }
    );
  };

  /**
   * What this session's claim owes, asked of the daemon and bounded. The reminder is dropped when
   * the daemon answers that the claim owes nothing — a worker whose phase has finished, whether
   * through the tool, from the shell, or by a move of the issue it did not make, and a claim the
   * daemon has failed, which is the daemon's own word that this process is finished: a claim the
   * daemon failed runs no further turn in this process — its retry relaunches this session in a
   * new process, or starts a new session once the daemon's `forgetSession` (its supervise package)
   * has dropped this one — and a reminder written now reaches nobody who can act on it. That is
   * what ends the reminding of a session whose provider refuses a turn with a status that cannot
   * clear (dispatch://INFRA-4508); a refusal that can clear fails no claim, so its reminders keep
   * their pace. An architect's claim owes nothing by the daemon's own rule, since it works no phase
   * of its own (`claimOwed` in `packages/daemon/internal/api/owed.go` answers it without a read), so
   * that answer is given here and nothing is asked. An answer that could not be read is
   * `UNREAD_CHECK`: it reminds no one, and its cause goes to the log (`logUnread`). The cause of a
   * read past the bound is `withBound`'s, `no answer within 3000ms`.
   */
  const owedCheck = async (): Promise<OwedCheck> => {
    const claim = deps.claim();
    if (claim === undefined) {
      logUnread(undefined, "no claim yet");
      return UNREAD_CHECK;
    }
    if (claim.role === "architect") {
      deps.log.debug("legion: an architect's claim owes no phase's work; no reminder is sent", {
        issue: claim.issue,
      });
      return { reminds: false };
    }
    let answer: LegionOwed;
    try {
      answer = await readOwedWithin(deps.readOwed, claim, boundMs);
    } catch (error) {
      logUnread(claim, messageFor(error));
      return UNREAD_CHECK;
    }
    // The architect the daemon names as the claim's owner is kept from every answer that names
    // one, owed or not, so the notice a later reminder earns reaches it even when that
    // reminder's own answer names none.
    if (answer.architect !== undefined) owner = answer.architect;
    if (!answer.owes) {
      deps.log.debug("legion: the daemon says this claim owes nothing; no reminder is sent", {
        issue: claim.issue,
        role: claim.role,
      });
      return { reminds: false };
    }
    return { reminds: true, work: answer.work };
  };

  /** Whether the run has reached the threshold and its architect has not been told yet. */
  const architectDue = (): boolean => !reported && stall.count >= deps.limits.architectAfter;

  /**
   * D6: one Envoy message to the architect that owns this worker, when a delivered reminder
   * brought the count to the threshold. It names the work the daemon answered was owed, as the
   * reminder did: only a check that read that answer delivers a reminder (`UNREAD_CHECK`), so
   * every reminder the count holds named work. `reportKey` is minted at the first attempt of a
   * run of reminders and kept until the count resets, so a publish that timed out after the
   * listener accepted it is not delivered twice, and a failure leaves `reported` false for the
   * next reminder to try again. A kept answer from a listener that names no `keptUntil` clears it
   * early, so the next attempt mints a new one (below). The key also names the run an acceptance
   * belongs to: one that lands after the run ended acknowledges nothing.
   */
  const tellArchitect = async (work: string): Promise<void> => {
    // A run whose claim has ended builds no publisher: its first build can run Envoy's token
    // command, which would trade a broker token for a notice that is not sent.
    if (deps.claim() === undefined) return;
    // The worker's own turn may end the run, or its claim may end, while the publisher is built.
    // What is read after it is the run as it stands, which may need no notice any more.
    const publish = await deps.publisher();
    if (!architectDue()) return;
    const claim = deps.claim();
    if (claim === undefined) return;
    if (publish === undefined) {
      deps.log.debug("legion: Envoy is off for this session; the architect is not told", {
        issue: claim.issue,
        reminders: stall.count,
      });
      return;
    }
    reportKey ??= randomUUID();
    const key = reportKey;
    writeEntry();
    const reminders = stall.count;
    try {
      // The architect the daemon named as this claim's owner in its newest owed answer that named
      // one: the issue's own architect while its claim holds its role, else the nearest one above
      // it, else the tree root's. Before any answer has named one, the tree's architect, named
      // from the claim's tree and LEGION_PROJECT as the daemon names that role.
      const topic = roleTopic(owner ?? roleToken(deps.project ?? "", claim.tree, "architect"));
      const answer = await publish({
        topic,
        message:
          `The ${claim.role} of ${claim.issue} has let ${reminders} reminders go unanswered: ` +
          `its turns keep ending with ${work} still owed, and nothing it does clears the ` +
          `reminder. What it last said was: ${lastMessage}`,
        // The listener refuses an object here: the facts travel as a JSON string.
        payload: JSON.stringify({
          issue: claim.issue,
          role: claim.role,
          work,
          reminders,
          lastMessage,
        }),
        idempotencyKey: key,
        sourceSessionID: claim.sessionID,
      });
      // The publish has no deadline of its own, so the worker's own turn may have reset the count
      // while it was in flight, and a later run may have begun. That run has a key of its own, or
      // none yet: this acceptance is not its notice.
      if (reportKey !== key) return;
      // Another sender's message already holds the key, so the listener stored nothing and told
      // no architect: the key is cleared, so the next attempt mints a new one.
      if ("keyTaken" in answer) {
        reportKey = undefined;
        writeEntry();
        deps.log.warn(
          "legion: another sender's message holds the architect notice's key; telling it again later",
          {
            issue: claim.issue,
            reminders,
            event_id: answer.keyTaken.eventId,
          }
        );
        return;
      }
      // A kept answer (202, `PublishResult.kept`) means that no live session holds the architect
      // role: the listener kept the notice on the role's kept lane for the next session that holds
      // the role live, and its wake report can bring a released architect back. That has told no
      // architect yet, and a copy no session takes in its hour is dropped, so the run's next
      // reminder publishes the notice again. A listener that names `keptUntil` answers a repeat of
      // the key with the copy it still holds, or keeps a new copy once the first one has been
      // forwarded or its hour has ended, so the key stays. A listener of an earlier release names
      // no time and answers a repeat inside its stream's duplicate window as the first copy, which
      // it may have dropped already: the key is cleared, so the next attempt mints a new one.
      if (answer.kept === true) {
        if (answer.keptUntil === undefined) {
          reportKey = undefined;
          writeEntry();
        }
        deps.log.debug("legion: the listener kept the architect notice; telling it again later", {
          issue: claim.issue,
          reminders,
        });
        return;
      }
      reported = true;
      writeEntry();
    } catch (error) {
      if (roleUnheld(error)) {
        deps.log.debug("legion: no session holds the architect role; telling it again later", {
          issue: claim.issue,
          reminders,
        });
        return;
      }
      // Any other failure — a 5xx, a 400 or 403, a timeout — leaves `reported` false too, and the
      // next delivered reminder of this run publishes again under the same key. This departs from
      // the spec's "logged and dropped" on purpose: the one key makes the retry safe against a
      // publish the listener did accept, and a listener that is failing is exactly when the
      // architect most needs telling.
      deps.log.warn("legion: the architect was not told its worker is stalled", {
        issue: claim.issue,
        reminders,
        error: messageFor(error),
      });
    }
  };

  /** A reminder that started no turn counts for nothing, unless the state already moved on.
   * If hidden prompt setup throws, `AgentSession.#promptQueuedHiddenNextTurnMessages` restores
   * its queue. `#maybeFinishDeferredAgentEnd` clears the `session-stop-continuation` entries
   * before it publishes the terminal end of a dropped continuation. */
  const uncountReminder = (counted: PhaseStallState, uncounted: PhaseStallState): void => {
    if (stall !== counted) return;
    stall = uncounted;
    writeEntry();
  };

  const deliver = async (lastText: string, work: string): Promise<void> => {
    // Counted before it is sent, so a reminder the worker was given is never uncounted: a host
    // whose turn starts inside `sendReminder` saves the count before the turn can move it.
    const uncounted = stall;
    advance({ kind: "reminded" });
    const counted = stall;
    generation += 1;
    const sentAt = generation;
    try {
      await deps.sendReminder(reminderText(lastText, work));
    } catch (error) {
      deps.log.warn("legion: a phase reminder did not reach this worker; it comes again later", {
        error: messageFor(error),
      });
      // No turn starts on it, so no settle arms the next one: this does, under the usual guard.
      // A turn that started arms its own when it settles.
      uncountReminder(counted, uncounted);
      if (generation === sentAt) armReminder(lastText, deps.limits.reminderMs);
      return;
    }
    if (!architectDue()) return;
    await tellArchitect(work);
  };

  /**
   * D4: the one guard. A timer fires only while nothing has happened since it was armed, no turn
   * is running, and the daemon answers that the claim owes work. The check awaits the daemon, so
   * the generation and the turn are read again after it: whatever happened meanwhile owns the wake
   * now, and a timer it armed stays live. `lastText` is what the worker said as the turn that
   * armed it settled, which decides whether the reminder leads with the tool call written as text.
   *
   * A check that decides not to remind — the daemon answers that the claim owes nothing, or the
   * read failed (`UNREAD_CHECK`) — sends nothing and arms nothing, and it clears the wake: it
   * bumps `generation`, so `phaseWake` answers `nextReminderAt: null`, and it asks the host to
   * report that (`wakeChanged`), as the host's own rules let it, since no turn starts whose
   * settle would. No timer of this session is left to remind at that wake, and a reported wake
   * that is due and past holds the issue's pod from its idle release while the claim owes its
   * phase (`IdleHoldReminder`, `packages/daemon/internal/workflow/idle.go`), so a wake left
   * reported after a read that failed would hold the pod with no reminder coming. The daemon holds
   * no pod on a past-due wake of a claim that owes nothing either: its idle release holds a pod for
   * a reminder only of a claim that owes its phase (`record.PhaseOwed`, read in `IdleRelease`),
   * since no reminder comes to a claim that owes nothing and the silence sweep passes over a role
   * whose completion the record holds (`PhaseWorkerOwedTurn`, `workflow/effects.go`). A cleared
   * wake holds no pod, and `ReportExplainsQuiet` (`workflow/effects.go`) then answers false, so
   * the sweep still sends a worker that owes its phase its task. A timer armed again on a failed
   * read would report a wake in the future, which the sweep reads as a reason for the quiet (D3 of
   * dispatch://INFRA-2746/artifact/plan-md). When a timer is armed does not change: a wake armed
   * before any answer was read stands until its timer fires and reads one.
   */
  const armReminder = (lastText: string, delayMs: number): void => {
    pendingContinuation = undefined;
    const armedAt = generation;
    armed = { at: now() + delayMs, generation: armedAt };
    deps.armTimer(async () => {
      if (generation !== armedAt || turnRunning) return;
      const check = await owedCheck();
      if (generation !== armedAt || turnRunning) return;
      if (!check.reminds) {
        generation += 1;
        deps.wakeChanged();
        return;
      }
      await deliver(lastText, check.work);
    }, delayMs);
  };

  /**
   * The settle `settle` and `settleClosed` share: every outcome of a turn's end but the run's
   * first reminder is decided here in full, and that one is answered, as the text the owed check
   * found due, for the caller to give or to drop. Nothing here counts it, marks the run as
   * continued or arms a timer for it: `settle` does the first two once it hands the reminder to
   * the host, and `settleClosed`, which cannot hand it to anyone, does none of them.
   */
  const settleTurn = async (turn: TurnEnd): Promise<string | undefined> => {
    turnRunning = false;
    pendingContinuation = undefined;
    generation += 1;
    if (turn.kind === "refused") {
      // The provider refused this turn, so the worker read nothing and said nothing: the state
      // stands, and this settle returns no continuation, because the host would turn it into
      // one more turn at once and the provider would refuse that one too. One timer is armed
      // all the same: the task the refused turn carried ended with it, and nothing else would
      // wake this worker, so a single transient refusal would leave its issue idle. What ends
      // the reminders is the daemon failing the claim, after which the owed check the timer
      // runs reads that the claim owes nothing and drops the reminder: the daemon judges a
      // reminder's own turn, which no prompt of its ran, from its turn-outcome report, as it
      // judges a prompt's turn from that prompt's result (dispatch://INFRA-4508), so a refusal
      // whose status cannot clear (a 4xx other than 401, 403, 408 and 429), or whose report
      // carries `code: "cyber_policy"` (Oh My Pi's own class for OpenAI's cyber-policy refusal,
      // whatever the status), fails the claim at once and holds the issue for its architect,
      // and the next reminder is dropped. Any other refusal, or one whose report carries no
      // status and no code, fails nothing, so the reminders keep this pace for as long as the
      // provider refuses — the whole of dispatch://INFRA-264 — and the daemon sends the
      // `provider-errors` notice once when the worker's turns that ended in a provider error,
      // reminders' and prompts' alike, reach six in a row (`providerErrorRunReached` in the
      // daemon says to whom).
      advance(turn);
      continued = false;
      armReminder("", deps.limits.reminderMs);
      return undefined;
    }
    const text = turn.lastAssistantText;
    lastMessage = text.slice(0, LAST_MESSAGE_LIMIT);
    const before = stall.count;
    const remind = advance(turn);
    // Every outcome but the continuation ends the run here, so the next one may continue again.

    // Neither wait earns a reminder now. The wait a `ready_for_update` answer created is the
    // daemon's to end, so nothing is armed in it: the round replaces the pod, and the task it
    // held behind the round reaches the worker in the process that comes back on the new pod,
    // while a reminder steered in meanwhile starts a turn of work the replacement throws away,
    // and before the round's bound a running turn holds that replacement back (`awaiting-update`
    // in `./phase-stall`). The machine sends no reminder into a quiet wait either, so the timer
    // carries the one this settling message earned, for when the wait has been long enough.
    if (!remind) {
      continued = false;
      if (stall.state === "waiting") armReminder(text, deps.limits.waitingMs);
      return undefined;
    }
    // The continuation is the first reminder of a run and the only one of it: the worker has
    // been reminded already (`before`) or has had this run's continuation (`continued`), and
    // the reminder comes from a timer instead. The run then settles, the daemon sees the turn
    // end, and the next reminder comes with its delay.
    if (before !== 0 || continued) {
      continued = false;
      armReminder(text, deps.limits.reminderMs);
      return undefined;
    }
    const check = await owedCheck();
    if (!check.reminds) {
      continued = false;
      return undefined;
    }
    return reminderText(text, check.work);
  };

  return {
    restore: (entry) => {
      stall =
        entry === undefined
          ? { state: "active", count: 0 }
          : { state: entry.state, count: entry.count };
      // The run of reminders the restored count belongs to keeps its notice: a relaunch mid-run
      // neither repeats one the listener accepted nor mints a second key for one it refused. No
      // record holds `awaiting-update` (`recordedPhaseStall`): the relaunch this session resumed
      // on is the update round ending, so a restored `waiting` is a WAITING reply's, which the
      // reminder times out as it always did.
      reported = entry?.reported ?? false;
      reportKey = entry?.reportKey;
      lastMessage = entry?.lastMessage ?? "";
      recorded = JSON.stringify(entryOf());
    },
    armResumeReminder: () => {
      armReminder("", deps.limits.resumeMs);
    },
    turnStarted: () => {
      generation += 1;
      turnRunning = true;
    },
    apply: (input) => {
      advance(input);
    },
    settle: async (turn) => {
      const reminder = await settleTurn(turn);
      if (reminder === undefined) return undefined;
      const uncounted = stall;
      advance({ kind: "reminded" });
      generation += 1;
      continued = true;
      // `settleTurn` answers a reminder only for a turn that is not refused.
      const lastText = turn.kind === "refused" ? "" : turn.lastAssistantText;
      pendingContinuation = { generation, lastText, uncounted, counted: stall };
      return reminder;
    },
    continuationDropped: () => {
      const pending = pendingContinuation;
      pendingContinuation = undefined;
      if (pending === undefined || pending.generation !== generation) return false;
      uncountReminder(pending.counted, pending.uncounted);
      continued = false;
      armReminder(pending.lastText, deps.limits.reminderMs);
      return true;
    },
    settleClosed: async (turn) => (await settleTurn(turn)) !== undefined,
    sessionChanged: () => {
      generation += 1;
    },
    phaseWake: () => {
      if (armed === undefined || armed.generation !== generation) {
        return { nextReminderAt: null };
      }
      return { nextReminderAt: new Date(armed.at).toISOString() };
    },
  };
}
