import { randomUUID } from "node:crypto";
import path from "node:path";
import { daemonContract } from "@legion/contracts/daemon-contract";
import { activeDispatchSettings } from "@legion/envoy-client/dispatch-config";
import { DispatchClient } from "@legion/envoy-client/dispatch-http";
import { sessionDirectory as dispatchSessionDirectory } from "@legion/envoy-client/dispatch-session-directory";
import { writeSessionTitle } from "@legion/envoy-client/dispatch-session-state";
import { messageFor } from "@legion/envoy-client/errors";
import {
  sessionConfigFile,
  sessionDispatchSettings,
  sessionEnvoySettings,
} from "@legion/envoy-client/session-settings";
import { createEnvoyClient } from "@legion/envoy-client/transport";
import {
  createFailureLogGate,
  createLegionDaemonClient,
  type LegionDaemonClient,
} from "@legion/pi-shared/daemon-client";
import { currentSessionID } from "@legion/pi-shared/dispatch-session-id";
import { findPushedBranchHead, paneHandoffReport } from "@legion/pi-shared/handoff-record";
import { matchInjectedUserTurn } from "@legion/pi-shared/injected-user-turns";
import {
  ENVOY_PLUGIN_INTERFACE_VERSION,
  LEGACY_LEGION_LOADED_KEY,
  LEGION_PLUGIN_LOADED_KEY,
  readEnvoyPluginInterface,
} from "@legion/pi-shared/interface";
import {
  createPhaseReminder,
  type EnvoyPublish,
  OWED_READ_BOUND_MS,
  ompReminderSender,
} from "@legion/pi-shared/phase-reminder";
import {
  assistantRanTool,
  isInbound,
  PHASE_STALL_ENTRY,
  restorePhaseStallEntry,
  turnEndOf,
} from "@legion/pi-shared/phase-stall";
import type {
  AgentEndEvent,
  CommandContext,
  PiApi,
  SessionContext,
  SessionStopEventResult,
} from "@legion/pi-shared/pi-types";
import { legionRoleClaimBridge } from "@legion/pi-shared/role-claim-bridge";
import {
  asyncJobKinds,
  reportActivityBetweenTurns,
  reportActivityWithin,
  type SessionActivityReport,
  sameSessionActivity,
  sessionActivity,
  sessionActivityRequest,
} from "@legion/pi-shared/session-activity";
import { stallLimits, stallSweepMs } from "@legion/pi-shared/stall-limits";
import {
  createStallWatchdog,
  type StallWatchdog,
  type StallWatchdogProcesses,
} from "@legion/pi-shared/stall-watchdog";
import { clearStartupTurn } from "@legion/pi-shared/startup-turn";
import { subagentSessionCheck } from "@legion/pi-shared/subagent-session";
import { logger } from "@oh-my-pi/pi-utils";
import pkg from "../package.json";
import {
  type CapabilityBudgets,
  type CapabilityHost,
  measureCapabilities,
  ompCapabilityHost,
} from "../src/capability-report";
import {
  CAPABILITY_SEND_TIMEOUT_MS,
  type CapabilitySchedule,
  createCapabilitySchedule,
} from "../src/capability-schedule";
import { createClaimSession } from "../src/claim-session";
import { classifySession, type LegionSessionKind, requiredEnvironment } from "../src/classify";
import { createControllerSession } from "../src/controller-session";
import { ompHostStop } from "../src/host-stop";
import { createModelFallback } from "../src/model-fallback";
import { applySessionTitle, legionSessionTitle } from "../src/session-title";
import { controllerProcess, daemonLaunchedController } from "../src/slack-channels";
import { createStallAborter } from "../src/stall-abort";
import { createStallTeller } from "../src/stall-evidence";
import { createStallExits } from "../src/stall-exits";
import { createStallProcesses, type StallProcessesDeps } from "../src/stall-recovery";
import { createLegionTool } from "../src/tools";
import { createTurnOutcomeReporter } from "../src/turn-outcome";
import {
  branchHoldsWorkspaceRecreatedNotice,
  type WorkspaceRecreatedNotice,
  withoutRepeatedWorkspaceRecreatedNotice,
  workspaceRecreatedMessage,
  workspaceRecreatedNotice,
} from "../src/workspace-recreated";

/** What Dispatch requests this plugin makes name it as: the program and the release it
 *  ships in. */
const PI_LEGION_USER_AGENT = `pi-legion/${pkg.version}`;

// The daemon API contract this build speaks, read once as the module loads (`daemonContract`):
// the manifest of the module this process loaded names it once a pack has written it, and a
// checkout's own fixtures decide it for a plugin run from the checkout. A bundle installed with
// neither refuses to load here rather than speak a number it guessed.
const PLUGIN_CONTRACT = daemonContract(pkg, import.meta.dir);

// Fatal bootstrap failures call this instead of `process.exit` directly, so a
// test can substitute a throwing stand-in without killing the test runner. The stall watch's
// last step reaches this same seam, since that exit is the one the daemon reads as a death.
// Production callers never override it.
let exitProcess: (code: number) => never = (code) => process.exit(code) as never;
export function setLegionBootstrapExitForTests(hook: (code: number) => never): void {
  exitProcess = hook;
}

// The process table the stall watch reads its evidence from and ends a stuck call's processes
// through (`src/stall-recovery.ts`): this machine's own `/proc` and `process.kill`. A test
// substitutes a fake, since the production one reads the live tree of whatever machine the test
// runs on and ends what it finds there.
let stallProcessHost: (deps: StallProcessesDeps) => StallWatchdogProcesses = createStallProcesses;
export function setLegionStallProcessesForTests(
  host: ((deps: StallProcessesDeps) => StallWatchdogProcesses) | undefined
): void {
  stallProcessHost = host ?? createStallProcesses;
}

// The host the claim session's capability report measures through: Oh My Pi's own modules and
// the pane's `dispatch` and `gh`. A test substitutes a fake, since the production host reaches
// modules that exist only inside Oh My Pi's bundle and runs the pane's commands.
let capabilityHost: () => CapabilityHost = ompCapabilityHost;
export function setLegionCapabilityHostForTests(host: () => CapabilityHost): void {
  capabilityHost = host;
}

// The budgets the capability measurement runs under. Production never sets this, so
// `measureCapabilities` keeps its own 8 s per check and 10 s per report; a test sets a short pair,
// since one row that fails on its own budget would otherwise cost 8 s, past Bun's 5 s default for
// a single test.
let capabilityBudgets: CapabilityBudgets | undefined;
export function setLegionCapabilityBudgetsForTests(budgets: CapabilityBudgets | undefined): void {
  capabilityBudgets = budgets;
}

// The bound on one `claims/ready` the capability schedule sends. Production never sets this, so
// the send keeps `CAPABILITY_SEND_TIMEOUT_MS`, the real 10 s; a test sets a short one, since a
// send the daemon never answers would otherwise hold its tick for 10 s, past Bun's 5 s default
// for a single test.
let capabilitySendTimeoutMs = CAPABILITY_SEND_TIMEOUT_MS;
export function setLegionCapabilitySendTimeoutForTests(ms: number | undefined): void {
  capabilitySendTimeoutMs = ms ?? CAPABILITY_SEND_TIMEOUT_MS;
}

async function persistedTranscript(
  context: CommandContext | SessionContext
): Promise<{ readonly sessionFile: string; readonly agentId: string }> {
  await context.sessionManager.ensureOnDisk();
  const sessionFile = context.sessionManager.getSessionFile();
  if (!sessionFile?.endsWith(".jsonl")) {
    throw new Error("Legion session must have a persisted transcript");
  }
  const agentId = path.basename(sessionFile, ".jsonl");
  if (!agentId) throw new Error("Legion session transcript has no agent id");
  return { sessionFile, agentId };
}

/**
 * Why this Legion entry cannot run in this process, or undefined when it can. Legion claims roles
 * and reads deliveries through the interface the Envoy plugin publishes
 * (`@legion/pi-shared/interface`), so a process without `@sjawhar/pi-envoy`, or with one that
 * speaks another interface version, has nothing to claim through; and the pre-split
 * `@sjawhar/pi-legion-envoy` still installed beside this plugin would run a second Legion entry
 * against the same pane. The sentence names the remedy, since the daemon's boot log and the
 * operator's own session are where it lands.
 */
function envoyPluginRefusal(): string | undefined {
  const legacy = (globalThis as Record<symbol, unknown>)[LEGACY_LEGION_LOADED_KEY];
  if (legacy !== undefined) {
    const where = typeof legacy === "string" ? ` from ${legacy}` : "";
    return `Legion plugin at ${import.meta.url} found the pre-split @sjawhar/pi-legion-envoy loaded${where}; uninstall @sjawhar/pi-legion-envoy (omp plugin uninstall @sjawhar/pi-legion-envoy) and keep @sjawhar/pi-envoy beside @sjawhar/pi-legion`;
  }
  const reading = readEnvoyPluginInterface();
  switch (reading.kind) {
    case "present":
      return undefined;
    case "absent":
      return `Legion plugin at ${import.meta.url} needs @sjawhar/pi-envoy at interface version ${ENVOY_PLUGIN_INTERFACE_VERSION}, found none; install @sjawhar/pi-envoy beside @sjawhar/pi-legion`;
    case "mismatch":
      return `Legion plugin at ${import.meta.url} needs @sjawhar/pi-envoy at interface version ${reading.expected}, found version ${reading.found} from ${reading.from}; install the @sjawhar/pi-envoy released with this @sjawhar/pi-legion`;
  }
}

export default function legionExtension(pi: PiApi): void {
  // One instance per session (a `task` subagent gets its own); the id tells them apart in the log.
  const instance = randomUUID().slice(0, 8);
  logger.debug("extension instance loaded", { extension: import.meta.url, instance });
  // Read by the daemon's boot gate to prove this extension actually loaded from an ambient
  // installed-plugin discovery -- not just that a manifest file exists, which stays true even when
  // the plugin is disabled or unregistered in OMP's own plugin registry -- and which interface
  // version it speaks.
  (globalThis as Record<symbol, unknown>)[LEGION_PLUGIN_LOADED_KEY] = {
    from: import.meta.url,
    envoyInterface: ENVOY_PLUGIN_INTERFACE_VERSION,
  };
  // Whether this is the daemon-launched controller, whose Slack subscriptions its role owns, and
  // whether it is a controller of either launch form, whose watched workflows' topics its role
  // owns: the Envoy entry's recovery of a resumed session's registered interests then drops every
  // such topic before it restores the rest. Set here, at load, because that recovery runs in the
  // Envoy entry's session_start, before this entry's claim.
  if (daemonLaunchedController(process.env)) {
    legionRoleClaimBridge().slackRoleOwned = true;
  }
  if (controllerProcess(process.env)) legionRoleClaimBridge().watchedWorkflowsRoleOwned = true;

  // Gates session_start and the session-change re-claim below, one call per hook; its settled
  // answer is kept, so it runs once per session.
  const checkSubagentSession = subagentSessionCheck();

  // The endless phase reminder (src/phase-stall.ts, src/phase-reminder.ts). It runs only in a
  // session holding a claim for its own id with a phase role, so never in an architect (a root or
  // a sub-architect), the controller (whose claim lives in controllerSession), a session with no
  // Legion environment, or a `task` subagent (whose instance returns at checkSubagentSession
  // before any capability exists). Restored from the transcript at session_start and appended to
  // it on every change.
  //
  // The runner's timers fire outside every hook, so the pane's own session context is kept here
  // (`paneContext`, set at session_start and after every session change): the timers are armed
  // on it, and the owed check they run reads the claim of the session it is on (`paneClaim`). One
  // Oh My Pi process holds one claim for its whole life, and this is the session that claim is on.
  let paneContext: SessionContext | undefined;
  const phaseWorkerSession = (context: SessionContext): boolean => {
    const role = claimSession.capability(context.sessionManager.getSessionId())?.role;
    return role !== undefined && role !== "architect";
  };
  // An architect whose own issue stands in accepting is the owner of that acceptance: its session
  // arms the phase reminder after a `WAITING` answer, as a phase worker's does, so its activity
  // report holds the time of its next reminder (`nextReminderAt`), which the daemon reads before it
  // tells the owner its acceptance again. The
  // daemon's record of the claim's own issue says whether it stands there, read at each turn end
  // of an architect (`readOwnerAccepting`) within the owed read's bound; a read that fails counts
  // as no acceptance. At every other place an architect's report holds no such time. The owed
  // check answers that an architect owes nothing, so no reminder is sent to it: the reminder's one
  // use here is the time it reports.
  let ownerAccepting = false;
  const readOwnerAccepting = async (context: SessionContext): Promise<boolean> => {
    const claim = claimSession.capability(context.sessionManager.getSessionId());
    if (claim === undefined || claim.role !== "architect") return false;
    try {
      const record = await roleDaemon().record(claim.issue, {
        signal: AbortSignal.timeout(OWED_READ_BOUND_MS),
      });
      return record?.phase === "accepting";
    } catch {
      return false;
    }
  };
  // remindedSession is a session whose phase reminder runs: a phase worker's, and an architect's
  // while its own issue stands in accepting (`ownerAccepting`). Each input of the reminder (a turn
  // start, an inbound message, a tool call, an answered update) and its report read this one
  // rule, so an architect's reminder sees the turns that follow its `WAITING` answer, as a
  // worker's does, and stops waiting when one of them works.
  const remindedSession = (context: SessionContext): boolean => {
    if (phaseWorkerSession(context)) return true;
    const claim = claimSession.capability(context.sessionManager.getSessionId());
    return ownerAccepting && claim?.role === "architect";
  };
  // Every Legion role records a provider's content filter that refuses its turn with Oh My Pi
  // (INFRA-956 R1), the architect and the controller included, so the model fallback gates on the
  // session holding a Legion claim of any kind rather than on `phaseWorkerSession`, which
  // excludes an architect and serves the phase reminder alone.
  const legionClaimSession = (context: CommandContext | SessionContext): boolean => {
    const sessionID = context.sessionManager.getSessionId();
    return (
      claimSession.capability(sessionID) !== undefined ||
      controllerSession.isClaimedSession(sessionID)
    );
  };
  // A `task` subagent is its own session, whose failures Oh My Pi records as its own, and a
  // session with no claim is nobody's Legion role; the subagent check is the same one
  // session_start asks, so it is settled by the time any of these hooks runs.
  const modelFallbackSession = async (context: SessionContext): Promise<boolean> =>
    !(await checkSubagentSession(context)) && legionClaimSession(context);
  // The claim this pane holds, read live from whatever session the pane is on: the reminder's
  // notice, the stall watch's evidence and its owner's notice each name it.
  const paneClaim = () =>
    paneContext === undefined
      ? undefined
      : claimSession.capability(paneContext.sessionManager.getSessionId());
  // The numbers both watches of this entry run on (`@legion/pi-shared/stall-limits`), read once
  // at load: the reminder's thresholds, and the stall watch's grace over a call's own declared
  // deadline, its bound for a call no deadline judges, and the gap between its steps.
  const limits = stallLimits(process.env, logger, process.env.LEGION_ROLE);
  // The Envoy listener this entry's own notices go to — the architect's reminder notice, and the
  // stall watch's notice of a stuck call — built once and only when a notice is due: this entry
  // reaches no listener of its own otherwise. Envoy off for the session leaves it undefined, and
  // the reminder keeps coming without a notice. The build is kept as it starts, so two notices
  // due together wait for one; a build that failed is dropped, and the next notice tries again.
  let noticePublisher: Promise<EnvoyPublish | undefined> | undefined;
  const publisher = (): Promise<EnvoyPublish | undefined> => {
    noticePublisher ??= sessionEnvoySettings(sessionConfigFile("omp", process.env), process.env, {
      cwd: process.cwd(),
      nats: false,
      session: currentSessionID,
    })
      .then((envoy) =>
        envoy.enabled
          ? createEnvoyClient({ baseUrl: envoy.url, credential: envoy.credential, fetch }).publish
          : undefined
      )
      .catch((error: unknown) => {
        noticePublisher = undefined;
        throw error;
      });
    return noticePublisher;
  };
  const phaseReminder = createPhaseReminder({
    // Sends the reminder and returns nothing: Oh My Pi's `pi.sendMessage` resolves only once the
    // reminder's turn ends, and the architect's notice at the threshold must not wait for it.
    sendReminder: ompReminderSender(pi),
    armTimer: (callback, delayMs) => paneContext?.setTimeout(callback, delayMs),
    saveEntry: (entry) => pi.appendEntry(PHASE_STALL_ENTRY, entry),
    claim: paneClaim,
    readOwed: (input, signal) => roleDaemon().owed(input, { signal }),
    // A timer whose check decided not to remind has cleared the wake, and no turn starts whose
    // `session_stop` would report it, so the pane reports as the 5 s interval does: a report
    // between turns, sent only when its content changed. It has changed from the wake the last
    // report carried, so the report goes at once, unless a report between turns is still open:
    // then `reportActivity` returns and nothing goes, and the change goes with the first 5 s
    // reading after that report ends, or with a turn's `session_stop` report if one comes first.
    // A report the daemon already holds is not sent twice. The rule that sends a report at every
    // settle whatever it says is the daemon's, which releases no claim whose last report is older
    // than its last turn, and a timer is no turn.
    wakeChanged: () => {
      if (paneContext !== undefined) void reportActivity(paneContext, { turnEnd: false });
    },
    publisher,
    project: process.env.LEGION_PROJECT,
    limits,
    log: logger,
  });

  // The model fallback (src/model-fallback.ts): a content filter the host left where it is, which
  // the plugin records with Oh My Pi as a failure of the model that served the turn. Oh My Pi's
  // router keeps every cooldown and chooses every route; the plugin keeps no clock, no deadline
  // and no record of its own, and sets no model.
  const modelFallback = createModelFallback({ log: logger });

  // The host's own classifier of a `cyber_policy` refusal, read as a string-literal import when
  // the first refusal comes, since the module exists only inside Oh My Pi and `bun test` has no
  // loader for it. The turn-outcome reporter classes with it.
  const cyberPolicyRefusal = async (message: unknown): Promise<boolean> =>
    (await import("@oh-my-pi/pi-ai/error")).isCyberPolicyRefusal(message);

  /**
   * INFRA-945: what this pane is doing, which the daemon reads to decide whether its issue pod
   * may be released. A report is sent at every settle, change or no change — the daemon releases
   * no claim whose last report predates its last turn, so a quiet turn that sent nothing would
   * hold the pod for ever — and between turns only when the report's content changes.
   *
   * Oh My Pi fires no event for background work, so what it is running is read rather than
   * waited for: `SESSION_ACTIVITY_PERIOD_MS` apart, the host's own managed interval reads
   * `ctx.getAsyncJobSnapshot()`, which is an in-memory look at this session's own job manager,
   * and compares the report it builds with the last one sent. Nothing leaves the pane unless
   * that content changed, so the cost between turns is one object comparison, and five seconds
   * bounds how stale the daemon's view of a job that just started can be against a release rule
   * measured in minutes.
   *
   * The turn-end report is sent under `ACTIVITY_REPORT_BOUND_MS` (`reportActivityWithin`), because
   * `session_stop` awaits it: a daemon that does not answer holds the turn end here for at most
   * 3 s, so the handler stays inside Oh My Pi's 30 s limit. The `agent_end` path uses the same
   * bound so a report the host does not await still cannot wait indefinitely. The turn-end report
   * goes whether or not a report sent between turns is still open: the store keeps the newest
   * report by its `at` (`PutClaimActivity`, `packages/daemon/internal/store/claims.go`), so a
   * report that lands late after a newer one changes nothing.
   *
   * No handler waits for a report sent between turns, the reading's or the one after a timer
   * clears the reminder wake (`wakeChanged`), so it is sent under `ACTIVITY_BETWEEN_TURNS_BOUND_MS`
   * (`reportActivityBetweenTurns`), and one at a time: while one is open, no other is sent. A
   * report the 3 s bound cut off between turns would be cut off again at every 5 s reading while
   * the daemon stays slow, so none would land, and the daemon would log one warn line for each
   * write cut off (`logRequestFailure`, `packages/daemon/internal/api/server.go`). So a slow
   * daemon gets one request, which lands late, and the first reading after it ends sends what has
   * changed since.
   *
   * A failed report is not what the daemon holds, so the next reading sends again whether or not
   * its content moved. The failure clears `lastActivity` only while it is still the report that
   * failed: a newer report may have been sent since, and that one may have landed.
   */
  const SESSION_ACTIVITY_PERIOD_MS = 5_000;
  /**
   * Whether a warn line about the failed activity reports of one claim may be written now, keyed
   * by its claim token: one line per claim per hour, counted from the line written, through the
   * gate the owed check's failed reads use too (`createFailureLogGate` in
   * `packages/pi-shared/src/daemon-client.ts`). A daemon that refuses every report fails the one
   * each 5 s reading sends again: one line per failure would be about 720 lines an hour, and one
   * line an hour names the cause.
   */
  const mayLogActivityFailure = createFailureLogGate(Date.now);
  let lastActivity: SessionActivityReport | undefined;
  /** Whether a report sent between turns is still waiting for the daemon's answer. */
  let betweenTurnsOpen = false;
  const reportActivity = async (
    context: SessionContext,
    options: { readonly turnEnd: boolean }
  ): Promise<void> => {
    if (!options.turnEnd && betweenTurnsOpen) return;
    const claim = claimSession.capability(context.sessionManager.getSessionId());
    if (claim === undefined) return;
    // An architect arms no phase reminder but at its own acceptance (`ownerAccepting`), so
    // elsewhere it waits on no reminder of its own; what it reports is its background work.
    const report = sessionActivity(
      asyncJobKinds(context.getAsyncJobSnapshot?.() ?? null),
      remindedSession(context) ? phaseReminder.phaseWake() : { nextReminderAt: null }
    );
    if (
      !options.turnEnd &&
      lastActivity !== undefined &&
      sameSessionActivity(lastActivity, report)
    ) {
      return;
    }
    const request = sessionActivityRequest({
      project: process.env.LEGION_PROJECT,
      claim,
      report,
    });
    if (request === undefined) return;
    lastActivity = report;
    const bounded = options.turnEnd ? reportActivityWithin : reportActivityBetweenTurns;
    if (!options.turnEnd) betweenTurnsOpen = true;
    try {
      await bounded((body, signal) => roleDaemon().activity(body, { signal }), request);
    } catch (error) {
      if (lastActivity === report) lastActivity = undefined;
      if (mayLogActivityFailure(claim.claimToken)) {
        logger.warn("legion: this session's activity report did not reach the daemon", {
          issue: claim.issue,
          error: messageFor(error),
        });
      }
    } finally {
      if (!options.turnEnd) betweenTurnsOpen = false;
    }
  };

  // What ends a claimed session's turn for the daemon, once a turn (`reportingStopPasses`, below,
  // says which end does it). A phase worker settles its reminder first (src/phase-reminder.ts), so
  // the report carries the wake that settle armed; an architect has no phase of its own to settle
  // but its own acceptance (`ownerAccepting`, read at each of its turn ends), and its pod is
  // released on the same rule as a worker's, so its turn ends with a report of its own. The report
  // goes whatever it says: the daemon releases no claim whose last report is older than its last
  // turn. The answer is the settle's own, undefined for a session that settles nothing: for
  // `settleTurn`, the reminder `settle` gives as the run's continuation, which only a
  // `session_stop` pass can hand back to the host; for `endClosedTurn`, whether `settleClosed`
  // found that reminder due, which `agent_end` can hand to no one.
  const endTurn = async <Settled>(
    context: SessionContext,
    settle: () => Promise<Settled>
  ): Promise<Settled | undefined> => {
    if (!phaseWorkerSession(context)) ownerAccepting = await readOwnerAccepting(context);
    const settled = remindedSession(context) ? await settle() : undefined;
    await reportActivity(context, { turnEnd: true });
    return settled;
  };

  // The end of a turn by the phase reminder's `settle`, at the turn's `session_stop` pass, which
  // answers the host with the run's first reminder as its continuation.
  const settleTurn = async (
    reply: unknown,
    context: SessionContext
  ): Promise<SessionStopEventResult | undefined> => {
    const reminder = await endTurn(context, () => phaseReminder.settle(turnEndOf(reply)));
    return reminder === undefined ? undefined : { continue: true, additionalContext: reminder };
  };

  let daemonClient: LegionDaemonClient | undefined;
  const roleDaemon = (): LegionDaemonClient => {
    // This build's own contract, as the claim's registration states it. The daemon serves each
    // answer in the shape the contract the caller states describes.
    daemonClient ??= createLegionDaemonClient(
      requiredEnvironment(process.env, "LEGION_DAEMON_URL"),
      { pluginContract: PLUGIN_CONTRACT }
    );
    return daemonClient;
  };

  // Reports every turn this pane's claim ends to the daemon, refused or not (`src/turn-outcome.ts`).
  // It runs for an architect's claim as well as a phase worker's: a provider that refuses turn
  // after turn ends either of them the same way, and a `task` subagent, whose instance registers
  // no claim of its own, reports nothing. A refused turn is classed with the host's own
  // classifier (`cyberPolicyRefusal` above).
  const turnOutcomes = createTurnOutcomeReporter({
    daemon: roleDaemon,
    claim: (sessionID) => claimSession.capability(sessionID),
    log: logger,
    cyberPolicyRefusal,
  });

  // A root architect's or phase worker's claim, and the operator-launched controller's. Each exit
  // a failed claim makes waits for the host's stop where that stop has begun (`ompHostStop`).
  const claimSession = createClaimSession({
    daemon: roleDaemon,
    persistedTranscript,
    exitProcess: (code) => exitProcess(code),
    hostStop: ompHostStop,
  });
  const controllerSession = createControllerSession({
    daemon: roleDaemon,
    persistedTranscript,
    pi,
    exitProcess: (code) => exitProcess(code),
    hostStop: ompHostStop,
  });

  /**
   * INFRA-1274: the worker's watch on its own tool calls, and the ladder it drives when one of
   * them stops. The detector is `@legion/pi-shared/stall-watchdog`, which holds the open calls
   * and decides when a step runs; the four collaborators it reaches the machine, the listener and
   * this process through are `src/stall-evidence.ts` (the evidence and the owner's notice),
   * `src/stall-recovery.ts` (the tree, and the stuck call's own processes), `src/stall-abort.ts`
   * (the turn, ended, and the message that starts the work again) and `src/stall-exits.ts` (the
   * count that bounds the last step).
   *
   * **It is armed at `session_start`, for every Legion session**: a phase worker's, a root
   * architect's and the controller's alike. A `task` subagent's instance of this module returns
   * at `checkSubagentSession` before the arm, so it records nothing and sweeps nothing: a
   * subagent shares the worker's process, and the ladder's last step would end the parent with
   * it. The hooks below are registered at load, as every other hook of this entry is, and each
   * does nothing at all until a session arms the watch, which is what leaves a subagent's
   * instance recording nothing — and each returns for a subagent's own event where the host
   * hands it to this instance instead (`subagentCall`).
   */
  let stallWatch: StallWatchdog | undefined;
  /** The sweep, on the interval each session arms below, `stallSweepMs(limits)` apart: 5 s on
   * production's step gap. It is never awaited: a step of the ladder can outlast the tick that
   * armed it, and the detector takes one sweep at a time. */
  const stallSweep = (): void => {
    void stallWatch?.sweep();
  };
  const armStallWatch = (session: LegionSessionKind): void => {
    stallWatch = createStallWatchdog({
      now: Date.now,
      limits,
      // Live, as the activity report and the capability schedule read it; a host that answers
      // nothing is read as not idle, which is what a session running a stuck call is.
      isIdle: () => paneContext?.isIdle?.() ?? false,
      processes: stallProcessHost({
        // The transcript this session's tool runners name in `PI_SESSION_FILE`, which is the path
        // `persistedTranscript` put on disk at the boot below; read from the live session manager
        // rather than kept, so a session change carries the new one. A host that names no `.jsonl`
        // leaves every runner alone.
        sessionFile: () => {
          const file = paneContext?.sessionManager.getSessionFile();
          return file?.endsWith(".jsonl") === true ? file : undefined;
        },
        openCalls: () => stallWatch?.openCalls() ?? [],
        backgroundJobs: () => paneContext?.getAsyncJobSnapshot?.()?.running ?? [],
        log: logger,
      }),
      teller: createStallTeller({
        now: Date.now,
        session: () => session,
        claim: paneClaim,
        project: process.env.LEGION_PROJECT,
        readOwed: (input, signal) => roleDaemon().owed(input, { signal }),
        publisher,
        appendEntry: (customType, data) => pi.appendEntry(customType, data),
        log: logger,
      }),
      aborter: createStallAborter({
        context: () => paneContext,
        // `pi`'s own method, called on `pi` as every other send of this entry is.
        sendMessage: (message, options) => pi.sendMessage(message, options),
      }),
      exits: createStallExits({
        stateDir: requiredEnvironment(process.env, "LEGION_STATE_DIR"),
        session,
        now: Date.now,
        log: logger,
      }),
      exitProcess: (code) => exitProcess(code),
      log: logger,
    });
  };

  /** A `task` subagent's own event, which this watch is not about: the subagent shares the
   * worker's process, so a ladder run for one of its calls would end the worker. The host hands
   * a subagent's events a context that names its runner (`agent.kind`, as envoy.ts's own
   * `tool_call` hook reads it); a host that names no agent is the top-level session.
   *
   * **Seven handlers of this entry ask it**, and each is load-bearing: the two that open a call
   * (`tool_call`, `tool_execution_start`), the two that close one by id (`tool_execution_end`,
   * `tool_result`), and the three that close every call this watch holds at once (`turn_end`,
   * `agent_end`, and `message_end` — the last registered far below the others, with the
   * phase-stall handlers — whose aborted assistant message matches no id at all). A
   * subagent's event reaching any of the last three would carry off the worker's own open calls,
   * the `task` call running that subagent among them, and its stuck call would be judged by
   * nobody; through either of the two closing by id it would do the same wherever the provider
   * gives the two calls one id, which the ids being the provider's own leaves open. Each of the
   * seven is held by a case of `legion.test.ts` that is red when that guard alone is cut.
   *
   * **The guard on `message_end` and the close behind it hold each other**, which is the one
   * thing about that line no suite says: each half has a case that reds when it alone is cut,
   * but this guard's case, "a subagent's run cancelled on its own closes none of the worker's
   * calls", is about what the close does **not** do for a subagent, so it means something only
   * while the close is there. Take the close away with the case that holds it and this case
   * goes hollow rather than red. The same is written at that handler. */
  const subagentEvent = (context: SessionContext): boolean => context.agent?.kind === "sub";

  /**
   * **The `tool_call` handler records the call's arguments and returns at once.** It blocks
   * nothing, revises nothing and awaits nothing, which is what makes a handler on this event safe
   * to register: the host holds the whole turn for the handler's budget
   * (`extensionHandlers.toolCallTimeoutMs`, 30 s by default) and fails the call closed when the
   * handler throws or outruns it, both measured on omp/18.16.0 on 2026-11-07. This reverses the
   * decision this entry carried since LEGION-631 — that it registers no `tool_call` hook at all —
   * and the reversal is deliberate (dispatch://INFRA-1274/spec#b-r2): what is gone with that
   * decision is the pane rule and the per-command grant mint, which refused calls and rewrote
   * their arguments; this handler does neither, and nothing a pane runs is refused or minted for.
   *
   * `tool_call` is the one event the host fires before a call can run at all, so it is where the
   * arguments come from; the clock starts at `tool_execution_start` instead, so neither the queue
   * nor the approval gate is counted against a call.
   */
  pi.on("tool_call", async (event, context) => {
    if (subagentEvent(context)) return;
    stallWatch?.callRequested(event);
  });
  pi.on("tool_execution_start", async (event, context) => {
    if (subagentEvent(context)) return;
    stallWatch?.executionStarted(event);
  });
  // Both ends of a call close its record, the error end of a call the host failed closed before
  // it ran among them — and the end of a call the host backgrounded, whose command keeps
  // running. That call leaves this book while its process lives, and that is the record this
  // watch wants rather than a gap in it: the agent is no longer parked in the call, since the
  // host freed its turn and handed it the job, so the ladder's steps would end the processes of
  // a call nobody waits on and abort a turn that is working. What the agent does with the job
  // next is a call of its own with a clock of its own, and a session that goes quiet altogether
  // is the daemon's backstop to end. A plain (non-`pty`) shell command that does not return is
  // backgrounded about a minute in, or at once when a steering message reaches the turn; its
  // `tool_execution_end` carries no error and a job still running, this watch writes nothing for
  // it, and the command's process runs on (driven for the steered route in
  // `legion-stall-watchdog-omp.test.ts`, which is the one a case can hold: the call declares a
  // deadline the sweep would judge it by, and a case that waited out the host's own minute
  // would have to declare a deadline longer than itself and could then fail at nothing).
  // Each of these two closes is held by a case of `legion.test.ts` that is red when that one
  // alone is cut: a call ended by its execution's end, and a call whose result arrives with no
  // execution end of this session's. They are what keeps a finished call out of the ladder's
  // way while its turn goes on, which is most calls of a turn that makes several.
  pi.on("tool_execution_end", async (event, context) => {
    if (subagentEvent(context)) return;
    stallWatch?.executionEnded(event);
  });
  pi.on("tool_result", async (event, context) => {
    if (subagentEvent(context)) return;
    stallWatch?.resultDelivered(event);
  });
  // The turn is over, so every call it held open is closed and no step runs for one of them, and
  // the turn's one abort goes with them so the next turn aborts for itself (`turnEnded` in
  // `pi-shared/src/stall-watchdog.ts`). The stall watch reads nothing of how that turn ended: an
  // aborted turn is readable from its last assistant message, which the `message_end` handler
  // below already hands the watch, and `turnEnded` closes what an aborted message would close and
  // clears what it would clear — so a call to `assistantMessage` here would be a second name for
  // the same close in the log and nothing else. A subagent's turn is not this session's and
  // closes none of its calls, the `task` call that is running it least of all; the case "the
  // turn's end closes every call it held open" holds this line.
  pi.on("turn_end", async (_event, context) => {
    if (subagentEvent(context)) return;
    stallWatch?.turnEnded();
  });
  // Whether the host holds a message to go on with at a run's end, read for the activity report's
  // `agent_end` handler below and kept by the event: the runner hands every handler of one emit
  // the same event object but a context of its own (`createHandlerContext`,
  // `extensibility/extensions/runner.ts`). The host takes that message for its next turn
  // without waiting for `#settleAgentEnd`'s extension notification. The runner awaits each of
  // this entry's handlers before it calls the next (`ExtensionRunner.#emitTo`), so a
  // read made once one of them has been awaited can find the message gone and take the end for a
  // turn closed with no pass. This handler reads it before anything else, so it must stay the
  // first `agent_end` handler this entry registers: one registered above it is awaited before
  // the read. The case "an end whose held message the host takes once the entry's first
  // agent_end handler yields sends no activity report" holds this line.
  const pendingAtEnd = new WeakSet<AgentEndEvent>();
  pi.on("agent_end", async (event, context) => {
    if (context.hasPendingMessages?.() === true) pendingAtEnd.add(event);
  });
  // The run settled, or ended with the host going on: `turn_end` fires 3 ms before this for an
  // aborted run (measured), so this closes nothing that run left open; it is what closes a run
  // that ends with no turn end of its own. A run the host has something to continue with — a
  // steering delivery it took while the turn ran, a background job's follow-up — ends here too,
  // and the calls of that run are closed with every other. That is right because the host ends
  // every call of a run before its `turn_end` and `agent_end`: a tool round waits for every
  // call's `execute` and writes each call's `tool_execution_end` first, the error path
  // included, so no call of the run is still open here. It is not forced: an extension could
  // tell such an end apart — a background job's follow-up arrives with `willContinue` and
  // `awaitingAsyncWork` set, and `ctx.hasPendingMessages()` is true at a steered run's
  // non-terminal end — and the watch reads neither on purpose, since the turn after it is a
  // turn of its own with calls of its own. The cases "a run that settled with no turn end of
  // its own closes them at `agent_end`" and "a run that ends with the host going on" hold this
  // line.
  pi.on("agent_end", async (_event, context) => {
    if (subagentEvent(context)) return;
    stallWatch?.turnEnded();
  });

  /**
   * Names the session by its Legion identity (`src/session-title.ts`), so every Dispatch
   * write stamps it as `origin.session_title` and the Envoy listener lists it. Runs before the
   * session claims its Envoy role: that claim registers the session, and the registration carries
   * the title then rather than at the next heartbeat. The `dispatch` command reads the title from
   * the session's `title` file, which envoy.ts rewrites only before a shell command whose session
   * name changed, so it is written here too, and the pane's first command already carries it.
   */
  const titleSession = async (context: SessionContext): Promise<void> => {
    const title = legionSessionTitle(classifySession(process.env), process.env.LEGION_PROJECT);
    if (title === undefined) return;
    await applySessionTitle(pi, context, title);
    const sessionID = context.sessionManager.getSessionId();
    if (sessionID === "") return;
    writeSessionTitle(
      dispatchSessionDirectory(process.env, sessionID),
      context.sessionManager.getSessionName?.() ?? title
    );
  };

  // The recreated-workspace notice this process owes its first run: set at session_start below,
  // with the id its copies carry, and owed until that run starts (agent_start), whatever starts it.
  let recreatedNotice: WorkspaceRecreatedNotice | undefined;

  pi.on("session_start", async (_event, context) => {
    // A `task`-spawned subagent session loads a fresh instance of this whole module: bail out
    // before classification, or the inherited LEGION_* environment would look like a fresh
    // root/worker boot and its failure would exit the parent process. See isSubagentSession.
    if (await checkSubagentSession(context)) return;
    await titleSession(context);
    // The session this pane's claim is on: the reminder's timers, which fire outside every hook,
    // are armed on it, and the owed check they run reads its claim.
    paneContext = context;
    const branch = context.sessionManager.getBranch?.() ?? [];
    // A worker the daemon relaunched with --resume keeps its reminder's rhythm and count, and the
    // notice its run of reminders owes: the transcript is this host's store for that record, and
    // the runner is handed the record alone. What the worker owes is the daemon's answer, asked
    // afresh at every reminder, so nothing of the phase is restored.
    phaseReminder.restore(restorePhaseStallEntry(branch));
    const session = classifySession(process.env);
    if (session.kind === "not-legion") return;
    // Every Legion session (a root architect, a phase worker, the controller) claims through the
    // Envoy plugin's interface, so a process without it ends here, the way a refused boot
    // registration does: one log line, then the exit the daemon sees and relaunches from. A
    // person's own session returned above and never exits.
    const refusal = envoyPluginRefusal();
    if (refusal !== undefined) {
      logger.error(refusal);
      exitProcess(1);
    }
    // Every Legion session watches its own tool calls; a subagent's instance returned above. The
    // sweep has a managed interval of its own, a quarter of the ladder's step gap and never more
    // than 5 s apart, which bounds how late a stuck call or a due step is found against a gap
    // that is minutes long in production: the controller reports no activity, and a worker's
    // activity period below is not the ladder's to set.
    armStallWatch(session);
    context.setInterval(stallSweep, stallSweepMs(limits));
    // The controller registers through the controller session and gets the `legion` tool's
    // controller operations (`OPERATIONS.controller` in `src/tools.ts`); each but `read_state`
    // mints its own controller grant.
    if (session.kind === "controller") {
      await controllerSession.handleSessionStart(context);
      // The controller reports no activity — the daemon releases no pod of its — so it has no
      // managed interval of its own beside the stall watch's sweep above.
    } else {
      // A resume whose role launcher found the workspace recreated since the session was last
      // written (src/workspace-recreated.ts) is told so in a message saved to the session ahead of
      // the next turn, whatever starts that turn (a task, an Envoy delivery), so a process lost in
      // that turn resumes with the notice already in its history. It goes before the role claim, so
      // no delivery on the role's topic can start a turn ahead of it, and a subagent, which returned
      // above, never is told.
      recreatedNotice = workspaceRecreatedNotice(
        process.env,
        session.kind === "root-architect" ? session.tree : session.issue
      );
      if (recreatedNotice !== undefined) {
        void pi.sendMessage(workspaceRecreatedMessage(recreatedNotice), {
          deliverAs: "steer",
          triggerTurn: false,
        });
      }
      await claimSession.bootstrap(context);
      // The claim is registered. A phase worker relaunched owing work gets its reminder from a
      // timer, since nothing else would wake it; the daemon's answer when the timer is due says
      // whether it is owed. The guard drops that timer when any turn started meanwhile, which is
      // exactly the case to drop — the daemon re-sending an interrupted task arrives as a prompt.
      if (phaseWorkerSession(context)) phaseReminder.armResumeReminder();
      /**
       * INFRA-927: the session measures its six capability rows on this interval, while it is
       * idle, up to three times, until every row is present — a check that lost the boot-time
       * race stayed reported open for the session's whole life, since the boot measured once and
       * never again. The architect measures first at the sixth tick as every other role does
       * (`CAPABILITY_FIRST_DUE_TICK` plus its index in `LEGION_ROLES`); its extra readies make
       * its waiting notices due at once, which is the same release a relaunched architect's ready
       * already makes.
       *
       * The measurement's input is snapshotted here, since the host's accessors answer only from
       * a handler and throw at factory time, and it is read before `registerLegionTool()` below,
       * so the rows see the tool surface `session_start` exposes.
       */
      const capabilityClaim = claimSession.capability(context.sessionManager.getSessionId());
      let capabilitySchedule: CapabilitySchedule | undefined;
      if (capabilityClaim !== undefined) {
        const capabilityInput = {
          cwd: context.cwd,
          sessionId: capabilityClaim.sessionID,
          issue: capabilityClaim.issue,
          promptAgents: capabilityClaim.promptAgents ?? [],
          activeTools: pi.getActiveTools(),
          agentsExposed: pi.agents !== undefined,
        };
        capabilitySchedule = createCapabilitySchedule({
          claim: capabilityClaim,
          measure: () => measureCapabilities(capabilityHost(), capabilityInput, capabilityBudgets),
          send: (report, signal) =>
            roleDaemon().ready(
              {
                claimToken: capabilityClaim.claimToken,
                sessionId: capabilityClaim.sessionID,
                secret: capabilityClaim.secret,
                generation: capabilityClaim.generation,
                capabilities: report,
              },
              { signal }
            ),
          sendTimeoutMs: capabilitySendTimeoutMs,
          // Live, as the activity report reads it: a context captured once would answer for the
          // session as it was at its start.
          isIdle: () => paneContext?.isIdle?.(),
          log: (message, fields) => logger.warn(message, fields),
        });
      }
      // Between turns, the host's own managed interval is the only sight of this session's
      // background work; it sends nothing unless what it reads has changed. Every claimed
      // session reports, an architect's as much as a phase worker's: the daemon releases a pod
      // only when each of its live roles has said it runs nothing. The stall watch's sweep has
      // its own interval, above.
      context.setInterval(() => {
        if (paneContext !== undefined) {
          void reportActivity(paneContext, { turnEnd: false });
        }
        // Neither is awaited: a measurement that runs for up to 10 s never delays the activity
        // report the daemon reads to decide whether the pod may be released.
        void capabilitySchedule?.tick();
      }, SESSION_ACTIVITY_PERIOD_MS);
    }
    registerLegionTool();
    await activateLegionTool();
  });

  // A prompt (the daemon's task as an RPC `prompt`, or a person's direct message pi-envoy
  // delivers as a user turn) first recovers a failed last turn, and Oh My Pi recovers an empty
  // `length` stop by moving the branch back to that turn's parent, which takes the copy saved
  // after it off the branch. before_agent_start runs after that recovery, so it puts the notice
  // back into the run's messages when the branch no longer holds this process's copy, a notice an
  // earlier recreation saved not counting, and the run saves it on the branch. An Envoy card,
  // sent with triggerTurn, starts its turn with no recovery: the host runs before_agent_start for
  // it with `reason: "wake"` and an empty prompt, and ignores the message a handler returns
  // (`#prepareTriggeredTurn`, `agent-session.ts:15492-15511` at the pinned tag). Its branch keeps
  // the saved copy, so this handler finds it there and returns nothing.
  let resentNoticeId: string | undefined;
  pi.on("before_agent_start", async (_event, context) => {
    if (recreatedNotice === undefined) return undefined;
    const branch = context.sessionManager.getBranch?.() ?? [];
    if (branchHoldsWorkspaceRecreatedNotice(branch, recreatedNotice.id)) return undefined;
    resentNoticeId = recreatedNotice.id;
    return { message: workspaceRecreatedMessage(recreatedNotice) };
  });
  pi.on("agent_start", async (_event, context) => {
    recreatedNotice = undefined;
    clearStartupTurn(context.sessionManager.getSessionId());
    // Whether this run is a prompt of the daemon's is the turn-outcome report's to read
    // (`src/turn-outcome.ts`, and its `input` handler below).
    turnOutcomes.runStarted(context.sessionManager.getSessionId());
    // The operator moved on: a session change's re-claim outcome left in its widget comes down.
    controllerSession.handleAgentStart(context);
    // INFRA-1573: a turn of this session has started, whatever started it, so the claim boot
    // takes the session's Envoy name now rather than at its bound — the lane the listener kept
    // for the role is then handed over inside a turn that is already running, instead of taking
    // the session's first turn ahead of the daemon's task. A `task` subagent's event is not a
    // turn of this session (`subagentEvent`), and the controller's own claim is not this one's:
    // it sends its first turn and claims its role after it (`src/controller-session.ts`), and
    // this signal reaches a claim session that booted nothing there.
    if (!subagentEvent(context)) {
      claimSession.firstTurnStarted();
      // This run's own token: a mark that a `session_stop` pass of an earlier run left with no end
      // after it is that run's, and reports nothing of this one (`reportingStopPasses`, below,
      // says when the host publishes no such end).
      sessionRuns.set(context.sessionManager.getSessionId(), {});
    }
    // A run of a session whose ends the model fallback reads: no end after this start is the
    // host's republish of an end before it (`src/turn-end.ts`).
    if (await modelFallbackSession(context)) modelFallback.runStarted();
  });
  pi.on("session_shutdown", async (_event, context) => {
    // The session's stop has begun: its claim boot claims nothing from here on, and a claim that
    // fails says nothing and exits nothing (R24 of dispatch://INFRA-3589). The controller's claim
    // does the same.
    claimSession.stop();
    controllerSession.stop();
    clearStartupTurn(context.sessionManager.getSessionId());
    // Whatever this session had open is not this watch's business any more.
    stallWatch?.sessionChanged();
  });
  // The recreated-workspace notice: the recovery kept the saved copy in the process's live
  // context, so once it is sent again every later request of this process would carry it twice:
  // the first copy, where the history put it, is the one each request keeps.
  pi.on("context", async (event) => {
    if (resentNoticeId === undefined) return undefined;
    const messages = withoutRepeatedWorkspaceRecreatedNotice(event.messages, resentNoticeId);
    return messages === undefined ? undefined : { messages };
  });

  // A reply the provider's stream ended, which the host's agent loop awaits this handler for
  // while the run that produced it still runs on its route: a refused reply keeps that route for
  // the end that settles its turn, which records it.
  pi.on("assistant_message", async (event, context) => {
    if (!(await modelFallbackSession(context))) return;
    modelFallback.replyFinalized(event.message, context);
  });

  // A turn that has settled: a content filter the host left where it is is recorded with Oh My Pi
  // here, as a failure of the route its refused reply kept, and any other end records nothing.
  pi.on("agent_end", async (event, context) => {
    if (!(await modelFallbackSession(context))) return;
    modelFallback.turnSettled(event, context);
  });

  // Mirrors envoy.ts: only a switch reports why the session changed; a branch or a tree
  // navigation carries no reason, and every one of them can leave the pane on a new session id.
  // The controller re-claims whatever session the pane is left on, so that session takes the
  // controller's title first; a session that keeps its id keeps its title. A `task` subagent's
  // instance does neither, and the subagent check is asked once for both.
  const afterSessionChange = async (context: SessionContext): Promise<void> => {
    if (await checkSubagentSession(context)) return;
    // Whatever session the pane is left on, every reminder timer armed on the old one is stale,
    // and the new one is where the next is armed; the calls the old session had open are closed
    // with it, so a later stuck call starts the ladder again at its first step.
    paneContext = context;
    phaseReminder.sessionChanged();
    stallWatch?.sessionChanged();
    if (classifySession(process.env).kind === "controller") await titleSession(context);
    await controllerSession.reclaimAfterSessionChange(context);
  };
  pi.on("session_switch", (_event, context) => afterSessionChange(context));
  pi.on("session_branch", (_event, context) => afterSessionChange(context));
  pi.on("session_tree", (_event, context) => afterSessionChange(context));

  // A message from outside the session — the daemon's task (a user message), an Envoy delivery, a
  // person's direct message — starts the rhythm's count again and says nothing else: what the
  // claim owes is the daemon's answer at the next reminder (`@legion/pi-shared/phase-stall`). A
  // person's direct message that envoy.ts sent in as the user's own turn is a user message too,
  // or a `skill-prompt` custom message for a `/skill:`, which `isInbound` does not know: the
  // record envoy.ts keeps of the turns it sent in says which message that is, whichever of the
  // two extensions asks first. The one turn that record misses is a `/skill:` the host starts
  // under a new session id (queued across a branch or a session file's move-off, or a session
  // change during its `sendUserInput`), which then puts no count back at zero. Every message,
  // classified or not, says a turn is running and leaves every armed reminder timer stale.
  pi.on("message_start", async (event, context) => {
    if (!remindedSession(context)) return;
    phaseReminder.turnStarted();
    const injected =
      matchInjectedUserTurn(context.sessionManager.getSessionId(), event.message) !== undefined;
    if (injected || isInbound(event.message)) phaseReminder.apply({ kind: "inbound" });
  });

  // An assistant message that settled: one that ended aborted closes every call the stall watch
  // holds open, since the host ended the turn they belonged to, and that is where an aborted turn
  // is readable at all. One that ran at least one real tool call also says the worker is working,
  // so nothing it has been reminded of is unanswered — read from `message_end` rather than from
  // the `tool_call` handler above, which records a call's arguments and says nothing about
  // whether the turn it belongs to settled.
  //
  // **The line is a guard and a close, and each half has a case of its own**, measured by
  // cutting each alone: cutting the close reds "an assistant message that ended aborted closes
  // the calls of the turn it ended", and cutting the guard reds "a subagent's run cancelled on
  // its own closes none of the worker's calls". What no suite can say is that the two hold each
  // other. The guard's case is about what this close does **not** do for a subagent, so it
  // means something only while the close is here: take the close away with the case that holds
  // it — which is what removing a line read as dead looks like — and the guard's case goes
  // hollow rather than red, passing with the guard gone too. So the pair goes together or not
  // at all, and a green run after the first deletion is no licence for the second.
  pi.on("message_end", async (event, context) => {
    if (!subagentEvent(context)) stallWatch?.assistantMessage(event.message);
    if (!remindedSession(context)) return;
    if (assistantRanTool(event.message)) phaseReminder.apply({ kind: "tool-call" });
  });

  // Which end of a claimed session's turn sends its turn-end activity report (`endTurn`), once a
  // turn:
  //
  // - A `session_stop` pass reports the turn itself (`settleTurn`). Before that, in
  //   `session_stop` below, it sets its mark in this map, which names its run, so that the run's
  //   `agent_end` sends nothing. Where that pass hands the host the phase reminder as its
  //   continuation and the host then runs no turn on it (it takes no continuation, or takes it
  //   and the hidden turn starts no run, `agent-session.ts:8868-8887`), the run's terminal
  //   `agent_end` still finds the mark, and the phase reminder's own `agent_end` handler, below,
  //   arms the next reminder and reports its wake (`continuationDropped`).
  // - A turn the host closes with no pass, whose pass was aborted, or whose pass the runner stopped
  //   waiting for, is reported at its `agent_end`, below (`endClosedTurn`). The pinned host runs
  //   the pass at terminal ends (`STOP_CONTINUATION` in `agent-session.ts`), including a reply
  //   that ended on tool calls or a compaction that blocked its own continuation. It skips the
  //   pass on abort, disposal or a moved prompt generation (`#settleStoppedAgentEnd` and
  //   `#emitSessionStopEvent`).
  // - At an end the host goes on from, and at a subagent's run's end, `agent_end` reports nothing.
  //
  // A mark names the run whose pass set it (`sessionRuns`). Only that run's `agent_end` takes it
  // for a pass's report, and the session's next `agent_end` that is not a subagent's and sets no
  // `willContinue` takes it off, whichever run it names: an end the host goes on from keeps it for
  // the terminal end of the same run that follows it when no turn starts. The host emits a turn's
  // `agent_end` once the pass has returned (`AgentSession.#settleStoppedAgentEnd` and
  // `#maybeFinishDeferredAgentEnd`). The runner stops waiting on abort or timeout
  // (`raceHandlerWithTimeout` in `extensibility/extensions/runner.ts`), and the end then
  // reaches this entry while the pass still awaits the ladder. Such a pass reports nothing once
  // its await returns (`endedRuns`). The end does not always come either: after the deferred pass
  // of a run that waited on a background job, the host publishes the run's end only if no wake
  // came during the pass and no run started (`#maybeFinishDeferredAgentEnd`). The mark belongs
  // to that run, so the next turn the host closes with no pass is still reported.
  const reportingStopPasses = new Map<string, object>();
  // The run each session is in, a new token at each of its `agent_start`s that is not a
  // subagent's (a session whose start this entry did not see gets one at its first pass), and the
  // runs that have had an end that sets no `willContinue`.
  const sessionRuns = new Map<string, object>();
  const endedRuns = new WeakSet<object>();
  const runOf = (sessionID: string): object => {
    const known = sessionRuns.get(sessionID);
    if (known !== undefined) return known;
    const run = {};
    sessionRuns.set(sessionID, run);
    return run;
  };

  /**
   * The end of a turn that no `session_stop` pass reported, made at its `agent_end` (the map of
   * which end reports which turn, above `reportingStopPasses`, says at which ends): what a pass
   * that reports its turn does, but for one step `agent_end` cannot take, since it answers the
   * host nothing and the host has already ended the run, the daemon's prompt with it.
   *
   * - **The phase reminder's continuation.** The settle of a session whose phase reminder runs
   *   happens here (`settleClosed`): a phase worker's, and an architect's whose own issue stands
   *   in accepting (`remindedSession`, read in `endTurn`). It arms what `settle` arms at
   *   `session_stop`: the timer after a refused turn, after a WAITING reply, or for a reminder
   *   after the run's first, whose wake the report then carries. The run's first reminder, which
   *   the pass would return as the host's continuation, is lost: this entry starts no turn of its
   *   own in its place. Where the host closed the turn with no pass, or aborted the pass, it
   *   declined to go on with the run, and a reminder steered in now would start the very turn it
   *   declined, or land in a newer prompt's run; and this end does not tell a pass the runner
   *   stopped waiting for from those. The settle (`settleClosed`, whose doc says what it leaves
   *   undone) answers only whether that reminder was due, for the warning below, so the report
   *   says no reminder is due, which is so: the daemon then does not read the worker's quiet as
   *   explained (`ReportExplainsQuiet`), and its silence repair is what wakes a worker nothing
   *   else does.
   *
   * The settle reads `reply`, the run's reply as the turn-outcome report read it (`runReply` in
   * src/turn-outcome.ts), and not the event's last assistant message: the event carries the
   * context's messages, so a run that appended no reply of its own ends on an earlier run's
   * (src/turn-end.ts), and that reply's WAITING line, refusal and words are none of this turn's.
   */
  const endClosedTurn = async (reply: unknown, context: SessionContext): Promise<void> => {
    const reminderDue = await endTurn(context, () => phaseReminder.settleClosed(turnEndOf(reply)));
    if (reminderDue !== true) return;
    logger.warn(
      "legion: no session_stop pass continued this turn (none ran, it was aborted, or the runner stopped waiting for it), so the phase reminder it earned is not sent",
      { issue: claimSession.capability(context.sessionManager.getSessionId())?.issue }
    );
  };

  // Every turn this pane's claim ends, as the daemon counts them: `agent_end` is where the
  // outcome is reported, and `session_stop` tells whether the run produced a reply of its own
  // (`src/turn-outcome.ts`).
  // The host does not await this handler and nothing of the turn waits on the report, but the
  // report is awaited inside it all the same, so its failure is the handler's own promise rather
  // than a floating one, and the reporter never rejects. What it reads of which runs a prompt of
  // the daemon's started comes from that prompt's RPC `input`, below, and the next `agent_start`
  // (the handler above), so that a turn no prompt ran is reported as one, for the daemon to judge
  // from the report (dispatch://INFRA-4508's R4). The input handler changes nothing of the input.
  pi.on("input", async (event, context) => {
    turnOutcomes.inputArrived(context.sessionManager.getSessionId(), event);
    return undefined;
  });
  // A provider request of the session is about to go out: its run's end, with no reply of its own,
  // is then no run that Oh My Pi ended before its first request, which reports as refused
  // (`src/turn-outcome.ts`). The handler changes nothing of the request.
  pi.on("before_provider_request", async (_event, context) => {
    turnOutcomes.requestSent(context.sessionManager.getSessionId());
    return undefined;
  });
  pi.on("agent_end", async (event, context) => {
    // Whether the host held a message to go on with at this end: a steered run's non-terminal end
    // sets no `willContinue` and reads as this instead (`AgentEndEvent` in
    // `@legion/pi-shared/pi-types`). This entry's first `agent_end` handler reads it, not this
    // one, which runs once the stall watch's and the model fallback's have been awaited:
    // `pendingAtEnd`, above, says why a read here could miss the message. That read still comes
    // after what the runner does before it reaches this entry: a handler of another extension the
    // runner reaches first runs before it and can await, and so can the runner's own wait for this
    // entry's delivery turn while an earlier event of this entry is still being handled
    // (`ExtensionRunner.#emitTo`).
    const pendingMessages = pendingAtEnd.has(event);
    const sessionID = context.sessionManager.getSessionId();
    // A subagent's run is no turn of this session's: it takes no mark off and sends no activity
    // report.
    const subagent = subagentEvent(context);
    const run = subagent ? undefined : sessionRuns.get(sessionID);
    const passReported = run !== undefined && reportingStopPasses.get(sessionID) === run;
    if (!subagent && event.willContinue !== true) reportingStopPasses.delete(sessionID);
    // An end that sets no `willContinue`, whether the host goes on with nothing or with a message
    // it holds: a pass of this run that the runner stopped waiting for reports nothing once its
    // await returns (`session_stop`, below).
    if (run !== undefined && event.willContinue !== true) endedRuns.add(run);
    // The host closed the turn — it goes on with nothing, holds no message, and waits on no
    // background job's result, which starts the next run, or, where the wait ends with no wake,
    // gets the pass the host deferred until then (an end that waits on one sets `willContinue`
    // too, with `awaitingAsyncWork`) — and no pass reported it (`reportingStopPasses`, above,
    // says which end reports which turn).
    // An end at which the host holds a message is no turn's end: the host starts a run for that
    // message, and that run's end reports the turn, by its pass or here. The pinned host starts
    // none after an interrupt-reason abort that left only follow-ups or held steers queued, which
    // no Legion pane queues.
    const closedWithNoPass =
      !subagent && !passReported && event.willContinue !== true && !pendingMessages;
    // With the line session_stop logs, this tells a turn the host closed with no session_stop
    // pass from one whose pass ran. `closedWithNoPass` says that this end reports the turn, a turn
    // that no `session_stop` pass reported: the map of which end reports which turn, above
    // `reportingStopPasses`, says at which ends.
    logger.debug("legion: a turn ended", {
      willContinue: event.willContinue === true,
      awaitingAsyncWork: event.awaitingAsyncWork === true,
      pendingMessages,
      closedWithNoPass,
    });
    // Side by side: the outcome's send is retried for as long as the daemon restarts, and the
    // activity report waits on nothing of it. The outcome takes its place in the count before
    // its first await, and reads the run's reply there (`runReply`): `endClosedTurn` settles a
    // turn that no `session_stop` pass reported on that reply.
    const outcome = turnOutcomes.report(sessionID, event);
    await Promise.all([
      outcome,
      closedWithNoPass ? endClosedTurn(turnOutcomes.runReply(), context) : undefined,
    ]);
  });

  // The run is about to settle with nothing left for the host to continue: a turn the daemon
  // answers still owes work earns a reminder (src/phase-stall.ts), unless the provider refused
  // the turn, which earns none of its own. The first reminder of a run comes back as the host's
  // own continuation, one more turn of this same session; every one after it is a timer, so the
  // run settles and the daemon sees the turn end (src/phase-reminder.ts).
  pi.on("session_stop", async (event, context) => {
    logger.debug("legion: session_stop ran", { aborted: event.signal.aborted });
    const sessionID = context.sessionManager.getSessionId();
    // The run this pass is of, read before its first await: the runner can stop waiting for the
    // pass, and the host can end the run and start the next one, while it awaits.
    const run = runOf(sessionID);
    // Even an aborted stop pass identifies whether the run has its own reply. The run's end can
    // carry an older reply in its transcript (`src/turn-end.ts`).
    turnOutcomes.stopPassed(sessionID, event.last_assistant_message);
    const fallbackSession = await modelFallbackSession(context);
    if (fallbackSession) modelFallback.stopPassed(event.last_assistant_message);
    // An aborted pass (an interrupt, a shutdown) reports nothing, so it leaves the turn unmarked
    // and the turn's `agent_end` reports it.
    if (event.signal.aborted) return undefined;
    // The runner stops waiting for this handler on an abort of the pass and at its timeout, and
    // the host then publishes the run's end, which this entry's `agent_end` reports as a turn
    // closed with no pass (`reportingStopPasses`, above). A pass whose await returns after an
    // abort, after an end of its run that set no `willContinue`, or after the next run began
    // reports nothing and leaves no mark, so its turn is reported once.
    if (event.signal.aborted || endedRuns.has(run) || sessionRuns.get(sessionID) !== run) {
      return undefined;
    }
    reportingStopPasses.set(sessionID, run);
    return settleTurn(event.last_assistant_message, context);
  });

  // If the host ends the run without starting the reminder's continuation (a route that refuses
  // continuations, or a taken one whose hidden turn starts no run), no second stop pass will arm
  // a wake. Arm it here and report it, without counting another turn outcome.
  pi.on("agent_end", async (event, context) => {
    if (event.willContinue || subagentEvent(context) || !remindedSession(context)) return;
    if (phaseReminder.continuationDropped()) await reportActivity(context, { turnEnd: true });
  });

  // A successful `ready_for_update`: the worker has pushed what it wants kept and waits for the
  // process its claim runs in to be replaced. The reminder must not continue the turn it answered
  // in — the work that continuation did would go with the pod, and the daemon would see no turn
  // end.
  const onUpdateAnswered = (context: SessionContext): void => {
    if (remindedSession(context)) phaseReminder.apply({ kind: "update-answered" });
  };

  const activateLegionTool = async (): Promise<void> => {
    const activeTools = pi.getActiveTools();
    if (activeTools.includes("legion")) return;
    await pi.setActiveTools([...activeTools, "legion"]);
  };

  // The session the tool answers for: a claim's (a root architect's, a sub-architect's or a phase
  // worker's, keyed by its role) or the claimed controller's; a `task` subagent holds neither and
  // is refused, as is a session whose boot has not registered yet.
  let legionToolRegistered = false;
  const registerLegionTool = (): void => {
    if (legionToolRegistered) return;
    legionToolRegistered = true;
    pi.registerTool(
      createLegionTool({
        pi,
        daemon: roleDaemon,
        session: (context) => {
          const sessionID = context.sessionManager.getSessionId();
          const active = claimSession.capability(sessionID);
          if (active !== undefined) {
            return { kind: active.role === "architect" ? "architect" : "phase-worker", ...active };
          }
          if (controllerSession.isClaimedSession(sessionID)) {
            return { kind: "controller", sessionID };
          }
          throw new Error("legion is available only to this session's registered claim");
        },
        controllerGrant: (sessionId) => controllerSession.mintGrant(sessionId),
        onUpdateAnswered,
        // The pane's own environment: its workspace and issue; PATH's jj, the one its shell runs;
        // and the Dispatch pi-envoy's session reads (Oh My Pi's rule, in the same process), which
        // the pane's `dispatch handoff-write` wrote the record to.
        handoffReport: (phase, role, pullRequest) =>
          paneHandoffReport(
            sessionConfigFile("omp", process.env),
            process.env,
            process.cwd(),
            currentSessionID(),
            PI_LEGION_USER_AGENT
          )(phase, role, pullRequest),
        branchHead: () => findPushedBranchHead({ env: process.env }),
        // The file pi-envoy's session reads: Oh My Pi's rule, in the same process.
        dispatch: async () => {
          const config = activeDispatchSettings(
            (
              await sessionDispatchSettings(sessionConfigFile("omp", process.env), process.env, {
                cwd: process.cwd(),
                session: currentSessionID,
              })
            ).dispatch
          );
          return config === null
            ? undefined
            : new DispatchClient(config.url, config.credential, fetch, {
                userAgent: PI_LEGION_USER_AGENT,
              });
        },
      })
    );
  };

  pi.registerCommand("legion-claim-controller", {
    description: "Claim the Legion controller role and register daemon authority for this session",
    // Inside the controller's own session (the `LEGION_CONTROLLER` marker) this is the manual
    // override for a lost claim. From a hand-started session it is an interactive takeover: the
    // role and recorded session id move to this session (see `controllerSession.claim`), which
    // then gets the `legion` tool's controller operations as a launched controller does.
    // The operator started this session and reads it, so a missing Envoy plugin is answered as
    // the command's error, never an exit, and nothing is claimed.
    handler: async (_args, context) => {
      const refusal = envoyPluginRefusal();
      if (refusal !== undefined) throw new Error(refusal);
      await controllerSession.claim(context);
      registerLegionTool();
      await activateLegionTool();
    },
  });

  pi.registerCommand("legion-controller-start", {
    description:
      "Claim the Legion controller and send its start message as the session's first turn; `legion controller start` passes this command on Oh My Pi's command line",
    // Why a command and not a claim from session_start: `controllerSession.startCommand`.
    handler: async (_args, context) => {
      await controllerSession.startCommand(context);
    },
  });
}
