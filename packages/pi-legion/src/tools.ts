import {
  DESIGN_GATE_STEPS,
  LEGION_ROLES,
  type LegionRole,
  tokenAgent,
  zodSchemaApi,
} from "@legion/contracts";
import {
  LEGION_PHASES,
  LegionGateRegisterRequest,
  type LegionGrant,
  type LegionIssue,
  LegionP0BoundNumber,
  LegionPlanRegisterRequest,
  type LegionState,
} from "@legion/contracts/legion-api";
import {
  OPEN_BLOCK_ASK_THE_HUMAN,
  OPEN_BLOCK_SETTLES,
  OPEN_BLOCK_WAIVED,
  parseDispatchRef,
  refuseOpenDecisionBlocks,
  resolveIssueDocument,
  resolveIssueDocumentId,
} from "@legion/envoy-client/dispatch-execute";
import type { DispatchClient } from "@legion/envoy-client/dispatch-http";
import { messageFor } from "@legion/envoy-client/errors";
import {
  type DaemonRestartRetry,
  type LegionDaemonClient,
  retryWhileDaemonRestarts,
} from "@legion/pi-shared/daemon-client";
import type { HandoffReporter } from "@legion/pi-shared/handoff-record";
import {
  type ClaimCapability,
  executePhaseOp,
  isPhaseOp,
  legionToolDescription,
  mintClaimGrant,
  PHASE_OP_SENTENCES,
  phaseOpParameters,
  pluginBuildOf,
  readBuild,
  unknownFieldsRefusal,
} from "@legion/pi-shared/legion-phase-ops";
import type { PiApi, RegisteredTool, SessionContext, ToolResult } from "@legion/pi-shared/pi-types";
import { toolFailure, toolSuccess } from "@legion/pi-shared/tool-result";
import pkg from "../package.json";

/** This plugin's own build, which `read_build` answers with: the manifest of the module this
 * process loaded, never a path on the image. A relaunch installs the plugin pair fresh under
 * the role's state home and loads it with `--extension`, so `/opt/legion/pi-legion` is another
 * build on every pod made from an older image. Its contract is `daemonContract`'s, read as the
 * module loads. */
const BUILD = pluginBuildOf(pkg, import.meta.dir);

export type LegionToolRole = "architect" | "phase-worker" | "controller";

/** A root architect's, a sub-architect's or a phase worker's session: its claim, which mints its
 * grants on `/grants`' session form. `role` is the claim's Legion role (a sub-architect's is
 * `architect`); `kind` is what the tool's operation sets are keyed by. */
export interface LegionClaimToolSession extends ClaimCapability {
  readonly kind: "architect" | "phase-worker";
}

/** The controller's session: no tree, no issue; its grants are minted with its registration's
 * secret (`controllerGrant`, the `/grants` controller-session form). */
export interface LegionControllerToolSession {
  readonly kind: "controller";
  readonly sessionID: string;
}

export type LegionToolSession = LegionClaimToolSession | LegionControllerToolSession;

/** The controller's actions on one agent of its project, each naming the agent by `issue` and
 * `role`: the two recoveries and the four the operator runs as `legion claims` commands, which the
 * daemon serves the controller alone, on routes of their own. Declared before every other list of
 * the tool's operations, which take them from here: an agent action added to this list is offered
 * to the controller, takes the agent's two fields, and reaches its own branch of `execute`, so
 * none can fall through into another operation's. */
const AGENT_ACTIONS = [
  "fresh_session",
  "compact",
  "stop",
  "retry",
  "suspend",
  "resume_agent",
] as const;

type AgentAction = (typeof AGENT_ACTIONS)[number];

const isAgentAction = (operation: string): operation is AgentAction =>
  (AGENT_ACTIONS as readonly string[]).includes(operation);

/** The fields every agent action takes: the agent, by its issue and its role. */
const AGENT_FIELDS = ["issue", "role"] as const;

/** Each session kind's operations, in the order the tool's `op` enum lists them. The phase ops
 * (`@legion/pi-shared/legion-phase-ops`) are an architect's too, and `read_build` is every
 * session's: the controller holds a claim like any other role and reads its own build the same
 * way. An operation two kinds hold is one `op` value, listed once (`toolSchema`). `report_defect`
 * is a phase op, which the architect lists beside its `withdraw_defect`. */
const OPERATIONS: Readonly<Record<LegionToolRole, readonly string[]>> = {
  architect: [
    "register_gate",
    "register_plan",
    "stop_task",
    "release_children",
    "request_backward_move",
    "retry_or_escalate",
    "sign_off",
    "report_defect",
    "withdraw_defect",
    "close_root",
    "rerun_child",
    "read_record",
    "read_release_records",
    "handoff_complete",
    "ready_for_update",
    "read_build",
  ],
  "phase-worker": [
    "request_backward_move",
    "read_record",
    "read_release_records",
    "handoff_complete",
    "ready_for_update",
    "read_build",
    "report_defect",
  ],
  controller: [
    "read_build",
    "read_state",
    "set_status",
    "replace_pod",
    ...AGENT_ACTIONS,
    "pause",
    "resume",
    "set_p0_bound",
    "clear_p0_bound",
    "replay_give_up",
    "discard_give_up",
  ],
};

/** The fields each operation beyond the phase ops takes; a phase op's are `PhaseOpArguments`'.
 * `read_build` is a phase op and has a line here too: a controller session runs it on this
 * file's own branch rather than through `executePhaseOp`, so this is where its one check that
 * it takes no field stands. */
const OPERATION_FIELDS: Readonly<Record<string, readonly string[]>> = {
  register_gate: ["issue", "artifactId", "version", "step", "basis", "basisVersion", "reason"],
  register_plan: ["issue", "artifactId", "version"],
  stop_task: ["issue", "task"],
  release_children: ["issues"],
  retry_or_escalate: ["issue", "decision", "reason", "task"],
  sign_off: ["issue", "task"],
  withdraw_defect: ["issue", "defect", "reason"],
  close_root: ["issue", "reason"],
  rerun_child: ["issue"],
  read_build: [],
  read_state: ["issue", "issues", "phase", "settings"],
  set_status: ["issue", "status", "sequence"],
  replace_pod: ["issue"],
  ...Object.fromEntries(AGENT_ACTIONS.map((operation) => [operation, AGENT_FIELDS])),
  pause: ["reason"],
  resume: [],
  set_p0_bound: ["bound", "unbounded", "reason"],
  clear_p0_bound: ["reason"],
  replay_give_up: ["giveUp", "consumer", "throughSeq"],
  discard_give_up: ["giveUp", "consumer", "throughSeq", "reason"],
};

const ISSUE_STATUSES = ["todo", "backlog", "icebox"] as const;

const jsonSuccess = (details: Readonly<Record<string, unknown>>): ToolResult =>
  toolSuccess(JSON.stringify(details), details);

/** Posts one agent action, its grant minted, and answers the daemon's answer whole. */
async function agentAction(
  client: LegionDaemonClient,
  operation: AgentAction,
  request: { readonly grantId: string; readonly issue: string; readonly role: LegionRole }
): Promise<ToolResult> {
  switch (operation) {
    case "compact":
      // The answer is the daemon's own: a compaction Oh My Pi refused or skipped says so and
      // names why, and the agent is back whatever it says.
      return jsonSuccess(await client.compact(request));
    case "fresh_session":
      // The daemon's answer again: empty for an agent whose phase was restarted or needed no
      // restart, and naming the refusal where the agent came back owing no task and the workflow
      // refused the restart that would have handed it one.
      return jsonSuccess(await client.freshSession(request));
    // Four of the six agent actions (stop, retry, suspend, resume_agent) answer the claim's state
    // after the action, with who holds a suspension over the agent, so the caller reads whether its
    // own resume_agent lifts it.
    case "stop":
      return jsonSuccess(await client.stopAgent(request));
    case "retry":
      return jsonSuccess(await client.retryAgent(request));
    case "suspend":
      return jsonSuccess(await client.suspendAgent(request));
    case "resume_agent":
      return jsonSuccess(await client.resumeAgent(request));
  }
}

/** `read_state`'s filters, each naming the full records it answers with, in the order the schema
 * declares them. Naming none answers the summary. */
const STATE_FILTERS = ["issue", "issues", "phase", "settings"] as const;

/** One claim as the summary shows it, the architect's or a phase worker's. */
type SummaryClaim = NonNullable<LegionIssue["architect"]>;

/** Who acted on a pause, in the summary's words: the controller with `session`, the session it
 * acted from, or the operator where the entry names none. */
const pauseActorWords = (session: string | undefined): string =>
  session === undefined ? "the operator" : `the controller (session ${session})`;

/** A pause as the summary's line names it: its id, since when, who paused and why (`pauseWords`
 * in `packages/daemon/cmd/legion/project.go`). */
const pauseWords = (id: number, since: string, by: string, reason: string): string =>
  `pause ${id} since ${since} by ${by}: ${reason}`;

/** The pause line's name of a claim of `issue` on `role` whose token is `token`, by the rule `legion
 * state`'s pause line and the `why` name a claim (the daemon's `api.ClaimNameInIssue`): its issue and
 * role, and `(claim <token>)` beside them where the token's agent is not the role, so a second agent of
 * one role such as `implementer-2` reads apart from the role's own claim. `tokenAgent`, the twin of the
 * daemon's `claim.Token.Cut`, reads the agent with no project needed; a token that names no agent (the
 * controller's among them) is named by its issue and role. */
function pausedClaimName(issue: string, role: string, token: string): string {
  const agent = tokenAgent(token);
  return agent !== undefined && agent !== role
    ? `${issue} ${role} (claim ${token})`
    : `${issue} ${role}`;
}

/**
 * The summary's line on the project's pause, in the words `legion state` prints for an operator
 * (`pausedSummary` and `lastPauseSummary` in `packages/daemon/cmd/legion/project.go`), so the
 * controller and an operator read the same words: `legion state` and this line name a claim by the
 * same agent-vs-role rule (`pausedClaimName`), its token beside its issue and role where the token's
 * agent is not the role. The times are not the same text: `legion state` prints each at whole seconds,
 * and this line prints the daemon's own string. While the project is paused: the pause, since when, by
 * whom and why, the claims whose stop it still waits on, each by its issue and role and,
 * where the token's agent is not the role, its token, and how many rows it holds, which `legion state` leaves to its JSON. While the project runs after a pause has ended: that pause, then when and by whom it was
 * ended. The state carries one of the two at most, and neither before the project's first pause,
 * when the summary has no such line.
 *
 * Each field is taken off the pause it belongs to, under the state's own names, which
 * `LEGION_ANSWER_READS` declares as `paused.id`, `paused.by|0.kind` and
 * `lastPause.endedBy|0.session` among others.
 */
function pauseSummary(state: LegionState): string | undefined {
  const paused = state.paused;
  if (paused !== undefined) {
    const claims = paused.waitsOn.map((stop) => pausedClaimName(stop.issue, stop.role, stop.claim));
    const waitsOn =
      claims.length === 0
        ? "no claim"
        : `${claims.length} ${claims.length === 1 ? "claim" : "claims"} — ${claims.join(", ")}`;
    const rows = paused.held.length;
    const holds = rows === 0 ? "no row" : `${rows} ${rows === 1 ? "row" : "rows"}`;
    const by = pauseActorWords(paused.by.kind === "controller" ? paused.by.session : undefined);
    const pause = pauseWords(paused.id, paused.since, by, paused.reason);
    return `paused: ${pause}; waits on ${waitsOn}; holds ${holds}`;
  }
  const lastPause = state.lastPause;
  if (lastPause !== undefined) {
    const by = pauseActorWords(
      lastPause.by.kind === "controller" ? lastPause.by.session : undefined
    );
    const endedBy = pauseActorWords(
      lastPause.endedBy.kind === "controller" ? lastPause.endedBy.session : undefined
    );
    const pause = pauseWords(lastPause.id, lastPause.since, by, lastPause.reason);
    return `last pause: ${pause}; ended ${lastPause.endedAt} by ${endedBy}`;
  }
  return undefined;
}

/**
 * The summary's `p0` line (C3 and C4 of dispatch://INFRA-5636): how many of the issues holding a
 * slot admission treats as P0 (Dispatch's resolved P0, or own P0 with an older Dispatch release),
 * which hold it outside the cap, the P0 bound in force (`none` for no bound), and the live value
 * that stands with who set it, when and why. The daemon writes `p0Holders` and `p0Bound` together,
 * and a body served below the P0 start's contract entry carries neither (`withoutP0Start`), so the
 * summary has the line only for a body that carries both.
 */
function p0Summary({ admission }: LegionState): string | undefined {
  if (admission?.p0Holders === undefined || admission.p0Bound === undefined) return undefined;
  const p0Bound = admission.p0Bound;
  let line = `p0 holders ${admission.p0Holders} bound ${p0Bound.bound ?? "none"}`;
  const live = p0Bound.live;
  if (live !== undefined) {
    const by = pauseActorWords(live.setBy.kind === "controller" ? live.setBy.session : undefined);
    line += ` set ${live.bound ?? "none"} by ${by} at ${live.setAt}: ${live.reason}`;
  }
  return line;
}

/**
 * The summary's line on the wakes the daemon's pacing holds until their turn
 * (`wakesWaiting`): how many, and after `next` the earliest moment any of them is due, which is
 * when the pacing lets the next one out. The state lists them in claim order, so the earliest is
 * searched for; it is compared as a time and printed as the daemon wrote it. `wakes waiting 0` is
 * a state outside every wave. A state that carries no such key says nothing of what waits, where
 * a 0 would say that nothing does: the daemon leaves the key off the state it serves a caller it
 * reads as below contract 53, the contract that added the key (`api.stateFor`,
 * `withoutWakesWaiting`; `LegionStateResponse` says which callers those are). Its line says so
 * and carries no count, because a summary with no such line reads as one in which no wave holds
 * the starts.
 * The loop runs over the state's own list, so each `dueAt` is read under `wakesWaiting`, the name
 * `LEGION_ANSWER_READS` declares.
 */
function wakesWaitingSummary(state: LegionState): string {
  if (state.wakesWaiting === undefined) {
    return "wakes waiting unknown: the daemon left wakesWaiting off this state, as it does for a caller it reads as below contract 53";
  }
  let next: string | undefined;
  let nextAt = Number.POSITIVE_INFINITY;
  for (const wake of state.wakesWaiting) {
    const dueAt = Date.parse(wake.dueAt);
    if (dueAt < nextAt) {
      nextAt = dueAt;
      next = wake.dueAt;
    }
  }
  return `wakes waiting ${state.wakesWaiting.length}${next === undefined ? "" : ` next ${next}`}`;
}

/**
 * The summary's lines on the intake's open give-ups (`intakeGiveUps`): the messages the daemon's
 * intake gave up on that no replay or discard has closed. One line for each consumer with any
 * open, with how many and the newest stream sequence among them, which is the `throughSeq` of a
 * replay_give_up or discard_give_up of all of them; `intake give-ups (none)` while none is open.
 * A state that carries no such key says nothing of what is open, where `(none)` would say that
 * nothing is: the daemon leaves the key off the state it serves a caller it reads as below
 * contract 228, the contract that added it (`api.stateFor`, `withoutIntakeGiveUps`). Its line
 * says so and names no consumer, as the wakes line does for `wakesWaiting`
 * (wakesWaitingSummary). Each field is taken off the state's own `intakeGiveUps` and the
 * `consumers` under it, the names `LEGION_ANSWER_READS` declares.
 */
function intakeGiveUpsSummary(state: LegionState): readonly string[] {
  const giveUps = state.intakeGiveUps;
  if (giveUps === undefined) {
    return [
      "intake give-ups unknown: the daemon left intakeGiveUps off this state, as it does for a caller it reads as below contract 228",
    ];
  }
  if (giveUps.consumers.length === 0) return ["intake give-ups (none)"];
  return giveUps.consumers.map(
    (consumer) =>
      `intake give-ups ${consumer.name} open ${consumer.open} newest seq ${consumer.newestSeq}`
  );
}

/** The first line of every summary: what the lines below it are, since they are not JSON. */
const SUMMARY_LEGEND =
  "legion state summary. Lines: project; paused: while the project is paused (the pause, since " +
  "when, by whom and why, the claims whose stop it still waits on, how many rows it holds) or " +
  "last pause: once a pause has ended (that pause, then when and by whom it was ended); " +
  "admission cap; slots: the daemon's slots line, what each slot in use is spent on (working, " +
  "stopped, person, issue, idle, each with its oldest time), the started work that waits without " +
  "a slot, and how many holders rank below the first issue that waits for one in the line's own " +
  "order, which puts priority first; " +
  "p0 holders <count> [bound <n|none> [set <n|none> by <who> at <time>: <reason>]], " +
  "the P0 issues holding a slot outside the cap and the P0 bound in force, with the value set " +
  "while the daemon runs that stands; active/waiting/trees/blocked/held, trees <root>... naming the root of every " +
  "live tree and held <issue> <reason> [by <issue>...] one per issue the workflow holds that is " +
  "neither active nor waiting; wakes waiting <count> [next <earliest due time>], the " +
  "wakes the daemon's pacing holds until their turn, 0 outside a wave, or wakes waiting " +
  "unknown: where the daemon served no count; " +
  "intake give-ups <consumer> open <count> newest seq <stream sequence>, one line for each " +
  "consumer with messages the daemon's intake gave up on and no replay or discard has closed, " +
  "or intake give-ups (none), or intake give-ups unknown: where the daemon served none; " +
  "capability <name> <status> [detail] [config <legion.yaml line>]; " +
  "repository <repo> [(served as <name>)]: <why>, as `legion state` prints it, for each " +
  "repository the live records name that GitHub's last read did not name or a role App is not " +
  "installed on; issues <count>; then " +
  "<KEY> <phase> <status> for every issue the daemon records, and under each issue Legion still " +
  "runs its slot, hold, gate <current> <spec step status>, approved version <version|none> (the " +
  "step's status word as the daemon last told it: approved with an approved version below the " +
  "current one is an approval Dispatch reports current for the current version; " +
  "gate <current> approved <version|none> where the state names no spec step; for a spec step on " +
  "an ancestor's basis, gate <current> open_on_basis|pending_on_basis <ancestor> <version>: open on " +
  "a person's approval of that ancestor version, or waiting on the request for one) and <role> " +
  "<claim state> <last turn start> <last turn end> lines, - for a value the daemon has none for. " +
  "read_state with issue, issues, phase or settings returns the full records it names.";

/**
 * The whole state as the controller reads it between its filtered reads: the project, its pause
 * or its last pause, the admission lists, the wakes the pacing holds, each consumer's open
 * give-ups, each capability's status, each repository the live records name that GitHub's last
 * read did not name or a role App is not installed on, and why, one line per recorded issue, and
 * under each issue Legion still runs its slot, its hold, its gate and its claims.
 *
 * Line-oriented, not JSON: the INFRA deployment's state is about 160 KB of JSON for the 92 issues
 * it records, and the tool's output reaches the controller cut at about 41 KB
 * (dispatch://INFRA-329), so the controller acted on a read whose middle it never saw. Every
 * recorded key is named, whatever the size: a summary that drops issues to fit is the bug this
 * replaces. What costs the bytes is the per-claim detail, so only an issue Legion still runs
 * carries it — a `done` issue's claims are retired and an `unrecorded` one (an operator's claim)
 * has none — and `read_state` with a filter answers the rest in full.
 */
function stateSummary(state: LegionState): string {
  const { admission, daemon } = state;
  const lines = [SUMMARY_LEGEND];
  // Every field but the issues is optional on the reader, because the daemon serves a caller
  // below the contract that added one the body without it (dispatch://INFRA-2694). A line
  // whose fact the body does not carry is left out rather than printed empty.
  if (daemon !== undefined) {
    lines.push(`project ${daemon.project} boots ${daemon.boots} started ${daemon.startedAt}`);
  }
  const pause = pauseSummary(state);
  if (pause !== undefined) lines.push(pause);
  if (admission !== undefined) {
    lines.push(`admission cap ${admission.cap}`);
    // The daemon's own slots line, printed as it wrote it, so the controller reads the sentence
    // `legion state` prints and the tick notice carries. A daemon that serves a caller below the
    // contract that added it writes none, and the line is left out.
    const slots = admission.slots;
    if (slots?.line !== undefined) lines.push(slots.line);
    const p0 = p0Summary(state);
    if (p0 !== undefined) lines.push(p0);
    lines.push(
      `active ${admission.active?.join(" ") || "(none)"}`,
      `waiting ${admission.waiting?.join(" ") || "(none)"}`
    );
    // The daemon leaves `trees` out of a body it strips for a caller below the contract that
    // added it, and an absent list says nothing of which trees run, where `trees (none)` would
    // say that none does.
    if (admission.trees !== undefined) {
      lines.push(`trees ${admission.trees.join(" ") || "(none)"}`);
    }
    for (const blocked of admission.blocked ?? []) {
      lines.push(`blocked ${blocked.issue} on ${blocked.blockedBy?.join(" ") ?? "(none)"}`);
    }
    for (const held of admission.held ?? []) {
      const by = held.heldBy === undefined ? "" : ` by ${held.heldBy.join(" ")}`;
      lines.push(`held ${held.issue ?? "-"} ${held.reason ?? "-"}${by}`);
    }
  }
  // Printed for every body, one without `wakesWaiting` or `intakeGiveUps` too, unlike the lines
  // above: a summary with no wakes line reads as one in which no wave holds the starts
  // (wakesWaitingSummary), and one with no give-ups line reads as none open.
  lines.push(wakesWaitingSummary(state));
  lines.push(...intakeGiveUpsSummary(state));
  for (const capability of state.capabilities ?? []) {
    // A row that is not `present` is one someone acts on, so it keeps the fact its check found
    // and the legion.yaml line that would record a decision; no filter answers for capabilities.
    const detail = capability.status === "present" ? "" : ` ${capability.detail}`;
    const config = capability.configLine === undefined ? "" : ` config ${capability.configLine}`;
    lines.push(`capability ${capability.name} ${capability.status}${detail}${config}`);
  }
  for (const liveRepository of state.repositories?.live ?? []) {
    // The controller files a clear defect only on a repository both role Apps are installed on
    // (finding-asks.md), and no filter answers for repositories, so the summary prints the lines
    // an operator's `legion state` prints for them, in the same words (cmd/legion's
    // repositoryLines, main.go:1431): one line for each repository GitHub's last read did not name
    // (`readError`) or GitHub answered a role App is not installed on, with both reasons where
    // both hold, and none for a repository GitHub has not answered both reads of yet. A live
    // entry carries no verdict word of the daemon's (api's LiveRepositoryView, state.go:237, holds
    // only `repo`, `servedAs`, `apps`, `readError` and `cache`), so the reason is built here from
    // `apps` as the daemon's own NotInstalled (state.go:250) builds it. Every field of an entry is
    // optional (LEGION_ANSWER_READS), so an entry with no repository is left out.
    if (liveRepository.repo === undefined) continue;
    const served = liveRepository.servedAs ?? liveRepository.repo;
    // A local name for the entry's `apps`, so a reader of the consumer sources ties
    // `apps.implement` and `apps.review` in appsNotInstalled to `repositories.live[].apps`
    // (pi-shared's declared-read test binds a name one `const` deep).
    const apps = liveRepository.apps;
    const why = [liveRepository.readError, appsNotInstalled(apps, served)].filter(
      (reason): reason is string => reason !== undefined && reason !== ""
    );
    if (why.length === 0) continue;
    const name =
      liveRepository.servedAs === undefined
        ? liveRepository.repo
        : `${liveRepository.repo} (served as ${liveRepository.servedAs})`;
    lines.push(`repository ${name}: ${why.join("; ")}`);
  }
  const keys = Object.keys(state.issues).sort();
  lines.push(`issues ${keys.length}`);
  for (const key of keys) {
    const issue = state.issues[key];
    if (issue === undefined) continue;
    lines.push(`${key} ${issue.phase} ${issue.status}`);
    if (issue.phase === "done" || issue.phase === "unrecorded") continue;
    if (issue.slot !== undefined) {
      lines.push(`  slot ${issue.slot.index} since ${issue.slot.admittedAt}`);
    }
    if (issue.holdReason !== undefined) lines.push(`  hold ${issue.holdReason}`);
    if (issue.designGate !== undefined) {
      const gate = issue.designGate;
      // The spec step's line names its status word, its entry's in `gatedSteps`: with a Dispatch
      // that sends a digest verdict, a gate stands open with `approvedVersion` below
      // `currentVersion` (entry 20261128003114 (hash-gate-verdict)), so the two numbers alone would
      // read an open gate as stale. A spec step open on an ancestor's approval holds in
      // `approvedVersion` the version its root registered, which no person approved (entry
      // 20261125161152 (gate-basis)), so a step on a basis names the ancestor and version it opened
      // on or waits on instead. A state that names no spec step gives the two numbers alone.
      // The loop binds each entry of `gatedSteps`, so the read census sees every field read off
      // one, under the list's name (`LEGION_ANSWER_READS`).
      const approved = gate.approvedVersion ?? "none";
      let line = `  gate ${gate.currentVersion} approved ${approved}`;
      for (const gatedStep of issue.gatedSteps ?? []) {
        if (gatedStep.step !== "spec") continue;
        line =
          gatedStep.basis === undefined
            ? `  gate ${gate.currentVersion} ${gatedStep.status}, approved version ${approved}`
            : `  gate ${gate.currentVersion} ${gatedStep.status} ${gatedStep.basis.issue} ${gatedStep.basis.version}`;
        break;
      }
      lines.push(line);
    }
    const claims: Array<readonly [string, SummaryClaim]> = [];
    if (issue.architect !== undefined) claims.push(["architect", issue.architect]);
    for (const role of LEGION_ROLES) {
      const claim = issue.workers?.[role]?.claim;
      if (claim !== undefined) claims.push([role, claim]);
    }
    for (const [role, claim] of claims) {
      // A working claim whose last turn began hours ago is wedged; an idle claim's end is when
      // it last did anything, and a dash is a turn the daemon recorded none of.
      lines.push(
        `  ${role} ${claim.state} ${claim.lastTurnStart ?? "-"} ${claim.lastTurnEnd ?? "-"}`
      );
    }
  }
  return lines.join("\n");
}

/** The sentence naming each role App GitHub answered is not installed on `repo`, in the words the
 * daemon refuses an admission with (`appauth.NotInstalledOn`): "the review App is not installed on
 * acme/gadgets", or "the implement and review Apps are not installed on acme/gadgets" for both.
 * Undefined while GitHub has not answered both reads (no `apps`), and where it answered both
 * installed. */
function appsNotInstalled(
  apps: { readonly implement?: boolean; readonly review?: boolean } | undefined,
  repo: string
): string | undefined {
  if (apps === undefined) return undefined;
  const missing = [
    ...(apps.implement === true ? [] : ["implement"]),
    ...(apps.review === true ? [] : ["review"]),
  ];
  if (missing.length === 0) return undefined;
  const subject = missing.length === 1 ? "App is" : "Apps are";
  return `the ${missing.join(" and ")} ${subject} not installed on ${repo}`;
}

/** `read_state`'s answer: the summary when the call names no filter, and the full records the one
 * filter it names selects. Two filters are refused: each answers a different shape. */
function readState(state: LegionState, parameters: Record<string, unknown>): ToolResult {
  const named = STATE_FILTERS.filter((filter) => parameters[filter] !== undefined);
  if (named.length === 0) return toolSuccess(stateSummary(state));
  if (named.length > 1) {
    throw new Error(
      `read_state takes one of ${STATE_FILTERS.join(", ")}, not ${named.join(" and ")}`
    );
  }
  if (named[0] === "settings") {
    if (parameters.settings !== true) throw new Error("read_state's settings is true");
    return jsonSuccess({ settings: state.settings });
  }
  if (named[0] === "phase") {
    const phase = LEGION_PHASES.find((candidate) => candidate === parameters.phase);
    if (phase === undefined) {
      throw new Error(`read_state's phase is one of ${LEGION_PHASES.join(", ")}`);
    }
    const selected = Object.entries(state.issues).filter(([, issue]) => issue.phase === phase);
    return jsonSuccess({ issues: Object.fromEntries(selected) });
  }
  let keys: readonly string[];
  if (named[0] === "issue") keys = [requiredString(parameters, "read_state", "issue")];
  else {
    const issues = parameters.issues;
    if (!Array.isArray(issues) || !issues.every((issue) => typeof issue === "string")) {
      throw new Error("read_state's issues is a list of issue keys");
    }
    keys = issues;
  }
  const missing = keys.filter((key) => state.issues[key] === undefined);
  if (missing.length > 0) throw new Error(`The daemon has no record for ${missing.join(", ")}`);
  const records = keys.map((key) => [key, state.issues[key]] as const);
  return jsonSuccess({ issues: Object.fromEntries(records) });
}

/** The tool's one object schema, `op` choosing the operation; its fields and the `op` values are
 * in the order `tools.test.ts` pins. */
function toolSchema(pi: PiApi): unknown {
  const z = pi.zod;
  const phaseOp = phaseOpParameters(z);
  return z.object({
    // `read_build` belongs to the architect's roster and the controller's, and the enum names
    // every value once, so the two rosters are joined through a set.
    op: z.enum([...new Set([...OPERATIONS.architect, ...OPERATIONS.controller])]),
    issue: phaseOp.issue,
    since: phaseOp.since,
    artifactId: z
      .string()
      .describe(
        "register_gate's document for the step it registers, and register_plan's plan: its artifact id, slug, or filename, as a dispatch command's --artifact takes it"
      )
      .optional(),
    version: z.number().optional(),
    // The steps are `DESIGN_GATE_STEPS`, the one tuple the contracts package holds them in, so
    // this schema and the daemon's own (`LegionGateRegisterRequest.shape.step`) admit the same
    // words and a step added to the contract reaches both. The tuple is what crosses, not a zod
    // schema: this schema is built with the host's own zod instance (`pi.zod`).
    step: z
      .enum(DESIGN_GATE_STEPS)
      .describe(
        "register_gate's design-gate step: criteria for the issue's Verification document, spec for its primary document. A deployment that gates one step takes the registration without it"
      )
      .optional(),
    // A basis (dispatch://INFRA-3320, R1): the ancestor's document for the same step, which the
    // tool resolves to the id the daemon takes (`basisArtifactId`), with its version and the
    // architect's reason.
    basis: z
      .string()
      .describe(
        "register_gate's basis: the ancestor's document for the same step, as dispatch://<KEY>/spec, dispatch://<KEY>/artifact/<slug> or its artifact id. basis, basisVersion and reason come together or not at all"
      )
      .optional(),
    basisVersion: z
      .number()
      .describe(
        "register_gate's basis version: the version of the basis document a person approved, or the version its open approval request asks a person to approve"
      )
      .optional(),
    issues: z.array(z.string()).optional(),
    task: z
      .string()
      .describe(
        "stop_task's task: the id of its plan_task block in the plan Legion runs for the issue, default for the project's default steps. sign_off, retry_or_escalate and request_backward_move take it too, naming the task of the plan the call is of, needed only when two or more tasks stand at that act"
      )
      .optional(),
    to: phaseOp.to,
    // The why of the operations that take one, a string as the phase op's own `reason` is, and
    // register_gate's reason for its basis. Agents sent it to rerun_child too, whose daemon route
    // keeps no why, so the field says where that why goes.
    reason: z
      .string()
      .describe(
        "close_root's and request_backward_move's why, retry_or_escalate's optional why, withdraw_defect's why, the controller's pause's why, set_p0_bound's and clear_p0_bound's why, register_gate's reason for its basis, and discard_give_up's why, which it requires. No other operation takes it, replay_give_up included. rerun_child takes only issue: say why in a dispatch comment on the child"
      )
      .optional(),
    decision: z.enum(["retry", "escalate"]).optional(),
    summary: phaseOp.summary,
    verdict: phaseOp.verdict,
    wake_at: phaseOp.wake_at,
    check_opened_at: phaseOp.check_opened_at,
    look_id: phaseOp.look_id,
    plan_rating: phaseOp.plan_rating,
    plan_reason: phaseOp.plan_reason,
    return_to: phaseOp.return_to,
    round: phaseOp.round,
    defect: phaseOp.defect,
    head: phaseOp.head,
    check: phaseOp.check,
    status: z.enum(ISSUE_STATUSES).optional(),
    // set_status's fence: the Dispatch last_seq of the reading the status was decided on, a whole
    // number from 1 as the daemon's expectedSequence is, checked again before a grant is minted.
    sequence: zodSchemaApi(z)
      .number({ int: true, min: 1 })
      .describe(
        "set_status's sequence: the last_seq of your newest reading of the issue, read right before the call and after your own last write on the issue (its legion label, a comment or a message): .last_seq of dispatch api --path /api/v1/issues/<KEY>, or, where that read fails, the issue's last_seq in dispatch api --path '/api/v1/issues?project=<PROJECT>'"
      )
      .optional(),
    phase: z.enum([...LEGION_PHASES]).optional(),
    settings: z.boolean().optional(),
    role: z.enum(LEGION_ROLES).optional(),
    // The give-ups replay_give_up and discard_give_up take: one record by its id, or a consumer's
    // open records through a stream sequence, checked whole before a grant is minted
    // (`giveUpSelection`), as `version` is.
    giveUp: z
      .number()
      .describe(
        "replay_give_up's and discard_give_up's one give-up, a message the daemon's intake gave up on: its record id, as the intake-gave-up notice names it. Name it, or consumer and throughSeq, never both"
      )
      .optional(),
    consumer: z
      .string()
      .describe(
        "replay_give_up's and discard_give_up's intake consumer, as read_state's summary names it on an intake give-ups line: with throughSeq, every open give-up of that consumer at or below that stream sequence"
      )
      .optional(),
    throughSeq: z
      .number()
      .describe(
        "With consumer: the highest stream sequence replay_give_up or discard_give_up takes. read_state's summary gives each consumer's newest seq, which takes all of its open give-ups"
      )
      .optional(),
    bound: z
      .number()
      .describe(
        "set_p0_bound's bound: how many P0 issues may hold an admission slot at once outside the cap, a whole number from 1 to 2147483647. Name it or unbounded, never both"
      )
      .optional(),
    unbounded: z
      .boolean()
      .describe(
        "set_p0_bound's no bound: true sets no P0 bound, whatever legion.yaml's admission_p0_bound says. Name it or bound, never both"
      )
      .optional(),
  });
}

function requiredString(
  parameters: Record<string, unknown>,
  operation: string,
  name: string
): string {
  const value = parameters[name];
  if (typeof value !== "string" || value.trim() === "")
    throw new Error(`${operation} requires ${name}`);
  return value;
}

/** A whole number from 1: a give-up's record id, a stream sequence, or an issue's Dispatch sequence
 * (`set_status`'s `sequence`). */
const isWholeFromOne = (value: unknown): value is number =>
  typeof value === "number" && Number.isSafeInteger(value) && value >= 1;

/** The give-ups `operation` (replay_give_up or discard_give_up) names: `giveUp`, one record by its
 * id, or `consumer` with `throughSeq`, every open record of that consumer at or below that stream
 * sequence. Exactly one form, as the daemon takes it (`GIVE_UP_REQUEST_INVALID` otherwise), so a
 * call that names both, or neither, is refused here, before a grant is minted. */
function giveUpSelection(
  parameters: Record<string, unknown>,
  operation: string
): { readonly giveUp: number } | { readonly consumer: string; readonly throughSeq: number } {
  const { giveUp, throughSeq } = parameters;
  const bulk = parameters.consumer !== undefined || throughSeq !== undefined;
  if (giveUp !== undefined && bulk) {
    throw new Error(`${operation} takes giveUp, or consumer and throughSeq, not both`);
  }
  if (giveUp !== undefined) {
    if (!isWholeFromOne(giveUp)) {
      throw new Error(`${operation}'s giveUp is a give-up's record id, a whole number from 1`);
    }
    return { giveUp };
  }
  if (!bulk) throw new Error(`${operation} requires giveUp, or consumer and throughSeq`);
  const consumer = requiredString(parameters, operation, "consumer");
  if (!isWholeFromOne(throughSeq)) {
    throw new Error(`${operation} requires throughSeq with consumer, a stream sequence from 1`);
  }
  return { consumer, throughSeq };
}

/** The task of the issue's plan an owner's call names (entry 20261130093045, owner-acts-task),
 * `{}` where it names none: the daemon reads the one task at the act the call answers, and
 * answers TASK_REQUIRED where two or more stand there. One named is passed on as given; a blank
 * one is refused before any grant. */
function namedTask(
  parameters: Record<string, unknown>,
  operation: string
): { readonly task?: string } {
  return parameters.task === undefined
    ? {}
    : { task: requiredString(parameters, operation, "task") };
}

/** Refuses every field `operation` does not take, in the phase ops' wording
 * (`unknownFieldsRefusal`). A `reason` refused on rerun_child also says where its why goes:
 * agents send one there, and the daemon keeps no why for it. */
function assertOperationInput(parameters: Record<string, unknown>, operation: string): void {
  const fields = OPERATION_FIELDS[operation];
  if (fields === undefined) throw new Error(`Unsupported legion operation: ${operation}`);
  const refused = Object.keys(parameters).filter((name) => name !== "op" && !fields.includes(name));
  if (refused.length === 0) return;
  const refusal = unknownFieldsRefusal(operation, refused, fields);
  throw new Error(
    operation === "rerun_child" && refused.includes("reason")
      ? `${refusal}. Say why in a dispatch comment on the child`
      : refusal
  );
}

/** The ancestor's document a register_gate basis names: its artifact id, which the daemon takes as
 * it is, or the issue and the document a dispatch:// reference names. */
type BasisDocument =
  | { readonly id: string }
  | { readonly issue: string; readonly document: string };

/** The ancestor's document `basis` names: an artifact id, or a dispatch:// reference to an issue's
 * document, which names its issue (`dispatch://<KEY>/spec` for its primary document,
 * `dispatch://<KEY>/artifact/<slug>` for another). A reference pinned to a version names
 * basisVersion's, else the call contradicts itself. */
function basisDocument(basis: string, version: number): BasisDocument {
  if (LegionGateRegisterRequest.shape.basisArtifactId.safeParse(basis).success)
    return { id: basis };
  const ref = parseDispatchRef(basis);
  const owner = ref?.owner;
  if (ref === null || owner?.kind !== "issue" || (ref.kind !== "spec" && ref.kind !== "artifact")) {
    throw new Error(
      `register_gate's basis is the ancestor's document as dispatch://<KEY>/spec, dispatch://<KEY>/artifact/<slug> or its artifact id, not "${basis}"`
    );
  }
  if (ref.version !== undefined && ref.version !== version) {
    throw new Error(
      `register_gate's basis ${basis} names version ${ref.version}, not basisVersion ${version}`
    );
  }
  // The id of a `/spec` reference is `spec`, which names the issue's primary document.
  return { issue: owner.issue, document: ref.id };
}

/** register_gate's basis as the call names it: the ancestor's document, its version and the
 * architect's reason, which come together or not at all (the daemon's BASIS_INCOMPLETE), so a
 * call that names some is refused before anything is read; undefined for a call that names none. */
function registrationBasis(
  parameters: Record<string, unknown>
):
  | { readonly document: BasisDocument; readonly version: number; readonly reason: string }
  | undefined {
  const fields = ["basis", "basisVersion", "reason"] as const;
  const given = fields.filter((name) => parameters[name] !== undefined);
  if (given.length === 0) return undefined;
  if (given.length < fields.length) {
    const missing = fields.filter((name) => !given.includes(name));
    throw new Error(
      `register_gate takes basis, basisVersion and reason together or not at all; this call names ${given.join(" and ")} without ${missing.join(" and ")}`
    );
  }
  const version = LegionGateRegisterRequest.shape.basisVersion
    .unwrap()
    .safeParse(parameters.basisVersion);
  if (!version.success) {
    throw new Error("register_gate's basisVersion is a positive integer");
  }
  return {
    document: basisDocument(requiredString(parameters, "register_gate", "basis"), version.data),
    version: version.data,
    reason: requiredString(parameters, "register_gate", "reason"),
  };
}

/** `read`'s answer, a failure named as `operation`'s lookup of `reference` on `issue`. */
async function lookUpDocument<T>(
  operation: "register_gate" | "register_plan",
  issue: string,
  reference: string,
  read: () => Promise<T>
): Promise<T> {
  try {
    return await read();
  } catch (error) {
    throw new Error(
      `${operation} could not look up document "${reference}" on ${issue} in Dispatch: ${messageFor(error)}`
    );
  }
}

/** Each operation's document id, as its request to the daemon takes it. */
const DOCUMENT_ID = {
  register_gate: LegionGateRegisterRequest.shape.artifactId,
  register_plan: LegionPlanRegisterRequest.shape.artifactId,
} as const;

/** The id of the document `reference` names on `issue`, as `operation` sends it to the daemon:
 * `reference` itself where it is an id, and otherwise the id the pane's Dispatch looks it up as.
 * `spec`, a slug or a filename, the references a `dispatch` command's --artifact accepts, is looked
 * up there, so the architect's first call names the document however it knows it. A pane with no
 * Dispatch, and a lookup that fails, refuse the call in `operation`'s words. */
async function documentIdOf(
  operation: keyof typeof DOCUMENT_ID,
  dispatch: () => Promise<DispatchClient | undefined>,
  issue: string,
  reference: string
): Promise<string> {
  if (DOCUMENT_ID[operation].safeParse(reference).success) return reference;
  const board = await dispatch();
  if (board === undefined) {
    throw new Error(
      `${operation} cannot look up document "${reference}" on ${issue}: this pane has no Dispatch configured; pass the document's id`
    );
  }
  return lookUpDocument(operation, issue, reference, () =>
    resolveIssueDocumentId(board, issue, reference)
  );
}

/** register_gate's words around the open ask blocks of the root's own document, which it refuses
 * a basis over as `dispatch request-approval` refuses an approval request
 * (`refuseOpenDecisionBlocks`). */
const OPEN_BLOCKS_UNDER_A_BASIS = {
  call: "legion register_gate",
  // kept for one release: stored-ask-state
  decidedBy: "version",
  effect:
    "A basis opens the step with no person's review of this document, so its open question would go unanswered, and answering one writes a new version, which this registration does not name.",
  remedy:
    "Do not register on a basis over an open block. " +
    OPEN_BLOCK_ASK_THE_HUMAN +
    " " +
    OPEN_BLOCK_SETTLES +
    " " +
    OPEN_BLOCK_WAIVED +
    " and write their decision into the text with dispatch doc-edit. Then register the new version.",
} as const;

/** The daemon's role-local workflow surface: no operation can schedule a worker. Every operation
 * that writes mints its own grant in-process and posts it with the request; nothing is written
 * to the pane. The phase ops run on the executor every harness shares (`executePhaseOp`):
 * `handoff_complete` is refused here only for the root architect's session, and finds what it
 * reports in the pane first (`handoffReport`); the daemon refuses an architect's completion
 * (ACCEPTANCE_IS_SIGN_OFF where nothing else refuses it first), so it is a phase worker's
 * operation. The operations of `OPERATIONS.controller` belong to the controller. */
export function createLegionTool(deps: {
  readonly pi: PiApi;
  readonly daemon: () => LegionDaemonClient;
  readonly session: (context: SessionContext) => LegionToolSession;
  /** Mints the controller's grant, authenticated by its registration's secret. */
  readonly controllerGrant: (sessionId: string) => Promise<LegionGrant>;

  /** Told of each `ready_for_update` that succeeded: the session has answered the daemon's
   * update message on its pod, and the turn it answered in is to be continued by no reminder. */
  readonly onUpdateAnswered: (context: SessionContext) => void;
  /** What a completion by `role` reports beside its summary while the issue stands at `phase`
   * (`findHandoffReport`): for a file-backed phase the role works or, once the issue has moved
   * on, the one it left, the newest Dispatch handoff record of that phase and the head its body
   * names under `head`, which for the implementer's round, while the issue stands in
   * implementing, must be the commit its workspace stands on, pushed to `legion/<issue>@origin`
   * (or the merged head of a branch GitHub deleted, `HandoffReporter`); otherwise, and for a left
   * phase with no record or an implementer's left record naming no head, the commit the workspace
   * stands on, alone. Throws naming the remedy when the phase the role works has no record,
   * Dispatch does not answer, or, in implementing, the implementer's record names no head, the
   * commit its workspace stands on is not pushed (save at that merged head), or its record's head
   * is not that commit. */
  readonly handoffReport: HandoffReporter;
  /** The head of `legion/<issue>@origin` an update signal reports, read with the pane's jj
   * (`findPushedBranchHead`), and `""` when the branch is not on the remote. */
  readonly branchHead: () => Promise<string>;
  /** Resolves to the pane's Dispatch, the one its `dispatch` commands reach, or to undefined where
   * the pane has none configured. register_gate looks a document reference up there
   * (`resolveIssueDocumentId`, as a `dispatch` command's `--artifact` is) and, for a registration
   * on a basis, reads the root's own document for an open ask block
   * (`refuseOpenDecisionBlocks`). */
  readonly dispatch: () => Promise<DispatchClient | undefined>;
  /** The clock `handoff_complete` and `sign_off` wait out a daemon restart on; a test's own. */
  readonly restartClock?: Pick<DaemonRestartRetry, "now" | "sleep">;
}): RegisteredTool {
  const {
    pi,
    daemon,
    session,
    controllerGrant,
    onUpdateAnswered,
    handoffReport,
    branchHead,
    dispatch,
    restartClock,
  } = deps;
  return {
    name: "legion",
    label: "legion",
    // The shared sentence on read_record, since its name does not say that it reads the caller's
    // own issue when the call names none; the shared sentence on read_release_records before
    // handoff_complete's contract, since the records it answers are not read from its name;
    // after that contract the shared sentences on request_backward_move (an architect's names
    // the issue it returns from accepting) and report_defect, the architect's withdraw_defect, the
    // shared sentence on read_build, then the architect's register_gate
    // basis, its retry_or_escalate, its register_plan and stop_task, its sign_off and the
    // controller's operations. tools.test.ts holds two things of this text and no other word of
    // it: every phase worker is given this one description, which names the `verdict` field and
    // pass|fail, and the description carries the rules for ending a child and the sentence after
    // them. Those rules are the words of the daemon's record.EndChildRule, and that sentence is the
    // daemon's record.StatusNotTakenYet (both in packages/daemon/internal/record/project.go). The
    // daemon's TestTheEndChildRuleGolden writes both texts to
    // packages/contracts/fixtures/daemon-api/end-child-rule.json, and tools.test.ts holds this
    // description to that file, so the copies change together.
    description: legionToolDescription({
      envoyPublish: "envoy_publish",
      before: PHASE_OP_SENTENCES.readRecord + PHASE_OP_SENTENCES.readReleaseRecords,
      after:
        PHASE_OP_SENTENCES.requestBackwardMove +
        PHASE_OP_SENTENCES.reportDefect +
        "withdraw_defect (issue, defect, reason) is the owning architect's: it takes back a defect of an issue you own, by the id " +
        "report_defect answered, saying why. The daemon refuses it from any other caller (DEFECT_WITHDRAW_NOT_OWNER), for a defect it " +
        "does not hold (DEFECT_NOT_FOUND), for a check's own defect (DEFECT_IS_A_CHECK), for one a merged change carries " +
        "(DEFECT_IN_MERGED_CHANGE), for a request for new work that a person made, which that person's done ends " +
        "(DEFECT_REQUEST_OF_A_PERSON), with no reason (DEFECT_REASON_REQUIRED) and with a reason close-wait.md cannot carry: one too " +
        "long (DEFECT_REASON_TOO_LONG) or one that holds a decision block (DEFECT_REASON_DECISION_BLOCK); it refuses both calls for a key " +
        "that is no issue key (INVALID_ISSUE) and for an issue it has not recorded (ISSUE_NOT_FOUND). " +
        PHASE_OP_SENTENCES.readBuild +
        "register_gate (issue, artifactId, version, step) may also name a basis, the ancestor's document for the same step, " +
        "with basisVersion and your reason, all three or none: the step then opens on the ancestor's approval, or waits on " +
        "the ancestor's open approval request, and no person is asked to approve your own document. " +
        "The daemon takes a basis only where your root's spec is a view on the nearest reviewed ancestor, which carries the " +
        "legion label and is not accepted, and the version is that document's latest, approved by a person or asked of one in an " +
        "open request, and refuses any other with a code that names what Dispatch shows; the tool refuses one while your " +
        "document holds an open ask block, as dispatch request-approval does. " +
        "retry_or_escalate decides an issue the daemon holds after its worker failed (issue, decision): retry puts the issue " +
        "back in the phase it was held from and starts that phase's worker again, escalate leaves it held for the controller, " +
        "and an optional reason says why you decided as you did: a retry writes it into the restarted worker's task and the " +
        "daemon's own log line for the release, and an escalation sends it to the controller with the hold. " +
        "register_plan (issue, artifactId, version) gives Legion the plan of an issue you own: a document on that issue, by its id, slug " +
        "or filename as a dispatch command's --artifact takes it, at a version Dispatch has. Its one `plan_task` block names in `steps` the " +
        "steps its task runs, in the order they run: some of `planner implementer tester reviewer acceptance:owner`, with `implementer` " +
        "in it and before each `tester`, `reviewer` or `acceptance:owner` step; a step may carry a key after its role, as in " +
        "`planner:a implementer:a tester reviewer`, of lowercase letters, digits and hyphens, starting with a letter, at most 32 bytes: " +
        "acceptance carries `owner` and no other, any other role any key but `owner` or none, " +
        "and a `tester` or `reviewer` step that reads the work of a task gets a key that no step of the type implementation in that task " +
        "holds, since an agent passes no work that it wrote: that rule is yours to keep, and Legion does not check it. This release stores " +
        "each key and the name of its agent, a key keeping the name " +
        "it held and any other agent taking the name of its first step's role, but still runs each step in the agent of its role. A " +
        "task that names none runs the project's default steps. Legion runs the merge and the retro itself: the pass of the task's last " +
        "step starts the merger and the retro together, and the retro moves no work back, holds neither the merge nor the close and, " +
        "where the task has no acceptance:owner step, reports a requirement it finds unmet as a defect; a run that started before this " +
        "release keeps the retro before the merge. Give it before the issue's " +
        "work starts: a root's before its design gate opens, a child's before release_children releases it. A later version that changes only " +
        "the text of a running task is taken: the task goes on at its step, and every later start of it reads the new text. The answer is the " +
        "plan Legion took, each task with its steps. A task that runs carries `running`, a list of one entry: the act it stands at " +
        "now, with its place and the role whose agent works it. That agent reads no new start, so send it a message for a decision " +
        "that is for it now. Legion records nothing when it refuses a " +
        "plan it does not carry out, with a reason for each cause, the first reasons of each kind and one more that counts the rest of " +
        "that kind (PLAN_REFUSED, which also refuses a version that removes a running task " +
        "or changes more of it than its text: stop it with stop_task first; a version that needs a name that another agent or key " +
        "of the plan holds, a key's from an earlier version among them; and a plan of an issue " +
        "that started its work before Legion took plans), a version Dispatch does " +
        "not have (VERSION_NOT_IN_DISPATCH), a version Dispatch serves as a stored file's bytes rather than Markdown: give a " +
        "version of the plan written as Markdown (PLAN_VERSION_STORED_FILE), a version below the plan in force " +
        "(PLAN_VERSION_OLD; the plan in force given " +
        "again is answered as taken, and adds you to its givers), another document than the plan " +
        "in force (PLAN_DOCUMENT_CHANGED), a document of another issue (ARTIFACT_NOT_ON_ISSUE), an issue outside your tree " +
        "(ISSUE_OUTSIDE_TREE), an issue the daemon has not recorded whose Dispatch status is not triage, backlog, icebox or todo " +
        "(ISSUE_ALREADY_RELEASED), a version that changes a task that is done (TASK_DONE), a plan given for a run of the issue " +
        "that ended before Legion applied it: give it again (PLAN_STALE_GENERATION), and every plan of a recorded issue whose tree " +
        "lingers after it left the workflow, the plan in force among them (TREE_LINGERING). " +
        "An issue whose experiment's group runs the project's default steps takes only a version that changes just the text of its " +
        "running task default. Legion refuses every other plan of it (PLAN_NOT_TAKEN, naming the group): it records nothing, and " +
        "the same plan given again gets the same answer. " +
        "stop_task (issue, task) stops one task of the plan Legion runs for a recorded issue: its running step stops, and the issue is " +
        "held, `holdReason` task-stopped, until a later version of the plan, given with register_plan, changes or replaces that task, " +
        "or, on a root, a person sets the root todo; the task then starts at its first step (a task that never started waits for its " +
        "gate and its line, as any task does before its first step); retry_or_escalate does not start it again (TASK_STOPPED). On an " +
        "issue whose first step has not run, the stop first settles the plan that step would walk, the newest plan you gave or the " +
        "project's default steps (task default), and then stops its task. The daemon refuses a task the plan does not hold " +
        "(TASK_NOT_FOUND, naming the plan's tasks), one that is done (TASK_DONE), a stop in a tree that lingers after it left the " +
        "workflow (TREE_LINGERING), every task of an issue whose experiment's group runs the project's default steps, since its owner " +
        "stops none of its tasks (PLAN_NOT_TAKEN), a stop of a root that waits on a person before its first step " +
        "(TASK_AWAITING_PERSON: change its task with a later version of the plan, or stop it once the person has answered) and a stop " +
        "of a parent in awaiting_children (WAITING_ON_CHILDREN, naming its open Dispatch children: act on the children). It also " +
        "refuses, changing nothing, a stop of an issue outside your tree or one that left it (ISSUE_OUTSIDE_TREE), and a stop of a run " +
        "of the issue that ended before Legion applied it: read the issue again (TASK_STALE_GENERATION). " +
        "sign_off is the architect's acceptance of an issue in accepting, moving its task to its next step, or, where the " +
        "acceptance is the task's last step, to merging, starting the merger and the retro together. The daemon refuses, changing nothing, a " +
        "sign-off of an issue you no longer own (ISSUE_NOT_OWNED, or ISSUE_OUTSIDE_TREE once it left your tree), one of a run of the " +
        "issue or of accepting that ended before Legion applied it (SIGNOFF_STALE_GENERATION, SIGNOFF_STALE_ENTRY: read the issue and " +
        "its evidence again), one in every other phase (SIGNOFF_OUTSIDE_ACCEPTING) and one on an issue in awaiting_children " +
        "(WAITING_ON_CHILDREN, naming its open Dispatch children and the start it holds: no phase of a parent starts while an open " +
        "child stands under it, and the parent goes back by itself once none is, to that start, a held test, review or acceptance " +
        "as the first step after the implementer's that its task runs, testing on the default steps, unless its pull request merged " +
        "during the wait); it also refuses it while an issue beneath it is still in the workflow and not in verifying " +
        "(SIGNOFF_CHILD_IN_WORKFLOW, naming each one), since a parent is accepted only once no issue beneath it is still in the " +
        "workflow and not in verifying, on a head that need not carry " +
        "its children's merges, once each check a role runs has a pass at that head whose observed line names a base commit carrying " +
        "every needed child's merge; send one whose pass names an older base commit, or none, back to testing (implementing " +
        "where no tester step comes before acceptance, with a reason that tells the implementer to run those checks on the head " +
        "merged with the base tip, in a checkout of its own, push that merge nowhere and record each result at the head with that " +
        "base commit) with request_backward_move. " +
        "Run each one to done; unless its pull request has merged, the next admission pass moves the parent to awaiting_children " +
        "and it comes back by itself to the first step after the implementer's that its task runs, and otherwise you sign off again. " +
        "The daemon takes the owning architect's done, backlog, icebox or triage on a child as it takes a person's move. " +
        "End a child with your own status write in Dispatch. " +
        "Write done with a reason when the child's work is done, folded into another issue or no longer needed: " +
        "dispatch issue-update --issue <KEY> --status done --reason '<why>'. " +
        "For a fold, name the carrier in the reason: the issue that carries the work. " +
        "Before the done of a fold, make each issue that is blocked_by the child wait on the carrier instead. " +
        "Done starts those issues, and the Referenced by list of dispatch read names each of them as blocks, or as blocked_by in an older dispatch. " +
        "Before done on a running child, have its worker push the work that the carrier needs. " +
        "Done ends the worker's turn and the pod at once, but keeps the agent and session of a retro it starts or finds running. " +
        "Unless the work of the child's open pull request should land, close that pull request with your own App (gh pr close). " +
        "When it is in the merge queue, first take it out (GraphQL dequeuePullRequest). " +
        "Do this before done, or at once after a done that you wrote first. " +
        "Write backlog or icebox only when a person asked for that move, or as the first step of a restart. " +
        "A restart is backlog, then rerun_child. " +
        "Say why in a dispatch comment. " +
        "Write no status on a child that is already done, because a move out of done ends an open production check. " +
        "After each move, read the child back (dispatch read --issue <KEY>). " +
        "When the daemon set the move back, write it again. " +
        "A status that you wrote and that the daemon has not taken yet does not count until read_record shows it. " +
        "When a child can neither finish nor take one of these moves, ask the person. Hold the acceptance until they answer. " +
        "Past that refusal the daemon refuses it while a root whose design-gate step rests on the issue's approval is still " +
        "in the workflow (SIGNOFF_RESTING_ROOT_IN_WORKFLOW, naming each one): that root's own architect, or a person, " +
        "moves it, and you sign off again once each one is done or out of the workflow. " +
        "Last, it refuses it while a Dispatch child of the issue is open, one that runs as a tree of its own included " +
        "(SIGNOFF_CHILD_OPEN, naming each one with its Dispatch status): run each one to done, or end one by the same rules, " +
        "and the parent waits for them as it waits for an issue beneath it. " +
        "A child of another project is not yours to release or end: it runs as the top of a tree of its own, in its own " +
        "project, once it has the legion label, and its own architect or a person moves it. " +
        "close_root is refused the same way, with the same three codes in the same order, while an issue beneath the root " +
        "is still in the workflow, a root rests on its approval or a Dispatch child of it is open, since closing it would " +
        "stop that work mid-turn or leave it undone. Answer that refusal the same way. " +
        "A sign_off that accepts the issue, and every close_root, writes retro or done in Dispatch before the daemon records it, " +
        "and records nothing where that write is refused or not made: 409 SIGNOFF_CHILD_OPEN, 409 ISSUE_CHANGED, " +
        "500 RECORD_UNAVAILABLE, or a 502 that carries DISPATCH_FAILED or Dispatch's own code. " +
        "Do what the refusal's own message says. " +
        "release_children and rerun_child are refused for a child whose ancestor is in retro or merging " +
        "(CHILD_UNDER_ACCEPTED_PARENT, naming the ancestor), since the head that ancestor's last step passed cannot carry work released " +
        "under it now: wait for the ancestor to close, then release it, where that ancestor is not the tree's root. " +
        "A release_children that names a child of another Dispatch project is refused whole and writes nothing " +
        "(ISSUE_OF_ANOTHER_PROJECT, naming both projects): release the rest without it. " +
        "The daemon writes each child's status at its own reading of that child, and a release whose child moved in Dispatch " +
        "after that reading is refused at that child (ISSUE_CHANGED, naming it and the children written before it): the " +
        "children written before it stand; read the child again and call the same wave again. " +
        "A rerun_child of a child of another Dispatch project is refused and writes nothing (ISSUE_OF_ANOTHER_PROJECT): that " +
        "child is another project's. A rerun_child is refused with ISSUE_CHANGED, writing nothing, in two cases. When the child " +
        "moved in Dispatch after the daemon read it: read the child again and call rerun_child again. When Dispatch shows a " +
        "status the daemon has not taken yet (the refusal names both statuses): call rerun_child again once the daemon has " +
        "taken that move; the same call is refused this way while Dispatch's status and the daemon's record differ. " +
        "The controller's read_state with no field returns a summary of the daemon's whole state — the project, the pause " +
        "that stands or the last one ended, admission, how many wakes the daemon's pacing holds and when the next is due, how " +
        "many give-ups each intake consumer has open and the newest stream sequence among them, each " +
        "capability, each repository whose last GitHub read failed or that a role App is not installed on, with why " +
        "(none for one GitHub has not answered yet), one line per recorded issue, and under each issue " +
        "Legion still runs its slot, hold, gate and each claim's state with its last turn times — and with issue, issues, " +
        "phase or settings returns the full records it names; " +
        "set_status (issue, status, sequence) moves an issue to todo, backlog or icebox. " +
        "sequence is the last_seq of your newest reading of the issue: .last_seq of dispatch api --path /api/v1/issues/<KEY>, read " +
        "right before the call and after your own last write on the issue (its legion label, a comment or a message), or, where " +
        "that read fails, the issue's last_seq in dispatch api --path '/api/v1/issues?project=<PROJECT>'. The daemon writes the " +
        "status at that sequence, and refuses it, writing nothing, when that sequence is not the issue's last_seq: the issue " +
        "changed after your reading, or the number is not one of the issue's (ISSUE_CHANGED). Read the issue again, decide " +
        "again, and call with the new last_seq. After three ISSUE_CHANGED answers " +
        "for one issue in one turn, leave the issue to the next wake and say so in your reply. The daemon refuses an issue of " +
        "another Dispatch project before any write (ISSUE_OF_ANOTHER_PROJECT). " +
        "With set_status, the controller moves an issue to backlog or icebox only when a person asked for that move, or when the work is done, folded into another issue or no longer needed, and cites that reason in a comment on the issue. " +
        "Two writes are not that move: the controller's report issue's icebox, because that issue holds no work, and a root's " +
        "restart, which follows skill://legion-controller/references/session.md#restarting-a-root. " +
        "The controller's replace_pod (issue) asks the daemon to replace the pod that runs the roles of an issue of its " +
        "own project. The daemon opens its update round over that pod, also where an earlier round kept the pod. It " +
        "asks each role in the pod to push its work and answer ready_for_update. The round ends once each role has " +
        "answered, no turn runs and each role's report since its last turn names no running background work, or at " +
        "the round's bound whatever the roles said. Then the daemon reads the workspace of the pod. It replaces the " +
        "pod only if that read finds nothing that no branch or tag on origin holds. If the read finds such work, or " +
        "if the read fails, the round keeps the pod and ends with no replacement, and the daemon tells the open " +
        "phase's worker or the issue's architect. So a round that ended did not always replace the pod. Before you " +
        "tell a person that the pod was replaced, read the pod uid on the issue's claims (read_state, " +
        "locator.sandbox.podUid): the same uid as before the request means that the round kept the pod. A " +
        "suspension by the operator or the controller over a role the round asks keeps the " +
        "pod past the bound, until a resume of that role lifts it. The controller's own suspension counts too, so a controller that " +
        "suspended a role and then asks replace_pod waits on itself, and the round comes back as update-stalled. " +
        "replace_pod is the one way the controller removes an issue pod whose workspace can hold work. The " +
        "answer names the round, its reasons, and opened, which is false when a round was already open over the pod. " +
        "The daemon refuses it for an issue of another project and for an issue with no claim that it supervises " +
        "(NO_CLAIM), for an issue whose claims run no worker in a pod (NO_POD), for an issue whose pod it replaces " +
        "already (POD_CHANGING), and while a limit of the project holds the round back (POD_UPDATE_LIMITED, which " +
        "names the limit). Those refused requests open nothing: NO_CLAIM leaves no pod to replace, NO_POD names what " +
        "must change before you ask again, and POD_CHANGING and POD_UPDATE_LIMITED say when to ask again. A request " +
        "that a sweep of the update rounds keeps waiting past 30 seconds opens nothing either (POD_UPDATE_BUSY, whose " +
        "sentence says when to ask again). The daemon answers only once a claim of the issue records the round. It refuses a round " +
        "that no claim records in time (POD_UPDATE_NOT_RECORDED), and answers 500 POD_UPDATE_FAILED where it cannot " +
        "read the claims back after the post: either round can still open, so read updateRound on the issue's claims " +
        "before you ask again. It refuses replace_pod while the project is paused (PROJECT_PAUSED, naming the pause that " +
        "stands), and for a pod a pause holds that a claim of the issue still records, by its process in the pod or a " +
        "launch that waits on the pod (POD_HELD_BY_PAUSE): a pause began after the daemon read the project as running, " +
        "or, after the resume, more than a launch that waits for this pod's round still needs the pod, such as a role " +
        "with a process in it; ask again at a later wake, and the hold ends once a role of the pod is ready. Where no " +
        "claim records a pod, a pod the pause still holds and still needs is refused NO_POD. A held pod that nothing " +
        "needs after the resume, or only launches that wait for its round, is not refused, and its round wakes no role: " +
        "it replaces the pod only after the launcher reads every visible jj commit and every Git ref outside jj's own on " +
        "its disk and finds nothing that origin lacks, and otherwise keeps the pod and ends; where a launch waits for " +
        "that round, you get an update-stalled notice of the kept pod. A failed read can be retried after an hour. " +
        "The end of a later pause can also permit another round. " +
        "The daemon also releases an unused held pod by itself after its idle period, and for a pod-owned disk only " +
        "through the same read of it. " +
        "fresh_session (issue, role) starts one agent again in a new session, leaving behind the session it ran in: the daemon " +
        "stops the agent if it runs, forgets the session, and starts the agent, which loses everything that session held. A " +
        "phase worker that comes back owing no task is started through its issue's current phase, so it has that phase's work. " +
        "The answer is empty when the agent came back and its start is under way or queued: the daemon answers once it has " +
        "written the agent's claim launching, or once it has queued the start of the agent's phase, which runs at once while " +
        "the issue holds its admission slot, and read_state shows how the start ended, running or failed with the start's failure. " +
        "phaseNotRestarted says why nothing " +
        "restarted the agent's phase, where the agent came back owing no task and the workflow refused that restart: the " +
        "agent is running, and no work was handed to it. It names a start that waits for an admission slot, where the issue " +
        "holds none while its phase keeps one, and the issues the issue waits on: a suspended agent runs again at once and " +
        "only its phase's task waits, and a failed or retired agent's claim stays failed or retired, with its session " +
        "forgotten, until the slot comes; ask for nothing more of it. It names a start refused after the session was " +
        "forgotten, which leaves the agent's claim failed, retired or suspended with no session. It says what was refused, " +
        "where this request stopped the agent and a step that would have started it again was refused, and the state its " +
        "claim stands in after that: read that state " +
        "in read_state, and ask for a fresh session again only where the claim is suspended. " +
        "It reaches an agent whose claim is stored working and that no process stands behind: the daemon reads that agent's " +
        "process when the request arrives, suspends the agent where it stands, and starts it again with the task its dead turn held. " +
        "The daemon refuses it for an agent whose claim's process that read finds running " +
        "(CLAIM_IN_A_TURN; where the claim is no longer working after that read, the sentence says " +
        "so and names its state), for an agent whose session is being compacted, whose process is not read at " +
        "all (CLAIM_IN_A_TURN), for an agent whose process the runtime would not answer for, for " +
        "one whose claim records no process to read, and for one whose claim moved under the request and that a later view " +
        "finds no longer working before a second read or that a second read finds gone once more, each left exactly as the request found it " +
        "(CLAIM_UNSETTLED; an agent whose claim moved is otherwise answered as that second read finds it), for an agent a " +
        "suspension that does not outrank yours is held over, in whatever state the hold found it (CLAIM_IN_A_TURN where " +
        "its claim is working, CLAIM_UNSETTLED where it is not), for an agent whose claim is between states — " +
        "queued, with its launch in flight, or left working under a relaunch the " +
        "wake pacing parked (CLAIM_UNSETTLED) — and for role controller. Before any of those it refuses an agent " +
        "whose suspension outranks yours, landed or waiting for a turn to end: the operator's, which only the operator " +
        "lifts (SUSPENDED_BY_OPERATOR). A suspension that outranks yours and takes the agent over while the request " +
        "runs ends it with the same code, after your own suspension of the agent ran: the agent keeps the session its " +
        "claim recorded. The one exception is a fresh_session of an agent that was suspended before it, whose session " +
        "was already left behind when that suspension refused its resume: the answer is a success with the refusal, " +
        "naming the operator's command, in phaseNotRestarted. " +
        "compact (issue, role) shortens one agent's session instead: the daemon has Oh My Pi write a text summary of the " +
        "session so far, and the agent keeps its session, its workspace and everything it knows of its issue and is sent " +
        "whatever task it owes again. Try compact first for an agent whose session a provider keeps refusing, and " +
        "fresh_session for an agent whose claim no process stands behind, which compact refuses and fresh_session reaches. The answer " +
        "says whether the session was compacted and, when it was not, why; the agent is back either way. The daemon " +
        "refuses it for an agent whose claim is suspended, failed or retired, and for one whose claim is stored working " +
        "and that no process stands behind (CLAIM_NOT_RUNNING: fresh_session reaches both), for an " +
        "agent whose process the daemon reads as running (CLAIM_IN_A_TURN; where the claim is no " +
        "longer working after that read, the sentence says so and names its state), for an agent whose " +
        "session is being compacted already (CLAIM_IN_A_TURN), for an agent whose process the " +
        "runtime would not answer for, for one whose claim records no process to read, and for one " +
        "whose claim moved out of working before that read " +
        "(CLAIM_UNSETTLED), for an agent a " +
        "suspension is held over (CLAIM_IN_A_TURN where its claim is working, CLAIM_UNSETTLED " +
        "where it is not), for an agent whose claim is between states — queued, with its launch in " +
        "flight, registered and not ready yet, which fresh_session " +
        "reaches, or left working under a relaunch the wake pacing parked " +
        "(CLAIM_UNSETTLED) — for an agent whose role runs on Claude Code (CLAIM_NOT_ON_OMP) " +
        "and for role controller. " +
        "stop, retry, suspend and resume_agent (issue, role), with fresh_session and compact, are the actions on an agent, " +
        "each naming one agent by its issue and role; the four " +
        "are the operator's own. Each answers " +
        "the claim's state after it, with who holds a suspension over it: suspendedBy while the claim is " +
        "suspended, and suspensionHeld with suspensionHeldBy while a suspension waits for a turn to end. " +
        "stop ends the agent: the daemon stops it at once, also in a turn, which loses that turn, and " +
        "retires it with its session kept on record. Only retry, or a start of its issue's phase, runs " +
        "it again. The daemon refuses stop for a tree's root architect, which ends only with its tree: suspend " +
        "it instead. " +
        "retry starts an agent that failed, or that a stop retired, again in the session its claim recorded, with " +
        "new launch budgets. A phase worker is started through its issue's current phase, so it has that " +
        "phase's work, and the answer can show it failed or retired until that start runs. Where that start waits " +
        "for an admission slot its issue does not hold, the answer's phaseNotRestarted says so, naming the issues " +
        "its issue waits on, and the agent stays failed or retired until the slot comes. The daemon refuses " +
        "retry for an agent whose claim is stored working (CLAIM_IN_A_TURN) and for a suspended agent: resume_agent that agent instead, unless the operator suspended it. " +
        "suspend stops the agent and keeps its session and the task it owes. An agent in a turn " +
        "keeps that turn until it ends, or until the stop timeout, which cuts the turn off, and the answer " +
        "shows suspensionHeld until then. Your suspension holds: no rule of the daemon's starts the agent " +
        "again until your resume_agent or the operator's legion claims resume. " +
        "resume_agent starts a suspended agent again in the session its claim recorded, and sends it the task it owes; " +
        "it answers once that start is under way, with the claim launching, and read_state shows how the start ended. " +
        "The daemon refuses resume_agent for an agent whose claim is stored working (CLAIM_IN_A_TURN). " +
        "The daemon refuses resume_agent, suspend, stop, retry and fresh_session for an agent the operator suspended, or whose " +
        "suspension by the operator waits for a turn to end (SUSPENDED_BY_OPERATOR), before any refusal of its " +
        "claim's state, and the request leaves the agent as it was, but where fresh_session's own suspension of the " +
        "agent ran first, or where fresh_session left behind the session its claim recorded, so the agent starts in a " +
        "new session once it is started: only the operator lifts the operator's suspension, so ask the operator. " +
        "Where fresh_session had left that session behind before the operator's suspension refused its resume, the answer " +
        "is a success, not SUSPENDED_BY_OPERATOR, with that refusal in phaseNotRestarted. " +
        "The controller's compact is not refused the operator's suspension, and refuses such an agent " +
        "in its own codes. The four " +
        "refuse role controller as fresh_session and compact do. " +
        "Each refusal says what the claim does now and which operation reaches each state. It " +
        "names no moment to come back at: ask again later, and read the claim's state in " +
        "read_state. " +
        "pause (reason) pauses the whole project, and resume ends its pause; neither takes an issue. While the project " +
        "is paused the daemon admits no issue, and it starts no role and gives no role a task except the controller. Every " +
        "other role stops with its conversation kept, an idle one at once and one in a turn when that turn ends, and the " +
        "pause deletes no pod. Each task, notice and wake for a stopped role waits for the resume. The answer is the " +
        "pause: its id, since, by and reason. The daemon refuses a second pause (PROJECT_ALREADY_PAUSED, naming the " +
        "pause that stands) and a pause its configuration cannot hold (PAUSE_UNAVAILABLE, naming the setting). " +
        "resume ends the pause whoever made it, the operator's included. Each role the pause held something for then " +
        "starts once, at the daemon's wake pacing, and every other role it stopped stays stopped until its next wake. " +
        "The answer is the pause with endedAt and endedBy, and released, how many held rows the resume let out. The " +
        "daemon refuses a resume of a project that is not paused (PROJECT_NOT_PAUSED, naming its last pause when it has one). While " +
        "the project is paused it refuses fresh_session, compact, retry, resume_agent and replace_pod (PROJECT_PAUSED, " +
        "naming the pause that stands), since each would start a turn: only the project's " +
        "resume brings back a role the pause stopped. stop and suspend still run while the project is paused. An agent a " +
        "suspension holds when the project is resumed stays suspended until a resume_agent that may lift that " +
        "suspension, or the operator's legion claims resume, lifts it. " +
        "A P0 issue, one Dispatch resolves to P0 (its own priority, else the nearest issue's above it), starts outside the admission cap; set_p0_bound (bound or " +
        "unbounded, reason) sets how many P0 issues may hold a slot at once, or no bound with unbounded true, whatever " +
        "legion.yaml's admission_p0_bound says, and clear_p0_bound (reason) returns to legion.yaml's; neither takes an " +
        "issue. Change the bound only on a person's word, and cite it in reason. " +
        "Each is in force from the change's own admission pass on, with no restart: a lower bound stops nothing that " +
        "runs, and at the bound a P0 issue waits first in the line. The answer is the bound in force, legion.yaml's and the " +
        "value set that stands; read_state's summary gives the same on its p0 holders line. The daemon refuses a set that " +
        "names neither bound nor unbounded, both, or a bound below 1 or above 2147483647 (INVALID_P0_BOUND), and a change with no reason " +
        "(P0_BOUND_REASON_REQUIRED). " +
        "replay_give_up applies again give-ups, the messages the daemon's intake gave up on because their handling kept " +
        "failing or they did not decode, which the daemon keeps whole. The daemon runs each one through the handling a " +
        "live delivery takes and publishes nothing to the stream, so replay once the fix for a record's last error runs in " +
        "the daemon. Name giveUp, one record's id, as the intake-gave-up notice names it, or consumer and throughSeq, every " +
        "open record of that consumer at or below that stream sequence: read_state's summary gives each consumer's open " +
        "count and newest seq. By its id a replay takes a discarded record too, so a wrong discard can be undone. One call " +
        "takes at most 100 records, in stream order, and goes on past a record that fails. The answer is the daemon's: " +
        "replayed, each record's id, consumer, streamSeq and outcome, and remaining, how many open records of the selection " +
        "are left for another call. applied, already applied and no fact close the record; failed, with its error, leaves " +
        "the record as it was. " +
        "discard_give_up (giveUp, or consumer and throughSeq, and reason) closes the records it names with your reason and " +
        "applies nothing: use it for a message that can never apply. The answer is discarded, the id of each record it " +
        "closed. The daemon refuses a call that names both forms or neither, and a discard whose reason is blank or longer " +
        "than 2,048 characters (GIVE_UP_REQUEST_INVALID), an id of no give-up of this project (GIVE_UP_NOT_FOUND), a replay " +
        "of a record a replay closed and a discard of a closed record, naming how and when it closed (GIVE_UP_CLOSED), an " +
        "id a running replay holds (GIVE_UP_BEING_REPLAYED), and every call to a daemon that runs no intake (NO_INTAKE). ",
    }),
    defaultInactive: true,
    parameters: toolSchema(pi),
    execute: async (_id, parameters, signal, onUpdate, context) => {
      // The writes the daemon applies at most once however often they arrive (handoff_complete,
      // sign_off, register_gate, register_plan, stop_task) wait out its restart until the
      // agent's abort.
      // The retry notice goes out once as a partial result, which Oh My Pi shows in its TUI and
      // RPC event stream; the model sees only the final result.
      const restart: DaemonRestartRetry = {
        ...restartClock,
        ...(signal === undefined ? {} : { signal }),
        onRetrying: (message) => {
          if (typeof onUpdate === "function") {
            onUpdate({ content: [{ type: "text", text: message }], details: {} });
          }
        },
      };
      try {
        const active = session(context);
        const operation = requiredString(parameters, "legion", "op");
        if (!OPERATIONS[active.kind].includes(operation)) {
          throw new Error(
            `${operation} is not available to ${active.kind === "architect" ? "an" : "a"} ${active.kind} session`
          );
        }
        if (active.kind !== "controller" && isPhaseOp(operation)) {
          const answer = await executePhaseOp(
            { daemon: daemon(), claim: active, build: BUILD, handoffReport, branchHead, restart },
            parameters
          );
          // `ready_for_update` answers the pod's update message, and the worker then waits for its
          // process to be replaced rather than working, so the turn it ends after answering earns
          // no reminder (the `update-answered` input of `@legion/pi-shared/phase-stall`).
          if (operation === "ready_for_update") onUpdateAnswered(context);
          return jsonSuccess(answer);
        }
        assertOperationInput(parameters, operation);
        const client = daemon();
        if (active.kind === "controller") {
          // A controller session holds no claim, so it cannot reach `executePhaseOp`, which
          // mints from one. It answers the same values here: this build's package, version and
          // contract, and the contract the daemon states on the health route.
          if (operation === "read_build") {
            return jsonSuccess(await readBuild({ daemon: client, build: BUILD }));
          }
          if (operation === "read_state") return readState(await client.state(), parameters);
          if (isAgentAction(operation)) {
            // Validated whole before its grant is minted with the registration's secret. The
            // daemon decides which agents it reaches.
            const issue = requiredString(parameters, operation, "issue");
            const role = LEGION_ROLES.find((candidate) => candidate === parameters.role);
            if (role === undefined) {
              throw new Error(`${operation} requires role ${LEGION_ROLES.join(", ")}`);
            }
            const { grantId } = await controllerGrant(active.sessionID);
            return await agentAction(client, operation, { grantId, issue, role });
          }
          // The project's pause and its resume name no issue: the daemon acts on its own project.
          // Each is validated whole before its grant is minted, and each answer is the daemon's
          // own: the pause it began, or the pause it ended with how many held rows it let out.
          if (operation === "pause") {
            const reason = requiredString(parameters, operation, "reason");
            const { grantId } = await controllerGrant(active.sessionID);
            return jsonSuccess(await client.projectPause({ grantId, reason }));
          }
          if (operation === "resume") {
            const { grantId } = await controllerGrant(active.sessionID);
            return jsonSuccess(await client.projectResume({ grantId }));
          }
          // The P0 bound's set and clear name no issue either, and are validated whole before the
          // grant is minted; each answer is the daemon's own: the bound in force after the change.
          if (operation === "set_p0_bound" || operation === "clear_p0_bound") {
            const reason = requiredString(parameters, operation, "reason");
            if (operation === "clear_p0_bound") {
              const { grantId } = await controllerGrant(active.sessionID);
              return jsonSuccess(await client.p0BoundClear({ grantId, reason }));
            }
            const { bound, unbounded } = parameters;
            if ((bound === undefined) === (unbounded !== true)) {
              throw new Error(
                "set_p0_bound requires bound, a whole number from 1 to 2147483647, or unbounded true, not both"
              );
            }
            const checked = bound === undefined ? undefined : LegionP0BoundNumber.safeParse(bound);
            if (checked !== undefined && !checked.success) {
              throw new Error("set_p0_bound's bound is a whole number from 1 to 2147483647");
            }
            const { grantId } = await controllerGrant(active.sessionID);
            return jsonSuccess(
              await client.p0Bound(
                checked === undefined
                  ? { grantId, unbounded: true, reason }
                  : { grantId, bound: checked.data, reason }
              )
            );
          }
          // The replay and the discard of the intake's give-ups name no issue either. Each is
          // validated whole, its selection and the discard's reason, before its grant is minted,
          // and each answer is the daemon's own: each record the replay took with how it ended and
          // how many are left, or the ids the discard closed.
          if (operation === "replay_give_up") {
            const selection = giveUpSelection(parameters, operation);
            const { grantId } = await controllerGrant(active.sessionID);
            return jsonSuccess(await client.intakeReplay({ grantId, ...selection }));
          }
          if (operation === "discard_give_up") {
            const selection = giveUpSelection(parameters, operation);
            const reason = requiredString(parameters, operation, "reason");
            const { grantId } = await controllerGrant(active.sessionID);
            return jsonSuccess(await client.intakeDiscard({ grantId, ...selection, reason }));
          }
          // replace_pod and set_status, each validated whole before its grant is minted. Every
          // other operation of the controller's is answered above, so one that reaches here is
          // named, never run as either.
          if (operation === "replace_pod") {
            // The daemon decides whose pod it opens a round over, and answers the round whole.
            const issue = requiredString(parameters, operation, "issue");
            const { grantId } = await controllerGrant(active.sessionID);
            return jsonSuccess(await client.issuePodUpdate({ grantId, issue }));
          }
          if (operation !== "set_status")
            throw new Error(`Unsupported legion operation: ${operation}`);
          const issue = requiredString(parameters, operation, "issue");
          const status = ISSUE_STATUSES.find((candidate) => candidate === parameters.status);
          if (status === undefined) {
            throw new Error(`set_status requires status ${ISSUE_STATUSES.join(", ")}`);
          }
          // The daemon writes the status at this sequence and refuses one that is missing or
          // below 1 (MISSING_FIELD), so such a call is refused here, before a grant is minted.
          const sequence = parameters.sequence;
          if (!isWholeFromOne(sequence)) {
            throw new Error(
              "set_status requires sequence, the last_seq of your newest reading of the issue"
            );
          }
          const { grantId } = await controllerGrant(active.sessionID);
          await client.issueStatus({ grantId, issue, status, expectedSequence: sequence });
          return jsonSuccess({});
        }
        switch (operation) {
          case "register_gate": {
            const parsedVersion = LegionGateRegisterRequest.shape.version.safeParse(
              parameters.version
            );
            if (!parsedVersion.success) {
              throw new Error("register_gate requires a positive integer version");
            }
            const version = parsedVersion.data;
            // The gate is the tree root's, registered by the root's own architect, as the daemon
            // requires: anyone else is refused before a lookup could answer for the wrong issue.
            const issue = requiredString(parameters, operation, "issue");
            if (active.issue !== active.tree) {
              throw new Error(
                `the design gate belongs to the tree root ${active.tree}; its root architect registers it`
              );
            }
            if (issue !== active.issue) {
              throw new Error(
                `the design gate belongs to the tree root ${active.tree}; register it there`
              );
            }
            const reference = requiredString(parameters, operation, "artifactId");
            // The step the document is for; a deployment that gates one step takes the
            // registration without it, and one that gates several refuses it.
            const named = LegionGateRegisterRequest.shape.step.safeParse(parameters.step);
            if (!named.success) {
              throw new Error(`register_gate's step is one of ${DESIGN_GATE_STEPS.join(", ")}`);
            }
            const step = named.data;
            // A basis is checked whole before anything is read, Dispatch or the daemon.
            const basis = registrationBasis(parameters);
            let artifactId: string;
            let basisFields: { basisArtifactId?: string; basisVersion?: number; reason?: string } =
              {};
            if (basis === undefined) {
              artifactId = await documentIdOf("register_gate", dispatch, issue, reference);
            } else {
              const board = await dispatch();
              if (board === undefined) {
                throw new Error(
                  `register_gate cannot register ${issue} on a basis: this pane has no Dispatch configured, where the tool reads the root's document for an open ask block`
                );
              }
              // A basis opens the step with no person's review of the root's own document, so a
              // question that document still puts to a person refuses the call here, with the
              // test `dispatch request-approval` makes, and the daemon is asked nothing.
              const own = await lookUpDocument("register_gate", issue, reference, () =>
                resolveIssueDocument(board, issue, reference)
              );
              await refuseOpenDecisionBlocks(board, own, OPEN_BLOCKS_UNDER_A_BASIS);
              artifactId = own.artifact.id;
              // A reference names its own issue, the ancestor's, which is where it is looked up, an
              // artifact id it carries as well as a slug: a document of another issue is refused,
              // naming the reference and the issue. A bare artifact id names no issue, and goes to
              // the daemon as it is.
              const ancestor = basis.document;
              const basisArtifactId =
                "id" in ancestor
                  ? ancestor.id
                  : await lookUpDocument("register_gate", ancestor.issue, ancestor.document, () =>
                      resolveIssueDocumentId(board, ancestor.issue, ancestor.document)
                    );
              basisFields = { basisArtifactId, basisVersion: basis.version, reason: basis.reason };
            }
            // The fact is keyed by the gate's issue, generation, step, document, version and
            // Dispatch sequence, and by its basis document, version and pending state; a repeat
            // after the sequence moved is a re-registration the gate absorbs.
            await retryWhileDaemonRestarts(
              "register_gate",
              async () =>
                client.gateRegister({
                  grantId: await mintClaimGrant(client, active),
                  issue,
                  artifactId,
                  version,
                  ...(step === undefined ? {} : { step }),
                  ...basisFields,
                }),
              restart
            );
            return jsonSuccess({});
          }
          case "register_plan": {
            // The owner gives the plan of any issue of its tree, a child the daemon has not
            // recorded yet included; which issues those are is the daemon's to hold
            // (ISSUE_OUTSIDE_TREE), so the call is checked whole here and nothing more.
            const issue = requiredString(parameters, operation, "issue");
            const reference = requiredString(parameters, operation, "artifactId");
            const version = parameters.version;
            if (typeof version !== "number" || !Number.isSafeInteger(version) || version < 1) {
              throw new Error("register_plan requires a positive integer version");
            }
            const artifactId = await documentIdOf("register_plan", dispatch, issue, reference);
            // The daemon judges every give against its store: a repeat of a registration it
            // applied is answered as taken while that version is in force, and writes nothing.
            const taken = await retryWhileDaemonRestarts(
              "register_plan",
              async () =>
                client.planRegister({
                  grantId: await mintClaimGrant(client, active),
                  issue,
                  artifactId,
                  version,
                }),
              restart
            );
            return jsonSuccess(taken);
          }
          case "stop_task": {
            const issue = requiredString(parameters, operation, "issue");
            const task = requiredString(parameters, operation, "task");
            // A repeat after a stop that landed finds the task stopped and changes nothing.
            await retryWhileDaemonRestarts(
              "stop_task",
              async () =>
                client.taskStop({ grantId: await mintClaimGrant(client, active), issue, task }),
              restart
            );
            return jsonSuccess({});
          }
          case "release_children": {
            const issues = parameters.issues;
            if (!Array.isArray(issues) || !issues.every((issue) => typeof issue === "string")) {
              throw new Error("release_children requires issues");
            }
            const grantId = await mintClaimGrant(client, active);
            return jsonSuccess(await client.waveRelease({ grantId, issues }));
          }
          case "retry_or_escalate": {
            const decision = parameters.decision;
            if (decision !== "retry" && decision !== "escalate") {
              throw new Error("retry_or_escalate requires decision retry or escalate");
            }
            // The reason is optional: one given is written into the task the restarted role is
            // given and into the daemon's own log line for the release, and a call that names
            // none is unchanged.
            const reason =
              parameters.reason === undefined
                ? {}
                : { reason: requiredString(parameters, operation, "reason") };
            const task = namedTask(parameters, operation);
            const grantId = await mintClaimGrant(client, active);
            await client.phaseRetry({
              grantId,
              issue: requiredString(parameters, operation, "issue"),
              decision,
              ...reason,
              ...task,
            });
            return jsonSuccess({});
          }
          case "sign_off": {
            // A repeat after a sign-off that landed finds the issue out of accepting, at its task's next
            // step, in merging, or in retro on a run that started before this release, and changes nothing.
            const issue = requiredString(parameters, operation, "issue");
            const task = namedTask(parameters, operation);
            await retryWhileDaemonRestarts(
              "sign_off",
              async () =>
                client.signOff({ grantId: await mintClaimGrant(client, active), issue, ...task }),
              restart
            );
            return jsonSuccess({});
          }
          case "withdraw_defect": {
            // Checked whole before the grant is minted; the daemon holds who may take a report
            // back, and answers the withdrawal whole.
            const issue = requiredString(parameters, operation, "issue");
            const defect = requiredString(parameters, operation, "defect");
            const reason = requiredString(parameters, operation, "reason");
            const grantId = await mintClaimGrant(client, active);
            return jsonSuccess(await client.withdrawDefect({ grantId, issue, defect, reason }));
          }
          case "close_root": {
            const grantId = await mintClaimGrant(client, active);
            await client.rootClose({
              grantId,
              issue: requiredString(parameters, operation, "issue"),
              reason: requiredString(parameters, operation, "reason"),
            });
            return jsonSuccess({});
          }
          case "rerun_child": {
            const grantId = await mintClaimGrant(client, active);
            await client.childRerun({
              grantId,
              issue: requiredString(parameters, operation, "issue"),
            });
            return jsonSuccess({});
          }
          default:
            throw new Error(`Unsupported legion operation: ${operation}`);
        }
      } catch (error) {
        return toolFailure(error);
      }
    },
  };
}
