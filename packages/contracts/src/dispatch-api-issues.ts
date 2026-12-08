import { z } from "zod";
import type { IssueCollaboratorPerson } from "./dispatch-api.generated";
import { ActorSchema, ExternalLinkSchema } from "./dispatch-api-core";
import { referenceChangesFields } from "./dispatch-api-refs";
import { ISSUE_COMPONENTS_MODES, type ISSUE_ROUTE_STATUSES } from "./dispatch-tools";
import { legionStepRole } from "./legion-claim-recovery";

/**
 * The issue: the row, what resolves on each read of it, and the payloads of every `issue.*` and
 * `child.*` event. Each payload is `z.output` of the schema beside it, so the row and the event
 * that reports it are written once.
 */

/** An issue's coarse priority, `0` (`P0`, highest) through `3`. */
export const IssuePrioritySchema = z.union([
  z.literal(0),
  z.literal(1),
  z.literal(2),
  z.literal(3),
]);

export type IssuePriority = z.output<typeof IssuePrioritySchema>;

export type IssueComponentsMode = (typeof ISSUE_COMPONENTS_MODES)[number];

/**
 * An issue's effective component attachment, resolved on read: the nearest issue of its own
 * project on its parent chain (itself first) with its own attachment decides, and
 * `inherited_from` names it when that is an ancestor. Mode `inherit` with `inherited_from` null
 * means no ancestor of its project chose (unassigned). `ids` is the effective set of live
 * component ids; `unknown` the effective ids a re-import has since retired; `reason` is set for
 * mode `none`.
 */
export const IssueComponentsSchema = z
  .strictObject({
    mode: z.enum(ISSUE_COMPONENTS_MODES),
    ids: z.array(z.string()),
    unknown: z.array(z.string()),
    reason: z.string().nullable(),
    inherited_from: z.string().nullable(),
  })
  .readonly();

/**
 * The session (or human) working an issue: who claimed it and when. At most one claim exists
 * at a time, and it is not the issue's `route` (where messages go) or its `assignee` (the
 * human who answers its asks). A claim and the issue's status are separate records: claiming
 * never moves the status, and no status change claims.
 */
export const IssueClaimSchema = z
  .strictObject({
    actor: ActorSchema,
    /** RFC3339 timestamp of the claim. */
    at: z.string(),
  })
  .readonly();

/**
 * The state of the session holding an issue's claim, as an issue read reports it beside the
 * claim: `live`, `unresponsive` (past the live window, inside the gone horizon - stalled, not
 * gone, and still the holder), `gone` (past the horizon, or no registration at all), or
 * `unknown` when the Envoy listener gave the read no list to judge it by.
 */
export type IssueClaimHolderState = "live" | "unresponsive" | "gone" | "unknown";

/**
 * What an issue read says about the session holding its claim. It is resolved on read from the
 * server's copy of the listener's session list, at most 5 s old, stored in no table and never on
 * an event payload - which is why it sits beside `claim` rather than inside it: `IssueClaim` is
 * the payload of `issue.claimed` and `issue.released`, and a read-time state must not persist
 * into one. A claim write judges the holder again, against the listener's authoritative
 * per-session read, so the two can disagree by the age of that copy.
 *
 * All three are null when nobody holds the issue, and when a person does: a human holder has no
 * session to be live or gone, and is released by a person alone.
 */
export interface IssueClaimLiveness {
  readonly holder_state: IssueClaimHolderState | null;
  /** RFC3339 timestamp of the holder's last registration; null when the read cannot say. */
  readonly last_seen: string | null;
  /**
   * RFC3339 timestamp from which another agent may take or release the claim without `force`:
   * the holder's `last_seen` plus `ISSUE_CLAIM_UNRESPONSIVE_GRACE_MS` while it is unresponsive,
   * the read's own time once the holder is gone, and null for a `live` holder, which no waiting
   * frees, and for an `unknown` one, which this read cannot judge.
   */
  readonly takeable_at: string | null;
}

export const issueFields = {
  key: z.string(),
  project: z.string(),
  number: z.number().int(),
  title: z.string(),
  status: z.string(),
  priority: IssuePrioritySchema.nullable(),
  /** The priority the issue works at: its own `priority`, else that of the nearest issue above it
   *  on its parent chain that has one, in any project and within 32 links, else null. Dispatch
   *  orders, filters and counts issues by it, and a write that makes it P0 can need the `p0`
   *  scope (`DISPATCH_SCOPES` says when). The server writes it on every issue read and on the
   *  issue of every `issue.*` event, null included; it is absent from a Dispatch release that
   *  sends no `resolved_priority`, whose readers take the issue's own `priority` instead. */
  resolved_priority: IssuePrioritySchema.nullable().optional(),
  /** The key of the issue `resolved_priority` comes from, of any project; null where the priority
   *  is the issue's own or there is none. Absent from a Dispatch release that sends no
   *  `resolved_priority`. */
  priority_from: z.string().nullable().optional(),
  rank: z.string(),
  labels: z.array(z.string()),
  parent: z.string().nullable(),
  /** Issue keys this issue waits on, of any project, sorted. */
  blocked_by: z.array(z.string()),
  /** Every priority this issue advances: the ones it states itself and, marked `inherited`, the
   *  ones an issue above it states. Absent from a Dispatch older than priorities. */
  advances: z
    .array(z.strictObject({ id: z.string(), inherited: z.boolean() }).readonly())
    .nullable()
    .optional(),
  /** The revision of the issue's own `advances` set, which a whole-set write carries so two
   *  writers cannot each move a relation off the same read. Absent from a Dispatch older than
   *  priorities. */
  advances_revision: z.number().int().optional(),
  /** Lowercase email of the person who answers this issue's asks; null when unassigned. */
  assignee: z.string().nullable(),
  claim: IssueClaimSchema.nullable(),
  components: IssueComponentsSchema,
  external_links: z.array(ExternalLinkSchema),
  route: z.string().nullable(),
  /** The issue's own repository, owner/name: any repository GitHub could hold. Null when the
   *  issue names none of its own. */
  repo: z.string().nullable(),
  /** The repository Dispatch resolves for the issue: its own, else its nearest ancestor's in its
   *  own project, else the project's default repository (`Project.default_repo`), else null.
   *  Legion records it when it first records the issue. */
  resolved_repo: z.string().nullable(),
  /** The day the issue is due, `YYYY-MM-DD`; null when none is set. Absent from a Dispatch older
   *  than due dates. */
  due_date: z.string().nullable().optional(),
  /** Null for issues created before Dispatch recorded their creator. */
  created_by: ActorSchema.nullable(),
  created_at: z.string(),
  updated_at: z.string(),
  closed_at: z.string().nullable(),
  primary_artifact_id: z.string(),
  /** The issue's Verification document, the one created as `verification.md`, and its Plan, the
   *  one created as `plan.md` (`Artifact.role`); `""` when the issue holds none. Absent from a
   *  Dispatch older than document roles. */
  verification_artifact_id: z.string().optional(),
  plan_artifact_id: z.string().optional(),
  /** The id of the issue's decisions document while it stands, `""` once the decisions step
   *  retires it. No reader of this build reads it; a page of the release before does. */
  // kept for one release: compat-objects
  decisions_artifact_id: z.string().optional(),
  last_seq: z.number().int(),
};

export const IssueSchema = z.strictObject(issueFields).readonly();

/**
 * Whether an issue's route reaches a running session right now: `live` when a live session
 * holds the role or the routed session is live, `no_holder` when nobody live holds the role (it
 * is unclaimed or its holder's session lapsed) or the session is not live, `unknown` when the
 * Envoy listener gave no list to judge it by (never read as live, nor as `no_holder`).
 */
export type IssueRouteStatus = (typeof ISSUE_ROUTE_STATUSES)[number];

/**
 * Why a route reads `unknown`: `refilling` when the Envoy listener answered that its agent list
 * is refilling (it will be back in a moment, and a missing holder there says nothing), and
 * `unreachable` when the listener is not configured, did not answer, or failed otherwise.
 */
export type IssueRouteStatusReason = "refilling" | "unreachable";

/**
 * Every issue read (the detail, the list, the pinned list) and every ask read (`AskReach`, for
 * the ask's issue's route) resolves this from the server's copy of the listener's session list,
 * at most 5 s old. It is stored in no table and is never on an event payload, which is why it is
 * not a field of `Issue`. All three are null when there is no route.
 */
export interface IssueRouteReach {
  readonly route_status: IssueRouteStatus | null;
  /** The live session the route reaches; set only when `route_status` is `live`. */
  readonly route_holder: string | null;
  /** Why the route could not be judged; set exactly when `route_status` is `unknown`. */
  readonly route_status_reason: IssueRouteStatusReason | null;
}

/** When a check runs: before the merge, after it, or against the default branch. The closed
 *  enum `pmdoc/schema/blocks.json` declares under the `when` attribute's `choices`. */
export const CheckWhenSchema = z.enum(["before_merge", "after_merge", "default_branch"]);

export type CheckWhen = z.output<typeof CheckWhenSchema>;

/** How an issue counts for a component; the strongest wins when several apply. */
export type ArchitectureTreeAttachment = "direct" | "inherited" | "contained";

/** One way a collaborator worked an issue, in the order `reasons` lists them. The reason set is
 *  the handler's own (`issue_collaborators.go`'s `collaboratorReasons`), so the document carries
 *  it as a closed union on each `reasons` array rather than as a schema of its own; this
 *  projects one element of that array, which is the name a consumer imports. */
export type CollaboratorReason = NonNullable<IssueCollaboratorPerson["reasons"]>[number];

/** What an `issue.created`, `issue.updated` or `issue.closed` write changed, read in its own
 *  transaction. Each field is absent from every other `issue.*` type and from an event written
 *  before the fields existed, which a reader takes as "anything may have changed". */
export const issueEventChangesFields = {
  /** Each field whose value the write moved, of `title`, `status`, `closed_at` (for a close or a
   *  reopen), `rank`, `priority`, `resolved_priority`, `priority_from`, `assignee`, `parent`,
   *  `labels`, `route`, `repo`, `due_date`, `components`, `advances`, `blocked_by` and
   *  `external_links`; for `issue.created`, every field the new issue holds a value in.
   *  `resolved_priority` and `priority_from` move with the priority the issue takes and the issue
   *  it takes it from, which a write of its own priority or of its parent can move, together or
   *  either alone. A write that moves them on the issues under the written one, in any project,
   *  also appends one `issue.updated` on each of those issues whose `changed` names only those of
   *  the two that moved; such an event is quiet, and wakes no session. */
  changed: z.array(z.string()).optional(),
  /** The issue's parent chain after the write, parent first up to the root; `[]` for a root. */
  ancestors: z.array(z.string()).optional(),
  /** Present only when the status or the assignee moved: for a close or a reopen every login
   *  with a Replies row on one of the issue's open asks, for an assignee move the assignee the
   *  issue was taken from and the one it was given to - a side holding nobody named as the
   *  project's default assignee, the person the issue's questions reach while nobody holds it -
   *  for the two together the sorted union of both, and for any other status move `[]`. */
  thread_logins: z.array(z.string()).optional(),
  /** On an `issue.created` whose create went past the near-copy refusal with `force`: `past`
   *  names the issues that refusal named, and is the empty list when the check did not answer.
   *  A forced create the refusal would not have stopped carries no `forced` at all. */
  forced: z
    .strictObject({ past: z.array(z.string()) })
    .readonly()
    .optional(),
  /** Present when the write used the registered controller's authority to make work P0. */
  p0_role: z.literal("controller").optional(),
  /** Present only on the `issue.updated` or `issue.closed` of a marked status write
   *  (`POST /api/v2/issues/{key}/status-writes`): the UUID its caller sent, which names the one
   *  write that made the event. No other event of that write carries it, and no event of any
   *  other write does. A Dispatch older than the route sends no member, and the bus's reading
   *  (`IssueEventPayloadSchema`) drops it. */
  write_id: z.uuid().optional(),
};

export const IssueEventChangesSchema = z.strictObject(issueEventChangesFields).readonly();

export type IssueEventChanges = z.output<typeof IssueEventChangesSchema>;

/** Every `issue.*` event payload is the issue row, flat, plus what the write moved in the
 *  reference graph: a new issue's spec text is indexed in the creating transaction. */
export const WrittenIssueEventPayloadSchema = z
  .strictObject({ ...issueFields, ...referenceChangesFields, ...issueEventChangesFields })
  .readonly();

export type IssueEventPayload = z.output<typeof WrittenIssueEventPayloadSchema>;

/**
 * What a reader of the bus makes of an `issue.*` payload: the fields Dispatch clients read
 * today, each optional because an event retained from before a field existed carries none, and
 * everything else dropped. A frame is untrusted, so a malformed display field must not discard a
 * valid event header, and `forced` is read loosely for the same reason.
 */
export const IssueEventPayloadSchema = z.object({
  title: issueFields.title.optional(),
  labels: issueFields.labels.optional(),
  status: issueFields.status.optional(),
  priority: issueFields.priority.optional(),
  resolved_priority: issueFields.resolved_priority,
  priority_from: issueFields.priority_from,
  rank: issueFields.rank.optional(),
  route: issueFields.route.optional(),
  changed: issueEventChangesFields.changed,
  ancestors: issueEventChangesFields.ancestors,
  thread_logins: issueEventChangesFields.thread_logins,
  p0_role: issueEventChangesFields.p0_role,
  forced: z.object({ past: z.array(z.string()) }).optional(),
});

/**
 * `issue.claimed` and `issue.released`: who is working the issue now, whose claim this one
 * replaced or cleared, and why. `previous_claim` is present on a takeover (the holder's
 * session was no longer live), a release, and a close; the previous claimant's own agent
 * topic receives the event so it learns it no longer holds the work.
 */
export const issueClaimEventPayloadFields = {
  key: z.string(),
  status: z.string(),
  repo: z.string().nullable(),
  resolved_repo: z.string().nullable(),
  claim: IssueClaimSchema.nullable(),
  previous_claim: IssueClaimSchema.optional(),
  reason: z.enum(["claimed", "takeover", "forced", "released", "closed"]),
};

export const IssueClaimEventPayloadSchema = z.strictObject(issueClaimEventPayloadFields).readonly();

export type IssueClaimEventPayload = z.output<typeof IssueClaimEventPayloadSchema>;

/**
 * `issue.released` always says whose claim it cleared: the server appends the event only with a
 * claim in hand, whether the holder released it, a human did, or a close did. So readers of a
 * release never have to handle a missing previous claim, and must not pretend to.
 */
export const IssueReleasedEventPayloadSchema = z
  .strictObject({ ...issueClaimEventPayloadFields, previous_claim: IssueClaimSchema })
  .readonly();

export type IssueReleasedEventPayload = z.output<typeof IssueReleasedEventPayloadSchema>;

/** One pair of an issue's role holders as Dispatch stores it (`IssueRoleHolderRecord` of the
 *  route table, which `dispatch-api-owned.ts` holds this schema to): a role of an issue's claim,
 *  one of Legion's six or a role the deployment defines (`legionStepRole`), the session that holds
 *  it, and the time Dispatch first stored the pair. */
export const IssueRoleHolderRecordSchema = z
  .strictObject({ role: legionStepRole, session: z.string(), recorded_at: z.iso.datetime() })
  .readonly();

export type IssueRoleHolderRecord = z.output<typeof IssueRoleHolderRecordSchema>;

/**
 * `issue.role_holders_changed`: the Legion daemon's publication of an issue's role holders
 * (`PUT /api/v1/issues/{key}/role-holders`) changed the fold, one session per role. `holders` is
 * the fold it stored and `previous_holders` the fold it replaced, each in the route's order
 * (Legion's six in workflow order, then each role the deployment defines by name); the event's
 * actor is the daemon's session and its `created_at` the time of the write, so the issue's log says
 * which session held each role at a past time. A publication that leaves the fold as it stands
 * appends none, and the log holds no change made before the release that writes the event. Quiet: it
 * wakes nobody. Strict: the Go writer (`issueRoleHoldersChange` in
 * `packages/envoy/internal/dispatch/api/issue_role_holders.go`) emits exactly these three fields.
 */
export const IssueRoleHoldersChangedEventPayloadSchema = z
  .strictObject({
    key: z.string(),
    holders: z.array(IssueRoleHolderRecordSchema),
    previous_holders: z.array(IssueRoleHolderRecordSchema),
  })
  .readonly();

export type IssueRoleHoldersChangedEventPayload = z.output<
  typeof IssueRoleHoldersChangedEventPayloadSchema
>;

/**
 * `issue.deployed`: the delivery timeline's word that the issue's pull request reached production,
 * written once per pull request the moment the timeline first knows the production run that
 * shipped it (by intake or by the reconcile), with the system actor `delivery-timeline`, and
 * published on the issue's subject (`notifications.dispatch.issue.<KEY>.issue.deployed`) as every
 * issue event is. `repo` and `number` name the pull request, `run_id` the production run, and
 * `completed_at` when that run's production job completed, in UTC. The Legion daemon no longer
 * reads it: nothing a deployment publishes wakes a production check. Strict: the Go writer
 * (`packages/envoy/internal/dispatch/delivery/deployed.go`) emits exactly these four fields.
 */
export const IssueDeployedEventPayloadSchema = z.strictObject({
  repo: z.string(),
  number: z.number().int().positive(),
  run_id: z.number().int().positive(),
  completed_at: z.iso.datetime(),
});

export type IssueDeployedEventPayload = z.output<typeof IssueDeployedEventPayloadSchema>;

/** A recorded build that wakes an open issue with a stored live-check result in this repository. */
export const DeployRecordedEventPayloadSchema = z.strictObject({
  repo: z.string(),
  program: z.string(),
  commit: z.string(),
  deployed_at: z.string(),
  source: z.enum(["delivery_run", "route"]),
});
export type DeployRecordedEventPayload = z.output<typeof DeployRecordedEventPayloadSchema>;

export const childStatusEventPayloadFields = {
  child_key: z.string(),
  from: z.string(),
  to: z.string(),
};

export const WrittenChildStatusEventPayloadSchema = z
  .strictObject(childStatusEventPayloadFields)
  .readonly();

export type ChildStatusEventPayload = z.output<typeof WrittenChildStatusEventPayloadSchema>;

/** What a reader of the bus makes of a `child.status` payload: each field optional, because a
 *  frame is untrusted and a missing one must not discard the event. */
export const ChildStatusEventPayloadSchema = z.object({
  child_key: childStatusEventPayloadFields.child_key.optional(),
  from: childStatusEventPayloadFields.from.optional(),
  to: childStatusEventPayloadFields.to.optional(),
});

export const ChildEventPayloadSchema = z.strictObject({ child_key: z.string() }).readonly();

export type ChildEventPayload = z.output<typeof ChildEventPayloadSchema>;

/** `result.recorded`: one result recorded against a check, appended on the **check's** issue and
 *  naming in `issue` the issue it was recorded on. */
export const CheckResultEventPayloadSchema = z
  .strictObject({
    result_id: z.string(),
    issue: z.string(),
    check_issue: z.string(),
    check_artifact_id: z.string(),
    check_block_id: z.string(),
    check_version: z.number().int(),
    when: CheckWhenSchema,
    verdict: z.enum(["pass", "fail"]),
    role: z.string(),
    commit_sha: z.string(),
  })
  .readonly();

export type CheckResultEventPayload = z.output<typeof CheckResultEventPayloadSchema>;

/** `result.retracted`: one recorded result marked wrong, appended on the **check's** issue as
 *  `result.recorded` is, and naming in `issue` the issue the result was recorded on. The result
 *  itself is neither updated nor deleted, and `reason` is why it is wrong. */
export const CheckResultRetractedEventPayloadSchema = z
  .strictObject({
    result_id: z.string(),
    issue: z.string(),
    check_issue: z.string(),
    check_block_id: z.string(),
    commit_sha: z.string(),
    reason: z.string(),
  })
  .readonly();

export type CheckResultRetractedEventPayload = z.output<
  typeof CheckResultRetractedEventPayloadSchema
>;

/** `issue.pull_request_attribution_changed`: a pull request Dispatch credited to one issue now
 *  belongs to another, which changes what that issue's results are measured against. One event
 *  goes on the issue it left and one on the issue it reached, each carrying this payload;
 *  `from` and `to` are those two issues, either null and never both, and `source` is what
 *  decided the new one (`external_link`, `github_issue_link`, `branch`, `title_body`,
 *  `commit_message`, or `none` where the pull request is now credited to nobody). */
export const IssuePullRequestAttributionEventPayloadSchema = z
  .strictObject({
    repo: z.string(),
    number: z.number().int(),
    url: z.string(),
    from: z.string().nullable(),
    to: z.string().nullable(),
    source: z.string(),
  })
  .readonly();

export type IssuePullRequestAttributionEventPayload = z.output<
  typeof IssuePullRequestAttributionEventPayloadSchema
>;

/** `issue.pull_request_closed`: Dispatch closed a pull request and posted the GitHub comment
 *  named here. The event goes on the attributed issue. `status` is the issue's status at the
 *  close; `since` is when the issue entered that status, or the pull request's GitHub update
 *  time for the `idle` rule. */
export const IssuePullRequestClosedEventPayloadSchema = z
  .strictObject({
    repo: z.string(),
    number: z.number().int(),
    url: z.string(),
    rule: z.enum(["done", "backlog", "idle"]),
    status: z.string(),
    since: z.iso.datetime(),
    comment_id: z.number().int(),
    comment_url: z.string(),
  })
  .readonly();

export type IssuePullRequestClosedEventPayload = z.output<
  typeof IssuePullRequestClosedEventPayloadSchema
>;
