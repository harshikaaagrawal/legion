import type {
  Agent,
  ClaimHolderLiveness,
  CommentEventPayload,
  DispatchEvent,
  GraphEdgeKind,
  GraphReferences,
  Issue,
  IssueAdvance,
  IssueClaim,
  IssueComponents,
  IssueCoverage,
  IssueDetails,
  IssueProgress,
  IssueReferencesAnswer,
  IssueRouteStatus,
  MessageEventPayload,
  ReferenceLink,
} from "@legion/contracts";
import {
  actorLabel,
  claimHolds,
  claimTakeableAt,
  graphNodeKey,
  ISSUE_ROUTE_STATUSES,
  issueReferenceSections,
} from "@legion/contracts";
import { actorText, deletedMark, withEditedMark } from "../actor-text";
import { askAnswerText, textHead } from "../ask-answer";
import type { DispatchClient } from "../dispatch-http";
import { humanEditHead } from "../human-edit";
import { LEFT_OUT, leftOutAt, orLeftOut, type ReadCut } from "./as-of";
import { approvalLine, documentListLines } from "./document-targets";
import { linkFor } from "./links";
import { edgeLine, graphSectionLines, inboundWords } from "./render-graph";

/** The Components line of an issue read: the effective set with where it came from. At a cut
 *  (`asOf`) the set is left out: it is read from the component model now. */
function componentsLine(components: IssueComponents, asOf: string | undefined): string {
  const ids = components.ids ?? [];
  const unknown = components.unknown ?? [];
  const inherited =
    components.inherited_from === null ? "" : ` (inherited from ${components.inherited_from})`;
  const retired = unknown.length === 0 ? "" : ` (retired: ${unknown.join(", ")})`;
  switch (components.mode) {
    case "explicit":
      if (asOf !== undefined) return `Components: ${leftOutAt(asOf)}${inherited}`;
      return `Components: ${ids.length === 0 ? "none live" : ids.join(", ")}${inherited}${retired}`;
    case "none":
      return `Components: none — ${components.reason ?? ""}${inherited}`;
    case "inherit":
      return "Components: unassigned";
    default:
      return `Components: ${components.mode}${inherited}${asOf === undefined ? retired : ""}`;
  }
}

/** One `advances` entry as every printed read names it: the priority, marked own where the
 *  issue states it and inherited where an issue above it does. The issue read's Advances line
 *  and each row of `dispatch priorities` print it alike. */
export function advanceText(advance: IssueAdvance): string {
  return `${advance.id} (${advance.inherited ? "inherited" : "own"})`;
}

/** The Advances line of an issue read: each priority the issue serves, marked own where the
 *  issue states it and inherited where an issue above it does, then the revision of the issue's
 *  own set. An update that changes two or more priorities sends that revision as
 *  `advances_revision` (`--advances-revision` on the command line). A Dispatch server from before
 *  priorities sends no `advances`, and its answer is unknown, never none: none means the issue
 *  advances no priority. Such a server sends no revision either. A read that carries `advances`
 *  and no `advances_revision` prints the priorities with no revision, never a number the issue
 *  does not hold. */
function advancesLine(issue: {
  readonly advances?: readonly IssueAdvance[] | null;
  readonly advances_revision?: number;
}): string {
  if (issue.advances === undefined) {
    return "Advances: unknown (this Dispatch server predates priorities; upgrade it)";
  }
  const advances = issue.advances ?? [];
  const set = advances.length === 0 ? "no priority" : advances.map(advanceText).join(", ");
  const revision =
    issue.advances_revision === undefined ? "" : `; revision ${issue.advances_revision}`;
  return `Advances: ${set}${revision}`;
}

/**
 * How every agent surface names a claim's holder and says whether the claim still holds. The
 * name is `actorLabel` from `@legion/contracts`, the same function the dashboard's header, List
 * rows and Board cards call, so a session reading `dispatch_read` and a human reading the issue
 * page see one name for one holder; without a registry it falls back to the title the session
 * stamped on the claim, as the dashboard's does. Whether it holds is `claimHolds`, the judgement
 * the dashboard's claim chip makes too: a session the loaded registry does not list reads
 * "· not running", as the chip does, and its issue is free to claim; with no registry (`agents`
 * undefined) a session's claim reads "· liveness unknown", since nothing can say whether that
 * session runs. A person's claim, and a session the registry lists as live, carry no marker.
 *
 * `read` is the issue read's own answer about the holder, which only `dispatch_read` has; a list
 * row has none and is judged by the holder's own registry row instead (`holderLiveness`). Either
 * way a holder that has missed its heartbeats without ending reads
 * "· unresponsive since <last seen>, takeable at <time>". An agent deciding whether to take the
 * issue reads exactly that - wait until the second time, or pick it up now - so both times are
 * named, and the second is `claimTakeableAt`, the moment the server's own refusal names.
 *
 * `name` prints the holder's label: a one-line row passes the guard it prints a title through,
 * since an agent writes a session's title and the label is that title.
 */
export function claimText(
  claim: IssueClaim,
  agents: LiveAgents | undefined,
  {
    read = {},
    name = (label) => label,
    asOf,
  }: {
    read?: ClaimHolderLiveness;
    name?: (label: string) => string;
    asOf?: string | undefined;
  } = {}
): string {
  const titles = agents?.titles;
  // At a cut (`asOf`) whether a session holds the claim now is left out: neither the registry
  // nor the holder's liveness is read, and no word of the present is printed.
  if (asOf !== undefined) {
    const marker = claim.actor.kind === "session" ? ` · liveness ${leftOutAt(asOf)}` : "";
    return `${name(actorLabel(claim.actor, titles))} since ${claim.at}${marker}`;
  }
  const liveness = holderLiveness(claim, agents, read);
  const holding = claimHolds(claim, titles, liveness);
  const takeableAt = claimTakeableAt(liveness);
  const unresponsive =
    liveness.holder_state === "unresponsive" && liveness.last_seen != null
      ? ` · unresponsive since ${liveness.last_seen}${takeableAt === null ? "" : `, takeable at ${takeableAt}`}`
      : " · unresponsive";
  const marker =
    holding === "unknown"
      ? " · liveness unknown"
      : holding === "lapsed"
        ? " · not running"
        : holding === "unresponsive"
          ? unresponsive
          : "";
  return `${name(actorLabel(claim.actor, titles))} since ${claim.at}${marker}`;
}

/**
 * What a reader knows about a session claim's holder: the issue read's own answer wherever it
 * gave one, filled in from the holder's row in the live agent registry, which says the same
 * thing for a reader that has no such read. The registry lists an unresponsive session, because
 * an unresponsive session keeps its roles and its claims, so reading the list as membership
 * alone showed such a holder as plainly holding while `dispatch read` and the dashboard said
 * unresponsive (dispatch://INFRA-392, R5).
 */
function holderLiveness(
  claim: IssueClaim,
  agents: LiveAgents | undefined,
  read: ClaimHolderLiveness
): ClaimHolderLiveness {
  if (claim.actor.kind !== "session") return read;
  const row = agents?.liveness.get(claim.actor.id);
  if (row === undefined) return read;
  // Each field is omitted rather than set to undefined: a reader compiled with
  // exactOptionalPropertyTypes (claude-envoy) takes "absent" and "undefined" for different
  // things, and `null` is what either side says when it looked and could not tell.
  const holderState = read.holder_state ?? row.holder_state;
  const lastSeen = read.last_seen ?? row.last_seen;
  const takeableAt = read.takeable_at ?? row.takeable_at;
  return {
    ...(holderState === undefined ? {} : { holder_state: holderState }),
    ...(lastSeen === undefined ? {} : { last_seen: lastSeen }),
    ...(takeableAt === undefined ? {} : { takeable_at: takeableAt }),
  };
}

/**
 * The live agent registry behind one piece of output: each listed session's title, for naming a
 * holder, and what that session's own row says about it, for judging one.
 */
export interface LiveAgents {
  /** Session titles by session id, as `actorLabel` and `claimHolds` read them. */
  readonly titles: ReadonlyMap<string, string>;
  /** Each listed session's state and last registration, by session id (`agentLiveness`). */
  readonly liveness: ReadonlyMap<string, ClaimHolderLiveness>;
}

/**
 * The registry behind one piece of output: at most one `GET /api/v1/agents` per tool call, never
 * per row, and none at all unless a session holds something being rendered — the same gate the
 * dashboard applies with `useAgents(holdsSession)`.
 *
 * `undefined` is no registry: none was needed, the agents request failed, or the read is at a cut
 * (`cut`), where the registry, which answers the present only, is not read and is left out. Names
 * then fall back to the title each session stamped on its write. A session's claim then reads
 * "liveness unknown" (`claimText`) rather than running or not running, and at a cut it reads
 * "liveness left out at <cut>". A holder the registry does not list is the ordinary case, a
 * session that has ended, whose claim the next agent may take.
 */
export async function liveAgents(
  client: DispatchClient,
  needed: boolean,
  cut?: ReadCut
): Promise<LiveAgents | undefined> {
  if (!needed) {
    return undefined;
  }
  if (cut !== undefined) {
    cut.leave(LEFT_OUT.liveness);
    return undefined;
  }
  try {
    const agents = await client.listAgents();
    return {
      titles: new Map(agents.map((agent) => [agent.session_id, agent.title])),
      liveness: new Map(agents.map((agent) => [agent.session_id, agentLiveness(agent)])),
    };
  } catch {
    return undefined;
  }
}

/**
 * One agent row as a claim's reader judges it. A Dispatch server predating `state` names none,
 * and a claim is then judged by list membership alone, as it always was. The row's `last_seen`
 * is epoch milliseconds, where a claim's liveness carries RFC3339, and a row with no
 * registration behind it (0) names no time rather than 1970.
 */
function agentLiveness(agent: Agent): ClaimHolderLiveness {
  return {
    ...(agent.state === undefined ? {} : { holder_state: agent.state }),
    ...(agent.last_seen > 0 ? { last_seen: new Date(agent.last_seen).toISOString() } : {}),
  };
}

/** Whether a claim needs the live registry to be named: only a session has a title that moves. */
export function holdsSession(claim: IssueClaim | null | undefined): boolean {
  return claim?.actor.kind === "session";
}

export type RoutedIssue = Pick<Issue, "route"> &
  Partial<Pick<IssueDetails, "route_status" | "route_holder" | "route_status_reason">>;

/** Whether a `route_status` the server sent is one the words below judge. The wire type is an
 *  open string, so a status a newer Dispatch adds reads as the route alone. */
function isRouteStatus(value: string): value is IssueRouteStatus {
  return ISSUE_ROUTE_STATUSES.some((status) => status === value);
}

/** Whether the route is a role a live session holds, which the live registry names. */
export function routeHeldBySession(issue: RoutedIssue): boolean {
  return issue.route_status === "live" && issue.route?.startsWith("role:") === true;
}

/**
 * An issue's route as every agent surface reads it: where its messages go and whether that
 * reaches anyone, from the `route_status` the server resolved on this read. A route to a role
 * nobody holds, or to a session that is not running, reaches nobody as of the listener's session
 * list Dispatch last stored, at most 5 s old and the same on every server process, so it says
 * so - and says "right now", because a restarting session is absent for minutes. A route whose
 * holder is unresponsive still reaches it - the listener stores what is sent while it is silent
 * - so it names the state rather than reading as unreachable. An `unknown` route says why from
 * `route_status_reason`: a listener whose agent list is refilling did answer and will judge it
 * in a moment, while one that is unreachable (or a server too old to give a reason) did not
 * answer at all. `name` prints the holder's label, as `claimText`'s does. At a cut (`asOf`)
 * whether it reaches anyone is left out: it is read from the listener's session list now.
 */
export function routeText(
  issue: RoutedIssue,
  {
    titles,
    name = (label) => label,
    asOf,
  }: {
    titles?: ReadonlyMap<string, string> | undefined;
    name?: (label: string) => string;
    asOf?: string | undefined;
  } = {}
): string {
  if (issue.route === null) return "none";
  if (asOf !== undefined) {
    return `${issue.route} (whether it reaches anyone is ${leftOutAt(asOf)})`;
  }
  const holder = issue.route_holder ?? null;
  const holderLabel = holder === null ? null : name(titles?.get(holder) ?? holder);
  const reach: Record<IssueRouteStatus, string> = {
    live: routeHeldBySession(issue) && holder !== null ? ` (held by ${holderLabel})` : "",
    holder_unresponsive: issue.route.startsWith("role:")
      ? ` (its holder${holderLabel === null ? "" : ` ${holderLabel}`} is unresponsive: messages wait for it)`
      : " (that session is unresponsive: messages wait for it)",
    no_holder: issue.route.startsWith("role:")
      ? " (nobody holds it right now)"
      : " (that session is not running right now)",
    unknown:
      issue.route_status_reason === "refilling"
        ? " (the Envoy listener's agent list is refilling, so whether it reaches anyone is unknown; try again in a moment)"
        : " (the Envoy listener did not answer, so whether it reaches anyone is unknown)",
  };
  const status = issue.route_status;
  return issue.route + (status != null && isRouteStatus(status) ? reach[status] : "");
}

/**
 * One issue's progress as the tools print it: `tasks 3/7, children 2/5`, each part only when the
 * server counted it (`null` is a spec with no task list, an issue with no child), joined by sep.
 * Empty when neither counted.
 */
export function progressText(progress: IssueProgress | undefined, sep: string): string {
  if (progress === undefined) return "";
  const parts: string[] = [];
  if (progress.tasks !== null) parts.push(`tasks ${progress.tasks.done}/${progress.tasks.total}`);
  if (progress.children !== null) {
    parts.push(`children ${progress.children.done}/${progress.children.total}`);
  }
  return parts.join(sep);
}

/**
 * The priority an issue works at, as every line of the command that prints one writes it:
 * `P0 (from ACME-1)` where the issue has none of its own and takes it from the nearest issue above
 * it that has one (`priority_from`), `P2` where it is the issue's own, and undefined where the
 * issue resolves none. From a Dispatch release that sends no `resolved_priority`, the line prints
 * the issue's own `priority`, as it did before the server resolved one.
 */
export function priorityText(issue: {
  readonly priority: number | null;
  readonly resolved_priority?: number | null;
  readonly priority_from?: string | null;
}): string | undefined {
  if (issue.resolved_priority === undefined) {
    return issue.priority === null ? undefined : `P${issue.priority}`;
  }
  if (issue.resolved_priority === null) return undefined;
  const from = issue.priority_from ?? null;
  return `P${issue.resolved_priority}${from === null ? "" : ` (from ${from})`}`;
}

/** Which repository the issue targets and where it came from: its own, or resolved through its
 *  parent chain and the project's default repository. A Dispatch server from before the
 *  repository fields sends neither field, and its answer is unknown, never none: none means the
 *  server resolved no repository. */
function repositoryLine(issue: {
  readonly repo?: string | null;
  readonly resolved_repo?: string | null;
}): string {
  if (issue.resolved_repo === undefined) {
    return "Repository: unknown (this Dispatch server predates repository fields; upgrade it)";
  }
  if (issue.resolved_repo === null) return "Repository: none";
  if (issue.repo !== null && issue.repo !== undefined) return `Repository: ${issue.repo} (own)`;
  return `Repository: ${issue.resolved_repo} (inherited or project default)`;
}

/** The day the issue is due, or none. A Dispatch server from before due dates sends no
 *  `due_date`, and its answer is unknown, never none, as `repositoryLine` says of the
 *  repository. */
function dueDateLine(issue: { readonly due_date?: string | null }): string {
  if (issue.due_date === undefined) {
    return "Due date: unknown (this Dispatch server predates due dates; upgrade it)";
  }
  return `Due date: ${issue.due_date ?? "none"}`;
}

/** The warnings a read from a Dispatch server without the repository fields, without priorities
 *  or without due dates carries, one per field it lacks: each names the refusal this client does
 *  not make, so a session's clients can update before its server does. */
export function olderServerWarnings(issue: {
  readonly key: string;
  readonly resolved_repo?: string | null;
  readonly advances?: readonly IssueAdvance[] | null;
  readonly due_date?: string | null;
}): { readonly warnings?: readonly string[] } {
  const warnings = [
    ...(issue.resolved_repo !== undefined
      ? []
      : [
          `dispatch: warning: Dispatch issue is missing resolved_repo: this Dispatch server predates repository fields, so ${issue.key}'s repository is unknown; upgrade the server`,
        ]),
    ...(issue.advances !== undefined
      ? []
      : [
          `dispatch: warning: Dispatch issue is missing advances: this Dispatch server predates priorities, so the priorities ${issue.key} advances are unknown; upgrade the server`,
        ]),
    ...(issue.due_date !== undefined
      ? []
      : [
          `dispatch: warning: Dispatch issue is missing due_date: this Dispatch server predates due dates, so ${issue.key}'s due date is unknown; upgrade the server`,
        ]),
  ];
  return warnings.length === 0 ? {} : { warnings };
}

/** The edges into an issue node that `Referenced by:` prints from the graph read beside the rows
 *  of `linked_from`: a child's `child_of` and the `blocked_by` of an issue that waits on it. The
 *  graph read's other edges into the issue node are mentions, each of which `linked_from` holds
 *  too, and the `attached_to` of the issue's own documents, which are part of the issue and not
 *  nodes related to it. */
const STRUCTURAL_EDGES_IN: readonly GraphEdgeKind[] = ["child_of", "blocked_by"];

/** One row of the references read: the kinds of its links, the node at the far end, and the
 *  issue's node at the near end, which a row of `links` links from (`via`) and a row of
 *  `linked_from` links to (`to`). A row of `linked_from`, under `Referenced by:`, words its kinds
 *  from the issue's side, as a graph edge into the read node does (`inboundWords`): `mentions
 *  from` its source, `blocks` for a `blocked_by`. A row of `links`, under `References:`, is the
 *  issue's own link and carries its kinds as written, joined by `,`. A comment or message, or a
 *  block of one, carries its post's marks after its address, as a graph row does (`edgeLine`):
 *  `deletedMark` for a deleted one, and `editedMark` for an edited one. */
function referenceLinkLine({ kinds, node, via }: ReferenceLink, near: "via" | "to"): string {
  const address = node.ref ?? node.id;
  const target =
    node.deleted_at == null
      ? withEditedMark(address, node.edited_at)
      : `${address} · ${deletedMark(node.deleted_at, node.deleted_by)}`;
  const words = near === "to" ? inboundWords(kinds ?? []) : (kinds ?? []).join(",");
  return `- ${words} ${node.kind} ${target} · ${near} ${via.kind} ${via.id}`;
}

/** The `References:` lines of an answer from a build before the one-hop read, which answers its
 *  walk's documents alone: each with its depth, then the line that says the walk was cut. Such an
 *  answer gives `Referenced by:` nothing, so that section prints every edge of the graph read into
 *  the issue node, as it always did. This path lasts only while such a build is deployed. */
function memberLines(references: Pick<IssueReferencesAnswer, "members" | "truncated">): string[] {
  const members = references.members ?? [];
  return [
    ...(members.length === 0
      ? ["- none"]
      : members.map(
          ({ artifact, depth, via }) =>
            `- ${artifact.project}/${artifact.slug} · depth ${depth} via ${via.kind} ${via.id}`
        )),
    ...(references.truncated ? ["- more references beyond 8 hops"] : []),
  ];
}

/**
 * An issue read's `References:` lines, and its `Referenced by:` lines where the references read
 * gives that section more than the graph read's edges into the issue node.
 *
 * An answer with `links` lists one hop in each direction. `References:` lists each node the
 * issue's own content links to, and `Referenced by:` each node that links to the issue or to its
 * own content, then the issue node's structural edges in from the graph read. Each related node
 * prints once: a node of both lists prints under `References:`, marked as one that also
 * references the issue, and not under `Referenced by:` (`issueReferenceSections`), and a node
 * under `Links:` or at the source of a structural edge in prints there and not under
 * `References:`. A one-hop read cuts no walk, so no line says one was cut. An answer without
 * `links` prints as `memberLines` says.
 */
function referenceSections(
  references: IssueReferencesAnswer | string,
  incoming: GraphReferences | string,
  outgoing: GraphReferences | string
): { readonly references: readonly string[]; readonly referencedBy?: readonly string[] } {
  // A references read the server refused or could not serve, or one left out at a cut, names why
  // in one line, and `Referenced by:` prints every edge of the graph read into the issue node, as
  // it does for an answer without `links`.
  if (typeof references === "string") return { references: [`- ${references}`] };
  if (references.links === undefined) return { references: memberLines(references) };
  const sections = issueReferenceSections(references);
  const structural =
    typeof incoming === "string"
      ? []
      : (incoming.edges ?? []).filter((edge) => STRUCTURAL_EDGES_IN.includes(edge.kind));
  // The nodes another section prints: each under `Links:` and each source of a structural edge
  // in, which `Referenced by:` prints as that edge.
  const outgoingEdges = typeof outgoing === "string" ? [] : (outgoing.edges ?? []);
  const elsewhere = new Set(
    [...outgoingEdges, ...structural].map((edge) => graphNodeKey(edge.node))
  );
  const referencesLines = sections.references
    .filter(({ row }) => !elsewhere.has(graphNodeKey(row.node)))
    .map(({ alsoReferences, row }) => {
      const also = alsoReferences ? " · also references this issue" : "";
      return `${referenceLinkLine(row, "via")}${also}`;
    });
  // A graph read the server could not serve names why after the rows of `linked_from`, since the
  // structural edges in are its own.
  const referencedBy = [
    ...sections.referencedBy.map((row) => referenceLinkLine(row, "to")),
    ...(typeof incoming === "string"
      ? [`- ${incoming}`]
      : structural.map((edge) => edgeLine(edge, "in"))),
  ];
  return {
    references: referencesLines.length === 0 ? ["- none"] : referencesLines,
    referencedBy: referencedBy.length === 0 ? ["- none"] : referencedBy,
  };
}

/** An issue's read: its facts, `References:` and `Events:`, then the pictures its texts show and
 *  the issue node's `Node:` line, `Referenced by:` and `Links:` from the graph read of the issue
 *  node in each direction (`graph.incoming`, `graph.outgoing`). At a cut (`asOf`) the fields of
 *  the present it cannot give, its route's reach, its claim's liveness and its component set, read
 *  as left out, and so do the references read and the graph reads, which hold no history. */
export function issueSummary(
  issue: IssueDetails,
  events: readonly DispatchEvent[],
  references: IssueReferencesAnswer | string,
  pictures: readonly string[],
  graph: {
    readonly incoming: GraphReferences | string;
    readonly outgoing: GraphReferences | string;
  },
  linkBase: string | undefined,
  coverage: IssueCoverage | string,
  agents?: LiveAgents,
  asOf?: string
): string {
  const asks = issue.open_asks ?? [];
  const labels = issue.labels ?? [];
  const links = issue.external_links ?? [];
  const sections = referenceSections(references, graph.incoming, graph.outgoing);
  const spec = issue.artifacts?.find((artifact) => artifact.primary);
  const specApproval =
    spec === undefined ? undefined : approvalLine(spec, typeof issue.closed_at === "string");
  if (issue.priority === undefined) throw new Error("Dispatch issue is missing priority");
  if (issue.assignee === undefined) throw new Error("Dispatch issue is missing assignee");
  if (issue.components === undefined) throw new Error("Dispatch issue is missing components");
  if (issue.claim === undefined) throw new Error("Dispatch issue is missing claim");
  if (issue.external_links === undefined) {
    throw new Error("Dispatch issue is missing external_links");
  }
  const priority = priorityText(issue);
  return [
    `Title: ${issue.title}`,
    `Key: ${issue.key}`,
    // The issue's page, on the dashboard people open (DISPATCH_PUBLIC_URL when set), so an agent
    // asked about the issue repeats a link rather than building one; its reference where no base
    // prints (`linkFor`).
    `Link: ${linkFor(`/issues/${encodeURIComponent(issue.key)}`, linkBase)}`,
    `Status: ${issue.status}`,
    `Assignee: ${issue.assignee ?? "unassigned"}`,
    `Claimed by: ${issue.claim === null ? "nobody" : claimText(issue.claim, agents, { read: issue, asOf })}`,
    ...(priority === undefined ? [] : [`Priority: ${priority}`]),
    `Labels: ${labels.length === 0 ? "none" : labels.join(", ")}`,
    componentsLine(issue.components, asOf),
    advancesLine(issue),
    `Route: ${routeText(issue, { titles: agents?.titles, asOf })}`,
    repositoryLine(issue),
    dueDateLine(issue),
    `Progress: ${progressText(issue.progress, ", ") || "none"}`,
    ...(specApproval === undefined
      ? []
      : [`Spec ${specApproval.replace(/^Approval/, "approval")}`]),
    // What the spec's requirements lack: one line per gap, or the one line that says the spec
    // marks none. A gap refuses nothing; it is what the reader fixes before the work starts. A
    // read the server could not answer says so rather than reading as a spec with no gaps.
    ...(typeof coverage === "string"
      ? [`Coverage: ${coverage}`]
      : (coverage.gaps ?? []).map((gap) => `Coverage: ${gap}`)),
    // The links a person or an agent put on the issue — the pull request that delivers it among
    // them — which the issue page renders with their state; the reference graph below carries
    // only links between Dispatch nodes.
    "External links:",
    ...(links.length === 0
      ? ["- none"]
      : links.map((link) => `- ${link.url}${link.kind === undefined ? "" : ` (${link.kind})`}`)),
    // Every document, picture and file the issue holds, oldest first, which a document
    // reference's not-found hint points to once the issue holds more than the hint lists.
    "Documents:",
    ...documentListLines(issue.artifacts ?? [], asOf),
    "Open asks:",
    ...(asks.length === 0
      ? ["- none"]
      : asks.map((ask) => {
          const question: string | undefined = ask.question;
          return `- ${ask.id}: ${orLeftOut(question, asOf)}`;
        })),
    "References:",
    ...sections.references,
    "Events:",
    ...(events.length === 0 ? ["- none"] : events.map(eventLine)),
    ...pictures,
    ...graphSectionLines(graph.incoming, graph.outgoing, sections.referencedBy),
  ].join("\n");
}

export function logSummary(issue: IssueDetails, events: readonly DispatchEvent[]): string {
  return [
    `Key: ${issue.key}`,
    "Events:",
    ...(events.length === 0 ? ["- none"] : events.map(eventLine)),
  ].join("\n");
}

/**
 * The head an event of a comment or an issue message reads with: the head of the body it
 * carries, or, on a post its author deleted, the mark the read of the event carries in place of
 * every body. A `comment.deleted` or `message.deleted` event carries no body at all, and so does
 * every earlier event of a post once it is deleted, which is why the body is read for absence.
 * An event of a post its author edited carries the words that event carried, which a later edit
 * may have replaced: the post's own `created` event and every `edited` event but the last one
 * carry words that are gone, and the newest `edited` event carries the words the post holds now.
 * The read of the event stamps every event of such a post with the time of its last edit
 * (`attachPostMarks`, `api/events.go`), so the line names that time and a reader can tell which
 * it is meeting. A reader given stale words with no mark is the fault dispatch://INFRA-1523
 * exists for.
 *
 * The payload is named in the reading a `DispatchEvent` carries, the one Dispatch writes, so
 * its `deleted_by` is a `WrittenActor` and not the served row's `Actor`: a build with
 * `exactOptionalPropertyTypes` takes neither reading for the other
 * (`dispatch-api-spellings.test.ts`).
 */
function postEventHead(payload: CommentEventPayload | MessageEventPayload): string | undefined {
  if (payload.deleted_at != null) return deletedMark(payload.deleted_at, payload.deleted_by);
  if (payload.body === undefined) return undefined;
  return withEditedMark(textHead(payload.body), payload.edited_at);
}

/** The head of the text an event carries, so a log reads without opening each item. */
function eventHead(event: DispatchEvent): string | undefined {
  switch (event.type) {
    case "ask.opened":
    case "ask.anchor_refreshed":
    case "ask.edited":
    case "ask.handed_back":
    case "ask.resolved":
      return textHead(event.payload.question);
    case "ask.answered": {
      const previousAnswer = event.payload.previous_answer;
      return `${textHead(event.payload.question)} -> ${textHead(askAnswerText(event.payload.answer))}${previousAnswer === undefined ? "" : ` (was: ${textHead(askAnswerText(previousAnswer))})`}`;
    }
    case "ask.asked_of":
      // Whom the question waits on after the hand-on. An empty `asked_of` handed it to the
      // assignee of its own issue, whom the payload does not name.
      return `${textHead(event.payload.question)} -> asked of ${event.payload.asked_of ?? "the assignee of its issue"}`;
    case "comment.created":
    case "comment.answered":
    case "comment.anchor_refreshed":
    case "comment.edited":
    case "comment.resolved":
    case "comment.reopened":
    case "comment.deleted":
    case "suggestion.accepted":
    case "suggestion.rejected":
    case "message.created":
    case "message.answered":
    case "message.edited":
    case "message.deleted":
      return postEventHead(event.payload);
    case "artifact.version":
      return textHead(
        `${event.payload.name} v${event.payload.version.number}${event.payload.version.summary ? `: ${event.payload.version.summary}` : ""}`
      );
    case "artifact.approved":
    case "artifact.changes_requested": {
      const { name, version, kind, reason } = event.payload;
      const verb = event.type === "artifact.approved" ? "approved" : "changes requested";
      // A Dispatch older than review kinds writes none, and a newer one may write a kind this
      // build does not know: neither names who reviewed.
      const reviewer =
        kind === "plan_review" ? " by plan review" : kind === "person" ? " by a person" : "";
      return textHead(`${name} v${version} ${verb}${reviewer}${reason ? `: ${reason}` : ""}`);
    }
    case "artifact.human_edited":
      return textHead(humanEditHead(event.payload));
    case "issue.created": {
      // What a create went past with --force, which the controller's weekly audit counts off
      // this line: the event is the only record of an override, and `dispatch read` is the only
      // surface that shows it. The audit counts the two apart, so they read apart: `forced` with
      // issues is an override of the refusal, `forced` with none is a create whose near-copy
      // check never answered, and no `forced` is a create the refusal would not have stopped.
      const forced = event.payload.forced;
      const head = `status ${event.payload.status}`;
      if (forced === undefined) return head;
      return forced.past.length === 0
        ? `${head} · forced, the near-copy check did not answer`
        : `${head} · forced past ${forced.past.join(", ")}`;
    }
    case "issue.updated":
    case "issue.closed":
      return `status ${event.payload.status}`;
    default:
      return undefined;
  }
}

/** The `dispatch://` reference of the message, comment or ask an issue event carries, so a log
 *  line names what `dispatch read --ref` reads and a spec links: the log shows no other id. */
function eventRef(event: DispatchEvent): string | undefined {
  const payload: unknown = event.payload;
  const id =
    typeof payload === "object" && payload !== null && "id" in payload ? payload.id : undefined;
  if (typeof id !== "string" || id === "" || event.issue_key === null) return undefined;
  const kind = event.type.startsWith("message.")
    ? "message"
    : event.type.startsWith("comment.") || event.type.startsWith("suggestion.")
      ? "comment"
      : event.type.startsWith("ask.")
        ? "ask"
        : undefined;
  return kind === undefined ? undefined : `dispatch://${event.issue_key}/${kind}/${id}`;
}

/** The writer an event log line names: `actorText`, and a session's own title beside its id when
 *  the actor carries one. The controller's weekly audit counts a week's creates by their filer,
 *  and the filer is that title (`Legion implementer · INFRA-1160` counts as `Legion
 *  implementer`): a session id names one process, so without the title the count is one row per
 *  session (`skill://legion-controller/references/weekly-audit.md`). */
function eventActorText(actor: DispatchEvent["actor"]): string {
  const title = actor.kind === "session" ? actor.origin?.session_title : undefined;
  return title === undefined || title === "" ? actorText(actor) : `${actorText(actor)} (${title})`;
}

function eventLine(event: DispatchEvent): string {
  const head = eventHead(event);
  const ref = eventRef(event);
  return `- #${event.seq} ${event.type}${ref === undefined ? "" : ` ${ref}`} · ${eventActorText(event.actor)} · ${event.created_at}${head === undefined || head === "" ? "" : ` · ${head}`}`;
}

export function childrenSummary(issue: IssueDetails): string {
  return [
    `Key: ${issue.key}`,
    "Children:",
    ...((issue.children ?? []).length === 0
      ? ["- none"]
      : (issue.children ?? []).map((child) => `- ${child.key}: ${child.title} (${child.status})`)),
  ].join("\n");
}
