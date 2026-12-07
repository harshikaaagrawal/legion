/**
 * Helpers to parse and build dashboard page addresses and test a pathname for the shell and rail.
 * Shared router patterns live in `app-route-paths.ts`. The Inbox's address grammar lives in
 * `features/inbox/inbox-route.ts`.
 *
 * The shell, rail, margin and recent items use these helpers before the dashboard draws.
 * `routes.ts` adds `dispatch://` references and imports these helpers. This module imports only
 * the `DocumentItem` type from `routes.ts`, so it does not load that module.
 */
import { hasControlCharacter, itemFromSearch } from "@legion/contracts/dispatch-href";
import { PLAIN_ISSUE_TABS } from "@legion/contracts/dispatch-issue-tabs";
import { isSessionId } from "@legion/contracts/dispatch-text-rules";
import { matchPath } from "react-router-dom";

import type { Artifact } from "../../api/types";
import {
  // biome-ignore lint/style/noRestrictedImports: This module owns live-route parsing and building.
  AGENT_LIVE_PATH,
  AGENT_WORKSPACE_PATH,
  CREDENTIALS_PATH,
  INBOX_PATH,
  MACHINE_LOGIN_PATH,
} from "../../app-route-paths";
import { issueProject } from "../../lib/issue-key";
import { addressPath } from "../../lib/page-address";
import type { BlockTarget } from "./block-reference";
import type { DocumentItem } from "./routes";

export type IssueRoute =
  | { key: string; kind: "issue" }
  | ({ key: string; kind: "spec" } & BlockTarget)
  | { key: string; kind: "verification" }
  | { key: string; kind: "plan" }
  | { key: string; kind: "steps" }
  | { key: string; kind: "conversation" }
  | { key: string; kind: "activity" }
  | { key: string; kind: "decisions" }
  | { key: string; kind: "children" }
  | { key: string; kind: "artifacts" }
  | { key: string; kind: "collaborators" }
  | { key: string; kind: "handoff"; handoffId: string }
  | { key: string; kind: "dashboard" }
  | { key: string; kind: "threads"; record?: string }
  | ({
      key: string;
      kind: "artifact";
      slug: string;
      version?: number;
    } & BlockTarget)
  | ({ key: string; kind: "ask"; id: string } & BlockTarget)
  | ({ key: string; kind: "comment"; id: string } & BlockTarget)
  | ({ key: string; kind: "message"; id: string } & BlockTarget);

/** `project` is the bare `/projects/:key`, which opens on `architecture` when the project has
 *  an architecture source and on `issues` otherwise (`ProjectPage`'s open-on rule); the Issues
 *  tab and its `?label=`/`?status=`/`?q=` filter URLs live at `/issues`. */
export type ProjectRoute =
  | { kind: "project"; project: string }
  | { kind: "architecture"; project: string }
  | { kind: "issues"; project: string }
  | { kind: "documents"; project: string }
  | ({
      kind: "document";
      project: string;
      slug: string;
      version?: number;
      item?: DocumentItem;
    } & BlockTarget);

export type DispatchRoute = IssueRoute | ProjectRoute;
export type ProjectDocumentRoute = Extract<ProjectRoute, { kind: "document" }>;

/** The four dimensions whose chosen values are comma lists in the address. */
export const INBOX_FILTER_FIELDS = ["priority", "urgency", "type", "project"] as const;
export type InboxFilterField = (typeof INBOX_FILTER_FIELDS)[number];

/** Every tab of the issue page, each the path segment that opens it (`/issues/<KEY>/<tab>`). The
 *  dashboard's pages file (`dashboard-pages-file.ts`) is generated from this list, so a tab added
 *  here reaches the server's and the agent client's readers of a dashboard address, unless its
 *  page names nothing in text, as Dashboard's does (`parseIssuePath`). */
export const ISSUE_TABS = [
  "spec",
  "verification",
  "plan",
  "steps",
  "conversation",
  "children",
  "artifacts",
  "activity",
  "decisions",
  "dashboard",
  "collaborators",
] as const;
export type IssueTab = (typeof ISSUE_TABS)[number];

/** The path segments under an issue that open one of its documents by slug
 *  (`/issues/<KEY>/artifacts/<slug>`): the plural the dashboard writes, and the singular it reads
 *  as the same page. */
export const ISSUE_DOCUMENT_SEGMENTS = ["artifacts", "artifact"] as const;

/** An issue tab whose whole route is the tab itself: each tab of `@legion/contracts`'s
 *  `PLAIN_ISSUE_TABS`, which the server reads the same way, and the Decisions tab. No block, no
 *  slug, no id. Each one is parsed from the segment of its own name, built as `<issue>/<kind>`,
 *  shown as `<KEY> <kind>` and is the tab of its own name, so the chains here and in `routes.ts`
 *  hold the eight in one arm rather than one apiece and a ninth tab is that list. The spec and the
 *  conversation stay out of it: a spec route carries a block, and the conversation is written
 *  `log` in a reference and `conversation` in a path. The Decisions tab reads the issue's decision
 *  nodes, so its page and its reference `dispatch://<KEY>/decisions` name the issue, as the
 *  server's `text` reads both, and its reference is written as the issue, as every tab's is
 *  (`buildDispatchReference`). */
const ISSUE_TAB_ROUTES = [...PLAIN_ISSUE_TABS, "decisions"] as const;

type PlainIssueTab = (typeof ISSUE_TAB_ROUTES)[number];

/** The plain tab a path segment names, or `undefined` for anything else. */
export function plainIssueTab(value: string): PlainIssueTab | undefined {
  return ISSUE_TAB_ROUTES.find((tab) => tab === value);
}

type PlainIssueRoute = Extract<IssueRoute, { kind: PlainIssueTab }>;

/** Whether the route is one of those tabs, narrowing it for the builders here and in
 *  `routes.ts` and leaving the rest of the union to the arms that follow. */
export function isPlainIssueRoute(route: IssueRoute): route is PlainIssueRoute {
  return ISSUE_TAB_ROUTES.some((tab) => tab === route.kind);
}

export const projectKeyPattern = "[A-Z][A-Z0-9]{1,9}";
export const issueKeyPattern = `${projectKeyPattern}-[1-9]\\d*`;
const issuePathPattern = new RegExp(`^/issues/(${issueKeyPattern})(?:/(.*))?$`);
const projectPathPattern = new RegExp(`^/projects/(${projectKeyPattern})(?:/(.*))?$`);
/** A document of an issue by slug, under any segment of `ISSUE_DOCUMENT_SEGMENTS`. */
const issueDocumentPathPattern = new RegExp(
  `^(?:${ISSUE_DOCUMENT_SEGMENTS.join("|")})/([^/?#\\s]+)$`
);

export function isPrimaryDocumentArtifactRoute(
  route: IssueRoute,
  artifact: Pick<Artifact, "kind" | "primary"> | undefined
): boolean {
  return route.kind === "artifact" && artifact?.primary === true && artifact.kind === "doc";
}

export function issueTabForRoute(
  route: IssueRoute,
  artifact: Pick<Artifact, "kind" | "primary"> | undefined
): IssueTab {
  if (isPlainIssueRoute(route)) {
    return route.kind;
  }
  if (route.kind === "conversation") {
    return "conversation";
  }
  if (route.kind === "dashboard") {
    return "dashboard";
  }
  if (route.kind === "artifact") {
    return isPrimaryDocumentArtifactRoute(route, artifact) ? "spec" : "artifacts";
  }
  return route.kind === "issue" || route.kind === "spec" ? "spec" : "conversation";
}

/** A path segment decoded; `undefined` for one that does not decode, decodes empty, or decodes to
 * a control character, which no id or slug holds and the server's `text.Extract` refuses. */
export function decodedSegment(value: string): string | undefined {
  try {
    const decoded = decodeURIComponent(value);
    return decoded === "" || hasControlCharacter(decoded) ? undefined : decoded;
  } catch {
    return undefined;
  }
}

function version(value: string | null | undefined): number | undefined | null {
  if (value === null || value === undefined || value === "") {
    return undefined;
  }
  return /^[1-9]\d*$/.test(value) ? Number(value) : null;
}

/** A route's slug percent-decoded and its version parsed; `undefined` when either names nothing. */
export function decodedSlugAndVersion(
  slug: string,
  versionValue: string | null | undefined
): { slug: string; version: number | undefined } | undefined {
  const decodedSlug = decodedSegment(slug);
  const parsedVersion = version(versionValue);
  return decodedSlug === undefined || parsedVersion === null
    ? undefined
    : { slug: decodedSlug, version: parsedVersion };
}

export function artifactRoute(
  key: string,
  slug: string,
  versionValue?: string | null
): IssueRoute | undefined {
  const parsed = decodedSlugAndVersion(slug, versionValue);
  if (parsed === undefined) {
    return undefined;
  }
  return parsed.version === undefined
    ? { key, kind: "artifact", slug: parsed.slug }
    : { key, kind: "artifact", slug: parsed.slug, version: parsed.version };
}

export function projectDocumentRoute(
  project: string,
  slug: string,
  versionValue: string | null | undefined,
  item?: { kind: "ask" | "comment"; id: string }
): ProjectDocumentRoute | undefined {
  const parsed = decodedSlugAndVersion(slug, versionValue);
  if (parsed === undefined) {
    return undefined;
  }
  return {
    ...(item === undefined ? {} : { item }),
    kind: "document",
    project,
    slug: parsed.slug,
    ...(parsed.version === undefined ? {} : { version: parsed.version }),
  };
}

export function parseIssuePath(pathname: string, search = ""): IssueRoute | undefined {
  const match = pathname.match(issuePathPattern);
  if (match === null) {
    return undefined;
  }
  const key = match[1];
  const target = match[2];
  if (key === undefined) {
    return undefined;
  }
  if (target === undefined) {
    return { key, kind: "issue" };
  }
  if (target === "spec") {
    return { key, kind: "spec" };
  }
  const plain = plainIssueTab(target);
  if (plain !== undefined) {
    return { key, kind: plain };
  }
  if (target === "conversation") {
    return { key, kind: "conversation" };
  }
  // A handoff's page address. It opens that handoff's entry in the history on the new page and
  // its card on today's Conversation tab, and names nothing in text (`routes.ts`'s
  // `pageRoutes`), as the server's `text` reads no handoff. Its id is any one decoded segment, as
  // an ask's, a comment's and a message's address takes: an id that is no handoff of the issue
  // opens the issue's page too, whose history says that no such handoff exists. A segment that
  // does not decode, decodes empty or holds a control character (`decodedSegment`) gives no
  // route, and the page drawn there is the not-found page. The id is lower-cased, as the server
  // writes a handoff's id, so a UUID in upper case names its handoff. The id is `handoffId`, not
  // `id`, so no reader of an item's route takes it in.
  const handoff = target.match(/^handoffs\/([^/?#\s]+)$/);
  if (handoff !== null) {
    const handoffId = decodedSegment(handoff[1] ?? "")?.toLowerCase();
    return handoffId === undefined ? undefined : { handoffId, key, kind: "handoff" };
  }
  // Dashboard's tab is a page of the web alone, out of `PLAIN_ISSUE_TABS`: its path opens the tab,
  // and no reader of text reads `dispatch://<KEY>/dashboard` or this path as a reference
  // (`routes.ts`'s `pageRoutes`), as the server's `text` reads neither.
  if (target === "dashboard") {
    return { key, kind: "dashboard" };
  }
  // Threads' list and each record of it are pages of the new issue page alone
  // (dispatch://INFRA-5704/spec#b-r-addresses), out of `PLAIN_ISSUE_TABS` as Dashboard's tab is:
  // no reader of text reads `dispatch://<KEY>/threads` or these paths as a reference
  // (`routes.ts`'s `pageRoutes`). `record` is the id the address writes, which the view reads; it
  // is no `id`, so no reader of an ask's, a comment's or a message's route takes this route for
  // one.
  if (target === "threads") {
    return { key, kind: "threads" };
  }
  const thread = target.match(/^threads\/([^/?#\s]+)$/);
  if (thread !== null) {
    const record = decodedSegment(thread[1] ?? "");
    return record === undefined ? undefined : { key, kind: "threads", record };
  }
  const artifact = target.match(issueDocumentPathPattern);
  if (artifact !== null) {
    return artifactRoute(key, artifact[1] ?? "", new URLSearchParams(search).get("v"));
  }
  const item = target.match(/^(asks|comments|messages)\/([^/?#\s]+)$/);
  const id = item?.[2] === undefined ? undefined : decodedSegment(item[2]);
  if (item === null || id === undefined) {
    return undefined;
  }
  return {
    id,
    key,
    kind: item[1] === "asks" ? "ask" : item[1] === "comments" ? "comment" : "message",
  };
}

/**
 * Whether the shell takes `pathname` for an address it does not know, as `main` does: an address
 * of the new issue page alone - Threads' list and each record of it (R12), with any query - for
 * a reader who draws today's page (`newPage` false, the default). `parseIssuePath` answers these
 * addresses for every reader, and today's page draws its not-found page at them
 * (`features/issue/IssuePage.tsx`), so each reader of the shell outside the new page asks this
 * before it reads the address as an issue's or a project's. With the new page off the shell then
 * draws no margin there, adds no issue to Recents, scopes the search bar and a new issue to no
 * issue or project, and names no issue as the page or in the sidebar
 * (dispatch://INFRA-5704/spec#b-r-today-unchanged). This is the one list of the new page's own
 * addresses: another of them joins it here.
 */
export function unknownToShell(pathname: string, newPage = false): boolean {
  return !newPage && parseIssuePath(pathname)?.kind === "threads";
}

export function parseProjectPath(pathname: string, search = ""): ProjectRoute | undefined {
  const match = pathname.match(projectPathPattern);
  if (match === null) {
    return undefined;
  }
  const project = match[1];
  const target = match[2];
  if (project === undefined) {
    return undefined;
  }
  if (target === undefined) {
    return { kind: "project", project };
  }
  if (target === "architecture") {
    return { kind: "architecture", project };
  }
  if (target === "issues") {
    return { kind: "issues", project };
  }
  if (target === "documents") {
    return { kind: "documents", project };
  }
  const document = target.match(/^documents\/([^/?#\s]+)$/);
  if (document === null) {
    return undefined;
  }
  const item = itemFromSearch(search);
  if (item === null) {
    return undefined;
  }
  return projectDocumentRoute(
    project,
    document[1] ?? "",
    new URLSearchParams(search).get("version"),
    item
  );
}

/** The project document the page shows, whose name the chip reads it by. */
export function documentRouteOf(
  pathname: string,
  search: string
): ProjectDocumentRoute | undefined {
  const route = parseProjectPath(pathname, search);
  return route?.kind === "document" ? route : undefined;
}

/** The project a route is about: a project path's own key, or an issue path's key without its
 *  number (`issueProject`, the one key-to-project rule); `undefined` elsewhere. */
export function routeProjectOf(pathname: string): string | undefined {
  const issueKey = parseIssuePath(pathname)?.key;
  return (
    parseProjectPath(pathname)?.project ??
    (issueKey === undefined ? undefined : issueProject(issueKey))
  );
}

export function buildIssuePath(route: IssueRoute): string {
  // Encoded although an issue key is `[A-Z][A-Z0-9]{1,9}-<digits>` and so already a path
  // segment: a key that reached this builder out of a reference a person typed has been read
  // by a pattern, never trusted, and encoding says so where the path is built rather than at
  // each of the places one is written into an `href`.
  const issue = `/issues/${encodeURIComponent(route.key)}`;
  if (route.kind === "issue") {
    return issue;
  }
  if (route.kind === "spec") {
    return `${issue}/spec`;
  }
  if (isPlainIssueRoute(route)) {
    return `${issue}/${route.kind}`;
  }
  if (route.kind === "conversation") {
    return `${issue}/conversation`;
  }
  if (route.kind === "handoff") {
    return `${issue}/handoffs/${encodeURIComponent(route.handoffId)}`;
  }
  if (route.kind === "dashboard") {
    return `${issue}/dashboard`;
  }
  if (route.kind === "threads") {
    return route.record === undefined
      ? `${issue}/threads`
      : `${issue}/threads/${encodeURIComponent(route.record)}`;
  }
  if (route.kind === "artifact") {
    const artifact = `${issue}/artifacts/${encodeURIComponent(route.slug)}`;
    return route.version === undefined
      ? artifact
      : addressPath(artifact, new URLSearchParams({ v: String(route.version) }));
  }
  const segment =
    route.kind === "ask" ? "asks" : route.kind === "comment" ? "comments" : "messages";
  return `${issue}/${segment}/${encodeURIComponent(route.id)}`;
}

export function buildProjectPath(route: ProjectRoute): string {
  // Encoded for the reason `buildIssuePath` gives: a project key is `[A-Z][A-Z0-9]{1,9}`, so
  // this is identity for every key the server makes, and the path carries no caller's
  // characters whatever reached it.
  const project = `/projects/${encodeURIComponent(route.project)}`;
  if (route.kind === "project") {
    return project;
  }
  if (route.kind === "architecture" || route.kind === "issues" || route.kind === "documents") {
    return `${project}/${route.kind}`;
  }
  const document = `${project}/documents/${encodeURIComponent(route.slug)}`;
  const query = new URLSearchParams();
  if (route.version !== undefined) {
    query.set("version", String(route.version));
  }
  if (route.item !== undefined) {
    query.set(route.item.kind, route.item.id);
  }
  return addressPath(document, query);
}

/**
 * Whether this route has a margin at all: an issue, or a standalone project document. Nothing
 * else does, so the shell reserves no gutter for one and `features/margin/Margin.tsx` renders
 * nothing there. One helper because two answers that disagree leave an 80 px gutter beside a
 * column that is not there. It answers from the route rather than from the resolved margin
 * owner, whose document form only appears once the artifact query lands.
 */
export function routeHasMargin(pathname: string, search = ""): boolean {
  // An address of the new issue page alone has no margin column: today's page draws its
  // not-found page there, and the new page's margin is Details, a drawer its frame draws
  // whatever this answers (`Margin.tsx`).
  if (unknownToShell(pathname)) return false;
  return (
    parseIssuePath(pathname, search) !== undefined ||
    parseProjectPath(pathname, search)?.kind === "document"
  );
}

/** Whether this route is the Inbox page itself, the one place a peek at it has nothing to add.
 *  `app.tsx` renders `InboxPage` at `/credentials/*` as well, for an address kept from before
 *  Dispatch's credential record page was deleted, and ranks `/credentials/machine`, a page of its
 *  own, above that splat, as this does. */
export function routeIsInbox(pathname: string): boolean {
  return (
    pathname === INBOX_PATH ||
    (matchPath(CREDENTIALS_PATH, pathname) !== null &&
      matchPath(MACHINE_LOGIN_PATH, pathname) === null)
  );
}

/** The page of the person this login names. */
export function buildPersonPath(login: string): string {
  return `/people/${encodeURIComponent(login)}`;
}

export interface AgentLiveRoute {
  left: string | null;
  right: string | null;
}

/** A bare live link opens one session. Workspace addresses also name the right pane. */
export function buildAgentLivePath({ left, right }: AgentLiveRoute): string {
  if (left === null) return AGENT_WORKSPACE_PATH;
  const path = AGENT_LIVE_PATH.replace(":sessionId", () => encodeURIComponent(left));
  return right === null || right === left || !isSessionId(right)
    ? path
    : `${path}?${new URLSearchParams({ beside: right })}`;
}

export function parseAgentLivePath(
  pathname: string,
  search = ""
): AgentLiveRoute | { invalid: string; left: null; right: null } | undefined {
  if (matchPath(AGENT_WORKSPACE_PATH, pathname) !== null) return { left: null, right: null };
  const segment = matchPath(AGENT_LIVE_PATH, pathname)?.params.sessionId;
  if (segment === undefined) return undefined;
  const left = decodedSegment(segment);
  // The existing live page receives the raw route segment when no valid session can be opened.
  if (left === undefined || !isSessionId(left))
    return { invalid: segment, left: null, right: null };
  const values = new URLSearchParams(search).getAll("beside");
  const beside = values.length === 1 ? values[0] : undefined;
  return {
    left,
    right: beside !== undefined && beside !== left && isSessionId(beside) ? beside : null,
  };
}

/**
 * Whether this route's page owns its scroller whatever the viewport, and so gets exactly the
 * viewport from the shell: the live agent view, whose thread scrolls while its header and
 * composer stay put. The Inbox joins it only while its reading pane shows (`app.tsx` pairs this
 * with `READING_PANE_QUERY`); every other page scrolls the document, which `ViewportAnchor` and
 * the sticky composers depend on.
 */
export function routeFillsViewport(pathname: string): boolean {
  return (
    matchPath(AGENT_LIVE_PATH, pathname) !== null ||
    matchPath(AGENT_WORKSPACE_PATH, pathname) !== null
  );
}
