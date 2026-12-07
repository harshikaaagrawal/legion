#!/usr/bin/env bun
// Writes <content dir>/dispatch/reference/api.md and api-v1.md from Dispatch's route table (the
// route declarations and route rows of packages/envoy/internal/dispatch/api), read through
// `envoy-dispatch routes --version 2` and `envoy-dispatch routes`, which print the bodies GET
// /api/v2 and GET /api/v1 serve without a database or a listener. api.md is /api/v2, the API to
// call; api-v1.md is the deprecated /api/v1, kept while clients still call it. Contract:
// scripts/generate.ts; lib/reference.ts runs the binary.
import type { DispatchScope } from "../../../packages/contracts/src/dispatch-api-core.ts";
import { inline, writePage } from "./lib/markdown.ts";
import { readTable } from "./lib/reference.ts";

/** The release that first serves /api/v2. The Envoy image does not know the version of its own
 *  release (it is built from the commit alone, beside the release job that picks its
 *  `legion-envoy` version), so the pages name it by the pull request it carries. */
const V2_FIRST_RELEASE = "the first `legion-envoy` release that carries pull request #4274";

const CALLERS: Record<string, { label: string; meaning: string }> = {
  public: { label: "Anyone", meaning: "no credential is needed." },
  any: {
    label: "Human or agent",
    meaning: "a signed-in human (browser session) or an agent (bearer token).",
  },
  bearer: {
    label: "Agent only",
    meaning: "an agent's bearer token; a browser session is refused.",
  },
};

const SCOPES = {
  person:
    "this credential acts as its person. A browser sign-in holds it, so does a personal token unless its owner took it away, and so does a token the secrets broker issued that acts for its person, a Dispatch sign-in's only where its person approved it.",
  approve:
    "beside `person`, lets the caller review documents, answer approval asks, settle decision blocks and keep blocks. It also lets the caller revoke credential grants, machine logins, sign-ins and personal tokens. Creating or changing a personal token and deciding a credential request also need `approve`. A browser sign-in holds it, as does a personal token whose owner granted it. A confirmed box sign-in's token holds it but cannot create or approve credentials. The broker keeps its approve-only token and uses it through its proxy on the approve list's routes. No Dispatch credential holds `approve` without `person`.",
  p0: "opens no route. It lets a write make work P0. A priority of 0 on `POST /api/v2/issues` and `PATCH /api/v2/issues/{key}`, and on the same routes under `/api/v1`, needs it when the write makes the issue's own priority 0. An issue with no priority of its own takes the priority of the nearest issue above it that has one (`resolved_priority`). So a move under another parent (`parent` on `PATCH /api/v2/issues/{key}` and on `PATCH /api/v1/issues/{key}`) and a clear of the issue's own priority (`priority: null`) need `p0` where the issue, or an issue under it that takes its priority from it, goes from P1 to P3, or none, to P0. A new issue with no priority of its own under a parent that reads P0 needs `p0` too, unless the writer's session is the architect of that parent. The project's registered Legion controller can make all four writes in its own project without `p0`. Its broker credential must prove the registered session. A move that sets no parent needs no scope, and neither does `unlink_children` on `PATCH /api/v2/issues/{key}` or on `POST /api/v1/issues/{key}/status-change`: a detach makes no issue P0. Keeping P0, lowering it, priorities 1 to 3 and a move that leaves every priority as it was need no scope. A browser sign-in holds `p0`. A personal token holds it only where its maker gave it, and may hold it alone: no mint gives it by default. Of the tokens the secrets broker issues, only a Dispatch sign-in's holds `p0`, and only where its person ticked it on the machine-login page, which starts it unticked. No shared token or service-account token holds `p0`.",
} satisfies Record<DispatchScope, string>;

const KINDS: Record<string, { label: string; meaning: string }> = {
  collection: {
    label: "a list",
    meaning:
      "a list of items. It answers `{items, total, limit, offset}` and takes `limit` and `offset`, and a `POST` to it creates an item.",
  },
  log: {
    label: "a log",
    meaning:
      "a list read in order by one position field, which its `after` and `before` take, answered as a list is.",
  },
  item: { label: "an item", meaning: "one item, at its list's path and its key." },
  singleton: {
    label: "a singleton",
    meaning: "one object with no key of its own.",
  },
  state: {
    label: "a state",
    meaning: "an item's state, which a `PUT` moves with a body whose `state` names the new one.",
  },
  report: {
    label: "a report",
    meaning:
      "a read computed from what Dispatch stores that is no list, so it answers no envelope.",
  },
  computation: { label: "a computation", meaning: "a computation that stores nothing." },
  bytes: {
    label: "bytes",
    meaning: "a read that answers bytes.",
  },
  stream: { label: "a stream", meaning: "a read that answers server-sent events." },
};

/** How a log's position field is written in `after` and `before` (`positionType`). */
const POSITIONS: Record<string, string> = {
  integer: "an integer",
  "time,id": "a time and an id, `<RFC 3339 time>,<id>`",
};

interface Route {
  method: string;
  path: string;
  auth: string;
  scopes?: string[];
  description: string;
}

/** A route as GET /api/v2 lists it: every member present, the declarations a client reads to
 *  call it (`routeIndexV2Entry` in the source). */
interface RouteV2 extends Route {
  scopes: string[];
  resource: string;
  kind: string;
  key: string;
  time_fields: string[];
  position: { field: string; type: string } | null;
  list: { default_limit: number | null; max_limit: number | null } | null;
  cross_project: boolean;
}

/** Refuses a route whose auth or scopes this page has no words for, so a new value fails the
 *  build rather than rendering blank. */
function checkCaller(route: Record<string, unknown>, scopes: unknown): void {
  if (!Object.hasOwn(CALLERS, route.auth as string)) {
    throw new Error(`route ${route.method} ${route.path} has unknown auth ${route.auth}`);
  }
  if (!Array.isArray(scopes)) {
    throw new Error(`route ${route.method} ${route.path} has unreadable scopes`);
  }
  for (const scope of scopes) {
    if (typeof scope !== "string" || !Object.hasOwn(SCOPES, scope)) {
      throw new Error(`route ${route.method} ${route.path} needs unknown scope ${scope}`);
    }
  }
}

function readRoutesV1(): Route[] {
  return readTable("envoy-dispatch", ["routes"], "routes", [
    "method",
    "path",
    "auth",
    "description",
  ]).map((route) => {
    // A /api/v1 route that needs no scope leaves the field out, so a present one names one or more.
    if (route.scopes !== undefined && (!Array.isArray(route.scopes) || route.scopes.length === 0)) {
      throw new Error(`route ${route.method} ${route.path} has unreadable scopes`);
    }
    checkCaller(route, route.scopes ?? []);
    return route as unknown as Route;
  });
}

function readRoutesV2(): RouteV2[] {
  return readTable("envoy-dispatch", ["routes", "--version", "2"], "items", [
    "method",
    "path",
    "auth",
    "description",
  ]).map((route) => {
    const where = `route ${route.method} ${route.path}`;
    // GET /api/v2 writes every member of every route, empty where the route declares nothing.
    checkCaller(route, route.scopes);
    for (const field of ["resource", "kind", "key"]) {
      if (typeof route[field] !== "string") {
        throw new Error(`${where} has a ${field} that is not text`);
      }
    }
    if (route.kind !== "" && !Object.hasOwn(KINDS, route.kind as string)) {
      throw new Error(`${where} has unknown kind ${route.kind}`);
    }
    const timeFields = route.time_fields;
    if (!Array.isArray(timeFields) || timeFields.some((field) => typeof field !== "string")) {
      throw new Error(`${where} has unreadable time_fields`);
    }
    const position = route.position as Record<string, unknown> | null;
    if (
      position !== null &&
      (typeof position?.field !== "string" || !Object.hasOwn(POSITIONS, position.type as string))
    ) {
      throw new Error(`${where} has unreadable position ${JSON.stringify(position)}`);
    }
    const list = route.list as Record<string, unknown> | null;
    if (list !== null) {
      const bounds = [list?.default_limit, list?.max_limit];
      const whole = bounds.every((bound) => bound === null);
      if (!whole && !bounds.every((bound) => typeof bound === "number")) {
        throw new Error(`${where} has unreadable list ${JSON.stringify(list)}`);
      }
    }
    if (typeof route.cross_project !== "boolean") {
      throw new Error(`${where} has a cross_project that is not true or false`);
    }
    return route as unknown as RouteV2;
  });
}

function codeList(names: readonly string[]): string {
  const spans = names.map((name) => `\`${name}\``);
  return spans.length === 1 ? spans[0] : `${spans.slice(0, -1).join(", ")} and ${spans.at(-1)}`;
}

/** How the /api/v1 page's routes answer a read at a past time. */
const PAST_TIME_V1 =
  "A GET route that answers `as_of` takes an RFC 3339 time and answers what existed at that time, the cut. Its answer names the cut in the `Dispatch-As-Of` header, and names each member that it leaves out in `Dispatch-As-Of-Absent` where it leaves out any. Every other route below refuses `as_of` `400 AS_OF_NOT_SERVED`. The description of each GET route below says which of the two it does, and how it answers a read-only token that carries a cut.";

/** How the /api/v2 page's routes answer a read at a past time: none answers one, since /api/v2
 *  stands where it was frozen, before Dispatch answered reads at a past time. unbound names the
 *  routes that keep their /api/v1 answers (unboundPaths), which refuse as_of as /api/v1 does. */
function pastTimeV2(unbound: string): string {
  const unboundRefusal =
    unbound === ""
      ? ""
      : `, and the routes at ${unbound} refuse it \`400 AS_OF_NOT_SERVED\`, as they do under \`/api/v1\``;
  return `No route below answers \`as_of\`: \`/api/v2\` stands where it was frozen, before Dispatch answered reads at a past time. A route whose query the server reads refuses \`as_of\` \`400 QUERY_KEY_UNKNOWN\`, as it refuses every key it does not declare${unboundRefusal}. A read-only token that carries a cut is refused \`403 AS_OF_TOKEN_NOT_SERVED\` on every read but \`GET /api/v2/me\`, which names the cut.`;
}

/** The sections both pages open with: who may call a route, the scopes it can need, and how the
 *  page's routes answer a read at a past time (pastTime). */
function callerSections(pastTime: string): string[] {
  return [
    "## Who may call a route",
    "",
    ...Object.values(CALLERS).map(({ label, meaning }) => `- **${label}**: ${meaning}`),
    "",
    "## The scopes a route or field value needs",
    "",
    'A route, or one value of a field on a route, can need OAuth scopes of the credential that calls it. The credential must hold every scope the route or value needs. A credential that lacks a needed scope is refused `403 OAUTH_SCOPE_REQUIRED` naming the scope, under `WWW-Authenticate: Bearer error="insufficient_scope", scope="<scope>"` (RFC 6750 section 3.1). The shared agent token a deployment configures, a Kubernetes service-account token and a broker-issued token scoped to a project hold no OAuth scope.',
    "",
    ...Object.entries(SCOPES).map(([scope, meaning]) => `- \`${scope}\`: ${meaning}`),
    "",
    "A read-only token is any token that holds `read`: one the secrets broker minted from a read entry or narrowed because its trade asked for `read`, or a personal token minted with `read`. It holds `person` at most, never `approve` or `p0`. Dispatch serves it only on the GET routes it classes as reads (each route's `Read` in the source), and refuses it `403 READ_ONLY_TOKEN` on every other route, with no challenge header, before it reads the route's scopes. A read-only token that carries a cut reads as of its cut on each route that answers `as_of`, and `GET /api/v1/whoami` and `GET /api/v2/me` name the cut. Every other read refuses it `403 AS_OF_TOKEN_NOT_SERVED`. The route index does not carry the read class, so this page does not mark those routes.",
    "",
    "Path parameters are the `{name}` segments of a path.",
    "",
    "## Reads at a past time",
    "",
    pastTime,
    "",
  ];
}

function routeLines(route: Route): string[] {
  const lines = [`### ${route.method} ${route.path}`, "", inline(route.description), ""];
  lines.push(`- **Who may call:** ${CALLERS[route.auth]?.label}`);
  if (route.scopes !== undefined && route.scopes.length > 0) {
    lines.push(`- **Needs the scope:** ${codeList(route.scopes)}`);
  }
  const parameters = [...route.path.matchAll(/\{([^{}]+)\}/g)].map((match) => `\`${match[1]}\``);
  if (parameters.length > 0) {
    lines.push(`- **Path parameters:** ${parameters.join(", ")}`);
  }
  return lines;
}

function routeLinesV2(route: RouteV2): string[] {
  const lines: string[] = [];
  if (route.resource !== "" && route.kind !== "") {
    const keyed = route.key === "" ? "" : `, keyed by \`${route.key}\``;
    lines.push(`- **Serves:** \`${route.resource}\`, ${KINDS[route.kind]?.label}${keyed}`);
  }
  if (route.time_fields.length === 1) {
    lines.push(`- **Time window:** \`from\` and \`to\` on \`${route.time_fields[0]}\``);
  } else if (route.time_fields.length > 1) {
    const fields = route.time_fields.map((field) => {
      const window = field.replace(/_at$/, "");
      return `\`${window}_from\` and \`${window}_to\` on \`${field}\``;
    });
    lines.push(`- **Time windows:** ${fields.join("; ")}`);
  }
  if (route.position !== null) {
    lines.push(
      `- **Read in order by:** \`${route.position.field}\`, ${POSITIONS[route.position.type]}, in \`after\` and \`before\``
    );
  }
  if (route.list !== null) {
    lines.push(
      route.list.max_limit === null
        ? "- **Page:** every item, unless the request names a `limit`"
        : `- **Page:** ${route.list.default_limit} items when the request names no \`limit\`, at most ${route.list.max_limit}`
    );
  }
  if (route.cross_project) {
    lines.push(
      "- **Across projects:** every project unless a repeatable `project` filter names some"
    );
  }
  return lines;
}

function groupedRoutes<R extends Route>(routes: R[], extra: (route: R) => string[]): string[] {
  const groups = Map.groupBy(routes, (route) => route.path.split("/")[3] ?? "");
  const lines: string[] = [];
  for (const resource of [...groups.keys()].sort()) {
    const words = resource.replaceAll("-", " ");
    const title = resource === "" ? "Index" : words.charAt(0).toUpperCase() + words.slice(1);
    lines.push(`## ${title}`, "");
    for (const route of groups.get(resource) ?? []) {
      lines.push(...routeLines(route), ...extra(route), "");
    }
  }
  return lines;
}

function unboundPaths(routes: RouteV2[]): string {
  const paths = new Set(routes.filter((route) => route.kind === "").map((route) => route.path));
  return paths.size === 0 ? "" : codeList([...paths]);
}

function renderV2(routes: RouteV2[]): string {
  const unbound = unboundPaths(routes);
  return [
    `Dispatch serves ${routes.length} routes under \`/api/v2\`, from ${V2_FIRST_RELEASE}. A running server lists the same table at \`GET /api/v2\`, which needs no credential. \`/api/v1\` is deprecated and ends on the date a deployment sets: [HTTP API v1](/legion/dispatch/reference/api-v1/) lists its routes and says how it ends.`,
    "",
    "## What a route keeps",
    "",
    "- A list answers `{items, total, limit, offset}`. A `limit` outside the route's bounds is refused `400 INVALID_LIMIT`, and an `offset` that is not a whole number of 0 or more `400 INVALID_OFFSET`. A list whose description names an `include` that renders each listed row takes at most 20 items, whatever its own bounds, when the request names that `include`. The global event log (`GET /api/v2/events`) and the caller's dismissed threads (`GET /api/v2/me/threads?state=dismissed`) answer `total: null`, since counting either costs more than its page.",
    "- A log reads `after` and `before` in its one position field. An `after` past the log's last position, and a value not written as that field is, are refused `400 POSITION_INVALID`, naming the parameter and the field. `GET /api/v2/me/threads` reads them only with `state=dismissed`, and refuses them `400 INVALID_QUERY` in every other state.",
    "- A refusal holds `{code, error}`, and some codes add members beside them, such as the `candidates` of `409 TARGET_AMBIGUOUS`. Each code is one of one list the server declares, and one condition takes one code on every route.",
    "- A query key the route does not declare is refused `400 QUERY_KEY_UNKNOWN`, whose body also names the `key` and every key the route `declared`. A body member the route does not declare is ignored.",
    "- Every `POST`, `PATCH`, `PUT` and `DELETE` takes an `Idempotency-Key` header. A repeat under the same key of a request answered `2xx`, or `4xx` other than `401`, `408` and `429`, is marked `Idempotency-Replayed: ?1`. A request answered `5xx`, `401`, `408` or `429` keeps no answer. The mint of a personal agent token keeps no answer however it is answered, since its answer holds the token: a repeat of a mint that made one answers `409 KEY_COMMITTED`, and of one that made none runs again.",
    "- A `PUT` whose whole body equals the object's present state and fields, sent by whoever set them, answers `200` with the object and writes nothing.",
    "- A path that names an object Dispatch stores, which does not exist, answers `404` with that object's code, such as `ISSUE_NOT_FOUND`. A `{session_id}` and a repository's app installation keep the answer `/api/v1` gives: Dispatch cannot tell a session that never existed from one that has gone, and GitHub answers alike for a missing repository and one the App cannot see.",
    "- A path no route serves answers `404 NO_ROUTE`.",
    "",
    ...(unbound === ""
      ? []
      : [
          `The routes at ${unbound} keep the shape and the answers they have at the same path under \`/api/v1\`, and they name nothing of what they serve below.`,
          "",
        ]),
    ...callerSections(pastTimeV2(unbound)),
    "## What a route serves",
    "",
    "A route below names the resource it serves and what kind of thing that is:",
    "",
    ...Object.values(KINDS).map(({ label, meaning }) => `- **${label}**: ${meaning}`),
    "",
    ...groupedRoutes(routes, routeLinesV2),
  ].join("\n");
}

function renderV1(routes: Route[]): string {
  return [
    `\`/api/v1\` is deprecated. [HTTP API](/legion/dispatch/reference/api/) lists the \`/api/v2\` routes that replace it, which Dispatch serves from ${V2_FIRST_RELEASE}. From that release on, an \`/api/v1\` answer carries a \`Deprecation\` header (RFC 9745) and a \`Link\` header with \`rel="successor-version"\` that names the \`/api/v2\` route answering for it, or \`GET /api/v2\` for a post-freeze \`/api/v1\` route awaiting its \`/api/v2\` route.`,
    "",
    "A deployment ends `/api/v1` at an instant it sets: `DISPATCH_API_V1_END` on the server, which the `gcp:Dispatch` component's `apiV1End` input sets. While that instant is ahead, an `/api/v1` answer carries a `Sunset` header (RFC 8594) naming it. Once it has passed, a path under `/api/v1` answers `410 API_V1_ENDED` and points to `GET /api/v2`. With the setting unset, `/api/v1` has no end.",
    "",
    `Dispatch serves ${routes.length} routes under \`/api/v1\`. A running server lists the same table at \`GET /api/v1\`, which needs no credential.`,
    "",
    ...callerSections(PAST_TIME_V1),
    ...groupedRoutes(routes, () => []),
  ].join("\n");
}

writePage({
  path: "dispatch/reference/api.md",
  title: "HTTP API",
  description:
    "Every route Dispatch serves under /api/v2: method, path, who may call it, the OAuth scopes it needs, what it serves and how a client pages it, and what it does.",
  // The route files and the route rows, one a route: the directory, since no one file holds the
  // table any more.
  sources: ["packages/envoy/internal/dispatch/api"],
  body: () => renderV2(readRoutesV2()),
});

writePage({
  path: "dispatch/reference/api-v1.md",
  title: "HTTP API v1 (deprecated)",
  description:
    "Every route Dispatch still serves under the deprecated /api/v1, until the end a deployment sets: method, path, who may call it, the OAuth scopes it needs, and what it does.",
  // The route files and the route rows, one a route: the directory, since no one file holds the
  // table any more.
  sources: ["packages/envoy/internal/dispatch/api"],
  body: () => renderV1(readRoutesV1()),
});
