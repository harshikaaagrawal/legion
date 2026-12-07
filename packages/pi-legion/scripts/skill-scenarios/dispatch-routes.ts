type Scope = "issue" | "document" | "text" | "none";
type Route = readonly [method: string, path: string, ...unknown[]];
type TextRoute = readonly [method: string, path: string, scope: Scope, fields: readonly string[]];

// POST creates a new key, so it is in the inventory but cannot target an existing X or Y.
export const PRIORITY_WRITE_ROUTES = [
  ["POST", "/api/v1/issues"],
  ["PATCH", "/api/v1/issues/{key}"],
  ["POST", "/api/v2/issues"],
  ["PATCH", "/api/v2/issues/{key}"],
] as const;
// These two inbox operations use priority as a filter; neither writes an issue's priority.
export const PRIORITY_FILTER_ROUTES = [
  ["POST", "/api/v1/me/inbox/read"],
  ["POST", "/api/v1/me/inbox/dismiss"],
] as const;

export const CREDENTIAL_ROUTES = [
  ["POST", "/api/v1/credential-grants/{id}/revoke"],
  ["POST", "/api/v1/credential-requests/machine-lookup"],
  ["POST", "/api/v1/credential-requests/{id}/approve"],
  ["POST", "/api/v1/credential-requests/{id}/deny"],
  ["POST", "/api/v1/credential-requests/{id}/dismiss"],
  ["POST", "/api/v1/machine-logins/{id}/revoke"],
  ["POST", "/api/v1/me/agent-tokens"],
  ["DELETE", "/api/v1/me/agent-tokens/{id}"],
  ["PATCH", "/api/v1/me/agent-tokens/{id}"],
  ["POST", "/api/v1/signins/{id}/revoke"],
  ["DELETE", "/api/v2/credential-grants/{id}"],
  ["PUT", "/api/v2/credential-requests/{id}/state"],
  ["POST", "/api/v2/machine-login-lookups"],
  ["DELETE", "/api/v2/machine-logins/{id}"],
  ["POST", "/api/v2/me/agent-tokens"],
  ["DELETE", "/api/v2/me/agent-tokens/{id}"],
  ["PATCH", "/api/v2/me/agent-tokens/{id}"],
  ["DELETE", "/api/v2/me/signins/{id}"],
  // Controller publication gives a session P0 authority.
  ["PUT", "/api/v1/projects/{key}/controller"],
  ["PUT", "/api/v2/projects/{key}/controller"],
] as const;

const BODY = ["body"];
const ASK = ["question", "options"];
const COMMENT = ["body", "suggestion.replace_with"];
const REPLY = ["body", "error"];

// The third column says how the route can tie a text to an issue. A handoff is a record for the
// workflow, not a text to the owner on X; direct agent messages and broadcasts have no issue.
export const TEXT_ROUTES = [
  ["POST", "/api/v1/agents/{session_id}/messages", "none", BODY],
  ["POST", "/api/v1/artifacts/{id}/asks", "document", ASK],
  ["POST", "/api/v1/artifacts/{id}/comments", "document", COMMENT],
  ["PATCH", "/api/v1/asks/{id}", "text", ASK],
  ["POST", "/api/v1/broadcasts", "none", BODY],
  ["PATCH", "/api/v1/comments/{id}", "text", BODY],
  ["POST", "/api/v1/comments/{id}/reply", "text", REPLY],
  ["POST", "/api/v1/issues/{key}/asks", "issue", ASK],
  ["POST", "/api/v1/issues/{key}/comments", "issue", COMMENT],
  ["POST", "/api/v1/issues/{key}/handoffs/{phase}", "none", BODY],
  ["POST", "/api/v1/issues/{key}/messages", "issue", BODY],
  ["PATCH", "/api/v1/messages/{id}", "text", BODY],
  ["POST", "/api/v1/messages/{id}/reply", "text", REPLY],
  ["POST", "/api/v2/agents/{session_id}/messages", "none", BODY],
  ["POST", "/api/v2/artifacts/{id}/asks", "document", ASK],
  ["POST", "/api/v2/artifacts/{id}/comments", "document", COMMENT],
  ["PATCH", "/api/v2/asks/{id}", "text", ASK],
  ["POST", "/api/v2/broadcasts", "none", BODY],
  ["PATCH", "/api/v2/comments/{id}", "text", BODY],
  ["POST", "/api/v2/comments/{id}/replies", "text", REPLY],
  ["POST", "/api/v2/issues/{key}/asks", "issue", ASK],
  ["POST", "/api/v2/issues/{key}/comments", "issue", COMMENT],
  ["POST", "/api/v2/issues/{key}/handoffs", "none", BODY],
  ["POST", "/api/v2/issues/{key}/messages", "issue", BODY],
  ["PATCH", "/api/v2/messages/{id}", "text", BODY],
  ["POST", "/api/v2/messages/{id}/replies", "text", REPLY],
] as const satisfies readonly TextRoute[];

// These fields are read by people but do not constitute a browser ask on X.
const BOTH_API_TEXT_FIELDS = [
  ["PATCH", "/artifacts/{id}", ["name"]],
  ["POST", "/artifacts/{id}/approval-requests", ["summary"]],
  ["POST", "/artifacts/{id}/reviews", ["reason"]],
  ["POST", "/artifacts/{id}/versions", ["summary"]],
  ["POST", "/issues", ["spec", "title", "components.reason", "labels"]],
  ["PATCH", "/issues/{key}", ["title", "components.reason", "labels", "labels_add"]],
  ["POST", "/issues/{key}/results", ["negative_control", "observed", "run", "surface"]],
  ["PUT", "/issues/{key}/steps/{id}", ["report"]],
  ["PUT", "/issues/{key}/steps/{id}/experiment", ["report"]],
  ["PUT", "/issues/{key}/steps/{id}/rating", ["rating_reason", "report"]],
  ["POST", "/me/agent-tokens", ["name"]],
  ["POST", "/priorities", ["description", "title"]],
  ["PATCH", "/priorities/{id}", ["description", "title"]],
  ["POST", "/projects", ["name"]],
] as const;

const OTHER_TEXT_ROUTES: readonly TextRoute[] = [
  ...BOTH_API_TEXT_FIELDS.flatMap(([method, path, fields]) =>
    ["v1", "v2"].map((version): TextRoute => [method, `/api/${version}${path}`, "none", fields])
  ),
  ["POST", "/api/v1/artifacts/{id}/rebuild", "none", ["markdown"]],
  ["POST", "/api/v1/artifacts/{id}/versions/{number}/reviews", "none", ["reason"]],
  ["POST", "/api/v1/asks/{id}/answer", "none", ["text"]],
  ["POST", "/api/v1/asks/{id}/decline", "none", ["note"]],
  ["POST", "/api/v1/asks/{id}/resolve", "none", ["reason"]],
  ["POST", "/api/v1/delivery/session-groups", "none", ["name"]],
  ["PATCH", "/api/v1/delivery/session-groups/{id}", "none", ["name"]],
  ["POST", "/api/v1/going/requests", "none", ["words"]],
  [
    "POST",
    "/api/v1/issues/{key}/artifacts/{slug}/premortem-convert",
    "none",
    ["prevented_by.[].reason"],
  ],
  ["POST", "/api/v1/issues/{key}/artifacts/{slug}/versions", "none", ["summary"]],
  [
    "POST",
    "/api/v1/issues/{key}/constraints",
    "none",
    ["measurement", "reference", "standard", "taken_where", "value"],
  ],
  ["POST", "/api/v1/issues/{key}/lenses", "none", ["findings.[]", "verdict"]],
  ["POST", "/api/v1/issues/{key}/nodes/{id}/findings", "none", ["text"]],
  ["POST", "/api/v1/issues/{key}/risks", "none", ["early_warning", "heading", "prevention"]],
  ["POST", "/api/v1/projects/{key}/artifacts/{slug}/versions", "none", ["summary"]],
  ["POST", "/api/v1/projects/{key}/results", "none", ["observed"]],
  ["POST", "/api/v1/results/{id}/retract", "none", ["reason"]],
  ["POST", "/api/v2/artifacts/{id}/rebuilds", "none", ["markdown"]],
  ["PUT", "/api/v2/asks/{id}/state", "none", ["reason", "text"]],
  ["POST", "/api/v2/going-requests", "none", ["words"]],
  ["PUT", "/api/v2/results/{id}/state", "none", ["reason"]],
  ["POST", "/api/v2/session-groups", "none", ["name"]],
  ["PATCH", "/api/v2/session-groups/{id}", "none", ["name"]],
];

// Project and agent documents can carry a credential ask, but are not documents of an issue.
export const DOCUMENT_ROUTES = [
  ["POST", "/api/v1/agents/{session_id}/artifacts", "none", "upload"],
  ["POST", "/api/v1/artifacts/{id}/edits", "document", "edit"],
  ["POST", "/api/v1/issues/{key}/artifacts", "issue", "upload"],
  ["POST", "/api/v1/issues/{key}/artifacts/{slug}/edits", "issue", "edit"],
  ["POST", "/api/v1/projects/{key}/artifacts", "none", "upload"],
  ["POST", "/api/v1/projects/{key}/artifacts/{slug}/edits", "none", "edit"],
  ["POST", "/api/v2/agents/{session_id}/artifacts", "none", "upload"],
  ["POST", "/api/v2/artifacts/{id}/edits", "document", "edit"],
  ["POST", "/api/v2/issues/{key}/artifacts", "issue", "upload"],
  ["POST", "/api/v2/projects/{key}/artifacts", "none", "upload"],
] as const satisfies readonly (readonly [string, string, Scope, "upload" | "edit"])[];

export function routes<T extends Route>(inventory: readonly T[]) {
  const compiled = inventory.map((route) => ({
    route,
    template: route[1]
      .split("/")
      .map((part) =>
        part.startsWith("{") && part.endsWith("}") ? { key: part.slice(1, -1) } : { literal: part }
      ),
  }));
  return (method: string, segments: readonly string[]) => {
    const matched = compiled.find(
      ({ route, template }) =>
        route[0] === method &&
        template.length === segments.length &&
        template.every((part, i) =>
          part.key === undefined ? segments[i] === part.literal : Boolean(segments[i])
        )
    );
    if (matched === undefined) return undefined;
    const params: Partial<Record<string, string>> = Object.create(null);
    for (const [i, { key }] of matched.template.entries()) {
      if (key !== undefined) params[key] = segments[i];
    }
    return { route: matched.route, params };
  };
}

export function pathSegments(path: string): string[] {
  try {
    // Split first: an encoded slash in a parameter is not another route segment.
    return path.split("/").map(decodeURIComponent);
  } catch {
    return []; // A malformed URL escape is not a Dispatch route.
  }
}

export const priorityRoute = routes(PRIORITY_WRITE_ROUTES);
export const credentialRoute = routes(CREDENTIAL_ROUTES);
export const textRoute = routes([...TEXT_ROUTES, ...OTHER_TEXT_ROUTES]);
export const documentRoute = routes(DOCUMENT_ROUTES);

export function isDispatchDocumentEdit(method: string, path: string): boolean {
  return documentRoute(method, pathSegments(path))?.route[3] === "edit";
}
