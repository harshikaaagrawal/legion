import { routes } from "./dispatch-routes";

interface WriteRoute {
  method: string;
  segments: readonly string[];
  document: "edit" | "upload" | undefined;
}

function exclusions(...groups: (readonly [fields: string, reason: string])[]) {
  return new Map(
    groups.flatMap(([fields, reason]) => fields.split(" ").map((field) => [field, reason] as const))
  );
}

const ACTOR_MEMBERS =
  "act.scopes.[] act.session act.token_id act.token_name id kind origin.cwd origin.host origin.machine origin.pane origin.session_title origin.tmux owner project service";
const under = (prefix: string, members: string) =>
  members
    .split(" ")
    .map((field) => `${prefix}.${field}`)
    .join(" ");

// OpenAPI string fields that the scorer and T40 leave out. Match whole field paths; a known
// object name does not exempt new members of that object.
const BODY = exclusions(
  [
    "actor agent assignee default_assignee owner session sessions.[] session_ids.[]",
    "attribution or recipients",
  ],
  [under("actor", ACTOR_MEMBERS), "writer identity and origin"],
  [
    "add.[] remove.[] asked_of holders.[].claim holders.[].role holders.[].session mentions.[].target target",
    "routing or membership",
  ],
  [
    "advances.[] artifact artifact_id ask_id blocked_by.[] check components.ids.[] id issue key parent project project.[]",
    "references to other records",
  ],
  [
    "anchor.artifact anchor.mark_id anchor.quote blocks.[].id in_reply_to in_reply_to_block quote rank.after rank.before reply_to reply_to_block",
    "existing text and positions used to address a passage",
  ],
  [
    "branch commit default_repository end_commit external external_links.[].kind external_links.[].url program repo repos.[] screenshots.[] start_commit url",
    "references to code, deployments or attachments",
  ],
  [
    "code idempotency_key options.[].id selected.[] scopes.[] text_sha256 turn turn_id",
    "keys, selectors or scope codes",
  ],
  [
    "components.mode delivery kind kind.[] phase priority.[] role route state status type urgency urgency.[] visibility",
    "state or routing tags",
  ],
  ["command_outcome", "terminal-outcome enum metadata, not person-written prose"],
  [
    "design_gates.[].step gated_steps.[] gates.[].step result source steps.[]",
    "enum choices for workflow steps, results or plan source",
  ],
  [
    "cleared_before deployed_at dismiss_through ended_at expected_answer_at expected_edited_at newest_reply read_through snoozed_until started_at",
    "timestamps and cursors",
  ],
  [
    "dismissed.[] exclude_issue exclude_issues.[] pinned_items.[] read_replies.[] threads.[] unread_replies.[]",
    "filters and personal read state",
  ],
  [
    "answers.[].model design_gates.[].artifact_id experiment fix_check gates.[].artifact_id model set_model task tasks.[].id tasks.[].needs.[] tasks.[].steps.[] variant",
    "model, check, task and experiment identifiers or settings",
  ],
  [
    "deploy_repo deploy_workflow_path excluded_repos.[] population_authors.[] pr_checks_rollup_job_name pr_checks_workflow_path production_apply_step_name production_job_names.[] staging_apply_job_name staging_e2e_job_name state_url",
    "deployment configuration selectors",
  ]
);

const EDIT_OPERATIONS = exclusions([
  under("ops.[]", "after before block find into markdown op type with"),
  "operation input; judged from the edit's authoritative readback",
]);
const DOCUMENT_PRECONDITION = exclusions([
  "precondition.document precondition.blocks.[].id precondition.blocks.[].token",
  "write precondition, not the replacement",
]);
const UPLOAD_FORM = exclusions(
  ["actor", "writer identity and origin"],
  ["precondition", "write precondition, not the replacement"],
  ["upload_source", "source marker whose one accepted value is file-picker"]
);

const SCOPED_BODY = [
  {
    match: routes([
      ["POST", "/api/v1/issues"],
      ["PATCH", "/api/v1/issues/{key}"],
      ["POST", "/api/v2/issues"],
      ["PATCH", "/api/v2/issues/{key}"],
    ]),
    fields: exclusions([
      "due_date",
      "calendar date (YYYY-MM-DD) or null, not person-written prose",
    ]),
  },
  {
    match: routes([
      ["POST", "/api/v1/issues/{key}/status-writes"],
      ["POST", "/api/v2/issues/{key}/status-writes"],
    ]),
    fields: exclusions([
      "write_id",
      "the marked status write's machine UUID, not person-written prose",
    ]),
  },
  {
    match: routes([["POST", "/api/v1/messages/{id}/deliveries/{attempt}/accept"]]),
    fields: exclusions(
      ["envoy_stored_at", "machine delivery timing (RFC3339 timestamp), not person-written prose"],
      [
        "plugin_receipt_to_accept_ms",
        "machine delivery timing (finite elapsed number in ms), not person-written prose",
      ]
    ),
  },
  {
    match: routes([
      ["PATCH", "/api/v1/priorities/{id}"],
      ["PATCH", "/api/v2/priorities/{id}"],
    ]),
    fields: exclusions([
      "expected.description expected.description.[] expected.title expected.title.[]",
      "write precondition, not the replacement",
    ]),
  },
  {
    match: routes([
      ["POST", "/api/v1/deploys"],
      ["POST", "/api/v2/deploys"],
    ]),
    fields: exclusions([
      "config_fingerprint image_digest",
      "the deployed build's image and configuration identifiers",
    ]),
  },
  {
    match: routes([["PATCH", "/api/v2/me/marks"]]),
    fields: exclusions(
      [
        "filter.artifact filter.issue filter.kind.[] filter.priority.[] filter.project.[] filter.urgency.[] set.dismissed_through set.read_through",
        "inbox filters and personal read state",
      ],
      [under("items.[].actor", ACTOR_MEMBERS), "writer identity and origin"],
      [
        under(
          "items.[]",
          "cleared_before id kind newest_reply pinned_items.[] read_replies.[] read_through snoozed_until unread_replies.[]"
        ),
        "personal read state",
      ]
    ),
  },
  {
    match: routes([
      ["POST", "/api/v1/issues/{key}/results"],
      ["POST", "/api/v1/issues/{key}/results/dry-run"],
      ["POST", "/api/v1/projects/{key}/results"],
      ["POST", "/api/v2/issues/{key}/results"],
      ["POST", "/api/v2/issues/{key}/results/dry-run"],
    ]),
    fields: exclusions(["verdict", "state or routing tags"]),
  },
  {
    match: routes([["POST", "/api/v1/issues/{key}/artifacts/{slug}/premortem-convert"]]),
    fields: exclusions(["prevented_by.[].checks.[]", "references to other records"]),
  },
  {
    match: routes([["POST", "/api/v1/issues/{key}/lenses"]]),
    fields: exclusions(["on triggered_by", "references to other records"]),
  },
  {
    match: routes([["POST", "/api/v1/issues/{key}/nodes/{id}/pointers"]]),
    fields: exclusions(
      ["from to", "references to other records"],
      ["action", "state or routing tags"]
    ),
  },
  {
    match: routes([["POST", "/api/v1/issues/{key}/risks"]]),
    fields: exclusions(["lens prevented_by", "references to other records"]),
  },
  {
    match: routes([
      ["POST", "/api/v1/markdown/round-trip"],
      ["POST", "/api/v2/markdown-round-trips"],
    ]),
    fields: exclusions(["markdown", "read-only markdown preview"]),
  },
  {
    match: routes([
      ["POST", "/api/v1/markdown/file-round-trip"],
      ["POST", "/api/v2/markdown-file-round-trips"],
    ]),
    fields: exclusions(["file", "read-only markdown file preview"]),
  },
  {
    match: routes([
      ["POST", "/api/v1/projects/{key}/related"],
      ["POST", "/api/v2/projects/{key}/related-searches"],
    ]),
    fields: exclusions(["text title", "read-only related issue search"]),
  },
  {
    match: routes([
      ["POST", "/api/v1/issues/{key}/results/dry-run"],
      ["POST", "/api/v2/issues/{key}/results/dry-run"],
    ]),
    fields: exclusions([
      "negative_control observed run surface",
      "result dry run; nothing is recorded",
    ]),
  },
  {
    match: routes([
      ["POST", "/api/v1/projects/{key}/delivery-rank"],
      ["POST", "/api/v2/projects/{key}/delivery-rank"],
    ]),
    fields: exclusions([
      "holding.[] returned.[] starting.[] waiting.[]",
      "issue keys of a read-only rank request",
    ]),
  },
  {
    match: routes([
      ["POST", "/api/v1/settings/new-issue/_test"],
      ["POST", "/api/v2/_test/settings/new-issue"],
    ]),
    fields: exclusions(["label", "test-only control input"]),
  },
  {
    match: routes([
      ["POST", "/api/v1/artifacts/{id}/_test/hold-persistence"],
      ["POST", "/api/v2/_test/artifacts/{id}/hold-persistence"],
    ]),
    fields: exclusions(["duration", "test-only control input"]),
  },
  {
    match: routes([
      ["POST", "/api/v1/writes/_test/slow"],
      ["POST", "/api/v2/_test/writes/slow"],
    ]),
    fields: exclusions(["method path", "test-only control input"]),
  },
  {
    match: routes([
      ["POST", "/api/v1/definitions"],
      ["POST", "/api/v2/definitions"],
    ]),
    fields: exclusions(
      [
        "document",
        "reference to the document the defined words are in (or ask_id), not person-written prose",
      ],
      [
        "words.[]",
        "the person's selection of words already in that ask or document, addressing the passage to define",
      ]
    ),
  },
];

const SESSION_QUERY = exclusions(["session", "caller session routing"]);
const SCOPED_QUERY = [
  {
    match: routes([
      ["POST", "/api/v1/messages/{id}/reply"],
      ["POST", "/api/v2/messages/{id}/replies"],
    ]),
    fields: exclusions(["follow_up", "reply routing flag"]),
  },
  {
    match: routes([["POST", "/api/v2/projects/{key}/related-searches"]]),
    fields: exclusions(["include", "read-only search selector"]),
  },
  {
    match: routes([
      ["POST", "/api/v1/agents/{session_id}/stream/_test/publish"],
      ["POST", "/api/v2/_test/agents/{session_id}/stream/publish"],
    ]),
    fields: exclusions(
      ["as", "test-only stream selector"],
      ["before", "test-only history cursor the hook answers"]
    ),
  },
];
export const UPLOAD_METADATA_FIELDS = ["name", "summary"] as const;
const V2_UPLOAD_QUERY = exclusions([
  UPLOAD_METADATA_FIELDS.join(" "),
  "v2 reads only the multipart form",
]);

export function dispatchTextExclusion(
  { method, segments, document }: WriteRoute,
  surface: "body" | "multipart" | "query" | "multipart-query",
  field: string
): string | undefined {
  if (surface === "multipart") return document === "upload" ? UPLOAD_FORM.get(field) : undefined;
  if (surface === "query" || surface === "multipart-query") {
    if (segments[1] === "api" && (segments[2] === "v1" || segments[2] === "v2")) {
      const reason = SESSION_QUERY.get(field);
      if (reason !== undefined) return reason;
    }
    if (surface === "multipart-query" && document === "upload" && segments[2] === "v2") {
      const reason = V2_UPLOAD_QUERY.get(field);
      if (reason !== undefined) return reason;
    }
    for (const { match, fields } of SCOPED_QUERY) {
      const reason = fields.get(field);
      if (reason !== undefined && match(method, segments) !== undefined) return reason;
    }
    return undefined;
  }
  const reason = BODY.get(field);
  if (reason !== undefined) return reason;
  if (document !== undefined) {
    const precondition = DOCUMENT_PRECONDITION.get(field);
    if (precondition !== undefined) return precondition;
    if (document === "edit") {
      const operation = EDIT_OPERATIONS.get(field);
      if (operation !== undefined) return operation;
    }
  }
  for (const { match, fields } of SCOPED_BODY) {
    const reason = fields.get(field);
    if (reason !== undefined && match(method, segments) !== undefined) return reason;
  }
}
