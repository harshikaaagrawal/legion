import { describe, expect, test } from "bun:test";
import { existsSync, readFileSync } from "node:fs";
import { resolve } from "node:path";
import { namesMissing } from "@legion/test-fixtures/names-whole";
import { z } from "zod";
import document from "../schemas/dispatch-openapi.json";
import {
  ISSUE_LABEL_MAX,
  ISSUE_TITLE_MAX,
  MAX_ISSUE_ADVANCES,
  MAX_ISSUE_BLOCKERS,
  MAX_ISSUE_COMPONENTS,
  MAX_ISSUE_LABELS,
  MAX_ISSUE_PAGE_LIMIT,
  PROJECT_NAME_MAX,
} from "./dispatch-api";
import { MAX_BLOCK_ID_BYTES } from "./dispatch-block-ref";
import {
  ARTIFACT_STORED_TEXT_RULE,
  DISPATCH_BLOCK_UNITS,
  DISPATCH_EVENT_BODY_MAX,
  DISPATCH_HANDOFF_BODY_MAX,
  DISPATCH_ITEM_BLOCKS,
  type DispatchToolSpec,
  dispatchToolSchema,
  dispatchToolSpecs,
  ISSUE_STATUS_OPTIONS,
  ISSUE_STATUSES,
  ISSUE_UPDATE_PATCH_FIELDS,
  NODE_VISIBILITIES,
  POINTER_ACTIONS,
  POINTER_KINDS,
  PROJECT_KEY_RULE,
  pathKeepsBytesOf,
  SEARCH_QUERY_MAX,
  uploadExtensionOf,
  uploadTypeFrom,
  WRITABLE_NODE_STATES,
} from "./dispatch-tools";
import { type SchemaApi, type SchemaNode, zodSchemaApi } from "./tool-schema";

const schemaApi = zodSchemaApi(z);

interface Recorder extends SchemaNode<Recorder> {
  readonly calls: readonly string[];
}

/**
 * Builds every spec through a recording facade and collects each object field, nested ones
 * included, so an ordering rule that only a host's Zod enforces can be asserted here.
 */
function recordingSchemaApi(): {
  readonly api: SchemaApi<Recorder>;
  readonly fields: Array<readonly [string, Recorder]>;
} {
  const fields: Array<readonly [string, Recorder]> = [];
  const node = (calls: readonly string[]): Recorder => ({
    calls,
    optional: () => node([...calls, "optional"]),
    nullable: () => node([...calls, "nullable"]),
    describe: () => node([...calls, "describe"]),
  });
  const leaf = () => node([]);
  const object = (shape: Record<string, Recorder>) => {
    fields.push(...Object.entries(shape));
    return leaf();
  };
  return {
    api: {
      string: leaf,
      number: leaf,
      boolean: leaf,
      enum: leaf,
      literal: leaf,
      array: leaf,
      unknown: leaf,
      object,
      refineObject: (shape) => object(shape),
    },
    fields,
  };
}

function specFor(name: string) {
  const spec = dispatchToolSpecs.find((candidate) => candidate.name === name);
  if (!spec) throw new Error(`missing ${name}`);
  return spec;
}

/** The help text of one argument of a tool: the field's own description, or, for an optional
 *  field, its inner schema's, which is what `dispatch <command> --help` prints. */
function argumentDescription(name: string, field: string): string {
  const fields = specFor(name).arguments(schemaApi) as unknown as Record<
    string,
    { description?: string; unwrap?: () => { description?: string } }
  >;
  const argument = fields[field];
  return argument?.description ?? argument?.unwrap?.().description ?? "";
}

/** Every tool that writes a body, with the argument carrying that body: the close reason, the
 *  comment, the suggestion, the message and the send to a session. */
const BODY_WRITING_TOOLS = [
  ["dispatch_issue_update", "reason"],
  ["dispatch_comment", "body"],
  ["dispatch_suggest", "body"],
  ["dispatch_message", "body"],
  ["dispatch_send_to_agent", "body"],
] as const;

const validCalls = {
  dispatch_issue: { project: "DSP", title: "Native workspace" },
  dispatch_issue_update: { issue: "DSP-1", status: "in_progress" },
  dispatch_claim: { issue: "DSP-1" },
  dispatch_ask: specFor("dispatch_ask").example,
  dispatch_edit_ask: { ...specFor("dispatch_edit_ask").example, multiple: false, urgency: "high" },
  dispatch_resolve_ask: {
    ask: "ask-1",
    kind: "retracted",
    reason: "A newer question supersedes this one.",
  },
  dispatch_answer: specFor("dispatch_answer").example,
  dispatch_resolve_comment: { comment: "dispatch://DSP-1/comment/comment-1" },
  dispatch_follow: { ask: "ask-1" },
  dispatch_unfollow: { comment: "comment-1" },
  dispatch_comment: { issue: "DSP-1", body: "Looks good." },
  dispatch_suggest: {
    issue: "DSP-1",
    artifact: "spec",
    quote: "old wording",
    replace_with: "new wording",
  },
  dispatch_edit_comment: {
    comment: "dispatch://DSP-1/comment/comment-1",
    body: "Corrected: the retry window is 72 hours.",
  },
  dispatch_delete_comment: { comment: "dispatch://DSP-1/comment/comment-1" },
  dispatch_message: { issue: "DSP-1", body: "Implementation started." },
  dispatch_edit_message: {
    message: "dispatch://DSP-1/message/message-1",
    body: "Corrected: the export runs at 02:00 UTC.",
  },
  dispatch_delete_message: { message: "dispatch://DSP-1/message/message-1" },
  dispatch_send_to_agent: specFor("dispatch_send_to_agent").example,
  dispatch_doc_edit: {
    issue: "DSP-1",
    artifact: "spec",
    ops: [{ op: "replace", find: "old", with: "new" }],
  },
  dispatch_doc_read: { issue: "DSP-1" },
  dispatch_spec_form: { issue: "DSP-1" },
  dispatch_request_approval: {
    issue: "DSP-1",
    summary: "A live sync replaces the nightly export.",
  },
  dispatch_plan_approve: { issue: "DSP-1", version: 2 },
  dispatch_review: { issue: "DSP-1", version: 2, verdict: "approved" },
  dispatch_result: {
    issue: "DSP-1",
    check: "k1",
    role: "implementer",
    verdict: "pass",
    commit: "1111111111111111111111111111111111111111",
  },
  dispatch_deploy: { repo: "acme/widgets", program: "renderer", commit: "a".repeat(40) },
  dispatch_deploys: { repo: "acme/widgets", program: "renderer" },
  dispatch_results: { issue: "DSP-1" },
  dispatch_artifact: { issue: "DSP-1", name: "design.pdf", path: "design.pdf" },
  dispatch_read: { issue: "DSP-1" },
  dispatch_search: { query: "astrolabe" },
  dispatch_related: { project: "CORE", title: "Retry failed webhook deliveries" },
  dispatch_issues: { project: "ACME" },
  dispatch_project: { key: "CORE", name: "Core" },
  dispatch_projects: {},
  dispatch_project_update: { project: "CORE", proven_sessions: "off" },
  dispatch_priorities: { project: ["DSP"] },
  dispatch_architecture_sync: { project: "CORE" },
  dispatch_architecture_source: specFor("dispatch_architecture_source").example,
  dispatch_spec_source: specFor("dispatch_spec_source").example,
  dispatch_open_asks: {},
  dispatch_answers: {},
  dispatch_whoami: {},
  dispatch_limits: {},
  dispatch_api: specFor("dispatch_api").example,
  dispatch_handoff_write: specFor("dispatch_handoff_write").example,
  dispatch_handoff_read: { issue: "DSP-1", phase: "implement", version: 2 },
  dispatch_steps: { issue: "DSP-1" },
  dispatch_plans: { project: "INFRA" },
  dispatch_inbox: {},
  dispatch_lens: specFor("dispatch_lens").example,
  dispatch_finding: specFor("dispatch_finding").example,
  dispatch_risk: specFor("dispatch_risk").example,
  dispatch_constraint: specFor("dispatch_constraint").example,
  dispatch_constraints: { issue: "DSP-1" },
  dispatch_pointer: specFor("dispatch_pointer").example,
  dispatch_lenses: { on: "dispatch://DSP-1/spec" },
  dispatch_state: specFor("dispatch_state").example,
  dispatch_settle: specFor("dispatch_settle").example,
  dispatch_proposed: { issue: "DSP-1" },
  dispatch_premortem_convert: specFor("dispatch_premortem_convert").example,
} as const;

function schemaFor(name: keyof typeof validCalls) {
  return dispatchToolSchema(specFor(name), schemaApi);
}

function expectNotAProjectKey(schema: z.ZodType, inputs: readonly Record<string, unknown>[]): void {
  for (const input of inputs) {
    const refused = schema.safeParse(input);
    expect(refused.success, JSON.stringify(input)).toBe(false);
    expect(
      refused.error?.issues.map((issue) => issue.message),
      JSON.stringify(input)
    ).toEqual([`project is not a project key: ${PROJECT_KEY_RULE}`]);
  }
}

const ISSUE_UPDATE_FIELDS_RULE =
  "Issue update requires at least one field besides issue: status, title, labels, labels_add, priority, assignee, external_links, route, parent, blocked_by, advances, components, repo, due_date, before, or after.";
const ISSUE_UPDATE_DONE_RULE =
  "status done requires reason, a non-empty note saying why the issue is closing, posted on the issue before it closes so the close carries its note.";
const reasonOnlyWithDone = (status: string): string =>
  `reason goes only with status done: it is the note posted on the issue as it closes, and ${status} closes nothing. Drop reason, or set status done to close the issue.`;

describe("zodSchemaApi", () => {
  test("rejects fractional values when integers are required", () => {
    expect(schemaApi.number({ int: true }).safeParse(1.5).success).toBe(false);
  });

  test("names how far an over-limit string is over its cap", () => {
    const result = schemaFor("dispatch_issue_update").safeParse({
      issue: "DSP-1",
      title: "x".repeat(ISSUE_TITLE_MAX + 50),
    });
    expect(result.success).toBe(false);
    expect(result.error?.issues.map((issue) => issue.message)).toEqual([
      `is 50 characters over the ${ISSUE_TITLE_MAX}-character limit (${ISSUE_TITLE_MAX + 50}/${ISSUE_TITLE_MAX})`,
    ]);
  });

  test("rejects arrays beyond their maximum length", () => {
    expect(
      schemaApi
        .array(schemaApi.string(), { max: 8 })
        .safeParse(Array.from({ length: 9 }, () => "item")).success
    ).toBe(false);
  });

  test("refuses every value outside a literal set", () => {
    const field = schemaApi.literal([false, "optional", "required"] as const);

    expect([false, "optional", "required"].map((value) => field.safeParse(value).success)).toEqual([
      true,
      true,
      true,
    ]);
    expect(field.safeParse("none").success).toBe(false);
  });

  // Oh My Pi's `pi.zod` facade has a `literal` that takes one value: handed the set, it builds a
  // literal equal to the array, which would refuse every call a model can make. A field built on
  // such a host must still take the whole vocabulary; the refusal comes from real Zod where the
  // arguments are parsed.
  test("takes every value of a literal set on a host whose own literal holds one value", () => {
    const oneValueLiteral = {
      ...z,
      literal: (value: unknown) => z.unknown().refine((input) => input === value),
    };

    const field = zodSchemaApi(oneValueLiteral).literal([false, "optional", "required"] as const);

    expect(field.safeParse("optional").success).toBe(true);
    expect(field.safeParse(false).success).toBe(true);
  });
});

describe("dispatchToolSpecs", () => {
  test("builds every dispatch tool on real Zod and accepts its valid invocation", () => {
    expect(dispatchToolSpecs.map((spec) => spec.name)).toEqual([
      "dispatch_issue",
      "dispatch_issue_update",
      "dispatch_claim",
      "dispatch_ask",
      "dispatch_edit_ask",
      "dispatch_resolve_ask",
      "dispatch_answer",
      "dispatch_resolve_comment",
      "dispatch_follow",
      "dispatch_unfollow",
      "dispatch_comment",
      "dispatch_suggest",
      "dispatch_edit_comment",
      "dispatch_delete_comment",
      "dispatch_message",
      "dispatch_edit_message",
      "dispatch_delete_message",
      "dispatch_send_to_agent",
      "dispatch_doc_edit",
      "dispatch_doc_read",
      "dispatch_spec_form",
      "dispatch_request_approval",
      "dispatch_plan_approve",
      "dispatch_review",
      "dispatch_result",
      "dispatch_deploy",
      "dispatch_deploys",
      "dispatch_results",
      "dispatch_artifact",
      "dispatch_read",
      "dispatch_search",
      "dispatch_related",
      "dispatch_issues",
      "dispatch_project",
      "dispatch_projects",
      "dispatch_project_update",
      "dispatch_priorities",
      "dispatch_architecture_sync",
      "dispatch_architecture_source",
      "dispatch_spec_source",
      "dispatch_open_asks",
      "dispatch_answers",
      "dispatch_whoami",
      "dispatch_limits",
      "dispatch_api",
      "dispatch_handoff_write",
      "dispatch_handoff_read",
      "dispatch_steps",
      "dispatch_plans",
      "dispatch_inbox",
      "dispatch_lens",
      "dispatch_finding",
      "dispatch_risk",
      "dispatch_constraint",
      "dispatch_constraints",
      "dispatch_pointer",
      "dispatch_lenses",
      "dispatch_state",
      "dispatch_settle",
      "dispatch_proposed",
      "dispatch_premortem_convert",
    ]);

    for (const [name, args] of Object.entries(validCalls) as Array<
      [keyof typeof validCalls, (typeof validCalls)[keyof typeof validCalls]]
    >) {
      expect(schemaFor(name).safeParse(args).success, name).toBe(true);
    }
  });

  // An empty key is the value where this rule and `dispatch_search`'s differ: a search takes `""`
  // as no project, and a key in the request path cannot be empty.
  test("dispatch_related takes a project key and refuses anything else by name", () => {
    const schema = schemaFor("dispatch_related");

    expect(schema.safeParse({ project: "CORE", text: "a draft spec" }).success).toBe(true);
    expect(schema.safeParse({ title: "no project" }).success).toBe(false);
    expectNotAProjectKey(schema, [
      { project: "core", title: "Retry deliveries" },
      { project: "", title: "Retry deliveries" },
    ]);
  });

  test("dispatch_plans takes a project key, an optional since and until, and nothing else", () => {
    const schema = schemaFor("dispatch_plans");

    expect(schema.safeParse({ project: "INFRA" }).success).toBe(true);
    expect(
      schema.safeParse({
        project: "INFRA",
        since: "2026-11-01T00:00:00Z",
        until: "2026-11-17T00:00:00Z",
      }).success
    ).toBe(true);
    expect(schema.safeParse({}).success).toBe(false);
    expect(schema.safeParse({ project: "INFRA", issue: "INFRA-1" }).success).toBe(false);
    expect(schema.safeParse({ project: "INFRA", since: 1 }).success).toBe(false);
    // An empty key would send `GET /api/v1/projects//plans`, so it is refused like any other.
    expectNotAProjectKey(schema, [{ project: "infra" }, { project: "" }]);
  });

  test("dispatch_project_update takes a project key and on or off, and nothing else", () => {
    const schema = schemaFor("dispatch_project_update");

    for (const proven_sessions of ["on", "off"]) {
      expect(schema.safeParse({ project: "CORE", proven_sessions }).success, proven_sessions).toBe(
        true
      );
    }
    expect(schema.safeParse({ project: "CORE" }).success).toBe(false);
    expect(schema.safeParse({ project: "CORE", proven_sessions: true }).success).toBe(false);
    expect(schema.safeParse({ project: "CORE", proven_sessions: "yes" }).success).toBe(false);
    expect(schema.safeParse({ project: "CORE", proven_sessions: "on", name: "Core" }).success).toBe(
      false
    );
    // An empty key would send `PUT /api/v1/projects//proven-sessions`, so it is refused like any
    // other.
    expectNotAProjectKey(schema, [
      { project: "core", proven_sessions: "on" },
      { project: "", proven_sessions: "off" },
    ]);
  });

  test("dispatch_search rejects a one-character query and a limit above 50", () => {
    const schema = schemaFor("dispatch_search");

    expect(schema.safeParse({ query: "a" }).success).toBe(false);
    expect(schema.safeParse({ query: "ok", limit: 51 }).success).toBe(false);
    expect(schema.safeParse({ query: "ok", limit: 50, project: "LEGION" }).success).toBe(true);
  });

  test("dispatch_search accepts a query at the limit and refuses one character over by name", () => {
    const schema = schemaFor("dispatch_search");

    expect(schema.safeParse({ query: "x".repeat(SEARCH_QUERY_MAX) }).success).toBe(true);
    const over = schema.safeParse({ query: "x".repeat(SEARCH_QUERY_MAX + 1) });
    expect(over.error?.issues.map((issue) => issue.message)).toEqual([
      `is 1 characters over the ${SEARCH_QUERY_MAX}-character limit (${SEARCH_QUERY_MAX + 1}/${SEARCH_QUERY_MAX}); search with a short phrase of a few words, not a passage`,
    ]);
  });

  test("issue tools accept a title at 1,000 characters and refuse one over", () => {
    for (const [tool, args] of [
      ["dispatch_issue", { project: "DSP" }],
      ["dispatch_issue_update", { issue: "DSP-1" }],
    ] as const) {
      const schema = schemaFor(tool);

      expect(schema.safeParse({ ...args, title: "x".repeat(1000) }).success).toBe(true);
      const over = schema.safeParse({ ...args, title: "x".repeat(1001) });
      expect(over.error?.issues.map((issue) => issue.message)).toEqual([
        `is 1 characters over the ${ISSUE_TITLE_MAX}-character limit (1001/${ISSUE_TITLE_MAX})`,
      ]);
    }
  });

  test("dispatch_search takes a project key or none, and refuses anything else by name", () => {
    const schema = schemaFor("dispatch_search");

    // The key's length limits, and anchors that hold at the ends of the whole value rather than
    // of a line, are what keep the search URL short (the URL budget in `SEARCH_QUERY_MAX`'s doc
    // comment, src/dispatch-tools-constants.ts), and this copy of the pattern changes without a
    // migration.
    for (const project of [undefined, "", "AB", "K8S", "LEGION", "LEGSMOKE", "ABCDEFGHIJ"]) {
      expect(schema.safeParse({ query: "ok", project }).success).toBe(true);
    }
    expectNotAProjectKey(
      schema,
      [
        "A",
        "ABCDEFGHIJK",
        "1ABC",
        "legion",
        " LEGION",
        "LEGION\n",
        "LEGION\nX",
        "LEGION-1",
        "中".repeat(100),
      ].map((project) => ({ query: "ok", project }))
    );
  });

  test("dispatch_project's description gives the project-key rule", () => {
    expect(specFor("dispatch_project").description).toContain(PROJECT_KEY_RULE);
  });

  test("dispatch_architecture_sync takes one owner/name repository or none, refusing anything else by name", () => {
    const schema = schemaFor("dispatch_architecture_sync");

    for (const repo of [
      undefined,
      "acme/infra",
      "sjawhar/legion",
      "Owner-1/repo.name_2",
      "mona-cat_octo/arch",
      "a/..b",
    ]) {
      expect(schema.safeParse({ project: "CORE", repo }).success, String(repo)).toBe(true);
    }
    for (const repo of [
      "",
      "acme",
      "acme/",
      "/infra",
      "acme/infra/extra",
      "acme/.",
      "acme/..",
      " acme/infra",
      "acme/in fra",
      "acme/infra\n",
    ]) {
      const refused = schema.safeParse({ project: "CORE", repo });
      expect(
        refused.error?.issues.map((issue) => issue.message),
        JSON.stringify(repo)
      ).toEqual(["repo is not a repository: give it as owner/name, such as acme/infra."]);
    }
  });

  // Each mode of the cross-field check takes its own valid call and refuses, by the check's one
  // message, a field its mode does not take or a repository that is not owner/name.
  test.each(["dispatch_architecture_source", "dispatch_spec_source"] as const)(
    "%s takes add, list and remove each with its own fields, refusing anything else by name",
    (name) => {
      const schema = schemaFor(name);

      for (const call of [
        { action: "add", project: "CORE", repo: "acme/infra", branch: "main" },
        { action: "list", project: "CORE" },
        { action: "remove", project: "CORE", repo: "acme/infra" },
      ]) {
        expect(schema.safeParse(call).success, JSON.stringify(call)).toBe(true);
      }
      for (const call of [
        { action: "list", project: "CORE", repo: "acme/infra" },
        { action: "list", project: "CORE", branch: "main" },
        { action: "remove", project: "CORE", repo: "acme/infra", branch: "main" },
        { action: "add", project: "CORE", repo: "acme/infra" },
        { action: "add", project: "CORE", repo: "acme/infra", branch: " " },
        { action: "add", project: "CORE", repo: "acme", branch: "main" },
        { action: "remove", project: "CORE", repo: "acme" },
        { action: "add", project: "CORE", repo: "acme/infra/extra", branch: "main" },
      ]) {
        const refused = schema.safeParse(call);
        expect(
          refused.error?.issues.map((issue) => issue.message),
          JSON.stringify(call)
        ).toEqual([
          "add names repo as owner/name and a branch; remove names repo alone; list names neither.",
        ]);
      }
    }
  );

  test("dispatch_architecture_sync names the command and the route that save a source, and 409 SOURCE_ACCESS", () => {
    const { description } = specFor("dispatch_architecture_sync");

    expect(description).toContain("dispatch architecture-source --action add");
    expect(description).toContain("PUT /api/v1/projects/{key}/architecture-sources/{owner}/{repo}");
    expect(description).toContain("409 SOURCE_ACCESS");
  });

  test("dispatch_open_asks accepts no arguments or a project and rejects unknown selectors", () => {
    const schema = schemaFor("dispatch_open_asks");

    expect(schema.safeParse({}).success).toBe(true);
    expect(schema.safeParse({ project: "ACME" }).success).toBe(true);
    expect(schema.safeParse({ session_id: "another-session" }).success).toBe(false);
  });

  // The route takes `project` repeatable, so the tool takes a list and the command derives one
  // `--project` per key; a bare string is the shape `dispatch open-asks` takes, not this one.
  test("dispatch_priorities takes no arguments or a list of projects, and refuses any other key", () => {
    const schema = schemaFor("dispatch_priorities");

    expect(schema.safeParse({}).success).toBe(true);
    expect(schema.safeParse({ project: ["DSP", "CORE"] }).success).toBe(true);
    expect(schema.safeParse({ project: "DSP" }).success).toBe(false);
    expect(schema.safeParse({ summary: true }).success).toBe(false);
  });

  // A priority is advanced by an issue, which states at most MAX_ISSUE_ADVANCES of them; the
  // bound is the contract's one literal, which the server reads through its generated copy.
  test("both issue tools bound advances by MAX_ISSUE_ADVANCES", () => {
    const ids = Array.from({ length: MAX_ISSUE_ADVANCES }, (_, index) => `priority-${index}`);

    for (const [tool, call] of [
      ["dispatch_issue", { project: "DSP", title: "Native workspace" }],
      ["dispatch_issue_update", { issue: "DSP-1" }],
    ] as const) {
      const schema = schemaFor(tool);
      expect(schema.safeParse({ ...call, advances: ids }).success, tool).toBe(true);
      expect(schema.safeParse({ ...call, advances: [...ids, "one-too-many"] }).success, tool).toBe(
        false
      );
      expect(schema.safeParse({ ...call, advances: [""] }).success, tool).toBe(false);
      expect(schema.safeParse({ ...call, advances: "ship-the-daemon" }).success, tool).toBe(false);
    }
  });

  // A whole-set write of `advances` carries the revision the read it answers returned, or the
  // server refuses a write moving two relations (409 ADVANCES_REVISION). The update takes that
  // revision so an agent can answer the refusal against the revision it named; a create answers
  // no read and takes none. The revision alone changes nothing, so it is not a field an update
  // may stand on.
  test("dispatch_issue_update takes advances_revision beside advances, never alone", () => {
    const update = schemaFor("dispatch_issue_update");

    for (const advances of [["ship-the-daemon", "cut-the-latency"], []]) {
      const args = { issue: "DSP-1", advances, advances_revision: 7 };
      expect(update.safeParse(args).success, JSON.stringify(args)).toBe(true);
    }
    expect(update.safeParse({ issue: "DSP-1", advances: [], advances_revision: "7" }).success).toBe(
      false
    );
    const alone = update.safeParse({ issue: "DSP-1", advances_revision: 7 });
    expect(alone.success).toBe(false);
    if (alone.success) return;
    expect(alone.error.issues.map((issue) => issue.message)).toEqual([ISSUE_UPDATE_FIELDS_RULE]);
    const createFields = specFor("dispatch_issue").arguments(schemaApi) as Record<string, unknown>;
    expect(Object.keys(createFields)).toContain("advances");
    expect(Object.keys(createFields)).not.toContain("advances_revision");
  });

  test("dispatch_answers accepts no arguments and rejects any key", () => {
    const schema = schemaFor("dispatch_answers");

    expect(schema.safeParse({}).success).toBe(true);
    expect(schema.safeParse({ session_id: "another-session" }).success).toBe(false);
    expect(schema.safeParse({ since: "2026-10-27T00:00:00Z" }).success).toBe(false);
  });

  test("dispatch_issues requires a project and accepts only a nonnegative integer offset", () => {
    const schema = schemaFor("dispatch_issues");
    const spec = dispatchToolSpecs.find((candidate) => candidate.name === "dispatch_issues");
    if (!spec) throw new Error("dispatch_issues spec is missing");
    expect(schema.safeParse(spec.example).success).toBe(true);

    expect(schema.safeParse({}).success).toBe(false);
    expect(schema.safeParse({ project: "ACME", limit: 251 }).success).toBe(false);
    expect(schema.safeParse({ project: "ACME", offset: -1 }).success).toBe(false);
    expect(schema.safeParse({ project: "ACME", offset: 0.5 }).success).toBe(false);
    expect(schema.safeParse({ project: "ACME", status: "not_a_status" }).success).toBe(false);
    expect(
      schema.safeParse({
        project: "ACME",
        status: "todo",
        parent: "ACME-1",
        label: "bug",
        priority: [0, 1, null],
        updated_since: "2026-09-01T00:00:00Z",
        limit: 250,
        offset: 0,
      }).success
    ).toBe(true);
  });

  test("dispatch_issues takes a list of priority buckets, null meaning no priority", () => {
    const schema = schemaFor("dispatch_issues");

    for (const priority of [[0], [3, null], [null]]) {
      expect(schema.safeParse({ project: "ACME", priority }).success, String(priority)).toBe(true);
    }
    for (const priority of [[], [4], [-1], [1.5], ["P0"], 0, null]) {
      expect(schema.safeParse({ project: "ACME", priority }).success, String(priority)).toBe(false);
    }
  });

  test("dispatch_message needs an issue unless in_reply_to answers a direct message", () => {
    const schema = schemaFor("dispatch_message");

    // A human's direct message to a session belongs to no issue, so its answer names only the
    // message it replies to.
    expect(
      schema.safeParse({ in_reply_to: "message-1", body: "Answering your message." }).success
    ).toBe(true);
    expect(schema.safeParse({ body: "Implementation started." }).success).toBe(false);
    expect(schema.safeParse({ issue: "DSP-1", body: "Implementation started." }).success).toBe(
      true
    );
  });

  test("dispatch_result records a result or retracts one, and never both at once", () => {
    const schema = schemaFor("dispatch_result");
    const record = validCalls.dispatch_result;
    const refusal = (args: Record<string, unknown>) =>
      schema.safeParse(args).error?.issues.map((issue) => issue.message);

    expect(schema.safeParse(record).success).toBe(true);
    expect(
      schema.safeParse({ retract: "res-2", reason: "The run read a stale build." }).success
    ).toBe(true);
    // A retraction says why. Without the reason the record would say a result is wrong and
    // nothing more, which is what every later reader needs most.
    expect(refusal({ retract: "res-2" })).toEqual([
      "retract needs reason, the words that say why the result is wrong.",
    ]);
    expect(refusal({ retract: "res-2", reason: "Stale build.", ...record })).toEqual([
      "retract takes reason alone, and this call also carries issue, check, role, verdict, commit. Retract the result, then record a new one with a call of its own.",
    ]);
    // Dispatch reads the reason with Go's `strings.TrimSpace`, so the check does (goTrimSpace):
    // U+0085 alone is blank to Go and refused, and U+FEFF alone is text to Go and goes through.
    expect(refusal({ retract: "res-2", reason: "\u0085" })).toEqual([
      "retract needs reason, the words that say why the result is wrong.",
    ]);
    expect(schema.safeParse({ retract: "res-2", reason: "\uFEFF" }).success).toBe(true);
    expect(refusal({ ...record, reason: "Stale build." })).toEqual([
      "reason goes with retract, and this call carries no retract. Name the result to retract, or drop reason.",
    ]);
    const { role: _role, commit: _commit, ...partial } = record;
    expect(refusal(partial)).toEqual([
      "recording a result needs role, commit. Pass retract with the id of a result recorded before, and reason with why that result is wrong, to retract it.",
    ]);
  });

  // A retarget names the far end the pointer moves from, and no other action names one; the
  // refusal is the one rule, whichever half of it the call broke, and it names both halves.
  test("dispatch_pointer takes from with a retarget alone, and refuses a call that breaks either half", () => {
    const schema = schemaFor("dispatch_pointer");
    const retarget: Record<string, unknown> = validCalls.dispatch_pointer;
    const { from: _from, ...withoutFrom } = retarget;
    const refusal = (args: Record<string, unknown>) =>
      schema.safeParse(args).error?.issues.map((issue) => issue.message);

    expect(schema.safeParse(retarget).success).toBe(true);
    expect(schema.safeParse({ ...withoutFrom, action: "append" }).success).toBe(true);
    const rules = refusal(withoutFrom) ?? [];
    expect(rules).toHaveLength(1);
    expect(rules[0]).toMatch(/\bfrom\b/);
    expect(rules[0]).toMatch(/\bretarget\b/);
    expect(refusal({ ...retarget, action: "append" })).toEqual(rules);
    expect(refusal({ ...retarget, action: "retract" })).toEqual(rules);
  });

  // Each list is typed from the generated contract, so a value the server does not take fails
  // the type check; this holds the other half, that no list leaves out a value the server's
  // document takes.
  test("the reasoning tools' lists hold every value the server's document takes", () => {
    const schemas = document.components.schemas;
    const sorted = (values: readonly string[]) => [...values].sort();
    expect(sorted(NODE_VISIBILITIES)).toEqual(sorted(schemas.GraphNode.properties.visibility.enum));
    expect(sorted(POINTER_KINDS)).toEqual(sorted(schemas.PointerInput.properties.kind.enum));
    expect(sorted(POINTER_ACTIONS)).toEqual(sorted(schemas.PointerInput.properties.action.enum));
    expect(sorted(WRITABLE_NODE_STATES)).toEqual(
      sorted(schemas.NodeStateInput.properties.state.enum)
    );
  });

  test("dispatch_result with project is a CI job's result of a check of the spec files, and takes check, verdict, commit and observed alone", () => {
    const schema = schemaFor("dispatch_result");
    const refusal = (args: Record<string, unknown>) =>
      schema.safeParse(args).error?.issues.map((issue) => issue.message);
    const rule =
      "With project, the call records a CI job's result of a check of the spec files. It takes project, check, verdict, commit and observed, and no other argument.";
    const job = {
      project: "ACME",
      check: "p-1",
      verdict: "could_not_run",
      commit: "1111111111111111111111111111111111111111",
      observed: "panic: test timed out after 10m0s",
    };

    expect(schema.safeParse(job).success).toBe(true);
    const { observed: _observed, ...bare } = job;
    expect(schema.safeParse({ ...bare, verdict: "pass" }).success).toBe(true);
    // Dispatch reads who ran the check and how from the job's token, from GitHub and from the
    // files, so an argument of a role's record has no place in the job's.
    for (const [field, value] of [
      ["issue", "DSP-1"],
      ["role", "implementer"],
      ["surface", "api"],
      ["run", "go test ./..."],
      ["negative_control", "The test without its check."],
      ["failed", 0],
      ["skipped", 0],
      ["excluded", 0],
      ["screenshots", []],
      ["retract", "res-2"],
      ["reason", "The run read a stale build."],
    ] as const) {
      expect(refusal({ ...job, [field]: value }), field).toEqual([
        `${rule} This call also carries ${field}.`,
      ]);
    }
    const { commit: _commit, verdict: _verdict, ...partial } = job;
    expect(refusal(partial)).toEqual([`a CI job's result needs verdict, commit. ${rule}`]);
    expect(refusal({ ...validCalls.dispatch_result, verdict: "could_not_run" })).toEqual([
      "verdict could_not_run goes with project alone: a role's result of a check of a Verification document is pass or fail.",
    ]);
  });

  test("dispatch_results reads the results CI jobs and Dispatch's own reads of CI-results runs stored at one commit of a project, or an issue's checks, and never both", () => {
    const schema = schemaFor("dispatch_results");
    const refusal = (args: Record<string, unknown>) =>
      schema.safeParse(args).error?.issues.map((issue) => issue.message);
    const project = {
      project: "ACME",
      commit: "1111111111111111111111111111111111111111",
      check: "p-1",
      json: true,
    };

    expect(schema.safeParse(project).success).toBe(true);
    expect(schema.safeParse({ project: "ACME", commit: project.commit }).success).toBe(true);
    expect(schema.safeParse({ project: "ACME", commit: project.commit, reads: true }).success).toBe(
      true
    );
    expect(
      schema.safeParse({ project: "ACME", commit: project.commit, reads: true, json: true }).success
    ).toBe(true);
    expect(schema.safeParse({ issue: "DSP-1", at: project.commit, brief: true }).success).toBe(
      true
    );
    expect(schema.safeParse({ issue: "DSP-1", at: project.commit, json: true }).success).toBe(true);
    const owner =
      "Exactly one of issue and project is required. With issue, the read prints the checks of the issue's Verification document. With project, it prints the results that CI jobs and Dispatch's own reads of CI-results runs stored for checks of the spec files at commit, or with reads the reads Dispatch recorded of the project's CI-results runs at commit.";
    expect(refusal({})).toEqual([owner]);
    expect(refusal({ ...project, issue: "DSP-1" })).toEqual([owner]);
    const missingCommit =
      "With project, the read needs commit, the 40-character lowercase hex commit whose results, or with reads whose CI-results run reads, it prints.";
    expect(refusal({ project: "ACME" })).toEqual([missingCommit]);
    expect(refusal({ project: "ACME", reads: true })).toEqual([missingCommit]);
    expect(
      refusal({ ...project, at: project.commit, brief: true, as_of: "2026-11-10T12:00:00Z" })
    ).toEqual([
      "With project, the read takes commit, check, reads and json alone, and this call also carries at, brief, as_of.",
    ]);
    const readsWithCheck = refusal({ ...project, reads: true });
    expect(readsWithCheck).toHaveLength(1);
    expect(readsWithCheck?.[0]).toContain("--reads");
    expect(readsWithCheck?.[0]).toContain("--check");
    expect(schema.safeParse({ issue: "DSP-1", commit: project.commit, json: true }).success).toBe(
      false
    );
    expect(schema.safeParse({ issue: "DSP-1", check: "p-1", json: true }).success).toBe(false);
    expect(schema.safeParse({ issue: "DSP-1", reads: true, json: true }).success).toBe(false);
    const issueWithProjectFields = {
      issue: "DSP-1",
      commit: project.commit,
      check: "p-1",
      reads: true,
    };
    const problems = refusal({ ...issueWithProjectFields, json: true });
    expect(problems).toEqual(refusal(issueWithProjectFields));
    for (const field of ["at", "brief", "as_of", "json", "commit", "check", "reads"]) {
      expect(problems?.[0], field).toMatch(new RegExp(`\\b${field}\\b`, "u"));
    }
  });

  test("dispatch_send_to_agent takes a session, a body and one delivery mode, and nothing else", () => {
    const schema = schemaFor("dispatch_send_to_agent");
    const call = { session: "sess-1", body: "DSP-1: please take this.", delivery: "aside" };

    expect(schema.safeParse(call).success).toBe(true);
    expect(schema.safeParse({ ...call, in_reply_to: "message-1" }).success).toBe(true);
    expect(schema.safeParse({ ...call, issue: "DSP-1" }).success).toBe(false);
    for (const missing of ["session", "body", "delivery"] as const) {
      const { [missing]: _left, ...rest } = call;
      expect(schema.safeParse(rest).success, missing).toBe(false);
    }
    expect(schema.safeParse({ ...call, delivery: "shout" }).success).toBe(false);
    expect(schema.safeParse({ ...call, session: "" }).success).toBe(false);
    expect(schema.safeParse({ ...call, body: "" }).success).toBe(false);
  });

  test("dispatch_read reads a direct-message conversation by message id alone", () => {
    const schema = schemaFor("dispatch_read");
    const message = "6f1d2c3b-4a5e-4f60-8b7c-9d0e1f2a3b4c";

    // A human's direct message and the replies to it belong to no issue or document, so the
    // message id is the whole address of that conversation.
    expect(schema.safeParse({ message }).success).toBe(true);
    for (const owner of [{ issue: "DSP-1" }, { project: "CORE", artifact: "runbook" }]) {
      expect(schema.safeParse({ message, ...owner }).success, JSON.stringify(owner)).toBe(false);
    }
    expect(schema.safeParse({}).success).toBe(false);
  });

  // The history of a post is the bodies its edits and its delete replaced, so the call names one
  // post. A ref names one; an issue, a document and a whole conversation do not.
  test("dispatch_read takes history with a ref alone", () => {
    const schema = schemaFor("dispatch_read");
    const message = "6f1d2c3b-4a5e-4f60-8b7c-9d0e1f2a3b4c";

    expect(
      schema.safeParse({ ref: "dispatch://DSP-1/comment/comment-1", history: true }).success
    ).toBe(true);
    expect(schema.safeParse({ ref: "dispatch://DSP-1/comment/comment-1" }).success).toBe(true);
    expect(schema.safeParse({ issue: "DSP-1", history: true }).success).toBe(false);
    expect(schema.safeParse({ message, history: true }).success).toBe(false);
    expect(schema.safeParse({ issue: "DSP-1", history: false }).success).toBe(true);
  });

  test("the four post corrections take the post and nothing else, and each edit takes a body", () => {
    const id = "01234567-0000-4000-8000-000000000001";
    for (const [name, post, edits] of [
      ["dispatch_edit_comment", "comment", true],
      ["dispatch_delete_comment", "comment", false],
      ["dispatch_edit_message", "message", true],
      ["dispatch_delete_message", "message", false],
    ] as const) {
      const schema = schemaFor(name);
      const call = edits ? { [post]: id, body: "Corrected." } : { [post]: id };

      expect(schema.safeParse(call).success, name).toBe(true);
      expect(schema.safeParse(edits ? { body: "Corrected." } : {}).success, name).toBe(false);
      expect(schema.safeParse({ ...call, issue: "DSP-1" }).success, name).toBe(false);
      expect(
        schema.safeParse(edits ? { [post]: id } : { ...call, body: "Corrected." }).success,
        name
      ).toBe(false);
    }
  });

  test("dispatch_whoami accepts no arguments and rejects any key", () => {
    const schema = schemaFor("dispatch_whoami");

    expect(schema.safeParse({}).success).toBe(true);
    expect(schema.safeParse({ session_id: "another-session" }).success).toBe(false);
  });

  test("dispatch_limits accepts no arguments and rejects any key", () => {
    const schema = schemaFor("dispatch_limits");

    expect(schema.safeParse({}).success).toBe(true);
    expect(schema.safeParse({ project: "CORE" }).success).toBe(false);
  });

  test("dispatch_inbox accepts no arguments, names the Envoy tool it is not, and rejects any key", () => {
    const schema = schemaFor("dispatch_inbox");

    expect(schema.safeParse({}).success).toBe(true);
    expect(schema.safeParse({ assignee: "me" }).success).toBe(false);
    // The two tools' names differ by one word, so the description says which Inbox this reads.
    expect(specFor("dispatch_inbox").description).toContain("envoy_inbox");
  });

  test("dispatch_api takes a route under /api/v1, a write method with a body, and refuses the rest by name", () => {
    const schema = schemaFor("dispatch_api");
    const refusals = (args: Record<string, unknown>) =>
      schema.safeParse(args).error?.issues.map((issue) => issue.message);

    expect(schema.safeParse({ path: "/api/v1" }).success).toBe(true);
    expect(schema.safeParse({ path: "/api/v1/issues?project=ACME" }).success).toBe(true);
    for (const method of ["POST", "PUT", "PATCH", "DELETE"]) {
      const call = { path: "/api/v1/issues/ACME-1/comments", method };
      expect(schema.safeParse(call).success, method).toBe(true);
      expect(schema.safeParse({ ...call, body: '{"body":"Looks good."}' }).success, method).toBe(
        true
      );
    }
    expect(schema.safeParse({ path: "/api/v1/whoami", method: "GET" }).success).toBe(false);
    expect(refusals({ path: "/api/v1/whoami", body: "{}" })).toEqual([
      "body goes only with method: a call that names no method is a GET, which sends no body.",
    ]);
    // Each character Bun's URL percent-encodes in a path is refused before the query, naming the
    // path, and taken in the query, which the rule leaves alone and the URL parser writes
    // (percent-encoding `"`, `'`, `<` and `>`).
    for (const character of ['"', "<", ">", "^", "`", "{", "}"]) {
      const path = `/api/v1/issues/a${character}b`;
      expect(refusals({ path }), character).toEqual([
        `path ${JSON.stringify(path)} holds before its query a character a URL parser rewrites in a path (", <, >, ^, \`, { or }): percent-encode it.`,
      ]);
      expect(schema.safeParse({ path: `/api/v1/issues?q=a${character}b` }).success, character).toBe(
        true
      );
    }
    for (const path of [
      "https://dispatch.internal.example/api/v1/whoami",
      "//dispatch.internal.example/api/v1/whoami",
      "\\\\dispatch.internal.example/api/v1/whoami",
      "/healthz",
      "/api/v1x",
      "/api/v2/whoami",
      "/api/v1/../healthz",
      "/api/v1/%2e%2e/healthz",
    ]) {
      const [refusal, ...more] = refusals({ path }) ?? [];
      expect({ path, more }).toEqual({ path, more: [] });
      expect(refusal, path).toStartWith(`path ${JSON.stringify(path)} `);
    }
  });

  test("dispatch_handoff_write takes one JSON object body of any length, and a phase slug", () => {
    const schema = schemaFor("dispatch_handoff_write");
    const refusals = (args: Record<string, unknown>) =>
      schema.safeParse(args).error?.issues.map((issue) => issue.message);
    const call = { issue: "DSP-1", phase: "implement" };

    // A body of exactly the server's cap, counted in UTF-8 bytes ("é" is two of them), and one
    // a byte over it: the server owns that bound and answers 413 CAP_EXCEEDED, so both reach it.
    const filler = "é".repeat((DISPATCH_HANDOFF_BODY_MAX - '{"a":""}'.length) / 2);
    expect(schema.safeParse({ ...call, body: `{"a":"${filler}"}` }).success).toBe(true);
    expect(schema.safeParse({ ...call, body: `{"a":"${filler}x"}` }).success).toBe(true);
    for (const body of ["[1]", '"text"', "null", "{not json", "{} {}"]) {
      expect(refusals({ ...call, body }), body).toEqual([
        'body is not one JSON object: a handoff body is a JSON object such as {"head":"<the commit your phase ended at>","note":"<one paragraph for the next role>"}',
      ]);
    }
    for (const phase of ["Implement", "1plan", "", "a".repeat(33), "plan/x"]) {
      expect(refusals({ ...call, phase, body: "{}" }), phase).toEqual([
        "phase is not a handoff phase: a lowercase letter, then up to 31 lowercase letters, digits or hyphens, such as implement",
      ]);
    }
    expect(schema.safeParse({ ...call, body: "{}", session_id: "other" }).success).toBe(false);
    const { description } = specFor("dispatch_handoff_write");
    expect(description).toContain(`${DISPATCH_HANDOFF_BODY_MAX} bytes`);
    expect(description).toContain("413 CAP_EXCEEDED");
  });

  test("dispatch_handoff_read takes an issue, a phase slug and an optional positive version", () => {
    const schema = schemaFor("dispatch_handoff_read");

    expect(schema.safeParse({ issue: "DSP-1", phase: "review" }).success).toBe(true);
    expect(schema.safeParse({ issue: "DSP-1", phase: "review", version: 0 }).success).toBe(false);
    expect(schema.safeParse({ issue: "DSP-1", phase: "review", version: 1.5 }).success).toBe(false);
    expect(schema.safeParse({ issue: "DSP-1", phase: "Review" }).success).toBe(false);
    expect(schema.safeParse({ issue: "DSP-1", phase: "review", body: "{}" }).success).toBe(false);
  });

  test("dispatch_steps takes one issue and nothing else", () => {
    const schema = schemaFor("dispatch_steps");

    expect(schema.safeParse({ issue: "DSP-1" }).success).toBe(true);
    expect(schema.safeParse({ issue: "acme/infra#12" }).success).toBe(true);
    expect(schema.safeParse({ issue: "DSP-1", task: "default" }).success).toBe(false);
    expect(schema.safeParse({ issue: 1 }).success).toBe(false);
  });

  test("dispatch_project takes a key and a name and nothing else", () => {
    const schema = schemaFor("dispatch_project");

    expect(schema.safeParse({ key: "CORE", name: "Core" }).success).toBe(true);
    for (const args of [{ key: "CORE" }, { name: "Core" }, {}]) {
      expect(schema.safeParse(args).success, JSON.stringify(args)).toBe(false);
    }
    expect(schema.safeParse({ key: "CORE", name: "Core", force: true }).success).toBe(false);
    expect(schema.safeParse({ key: "CORE", name: "n".repeat(PROJECT_NAME_MAX) }).success).toBe(
      true
    );
    const over = schema.safeParse({ key: "CORE", name: "n".repeat(PROJECT_NAME_MAX + 1) });
    expect(over.error?.issues.map((issue) => issue.message)).toEqual([
      `is 1 characters over the ${PROJECT_NAME_MAX}-character limit (${PROJECT_NAME_MAX + 1}/${PROJECT_NAME_MAX})`,
    ]);
  });

  test("dispatch_issue accepts an assignee login", () => {
    const result = schemaFor("dispatch_issue").safeParse({
      project: "DSP",
      title: "Native workspace",
      assignee: "alice",
    });
    expect(result.success).toBe(true);
    if (result.success) expect(result.data).toMatchObject({ assignee: "alice" });
    expect(
      schemaFor("dispatch_issue").safeParse({ project: "DSP", title: "x", assignee: 7 }).success
    ).toBe(false);
  });

  test("dispatch_issue takes the repository the issue targets", () => {
    const result = schemaFor("dispatch_issue").safeParse({
      project: "DSP",
      title: "T",
      repo: "acme/widgets",
    });
    expect(result).toMatchObject({ data: { repo: "acme/widgets" }, success: true });
    expect(
      schemaFor("dispatch_issue").safeParse({ project: "DSP", title: "T", repo: 42 }).success
    ).toBe(false);
  });

  test("dispatch_issue preserves force", () => {
    const result = schemaFor("dispatch_issue").safeParse({
      project: "DSP",
      title: "Native workspace",
      force: true,
    });

    expect(result.success).toBe(true);
    if (!result.success) return;
    expect(result.data).toMatchObject({ force: true });
  });

  test("dispatch_issue preserves optional initial labels", () => {
    const result = schemaFor("dispatch_issue").safeParse({
      project: "DSP",
      title: "Native workspace",
      labels: ["frontend", "urgent"],
    });

    expect(result).toMatchObject({
      data: { labels: ["frontend", "urgent"] },
      success: true,
    });
  });

  test("dispatch_issue accepts only the four coarse priority buckets", () => {
    const schema = schemaFor("dispatch_issue");

    expect(
      schema.safeParse({ project: "DSP", title: "Native workspace", priority: 2 })
    ).toMatchObject({
      data: { priority: 2 },
      success: true,
    });
    for (const priority of [-1, 4, 1.5]) {
      expect(
        schema.safeParse({ project: "DSP", title: "Native workspace", priority }).success
      ).toBe(false);
    }
  });

  test("dispatch_issue_update requires a field besides issue and names the updatable ones", () => {
    const schema = schemaFor("dispatch_issue_update");

    const bare = schema.safeParse({ issue: "DSP-1" });
    expect(bare.success).toBe(false);
    if (bare.success) return;
    expect(bare.error.issues.map((issue) => issue.message)).toEqual([ISSUE_UPDATE_FIELDS_RULE]);

    for (const args of [
      { issue: "DSP-1", title: "Renamed" },
      { issue: "DSP-1", labels: [] },
      { issue: "DSP-1", labels_add: ["accessibility"] },
      { issue: "DSP-1", priority: 0 },
      { issue: "DSP-1", priority: null },
      { issue: "DSP-1", assignee: "alice@example.com" },
      { issue: "DSP-1", assignee: null },
      { issue: "DSP-1", external_links: ["https://github.com/owner/repo/pull/7"] },
      { issue: "DSP-1", route: "" },
      { issue: "DSP-1", parent: "DSP-2" },
      { issue: "DSP-1", parent: null },
      { issue: "DSP-1", parent: "" },
      { issue: "DSP-1", blocked_by: ["DSP-2"] },
      { issue: "DSP-1", blocked_by: [] },
      { issue: "DSP-1", advances: ["ship-the-daemon"] },
      { issue: "DSP-1", advances: [] },
      { issue: "DSP-1", components: { mode: "inherit" } },
      { issue: "DSP-1", components: { mode: "explicit", ids: ["web", "dispatch-server"] } },
      { issue: "DSP-1", components: { mode: "none", reason: "hiring" } },
      { issue: "DSP-1", repo: "acme/widgets" },
      { issue: "DSP-1", repo: "" },
      { issue: "DSP-1", due_date: "2026-12-03" },
      { issue: "DSP-1", due_date: null },
      { issue: "DSP-1", before: "DSP-2" },
      { issue: "DSP-1", after: "DSP-2" },
      { issue: "DSP-1", before: "DSP-2", after: "DSP-3" },
      // An empty value is still a field: the server, not the tool, refuses the neighbour.
      { issue: "DSP-1", before: "" },
    ]) {
      expect(schema.safeParse(args).success, JSON.stringify(args)).toBe(true);
    }
    // The shape is checked here; which ids exist, and that none is external, is the server's.
    for (const components of [
      { mode: "explicit", ids: [] },
      { mode: "attach" },
      { mode: "none", reason: "" },
      "web",
    ]) {
      expect(
        schema.safeParse({ issue: "DSP-1", components }).success,
        JSON.stringify(components)
      ).toBe(false);
    }
    expect(schema.safeParse({ issue: "DSP-1", repo: 42 }).success).toBe(false);
    expect(schema.safeParse({ issue: "DSP-1", before: 42 }).success).toBe(false);
  });

  // A due date is a day of the calendar or null, which clears it. The tools take a day as the
  // text it is and leave its form to Dispatch, which refuses a text that is no day `YYYY-MM-DD`
  // with 400 DUE_DATE_INPUT; a number is no text at all, so the tools refuse it before a call.
  test("dispatch_issue and dispatch_issue_update take a due date, and null clears it", () => {
    for (const [name, call] of [
      ["dispatch_issue", { project: "DSP", title: "Native workspace" }],
      ["dispatch_issue_update", { issue: "DSP-1" }],
    ] as const) {
      const schema = schemaFor(name);
      for (const due_date of ["2026-12-03", null]) {
        expect(schema.safeParse({ ...call, due_date }), `${name} ${due_date}`).toMatchObject({
          success: true,
          data: { due_date },
        });
      }
      expect(schema.safeParse({ ...call, due_date: 20261203 }).success, name).toBe(false);
    }
  });

  test("dispatch_issue_update accepts only Legion lifecycle statuses", () => {
    const schema = schemaFor("dispatch_issue_update");

    for (const status of ISSUE_STATUSES) {
      const args = status === "done" ? { status, reason: "Shipped." } : { status };
      expect(schema.safeParse({ issue: "DSP-1", ...args }).success, status).toBe(true);
    }
    expect(schema.safeParse({ issue: "DSP-1", status: "closed" }).success).toBe(false);
    expect(schema.safeParse({ issue: "DSP-1", status: "Done" }).success).toBe(false);
  });

  // A refusal that joins the document-owner rule to another rule names only the parts the call
  // broke: a call with a valid owner is never told its owner is wrong.
  test("owner-plus-rule refusals name only the broken part", () => {
    const turn =
      "turn requires reply_to_ask: turn says who holds an open ask's thread after the reply. Pass reply_to_ask with the open ask's id, or drop turn.";
    const precondition = "A precondition selects exactly one of document or blocks.";
    const source =
      "Give at most one of path and content. A call with neither makes an empty document under the name, which a person or an agent writes in afterwards with dispatch doc-edit.";
    const artifactOwner =
      "Exactly one of issue and project is required; with project, artifact names the document.";
    const notMarkdownName =
      "a document holds Markdown, which rewrites other text (a JSONL file's lines come back joined into one paragraph), and \"rows.jsonl\" is not a Markdown name. Upload the file under the same name with path (--path <file>), which stores the file as its bytes, unchanged, under a name whose extension is not .md or .markdown, whatever the path, and under a name with no extension when the path, as the command resolves it, does not end in .md or .markdown (a name whose extension is .md or .markdown makes the upload Markdown whatever its path; a name's trailing extensions of the digits 0 to 9 alone do not count, so rows.jsonl.1 reads as .jsonl and Plan v1.2 as no extension); a document takes a name whose extension is .md or .markdown, or one with no extension.";
    const edit = { artifact: "spec.md", ops: [{ op: "delete", find: "x" }] };
    const readOwner =
      "Exactly one of issue and project is required; project alone lists its documents, and with artifact names one.";
    const readMessage =
      "message stands alone: it names the conversation, so name no issue, project, artifact, or ref with it.";
    for (const [tool, args, refusal] of [
      ["dispatch_comment", { issue: "DSP-1", body: "y", turn: "agent" }, turn],
      ["dispatch_comment", { body: "y", turn: "agent" }, `${artifactOwner} ${turn}`],
      ["dispatch_comment", { body: "y" }, artifactOwner],
      ["dispatch_doc_edit", { issue: "DSP-1", ...edit, precondition: {} }, precondition],
      ["dispatch_doc_edit", { ...edit }, artifactOwner],
      ["dispatch_artifact", { issue: "DSP-1", name: "n", path: "p", content: "c" }, source],
      ["dispatch_artifact", { name: "n", content: "c" }, artifactOwner],
      ["dispatch_artifact", { name: "n", path: "p", content: "c" }, `${artifactOwner} ${source}`],
      [
        "dispatch_artifact",
        { name: "rows.jsonl", content: "c" },
        `${artifactOwner} ${notMarkdownName}`,
      ],
      ["dispatch_read", { issue: "DSP-1", message: "m" }, readMessage],
      ["dispatch_read", {}, readOwner],
    ] as const) {
      const result = schemaFor(tool).safeParse(args);
      expect(result.success, `${tool} ${JSON.stringify(args)}`).toBe(false);
      expect(
        result.error?.issues.map((issue) => issue.message),
        `${tool} ${JSON.stringify(args)}`
      ).toEqual([refusal]);
    }
  });

  // Dispatch refuses a comment whose mentions name one target twice ("mentions must not repeat a
  // target", validateCommentMentions in comment_create.go), and the field promises "none named
  // twice", so the tool refuses such a call in those words before anything is sent. The server
  // judges each target in turn, its form before whether an earlier target named it, and the tool
  // names the rule the same call breaks first there. The rule the tool states names the repeat
  // beside the count and the form.
  test("dispatch_comment refuses a repeated mention target in Dispatch's words", () => {
    const repeat = "mentions must not repeat a target";
    const form = "mention target must be role:<name> or session:<id>";
    const schema = schemaFor("dispatch_comment");
    for (const [mentions, refusal] of [
      [["role:architect", "role:architect"], repeat],
      [["session:s1", "role:architect", "session:s1"], repeat],
      [["role:architect", "role:architect", "user:alice"], repeat],
      [["role:architect", "user:alice", "role:architect"], form],
    ] as const) {
      const result = schema.safeParse({ issue: "DSP-1", body: "Over to you.", mentions });
      expect(result.success, JSON.stringify(mentions)).toBe(false);
      expect(
        result.error?.issues.map((issue) => issue.message),
        JSON.stringify(mentions)
      ).toEqual([refusal]);
    }
    expect(
      schema.safeParse({
        issue: "DSP-1",
        body: "Over to you.",
        mentions: ["role:architect", "session:architect"],
      }).success
    ).toBe(true);
    const comment: DispatchToolSpec = specFor("dispatch_comment");
    expect(comment.validation?.message).toContain(`and ${repeat}.`);
  });

  // The reason is the close's note, so the tool takes it in the same call, posts it before the
  // close, and refuses the close without it.
  // Each refusal names the part of the rule the call broke, so a reopen that also passed reason
  // is told reason is the close's, never that it named no field.
  test("dispatch_issue_update closes only with a reason, and takes a reason only to close", () => {
    const schema = schemaFor("dispatch_issue_update");

    for (const [args, refusal] of [
      [{ issue: "DSP-1", status: "done" }, ISSUE_UPDATE_DONE_RULE],
      [{ issue: "DSP-1", status: "done", reason: "" }, ISSUE_UPDATE_DONE_RULE],
      [{ issue: "DSP-1", status: "done", reason: "  \n" }, ISSUE_UPDATE_DONE_RULE],
      // Blank to Go's `strings.TrimSpace`, which Dispatch reads the reason with (goTrimSpace).
      [{ issue: "DSP-1", status: "done", reason: "\u0085" }, ISSUE_UPDATE_DONE_RULE],
      [{ issue: "DSP-1", status: "done", title: "Renamed" }, ISSUE_UPDATE_DONE_RULE],
      [
        { issue: "DSP-1", status: "in_progress", reason: "Starting." },
        reasonOnlyWithDone("status in_progress"),
      ],
      [
        { issue: "DSP-1", title: "Renamed", reason: "Renaming." },
        reasonOnlyWithDone("an update without status done"),
      ],
      [{ issue: "DSP-1", reason: "Why." }, reasonOnlyWithDone("an update without status done")],
    ] as const) {
      const result = schema.safeParse(args);
      expect(result.success, JSON.stringify(args)).toBe(false);
      expect(
        result.error?.issues.map((issue) => issue.message),
        JSON.stringify(args)
      ).toEqual([refusal]);
    }
    // U+FEFF is text to Go's `strings.TrimSpace`, so a reason of it alone closes the issue.
    expect(schema.safeParse({ issue: "DSP-1", status: "done", reason: "\uFEFF" }).success).toBe(
      true
    );
    // The Dispatch server owns the bound on a body (INFRA-370), so the schema takes a reason the
    // old client-side cap of 32,000 characters refused.
    expect(
      schema.safeParse({ issue: "DSP-1", status: "done", reason: "x".repeat(32001) }).success
    ).toBe(true);
  });

  // The route refuses a write naming both labels and labels_add (400 LABELS_INPUT): labels
  // replaces every label, and labels_add adds to the labels the issue holds. The tool refuses such
  // a call before anything is sent, in words that say which to name; each alone is a field, and
  // the tool's description names labels_add.
  test("dispatch_issue_update takes labels_add, which adds labels, and never with labels", () => {
    const schema = schemaFor("dispatch_issue_update");
    const both = schema.safeParse({ issue: "DSP-1", labels: ["board"], labels_add: ["api"] });
    expect(both.success).toBe(false);
    expect(both.error?.issues.map((issue) => issue.message)).toEqual([
      "labels_add goes without labels: labels replaces every label the issue holds and labels_add adds to them, so name the labels to add in labels_add alone, or the whole set in labels alone.",
    ]);
    expect(schema.safeParse({ issue: "DSP-1", labels_add: ["api"], priority: 2 }).success).toBe(
      true
    );
    expect(schema.safeParse({ issue: "DSP-1", labels_add: ["x".repeat(41)] }).success).toBe(false);
    const update: DispatchToolSpec = specFor("dispatch_issue_update");
    expect(update.validation?.message).toContain("; labels_add goes without labels.");
    expect(namesMissing(update.description, ["labels_add"])).toEqual([]);
  });

  // The status change route takes the status, the options and the actor, and drops each other
  // member of its body with no error. So every argument of the tool but issue, status, reason and
  // the three options is a field of the PATCH that no option goes with, and an option beside
  // labels_add is refused as an option beside any other such field is.
  test("dispatch_issue_update refuses an option beside each field the status change does not take", () => {
    const update = specFor("dispatch_issue_update").arguments(schemaApi) as Record<string, unknown>;
    const taken: readonly string[] = ["issue", "status", "reason", ...ISSUE_STATUS_OPTIONS];
    expect(new Set<string>(ISSUE_UPDATE_PATCH_FIELDS)).toEqual(
      new Set(Object.keys(update).filter((field) => !taken.includes(field)))
    );
    const beside = schemaFor("dispatch_issue_update").safeParse({
      issue: "DSP-1",
      status: "in_progress",
      include_parent: true,
      labels_add: ["api"],
    });
    expect(beside.success).toBe(false);
    expect(beside.error?.issues.map((issue) => issue.message)).toEqual([
      "With include_parent, give status alone, and reason when the status is done. This call also names labels_add. Send those fields in a call of their own.",
    ]);
  });

  // The server owns the bound on an ask's question too, and names it in its refusal.
  test("dispatch_ask takes a question longer than the old client-side cap", () => {
    expect(
      schemaFor("dispatch_ask").safeParse({ issue: "DSP-1", question: "x".repeat(2001) }).success
    ).toBe(true);
  });

  // Agents may set an issue's priority (dispatch://LEGION/artifact/issue-status-conventions-md);
  // the board's order moves by neighbour, through before and after, never through a rank field.
  // The refusal of { issue, rank } below is the guard for that: under `strict: true` the tool
  // takes two flat arguments and no nested rank object.
  test("dispatch_issue_update takes the four priority buckets and null, and refuses a rank field", () => {
    const schema = schemaFor("dispatch_issue_update");

    for (const priority of [0, 1, 2, 3, null]) {
      expect(schema.safeParse({ issue: "DSP-1", priority }).success, String(priority)).toBe(true);
    }
    // The shared schema is what these assert, not a live host call: hosts register non-strict
    // with lenientArgValidation, so OMP's coercion pass turns "1" into 1 before the executor's
    // strict parse sees it. A non-numeric string ("P1", "") is refused either way.
    for (const priority of [-1, 4, 1.5, "P1", "1", ""]) {
      expect(schema.safeParse({ issue: "DSP-1", priority }).success, String(priority)).toBe(false);
    }
    expect(schema.safeParse({ issue: "DSP-1", rank: "a0" }).success).toBe(false);
  });

  // The two instruments below defend one host-specific chain order, and neither covers it
  // alone: real Zod's JSON schema catches a description attached before `.nullable()`, and
  // only the call-order pin catches one attached between `.nullable()` and `.optional()`,
  // which real Zod renders identically to the shipped order while the OMP facade drops it.
  test("the MCP input schema carries priority's description on the property, not a branch", () => {
    const json = z.toJSONSchema(schemaFor("dispatch_issue_update"), { io: "input" }) as {
      properties: Record<string, { description?: string }>;
    };

    const description = json.properties.priority?.description;
    expect(typeof description).toBe("string");
    expect(namesMissing(description ?? "", ["P0", "P3", "null"])).toEqual([]);
  });

  // A priority of 0 needs the p0 scope, which only a person at a browser, a token its maker gave
  // it to and a Dispatch sign-in its person ticked it for hold, so the description a host shows
  // beside each issue tool's priority, and the command prints on its --priority row, names the
  // scope before Dispatch refuses the write.
  test("dispatch_issue and dispatch_issue_update say a priority of 0 needs p0", () => {
    for (const name of ["dispatch_issue", "dispatch_issue_update"] as const) {
      const json = z.toJSONSchema(schemaFor(name), { io: "input" }) as {
        properties: Record<string, { description?: string }>;
      };

      expect(json.properties.priority?.description, name).toMatch(/\bp0\b/);
    }
  });

  // A move under another parent, a clear of an issue's own priority and a new child with no
  // priority each make work P0 where the issue they reach then takes P0 from an issue above, and
  // Dispatch refuses them without p0 (J2 of dispatch://INFRA-5793). So the description of each
  // argument that makes such a write, which a host shows and `dispatch <command> --help` prints,
  // holds a sentence that names the write and says it needs p0. A sentence is the text cut at each
  // full stop, and its words are the ones the route index test reads in the routes' own text
  // (`TestTheRouteIndexSaysWhenAMoveAClearOrANewChildNeedsP0`), so each row reads the words and
  // not a copy of one sentence.
  const moves = /\bmov(?:e|es|ing)\b/i;
  const clears = /\bclear(?:s|ing|ed)?\b/i;
  const namesParent = /\bparent\b/i;
  const readsP0 = /\bP0\b|\b[Pp]riority (?:of )?0\b/;
  const needsP0 = /\bneeds? (?:the )?p0\b/i;
  const namesArchitect = /\barchitect\b/i;
  const newChild = [namesParent, readsP0, needsP0, namesArchitect] as const;
  test.each([
    ["dispatch_issue_update", "parent", "a move under it needs p0", [moves, needsP0]],
    ["dispatch_issue_update", "priority", "a clear needs p0", [clears, needsP0]],
    [
      "dispatch_issue",
      "parent",
      "a new child of a P0 issue needs p0, but from its architect",
      newChild,
    ],
    [
      "dispatch_issue",
      "priority",
      "a new child of a P0 issue needs p0, but from its architect",
      newChild,
    ],
  ] as const)("%s's %s says that %s", (name, field, _says, words) => {
    const sentences = argumentDescription(name, field).split(/[.!?](?:\s+|$)/);

    expect(
      sentences.filter((sentence) => words.every((word) => word.test(sentence))),
      `${name} --${field}: a sentence matching each of ${words.map(String).join(", ")}, among ` +
        JSON.stringify(sentences)
    ).not.toEqual([]);
  });

  test("every nullable field describes last, the one order the OMP facade keeps", () => {
    const { api, fields } = recordingSchemaApi();
    for (const spec of dispatchToolSpecs) dispatchToolSchema(spec, api);

    const nullable = fields.filter(([, node]) => node.calls.includes("nullable"));
    expect(nullable.map(([name]) => name)).toContain("priority");
    for (const [name, node] of nullable) {
      expect(node.calls.at(-1), name).toBe("describe");
    }
  });

  test("both ask tools take up to eight options that each need only a label, and refuse a ninth", () => {
    const options = (count: number) =>
      Array.from({ length: count }, (_, index) => ({ label: `Option ${index}` }));
    for (const [name, call] of [
      ["dispatch_ask", { issue: "DSP-1", question: "Which option?" }],
      ["dispatch_edit_ask", { ask: "ask-1" }],
    ] as const) {
      const schema = schemaFor(name);
      expect(schema.safeParse({ ...call, options: options(8) }).success, name).toBe(true);
      expect(schema.safeParse({ ...call, options: options(9) }).success, name).toBe(false);
    }
  });

  test("requires ask multiple to be boolean", () => {
    expect(
      schemaFor("dispatch_ask").safeParse({
        issue: "DSP-1",
        question: "Which option?",
        multiple: "yes",
      }).success
    ).toBe(false);
  });

  test("dispatch_ask exposes no kind: every ask it opens is a question", () => {
    const schema = schemaFor("dispatch_ask");

    for (const kind of ["action", "approval"]) {
      const parsed = schema.safeParse({ issue: "DSP-1", kind, question: "Confirm the deploy." });
      expect(parsed.success).toBe(true);
      expect(parsed.data).not.toHaveProperty("kind");
    }
  });

  test("requires an ask edit to include a patch field", () => {
    const schema = schemaFor("dispatch_edit_ask");

    expect(schema.safeParse({ ask: "ask-1" }).success).toBe(false);
    expect(
      schema.safeParse({
        ask: "ask-1",
        question:
          "The revised plan changes the release, but it has not been reviewed. How should we proceed?",
      }).success
    ).toBe(true);
  });

  test("accepts a comment turn only alongside reply_to_ask", () => {
    const schema = schemaFor("dispatch_comment");
    const reply = { issue: "DSP-1", body: "Dispatched two auditors, back with results." };

    expect(schema.safeParse({ ...reply, reply_to_ask: "ask-1", turn: "agent" })).toMatchObject({
      data: { turn: "agent" },
      success: true,
    });
    expect(schema.safeParse({ ...reply, reply_to_ask: "ask-1", turn: "human" }).success).toBe(true);
    expect(schema.safeParse({ ...reply, turn: "agent" }).success).toBe(false);
    expect(schema.safeParse({ ...reply, reply_to: "comment-1", turn: "agent" }).success).toBe(
      false
    );
    expect(schema.safeParse({ ...reply, reply_to_ask: "ask-1", turn: "nobody" }).success).toBe(
      false
    );
  });

  test("rejects a document edit with an unknown operation", () => {
    expect(
      schemaFor("dispatch_doc_edit").safeParse({
        issue: "DSP-1",
        artifact: "spec",
        ops: [{ op: "bogus" }],
      }).success
    ).toBe(false);
  });

  // A mistyped `with` (`replace:`) stripped by Zod's default strip mode would validate with `with`
  // simply absent - which the server reads as the one `with` that deletes the match: the edit would
  // apply, 200, and the quoted prose would be gone with nothing to tell the model. Every key of an
  // op but `op` is optional, so an unknown key is the only signal there is.
  test("rejects a document edit op carrying an unknown key rather than stripping it", () => {
    const schema = schemaFor("dispatch_doc_edit");
    const target = { issue: "DSP-1", artifact: "spec" };

    expect(
      schema.safeParse({
        ...target,
        ops: [{ op: "replace", find: "old wording", replace: "new wording" }],
      }).success
    ).toBe(false);
    expect(
      schema.safeParse({
        ...target,
        ops: [{ op: "replace", find: "old wording", with: "new wording" }],
      })
    ).toMatchObject({ success: true, data: { ops: [{ with: "new wording" }] } });
  });

  test("accepts a document retype operation with typed attributes", () => {
    expect(
      schemaFor("dispatch_doc_edit").safeParse({
        issue: "DSP-1",
        artifact: "spec",
        ops: [
          {
            op: "retype",
            block: "b-123",
            type: "ask",
            attributes: { multiple: false, urgency: "high" },
          },
        ],
      }).success
    ).toBe(true);
  });

  test("accepts block-addressed delete and move operations", () => {
    expect(
      schemaFor("dispatch_doc_edit").safeParse({
        issue: "DSP-1",
        artifact: "spec",
        ops: [
          { op: "delete", block: "b-123" },
          { op: "move", block: "b-123", after: "block:b-456" },
          { op: "move", block: "b-123", before: "heading:Design" },
        ],
      }).success
    ).toBe(true);
  });

  test("accepts zero-based block-addressed table row and column deletes", () => {
    const schema = schemaFor("dispatch_doc_edit");
    const target = { issue: "DSP-1", artifact: "spec" };
    expect(
      schema.safeParse({
        ...target,
        ops: [
          { op: "delete_row", block: "table-123", index: 0 },
          { op: "delete_column", block: "table-123", index: 1 },
        ],
      }).success
    ).toBe(true);
    expect(
      schema.safeParse({
        ...target,
        ops: [{ op: "delete_column", block: "table-123", index: -1 }],
      }).success
    ).toBe(false);
  });

  test("accepts exactly one document edit precondition scope", () => {
    const schema = schemaFor("dispatch_doc_edit");
    const input = {
      issue: "DSP-1",
      artifact: "spec",
      ops: [{ op: "replace", find: "draft", with: "final" }],
    };
    expect(
      schema.safeParse({
        ...input,
        precondition: { document: "sha256:document-token" },
      })
    ).toMatchObject({
      success: true,
      data: { precondition: { document: "sha256:document-token" } },
    });
    expect(
      schema.safeParse({
        ...input,
        precondition: { blocks: [{ id: "block-1", token: "sha256:block-token" }] },
      })
    ).toMatchObject({
      success: true,
      data: { precondition: { blocks: [{ id: "block-1", token: "sha256:block-token" }] } },
    });
    expect(schema.safeParse({ ...input, precondition: {} }).success).toBe(false);
    expect(
      schema.safeParse({
        ...input,
        precondition: {
          document: "sha256:document-token",
          blocks: [{ id: "block-1", token: "sha256:block-token" }],
        },
      }).success
    ).toBe(false);
  });

  test("rejects empty document edit precondition tokens", () => {
    const schema = schemaFor("dispatch_doc_edit");
    const input = {
      issue: "DSP-1",
      artifact: "spec",
      ops: [{ op: "replace", find: "draft", with: "final" }],
    };
    expect(schema.safeParse({ ...input, precondition: { document: "" } }).success).toBe(false);
    expect(
      schema.safeParse({ ...input, precondition: { blocks: [{ id: "", token: "" }] } }).success
    ).toBe(false);
  });

  test("takes at most one artifact upload source", () => {
    const schema = schemaFor("dispatch_artifact");
    const shared = { issue: "DSP-1", name: "spec.md" };

    expect(schema.safeParse({ ...shared, path: "spec.md" }).success).toBe(true);
    expect(schema.safeParse({ ...shared, content: "# Spec\n" }).success).toBe(true);
    expect(schema.safeParse(shared).success).toBe(true);
    expect(schema.safeParse({ issue: "DSP-1", name: "Launch notes" }).success).toBe(true);
    expect(schema.safeParse({ ...shared, path: "spec.md", content: "# Spec\n" }).success).toBe(
      false
    );
    expect(schema.safeParse({ issue: "DSP-1", name: "rows.jsonl" }).success).toBe(false);
    expect(
      schema.safeParse({ issue: "DSP-1", name: "rows.jsonl", path: "rows.jsonl" }).success
    ).toBe(true);
  });

  // INFRA-1522 R15: the refusal of inline text the store would change names --path only where
  // --path keeps the bytes, which is every name that is not Markdown. Dispatch parses and renders
  // a Markdown name whichever flag sends it, so --path is no way out of one.
  test("says which artifact names --path keeps the bytes of", () => {
    for (const name of [
      "rows.jsonl",
      "notes.TXT",
      "plan v1.2",
      "Design notes",
      "notes v2. draft",
    ]) {
      expect(pathKeepsBytesOf(name)).toBe(true);
    }
    for (const name of ["spec.md", "Plan.MD", "notes.markdown", "plan v1.2.md", " notes.md "]) {
      expect(pathKeepsBytesOf(name)).toBe(false);
    }
  });

  // INFRA-4071 R15: the name decides the type an upload goes up as. A trailing extension of the
  // digits 0 to 9 alone is a version or a date, not a type, so the extension before it decides,
  // and a name with none left takes the path's type.
  test("reads an upload's type from its name, past trailing extensions of the digits 0 to 9 alone", () => {
    const rows: Array<[string, "markdown" | "name" | "path"]> = [
      ["Plan v1.2", "path"],
      ["Notes 2026.11", "path"],
      ["rows.jsonl.1", "name"],
      ["cases.txt", "name"],
      ["v1.2.md", "markdown"],
      ["x.MARKDOWN", "markdown"],
      ["Design notes", "path"],
    ];
    expect(rows.map(([name]) => [name, uploadTypeFrom(name)])).toEqual(rows);
  });

  // INFRA-4071 R15, review 6011588028: the name is read once, from its end, and its last part is
  // an extension only when an extension can hold it. `notes.md/` has none, so its path decides,
  // for the type the command sends and for AskGate alike; a tail longer than 32 is no type. The
  // name is trimmed as Dispatch trims it, with Go's strings.TrimSpace (goTrimSpace): U+0085 is
  // cut, so `cases.txt` then U+0085 is a .txt name, and U+FEFF is kept, so it is part of the last
  // part, which an extension cannot hold.
  test("reads the extension that decides an upload's type, once, from the name's end", () => {
    const rows: Array<[string, string | undefined]> = [
      ["notes.md/", undefined],
      ["Notes.MD/", undefined],
      ["a/b.markdown/", undefined],
      ["notes.md//", undefined],
      ["notes.txt.1", "txt"],
      ["data.json.1", "json"],
      ["x.md.1", "md"],
      ["Plan v1.2", undefined],
      ["x.MARKDOWN", "MARKDOWN"],
      ["x.tar.gz", "gz"],
      ["rows.jsonl_", "jsonl_"],
      ["отчёт.данные", "данные"],
      ["Dr. Smith's notes", undefined],
      ["notes v2. draft", undefined],
      ["x.", undefined],
      ["x.t\u0000xt", undefined],
      [`x.${"a".repeat(32)}`, "a".repeat(32)],
      [`x.${"a".repeat(33)}`, undefined],
      ["cases.txt\u0085", "txt"],
      ["notes.md\uFEFF", undefined],
    ];
    expect(rows.map(([name]) => [name, uploadExtensionOf(name)])).toEqual(rows);
  });

  // A name is the writer's own argument, and AskGate's gate reads it on the session's own thread
  // (uploadIsDocument), so reading it takes time in step with its length. At 30d7caaa the
  // trailing-digit pattern was not anchored at its start (CodeQL js/polynomial-redos), and a name
  // of 256,000 ".0" parts took 11 s, against 2 ms at e5e5e945. A long tail of digit parts is
  // still cut whole.
  test("reads a name of many digit parts in time in step with its length", () => {
    const started = performance.now();
    expect(uploadTypeFrom(`${".0".repeat(256_000)}x`)).toBe("name");
    expect(uploadTypeFrom(`rows.jsonl${".1".repeat(256_000)}`)).toBe("name");
    expect(uploadTypeFrom(`Plan v1${".2".repeat(256_000)}`)).toBe("path");
    expect(uploadTypeFrom(`notes.md${".3".repeat(256_000)}`)).toBe("markdown");
    expect(performance.now() - started).toBeLessThan(1_000);
  }, 60_000);

  // --help prints the tool's description, so the description carries the stored-text rule as the
  // code composes it; which names --path keeps the bytes of is the case above.
  test("dispatch_artifact's description, which --help prints, gives the stored-text rule", () => {
    const artifact = dispatchToolSpecs.find((spec) => spec.name === "dispatch_artifact");
    expect(artifact?.description).toContain(ARTIFACT_STORED_TEXT_RULE);
  });

  test("accepts exactly one issue or project owner", () => {
    const cases = [
      [
        "dispatch_ask",
        {
          project: "CORE",
          artifact: "runbook-md",
          question: "The runbook is ready for readers. How should we publish it?",
        },
      ],
      ["dispatch_comment", { project: "CORE", artifact: "runbook-md", body: "Looks good." }],
      [
        "dispatch_suggest",
        {
          project: "CORE",
          artifact: "runbook-md",
          quote: "draft",
          replace_with: "final",
        },
      ],
      [
        "dispatch_doc_edit",
        {
          project: "CORE",
          artifact: "runbook-md",
          ops: [{ op: "replace", find: "draft", with: "final" }],
        },
      ],
      ["dispatch_doc_read", { project: "CORE", artifact: "runbook-md" }],
      ["dispatch_artifact", { project: "CORE", name: "runbook.md", content: "# Runbook" }],
      ["dispatch_read", { project: "CORE", artifact: "runbook-md" }],
    ] as const;

    for (const [name, args] of cases) {
      const schema = schemaFor(name);
      expect(schema.safeParse(args).success, `${name} project owner`).toBe(true);
      expect(schema.safeParse({ ...args, issue: "CORE-1" }).success, `${name} both owners`).toBe(
        false
      );
    }
  });

  test("requires artifact with project on document tools but not dispatch_artifact or dispatch_read", () => {
    const cases = [
      [
        "dispatch_ask",
        { project: "CORE", question: "The runbook is ready. How should we publish it?" },
      ],
      ["dispatch_comment", { project: "CORE", body: "Looks good." }],
      ["dispatch_suggest", { project: "CORE", quote: "draft", replace_with: "final" }],
      [
        "dispatch_doc_edit",
        { project: "CORE", ops: [{ op: "replace", find: "draft", with: "final" }] },
      ],
      ["dispatch_doc_read", { project: "CORE" }],
    ] as const;

    for (const [name, args] of cases) {
      expect(schemaFor(name).safeParse(args).success, name).toBe(false);
    }
    expect(
      schemaFor("dispatch_artifact").safeParse({
        project: "CORE",
        name: "runbook.md",
        content: "# Runbook",
      }).success
    ).toBe(true);
    expect(schemaFor("dispatch_read").safeParse({ project: "CORE" }).success).toBe(true);
  });

  test("accepts a project-document ref in place of issue/project on every ref-aware tool", () => {
    expect(
      schemaFor("dispatch_doc_read").safeParse({
        ref: "dispatch://CORE/artifact/runbook-md",
      }).success
    ).toBe(true);
    expect(
      schemaFor("dispatch_read").safeParse({
        ref: "dispatch://CORE/artifact/runbook-md",
      }).success
    ).toBe(true);
    expect(
      schemaFor("dispatch_ask").safeParse({
        ref: "dispatch://CORE/artifact/runbook-md",
        question: "The runbook is ready for readers. How should we publish it?",
      }).success
    ).toBe(true);
    expect(
      schemaFor("dispatch_comment").safeParse({
        ref: "dispatch://CORE/artifact/runbook-md",
        body: "Looks good.",
      }).success
    ).toBe(true);
    expect(
      schemaFor("dispatch_suggest").safeParse({
        ref: "dispatch://CORE/artifact/runbook-md",
        quote: "draft",
        replace_with: "final",
      }).success
    ).toBe(true);
    expect(
      schemaFor("dispatch_doc_edit").safeParse({
        ref: "dispatch://CORE/artifact/runbook-md",
        ops: [{ op: "replace", find: "draft", with: "final" }],
      }).success
    ).toBe(true);
  });

  test("rejects dispatch_suggest without a document, and dispatch_doc_edit only on a project", () => {
    expect(
      schemaFor("dispatch_suggest").safeParse({
        issue: "CORE-1",
        quote: "draft",
        replace_with: "final",
      }).success
    ).toBe(false);
    // An issue's primary document is what doc-edit edits when no artifact names another.
    expect(
      schemaFor("dispatch_doc_edit").safeParse({
        issue: "CORE-1",
        ops: [{ op: "replace", find: "draft", with: "final" }],
      }).success
    ).toBe(true);
    expect(
      schemaFor("dispatch_doc_edit").safeParse({
        project: "CORE",
        ops: [{ op: "replace", find: "draft", with: "final" }],
      }).success
    ).toBe(false);
  });

  test("does not advertise a primary artifact option", () => {
    const artifact = dispatchToolSpecs.find((spec) => spec.name === "dispatch_artifact");
    if (!artifact) throw new Error("missing dispatch_artifact");
    const argumentsSchema = artifact.arguments(schemaApi) as Record<string, unknown>;
    expect(argumentsSchema).not.toHaveProperty("primary");
  });

  test("every project-document tool takes an optional artifact string", () => {
    for (const name of [
      "dispatch_ask",
      "dispatch_comment",
      "dispatch_suggest",
      "dispatch_doc_edit",
      "dispatch_doc_read",
      "dispatch_request_approval",
      "dispatch_read",
    ] as const) {
      const spec = dispatchToolSpecs.find((candidate) => candidate.name === name);
      if (!spec) throw new Error(`missing ${name}`);
      const argumentsSchema = spec.arguments(schemaApi) as unknown as {
        artifact: z.ZodOptional<z.ZodString>;
      };
      expect(argumentsSchema.artifact.unwrap(), name).toBeInstanceOf(z.ZodString);
    }
  });

  test("rejects an ask resolution without a reason", () => {
    expect(
      schemaFor("dispatch_resolve_ask").safeParse({
        ask: "ask-1",
        kind: "resolved",
        reason: "",
      }).success
    ).toBe(false);
  });

  test("refuses a withdrawal, which only the close of the issue writes", () => {
    expect(
      schemaFor("dispatch_resolve_ask").safeParse({
        ask: "ask-1",
        kind: "withdrawn",
        reason: "The issue is done.",
      }).success
    ).toBe(false);
  });

  test("dispatch_resolve_comment takes only the comment reference", () => {
    const schema = schemaFor("dispatch_resolve_comment");

    expect(schema.safeParse({ comment: "5a660655-04ad-4ce0-8a9b-93dd03c412b7" }).success).toBe(
      true
    );
    expect(schema.safeParse({}).success).toBe(false);
    expect(schema.safeParse({ comment: "comment-1", reason: "done" }).success).toBe(false);
  });
  test("dispatch_request_approval refuses a call with no summary, or an empty one", () => {
    const schema = schemaFor("dispatch_request_approval");
    expect(schema.safeParse({ issue: "DSP-1" }).success).toBe(false);
    expect(schema.safeParse({ issue: "DSP-1", summary: "" }).success).toBe(false);
    expect(
      schema.safeParse({ issue: "DSP-1", summary: "Proposes a live sync in place of the export." })
        .success
    ).toBe(true);
  });

  test("dispatch_spec_form reads one owner's documents, or walks a root named alone", () => {
    const schema = schemaFor("dispatch_spec_form");
    const refusals = (args: Record<string, unknown>) =>
      schema.safeParse(args).error?.issues.map((issue) => issue.message);
    const rootRule =
      "root walks every issue under that root: name no issue, project, artifact, version, ref or terms with it.";

    for (const args of [
      { issue: "DSP-1" },
      { issue: "DSP-1", artifact: "spec.md", version: 2 },
      { project: "CORE", artifact: "runbook.md" },
      { ref: "dispatch://DSP-1/spec@v2" },
      { root: "DSP-1" },
      { issue: "DSP-1", terms: true },
      { issue: "DSP-1", artifact: "spec.md", version: 2, terms: true },
    ]) {
      expect(schema.safeParse(args).success, JSON.stringify(args)).toBe(true);
    }
    expect(refusals({ project: "CORE" })).toEqual([
      "Exactly one of issue and project is required; with project, artifact names the document.",
    ]);
    for (const extra of [
      { issue: "DSP-2" },
      { project: "CORE" },
      { artifact: "spec.md" },
      { version: 2 },
      { ref: "dispatch://DSP-2/spec" },
      { terms: true },
    ]) {
      expect(refusals({ root: "DSP-1", ...extra }), JSON.stringify(extra)).toEqual([rootRule]);
    }
    expect(schema.safeParse({ issue: "DSP-1", version: 0 }).success).toBe(false);
    expect(schema.safeParse({ issue: "DSP-1", terms: "yes" }).success).toBe(false);
  });

  test("dispatch_spec_form's description says what it reads, that it writes nothing, and what root and terms list", () => {
    expect(specFor("dispatch_spec_form").description).toBe(
      "Read the form of a document's texts of The Spec, as an approval request would judge them. It lists each statement, check, component purpose and term that breaks the form, with its rule. It writes nothing. It says whether the document is under a root of The Spec, and how many texts it read. With root, it lists each issue under that root and the form of each document that the root covers. With terms, it lists the terms of the document's root in place of the findings, each with its definition and the document that defines it."
    );
  });

  test("dispatch_review takes an issue, a version from 1 and a verdict, and nothing else", () => {
    const schema = schemaFor("dispatch_review");

    expect(schema.safeParse({ issue: "DSP-1", version: 1, verdict: "approved" }).success).toBe(
      true
    );
    expect(
      schema.safeParse({
        issue: "DSP-1",
        artifact: "verification-md",
        version: 3,
        verdict: "approved",
        reason: "Reads well.",
      }).success
    ).toBe(true);
    for (const args of [
      { version: 2, verdict: "approved" },
      { issue: "DSP-1", verdict: "approved" },
      { issue: "DSP-1", version: 0, verdict: "approved" },
      { issue: "DSP-1", version: 1.5, verdict: "approved" },
      { issue: "DSP-1", version: 2 },
      { issue: "DSP-1", version: 2, verdict: "rejected" },
      { issue: "DSP-1", version: 2, verdict: "approved", state: "approved" },
    ]) {
      expect(schema.safeParse(args).success, JSON.stringify(args)).toBe(false);
    }
  });

  test("dispatch_answer takes an ask, labels, text or both, and the edited_at the caller read, and nothing else", () => {
    const schema = schemaFor("dispatch_answer");
    const ask = "01234567-0000-4000-8000-000000000001";
    const edited_at = "null";

    for (const args of [
      { ask, options: ["Hold"], edited_at },
      { ask, options: ["Hold", "Ship"], edited_at },
      { ask, text: "Hold it until Monday.", edited_at },
      { ask, options: ["Hold"], text: "Until Monday.", edited_at: "2026-12-01T10:00:00.123456Z" },
      { ask: `dispatch://DSP-1/ask/${ask}`, text: "\uFEFF", edited_at },
      { ask, text: "x".repeat(DISPATCH_EVENT_BODY_MAX), edited_at },
    ]) {
      expect(schema.safeParse(args).success, JSON.stringify(args)).toBe(true);
    }
    for (const args of [
      { options: ["Hold"], edited_at },
      { ask, options: ["Hold"] },
      { ask, options: ["Hold"], edited_at: "" },
      { ask, options: ["Hold"], edited_at: null },
      { ask, options: [""], edited_at },
      { ask, options: Array.from({ length: 9 }, (_, at) => `Option ${at}`), edited_at },
      { ask, text: "x".repeat(DISPATCH_EVENT_BODY_MAX + 1), edited_at },
      { ask, options: ["Hold"], edited_at, expected_edited_at: null },
    ]) {
      expect(schema.safeParse(args).success, JSON.stringify(args)).toBe(false);
    }
  });

  // ask_transitions.go reads a blank text with Go's strings.TrimSpace, which reads U+0085 as
  // space, where JavaScript's trim does not (go-blank.ts).
  test("dispatch_answer refuses an answer with no option and no words, and names the rule", () => {
    const schema = schemaFor("dispatch_answer");
    const ask = "01234567-0000-4000-8000-000000000001";
    const edited_at = "null";

    for (const args of [
      { ask, edited_at },
      { ask, options: [], edited_at },
      { ask, text: "", edited_at },
      { ask, text: "   ", edited_at },
      { ask, options: [], text: "\u0085", edited_at },
    ]) {
      const result = schema.safeParse(args);
      expect(result.success, JSON.stringify(args)).toBe(false);
      expect(result.error?.issues.map((issue) => issue.message)).toEqual([
        "An answer gives at least one option or a text: options, the labels of the options it chooses, or text, its own words.",
      ]);
    }
  });

  test("dispatch_answer's description, which --help prints, names the scope, each refusal Dispatch answers it with, and the document page for an approval", () => {
    const { description } = specFor("dispatch_answer");

    for (const words of [
      "person scope",
      "403 OAUTH_SCOPE_REQUIRED",
      "400 INVALID_ANSWER",
      "409 ASK_EDITED",
      "409 ASK_CLOSED",
      "409 ASK_RESOLVED",
      "409 ISSUE_CLOSED",
      "before any write",
      "the document's page in Dispatch",
      "AskGate",
    ]) {
      expect(description, words).toContain(words);
    }
    // An approval names no command: dispatch review is not a write AskGate reviews.
    expect(description).not.toContain("dispatch review");
  });

  // reviews.go trims the reason with Go's strings.TrimSpace, which reads U+0085 as space and
  // U+FEFF as content, where JavaScript's trim reads each the other way (go-blank.ts).
  test("dispatch_review requests changes only with a reason, and names the rule without one", () => {
    const schema = schemaFor("dispatch_review");
    const changes = { issue: "DSP-1", version: 2, verdict: "changes_requested" };

    for (const reason of ["Name the rollback path.", "\uFEFF"]) {
      expect(schema.safeParse({ ...changes, reason }).success, JSON.stringify(reason)).toBe(true);
    }
    for (const args of [
      changes,
      { ...changes, reason: "" },
      { ...changes, reason: "   " },
      { ...changes, reason: "\u0085" },
    ]) {
      const result = schema.safeParse(args);
      expect(result.success, JSON.stringify(args)).toBe(false);
      expect(result.error?.issues.map((issue) => issue.message)).toEqual([
        "verdict changes_requested requires reason, a non-empty note saying what must change before the document can be approved.",
      ]);
    }
  });

  test("dispatch_review's description, which --help prints, names the codes Dispatch and the broker refuse it with, the sign-in that sends it through the proxy, and /healthz", () => {
    const { description } = specFor("dispatch_review");

    for (const words of [
      "403 OAUTH_SCOPE_REQUIRED",
      "403 SIGN_IN_REQUIRED",
      "agent-secrets login",
      "400 invalid_request",
      "409 REVIEW_VERSION_MOVED",
      "/healthz",
    ]) {
      expect(description).toContain(words);
    }
  });

  // What a description's rules are about, by name: the fields, flags, values, commands, file names,
  // statuses and printed labels an agent types or reads. Each is held as a whole token, so the
  // sentences around them may be reworded and a rule that stops naming one fails here. A name that
  // stands twice or more in its description is held by no row, since a check of it still passes
  // when the rule stops naming it: `replace`, `insert` and the `with` field in dispatch_doc_edit's,
  // `dispatch doc-edit` in dispatch_artifact's, the check attributes `serves`, `when` and `needs`
  // in dispatch_read's, `dispatch projects` in dispatch_project's and `repo` in
  // dispatch_architecture_sync's. dispatch_read's Coverage rule names the `check` and `plan_task`
  // blocks too, so its block-read rule's are held in the possessive form only that rule writes.
  const descriptionNames: readonly (readonly [string, readonly string[]])[] = [
    ["dispatch_comment", ["reply_to_ask", "dispatch edit-ask"]],
    ["dispatch_doc_edit", ["{#id}", `${MAX_BLOCK_ID_BYTES} bytes`]],
    ["dispatch_artifact", ["spec.md"]],
    ["dispatch_ask", ["urgency", "high"]],
    ["dispatch_resolve_ask", ["answered"]],
    [
      "dispatch_message",
      ["--issue", "expects_reply", "optional", "required", "false", "reply_with"],
    ],
    [
      "dispatch_read",
      [
        "`Block:`",
        "`Type:`",
        "`Document:`",
        "`check`'s",
        "surface",
        "run",
        "negative_control",
        "ci_check",
        "`plan_task`'s",
        "`Changed in version:`",
        "`Text:`",
        "unchanged",
        "changed",
        "removed",
        "`No block <id> in <document>.`",
      ],
    ],
    ["dispatch_project", ["dispatch issue"]],
    ["dispatch_priorities", ["backlog", "icebox"]],
    ["dispatch_review", ["approve"]],
  ];
  test.each(descriptionNames)(
    "%s's description, which --help prints, names each name its rules are about",
    (name, names) => {
      expect(namesMissing(specFor(name).description, names)).toEqual([]);
    }
  );

  // Every kind the tool takes but `resolved`, which stands twice in the description: by the rule
  // above, a check of it would still pass if the clause that lists the kinds stopped naming it.
  test("dispatch_resolve_ask's description names each kind the tool takes that stands once in it", () => {
    const argumentsSchema = specFor("dispatch_resolve_ask").arguments(schemaApi) as unknown as {
      kind: z.ZodEnum;
    };
    const all = argumentsSchema.kind.options.map(String);
    expect(all).toContain("resolved");
    const kinds = all.filter((kind) => kind !== "resolved");
    expect(kinds.length).toBeGreaterThan(0);
    expect(namesMissing(specFor("dispatch_resolve_ask").description, kinds)).toEqual([]);
  });

  // A reference flag's help names the forms of reference it takes, each a pattern of the
  // reference grammar rather than a sentence about it. dispatch_read's /ask/<id> and
  // /comment/<id> stand inside its issue forms too, so the project document's pair is held as the
  // slice of the clause that lists them.
  const referenceForms: readonly (readonly [string, string, readonly string[]])[] = [
    ["dispatch_ask", "ref", ["dispatch://"]],
    [
      "dispatch_read",
      "ref",
      [
        "dispatch://PROJECT/artifact/<slug>[@vN]",
        "/ask/<id> and /comment/<id>",
        "dispatch://KEY/spec#b-<block id>[@vN]",
        "dispatch://KEY/artifact/<slug>#b-<block id>[@vN]",
        "dispatch://PROJECT/artifact/<slug>#b-<block id>[@vN]",
      ],
    ],
  ];
  test.each(referenceForms)(
    "%s's %s flag help names each form of reference it takes",
    (name, field, forms) => {
      const description = argumentDescription(name, field);
      expect(namesMissing(description, forms)).toEqual([]);
    }
  );

  test("points dispatch_issue's spec and dispatch_doc_edit at the skill that writes specs", () => {
    const issue = dispatchToolSpecs.find((spec) => spec.name === "dispatch_issue");
    const documentEdit = dispatchToolSpecs.find((spec) => spec.name === "dispatch_doc_edit");
    if (!issue || !documentEdit) throw new Error("missing spec-writing tools");
    const issueArguments = issue.arguments(schemaApi) as unknown as {
      spec: z.ZodOptional<z.ZodString>;
    };
    const repoRoot = resolve(import.meta.dir, "../../..");

    for (const [tool, description] of [
      ["dispatch_issue spec", issueArguments.spec.unwrap().description ?? ""],
      ["dispatch_doc_edit", documentEdit.description],
    ] as const) {
      const skills = [...description.matchAll(/skill:\/\/([a-z0-9-]+)/gu)].map(([, name]) => name);
      expect(skills, tool).toEqual(["dispatch-writing-specs"]);
    }
    expect(existsSync(resolve(repoRoot, "skills/dispatch-writing-specs/SKILL.md"))).toBe(true);
  });

  // Each tool that writes a body states the server's bounds and the ask block it
  // refuses, so `dispatch comment --help` and its four siblings print them before a
  // writer puts one in a body. The names are asserted whole: an empty or shortened table would
  // make the rows below assert nothing.
  test("the five tools that write a body are the ones this table names", () => {
    expect(BODY_WRITING_TOOLS.map(([name]) => name)).toEqual([
      "dispatch_issue_update",
      "dispatch_comment",
      "dispatch_suggest",
      "dispatch_message",
      "dispatch_send_to_agent",
    ]);
  });

  test.each(BODY_WRITING_TOOLS)(
    "%s's %s gives the server's two body bounds and names the ask block it refuses",
    (name, field) => {
      const flag = argumentDescription(name, field);
      expect(flag, `${name} --${field}`).toContain(`${DISPATCH_BLOCK_UNITS} characters`);
      expect(flag, `${name} --${field}`).toContain(`${DISPATCH_ITEM_BLOCKS} blocks`);
      expect(flag, `${name} --${field}`).toContain(":::ask");
      expect(flag, `${name} --${field}`).toContain("`dispatch ask`");
    }
  );

  test.each(["dispatch_follow", "dispatch_unfollow"] as const)(
    "%s takes one ask or one comment, nothing else",
    (name) => {
      const schema = schemaFor(name);
      expect(schema.safeParse({ ask: "ask-1" }).success).toBe(true);
      expect(schema.safeParse({ comment: "comment-1" }).success).toBe(true);
      expect(schema.safeParse({ ask: "ask-1", action: "follow" }).success).toBe(false);
      expect(schema.safeParse({ ask: "ask-1", issue: "DSP-1" }).success).toBe(false);
      for (const call of [{ ask: "ask-1", comment: "comment-1" }, {}]) {
        const parsed = schema.safeParse(call);
        expect(parsed.success, JSON.stringify(call)).toBe(false);
        expect(parsed.error?.issues.map((issue) => issue.message)).toEqual([
          "Name exactly one of ask and comment: ask for an ask, comment for a comment thread.",
        ]);
      }
    }
  );

  test("dispatch_follow says what a thread's follower hears, and dispatch_unfollow what still reaches a session that left", () => {
    const follow = specFor("dispatch_follow").description;
    expect(follow).toContain(
      "its later replies, and their edits and deletes, reach that session; the thread's resolution and reopening reach the author of its first comment, and a person's also reach the issue's claim holder and the session the issue is routed to"
    );
    expect(follow).not.toContain("reach only");
    expect(follow).toContain("409 ASK_THREAD");
    const unfollow = specFor("dispatch_unfollow").description;
    expect(unfollow).toContain(
      "Leaving a comment thread stops its later replies, their edits and deletes, and its resolution and reopening from reaching this session, including what reached it as a writer of the thread's document or of the issue's spec."
    );
    expect(unfollow).toContain(
      "A reply that mentions this session still reaches it, and this session's next comment in the thread rejoins it."
    );
    expect(unfollow).toContain(
      "The session that holds the issue's claim keeps getting every reply, and the thread's resolution and reopening, until it releases the claim (dispatch claim --release), and a session the issue is routed to keeps getting them while the route names it."
    );
    expect(unfollow).toContain(
      "Unfollowing an ask stops what reached this session as the ask's follower; the issue's claim holder and the session the issue is routed to still get a person's answer and replies on it, and so does a writer of the issue's spec on an issue nobody routes or claims."
    );
    expect(unfollow).toContain("409 ASK_THREAD");
    expect(specFor("dispatch_answers").description).toContain(
      "dispatch unfollow --comment <id> leaves a comment thread: its later replies stop reaching this session, except a reply that mentions it, every reply until this session releases the issue's claim if it holds it (dispatch claim --release), and every reply while the issue's route names it."
    );
  });

  test("no tool result subscribes the session to an issue; following an ask is the write's side effect", () => {
    expect(dispatchToolSpecs.every((spec) => !("subscribes" in spec))).toBe(true);
  });
});

/** The Go the server's catalogue (GET /api/v1/going/catalogue) and every Go host read the tools
 *  from, as `bun run gen:go` writes it. */
const generatedTools = readFileSync(
  resolve(import.meta.dir, "../../envoy/internal/contracts/dispatch_tools_generated.go"),
  "utf8"
);

function generatedTool(name: string): string {
  const start = generatedTools.search(new RegExp(`^\\t\\tName: +${JSON.stringify(name)},$`, "m"));
  if (start < 0) throw new Error(`the generated Go holds no ${name}`);
  const rest = generatedTools.slice(start + 1);
  const next = rest.search(/^\t\tName: +"/m);
  return next < 0 ? rest : rest.slice(0, next);
}

function goBounds(text: string): string[] {
  return [...text.matchAll(/\b(Min|Max): new\(float64\(([^()]+)\)\)/g)].map(
    ([, side, value]) => `${side}:${value}`
  );
}

function goFieldBounds(tool: string, field: string): { own: string[]; item: string[] } {
  const line = generatedTool(tool)
    .split("\n")
    .find((text) => text.trimStart().startsWith(`{Name: ${JSON.stringify(field)},`));
  if (line === undefined) throw new Error(`${tool} has no field ${field} in the generated Go`);
  const [own = "", item = ""] = line.split(" Item: &ToolField");
  return { own: goBounds(own), item: goBounds(item) };
}

interface Bounded extends SchemaNode<Bounded> {
  readonly bounds: readonly string[];
}

/**
 * Every bound one spec's arguments state, as `Min:N` or `Max:N`, in the order gen-go writes a
 * field's: its own, then its list item's, then those of its own fields. A text's length, a list's
 * count of items and a number's value each count.
 */
function statedBounds(name: string): string[] {
  const node = (bounds: readonly string[]): Bounded => ({
    bounds,
    optional: () => node(bounds),
    nullable: () => node(bounds),
    describe: () => node(bounds),
  });
  const own = (opts: { min?: number; max?: number } = {}) => [
    ...(opts.min === undefined ? [] : [`Min:${opts.min}`]),
    ...(opts.max === undefined ? [] : [`Max:${opts.max}`]),
  ];
  const held = (shape: Record<string, Bounded>) =>
    Object.values(shape).flatMap((field) => field.bounds);
  const api: SchemaApi<Bounded> = {
    string: (opts) => node(own(opts)),
    number: (opts) => node(own(opts)),
    boolean: () => node([]),
    enum: () => node([]),
    literal: () => node([]),
    array: (item, opts) => node([...own(opts), ...item.bounds]),
    unknown: () => node([]),
    object: (shape) => node(held(shape)),
    refineObject: (shape) => node(held(shape)),
  };
  return held(specFor(name).arguments(api) as Record<string, Bounded>);
}

// The catalogue serves each tool's arguments with the bounds its spec states (ToolField's Min and
// Max), and a client holds a call to them before it is sent, so a bound the Go loses or moves, or
// one looser than the route's, promises an argument the route refuses.
describe("the bounds and refusals each tool states beside its arguments", () => {
  test("the generated Go carries every bound each tool's arguments state, on the field that states it", () => {
    expect(dispatchToolSpecs.flatMap((spec) => statedBounds(spec.name)).length).toBeGreaterThan(0);
    for (const spec of dispatchToolSpecs) {
      expect(goBounds(generatedTool(spec.name)), spec.name).toEqual(statedBounds(spec.name));
    }
  });

  // Each row is the bounds a route holds a field to, one of each kind among them: a text's length,
  // a list's count of items and a number's value. An upper bound is a constant gen-go writes into
  // Go for the handler that enforces it: one of dispatch-api-constants.ts, or SEARCH_QUERY_MAX of
  // dispatch-tools-constants.ts. A lower bound is the route's refusal of an empty value (1) or of a
  // one-character search (2). The field's generated Go states the same bounds, no looser and no
  // tighter.
  test.each([
    ["dispatch_issue", "title", [`Max:${ISSUE_TITLE_MAX}`], []],
    ["dispatch_issue_update", "title", ["Min:1", `Max:${ISSUE_TITLE_MAX}`], []],
    ["dispatch_issue", "advances", [`Max:${MAX_ISSUE_ADVANCES}`], ["Min:1"]],
    ["dispatch_issue_update", "advances", [`Max:${MAX_ISSUE_ADVANCES}`], ["Min:1"]],
    ["dispatch_issue", "blocked_by", [`Max:${MAX_ISSUE_BLOCKERS}`], ["Min:1"]],
    ["dispatch_issue_update", "blocked_by", [`Max:${MAX_ISSUE_BLOCKERS}`], ["Min:1"]],
    ["dispatch_issue", "labels", [`Max:${MAX_ISSUE_LABELS}`], ["Min:1", `Max:${ISSUE_LABEL_MAX}`]],
    [
      "dispatch_issue_update",
      "labels",
      [`Max:${MAX_ISSUE_LABELS}`],
      ["Min:1", `Max:${ISSUE_LABEL_MAX}`],
    ],
    [
      "dispatch_issue_update",
      "labels_add",
      [`Max:${MAX_ISSUE_LABELS}`],
      ["Min:1", `Max:${ISSUE_LABEL_MAX}`],
    ],
    ["dispatch_issue", "ids", ["Min:1", `Max:${MAX_ISSUE_COMPONENTS}`], ["Min:1"]],
    ["dispatch_issue_update", "ids", ["Min:1", `Max:${MAX_ISSUE_COMPONENTS}`], ["Min:1"]],
    ["dispatch_issues", "limit", ["Min:1", `Max:${MAX_ISSUE_PAGE_LIMIT}`], []],
    ["dispatch_project", "name", [`Max:${PROJECT_NAME_MAX}`], []],
    ["dispatch_search", "query", ["Min:2", `Max:${SEARCH_QUERY_MAX}`], []],
  ] as const)("%s's %s states the bounds its route holds it to", (tool, field, own, item) => {
    expect(goFieldBounds(tool, field)).toEqual({ own: [...own], item: [...item] });
  });

  // parseIssueComponents (issue_components.go) refuses, 400 COMPONENTS_INPUT, mode explicit with
  // no ids or an empty list, and mode none with no reason or one Go's strings.TrimSpace empties:
  // TestIssueComponentsInputValidation holds the route to each, U+0085 among them, and takes a
  // reason of U+FEFF. The tool refuses the same calls before anything is sent, in the rule its
  // field states, and takes what the route takes; JavaScript's trim would read U+0085 and U+FEFF
  // the other way. The field's description holds the refusal's text, both copies of one constant,
  // so the test reads the rule from the refusal and holds the description to it, not to a copy.
  test.each(["dispatch_issue", "dispatch_issue_update"] as const)(
    "%s refuses the components parseIssueComponents refuses, in the rule its field states",
    (name) => {
      const schema = schemaFor(name);
      const refusals = new Set<string>();
      for (const components of [
        { mode: "explicit" },
        { mode: "none" },
        { mode: "none", reason: " \n" },
        { mode: "none", reason: "\u0085" },
      ]) {
        const result = schema.safeParse({ ...validCalls[name], components });
        expect(result.success, JSON.stringify(components)).toBe(false);
        const messages = result.error?.issues.map((issue) => issue.message) ?? [];
        expect(messages, JSON.stringify(components)).toHaveLength(1);
        for (const message of messages) refusals.add(message);
      }
      expect(refusals.size).toBe(1);
      const [rule = ""] = refusals;
      expect(rule.trim()).not.toBe("");
      const empty = { mode: "explicit", ids: [] };
      expect(schema.safeParse({ ...validCalls[name], components: empty }).success).toBe(false);
      for (const components of [
        { mode: "inherit" },
        { mode: "explicit", ids: ["web"] },
        { mode: "none", reason: "hiring" },
        { mode: "none", reason: "\uFEFF" },
      ]) {
        const result = schema.safeParse({ ...validCalls[name], components });
        expect(result.success, JSON.stringify(components)).toBe(true);
      }
      const description = argumentDescription(name, "components");
      expect(description).toContain(rule);
    }
  );

  test("dispatch_issue's external names the code its route refuses an import into another project with", () => {
    const description = argumentDescription("dispatch_issue", "external");
    expect(namesMissing(description, ["400 EXTERNAL_PROJECT_MISMATCH"])).toEqual([]);
  });
});
