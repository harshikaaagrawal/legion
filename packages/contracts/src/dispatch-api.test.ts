import { describe, expect, test } from "bun:test";
import type { BlockTypeSchema } from "./block-schema.generated";
import {
  type Actor,
  ActorActSchema,
  ActorSchema,
  type Agent,
  type Anchor,
  type AnchorInput,
  type AnswerAskInput,
  ArtifactApprovalSchema,
  type ArtifactBlock,
  ArtifactReviewEventPayloadSchema,
  type ArtifactText,
  type Ask,
  type AskAnsweredEventPayload,
  AskEditedEventPayloadSchema,
  AskEventPayloadSchema,
  type AskRead,
  type AskThread,
  answerNotKept,
  BlockInvalidEventPayloadSchema,
  type ChangedReference,
  type Comment,
  CommentEventPayloadSchema,
  type CreateAgentMessageInput,
  type CreateCommentInput,
  type CreateMessageInput,
  type CreateProjectInput,
  DELIVERY_CAPABILITIES,
  type DeliveryCapability,
  DISPATCH_SERVER_STARTED_SUBJECT,
  type DispatchEvent,
  DispatchEventSchema,
  DispatchServerStartedPayloadSchema,
  DispatchTargetedCommentPayloadSchema,
  DispatchTargetedMessagePayloadSchema,
  type EditCommentInput,
  everyBuildReadsSearch,
  type Handoff,
  HandoffRecordedPayloadSchema,
  type HandoffSummary,
  IDEMPOTENCY_ANSWER_NOT_KEPT,
  IDEMPOTENCY_KEY_COMMITTED,
  IDEMPOTENCY_KEY_IN_FLIGHT,
  IDEMPOTENCY_KEY_MAX,
  IDEMPOTENCY_KEY_PATTERN,
  IDEMPOTENCY_KEY_REUSED,
  type IdempotencyLandedCode,
  IssueDeployedEventPayloadSchema,
  IssueEventPayloadSchema,
  IssuePullRequestClosedEventPayloadSchema,
  IssueSchema,
  type ItemBlocks,
  inboxThreadRow,
  type Message,
  MessageDeliveryEventPayloadSchema,
  type MessageDeliveryMode,
  MessageEventPayloadSchema,
  type MessageReplyInput,
  type MyAnswersResponse,
  type MyRepliesResponse,
  NO_ROUTE_RETRY_DELAYS_MS,
  ProjectAccessChangedEventPayloadSchema,
  parseAsOfAbsent,
  type ReferenceChangesPayload,
  type ReplyBlock,
  ReplyBlockSchema,
  retriesUnderKey,
  retryNoRoute,
  SEARCH_MEMBERS_EVERY_BUILD_READS,
  type Sleep,
  serviceSubjectLabel,
  signInScopes,
  sleep,
  type TmuxPlace,
  type UserStateUpdatedEventPayload,
  type UserThreadStateUpdatedEventPayload,
  WrittenArtifactReviewEventPayloadSchema,
  WrittenIssueEventPayloadSchema,
} from "./dispatch-api";

test("review event validation preserves approved byte hashes and their provenance", () => {
  for (const source of ["insert", "backfill"] as const) {
    expect(
      ArtifactReviewEventPayloadSchema.parse({
        artifact_id: "doc-1",
        version: 3,
        content_sha256: "a".repeat(64),
        content_sha256_source: source,
      })
    ).toMatchObject({ content_sha256: "a".repeat(64), content_sha256_source: source });
  }
  expect(ArtifactReviewEventPayloadSchema.parse({ artifact_id: "doc-1", version: 2 })).toEqual({
    artifact_id: "doc-1",
    version: 2,
  });
});

// A review's carries_version is the version of the person's approval that Dispatch carried to it,
// however many carries stand between, null on every other review; the payload of a Dispatch
// released before it holds no such key.
test("a review's carries_version is a version or null, and a payload of an earlier Dispatch may lack it", () => {
  const payload = {
    artifact_id: "doc-1",
    name: "spec.md",
    version: 3,
    actor: { kind: "user", id: "alice" },
    reason: null,
    ask_id: null,
    kind: "person",
  } as const;
  for (const carries of [2, null]) {
    expect(
      WrittenArtifactReviewEventPayloadSchema.parse({ ...payload, carries_version: carries })
        .carries_version
    ).toBe(carries);
    expect(
      ArtifactReviewEventPayloadSchema.parse({ ...payload, carries_version: carries })
        .carries_version
    ).toBe(carries);
    expect(
      ArtifactApprovalSchema.parse({
        state: "approved",
        latest_version: 3,
        version: 3,
        carries_version: carries,
      }).carries_version
    ).toBe(carries);
  }
  expect(ArtifactReviewEventPayloadSchema.parse(payload)).not.toHaveProperty("carries_version");
  expect(WrittenArtifactReviewEventPayloadSchema.parse(payload)).not.toHaveProperty(
    "carries_version"
  );
  for (const carries of [1.5, "2"]) {
    expect(
      WrittenArtifactReviewEventPayloadSchema.safeParse({ ...payload, carries_version: carries })
        .success
    ).toBe(false);
    expect(
      ArtifactApprovalSchema.safeParse({
        state: "approved",
        latest_version: 3,
        carries_version: carries,
      }).success
    ).toBe(false);
  }
});

test("a project.access_changed payload names the project and the change, and no access list", () => {
  // The event is read by every reader of the project's events, so it carries no email, group name
  // or channel id, nor the time the channels changed.
  const change = { project: "CORE", change: "slack_channels" } as const;
  expect(ProjectAccessChangedEventPayloadSchema.parse(change)).toEqual(change);
  for (const extra of [
    { owner: "alice@example.com" },
    { slack_channels: ["C012345678"] },
    { slack_channels_changed_at: "2026-11-18T18:12:30Z" },
  ]) {
    expect(ProjectAccessChangedEventPayloadSchema.safeParse({ ...change, ...extra }).success).toBe(
      false
    );
  }
});

test("delivery modes are exactly the closed capability list", () => {
  expect([...DELIVERY_CAPABILITIES]).toEqual(["aside", "btw", "steer"]);
  for (const mode of DELIVERY_CAPABILITIES) {
    expect(MessageDeliveryEventPayloadSchema.parse({ delivery: mode }).delivery).toBe(mode);
  }
  expect(MessageDeliveryEventPayloadSchema.safeParse({ delivery: "shout" }).success).toBe(false);
  const asCapability: DeliveryCapability = "steer" satisfies MessageDeliveryMode;
  const asMode: MessageDeliveryMode = asCapability satisfies DeliveryCapability;
  expect(asMode).toBe("steer");
});

// A page mints a v4 UUID per press; a script may mint its own key in the same alphabet. The
// pattern is the whole header value, so a key with another character or one too long is refused
// before Dispatch looks it up.
test("an idempotency key is letters, digits, '.', '_', ':' and '-', at most 128 of them", () => {
  for (const key of ["0b9c1e7a-55f4-4d2e-9a6b-3c2f1d0e8a71", "cli:run-7.a_b", "k".repeat(128)]) {
    expect(IDEMPOTENCY_KEY_PATTERN.test(key)).toBe(true);
  }
  for (const key of ["", "k".repeat(IDEMPOTENCY_KEY_MAX + 1), "with space", "slash/key", "é"]) {
    expect(IDEMPOTENCY_KEY_PATTERN.test(key)).toBe(false);
  }
});

// The page and the `dispatch` command retry by this one rule, so a gateway's 408 is asked again
// under the key by both (the server stores no 408) and a 422 or a KEY_COMMITTED by neither.
describe("retriesUnderKey", () => {
  test("asks again after every answer Dispatch does not store, and after a key still in flight", () => {
    for (const status of [500, 502, 503, 504, 599, 408, 429]) {
      expect(retriesUnderKey(status, undefined)).toBe(true);
    }
    expect(retriesUnderKey(409, IDEMPOTENCY_KEY_IN_FLIGHT)).toBe(true);
  });

  test("takes every other answer as Dispatch's verdict", () => {
    for (const status of [200, 201, 204, 400, 401, 403, 404, 410, 413]) {
      expect(retriesUnderKey(status, undefined)).toBe(false);
    }
    expect(retriesUnderKey(409, IDEMPOTENCY_KEY_COMMITTED)).toBe(false);
    expect(retriesUnderKey(409, undefined)).toBe(false);
    expect(retriesUnderKey(422, IDEMPOTENCY_KEY_REUSED)).toBe(false);
  });
});

describe("answerNotKept", () => {
  const notKept = { code: IDEMPOTENCY_ANSWER_NOT_KEPT, error: "answer too large to keep" };

  test("is a replayed 2xx whose body names ANSWER_NOT_KEPT, with or without its reason", () => {
    expect(answerNotKept(201, true, notKept)).toBe(true);
    expect(answerNotKept(200, true, { code: IDEMPOTENCY_ANSWER_NOT_KEPT })).toBe(true);
  });

  test("is never an answer that was not replayed, a non-2xx, or another body", () => {
    // An answer run afresh is the resource itself, whatever its fields say.
    expect(answerNotKept(201, false, notKept)).toBe(false);
    expect(answerNotKept(409, true, notKept)).toBe(false);
    expect(answerNotKept(201, true, { code: "SOMETHING_ELSE" })).toBe(false);
    for (const body of [undefined, null, "ANSWER_NOT_KEPT", [IDEMPOTENCY_ANSWER_NOT_KEPT]]) {
      expect(answerNotKept(201, true, body)).toBe(false);
    }
  });

  test("names the two landed codes in one type", () => {
    const landed: readonly IdempotencyLandedCode[] = [
      IDEMPOTENCY_KEY_COMMITTED,
      IDEMPOTENCY_ANSWER_NOT_KEPT,
    ];
    expect(landed).toEqual(["KEY_COMMITTED", "ANSWER_NOT_KEPT"]);
  });
});

// A client names each member a past-time answer omits from this header, so a space or a stray
// comma must not become a pointer of its own, and a header the answer did not send names none.
describe("parseAsOfAbsent", () => {
  test("names no pointer for a missing header, an empty one or one of spaces and commas", () => {
    for (const header of [null, undefined, "", "   ", " , ,"]) {
      expect(parseAsOfAbsent(header)).toEqual([]);
    }
  });

  test("names each pointer trimmed, in the order of the header", () => {
    expect(parseAsOfAbsent("/route_status")).toEqual(["/route_status"]);
    expect(
      parseAsOfAbsent(" /route_status , /open_asks/*/referenced_by_count,/*/snoozed_until ")
    ).toEqual(["/route_status", "/open_asks/*/referenced_by_count", "/*/snoozed_until"]);
    expect(parseAsOfAbsent("/route_status,")).toEqual(["/route_status"]);
  });
});

test("models Agent activity and open-ask aggregates", () => {
  const agent = {
    capabilities: ["btw"],
    dir: "/workspaces/planner",
    host: "example-host-a",
    last_activity: "2026-09-13T13:00:00Z",
    last_seen: 1_726_231_200_000,
    machine_id: "host-a",
    open_asks: 2,
    roles: ["planner"],
    session_id: "planner-session",
    state: "live",
    title: "Planner",
  } satisfies Agent;

  expect(agent.open_asks).toBe(2);
  expect(agent.last_activity).toBe("2026-09-13T13:00:00Z");
});

// The ten-member place object, written once on this side of the wire. The same literal is the
// one GET /api/v1/agents must answer key for key in
// packages/envoy/internal/dispatch/api/agents_test.go (tmuxPlaceWire, asserted there as an exact
// key set), so the two sides can only agree on these names: a member renamed here alone fails
// this file's typecheck, and one renamed in Go alone fails that test. Keep the two identical.
test("carries a session's whole tmux place", () => {
  const agent = {
    capabilities: ["btw"],
    dir: "/workspaces/planner",
    host: "example-host-a",
    last_activity: null,
    last_seen: 1_726_231_200_000,
    machine_id: "host-a",
    open_asks: 0,
    roles: ["planner"],
    session_id: "planner-session",
    // The server always writes a session's state (model.Agent), so the document requires it.
    state: "live",
    title: "Planner",
    tmux_place: {
      socket: "/tmp/tmux-1000/default",
      server_pid: "4242",
      session_name: "legion",
      window_id: "@7",
      window_index: 3,
      window_name: "infra-883",
      pane_id: "%12",
      pane_index: 1,
      layout: "a1b2,180x44,0,0,7",
      zoomed: true,
    },
  } satisfies Agent;

  expect(agent.tmux_place.pane_id).toBe("%12");
  // A finely split window's layout is dropped by the client; the other nine still name the pane.
  const dropped: TmuxPlace = { ...agent.tmux_place, layout: undefined };
  expect(dropped.layout).toBeUndefined();
  // A session outside tmux carries no place at all, which is not an empty one.
  const outside = { ...agent, tmux_place: undefined } satisfies Agent;
  expect(outside.tmux_place).toBeUndefined();
});
test("accepts the typed artifact version event payload", () => {
  const event = {
    actor: { id: "session-1", kind: "session" },
    created_at: "2026-09-09T00:00:00Z",
    id: 42,
    issue_key: "DSP-1",
    notify: true,
    payload: {
      artifact_id: "artifact-1",
      name: "spec.md",
      version: { number: 2, summary: null },
    },
    seq: 7,
    type: "artifact.version",
  };

  expect(DispatchEventSchema.safeParse(event)).toMatchObject({ success: true });
});

test("preserves labels on an issue update event payload", () => {
  expect(IssueEventPayloadSchema.parse({ labels: ["frontend", "urgent"] })).toEqual({
    labels: ["frontend", "urgent"],
  });
});

test("preserves a coarse priority on an issue update event payload", () => {
  expect(IssueEventPayloadSchema.parse({ priority: 0 })).toEqual({ priority: 0 });
  expect(IssueEventPayloadSchema.parse({ priority: null })).toEqual({ priority: null });
});

test("reads the proven mark of an actor and of its act's session, only as true", () => {
  const session = {
    kind: "session",
    id: "ses_1",
    owner: "alice@example.com",
    proven: true,
  } satisfies Actor;
  expect<Actor>(ActorSchema.parse(session)).toEqual(session);
  const person = {
    kind: "user",
    id: "alice@example.com",
    act: { session: "ses_1", session_proven: true, scopes: ["person"] },
    proven: true,
  } satisfies Actor;
  expect<Actor>(ActorSchema.parse(person)).toEqual(person);
  // A claimed actor, and every actor written before the mark, carries none.
  expect(ActorSchema.parse({ kind: "session", id: "ses_2" })).toEqual({
    kind: "session",
    id: "ses_2",
  });
  expect(ActorActSchema.parse({ session: "ses_2", token_id: "tok_1" })).toEqual({
    session: "ses_2",
    token_id: "tok_1",
  });
  // The server writes the mark only where it holds, so false is no reading of it, and the
  // server-owned writer carries none.
  expect(ActorSchema.safeParse({ kind: "session", id: "ses_2", proven: false }).success).toBe(
    false
  );
  expect(ActorActSchema.safeParse({ session: "ses_2", session_proven: false }).success).toBe(false);
  expect(
    ActorSchema.safeParse({ kind: "system", id: "architecture-importer", proven: true }).success
  ).toBe(false);
});

test("keeps what an issue write changed, its ancestors and its thread logins, and accepts an event without them", () => {
  const payload = {
    status: "done",
    changed: ["status"],
    ancestors: ["CORE-2", "CORE-1"],
    thread_logins: ["alice@example.com"],
  };
  expect(IssueEventPayloadSchema.parse(payload)).toEqual(payload);
  expect(IssueEventPayloadSchema.parse({ title: "Older event" })).toEqual({ title: "Older event" });
});

// An issue carries its due date, a day or null, on every read and every issue.* event of a
// Dispatch that has the field, and a Dispatch older than due dates sends no member. IssueSchema
// and WrittenIssueEventPayloadSchema refuse a member they do not declare, so each must take all
// three. The bus's reading names the fields Dispatch's clients read from a frame and drops every
// other, the due date among them, as it drops the repository: a frame with the member reads as
// the same frame without it.
test("an issue and an issue event parse with a due date, with null, and without the member", () => {
  const issue = {
    key: "ACME-2",
    project: "ACME",
    number: 2,
    title: "Wire the importer",
    status: "todo",
    priority: 1,
    rank: "0|hzzzzz:",
    labels: [],
    parent: null,
    blocked_by: [],
    assignee: null,
    claim: null,
    components: { mode: "inherit", ids: [], unknown: [], reason: null, inherited_from: null },
    external_links: [],
    route: null,
    repo: null,
    resolved_repo: null,
    created_by: null,
    created_at: "2026-11-30T00:00:00Z",
    updated_at: "2026-11-30T00:00:00Z",
    closed_at: null,
    primary_artifact_id: "artifact-2",
    last_seq: 3,
  };
  for (const [reading, fields, changed] of [
    ["a due date", { due_date: "2026-12-03" }, ["due_date"]],
    ["a cleared due date", { due_date: null }, ["due_date"]],
    ["no member, as a Dispatch older than due dates sends it", {}, ["title"]],
  ] as const) {
    const body = { ...issue, ...fields };
    expect<unknown>(IssueSchema.safeParse(body), `IssueSchema, ${reading}`).toEqual({
      success: true,
      data: body,
    });
    const payload = { ...body, changed };
    expect<unknown>(
      WrittenIssueEventPayloadSchema.safeParse(payload),
      `WrittenIssueEventPayloadSchema, ${reading}`
    ).toEqual({ success: true, data: payload });
    const read = { title: issue.title, status: issue.status, priority: issue.priority, changed };
    expect<unknown>(
      IssueEventPayloadSchema.parse({ ...read, ...fields }),
      `IssueEventPayloadSchema, ${reading}`
    ).toEqual(read);
  }
});

// The issue event of a marked status write (POST /api/v2/issues/{key}/status-writes) carries the
// UUID its caller sent, `write_id`, and every other issue event, and every event of a Dispatch
// older than the route, carries no member. WrittenIssueEventPayloadSchema refuses a member it
// does not declare, so it must take both, and a write_id that is no UUID it refuses. The bus's
// reading drops the member, as it drops the due date: a frame with it reads as the same frame
// without it.
test("an issue event parses with a write id and without the member", () => {
  const issue = {
    key: "ACME-3",
    project: "ACME",
    number: 3,
    title: "Start the next change",
    status: "todo",
    priority: 1,
    rank: "0|hzzzzz:",
    labels: ["legion"],
    parent: null,
    blocked_by: [],
    assignee: null,
    claim: null,
    components: { mode: "inherit", ids: [], unknown: [], reason: null, inherited_from: null },
    external_links: [],
    route: null,
    repo: null,
    resolved_repo: null,
    created_by: null,
    created_at: "2026-12-01T00:00:00Z",
    updated_at: "2026-12-07T00:00:00Z",
    closed_at: null,
    primary_artifact_id: "artifact-3",
    last_seq: 9,
    changed: ["status"],
  };
  for (const [reading, fields] of [
    ["a marked status write's event", { write_id: "0b9c1e7a-55f4-4d2e-9a6b-3c2f1d0e8a71" }],
    ["no member, as every other write's event and an older Dispatch's send it", {}],
  ] as const) {
    const payload = { ...issue, ...fields };
    expect<unknown>(
      WrittenIssueEventPayloadSchema.safeParse(payload),
      `WrittenIssueEventPayloadSchema, ${reading}`
    ).toEqual({ success: true, data: payload });
    const read = {
      title: issue.title,
      status: issue.status,
      priority: issue.priority,
      changed: issue.changed,
    };
    expect<unknown>(
      IssueEventPayloadSchema.parse({ ...read, ...fields }),
      `IssueEventPayloadSchema, ${reading}`
    ).toEqual(read);
  }
  expect(
    WrittenIssueEventPayloadSchema.safeParse({ ...issue, write_id: "write-1" }).success,
    "WrittenIssueEventPayloadSchema, a write_id that is no UUID"
  ).toBe(false);
});

test("keeps the thread logins on comment, message and ask event payloads", () => {
  const thread_logins = ["alice@example.com", "bob@example.com"];
  expect(CommentEventPayloadSchema.parse({ id: "comment-1", thread_logins })).toMatchObject({
    thread_logins,
  });
  expect(MessageEventPayloadSchema.parse({ id: "message-1", thread_logins })).toMatchObject({
    thread_logins,
  });
  expect(AskEventPayloadSchema.parse({ opened_event_id: 3, thread_logins })).toMatchObject({
    thread_logins,
  });
  expect(MessageEventPayloadSchema.parse({ id: "message-2" }).thread_logins).toBeUndefined();
});

test("models the deployed event exactly as the delivery timeline writes it", () => {
  const payload = {
    completed_at: "2024-01-01T02:10:00Z",
    number: 501,
    repo: "acme/widgets",
    run_id: 900,
  };
  expect(IssueDeployedEventPayloadSchema.parse(payload)).toEqual(payload);
  const event: DispatchEvent = {
    actor: { id: "delivery-timeline", kind: "system" },
    created_at: "2024-01-01T03:00:00Z",
    id: 91,
    issue_key: "DEPL-1",
    notify: false,
    payload,
    seq: 4,
    type: "issue.deployed",
  };
  expect(event.type).toBe("issue.deployed");
  // Strict: a field the Go writer does not emit, a missing one, or a time that is not RFC 3339
  // is refused rather than passed through.
  expect(IssueDeployedEventPayloadSchema.safeParse({ ...payload, extra: true }).success).toBe(
    false
  );
  expect(IssueDeployedEventPayloadSchema.safeParse({ ...payload, run_id: undefined }).success).toBe(
    false
  );
  expect(
    IssueDeployedEventPayloadSchema.safeParse({ ...payload, completed_at: "yesterday" }).success
  ).toBe(false);
  expect(IssueDeployedEventPayloadSchema.safeParse({ ...payload, number: 0 }).success).toBe(false);
});

test("models the pull request close, its reason and its GitHub comment", () => {
  const payload = {
    repo: "acme/widgets",
    number: 42,
    url: "https://github.com/acme/widgets/pull/42",
    rule: "done",
    status: "done",
    since: "2026-09-10T12:00:00Z",
    comment_id: 123,
    comment_url: "https://github.com/acme/widgets/pull/42#issuecomment-123",
  } as const;
  const event: DispatchEvent = {
    actor: { id: "pull-request-close", kind: "system" },
    created_at: "2026-09-11T00:00:00Z",
    id: 91,
    issue_key: "CORE-1",
    notify: false,
    payload,
    seq: 4,
    type: "issue.pull_request_closed",
  };
  expect(IssuePullRequestClosedEventPayloadSchema.parse(event.payload)).toEqual(payload);
  for (const rule of ["backlog", "idle"] as const) {
    expect(IssuePullRequestClosedEventPayloadSchema.parse({ ...payload, rule }).rule).toBe(rule);
  }
  for (const invalid of [
    { rule: "stale" },
    { since: "yesterday" },
    { number: 4.2 },
    { comment_id: 12.3 },
    { comment_url: undefined },
    { extra: true },
  ]) {
    expect(
      IssuePullRequestClosedEventPayloadSchema.safeParse({ ...payload, ...invalid }).success
    ).toBe(false);
  }
});

test("models a handoff record and its event, which never carries the body", () => {
  const summary = {
    author: { id: "implementer-session", kind: "session" },
    created_at: "2026-10-26T12:00:00Z",
    id: "6f1d2c3b-4a5e-4f60-8b7c-9d0e1f2a3b4c",
    issue_key: "DSP-1",
    phase: "implement",
    version: 2,
  } satisfies HandoffSummary;
  const handoff = { ...summary, body: '{\n  "schemaVersion": 1\n}' } satisfies Handoff;
  expect(handoff.body).toBe('{\n  "schemaVersion": 1\n}');

  const payload = { handoff_id: summary.id, phase: "implement", version: 2 };
  expect(HandoffRecordedPayloadSchema.parse(payload)).toEqual(payload);
  const event: DispatchEvent = {
    actor: summary.author,
    created_at: summary.created_at,
    id: 92,
    issue_key: "DSP-1",
    notify: false,
    payload,
    seq: 5,
    type: "handoff.recorded",
  };
  expect(event.type).toBe("handoff.recorded");
  // Strict: a body (or any field the Go writer does not emit) is refused, as is a version below 1.
  expect(HandoffRecordedPayloadSchema.safeParse({ ...payload, body: "{}" }).success).toBe(false);
  expect(HandoffRecordedPayloadSchema.safeParse({ ...payload, version: 0 }).success).toBe(false);
  expect(
    HandoffRecordedPayloadSchema.safeParse({ ...payload, handoff_id: undefined }).success
  ).toBe(false);
});

test("models Dispatch's announcement of its fleet's build and the subject it is published on", () => {
  expect(DISPATCH_SERVER_STARTED_SUBJECT).toBe("notifications.dispatch.server.started");
  const payload = {
    commit: "0123456789abcdef0123456789abcdef01234567",
    started_at: "2026-10-19T12:00:00Z",
  };
  expect(DispatchServerStartedPayloadSchema.parse(payload)).toEqual(payload);
  // An announcement names a commit: a fleet with an unstamped build is never announced, so an
  // empty commit is no announcement.
  expect(DispatchServerStartedPayloadSchema.safeParse({ ...payload, commit: "" }).success).toBe(
    false
  );
  expect(DispatchServerStartedPayloadSchema.safeParse({ ...payload, extra: true }).success).toBe(
    false
  );
  expect(
    DispatchServerStartedPayloadSchema.safeParse({ ...payload, started_at: "noon" }).success
  ).toBe(false);
});

test("the envelope Dispatch publishes for an announcement carries a payload this schema reads", async () => {
  // The fixture is shared with the Go writer (`packages/envoy/internal/dispatch/startup`, whose
  // test requires the envelope it builds to equal it) and the Legion daemon's intake test.
  const path = new URL(
    "../../daemon/internal/intake/testdata/dispatch/server-started.json",
    import.meta.url
  );
  const envelope = JSON.parse(await Bun.file(path).text());
  expect(envelope.topic).toBe(DISPATCH_SERVER_STARTED_SUBJECT);
  expect(DispatchServerStartedPayloadSchema.parse(JSON.parse(envelope.payload))).toEqual({
    commit: "0f1e2d3c4b5a69788796a5b4c3d2e1f00f1e2d3c",
    started_at: "2026-10-27T12:00:00Z",
  });
});

test("models every supported typed-block content rule", () => {
  const types: readonly BlockTypeSchema[] = [
    { attributes: {}, content: "paragraph+", name: "paragraphs", render: "host" },
    { attributes: {}, content: "block+", name: "blocks", render: "host" },
    {
      attributes: {},
      content: "paragraph+ bullet_list?",
      name: "ask",
      render: "host",
    },
  ];

  expect(types.map((type) => type.content)).toEqual([
    "paragraph+",
    "block+",
    "paragraph+ bullet_list?",
  ]);
});
test("requires a positive opened event id on an ask event payload", () => {
  expect(AskEventPayloadSchema.safeParse({ question: "Q" }).success).toBe(false);
  expect(AskEventPayloadSchema.safeParse({ opened_event_id: 0, question: "Q" }).success).toBe(
    false
  );
  expect(AskEventPayloadSchema.safeParse({ opened_event_id: 12, question: "Q" }).success).toBe(
    true
  );
});

test("keeps the replaced answer on a changed ask answer event", () => {
  const parsed = AskEventPayloadSchema.parse({
    opened_event_id: 12,
    question: "Ship it?",
    answer: { selected: ["Ship"], text: null },
    previous_answer: {
      user: "alice@example.com",
      selected: ["Hold"],
      text: "Wait for review.",
      at: "2026-10-08T00:00:00Z",
    },
  });

  expect(parsed.previous_answer).toEqual({
    user: "alice@example.com",
    selected: ["Hold"],
    text: "Wait for review.",
    at: "2026-10-08T00:00:00Z",
  });
});

test("parses an ask the close of its issue withdrew", () => {
  const parsed = AskEventPayloadSchema.parse({
    opened_event_id: 12,
    question: "Ship it?",
    resolution: {
      kind: "withdrawn",
      reason: "Withdrawn by the close of DSP-1.",
      actor: { kind: "session", id: "legion-daemon:DSP" },
      at: "2026-10-25T00:00:00Z",
    },
  });

  expect(parsed.resolution?.kind).toBe("withdrawn");
});

test("parses an ask a person declined to answer, note and Dispatch's words apart", () => {
  const parsed = AskEventPayloadSchema.parse({
    opened_event_id: 12,
    question: "Ship it?",
    resolution: {
      kind: "declined",
      reason: "Ask the release owner instead.",
      dispatch_words:
        "The person chose not to answer this question. Decide the next step without an answer. " +
        "Do not ask this question again unless the facts change. Write in your work what you assumed.",
      actor: { kind: "user", id: "alice@example.com" },
      at: "2026-10-25T00:00:00Z",
    },
  });

  expect([parsed.resolution?.kind, parsed.resolution?.reason]).toEqual([
    "declined",
    "Ask the release owner instead.",
  ]);
  expect(parsed.resolution?.dispatch_words).toStartWith("The person chose not to answer");
});

test("models answer changes, ask answer history, and the answers page", () => {
  const answer = {
    user: "alice@example.com",
    selected: ["Ship"],
    text: null,
    at: "2026-10-08T00:01:00Z",
  };
  const ask = {
    id: "ask-1",
    issue_key: "CORE-1",
    artifact_id: null,
    block_id: null,
    author: { kind: "session", id: "session-1" } as const,
    kind: "question" as const,
    question: "Ship it?",
    options: [{ label: "Ship" }, { label: "Hold" }],
    multiple: false,
    urgency: "med" as const,
    anchor: null,
    state: "answered" as const,
    answer,
    opened_event_id: 7,
    created_at: "2026-10-08T00:00:00Z",
    edited_at: null,
    asked_of: null,
    asked_of_by: null,
    asked_of_at: null,
  } satisfies Ask;
  const input = {
    selected: ["Hold"],
    expected_edited_at: null,
    expected_answer_at: answer.at,
  } satisfies AnswerAskInput;
  const payload = {
    ...ask,
    previous_answer: { ...answer, selected: ["Hold"] },
  } satisfies AskAnsweredEventPayload;
  const read = {
    ask,
    replies: [],
    edits: [],
    answers: [answer],
    followers: [],
    claimant: "session-claimant",
    route: "role:reviewer",
    route_status: "live",
    route_holder: "session-reviewer",
    route_status_reason: null,
  } satisfies AskRead;
  const thread = {
    replies: [],
    edits: [],
    answers: [],
    followers: [],
    claimant: null,
    route: null,
    route_status: null,
    route_holder: null,
    route_status_reason: null,
  } satisfies AskThread;
  const page = {
    rows: [
      {
        kind: "answer",
        at: answer.at,
        ask_id: ask.id,
        ref: "/issues/CORE-1/asks/ask-1",
        question: ask.question,
        ask_kind: ask.kind,
        ask_state: ask.state,
        edited_at: null,
        owner: { issue: { key: "CORE-1", title: "Release" } },
        answer,
        current: true,
      },
    ],
    total: 1,
    limit: 50,
    offset: 0,
  } satisfies MyAnswersResponse;

  expect([
    input.expected_answer_at,
    payload.previous_answer.selected,
    read.answers,
    thread.answers,
    page.rows[0]?.current,
  ]).toEqual([answer.at, ["Hold"], [answer], [], true]);
});

test("models the Inbox's Reply and Agent rows and the read mark's event", () => {
  const page = {
    rows: [
      {
        thread_id: "comment-1",
        kind: "comment",
        ref: "/issues/CORE-1/comments/comment-1",
        issue: { key: "CORE-1", title: "Release" },
        priority: 1,
        resolved_priority: 1,
        priority_from: null,
        project: "CORE",
        subject: "Ship it on Friday?",
        reply: {
          id: "comment-2",
          kind: "reply",
          author: { kind: "session", id: "session-1" },
          first_line: "Friday works.",
          created_at: "2026-10-12T00:00:00Z",
        },
        read_through: "2026-10-11T23:00:00Z",
        unread: true,
        unread_count: 1,
        version: 7,
      },
      {
        thread_id: "ask-1",
        kind: "ask",
        ref: "/issues/CORE-1/asks/ask-1",
        issue: { key: "CORE-1", title: "Release" },
        project: "CORE",
        resolved_priority: null,
        priority_from: null,
        subject: "Which region?",
        reply: {
          id: "ask-1",
          kind: "answer",
          author: { kind: "user", id: "bob" },
          first_line: "eu-west-1 - closest to the users",
          created_at: "2026-10-12T00:00:30Z",
        },
        read_through: "2026-10-11T23:00:00Z",
        unread: true,
        unread_count: 1,
        version: 8,
      },
      {
        thread_id: "comment-3",
        kind: "comment",
        ref: "/projects/CORE/documents/runbook?comment=comment-3",
        document: { project: "CORE", slug: "runbook", name: "Runbook" },
        project: "CORE",
        resolved_priority: null,
        priority_from: null,
        subject: "Is step one current?",
        reply: {
          id: "comment-4",
          kind: "reply",
          author: { kind: "session", id: "session-1" },
          first_line: "Yes.",
          created_at: "2026-10-12T00:01:00Z",
        },
        read_through: "2026-10-11T23:00:00Z",
        unread: false,
        unread_count: 0,
        version: 9,
        anchor: {
          artifact_id: "doc-1",
          block_id: "b-1",
          mark_id: "m-1",
          version: 4,
          quote: "Step one.",
          orphaned: false,
        },
      },
      {
        thread_id: "message-1",
        kind: "agent",
        ref: "/agents/session-1/live",
        subject: "Where is the dashboard?",
        resolved_priority: null,
        priority_from: null,
        reply: {
          id: "message-2",
          kind: "reply",
          author: { kind: "session", id: "session-1" },
          first_line: "At /dash.",
          created_at: "2026-10-12T00:01:30Z",
        },
        unread: true,
        unread_count: 1,
        unread_reply_ids: ["message-2"],
        session: { id: "session-1", name: "planner" },
      },
    ],
    total: 4,
    limit: 0,
    offset: 0,
    as_of: "2026-10-12T00:02:00Z",
  } satisfies MyRepliesResponse;
  const read = {
    login: "alice",
    thread_id: "comment-1",
  } satisfies UserThreadStateUpdatedEventPayload;
  const event = {
    id: 1,
    issue_key: null,
    project: "CORE",
    seq: 3,
    actor: { kind: "user", id: "alice" },
    notify: false,
    created_at: "2026-10-12T00:02:00Z",
    type: "user_thread_state.updated",
    payload: read,
  } satisfies DispatchEvent;

  const agent = page.rows[3] === undefined ? undefined : inboxThreadRow(page.rows[3]);
  expect([
    page.rows.map((row) => `${row.kind}:${row.reply.kind}`),
    page.rows.map((row) => row.unread_count),
    // Each kind carries its own fields and only those: a Reply row the read mark it counts
    // against, an Agent row the ids its replies are read by and the session they came from.
    page.rows.map((row) => (row.kind === "agent" ? row.unread_reply_ids : [row.read_through])),
    // A Reply row's own version, which a dismissal of that row is held to. An Agent row has no
    // `user_threads` row, so the shape carries no version on one at all.
    page.rows.map((row) => (row.kind === "agent" ? undefined : row.version)),
    agent?.kind === "agent" ? agent.session.name : undefined,
    event.payload.thread_id,
  ]).toEqual([
    ["comment:reply", "ask:answer", "comment:reply", "agent:reply"],
    [1, 1, 0, 1],
    [["2026-10-11T23:00:00Z"], ["2026-10-11T23:00:00Z"], ["2026-10-11T23:00:00Z"], ["message-2"]],
    [7, 8, 9, undefined],
    "planner",
    "comment-1",
  ]);
});

// One rule tells a Dispatch sign-in's credential row from a machine login's, wherever a surface
// reads one: the Inbox page and the credential pages, and `dispatch inbox`. A row whose
// `dispatch_scopes` is a list is a sign-in, holding no scope where the list is empty; a machine
// login's and a secret request's is null, and a row from a broker older than sign-ins carries
// none at all. The rows that are no sign-in are the control: a rule reading the member's
// presence, or its truth, would read one of them as a sign-in, since an empty list is a sign-in
// holding no scope and a member that is no list at all is no sign-in.
test("a credential row is a Dispatch sign-in exactly where its dispatch_scopes is a list", () => {
  expect([
    signInScopes({ dispatch_scopes: ["person", "p0"] }),
    signInScopes({ dispatch_scopes: [] }),
    signInScopes({ dispatch_scopes: null }),
    signInScopes({ dispatch_scopes: undefined }),
    signInScopes({}),
    signInScopes({ dispatch_scopes: "person" } as unknown as {
      dispatch_scopes?: readonly string[];
    }),
  ]).toEqual([["person", "p0"], [], null, null, null, null]);
});

test("models a snooze's state event and a document named in references_changed", () => {
  // A snooze's event reaches every signed-in feed, so it carries the writer and the field alone.
  const snoozed = {
    login: "alice",
    changed: ["snoozed"],
  } satisfies UserStateUpdatedEventPayload;
  const event = {
    id: 2,
    issue_key: null,
    project: "CORE",
    seq: 4,
    actor: { kind: "user", id: "alice" },
    notify: false,
    created_at: "2026-10-12T00:03:00Z",
    type: "user_state.updated",
    payload: snoozed,
  } satisfies DispatchEvent;
  const references_changed = [
    { kind: "issue", id: "CORE-1" },
    {
      kind: "artifact",
      id: "a4cf7999-cab2-4326-939d-cb1e76733cc3",
      ref: "dispatch://CORE/artifact/runbook",
    },
  ] satisfies ChangedReference[];

  expect(DispatchEventSchema.safeParse(event)).toMatchObject({ success: true });
  expect(CommentEventPayloadSchema.parse({ id: "comment-1", references_changed })).toMatchObject({
    id: "comment-1",
  });
  expect([event.payload.changed, references_changed[1]?.ref]).toEqual([
    ["snoozed"],
    "dispatch://CORE/artifact/runbook",
  ]);
});

test("a truncated write names the kinds it cut beside the targets of the others", () => {
  const changes = {
    references_changed: [{ kind: "issue", id: "CORE-1" }],
    references_changed_truncated: true,
    references_changed_truncated_kinds: ["artifact"],
  } satisfies ReferenceChangesPayload;
  expect(CommentEventPayloadSchema.parse({ id: "comment-1", ...changes })).toMatchObject(changes);
});

test("preserves block-pinned and legacy anchors in ask event payloads", () => {
  const blockPinned = AskEventPayloadSchema.parse({
    opened_event_id: 12,
    anchor: { block_id: "block-1", mark_id: "mark-1", quote: "Selected text" },
  });
  const legacy = AskEventPayloadSchema.parse({
    opened_event_id: 13,
    anchor: { mark_id: "mark-2", quote: "Older text" },
  });
  const withDocument = AskEventPayloadSchema.parse({
    opened_event_id: 14,
    anchor_artifact: { name: "Spec", primary: true, project: "CORE", slug: "spec" },
  });

  expect(blockPinned.anchor).toEqual({
    block_id: "block-1",
    mark_id: "mark-1",
    quote: "Selected text",
  });
  expect(legacy.anchor).toEqual({ mark_id: "mark-2", quote: "Older text" });
  expect(withDocument.anchor_artifact).toEqual({
    name: "Spec",
    primary: true,
    project: "CORE",
    slug: "spec",
  });
});

test("models full orphaned anchor refresh events without a notification", () => {
  const actor: Actor = { id: "alice", kind: "user" };
  const anchor: Anchor = {
    artifact_id: "artifact-1",
    block_id: "block-1",
    mark_id: "mark-1",
    orphaned: true,
    quote: "Removed text",
    version: 3,
  };
  const ask = {
    anchor,
    artifact_id: null,
    block_id: null,
    anchor_artifact: { name: "spec.md", primary: true, project: "CORE", slug: "spec" },
    answer: null,
    author: { id: "session-1", kind: "session" } as const,
    created_at: "2026-09-18T00:00:00Z",
    edited_at: null,
    id: "ask-1",
    issue_key: "CORE-1",
    kind: "question" as const,
    multiple: false,
    opened_event_id: 7,
    options: [{ label: "Review the revised plan" }],
    question: "The release is ready, but the revised plan needs review. How should we proceed?",
    state: "open" as const,
    urgency: "med" as const,
    asked_of: null,
    asked_of_by: null,
    asked_of_at: null,
  } satisfies Ask;
  const comment = {
    anchor,
    answers: null,
    artifact_id: null,
    reply_block: null,
    author: { id: "session-1", kind: "session" } as const,
    body: "This suggestion is now stale.",
    created_at: "2026-09-18T00:00:00Z",
    deleted_at: null,
    deleted_by: null,
    deliveries: [],
    edited_at: null,
    id: "comment-1",
    issue_key: "CORE-1",
    mentions: [],
    reply_to: null,
    resolved: false,
    resolved_at: null,
    resolved_by: null,
    suggestion: { accepted: null, replace_with: "Replacement" },
    ask_id: null,
    turn: null,
  } satisfies Comment;
  const events: DispatchEvent[] = [
    {
      actor,
      created_at: "2026-09-18T00:01:00Z",
      id: 8,
      issue_key: "CORE-1",
      notify: false,
      payload: ask,
      seq: 8,
      type: "ask.anchor_refreshed",
    },
    {
      actor,
      created_at: "2026-09-18T00:01:01Z",
      id: 9,
      issue_key: "CORE-1",
      notify: false,
      payload: { ...comment, artifact_name: "spec.md", artifact_slug: "spec", project_key: "CORE" },
      seq: 9,
      type: "comment.anchor_refreshed",
    },
  ];

  expect(events.map((event) => event.type)).toEqual([
    "ask.anchor_refreshed",
    "comment.anchor_refreshed",
  ]);
});

test("accepts an artifact-owned ask edit event", () => {
  const event: DispatchEvent = {
    id: 72,
    issue_key: null,
    artifact_id: "a4cf7999-cab2-4326-939d-cb1e76733cc3",
    project: "CORE",
    seq: 4,
    type: "ask.edited",
    actor: { kind: "session", id: "session-1" },
    notify: false,
    created_at: "2026-09-11T04:05:29Z",
    payload: {
      id: "ask-1",
      issue_key: null,
      artifact_id: "a4cf7999-cab2-4326-939d-cb1e76733cc3",
      block_id: null,
      author: { kind: "session", id: "session-1" },
      kind: "question",
      question: "The document is ready for readers. How should we publish it?",
      options: [],
      multiple: false,
      urgency: "med",
      anchor: null,
      state: "open",
      answer: null,
      opened_event_id: 3,
      created_at: "2026-09-11T04:00:00Z",
      edited_at: "2026-09-11T04:05:29Z",
      asked_of: null,
      asked_of_by: null,
      asked_of_at: null,
      previous: {
        question: "The document needs a publication decision. How should we proceed?",
        options: [{ label: "Publish for readers" }],
        multiple: false,
        urgency: "med",
      },
      edited_by: { kind: "session", id: "session-1" },
    },
  };

  expect(DispatchEventSchema.safeParse(event)).toMatchObject({
    data: {
      artifact_id: "a4cf7999-cab2-4326-939d-cb1e76733cc3",
      issue_key: null,
      type: "ask.edited",
    },
    success: true,
  });
});

test("models an invalid ask block event", () => {
  const event: DispatchEvent = {
    id: 73,
    issue_key: "DOC-1",
    seq: 5,
    type: "block.invalid",
    actor: { kind: "session", id: "session-1" },
    notify: false,
    created_at: "2026-09-13T16:30:00Z",
    payload: {
      block_id: "ask-block",
      version: 3,
      reason: 'ask block "ask-block" has an option without a label',
      disturbed_by: { kind: "session", id: "session-1" },
    },
  };

  expect(DispatchEventSchema.safeParse(event)).toMatchObject({
    data: { type: "block.invalid" },
    success: true,
  });
});

test("models a refused ci_check event on a check block", () => {
  const event: DispatchEvent = {
    id: 74,
    issue_key: "DOC-1",
    seq: 6,
    type: "block.invalid",
    actor: { kind: "session", id: "session-1" },
    notify: false,
    created_at: "2026-09-13T16:31:00Z",
    payload: {
      block_id: "k1",
      version: 4,
      reason: "a check proved by CI carries no run",
      disturbed_by: { kind: "session", id: "session-1" },
      block_type: "check",
    },
  };

  expect(DispatchEventSchema.safeParse(event)).toMatchObject({
    data: { payload: { block_type: "check" }, type: "block.invalid" },
    success: true,
  });
  expect(BlockInvalidEventPayloadSchema.safeParse(event.payload).success).toBe(true);
  expect(
    BlockInvalidEventPayloadSchema.safeParse({ ...event.payload, block_type: "ask" }).success
  ).toBe(false);
});

test("rejects edit history on non-edit ask events", () => {
  expect(
    AskEventPayloadSchema.safeParse({
      opened_event_id: 7,
      question: "Which API?",
      previous: {
        question: "Which transport?",
        options: [{ label: "HTTP" }],
        multiple: false,
        urgency: "med",
      },
    }).success
  ).toBe(false);
});

test("permits the actor supplied with an agent project creation request", () => {
  const input: CreateProjectInput = {
    actor: { id: "session-1", kind: "session" },
    key: "DSP",
    name: "Dispatch",
  };

  expect(input).toEqual({
    actor: { id: "session-1", kind: "session" },
    key: "DSP",
    name: "Dispatch",
  });
});

test("models anchors pinned to a block while preserving mark selectors", () => {
  const anchor: Anchor = {
    artifact_id: "artifact-1",
    block_id: "block-1",
    mark_id: "mark-1",
    version: 2,
    quote: "selected text",
    orphaned: false,
  };
  const quoteInput: AnchorInput = {
    artifact: "spec",
    quote: "selected text",
    occurrence: 1,
  };
  const markInput: AnchorInput = { artifact: "spec", mark_id: "mark-1" };

  expect({ anchor, quoteInput, markInput }).toEqual({
    anchor: {
      artifact_id: "artifact-1",
      block_id: "block-1",
      mark_id: "mark-1",
      version: 2,
      quote: "selected text",
      orphaned: false,
    },
    quoteInput: { artifact: "spec", quote: "selected text", occurrence: 1 },
    markInput: { artifact: "spec", mark_id: "mark-1" },
  });
});

test("models comment thread lifecycle events and author edits", () => {
  const actor = { id: "alice", kind: "user" } as const satisfies Actor;
  const comment = {
    anchor: null,
    answers: null,
    artifact_id: null,
    reply_block: null,
    author: actor,
    body: "Edited discussion",
    created_at: "2026-09-10T00:00:00Z",
    deleted_at: null,
    deleted_by: null,
    edited_at: "2026-09-10T00:02:00Z",
    id: "comment-1",
    issue_key: "DSP-1",
    reply_to: null,
    resolved: false,
    resolved_at: null,
    resolved_by: null,
    suggestion: null,
    ask_id: null,
    turn: null,
    mentions: [],
    deliveries: [],
  } satisfies Comment;
  const input: EditCommentInput = { body: "Edited discussion" };
  const reopened: DispatchEvent = {
    actor,
    created_at: "2026-09-10T00:03:00Z",
    id: 43,
    issue_key: "DSP-1",
    notify: true,
    payload: { ...comment, artifact_name: "" },
    seq: 8,
    type: "comment.reopened",
  };
  const edited: DispatchEvent = {
    actor,
    created_at: "2026-09-10T00:04:00Z",
    id: 44,
    issue_key: "DSP-1",
    notify: true,
    payload: { ...comment, artifact_name: "" },
    seq: 9,
    type: "comment.edited",
  };

  expect(DispatchEventSchema.safeParse(reopened)).toMatchObject({ success: true });
  expect(DispatchEventSchema.safeParse(edited)).toMatchObject({ success: true });
  expect(input).toEqual({ body: "Edited discussion" });
});

test("models comment mention inputs and hydrated delivery records", () => {
  const input = {
    body: "Please review this.",
    mentions: [{ target: "session:session-1" }],
    delivery: "aside",
  } satisfies CreateCommentInput;
  const eventPayload = {
    id: "comment-mention-1",
    issue_key: "DSP-1",
    artifact_id: null,
    author: { id: "alice", kind: "user" },
    body: "Please review this.",
    anchor: null,
    reply_to: null,
    ask_id: null,
    turn: null,
    resolved: false,
    resolved_by: null,
    resolved_at: null,
    edited_at: null,
    suggestion: null,
    created_at: "2026-09-18T00:00:00Z",
    mentions: [{ target: "session:session-1", delivery: "aside", session_id: "session-1" }],
    deliveries: [
      {
        comment_id: "comment-mention-1",
        target: "session:session-1",
        attempt: 1,
        delivery: "aside",
        session_id: "session-1",
        envelope_id: "envelope-1",
        state: "sent",
        error: null,
        resolve_error: null,
        reply_id: null,
        created_at: "2026-09-18T00:00:01Z",
      },
    ],
    artifact_name: "spec.md",
  };

  expect(input).toEqual({
    body: "Please review this.",
    mentions: [{ target: "session:session-1" }],
    delivery: "aside",
  });
  expect(CommentEventPayloadSchema.parse(eventPayload)).toMatchObject({
    mentions: eventPayload.mentions,
    deliveries: eventPayload.deliveries,
  });
});

test("keeps the comment id, author, and message id when parsing event payloads", () => {
  const actor = { id: "alice", kind: "user" } as const satisfies Actor;
  const comment = {
    anchor: null,
    answers: null,
    artifact_id: null,
    reply_block: null,
    author: actor,
    body: "Please update this.",
    created_at: "2026-09-10T00:00:00Z",
    deleted_at: null,
    deleted_by: null,
    edited_at: null,
    id: "comment-1",
    issue_key: "DSP-1",
    reply_to: null,
    resolved: false,
    resolved_at: null,
    resolved_by: null,
    suggestion: null,
    ask_id: null,
    turn: null,
    mentions: [],
    deliveries: [],
  } satisfies Comment;

  expect(CommentEventPayloadSchema.parse({ ...comment, artifact_name: "spec.md" })).toMatchObject({
    id: "comment-1",
    author: actor,
    created_at: "2026-09-10T00:00:00Z",
  });
  expect(
    MessageEventPayloadSchema.parse({
      id: "message-1",
      issue_key: "DSP-1",
      author: actor,
      body: "The build is green.",
      created_at: "2026-09-10T00:00:00Z",
    })
  ).toMatchObject({ id: "message-1", author: actor });
});

test("parses a message reply's in_reply_to, reply_body preview, and thread target", () => {
  const actor: Actor = { id: "bob", kind: "user" };
  expect(
    MessageEventPayloadSchema.parse({
      id: "message-2",
      issue_key: "DSP-1",
      author: actor,
      body: "Sounds good.",
      in_reply_to: "message-1",
      reply_body: "The build is green.",
      created_at: "2026-09-10T00:00:01Z",
    })
  ).toMatchObject({ in_reply_to: "message-1", reply_body: "The build is green." });
  // MessageEventPayloadSchema strips what it does not declare, so a consumer parsing an
  // event through it loses any field missing from the schema.
  expect(
    MessageEventPayloadSchema.parse({
      id: "message-3",
      issue_key: "DSP-1",
      author: actor,
      body: "Noted.",
      in_reply_to: "message-2",
      thread_target: "session:s1",
      created_at: "2026-09-10T00:00:02Z",
    }).thread_target
  ).toBe("session:s1");
  expect(
    MessageEventPayloadSchema.parse({ id: "message-1", author: actor, body: "Root message." })
      .in_reply_to
  ).toBeUndefined();
});

test("a reply names the block it answers, and an event recorded before reads no block", () => {
  const actor = { id: "bob", kind: "user" } as const satisfies Actor;
  const commentInput: CreateCommentInput = {
    body: "On the second paragraph.",
    reply_to: "comment-1",
    reply_to_block: "b2",
  };
  const messageInput: CreateMessageInput = {
    body: "On two.",
    in_reply_to: "message-1",
    in_reply_to_block: "b2",
  };
  const agentInput: CreateAgentMessageInput = {
    body: "On two.",
    delivery: "steer",
    in_reply_to: "message-1",
    in_reply_to_block: "b2",
  };
  const replyInput: MessageReplyInput = {
    actor: { id: "s1", kind: "session" },
    attempt: 1,
    body: "On two.",
    in_reply_to_block: "b2",
  };
  expect([
    commentInput.reply_to_block,
    messageInput.in_reply_to_block,
    agentInput.in_reply_to_block,
    replyInput.in_reply_to_block,
  ]).toEqual(["b2", "b2", "b2", "b2"]);

  const block: ReplyBlock = {
    block_id: "b2",
    edited_at: "2026-09-10T00:00:00.5Z",
    node: "comment/comment-1#b2",
    ref: "dispatch://DSP-1/comment/comment-1#b-b2",
    removed: false,
    text: "Beta.",
  };
  // A direct message's block has no address, so it carries no ref.
  const directBlock: ReplyBlock = {
    block_id: "b2",
    node: "message/message-1#b2",
    removed: true,
    text: "Two.",
  };
  const reply: Message = {
    broadcast_id: null,
    author: actor,
    body: "On two.",
    created_at: "2026-09-10T00:00:01Z",
    deleted_at: null,
    deleted_by: null,
    edited_at: null,
    deliveries: [],
    id: "message-2",
    in_reply_to: "message-1",
    issue_key: null,
    reply_block: directBlock,
    target: null,
  };
  const comment: Comment = {
    anchor: null,
    answers: null,
    artifact_id: null,
    ask_id: null,
    author: actor,
    body: "On the second paragraph.",
    created_at: "2026-09-10T00:00:01Z",
    deleted_at: null,
    deleted_by: null,
    deliveries: [],
    edited_at: null,
    id: "comment-2",
    issue_key: "DSP-1",
    mentions: [],
    reply_block: block,
    reply_to: "comment-1",
    resolved: false,
    resolved_at: null,
    resolved_by: null,
    suggestion: null,
    turn: null,
  };
  expect(ReplyBlockSchema.parse(block)).toEqual(block);
  expect(ReplyBlockSchema.parse(directBlock)).toEqual(directBlock);
  expect(ReplyBlockSchema.safeParse({ block_id: "b2", node: "comment/c#b2" }).success).toBe(false);

  expect(CommentEventPayloadSchema.parse(comment).reply_block).toEqual(block);
  expect(MessageEventPayloadSchema.parse(reply).reply_block).toEqual(directBlock);
  expect(MessageEventPayloadSchema.parse({ ...reply, reply_block: null }).reply_block).toBeNull();

  const before = { id: "comment-3", author: actor, body: "Older.", reply_to: "comment-1" };
  expect(CommentEventPayloadSchema.parse(before).reply_block).toBeUndefined();
  expect(
    MessageEventPayloadSchema.parse({ id: "message-3", author: actor, in_reply_to: "message-1" })
      .reply_block
  ).toBeUndefined();
});

// A deleted post's events carry the mark in place of the body, and an edited message carries the
// time of its edit. MessageEventPayloadSchema strips a field it does not declare, so the three
// message marks are declared there; an event written before the corrections carries none of them.
test("keeps the edited and deleted marks of a post through its event payload", () => {
  const deletedBy = { id: "alice", kind: "user" };
  const comment = CommentEventPayloadSchema.parse({
    id: "comment-1",
    author: deletedBy,
    deleted_at: "2026-11-10T00:00:00Z",
    deleted_by: deletedBy,
  });
  const message = MessageEventPayloadSchema.parse({
    id: "message-1",
    author: deletedBy,
    edited_at: "2026-11-10T00:01:00Z",
    deleted_at: "2026-11-10T00:02:00Z",
    deleted_by: deletedBy,
  });

  expect([comment.deleted_at, comment.deleted_by]).toEqual(["2026-11-10T00:00:00Z", deletedBy]);
  expect([message.edited_at, message.deleted_at, message.deleted_by]).toEqual([
    "2026-11-10T00:01:00Z",
    "2026-11-10T00:02:00Z",
    deletedBy,
  ]);

  const live = MessageEventPayloadSchema.parse({ id: "message-2", author: deletedBy });
  expect([live.edited_at, live.deleted_at, live.deleted_by]).toEqual([
    undefined,
    undefined,
    undefined,
  ]);
});

test("accepts complete targeted-message payloads while ignoring future fields", () => {
  const payload = {
    id: "11111111-1111-4111-8111-111111111111",
    issue_key: null,
    author: { id: "alice", kind: "user" },
    body: "Can this ship?",
    target: "session:ses_target",
    in_reply_to: null,
    deliveries: [],
    created_at: "2026-09-12T00:00:00Z",
  };

  expect(DispatchTargetedMessagePayloadSchema.parse(payload)).toEqual(payload);
  expect(DispatchTargetedMessagePayloadSchema.parse({ ...payload, future_field: true })).toEqual(
    payload
  );
});

test("retains the complete targeted-comment payload including document ownership", () => {
  const payload = {
    id: "22222222-2222-4222-8222-222222222222",
    issue_key: null,
    artifact_id: "artifact-1",
    author: { id: "alice", kind: "user" },
    body: "Please review this section.",
    reply_to: null,
    ask_id: null,
    deliveries: [],
    mentions: [],
    created_at: "2026-09-12T00:00:00Z",
    artifact_name: "spec.md",
    project_key: "CORE",
    artifact_slug: "spec",
  };

  expect(DispatchTargetedCommentPayloadSchema.parse(payload)).toEqual(payload);
});

test("preserves ask edit history in the event payload", () => {
  const payload = {
    opened_event_id: 7,
    question: "Which transport should we implement?",
    options: [{ label: "REST" }, { label: "gRPC" }],
    multiple: true,
    urgency: "high",
    answer: null,
    edited_at: "2026-09-11T03:26:00Z",
    previous: {
      question: "Which implementation?",
      options: [{ label: "HTTP" }, { label: "MCP" }],
      multiple: false,
      urgency: "low",
    },
    edited_by: { kind: "session", id: "session-1" },
  };

  expect(AskEditedEventPayloadSchema.parse(payload)).toEqual(payload);
});

test("requires previous fields on ask edit events", () => {
  expect(
    AskEditedEventPayloadSchema.safeParse({
      opened_event_id: 7,
      question: "Which API?",
      options: [],
      multiple: false,
      urgency: "med",
      edited_at: "2026-09-11T03:26:00Z",
      edited_by: { kind: "session", id: "session-1" },
    }).success
  ).toBe(false);
});

test("accepts a document event with an unlinked owner", () => {
  expect(
    DispatchEventSchema.safeParse({
      id: 12,
      issue_key: null,
      artifact_id: "a4cf7999-cab2-4326-939d-cb1e76733cc3",
      project: "CORE",
      seq: 4,
      type: "artifact.version",
      actor: { kind: "session", id: "session-1" },
      notify: true,
      created_at: "2026-09-11T04:05:29Z",
      payload: {},
    }).success
  ).toBe(true);
});

test("models per-block anchor reference counts", () => {
  const block: ArtifactBlock = {
    from: 12,
    id: "block-1",
    references: { asks: 1, comments: 2 },
    to: 32,
    token: "sha256:block-token",
    type: "paragraph",
  };
  expect(block.references).toEqual({ asks: 1, comments: 2 });
});

test("keeps document read tokens optional for older Dispatch servers", () => {
  // The route table states `token` on both reads, so the contract's own shapes always carry one;
  // an older Dispatch answers without it, which is that answer minus the field. Such a text read
  // carries no `unsettled` either, which a newer Dispatch answers beside the version.
  const block: Omit<ArtifactBlock, "token"> = {
    from: 0,
    id: "legacy-block",
    references: { asks: 0, comments: 0 },
    to: 6,
    type: "paragraph",
  };
  const text: Omit<ArtifactText, "token" | "unsettled"> = { markdown: "legacy", version: null };

  expect("token" in block).toBe(false);
  expect("token" in text).toBe(false);
});

test("models a comment's and a direct message's blocks", () => {
  const comment = "11111111-1111-4111-8111-111111111111";
  const commentBlocks: ItemBlocks = {
    item: {
      kind: "comment",
      id: comment,
      issue_key: "CORE-1",
      ref: `dispatch://CORE-1/comment/${comment}`,
      made_by: [{ kind: "user", id: "alice" }],
      made_at: "2026-10-28T00:00:00Z",
      changed_by: [{ kind: "user", id: "alice" }],
      changed_at: "2026-10-28T00:00:00Z",
      parent: { kind: "issue", id: "CORE-1", ref: "dispatch://CORE-1" },
      parent_version: null,
      state: "live",
      visibility: "project",
    },
    revision: 2,
    indexed: true,
    blocks: [
      {
        id: "b1",
        type: "paragraph",
        text: "Alpha 😀.",
        ref: `dispatch://CORE-1/comment/${comment}#b-b1`,
        from: 0,
        to: "Alpha 😀.".length,
        changed_revision: 1,
        changed_at: "2026-10-28T00:00:00Z",
        embedding: "embedded",
      },
    ],
  };
  // A direct message has no address and no revision; neither has any of its blocks.
  const directBlocks: ItemBlocks = {
    item: {
      kind: "message",
      id: "33333333-3333-4333-8333-333333333333",
      made_by: [{ kind: "user", id: "alice" }],
      made_at: "2026-10-28T00:00:00Z",
      changed_by: [{ kind: "user", id: "alice" }],
      changed_at: "2026-10-28T00:00:00Z",
      // A direct message belongs to no issue, so its node has no parent.
      parent: null,
      parent_version: null,
      state: "live",
      visibility: "project",
    },
    indexed: true,
    blocks: [
      { id: "b1", type: "paragraph", text: "Where?", from: 0, to: 6, embedding: "embedded" },
    ],
  };
  const owed: ItemBlocks = { ...commentBlocks, indexed: false, blocks: [] };

  expect(commentBlocks.blocks?.[0]?.to).toBe(9);
  expect(directBlocks.revision).toBeUndefined();
  expect(directBlocks.blocks?.[0]?.ref).toBeUndefined();
  expect(owed.blocks).toEqual([]);
});

test("a Kubernetes service subject renders as namespace/name, and anything else renders whole", () => {
  // The namespace is the half that disambiguates: two clusters' `default` service
  // accounts are the same name and a different identity, and the audit trail has to
  // tell them apart.
  expect(serviceSubjectLabel("system:serviceaccount:legion:default")).toBe("legion/default");
  expect(serviceSubjectLabel("system:serviceaccount:kube-system:default")).toBe(
    "kube-system/default"
  );

  // Anything that is not exactly that shape is shown in full rather than guessed at:
  // truncating an unknown subject is how the ambiguity got in.
  expect(serviceSubjectLabel("spiffe://cluster.local/ns/legion/sa/worker")).toBe(
    "spiffe://cluster.local/ns/legion/sa/worker"
  );
  expect(serviceSubjectLabel("system:serviceaccount:legion")).toBe("system:serviceaccount:legion");
  expect(serviceSubjectLabel("system:serviceaccount::default")).toBe(
    "system:serviceaccount::default"
  );
  expect(serviceSubjectLabel("system:serviceaccount:legion:")).toBe(
    "system:serviceaccount:legion:"
  );
  expect(serviceSubjectLabel("system:serviceaccount:legion:default:extra")).toBe(
    "system:serviceaccount:legion:default:extra"
  );
  expect(serviceSubjectLabel("kubernetes-admin")).toBe("kubernetes-admin");
});

test("a client's wait ends when its timer fires", async () => {
  await expect(sleep(0, new AbortController().signal)).resolves.toBeUndefined();
});

test("a client's wait rejects at once with the reason its request was aborted for", async () => {
  const controller = new AbortController();
  const reason = new Error("a newer read replaced this one");
  const waiting = sleep(60_000, controller.signal);
  controller.abort(reason);
  await expect(waiting).rejects.toBe(reason);
});

test("a client's wait for a request already aborted rejects at once", async () => {
  const reason = new Error("the caller gave up");
  await expect(sleep(60_000, AbortSignal.abort(reason))).rejects.toBe(reason);
});

/** What a Dispatch process that has no route for the request answers, as a client recognises it:
 *  each client has its own error class, and `retryNoRoute` knows none of them. */
class NoRouteAnswer extends Error {}

function recordedWait(): {
  wait: Sleep;
  waits: number[];
  signals: (AbortSignal | null | undefined)[];
} {
  const waits: number[] = [];
  const signals: (AbortSignal | null | undefined)[] = [];
  return {
    wait: async (ms, signal) => {
      waits.push(ms);
      signals.push(signal);
    },
    waits,
    signals,
  };
}

test("a no-route answer is attempted again, and the next answer resolves the call", async () => {
  const answers: (NoRouteAnswer | string)[] = [
    new NoRouteAnswer(),
    new NoRouteAnswer(),
    "the page",
  ];
  const recorded = recordedWait();
  const { signal } = new AbortController();
  let attempts = 0;

  const answer = await retryNoRoute(
    async () => {
      attempts += 1;
      const next = answers.shift();
      if (next === undefined || next instanceof Error) throw next ?? new Error("no answer left");
      return next;
    },
    (error) => error instanceof NoRouteAnswer,
    { exhausted: () => new Error("the attempts were not exhausted"), signal, sleep: recorded.wait }
  );

  expect(answer).toBe("the page");
  expect(attempts).toBe(3);
  expect(recorded.waits).toHaveLength(2);
  for (const [index, base] of [1_000, 2_000].entries()) {
    expect(recorded.waits[index]).toBeGreaterThanOrEqual(base * 0.75);
    expect(recorded.waits[index]).toBeLessThanOrEqual(base * 1.25);
  }
  expect(recorded.signals).toEqual([signal, signal]);
});

test("an answer that is not a no-route is thrown on at once", async () => {
  const failure = new Error("Dispatch refused the write");
  const recorded = recordedWait();
  let attempts = 0;

  await expect(
    retryNoRoute(
      async () => {
        attempts += 1;
        throw failure;
      },
      (error) => error instanceof NoRouteAnswer,
      { exhausted: () => new Error("the attempts were not exhausted"), sleep: recorded.wait }
    )
  ).rejects.toBe(failure);
  expect(attempts).toBe(1);
  expect(recorded.waits).toEqual([]);
});

test("every attempt answered with no route throws what the caller builds", async () => {
  const rollingRelease = new Error("a new release of Dispatch is in progress");
  const recorded = recordedWait();
  let attempts = 0;

  await expect(
    retryNoRoute(
      async () => {
        attempts += 1;
        throw new NoRouteAnswer();
      },
      (error) => error instanceof NoRouteAnswer,
      { exhausted: () => rollingRelease, sleep: recorded.wait }
    )
  ).rejects.toBe(rollingRelease);
  expect(attempts).toBe(NO_ROUTE_RETRY_DELAYS_MS.length + 1);
  expect([...NO_ROUTE_RETRY_DELAYS_MS]).toEqual([1_000, 2_000, 4_000]);
  expect(recorded.waits).toHaveLength(NO_ROUTE_RETRY_DELAYS_MS.length);
  for (const [index, base] of NO_ROUTE_RETRY_DELAYS_MS.entries()) {
    expect(recorded.waits[index]).toBeGreaterThanOrEqual(base * 0.75);
    expect(recorded.waits[index]).toBeLessThanOrEqual(base * 1.25);
  }
});

test("a request aborted during a wait rejects at once with the abort, and is not attempted again", async () => {
  const controller = new AbortController();
  const reason = new Error("a newer read replaced this one");
  let attempts = 0;

  await expect(
    retryNoRoute(
      async () => {
        attempts += 1;
        throw new NoRouteAnswer();
      },
      (error) => error instanceof NoRouteAnswer,
      {
        exhausted: () => new Error("the attempts were not exhausted"),
        signal: controller.signal,
        sleep: (ms, signal) => {
          const waiting = sleep(ms, signal);
          controller.abort(reason);
          return waiting;
        },
      }
    )
  ).rejects.toBe(reason);
  expect(attempts).toBe(1);
});

test("a call with no wait of its own waits on a timer, which an aborted request rejects at once", async () => {
  const reason = new Error("the caller gave up");
  let attempts = 0;

  await expect(
    retryNoRoute(
      async () => {
        attempts += 1;
        throw new NoRouteAnswer();
      },
      (error) => error instanceof NoRouteAnswer,
      {
        exhausted: () => new Error("the attempts were not exhausted"),
        signal: AbortSignal.abort(reason),
      }
    )
  ).rejects.toBe(reason);
  expect(attempts).toBe(1);
});

test("a search of the members every build reads stays on GET /api/v1/search", () => {
  expect(SEARCH_MEMBERS_EVERY_BUILD_READS).toEqual(["q", "project", "limit", "offset", "session"]);

  expect(everyBuildReadsSearch({})).toBe(true);
  expect(everyBuildReadsSearch({ q: "astrolabe" })).toBe(true);
  expect(everyBuildReadsSearch({ q: "astrolabe", project: "LEGION", limit: 20, offset: 40 })).toBe(
    true
  );

  // `session` is declared on every operation of every build and read by `actingPerson` on every
  // route, so an older build serves a request carrying it correctly; sending that request to a
  // path the build refuses would be the inversion of what this rule is for.
  expect(everyBuildReadsSearch({ q: "astrolabe", session: "session-1" })).toBe(true);

  // Both clients build a request out of optional filters, so a filter nobody set is a key whose
  // value is `undefined`. It narrows nothing and an older build drops nothing, so it is not
  // carried.
  expect(everyBuildReadsSearch({ q: "astrolabe", status: undefined })).toBe(true);
  expect(
    everyBuildReadsSearch({ q: "astrolabe", keywords_only: undefined, number_project: undefined })
  ).toBe(true);
});

test("a search carrying anything beyond them goes to GET /api/v1/search/results", () => {
  const beyond: Record<string, unknown> = {
    number_project: "INFRA",
    status: "in_progress",
    author: "sami@example.com",
    updated_since: "2026-11-01T00:00:00Z",
    keywords_only: true,
  };
  for (const [member, value] of Object.entries(beyond)) {
    expect(everyBuildReadsSearch({ q: "astrolabe", [member]: value })).toBe(false);
  }

  // The rule reads the request's own keys, so a member added after this test was written routes
  // itself without anyone remembering to list it here.
  expect(everyBuildReadsSearch({ q: "astrolabe", component: "search" })).toBe(false);
});
