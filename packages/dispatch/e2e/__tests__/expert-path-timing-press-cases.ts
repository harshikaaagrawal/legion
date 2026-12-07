import { expect, test } from "bun:test";
import {
  type Mark,
  projectMark,
  projectRequest,
  type RequestRow,
  ROUTES,
  stamp,
} from "../../scripts/expert-path/expert-path-inputs";
import { renderReport } from "../../scripts/expert-path/expert-path-record";
import { makeReport } from "../../scripts/expert-path/expert-path-report";
import {
  allSteps,
  build,
  figures,
  issue,
  issues,
  live,
  login,
  markEnvelope,
  namedPresses,
  other,
  pressExamples,
  pressRanks,
  pressServerBase,
  required,
  scope,
  slogLine,
  uuid,
  window,
} from "./expert-path-timing-fixtures";

test("named presses rank browser, server and Event Timing parts separately for both issues and cohorts", () => {
  const { rows } = makeReport(allSteps());
  for (const [step, , , route, method, , offset] of namedPresses) {
    const server = `Server ${method} ${route}`;
    const base = pressServerBase(step);
    for (const [cohort, count, middle, rank, last] of pressRanks[step]) {
      const send = step === "live-send";
      expect(figures(rows, step, cohort)).toEqual({
        count,
        median: offset + middle,
        p90: offset + rank,
        max: offset + last,
      });
      expect(figures(rows, step, cohort, server)).toEqual({
        count,
        median: send ? 80 : base + middle,
        p90: send ? 80 : base + rank,
        max: send ? 80 : base + last,
      });
      expect(figures(rows, step, cohort, "Browser request")).toEqual({
        count,
        median: send ? 90 : base + 5 + middle,
        p90: send ? 90 : base + 5 + rank,
        max: send ? 90 : base + 5 + last,
      });
      expect(figures(rows, step, cohort, "Event Timing duration")).toEqual({
        count,
        median: 8 + middle,
        p90: 8 + rank,
        max: 8 + last,
      });
      for (const part of ["Whole step", server]) {
        const row = required(
          rows.find((row) => row.step === step && row.cohort === cohort && row.part === part)
        );
        expect(row.rankedSample?.map(({ id }) => id)).toEqual([
          `rum:${step}-${rank}`,
          `request:press-${step}-${rank}`,
        ]);
      }
    }
  }
});

test("each issue press below 20 samples shows its own count and no figures in either cohort", () => {
  const input = allSteps();
  const marks = input.marks.filter((mark) => {
    const id = /^issue-[ab]-(?:answer|comment)-(\d+)$/.exec(mark.id);
    if (id === null) return true;
    const sample = Number(id[1]);
    return sample <= 3 || sample >= 38;
  });
  const { rows } = makeReport({ ...input, marks });
  for (const [step, route, configured, all] of [
    ["issue-a-answer", ROUTES.askAnswer, 3, 6],
    ["issue-a-comment", ROUTES.issueComments, 3, 4],
    ["issue-b-answer", ROUTES.askAnswer, 3, 5],
    ["issue-b-comment", ROUTES.issueComments, 2, 3],
  ] as const) {
    for (const part of ["Whole step", `Server POST ${route}`]) {
      for (const [cohort, count] of [
        ["configured", configured],
        ["all", all],
      ] as const) {
        expect(figures(rows, step, cohort, part)).toEqual({
          count,
          median: undefined,
          p90: undefined,
          max: undefined,
        });
      }
    }
  }
});

test("missing, duplicate or mismatched exact press joins give no browser or server timing", () => {
  const input = allSteps();
  const mark = required(input.marks.find((row) => row.id === "issue-a-comment-1"));
  const request = required(input.requests.find((row) => row.requestId === mark.requestId));
  const without = input.requests.filter((row) => row !== request);
  const example = required(pressExamples(1).find((item) => item.step === "issue-a-comment"));
  const spanControls = [undefined, "61"].map((pressToMark) =>
    required(
      projectMark(
        markEnvelope(mark.id, mark.at, mark.name, mark.view, mark.login, {
          ...example.mark.attributes.attributes.context,
          press_view: undefined,
          press_to_mark_ms: pressToMark,
        }),
        scope
      )
    )
  );
  for (const projected of spanControls) expect(projected.pressToMark).toBeUndefined();
  const mismatches: Partial<RequestRow>[] = [
    { caller: other },
    { build: build.toLowerCase() },
    { method: "GET", kind: "read" },
    { route: ROUTES.askAnswer },
    { at: request.at + 60_000 },
    { issue: issues[1] },
    { elapsed: 200 },
  ];
  for (const [variant, excluded] of [
    [{ requests: without }, 1],
    [{ requests: [...input.requests, { ...request, insertId: "duplicate" }] }, 1],
    [{ marks: [...input.marks, { ...mark, id: "duplicate" }] }, 2],
    [{ marks: [...input.marks, { ...mark, id: "duplicate-other-issue", issue: issues[1] }] }, 1],
    [{ marks: input.marks.map((row) => (row === mark ? { ...row, issue: "OTHER-1" } : row)) }, 0],
    ...spanControls.map(
      (projected) =>
        [{ marks: input.marks.map((row) => (row === mark ? projected : row)) }, 1] as const
    ),
    ...mismatches.map(
      (patch) => [{ requests: [...without, { ...request, ...patch }] }, 1] as const
    ),
  ] as const) {
    const { rows, coverage } = makeReport({ ...input, ...variant });
    for (const [part, offset] of [
      ["Whole step", 60],
      [`Server POST ${ROUTES.issueComments}`, 10],
      ["Browser request", 15],
    ] as const) {
      expect(figures(rows, "issue-a-comment", "configured", part)).toEqual({
        count: 19,
        median: undefined,
        p90: undefined,
        max: undefined,
      });
      expect(figures(rows, "issue-a-comment", "all", part)).toEqual({
        count: 37,
        median: offset + 20,
        p90: offset + 35,
        max: offset + 38,
      });
    }
    expect(coverage.namedPresses?.configured.steps["issue-a-comment"]).toEqual({
      marks: 19 + excluded,
      observed: 19,
      bounded: 0,
      overBound: 0,
      excluded,
      retried: 0,
      replayed: 0,
      withoutServer: 0,
    });
  }
});

test("a live-first comment keeps its draw percentile and joins a request logged before the window", () => {
  const input = allSteps();
  const original = required(
    pressExamples(18).find((example) => example.step === "issue-a-comment")
  );
  const { id } = original.mark;
  const at = window.from + 50;
  const context = {
    ...original.mark.attributes.attributes.context,
    duration_ms: 78,
    request_ms: 900,
    press_to_mark_ms: 1_000,
    press_view: issue,
  };
  const project = (patch: Record<string, unknown> = {}) =>
    projectMark(
      markEnvelope(id, at, "dispatch.issue.comment", "/settings", login, { ...context, ...patch }),
      scope
    );
  const mark = required(project());
  const request = required(
    projectRequest({
      ...original.request,
      timestamp: stamp(window.from - 120),
      jsonPayload: { ...original.request.jsonPayload, elapsed_ms: 800 },
    })
  );
  const report = (candidate: Mark, log = request) =>
    makeReport({
      ...input,
      marks: input.marks.map((row) => (row.id === id ? candidate : row)),
      requests: input.requests.map((row) => (row.requestId === request.requestId ? log : row)),
    }).rows;
  const rows = report(mark);
  expect(figures(rows, "issue-a-comment", "configured")).toEqual({
    count: 20,
    median: 70.5,
    p90: 78,
    max: 80,
  });
  const server = `Server POST ${ROUTES.issueComments}`;
  expect(figures(rows, "issue-a-comment", "configured", server).max).toBe(800);
  expect(figures(rows, "issue-a-comment", "configured", "Browser request").max).toBe(900);

  for (const rejected of [
    report(required(project({ press_to_mark_ms: 850 }))),
    report(required(project({ duration_ms: 1_001 }))),
    report(required(project({ press_view: live }))),
    report(mark, { ...request, at: window.from - 5_200 }),
    report(mark, { ...request, at: window.from + 5_000 }),
  ]) {
    for (const part of ["Whole step", server, "Browser request"]) {
      expect(figures(rejected, "issue-a-comment", "configured", part).count).toBe(19);
    }
  }
});

test("an issue press without a selected issue is counted but has no issue row", () => {
  const input = allSteps();
  const marks = input.marks.map((mark) =>
    mark.id === "issue-a-answer-1" ? { ...mark, issue: "OTHER-1" } : mark
  );
  const { rows, coverage } = makeReport({ ...input, marks });
  expect(figures(rows, "issue-a-answer", "configured").count).toBe(19);
  expect(figures(rows, "issue-b-answer", "configured").count).toBe(22);
  expect(coverage.namedPresses?.configured.unassigned).toBe(1);
  expect(coverage.namedPresses?.all.unassigned).toBe(1);
});

test("valid requestless Inbox opens contribute only browser draw and Event Timing samples", () => {
  const input = allSteps();
  const ranked = required(input.marks.find((mark) => mark.id === "inbox-open-18"));
  const project = (id: string, patch: Record<string, unknown> = {}, view = "/credentials/*") =>
    required(
      projectMark(
        markEnvelope(id, ranked.at, ranked.name, view, login, {
          duration_ms: ranked.elapsed,
          press_to_mark_ms: ranked.pressToMark,
          render_source: "element",
          event_duration_ms: ranked.eventDuration,
          ...patch,
        }),
        scope
      )
    );
  const observed = project(ranked.id);
  const estimated = project("requestless-estimate", {
    render_source: "frame_bound",
    render_bound_ms: 16,
  });
  const rejected = [
    project("wrong-view", {}, issue),
    project("no-span", { press_to_mark_ms: undefined }),
    project("partial-id", { request_id: null }),
    project("partial-route", { request_route: ROUTES.ask }),
    project("partial-duration", { request_ms: 12 }),
    project("malformed-request", {
      request_id: "invalid",
      request_ms: "12",
      request_route: "/not-an-inbox-read",
    }),
    project("unmatched-request", {
      request_id: uuid(9999),
      request_ms: 12,
      request_route: ROUTES.ask,
    }),
  ];
  const { rows, coverage } = makeReport({
    ...input,
    marks: [
      ...input.marks.map((mark) => (mark === ranked ? observed : mark)),
      estimated,
      ...rejected,
    ],
  });
  expect(figures(rows, "inbox-open", "configured").count).toBe(20);
  expect(figures(rows, "inbox-open", "configured", "Draw estimate").count).toBe(1);
  expect(figures(rows, "inbox-open", "configured", "Event Timing duration").count).toBe(21);
  expect(figures(rows, "inbox-open", "configured", "Browser request").count).toBe(19);
  expect(figures(rows, "inbox-open", "configured", `Server GET ${ROUTES.ask}`).count).toBe(19);
  expect(
    rows
      .find(
        (row) =>
          row.step === "inbox-open" && row.cohort === "configured" && row.part === "Whole step"
      )
      ?.rankedSample?.map(({ id }) => id)
  ).toEqual(["rum:inbox-open-18"]);
  // Both requestless opens count, with no server part.
  expect(coverage.namedPresses?.configured.steps["inbox-open"]).toEqual({
    marks: 21 + rejected.length,
    observed: 20,
    bounded: 1,
    overBound: 0,
    excluded: rejected.length,
    retried: 0,
    replayed: 0,
    withoutServer: 2,
  });
});

test("a named press draw estimate stays separate while its exact request still counts", () => {
  const input = allSteps();
  const marks = input.marks.map(
    (mark): Mark =>
      mark.id === "inbox-open-1" ? { ...mark, render: "frame_bound", renderBound: 16 } : mark
  );
  const summary = makeReport({ ...input, marks });
  const { rows, coverage } = summary;
  expect(figures(rows, "inbox-open", "configured").count).toBe(19);
  expect(figures(rows, "inbox-open", "configured", "Draw estimate").count).toBe(1);
  expect(figures(rows, "inbox-open", "configured", "Draw estimate width").count).toBe(1);
  expect(figures(rows, "inbox-open", "configured", `Server GET ${ROUTES.ask}`).count).toBe(20);
  expect(coverage.namedPresses?.configured.steps["inbox-open"]).toEqual({
    marks: 20,
    observed: 19,
    bounded: 1,
    overBound: 0,
    excluded: 0,
    retried: 0,
    replayed: 0,
    withoutServer: 0,
  });
  expect(renderReport(summary, [], [])).toContain(
    "19 with an observed draw, 1 with a draw estimate"
  );
});

// Named presses are based on the action. An Inbox open may draw without its own request.
// Filter, disclosure and help actions are not named presses.
test("the record times each named press and reports the server part for joined requests", () => {
  const markdown = renderReport(makeReport(allSteps()), [], []);
  const rows = markdown
    .split("\n")
    .filter(
      (line) => line.startsWith("| ") && !line.startsWith("| Step |") && !line.startsWith("| ---")
    )
    .map((line) => line.replace(/^\| /, "").replace(/ \|$/, "").split(" | "));
  const steps = [...new Set(rows.map(([step]) => step ?? ""))];
  const named = [
    ["opening an Inbox row", /\binbox\b.*\b(open|row)\b|\b(open|row)\b.*\binbox\b/i],
    ["answering an ask", /\banswer/i],
    ["posting a comment", /\bcomment/i],
    ["Send in the live view", /\blive\b.*\bsend\b|\bsend\b.*\blive\b/i],
  ] as const;
  for (const [press, pattern] of named) {
    const titles = steps.filter((step) => pattern.test(step));
    expect({ press, stepped: titles.length > 0 }).toEqual({ press, stepped: true });
    for (const title of titles) {
      for (const cohort of ["Configured login", "All people"]) {
        expect({
          title,
          cohort,
          whole: rows.some(
            ([step, part, who]) => step === title && part === "Whole step" && who === cohort
          ),
        }).toEqual({ title, cohort, whole: true });
      }
      expect({
        title,
        serverPart: rows.some(
          ([step, part]) => step === title && /\b(GET|POST|PUT|PATCH|DELETE)\b/.test(part ?? "")
        ),
      }).toEqual({ title, serverPart: true });
    }
  }
  expect(steps.filter((step) => /\b(Filter|Details|Help)\b/.test(step))).toEqual([]);
});

test("only custom actions on measured routes become timing marks", () => {
  const context = {
    duration_ms: 1,
    render_source: "element",
    request_id: uuid(1),
    request_route: ROUTES.ask,
    request_ms: 1,
    press_to_mark_ms: 1,
  };
  const click = markEnvelope(
    "automatic-click",
    window.from,
    "dispatch.inbox.open",
    "/credentials/*",
    login,
    context
  );
  click.attributes.attributes.action.type = "click";
  expect(projectMark(click, scope)).toBeUndefined();

  const machineLogin = markEnvelope(
    "machine-login",
    window.from,
    "dispatch.first-screen",
    "/credentials/machine",
    login,
    context
  );
  expect(projectMark(machineLogin, scope)).toBeUndefined();

  const docked = markEnvelope("docked-send", window.from, "dispatch.send", live, login, {
    message_id: uuid(1),
    request_attempts: 1,
    duration_ms: 1,
  });
  expect(projectMark(docked, scope)).toBeUndefined();
});

test("press projection keeps only approved IDs, route roles and timing fields", () => {
  const [open, answer] = pressExamples(1);
  const raw = required(open).request;
  const { jsonPayload } = raw;
  const fields = { ...jsonPayload, body: "private content", credential: "private credential" };
  const structured = required(projectRequest({ ...raw, jsonPayload: fields }));
  expect(structured).toMatchObject({
    route: ROUTES.ask,
    method: "GET",
    requestId: jsonPayload.request_id,
  });
  expect(projectRequest(slogLine({ ...raw, jsonPayload: fields }))).toMatchObject({
    route: ROUTES.ask,
    method: "GET",
    requestId: jsonPayload.request_id,
  });
  for (const patch of [
    { status: 201 },
    { caller_kind: "session" },
    { method: "POST" },
    { path: `${jsonPayload.path}?credential=private` },
    { route: "/api/v1/asks/actual-id" },
  ]) {
    expect(projectRequest({ ...raw, jsonPayload: { ...jsonPayload, ...patch } })).toBeUndefined();
  }
  for (const patch of [
    { request_id: undefined },
    { request_id: "not-a-timing-id" },
    { method: "POST" },
    { caller_kind: "session" },
    { aborted: true },
    { route: ROUTES.inbox, path: ROUTES.inbox },
  ]) {
    expect(
      projectRequest({ ...raw, jsonPayload: { ...fields, status: 304, ...patch } })
    ).toBeUndefined();
  }
  const serialized = JSON.stringify(structured);
  expect(serialized).not.toContain(jsonPayload.path);
  expect(serialized).not.toContain("private");
  const malformed = projectRequest({
    ...raw,
    jsonPayload: { ...jsonPayload, request_id: "AAAAAAAA-AAAA-AAAA-AAAA-AAAAAAAAAAAA" },
  });
  expect(required(malformed).requestId).toBeUndefined();
  expect(
    projectRequest({
      ...raw,
      jsonPayload: {
        ...jsonPayload,
        route: ROUTES.live,
        path: "/api/v1/agents/host%3Asession/messages",
      },
    })
  ).toMatchObject({ route: ROUTES.live, requestId: jsonPayload.request_id, session: undefined });
  expect(projectRequest(required(answer).request)).toMatchObject({ askId: uuid(2101) });
  const answerRequest = required(answer).request;
  expect(
    projectRequest({
      ...answerRequest,
      jsonPayload: { ...answerRequest.jsonPayload, path: "/api/v1/asks/private-not-an-id/answer" },
    })
  ).toBeUndefined();

  const mark = required(projectMark(required(answer).mark, scope));
  expect(mark).toMatchObject({
    name: "dispatch.issue.answer",
    requestRoute: ROUTES.askAnswer,
    requestId: required(answer).request.jsonPayload.request_id,
    issue: issues[0],
    requestMs: 16,
    pressToMark: 41,
    elapsed: 41,
    eventDuration: 9,
  });
  for (const [view, route, requestId] of [
    ["/", ROUTES.askAnswer, uuid(1)],
    [issue, ROUTES.ask, uuid(1)],
    [issue, `/api/v1/asks/${uuid(2)}/answer?private=secret`, uuid(1)],
    [issue, ROUTES.askAnswer, "not-a-uuid"],
  ] as const) {
    const projected = required(
      projectMark(
        markEnvelope("invalid-join", window.from, "dispatch.issue.answer", view, login, {
          request_route: route,
          request_id: requestId,
          display_text: "private content",
        }),
        scope
      )
    );
    expect(projected.requestId).toBeUndefined();
    expect(JSON.stringify(projected)).not.toMatch(/private|not-a-uuid/);
  }
  for (const name of [
    "dispatch.inbox.filter",
    "dispatch.issue.details",
    "dispatch.agent-live.help",
  ]) {
    expect(
      projectMark(markEnvelope("old-action", window.from, name, "/", login, {}), scope)
    ).toBeUndefined();
  }
});
