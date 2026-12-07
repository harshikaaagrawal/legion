import { expect, test } from "bun:test";
import { chmod } from "node:fs/promises";
import { join } from "node:path";
import {
  type Mark,
  projectMark,
  projectRequest,
  type RequestRow,
  ROUTES,
  stamp,
} from "../../scripts/expert-path/expert-path-inputs";
import { checkRecord, renderReport } from "../../scripts/expert-path/expert-path-record";
import { makeReport } from "../../scripts/expert-path/expert-path-report";
import {
  OVER_BOUND,
  PRESS_STEPS,
  type PressCounts,
  type PressStep,
  type ReportRow,
} from "../../scripts/expert-path/expert-path-schema";
import { NAMED_PRESS_NAMES, PRESS_LIMIT_MS } from "../../web/src/lib/timing-contract";
import {
  allSteps,
  cli,
  dirs,
  figures,
  markEnvelope,
  postRollFlags,
  pressExamples,
  required,
  scope,
  slogLine,
  timingRow,
  window,
} from "./expert-path-timing-fixtures";

const pressAt = (n: number) => window.from + 5000 * n;
const answerServer = `Server POST ${ROUTES.askAnswer}`;
// A press's mark at the bound carries no draw field and no view of its own.
const atBound = { over_bound_ms: PRESS_LIMIT_MS, press_to_mark_ms: 15_003 };
const boundDrop = ["duration_ms", "render_source", "press_view"];
const replay = { request_replayed: true, request_attempts: 1 };

function example(step: PressStep, n: number) {
  return required(pressExamples(n).find((item) => item.step === step));
}

// The fixture's `step` press number `n`, its mark sent without the context fields in `drop` and
// with `patch`, `press_to_mark_ms` after the press.
function pressEnvelope(
  step: PressStep,
  n: number,
  patch: Record<string, unknown> = {},
  drop: readonly string[] = [],
  id?: string
) {
  const { mark } = example(step, n);
  const { action, context, usr, view } = mark.attributes.attributes;
  const fields: Record<string, unknown> = { ...context };
  for (const field of drop) delete fields[field];
  Object.assign(fields, patch);
  const span = typeof fields.press_to_mark_ms === "number" ? fields.press_to_mark_ms : 0;
  return markEnvelope(
    id ?? mark.id,
    pressAt(n) + span,
    action.target.name,
    view.name,
    usr.id,
    fields
  );
}

function pressMark(...args: Parameters<typeof pressEnvelope>): Mark {
  return required(projectMark(pressEnvelope(...args), scope));
}

// The log line of the fixture's `step` press number `n`, written `end` ms after the press by a
// handler that ran for `elapsed` ms.
function pressRequest(step: PressStep, n: number, end: number, elapsed: number): RequestRow {
  const { request } = example(step, n);
  return required(
    projectRequest({
      ...request,
      timestamp: stamp(pressAt(n) + end),
      jsonPayload: { ...request.jsonPayload, elapsed_ms: elapsed },
    })
  );
}

function counts(patch: Partial<PressCounts> & Pick<PressCounts, "marks">): PressCounts {
  return {
    observed: patch.marks,
    bounded: 0,
    overBound: 0,
    excluded: 0,
    retried: 0,
    replayed: 0,
    withoutServer: 0,
    ...patch,
  };
}

function reportRow(rows: readonly ReportRow[], step: PressStep, part = "Whole step") {
  return required(
    rows.find((row) => row.step === step && row.part === part && row.cohort === "configured")
  );
}

test("first-attempt marks without attempt or replay fields read as before", () => {
  const input = allSteps();
  for (const mark of input.marks) {
    if (NAMED_PRESS_NAMES.some((name) => name === mark.name)) {
      expect(mark.requestAttempts).toBeUndefined();
      expect(mark.requestReplayed).toBeUndefined();
    }
  }
  const { coverage } = makeReport(input);
  for (const step of PRESS_STEPS) {
    for (const cohort of ["configured", "all"] as const) {
      const { marks } = required(coverage.namedPresses?.[cohort].steps[step]);
      expect(coverage.namedPresses?.[cohort].steps[step]).toEqual(counts({ marks }));
    }
  }
});

test("a retried press joins its answering attempt's log line and times its whole step from the original press", () => {
  const input = allSteps();
  // The answer's first attempt failed and its retry went out 400 ms after the press: the retry's
  // handler ran from 430 ms to 580 ms, its answer came at 600 ms and the result drew at 650 ms.
  const answer = pressMark("issue-a-answer", 20, {
    duration_ms: 650,
    press_to_mark_ms: 650,
    request_ms: 200,
    request_attempts: 2,
  });
  // The open's read took three attempts; the third's handler ran from 310 ms to 400 ms.
  const open = pressMark("inbox-open", 20, {
    duration_ms: 450,
    press_to_mark_ms: 450,
    request_ms: 120,
    request_attempts: 3,
  });
  expect(answer).toMatchObject({
    requestAttempts: 2,
    requestId: example("issue-a-answer", 20).request.jsonPayload.request_id,
    requestMs: 200,
  });
  expect(open).toMatchObject({ requestAttempts: 3, requestMs: 120 });
  for (const mark of [answer, open]) expect(mark.requestReplayed).toBeUndefined();
  const logs = new Map([
    [required(answer.requestId), pressRequest("issue-a-answer", 20, 580, 150)],
    [required(open.requestId), pressRequest("inbox-open", 20, 400, 90)],
  ]);
  const replaced = new Map([answer, open].map((mark) => [mark.id, mark]));
  const summary = makeReport({
    ...input,
    marks: input.marks.map((mark) => replaced.get(mark.id) ?? mark),
    requests: input.requests.map((row) => logs.get(row.requestId ?? "") ?? row),
  });
  const { rows, coverage } = summary;
  // Each step's 20th sample is the retried run: its whole step from the original press, and its
  // server and browser request times from the attempt that answered.
  for (const [step, server, whole, handler, request] of [
    ["issue-a-answer", answerServer, [50.5, 58, 650], [20.5, 28, 150], [25.5, 33, 200]],
    ["inbox-open", `Server GET ${ROUTES.ask}`, [30.5, 38, 450], [20.5, 28, 90], [25.5, 33, 120]],
  ] as const) {
    for (const [part, [median, p90, max]] of [
      ["Whole step", whole],
      [server, handler],
      ["Browser request", request],
    ] as const) {
      expect(figures(rows, step, "configured", part)).toEqual({ count: 20, median, p90, max });
    }
    expect(coverage.namedPresses?.configured.steps[step]).toEqual(
      counts({ marks: 20, retried: 1 })
    );
    expect(coverage.namedPresses?.all.steps[step]).toEqual(counts({ marks: 40, retried: 1 }));
  }
  const markdown = renderReport(summary, [], []);
  expect(markdown).toContain(
    "Configured login Inbox open row, full selected window: 20 named marks, 20 with an observed draw, 0 with a draw estimate, 0 over the 15 s bound, 0 excluded. Counted runs that name a retry: 1, answered by a replay: 0, with no server part: 0."
  );
  checkRecord(markdown);
});

test("a replay with no timing ID counts its whole step and browser request and gives no server part", () => {
  const input = allSteps();
  // Two answers replayed with no timing ID, the second on its retry, and one replayed with its
  // timing ID. A replay's log line carries no timing ID.
  const unjoined = [
    pressMark("issue-a-answer", 18, { ...replay, request_ms: 23 }, ["request_id"]),
    pressMark("issue-a-answer", 30, { ...replay, request_attempts: 2, request_ms: 30 }, [
      "request_id",
    ]),
  ];
  const joined = pressMark("issue-a-answer", 5, replay);
  expect(unjoined[0]).toMatchObject({
    requestId: undefined,
    requestRoute: ROUTES.askAnswer,
    requestMs: 23,
    requestAttempts: 1,
    requestReplayed: true,
  });
  expect(joined).toMatchObject({ requestAttempts: 1, requestReplayed: true });
  expect(joined.requestId).toBeDefined();
  const replayed = new Map([...unjoined, joined].map((mark) => [mark.id, mark]));
  const replayLogs = new Set([18, 30].map((n) => example("issue-a-answer", n).request.insertId));
  const baseline = makeReport(input);
  const summary = makeReport({
    ...input,
    marks: input.marks.map((mark) => replayed.get(mark.id) ?? mark),
    requests: input.requests.map(
      (row): RequestRow =>
        replayLogs.has(row.insertId ?? "") ? { ...row, requestId: undefined } : row
    ),
  });
  const { rows, coverage } = summary;
  // The configured p90 is the replay numbered 18: its whole step and its browser request count,
  // and its server part is missing.
  expect(figures(rows, "issue-a-answer", "configured")).toEqual({
    count: 20,
    median: 50.5,
    p90: 58,
    max: 60,
  });
  expect(reportRow(rows, "issue-a-answer").rankedSample?.map(({ id }) => id)).toEqual([
    "rum:issue-a-answer-18",
  ]);
  expect(figures(rows, "issue-a-answer", "configured", "Browser request")).toEqual({
    count: 20,
    median: 24.5,
    p90: 32,
    max: 35,
  });
  expect(figures(rows, "issue-a-answer", "configured", answerServer).count).toBe(19);
  expect(figures(rows, "issue-a-answer", "configured", "Event Timing duration").count).toBe(20);
  expect(figures(rows, "issue-a-answer", "all")).toEqual({
    count: 40,
    median: 60.5,
    p90: 76,
    max: 80,
  });
  expect(figures(rows, "issue-a-answer", "all", "Browser request").count).toBe(40);
  // 11 to 50 without the replays' 28 and 40.
  expect(figures(rows, "issue-a-answer", "all", answerServer)).toEqual({
    count: 38,
    median: 30.5,
    p90: 47,
    max: 50,
  });
  expect(coverage.namedPresses?.configured.steps["issue-a-answer"]).toEqual(
    counts({ marks: 20, replayed: 2, withoutServer: 1 })
  );
  expect(coverage.namedPresses?.all.steps["issue-a-answer"]).toEqual(
    counts({ marks: 40, retried: 1, replayed: 3, withoutServer: 2 })
  );
  // The distinct Send mark's delivery reading is untouched.
  expect(coverage.send).toEqual(baseline.coverage.send);
  for (const cohort of ["configured", "all"] as const) {
    expect(figures(rows, "delivery", cohort)).toEqual(figures(baseline.rows, "delivery", cohort));
  }
  const markdown = renderReport(summary, [], []);
  for (const note of [
    "Configured login Issue A answer ask, full selected window: 20 named marks, 20 with an observed draw, 0 with a draw estimate, 0 over the 15 s bound, 0 excluded. Counted runs that name a retry: 0, answered by a replay: 2, with no server part: 1.",
    "All people Issue A answer ask, full selected window: 40 named marks, 40 with an observed draw, 0 with a draw estimate, 0 over the 15 s bound, 0 excluded. Counted runs that name a retry: 1, answered by a replay: 3, with no server part: 2.",
  ]) {
    expect(markdown).toContain(note);
  }
  expect(markdown).toContain(
    "A run answered by a replay with no timing ID counts its whole step and its browser request, and has no server part."
  );
  checkRecord(markdown);
});

test("a replay over the bound is a run over the bound with its browser request and no server part", () => {
  const input = allSteps();
  const bound = pressMark(
    "issue-a-answer",
    6,
    { ...atBound, press_to_mark_ms: 15_004, request_ms: 900, request_replayed: true },
    ["request_id", ...boundDrop]
  );
  expect(bound).toMatchObject({
    overBound: true,
    requestId: undefined,
    requestMs: 900,
    requestAttempts: undefined,
    requestReplayed: true,
  });
  const replayLog = example("issue-a-answer", 6).request.insertId;
  const { rows, coverage } = makeReport({
    ...input,
    marks: input.marks.map((mark) => (mark.id === bound.id ? bound : mark)),
    requests: input.requests.map(
      (row): RequestRow => (row.insertId === replayLog ? { ...row, requestId: undefined } : row)
    ),
  });
  // Measured 41 to 60 without 46, then the run over the bound.
  expect(figures(rows, "issue-a-answer", "configured")).toEqual({
    count: 20,
    median: 51.5,
    p90: 59,
    max: OVER_BOUND,
  });
  expect(reportRow(rows, "issue-a-answer").overBound).toBe(1);
  // The replay answered before the bound, so its browser request is its own measured time.
  expect(figures(rows, "issue-a-answer", "configured", "Browser request")).toEqual({
    count: 20,
    median: 26.5,
    p90: 34,
    max: 900,
  });
  expect(reportRow(rows, "issue-a-answer", "Browser request").overBound).toBe(0);
  expect(figures(rows, "issue-a-answer", "configured", answerServer).count).toBe(19);
  expect(coverage.namedPresses?.configured.steps["issue-a-answer"]).toEqual(
    counts({ marks: 20, observed: 19, overBound: 1, replayed: 1, withoutServer: 1 })
  );
});

test("a malformed count, replay or route claim is excluded rather than read as a mark with no request", () => {
  const input = allSteps();
  const baseline = makeReport(input);
  for (const step of ["inbox-open", "issue-a-answer"] as const) {
    const otherRoute = step === "inbox-open" ? ROUTES.askAnswer : ROUTES.issueComments;
    const claims: [string, Record<string, unknown>, string[]][] = [
      ["zero-count", { ...replay, request_attempts: 0 }, []],
      ["fractional-count", { ...replay, request_attempts: 1.5 }, []],
      ["negative-count", { ...replay, request_attempts: -2 }, []],
      ["text-count", { ...replay, request_attempts: "2" }, []],
      ["unsafe-count", { ...replay, request_attempts: 2 ** 53 }, []],
      ["replay-without-count", { request_replayed: true }, []],
      ["replay-flag-not-true", { ...replay, request_replayed: "true" }, []],
      ["replay-without-time", replay, ["request_ms"]],
      ["replay-with-malformed-id", { ...replay, request_id: "not-a-timing-id" }, []],
      [
        "pending-replay-at-bound",
        { ...atBound, request_replayed: true, request_pending: true },
        ["request_ms", ...boundDrop],
      ],
      ["replay-at-bound-with-count", { ...atBound, ...replay }, boundDrop],
      ["retry-without-id-or-replay", { request_attempts: 2 }, ["request_ms"]],
      ["replay-on-another-route", { ...replay, request_route: otherRoute }, []],
      ["count-without-request", { request_attempts: 2 }, ["request_ms", "request_route"]],
      ["replay-flag-without-request", { request_replayed: true }, ["request_ms", "request_route"]],
    ];
    const rejected = claims.map(([label, patch, drop]) =>
      pressMark(step, 3, patch, ["request_id", ...drop], `${step}-${label}`)
    );
    for (const mark of rejected) {
      expect({ id: mark.id, requestless: mark.requestlessInbox }).toEqual({
        id: mark.id,
        requestless: undefined,
      });
      expect({ id: mark.id, replayed: mark.requestReplayed, requestId: mark.requestId }).toEqual({
        id: mark.id,
        replayed: undefined,
        requestId: undefined,
      });
    }
    const summary = makeReport({ ...input, marks: [...input.marks, ...rejected] });
    expect(summary.rows).toEqual(baseline.rows);
    expect(summary.coverage.namedPresses?.configured.steps[step]).toEqual(
      counts({ marks: 20 + rejected.length, observed: 20, excluded: rejected.length })
    );
    // The same press with a well-formed replay counts.
    const valid = pressMark(step, 3, replay, ["request_id"], `${step}-valid-replay`);
    const accepted = makeReport({ ...input, marks: [...input.marks, valid] });
    expect(figures(accepted.rows, step, "configured").count).toBe(21);
    expect(accepted.coverage.namedPresses?.configured.steps[step]).toEqual(
      counts({ marks: 21, replayed: 1, withoutServer: 1 })
    );
  }
});

test("a malformed count or replay flag beside a joined timing ID excludes the press", () => {
  const input = allSteps();
  const report = (mark: Mark) =>
    makeReport({
      ...input,
      marks: input.marks.map((row) => (row.id === mark.id ? mark : row)),
    });
  for (const [patch, drop] of [
    [{ request_attempts: 0 }, []],
    [{ request_attempts: 1.5 }, []],
    [{ request_attempts: -2 }, []],
    [{ request_attempts: "2" }, []],
    [{ request_attempts: 2 ** 53 }, []],
    [{ request_attempts: null }, []],
    [{ request_replayed: false, request_attempts: 1 }, []],
    [{ request_replayed: true }, []],
    [{ ...atBound, request_attempts: 2 }, boundDrop],
  ] as const) {
    const { rows, coverage } = report(pressMark("issue-a-answer", 3, patch, drop));
    for (const part of ["Whole step", answerServer, "Browser request"]) {
      expect(figures(rows, "issue-a-answer", "configured", part).count).toBe(19);
    }
    expect(coverage.namedPresses?.configured.steps["issue-a-answer"]).toEqual(
      counts({ marks: 20, observed: 19, excluded: 1 })
    );
  }
  for (const [patch, drop, expected] of [
    [{ request_attempts: 2 }, [], counts({ marks: 20, retried: 1 })],
    [replay, [], counts({ marks: 20, replayed: 1 })],
    [atBound, boundDrop, counts({ marks: 20, observed: 19, overBound: 1 })],
  ] as const) {
    const { rows, coverage } = report(pressMark("issue-a-answer", 3, patch, drop));
    for (const part of ["Whole step", answerServer, "Browser request"]) {
      expect(figures(rows, "issue-a-answer", "configured", part).count).toBe(20);
    }
    expect(coverage.namedPresses?.configured.steps["issue-a-answer"]).toEqual(expected);
  }
});

test("the CLI's post-roll read counts a replay with no timing ID, and its record passes the record check", async () => {
  const directory = dirs();
  const origin = "http://127.0.0.1:8766";
  const merge = "1".repeat(40);
  const server = "2".repeat(40);
  const replays = new Map([
    [
      "issue-a-answer-18",
      pressEnvelope("issue-a-answer", 18, { ...replay, request_ms: 23 }, ["request_id"]),
    ],
    [
      "issue-a-answer-30",
      pressEnvelope("issue-a-answer", 30, { ...replay, request_attempts: 2, request_ms: 30 }, [
        "request_id",
      ]),
    ],
  ]);
  const examples = Array.from({ length: 40 }, (_, i) => pressExamples(i + 1)).flat();
  const marks = examples.map(({ mark }) => replays.get(mark.id) ?? mark);
  // A replay's log line carries no timing ID.
  const logs = examples.map(({ mark, request }) =>
    replays.has(mark.id)
      ? { ...request, jsonPayload: { ...request.jsonPayload, request_id: undefined } }
      : request
  );
  const git = join(directory, "git");
  const preload = join(directory, "source-fixtures.js");
  const logFile = join(directory, "post.log");
  await Promise.all([
    Bun.write(
      git,
      `#!${process.execPath}
if (process.argv.slice(2).join(" ") !== "merge-base --is-ancestor ${merge} ${server}") process.exit(1);
`
    ),
    Bun.write(
      preload,
      `globalThis.fetch = async (url, options) => {
  if (url.href === "https://api.datadoghq.com/api/v2/rum/events/search" && options?.method === "POST") {
    return Response.json({ data: ${JSON.stringify(marks)}, meta: { status: "done" } });
  }
  if (url.href === "${origin}/api/v2/events?sort=-id&limit=1000" && options?.method === "GET") {
    return Response.json({ items: [] });
  }
  throw new Error("Unexpected fixture fetch");
};
`
    ),
    Bun.write(logFile, logs.map(slogLine).join("\n")),
  ]);
  await chmod(git, 0o755);
  const run = await cli(
    [...postRollFlags(origin, merge, server), "--log-file", logFile],
    {
      PATH: directory,
      DATADOG_DISPATCH_RUM_READ: "fixture-rum",
      DISPATCH_TOKEN: "fixture-journal",
    },
    preload
  );
  expect(run.stderr).toBe("");
  expect(run.status).toBe(0);
  const title = "Issue A answer ask";
  for (const [part, cohort, cells] of [
    ["Whole step", "Configured login", "| 20 | 50.5 | 58 | 60 |"],
    ["Browser request", "Configured login", "| 20 | 24.5 | 32 | 35 |"],
    [answerServer, "Configured login", "| 19 | — | — | — |"],
    ["Whole step", "All people", "| 40 | 60.5 | 76 | 80 |"],
    [answerServer, "All people", "| 38 | 30.5 | 47 | 50 |"],
  ] as const) {
    expect(timingRow(run.stdout, title, part, cohort)).toContain(cells);
  }
  // The ranked replay links its RUM action alone: it names no timing ID, and none is borrowed.
  const ranked = decodeURIComponent(timingRow(run.stdout, title, "Whole step", "Configured login"));
  expect(ranked).toContain("Ranked sample: [rum:issue-a-answer-18]");
  expect(ranked).not.toContain("@context.request_id");
  expect(ranked).not.toContain("request:");
  for (const note of [
    "Configured login Issue A answer ask, full selected window: 20 named marks, 20 with an observed draw, 0 with a draw estimate, 0 over the 15 s bound, 0 excluded. Counted runs that name a retry: 0, answered by a replay: 1, with no server part: 1.",
    "All people Issue A answer ask, full selected window: 40 named marks, 40 with an observed draw, 0 with a draw estimate, 0 over the 15 s bound, 0 excluded. Counted runs that name a retry: 1, answered by a replay: 2, with no server part: 2.",
  ]) {
    expect(run.stdout).toContain(note);
  }
  expect(run.stdout).toContain("Timing report format: 4.");
  checkRecord(run.stdout);
});
