import { expect, test } from "bun:test";
import {
  type Mark,
  projectMark,
  type RequestRow,
  ROUTES,
  stamp,
} from "../../scripts/expert-path/expert-path-inputs";
import { checkRecord, renderReport } from "../../scripts/expert-path/expert-path-record";
import { makeReport } from "../../scripts/expert-path/expert-path-report";
import {
  type Cohort,
  OVER_BOUND,
  type ReportRow,
  type Step,
} from "../../scripts/expert-path/expert-path-schema";
import { PRESS_LIMIT_MS } from "../../web/src/lib/timing-contract";
import {
  allSteps,
  build,
  figures,
  issue,
  login,
  markEnvelope,
  other,
  pressExamples,
  required,
  scope,
  timingRow,
  window,
} from "./expert-path-timing-fixtures";

function reportRow(rows: readonly ReportRow[], step: Step, cohort: Cohort, part = "Whole step") {
  return required(
    rows.find((row) => row.step === step && row.part === part && row.cohort === cohort)
  );
}

// The fixture with each Inbox first screen numbered in `over` replaced by its mark at the bound.
function inboxFirstOverBound(over: readonly number[]) {
  const input = allSteps();
  const ids = new Set(over.map((n) => `inbox-first-${n}`));
  const marks = input.marks.map((mark) =>
    ids.has(mark.id)
      ? required(
          projectMark(
            markEnvelope(mark.id, mark.at, mark.name, mark.view, mark.login, {
              over_bound_ms: PRESS_LIMIT_MS,
            }),
            scope
          )
        )
      : mark
  );
  return { ...input, marks };
}

function inboxOpen(id: string, context: Record<string, unknown>): Mark {
  return required(
    projectMark(
      markEnvelope(id, window.from + 100, "dispatch.inbox.open", "/", login, context),
      scope
    )
  );
}

// A reviewed cause for each cohort's Inbox first screen row, whose p90 falls on the run over the
// bound numbered in `ranked`.
function inboxFirstCauses(ranked: Record<Cohort, number>) {
  return (["configured", "all"] as const).map((cohort) => ({
    row: `inbox-first / Whole step / ${cohort} / ${build}`,
    sample: `rum:inbox-first-${ranked[cohort]}`,
    cause: "The trace shows the issue read waiting on a locked row.",
    evidence: `https://rum.example.test/${ranked[cohort]}`,
  }));
}

// Ten of the configured login's 20 Inbox first screens over the bound, all but its last measured
// one: the upper middle run of 20 is over the bound and the lower middle run is not.
function halfOverBound() {
  return makeReport({
    ...inboxFirstOverBound([1, 2, 3, 4, 5, 6, 7, 8, 9, 20]),
    reviewed: inboxFirstCauses({ configured: 8, all: 6 }),
  });
}

test("a first screen over the bound is an event of its step and holds the maximum", () => {
  const summary = makeReport(inboxFirstOverBound([3, 7]));
  const { rows } = summary;
  // Measured 11 to 30 without 13 and 17, then the two runs over the bound.
  expect(figures(rows, "inbox-first", "configured")).toEqual({
    count: 20,
    median: 22.5,
    p90: 30,
    max: OVER_BOUND,
  });
  // Measured 11 to 50 without 13 and 17, then the same two runs.
  expect(figures(rows, "inbox-first", "all")).toEqual({
    count: 40,
    median: 32.5,
    p90: 48,
    max: OVER_BOUND,
  });
  expect(reportRow(rows, "inbox-first", "configured").overBound).toBe(2);
  expect(reportRow(rows, "inbox-first", "all").overBound).toBe(2);
  expect(reportRow(rows, "issue-a-first", "all").overBound).toBe(0);
  const markdown = renderReport(summary, [], []);
  expect(markdown).toContain(
    'A run over the 15 s bound is an event of its step and ranks above every measured run. A figure on such a run reads "over 15 s".'
  );
  expect(timingRow(markdown, "Inbox first screen", "Whole step", "Configured login")).toEndWith(
    "| 20 | 22.5 | 30 | over 15 s | RUM dispatch.first-screen · Ranked sample: rum:inbox-first-20 · Runs over the 15 s bound: 2. | — |"
  );
  for (const [title, part] of [
    ["Issue A first screen", "Whole step"],
    ["Inbox open row", "Whole step"],
    ["Inbox open row", "Browser request"],
  ]) {
    expect(timingRow(markdown, title, part, "All people")).toEndWith(
      " · Runs over the 15 s bound: 0. | — |"
    );
  }
  for (const [title, part] of [
    ["Inbox first screen", "Server GET /api/v1/inbox"],
    ["Inbox open row", `Server GET ${ROUTES.ask}`],
    ["Inbox open row", "Event Timing duration"],
    ["Reply display", "Whole step"],
  ]) {
    expect(timingRow(markdown, title, part, "All people")).not.toContain("Runs over");
  }
  checkRecord(markdown);
});

test("a p90 over the bound needs a reviewed cause whose ranked sample is that run's mark", () => {
  const input = inboxFirstOverBound([3, 7, 11]);
  const row = `inbox-first / Whole step / configured / ${build}`;
  const refusal = `Inbox first screen: p90 exceeds 2500 ms without a reviewed cause for ${row}. Ranked sample: rum:inbox-first-3.`;
  expect(() => makeReport(input)).toThrow(refusal);
  const cause = "The trace shows the issue read waiting on a locked row.";
  const reviewed = {
    row,
    sample: "rum:inbox-first-3",
    cause,
    evidence: "https://rum.example.test/3",
  };
  expect(() =>
    makeReport({ ...input, reviewed: [{ ...reviewed, sample: "rum:inbox-first-20" }] })
  ).toThrow(refusal);
  const summary = makeReport({ ...input, reviewed: [reviewed] });
  // Measured 11 to 30 without 13, 17 and 21, then the three runs over the bound from rank 18.
  expect(figures(summary.rows, "inbox-first", "configured")).toEqual({
    count: 20,
    median: 23.5,
    p90: OVER_BOUND,
    max: OVER_BOUND,
  });
  // Measured 11 to 50 without 13, 17 and 21: rank 36 is still measured.
  expect(figures(summary.rows, "inbox-first", "all")).toEqual({
    count: 40,
    median: 33.5,
    p90: 49,
    max: OVER_BOUND,
  });
  const markdown = renderReport(summary, [], []);
  expect(timingRow(markdown, "Inbox first screen", "Whole step", "Configured login")).toEndWith(
    `| 20 | 23.5 | over 15 s | over 15 s | RUM dispatch.first-screen · Ranked sample: rum:inbox-first-3 · Runs over the 15 s bound: 3. | ${cause} [Reviewed evidence](<https://rum.example.test/3>) |`
  );
  checkRecord(markdown);
});

test("a run over the bound counts toward the 20 events a row needs for figures", () => {
  const { rows } = makeReport(inboxFirstOverBound([20]));
  // Measured 11 to 29, then the run over the bound.
  expect(figures(rows, "inbox-first", "configured")).toEqual({
    count: 20,
    median: 20.5,
    p90: 28,
    max: OVER_BOUND,
  });
  expect(reportRow(rows, "inbox-first", "configured").overBound).toBe(1);
});

test("a median whose upper middle run alone is over the bound reads at least the mean of its lower middle run and the bound while that mean stays below the bound", () => {
  const summary = halfOverBound();
  const { rows } = summary;
  // Measured 20 to 29, then the ten runs over the bound: the lower middle run is 29.
  expect(figures(rows, "inbox-first", "configured")).toEqual({
    count: 20,
    median: { atLeast: 7514.5 },
    p90: OVER_BOUND,
    max: OVER_BOUND,
  });
  expect(reportRow(rows, "inbox-first", "configured").overBound).toBe(10);
  // Measured 20 to 29 and 31 to 50, then the same ten runs: both middle runs are measured.
  expect(figures(rows, "inbox-first", "all")).toEqual({
    count: 40,
    median: 40.5,
    p90: OVER_BOUND,
    max: OVER_BOUND,
  });
  const markdown = renderReport(summary, [], []);
  expect(timingRow(markdown, "Inbox first screen", "Whole step", "Configured login")).toEndWith(
    "| 20 | at least 7514.5 ms | over 15 s | over 15 s | RUM dispatch.first-screen · Ranked sample: rum:inbox-first-8 · Runs over the 15 s bound: 10. | The trace shows the issue read waiting on a locked row. [Reviewed evidence](<https://rum.example.test/8>) |"
  );
  checkRecord(markdown);
});

test("a median with only its upper middle run over the bound reads over 15 s when the mean of the measured lower middle run and the bound reaches the bound", () => {
  // The run just below the bound whose mean with the bound rounds to the bound.
  const justBelow = PRESS_LIMIT_MS - 2 ** -39;
  expect([justBelow < PRESS_LIMIT_MS, (justBelow + PRESS_LIMIT_MS) / 2]).toEqual([
    true,
    PRESS_LIMIT_MS,
  ]);
  for (const lowerMiddleMs of [15_010, PRESS_LIMIT_MS, justBelow]) {
    const input = inboxFirstOverBound([1, 2, 3, 4, 5, 6, 7, 8, 9, 20]);
    const summary = makeReport({
      ...input,
      marks: input.marks.map((mark) =>
        mark.id === "inbox-first-19"
          ? required(
              projectMark(
                markEnvelope(mark.id, mark.at, mark.name, mark.view, mark.login, {
                  duration_ms: lowerMiddleMs,
                  render_source: "element",
                }),
                scope
              )
            )
          : mark
      ),
      reviewed: inboxFirstCauses({ configured: 8, all: 6 }),
    });
    expect(figures(summary.rows, "inbox-first", "configured")).toEqual({
      count: 20,
      median: OVER_BOUND,
      p90: OVER_BOUND,
      max: OVER_BOUND,
    });
    expect(reportRow(summary.rows, "inbox-first", "configured").overBound).toBe(10);
    // The 40-run cohort's two middle runs remain measured at 41 and 42 ms.
    expect(figures(summary.rows, "inbox-first", "all")).toEqual({
      count: 40,
      median: 41.5,
      p90: OVER_BOUND,
      max: OVER_BOUND,
    });
    const markdown = renderReport(summary, [], []);
    expect(timingRow(markdown, "Inbox first screen", "Whole step", "Configured login")).toEndWith(
      "| 20 | over 15 s | over 15 s | over 15 s | RUM dispatch.first-screen · Ranked sample: rum:inbox-first-8 · Runs over the 15 s bound: 10. | The trace shows the issue read waiting on a locked row. [Reviewed evidence](<https://rum.example.test/8>) |"
    );
    checkRecord(markdown);
  }
});

test("a median whose two middle runs are both over the bound reads over 15 s", () => {
  // Eleven of the configured login's 20 over the bound: numbers 1 to 9, 19 and 20.
  const summary = makeReport({
    ...inboxFirstOverBound([1, 2, 3, 4, 5, 6, 7, 8, 9, 19, 20]),
    reviewed: inboxFirstCauses({ configured: 9, all: 7 }),
  });
  // Measured 20 to 28, then the eleven runs over the bound from rank 10.
  expect(figures(summary.rows, "inbox-first", "configured")).toEqual({
    count: 20,
    median: OVER_BOUND,
    p90: OVER_BOUND,
    max: OVER_BOUND,
  });
  // Measured 20 to 28 and 31 to 50, then the same eleven runs: both middle runs are measured.
  expect(figures(summary.rows, "inbox-first", "all")).toEqual({
    count: 40,
    median: 41.5,
    p90: OVER_BOUND,
    max: OVER_BOUND,
  });
  const markdown = renderReport(summary, [], []);
  expect(markdown).toContain(
    'The median reads "over 15 s" when its middle run is over the bound, and for an even count when both middle runs are.'
  );
  expect(timingRow(markdown, "Inbox first screen", "Whole step", "Configured login")).toEndWith(
    "| 20 | over 15 s | over 15 s | over 15 s | RUM dispatch.first-screen · Ranked sample: rum:inbox-first-9 · Runs over the 15 s bound: 11. | The trace shows the issue read waiting on a locked row. [Reviewed evidence](<https://rum.example.test/9>) |"
  );
  checkRecord(markdown);
});

test("a named press over the bound joins its answered request, times a pending one as the bound and drops a mismatched join", () => {
  const input = allSteps();
  const pressAt = (n: number) => window.from + 5000 * n;
  // The fixture's Issue A answer number `n`, marked at the bound `span` ms after its press.
  const atBound = (n: number, span: number, drop: readonly string[], patch = {}) => {
    const example = required(pressExamples(n).find((item) => item.step === "issue-a-answer"));
    const dropped = new Set(["duration_ms", "render_source", ...drop]);
    const kept = Object.entries(example.mark.attributes.attributes.context).filter(
      ([field]) => !dropped.has(field)
    );
    return required(
      projectMark(
        markEnvelope(example.mark.id, pressAt(n) + span, "dispatch.issue.answer", issue, login, {
          ...Object.fromEntries(kept),
          over_bound_ms: PRESS_LIMIT_MS,
          press_to_mark_ms: span,
          ...patch,
        }),
        scope
      )
    );
  };
  const answered = atBound(5, 15_010, []);
  const pending = atBound(6, 15_002, ["request_id", "request_ms"], { request_pending: true });
  const mismatched = atBound(7, 15_003, []);
  expect(pending).toMatchObject({
    overBound: true,
    requestPending: true,
    requestId: undefined,
    requestRoute: ROUTES.askAnswer,
  });
  const replaced = new Map([answered, pending, mismatched].map((mark) => [mark.id, mark]));
  // The answered request's handler starts 12 s after its press: past any measured draw, so only
  // the bound standing in for the draw lets it join.
  const handled = pressAt(5) + 12_015;
  const requests = input.requests.map(
    (row): RequestRow =>
      row.requestId === answered.requestId
        ? { ...row, at: handled, handlerTime: stamp(handled) }
        : row.requestId === mismatched.requestId
          ? { ...row, caller: other }
          : row
  );
  const summary = makeReport({
    ...input,
    marks: input.marks.map((mark) => replaced.get(mark.id) ?? mark),
    requests,
  });
  const { rows, coverage } = summary;
  const server = `Server POST ${ROUTES.askAnswer}`;
  // The run whose request was still out at the bound has no server part.
  expect(coverage.namedPresses?.configured.steps["issue-a-answer"]).toEqual({
    marks: 20,
    observed: 17,
    bounded: 0,
    overBound: 2,
    excluded: 1,
    retried: 0,
    replayed: 0,
    withoutServer: 1,
  });
  expect(coverage.namedPresses?.all.steps["issue-a-answer"]).toEqual({
    marks: 40,
    observed: 37,
    bounded: 0,
    overBound: 2,
    excluded: 1,
    retried: 0,
    replayed: 0,
    withoutServer: 1,
  });
  // Measured 41 to 80 without 45 to 47, then the two runs over the bound.
  expect(figures(rows, "issue-a-answer", "all")).toEqual({
    count: 39,
    median: 63,
    p90: 79,
    max: OVER_BOUND,
  });
  // The joined run keeps its handler's 15 ms: 11 to 50 without the pending 16 and mismatched 17.
  expect(figures(rows, "issue-a-answer", "all", server)).toEqual({
    count: 38,
    median: 31.5,
    p90: 47,
    max: 50,
  });
  // The joined run keeps its request's 20 ms, and the pending request reads as the bound.
  expect(figures(rows, "issue-a-answer", "all", "Browser request")).toEqual({
    count: 39,
    median: 37,
    p90: 53,
    max: OVER_BOUND,
  });
  for (const [part, count, over] of [
    ["Whole step", 19, 2],
    [server, 18, undefined],
    ["Browser request", 19, 1],
    // The bound marks still time the press itself.
    ["Event Timing duration", 19, undefined],
  ] as const) {
    expect(figures(rows, "issue-a-answer", "configured", part).count).toBe(count);
    expect(reportRow(rows, "issue-a-answer", "configured", part).overBound).toBe(over);
  }
  const markdown = renderReport(summary, [], []);
  expect(markdown).toContain(
    "Configured login Issue A answer ask, full selected window: 20 named marks, 17 with an observed draw, 0 with a draw estimate, 2 over the 15 s bound, 1 excluded. Counted runs that name a retry: 0, answered by a replay: 0, with no server part: 1. Missing, mismatched or duplicate evidence for a claimed timing ID gives no named timing, and neither does a retry answered with no timing ID and no replay. A mark over the bound whose request had not answered by then needs no request log line, and its browser request reads as press to the 15 s bound."
  );
  expect(timingRow(markdown, "Issue A answer ask", "Whole step", "All people")).toContain(
    "| 39 | 63 | 79 | over 15 s | RUM dispatch.issue.answer: press to visible result or to the 15 s bound, joined to its exact request log line unless its request had not answered by the bound or was answered by a replay with no timing ID · Ranked sample: rum:issue-a-answer-39, request:press-issue-a-answer-39 · Runs over the 15 s bound: 2. |"
  );
  expect(
    timingRow(markdown, "Issue A answer ask", "Browser request", "Configured login")
  ).toEndWith(
    "| 19 | — | — | — | RUM: the answering attempt's request start through response body, or press to the 15 s bound for a request that had not answered by then · Runs over the 15 s bound: 1. | — |"
  );
  checkRecord(markdown);
});

test("an Inbox open over the bound adds a request sample only for a read still out", () => {
  const input = allSteps();
  const requestless = inboxOpen("open-requestless", {
    over_bound_ms: PRESS_LIMIT_MS,
    press_to_mark_ms: 15_001,
    event_duration_ms: 9,
  });
  const pending = inboxOpen("open-pending", {
    over_bound_ms: PRESS_LIMIT_MS,
    press_to_mark_ms: 15_002,
    request_pending: true,
    request_route: ROUTES.ask,
  });
  // A measured draw estimate: its row holds no run over the bound and says so.
  const estimate = inboxOpen("open-estimate", {
    duration_ms: 30,
    press_to_mark_ms: 30,
    render_source: "frame_bound",
    render_bound_ms: 16,
  });
  expect(requestless).toMatchObject({ overBound: true, requestlessInbox: true });
  expect(pending).toMatchObject({ overBound: true, requestPending: true });
  const { rows, coverage } = makeReport({
    ...input,
    marks: [...input.marks, requestless, pending, estimate],
  });
  // Measured 21 to 40, then the two runs over the bound.
  expect(figures(rows, "inbox-open", "configured")).toEqual({
    count: 22,
    median: 31.5,
    p90: 40,
    max: OVER_BOUND,
  });
  for (const [part, count, over] of [
    ["Whole step", 22, 2],
    ["Browser request", 21, 1],
    [`Server GET ${ROUTES.ask}`, 20, undefined],
    ["Event Timing duration", 21, undefined],
  ] as const) {
    expect(figures(rows, "inbox-open", "configured", part).count).toBe(count);
    expect(reportRow(rows, "inbox-open", "configured", part).overBound).toBe(over);
  }
  expect(figures(rows, "inbox-open", "configured", "Browser request").max).toBe(OVER_BOUND);
  for (const [part, source] of [
    [
      "Whole step",
      "RUM dispatch.inbox.open: press to visible result or to the 15 s bound, with an exact request log line when a claimed request answered before the bound with a timing ID",
    ],
    [
      "Draw estimate",
      "RUM dispatch.inbox.open: press to visible result, with an exact request log line when a claimed request answered with a timing ID",
    ],
    [
      "Browser request",
      "RUM: the answering attempt's request start through response body, or press to the 15 s bound for a request that had not answered by then",
    ],
  ] as const) {
    expect(reportRow(rows, "inbox-open", "configured", part).source).toBe(source);
  }
  expect(reportRow(rows, "inbox-open", "configured", "Draw estimate").overBound).toBeUndefined();
  // The requestless opens and the read still out at the bound have no server part.
  expect(coverage.namedPresses?.configured.steps["inbox-open"]).toEqual({
    marks: 23,
    observed: 20,
    bounded: 1,
    overBound: 2,
    excluded: 0,
    retried: 0,
    replayed: 0,
    withoutServer: 3,
  });
});

test("a mark that names the bound beside a draw, or names another bound, gives no timing", () => {
  const input = allSteps();
  const draw = { duration_ms: 41, render_source: "element" };
  const firstScreen = (id: string, context: Record<string, unknown>) =>
    required(
      projectMark(
        markEnvelope(id, window.from + 100, "dispatch.first-screen", "/", login, context),
        scope
      )
    );
  const malformed = [
    firstScreen("first-with-draw", { over_bound_ms: PRESS_LIMIT_MS, ...draw }),
    firstScreen("first-other-bound", { over_bound_ms: 14_999 }),
    inboxOpen("open-with-draw", { over_bound_ms: PRESS_LIMIT_MS, press_to_mark_ms: 41, ...draw }),
    inboxOpen("open-other-bound", { over_bound_ms: 30_000, press_to_mark_ms: 30_001 }),
  ];
  for (const mark of malformed) {
    expect(mark).toMatchObject({ elapsed: undefined, render: undefined });
    expect(mark.overBound).toBeUndefined();
  }
  const { rows, coverage } = makeReport({ ...input, marks: [...input.marks, ...malformed] });
  expect(figures(rows, "inbox-first", "configured")).toEqual({
    count: 20,
    median: 20.5,
    p90: 28,
    max: 30,
  });
  expect(figures(rows, "inbox-open", "configured")).toEqual({
    count: 20,
    median: 30.5,
    p90: 38,
    max: 40,
  });
  expect(coverage.namedPresses?.configured.steps["inbox-open"]).toEqual({
    marks: 22,
    observed: 20,
    bounded: 0,
    overBound: 0,
    excluded: 2,
    retried: 0,
    replayed: 0,
    withoutServer: 0,
  });
});

test("the record check reads figures and counts over the bound, and a record without them", () => {
  const plain = renderReport(makeReport(allSteps()), [], []);
  checkRecord(plain.replaceAll(/ · Runs over the 15 s bound: \d+\./g, ""));
  const markdown = renderReport(makeReport(inboxFirstOverBound([3, 7])), [], []);
  checkRecord(markdown);
  const row = timingRow(markdown, "Inbox first screen", "Whole step", "Configured login");
  const quiet = timingRow(markdown, "Issue A first screen", "Whole step", "Configured login");
  expect(quiet).toContain("| 20 | 40.5 | 48 | 50 |");
  for (const [from, to, error] of [
    [
      row,
      row.replace("| over 15 s |", "| 31 |"),
      "Inbox first screen: the maximum disagrees with 2 runs over the 15 s bound.",
    ],
    [
      row,
      row.replace(" · Runs over the 15 s bound: 2.", ""),
      "Inbox first screen: the maximum disagrees with 0 runs over the 15 s bound.",
    ],
    [
      row,
      row.replace("bound: 2.", "bound: 21."),
      "Inbox first screen: invalid count of runs over the 15 s bound.",
    ],
    [
      row,
      row.replace("| 22.5 | 30 |", "| over 15 s | 30 |"),
      "Inbox first screen: invalid timing figures.",
    ],
    [
      quiet,
      quiet.replace("| 48 | 50 |", "| 48 | over 15 s |"),
      "Issue A first screen: the maximum disagrees with 0 runs over the 15 s bound.",
    ],
  ] as const) {
    expect(to).not.toBe(from);
    expect(() => checkRecord(markdown.replace(from, to))).toThrow(error);
  }
});

test("the record check refuses a figure whose kind disagrees with the count over the bound, and a count that is malformed or on a row that holds no run over the bound", () => {
  const markdown = renderReport(halfOverBound(), [], []);
  const row = timingRow(markdown, "Inbox first screen", "Whole step", "Configured login");
  const quiet = timingRow(markdown, "Issue A first screen", "Whole step", "Configured login");
  const delivery = timingRow(markdown, "Message delivery", "Whole step", "Configured login");
  expect(row).toContain("| 20 | at least 7514.5 ms | over 15 s | over 15 s |");
  expect(quiet).toEndWith(" · Runs over the 15 s bound: 0. | — |");
  for (const [from, to, error] of [
    // With 9 runs over the bound neither middle run of 20 is one, and with 11 both are.
    [
      row,
      row.replace("bound: 10.", "bound: 9."),
      "Inbox first screen: the median disagrees with 9 runs over the 15 s bound.",
    ],
    [
      row,
      row.replace("bound: 10.", "bound: 11."),
      "Inbox first screen: the median disagrees with 11 runs over the 15 s bound.",
    ],
    [
      row,
      row.replace("| at least 7514.5 ms |", "| at least 15000 ms |"),
      "Inbox first screen: invalid timing figures.",
    ],
    // Rank 18 of 20 holds a run over the bound.
    [
      row,
      row.replace("| over 15 s | over 15 s |", "| 7600 | over 15 s |"),
      "Inbox first screen: the p90 disagrees with 10 runs over the 15 s bound.",
    ],
    [
      quiet,
      quiet.replace("bound: 0.", "bound: -1."),
      "Issue A first screen: invalid count of runs over the 15 s bound.",
    ],
    [
      quiet,
      quiet.replace("bound: 0.", "bound: 2.5."),
      "Issue A first screen: invalid count of runs over the 15 s bound.",
    ],
    [
      delivery,
      delivery.replace(/ \| — \|$/, " · Runs over the 15 s bound: 0. | — |"),
      "Message delivery: the Whole step row cannot hold runs over the 15 s bound.",
    ],
  ] as const) {
    expect(to).not.toBe(from);
    expect(() => checkRecord(markdown.replace(from, to))).toThrow(error);
  }
});
