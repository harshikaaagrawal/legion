import { expect, test } from "bun:test";
import { join } from "node:path";
import {
  DAY,
  type Mark,
  projectMark,
  ROUTES,
  stamp,
} from "../../scripts/expert-path/expert-path-inputs";
import { checkRecord, renderReport } from "../../scripts/expert-path/expert-path-record";
import { makeReport } from "../../scripts/expert-path/expert-path-report";
import {
  allSteps,
  build,
  cli,
  deliveryParts,
  deliveryRow,
  dirs,
  figures,
  firstScreens,
  login,
  markEnvelope,
  NO_EXTERNAL_IO,
  readFlags,
  requestText,
  required,
  scope,
  timingRow,
  window,
  withoutDeliverySplits,
} from "./expert-path-timing-fixtures";

test("first screens, delivery and display give the hand-counted median, nearest-rank p90 and maximum", () => {
  const { rows } = makeReport(allSteps());
  const expected = [
    ...firstScreens.map(([step, , , , offset]) => [step, offset] as const),
    ["delivery", 70],
    ["display", 20],
  ] as const;
  for (const [step, offset] of expected) {
    expect(figures(rows, step, "configured")).toEqual({
      count: 20,
      median: offset + 10.5,
      p90: offset + 18,
      max: offset + 20,
    });
    expect(figures(rows, step, "all")).toEqual({
      count: 40,
      median: offset + 20.5,
      p90: offset + 36,
      max: offset + 40,
    });
  }
});

test("a slow p90 refuses output and names the step without reviewed evidence", () => {
  const input = allSteps();
  input.marks = input.marks.map((mark) =>
    mark.name === "dispatch.inbox.open" ? { ...mark, elapsed: 201, pressToMark: 201 } : mark
  );
  expect(() => makeReport(input)).toThrow(
    /Inbox open row: p90 exceeds 200 ms without a reviewed cause/
  );
  const cause = "The browser trace identifies a long task before the result appears.";
  const reviewed = [
    {
      row: `inbox-open / Whole step / configured / ${build}`,
      sample: "rum:inbox-open-18,request:press-inbox-open-18",
      cause,
      evidence: "https://rum.example.test/trace/18",
    },
    {
      row: `inbox-open / Whole step / all / ${build}`,
      sample: "rum:inbox-open-36,request:press-inbox-open-36",
      cause,
      evidence: "https://rum.example.test/trace/36",
    },
  ] as const;
  expect(() =>
    makeReport({ ...input, reviewed: [{ ...reviewed[0], sample: "rum:older" }] })
  ).toThrow(/Inbox open row: p90 exceeds 200 ms without a reviewed cause/);
  const linked = new Set<string>();
  const sources = {
    ...input.sources,
    rum: (mark: Mark) => ({
      id: `rum:${mark.id}`,
      url: () => {
        linked.add(mark.id);
        return `https://rum.example.test/mark/${mark.id}`;
      },
    }),
  };
  const markdown = renderReport(makeReport({ ...input, reviewed, sources }), [], []);
  expect(markdown).toContain("https://rum.example.test/trace/18");
  expect(markdown).toContain(
    "[rum:inbox-open-18](<https://rum.example.test/mark/inbox-open-18>), request:press-inbox-open-18"
  );
  expect(linked.has("inbox-open-1")).toBeFalse();
  checkRecord(markdown);
});

test("the current historical validator requires named press rows, enough events and linked causes", () => {
  const input = allSteps();
  const markdown = renderReport(makeReport({ ...input, build: undefined, marks: [] }), [], []);
  const canonical = (text: string) =>
    text
      .split("\n")
      .map((line) =>
        line.startsWith("|")
          ? line.replaceAll(/\s*\|\s*/g, "|").replaceAll(/\(<([^<>\n]+)>\)/g, "($1)")
          : line
      )
      .join("\n");
  const answer = "Issue A answer ask";
  const whole = timingRow(markdown, answer, "Whole step", "Configured login");
  const server = timingRow(markdown, answer, `Server POST ${ROUTES.askAnswer}`, "Configured login");
  const values = "| 20 | 20.5 | 28 | 30 |";
  expect(server).toContain(values);
  const slow = server.replace(values, "| 20 | 20.5 | 201 | 202 |");
  const cause = "A profile shows the request waiting for a database connection.";
  const linked = slow.replace(
    /\| — \|$/,
    `| ${cause} [Reviewed evidence](<https://logs.example.test/request>) |`
  );
  checkRecord(canonical(markdown.replace(server, linked)));
  for (const [invalid, error] of [
    [markdown.replace(`${whole}\n`, ""), `${answer}: missing timing row`],
    [markdown.replace(`${server}\n`, ""), `${answer}: missing Server POST ${ROUTES.askAnswer}`],
    [
      markdown.replace(server, server.replace(values, "| 19 | 20.5 | 28 | 30 |")),
      `${answer}: 19 events cannot give figures`,
    ],
    [markdown.replace(server, slow), `${answer}: p90 exceeds 200 ms without a reviewed cause`],
    [markdown.replace("Timing report format: 4.\n\n", ""), "Unsupported timing report format."],
    [
      markdown.replace(whole, whole.replace(answer, "Unknown timing step")),
      "Timing table: invalid row.",
    ],
    [
      markdown.replace(
        "Timing report format: 4.",
        "Timing report format: 4.\nTiming report format: 4."
      ),
      "Unsupported timing report format.",
    ],
    [
      markdown.replace(server, server.replace(ROUTES.askAnswer, ROUTES.issueComments)),
      `${answer}: invalid timing part.`,
    ],
  ] as const) {
    expect(() => checkRecord(canonical(invalid))).toThrow(error);
  }
  for (const [title, route] of [
    ["Issue A answer ask", ROUTES.askAnswer],
    ["Issue A post comment", ROUTES.issueComments],
    ["Issue B answer ask", ROUTES.askAnswer],
    ["Issue B post comment", ROUTES.issueComments],
  ] as const) {
    for (const cohort of ["Configured login", "All people"]) {
      for (const [part, error] of [
        ["Whole step", `${title}: missing timing row for ${cohort}.`],
        [`Server POST ${route}`, `${title}: missing Server POST ${route} row for ${cohort}.`],
      ] as const) {
        const row = timingRow(markdown, title, part, cohort);
        expect(() => checkRecord(canonical(markdown.replace(`${row}\n`, "")))).toThrow(error);
      }
    }
  }
});

test("the actual reader refuses a slow request p90 before it prints Markdown", async () => {
  const local = join(dirs(), "slow.log");
  const lines = Array.from({ length: 20 }, (_, i) =>
    requestText(i + 1).replace(`elapsed_ms=${i + 1} `, `elapsed_ms=${2501 + i} `)
  );
  await Bun.write(local, lines.join("\n"));
  const run = await cli([...readFlags, "--log-file", local]);
  expect(run.status).toBe(2);
  expect(run.stderr).toContain("Inbox first screen: p90 exceeds 2500 ms without a reviewed cause");
  expect(run.stdout).toBe("");
});

test("the report validator requires every split row and keeps the below-20 and cause checks", async () => {
  const input = allSteps();
  const use = input.marks.filter((mark) => mark.id !== "inbox-open-20");
  const summary = makeReport({ ...input, marks: use });
  expect(figures(summary.rows, "inbox-open", "configured")).toEqual({
    count: 19,
    median: undefined,
    p90: undefined,
    max: undefined,
  });
  expect(figures(summary.rows, "inbox-open", "all").count).toBe(39);
  const markdown = renderReport(summary, [], []);
  const good = timingRow(markdown, "Inbox open row", "Whole step", "Configured login");
  expect(good).toContain("| 19 | — | — | — |");
  const numbered = markdown.replace(good, good.replace("| 19 | — | — | — |", "| 19 | 1 | 2 | 3 |"));
  const slow = markdown.replace(good, good.replace("| 19 | — | — | — |", "| 20 | 1 | 201 | 202 |"));
  const missing = markdown.replace(`${good}\n`, "");
  const split = deliveryRow(markdown, deliveryParts[2], "All people");
  const missingSplit = markdown.replace(`${split}\n`, "");
  const directory = dirs();
  const offline = join(directory, "no-external-io.js");
  await Bun.write(offline, NO_EXTERNAL_IO);
  const cases = [
    [markdown, ""],
    [missingSplit, "missing Stream store to estimated plugin receipt row for All people"],
    [withoutDeliverySplits(markdown), "missing Send request entry to accept request entry row"],
    [numbered, "Inbox open row: 19 events cannot give figures"],
    [slow, "Inbox open row: p90 exceeds 200 ms without a reviewed cause"],
    [missing, "Inbox open row: missing timing row"],
    [markdown.replace("Timing report format: 4.\n\n", ""), "Unsupported timing report format."],
  ] as const;
  for (const [i, [content, error]] of cases.entries()) {
    const path = join(directory, `record-${i}.md`);
    await Bun.write(path, content);
    const run = await cli(["--check-record", path], undefined, offline);
    expect(run.status).toBe(error ? 2 : 0);
    if (error) {
      expect(run.stderr).toContain(error);
      expect(run.stdout).toBe("");
    } else expect(run.stdout).toContain("passes validation");
  }
});

test("post-roll windows widen for each cohort and reject a differently cased asset", () => {
  const input = allSteps();
  const raw = markEnvelope("wrong-build", window.from + 100, "dispatch.inbox.open", "/", login, {
    web_build: build.toLowerCase(),
    duration_ms: 1,
    render_source: "element",
  });
  expect(projectMark(raw, scope)).toBeUndefined();
  const mark = required(input.marks.find((row) => row.id === "inbox-open-20"));
  const marks = input.marks.map((row) => (row === mark ? { ...row, at: row.at + DAY } : row));
  const requests = input.requests.map((row) =>
    row.requestId === mark.requestId
      ? { ...row, at: row.at + DAY, handlerTime: stamp(row.at + DAY) }
      : row
  );
  const { rows } = makeReport({
    ...input,
    marks,
    requests,
    window: { ...window, to: window.to + 2 * DAY },
  });
  const part = rows.filter((row) => row.step === "inbox-open" && row.part === "Whole step");
  expect(part.map(({ cohort, count, window }) => [cohort, count, window.to])).toEqual([
    ["configured", 20, window.to + DAY],
    ["all", 39, window.to],
  ]);
});
