import { PRESS_LIMIT_MS } from "../../web/src/lib/timing-contract";
import { stamp, TimingError, timestamp } from "./expert-path-inputs";
import {
  BOUND,
  BUILD_UNKNOWN,
  COHORTS,
  type Cohort,
  type Coverage,
  DATABASE_PART,
  DELIVERY_SPLIT_PARTS,
  DISPLAY_PARTS,
  DRAW_BOUND_PART,
  type Figure,
  figureRank,
  holdsBoundRuns,
  MINIMUM,
  OVER_BOUND,
  PRESS_REQUEST_PART,
  PRESS_SERVER_PARTS,
  PRESS_STEPS,
  PRESS_TIMING_FIELDS,
  PRIMARY,
  REQUEST_PARTS,
  type ReportRow,
  type ReviewedCause,
  rowKey,
  SEND_PARTS,
  STEP_IDS,
  STEPS,
  type Step,
  type Summary,
  TURN_PART,
} from "./expert-path-schema";

// The cell of a figure at a rank a run over the bound holds, the cell of a median at least a
// number of milliseconds, and the phrase that counts runs over the bound.
const OVER_BOUND_CELL = `over ${BOUND}`;
const NUMBER = String.raw`(?:\d+\.?\d*|\.\d+)(?:e[+-]?\d+)?`;
const NUMBER_CELL = new RegExp(`^${NUMBER}$`);
const AT_LEAST_CELL = new RegExp(`^at least (${NUMBER}) ms$`);
const BOUND_RUNS = `Runs over the ${BOUND} bound:`;
const BOUND_RUNS_PATTERN = new RegExp(` · ${BOUND_RUNS} (\\d+)\\.$`);
const PENDING_PRESS_NOTE = `A mark over the bound whose request had not answered by then needs no request log line, and its browser request reads as press to the ${BOUND} bound.`;
const CLAIMED_PRESS_NOTE =
  "Missing, mismatched or duplicate evidence for a claimed timing ID gives no named timing, and neither does a retry answered with no timing ID and no replay.";
const PRESS_RUNS_NOTE = `In the named press notes, a counted run is a mark that was not excluded. A run that names a retry names more than one request attempt: its whole step runs from the original press, and its browser request and server part are those of the attempt that answered. A mark at the ${BOUND} bound names no attempt count, so it never counts as a retry. A run answered by a replay with no timing ID counts its whole step and its browser request, and has no server part. The runs with no server part are requestless Inbox opens, requests still out at the bound, and replays with no timing ID. One run can be in more than one of these counts, and each is also one of the observed, estimated or over-the-bound marks.`;

export function md(value: string): string {
  return value
    .replaceAll(/\r?\n/g, " ")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll("|", "&#124;")
    .replaceAll(/[[\]`\\]/g, "\\$&");
}

export function validEvidence(url: string): boolean {
  if (!/^https:\/\/[!-~]+$/.test(url) || /[<>|`\\]/.test(url)) return false;
  try {
    const address = new URL(url);
    return (
      address.hostname !== "" &&
      address.username === "" &&
      address.password === "" &&
      ![...address.searchParams.keys()].some((name) =>
        /key|secret|token|password|credential|authorization/i.test(name)
      )
    );
  } catch {
    return false;
  }
}

function validCause(cause: string, evidence: string): boolean {
  return cause.trim().length > 0 && !/[\r\n]/.test(cause) && validEvidence(evidence);
}

export function formatReviewedCause({ cause, evidence }: ReviewedCause): string | undefined {
  if (!validCause(cause, evidence)) return;
  return `${md(cause)} [Reviewed evidence](<${evidence}>)`;
}

function cohortLabel(cohort: Cohort): string {
  return cohort === "configured" ? "Configured login" : "All people";
}

function formatRowSource(row: ReportRow): string {
  let source = row.source;
  if (row.requestCoverage !== undefined) {
    const { database, pool } = row.requestCoverage;
    source += ` · Database time present in ${database} of ${row.count}. Pool wait present in ${pool} of ${row.count}.`;
  }
  if (row.rankedSample !== undefined) {
    source += ` · Ranked sample: ${row.rankedSample
      .map(({ id, url }) => (url === undefined ? id : `[${md(id)}](<${url}>)`))
      .join(", ")}`;
  }
  if (row.overBound !== undefined) source += ` · ${BOUND_RUNS} ${row.overBound}.`;
  return source;
}

function formatCoverage(coverage: Coverage): string[] {
  const notes: string[] = [
    "A monitoring batch the browser accepts on page exit can still be lost depending on how you leave, and the production loss rate is unmeasured.",
  ];
  const { historicalAskAnswers, deliveryLogs, journal, transcript, transcriptHosts } = coverage;
  if (historicalAskAnswers !== undefined) {
    const attributionLimit = historicalAskAnswers.listsRead
      ? "An ask outside the two lists, including a missing or deleted ask, cannot be assigned to either issue. The lists cannot prove which view or press sent a request."
      : "No issue ask lists were read; no answer request can be attributed to either issue.";
    for (const cohort of COHORTS) {
      notes.push(
        `${cohortLabel(cohort)} historical ask answers without a join to either selected issue: ${historicalAskAnswers.counts[cohort].unassigned}. ${attributionLimit}`
      );
    }
  }
  for (const cohort of COHORTS) {
    const count = deliveryLogs[cohort];
    notes.push(
      `${cohortLabel(cohort)} delivery logs: ${count.pairs} matched Send and committed accept pairs. Accept timing absent (both fields): ${count.missingTiming}. Malformed or partial accept timing: ${count.malformedTiming}. Inconsistent timing order: ${count.badOrder}. Missing Send envelope ID: ${count.noEnvelope}. Listener evidence missing for the exact envelope: ${count.missingListener}. Listener target session unmatched: ${count.unmatchedListener}. Ambiguous listener evidence: ${count.ambiguousListener}. Counts can overlap.`
    );
  }
  for (const cohort of COHORTS) {
    const event = journal[cohort];
    const turn = transcript[cohort];
    const label = cohortLabel(cohort);
    notes.push(
      `${label} journal: ${event.sends} person-direct sends. Accepted: ${event.accepted}. At least 60 s without a first-attempt user-turn acceptance in the observed journal: ${event.censored}. Not observed for 60 s: ${event.notObserved}. Unknown attempt 1 mode: ${event.unknownMode}. BTW: ${event.btw}. Conflicting receipts or accepts: ${event.conflicting}. Later attempts or late accepts (may overlap): ${event.late}.`,
      `${label} transcript: matched ${turn.matched}, ambiguous ${turn.ambiguous}, unmatched ${turn.unmatched}, stale ${turn.stale}, coverage unknown ${turn.unknown}. Normal user-turn elapsed time is a session-and-time estimate, not verified delivery of a specific message. No accepted turn is inferred from a missing row.`
    );
  }
  if (transcriptHosts !== undefined) {
    const { stale, unknown, warnedStale, unknownWarning } = transcriptHosts;
    notes.push(
      `Transcript hosts over 30 minutes behind at the window's end: ${[...stale].sort().join(", ") || "none among observed hosts"}. Hosts with no recorded load or unknown coverage: ${[...unknown].sort().join(", ") || "none named"}. A session with no metadata row has unknown coverage.${unknownWarning ? " The tool gave an unrecognized freshness warning. The report excludes unverified matches." : ""}`
    );
    if (warnedStale && warnedStale.size > 0) {
      notes.push(
        `At read time tq warned of stale loads from: ${[...warnedStale].sort().join(", ")}. A later stale warning does not remove a match if the host loaded the earlier candidate row.`
      );
    }
  }
  const { namedPresses, send, display } = coverage;
  if (namedPresses !== undefined) {
    for (const cohort of COHORTS) {
      const { steps, unassigned } = namedPresses[cohort];
      for (const step of PRESS_STEPS) {
        const { marks, observed, bounded, overBound, excluded, retried, replayed, withoutServer } =
          steps[step];
        const evidence =
          step === "inbox-open"
            ? `Marks with no request claim contribute browser timing only. ${CLAIMED_PRESS_NOTE} An open whose result stays out of view until the bound, such as a decision block's card below the fold, counts as a run over the bound, since a measured open ends only at a visible draw of its result.`
            : CLAIMED_PRESS_NOTE;
        notes.push(
          `${cohortLabel(cohort)} ${STEPS[step].title}, full selected window: ${marks} named marks, ${observed} with an observed draw, ${bounded} with a draw estimate, ${overBound} over the ${BOUND} bound, ${excluded} excluded. Counted runs that name a retry: ${retried}, answered by a replay: ${replayed}, with no server part: ${withoutServer}. ${evidence} ${PENDING_PRESS_NOTE}`
        );
      }
      notes.push(
        `${cohortLabel(cohort)} issue press marks without a selected issue: ${unassigned}. No issue page receives these marks.`
      );
    }
    notes.push(PRESS_RUNS_NOTE);
  }
  if (send !== undefined) {
    notes.push(
      `RUM Send marks with multiple HTTP attempts: ${send.all.multipleAttempts}. No timing uses these marks because the answer does not identify the attempt that wrote the message. Other RUM Send marks excluded from the session-and-time estimate: ${send.all.unmatched}. The message ID, login, session, build and timestamp order must agree. A duplicated ID is not a match.`
    );
  }
  if (display !== undefined) {
    for (const cohort of COHORTS) {
      const count = display[cohort];
      notes.push(
        `${cohortLabel(cohort)} display: missing publish ${count.missingPublish}, missing relay ${count.missingRelay}, missing round trip ${count.missingRoundTrip}, invalid timing ${count.invalid}, unrecognized missing-mark reason ${count.unrecognized}. Clock skew between the host and Dispatch is unknown. No time uses the frame's conversation timestamp.`
      );
    }
  }
  return notes;
}

function partAllowed(step: Step, part: string): boolean {
  if (part === PRIMARY) return true;
  const pressParts: Readonly<Partial<Record<Step, Readonly<Record<string, string>>>>> =
    PRESS_SERVER_PARTS;
  const serverParts = pressParts[step];
  if (serverParts !== undefined) {
    return (
      part === DRAW_BOUND_PART ||
      part === PRESS_REQUEST_PART ||
      Object.hasOwn(PRESS_TIMING_FIELDS, part) ||
      Object.values(serverParts).includes(part)
    );
  }
  if (step === "delivery") {
    return (
      DELIVERY_SPLIT_PARTS.has(part) ||
      part === DATABASE_PART ||
      part === TURN_PART ||
      Object.values(SEND_PARTS).some((label) => label === part)
    );
  }
  if (step === "display") {
    return part === DRAW_BOUND_PART || Object.values(DISPLAY_PARTS).some((label) => label === part);
  }
  return (
    (step.endsWith("-first") && part === DRAW_BOUND_PART) ||
    Object.values(REQUEST_PARTS).some(([firstStep, label]) => firstStep === step && label === part)
  );
}

// A median at least a value is the mean of a measured lower middle run and the bound, read so only
// while that mean stays below the bound, so it lies from half the bound to below the bound. No
// other figure is one.
function validFigure(figure: Figure, median: boolean): boolean {
  if (figure === OVER_BOUND) return true;
  if (typeof figure === "number") return Number.isFinite(figure);
  return median && figure.atLeast >= PRESS_LIMIT_MS / 2 && figure.atLeast < PRESS_LIMIT_MS;
}

function requiredBuildRows(
  keys: ReadonlySet<string>,
  step: Step,
  part: string,
  builds: Iterable<string>
): void {
  for (const cohort of COHORTS) {
    for (const build of builds) {
      if (!keys.has(rowKey({ step, part, cohort, build }))) {
        throw new TimingError(
          `${STEPS[step].title}: missing ${part} row for ${cohortLabel(cohort)}.`
        );
      }
    }
  }
}

export function validateRows(rows: readonly ReportRow[]): void {
  const keys = new Set<string>();
  const splitBuilds = new Set<string>();
  for (const row of rows) {
    const { title: name, target } = STEPS[row.step];
    if (!partAllowed(row.step, row.part)) {
      throw new TimingError(`${name}: invalid timing part.`);
    }
    const key = rowKey(row);
    if (keys.has(key)) throw new TimingError(`${name}: duplicate timing row.`);
    keys.add(key);
    if (row.step === "delivery" && DELIVERY_SPLIT_PARTS.has(row.part)) splitBuilds.add(row.build);
    if (
      !Number.isSafeInteger(row.count) ||
      row.count < 0 ||
      !Number.isFinite(row.window.from) ||
      !Number.isFinite(row.window.to) ||
      row.window.from >= row.window.to ||
      !row.source.trim() ||
      !row.part.trim() ||
      !row.build.trim()
    )
      throw new TimingError(`${name}: invalid count, window or source.`);
    const overBound = row.overBound ?? 0;
    if (!Number.isSafeInteger(overBound) || overBound < 0 || overBound > row.count)
      throw new TimingError(`${name}: invalid count of runs over the ${BOUND} bound.`);
    const { median, p90, max } = row;
    const any = median !== undefined || p90 !== undefined || max !== undefined;
    if (any && row.count < MINIMUM)
      throw new TimingError(
        `${name}: ${row.count} events cannot give figures. At least ${MINIMUM} are required.`
      );
    if (!any && row.count >= MINIMUM)
      throw new TimingError(`${name}: figures are missing for ${row.count} events.`);
    if (any) {
      // A figure over the bound ranks above every number, and a median at least a value ranks
      // with that value.
      if (
        median === undefined ||
        p90 === undefined ||
        max === undefined ||
        !validFigure(median, true) ||
        !validFigure(p90, false) ||
        !validFigure(max, false) ||
        figureRank(median) < 0 ||
        figureRank(p90) < figureRank(median) ||
        figureRank(max) < figureRank(p90)
      )
        throw new TimingError(`${name}: invalid timing figures.`);
      // Sorted ascending with the runs over the bound on top, the run at index `i` is over the
      // bound exactly when `i >= count - overBound`. Only the upper middle run over the bound
      // allows either median kind: its measured lower middle run, or that run's mean with the
      // bound, can also reach the bound.
      const over = (i: number) => i >= row.count - overBound;
      for (const [label, figure, kind] of [
        [
          "median",
          median,
          over(Math.floor((row.count - 1) / 2))
            ? "over"
            : over(Math.floor(row.count / 2))
              ? "at least"
              : "number",
        ],
        ["p90", p90, over(Math.ceil(0.9 * row.count) - 1) ? "over" : "number"],
        ["maximum", max, over(row.count - 1) ? "over" : "number"],
      ] as const) {
        const actual =
          figure === OVER_BOUND ? "over" : typeof figure === "number" ? "number" : "at least";
        if (actual !== kind && !(label === "median" && kind === "at least" && actual === "over"))
          throw new TimingError(
            `${name}: the ${label} disagrees with ${overBound} runs over the ${BOUND} bound.`
          );
      }
    }
    if (p90 !== undefined && figureRank(p90) > target) {
      const cause = /^(\S.*?) \[Reviewed evidence\]\((?:<([^<>\s]+)>|([^<>\s]+))\)$/.exec(
        row.cause ?? ""
      );
      const url = cause?.[2] ?? cause?.[3];
      if (!cause?.[1] || !url || !validCause(cause[1], url)) {
        throw new TimingError(
          `${name}: p90 exceeds ${target} ms without a reviewed cause and evidence link.`
        );
      }
    }
  }
  for (const step of STEP_IDS) {
    for (const cohort of COHORTS) {
      const whole = rows.filter(
        (row) => row.step === step && row.part === PRIMARY && row.cohort === cohort
      );
      if (whole.length !== 1) {
        throw new TimingError(
          `${STEPS[step].title}: ${whole.length === 0 ? "missing" : "duplicate"} timing row for ${cohortLabel(cohort)}.`
        );
      }
    }
  }
  const requiredParts = [
    ...Object.values(REQUEST_PARTS),
    ["delivery", DATABASE_PART],
    ["delivery", TURN_PART],
  ] as const;
  for (const [step, part] of requiredParts) {
    for (const cohort of COHORTS) {
      if (!rows.some((row) => row.step === step && row.part === part && row.cohort === cohort)) {
        throw new TimingError(
          `${STEPS[step].title}: missing ${part} row for ${cohortLabel(cohort)}.`
        );
      }
    }
  }
  for (const step of PRESS_STEPS) {
    for (const part of Object.values(PRESS_SERVER_PARTS[step])) {
      const builds = new Set(
        rows.filter((row) => row.step === step && row.part === part).map((row) => row.build)
      );
      if (builds.size === 0) {
        throw new TimingError(`${STEPS[step].title}: missing ${part} row.`);
      }
      requiredBuildRows(keys, step, part, builds);
    }
  }
  for (const part of DELIVERY_SPLIT_PARTS) {
    requiredBuildRows(
      keys,
      "delivery",
      part,
      splitBuilds.size === 0 ? [BUILD_UNKNOWN] : splitBuilds
    );
  }
}

const FORMAT_PREFIX = "Timing report format:";
const FORMAT = `${FORMAT_PREFIX} 4.`;
const HEADER =
  "| Step | Part | Cohort | Browser asset | UTC window (end exclusive) | Count | Median (ms) | p90 (ms) | Max (ms) | Source | Cause |";
const DASH = "—";

export function renderReport(
  summary: Summary,
  context: readonly string[],
  queries: readonly string[]
): string {
  validateRows(summary.rows);
  const lines = [
    "# Dispatch expert-path timing",
    "",
    FORMAT,
    "",
    ...context,
    "",
    `The median averages the two middle values for an even count. The p90 is the value at rank ceil(0.9 × count). A run over the ${BOUND} bound is an event of its step and ranks above every measured run. A figure on such a run reads "${OVER_BOUND_CELL}". The median reads "${OVER_BOUND_CELL}" when its middle run is over the bound, and for an even count when both middle runs are. When only the upper middle run of an even count is over the bound, the median is unknown but at least the mean of the measured lower middle run and ${BOUND}. It reads "${OVER_BOUND_CELL}" when that mean is at least ${BOUND}, and otherwise "at least N ms", where N is that mean. A count below 20 gives no timing figures. An endpoint timing without a browser join is not first-screen or press-to-result time. Draw estimates stay separate from native paints and can fall before or after paint. Draw estimate width is the interval between animation callbacks. It does not bound the paint time or measure the estimate's error. Browser request, server and Event Timing intervals can overlap. Do not add them.`,
    "",
    HEADER,
    `|${" --- |".repeat(11)}`,
  ];
  for (const row of summary.rows) {
    lines.push(
      `| ${[
        STEPS[row.step].title,
        row.part,
        cohortLabel(row.cohort),
        row.build,
        `${stamp(row.window.from)} to ${stamp(row.window.to)}`,
        row.count,
        ...[row.median, row.p90, row.max].map((figure) =>
          figure === OVER_BOUND
            ? OVER_BOUND_CELL
            : typeof figure === "object"
              ? `at least ${figure.atLeast} ms`
              : (figure ?? DASH)
        ),
        formatRowSource(row),
        row.cause ?? DASH,
      ].join(" | ")} |`
    );
  }
  lines.push(
    "",
    "## Coverage",
    "",
    ...formatCoverage(summary.coverage).map((note) => `- ${md(note)}`),
    "",
    "## Read-only source queries",
    "",
    ...queries,
    ""
  );
  return lines.join("\n");
}

// Read the same table that renderReport writes. The CLI uses this to check a published record.
export function checkRecord(markdown: string): void {
  const lines = markdown.split(/\r?\n/);
  const header = lines.findIndex(
    (line) => line.replaceAll(/\s*\|\s*/g, "|") === HEADER.replaceAll(/\s*\|\s*/g, "|")
  );
  if (header < 0) throw new TimingError("The record has no expert-path timing table.");
  const prelude = lines.slice(0, header);
  const markers = prelude
    .map((line) => line.trim())
    .filter((line) => line.startsWith(FORMAT_PREFIX));
  if (markers.length !== 1 || markers[0] !== FORMAT) {
    throw new TimingError("Unsupported timing report format.");
  }
  const rows: ReportRow[] = [];
  for (let i = header + 2; lines[i]?.trimStart().startsWith("|"); ++i) {
    const cells =
      lines[i]
        ?.split("|")
        .slice(1, -1)
        .map((value) => value.trim()) ?? [];
    const [title, part, label, build, span, n, median, p90, max, source, cause] = cells;
    const step = STEP_IDS.find((id) => STEPS[id].title === title);
    const cohort = COHORTS.find((id) => cohortLabel(id) === label);
    const [from, to] = span?.split(" to ").map(timestamp) ?? [];
    if (
      cells.length !== 11 ||
      step === undefined ||
      cohort === undefined ||
      from === undefined ||
      to === undefined ||
      part === undefined ||
      build === undefined ||
      source === undefined ||
      !/^\d+$/.test(n ?? "")
    ) {
      throw new TimingError(
        `${step === undefined ? "Timing table" : STEPS[step].title}: invalid row.`
      );
    }
    const figure = (cell: string | undefined): Figure | undefined => {
      if (cell === DASH) return undefined;
      if (cell === OVER_BOUND_CELL) return OVER_BOUND;
      const atLeast = AT_LEAST_CELL.exec(cell ?? "")?.[1];
      if (atLeast !== undefined) return { atLeast: Number(atLeast) };
      return NUMBER_CELL.test(cell ?? "") ? Number(cell) : NaN;
    };
    // Only a row that can hold runs over the bound counts them, as a whole number at the end of
    // its source. A row without the phrase counts none.
    const runs = BOUND_RUNS_PATTERN.exec(source)?.[1];
    if (source.includes(BOUND_RUNS)) {
      if (runs === undefined)
        throw new TimingError(
          `${STEPS[step].title}: invalid count of runs over the ${BOUND} bound.`
        );
      if (!holdsBoundRuns(step, part))
        throw new TimingError(
          `${STEPS[step].title}: the ${part} row cannot hold runs over the ${BOUND} bound.`
        );
    }
    rows.push({
      step,
      part,
      cohort,
      build,
      window: { from, to },
      count: Number(n),
      median: figure(median),
      p90: figure(p90),
      max: figure(max),
      overBound: runs === undefined ? undefined : Number(runs),
      source,
      cause: cause === DASH ? undefined : cause,
    });
  }
  validateRows(rows);
}
