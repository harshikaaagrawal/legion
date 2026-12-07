import { PRESS_LIMIT_MS, TIMING_MARK } from "../../web/src/lib/timing-contract";
import { collectDisplay, collectFirstScreens } from "./expert-path-browser";
import {
  collectDeliveryLogs,
  collectJournalDelivery,
  collectSend,
  matchDeliveryRequests,
} from "./expert-path-delivery";
import { DAY, inWindow, TimingError } from "./expert-path-inputs";
import {
  collectNamedPresses,
  collectRequestParts,
  ensurePressServerParts,
} from "./expert-path-presses";
import { formatReviewedCause, validateRows } from "./expert-path-record";
import {
  CLOCK_UNKNOWN,
  COHORTS,
  type Cohort,
  type Collect,
  figureRank,
  type HasPart,
  holdsBoundRuns,
  type Inputs,
  MINIMUM,
  OVER_BOUND,
  PRIMARY,
  REQUEST_TIMING,
  type ReportRow,
  rowKey,
  type Sample,
  STEP_IDS,
  STEPS,
  type Step,
  type Summary,
} from "./expert-path-schema";

interface Series {
  step: Step;
  part: string;
  build: string;
  samples: Sample[];
  window: Inputs["window"];
  source: string;
}

function missingStep(step: Step, withRum: boolean): string {
  if (step === "delivery")
    return withRum
      ? "No Send-to-turn session-and-time estimate with matching browser, request and event IDs"
      : `No historical browser-to-accept measurement. The ${TIMING_MARK.send} mark and the Send request's message_id link the press to the request. The accept log's envoy_stored_at and plugin_receipt_to_accept_ms time parts of delivery. The relayedAt stamp measures a stage of reply display, not browser-to-accept.`;
  if (step === "display")
    return withRum
      ? "No valid publish, relay, round-trip and element draw in a RUM action"
      : `No historical publish, relay or draw stamp. The ${TIMING_MARK.display} RUM action adds these parts`;
  if (step.endsWith("first"))
    return withRum
      ? `No exact element draw in a ${TIMING_MARK.firstScreen} action`
      : `No historical navigation-to-draw mark. The ${TIMING_MARK.firstScreen} RUM action adds it`;
  if (withRum && step === "inbox-open") return "No observed draw in a valid Inbox open RUM action";
  return withRum
    ? "No exact request join with an observed draw in the named RUM actions"
    : "No historical browser clock for the press, request or visible result. Named RUM actions add these measurements";
}

function summaryRow(
  series: Series,
  cohort: Cohort,
  input: Inputs
): { row: ReportRow; p90Sample?: Sample } {
  const samples = series.samples.filter(
    (sample) =>
      inWindow(sample.at, series.window) && (cohort === "all" || sample.login === input.login)
  );
  const { from, to } = series.window;
  let end = to;
  if (input.build !== undefined) {
    for (let day = from + DAY; day < to; day += DAY) {
      if (samples.filter((sample) => sample.at < day).length >= MINIMUM) {
        end = day;
        break;
      }
    }
  }
  // A run over the bound ranks above every measured one, whatever its `ms`.
  const sorted = (end === to ? samples : samples.filter((sample) => sample.at < end)).sort(
    (a, b) => {
      const order = (a.overBound ? 1 : 0) - (b.overBound ? 1 : 0) || a.ms - b.ms || a.at - b.at;
      if (order) return order;
      const aRef = Array.isArray(a.evidence) ? a.evidence[0] : a.evidence;
      const bRef = Array.isArray(b.evidence) ? b.evidence[0] : b.evidence;
      return (aRef?.id ?? "").localeCompare(bRef?.id ?? "");
    }
  );
  const count = sorted.length;
  const row: ReportRow = {
    step: series.step,
    part: series.part,
    cohort,
    build: series.build,
    window: { from, to: end },
    count,
    source: series.source,
  };
  if (input.build !== undefined && holdsBoundRuns(series.step, series.part)) {
    row.overBound = sorted.filter((sample) => sample.overBound).length;
  }
  if (sorted[0]?.requestTiming !== undefined) {
    let database = 0;
    let pool = 0;
    for (const { requestTiming = 0 } of sorted) {
      if (requestTiming & REQUEST_TIMING.database) ++database;
      if (requestTiming & REQUEST_TIMING.pool) ++pool;
    }
    row.requestCoverage = { database, pool };
  }
  if (count < MINIMUM) return { row };
  const lo = sorted[Math.floor((count - 1) / 2)];
  const hi = sorted[Math.floor(count / 2)];
  const max = sorted[count - 1];
  const ranked = sorted[Math.ceil(0.9 * count) - 1];
  if (lo === undefined || hi === undefined || max === undefined || ranked === undefined) {
    throw new TimingError("Cannot rank timing samples.");
  }
  const meanWithBound = (lo.ms + PRESS_LIMIT_MS) / 2;
  return {
    row: {
      ...row,
      // A lower middle run over the bound makes the median over it. When only the upper middle
      // run is over the bound, the median is at least the mean of the measured lower middle run
      // and the bound, and it reads over the bound when that mean, as computed, is at least the
      // bound: a lower middle run at or above the bound, or one so close below it that the mean
      // rounds to the bound.
      median:
        lo.overBound || (hi.overBound && meanWithBound >= PRESS_LIMIT_MS)
          ? OVER_BOUND
          : hi.overBound
            ? { atLeast: meanWithBound }
            : lo.ms + (hi.ms - lo.ms) / 2,
      p90: ranked.overBound ? OVER_BOUND : ranked.ms,
      max: max.overBound ? OVER_BOUND : max.ms,
    },
    p90Sample: ranked,
  };
}

function summarize(groups: ReadonlyMap<string, Series>, input: Inputs): ReportRow[] {
  const reviewed = new Map(input.reviewed?.map((cause) => [cause.row, cause]));
  const missingCauses: string[] = [];
  const rows: ReportRow[] = [];
  for (const step of STEP_IDS) {
    for (const group of groups.values()) {
      if (group.step !== step) continue;
      for (const cohort of COHORTS) {
        const { row, p90Sample } = summaryRow(group, cohort, input);
        rows.push(row);
        if (p90Sample === undefined) continue;
        const { evidence } = p90Sample;
        const ranked = (Array.isArray(evidence) ? evidence : [evidence]).map(({ id, url }) => ({
          id,
          url: url?.(),
        }));
        row.rankedSample = ranked;
        if (row.p90 === undefined || figureRank(row.p90) <= STEPS[step].target) continue;
        const cause = reviewed.get(rowKey(row));
        const sample = ranked.map((ref) => ref.id).join(",");
        const linkedCause = cause?.sample === sample ? formatReviewedCause(cause) : undefined;
        if (linkedCause !== undefined) {
          row.cause = linkedCause;
        } else {
          missingCauses.push(
            `${STEPS[step].title}: p90 exceeds ${STEPS[step].target} ms without a reviewed cause for ${rowKey(row)}. Ranked sample: ${sample}. ${ranked.flatMap((ref) => ref.url ?? []).join(" ")}`.trim()
          );
        }
      }
    }
  }
  if (missingCauses.length > 0) throw new TimingError(missingCauses.join("\n"));
  validateRows(rows);
  return rows;
}

export function makeReport(
  input: Inputs,
  requestDeliveries = matchDeliveryRequests(
    input.requests,
    input.requestWindow ?? input.window,
    input.build
  )
): Summary {
  const series = new Map<string, Series>();
  const collect: Collect = (step, part, build, source, sample, window = input.window) => {
    const key = `${step}\n${part}\n${build}`;
    let group = series.get(key);
    if (!group) {
      group = { step, part, build, source, samples: [], window };
      series.set(key, group);
    } else if (sample && group.samples.length === 0) group.source = source;
    if (sample) group.samples.push(sample);
  };
  const hasPart: HasPart = (step, part) => {
    for (const row of series.values()) {
      if (row.step === step && row.part === part) return true;
    }
    return false;
  };

  const primaryBuild = input.build ?? CLOCK_UNKNOWN;
  for (const step of STEP_IDS)
    collect(step, PRIMARY, primaryBuild, missingStep(step, input.build !== undefined));

  const historicalAskAnswers = collectRequestParts(input, collect, hasPart);
  const deliveryLogs = collectDeliveryLogs(input, requestDeliveries, collect);
  const { deliveries, journal, transcript, transcriptHosts } = collectJournalDelivery(
    input,
    collect
  );
  const marks = input.marks.filter(
    (mark) => mark.build === input.build && inWindow(mark.at, input.window)
  );
  const namedPresses = collectNamedPresses(input, marks, collect);
  ensurePressServerParts(input, collect, hasPart);
  const send = collectSend(input, marks, deliveries, collect);
  collectFirstScreens(input, marks, collect);
  const display = collectDisplay(input, marks, collect);

  return {
    rows: summarize(series, input),
    coverage: {
      historicalAskAnswers,
      deliveryLogs,
      journal,
      transcript,
      transcriptHosts,
      namedPresses,
      send,
      display,
    },
  };
}
