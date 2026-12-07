import { AGENT_LIVE_PATH } from "../../web/src/app-route-paths";
import {
  DISPLAY_MISSING_REASON,
  displayDurationMs,
  PRESS_LIMIT_MS,
  RENDER_SOURCE,
  TIMING_MARK,
} from "../../web/src/lib/timing-contract";
import { isInboxRumView, type Mark } from "./expert-path-inputs";
import {
  type ByCohort,
  byCohort,
  COHORTS,
  type Collect,
  DISPLAY_PARTS,
  type DisplayCoverage,
  DRAW_BOUND_PART,
  type Inputs,
  PRIMARY,
  type Step,
} from "./expert-path-schema";

export function displayMilliseconds(mark: Mark): number | undefined {
  return displayDurationMs(mark.published, mark.relayed, mark.roundTrip, mark.arrivalToDraw);
}

function firstScreenStep(mark: Mark, [a, b]: Inputs["issues"]): Step | undefined {
  if (mark.name !== TIMING_MARK.firstScreen) return;
  if (isInboxRumView(mark.view)) return "inbox-first";
  if (mark.view === AGENT_LIVE_PATH) return "live-first";
  if (mark.issue === a) return "issue-a-first";
  if (mark.issue === b) return "issue-b-first";
}

export function collectFirstScreens(input: Inputs, marks: readonly Mark[], collect: Collect): void {
  for (const mark of marks) {
    const step = firstScreenStep(mark, input.issues);
    if (step === undefined) continue;
    // A first screen that reached the bound is one run of its step, ranked above every draw.
    const ms = mark.overBound
      ? PRESS_LIMIT_MS
      : mark.render === undefined
        ? undefined
        : mark.elapsed;
    if (ms === undefined) continue;
    collect(
      step,
      mark.render === RENDER_SOURCE.frameBound ? DRAW_BOUND_PART : PRIMARY,
      mark.build,
      `RUM ${mark.name}`,
      {
        at: mark.at,
        login: mark.login,
        ms,
        ...(mark.overBound ? { overBound: true as const } : {}),
        evidence: [input.sources.rum(mark)],
      }
    );
  }
}

function displayMissingBucket(
  mark: Mark
): "missingPublish" | "missingRelay" | "missingRoundTrip" | "invalid" | "unrecognized" {
  switch (mark.missing) {
    case DISPLAY_MISSING_REASON.publish:
      return "missingPublish";
    case DISPLAY_MISSING_REASON.relay:
      return "missingRelay";
    case DISPLAY_MISSING_REASON.roundTrip:
      return "missingRoundTrip";
    case DISPLAY_MISSING_REASON.invalid:
      return "invalid";
    default:
      return "unrecognized";
  }
}

export function collectDisplay(
  input: Inputs,
  marks: readonly Mark[],
  collect: Collect
): ByCohort<DisplayCoverage> | undefined {
  if (input.build === undefined) return;
  const coverage = byCohort<DisplayCoverage>(() => ({
    marks: 0,
    observed: 0,
    bounded: 0,
    excluded: 0,
    missingPublish: 0,
    missingRelay: 0,
    missingRoundTrip: 0,
    invalid: 0,
    unrecognized: 0,
  }));
  for (const mark of marks) {
    if (mark.view !== AGENT_LIVE_PATH) continue;
    const missing = mark.name === TIMING_MARK.displayMissing;
    if (!missing && mark.name !== TIMING_MARK.display) continue;
    const ms = missing ? undefined : displayMilliseconds(mark);
    const bound = mark.render === RENDER_SOURCE.frameBound;
    for (const cohort of COHORTS) {
      if (cohort === "configured" && mark.login !== input.login) continue;
      const counts = coverage[cohort];
      ++counts.marks;
      if (ms === undefined || mark.render === undefined) ++counts.excluded;
      else if (bound) ++counts.bounded;
      else ++counts.observed;
      if (missing) ++counts[displayMissingBucket(mark)];
      else if (mark.publishMissing) ++counts.missingPublish;
      else if (ms === undefined) ++counts.invalid;
    }
    if (ms === undefined || mark.render === undefined) continue;
    const sample = { at: mark.at, login: mark.login, ms, evidence: [input.sources.rum(mark)] };
    collect(
      "display",
      bound ? DRAW_BOUND_PART : PRIMARY,
      mark.build,
      `RUM ${TIMING_MARK.display}: relay minus publish plus half the round trip plus arrival to draw`,
      sample
    );
    const { published, relayed, roundTrip, arrivalToDraw } = mark;
    if (
      published !== undefined &&
      relayed !== undefined &&
      roundTrip !== undefined &&
      arrivalToDraw !== undefined
    ) {
      collect(
        "display",
        DISPLAY_PARTS.publishToRelay,
        mark.build,
        `RUM ${TIMING_MARK.display}: host and Dispatch clocks`,
        { ...sample, ms: relayed - published }
      );
      collect(
        "display",
        DISPLAY_PARTS.halfRoundTrip,
        mark.build,
        `RUM ${TIMING_MARK.display}: estimate of the relay-to-browser interval`,
        { ...sample, ms: roundTrip / 2 }
      );
      collect(
        "display",
        bound ? DISPLAY_PARTS.arrivalToDrawBound : DISPLAY_PARTS.arrivalToDraw,
        mark.build,
        `RUM ${TIMING_MARK.display}: browser monotonic clock`,
        { ...sample, ms: arrivalToDraw }
      );
    }
  }
  return coverage;
}
