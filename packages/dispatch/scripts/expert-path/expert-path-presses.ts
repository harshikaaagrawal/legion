import {
  NAMED_PRESS_NAMES,
  PRESS_LIMIT_MS,
  RENDER_SOURCE,
  TIMING_MARK,
} from "../../web/src/lib/timing-contract";
import {
  inWindow,
  type Mark,
  namedPressLogWindow,
  PRESS_CLOCK_SKEW_MS,
  type RequestRow,
  ROUTES,
} from "./expert-path-inputs";
import {
  ASK_ANSWER_PARTS,
  BOUND,
  BUILD_UNKNOWN,
  type ByCohort,
  byCohort,
  COHORTS,
  type Collect,
  type Coverage,
  DRAW_BOUND_PART,
  type HasPart,
  HISTORICAL_PRESS_ENDPOINT,
  type Inputs,
  PRESS_REQUEST_PART,
  PRESS_SERVER_PARTS,
  PRESS_STEPS,
  PRESS_TIMING_PARTS,
  PRIMARY,
  type PressCounts,
  type PressCoverage,
  type PressStep,
  REQUEST_PARTS,
  REQUEST_TIMING,
  type Sample,
} from "./expert-path-schema";

const PRESS_REQUEST_SOURCE = `RUM: the answering attempt's request start through response body, or press to the ${BOUND} bound for a request that had not answered by then`;

// Only a press's whole step holds runs over the bound, never its draw estimate.
function pressSource(name: Mark["name"], step: PressStep, whole: boolean): string {
  if (step === "inbox-open") {
    return whole
      ? `RUM ${name}: press to visible result or to the ${BOUND} bound, with an exact request log line when a claimed request answered before the bound with a timing ID`
      : `RUM ${name}: press to visible result, with an exact request log line when a claimed request answered with a timing ID`;
  }
  return whole
    ? `RUM ${name}: press to visible result or to the ${BOUND} bound, joined to its exact request log line unless its request had not answered by the bound or was answered by a replay with no timing ID`
    : `RUM ${name}: press to visible result, joined to its exact request log line unless its request was answered by a replay with no timing ID`;
}

function requestTiming({ db, dbWait }: RequestRow): number {
  return (
    (db === undefined ? 0 : REQUEST_TIMING.database) |
    (dbWait === undefined ? 0 : REQUEST_TIMING.pool)
  );
}

function requestReadPart(row: RequestRow, [a, b]: Inputs["issues"]) {
  if (row.kind !== "read") return;
  switch (row.route) {
    case ROUTES.inbox:
      return REQUEST_PARTS.inbox;
    case ROUTES.replies:
      return REQUEST_PARTS.replies;
    case ROUTES.issue: {
      if (row.issue === a) return REQUEST_PARTS.issueA;
      if (row.issue === b) return REQUEST_PARTS.issueB;
      return;
    }
    case ROUTES.live:
      return REQUEST_PARTS.live;
  }
}

function issuePressStep(
  action: "answer" | "comment",
  issue: string | undefined,
  [a, b]: Inputs["issues"]
): PressStep | undefined {
  if (issue === a) return `issue-a-${action}`;
  if (issue === b) return `issue-b-${action}`;
}

function pressStep(mark: Mark, issues: Inputs["issues"]): PressStep | undefined {
  switch (mark.name) {
    case TIMING_MARK.inboxOpen:
      return "inbox-open";
    case TIMING_MARK.askAnswer:
      return issuePressStep("answer", mark.issue, issues);
    case TIMING_MARK.issueComment:
      return issuePressStep("comment", mark.issue, issues);
    case TIMING_MARK.liveSend:
      return "live-send";
  }
}

function pressServerPart(step: PressStep, route: string): string | undefined {
  const parts: Readonly<Record<string, string>> = PRESS_SERVER_PARTS[step];
  return Object.hasOwn(parts, route) ? parts[route] : undefined;
}

function historicalPressStep(
  row: RequestRow,
  issues: Inputs["issues"],
  askIssues: Inputs["askIssues"]
): PressStep | undefined {
  if (row.kind === "read") return "inbox-open";
  if (row.askId !== undefined) return issuePressStep("answer", askIssues?.get(row.askId), issues);
  if (row.route === ROUTES.issueComments && row.kind === "write")
    return issuePressStep("comment", row.issue, issues);
  if (row.route === ROUTES.live && row.kind === "send") return "live-send";
}

function handlerFitsPress(markAt: number, span: number, drawMs: number, row: RequestRow): boolean {
  const pressAt = markAt - span;
  const handlerStart = row.at - row.elapsed;
  // The live result can beat the HTTP answer, but not the start of the write that saved it.
  return (
    handlerStart >= pressAt - PRESS_CLOCK_SKEW_MS &&
    handlerStart <= pressAt + drawMs + PRESS_CLOCK_SKEW_MS &&
    row.at <= markAt + PRESS_CLOCK_SKEW_MS
  );
}

export function collectNamedPresses(
  input: Inputs,
  marks: readonly Mark[],
  collect: Collect
): ByCohort<PressCoverage> | undefined {
  const { build, issues, window } = input;
  if (build === undefined) return;
  const requestWindow = namedPressLogWindow(window);
  const byRequest = new Map<string, RequestRow | null>();
  for (const row of input.requests) {
    if (row.requestId !== undefined && inWindow(row.at, requestWindow)) {
      byRequest.set(row.requestId, byRequest.has(row.requestId) ? null : row);
    }
  }
  const markIds = new Map<string, number>();
  for (const mark of marks) {
    if (NAMED_PRESS_NAMES.some((name) => name === mark.name) && mark.requestId !== undefined) {
      markIds.set(mark.requestId, (markIds.get(mark.requestId) ?? 0) + 1);
    }
  }
  const coverage = byCohort<PressCoverage>(() => ({
    steps: Object.fromEntries(
      PRESS_STEPS.map((step) => [
        step,
        {
          marks: 0,
          observed: 0,
          bounded: 0,
          overBound: 0,
          excluded: 0,
          retried: 0,
          replayed: 0,
          withoutServer: 0,
        } satisfies PressCounts,
      ])
    ) as PressCoverage["steps"],
    unassigned: 0,
  }));
  for (const mark of marks) {
    const step = pressStep(mark, issues);
    if (step === undefined) {
      if (mark.name === TIMING_MARK.askAnswer || mark.name === TIMING_MARK.issueComment) {
        ++coverage.all.unassigned;
        if (mark.login === input.login) ++coverage.configured.unassigned;
      }
      continue;
    }
    const { requestId, requestRoute, requestMs, elapsed, render, renderBound, pressToMark } = mark;
    const overBound = mark.overBound === true;
    const row = requestId === undefined ? undefined : byRequest.get(requestId);
    const part = requestRoute === undefined ? undefined : pressServerPart(step, requestRoute);
    const issueMatches = mark.name !== TIMING_MARK.issueComment || row?.issue === mark.issue;
    const measuredDraw =
      elapsed !== undefined &&
      elapsed > 0 &&
      pressToMark !== undefined &&
      elapsed <= pressToMark &&
      pressToMark < PRESS_LIMIT_MS &&
      (render === RENDER_SOURCE.element ||
        (render === RENDER_SOURCE.frameBound &&
          (renderBound === undefined || renderBound <= elapsed)));
    // A run over the bound measured no draw: the bound stands in for it.
    const draw = overBound ? PRESS_LIMIT_MS : measuredDraw ? elapsed : undefined;
    const validDraw = draw !== undefined && pressToMark !== undefined;
    // The mark names a request on one of its step's routes, and the browser's time for the
    // answering attempt fits inside the press it answered.
    const requestFits =
      validDraw &&
      part !== undefined &&
      requestMs !== undefined &&
      requestMs > 0 &&
      requestMs <= pressToMark;
    const joined =
      requestFits &&
      row !== undefined &&
      row !== null &&
      requestId !== undefined &&
      markIds.get(requestId) === 1 &&
      row.route === requestRoute &&
      row.method === (step === "inbox-open" ? "GET" : "POST") &&
      row.caller === mark.login &&
      row.build === build &&
      issueMatches &&
      row.elapsed <= requestMs &&
      handlerFitsPress(mark.at, pressToMark, draw, row);
    // A replay with no timing ID has no log line of its own to join: its browser times count, and
    // it gives no server part. One that names a timing ID joins its log line as any request does.
    const replayed = requestFits && mark.requestReplayed === true && requestId === undefined;
    // A run over the bound whose request had not answered has no log line to join.
    const pending = overBound && mark.requestPending === true;
    const accepted =
      joined || replayed || pending || (step === "inbox-open" && mark.requestlessInbox === true);
    const bucket =
      !validDraw || !accepted
        ? "excluded"
        : overBound
          ? "overBound"
          : render === RENDER_SOURCE.element
            ? "observed"
            : "bounded";
    for (const cohort of COHORTS) {
      if (cohort === "configured" && mark.login !== input.login) continue;
      const counts = coverage[cohort].steps[step];
      ++counts.marks;
      ++counts[bucket];
      if (bucket === "excluded") continue;
      if ((mark.requestAttempts ?? 1) > 1) ++counts.retried;
      if (mark.requestReplayed === true) ++counts.replayed;
      if (!joined) ++counts.withoutServer;
    }
    if (!validDraw || !accepted) continue;
    const evidence = [input.sources.rum(mark)];
    if (joined) evidence.push(input.sources.request(row));
    const sample: Sample = { at: mark.at, login: mark.login, ms: draw, evidence };
    // A run over the bound ranks above every measured one in the rows it reaches.
    const run: Sample = overBound ? { ...sample, overBound: true } : sample;
    const whole = overBound || render === RENDER_SOURCE.element;
    collect(
      step,
      whole ? PRIMARY : DRAW_BOUND_PART,
      build,
      pressSource(mark.name, step, whole),
      run
    );
    if (joined) {
      collect(step, part, build, "Request log: handler elapsed milliseconds for the joined press", {
        ...sample,
        ms: row.elapsed,
        requestTiming: requestTiming(row),
      });
    }
    if (joined || replayed) {
      collect(step, PRESS_REQUEST_PART, build, PRESS_REQUEST_SOURCE, { ...sample, ms: requestMs });
    } else if (pending) {
      // The request had not answered at the bound, so the record names it as taking the bound.
      collect(step, PRESS_REQUEST_PART, build, PRESS_REQUEST_SOURCE, run);
    }
    for (const [label, field] of PRESS_TIMING_PARTS) {
      const timing = mark[field];
      if (timing !== undefined) {
        collect(step, label, build, `RUM ${mark.name}: ${label}`, { ...sample, ms: timing });
      }
    }
  }
  return coverage;
}

export function collectRequestParts(
  input: Inputs,
  collect: Collect,
  hasPart: HasPart
): Coverage["historicalAskAnswers"] {
  const requestWindow = input.requestWindow ?? input.window;
  const historical =
    input.build === undefined
      ? {
          listsRead: input.askIssues !== undefined,
          counts: byCohort(() => ({ requests: 0, unassigned: 0 })),
        }
      : undefined;
  for (const row of input.requests) {
    if (
      !inWindow(row.at, requestWindow) ||
      (input.build !== undefined && row.build !== input.build)
    )
      continue;
    const part = requestReadPart(row, input.issues);
    const press =
      historical === undefined
        ? undefined
        : historicalPressStep(row, input.issues, input.askIssues);
    if (historical !== undefined && row.askId !== undefined) {
      for (const cohort of COHORTS) {
        if (cohort === "configured" && row.caller !== input.login) continue;
        ++historical.counts[cohort].requests;
        if (press === undefined) ++historical.counts[cohort].unassigned;
      }
    }
    const serverPart = press === undefined ? undefined : pressServerPart(press, row.route);
    if (part === undefined && serverPart === undefined) continue;
    const build = row.build ?? BUILD_UNKNOWN;
    const sample = {
      at: row.at,
      login: row.caller,
      ms: row.elapsed,
      requestTiming: requestTiming(row),
      evidence: input.sources.request(row),
    };
    if (part) {
      collect(
        part[0],
        part[1],
        build,
        "Request log: handler elapsed milliseconds",
        sample,
        requestWindow
      );
    }
    if (press !== undefined && serverPart !== undefined) {
      collect(
        press,
        serverPart,
        build,
        `Request log: handler elapsed milliseconds, not a press join. ${HISTORICAL_PRESS_ENDPOINT[press]}.`,
        sample,
        requestWindow
      );
    }
  }
  // Keep each first-screen endpoint visible when it has no rows.
  for (const [step, part] of Object.values(REQUEST_PARTS)) {
    if (!hasPart(step, part)) {
      collect(
        step,
        part,
        input.build ?? BUILD_UNKNOWN,
        "Request log: no matching successful people’s requests",
        undefined,
        requestWindow
      );
    }
  }
  return historical;
}

export function ensurePressServerParts(input: Inputs, collect: Collect, hasPart: HasPart): void {
  for (const step of PRESS_STEPS) {
    for (const part of Object.values(PRESS_SERVER_PARTS[step])) {
      if (hasPart(step, part)) continue;
      const source =
        input.build !== undefined
          ? "Request log: no unique exact request join with a named RUM action"
          : part === ASK_ANSWER_PARTS[ROUTES.askAnswer] && input.askIssues === undefined
            ? "Request log: no issue ask lists to attribute answer requests to this issue"
            : "Request log: no matching successful requests. No historical browser evidence for a press join";
      collect(
        step,
        part,
        input.build ?? BUILD_UNKNOWN,
        source,
        undefined,
        input.build === undefined ? (input.requestWindow ?? input.window) : input.window
      );
    }
  }
}
