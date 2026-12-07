import { PRESS_LIMIT_MS } from "../../web/src/lib/timing-contract";
import {
  type JournalEvent,
  type ListenerRow,
  type Mark,
  type RequestRow,
  ROUTES,
  type Turn,
  type Window,
} from "./expert-path-inputs";

export const STEPS = {
  "inbox-first": { title: "Inbox first screen", target: 2500 },
  "inbox-open": { title: "Inbox open row", target: 200 },
  "issue-a-first": { title: "Issue A first screen", target: 2500 },
  "issue-a-answer": { title: "Issue A answer ask", target: 200 },
  "issue-a-comment": { title: "Issue A post comment", target: 200 },
  "issue-b-first": { title: "Issue B first screen", target: 2500 },
  "issue-b-answer": { title: "Issue B answer ask", target: 200 },
  "issue-b-comment": { title: "Issue B post comment", target: 200 },
  "live-first": { title: "Agent live first screen", target: 2500 },
  "live-send": { title: "Agent live Send", target: 200 },
  delivery: { title: "Message delivery", target: 1000 },
  display: { title: "Reply display", target: 1000 },
} as const;

export type Step = keyof typeof STEPS;
export type Cohort = "configured" | "all";
export const COHORTS: readonly Cohort[] = ["configured", "all"];
export const STEP_IDS = Object.keys(STEPS) as Step[];

export const ASK_ANSWER_PARTS = { [ROUTES.askAnswer]: `Server POST ${ROUTES.askAnswer}` } as const;
const ISSUE_COMMENT_PARTS = {
  [ROUTES.issueComments]: `Server POST ${ROUTES.issueComments}`,
} as const;
export const PRESS_SERVER_PARTS = {
  "inbox-open": {
    [ROUTES.ask]: `Server GET ${ROUTES.ask}`,
    [ROUTES.issueComments]: `Server GET ${ROUTES.issueComments}`,
    [ROUTES.issueMessages]: `Server GET ${ROUTES.issueMessages}`,
    [ROUTES.artifactComments]: `Server GET ${ROUTES.artifactComments}`,
    [ROUTES.live]: `Server GET ${ROUTES.live}`,
  },
  "issue-a-answer": ASK_ANSWER_PARTS,
  "issue-a-comment": ISSUE_COMMENT_PARTS,
  "issue-b-answer": ASK_ANSWER_PARTS,
  "issue-b-comment": ISSUE_COMMENT_PARTS,
  "live-send": { [ROUTES.live]: `Server POST ${ROUTES.live}` },
} as const satisfies Partial<Record<Step, Readonly<Record<string, string>>>>;
export type PressStep = keyof typeof PRESS_SERVER_PARTS;
export const PRESS_STEPS = Object.keys(PRESS_SERVER_PARTS) as PressStep[];
export const PRESS_TIMING_FIELDS = {
  "Draw estimate width": "renderBound",
  "Event Timing duration": "eventDuration",
  "Event Timing input delay": "inputDelay",
  "Event Timing processing": "processing",
  "Event Timing presentation": "presentation",
} as const;
export const PRESS_TIMING_PARTS = Object.entries(PRESS_TIMING_FIELDS);

const HISTORICAL_ANSWER_ATTRIBUTION =
  "The issue comes from the ask ID in the request path and the selected issue's current ask list, not the view or press";
const HISTORICAL_COMMENT_ATTRIBUTION = "The log identifies the issue, not the view or press";
export const HISTORICAL_PRESS_ENDPOINT = {
  "inbox-open": "These routes also serve other views and refreshes",
  "issue-a-answer": HISTORICAL_ANSWER_ATTRIBUTION,
  "issue-a-comment": HISTORICAL_COMMENT_ATTRIBUTION,
  "issue-b-answer": HISTORICAL_ANSWER_ATTRIBUTION,
  "issue-b-comment": HISTORICAL_COMMENT_ATTRIBUTION,
  "live-send":
    "The log cannot attribute the request to the live view or determine its visible result",
} as const;

export const MINIMUM = 20;
export const HISTORICAL_MODE =
  "Historical mode. No Datadog read. Browser parts not present in these sources are marked as unmeasured.";
export const PRIMARY = "Whole step";
export const DRAW_BOUND_PART = "Draw estimate";
export const PRESS_REQUEST_PART = "Browser request";
export const BUILD_UNKNOWN = "Unattributed";
export const CLOCK_UNKNOWN = "No asset in this source";
export const REQUEST_PARTS = {
  inbox: ["inbox-first", "Server GET /api/v1/inbox"],
  replies: ["inbox-first", "Server GET /api/v1/me/replies"],
  issueA: ["issue-a-first", "Server GET issue A"],
  issueB: ["issue-b-first", "Server GET issue B"],
  live: ["live-first", "Server GET session messages"],
} as const;
export const DATABASE_PART = "Database creation to attempt 1 accept";
export const TURN_PART = "Accept to transcript user turn";
export const DELIVERY_LOG_PARTS = {
  total: [
    "Send request entry to accept request entry",
    "Dispatch request log: accept entry minus Send entry",
  ],
  store: ["Send request entry to stream store", "Dispatch request log and Envoy stream stamp"],
  receipt: [
    "Stream store to estimated plugin receipt",
    "Accept request entry minus the plugin duration and stream store time. Includes accept transport and unknown clock skew",
  ],
  accept: ["Plugin receipt to client accept", "Dispatch accept log: plugin monotonic clock"],
  listener: [
    "Stream store to listener Send completion",
    "Envoy stream stamp and exact accepted listener Send. This interval can overlap the other intervals",
  ],
} as const;
export const DELIVERY_SPLIT_PARTS = new Set<string>(
  Object.values(DELIVERY_LOG_PARTS).map(([part]) => part)
);
export const SEND_PARTS = {
  pressToRequest: "Browser press to Send request",
  handler: "Send request handler elapsed",
  pressToAccept: "Send press to recorded accept",
} as const;
export const DISPLAY_PARTS = {
  publishToRelay: "Publish to relay",
  halfRoundTrip: "Half socket round trip",
  arrivalToDraw: "Arrival to draw",
  arrivalToDrawBound: "Arrival to draw estimate",
} as const;

export interface Evidence {
  id: string;
  url?: () => string;
}

export interface EvidenceSources {
  request: (row: RequestRow) => Evidence;
  listener: (row: ListenerRow) => Evidence;
  journal: (event: JournalEvent) => Evidence;
  rum: (mark: Mark) => Evidence;
  transcript: (turn: Turn) => Evidence;
}

export interface Transcript {
  turns: readonly Turn[];
  stale: ReadonlySet<string>;
  unknown: ReadonlySet<string>;
  warnedStale?: ReadonlySet<string> | undefined;
  loadedAt?: ReadonlyMap<string, number>;
  unknownWarning: boolean;
}

export interface Inputs {
  window: Window;
  requestWindow?: Window;
  login: string;
  issues: readonly [string, string];
  build?: string | undefined;
  // Collectors may scan requests more than once.
  requests: Iterable<RequestRow>;
  askIssues?: ReadonlyMap<string, string> | undefined;
  listeners: readonly ListenerRow[];
  events: readonly JournalEvent[];
  // Censor only when the reader observes the journal past the end of the acceptance window.
  journalObservedThrough?: number | undefined;
  transcript?: Transcript | undefined;
  marks: readonly Mark[];
  sources: EvidenceSources;
  reviewed?: readonly ReviewedCause[];
}

export interface ReviewedCause {
  row: string;
  sample: string;
  cause: string;
  evidence: string;
}

export interface RequestDelivery {
  send: RequestRow;
  accept: RequestRow;
  at: number;
}

export const REQUEST_TIMING = { database: 1, pool: 2 } as const;

export interface Sample {
  at: number;
  login: string;
  ms: number;
  // A run that reached the bound with no draw measured. It ranks above every measured sample.
  overBound?: true;
  // A zero mask still marks a request sample, just without either measurement.
  requestTiming?: number;
  evidence: Evidence | Evidence[];
}

/** The bound as the record names it. */
export const BOUND = `${PRESS_LIMIT_MS / 1000} s`;
/** The figure at a rank held by a run over the bound: above every measured number. */
export const OVER_BOUND = "over the bound";
/** A median whose upper middle run alone is over the bound: unknown, but at least the mean of the
 *  lower middle run and the bound. */
export interface AtLeast {
  atLeast: number;
}
export type Figure = number | AtLeast | typeof OVER_BOUND;

/** A median at least a value ranks with that value: above every number below it, and below a
 *  figure over the bound. */
export function figureRank(figure: Figure): number {
  if (figure === OVER_BOUND) return Number.POSITIVE_INFINITY;
  return typeof figure === "number" ? figure : figure.atLeast;
}

/** In a RUM read, the rows a run over the bound can reach: the whole step of a first screen or a
 *  named press, and a named press's browser request. */
export function holdsBoundRuns(step: Step, part: string): boolean {
  const press = PRESS_STEPS.some((id) => id === step);
  return part === PRIMARY ? press || step.endsWith("-first") : part === PRESS_REQUEST_PART && press;
}

export type Collect = (
  step: Step,
  part: string,
  build: string,
  source: string,
  sample?: Sample,
  window?: Window
) => void;

export type HasPart = (step: Step, part: string) => boolean;

export interface ReportRow {
  step: Step;
  part: string;
  cohort: Cohort;
  build: string;
  window: Window;
  count: number;
  median?: Figure | undefined;
  p90?: Figure | undefined;
  max?: Figure | undefined;
  // The runs over the bound among `count`, on a row that can hold them: in a RUM read, the Whole
  // step row of a first-screen or named-press step and the Browser request row of a named press.
  overBound?: number;
  source: string;
  cause?: string | undefined;
  requestCoverage?: { database: number; pool: number };
  rankedSample?: readonly { id: string; url: string | undefined }[];
}

export function rowKey(row: Pick<ReportRow, "step" | "part" | "cohort" | "build">): string {
  return `${row.step} / ${row.part} / ${row.cohort} / ${row.build}`;
}

/** A named press step's marks. `observed`, `bounded`, `overBound` and `excluded` split `marks`:
 *  each mark is in exactly one of them. The last three count marks that were not excluded, and one
 *  mark can be in several of them: `retried`, a mark that names more than one request attempt;
 *  `replayed`, a mark whose request was answered by a replay; `withoutServer`, a run with no
 *  server part (a requestless Inbox open, a request still out at the bound, or a replay with no
 *  timing ID). */
export interface PressCounts {
  marks: number;
  observed: number;
  bounded: number;
  overBound: number;
  excluded: number;
  retried: number;
  replayed: number;
  withoutServer: number;
}

export interface PressCoverage {
  steps: Record<PressStep, PressCounts>;
  unassigned: number;
}

export interface HistoricalAskCoverage {
  requests: number;
  unassigned: number;
}

export interface DeliveryLogCoverage {
  pairs: number;
  missingTiming: number;
  malformedTiming: number;
  badOrder: number;
  noEnvelope: number;
  missingListener: number;
  unmatchedListener: number;
  ambiguousListener: number;
}

export interface JournalCoverage {
  sends: number;
  accepted: number;
  censored: number;
  notObserved: number;
  unknownMode: number;
  btw: number;
  conflicting: number;
  late: number;
}

export interface TranscriptCoverage {
  accepts: number;
  matched: number;
  ambiguous: number;
  unmatched: number;
  stale: number;
  unknown: number;
}

export interface SendCoverage {
  marks: number;
  matched: number;
  multipleAttempts: number;
  unmatched: number;
}

export interface DisplayCoverage {
  marks: number;
  observed: number;
  bounded: number;
  excluded: number;
  missingPublish: number;
  missingRelay: number;
  missingRoundTrip: number;
  invalid: number;
  unrecognized: number;
}

export type ByCohort<T> = Record<Cohort, T>;

export function byCohort<T>(create: () => T): ByCohort<T> {
  return { configured: create(), all: create() };
}

export interface Coverage {
  historicalAskAnswers: { listsRead: boolean; counts: ByCohort<HistoricalAskCoverage> } | undefined;
  deliveryLogs: ByCohort<DeliveryLogCoverage>;
  journal: ByCohort<JournalCoverage>;
  transcript: ByCohort<TranscriptCoverage>;
  transcriptHosts:
    | Pick<Transcript, "stale" | "unknown" | "warnedStale" | "unknownWarning">
    | undefined;
  namedPresses: ByCohort<PressCoverage> | undefined;
  send: ByCohort<SendCoverage> | undefined;
  display: ByCohort<DisplayCoverage> | undefined;
}

export interface Summary {
  rows: ReportRow[];
  coverage: Coverage;
}
