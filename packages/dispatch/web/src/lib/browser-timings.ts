import { IDEMPOTENCY_REPLAYED_HEADER } from "@legion/contracts/dispatch-api-constants";
import {
  type DISPATCH_TIMING_GET_ROUTES,
  DISPATCH_TIMING_HEADER,
  DISPATCH_TIMING_ID_HEADER,
} from "@legion/contracts/dispatch-api-limits";

import {
  BrowserDraws,
  boundedDraw,
  DRAW_ATTRIBUTES,
  type Draw,
  type DrawVisibility,
  type ElementPaint,
  elementDraw,
  untilBound,
  visible,
} from "./browser-timing-draws";
import {
  createLiveTimings,
  LIVE_FRONT,
  LIVE_TURN_CONTENT,
  type SendTiming,
} from "./browser-timing-live";
import { DISPATCH_TURN_PREFIX, dispatchId } from "./dispatch-turn-id";
import { rumMark, rumTracking, setRumUser, startRumView } from "./rum";
import {
  type AnsweredRequest,
  isSavedWriteId,
  type MeasuredRequest,
  type NamedPressName,
  PRESS_LIMIT_MS,
  type PressEventTiming,
  TIMED_WRITE_ROUTES,
  TIMING_MARK,
  type WritePressName,
} from "./timing-contract";

export const FIRST_SCREEN_TARGETS = {
  inbox: "#main-content [elementtiming=inbox-content]",
  issue:
    "#main-content [elementtiming=issue-page-row], #main-content [elementtiming=issue-page-content]",
  live: `#main-content ${LIVE_FRONT} ${LIVE_TURN_CONTENT}`,
} as const;

export type InboxPressRoute =
  (typeof DISPATCH_TIMING_GET_ROUTES)[keyof typeof DISPATCH_TIMING_GET_ROUTES];

export type WritePressRoute = (typeof TIMED_WRITE_ROUTES)[WritePressName];
type PressRoute = InboxPressRoute | WritePressRoute;
const PRESS_LIMIT = 32;
const TIMING_UUID = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/;

export type BrowserScreen = keyof typeof FIRST_SCREEN_TARGETS;

interface RouteVisit {
  readonly path: string;
  readonly pattern: string;
  readonly issueKey: string | undefined;
  readonly screen: BrowserScreen | undefined;
  /** The start of this visit's first screen, from the start of its first-screen watcher until
   *  that watcher stops while the address is still this visit's. */
  firstScreenStart: number | undefined;
}

interface EventPaint extends PerformanceEntry {
  readonly target: Node | null;
  readonly processingStart: number;
  readonly processingEnd: number;
}

let visit: RouteVisit | undefined;
let initialPath: string;
let firstVisit = true;
let navigationPress: { readonly at: number; path: string } | undefined;
let eventObserver: PerformanceObserver | undefined;
const draws = new BrowserDraws();
const recentPresses: EventPaint[] = [];
const liveTimings = createLiveTimings(draws, (sessionId) => {
  const route = visit;
  if (
    route?.screen === "live" &&
    stillHere(route) &&
    document.querySelector(
      `#main-content ${LIVE_FRONT}[data-session-id="${CSS.escape(sessionId)}"]`
    ) !== null
  ) {
    return route;
  }
});
export const { recordSendPress, trackLiveDisplay } = liveTimings;

export function observeBrowserTimings(): void {
  // A page starts here: its next visit is its first.
  initialPath = location.pathname;
  firstVisit = true;
  window.addEventListener("click", trackRoutePress, true);
  window.addEventListener("keydown", trackRoutePress, true);
  window.addEventListener("popstate", (event) => {
    if (rumTracking()) navigationPress = { at: event.timeStamp, path: location.pathname };
  });
  if (typeof PerformanceObserver === "undefined" || !PerformanceObserver.supportedEntryTypes)
    return;
  if (PerformanceObserver.supportedEntryTypes.includes("element")) draws.observe();
  if (PerformanceObserver.supportedEntryTypes.includes("event")) {
    const eventOptions = { durationThreshold: 16, type: "event" };
    eventObserver = new PerformanceObserver((list) => acceptPresses(list.getEntries()));
    eventObserver.observe(eventOptions);
  }
}

function acceptPresses(entries: PerformanceEntry[]): void {
  if (!rumTracking()) return;
  for (const entry of entries as EventPaint[]) {
    if (recentPresses.length === PRESS_LIMIT) recentPresses.shift();
    recentPresses.push(entry);
  }
}

function trackRoutePress(event: Event): void {
  if (!rumTracking() || !event.isTrusted) return;
  if (
    event instanceof MouseEvent &&
    (event.metaKey || event.ctrlKey || event.shiftKey || event.altKey || event.button !== 0)
  ) {
    return;
  }
  const from = location.pathname;
  const candidate = { at: event.timeStamp, path: from };
  navigationPress = candidate;
  // React Router changes history in the handler, before the next task, even when React commits
  // the route later. An unrelated click/key must not time a navigation a later task initiates.
  window.setTimeout(() => {
    if (navigationPress !== candidate) return;
    if (location.pathname !== from) candidate.path = location.pathname;
    else navigationPress = undefined;
  }, 0);
}

function stillHere(route: RouteVisit, visibility: DrawVisibility = "visible"): boolean {
  return (
    visit === route &&
    rumTracking() &&
    location.pathname === route.path &&
    (visibility === "allow-hidden" || !document.hidden)
  );
}

let cancelFirstScreen: (() => void) | undefined;
interface NamedDraw {
  readonly press: NamedPress;
  readonly cancel: () => void;
  readonly leaveView: () => void;
}
const namedDraws = new Set<NamedDraw>();

/** Makes room for one more result watcher: past `PRESS_LIMIT` live ones the oldest stops, and its
 *  press gives no mark, since its result could still draw in time with nothing watching it. */
function makeRoomForNamedDraw(): void {
  const oldest = namedDraws.size === PRESS_LIMIT ? namedDraws.values().next().value : undefined;
  if (oldest === undefined) return;
  oldest.cancel();
  dropNamedPress(oldest.press);
}

/** The cancels of the named presses' armed bounds (`armBound`). */
const pressBounds = new Set<() => void>();

function clearNamedPresses(reason: "identity" | "view"): void {
  for (const draw of namedDraws) {
    if (reason === "identity") draw.cancel();
    else draw.leaveView();
  }
  // An over-bound mark needs its press's own visit shown at the bound.
  for (const cancel of pressBounds) cancel();
  namedWrites.clear();
  recentPresses.length = 0;
}

export function identifyBrowserUser(login: string | undefined, signingOut?: string): void {
  const change = setRumUser(login, signingOut);
  if (change === undefined) return;
  if (change !== "navigation") firstVisit = false;
  cancelFirstScreen?.();
  clearNamedPresses("identity");
  visit = undefined;
  navigationPress = undefined;
  liveTimings.clearSends();
  liveTimings.cancelLiveDraws();
}

/** The time a new visit's first screen is measured from, or undefined when nothing times it. */
function visitStart(
  path: string,
  previous: RouteVisit | undefined,
  replaced: boolean
): number | undefined {
  if (firstVisit && initialPath === path) return 0;
  // A route can replace its own address before the app starts its visit, so the address can
  // already name the next page. A press made on the page before still opened this navigation.
  if (
    navigationPress !== undefined &&
    (navigationPress.path === path || navigationPress.path === previous?.path)
  ) {
    return navigationPress.at;
  }
  // A route that replaces its own address is the same navigation for the person, so the page it
  // replaces it with takes the start the replaced visit still waits from, and with it what is left
  // of that start's bound. A new press wins over that start (above). Back, Forward and a push with
  // no press hand nothing on: the mark would count the time the person spent on the page they
  // left. A visit with no screen keeps no start (`startBrowserVisit`), so a replace from it hands
  // nothing on: a route that replaces its own address names the screen of the page it lands on, as
  // `/replies` does.
  return replaced ? previous?.firstScreenStart : undefined;
}

/** `replaced` is true when the router reached this visit by replacing the address (react-router's
 *  REPLACE: `<Navigate replace>`, `navigate(to, { replace: true })`). */
export function startBrowserVisit(
  path: string,
  pattern: string,
  screen: BrowserScreen | undefined,
  issueKey: string | undefined,
  replaced = false
): void {
  if (!rumTracking() || visit?.path === path) return;
  const start = visitStart(path, visit, replaced);
  firstVisit = false;
  navigationPress = undefined;
  cancelFirstScreen?.();
  clearNamedPresses("view");
  liveTimings.cancelLiveDraws();
  const route: RouteVisit = { firstScreenStart: undefined, issueKey, path, pattern, screen };
  visit = route;
  startRumView(pattern);
  const main = document.getElementById("main-content");
  if (screen === undefined || start === undefined || main === null || document.hidden) return;
  route.firstScreenStart = start;
  cancelFirstScreen = draws.waitForFirstScreen(
    (visibility) => stillHere(route, visibility),
    start,
    main,
    FIRST_SCREEN_TARGETS[screen],
    (draw) =>
      rumMark(TIMING_MARK.firstScreen, {
        ...draw.context,
        duration_ms: draw.at - start,
        ...(issueKey === undefined ? {} : { issue_key: issueKey }),
      }),
    {
      // Only the live view counts a turn's raw text as drawn while its Markdown is formatted.
      allowPendingMarkdown: screen === "live",
      overBound: () =>
        rumMark(TIMING_MARK.firstScreen, {
          over_bound_ms: PRESS_LIMIT_MS,
          ...(issueKey === undefined ? {} : { issue_key: issueKey }),
        }),
      stopped: () => {
        cancelFirstScreen = undefined;
        // A page that replaces its address from an effect is drawn by React in a later task, and a
        // frame between the two stops this watcher because the address moved. The visit still
        // waited for its first screen when it was replaced, so it keeps its start for that page.
        if (location.pathname === route.path) route.firstScreenStart = undefined;
      },
    }
  );
}

interface PressState {
  readonly started: number;
  readonly eventType: string;
  readonly target: EventTarget | null;
  readonly visit: RouteVisit;
  attempted: boolean;
  /** How many attempts of the press's read or write went out timed for it (`timeRequest`): its
   *  first and each retry, while the press is recent. */
  attempts: number;
  /** The press's run has ended: it sent its mark, measured or over its bound, or gives none
   *  (`dropNamedPress`). No attempt is timed for it after that. */
  marked?: true;
  result?: NamedWriteResult;
  /** The start of the press's first timed attempt: no result of its write draws before it. */
  requestStartedAt?: number;
  /** The route of the press's timed attempt while that attempt is out. */
  requestOut?: PressRoute;
  /** The request that answered the press (`finishNamedRequest`). */
  request?: PressAnswer;
  /** Cancels the press's bound (`armBound`). */
  cancelBound?: () => void;
}

/** The request that answered a press, as its mark names it, and how many timed attempts of it
 *  went out, the answering one included. */
interface PressAnswer {
  readonly attempts: number;
  readonly fields: AnsweredRequest;
}

export type NamedInboxPress = PressState & { readonly name: typeof TIMING_MARK.inboxOpen };

type NamedWritePress = PressState &
  (
    | { readonly name: typeof TIMING_MARK.liveSend }
    | { readonly name: typeof TIMING_MARK.issueComment }
    | {
        readonly name: typeof TIMING_MARK.askAnswer;
        readonly answerId: string;
        readonly previousAnswerAt: string | undefined;
      }
  );
export type NamedPress = NamedInboxPress | NamedWritePress;

const CONVERSATION_PANEL = "#issue-conversation-panel";

export function beginNamedPress(
  name: NamedPressName,
  event: Pick<Event, "isTrusted" | "target" | "timeStamp" | "type"> | undefined,
  issueKey?: string | null
): NamedPress | undefined {
  const route = visit;
  if (event?.isTrusted !== true || route === undefined || !stillHere(route)) return;
  if (name === TIMING_MARK.inboxOpen) {
    if (route.screen !== "inbox") return;
  } else if (name === TIMING_MARK.liveSend) {
    if (route.screen !== "live") return;
  } else if (route.issueKey === undefined || route.issueKey !== issueKey) {
    return;
  }
  const press: PressState = {
    attempted: false,
    attempts: 0,
    eventType: event.type,
    started: event.timeStamp,
    target: event.target,
    visit: route,
  };
  if (name !== TIMING_MARK.askAnswer) return { ...press, name };

  // An issue visit covers every tab and the margin. Only the Conversation panel owns this mark.
  const form =
    event.target instanceof Element
      ? event.target.closest(`#main-content ${CONVERSATION_PANEL} [data-ask-answer-form]`)
      : null;
  const answerId = form?.getAttribute("data-ask-answer-form");
  if (!isSavedWriteId(answerId)) return;
  // Changing an answer hides the completion while the form is open.
  const previousAnswerAt = form?.getAttribute("data-ask-answer-at") ?? undefined;
  return { ...press, answerId, name, previousAnswerAt };
}

function pressInTime(press: NamedPress, at = performance.now()): boolean {
  const elapsed = at - press.started;
  return elapsed >= 0 && elapsed < PRESS_LIMIT_MS;
}

function recent(press: NamedPress): boolean {
  return pressInTime(press) && stillHere(press.visit);
}

/** Arms `press`'s bound, at its start plus `PRESS_LIMIT_MS`, once: `reached` runs there unless the
 *  bound ends first. A page hidden at any moment from the arming to the bound ends it, since the
 *  person was not shown the whole wait. A new visit and an identity change end every bound
 *  (`clearNamedPresses`). */
function armBound(press: NamedPress, reached: () => void): () => void {
  if (press.cancelBound !== undefined) return press.cancelBound;
  if (pressBounds.size === PRESS_LIMIT) pressBounds.values().next().value?.();
  const end = (): boolean => {
    if (!pressBounds.delete(end)) return false;
    clearTimeout(timeout);
    document.removeEventListener("visibilitychange", onVisibilityChange);
    return true;
  };
  const onVisibilityChange = () => {
    if (document.hidden) end();
  };
  const timeout = setTimeout(() => {
    if (end()) reached();
  }, untilBound(press.started));
  document.addEventListener("visibilitychange", onVisibilityChange);
  pressBounds.add(end);
  press.cancelBound = end;
  return end;
}

/** Arms an Inbox open's bound where the open begins. At the bound, an open whose run has not
 *  ended (`marked`), that is still the current selection (`isCurrent`) and whose visit is shown
 *  sends its over-bound mark: with its answered read; or, while its thread's own read is out, that
 *  read's route and `request_pending`, whether an attempt of it timed for the open is out or the
 *  read is out otherwise (`readOut`): already out at its press, or waiting for the page's retry
 *  after a failed attempt. It names no other read its result waits on, such as a document read,
 *  and carries no request field when its own read is not out. The cancel it returns ends the
 *  bound once the open is no longer the selection. */
export function armInboxOpenBound(
  press: NamedInboxPress,
  isCurrent: () => boolean,
  readOut: () => InboxPressRoute | undefined
): () => void {
  return armBound(press, () => {
    if (press.marked || !isCurrent() || !stillHere(press.visit)) return;
    press.marked = true;
    const { request } = press;
    const out = request === undefined ? (press.requestOut ?? readOut()) : undefined;
    rumMark(press.name, {
      over_bound_ms: PRESS_LIMIT_MS,
      ...namedPressContext(press),
      ...(request !== undefined
        ? request.fields
        : out === undefined
          ? {}
          : { request_pending: true as const, request_route: out }),
    });
  });
}

/** At a write press's bound, which ends its result watch, a press that sent no mark and whose visit
 *  is shown sends its over-bound mark, with its answered request, or its route when no attempt of
 *  that request has answered yet: one is out, or none is, before the first or between two. */
function markWriteOverBound(press: NamedWritePress): void {
  endRun(press);
  press.result?.cancel();
  if (!stillHere(press.visit)) return;
  const { request } = press;
  rumMark(press.name, {
    over_bound_ms: PRESS_LIMIT_MS,
    ...namedPressContext(press),
    ...(request === undefined
      ? { request_pending: true as const, request_route: TIMED_WRITE_ROUTES[press.name] }
      : request.fields),
  });
}

/** A press that gives no mark, no measured one and no over-bound one: a write that ended with no
 *  answer a timed attempt of it took (`endNamedWrite`) or whose answer cannot be timed, a press
 *  whose result cannot be told apart or is no longer watched, and an Inbox open whose read the
 *  page gave up on after its last retry (`useInboxOpenTiming`). A failed attempt drops nothing:
 *  the page may try the read or the write again, and each attempt is timed (`timeRequest`). */
export function dropNamedPress(press: NamedPress): void {
  endRun(press);
  press.result?.cancel();
  press.cancelBound?.();
}

/** Ends `press`'s run: it sends no mark after this, and no attempt is timed for it. */
function endRun(press: NamedPress): void {
  press.marked = true;
  if (press.name !== TIMING_MARK.inboxOpen) forgetNamedWrite(press);
}

/** The press each keyed write's attempts are timed for, under the write's key
 *  (`registerNamedWrite`), until that write is answered or the press's run ends. */
const namedWrites = new Map<string, NamedWritePress>();

function forgetNamedWrite(press: NamedWritePress): void {
  for (const [key, held] of namedWrites) {
    if (held === press) namedWrites.delete(key);
  }
}

/** The keyed write under `key` ended with no answer a timed attempt of it took: Dispatch refused
 *  it, the page stopped trying it, the person discarded it, or the page let it go; or it landed
 *  with no answer, or with one that no timed attempt took. Its press gives no mark. A write whose
 *  timed attempt took its answer has left `namedWrites` already, and its press goes on watching
 *  for its result. The write store calls this as each write ends, with the key it was pressed
 *  under (`Writes`). */
export function endNamedWrite(key: string): void {
  const press = namedWrites.get(key);
  if (press !== undefined) dropNamedPress(press);
}

/** Times each attempt of the keyed write under `key` for `press`, the press the UI started that
 *  write with (`timeNamedWrite`), its first and every retry, until one of them is answered or the
 *  press's run ends. A press an attempt has taken is never registered again. */
export function registerNamedWrite(key: string, press: NamedPress | undefined): void {
  if (
    press === undefined ||
    press.name === TIMING_MARK.inboxOpen ||
    press.attempted ||
    !recent(press)
  ) {
    return;
  }
  if (namedWrites.size === PRESS_LIMIT) {
    const oldest = namedWrites.values().next().value;
    // No later attempt of that write can be timed for its press, so its run gives no mark.
    if (oldest !== undefined) dropNamedPress(oldest);
  }
  namedWrites.set(key, press);
  armBound(press, () => markWriteOverBound(press));
}

/** The press an attempt of the keyed write under `key` to `route` is timed for, while that press
 *  is recent. A press past its bound or off its shown visit gives no mark: no attempt of its
 *  write is timed for it from then on. */
function namedWriteFor(key: string, route: WritePressRoute): NamedWritePress | undefined {
  const press = namedWrites.get(key);
  if (press === undefined || TIMED_WRITE_ROUTES[press.name] !== route) return;
  if (recent(press)) return press;
  dropNamedPress(press);
}

/** Takes the answer to the press's timed attempt that started at `startedAt` as the request that
 *  answered the press, as its mark names it: with its timing ID `id`; as Dispatch's replay of the
 *  answer it keeps for a write's key, with no timing ID; or, on a retry answered with neither, by
 *  its route alone, since the result waited for that request. A first attempt answered with
 *  neither, and an answer past the press's bound or off its view, names no request: a write's
 *  press then gives no mark, and an Inbox open's mark names no request. */
function finishNamedRequest(
  press: NamedPress,
  route: PressRoute,
  startedAt: number,
  id: string | null,
  replayed: boolean
): void {
  const at = performance.now();
  const fields =
    pressInTime(press, at) && (press.result !== undefined ? rumTracking() : stillHere(press.visit))
      ? answeredFields(press, route, at - startedAt, id, replayed)
      : undefined;
  if (fields !== undefined) press.request = { attempts: press.attempts, fields };
  else if (press.name !== TIMING_MARK.inboxOpen) dropNamedPress(press);
}

function answeredFields(
  press: NamedPress,
  route: PressRoute,
  ms: number,
  id: string | null,
  replayed: boolean
): AnsweredRequest | undefined {
  if (ms > 0 && id !== null && TIMING_UUID.test(id)) {
    return {
      request_id: id,
      request_ms: ms,
      request_route: route,
      ...(replayed ? { request_replayed: true as const } : {}),
    };
  }
  if (ms > 0 && replayed) return { request_ms: ms, request_replayed: true, request_route: route };
  if (press.attempts > 1 && !replayed) return { request_route: route };
}

/** This watches a committed result. A reused node's paint for the previous row is too old. */
export function drawInboxOpenResult(
  press: NamedInboxPress,
  selector: string,
  isCurrent: () => boolean,
  matchesResponse: boolean
): (() => void) | undefined {
  const root = document.getElementById("main-content");
  if (root === null || press.marked || !recent(press) || !isCurrent()) return;
  const request = matchesResponse ? press.request : undefined;
  const committedAt = performance.now();
  makeRoomForNamedDraw();
  const cancel = draws.waitForDraw(
    () => !press.marked && recent(press) && isCurrent(),
    committedAt,
    root,
    selector,
    (draw) => {
      if (!press.marked && recent(press) && isCurrent()) {
        press.marked = true;
        press.cancelBound?.();
        delete press.request;
        const context = namedResultContext(press, draw);
        rumMark(
          press.name,
          request === undefined ? context : { ...context, ...measuredFields(request) }
        );
      }
    },
    {
      // The open's bound counts from its press, not from the commit.
      started: press.started,
      stopped: () => namedDraws.delete(watcher),
      watchScroll: true,
    }
  );
  const watcher = { cancel, leaveView: cancel, press };
  namedDraws.add(watcher);
  return cancel;
}

/** A measured mark's request fields: the answering request's, and the attempts it took from the
 *  second on and on every replay. */
function measuredFields({ attempts, fields }: PressAnswer): MeasuredRequest {
  return attempts > 1 || fields.request_replayed === true
    ? { ...fields, request_attempts: attempts }
    : fields;
}

function emitNamedResult(press: NamedWritePress, draw: Draw, viewTiming?: PressEventTiming): void {
  const request = press.request;
  if (request === undefined || press.marked) return;
  endRun(press);
  press.cancelBound?.();
  rumMark(press.name, {
    ...namedResultContext(press, draw, viewTiming),
    ...measuredFields(request),
  });
}

function namedResultContext(press: NamedPress, draw: Draw, viewTiming?: PressEventTiming) {
  return {
    ...draw.context,
    duration_ms: draw.at - press.started,
    ...namedPressContext(press, viewTiming),
  };
}

/** What a named press's mark, measured or over its bound, says of the press itself. */
function namedPressContext(press: NamedPress, viewTiming?: PressEventTiming) {
  const onPressView = stillHere(press.visit, "allow-hidden");
  const timing = visit === press.visit ? namedPressEventTiming(press) : viewTiming;
  const { issueKey, pattern } = press.visit;
  return {
    ...timing,
    ...(issueKey === undefined ? {} : { issue_key: issueKey }),
    press_to_mark_ms: performance.now() - press.started,
    ...(onPressView ? {} : { press_view: pattern }),
  };
}

function namedPressEventTiming(press: NamedPress): PressEventTiming | undefined {
  acceptPresses(eventObserver?.takeRecords() ?? []);
  let timing: EventPaint | undefined;
  for (const entry of recentPresses) {
    if (entry.name !== press.eventType || Math.abs(entry.startTime - press.started) >= 1) {
      continue;
    }
    if (
      entry.target !== press.target &&
      (entry.target !== null || entry.startTime !== press.started)
    ) {
      continue;
    }
    if (timing !== undefined) return;
    timing = entry;
  }
  if (timing === undefined) return;
  return {
    event_duration_ms: timing.duration,
    input_delay_ms: timing.processingStart - timing.startTime,
    presentation_ms: Math.max(0, timing.startTime + timing.duration - timing.processingEnd),
    processing_ms: timing.processingEnd - timing.processingStart,
  };
}

const COMMENT_ROW = "[data-issue-comment-result]";

/** The selectors of the live view's saved turns: the turn of the saved message `id`, or every
 *  saved turn when `id` is left out, and, when `content` is given, what it matches inside such a
 *  turn. A stored row names its message in `data-message-id`. The person's own Send row keeps its
 *  `send:` id there after storage, names its stored message in `data-dispatch-turn`, and is saved
 *  once it is no longer held (`UserMessage`). */
function savedTurns(id?: string, content?: string) {
  const value = id === undefined ? `^="${DISPATCH_TURN_PREFIX}"` : `="${dispatchId(id)}"`;
  const inner = content === undefined ? "" : ` ${content}`;
  const message = `[data-message-id${value}]`;
  const named = `[data-dispatch-turn${value}]`;
  const user = "[data-agent-turn=user]";
  const stored = `${user}${message}${inner}`;
  return {
    /** Every turn that names a saved message, the person's or another's, held or not. */
    any: `${message}${inner}, ${named}${inner}`,
    /** The person's saved messages: their stored rows, and their Send rows no longer held. */
    sends: `${stored}, ${user}${named}:not([data-send-held])${inner}`,
    /** The person's stored rows. */
    stored,
  };
}

const SAVED_TURNS = savedTurns();
const SAVED_TURN_CONTENT = savedTurns(undefined, LIVE_TURN_CONTENT);
const NAMED_DRAW_ATTRIBUTES = [
  ...DRAW_ATTRIBUTES,
  "data-agent-turn",
  "data-ask-answer-at",
  "data-ask-answer-result",
  "data-dispatch-turn",
  "data-issue-comment-result",
  "data-message-id",
  "data-send-held",
];

interface NamedDrawTargets {
  readonly root: Element;
  readonly scan: (found: (element: Element) => void) => void;
  /** `painted` is an element-timing entry: the element's first paint, not a sampled frame. */
  readonly keyOf: (element: Element, painted: boolean) => string | undefined;
  readonly narrow: (key: string) => void;
  readonly current: (() => boolean) | undefined;
  readonly excluded: ReadonlySet<string>;
}

interface SavedRowTarget {
  readonly root: Element;
  readonly rows: string;
  readonly rowKey: (row: Element) => string | undefined;
  readonly results: string;
  /** The results whose first paint can be their save. A result painted before it was saved
   *  draws its save only in the frames sampled. */
  readonly paintedResults?: string;
  readonly narrowedResults?: (key: string) => string;
  readonly exclude?: { readonly root: Element; readonly rows: string };
  readonly previousKey?: string | undefined;
  readonly current?: () => boolean;
}

function describeSavedRow(press: NamedWritePress, main: Element): SavedRowTarget | undefined {
  switch (press.name) {
    case TIMING_MARK.liveSend: {
      const root =
        press.target instanceof Element
          ? press.target.closest(`${LIVE_FRONT}[data-session-id]`)
          : null;
      if (root === null || !main.contains(root)) return;
      return {
        current: () => root.matches(LIVE_FRONT),
        exclude: { root: main, rows: SAVED_TURNS.any },
        narrowedResults: (key) => savedTurns(key, LIVE_TURN_CONTENT).sends,
        paintedResults: SAVED_TURN_CONTENT.stored,
        results: SAVED_TURN_CONTENT.sends,
        root,
        rowKey: (row) => {
          const turn =
            row.getAttribute("data-dispatch-turn") ?? row.getAttribute("data-message-id");
          const id = turn?.startsWith(DISPATCH_TURN_PREFIX)
            ? turn.slice(DISPATCH_TURN_PREFIX.length)
            : undefined;
          return isSavedWriteId(id) ? id : undefined;
        },
        rows: SAVED_TURNS.sends,
      };
    }
    case TIMING_MARK.askAnswer: {
      const root = main.querySelector(CONVERSATION_PANEL);
      if (root === null) return;
      const rows = `[data-ask-answer-result="${press.answerId}"]`;
      return {
        previousKey: press.previousAnswerAt,
        results: rows,
        root,
        rowKey: (row) => row.getAttribute("data-ask-answer-at") || undefined,
        rows,
      };
    }
    case TIMING_MARK.issueComment:
      return {
        narrowedResults: (key) => `[data-issue-comment-result="${key}"]`,
        results: COMMENT_ROW,
        root: main,
        rowKey: (row) => {
          const id = row.getAttribute("data-issue-comment-result");
          return isSavedWriteId(id) ? id : undefined;
        },
        rows: COMMENT_ROW,
      };
  }
}

function savedRowTargets(press: NamedWritePress): NamedDrawTargets | undefined {
  const main = document.getElementById("main-content");
  if (main === null) return;
  const target = describeSavedRow(press, main);
  if (target === undefined) return;
  const { root } = target;
  const baseline = target.exclude ?? target;
  // Exclude identities, not DOM nodes: a pre-existing saved row can be remounted or revealed.
  const excluded = new Set<string>();
  if (target.previousKey !== undefined) excluded.add(target.previousKey);
  for (const row of baseline.root.querySelectorAll(baseline.rows)) {
    const key = target.rowKey(row);
    if (key !== undefined) excluded.add(key);
  }
  let scanSelector = target.results;
  return {
    current: target.current,
    excluded,
    keyOf: (element, painted) => {
      if (!element.matches(painted ? (target.paintedResults ?? target.results) : target.results)) {
        return;
      }
      const row = element.closest(target.rows);
      if (row !== null && root.contains(row)) return target.rowKey(row);
    },
    narrow: (key) => {
      if (target.narrowedResults !== undefined) scanSelector = target.narrowedResults(key);
    },
    root,
    scan: (found) => {
      for (const element of root.querySelectorAll(scanSelector)) found(element);
    },
  };
}

interface NamedWriteResult {
  readonly cancel: () => void;
  readonly confirm: (key: string) => void;
}

type CandidateDraw = Draw | { element: Element; frame: number; lower: number };

function startWatchingNamedWrite(press: NamedWritePress): void {
  const targets = savedRowTargets(press);
  if (targets === undefined || !targets.root.isConnected) return;
  makeRoomForNamedDraw();

  const { root } = targets;
  const candidates = new Map<string, CandidateDraw>();
  let confirmed: string | undefined;
  let viewTiming: PressEventTiming | undefined;
  let frame = 0;
  const cancel = () => {
    if (!namedDraws.delete(watcher)) return;
    watch.stop();
    document.removeEventListener("visibilitychange", onVisibilityChange);
    clearTimeout(timeout);
    delete press.result;
    candidates.clear();
  };
  const leaveView = () => {
    // Leave the old surface without losing a draw that the pending response can still confirm.
    // A candidate seen in only one frame has not given a draw measurement.
    if (!watch.stop()) return;
    document.removeEventListener("visibilitychange", onVisibilityChange);
    for (const [key, candidate] of candidates) {
      if ("lower" in candidate) candidates.delete(key);
    }
    if (candidates.size === 0) cancel();
  };
  function onVisibilityChange() {
    if (document.hidden) leaveView();
  }
  const emit = () => {
    if (confirmed === undefined) return;
    const draw = candidates.get(confirmed);
    if (draw === undefined || "lower" in draw) return;
    cancel();
    if (pressInTime(press) && rumTracking()) emitNamedResult(press, draw, viewTiming);
  };
  const keep = (key: string, candidate: CandidateDraw) => {
    if (!candidates.has(key) && candidates.size === PRESS_LIMIT) {
      // A later measurement could not prove it was the first for an omitted candidate, and a
      // result that cannot be told apart is no sign of a slow one.
      dropNamedPress(press);
      return;
    }
    candidates.set(key, candidate);
  };
  const keyOf = (element: Element, painted: boolean): string | undefined => {
    if (!namedDraws.has(watcher) || !root.contains(element)) return;
    const key = targets.keyOf(element, painted);
    if (
      key !== undefined &&
      (confirmed === undefined || key === confirmed) &&
      !targets.excluded.has(key)
    ) {
      return key;
    }
  };
  const surfaceIsCurrent = () => root.isConnected && targets.current?.() !== false;
  const drawn = (entry: ElementPaint) => {
    const since = press.requestStartedAt;
    if (since === undefined || entry.element === null) return;
    const key = keyOf(entry.element, true);
    if (
      key === undefined ||
      !recent(press) ||
      !surfaceIsCurrent() ||
      !Number.isFinite(entry.renderTime) ||
      entry.renderTime <= since ||
      entry.renderTime > performance.now() ||
      !visible(entry.element)
    ) {
      return;
    }
    const prior = candidates.get(key);
    if (prior !== undefined && !("lower" in prior) && prior.at < entry.renderTime) return;
    keep(key, elementDraw(entry));
    emit();
  };
  const sample = () => {
    const at = performance.now();
    if (!pressInTime(press, at) || !rumTracking()) return cancel();
    if (!stillHere(press.visit) || !surfaceIsCurrent()) return leaveView();
    const since = press.requestStartedAt;
    if (since === undefined) return;
    if (at <= since) return watch.queue();
    frame++;
    targets.scan((element) => {
      const key = keyOf(element, false);
      if (key === undefined) return;
      const prior = candidates.get(key);
      if (prior !== undefined && (!("lower" in prior) || prior.frame === frame)) return;
      if (prior?.element === element && prior.frame === frame - 1) {
        // A scroll can move the same result off-screen between samples.
        keep(key, boundedDraw(prior.lower, at));
      } else if (visible(element)) {
        keep(key, { element, frame, lower: at });
      }
    });
    for (const [key, candidate] of candidates) {
      if (!("lower" in candidate)) continue;
      if (candidate.frame === frame) watch.queue();
      else candidates.delete(key);
    }
    emit();
  };
  const watch = draws.watchFrames(root, drawn, sample, true, NAMED_DRAW_ATTRIBUTES);
  const timeout = setTimeout(cancel, untilBound(press.started));
  document.addEventListener("visibilitychange", onVisibilityChange);
  const watcher = {
    cancel,
    leaveView: () => {
      leaveView();
      if (visit === press.visit && candidates.size !== 0) viewTiming = namedPressEventTiming(press);
    },
    press,
  };
  namedDraws.add(watcher);
  press.result = {
    cancel,
    confirm: (key) => {
      if (targets.excluded.has(key)) return dropNamedPress(press);
      if (!stillHere(press.visit) || !surfaceIsCurrent()) leaveView();
      confirmed = key;
      targets.narrow(key);
      for (const candidate of candidates.keys()) {
        if (candidate !== key) candidates.delete(candidate);
      }
      if (draws.isWatching(drawn) && recent(press)) draws.flush();
      emit();
      if (!draws.isWatching(drawn)) cancel();
    },
  };
}

function recordNamedWriteAnswer(press: NamedWritePress, answer: unknown): void {
  if (press.request === undefined || typeof answer !== "object" || answer === null) {
    dropNamedPress(press);
    return;
  }
  if (press.name === TIMING_MARK.askAnswer) {
    if (
      "id" in answer &&
      answer.id === press.answerId &&
      "state" in answer &&
      answer.state === "answered" &&
      "answer" in answer &&
      typeof answer.answer === "object" &&
      answer.answer !== null &&
      "at" in answer.answer &&
      typeof answer.answer.at === "string" &&
      answer.answer.at !== ""
    ) {
      press.result?.confirm(answer.answer.at);
      return;
    }
  } else if ("id" in answer && isSavedWriteId(answer.id)) {
    press.result?.confirm(answer.id);
    return;
  }
  dropNamedPress(press);
}

/** The transport reports each HTTP attempt and its outcome without knowing what it times. */
export interface BrowserRequestTiming {
  attempt(): [string, string] | undefined;
  received(response: Response): void;
  answered(response: Response, value: unknown): void;
  failed(): void;
}

const TIMING_HEADER: [string, string] = [DISPATCH_TIMING_HEADER, "1"];

/** Times each attempt of one exchange for `press` while its run is on and it is recent: its first
 *  attempt, and every later one, whether this exchange repeats it (`retryNoRoute`) or the read or
 *  the write is made again (`useInboxOpenRead`, `timeNamedWrite`). */
function timeRequest(
  route: PressRoute,
  press: NamedPress | undefined,
  send?: SendTiming
): BrowserRequestTiming | undefined {
  if (press === undefined && send === undefined) return;
  let named = false;
  // This exchange's latest timed attempt: its start, and its count among the press's attempts.
  let startedAt = 0;
  let timedAttempt = 0;
  return {
    attempt() {
      named = false;
      if (press !== undefined && !press.marked) {
        if (recent(press)) {
          if (!press.attempted && press.name !== TIMING_MARK.inboxOpen) {
            startWatchingNamedWrite(press);
          }
          startedAt = performance.now();
          press.requestStartedAt ??= startedAt;
          timedAttempt = ++press.attempts;
          delete press.request;
          press.requestOut = route;
          named = true;
        }
        press.attempted = true;
      }
      if (send !== undefined) liveTimings.startSendAttempt(send);
      return named ? TIMING_HEADER : undefined;
    },
    received(response) {
      if (response.redirected) named = false;
    },
    answered(response, value) {
      const replayed = response.headers.has(IDEMPOTENCY_REPLAYED_HEADER);
      if (send !== undefined) liveTimings.recordSendAnswer(send, value, replayed);
      // An attempt that a later attempt for the same press has replaced answers nothing of it.
      if (press === undefined || press.marked || press.attempts !== timedAttempt) return;
      delete press.requestOut;
      if (named) {
        // A write's answer ends its trying: no attempt of it follows to time.
        if (press.name !== TIMING_MARK.inboxOpen) forgetNamedWrite(press);
        const id = response.headers.get(DISPATCH_TIMING_ID_HEADER);
        finishNamedRequest(press, route, startedAt, id, replayed);
        if (press.name !== TIMING_MARK.inboxOpen) recordNamedWriteAnswer(press, value);
      } else if (press.name !== TIMING_MARK.inboxOpen) {
        dropNamedPress(press);
      }
    },
    failed() {
      if (press === undefined || press.attempts !== timedAttempt) return;
      delete press.requestOut;
      // A failed attempt ends no run: the page may make the read or the write again, and each
      // attempt is timed for the press. An Inbox open ends once the page gives its read up
      // (`useInboxOpenTiming`), and a write's press once the write ends with no answer
      // (`endNamedWrite`).
    },
  };
}

/** Times an attempt of an Inbox open's thread's own read for `press`, its first or a retry of it
 *  (`useInboxOpenRead`), while the open's run is on and the press is recent. */
export function timeInboxRead(
  route: InboxPressRoute,
  press: NamedPress | undefined
): BrowserRequestTiming | undefined {
  if (press?.name === TIMING_MARK.inboxOpen && !press.marked && recent(press)) {
    return timeRequest(route, press);
  }
}

export function timeNamedWrite(
  key: string,
  route: WritePressRoute
): BrowserRequestTiming | undefined {
  if (!rumTracking()) return;
  return timeRequest(
    route,
    namedWriteFor(key, route),
    route === TIMED_WRITE_ROUTES[TIMING_MARK.liveSend] ? liveTimings.sendTimingFor(key) : undefined
  );
}
