// The page's one live socket: one websocket to `GET /ws/live` per query client, over which every
// live subscription of the page runs. The Delivery and Pipeline pages' live-owned queries
// (`meta.live`, `api/queries.ts`'s three delivery reads) subscribe to their views (LEGION-690):
// Dispatch answers each with a snapshot, the matching GET route's body, and from then on sends only
// what changed, and this client writes both into the query cache with `setQueryData`, so the page
// renders them as any read. The event feed (`subscribeEvents`) and each agent live view
// (`subscribeAgent`) ride the same socket with handlers of their own. Nothing here reads on a
// timer: a lost socket reconnects and resumes every subscription, a delivery view from the last
// change it applied with the revisions it holds and the event feed from the last event it applied,
// and Dispatch answers what changed since. Dispatch rotates every socket once it reaches its age,
// or, behind Identity-Aware Proxy, once the assertion its upgrade carried expires (close 4001); the
// page reopens at once, with a fresh assertion, and shows nothing of it. The socket's address names
// the page's build, since a browser sets no header on a websocket, and Dispatch closes the socket of
// a retired build with 4002: the page stops reconnecting and asks the shell for a reload.

import type { AgentStreamResponder } from "@legion/contracts";
import { LIVE_SOCKET_MAX_AGE_CLOSE } from "@legion/contracts/dispatch-api-constants";
import {
  LIVE_SOCKET_BUILD_RETIRED_CLOSE,
  LIVE_SOCKET_WEB_BUILD_PARAM,
} from "@legion/contracts/dispatch-api-limits";
import { hashKey, type QueryClient, type QueryKey, useQueryClient } from "@tanstack/react-query";
import { useSyncExternalStore } from "react";

import { applyDelta, applyRevs } from "../features/delivery/lib/applyDelta";
import type { DeliveryFreshness } from "../features/delivery/lib/freshness";
import type { SocketRoundTrip } from "../lib/timing-contract";
import { runningBuild } from "./build";
import { ApiError } from "./client";
import { requireBuildReload } from "./event-compatibility";
import { askSignInAgain } from "./query-client";
import { reachable, unreachable } from "./reachability";
import type {
  DeliveryLiveBody,
  DeliveryLiveDelta,
  DeliveryLiveRevs,
  DeliveryLiveSnapshot,
  DeliveryLiveView,
  LiveAgentFrame,
  LiveClientFrame,
  LiveEnded,
  LiveError,
  LiveServerFrame,
  LiveSubscribe,
} from "./types";

/** A socket that has carried no frame for this long, three of the server's 15 s heartbeats
 *  (`StreamHeartbeat`), is replaced. Any frame counts, `heartbeat` included: a browser never shows
 *  the page the socket's own pings. */
export const LIVE_SOCKET_SILENT_MS = 45_000;

/** Reconnecting this long reads as stuck: the page says live updates are not reaching it. */
export const LIVE_SOCKET_STUCK_MS = 120_000;

/** The window the first reconnect after a dropped connection is spread over: uniformly in
 *  [0, 2 s), a mean of 1 s. A Dispatch restart or roll drops every tab at the same moment;
 *  spread, their reconnects and the refreshes that follow each one reach the new process over two
 *  seconds instead of in one burst. */
export const RECONNECT_SPREAD_MS = 2_000;
const BASE_RECONNECT_DELAY_MS = 1_000;
const MAX_RECONNECT_DELAY_MS = 30_000;

/**
 * The wait before reconnect attempt `attempt` (0 for the first after a connection was lost).
 * Attempt 0 is spread over `RECONNECT_SPREAD_MS`. Each later attempt backs off exponentially
 * with equal jitter: half of `d = min(1 s × 2^attempt, 30 s)` plus a random share of the other
 * half, so tabs whose first try failed together stay spread without any waiting less than d/2.
 */
export function reconnectDelayMs(attempt: number, random: () => number = Math.random): number {
  if (attempt === 0) {
    return random() * RECONNECT_SPREAD_MS;
  }
  const ceiling = Math.min(BASE_RECONNECT_DELAY_MS * 2 ** attempt, MAX_RECONNECT_DELAY_MS);
  return ceiling / 2 + random() * (ceiling / 2);
}

/** How often the socket is checked for silence, from its creation until the page lets it go. */
const SILENCE_CHECK_MS = 15_000;
/** A lost sign-in is checked at most this often, however often the socket fails. */
const SIGN_IN_CHECK_MS = 30_000;
/** Dispatch closes every socket with this code when it shuts down: the page reconnects within the
 *  first attempt's spread (`reconnectDelayMs(0)`), whatever backoff earlier failures built. */
const SERVICE_RESTART = 1012;
/** Dispatch closes a socket with this code once its caller no longer resolves (signed out). */
const CALLER_GONE = 1008;
/** The code the page closes a socket with before it opens another: a silent one, or one whose
 *  process refused a frame of a subscription the page holds. */
const REPLACED = 4000;

/** The status the matching GET route answers each error frame's code with, so the page's error
 *  handling (`isDeliveryNotConfigured`, the shared retry policy) reads a live refusal as it read
 *  the route's. Any other code is the server's own failure. */
const ERROR_STATUS: Readonly<Partial<Record<string, number>>> = {
  BUILD_RETIRED: 410,
  DELIVERY_NOT_CONFIGURED: 404,
  INVALID_FRAME: 400,
  INVALID_QUERY: 400,
};

/** What each subscription of a page whose build Dispatch retired (`LIVE_SOCKET_BUILD_RETIRED_CLOSE`)
 *  fails with, as Dispatch's refusal of it would read: no socket carries it again until the page
 *  reloads. */
const BUILD_RETIRED: LiveError = {
  type: "error",
  code: "BUILD_RETIRED",
  message: "This page runs a version of Dispatch that is retired: reload it to receive updates",
};

export type LiveSocketConnection = "connecting" | "open" | "reconnecting" | "closed";

/** The freshness row's verdict as Dispatch last sent it in a `freshness` frame, which it sends to
 *  every subscriber when the verdict changes and to a subscription right after its first answer:
 *  the freshness object and the sources past their threshold. */
export interface DeliveryLiveVerdict {
  readonly freshness: DeliveryFreshness;
  readonly stale: readonly string[];
}

export interface LiveSocketState {
  /** `connecting` while the first socket since nothing was subscribed opens, `open` while a socket
   *  is connected and while it is replaced after Dispatch rotated it (4001), `reconnecting` from
   *  any other loss, a failed first handshake included, until the next open, `closed` while
   *  nothing is subscribed. */
  readonly state: LiveSocketConnection;
  /** While reconnecting, when the socket was lost (epoch milliseconds); otherwise null. */
  readonly since: number | null;
  /** True once the state has been `reconnecting` for `LIVE_SOCKET_STUCK_MS`; false again at the
   *  next open. */
  readonly stuck: boolean;
  /** When the newest change the page applied was recorded (a snapshot's or delta's `changed_at`);
   *  null before any, or while Dispatch's change log is empty. */
  readonly changedAt: string | null;
  readonly verdict: DeliveryLiveVerdict | null;
}

/** The event feed's side of its subscription. */
export interface EventsHandlers {
  /** The decimal id of the last event the page applied, or null: the subscription resumes after
   *  it. Read each time the subscription is sent. */
  since(): string | null;
  /** The subscription's `events_start`: the id it starts after, which the feed adopts as its
   *  cursor when it holds none. `afterGap` is false on its first start and after a 4001; true when
   *  events may have been missed since it last started - its socket was lost, a failed attempt
   *  before the first open included, or Dispatch ended or refused it - however many sends it took
   *  to start again, so a gap is reported once. `replayComplete` is the start's `replay_complete`:
   *  Dispatch replays every event after the resume it was sent, so the gap, if any, lost nothing
   *  that the replay does not carry. */
  onStart(since: string, afterGap: boolean, replayComplete: boolean): void;
  onEvent(id: string, event: unknown): void;
}

interface MeasuredSocketRoundTrip extends SocketRoundTrip {
  record(roundTripMs: number | undefined): void;
  end(): void;
}

function createSocketRoundTrip(): MeasuredSocketRoundTrip {
  let latest: number | undefined;
  let ended = false;
  const waiting = new Set<(roundTripMs: number | undefined) => void>();
  const finish = (roundTripMs: number | undefined) => {
    for (const done of waiting) {
      waiting.delete(done);
      done(roundTripMs);
    }
  };
  return {
    latest: () => latest,
    waitForFirst(done: (roundTripMs: number | undefined) => void) {
      if (ended || latest !== undefined) {
        done(ended ? undefined : latest);
        return () => {};
      }
      waiting.add(done);
      return () => {
        waiting.delete(done);
      };
    },
    record(roundTripMs: number | undefined) {
      if (ended || roundTripMs === undefined) return;
      latest = roundTripMs;
      finish(roundTripMs);
    },
    end() {
      ended = true;
      finish(undefined);
    },
  };
}

/** An agent live view's side of its subscription. */
export interface AgentHandlers {
  onResponder(data: AgentStreamResponder): void;
  /** The session's replay, as the session published it: Dispatch relays it unread
   *  (`LiveAgentFrame`), so the handler checks it before it renders it. */
  onReplay(data: unknown): void;
  /** One frame the session published, unread by Dispatch as a replay is. */
  onFrame(data: unknown, receivedAt: number, roundTrip: SocketRoundTrip): void;
  /** Dispatch ended this subscription (`LiveEnded`): the relay fell behind or dropped the view.
   *  Told before the page sends the subscription again, which it does at once; the view's
   *  connection to the session has ended, and it rebuilds from the new subscription's replay. */
  onEnded(reason: LiveEnded["reason"]): void;
  /** An error frame for this subscription. Terminal: the page drops the subscription and never
   *  sends it again. */
  onUnavailable(code: string, message: string): void;
}

export interface LiveSocket {
  /** Subscribes `queryKey`'s query to the delivery `view`, replacing any subscription it held.
   *  Resolves with the snapshot's body, which is also written to the cache; every later change is
   *  written there. */
  subscribe(queryKey: QueryKey, view: DeliveryLiveView): Promise<DeliveryLiveBody>;
  /** Subscribes the event feed; returns the unsubscribe. */
  subscribeEvents(handlers: EventsHandlers): () => void;
  /** Subscribes session `sessionId`'s agent stream; returns the unsubscribe. */
  subscribeAgent(sessionId: string, handlers: AgentHandlers): () => void;
  state(): LiveSocketState;
  /** Whether the event feed is up: the socket open, and an events subscription on it started by
   *  Dispatch (`events_start`) since the page last sent it, with no send of it waiting. Dispatch
   *  that refuses a feed it started holds no subscription, and the page sends the feed again only
   *  after a backoff: the feed is down from the refusal until Dispatch starts that send. Dispatch
   *  that cannot start the feed - its database not answering - ends each send a second later with
   *  the socket still open: the feed is down from each send until its start, and while the page
   *  waits out its backoff. */
  eventsUp(): boolean;
  /** Calls `listener` with `state()` whenever it changes; returns the unsubscribe. */
  onState(listener: (state: LiveSocketState) => void): () => void;
  /** Ends every subscription and the socket. */
  close(): void;
}

/** A first load's promise and the two functions that settle it. */
interface PendingLoad {
  readonly promise: Promise<DeliveryLiveBody>;
  readonly resolve: (body: DeliveryLiveBody) => void;
  readonly reject: (reason: unknown) => void;
}

interface DeliverySubscription {
  readonly kind: "delivery";
  readonly id: string;
  readonly hash: string;
  readonly queryKey: QueryKey;
  readonly view: DeliveryLiveView;
  /** The last change applied, and what the page holds, once a snapshot arrived. */
  seq: string | null;
  revs: DeliveryLiveRevs | null;
  /** The first load's promise, until the snapshot or an error frame settles it. */
  pending: PendingLoad | null;
}

interface EventsSubscription {
  readonly kind: "events";
  readonly id: string;
  readonly handlers: EventsHandlers;
  /** Set when events may have been missed since the subscription last started: its socket was
   *  lost, or Dispatch ended or refused it. Cleared by the next `events_start`, which reports it
   *  (`onStart`). */
  gap: boolean;
  /** Whether Dispatch started it (`events_start`) since it was last sent. An `ended` that follows
   *  a start is sent again at once; one with no start since the send waits out the backoff a
   *  refusal does. */
  started: boolean;
  /** Dispatch's refusals of it, and its ends with no start between them, in a row since it last
   *  started: the backoff of its next send. */
  refusals: number;
  /** Cancels the send a refusal or an end scheduled, while one waits. */
  cancelRetry: (() => void) | undefined;
}

interface AgentSubscription {
  readonly kind: "agent";
  readonly id: string;
  readonly sessionId: string;
  readonly handlers: AgentHandlers;
}

type Subscription = DeliverySubscription | EventsSubscription | AgentSubscription;

/** The live route on this page's own origin, as the document socket builds its own, naming the
 *  page's build where it has one. */
function liveSocketUrl(): string {
  const protocol = window.location.protocol === "https:" ? "wss:" : "ws:";
  const build = runningBuild();
  const query =
    build === "" ? "" : `?${new URLSearchParams({ [LIVE_SOCKET_WEB_BUILD_PARAM]: build })}`;
  return `${protocol}//${window.location.host}/ws/live${query}`;
}

/** `fn` after `ms`, and the function that cancels it. */
function after(ms: number, fn: () => void): () => void {
  const handle = setTimeout(fn, ms);
  return () => clearTimeout(handle);
}

/** The wait before an events subscription Dispatch refused or ended unstarted is sent again, the
 *  `refusals`-th in a row: 1 s doubling to 30 s, give or take a quarter, so pages Dispatch refused
 *  together do not all ask again at the same moment. The socket is still open, so this is not a
 *  reconnect and keeps no first-attempt spread. */
function resubscribeDelayMs(refusals: number): number {
  const ceiling = Math.min(BASE_RECONNECT_DELAY_MS * 2 ** refusals, MAX_RECONNECT_DELAY_MS);
  return ceiling * (0.75 + Math.random() * 0.5);
}

export function createLiveSocket(queryClient: QueryClient): LiveSocket {
  const cache = queryClient.getQueryCache();
  const subs = new Map<string, Subscription>();
  const byHash = new Map<string, DeliverySubscription>();
  const listeners = new Set<(state: LiveSocketState) => void>();
  let roundTrip: MeasuredSocketRoundTrip | undefined;
  let current: LiveSocketState = {
    state: "closed",
    since: null,
    stuck: false,
    changedAt: null,
    verdict: null,
  };
  let changedSeq: bigint | null = null;
  let socket: WebSocket | null = null;
  let isOpen = false;
  let cancelReconnect: (() => void) | undefined;
  let stopSilenceCheck: (() => void) | undefined;
  let cancelStuck: (() => void) | undefined;
  let idleClose = false;
  // Set once Dispatch closed a socket because the page's build is retired: every later socket would
  // be closed the same way, so none opens.
  let retired = false;
  let attempt = 0;
  let lastFrameAt = 0;
  let signInCheckedAt = Number.NEGATIVE_INFINITY;
  let nextId = 0;

  const update = (next: Partial<LiveSocketState>) => {
    current = { ...current, ...next };
    for (const listener of listeners) listener(current);
  };

  const send = (frame: LiveClientFrame) => {
    if (socket !== null && isOpen) socket.send(JSON.stringify(frame));
  };

  const subscribeFrame = (sub: Subscription): LiveSubscribe => {
    switch (sub.kind) {
      case "delivery":
        return sub.seq !== null && sub.revs !== null
          ? {
              type: "subscribe",
              sub: sub.id,
              view: sub.view,
              resume: { seq: sub.seq, revs: sub.revs },
            }
          : { type: "subscribe", sub: sub.id, view: sub.view };
      case "events": {
        const since = sub.handlers.since();
        return since === null
          ? { type: "subscribe", sub: sub.id, view: { kind: "events" } }
          : { type: "subscribe", sub: sub.id, view: { kind: "events" }, resume: { since } };
      }
      case "agent":
        return {
          type: "subscribe",
          sub: sub.id,
          view: { kind: "agent", session_id: sub.sessionId },
        };
    }
  };

  /** Sends `sub` when a socket is open; otherwise the next open sends it. */
  const sendSubscribe = (sub: Subscription) => {
    if (socket === null || !isOpen) return;
    socket.send(JSON.stringify(subscribeFrame(sub)));
    if (sub.kind !== "events") return;
    sub.cancelRetry?.();
    sub.cancelRetry = undefined;
    sub.started = false;
  };

  /** Sends `sub` again once the backoff of its refusals and ends in a row (`refusals`) is over. */
  const resendLater = (sub: EventsSubscription) => {
    sub.cancelRetry?.();
    sub.cancelRetry = after(resubscribeDelayMs(sub.refusals), () => {
      sub.cancelRetry = undefined;
      sendSubscribe(sub);
    });
    sub.refusals += 1;
  };

  /** The subscription `id` names when it is one of `kind`. A frame for one the page already
   *  dropped was in flight when it did. */
  const held = <K extends Subscription["kind"]>(
    id: string,
    kind: K
  ): Extract<Subscription, { kind: K }> | undefined => {
    const sub = subs.get(id);
    if (sub === undefined) return undefined;
    if (sub.kind !== kind) {
      console.error(`live socket: a ${kind} frame for a ${sub.kind} subscription`, id);
      return undefined;
    }
    return sub as Extract<Subscription, { kind: K }>;
  };

  const noteChange = (seq: string, changedAt: string | null) => {
    const position = BigInt(seq);
    if (changedSeq !== null && position < changedSeq) return;
    changedSeq = position;
    if (changedAt !== current.changedAt) update({ changedAt });
  };

  const onSnapshot = (frame: DeliveryLiveSnapshot) => {
    const sub = held(frame.sub, "delivery");
    if (sub === undefined) return;
    sub.seq = frame.seq;
    sub.revs = frame.revs;
    queryClient.setQueryData(sub.queryKey, frame.body);
    sub.pending?.resolve(frame.body);
    sub.pending = null;
    noteChange(frame.seq, frame.changed_at);
  };

  const onDelta = (frame: DeliveryLiveDelta) => {
    const sub = held(frame.sub, "delivery");
    if (sub === undefined) return;
    if (sub.revs === null) {
      console.error("live socket: a delta arrived before its subscription's snapshot", frame);
      return;
    }
    queryClient.setQueryData<DeliveryLiveBody>(
      sub.queryKey,
      (data: DeliveryLiveBody | undefined) => (data === undefined ? data : applyDelta(data, frame))
    );
    sub.seq = frame.seq;
    sub.revs = applyRevs(sub.revs, frame.revs);
    noteChange(frame.seq, frame.changed_at);
    // A run that changed may be one whose drill-down is open; only an open one reads again.
    for (const run of frame.items.runs?.upsert ?? []) {
      void queryClient.invalidateQueries({ exact: true, queryKey: ["delivery", "run", run.id] });
    }
  };

  const onAgent = (frame: LiveAgentFrame, receivedAt: number, roundTrip: SocketRoundTrip) => {
    const sub = held(frame.sub, "agent");
    if (sub === undefined) return;
    switch (frame.event) {
      case "responder":
        return sub.handlers.onResponder(frame.data);
      case "replay":
        return sub.handlers.onReplay(frame.data);
      case "frame":
        return sub.handlers.onFrame(frame.data, receivedAt, roundTrip);
      default:
        console.error("live socket: an agent frame of an unknown event", frame satisfies never);
    }
  };

  const onEnded = (frame: LiveEnded) => {
    const sub = subs.get(frame.sub);
    if (sub === undefined) return;
    // Dispatch dropped this one subscription; the socket and every other subscription stay.
    if (sub.kind === "events") {
      sub.gap = true;
      // One that ended before it started - a database that does not answer ends each a second
      // after it is sent - waits out the backoff a refusal does rather than going again at once.
      if (!sub.started) return resendLater(sub);
    }
    if (sub.kind === "agent") sub.handlers.onEnded(frame.reason);
    sendSubscribe(sub);
  };

  const failDelivery = (sub: DeliverySubscription, frame: LiveError) => {
    const failure = new ApiError(ERROR_STATUS[frame.code] ?? 500, {
      code: frame.code,
      error: frame.message,
    });
    if (sub.pending !== null) {
      sub.pending.reject(failure);
      sub.pending = null;
      return;
    }
    // A subscription that already answered fails as a failed refetch does, keeping its data. It
    // stays subscribed: Dispatch answers it again once it can (a configuration saved, say).
    const query = cache.find({ exact: true, queryKey: sub.queryKey });
    query?.setState({
      ...query.state,
      error: failure,
      errorUpdateCount: query.state.errorUpdateCount + 1,
      errorUpdatedAt: Date.now(),
      fetchFailureReason: failure,
      status: "error",
    });
  };

  /** Fails `sub` as Dispatch's refusal of it would (`BUILD_RETIRED`), once the page's build is
   *  retired: a delivery view's first load rejects and an answered one reads as a failed refetch,
   *  keeping its data (`failDelivery`), and an agent view is let go and told it is unavailable. The
   *  event feed holds no load to fail; the shell offers Reload. */
  const failRetired = (sub: Subscription) => {
    if (sub.kind === "delivery") {
      failDelivery(sub, BUILD_RETIRED);
    } else if (sub.kind === "agent") {
      remove(sub, false);
      sub.handlers.onUnavailable(BUILD_RETIRED.code, BUILD_RETIRED.message);
    }
  };

  const onError = (frame: LiveError) => {
    const sub = frame.sub === undefined ? undefined : subs.get(frame.sub);
    if (sub === undefined) {
      console.error("live socket: Dispatch refused a frame this page sent", frame);
      return;
    }
    switch (sub.kind) {
      case "delivery":
        failDelivery(sub, frame);
        break;
      case "agent":
        // Dispatch holds no subscription it refused, so the page lets it go without telling it.
        remove(sub, false);
        sub.handlers.onUnavailable(frame.code, frame.message);
        break;
      case "events":
        // Dispatch holds no subscription it refused either, but the page never gives the feed up:
        // it is sent again after a backoff of its own, and its next start reports the gap.
        console.error("live socket: Dispatch refused the event feed", frame);
        sub.gap = true;
        resendLater(sub);
        break;
    }
    // While a release rolls out, the process this socket reached can be of an older build that
    // cannot serve a frame this page sends (a frame type or a view kind it does not know). Each
    // reconnect may reach another process, so the page closes the socket and reconnects through
    // the lost socket's backoff, and the reconnect subscribes again.
    if (frame.code === "INVALID_FRAME") refused();
  };

  /** Closes the socket a process refused a frame on and reconnects as a lost socket does, with
   *  its backoff. */
  const refused = () => {
    if (socket === null) return;
    letGo();
    retryLater();
  };

  const receive = (data: unknown, receivedAt: number, roundTrip: MeasuredSocketRoundTrip) => {
    lastFrameAt = Date.now();
    let parsed: unknown;
    try {
      parsed = JSON.parse(String(data));
    } catch (error) {
      console.error("live socket: a frame that is not JSON", data, error);
      return;
    }
    // Dispatch writes every frame from the contract's types (fixtures/live holds the server to
    // them), so an object naming its type is read as that type's frame; anything else is dropped.
    if (typeof parsed !== "object" || parsed === null || !("type" in parsed)) {
      console.error("live socket: a frame with no type", parsed);
      return;
    }
    const frame = parsed as LiveServerFrame;
    // A frame the process refused does not show that this process serves the page, so the backoff
    // keeps growing while each reconnect meets such a process.
    if (frame.type !== "error" || frame.code !== "INVALID_FRAME") attempt = 0;
    switch (frame.type) {
      case "heartbeat":
        roundTrip.record(frame.round_trip_ms);
        return;
      case "snapshot":
        return onSnapshot(frame);
      case "delta":
        return onDelta(frame);
      case "freshness":
        return update({ verdict: { freshness: frame.freshness, stale: frame.stale } });
      case "events_start": {
        const sub = held(frame.sub, "events");
        if (sub === undefined) return;
        sub.refusals = 0;
        sub.started = true;
        const afterGap = sub.gap;
        sub.gap = false;
        if (afterGap)
          for (const listener of feedBacks.get(queryClient) ?? []) listener(frame.replay_complete);
        return sub.handlers.onStart(frame.since, afterGap, frame.replay_complete);
      }
      case "event":
        return held(frame.sub, "events")?.handlers.onEvent(frame.id, frame.event);
      case "agent":
        return onAgent(frame, receivedAt, roundTrip);
      case "ended":
        return onEnded(frame);
      case "error":
        return onError(frame);
      default:
        console.error("live socket: a frame of an unknown type", frame satisfies never);
    }
  };

  /** Every event feed subscription may have missed events by its next send. */
  const markGap = () => {
    for (const sub of subs.values()) if (sub.kind === "events") sub.gap = true;
  };

  /** A socket refused before it opened, or closed because its caller no longer resolves, can mean
   *  the person was signed out: reading `whoami` again puts a signed-out person on the sign-in
   *  page (`AuthGate`), at any point of an outage. */
  const checkSignIn = () => {
    const now = Date.now();
    if (now - signInCheckedAt < SIGN_IN_CHECK_MS) return;
    signInCheckedAt = now;
    void askSignInAgain(queryClient);
  };

  const reconnecting = () => {
    if (current.state === "reconnecting") return;
    update({ since: Date.now(), state: "reconnecting" });
    cancelStuck = after(LIVE_SOCKET_STUCK_MS, () => update({ stuck: true }));
  };

  /** Lets go of the current socket, whose events the page ignores from now on, and stops checking
   *  it for silence. Returns it, for the caller that closes it. */
  const detach = (): WebSocket | null => {
    const detached = socket;
    socket = null;
    isOpen = false;
    roundTrip?.end();
    roundTrip = undefined;
    // A lost socket holds no started feed: the next socket's open handler tells its listeners and
    // `reachable` before it sends the feed again, and `eventsUp` reads the feed down until Dispatch
    // starts it there.
    for (const sub of subs.values()) if (sub.kind === "events") sub.started = false;
    stopSilenceCheck?.();
    stopSilenceCheck = undefined;
    return detached;
  };

  /** Lets the current socket go (4000): its subscriptions resume on the next, after a gap. */
  const letGo = () => {
    if (socket === null) return;
    detach()?.close(REPLACED);
    markGap();
    reconnecting();
  };

  const replaceIfSilent = () => {
    if (socket === null || Date.now() - lastFrameAt <= LIVE_SOCKET_SILENT_MS) return;
    letGo();
    open();
  };

  const onVisibility = () => {
    if (document.visibilityState === "visible") replaceIfSilent();
  };

  /** The network went: the socket is let go at once rather than left for the silence check, and
   *  the next one waits out the backoff, unless the network comes back first. */
  const onOffline = () => {
    unreachable();
    if (socket === null) return;
    letGo();
    retryLater();
  };

  /** The network came back: a backoff still waiting, or a handshake begun while it was gone, gives
   *  way to a socket opened now, and the backoff starts over. An open socket carrying frames
   *  stays. */
  const onOnline = () => {
    if (isOpen) return;
    attempt = 0;
    letGo();
    cancelReconnect?.();
    open();
  };

  const open = () => {
    cancelReconnect = undefined;
    const next = new WebSocket(liveSocketUrl());
    roundTrip?.end();
    const measured = createSocketRoundTrip();
    roundTrip = measured;
    socket = next;
    isOpen = false;
    // A handshake that never ends is as silent as an open socket that carries nothing.
    lastFrameAt = Date.now();
    stopSilenceCheck?.();
    const check = setInterval(replaceIfSilent, SILENCE_CHECK_MS);
    stopSilenceCheck = () => clearInterval(check);
    // Each listener ignores a socket the page has already let go, whose events still arrive.
    next.addEventListener("open", () => {
      if (socket !== next) return;
      isOpen = true;
      lastFrameAt = Date.now();
      cancelStuck?.();
      cancelStuck = undefined;
      update({ since: null, state: "open", stuck: false });
      // Dispatch is reachable again, if the socket had been lost: a write waiting out its backoff
      // starts it over and is asked again now (`reachability.ts`).
      reachable("socket");
      for (const sub of subs.values()) sendSubscribe(sub);
    });
    next.addEventListener("message", (event) => {
      if (socket === next) receive(event.data, event.timeStamp, measured);
    });
    // WebKit can report a failed opening handshake only as an error, with no close event. Treat it
    // as the same dropped connection the close path handles, so the first page load retries rather
    // than remaining pending forever.
    next.addEventListener("error", () => {
      if (socket === next) lost(0);
    });
    next.addEventListener("close", (event) => {
      if (socket === next) lost(event.code);
    });
  };

  const lost = (code: number) => {
    const wasOpen = isOpen;
    detach();
    if (code === LIVE_SOCKET_BUILD_RETIRED_CLOSE) {
      // The page's build is retired: no reconnect, no listener to bring one back, every
      // subscription fails so its view draws its failed line, and the shell offers Reload, or
      // reloads a page nobody is looking at.
      retired = true;
      shutDown();
      for (const sub of [...subs.values()]) failRetired(sub);
      requireBuildReload();
      return;
    }
    if (wasOpen && code === LIVE_SOCKET_MAX_AGE_CLOSE) {
      // Dispatch rotated a socket that reached its age, or whose upgrade's assertion expired: every
      // subscription resumes on the next, nothing was missed, and nothing shows.
      open();
      return;
    }
    // The socket was lost, not rotated: Dispatch cannot be reached until the next one opens.
    unreachable();
    markGap();
    if (!wasOpen || code === CALLER_GONE) checkSignIn();
    reconnecting();
    // Dispatch's restart close starts the backoff over: another process is already serving, or
    // this one is coming back, so the page reconnects within the first attempt's spread. Every
    // page the restart closed gets that close at the same moment; spread, they reach the next
    // process over two seconds rather than in one burst.
    if (wasOpen && code === SERVICE_RESTART) attempt = 0;
    retryLater();
  };

  const retryLater = () => {
    cancelReconnect = after(reconnectDelayMs(attempt), open);
    attempt += 1;
  };

  const shutDown = () => {
    cancelReconnect?.();
    cancelReconnect = undefined;
    cancelStuck?.();
    cancelStuck = undefined;
    document.removeEventListener("visibilitychange", onVisibility);
    window.removeEventListener("offline", onOffline);
    window.removeEventListener("online", onOnline);
    detach()?.close(1000);
    update({ since: null, state: "closed", stuck: false });
  };

  /**
   * Reports how many agent subscriptions this socket holds, on the `window` handle the live-view
   * registry writes its own snapshot to (`features/agent-view/live-views.ts`, D15). It is two
   * owners on one object: the registry writes `views` and this writes `agentSubscriptions`, and
   * neither touches the other's key. A browser check reads it to see what an open view costs and
   * that a sleeping one holds nothing - no subscription here is also no re-arming of the relay's
   * watch for that session, which then lapses. A number, written whenever an agent subscription
   * is added or dropped; it says nothing of what any session published.
   */
  const reportAgentSubscriptions = () => {
    let open = 0;
    for (const sub of subs.values()) if (sub.kind === "agent") open += 1;
    window.__dispatchLiveViews ??= {};
    window.__dispatchLiveViews.agentSubscriptions = open;
  };
  reportAgentSubscriptions();

  const add = (sub: Subscription) => {
    subs.set(sub.id, sub);
    if (sub.kind === "agent") reportAgentSubscriptions();
    if (retired) {
      // No socket opens for a retired page, so a subscription it makes after fails at once.
      failRetired(sub);
      return;
    }
    if (socket !== null) {
      sendSubscribe(sub);
    } else if (cancelReconnect === undefined) {
      document.addEventListener("visibilitychange", onVisibility);
      window.addEventListener("offline", onOffline);
      window.addEventListener("online", onOnline);
      update({ since: null, state: "connecting", stuck: false });
      open();
    }
  };

  /** Drops `sub`, telling Dispatch when `unsubscribe`; a second call does nothing. */
  const remove = (sub: Subscription, unsubscribe: boolean) => {
    if (subs.get(sub.id) !== sub) return;
    subs.delete(sub.id);
    if (sub.kind === "agent") reportAgentSubscriptions();
    if (sub.kind === "events") sub.cancelRetry?.();
    if (sub.kind === "delivery" && byHash.get(sub.hash) === sub) byHash.delete(sub.hash);
    // Told even for a feed waiting out a backoff: Dispatch holds a subscription whose events
    // ended against the socket's cap of them until it is unsubscribed, and a page that never
    // said so would spend a slot of every such feed for the socket's life. An unsubscribe for a
    // sub Dispatch does not hold - one it refused - is no error there.
    if (unsubscribe) send({ type: "unsubscribe", sub: sub.id });
    if (subs.size > 0 || idleClose) return;
    // A query switching keys drops its old subscription just before it adds its new one, so the
    // socket closes only if nothing subscribes again within this task.
    idleClose = true;
    queueMicrotask(() => {
      idleClose = false;
      if (subs.size === 0) shutDown();
    });
  };

  const newId = () => {
    nextId += 1;
    return `s${nextId}`;
  };

  const stopCache = cache.subscribe((event) => {
    if (event.type !== "observerRemoved" && event.type !== "removed") return;
    // gcTime 0 can collect the query a render built before its observer subscribes; subscribing
    // then builds a second query under the same hash, and the first still reports its own removal
    // afterwards (QueryCache.remove notifies for a query it no longer holds). The subscription
    // belongs to the query the cache holds now. That relies on every query under a live key being
    // built from queries.ts's live options, so the query the cache holds subscribes through
    // live.subscribe itself, which replaces the hash's subscription. A query built under one of
    // these keys any other way (a prefetch with its own queryFn, say) would break it: the live
    // query's final removal would be skipped and its subscription never dropped.
    const cached = cache.get(event.query.queryHash);
    if (cached !== undefined && cached !== event.query) return;
    if (event.type === "observerRemoved" && event.query.getObserversCount() > 0) return;
    const sub = byHash.get(event.query.queryHash);
    if (sub === undefined) return;
    remove(sub, true);
    // A first load nothing observes any more can never settle now: revert it, so the query goes
    // idle and is collected rather than held fetching.
    if (event.type === "observerRemoved" && event.query.state.fetchStatus !== "idle") {
      void event.query.cancel({ revert: true });
    }
  });

  return {
    subscribe(queryKey, view) {
      const hash = hashKey(queryKey);
      const previous = byHash.get(hash);
      if (previous !== undefined) remove(previous, true);
      const pending = Promise.withResolvers<DeliveryLiveBody>();
      const sub: DeliverySubscription = {
        kind: "delivery",
        hash,
        id: newId(),
        pending,
        queryKey,
        revs: null,
        seq: null,
        view,
      };
      byHash.set(hash, sub);
      add(sub);
      return pending.promise;
    },
    subscribeEvents(handlers) {
      const sub: EventsSubscription = {
        kind: "events",
        id: newId(),
        handlers,
        gap: false,
        started: false,
        refusals: 0,
        cancelRetry: undefined,
      };
      add(sub);
      return () => remove(sub, true);
    },
    subscribeAgent(sessionId, handlers) {
      const sub: AgentSubscription = { kind: "agent", id: newId(), sessionId, handlers };
      add(sub);
      return () => remove(sub, true);
    },
    state: () => current,
    eventsUp() {
      if (!isOpen) return false;
      for (const sub of subs.values()) {
        // A refusal leaves `started` as it stood and schedules the next send (`resendLater`).
        if (sub.kind === "events" && sub.started && sub.cancelRetry === undefined) return true;
      }
      return false;
    },
    onState(listener) {
      listeners.add(listener);
      return () => {
        listeners.delete(listener);
      };
    },
    close() {
      stopCache();
      for (const sub of subs.values()) if (sub.kind === "events") sub.cancelRetry?.();
      subs.clear();
      reportAgentSubscriptions();
      byHash.clear();
      shutDown();
    },
  };
}

const sockets = new WeakMap<QueryClient, LiveSocket>();

/** The one live socket of `queryClient`, created on first use. */
export function liveSocketFor(queryClient: QueryClient): LiveSocket {
  let live = sockets.get(queryClient);
  if (live === undefined) {
    live = createLiveSocket(queryClient);
    sockets.set(queryClient, live);
  }
  return live;
}

/** Whether `queryClient`'s live feed is up: its socket open and the event feed's subscription on
 *  it started by Dispatch (`events_start`) since the page last sent it, with no send of it waiting
 *  (`LiveSocket.eventsUp`). False if the client has no socket. Asking opens no socket. */
export function liveFeedUp(queryClient: QueryClient): boolean {
  return sockets.get(queryClient)?.eventsUp() === true;
}

/** Each client's listeners for its live feed coming back (`onLiveFeedBack`). */
const feedBacks = new WeakMap<QueryClient, Set<(replayComplete: boolean) => void>>();

/** Calls `listener` each time an events subscription of `queryClient`'s socket starts again after
 *  a gap - Dispatch's `events_start` after the socket was lost, or after Dispatch ended or refused
 *  the subscription - with whether Dispatch replayed the whole gap (`replay_complete`); not at a
 *  start that follows no gap, the subscription's first or the one after a 4001
 *  (`EventsHandlers.onStart`). Answers the listener's removal. It opens no socket, as `liveFeedUp`
 *  opens none: a reader that listens while the client has no socket hears the feed come back once
 *  a socket made for it carries one. */
export function onLiveFeedBack(
  queryClient: QueryClient,
  listener: (replayComplete: boolean) => void
): () => void {
  let listeners = feedBacks.get(queryClient);
  if (listeners === undefined) {
    listeners = new Set();
    feedBacks.set(queryClient, listeners);
  }
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
  };
}

/** The live socket's whole state, for the freshness row, which shows the last change time. */
export function useLiveSocketState(): LiveSocketState {
  const live = liveSocketFor(useQueryClient());
  return useSyncExternalStore(live.onState, live.state);
}

/** What the shell's connection pill shows. */
export type LiveSocketPill = "none" | "reconnecting" | "stuck";

/** The connection pill's one value of the socket's state. The shell reads it rather than the
 *  whole state, so a change time that moves with every delivery delta re-renders nothing there. */
export function useLiveSocketPill(): LiveSocketPill {
  const live = liveSocketFor(useQueryClient());
  return useSyncExternalStore(live.onState, () => {
    const { stuck, state } = live.state();
    if (stuck) return "stuck";
    return state === "reconnecting" ? "reconnecting" : "none";
  });
}
