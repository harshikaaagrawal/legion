import { expect, test } from "bun:test";
import after from "../fixtures/live/after.json";
import agent from "../fixtures/live/agent.json";
import delta from "../fixtures/live/delta.json";
import ended from "../fixtures/live/ended.json";
import error from "../fixtures/live/error.json";
import event from "../fixtures/live/event.json";
import eventsStart from "../fixtures/live/events_start.json";
import freshness from "../fixtures/live/freshness.json";
import heartbeat from "../fixtures/live/heartbeat.json";
import legionDelta from "../fixtures/live/legion_delta.json";
import legionSnapshot from "../fixtures/live/legion_snapshot.json";
import snapshot from "../fixtures/live/snapshot.json";
import subscribeAgent from "../fixtures/live/subscribe_agent.json";
import subscribeEvents from "../fixtures/live/subscribe_events.json";
import subscribeTimeline from "../fixtures/live/subscribe_timeline.json";
import unsubscribe from "../fixtures/live/unsubscribe.json";
import { AGENT_STREAM_PROTOCOL, type AgentStreamResponder } from "./agent-stream";
import {
  type AgentLiveView,
  DASHBOARD_ENTRY_CHUNK_PATTERN,
  type DeliveryLiveCounts,
  type DeliveryLiveDelta,
  type DeliveryLiveFreshness,
  type DeliveryLiveItemChanges,
  type DeliveryLiveList,
  type DeliveryLiveMap,
  type DeliveryLiveResume,
  type DeliveryLiveRevChanges,
  type DeliveryLiveRevs,
  type DeliveryLiveSnapshot,
  type DeliveryLiveView,
  type DeliveryTimelineWithMeasures,
  DISPATCH_WEB_BUILD_HEADER,
  type DispatchEvent,
  type EventsLiveResume,
  type EventsLiveView,
  type LegionBoardFacts,
  type LegionBoardResponse,
  LIVE_SOCKET_BUILD_RETIRED_CLOSE,
  LIVE_SOCKET_MAX_AGE_CLOSE,
  LIVE_SOCKET_MAX_AGE_MS,
  LIVE_SOCKET_MAX_SUBSCRIPTIONS,
  LIVE_SOCKET_MIN_AGE_MS,
  LIVE_SOCKET_WEB_BUILD_PARAM,
  type LiveAgentFrame,
  type LiveClientFrame,
  type LiveEnded,
  type LiveError,
  type LiveEventFrame,
  type LiveEventsStart,
  type LiveHeartbeat,
  type LiveServerFrame,
  type LiveSubscribe,
  type LiveUnsubscribe,
  type LiveView,
} from "./dispatch-api";

// The frames Dispatch sends, in fixtures/live, are written by the Dispatch server's own diff and
// event feed (TestTheLiveFixturesAreWhatTheDiffWrites, packages/envoy/internal/dispatch/api), so
// each is what the live socket sends; the page's own frames there are read by the socket's own
// decoding (TestTheClientLiveFixturesAreFramesTheSocketReads). These tests hold them to the Live*
// and DeliveryLive* contract key for key: each list below must name every key of its type, or the
// type check fails, so a key the contract gains or loses fails here until the server matches it.

function allOf<U extends string>() {
  return <const L extends readonly U[]>(
    list: L & ([Exclude<U, L[number]>] extends [never] ? unknown : never)
  ): L => list;
}

const SNAPSHOT_KEYS = allOf<keyof DeliveryLiveSnapshot>()([
  "type",
  "sub",
  "seq",
  "changed_at",
  "body",
  "revs",
]);
const DELTA_KEYS = allOf<keyof DeliveryLiveDelta>()([
  "type",
  "sub",
  "seq",
  "changed_at",
  "set",
  "items",
  "maps",
  "counts",
  "revs",
]);
const SERVER_FRAME_KEYS = {
  snapshot: SNAPSHOT_KEYS,
  delta: DELTA_KEYS,
  freshness: allOf<keyof DeliveryLiveFreshness>()(["type", "freshness", "stale"]),
  events_start: allOf<keyof LiveEventsStart>()(["type", "sub", "since", "replay_complete"]),
  event: allOf<keyof LiveEventFrame>()(["type", "sub", "id", "event"]),
  agent: allOf<keyof LiveAgentFrame>()(["type", "sub", "event", "data"]),
  ended: allOf<keyof LiveEnded>()(["type", "sub", "reason"]),
  error: allOf<keyof LiveError>()(["type", "sub", "code", "message"]),
  heartbeat: allOf<keyof LiveHeartbeat>()(["type", "round_trip_ms"]),
} satisfies Record<LiveServerFrame["type"], readonly string[]>;
const CLIENT_FRAME_KEYS = {
  subscribe: allOf<keyof LiveSubscribe>()(["type", "sub", "view", "resume"]),
  unsubscribe: allOf<keyof LiveUnsubscribe>()(["type", "sub"]),
} satisfies Record<LiveClientFrame["type"], readonly string[]>;
const VIEW_KINDS = allOf<LiveView["kind"]>()([
  "timeline",
  "measures",
  "pipeline",
  "legion",
  "legion_issue",
  "events",
  "agent",
]);
const DELIVERY_RESUME_KEYS = allOf<keyof DeliveryLiveResume>()(["seq", "revs"]);
const EVENTS_RESUME_KEYS = allOf<keyof EventsLiveResume>()(["since"]);
const AGENT_EVENTS = allOf<LiveAgentFrame["event"]>()(["responder", "replay", "frame"]);
const RESPONDER_KEYS = allOf<keyof AgentStreamResponder>()(["v", "responding"]);
const ENDED_REASONS = allOf<LiveEnded["reason"]>()(["behind", "dropped"]);
const EVENT_KEYS = allOf<keyof DispatchEvent>()([
  "id",
  "issue_key",
  "artifact_id",
  "project",
  "seq",
  "type",
  "actor",
  "notify",
  "created_at",
  "payload",
  "trees",
]);
/** The frames that are not one subscription's: freshness goes to every subscriber of the socket,
 *  heartbeat to the socket itself. */
const SOCKET_WIDE: Partial<Record<LiveServerFrame["type"], true>> = {
  freshness: true,
  heartbeat: true,
};
const TIMELINE_KEYS = allOf<keyof DeliveryTimelineWithMeasures>()([
  "window",
  "prs",
  "waiting",
  "runs",
  "facet_counts",
  "color_counts",
  "components",
  "issue_titles",
  "freshness",
  "measures",
  "session_groups",
  "session_titles",
  "session_pr_counts",
]);
const REVS_KEYS = allOf<keyof DeliveryLiveRevs>()(["items", "maps", "counts", "fields"]);
const REV_CHANGE_KEYS = allOf<keyof DeliveryLiveRevChanges>()([
  "items",
  "maps",
  "counts",
  "fields",
]);
const ITEM_CHANGE_KEYS = allOf<keyof DeliveryLiveItemChanges<DeliveryLiveList>>()([
  "upsert",
  "remove",
]);
const LISTS = allOf<DeliveryLiveList>()(["prs", "runs", "session_groups"]);
/** The maps a timeline body holds, and the one a Legion board's does. */
const TIMELINE_MAPS = allOf<Extract<DeliveryLiveMap, keyof DeliveryTimelineWithMeasures>>()([
  "issue_titles",
  "session_titles",
  "session_pr_counts",
  "components",
]);
const LEGION_MAPS = allOf<Extract<DeliveryLiveMap, keyof LegionBoardResponse>>()(["issues"]);
const MAPS = allOf<DeliveryLiveMap>()([
  "issue_titles",
  "session_titles",
  "session_pr_counts",
  "components",
  "issues",
]);
const COUNTS = allOf<DeliveryLiveCounts>()(["facet_counts", "color_counts"]);
const LEGION_BOARD_KEYS = allOf<keyof LegionBoardResponse>()([
  "project",
  "header",
  "columns",
  "issues",
  "settings",
  "computed_at",
]);
/** A Legion board's fields sent whole: every field but its map and its computed_at. */
const LEGION_WHOLE = allOf<Exclude<keyof LegionBoardResponse, DeliveryLiveMap | "computed_at">>()([
  "project",
  "header",
  "columns",
  "settings",
]);
const LEGION_FACTS_KEYS = allOf<keyof LegionBoardFacts>()([
  "opened_at",
  "closed_at",
  "hours_by_phase",
  "work_hours",
  "review_rounds",
  "root_key",
  "tree_depth",
  "slot_hours",
  "waiting_reason",
  "work_first_at",
  "work_last_at",
  "updated_at",
  "as_of",
  "growth",
]);

const REVISION = /^[0-9a-f]{16}$/;

const sorted = (keys: readonly string[]) => [...keys].sort();
const keysOf = (value: object) => sorted(Object.keys(value));

function leaves(section: unknown, depth: number): unknown[] {
  if (depth === 0) return [section];
  return Object.values(section as Record<string, unknown>).flatMap((value) =>
    leaves(value, depth - 1)
  );
}

test("a snapshot frame is the timeline's GET body with a revision for every key it holds", () => {
  for (const frame of [snapshot, after]) {
    expect(keysOf(frame)).toEqual(sorted(SNAPSHOT_KEYS));
    expect(frame.type).toBe("snapshot");
    expect(frame.seq).toMatch(/^\d+$/);
    expect(keysOf(frame.body)).toEqual(sorted(TIMELINE_KEYS));
    expect(keysOf(frame.revs)).toEqual(sorted(REVS_KEYS));
    expect(keysOf(frame.revs.items)).toEqual(sorted(LISTS));
    expect(keysOf(frame.revs.maps)).toEqual(sorted(TIMELINE_MAPS));
    expect(keysOf(frame.revs.counts)).toEqual(sorted(COUNTS));
    for (const list of LISTS) {
      const ids = frame.body[list].map((item: { id: string | number }) => String(item.id));
      expect(sorted(ids)).toEqual(keysOf(frame.revs.items[list]));
    }
    for (const map of TIMELINE_MAPS) {
      expect(keysOf(frame.revs.maps[map])).toEqual(keysOf(frame.body[map]));
    }
    for (const counts of COUNTS) {
      expect(keysOf(frame.revs.counts[counts])).toEqual(keysOf(frame.body[counts]));
    }
    expect(keysOf(frame.revs.fields)).toEqual(["measures", "waiting", "window"]);
    for (const revision of [
      ...leaves(frame.revs.items, 2),
      ...leaves(frame.revs.maps, 2),
      ...leaves(frame.revs.counts, 3),
      ...leaves(frame.revs.fields, 1),
    ]) {
      expect(revision).toMatch(REVISION);
    }
  }
});

test("a delta frame carries lists by id, maps by key, counts two levels deep, and null for a key that left", () => {
  expect(keysOf(delta)).toEqual(sorted(DELTA_KEYS));
  expect(delta.type).toBe("delta");
  expect(delta.seq).toMatch(/^\d+$/);
  for (const [list, changes] of Object.entries(delta.items)) {
    expect(LISTS).toContain(list as DeliveryLiveList);
    expect(keysOf(changes)).toEqual(sorted(ITEM_CHANGE_KEYS));
  }
  for (const map of Object.keys(delta.maps)) {
    expect(TIMELINE_MAPS).toContain(map as (typeof TIMELINE_MAPS)[number]);
  }
  for (const counts of Object.keys(delta.counts)) {
    expect(COUNTS).toContain(counts as DeliveryLiveCounts);
  }
  for (const count of leaves(delta.counts, 3)) {
    expect(count === null || Number.isInteger(count)).toBe(true);
  }
  expect(delta.maps.issue_titles).toEqual({ "ACME-2": null });
  // octocat's count holds at 2 (#1 left, #4 merged), so only hubot's, which fell to none, is sent.
  expect(delta.counts.facet_counts.author).toEqual({ hubot: null });
  expect(delta.items.prs.remove).toEqual(["acme/widgets#1", "acme/widgets#2"]);
  expect(Object.keys(delta.set).sort()).toEqual(["measures", "waiting", "window"]);

  for (const section of Object.keys(delta.revs)) {
    expect(REV_CHANGE_KEYS).toContain(section as keyof DeliveryLiveRevChanges);
  }
  for (const revision of [
    ...leaves(delta.revs.items, 2),
    ...leaves(delta.revs.maps, 2),
    ...leaves(delta.revs.counts, 3),
  ]) {
    expect(revision === null || REVISION.test(String(revision))).toBe(true);
  }
  for (const revision of leaves(delta.revs.fields, 1)) expect(revision).toMatch(REVISION);
});

test("a legion view's snapshot is the board's GET body with a revision for every issues entry and every field sent whole", () => {
  const frame = legionSnapshot;
  expect(keysOf(frame)).toEqual(sorted(SNAPSHOT_KEYS));
  expect(frame.type).toBe("snapshot");
  expect(frame.seq).toMatch(/^\d+$/);
  expect(keysOf(frame.body)).toEqual(sorted(LEGION_BOARD_KEYS));
  expect(keysOf(frame.revs)).toEqual(sorted(REVS_KEYS));
  // The board has no list and no count map: its one map is its issues, by issue key.
  expect(frame.revs.items).toEqual({});
  expect(frame.revs.counts).toEqual({});
  for (const map of Object.keys(frame.revs.maps)) expect(MAPS).toContain(map as DeliveryLiveMap);
  expect(keysOf(frame.revs.maps)).toEqual(sorted(LEGION_MAPS));
  expect(keysOf(frame.revs.maps.issues)).toEqual(keysOf(frame.body.issues));
  expect(keysOf(frame.revs.fields)).toEqual(sorted(LEGION_WHOLE));
  const issues = frame.body.issues as NonNullable<LegionBoardResponse["issues"]>;
  for (const entry of Object.values(issues)) {
    expect(keysOf(entry)).toEqual(sorted(LEGION_FACTS_KEYS));
    // An entry whose values grow carries the moment they are of and how fast each grows; one
    // whose values stand carries null for both.
    expect(entry.as_of === null).toBe(entry.growth === null);
  }
  // This fixture holds an entry of each kind: growing, standing open, and closed.
  expect(Object.values(issues).some((entry) => entry.growth !== null)).toBe(true);
  expect(
    Object.values(issues).some((entry) => entry.growth === null && entry.closed_at === null)
  ).toBe(true);
  expect(Object.values(issues).some((entry) => entry.closed_at !== null)).toBe(true);
  for (const revision of [...leaves(frame.revs.maps, 2), ...leaves(frame.revs.fields, 1)]) {
    expect(revision).toMatch(REVISION);
  }
});

test("a legion view's delta sends an issues entry whole when its stored row moved, null for one that left, and the fields that moved", () => {
  expect(keysOf(legionDelta)).toEqual(sorted(DELTA_KEYS));
  expect(legionDelta.type).toBe("delta");
  expect(legionDelta.seq).toMatch(/^\d+$/);
  expect(legionDelta.items).toEqual({});
  expect(legionDelta.counts).toEqual({});
  for (const map of Object.keys(legionDelta.maps)) {
    expect(MAPS).toContain(map as DeliveryLiveMap);
    expect(LEGION_MAPS).toContain(map as (typeof LEGION_MAPS)[number]);
  }
  for (const field of Object.keys(legionDelta.set)) {
    expect(LEGION_WHOLE).toContain(field as (typeof LEGION_WHOLE)[number]);
  }
  const sent = legionDelta.maps.issues as NonNullable<DeliveryLiveDelta["maps"]["issues"]>;
  for (const entry of Object.values(sent)) {
    if (entry !== null) expect(keysOf(entry)).toEqual(sorted(LEGION_FACTS_KEYS));
  }
  // This fixture's change moves one of each: ACME-3 took a slot, so its card moved and its stored
  // row was written again; ACME-4's row went, the oldest the board served, so the header moved;
  // and ACME-2's open values only grew with the clock, so its entry is not sent.
  expect(Object.keys(sent).sort()).toEqual(["ACME-3", "ACME-4"]);
  expect(sent["ACME-4"]).toBeNull();
  expect(sent["ACME-3"]?.growth).not.toBeNull();
  expect(Object.keys(legionDelta.set).sort()).toEqual(["columns", "header"]);
  // The header the delta sends carries the cursor's age of the recompute that sent it, though
  // the age alone sends nothing.
  expect(Object.keys(legionDelta.set.header)).toContain("facts_cursor_age_seconds");

  expect(keysOf(legionDelta.revs.maps.issues)).toEqual(keysOf(sent));
  expect(keysOf(legionDelta.revs.fields)).toEqual(keysOf(legionDelta.set));
  for (const revision of leaves(legionDelta.revs.maps, 2)) {
    expect(revision === null || REVISION.test(String(revision))).toBe(true);
  }
  for (const revision of leaves(legionDelta.revs.fields, 1)) expect(revision).toMatch(REVISION);
});

test("an error frame names its code and its message", () => {
  expect(keysOf(error)).toEqual(sorted(SERVER_FRAME_KEYS.error));
  expect(error).toEqual({
    type: "error",
    sub: "timeline-1",
    code: "DELIVERY_NOT_CONFIGURED",
    message:
      "delivery is not configured; set delivery_settings through PUT /api/v2/settings/delivery",
  });
});

test("a heartbeat without a round-trip sample remains readable", () => {
  expect(heartbeat).toEqual({ type: "heartbeat" });
});

test("a freshness frame carries the freshness object a delivery body carries, and the stale sources", () => {
  expect(keysOf(freshness)).toEqual(sorted(SERVER_FRAME_KEYS.freshness));
  expect(freshness.type).toBe("freshness");
  expect(keysOf(freshness.freshness)).toEqual(keysOf(snapshot.body.freshness));
  for (const source of freshness.stale) expect(typeof source).toBe("string");
});

test("an events_start frame names the decimal id its subscription starts after and whether its replay covers the gap", () => {
  expect(keysOf(eventsStart)).toEqual(sorted(SERVER_FRAME_KEYS.events_start));
  expect(eventsStart.type).toBe("events_start");
  expect(eventsStart.since).toMatch(/^\d+$/);
  expect(typeof eventsStart.replay_complete).toBe("boolean");
});

test("an event frame carries the event's decimal id and the event itself", () => {
  expect(keysOf(event)).toEqual(sorted(SERVER_FRAME_KEYS.event));
  expect(event.type).toBe("event");
  expect(event.id).toBe(String(event.event.id));
  expect(keysOf(event.event)).toEqual(sorted(EVENT_KEYS));
});

test("an ended frame names its subscription and why Dispatch ended it", () => {
  expect(keysOf(ended)).toEqual(sorted(SERVER_FRAME_KEYS.ended));
  expect(ended.type).toBe("ended");
  expect(ENDED_REASONS).toContain(ended.reason as LiveEnded["reason"]);
});

test("an agent frame names its event, and its responder verdict is the one Dispatch writes", () => {
  expect(keysOf(agent)).toEqual(sorted(SERVER_FRAME_KEYS.agent));
  expect(agent.type).toBe("agent");
  expect(AGENT_EVENTS).toContain(agent.event as LiveAgentFrame["event"]);
  // Replay and live output data come from the session. Dispatch writes the responder verdict.
  expect(agent.event).toBe("responder");
  expect(keysOf(agent.data)).toEqual(sorted(RESPONDER_KEYS));
  expect(agent.data).toEqual({ v: AGENT_STREAM_PROTOCOL, responding: true });
});

test("every frame names its type, and every frame of one subscription names the subscription", () => {
  for (const [type, keys] of Object.entries({ ...SERVER_FRAME_KEYS, ...CLIENT_FRAME_KEYS })) {
    expect(keys).toContain("type");
    if (SOCKET_WIDE[type as LiveServerFrame["type"]] !== true) expect(keys).toContain("sub");
  }
  for (const list of [
    ...Object.values(SERVER_FRAME_KEYS),
    ...Object.values(CLIENT_FRAME_KEYS),
    VIEW_KINDS,
    AGENT_EVENTS,
    ENDED_REASONS,
  ]) {
    expect(new Set(list).size).toBe(list.length);
  }
});

test("a resume's keys tell a delivery view's resume from an events view's", () => {
  // Dispatch refuses a resume whose shape is not its view's kind, so the two share no key.
  for (const key of DELIVERY_RESUME_KEYS) expect(EVENTS_RESUME_KEYS).not.toContain(key);
});

test("the page's frames carry every key of their types, and the socket reads each", () => {
  const timelineViewKeys = allOf<keyof Extract<DeliveryLiveView, { kind: "timeline" }>>()([
    "kind",
    "window",
    "query",
  ]);
  const eventsViewKeys = allOf<keyof EventsLiveView>()(["kind"]);
  const agentViewKeys = allOf<keyof AgentLiveView>()(["kind", "session_id"]);
  const subscribeKeys = sorted(CLIENT_FRAME_KEYS.subscribe);

  expect(keysOf(subscribeTimeline)).toEqual(subscribeKeys);
  expect(keysOf(subscribeTimeline.view)).toEqual(sorted(timelineViewKeys));
  expect(keysOf(subscribeTimeline.resume)).toEqual(sorted(DELIVERY_RESUME_KEYS));
  expect(keysOf(subscribeTimeline.resume.revs)).toEqual(sorted(REVS_KEYS));
  expect(keysOf(subscribeEvents)).toEqual(subscribeKeys);
  expect(keysOf(subscribeEvents.view)).toEqual(sorted(eventsViewKeys));
  expect(keysOf(subscribeEvents.resume)).toEqual(sorted(EVENTS_RESUME_KEYS));
  // An agent view takes no resume.
  expect(keysOf(subscribeAgent)).toEqual(subscribeKeys.filter((key) => key !== "resume"));
  expect(keysOf(subscribeAgent.view)).toEqual(sorted(agentViewKeys));
  expect(keysOf(unsubscribe)).toEqual(sorted(CLIENT_FRAME_KEYS.unsubscribe));
});

// The values themselves, not a range: the server, the page and the e2e probe read these, and a
// change to any of them is a change to the wire both sides must ship together.
test("a socket ends at an age between thirty minutes and an hour, closing 4001, and holds 64 subscriptions", () => {
  expect(LIVE_SOCKET_MIN_AGE_MS).toBe(30 * 60 * 1000);
  expect(LIVE_SOCKET_MAX_AGE_MS).toBe(60 * 60 * 1000);
  // An application code, apart from 4000, the page's own close of a silent socket.
  expect(LIVE_SOCKET_MAX_AGE_CLOSE).toBe(4001);
  expect(LIVE_SOCKET_MAX_SUBSCRIPTIONS).toBe(64);
});

// A page names its build on every request and on its live socket, and Dispatch ends the socket of
// a retired build with its own code, apart from 4000 and 4001, which the page answers with Reload
// rather than a reconnect. The server, the page and the e2e rows read these.
test("a page names its build in Dispatch-Web-Build and web_build, and a retired build's socket closes 4002", () => {
  expect(DISPATCH_WEB_BUILD_HEADER).toBe("Dispatch-Web-Build");
  expect(LIVE_SOCKET_WEB_BUILD_PARAM).toBe("web_build");
  expect(LIVE_SOCKET_BUILD_RETIRED_CLOSE).toBe(4002);
});

// A page names its build by its entry chunk, the path the build registry records: one pattern,
// which the server's retirement and the page's build check both read.
test("an entry chunk is one /assets/index-*.js path and nothing else", () => {
  const matches = [
    "/assets/index-DlehwQaL.js",
    "/assets/index-a.js",
    "/assets/index-.js",
    "/assets/vendor-DlehwQaL.js",
    "/assets/index-a/b.js",
    "/assets/index-a.js?v=1",
    "1764470000000",
  ].map((path) => [path, DASHBOARD_ENTRY_CHUNK_PATTERN.test(path)]);
  expect(matches).toEqual([
    ["/assets/index-DlehwQaL.js", true],
    ["/assets/index-a.js", true],
    ["/assets/index-.js", false],
    ["/assets/vendor-DlehwQaL.js", false],
    ["/assets/index-a/b.js", false],
    ["/assets/index-a.js?v=1", false],
    ["1764470000000", false],
  ]);
});
