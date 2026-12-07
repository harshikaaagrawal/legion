import { expect, jest, spyOn, test } from "bun:test";
import type { RumEvent } from "@datadog/browser-rum-slim";
import type { AgentStreamFrame } from "@legion/contracts";
import { NO_ROUTE_MESSAGE_PREFIX } from "@legion/contracts/dispatch-api-constants";
import {
  DISPATCH_TIMING_HEADER,
  DISPATCH_TIMING_ID_HEADER,
} from "@legion/contracts/dispatch-api-limits";

import { elementPaint, mockFirstScreen } from "../__tests__/first-screen-timing";
import { nextFrame } from "../__tests__/frames";
import { createApiClient } from "../api/client";
import { buildIssuePath } from "../features/refs/page-routes";
import type * as BrowserTimings from "./browser-timings";
import {
  beginNamedPress,
  identifyBrowserUser,
  recordSendPress,
  registerNamedWrite,
  startBrowserVisit,
  timeNamedWrite,
  trackLiveDisplay,
} from "./browser-timings";
import * as rum from "./rum";
import { readRumConfig, scrubRumEvent } from "./rum";
import { displayTiming } from "./timing-contract";

const stamp = {
  publishedAt: 1_800_000_000_000,
  receivedAt: 41,
  relayedAt: 1_800_000_000_003,
  roundTripMs: 1.5,
};

test("display timing uses the server delta, half the RTT and the browser's own clock", () => {
  expect(displayTiming(stamp, 63)).toEqual({
    arrival_to_draw_ms: 22,
    duration_ms: 25.75,
    published_at_ms: stamp.publishedAt,
    relayed_at_ms: stamp.relayedAt,
    round_trip_ms: 1.5,
  });
});

test("missing stamps and invalid skew never become a numeric display sample", () => {
  expect(displayTiming({ ...stamp, publishedAt: undefined, relayedAt: undefined }, 63)).toEqual({
    reason: "missing_publish",
  });
  expect(displayTiming({ ...stamp, relayedAt: undefined }, 63)).toEqual({
    reason: "missing_relay",
  });
  expect(displayTiming({ ...stamp, roundTripMs: undefined }, 63)).toEqual({
    reason: "missing_rtt",
  });
  expect(displayTiming({ ...stamp, relayedAt: stamp.publishedAt - 1 }, 63)).toEqual({
    reason: "invalid_timing",
  });
  expect(displayTiming({ ...stamp, roundTripMs: Infinity }, 63)).toEqual({
    reason: "invalid_timing",
  });
  expect(displayTiming(stamp, stamp.receivedAt)).toEqual({ reason: "invalid_timing" });
});

test("the dashboard refuses missing and non-local RUM forwards", () => {
  const script = document.createElement("script");
  script.type = "application/json";
  const config = { applicationId: "app", clientToken: "test", env: "test", site: "datadoghq.com" };
  for (const proxy of [
    undefined,
    "//intake.example/rum",
    "https://intake.example/rum",
    "/\\intake.example/rum",
  ]) {
    script.textContent = JSON.stringify({ ...config, proxy });
    expect(readRumConfig(script)).toBeUndefined();
  }
  script.textContent = JSON.stringify({ ...config, proxy: "/rum" });
  expect(readRumConfig(script)).toEqual({ ...config, proxy: "/rum" });
});

function resourceContext(startTime: number): Parameters<typeof scrubRumEvent>[2] {
  return { performanceEntry: { startTime } } as Parameters<typeof scrubRumEvent>[2];
}

test("buffered resources use the SDK's navigation-relative start, not the event date", () => {
  const event = {
    date: 1_800_000_000_000,
    resource: { url: "https://example.test/asset" },
    type: "resource",
  } as unknown as RumEvent;
  expect(scrubRumEvent(event, undefined, resourceContext(41))).toBeFalse();
  expect(scrubRumEvent(event, 0, resourceContext(0))).toBeTrue();
  expect(scrubRumEvent(event, 42, resourceContext(41))).toBeFalse();
  expect(scrubRumEvent(event, 42, resourceContext(42))).toBeFalse();
  expect(scrubRumEvent(event, 42, resourceContext(43))).toBeTrue();
});

test("the RUM callback drops errors whole and strips credentials, queries and fragments from nested URLs", () => {
  const url = "https://someone:password@example.test/asset?secret=x#private";
  const view = { referrer: url, url };
  const clean = "https://example.test/asset";
  const scripts = [{ invoker: "callback details", source_url: url }];
  const lcp = { resource_url: url };
  const resource = { url };
  const websocket = {
    close_reason: "private",
    requested_protocols: ["private"],
    url: "wss://example.test/ws?q=f#secret",
  };
  for (const event of [
    { type: "view", view: { ...view, performance: { lcp } } },
    { resource, type: "resource", view },
    { long_task: { scripts }, type: "long_task", view },
    { type: "vital", view, vital: { type: "websocket", websocket } },
  ]) {
    expect(scrubRumEvent(event as unknown as RumEvent, 0, resourceContext(0))).toBeTrue();
    expect(event.view).toMatchObject({ referrer: clean, url: clean });
  }
  expect(lcp.resource_url).toBe(clean);
  expect(resource.url).toBe(clean);
  expect(scripts).toEqual([{ invoker: "", source_url: clean }]);
  expect(websocket).toEqual({
    close_reason: "",
    requested_protocols: [],
    url: "wss://example.test/ws",
  });
  expect(scrubRumEvent({ type: "error" } as RumEvent, 0, resourceContext(0))).toBeFalse();
});

test("an off-page answer keeps the Send press route, but retries and docked Sends give no time", async () => {
  const tracking = spyOn(rum, "rumTracking").mockReturnValue(true);
  const mark = spyOn(rum, "rumMark").mockImplementation(() => {});
  const reset = spyOn(rum, "setRumUser").mockReturnValue("changed");
  const startView = spyOn(rum, "startRumView").mockImplementation(() => {});
  const url = location.href;
  const hidden = Object.getOwnPropertyDescriptor(document, "hidden");
  Object.defineProperty(document, "hidden", { configurable: true, value: false });
  const session = "live-session";
  const main = document.createElement("main");
  main.id = "main-content";
  const front = document.createElement("div");
  front.dataset.sessionId = session;
  main.append(front);
  document.body.append(main);
  const live = "/agents/:sessionId/live";
  const open = (path: string, pattern: string, liveSession: string | null) => {
    front.dataset.front = String(liveSession !== null);
    history.replaceState(null, "", path);
    startBrowserVisit(path, pattern, liveSession === null ? undefined : "live", undefined);
  };
  const id = "00000000-0000-4000-8000-000000000001";
  const body = { body: "Fixture", delivery: "steer" } as const;
  const answer = Promise.withResolvers<Response>();
  const client = createApiClient(() => answer.promise);
  try {
    open(`/agents/${session}/live`, live, session);
    recordSendPress(session, "delayed", performance.now() - 1);
    const pending = client.createAgentMessage(session, body, { key: "delayed" });
    open("/", "/", null);
    answer.resolve(Response.json({ id }, { status: 201 }));
    await pending;
    expect(mark).toHaveBeenCalledTimes(1);
    expect(mark).toHaveBeenLastCalledWith("dispatch.send", {
      duration_ms: expect.any(Number),
      message_id: id,
      request_attempts: 1,
      send_view: live,
    });

    recordSendPress(session, "docked", performance.now() - 1);
    const answered = createApiClient(async () => Response.json({ id }, { status: 201 }));
    await answered.createAgentMessage(session, body, { key: "docked" });
    expect(mark).toHaveBeenCalledTimes(1);

    open(`/agents/${session}/live`, live, session);
    recordSendPress(session, "retried", performance.now() - 1);
    let requests = 0;
    const retrying = createApiClient(
      async (input) =>
        ++requests === 1
          ? Response.json(
              { code: "NOT_FOUND", error: `no route for POST ${input}` },
              { status: 404 }
            )
          : Response.json({ id }, { status: 201 }),
      undefined,
      async () => {}
    );
    await retrying.createAgentMessage(session, body, { key: "retried" });
    expect(requests).toBe(2);
    expect(mark).toHaveBeenLastCalledWith("dispatch.send", {
      message_id: id,
      request_attempts: 2,
      send_view: live,
    });

    recordSendPress(session, "replayed", performance.now() - 1);
    const replaying = createApiClient(async () =>
      Response.json({ id }, { headers: { "Idempotency-Replayed": "?1" }, status: 201 })
    );
    await replaying.createAgentMessage(session, body, { key: "replayed" });
    expect(mark).toHaveBeenCalledTimes(3);
    expect(mark).toHaveBeenLastCalledWith("dispatch.send", {
      message_id: id,
      request_attempts: 2,
      send_view: live,
    });
  } finally {
    identifyBrowserUser(undefined);
    main.remove();
    history.replaceState(null, "", url);
    if (hidden === undefined) Reflect.deleteProperty(document, "hidden");
    else Object.defineProperty(document, "hidden", hidden);
    startView.mockRestore();
    reset.mockRestore();
    mark.mockRestore();
    tracking.mockRestore();
  }
});

test("named Send keeps a visible saved turn across navigation and needs a fresh server timing ID or a replay that says so", async () => {
  const tracking = spyOn(rum, "rumTracking").mockReturnValue(true);
  const mark = spyOn(rum, "rumMark").mockImplementation(() => {});
  const reset = spyOn(rum, "setRumUser").mockReturnValue("changed");
  const startView = spyOn(rum, "startRumView").mockImplementation(() => {});
  const hidden = Object.getOwnPropertyDescriptor(document, "hidden");
  Object.defineProperty(document, "hidden", { configurable: true, value: false });
  const originalURL = location.href;
  const main = document.createElement("main");
  main.id = "main-content";
  const front = document.createElement("div");
  front.dataset.front = "true";
  main.append(front);
  document.body.append(main);
  const session = "timing-fixture";
  front.dataset.sessionId = session;
  const path = `/agents/${session}/live`;
  const body = { body: "Not telemetry", delivery: "steer" } as const;
  const id = "00000000-0000-4000-8000-000000000001";
  const timingId = "6b8adbc8-9422-4055-9250-4d858c646d17";
  const timingHeaders = { [DISPATCH_TIMING_ID_HEADER]: timingId };
  const send = (key: string, response: Promise<Response>) => {
    registerNamedWrite(
      key,
      beginNamedPress("dispatch.agent-live.send", {
        isTrusted: true,
        target: front,
        timeStamp: performance.now() - 1,
        type: "click",
      })
    );
    return createApiClient((_input, init) => {
      const headers = new Headers(init?.headers);
      expect(headers.get(DISPATCH_TIMING_HEADER)).toBe("1");
      expect(headers.has(DISPATCH_TIMING_ID_HEADER)).toBe(false);
      return response;
    }).createAgentMessage(session, body, { key });
  };
  const saved = (id: string, headers: HeadersInit = timingHeaders) =>
    Response.json({ id }, { headers, status: 201 });
  const draw = (turn: string, role = "user", host = front) => {
    const row = document.createElement("div");
    row.dataset.messageId = turn;
    if (role !== "held") row.dataset.agentTurn = role;
    const text = document.createElement("p");
    text.setAttribute("elementtiming", "agent-live-content");
    text.textContent = "Result";
    text.getBoundingClientRect = () => new DOMRect(0, 0, 20, 20);
    row.append(text);
    host.append(row);
  };
  try {
    history.replaceState(null, "", path);
    startBrowserVisit(path, "/agents/:sessionId/live", "live", undefined);
    const answer = Promise.withResolvers<Response>();
    const pending = send("fresh", answer.promise);
    draw("pending:fresh", "held");
    await nextFrame();
    expect(mark).not.toHaveBeenCalled();
    answer.resolve(saved(id));
    await pending;
    draw(`dispatch:${id}`, "assistant");
    await nextFrame();
    await nextFrame();
    expect(mark).not.toHaveBeenCalled();
    draw(`dispatch:${id}`);
    await nextFrame();
    await nextFrame();
    await nextFrame();
    expect(mark).toHaveBeenCalledTimes(1);
    expect(mark).toHaveBeenCalledWith("dispatch.agent-live.send", {
      duration_ms: expect.any(Number),
      press_to_mark_ms: expect.any(Number),
      render_bound_ms: expect.any(Number),
      render_source: "frame_bound",
      request_id: timingId,
      request_ms: expect.any(Number),
      request_route: "/api/v1/agents/{session_id}/messages",
    });

    // Dispatch's replay of the answer it kept for the key answers the run: its mark says so and
    // counts the attempts, and names the replay's own timing ID.
    const replayed = "00000000-0000-4000-8000-000000000015";
    await send(
      "replay",
      Promise.resolve(saved(replayed, { ...timingHeaders, "Idempotency-Replayed": "?1" }))
    );
    draw(`dispatch:${replayed}`);
    for (let frame = 0; frame < 4; frame++) await nextFrame();
    expect(mark).toHaveBeenCalledTimes(2);
    expect(mark).toHaveBeenLastCalledWith(
      "dispatch.agent-live.send",
      expect.objectContaining({
        request_attempts: 1,
        request_id: timingId,
        request_replayed: true,
        request_route: "/api/v1/agents/{session_id}/messages",
      })
    );

    const notFresh: [key: string, headers: HeadersInit][] = [
      ["old-server", {}],
      ["invalid-id", { [DISPATCH_TIMING_ID_HEADER]: "not a UUID" }],
      ["upper-case-id", { [DISPATCH_TIMING_ID_HEADER]: timingId.toUpperCase() }],
      ["multiple-ids", { [DISPATCH_TIMING_ID_HEADER]: `${timingId}, ${timingId}` }],
      ["redirect", timingHeaders],
    ];
    for (const [index, [key, headers]] of notFresh.entries()) {
      const turn = `00000000-0000-4000-8000-${String(index + 2).padStart(12, "0")}`;
      const response = saved(turn, headers);
      if (key === "redirect") Object.defineProperty(response, "redirected", { value: true });
      await send(key, Promise.resolve(response));
      draw(`dispatch:${turn}`);
    }
    const failed = "00000000-0000-4000-8000-000000000010";
    await expect(
      send(
        "failed",
        Promise.resolve(
          Response.json(
            { code: "UNAVAILABLE", error: "down", id: failed },
            { headers: timingHeaders, status: 503 }
          )
        )
      )
    ).rejects.toThrow();
    draw(`dispatch:${failed}`);

    const drawn = Promise.withResolvers<Response>();
    const confirming = send("drawn-before-leaving", drawn.promise);
    const beforeLeaving = "00000000-0000-4000-8000-000000000012";
    const confirmedTimingId = "cd548a3f-ddda-4abb-91ef-3f0e43764e5a";
    await nextFrame();
    draw(`dispatch:${beforeLeaving}`);
    for (let frame = 0; frame < 4; frame++) await nextFrame();
    expect(mark).toHaveBeenCalledTimes(2);
    history.replaceState(null, "", "/");
    startBrowserVisit("/", "/", undefined, undefined);
    front.replaceChildren();
    drawn.resolve(saved(beforeLeaving, { [DISPATCH_TIMING_ID_HEADER]: confirmedTimingId }));
    await confirming;
    expect(mark).toHaveBeenCalledTimes(3);
    expect(mark).toHaveBeenLastCalledWith(
      "dispatch.agent-live.send",
      expect.objectContaining({
        press_view: "/agents/:sessionId/live",
        request_id: confirmedTimingId,
      })
    );
    const measured = mark.mock.calls.at(-1)?.[1];
    if (measured === undefined || !("press_to_mark_ms" in measured)) {
      throw new Error("Expected the saved Send's named-press timing");
    }
    expect(measured.duration_ms).toBeLessThan(measured.press_to_mark_ms);

    history.replaceState(null, "", path);
    startBrowserVisit(path, "/agents/:sessionId/live", "live", undefined);
    const left = Promise.withResolvers<Response>();
    const sending = send("left", left.promise);
    history.replaceState(null, "", "/");
    startBrowserVisit("/", "/", undefined, undefined);
    const afterLeaving = "00000000-0000-4000-8000-000000000011";
    left.resolve(saved(afterLeaving));
    await sending;
    draw(`dispatch:${afterLeaving}`);
    await nextFrame();
    await nextFrame();
    expect(mark).toHaveBeenCalledTimes(3);

    history.replaceState(null, "", path);
    startBrowserVisit(path, "/agents/:sessionId/live", "live", undefined);
    front.dataset.front = "false";
    const otherFront = document.createElement("div");
    otherFront.dataset.front = "true";
    otherFront.dataset.sessionId = "another-session";
    main.append(otherFront);
    const wrongSession = "00000000-0000-4000-8000-000000000013";
    await send("wrong-front-session", Promise.resolve(saved(wrongSession)));
    draw(`dispatch:${wrongSession}`);
    for (let frame = 0; frame < 4; frame++) await nextFrame();
    expect(mark).toHaveBeenCalledTimes(3);

    otherFront.remove();
    front.dataset.front = "true";
    const otherView = document.createElement("div");
    otherView.dataset.front = "false";
    otherView.dataset.sessionId = "background-session";
    main.append(otherView);
    const old = "00000000-0000-4000-8000-000000000014";
    draw(`dispatch:${old}`, "assistant", otherView);
    const remount = Promise.withResolvers<Response>();
    const pendingRemount = send("prior-draw-in-another-view", remount.promise);
    otherView.remove();
    draw(`dispatch:${old}`);
    for (let frame = 0; frame < 4; frame++) await nextFrame();
    remount.resolve(saved(old));
    await pendingRemount;
    expect(mark).toHaveBeenCalledTimes(3);
  } finally {
    identifyBrowserUser(undefined);
    main.remove();
    history.replaceState(null, "", originalURL);
    if (hidden === undefined) Reflect.deleteProperty(document, "hidden");
    else Object.defineProperty(document, "hidden", hidden);
    startView.mockRestore();
    reset.mockRestore();
    mark.mockRestore();
    tracking.mockRestore();
  }
});

test("a live Send's own row, which keeps its id after storage, is saved once it names its stored message and is not held", async () => {
  const tracking = spyOn(rum, "rumTracking").mockReturnValue(true);
  const mark = spyOn(rum, "rumMark").mockImplementation(() => {});
  const reset = spyOn(rum, "setRumUser").mockReturnValue("changed");
  const startView = spyOn(rum, "startRumView").mockImplementation(() => {});
  const hidden = Object.getOwnPropertyDescriptor(document, "hidden");
  Object.defineProperty(document, "hidden", { configurable: true, value: false });
  const originalURL = location.href;
  const main = document.createElement("main");
  main.id = "main-content";
  const front = document.createElement("div");
  front.dataset.front = "true";
  const session = "kept-send-fixture";
  front.dataset.sessionId = session;
  main.append(front);
  document.body.append(main);
  const path = `/agents/${session}/live`;
  const id = "00000000-0000-4000-8000-000000000021";
  const earlier = "00000000-0000-4000-8000-000000000022";
  const timingId = "6b8adbc8-9422-4055-9250-4d858c646d17";
  // `UserMessage` draws the person's Send under its `send:` id from the press on.
  const sendRow = (rowKey: string) => {
    const row = document.createElement("div");
    row.dataset.agentTurn = "user";
    row.dataset.messageId = `send:${rowKey}`;
    row.dataset.sendHeld = "";
    const text = document.createElement("p");
    text.setAttribute("elementtiming", "agent-live-content");
    text.textContent = "Kept";
    text.getBoundingClientRect = () => new DOMRect(0, 0, 20, 20);
    row.append(text);
    front.append(row);
    return row;
  };
  const frames = async (count: number) => {
    for (let frame = 0; frame < count; frame++) await nextFrame();
  };
  try {
    history.replaceState(null, "", path);
    startBrowserVisit(path, "/agents/:sessionId/live", "live", undefined);
    // A Send saved before this press names its message too, and is no candidate.
    const before = sendRow("earlier");
    before.dataset.dispatchTurn = `dispatch:${earlier}`;
    delete before.dataset.sendHeld;
    const answer = Promise.withResolvers<Response>();
    registerNamedWrite(
      "kept",
      beginNamedPress("dispatch.agent-live.send", {
        isTrusted: true,
        target: front,
        timeStamp: performance.now() - 1,
        type: "click",
      })
    );
    const sending = createApiClient(() => answer.promise).createAgentMessage(
      session,
      { body: "Not telemetry", delivery: "steer" },
      { key: "kept" }
    );
    const row = sendRow("kept");
    await frames(2);
    // The read can name the stored message while the write is still out: still held.
    row.dataset.dispatchTurn = `dispatch:${id}`;
    answer.resolve(
      Response.json({ id }, { headers: { [DISPATCH_TIMING_ID_HEADER]: timingId }, status: 201 })
    );
    await sending;
    await frames(3);
    expect(mark).not.toHaveBeenCalled();
    delete row.dataset.sendHeld;
    await frames(3);
    expect(mark).toHaveBeenCalledTimes(1);
    expect(mark).toHaveBeenCalledWith(
      "dispatch.agent-live.send",
      expect.objectContaining({ render_source: "frame_bound", request_id: timingId })
    );
  } finally {
    identifyBrowserUser(undefined);
    main.remove();
    history.replaceState(null, "", originalURL);
    if (hidden === undefined) Reflect.deleteProperty(document, "hidden");
    else Object.defineProperty(document, "hidden", hidden);
    startView.mockRestore();
    reset.mockRestore();
    mark.mockRestore();
    tracking.mockRestore();
  }
});

test("an Inbox read opts in on every attempt for its press and joins the answering attempt's timing ID", async () => {
  const tracking = spyOn(rum, "rumTracking").mockReturnValue(true);
  const reset = spyOn(rum, "setRumUser").mockReturnValue("changed");
  const startView = spyOn(rum, "startRumView").mockImplementation(() => {});
  const hidden = Object.getOwnPropertyDescriptor(document, "hidden");
  Object.defineProperty(document, "hidden", { configurable: true, value: false });
  const originalURL = location.href;
  const press = () =>
    beginNamedPress("dispatch.inbox.open", {
      isTrusted: true,
      target: null,
      timeStamp: performance.now() - 1,
      type: "click",
    });
  const path = "/api/v1/asks/fixture";
  const timingId = "6b8adbc8-9422-4055-9250-4d858c646d17";
  const requests: Headers[] = [];
  const answer = { ask: { id: "fixture" } };
  const client = createApiClient(
    async (input, init) => {
      expect(input).toBe(path);
      requests.push(new Headers(init?.headers));
      await nextFrame();
      if (requests.length === 3) {
        return Response.json(
          { code: "NOT_FOUND", error: `${NO_ROUTE_MESSAGE_PREFIX} ${path}` },
          { status: 404 }
        );
      }
      return Response.json(answer, { headers: { [DISPATCH_TIMING_ID_HEADER]: timingId } });
    },
    undefined,
    async () => {}
  );
  try {
    history.replaceState(null, "", "/");
    startBrowserVisit("/", "/", "inbox", undefined);
    expect((await client.getAsk("fixture")).ask.id).toBe(answer.ask.id);
    const fresh = press();
    expect((await client.getAsk("fixture", fresh)).ask.id).toBe(answer.ask.id);
    expect(fresh?.request).toEqual({
      attempts: 1,
      fields: {
        request_id: timingId,
        request_ms: expect.any(Number),
        request_route: "/api/v1/asks/{id}",
      },
    });
    // The transport asks again after a no-route answer, and that attempt is timed too.
    const retried = press();
    expect((await client.getAsk("fixture", retried)).ask.id).toBe(answer.ask.id);
    expect(retried?.request).toEqual({
      attempts: 2,
      fields: {
        request_id: timingId,
        request_ms: expect.any(Number),
        request_route: "/api/v1/asks/{id}",
      },
    });
    expect(requests.map((headers) => headers.get(DISPATCH_TIMING_HEADER))).toEqual([
      null,
      "1",
      "1",
      "1",
    ]);
    expect(requests.some((headers) => headers.has(DISPATCH_TIMING_ID_HEADER))).toBe(false);
  } finally {
    identifyBrowserUser(undefined);
    history.replaceState(null, "", originalURL);
    if (hidden === undefined) Reflect.deleteProperty(document, "hidden");
    else Object.defineProperty(document, "hidden", hidden);
    startView.mockRestore();
    reset.mockRestore();
    tracking.mockRestore();
  }
});

test.each(["unique", "ambiguous", "identity change"] as const)(
  "a measured draw across navigation keeps only a unique Event Timing match (%s)",
  async (outcome) => {
    // Each case needs its own page-lifetime observer and pending press state.
    const timings: typeof BrowserTimings = await import(`./browser-timings.ts?event-${outcome}`);
    const tracking = spyOn(rum, "rumTracking").mockReturnValue(true);
    const mark = spyOn(rum, "rumMark").mockImplementation(() => {});
    const reset = spyOn(rum, "setRumUser").mockReturnValue("changed");
    const startView = spyOn(rum, "startRumView").mockImplementation(() => {});
    const observer = Object.getOwnPropertyDescriptor(globalThis, "PerformanceObserver");
    const hidden = Object.getOwnPropertyDescriptor(document, "hidden");
    const originalURL = location.href;
    const main = document.createElement("main");
    main.id = "main-content";
    document.body.append(main);
    const issueKey = "EXAMPLE-1";
    const path = `/issues/${issueKey}`;
    const route = "/api/v1/issues/{key}/comments";
    const timingId = "6b8adbc8-9422-4055-9250-4d858c646d17";
    const id = "00000000-0000-4000-8000-000000000021";
    const records: object[] = [];
    class EventObserver {
      static readonly supportedEntryTypes = ["event"];
      observe() {}
      takeRecords() {
        return records.splice(0);
      }
    }

    try {
      Object.defineProperty(globalThis, "PerformanceObserver", {
        configurable: true,
        value: EventObserver,
      });
      Object.defineProperty(document, "hidden", { configurable: true, value: false });
      history.replaceState(null, "", path);
      timings.observeBrowserTimings();
      timings.startBrowserVisit(path, "/issues/:key/*", undefined, issueKey);
      const started = Math.floor(performance.now()) - 20;
      const press = timings.beginNamedPress(
        "dispatch.issue.comment",
        { isTrusted: true, target: main, timeStamp: started, type: "click" },
        issueKey
      );
      expect(press).toBeDefined();
      timings.registerNamedWrite("comment", press);
      const timing = timings.timeNamedWrite("comment", route);
      if (timing === undefined) throw new Error("Comment request was not tracked");
      expect(timing.attempt()).toEqual([DISPATCH_TIMING_HEADER, "1"]);
      const row = document.createElement("div");
      row.dataset.issueCommentResult = id;
      row.getBoundingClientRect = () => new DOMRect(0, 0, 20, 20);
      main.append(row);
      for (const _ of [0, 1, 2, 3]) await nextFrame();
      expect(mark).not.toHaveBeenCalled();
      const entry = {
        duration: 16,
        name: "click",
        processingEnd: started + 6,
        processingStart: started + 2,
        startTime: started,
        target: main,
      };
      records.push(entry);
      if (outcome === "ambiguous") records.push({ ...entry });
      for (const nextPath of ["/", "/projects"]) {
        history.replaceState(null, "", nextPath);
        timings.startBrowserVisit(nextPath, nextPath, undefined, undefined);
      }
      if (outcome === "identity change") timings.identifyBrowserUser(undefined);
      const response = new Response(null, { headers: { [DISPATCH_TIMING_ID_HEADER]: timingId } });
      timing.received(response);
      timing.answered(response, { id });
      if (outcome === "identity change") {
        expect(mark).not.toHaveBeenCalled();
        return;
      }
      expect(mark).toHaveBeenCalledTimes(1);
      expect(mark).toHaveBeenCalledWith(
        "dispatch.issue.comment",
        expect.objectContaining({ press_view: "/issues/:key/*", request_id: timingId })
      );
      if (outcome === "unique") {
        expect(mark.mock.calls[0]?.[1]).toMatchObject({
          event_duration_ms: 16,
          input_delay_ms: 2,
          presentation_ms: 10,
          processing_ms: 4,
        });
      } else {
        expect(mark.mock.calls[0]?.[1]).not.toHaveProperty("event_duration_ms");
      }
    } finally {
      timings.identifyBrowserUser(undefined);
      main.remove();
      history.replaceState(null, "", originalURL);
      if (observer === undefined) Reflect.deleteProperty(globalThis, "PerformanceObserver");
      else Object.defineProperty(globalThis, "PerformanceObserver", observer);
      if (hidden === undefined) Reflect.deleteProperty(document, "hidden");
      else Object.defineProperty(document, "hidden", hidden);
      startView.mockRestore();
      reset.mockRestore();
      mark.mockRestore();
      tracking.mockRestore();
    }
  }
);

test("only an issue Conversation answer marks its own visible completion", async () => {
  const tracking = spyOn(rum, "rumTracking").mockReturnValue(true);
  const mark = spyOn(rum, "rumMark").mockImplementation(() => {});
  const reset = spyOn(rum, "setRumUser").mockReturnValue("changed");
  const startView = spyOn(rum, "startRumView").mockImplementation(() => {});
  const hidden = Object.getOwnPropertyDescriptor(document, "hidden");
  Object.defineProperty(document, "hidden", { configurable: true, value: false });
  const originalURL = location.href;
  const main = document.createElement("main");
  main.id = "main-content";
  const spec = document.createElement("section");
  spec.id = "issue-spec-panel";
  const conversation = document.createElement("section");
  conversation.id = "issue-conversation-panel";
  main.append(spec, conversation);
  const margin = document.createElement("aside");
  margin.dataset.testid = "desktop-margin-shell";
  document.body.append(main, margin);
  const issueKey = "EXAMPLE-1";
  const path = buildIssuePath({ key: issueKey, kind: "conversation" });
  const timingId = "6b8adbc8-9422-4055-9250-4d858c646d17";
  const id = "00000000-0000-4000-8000-000000000021";
  const pressIn = (host: HTMLElement) => {
    const form = document.createElement("form");
    form.dataset.askAnswerForm = id;
    host.append(form);
    const button = document.createElement("button");
    form.append(button);
    return beginNamedPress(
      "dispatch.issue.answer",
      { isTrusted: true, target: button, timeStamp: performance.now() - 1, type: "click" },
      issueKey
    );
  };
  try {
    history.replaceState(null, "", path);
    startBrowserVisit(path, "/issues/:key/*", "issue", issueKey);
    expect(pressIn(margin)).toBeUndefined();
    expect(pressIn(spec)).toBeUndefined();
    const press = pressIn(conversation);
    if (press === undefined) throw new Error("Conversation answer was not tracked");
    const at = "2026-09-10T00:01:00Z";
    registerNamedWrite("answer", press);
    const timing = timeNamedWrite("answer", "/api/v1/asks/{id}/answer");
    if (timing === undefined) throw new Error("Answer request was not tracked");
    expect(timing.attempt()).toEqual([DISPATCH_TIMING_HEADER, "1"]);

    // A live update draws the completion before the POST can confirm it.
    const result = document.createElement("p");
    result.dataset.askAnswerAt = at;
    result.dataset.askAnswerResult = id;
    result.textContent = "Answered";
    result.getBoundingClientRect = () => new DOMRect(0, 0, 20, 20);
    conversation.append(result);
    for (const _ of [0, 1, 2, 3]) await nextFrame();
    expect(mark).not.toHaveBeenCalled();

    const response = new Response(null, { headers: { [DISPATCH_TIMING_ID_HEADER]: timingId } });
    timing.received(response);
    timing.answered(response, { answer: { at }, id, state: "answered" });
    expect(mark).toHaveBeenCalledTimes(1);
    expect(mark).toHaveBeenCalledWith(
      "dispatch.issue.answer",
      expect.objectContaining({
        issue_key: issueKey,
        request_id: timingId,
        request_route: "/api/v1/asks/{id}/answer",
      })
    );
  } finally {
    identifyBrowserUser(undefined);
    main.remove();
    margin.remove();
    history.replaceState(null, "", originalURL);
    if (hidden === undefined) Reflect.deleteProperty(document, "hidden");
    else Object.defineProperty(document, "hidden", hidden);
    startView.mockRestore();
    reset.mockRestore();
    mark.mockRestore();
    tracking.mockRestore();
  }
});

test.each([
  "previous answer in the form",
  "completion present before the request",
  "wrong ask in the response",
  "wrong ask in the DOM",
  "different timestamp for the same ask",
  "matching completion outside Conversation",
  "new completion after editing an answer",
])("a named answer joins only the fresh completion (%s)", async (other) => {
  const tracking = spyOn(rum, "rumTracking").mockReturnValue(true);
  const mark = spyOn(rum, "rumMark").mockImplementation(() => {});
  const reset = spyOn(rum, "setRumUser").mockReturnValue("changed");
  const startView = spyOn(rum, "startRumView").mockImplementation(() => {});
  const hidden = Object.getOwnPropertyDescriptor(document, "hidden");
  const originalURL = location.href;
  Object.defineProperty(document, "hidden", { configurable: true, value: false });
  const main = document.createElement("main");
  main.id = "main-content";
  const conversation = document.createElement("section");
  conversation.id = "issue-conversation-panel";
  const margin = document.createElement("aside");
  main.append(conversation, margin);
  document.body.append(main);
  const id = "00000000-0000-4000-8000-000000000021";
  const otherId = "00000000-0000-4000-8000-000000000022";
  const at = "2026-09-10T00:01:00Z";
  const form = document.createElement("form");
  form.dataset.askAnswerForm = id;
  if (other === "previous answer in the form") form.dataset.askAnswerAt = at;
  if (other === "new completion after editing an answer") {
    form.dataset.askAnswerAt = "2026-09-10T00:00:00Z";
  }
  const button = document.createElement("button");
  form.append(button);
  conversation.append(form);
  const result = document.createElement("p");
  result.dataset.askAnswerAt =
    other === "different timestamp for the same ask" ? "2026-09-10T00:01:00.000Z" : at;
  result.dataset.askAnswerResult = other === "wrong ask in the DOM" ? otherId : id;
  result.getBoundingClientRect = () => new DOMRect(0, 0, 20, 20);
  const baseline = other === "completion present before the request" ? result.cloneNode() : null;
  if (baseline !== null) conversation.append(baseline);
  const issueKey = "EXAMPLE-1";
  const path = buildIssuePath({ key: issueKey, kind: "conversation" });
  const answer = Promise.withResolvers<Response>();
  const client = createApiClient((_path, init) => {
    expect(new Headers(init?.headers).get(DISPATCH_TIMING_HEADER)).toBe("1");
    return answer.promise;
  });
  try {
    history.replaceState(null, "", path);
    startBrowserVisit(path, "/issues/:key/*", "issue", issueKey);
    registerNamedWrite(
      "answer",
      beginNamedPress(
        "dispatch.issue.answer",
        { isTrusted: true, target: button, timeStamp: performance.now() - 1, type: "click" },
        issueKey
      )
    );
    const pending = client.answerAsk(
      id,
      { expected_edited_at: null, selected: [], text: "Fixture" },
      { key: "answer" }
    );
    if (baseline !== null) conversation.removeChild(baseline);
    const host = other === "matching completion outside Conversation" ? margin : conversation;
    host.append(result);
    for (let frame = 0; frame < 4; frame++) await nextFrame();
    answer.resolve(
      Response.json(
        {
          answer: { at },
          id: other === "wrong ask in the response" ? otherId : id,
          state: "answered",
        },
        { headers: { [DISPATCH_TIMING_ID_HEADER]: "6b8adbc8-9422-4055-9250-4d858c646d17" } }
      )
    );
    await pending;
    for (let frame = 0; frame < 4; frame++) await nextFrame();
    if (other === "new completion after editing an answer") {
      expect(mark).toHaveBeenCalledTimes(1);
      expect(mark).toHaveBeenCalledWith(
        "dispatch.issue.answer",
        expect.objectContaining({ request_id: "6b8adbc8-9422-4055-9250-4d858c646d17" })
      );
    } else {
      expect(mark).not.toHaveBeenCalled();
    }
  } finally {
    identifyBrowserUser(undefined);
    main.remove();
    history.replaceState(null, "", originalURL);
    if (hidden === undefined) Reflect.deleteProperty(document, "hidden");
    else Object.defineProperty(document, "hidden", hidden);
    startView.mockRestore();
    reset.mockRestore();
    mark.mockRestore();
    tracking.mockRestore();
  }
});

test.each(["element", "timeout", "hidden", "hidden early", "navigation", "sign-out"] as const)(
  "first-screen mark on %s uses only an observed paint or a saved frame bound",
  async (outcome) => {
    // A static import would share the page-lifetime observer across cases.
    const timings: typeof BrowserTimings = await import(`./browser-timings.ts?${outcome}`);
    const main = document.createElement("main");
    main.id = "main-content";
    const content = document.createElement("p");
    content.setAttribute("elementtiming", "inbox-content");
    content.getBoundingClientRect = () => new DOMRect(0, 0, 20, 20);
    main.append(content);

    const screen = mockFirstScreen(main, content, 20, (callback) => {
      expect(callback).toBeDefined();
    });
    const { mark, now } = screen;
    try {
      screen.observe("/", timings.observeBrowserTimings);
      timings.startBrowserVisit("/", "/", "inbox", undefined);
      screen.runFrame(16);
      if (outcome !== "hidden early") screen.runFrame(32);
      expect(mark).not.toHaveBeenCalled();

      if (outcome === "element") {
        jest.advanceTimersByTime(65);
        now.mockReturnValue(97);
        screen.emitPaint();
        expect(mark).toHaveBeenCalledWith("dispatch.first-screen", {
          duration_ms: 20,
          render_source: "element",
        });
      } else if (outcome === "timeout") {
        jest.advanceTimersByTime(999);
        expect(mark).not.toHaveBeenCalled();
        jest.advanceTimersByTime(1);
      } else if (outcome === "hidden" || outcome === "hidden early") {
        Object.defineProperty(document, "hidden", { configurable: true, value: true });
        document.dispatchEvent(new Event("visibilitychange"));
        expect(screen.pendingFrame).toBeUndefined();
      } else if (outcome === "navigation") {
        history.replaceState(null, "", "/settings");
        timings.startBrowserVisit("/settings", "/settings", undefined, undefined);
      } else {
        timings.identifyBrowserUser(undefined);
      }
      if (outcome === "hidden" || outcome === "timeout") {
        expect(mark).toHaveBeenCalledWith("dispatch.first-screen", {
          duration_ms: 32,
          render_bound_ms: 16,
          render_source: "frame_bound",
        });
      }

      now.mockReturnValue(2_000);
      jest.advanceTimersByTime(2_000);
      screen.emitPaint();
      expect(mark).toHaveBeenCalledTimes(
        outcome === "element" || outcome === "hidden" || outcome === "timeout" ? 1 : 0
      );
    } finally {
      timings.identifyBrowserUser(undefined);
      screen.restore();
    }
  }
);

// The Inbox's Reply rows (`/?type=reply`, also reached from `/replies`) can draw their first row
// twice, and Chromium can deliver the first paint's Element Timing entry after the row is drawn
// again, with `element` null, because its element is no longer connected. A mark of the redraw
// overstates the first screen, so the mark keeps the paint of the first eligible row, whether a
// frame of the watcher found the first row or the row was added after the watcher's frame
// callback and painted before its next one.
test.each(["on the page when the visit starts", "added after a frame callback"] as const)(
  "an Inbox first screen whose first row, %s, is drawn again before Chromium reports it keeps the first paint",
  async (first) => {
    // A static import would share the page-lifetime observer across cases.
    const timings: typeof BrowserTimings = await import(`./browser-timings.ts?redrawn-${first}`);
    const main = document.createElement("main");
    main.id = "main-content";
    const list = document.createElement("ul");
    main.append(list);
    // A row's age carries the Inbox's Element Timing name, as `Inbox.tsx` draws it.
    const row = () => {
      const item = document.createElement("li");
      const age = document.createElement("time");
      age.setAttribute("elementtiming", "inbox-content");
      age.getBoundingClientRect = () => new DOMRect(0, 40, 400, 30);
      item.append(age);
      list.append(item);
      return age;
    };

    const screen = mockFirstScreen(main);
    const { mark, now } = screen;
    try {
      screen.observe("/?type=reply", timings.observeBrowserTimings);
      const onPage = first === "on the page when the visit starts" ? row() : undefined;
      timings.startBrowserVisit("/", "/", "inbox", undefined);
      screen.runFrame(16);
      // Otherwise the row comes in after the watcher's frame callback, which found no row.
      const firstRow = onPage ?? row();
      await Promise.resolve();
      // The list is drawn again: its first row leaves the page before Chromium reports it.
      list.replaceChildren();
      const redrawn = row();
      await Promise.resolve();
      screen.runFrame(32);
      screen.runFrame(48);
      jest.advanceTimersByTime(20);
      now.mockReturnValue(70);
      screen.emit([elementPaint(firstRow, 20), elementPaint(redrawn, 40)]);
      now.mockReturnValue(2_000);
      jest.advanceTimersByTime(2_000);

      expect(mark).toHaveBeenCalledTimes(1);
      expect(mark).toHaveBeenCalledWith("dispatch.first-screen", {
        duration_ms: 20,
        render_source: "element",
      });
    } finally {
      timings.identifyBrowserUser(undefined);
      screen.restore();
    }
  }
);

test.each([
  ["left", "shared:reply", "shared:reply"],
  ["right", "shared:reply", "shared:reply"],
  ["background", "shared:reply", "shared:reply"],
  ["right", "dispatch:reply", "stream:dispatch:reply"],
  ["right", "stream:reply", "stream:stream:reply"],
] as const)(
  "the %s pane's Send and %s reply are timed only in their own visible session",
  async (pane, nativeId, renderedId) => {
    const tracking = spyOn(rum, "rumTracking").mockReturnValue(true);
    const mark = spyOn(rum, "rumMark").mockImplementation(() => {});
    const reset = spyOn(rum, "setRumUser").mockReturnValue("changed");
    const startView = spyOn(rum, "startRumView").mockImplementation(() => {});
    const hidden = Object.getOwnPropertyDescriptor(document, "hidden");
    Object.defineProperty(document, "hidden", { configurable: true, value: false });
    const originalURL = location.href;
    const main = document.createElement("main");
    main.id = "main-content";
    const sessions = { left: "left-session", right: "omp:right+session", background: "sleeping" };
    const livePane = (session: string, front: boolean) => {
      const root = document.createElement("section");
      root.dataset.front = String(front);
      root.dataset.sessionId = session;
      if (!front) root.setAttribute("aria-hidden", "true");
      main.append(root);
      return root;
    };
    const panes = {
      left: livePane(sessions.left, true),
      right: livePane(sessions.right, true),
      background: livePane(sessions.background, false),
    };
    const root = panes[pane];
    const other = pane === "left" ? panes.right : panes.left;
    const button = document.createElement("button");
    root.append(button);
    document.body.append(main);
    const draw = (host: Element, id: string, role: "assistant" | "user") => {
      const row = document.createElement("div");
      row.dataset.agentTurn = role;
      row.dataset.messageId = id;
      const text = document.createElement("p");
      text.setAttribute("elementtiming", "agent-live-content");
      text.textContent = "Result";
      text.getBoundingClientRect = () => new DOMRect(0, 0, 20, 20);
      row.append(text);
      host.append(row);
    };
    const frames = async () => {
      for (const _ of [0, 1, 2, 3]) await nextFrame();
    };
    const shown = pane !== "background";
    const session = sessions[pane];
    const pattern = "/agents/:sessionId/live";
    const path = `/agents/${sessions.left}/live`;
    const messageId = "00000000-0000-4000-8000-000000000041";
    const timingId = "6b8adbc8-9422-4055-9250-4d858c646d17";
    const tracker = trackLiveDisplay(session);
    const roundTrip = {
      latest: () => 2,
      waitForFirst: () => {
        throw new Error("A known round trip must not wait");
      },
    };
    try {
      history.replaceState(null, "", path);
      startBrowserVisit(path, pattern, "live", undefined);
      const press = {
        isTrusted: true,
        target: button,
        timeStamp: performance.now() - 1,
        type: "click",
      };
      recordSendPress(session, "pane-send", press.timeStamp);
      registerNamedWrite("pane-send", beginNamedPress("dispatch.agent-live.send", press));
      await createApiClient(async () =>
        Response.json(
          { id: messageId },
          { headers: { [DISPATCH_TIMING_ID_HEADER]: timingId }, status: 201 }
        )
      ).createAgentMessage(
        session,
        { body: "Not telemetry", delivery: "steer" },
        { key: "pane-send" }
      );
      expect(mark).toHaveBeenCalledTimes(shown ? 1 : 0);
      if (shown) {
        expect(mark).toHaveBeenLastCalledWith("dispatch.send", {
          duration_ms: expect.any(Number),
          message_id: messageId,
          request_attempts: 1,
          send_view: pattern,
        });
      }
      draw(other, `dispatch:${messageId}`, "user");
      await frames();
      expect(mark).toHaveBeenCalledTimes(shown ? 1 : 0);
      draw(root, `dispatch:${messageId}`, "user");
      await frames();
      expect(mark).toHaveBeenCalledTimes(shown ? 2 : 0);
      if (shown) {
        expect(mark).toHaveBeenLastCalledWith(
          "dispatch.agent-live.send",
          expect.objectContaining({
            request_id: timingId,
            request_route: "/api/v1/agents/{session_id}/messages",
          })
        );
      }

      mark.mockClear();
      if (tracker === undefined) throw new Error("Expected live display tracking");
      const reply: AgentStreamFrame = {
        kind: "message",
        message: {
          at: 1,
          id: nativeId,
          parts: [{ text: "Reply", type: "text" }],
          role: "assistant",
          streaming: false,
        },
        publishedAt: stamp.publishedAt,
        relayedAt: stamp.relayedAt,
        seq: 1,
        v: 1,
      };
      // Native message IDs are local to a session. The other visible pane already shows this ID.
      draw(other, renderedId, "assistant");
      tracker.observe(reply, performance.now() - 1, roundTrip);
      await frames();
      expect(mark).not.toHaveBeenCalled();
      draw(root, renderedId, "assistant");
      await frames();
      expect(mark).toHaveBeenCalledTimes(shown ? 1 : 0);
      if (shown) {
        expect(mark).toHaveBeenLastCalledWith(
          "dispatch.display",
          expect.objectContaining({
            arrival_to_draw_ms: expect.any(Number),
            duration_ms: expect.any(Number),
            published_at_ms: stamp.publishedAt,
            relayed_at_ms: stamp.relayedAt,
            render_source: "frame_bound",
            round_trip_ms: 2,
          })
        );
      }

      const pending = { ...reply, message: { ...reply.message, id: "pending:reply" }, seq: 2 };
      tracker.observe(pending, performance.now() - 1, roundTrip);
      root.dataset.front = "false";
      root.setAttribute("aria-hidden", "true");
      draw(root, pending.message.id, "assistant");
      await frames();
      expect(mark).toHaveBeenCalledTimes(shown ? 1 : 0);
      root.dataset.front = "true";
      root.removeAttribute("aria-hidden");
      tracker.observe(pending, performance.now() - 1, roundTrip);
      await frames();
      expect(mark).toHaveBeenCalledTimes(shown ? 1 : 0);
    } finally {
      tracker?.cancelDraws();
      identifyBrowserUser(undefined);
      main.remove();
      history.replaceState(null, "", originalURL);
      if (hidden === undefined) Reflect.deleteProperty(document, "hidden");
      else Object.defineProperty(document, "hidden", hidden);
      startView.mockRestore();
      reset.mockRestore();
      mark.mockRestore();
      tracking.mockRestore();
    }
  }
);
