import { afterEach, beforeEach, expect, jest, spyOn, test } from "bun:test";
import type { AgentStreamFrame } from "@legion/contracts";
import { LIVE_SOCKET_MAX_AGE_CLOSE } from "@legion/contracts/dispatch-api-constants";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { act, cleanup, renderHook, waitFor } from "@testing-library/react";
import type { ReactNode } from "react";

import { mockFirstScreen } from "../../__tests__/first-screen-timing";
import { nextFrame } from "../../__tests__/frames";
import {
  errorFrame,
  type FakeLiveSocket,
  type FakeLiveSockets,
  installFakeLiveSockets,
  snapshotFrame,
} from "../../__tests__/live-socket-harness";
import { liveSocketFor } from "../../api/live-socket";
import type { DeliveryLiveBody, DeliveryLiveView } from "../../api/types";
import {
  // biome-ignore lint/style/noRestrictedImports: This test names the live visit, not a link.
  AGENT_LIVE_PATH,
  INBOX_PATH,
} from "../../app-route-paths";
import * as browserTimings from "../../lib/browser-timings";
import * as rum from "../../lib/rum";
import { useAgentStream } from "./useAgentStream";

const PLANNER = "01a0e090-4848-7473-acc5-fc96e6a646d3";
const REVIEWER = "01a0e090-4848-7473-acc5-fc96e6a646d4";

let sockets: FakeLiveSockets;
let queryClient: QueryClient;

beforeEach(() => {
  sockets = installFakeLiveSockets();
  queryClient = new QueryClient();
});

afterEach(() => {
  cleanup();
  liveSocketFor(queryClient).close();
  sockets.restore();
});

/** `useAgentStream` on the tab's socket, watching the session `rerender` names. `onRender` is
 *  told each time the hook's component renders. */
function renderStream(session: string, onRender: () => void = () => {}) {
  return renderHook(
    ({ id }: { id: string }) => {
      onRender();
      return useAgentStream(id);
    },
    {
      initialProps: { id: session },
      wrapper: ({ children }: { children: ReactNode }) => (
        <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
      ),
    }
  );
}

/** The id of `session`'s live view subscription, as the page last sent it on `socket`. */
function subscription(socket: FakeLiveSocket, session: string): string {
  const sent = socket
    .subscribes()
    .filter((frame) => frame.view.kind === "agent" && frame.view.session_id === session)
    .at(-1);
  if (sent === undefined) throw new Error(`no live view of ${session} was subscribed`);
  return sent.sub;
}

/** Dispatch answering `session`'s subscription on `socket` with the session's replay, as it does
 *  each time the page sends the subscription. */
function replay(socket: FakeLiveSocket, session: string, frames: readonly unknown[] = []): void {
  act(() =>
    socket.receive({
      type: "agent",
      sub: subscription(socket, session),
      event: "replay",
      data: { frames, session_id: session, v: 1 },
    })
  );
}

/** Dispatch passing on the relay's answer to whether `session` answers on its control subject. */
function responder(socket: FakeLiveSocket, session: string, responding: boolean): void {
  act(() =>
    socket.receive({
      type: "agent",
      sub: subscription(socket, session),
      event: "responder",
      data: { responding, v: 1 },
    })
  );
}

// `replays` is what tells the transcript it was rebuilt, so it counts the first subscription's
// replay and the one that follows each time the socket sends the subscription again - here after
// Dispatch rotated the socket at its age, which the page answers by reopening at once.
test("replays counts the first replay and the one after a rotation", () => {
  const { result } = renderStream(PLANNER);
  const first = sockets.latest();
  act(() => first.open());
  expect(result.current.replays).toBe(0);

  replay(first, PLANNER);
  expect(result.current).toMatchObject({ replays: 1, status: "live" });

  act(() => first.drop(LIVE_SOCKET_MAX_AGE_CLOSE));
  const second = sockets.latest();
  expect(second).not.toBe(first);
  act(() => second.open());
  expect(result.current.replays).toBe(1);
  replay(second, PLANNER);
  expect(result.current).toMatchObject({ replays: 2, status: "live" });
});

test("only a new valid reply in the front live view gives a display mark", async () => {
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
  const open = (session: string | null) => {
    front.dataset.front = String(session !== null);
    if (session === null) delete front.dataset.sessionId;
    else front.dataset.sessionId = session;
    const path = session === null ? INBOX_PATH : `/agents/${session}/live`;
    history.replaceState(null, "", path);
    browserTimings.startBrowserVisit(
      path,
      session === null ? INBOX_PATH : AGENT_LIVE_PATH,
      session === null ? undefined : "live",
      undefined
    );
  };
  const draw = (id: string) => {
    const turn = document.createElement("div");
    turn.dataset.agentTurn = "assistant";
    turn.dataset.messageId = id;
    const text = document.createElement("p");
    text.setAttribute("elementtiming", "agent-live-content");
    text.textContent = "Output";
    text.getBoundingClientRect = () => new DOMRect(0, 0, 20, 20);
    turn.append(text);
    front.append(turn);
  };
  const paint = async () => {
    for (const _ of [0, 1, 2]) await nextFrame();
  };
  try {
    open(PLANNER);
    const { result } = renderStream(PLANNER);
    const socket = sockets.latest();
    act(() => socket.open());
    socket.receive({ round_trip_ms: 2, type: "heartbeat" });
    const snapshot = (id: string, seq: number, text = "Output"): AgentStreamFrame => ({
      kind: "message",
      message: {
        at: seq,
        id,
        parts: text === "" ? [] : [{ text, type: "text" }],
        role: "assistant",
        streaming: true,
      },
      publishedAt: 1,
      seq,
      v: 1,
    });
    const frame = (data: unknown) =>
      act(() =>
        socket.receive({
          type: "agent",
          sub: subscription(socket, PLANNER),
          event: "frame",
          data,
        })
      );
    const invalid = { ...snapshot("new", 3), publishedAt: undefined, v: 2 };
    // The winning snapshot has no output, but its earlier replay snapshot does.
    replay(socket, PLANNER, [snapshot("replayed", 1), snapshot("replayed", 2, ""), invalid]);
    expect(result.current.conversation.messages).toMatchObject([{ id: "replayed", parts: [] }]);
    draw("replayed");
    frame(snapshot("replayed", 3));
    frame(invalid);
    await paint();
    expect(mark).not.toHaveBeenCalled();

    frame(snapshot("new", 4));
    draw("new");
    expect(result.current.conversation.messages.map(({ id }) => id)).toEqual(["replayed", "new"]);
    await paint();
    expect(mark).toHaveBeenCalledTimes(1);
    expect(mark).toHaveBeenLastCalledWith("dispatch.display-missing", {
      count: 1,
      reason: "missing_relay",
    });

    // The replay retains a reply we already heard, even though its snapshot has no output.
    replay(socket, PLANNER, [snapshot("new", 3, "")]);
    frame(snapshot("new", 4));
    await paint();
    expect(mark).toHaveBeenCalledTimes(1);

    // A pending live draw must not complete against the rebuilt transcript.
    const pending = snapshot("pending", 5);
    frame(pending);
    replay(socket, PLANNER, [pending]);
    draw("pending");
    await paint();
    expect(mark).toHaveBeenCalledTimes(1);

    // Valid replies received outside the active session or while the tab is hidden must not
    // give a mark later, when their next snapshot arrives in the front view.
    open(REVIEWER);
    frame(snapshot("dormant", 5));
    open(null);
    frame(snapshot("off-page", 6));
    open(PLANNER);
    Object.defineProperty(document, "hidden", { configurable: true, value: true });
    frame(snapshot("hidden", 7));
    Object.defineProperty(document, "hidden", { configurable: true, value: false });
    for (const id of ["dormant", "off-page", "hidden"]) {
      draw(id);
      frame(snapshot(id, 8));
    }
    await paint();
    expect(mark).toHaveBeenCalledTimes(1);

    // The last replay omitted "new", so its previous membership no longer suppresses a mark.
    frame(snapshot("new", 9));
    await paint();
    expect(mark).toHaveBeenCalledTimes(2);
  } finally {
    browserTimings.identifyBrowserUser(undefined);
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

/** Real socket and hook, with only the two browser draw samples on a controlled clock. */
function timedLiveReply() {
  const main = document.createElement("main");
  main.id = "main-content";
  const front = document.createElement("section");
  front.dataset.front = "true";
  front.dataset.sessionId = PLANNER;
  const turn = document.createElement("div");
  turn.dataset.agentTurn = "assistant";
  const text = document.createElement("p");
  text.setAttribute("elementtiming", "agent-live-content");
  text.textContent = "Reply";
  text.getBoundingClientRect = () => new DOMRect(0, 0, 20, 20);
  turn.append(text);
  front.append(turn);
  main.append(front);
  const screen = mockFirstScreen(main, text, 0);
  browserTimings.identifyBrowserUser(undefined);
  const path = `/agents/${PLANNER}/live`;
  history.replaceState(null, "", path);
  Object.defineProperty(document, "hidden", { configurable: true, value: false });
  browserTimings.startBrowserVisit(path, AGENT_LIVE_PATH, "live", undefined);
  const hook = renderStream(PLANNER);
  const socket = sockets.latest();
  act(() => socket.open());
  let receivedAt = 0;
  return {
    mark: screen.mark,
    now: screen.now,
    front,
    hook,
    socket,
    reply(id = "early", connection = socket) {
      turn.dataset.messageId = id;
      const received = (event: Event) => {
        receivedAt = event.timeStamp;
      };
      connection.addEventListener("message", received);
      act(() =>
        connection.receive({
          type: "agent",
          sub: subscription(connection, PLANNER),
          event: "frame",
          data: {
            kind: "message",
            message: {
              at: 1,
              id,
              parts: [{ text: "Reply", type: "text" }],
              role: "assistant",
              streaming: false,
            },
            publishedAt: 1_800_000_000_000,
            relayedAt: 1_800_000_000_003,
            seq: 1,
            v: 1,
          },
        })
      );
      connection.removeEventListener("message", received);
    },
    draw() {
      screen.runFrame(receivedAt + 10);
      screen.runFrame(receivedAt + 22);
    },
    restore() {
      hook.unmount();
      browserTimings.identifyBrowserUser(undefined);
      liveSocketFor(queryClient).close();
      screen.restore();
    },
  };
}

test.each(["before the frame", "before the draw", "after the draw"] as const)(
  "a reply uses its socket RTT and original draw interval when the RTT arrives %s",
  (when) => {
    const view = timedLiveReply();
    try {
      if (when === "before the frame") view.socket.receive({ round_trip_ms: 2, type: "heartbeat" });
      view.reply();
      if (when === "before the draw") {
        view.socket.receive({ round_trip_ms: 2, type: "heartbeat" });
        view.socket.receive({ round_trip_ms: 4, type: "heartbeat" });
      }
      expect(view.mark).not.toHaveBeenCalled();
      view.draw();
      if (when === "after the draw") {
        expect(view.mark).not.toHaveBeenCalled();
        view.now.mockReturnValue(16_000);
        view.socket.receive({ round_trip_ms: 2, type: "heartbeat" });
      }
      expect(view.mark).toHaveBeenCalledTimes(1);
      expect(view.mark).toHaveBeenLastCalledWith("dispatch.display", {
        arrival_to_draw_ms: 22,
        duration_ms: 26,
        published_at_ms: 1_800_000_000_000,
        relayed_at_ms: 1_800_000_000_003,
        render_bound_ms: 12,
        render_source: "frame_bound",
        round_trip_ms: 2,
      });
      view.socket.receive({ round_trip_ms: 4, type: "heartbeat" });
      expect(view.mark).toHaveBeenCalledTimes(1);
    } finally {
      view.restore();
    }
  }
);

test.each([
  "socket close",
  "socket error",
  "hidden",
  "pagehide",
  "unsubscribe",
  "replay",
  "view release",
  "navigation",
  "eviction",
] as const)("a drawn reply awaiting its first RTT gives missing_rtt on %s", (end) => {
  const view = timedLiveReply();
  try {
    view.reply();
    view.draw();
    expect(view.mark).not.toHaveBeenCalled();
    switch (end) {
      case "socket close":
        act(() => view.socket.drop(LIVE_SOCKET_MAX_AGE_CLOSE));
        break;
      case "socket error":
        act(() => view.socket.fail());
        break;
      case "hidden":
        Object.defineProperty(document, "hidden", { configurable: true, value: true });
        document.dispatchEvent(new Event("visibilitychange"));
        break;
      case "pagehide":
        window.dispatchEvent(new Event("pagehide"));
        break;
      case "unsubscribe":
        view.hook.unmount();
        break;
      case "replay":
        replay(view.socket, PLANNER);
        break;
      case "view release":
        view.front.dataset.front = "false";
        view.socket.receive({ round_trip_ms: 2, type: "heartbeat" });
        break;
      case "navigation":
        history.replaceState(null, "", INBOX_PATH);
        browserTimings.startBrowserVisit(INBOX_PATH, INBOX_PATH, undefined, undefined);
        break;
      case "eviction":
        for (let index = 0; index < 16; index++) view.reply(`pending-${index}`);
        break;
    }
    expect(view.mark).toHaveBeenCalledTimes(1);
    expect(view.mark).toHaveBeenLastCalledWith("dispatch.display-missing", {
      count: 1,
      reason: "missing_rtt",
    });
    Object.defineProperty(document, "hidden", { configurable: true, value: false });
    view.socket.receive({ round_trip_ms: 4, type: "heartbeat" });
    expect(view.mark).toHaveBeenCalledTimes(1);
  } finally {
    view.restore();
  }
});

test("an undrawn reply stays silent when its socket ends before the first RTT", () => {
  const view = timedLiveReply();
  try {
    view.reply();
    act(() => view.socket.drop(LIVE_SOCKET_MAX_AGE_CLOSE));
    view.draw();
    expect(view.mark).not.toHaveBeenCalled();
  } finally {
    view.restore();
  }
});

test("an old socket heartbeat cannot complete a new socket's held reply", () => {
  const view = timedLiveReply();
  try {
    act(() => view.socket.drop(LIVE_SOCKET_MAX_AGE_CLOSE));
    const next = sockets.latest();
    act(() => next.open());
    view.reply("new-socket", next);
    view.draw();
    expect(view.mark).not.toHaveBeenCalled();
    view.socket.receive({ round_trip_ms: 9, type: "heartbeat" });
    expect(view.mark).not.toHaveBeenCalled();
    next.receive({ round_trip_ms: 2, type: "heartbeat" });
    expect(view.mark).toHaveBeenCalledTimes(1);
    expect(view.mark).toHaveBeenLastCalledWith(
      "dispatch.display",
      expect.objectContaining({ arrival_to_draw_ms: 22, round_trip_ms: 2 })
    );
  } finally {
    view.restore();
  }
});

test("an undrawn reply times out silently and releases its first RTT wait", () => {
  const view = timedLiveReply();
  try {
    view.reply();
    act(() => jest.advanceTimersByTime(15_000));
    view.socket.receive({ round_trip_ms: 2, type: "heartbeat" });
    view.draw();
    expect(view.mark).not.toHaveBeenCalled();
  } finally {
    view.restore();
  }
});

// The hook watches the session it is given now: another id lets the old subscription go and sends
// one for the new session, whose view starts over - nothing heard, nothing refused - so a session
// Dispatch refused reads as connecting again when the page comes back to it.
test("another session id unsubscribes the old view, subscribes the new one, and starts it afresh", () => {
  const { rerender, result } = renderStream(PLANNER);
  const socket = sockets.latest();
  act(() => socket.open());
  replay(socket, PLANNER);
  expect(result.current.status).toBe("live");
  const planner = subscription(socket, PLANNER);

  rerender({ id: REVIEWER });
  expect(socket.unsubscribes()).toEqual([{ type: "unsubscribe", sub: planner }]);
  expect(socket.subscribed("agent").view).toEqual({ kind: "agent", session_id: REVIEWER });
  expect(result.current).toMatchObject({ replays: 0, status: "connecting" });

  act(() =>
    socket.receive(
      errorFrame(subscription(socket, REVIEWER), "STREAM_UNAVAILABLE", "the relay is down")
    )
  );
  expect(result.current.status).toBe("unavailable");

  rerender({ id: PLANNER });
  expect(socket.subscribed("agent").view).toEqual({ kind: "agent", session_id: PLANNER });
  expect(result.current).toMatchObject({ replays: 0, status: "connecting" });
});

// The relay's word that nobody answers the session's control subject is a status of its own, and
// the session speaking again - any frame, or a later answer of `true` - takes it back to live
// without a reconnect. A lost socket outranks it, and a refusal outranks everything.
test("a session nobody answers reads not-answering until it speaks, under a lost socket and a refusal", async () => {
  const { result } = renderStream(PLANNER);
  const first = sockets.latest();
  act(() => first.open());

  responder(first, PLANNER, false);
  expect(result.current).toMatchObject({ responding: false, status: "not-answering" });

  act(() =>
    first.receive({
      type: "agent",
      sub: subscription(first, PLANNER),
      event: "frame",
      data: { kind: "context-cleared", seq: 1, v: 1 },
    })
  );
  expect(result.current).toMatchObject({ responding: true, status: "live" });

  responder(first, PLANNER, false);
  expect(result.current.status).toBe("not-answering");
  responder(first, PLANNER, true);
  expect(result.current).toMatchObject({ responding: true, status: "live" });

  responder(first, PLANNER, false);
  act(() => first.restart());
  expect(result.current.status).toBe("reconnecting");
  await waitFor(() => expect(sockets.latest()).not.toBe(first));
  const second = sockets.latest();
  act(() => second.open());
  expect(result.current.status).toBe("not-answering");

  // Refused, the view lets its subscription go and the socket, holding nothing else, closes a
  // microtask later: the act awaits that too.
  await act(async () =>
    second.receive(
      errorFrame(subscription(second, PLANNER), "STREAM_UNAVAILABLE", "the relay is down")
    )
  );
  expect(result.current).toMatchObject({ responding: false, status: "unavailable" });
});

// The socket's state also carries what the delivery pages show - the last change time, how long
// it has been lost - which moves with every delivery delta. The live view reads only whether the
// socket is connected, so none of that re-renders it.
test("a change to the socket's state other than its connection re-renders nothing", () => {
  let renders = 0;
  renderStream(PLANNER, () => {
    renders += 1;
  });
  const socket = sockets.latest();
  act(() => socket.open());
  const live = liveSocketFor(queryClient);
  const view = {
    kind: "timeline",
    query: "",
    window: { preset: 28 },
  } satisfies DeliveryLiveView;
  void live.subscribe(["delivery", "timeline", view], view);
  const before = renders;

  act(() =>
    socket.receive(
      snapshotFrame(socket.subscribed("timeline").sub, {} as DeliveryLiveBody, {
        changedAt: "2026-10-24T10:00:00Z",
      })
    )
  );
  expect(live.state().changedAt).toBe("2026-10-24T10:00:00Z");
  expect(renders).toBe(before);
});
